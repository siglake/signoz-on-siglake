package sqlgen

import (
	"context"
	"fmt"
	"strings"

	chparser "github.com/AfterShip/clickhouse-sql-parser/parser"
	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/querybuilder"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
	"github.com/SigNoz/signoz/pkg/valuer"
)

// Aggregated is an aggregation expression made SQL.
type Aggregated struct {
	SQL      string
	Warnings []string
}

// Aggregate makes an aggregation expression of SigNoz's (`count()`, `p99(duration_nano)`, `sumIf(bytes, x = 1) / 60`)
// DataFusion's SQL. rateInterval is the seconds that rate() divides by.
func Aggregate(ctx context.Context, source Source, expression string, rateInterval uint64, options FilterOptions) (Aggregated, error) {
	arguments := map[string]string{}
	statements, err := chparser.NewParser("SELECT " + querybuilder.AggregationArguments(expression, arguments)).ParseStmts()
	if err != nil {
		return Aggregated{}, errors.WrapInvalidInputf(err, errors.CodeInvalidInput, "failed to parse aggregation expression %q", expression)
	}
	if len(statements) == 0 {
		return Aggregated{}, errors.NewInternalf(errors.CodeInternal, "no statements found for %q", expression)
	}
	query, ok := statements[0].(*chparser.SelectQuery)
	if !ok || len(query.SelectItems) == 0 {
		return Aggregated{}, errors.NewInternalf(errors.CodeInternal, "no SELECT items for %q", expression)
	}
	v := &aggregates{ctx: ctx, source: source, options: options, arguments: arguments}
	if err := query.SelectItems[0].Accept(v); err != nil {
		return Aggregated{}, err
	}
	return Aggregated{SQL: v.Written(chparser.Format(query.SelectItems[0]), rateInterval), Warnings: v.warnings}, nil
}

// Calls are the aggregations of an expression. Each has a name in its place there until the whole is written.
type Calls struct {
	made []call
	rate bool
}

type call struct{ name, sql string }

// Put takes a call out of its expression.
func (c *Calls) Put(fn *chparser.FunctionExpr, sql string, rate bool) {
	made := call{name: fmt.Sprintf("siglake_aggregation_%d", len(c.made)), sql: sql}
	c.made, c.rate = append(c.made, made), c.rate || rate
	fn.Name.Name = made.name
	fn.Params = &chparser.ParamExprList{Items: &chparser.ColumnExprList{}}
}

// Written is the expression with the aggregations put back. Alone an aggregation keeps its type. In arithmetic each is
// a decimal, as every quotient is to ClickHouse, where DataFusion divides two whole numbers without a rest.
func (c *Calls) Written(expression string, rateInterval uint64) string {
	alone := len(c.made) == 1 && strings.TrimSpace(expression) == c.made[0].name+"()" && !c.rate
	for i := len(c.made) - 1; i >= 0; i-- {
		sql := c.made[i].sql
		if !alone {
			sql = fmt.Sprintf("cast(%s as double)", sql)
		}
		expression = strings.ReplaceAll(expression, c.made[i].name+"()", sql)
	}
	if c.rate {
		return fmt.Sprintf("%s / %s", expression, Double(float64(rateInterval)))
	}
	return expression
}

type aggregates struct {
	Calls
	chparser.DefaultASTVisitor
	ctx       context.Context
	source    Source
	options   FilterOptions
	arguments map[string]string
	warnings  []string
}

// VisitFunctionExpr puts a name in the place of each aggregation, and keeps what stands for it.
func (v *aggregates) VisitFunctionExpr(fn *chparser.FunctionExpr) error {
	name := strings.ToLower(fn.Name.Name)
	function, ok := querybuilder.AggreFuncMap[valuer.NewString(name)]
	if !ok {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "unrecognized function: %s", name)
	}
	var args []string
	if fn.Params != nil && fn.Params.Items != nil {
		if fn.Params.Items.HasDistinct && name == "count" {
			function = querybuilder.AggrFuncCountDistinct
		}
		for _, item := range fn.Params.Items.Items {
			text, ok := v.arguments[chparser.Format(item)]
			if !ok {
				return errors.NewInternalf(errors.CodeInternal, "argument of %q was not extracted before parsing", name)
			}
			args = append(args, text)
		}
	}
	if len(args) == 1 && function.MinArgs == 0 && args[0] == "*" {
		args = nil
	}
	if function.RequireArgs && (len(args) < function.MinArgs || len(args) > function.MaxArgs) {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid number of arguments for %q: %d", name, len(args))
	}
	sql, err := v.aggregation(name, function, args)
	if err != nil {
		return err
	}
	v.Put(fn, sql, function.Rate)
	return nil
}

func (v *aggregates) aggregation(name string, function querybuilder.AggrFunc, args []string) (string, error) {
	wanted := telemetrytypes.FieldDataTypeString
	if function.Numeric {
		wanted = telemetrytypes.FieldDataTypeFloat64
	}
	filter := ""
	if function.FuncCombinator {
		where, err := Where(v.ctx, v.source, args[len(args)-1], v.options)
		if err != nil {
			return "", err
		}
		if where.SearchesAll {
			return "", errors.NewInvalidInputf(errors.CodeInvalidInput, "function `search` is not supported inside an aggregation").WithSuggestions("use `search` in the filter")
		}
		v.warnings = append(v.warnings, where.Warnings...)
		if where.SQL == "" {
			return "", errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid predicate argument for %q: %q", name, args[len(args)-1])
		}
		filter = fmt.Sprintf(" filter (where %s)", where.SQL)
		args = args[:len(args)-1]
	}
	values := make([]Selected, len(args))
	for i, arg := range args {
		key, err := querybuilder.AggregationKey(name, arg)
		if err != nil {
			return "", err
		}
		values[i], err = Select(v.ctx, v.source, v.options.Query, &key, wanted, v.options.Keys)
		if err != nil {
			if function.FuncCombinator {
				return "", errors.WrapInvalidInputf(err, errors.CodeInvalidInput, "failed to get table field name for %q", arg)
			}
			return "", err
		}
		v.warnings = append(v.warnings, values[i].Warnings...)
	}
	return Call(name, function, values, filter)
}

// Call is one aggregation of values, over the rows that the filter (` filter (where ...)` or nothing) leaves.
func Call(name string, function querybuilder.AggrFunc, values []Selected, filter string) (string, error) {
	base := strings.TrimSuffix(function.FuncName, "If")
	switch {
	case function.Rate && function.FuncCombinator:
		// SigNoz makes rateIf(x) ClickHouse's count(x), which counts the rows where x has a value, true or false.
		return "count(*)", nil
	case base == "count":
		if len(values) == 1 && values[0].Nullable {
			return fmt.Sprintf("count(%s)%s", values[0].SQL, filter), nil
		}
		return "count(*)" + filter, nil
	case base == "countDistinct":
		if len(values) == 1 {
			return fmt.Sprintf("count(distinct %s)%s", values[0].SQL, filter), nil
		}
		// A tuple with a value missing is not counted, which joining the texts says too: NULL joined is NULL.
		each := make([]string, len(values))
		for i, value := range values {
			each[i] = value.SQL
		}
		return fmt.Sprintf("count(distinct %s)%s", strings.Join(each, " || chr(31) || "), filter), nil
	case base == "sum" || base == "min" || base == "max":
		sql := fmt.Sprintf("%s(%s)%s", base, values[0].SQL, filter)
		if !values[0].Nullable {
			// Of no rows ClickHouse gives 0 for a column that always has a value.
			sql = fmt.Sprintf("coalesce(%s, 0.0)", sql)
		}
		return sql, nil
	case base == "avg":
		return fmt.Sprintf("avg(%s)%s", values[0].SQL, filter), nil
	case strings.HasPrefix(base, "quantile"):
		_, level, _ := strings.Cut(function.FuncName, "(")
		return Percentile(strings.TrimSuffix(level, ")"), values[0].SQL, filter), nil
	}
	return "", Unsupportedf("the aggregation %q", name)
}

// Percentile is the level's percentile of a decimal, between the two values beside it as ClickHouse's quantile is.
func Percentile(level, sql, filter string) string {
	return fmt.Sprintf("percentile_cont(%s) within group (order by %s)%s", level, sql, filter)
}
