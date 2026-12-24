package sqlgen

import (
	"context"
	"fmt"
	"regexp"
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
	v := &aggregates{}
	v.column = func(key *telemetrytypes.TelemetryFieldKey, wanted telemetrytypes.FieldDataType) (Selected, error) {
		return Select(ctx, source, options.Query, key, wanted, options.Keys)
	}
	v.predicate = func(name, text string) (string, error) {
		where, err := Where(ctx, source, text, options)
		if err != nil {
			return "", err
		}
		if where.SearchesAll {
			return "", errors.NewInvalidInputf(errors.CodeInvalidInput, "function `search` is not supported inside an aggregation").WithSuggestions("use `search` in the filter")
		}
		v.warnings = append(v.warnings, where.Warnings...)
		if where.SQL == "" {
			return "", errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid predicate argument for %q: %q", name, text)
		}
		return where.SQL, nil
	}
	if err := v.read(expression); err != nil {
		return Aggregated{}, err
	}
	return Aggregated{SQL: v.written(rateInterval), Warnings: v.warnings}, nil
}

// AggregateColumns is Aggregate over rows whose columns are known. It gives the SQL for a rate interval.
func AggregateColumns(expression string, column func(name string) Selected) (func(rateInterval uint64) string, error) {
	v := &aggregates{
		column: func(key *telemetrytypes.TelemetryFieldKey, _ telemetrytypes.FieldDataType) (Selected, error) {
			return column(key.Name), nil
		},
		predicate: func(name, _ string) (string, error) { return "", Unsupportedf("the aggregation %q over columns", name) },
	}
	if err := v.read(expression); err != nil {
		return nil, err
	}
	return v.written, nil
}

type call struct{ name, sql string }

// aggregates makes the aggregations of an expression SQL. Each has a name in its place there until the whole is written.
type aggregates struct {
	chparser.DefaultASTVisitor
	column    func(key *telemetrytypes.TelemetryFieldKey, wanted telemetrytypes.FieldDataType) (Selected, error)
	predicate func(name, text string) (string, error)

	expression string
	arguments  map[string]string
	made       []call
	rate       bool
	warnings   []string
}

func (v *aggregates) read(expression string) error {
	if err := Fits("an aggregation", expression); err != nil {
		return err
	}
	item, arguments, err := querybuilder.ParseAggregation(expression)
	if err != nil {
		return err
	}
	v.arguments = arguments
	if err := item.Accept(v); err != nil {
		return err
	}
	v.expression = chparser.Format(item)
	if len(v.made) == 0 || !arithmetic.MatchString(madeNames.ReplaceAllString(v.expression, "")) {
		return Unsupportedf("%q as an aggregation, which has to be of functions such as count(), numbers and arithmetic alone", expression)
	}
	return nil
}

// What is in an expression beside its aggregations is given to Siglake as it is written. It may be arithmetic and no word: a
// SELECT in brackets would read other tables, those of other workspaces too.
var (
	madeNames  = regexp.MustCompile(`siglake_aggregation_\d+\(\)`)
	arithmetic = regexp.MustCompile(`^(?:[\s()+*/%-]|\d[\d.]*(?:[eE][+-]?\d+)?|\.\d+)*$`)
)

// written is the expression with the aggregations put back. Alone an aggregation keeps its type. In arithmetic each is
// a decimal, as every quotient is to ClickHouse, where DataFusion divides two whole numbers without a rest.
func (v *aggregates) written(rateInterval uint64) string {
	alone := len(v.made) == 1 && strings.TrimSpace(v.expression) == v.made[0].name+"()" && !v.rate
	named := map[string]string{}
	for _, made := range v.made {
		named[made.name+"()"] = made.sql
		if !alone {
			named[made.name+"()"] = fmt.Sprintf("cast(%s as double)", made.sql)
		}
	}
	// In one pass, which does not look at what it has put in: a text in the condition of one aggregation may be the name of
	// another, whose SQL would there end the text.
	expression := madeNames.ReplaceAllStringFunc(v.expression, func(name string) string { return named[name] })
	if v.rate {
		return fmt.Sprintf("%s / %s", expression, Double(float64(rateInterval)))
	}
	return expression
}

// VisitFunctionExpr puts a name in the place of each aggregation, and keeps what stands for it.
func (v *aggregates) VisitFunctionExpr(fn *chparser.FunctionExpr) error {
	name := strings.ToLower(fn.Name.Name)
	function, ok := querybuilder.AggreFuncMap[valuer.NewString(name)]
	if !ok {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "unrecognized function: %s", name)
	}
	if fn.Params != nil && fn.Params.ColumnArgList != nil {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid arguments for %q", name)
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
	if len(args) < function.MinArgs || len(args) > function.MaxArgs {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid number of arguments for %q: %d", name, len(args))
	}
	sql, err := v.aggregation(name, function, args)
	if err != nil {
		return err
	}
	made := call{name: fmt.Sprintf("siglake_aggregation_%d", len(v.made)), sql: sql}
	v.made, v.rate = append(v.made, made), v.rate || function.Rate
	fn.Name.Name = made.name
	fn.Params = &chparser.ParamExprList{Items: &chparser.ColumnExprList{}}
	return nil
}

func (v *aggregates) aggregation(name string, function querybuilder.AggrFunc, args []string) (string, error) {
	wanted := telemetrytypes.FieldDataTypeString
	if function.Numeric {
		wanted = telemetrytypes.FieldDataTypeFloat64
	}
	filter := ""
	if function.FuncCombinator {
		where, err := v.predicate(name, args[len(args)-1])
		if err != nil {
			return "", err
		}
		filter = fmt.Sprintf(" filter (where %s)", where)
		args = args[:len(args)-1]
	}
	values := make([]Selected, len(args))
	for i, arg := range args {
		key, err := querybuilder.AggregationKey(name, arg)
		if err != nil {
			return "", err
		}
		values[i], err = v.column(&key, wanted)
		if err != nil {
			if function.FuncCombinator {
				return "", errors.WrapInvalidInputf(err, errors.CodeInvalidInput, "failed to get table field name for %q", arg)
			}
			return "", err
		}
		v.warnings = append(v.warnings, values[i].Warnings...)
	}
	return aggregation(name, function, values, filter)
}

// aggregation is one of values, over the rows that the filter (` filter (where ...)` or nothing) leaves.
func aggregation(name string, function querybuilder.AggrFunc, values []Selected, filter string) (string, error) {
	base := strings.TrimSuffix(function.FuncName, "If")
	switch {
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
