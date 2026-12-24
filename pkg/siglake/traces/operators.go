package traces

import (
	"context"
	"fmt"
	"strings"

	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/factory"
	"github.com/SigNoz/signoz/pkg/flagger"
	"github.com/SigNoz/signoz/pkg/querybuilder"
	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	"github.com/SigNoz/signoz/pkg/siglake/store"
	"github.com/SigNoz/signoz/pkg/statementbuilder/tracesstatementbuilder"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
	"github.com/SigNoz/signoz/pkg/valuer"
)

// operators answers the questions that join the spans of others: `A => B`, `A -> B`, `A && NOT B`.
type operators struct{ *Builder }

var _ qbtypes.TraceOperatorStatementBuilder = operators{}

func NewOperatorStatementBuilder(settings factory.ProviderSettings, asks store.Store, metadata telemetrytypes.MetadataStore, fl flagger.Flagger) qbtypes.TraceOperatorStatementBuilder {
	return operators{newBuilder(settings, asks, metadata, fl)}
}

// joining is one such question while it is written: the spans of each query, and of each join of them, are a named
// part of the statement.
type joining struct {
	*Builder
	orgID      valuer.UUID
	operator   *tracesstatementbuilder.Operator
	start, end uint64
	parts      []string
	named      map[string]string
	// warnings are of the names that the queries have, the same for each.
	warnings []string
}

func (j *joining) keysOf(ctx context.Context, selectors []*telemetrytypes.FieldKeySelector, conditions []string) (map[string][]*telemetrytypes.TelemetryFieldKey, error) {
	keys, warnings, err := j.keys(ctx, j.orgID, j.start, j.end, selectors, conditions...)
	if len(warnings) > 0 {
		j.warnings = warnings
	}
	return keys, err
}

func (o operators) Build(ctx context.Context, orgID valuer.UUID, start, end uint64, requestType qbtypes.RequestType, query qbtypes.QueryBuilderTraceOperator, compositeQuery *qbtypes.CompositeQuery) (*qbtypes.Statement, error) {
	if query.ParsedExpression == nil {
		if err := query.ParseExpression(); err != nil {
			return nil, err
		}
	}
	if compositeQuery == nil {
		return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "compositeQuery cannot be nil")
	}
	operator, err := tracesstatementbuilder.NewOperator(o.logger, &query, compositeQuery)
	if err != nil {
		return nil, err
	}
	j := &joining{Builder: o.Builder, orgID: orgID, operator: operator, start: querybuilder.ToNanoSecs(start), end: querybuilder.ToNanoSecs(end), named: map[string]string{}}
	matched, err := j.spans(ctx, query.ParsedExpression)
	if err != nil {
		return nil, err
	}
	if query.ReturnSpansFrom != "" {
		from, ok := j.named[query.ReturnSpansFrom]
		if !ok {
			return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "returnSpansFrom references query '%s' which has no corresponding CTE", query.ReturnSpansFrom)
		}
		matched = j.part("returned", fmt.Sprintf("select * from %s where trace_id in (select trace_id from %s)", from, matched))
	}

	whole := requestType == qbtypes.RequestTypeRaw && len(query.SelectFields) == 0
	if whole {
		query.SelectFields = tracesstatementbuilder.ExpandSelectFields(qbtypes.QueryBuilderQuery[qbtypes.TraceAggregation]{}).SelectFields
	}
	keys, err := j.keysOf(ctx, operator.KeySelectors(requestType), conditions(expression(query.Filter), query.Aggregations))
	if err != nil {
		return nil, err
	}
	operator.AdjustKeys(ctx, keys, requestType)
	source := Source{From: j.asks.Table("traces")}
	options := sqlgen.FilterOptions{Query: j.info(ctx, orgID, j.start, j.end), Keys: keys, Logger: j.logger}

	var statement *qbtypes.Statement
	switch requestType {
	case qbtypes.RequestTypeRaw:
		statement, err = j.list(ctx, source, options, matched, whole)
	case qbtypes.RequestTypeTimeSeries, qbtypes.RequestTypeScalar:
		g := &sqlgen.Grouped{Source: source, Asker: j.asks, Options: options, From: j.from(matched), Start: j.start, End: j.end, StepSeconds: int64(query.StepInterval.Seconds())}
		asked := qbtypes.QueryBuilderQuery[qbtypes.TraceAggregation]{Aggregations: query.Aggregations, GroupBy: query.GroupBy, Order: query.Order, Having: query.Having}
		if requestType == qbtypes.RequestTypeScalar {
			asked.Limit, asked.Offset = query.Limit, query.Offset
		}
		statement, _, err = grouped(ctx, g, asked, requestType)
	case qbtypes.RequestTypeTrace:
		statement, err = j.traces(ctx, source, options, matched)
	default:
		return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "unsupported request type: %s", requestType)
	}
	if err != nil {
		return nil, err
	}
	statement.Warnings = append(statement.Warnings, j.warnings...)
	return statement, nil
}

// part names a question's rows, for the parts after it.
func (j *joining) part(name, sql string) string {
	name = sqlgen.Ident(fmt.Sprintf("%s_%d", name, len(j.parts)))
	j.parts = append(j.parts, name+" as ("+sql+")")
	return name
}

// from is a part as the table of a question.
func (j *joining) from(part string) string {
	return fmt.Sprintf("(with recursive %s select * from %s)", strings.Join(j.parts, ", "), part)
}

// all is every span of the range.
func (j *joining) all() string {
	return fmt.Sprintf("(select * from %s where %s)", j.asks.Table("traces"), strings.Join(sqlgen.Between(j.start, j.end), " and "))
}

// once leaves one row a span.
func once(rows string) string {
	return fmt.Sprintf("select * exclude (place) from (select *, row_number() over (partition by trace_id, span_id) as place from (%s)) where place = 1", rows)
}

// spans names the part of the spans that an expression gives. As ClickHouse's joins do, a direct parent stands once
// for each of its children, and a span of `A && B` once for each span of B in its trace.
func (j *joining) spans(ctx context.Context, expression *qbtypes.TraceOperand) (string, error) {
	if expression == nil {
		return "", errors.NewInvalidInputf(errors.CodeInvalidInput, "expression is nil")
	}
	if expression.QueryRef != nil {
		return j.query(ctx, expression.QueryRef.Name)
	}
	var left, right string
	var err error
	if expression.Left != nil {
		if left, err = j.spans(ctx, expression.Left); err != nil {
			return "", err
		}
	}
	if expression.Right != nil {
		if right, err = j.spans(ctx, expression.Right); err != nil {
			return "", err
		}
	}
	switch *expression.Operator {
	case qbtypes.TraceOperatorDirectDescendant:
		return j.part("parents", fmt.Sprintf("select p.* from %s p join %s c on p.trace_id = c.trace_id and p.span_id = c.parent_span_id", left, right)), nil
	case qbtypes.TraceOperatorIndirectDescendant:
		// The walk up from the spans below, through whatever spans are between, of the traces that have any above.
		up := j.part("up", fmt.Sprintf(`select trace_id, span_id, parent_span_id, 0 as depth from %[1]s where trace_id in (select trace_id from %[2]s)
union all select p.trace_id, p.span_id, p.parent_span_id, up.depth + 1 from (select trace_id, span_id, parent_span_id from %[3]s where trace_id in (select trace_id from %[2]s)) p join %[4]s up on p.trace_id = up.trace_id and p.span_id = up.parent_span_id where up.depth < 100`,
			right, left, j.all(), sqlgen.Ident(fmt.Sprintf("up_%d", len(j.parts)))))
		return j.part("ancestors", once(fmt.Sprintf("select a.* from %s a join (select distinct trace_id, span_id from %s where depth > 0) u on a.trace_id = u.trace_id and a.span_id = u.span_id", left, up))), nil
	case qbtypes.TraceOperatorAnd:
		return j.part("both", fmt.Sprintf("select l.* from %s l join %s r on l.trace_id = r.trace_id", left, right)), nil
	case qbtypes.TraceOperatorOr:
		return j.part("either", once(fmt.Sprintf("select * from %s union all select * from %s", left, right))), nil
	case qbtypes.TraceOperatorNot, qbtypes.TraceOperatorExclude:
		if right == "" {
			left, right = j.all(), left
		}
		return j.part("without", fmt.Sprintf("select * from %s where trace_id not in (select trace_id from %s)", left, right)), nil
	}
	return "", errors.NewInvalidInputf(errors.CodeInvalidInput, "unsupported operator: %s", expression.Operator.StringValue())
}

// query names the part of the spans that meet one query's filter.
func (j *joining) query(ctx context.Context, name string) (string, error) {
	if part, ok := j.named[name]; ok {
		return part, nil
	}
	query, ok := j.operator.Queries[name]
	if !ok {
		return "", errors.NewInvalidInputf(errors.CodeInvalidInput, "query %s not found", name)
	}
	keys, err := j.keysOf(ctx, tracesstatementbuilder.KeySelectors(*query, qbtypes.RequestTypeRaw), conditions(expression(query.Filter), nil))
	if err != nil {
		return "", err
	}
	tracesstatementbuilder.AdjustKeys(keys, query, qbtypes.RequestTypeRaw)
	source, err := j.SourceFor(ctx, query.Filter, j.start)
	if err != nil {
		return "", err
	}
	filter, err := sqlgen.Where(ctx, source, expression(query.Filter), sqlgen.FilterOptions{Query: j.info(ctx, j.orgID, j.start, j.end), Keys: keys, Logger: j.logger})
	if err != nil {
		return "", err
	}
	if filter.SearchesAll {
		return "", errors.NewInvalidInputf(errors.CodeInvalidInput, "function `search` is not supported in trace operator queries").WithSuggestions("use `search` in a regular traces query")
	}
	conds := sqlgen.Between(j.start, j.end)
	if filter.SQL != "" {
		conds = append(conds, filter.SQL)
	}
	j.named[name] = j.part("q", fmt.Sprintf("select * from %s where %s", source.From, strings.Join(conds, " and ")))
	return j.named[name], nil
}

// always are the columns that the list of an operator has whatever was chosen.
var always = []string{"timestamp", "trace_id", "span_id", "name", "duration_nano", "parent_span_id"}

func (j *joining) list(ctx context.Context, source Source, options sqlgen.FilterOptions, matched string, whole bool) (*qbtypes.Statement, error) {
	list := sqlgen.List{Source: source, Asker: j.asks, Options: options, From: j.from(matched), Start: j.start, End: j.end, Order: j.operator.Order, Limit: j.operator.Limit, Offset: j.operator.Offset}
	has := map[string]bool{}
	for _, name := range always {
		has[name] = true
		if name == "timestamp" {
			list.Fields = append(list.Fields, selected(&telemetrytypes.TelemetryFieldKey{Name: name}, name))
			continue
		}
		list.Fields = append(list.Fields, sqlgen.Field{Name: name, SQL: Columns[name].SQL})
	}
	for i := range j.operator.SelectFields {
		field := &j.operator.SelectFields[i]
		if has[field.Name] {
			continue
		}
		made := selected(field, sqlgen.FieldName(i, field.Name))
		if made.Key != nil {
			if _, err := sqlgen.Select(ctx, source, options.Query, field, telemetrytypes.FieldDataTypeUnspecified, options.Keys); err != nil {
				// SigNoz leaves such a field out of the answer.
				j.logger.WarnContext(ctx, "failed to map select field", errors.Attr(err))
				continue
			}
		}
		has[field.Name] = true
		list.Fields = append(list.Fields, made)
	}
	if whole {
		list.Fields = append(list.Fields, contextual...)
	}
	if len(list.Order) == 0 {
		list.Order = []qbtypes.OrderBy{{Direction: qbtypes.OrderDirectionDesc, Key: qbtypes.OrderByKey{TelemetryFieldKey: telemetrytypes.TelemetryFieldKey{Name: "timestamp", FieldContext: telemetrytypes.FieldContextSpan}}}}
	}
	if list.Limit <= 0 {
		list.Limit = defaultLimit
	}
	statement, _, err := list.Statement(ctx)
	return statement, err
}

// traces lists the matched traces by their root spans, with what is asked of these.
func (j *joining) traces(ctx context.Context, source Source, options sqlgen.FilterOptions, matched string) (*qbtypes.Statement, error) {
	var selects, groups []string
	var shape []sqlgen.Out
	var warnings []string
	add := func(sql string, out sqlgen.Out) {
		selects = append(selects, sql+" as "+sqlgen.Ident(out.Name))
		shape = append(shape, out)
	}
	for i := range j.operator.GroupBy {
		key := &j.operator.GroupBy[i].TelemetryFieldKey
		made, err := sqlgen.Select(ctx, source, options.Query, key, telemetrytypes.FieldDataTypeString, options.Keys)
		if err != nil {
			return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "failed to map group by field '%s': %v", key.Name, err)
		}
		warnings = append(warnings, made.Warnings...)
		add(made.SQL, sqlgen.Out{Name: key.Name, Nullable: made.Nullable})
		groups = append(groups, fmt.Sprint(len(selects)))
	}
	for i, aggregation := range j.operator.Aggregations {
		made, err := sqlgen.Aggregate(ctx, source, aggregation.Expression, (j.end-j.start)/querybuilder.NsToSeconds, options)
		if err != nil {
			return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "failed to rewrite aggregation expression '%s': %v", aggregation.Expression, err)
		}
		warnings = append(warnings, made.Warnings...)
		add(made.SQL, sqlgen.Out{Name: fmt.Sprintf("__result_%d", i), Nullable: true})
	}
	add("min(timestamp_ns)", sqlgen.Out{Name: "timestamp", As: sqlgen.AsTime})
	add("min(service_name)", sqlgen.Out{Name: "service.name"})
	add("min(span_name)", sqlgen.Out{Name: "name"})
	add("total", sqlgen.Out{Name: "span_count"})
	add("max(duration_ns)", sqlgen.Out{Name: "duration_nano"})
	add("trace_id", sqlgen.Out{Name: "trace_id"})
	groups = append(groups, "trace_id", "total")

	sql := fmt.Sprintf(`with recursive %[1]s select %[2]s from %[3]s r
join (select trace_id as of_trace, count(*) as total from %[3]s where trace_id in (select trace_id from %[4]s) group by trace_id) s on r.trace_id = s.of_trace
where parent_span_id is null group by %[5]s`, strings.Join(j.parts, ", "), strings.Join(selects, ", "), j.all(), matched, strings.Join(groups, ", "))
	if j.operator.Having != nil && j.operator.Having.Expression != "" {
		having, err := sqlgen.Having(querybuilder.NewHavingExpressionRewriter().RewriteForTraces(j.operator.Having.Expression, j.operator.Aggregations))
		if err != nil {
			return nil, err
		}
		sql = fmt.Sprintf("select * from (%s) where %s", sql, having)
	}
	var orders []string
	for _, order := range j.operator.Order {
		by := ""
		switch order.Key.Name {
		case qbtypes.OrderByTraceDuration.StringValue():
			by = "duration_nano"
		case qbtypes.OrderBySpanCount.StringValue():
			by = "span_count"
		case "timestamp":
			by = "timestamp"
		default:
			for i, aggregation := range j.operator.Aggregations {
				if name := fmt.Sprintf("__result_%d", i); order.Key.Name == aggregation.Alias || order.Key.Name == name {
					by = name
					break
				}
			}
		}
		if by != "" {
			term, err := sqlgen.OrderTerm(sqlgen.Ident(by), order.Direction)
			if err != nil {
				return nil, err
			}
			orders = append(orders, term)
		}
	}
	if len(orders) == 0 {
		orders = append(orders, `"duration_nano" desc`)
	}
	sql += " order by " + strings.Join(orders, ", ")
	if j.operator.Limit > 0 {
		sql += fmt.Sprintf(" limit %d", j.operator.Limit)
	}
	if j.operator.Offset > 0 {
		sql += fmt.Sprintf(" offset %d", j.operator.Offset)
	}
	return &qbtypes.Statement{Query: sqlgen.Seal(sql, shape), Warnings: warnings}, nil
}
