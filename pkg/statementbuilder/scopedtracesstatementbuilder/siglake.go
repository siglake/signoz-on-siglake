package scopedtracesstatementbuilder

import (
	"context"
	"fmt"
	"slices"
	"strings"

	chparser "github.com/AfterShip/clickhouse-sql-parser/parser"
	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/factory"
	"github.com/SigNoz/signoz/pkg/flagger"
	"github.com/SigNoz/signoz/pkg/querybuilder"
	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	"github.com/SigNoz/signoz/pkg/siglake/store"
	siglaketraces "github.com/SigNoz/signoz/pkg/siglake/traces"
	"github.com/SigNoz/signoz/pkg/telemetryschema/tracestelemetryschema"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
	"github.com/SigNoz/signoz/pkg/valuer"
	qbvariables "github.com/SigNoz/signoz/pkg/variables"
)

// inSiglake is the scoped trace builder where the spans are in Siglake. What may be asked, and how what may not is
// refused, is the embedded builder's to say. The questions are written here.
type inSiglake struct {
	*scopedTraceStatementBuilder
	asks  store.Store
	spans *siglaketraces.Builder
}

func InSiglake(settings factory.ProviderSettings, asks store.Store, metadata telemetrytypes.MetadataStore, scope TraceScope, spans *siglaketraces.Builder, fl flagger.Flagger) qbtypes.StatementBuilder[qbtypes.TraceAggregation] {
	own := NewScopedTraceStatementBuilder(settings, metadata, tracestelemetryschema.NewStorage(nil), scope, spans, fl)
	return &inSiglake{own.(*scopedTraceStatementBuilder), asks, spans}
}

type traceQuery = qbtypes.QueryBuilderQuery[qbtypes.TraceAggregation]

func (b *inSiglake) Build(ctx context.Context, orgID valuer.UUID, start, end uint64, requestType qbtypes.RequestType, query traceQuery, variables map[string]qbtypes.VariableItem) (*qbtypes.Statement, error) {
	switch requestType {
	case qbtypes.RequestTypeTrace:
		return b.list(ctx, orgID, start, end, query, variables)
	case qbtypes.RequestTypeRaw:
		if err := b.validateRawOrderKeys(query); err != nil {
			return nil, err
		}
		return b.ofSpans(ctx, orgID, start, end, requestType, query, variables)
	case qbtypes.RequestTypeScalar, qbtypes.RequestTypeTimeSeries:
		aggregations, err := b.classifyAggregations(query.Aggregations)
		if err != nil {
			return nil, err
		}
		if err := b.validateGroupBy(query); err != nil {
			return nil, err
		}
		if len(aggregations) == 0 {
			return b.ofSpans(ctx, orgID, start, end, requestType, query, variables)
		}
		return b.ofTraces(ctx, orgID, start, end, requestType, query, variables, aggregations)
	}
	return nil, ErrUnsupportedRequestType
}

// scoped is a question in the making: its range, and what its filter and the scope ask of a span.
type scoped struct {
	b         *inSiglake
	source    siglaketraces.Source
	options   sqlgen.FilterOptions
	variables map[string]qbtypes.VariableItem
	// within holds for every span that is looked at: the time, and the filter's terms on a span's resource.
	within []string
	// mask is that a span is in the scope, span the filter's other terms, empty without any.
	mask, span string
	// ofTrace is the part of the filter that is about a trace's own columns.
	ofTrace  string
	warnings []string
	url      string
}

func (b *inSiglake) scoped(ctx context.Context, orgID valuer.UUID, start, end uint64, query traceQuery, variables map[string]qbtypes.VariableItem) (*scoped, error) {
	start, end = querybuilder.ToNanoSecs(start), querybuilder.ToNanoSecs(end)
	filter := ""
	if query.Filter != nil {
		filter = query.Filter.Expression
	}
	keys, err := b.fetchKeys(ctx, orgID, append(spanFilterSelectors(filter), groupBySelectors(query.GroupBy)...)...)
	if err != nil {
		return nil, err
	}
	s := &scoped{b: b, variables: variables, within: sqlgen.Between(start, end)}
	s.options = sqlgen.FilterOptions{Query: querybuilder.NewQueryInfo(ctx, orgID, b.fl, telemetrytypes.SignalTraces, nil, start, end), Keys: keys, Variables: variables, Logger: b.logger}
	if s.source, err = b.spans.SourceFor(ctx, query.Filter, start); err != nil {
		return nil, err
	}
	in := make([]string, len(b.scope.FieldKeys))
	for i, key := range b.scope.FieldKeys {
		if in[i], err = sqlgen.Exists(ctx, s.source, s.options.Query, key, keys); err != nil {
			return nil, err
		}
	}
	s.mask = "(" + strings.Join(in, " or ") + ")"
	if strings.TrimSpace(filter) == "" {
		return s, nil
	}

	options := s.options
	options.Terms = sqlgen.ResourceTerms
	resource, err := sqlgen.Where(ctx, s.source, filter, options)
	if err != nil {
		return nil, err
	}
	if resource.SQL != "" {
		s.within = append(s.within, resource.SQL)
	}
	ofSpan, ofTrace, err := querybuilder.SplitFilterForAggregates(filter, b.aggregateAliasSet())
	if err != nil {
		return nil, err
	}
	s.ofTrace = ofTrace
	options.Terms = sqlgen.OtherTerms
	span, err := sqlgen.Where(ctx, s.source, strings.TrimSpace(ofSpan), options)
	if err != nil {
		return nil, err
	}
	if span.SearchesAll {
		return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "function `search` is not supported in trace-scoped queries").WithSuggestions("use `search` in a regular traces query")
	}
	s.span, s.warnings, s.url = span.SQL, span.Warnings, span.WarningsDocURL
	return s, nil
}

// traceSQL is a column of a trace, made of its spans.
type traceSQL struct {
	sql      string
	nullable bool
	as       string
}

// stored is the order in which SigNoz's table has its spans, of which ClickHouse's any() takes the first that it meets.
const stored = "timestamp_ns / 1800000000000, service_name, (status_code = 2), span_name, timestamp_ns, span_id"

// column writes a column of the scope. They are known by name: how the scope says that they are made is ClickHouse's SQL.
func (s *scoped) column(ctx context.Context, c TraceColumn) (traceSQL, error) {
	var texts, numbers []sqlgen.Selected
	var held []string
	for _, key := range c.Expr.keys {
		if known := s.options.Keys[key.Name]; len(known) > 0 {
			key = known[0]
		}
		text, err := sqlgen.Select(ctx, s.source, s.options.Query, key, telemetrytypes.FieldDataTypeString, s.options.Keys)
		if err != nil {
			return traceSQL{}, err
		}
		number, err := sqlgen.Select(ctx, s.source, s.options.Query, key, telemetrytypes.FieldDataTypeFloat64, s.options.Keys)
		if err != nil {
			return traceSQL{}, err
		}
		exists, err := sqlgen.Exists(ctx, s.source, s.options.Query, key, s.options.Keys)
		if err != nil {
			return traceSQL{}, err
		}
		texts, numbers, held = append(texts, text), append(numbers, number), append(held, exists)
	}
	switch c.Alias {
	case "start_time":
		return traceSQL{sql: "min(timestamp_ns)", as: sqlgen.AsTime}, nil
	case "end_time":
		return traceSQL{sql: "max(timestamp_ns)", as: sqlgen.AsTime}, nil
	case "trace_duration_nano":
		return traceSQL{sql: "max(timestamp_ns + duration_ns) - min(timestamp_ns)"}, nil
	case "span_count":
		return traceSQL{sql: "count(*)"}, nil
	case "root_span_name":
		return traceSQL{sql: fmt.Sprintf("coalesce(first_value(span_name order by %s) filter (where parent_span_id is null), '')", stored)}, nil
	case "service.name":
		return traceSQL{sql: fmt.Sprintf("first_value(%s order by %s) filter (where %s)", texts[0].SQL, stored, held[0]), nullable: true}, nil
	case "llm_call_count", "tool_call_count":
		return traceSQL{sql: fmt.Sprintf("count(*) filter (where %s)", held[0])}, nil
	case "distinct_tool_count":
		return traceSQL{sql: fmt.Sprintf("count(distinct %s)", texts[0].SQL)}, nil
	case "input_tokens", "output_tokens", "estimated_total_cost":
		return traceSQL{sql: fmt.Sprintf("sum(%s)", numbers[0].SQL), nullable: true}, nil
	case "total_tokens":
		sums := make([]string, len(numbers))
		for i, number := range numbers {
			sums[i] = fmt.Sprintf("coalesce(sum(%s), 0.0)", number.SQL)
		}
		return traceSQL{sql: strings.Join(sums, " + ")}, nil
	case "max_llm_duration_nano":
		return traceSQL{sql: fmt.Sprintf("coalesce(max(duration_ns) filter (where %s), 0)", held[0])}, nil
	case "error_count":
		return traceSQL{sql: "count(*) filter (where status_code = 2)"}, nil
	case "last_activity_time":
		return traceSQL{sql: fmt.Sprintf("max(timestamp_ns) filter (where %s)", s.mask), as: sqlgen.AsTime}, nil
	case "input":
		return traceSQL{sql: fmt.Sprintf("first_value(%s order by timestamp_ns, span_id) filter (where %s)", texts[0].SQL, held[0]), nullable: true}, nil
	case "output":
		return traceSQL{sql: fmt.Sprintf("last_value(%s order by timestamp_ns, span_id) filter (where %s)", texts[0].SQL, held[0]), nullable: true}, nil
	}
	return traceSQL{}, sqlgen.Unsupportedf("the column %q of a trace", c.Alias)
}

// selects writes the columns of the names for a select list, and says which of them can be without a value.
func (s *scoped) selects(ctx context.Context, names map[string]struct{}) (list []string, nullable map[string]bool, err error) {
	nullable = map[string]bool{}
	for _, c := range s.b.scope.Columns {
		if _, asked := names[c.Alias]; !asked {
			continue
		}
		made, err := s.column(ctx, c)
		if err != nil {
			return nil, nil, err
		}
		list = append(list, made.sql+" as "+sqlgen.Ident(c.Alias))
		nullable[c.Alias] = made.nullable
	}
	return list, nullable, nil
}

// ofColumns are the columns of a trace to a filter. A condition on a missing value is not met and neither is its
// opposite, as in SQL.
type ofColumns struct{}

func (ofColumns) Column(_ qbtypes.QueryInfo, key *telemetrytypes.TelemetryFieldKey) (sqlgen.Column, error) {
	return sqlgen.Column{Kind: sqlgen.Number, SQL: sqlgen.Ident(key.Name), Always: true}, nil
}

func (ofColumns) Own(qbtypes.QueryInfo, *telemetrytypes.LogicalField, qbtypes.FilterOperator, any) (string, bool, error) {
	return "", false, nil
}

func (ofColumns) Fallback(context.Context, qbtypes.QueryInfo, *telemetrytypes.TelemetryFieldKey, qbtypes.FilterOperator, any) ([]*telemetrytypes.LogicalField, error) {
	return nil, nil
}

func (ofColumns) Traits() qbtypes.Traits { return qbtypes.Traits{} }

// having makes a filter on a trace's columns a condition, and names the columns that it reads. The condition is empty
// when a variable for "all" leaves nothing of the filter.
func (s *scoped) having(ctx context.Context, expression string) (string, map[string]struct{}, error) {
	checked, err := s.b.resolveTraceHaving(ctx, expression, s.variables, nil)
	if err != nil || checked == nil {
		return "", nil, err
	}
	if len(s.variables) > 0 {
		if expression, err = qbvariables.ReplaceVariablesInExpression(expression, s.variables); err != nil {
			return "", nil, err
		}
	}
	keys := map[string][]*telemetrytypes.TelemetryFieldKey{}
	for name := range checked.used {
		keys[name] = []*telemetrytypes.TelemetryFieldKey{{Name: name, FieldContext: telemetrytypes.FieldContextTrace}}
	}
	made, err := sqlgen.Where(ctx, ofColumns{}, expression, sqlgen.FilterOptions{Query: qbtypes.QueryInfo{Signal: telemetrytypes.SignalTraces}, Keys: keys, Variables: s.variables, Logger: s.b.logger})
	return made.SQL, checked.used, err
}

// qualified asks for the traces whose columns, of their spans in the scope and the range, meet the filter. Empty when
// there is nothing to meet.
func (s *scoped) qualified(ctx context.Context) (string, error) {
	if strings.TrimSpace(s.ofTrace) == "" {
		return "", nil
	}
	having, used, err := s.having(ctx, s.ofTrace)
	if err != nil || having == "" {
		return "", err
	}
	columns, _, err := s.selects(ctx, used)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("trace_id in (select trace_id from (select %s from %s where %s group by trace_id) where %s)",
		strings.Join(append([]string{"trace_id"}, columns...), ", "), s.source.From, strings.Join(append(slices.Clone(s.within), s.mask), " and "), having), nil
}

// ofSpans answers what is asked about the spans themselves: those in the scope, of the traces that qualify.
func (b *inSiglake) ofSpans(ctx context.Context, orgID valuer.UUID, start, end uint64, requestType qbtypes.RequestType, query traceQuery, variables map[string]qbtypes.VariableItem) (*qbtypes.Statement, error) {
	ofSpan, ofTrace := "", ""
	if query.Filter != nil && strings.TrimSpace(query.Filter.Expression) != "" {
		var err error
		if ofSpan, ofTrace, err = querybuilder.SplitFilterForAggregates(query.Filter.Expression, b.aggregateAliasSet()); err != nil {
			return nil, err
		}
	}
	gated := query
	gated.Filter = &qbtypes.Filter{Expression: b.scope.FilterExpression}
	if strings.TrimSpace(ofSpan) != "" {
		gated.Filter.Expression = fmt.Sprintf("(%s) AND (%s)", b.scope.FilterExpression, ofSpan)
	}
	if strings.TrimSpace(ofTrace) == "" {
		return b.spans.Build(ctx, orgID, start, end, requestType, gated, variables)
	}
	// The span's part is read twice, here for its terms on the resource alone: a search in it is the spans' builder's.
	alone := query
	alone.Filter = &qbtypes.Filter{Expression: ofTrace}
	s, err := b.scoped(ctx, orgID, start, end, alone, variables)
	if err != nil {
		return nil, err
	}
	options := s.options
	if options.Keys, err = b.fetchKeys(ctx, orgID, spanFilterSelectors(query.Filter.Expression)...); err != nil {
		return nil, err
	}
	options.Terms = sqlgen.ResourceTerms
	resource, err := sqlgen.Where(ctx, s.source, query.Filter.Expression, options)
	if err != nil {
		return nil, err
	}
	if resource.SQL != "" {
		s.within = append(s.within, resource.SQL)
	}
	qualified, err := s.qualified(ctx)
	if err != nil {
		return nil, err
	}
	if qualified == "" {
		return b.spans.Build(ctx, orgID, start, end, requestType, gated, variables)
	}
	return b.spans.BuildAmong(ctx, orgID, start, end, requestType, gated, variables, qualified)
}

const defaultTraces = 100

// list gives the traces that have a span in the scope and one that meets the filter, each with the scope's columns. Which
// traces they are, and their order among the others, is asked of the spans in the range, first. Their columns are then
// of all their spans.
func (b *inSiglake) list(ctx context.Context, orgID valuer.UUID, start, end uint64, query traceQuery, variables map[string]qbtypes.VariableItem) (*qbtypes.Statement, error) {
	s, err := b.scoped(ctx, orgID, start, end, query, variables)
	if err != nil {
		return nil, err
	}
	names := make([]resolvedColumn, len(b.scope.Columns))
	all := map[string]struct{}{}
	for i, c := range b.scope.Columns {
		names[i] = resolvedColumn{alias: c.Alias, orderable: c.Orderable}
		all[c.Alias] = struct{}{}
	}
	orders, err := b.resolveListOrders(query.Order, names)
	if err != nil {
		return nil, err
	}
	ofTrace := s.ofTrace
	if query.Having != nil && strings.TrimSpace(query.Having.Expression) != "" {
		if ofTrace != "" {
			ofTrace = fmt.Sprintf("(%s) AND (%s)", ofTrace, query.Having.Expression)
		} else {
			ofTrace = query.Having.Expression
		}
	}
	having, used, err := s.having(ctx, ofTrace)
	if err != nil {
		return nil, err
	}

	columns, _, err := s.selects(ctx, neededMatchedAliases(orders, &traceHaving{used: used}))
	if err != nil {
		return nil, err
	}
	columns = append([]string{"trace_id"}, columns...)
	looked := s.mask
	var met []string
	if s.span != "" {
		looked = fmt.Sprintf("(%s or %s)", s.mask, s.span)
		columns = append(columns, fmt.Sprintf("count(*) filter (where %s) as spans_in_scope", s.mask), fmt.Sprintf("count(*) filter (where %s) as spans_met", s.span))
		met = append(met, "spans_in_scope > 0", "spans_met > 0")
	}
	if having != "" {
		met = append(met, having)
	}
	matched := fmt.Sprintf("select %s from %s where %s group by trace_id", strings.Join(columns, ", "), s.source.From, strings.Join(append(slices.Clone(s.within), looked), " and "))
	if len(met) > 0 {
		matched = fmt.Sprintf("select * from (%s) where %s", matched, strings.Join(met, " and "))
	}
	order := make([]string, 0, len(orders)+1)
	for _, by := range orders {
		order = append(order, fmt.Sprintf("%s %s nulls last", sqlgen.Ident(by.alias), by.direction))
	}
	order = append(order, "trace_id desc")
	limit := query.Limit
	if limit <= 0 {
		limit = defaultTraces
	}
	ids, err := b.ids(ctx, fmt.Sprintf("select trace_id from (%s) order by %s limit %d offset %d", matched, strings.Join(order, ", "), limit, max(query.Offset, 0)))
	if err != nil {
		return nil, err
	}

	these, _ := siglaketraces.Columns["trace_id"].Among(ids)
	columns, shape := []string{"trace_id"}, []sqlgen.Out{{Name: "trace_id"}}
	for _, c := range b.scope.Columns {
		made, err := s.column(ctx, c)
		if err != nil {
			return nil, err
		}
		columns = append(columns, made.sql+" as "+sqlgen.Ident(c.Alias))
		shape = append(shape, sqlgen.Out{Name: c.Alias, Nullable: made.nullable, As: made.as})
	}
	sql := fmt.Sprintf("select %s from %s where %s group by trace_id order by %s", strings.Join(columns, ", "), s.source.From, these, strings.Join(order, ", "))
	return &qbtypes.Statement{Query: sqlgen.Seal(sql, shape), Warnings: s.warnings, WarningsDocURL: s.url}, nil
}

func (b *inSiglake) ids(ctx context.Context, sql string) ([]any, error) {
	asked, err := b.asks.Ask(ctx, sql)
	if err != nil {
		return nil, err
	}
	defer asked.Close()
	var ids []any
	for asked.Next() {
		var id string
		if err := asked.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, asked.Err()
}

// ofTraces aggregates over traces: a row for each trace, or for each trace, step and group, and the aggregations over
// these.
func (b *inSiglake) ofTraces(ctx context.Context, orgID valuer.UUID, start, end uint64, requestType qbtypes.RequestType, query traceQuery, variables map[string]qbtypes.VariableItem, aggregations []traceAggregation) (*qbtypes.Statement, error) {
	s, err := b.scoped(ctx, orgID, start, end, query, variables)
	if err != nil {
		return nil, err
	}
	conds := append(slices.Clone(s.within), s.mask)
	if s.span != "" {
		conds = append(conds, s.span)
	}
	qualified, err := s.qualified(ctx)
	if err != nil {
		return nil, err
	}
	if qualified != "" {
		conds = append(conds, qualified)
	}

	groups := make([]sqlgen.Selected, len(query.GroupBy))
	keys := make([]string, len(query.GroupBy))
	for i := range query.GroupBy {
		selected, err := sqlgen.Select(ctx, s.source, s.options.Query, &query.GroupBy[i].TelemetryFieldKey, telemetrytypes.FieldDataTypeString, s.options.Keys)
		if err != nil {
			return nil, err
		}
		s.warnings = append(s.warnings, selected.Warnings...)
		keys[i] = fmt.Sprintf("%s as g%d", selected.SQL, i)
		groups[i] = sqlgen.Selected{SQL: fmt.Sprintf("g%d", i), Nullable: selected.Nullable}
	}
	used := map[string]struct{}{}
	for _, aggregation := range aggregations {
		for name := range aggregation.used {
			used[name] = struct{}{}
		}
	}
	if _, asked := used["last_activity_time"]; asked {
		return nil, sqlgen.Unsupportedf("an aggregation of `trace.last_activity_time`")
	}
	columns, nullable, err := s.selects(ctx, used)
	if err != nil {
		return nil, err
	}
	results := make([]overTraces, len(aggregations))
	for i := range query.Aggregations {
		if results[i], err = aggregateTraces(query.Aggregations[i].Expression, b.orderableColumnSet(), nullable); err != nil {
			return nil, err
		}
	}
	// The rows of a trace carry the time of its first span in the step.
	rows := func(by ...string) string {
		by = append(append([]string{"trace_id"}, by...), keys...)
		place := make([]string, len(by))
		for i := range by {
			place[i] = fmt.Sprint(i + 1)
		}
		selects := append(append(by, "min(timestamp) as timestamp", "min(timestamp_ns) as timestamp_ns"), columns...)
		return fmt.Sprintf("(select %s from %s where %s group by %s)", strings.Join(selects, ", "), s.source.From, strings.Join(conds, " and "), strings.Join(place, ", "))
	}

	g := &sqlgen.Grouped{
		Asker: b.asks, From: rows(), Start: querybuilder.ToNanoSecs(start), End: querybuilder.ToNanoSecs(end),
		GroupBy: query.GroupBy, Order: query.Order, Limit: query.Limit, Offset: query.Offset, StepSeconds: int64(query.StepInterval.Seconds()),
		Made: func(rateInterval uint64) ([]sqlgen.Selected, []string) {
			made := make([]string, len(results))
			for i, result := range results {
				made[i] = result.calls.Written(result.expression, max(rateInterval, 1))
			}
			return groups, made
		},
	}
	for _, aggregation := range query.Aggregations {
		g.Aggregations = append(g.Aggregations, sqlgen.Aggregation{Expression: aggregation.Expression, Alias: aggregation.Alias})
	}
	if query.Having != nil && strings.TrimSpace(query.Having.Expression) != "" {
		if g.Having, err = querybuilder.NewHavingExpressionRewriter().RewriteForTraces(query.Having.Expression, query.Aggregations); err != nil {
			return nil, err
		}
	}
	var statement *qbtypes.Statement
	if requestType == qbtypes.RequestTypeTimeSeries {
		g.Whole, g.From = g.From, rows(sqlgen.Bin(g.StepSeconds)+" as step")
		statement, _, err = g.Series(ctx)
	} else {
		statement, _, err = g.Table(ctx)
	}
	if err != nil {
		return nil, err
	}
	statement.Warnings, statement.WarningsDocURL = s.warnings, s.url
	return statement, nil
}

// overTraces is an aggregation over the columns of traces, with its calls taken out.
type overTraces struct {
	expression string
	calls      *sqlgen.Calls
}

// aggregateTraces writes an aggregation that classifyAggregations has let pass.
func aggregateTraces(expression string, columns map[string]struct{}, nullable map[string]bool) (overTraces, error) {
	statements, err := chparser.NewParser("SELECT " + expression).ParseStmts()
	if err != nil {
		return overTraces{}, errors.WrapInvalidInputf(err, errors.CodeInvalidInput, "failed to parse aggregation expression %q", expression)
	}
	item := statements[0].(*chparser.SelectQuery).SelectItems[0]
	v := &overTracesVisitor{traceAggVisitor: traceAggVisitor{traceCols: columns, used: map[string]struct{}{}}, nullable: nullable}
	if err := item.Accept(v); err != nil {
		return overTraces{}, err
	}
	return overTraces{chparser.Format(item), &v.calls}, nil
}

// overTracesVisitor is traceAggVisitor with a mark in the place of each column, and each call written as DataFusion has it.
type overTracesVisitor struct {
	traceAggVisitor
	nullable map[string]bool
	calls    sqlgen.Calls
	columns  []string
}

func (v *overTracesVisitor) mark(column string) string {
	v.columns = append(v.columns, column)
	return fmt.Sprintf("siglake_column_%d_", len(v.columns)-1)
}

func (v *overTracesVisitor) VisitPath(p *chparser.Path) error {
	if err := v.traceAggVisitor.VisitPath(p); err != nil || len(p.Fields) != 1 {
		return err
	}
	p.Fields[0].Name = v.mark(p.Fields[0].Name)
	return nil
}

func (v *overTracesVisitor) VisitIdent(i *chparser.Ident) error {
	before := i.Name
	if err := v.traceAggVisitor.VisitIdent(i); err != nil || i.Name == before {
		return err
	}
	i.Name, i.QuoteType = v.mark(i.Name), chparser.Unquoted
	return nil
}

func (v *overTracesVisitor) VisitFunctionExpr(fn *chparser.FunctionExpr) error {
	name := strings.ToLower(fn.Name.Name)
	function, ok := querybuilder.AggreFuncMap[valuer.NewString(name)]
	if !ok || function.FuncCombinator {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "unrecognized function: %s", name)
	}
	var values []sqlgen.Selected
	if fn.Params != nil && fn.Params.Items != nil {
		if fn.Params.Items.HasDistinct && name == "count" {
			function = querybuilder.AggrFuncCountDistinct
		}
		for _, item := range fn.Params.Items.Items {
			text := chparser.Format(item)
			if text == "*" {
				continue
			}
			value := sqlgen.Selected{SQL: text}
			for i := len(v.columns) - 1; i >= 0; i-- {
				mark := fmt.Sprintf("siglake_column_%d_", i)
				if !strings.Contains(value.SQL, mark) {
					continue
				}
				read := "trace_id"
				if v.columns[i] != "trace_id" {
					read = fmt.Sprintf("cast(%s as double)", sqlgen.Ident(v.columns[i]))
				}
				value.SQL = strings.ReplaceAll(value.SQL, mark, read)
				value.Nullable = value.Nullable || v.nullable[v.columns[i]]
			}
			values = append(values, value)
		}
	}
	if len(values) == 0 && function.Numeric {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid number of arguments for %q: 0", name)
	}
	sql, err := sqlgen.Call(name, function, values, "")
	if err != nil {
		return err
	}
	v.calls.Put(fn, sql, function.Rate)
	return nil
}
