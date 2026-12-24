package traces

import (
	"context"
	"fmt"
	"log/slog"
	"regexp"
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

// Builder answers questions about spans. It is a statement builder, and what the builder of the scoped traces is made with.
type Builder struct {
	logger   *slog.Logger
	asks     store.Store
	metadata telemetrytypes.MetadataStore
	flagger  flagger.Flagger
	// searched is how many spans a search of all their parts may look through.
	searched int64
}

var _ qbtypes.StatementBuilder[qbtypes.TraceAggregation] = (*Builder)(nil)

func NewStatementBuilder(settings factory.ProviderSettings, asks store.Store, metadata telemetrytypes.MetadataStore, fl flagger.Flagger, searched int64) *Builder {
	b := newBuilder(settings, asks, metadata, fl)
	b.searched = searched
	return b
}

func newBuilder(settings factory.ProviderSettings, asks store.Store, metadata telemetrytypes.MetadataStore, fl flagger.Flagger) *Builder {
	return &Builder{logger: factory.NewScopedProviderSettings(settings, "github.com/SigNoz/signoz/pkg/siglake/traces").Logger(), asks: asks, metadata: metadata, flagger: fl}
}

type query = qbtypes.QueryBuilderQuery[qbtypes.TraceAggregation]

// keys are what the names are that a question about the spans from start to end, in nanoseconds, has, and what is to be said
// beside its answer.
func (b *Builder) keys(ctx context.Context, orgID valuer.UUID, start, end uint64, selectors []*telemetrytypes.FieldKeySelector, conditions ...string) (keys map[string][]*telemetrytypes.TelemetryFieldKey, warnings []string, err error) {
	return sqlgen.Keys(ctx, b.metadata, orgID, querybuilder.ExpandKeySelectorsForFamilies(ctx, orgID, b.flagger, sqlgen.Within(selectors, start, end)), conditions...)
}

func (b *Builder) info(ctx context.Context, orgID valuer.UUID, start, end uint64) qbtypes.QueryInfo {
	return querybuilder.NewQueryInfo(ctx, orgID, b.flagger, telemetrytypes.SignalTraces, nil, start, end)
}

// SourceFor is the table to the conditions of a filter, for which the entry points are looked for when it asks for them.
func (b *Builder) SourceFor(ctx context.Context, filter *qbtypes.Filter, start uint64) (Source, error) {
	source := Source{From: b.asks.Table("traces")}
	if filter != nil && AsksEntryPoint(filter.Expression) {
		operations, err := OperationsOf(b.asks).Since(ctx, start)
		if err != nil {
			return source, err
		}
		source.EntryPoint = Among(operations)
	}
	return source, nil
}

func expression(filter *qbtypes.Filter) string {
	if filter == nil {
		return ""
	}
	return filter.Expression
}

func conditions(filter string, aggregations []qbtypes.TraceAggregation) []string {
	expressions := make([]string, len(aggregations))
	for i, aggregation := range aggregations {
		expressions[i] = aggregation.Expression
	}
	return sqlgen.Conditions(filter, expressions...)
}

func (b *Builder) Build(ctx context.Context, orgID valuer.UUID, start, end uint64, requestType qbtypes.RequestType, query query, variables map[string]qbtypes.VariableItem) (*qbtypes.Statement, error) {
	return b.BuildAmong(ctx, orgID, start, end, requestType, query, variables)
}

// BuildAmong answers a question about the spans that meet the filter and the conditions.
func (b *Builder) BuildAmong(ctx context.Context, orgID valuer.UUID, start, end uint64, requestType qbtypes.RequestType, query query, variables map[string]qbtypes.VariableItem, conds ...string) (*qbtypes.Statement, error) {
	start, end = querybuilder.ToNanoSecs(start), querybuilder.ToNanoSecs(end)
	whole := false
	if requestType == qbtypes.RequestTypeRaw {
		whole = len(query.SelectFields) == 0
		query = tracesstatementbuilder.ExpandSelectFields(query)
	}
	keys, warnings, err := b.keys(ctx, orgID, start, end, tracesstatementbuilder.KeySelectors(query, requestType), conditions(expression(query.Filter), query.Aggregations)...)
	if err != nil {
		return nil, err
	}
	tracesstatementbuilder.AdjustKeys(keys, &query, requestType)
	source, err := b.SourceFor(ctx, query.Filter, start)
	if err != nil {
		return nil, err
	}
	options := sqlgen.FilterOptions{Query: b.info(ctx, orgID, start, end), Keys: keys, Variables: variables, Logger: b.logger}

	var statement *qbtypes.Statement
	var filter sqlgen.Filter
	switch requestType {
	case qbtypes.RequestTypeRaw:
		list := sqlgen.List{Source: source, Asker: b.asks, Options: options, From: source.From, Where: conds, Start: start, End: end, Filter: expression(query.Filter), Order: query.Order, Limit: query.Limit, Offset: query.Offset}
		for i := range query.SelectFields {
			field := &query.SelectFields[i]
			list.Fields = append(list.Fields, selected(field, sqlgen.FieldName(i, field.Name)))
		}
		if whole {
			list.Fields = append(list.Fields, contextual...)
		}
		if list.Limit <= 0 {
			list.Limit = defaultLimit
		}
		statement, filter, err = list.Statement(ctx)
	case qbtypes.RequestTypeTimeSeries, qbtypes.RequestTypeScalar, qbtypes.RequestTypeHeatmap, qbtypes.RequestTypeDistribution:
		g := &sqlgen.Grouped{Source: source, Asker: b.asks, Options: options, From: source.From, Where: conds, Start: start, End: end, StepSeconds: int64(query.StepInterval.Seconds())}
		statement, filter, err = grouped(ctx, g, query, requestType)
	case qbtypes.RequestTypeTrace:
		statement, filter, err = b.traces(ctx, source, options, query, start, end)
	default:
		return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "unsupported request type: %s", requestType)
	}
	if err != nil {
		return nil, err
	}
	if filter.SearchesAll {
		if err := sqlgen.SearchedRows(ctx, b.asks, source, source.From, start, end, query.Filter.Expression, options, b.searched); err != nil {
			return nil, err
		}
		statement.Warnings = append(statement.Warnings, querybuilder.SearchWarning)
	}
	statement.Warnings = append(statement.Warnings, warnings...)
	return statement, nil
}

const defaultLimit = 100

var (
	ofTime   = regexp.MustCompile(`(?i)^\s*(\w+)\(\s*(?:span\.)?timestamp\s*\)\s*$`)
	ofTimeIf = regexp.MustCompile(`(?i)^\s*(min|max|avg|p\d+)If\(\s*(?:span\.)?timestamp\s*,`)
)

// momentOf is the aggregation of a span's time in a table, empty for any other. The time is a date in ClickHouse, so the
// first, the last, the middle one and the like are dates, and what makes no time of times is an error there.
func momentOf(expression string, start uint64) (string, error) {
	if ofTimeIf.MatchString(expression) {
		return "", sqlgen.Unsupportedf("the first, last or middle time of the spans that meet a condition: put the condition in the filter")
	}
	of := ofTime.FindStringSubmatch(expression)
	if of == nil {
		return "", nil
	}
	name := strings.ToLower(of[1])
	function := querybuilder.AggreFuncMap[valuer.NewString(name)]
	_, level, quantile := strings.Cut(function.FuncName, "quantile(")
	switch {
	case name == "min" || name == "max":
		return fmt.Sprintf("coalesce(%s(timestamp_ns), 0)", name), nil
	case (name == "avg" || quantile) && !function.Rate:
		// Counted from the start, so that a decimal has room for the nanoseconds.
		since := fmt.Sprintf("cast(timestamp_ns - %d as double)", start)
		sql := fmt.Sprintf("avg(%s)", since)
		if quantile {
			sql = sqlgen.Percentile(strings.TrimSuffix(level, ")"), since, "")
		}
		return fmt.Sprintf("coalesce(%d + cast(round(%s) as bigint), 0)", start, sql), nil
	case name == "sum" || function.Rate && name != "rate":
		return "", errors.NewInvalidInputf(errors.CodeInvalidInput, "%s of a span's time is not a time", name)
	}
	return "", nil
}

// selected is a field of a list. Three of them are of a form that SigNoz makes when it writes a span.
func selected(key *telemetrytypes.TelemetryFieldKey, name string) sqlgen.Field {
	if key.FieldContext == telemetrytypes.FieldContextSpan || key.FieldContext == telemetrytypes.FieldContextUnspecified {
		switch key.Name {
		case "timestamp":
			return sqlgen.Field{Name: name, SQL: "timestamp_ns", As: sqlgen.AsTime}
		case "events":
			return sqlgen.Field{Name: name, SQL: "events", As: sqlgen.AsEvents}
		case "links", "references":
			return sqlgen.Field{Name: name, SQL: sqlgen.Several("trace_id", "parent_span_id", "links"), As: sqlgen.AsLinks, From: 3}
		}
	}
	return sqlgen.Field{Key: key, Name: name}
}

// contextual is what a list without chosen fields shows beside the columns: the attributes, under the names that
// SigNoz's reader of answers merges.
var contextual = []sqlgen.Field{
	{Name: "attributes_string", SQL: own.Maps()[0]},
	{Name: "attributes_number", SQL: sqlgen.Several(own.Maps()[1:3]...), As: sqlgen.AsNumbers, From: 2},
	{Name: "attributes_bool", SQL: own.Maps()[3]},
	{Name: "resources_string", SQL: sqlgen.Several(resource.Maps()...), As: sqlgen.AsTexts, From: 4},
	{Name: "scope", SQL: sqlgen.Several(append([]string{"scope_name", "scope_version"}, scope.Maps()...)...), As: sqlgen.AsScope, From: 6},
}

func grouped(ctx context.Context, g *sqlgen.Grouped, query query, requestType qbtypes.RequestType) (*qbtypes.Statement, sqlgen.Filter, error) {
	none := sqlgen.Filter{}
	if requestType == qbtypes.RequestTypeHeatmap || requestType == qbtypes.RequestTypeDistribution {
		field, counted, err := qbtypes.HeatmapCountQuery(query)
		if err != nil {
			return nil, none, err
		}
		absent, err := sqlgen.MayBeAbsent(ctx, g.Source, g.Options.Query, field, g.Options.Keys)
		if err != nil {
			return nil, none, err
		}
		if absent {
			counted = qbtypes.RequireHeatmapField(counted, *field)
		}
		query, g.Heatmap, g.BucketOptions = counted, field, counted.BucketOptions
	}
	for _, aggregation := range query.Aggregations {
		asked := sqlgen.Aggregation{Expression: aggregation.Expression}
		if requestType == qbtypes.RequestTypeScalar {
			moment, err := momentOf(aggregation.Expression, g.Start)
			if err != nil {
				return nil, none, err
			}
			asked.Moment = moment
		}
		g.Aggregations = append(g.Aggregations, asked)
	}
	if query.Having != nil && query.Having.Expression != "" {
		having, err := sqlgen.Having(querybuilder.NewHavingExpressionRewriter().RewriteForTraces(query.Having.Expression, query.Aggregations))
		if err != nil {
			return nil, none, err
		}
		g.Having = having
	}
	g.GroupBy, g.Filter = query.GroupBy, expression(query.Filter)
	g.Order, g.Limit, g.Offset = query.ResolvedOrder(), query.Limit, query.Offset
	if requestType == qbtypes.RequestTypeScalar {
		return g.Table(ctx)
	}
	return g.Series(ctx)
}

// traces lists the traces that have a span meeting the filter, by their longest root span in the range, the longest
// first. Which they are is asked first: they are then counted by name.
func (b *Builder) traces(ctx context.Context, source Source, options sqlgen.FilterOptions, query query, start, end uint64) (*qbtypes.Statement, sqlgen.Filter, error) {
	filter, err := sqlgen.Where(ctx, source, expression(query.Filter), options)
	if err != nil {
		return nil, filter, err
	}
	within := strings.Join(sqlgen.Between(start, end), " and ")
	matching := within
	roots := within + " and parent_span_id is null"
	first := roots
	if filter.SQL != "" {
		matching += " and " + filter.SQL
		first += fmt.Sprintf(" and trace_id in (select trace_id from %s where %s)", source.From, matching)
	}
	limit := query.Limit
	if limit <= 0 {
		limit = defaultLimit
	}
	asked, err := b.asks.Ask(ctx, fmt.Sprintf("select trace_id from %s where %s group by trace_id order by max(duration_ns) desc limit %d offset %d", source.From, first, limit, max(query.Offset, 0)))
	if err != nil {
		return nil, filter, err
	}
	defer asked.Close()
	var ids []any
	for asked.Next() {
		var id string
		if err := asked.Scan(&id); err != nil {
			return nil, filter, err
		}
		ids = append(ids, id)
	}
	if err := asked.Err(); err != nil {
		return nil, filter, err
	}
	these, _ := Columns["trace_id"].Among(ids)
	sql := fmt.Sprintf(`select r.service_name, r.span_name, m.n, r.duration_ns, r.trace_id
from (select trace_id, service_name, span_name, duration_ns, row_number() over (partition by trace_id order by duration_ns desc) as place from %[1]s where %[2]s and %[3]s) r
join (select trace_id as t, count(*) as n from %[1]s where %[2]s and %[4]s group by trace_id) m on r.trace_id = m.t
where r.place = 1 order by r.duration_ns desc`, source.From, these, roots, matching)
	shape := []sqlgen.Out{{Name: "service.name"}, {Name: "name"}, {Name: "span_count"}, {Name: "duration_nano"}, {Name: "trace_id"}}
	return &qbtypes.Statement{Query: sqlgen.Seal(sql, shape), Warnings: filter.Warnings, WarningsDocURL: filter.WarningsDocURL}, filter, nil
}
