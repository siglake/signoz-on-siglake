package logs

import (
	"context"
	"log/slog"
	"slices"

	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/factory"
	"github.com/SigNoz/signoz/pkg/flagger"
	"github.com/SigNoz/signoz/pkg/querybuilder"
	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	"github.com/SigNoz/signoz/pkg/siglake/store"
	"github.com/SigNoz/signoz/pkg/telemetryschema/logstelemetryschema"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
	"github.com/SigNoz/signoz/pkg/valuer"
)

type builder struct {
	logger   *slog.Logger
	store    store.Store
	metadata telemetrytypes.MetadataStore
	flagger  flagger.Flagger
	// searched is how many records a search of all their parts may look through.
	searched int64
}

var _ qbtypes.StatementBuilder[qbtypes.LogAggregation] = (*builder)(nil)

func NewStatementBuilder(settings factory.ProviderSettings, asks store.Store, metadata telemetrytypes.MetadataStore, fl flagger.Flagger, searched int64) qbtypes.StatementBuilder[qbtypes.LogAggregation] {
	return &builder{logger: factory.NewScopedProviderSettings(settings, "github.com/SigNoz/signoz/pkg/siglake/logs").Logger(), store: asks, metadata: metadata, flagger: fl, searched: searched}
}

func (b *builder) Build(
	ctx context.Context,
	orgID valuer.UUID,
	start, end uint64,
	requestType qbtypes.RequestType,
	query qbtypes.QueryBuilderQuery[qbtypes.LogAggregation],
	variables map[string]qbtypes.VariableItem,
) (*qbtypes.Statement, error) {
	start, end = querybuilder.ToNanoSecs(start), querybuilder.ToNanoSecs(end)
	if requestType == qbtypes.RequestTypeRaw || requestType == qbtypes.RequestTypeRawStream {
		query.Aggregations = nil // a list has none, and is ordered by fields
	}
	keys, warnings, err := sqlgen.Keys(ctx, b.metadata, orgID, querybuilder.ExpandKeySelectorsForFamilies(ctx, orgID, b.flagger, sqlgen.Within(selectors(query), start, end)), conditions(query)...)
	if err != nil {
		return nil, err
	}
	info := querybuilder.NewQueryInfo(ctx, orgID, b.flagger, telemetrytypes.SignalLogs, nil, start, end)
	// The body is text here, whatever SigNoz's flag for its JSON column says.
	info.BodyJSONOn = false
	query = adjusted(keys, query, requestType)
	options := sqlgen.FilterOptions{Query: info, Keys: keys, FullTextColumn: logstelemetryschema.DefaultFullTextColumn, Variables: variables, Logger: b.logger}

	var statement *qbtypes.Statement
	var filter sqlgen.Filter
	source := Source{Unread: map[string]bool{}}
	switch requestType {
	case qbtypes.RequestTypeRaw, qbtypes.RequestTypeRawStream:
		statement, filter, err = b.list(ctx, source, query, start, end, options)
	case qbtypes.RequestTypeTimeSeries, qbtypes.RequestTypeScalar, qbtypes.RequestTypeHeatmap, qbtypes.RequestTypeDistribution:
		statement, filter, err = b.grouped(ctx, source, query, start, end, requestType, options)
	default:
		return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "unsupported request type: %s", requestType)
	}
	if err != nil {
		return nil, err
	}
	if filter.SearchesAll {
		if err := sqlgen.SearchedRows(ctx, b.store, source, b.store.Table("logs"), start, end, query.Filter.Expression, options, b.searched); err != nil {
			return nil, err
		}
		statement.Warnings = append(statement.Warnings, querybuilder.SearchWarning)
	}
	for name := range source.Unread {
		if slices.Contains(statement.Warnings, querybuilder.NewKeyNotFoundWarning(name)) {
			statement.Warnings = append(statement.Warnings, unread)
			break
		}
	}
	statement.Warnings = append(statement.Warnings, warnings...)
	return statement, nil
}

func conditions(query qbtypes.QueryBuilderQuery[qbtypes.LogAggregation]) []string {
	filter, aggregations := "", make([]string, len(query.Aggregations))
	if query.Filter != nil {
		filter = query.Filter.Expression
	}
	for i, aggregation := range query.Aggregations {
		aggregations[i] = aggregation.Expression
	}
	return sqlgen.Conditions(filter, aggregations...)
}

func selectors(query qbtypes.QueryBuilderQuery[qbtypes.LogAggregation]) []*telemetrytypes.FieldKeySelector {
	var out []*telemetrytypes.FieldKeySelector
	for _, aggregation := range query.Aggregations {
		out = append(out, querybuilder.AggregationSelectors(aggregation.Expression)...)
	}
	if query.Filter != nil && query.Filter.Expression != "" {
		out = append(out, querybuilder.QueryStringToKeysSelectors(query.Filter.Expression)...)
	}
	add := func(key telemetrytypes.TelemetryFieldKey) {
		out = append(out, &telemetrytypes.FieldKeySelector{Name: key.Name, FieldContext: key.FieldContext, FieldDataType: key.FieldDataType})
	}
	for _, by := range query.GroupBy {
		add(by.TelemetryFieldKey)
	}
	for _, field := range query.SelectFields {
		add(field)
	}
	for _, order := range query.ResolvedOrder() {
		if !order.IsAggregation {
			add(order.Key.TelemetryFieldKey)
		}
	}
	for _, selector := range out {
		selector.Signal = telemetrytypes.SignalLogs
		selector.SelectorMatchType = telemetrytypes.FieldSelectorMatchTypeExact
	}
	return out
}

// adjusted settles the keys of a question as SigNoz's own builder does.
func adjusted(keys map[string][]*telemetrytypes.TelemetryFieldKey, query qbtypes.QueryBuilderQuery[qbtypes.LogAggregation], requestType qbtypes.RequestType) qbtypes.QueryBuilderQuery[qbtypes.LogAggregation] {
	for name, dataType := range map[string]telemetrytypes.FieldDataType{"id": telemetrytypes.FieldDataTypeString, "timestamp": telemetrytypes.FieldDataTypeNumber} {
		column := &telemetrytypes.TelemetryFieldKey{Name: name, Signal: telemetrytypes.SignalLogs, FieldContext: telemetrytypes.FieldContextLog, FieldDataType: dataType}
		keys[name] = append([]*telemetrytypes.TelemetryFieldKey{column}, keys[name]...)
	}
	querybuilder.AdjustKeysForAliasExpressions(&query, requestType)
	querybuilder.AdjustDuplicateKeys(&query)
	adjust := func(key *telemetrytypes.TelemetryFieldKey) {
		if intrinsic, ok := logstelemetryschema.IntrinsicFields[key.Name]; ok {
			querybuilder.AdjustKey(key, keys, &intrinsic)
			return
		}
		querybuilder.AdjustKey(key, keys, nil)
	}
	for i := range query.SelectFields {
		adjust(&query.SelectFields[i])
	}
	for i := range query.GroupBy {
		adjust(&query.GroupBy[i].TelemetryFieldKey)
	}
	for i := range query.Order {
		adjust(&query.Order[i].Key.TelemetryFieldKey)
	}
	return query
}

// columnKey reads the table's column for an attribute's key without a type that has a column's name, as SigNoz does.
func columnKey(key *telemetrytypes.TelemetryFieldKey) *telemetrytypes.TelemetryFieldKey {
	if key.FieldContext != telemetrytypes.FieldContextAttribute || key.FieldDataType != telemetrytypes.FieldDataTypeUnspecified {
		return key
	}
	if _, ok := logstelemetryschema.IntrinsicFields[key.Name]; !ok {
		return key
	}
	return telemetrytypes.NewTelemetryFieldKey(key.Name, telemetrytypes.FieldContextLog, key.FieldDataType)
}

func (b *builder) grouped(ctx context.Context, source Source, query qbtypes.QueryBuilderQuery[qbtypes.LogAggregation], start, end uint64, requestType qbtypes.RequestType, options sqlgen.FilterOptions) (*qbtypes.Statement, sqlgen.Filter, error) {
	g := &sqlgen.Grouped{Source: source, Asker: b.store, Options: options, From: b.store.Table("logs"), Start: start, End: end, StepSeconds: int64(query.StepInterval.Seconds())}
	if requestType == qbtypes.RequestTypeHeatmap || requestType == qbtypes.RequestTypeDistribution {
		field, counted, err := qbtypes.HeatmapCountQuery(query)
		if err != nil {
			return nil, sqlgen.Filter{}, err
		}
		absent, err := sqlgen.MayBeAbsent(ctx, source, options.Query, columnKey(field), options.Keys)
		if err != nil {
			return nil, sqlgen.Filter{}, err
		}
		if absent {
			counted = qbtypes.RequireHeatmapField(counted, *field)
		}
		query, g.Heatmap, g.BucketOptions = counted, columnKey(field), counted.BucketOptions
	}
	for _, aggregation := range query.Aggregations {
		g.Aggregations = append(g.Aggregations, sqlgen.Aggregation{Expression: aggregation.Expression})
	}
	for _, by := range query.GroupBy {
		g.GroupBy = append(g.GroupBy, qbtypes.GroupByKey{TelemetryFieldKey: *columnKey(&by.TelemetryFieldKey)})
	}
	if query.Filter != nil {
		g.Filter = query.Filter.Expression
	}
	if query.Having != nil && query.Having.Expression != "" {
		having, err := sqlgen.Having(querybuilder.NewHavingExpressionRewriter().RewriteForLogs(query.Having.Expression, query.Aggregations))
		if err != nil {
			return nil, sqlgen.Filter{}, err
		}
		g.Having = having
	}
	g.Order, g.Limit, g.Offset = query.ResolvedOrder(), query.Limit, query.Offset
	if requestType == qbtypes.RequestTypeScalar {
		return g.Table(ctx)
	}
	return g.Series(ctx)
}

const defaultLimit = 100

// recordColumns are the parts of a record that a list without chosen fields shows, under SigNoz's names for them.
var recordColumns, recordShape = func() ([]string, []sqlgen.Out) {
	selects := []string{"timestamp_ns", idSQL}
	shape := []sqlgen.Out{{Name: "timestamp"}, {Name: "id"}}
	for _, name := range []string{"trace_id", "span_id", "trace_flags", "severity_text", "severity_number", "scope_name", "scope_version", "body"} {
		selects = append(selects, columns[name].SQL)
		shape = append(shape, sqlgen.Out{Name: name})
	}
	maps := own.Maps()
	selects = append(selects, maps[0], sqlgen.Several(maps[1], maps[2]), maps[3], sqlgen.Several(resource.Maps()...), sqlgen.Several(scope.Maps()...))
	shape = append(shape, sqlgen.Out{Name: "attributes_string"}, sqlgen.Out{Name: "attributes_number", As: sqlgen.AsNumbers, From: 2}, sqlgen.Out{Name: "attributes_bool"},
		sqlgen.Out{Name: "resources_string", As: sqlgen.AsTexts, From: 4}, sqlgen.Out{Name: "scope_string", As: sqlgen.AsTexts, From: 4})
	return selects, shape
}()

func (b *builder) list(ctx context.Context, source Source, query qbtypes.QueryBuilderQuery[qbtypes.LogAggregation], start, end uint64, options sqlgen.FilterOptions) (*qbtypes.Statement, sqlgen.Filter, error) {
	list := sqlgen.List{Source: source, Asker: b.store, Options: options, From: b.store.Table("logs"), Start: start, End: end, Selects: recordColumns, Shape: recordShape, Limit: query.Limit, Offset: query.Offset}
	if len(query.SelectFields) > 0 {
		list.Selects, list.Shape = recordColumns[:2], recordShape[:2]
		for i := range query.SelectFields {
			if field := &query.SelectFields[i]; field.Name != "timestamp" && field.Name != "id" {
				list.Fields = append(list.Fields, sqlgen.Field{Key: columnKey(field), Name: sqlgen.FieldName(i, field.Name)})
			}
		}
	}
	if query.Filter != nil {
		list.Filter = query.Filter.Expression
	}
	if list.Limit <= 0 {
		list.Limit = defaultLimit
	}
	for _, order := range query.Order {
		order.Key.TelemetryFieldKey = *columnKey(&order.Key.TelemetryFieldKey)
		list.Order = append(list.Order, order)
	}
	return list.Statement(ctx)
}
