package tracesstatementbuilder

import (
	"context"
	"log/slog"

	"github.com/SigNoz/signoz/pkg/querybuilder"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
)

// This file gives pkg/siglake what this package knows of the keys in a question about spans: which are looked for, what
// each one means, and which a list without chosen fields shows.

func KeySelectors(query qbtypes.QueryBuilderQuery[qbtypes.TraceAggregation], requestType qbtypes.RequestType) []*telemetrytypes.FieldKeySelector {
	names := ofAggregations(&query, requestType)
	return append(names, getKeySelectors(query)...)
}

// ofAggregations gives the names of fields in the aggregations of a question, and leaves it without those and without the orders
// that are by no field but by what is made of the spans.
func ofAggregations(query *qbtypes.QueryBuilderQuery[qbtypes.TraceAggregation], requestType qbtypes.RequestType) (names []*telemetrytypes.FieldKeySelector) {
	if requestType == qbtypes.RequestTypeRaw {
		query.Aggregations = nil // a list has none
	}
	var orders []qbtypes.OrderBy
	for _, order := range query.ResolvedOrder() {
		name := order.Key.Name
		ofTraces := requestType == qbtypes.RequestTypeTrace && (name == qbtypes.OrderBySpanCount.StringValue() || name == qbtypes.OrderByTraceDuration.StringValue())
		if !order.IsAggregation && !ofTraces {
			orders = append(orders, order.OrderBy)
		}
	}
	for _, aggregation := range query.Aggregations {
		for _, name := range querybuilder.AggregationSelectors(aggregation.Expression) {
			name.Signal, name.SelectorMatchType = telemetrytypes.SignalTraces, telemetrytypes.FieldSelectorMatchTypeExact
			names = append(names, name)
		}
	}
	query.Order, query.Aggregations = orders, nil
	return names
}

func AdjustKeys(keys map[string][]*telemetrytypes.TelemetryFieldKey, query *qbtypes.QueryBuilderQuery[qbtypes.TraceAggregation], requestType qbtypes.RequestType) {
	adjustTraceKeys(keys, query, requestType)
}

func ExpandSelectFields(query qbtypes.QueryBuilderQuery[qbtypes.TraceAggregation]) qbtypes.QueryBuilderQuery[qbtypes.TraceAggregation] {
	return (*traceQueryStatementBuilder)(nil).expandRawSelectFields(query)
}

// Operator is a question that joins the spans of others, with what this package does to its keys.
type Operator struct {
	*qbtypes.QueryBuilderTraceOperator
	// Queries are the questions it joins, by their names.
	Queries map[string]*qbtypes.QueryBuilderQuery[qbtypes.TraceAggregation]
	builder *traceOperatorCTEBuilder
}

func NewOperator(logger *slog.Logger, query *qbtypes.QueryBuilderTraceOperator, compositeQuery *qbtypes.CompositeQuery) (*Operator, error) {
	builder := &traceOperatorCTEBuilder{
		operator:       query,
		stmtBuilder:    &traceOperatorStatementBuilder{logger: logger},
		queries:        map[string]*qbtypes.QueryBuilderQuery[qbtypes.TraceAggregation]{},
		compositeQuery: compositeQuery,
	}
	if err := builder.collectQueries(); err != nil {
		return nil, err
	}
	return &Operator{query, builder.queries, builder}, nil
}

func (o *Operator) KeySelectors(requestType qbtypes.RequestType) []*telemetrytypes.FieldKeySelector {
	builder, operator := *o.builder, *o.builder.operator
	query := qbtypes.QueryBuilderQuery[qbtypes.TraceAggregation]{Aggregations: operator.Aggregations, GroupBy: operator.GroupBy, Order: operator.Order}
	names := ofAggregations(&query, requestType)
	operator.Aggregations, operator.Order, builder.operator = nil, query.Order, &operator
	names = append(names, builder.getKeySelectors()...)
	for _, name := range names { // a part of a name would do for SigNoz, which then looks for the whole one among them
		name.SelectorMatchType = telemetrytypes.FieldSelectorMatchTypeExact
	}
	return names
}

func (o *Operator) AdjustKeys(ctx context.Context, keys map[string][]*telemetrytypes.TelemetryFieldKey, requestType qbtypes.RequestType) {
	o.builder.adjustOperatorKeys(ctx, keys, requestType)
}
