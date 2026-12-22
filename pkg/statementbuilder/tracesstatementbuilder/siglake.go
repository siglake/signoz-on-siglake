package tracesstatementbuilder

import (
	"context"
	"log/slog"

	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
)

// This file gives pkg/siglake what this package knows of the keys in a question about spans: which are looked for, what
// each one means, and which a list without chosen fields shows.

func KeySelectors(query qbtypes.QueryBuilderQuery[qbtypes.TraceAggregation]) []*telemetrytypes.FieldKeySelector {
	return getKeySelectors(query)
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

func (o *Operator) KeySelectors() []*telemetrytypes.FieldKeySelector {
	return o.builder.getKeySelectors()
}

func (o *Operator) AdjustKeys(ctx context.Context, keys map[string][]*telemetrytypes.TelemetryFieldKey, requestType qbtypes.RequestType) {
	o.builder.adjustOperatorKeys(ctx, keys, requestType)
}
