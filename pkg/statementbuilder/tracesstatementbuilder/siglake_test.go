package tracesstatementbuilder

import (
	"testing"

	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
	"github.com/stretchr/testify/assert"
)

// The words of functions are no names of fields, nor is an aggregation by which is ordered, nor what a trace is ordered by.
func TestKeySelectorsAreOfFields(t *testing.T) {
	by := func(names ...string) (orders []qbtypes.OrderBy) {
		for _, name := range names {
			orders = append(orders, qbtypes.OrderBy{Key: qbtypes.OrderByKey{TelemetryFieldKey: telemetrytypes.TelemetryFieldKey{Name: name}}})
		}
		return orders
	}
	names := func(selectors []*telemetrytypes.FieldKeySelector) (names []string) {
		for _, selector := range selectors {
			assert.Equal(t, telemetrytypes.SignalTraces, selector.Signal)
			assert.Equal(t, telemetrytypes.FieldSelectorMatchTypeExact, selector.SelectorMatchType)
			names = append(names, selector.Name)
		}
		return names
	}
	for _, c := range []struct {
		requestType qbtypes.RequestType
		order       []qbtypes.OrderBy
		want        []string
	}{
		{qbtypes.RequestTypeScalar, by("count()", "all", "way"), []string{"bytes", "k", "way"}},
		{qbtypes.RequestTypeTrace, by("span_count", "trace_duration", "all"), []string{"bytes", "k"}},
		{qbtypes.RequestTypeRaw, by("all", "span_count"), []string{"k", "all", "span_count"}},
	} {
		aggregations, filter := []qbtypes.TraceAggregation{{Expression: "count()"}, {Expression: "sum(bytes)", Alias: "all"}}, &qbtypes.Filter{Expression: "k = 'x'"}
		query := qbtypes.QueryBuilderQuery[qbtypes.TraceAggregation]{Aggregations: aggregations, Order: c.order, Filter: filter}
		assert.Equal(t, c.want, names(KeySelectors(query, c.requestType)))
		joined := &qbtypes.QueryBuilderTraceOperator{Aggregations: aggregations, Order: c.order, Filter: filter}
		operator := &Operator{QueryBuilderTraceOperator: joined, builder: &traceOperatorCTEBuilder{operator: joined}}
		assert.Equal(t, c.want, names(operator.KeySelectors(c.requestType)))
		assert.Len(t, joined.Aggregations, 2)
		assert.Len(t, joined.Order, len(c.order))
	}
}
