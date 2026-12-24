package metricsstatementbuilder

import (
	"testing"

	"github.com/SigNoz/signoz/pkg/flagger/flaggertest"
	"github.com/SigNoz/signoz/pkg/types/metrictypes"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
	"github.com/SigNoz/signoz/pkg/valuer"
	"github.com/stretchr/testify/assert"
)

func TestKeySelectorsAreOfLabels(t *testing.T) {
	query := qbtypes.QueryBuilderQuery[qbtypes.MetricAggregation]{Aggregations: []qbtypes.MetricAggregation{{MetricName: "m", SpaceAggregation: metrictypes.SpaceAggregationSum}}, Filter: &qbtypes.Filter{Expression: "k = 'x'"}}
	for _, name := range []string{"sum(m)", "__result_0", "way"} {
		query.Order = append(query.Order, qbtypes.OrderBy{Key: qbtypes.OrderByKey{TelemetryFieldKey: telemetrytypes.TelemetryFieldKey{Name: name}}})
	}
	var names []string
	for _, selector := range KeySelectors(t.Context(), valuer.UUID{}, flaggertest.New(t), query, []string{"m"}) {
		names = append(names, selector.Name)
	}
	assert.Equal(t, []string{"k", "way"}, names)
	assert.Len(t, query.Order, 3)
}
