package metrics

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/SigNoz/signoz/pkg/types/metrictypes"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
)

func TestSideBySide(t *testing.T) {
	part, ok := made("latency", ".bucket", histogram, []float64{5, 10})
	require.True(t, ok)
	assert.Equal(t, []bucket{
		{"5", "cast(bucket_counts[1] as double)"},
		{"10", "cast(bucket_counts[1] + bucket_counts[2] as double)"},
		{"+Inf", "cast(count as double)"},
	}, part.buckets)

	by := func(names ...string) (keys []qbtypes.GroupByKey) {
		for _, name := range names {
			keys = append(keys, qbtypes.GroupByKey{TelemetryFieldKey: telemetrytypes.TelemetryFieldKey{Name: name}})
		}
		return keys
	}
	rate := qbtypes.MetricAggregation{Type: metrictypes.HistogramType, TimeAggregation: metrictypes.TimeAggregationRate, SpaceAggregation: metrictypes.SpaceAggregationSum}
	average := rate
	average.SpaceAggregation = metrictypes.SpaceAggregationAvg
	for name, c := range map[string]struct {
		question question
		want     bool
	}{
		"rates of one histogram": {question{parts: []Part{part}, agg: rate, groupBy: by("service.name", "le")}, true},
		"two sets of bounds":     {question{parts: []Part{part, part}, agg: rate, groupBy: by("le")}, false},
		"a sum of that name":     {question{parts: []Part{simple("latency.bucket")}, agg: rate, groupBy: by("le")}, false},
		"not by bucket":          {question{parts: []Part{part}, agg: rate, groupBy: by("service.name")}, false},
		"an average of series":   {question{parts: []Part{part}, agg: average, groupBy: by("le")}, false},
	} {
		got, err := c.question.sideBySide(context.Background())
		require.NoError(t, err)
		assert.Equal(t, c.want, got, name)
	}
}
