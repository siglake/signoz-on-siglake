package traces

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestMomentOf(t *testing.T) {
	for expression, want := range map[string]string{
		"max(timestamp)":         "coalesce(max(timestamp_ns), 0)",
		" MIN( span.timestamp )": "coalesce(min(timestamp_ns), 0)",
		"p99(timestamp)":         "coalesce(7 + cast(round(percentile_cont(0.99) within group (order by cast(timestamp_ns - 7 as double))) as bigint), 0)",
		"avg(timestamp)":         "coalesce(7 + cast(round(avg(cast(timestamp_ns - 7 as double))) as bigint), 0)",
		"count(timestamp)":       "",
		"rate(timestamp)":        "",
		"max(duration_nano)":     "",
		"max(timestamp) / 2":     "",
	} {
		got, err := momentOf(expression, 7)
		assert.NoError(t, err, expression)
		assert.Equal(t, want, got, expression)
	}
	for _, expression := range []string{"sum(timestamp)", "rate_max(timestamp)", "maxIf(timestamp, has_error = true)", "p99If(timestamp, has_error = true)"} {
		_, err := momentOf(expression, 7)
		assert.Error(t, err, expression)
	}
}
