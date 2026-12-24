package querybuilder

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestAggregationSelectors(t *testing.T) {
	for expression, want := range map[string][]string{
		"count()":                       nil,
		"count ( ) / 60":                nil,
		"sum(count)":                    {"count"},
		"p99(duration_nano)":            {"duration_nano"},
		"count_distinct(http.route, k)": {"http.route", "k"},
		"countIf(attribute.way = 'count()' AND k > 3) / count()": {"way", "k"},
		"sumIf(bytes, has(tags, 'x') OR way IN ('a', 'b'))":      {"bytes", "tags", "way"},
	} {
		var names []string
		for _, selector := range AggregationSelectors(expression) {
			names = append(names, selector.Name)
		}
		assert.Equal(t, want, names, expression)
	}
}
