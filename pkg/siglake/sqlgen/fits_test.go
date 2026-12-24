package sqlgen

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFits(t *testing.T) {
	assert.NoError(t, Fits("a text", strings.Repeat("x", Longest)))
	assert.ErrorContains(t, Fits("a text", strings.Repeat("x", Longest+1)), "a text of 262145 bytes, which is more than 262144")
	assert.NoError(t, Fits("a text", strings.Repeat("toStartOfInterval(ts, INTERVAL 1 minute), interval_ms ", mostIntervals)))
	assert.ErrorContains(t, Fits("a text", strings.Repeat("Interval[", mostIntervals+1)), "a text with more than 100 times INTERVAL")
}

// What is let through is read in a moment, however it is filled up.
func TestAggregationIsReadInAMoment(t *testing.T) {
	column := func(string) Selected { return Selected{SQL: "x"} }
	_, err := AggregateColumns(strings.Repeat("interval [", 3000), column)
	require.ErrorContains(t, err, "more than 100 times INTERVAL")
	begun := time.Now()
	_, err = AggregateColumns(strings.Repeat("interval ["+strings.Repeat("x,", 1200), mostIntervals), column)
	require.Error(t, err)
	assert.Less(t, time.Since(begun), 30*time.Second)
}
