package store

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// records is a table of names, each with the time at which it was last sent.
type records map[string]time.Time

func (r records) read(_ context.Context, from time.Time, into map[string]bool) error {
	for name, at := range r {
		if !at.Before(from) {
			into[name] = true
		}
	}
	return nil
}

func TestKeptReachesBack(t *testing.T) {
	now := time.Now()
	table := records{"new": now.Add(-time.Hour), "old": now.Add(-50 * time.Hour)}
	k := Kept[string, bool]{Keeping: Keeping{TTL: time.Minute, Lookback: 24 * time.Hour}, Read: table.read}
	week := now.Add(-7 * 24 * time.Hour)

	assert.False(t, k.Covers(now), "nothing was read yet")
	found, err := k.All(context.Background())
	require.NoError(t, err)
	assert.Equal(t, map[string]bool{"new": true}, found)
	assert.True(t, k.Covers(now.Add(-23*time.Hour)))
	assert.False(t, k.Covers(week))

	k.Reach(now.Add(-time.Hour)) // which is covered
	k.Reach(week)
	require.Eventually(t, func() bool { return k.Covers(week) }, 5*time.Second, time.Millisecond)
	found, err = k.All(context.Background())
	require.NoError(t, err)
	assert.Equal(t, map[string]bool{"new": true, "old": true}, found)
}

func TestKeptOfNothing(t *testing.T) {
	k := Kept[string, bool]{Keeping: Keeping{TTL: time.Nanosecond}, Read: records{"a": time.Now()}.read}
	_, err := k.All(context.Background())
	require.NoError(t, err)
	assert.True(t, k.Covers(time.UnixMilli(0)), "all of it was read")
	k.Reach(time.UnixMilli(0))
}
