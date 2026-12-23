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

	require.NoError(t, k.Reach(context.Background(), now.Add(-time.Hour)), "which is covered")
	assert.False(t, k.Covers(week))
	gone, cancel := context.WithCancel(context.Background())
	cancel()
	if err := k.Reach(gone, week); err != nil {
		require.ErrorIs(t, err, context.Canceled)
	}
	require.NoError(t, k.Reach(context.Background(), week))
	assert.True(t, k.Covers(week))
	found, err = k.All(context.Background())
	require.NoError(t, err)
	assert.Equal(t, map[string]bool{"new": true, "old": true}, found)
}

func TestKeptBegins(t *testing.T) {
	k := Kept[string, bool]{Keeping: Keeping{TTL: time.Minute}, Read: records{"a": time.Now()}.read}
	k.Begin()
	require.Eventually(t, func() bool { return k.Covers(time.Now()) }, 5*time.Second, time.Millisecond, "nobody asked")
}

func TestKeptLooksAgainForWhatIsNotThere(t *testing.T) {
	table, reads := records{"a": time.Now()}, 0
	k := Kept[string, bool]{Keeping: Keeping{TTL: time.Hour}, Read: func(ctx context.Context, from time.Time, into map[string]bool) error {
		reads++
		return table.read(ctx, from, into)
	}}
	with := func(name string) bool {
		found, err := k.Having(context.Background(), func(found map[string]bool) bool { return found[name] })
		require.NoError(t, err)
		return found[name]
	}
	assert.True(t, with("a"))
	table["b"] = time.Now()
	assert.False(t, with("b"), "it was read just now")
	k.at = k.at.Add(-justNow)
	assert.True(t, with("b"))
	assert.True(t, with("a"))
	assert.False(t, with("c"))
	assert.Equal(t, 2, reads)
}

func TestKeptOfNothing(t *testing.T) {
	k := Kept[string, bool]{Keeping: Keeping{TTL: time.Nanosecond}, Read: records{"a": time.Now()}.read}
	_, err := k.All(context.Background())
	require.NoError(t, err)
	assert.True(t, k.Covers(time.UnixMilli(0)), "all of it was read")
	require.NoError(t, k.Reach(context.Background(), time.UnixMilli(0)))
}

func TestTold(t *testing.T) {
	asked := 0
	ask := func(k *Told[int], question string, keep bool) int {
		answer, err := k.Of(question, func() (int, bool, error) { asked++; return asked, keep, nil })
		require.NoError(t, err)
		return answer
	}
	k := &Told[int]{Keeping: Keeping{TTL: time.Minute}}
	assert.Equal(t, 1, ask(k, "nothing", false))
	assert.Equal(t, 2, ask(k, "nothing", true), "what is not to be kept is asked again")
	assert.Equal(t, 2, ask(k, "nothing", true))
	assert.Equal(t, 3, ask(k, "another", true))

	k = &Told[int]{Keeping: Keeping{TTL: time.Nanosecond}}
	ask(k, "a", true)
	assert.Equal(t, 5, ask(k, "a", true), "nothing is kept in the tests")
}
