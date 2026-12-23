package store

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// records is a table of names, each with the time at which it was last sent.
type records map[string]time.Time

func (r records) read(_ context.Context, from, until time.Time, into map[string]bool) error {
	for name, at := range r {
		if !at.Before(from) && (until.IsZero() || at.Before(until)) {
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
	found, err := k.All(context.Background(), Lately)
	require.NoError(t, err)
	assert.Equal(t, map[string]bool{"new": true}, found)
	assert.True(t, k.Covers(now.Add(-23*time.Hour)))
	assert.False(t, k.Covers(week))

	_, err = k.All(context.Background(), now.Add(-time.Hour))
	require.NoError(t, err)
	assert.False(t, k.Covers(week), "that time was covered")
	gone, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := k.All(gone, week); err != nil {
		require.ErrorIs(t, err, context.Canceled)
	}
	found, err = k.All(context.Background(), week)
	require.NoError(t, err)
	assert.Equal(t, map[string]bool{"new": true, "old": true}, found)
	assert.True(t, k.Covers(week))
	found, err = k.All(context.Background(), Lately)
	require.NoError(t, err)
	assert.Equal(t, map[string]bool{"new": true, "old": true}, found, "and it is kept")
}

func TestKeptReachesBackOnce(t *testing.T) {
	now, reads := time.Now(), [][2]time.Time{}
	table := records{"new": now.Add(-time.Hour), "old": now.Add(-50 * time.Hour)}
	k := Kept[string, bool]{Keeping: Keeping{TTL: time.Minute, Lookback: 24 * time.Hour}, Read: func(ctx context.Context, from, until time.Time, into map[string]bool) error {
		reads = append(reads, [2]time.Time{from, until})
		return table.read(ctx, from, until, into)
	}}
	has := func(name string) func(map[string]bool) bool {
		return func(found map[string]bool) bool { return found[name] }
	}
	week := now.Add(-7 * 24 * time.Hour)
	ask := func(from time.Time, name string) bool {
		found, err := k.Having(context.Background(), from, has(name))
		require.NoError(t, err)
		return found[name]
	}
	assert.True(t, ask(week, "new"))
	assert.Len(t, reads, 1, "what is known needs no older records")
	assert.False(t, ask(Lately, "old"), "nobody said of when")
	assert.True(t, ask(week, "old"))
	assert.Len(t, reads, 2)
	assert.False(t, ask(week, "none"))
	assert.False(t, ask(week.Add(time.Hour), "none"))
	require.Len(t, reads, 2, "once")
	assert.Equal(t, [2]time.Time{week, reads[0][0]}, reads[1], "and what was read before is not read again")
}

// The first and the last time at which a name was sent, as the metrics and the operations have them.
func TestKeptPutsOlderToWhatIsKnown(t *testing.T) {
	type times struct{ first, last int }
	k := Kept[string, times]{Keeping: Keeping{TTL: time.Minute, Lookback: 24 * time.Hour}, Read: func(_ context.Context, from, until time.Time, into map[string]times) error {
		one, ok := into["a"]
		if !ok {
			one = times{5, 5}
		}
		if time.Since(from) > 48*time.Hour {
			one.first = 1
		}
		into["a"] = one
		return nil
	}}
	found, err := k.All(context.Background(), Lately)
	require.NoError(t, err)
	assert.Equal(t, times{5, 5}, found["a"])
	found, err = k.All(context.Background(), time.Now().Add(-72*time.Hour))
	require.NoError(t, err)
	assert.Equal(t, times{1, 5}, found["a"])
}

func TestKeptBegins(t *testing.T) {
	k := Kept[string, bool]{Keeping: Keeping{TTL: time.Minute}, Read: records{"a": time.Now()}.read}
	k.Begin()
	require.Eventually(t, func() bool { return k.Covers(time.Now()) }, 5*time.Second, time.Millisecond, "nobody asked")
}

func TestKeptLooksAgainForWhatIsNotThere(t *testing.T) {
	table, reads := records{"a": time.Now()}, 0
	k := Kept[string, bool]{Keeping: Keeping{TTL: time.Hour}, Read: func(ctx context.Context, from, until time.Time, into map[string]bool) error {
		reads++
		return table.read(ctx, from, until, into)
	}}
	with := func(name string) bool {
		found, err := k.Having(context.Background(), Lately, func(found map[string]bool) bool { return found[name] })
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
	table := records{"a": time.Now(), "old": time.Now().Add(-50 * time.Hour)}
	k := Kept[string, bool]{Keeping: Keeping{TTL: time.Nanosecond}, Read: table.read}
	_, err := k.All(context.Background(), Lately)
	require.NoError(t, err)
	assert.True(t, k.Covers(time.UnixMilli(0)), "all of it was read")

	k = Kept[string, bool]{Keeping: Keeping{TTL: time.Nanosecond, Lookback: 24 * time.Hour}, Read: table.read}
	found, err := k.All(context.Background(), Lately)
	require.NoError(t, err)
	assert.Equal(t, map[string]bool{"a": true}, found)
	found, err = k.All(context.Background(), time.Now().Add(-72*time.Hour))
	require.NoError(t, err)
	assert.Equal(t, map[string]bool{"a": true, "old": true}, found, "each question reads as far back as it is about")
}

// What came long after its own time is found when the last day is read again.
func TestKeptFindsWhatCameLate(t *testing.T) {
	var mu sync.Mutex
	table := records{"a": time.Now()}
	k := Kept[string, bool]{Keeping: Keeping{TTL: time.Minute, Lookback: 48 * time.Hour}, Read: func(ctx context.Context, from, until time.Time, into map[string]bool) error {
		mu.Lock()
		defer mu.Unlock()
		return table.read(ctx, from, until, into)
	}}
	all := func() map[string]bool {
		found, err := k.All(context.Background(), Lately)
		require.NoError(t, err)
		return found
	}
	assert.Len(t, all(), 1)
	mu.Lock()
	table["of a job"], table["older"] = time.Now().Add(-5*time.Hour), time.Now().Add(-30*time.Hour)
	mu.Unlock()
	k.mu.Lock()
	k.at = k.at.Add(-2 * time.Minute)
	k.mu.Unlock()
	assert.Len(t, all(), 1, "the newest records do not tell of it")
	k.mu.Lock()
	k.renewed = k.renewed.Add(-renewal * time.Minute)
	k.mu.Unlock()
	assert.Len(t, all(), 1, "nobody waits for it")
	assert.Eventually(t, func() bool { return all()["of a job"] }, 5*time.Second, time.Millisecond)
	assert.False(t, all()["older"])
	assert.True(t, k.Covers(time.Now().Add(-47*time.Hour)), "what was covered is so still")

	// Sooner when a name is missed.
	mu.Lock()
	table["missed"] = time.Now().Add(-5 * time.Hour)
	mu.Unlock()
	k.mu.Lock()
	k.renewed = k.renewed.Add(-sooner * time.Minute)
	k.mu.Unlock()
	all()
	k.mu.Lock()
	assert.Nil(t, k.reaching)
	k.mu.Unlock()
	k.Sooner()
	assert.Eventually(t, func() bool { return all()["missed"] }, 5*time.Second, time.Millisecond)
	k.Sooner()
	k.mu.Lock()
	defer k.mu.Unlock()
	assert.Nil(t, k.reaching, "not at every miss")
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
