package store

import (
	"bytes"
	"context"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/siglake/client"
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

// readings is what a Kept has read, each from a time until another.
type readings struct {
	mu    sync.Mutex
	parts [][2]time.Time
	// fails says of a part whether it fails.
	fails func(from, until time.Time) error
}

func (r *readings) of(table records) func(context.Context, time.Time, time.Time, map[string]bool) error {
	return func(ctx context.Context, from, until time.Time, into map[string]bool) error {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.parts = append(r.parts, [2]time.Time{from, until})
		if r.fails != nil {
			if err := r.fails(from, until); err != nil {
				return err
			}
		}
		return table.read(ctx, from, until, into)
	}
}

func (r *readings) all() [][2]time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.parts)
}

func has(names ...string) func(map[string]bool) bool {
	return func(found map[string]bool) bool {
		return !slices.ContainsFunc(names, func(name string) bool { return !found[name] })
	}
}

// done waits until nothing is read behind anyone.
func done(t *testing.T, k *Kept[string, bool]) {
	t.Helper()
	require.Eventually(t, func() bool { k.mu.Lock(); defer k.mu.Unlock(); return k.behind == nil }, 5*time.Second, time.Millisecond)
}

// What was read is not read again, whoever asks for what start.
func TestKeptReachesBackOnce(t *testing.T) {
	now, r := time.Now(), &readings{}
	table := records{"new": now.Add(-time.Hour), "old": now.Add(-50 * time.Hour)}
	k := &Kept[string, bool]{Keeping: Keeping{TTL: time.Minute, Lookback: 24 * time.Hour}, Read: r.of(table)}
	week := now.Add(-7 * 24 * time.Hour)
	ask := func(from time.Time, name string) (there, whole bool) {
		found, whole, err := k.Having(context.Background(), from, has(name))
		require.NoError(t, err)
		return found[name], whole
	}
	there, whole := ask(Lately, "old")
	assert.False(t, there, "nobody said of when")
	assert.True(t, whole)
	there, whole = ask(week, "none")
	assert.False(t, there)
	assert.True(t, whole, "all of it was read before that was said")

	var wait sync.WaitGroup
	for minutes := range 30 {
		wait.Add(1)
		go func() {
			defer wait.Done()
			there, whole := ask(week.Add(-time.Duration(minutes)*time.Minute), "old")
			assert.True(t, there || !whole)
		}()
	}
	wait.Wait()
	done(t, k)
	parts := r.all()
	first, until := parts[0][0], parts[0][0]
	assert.InDelta(t, 24, now.Sub(first).Hours(), 0.01)
	var lengths []float64
	for _, part := range parts[1:] {
		if part[1].IsZero() {
			continue // what is new
		}
		assert.Equal(t, until, part[1], "each begins where the one before ended")
		until = part[0]
		lengths = append(lengths, math.Round(part[1].Sub(part[0]).Hours()))
	}
	assert.Equal(t, []float64{24, 96}, lengths[:2], "as it goes quickly, more at once")
	assert.LessOrEqual(t, len(lengths), 5)
	assert.Equal(t, until, until.Truncate(time.Hour), "the start is one of an hour")
	assert.False(t, until.After(week.Add(-29*time.Minute)))
	assert.True(t, k.Covers(week.Add(-29*time.Minute)))
}

// Who asks for what is known does not wait for the older records, which are read all the same.
func TestKeptDoesNotWaitForWhatItKnows(t *testing.T) {
	now, r, goOn := time.Now(), &readings{}, make(chan struct{})
	table := records{"new": now.Add(-time.Hour), "old": now.Add(-30 * time.Hour), "older": now.Add(-60 * time.Hour)}
	r.fails = func(_, until time.Time) error {
		if !until.IsZero() {
			<-goOn
		}
		return nil
	}
	k := &Kept[string, bool]{Keeping: Keeping{TTL: time.Hour, Lookback: 24 * time.Hour}, Read: r.of(table)}
	week := now.Add(-7 * 24 * time.Hour)
	begun := time.Now()
	found, whole, err := k.Having(context.Background(), week, has("new"))
	require.NoError(t, err)
	assert.False(t, whole, "it says that this is not all")
	assert.Equal(t, map[string]bool{"new": true}, found)

	// Who asks for more waits, but not for all the time that there is, and goes on with what is known.
	short, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	found, whole, err = k.Having(short, week, has("old"))
	require.NoError(t, err)
	assert.False(t, whole)
	assert.Equal(t, map[string]bool{"new": true}, found)
	assert.NoError(t, short.Err(), "there is time left to ask with it")
	found, whole, err = k.Known(short, week)
	require.NoError(t, err)
	assert.False(t, whole)
	assert.Equal(t, map[string]bool{"new": true}, found)
	_, err = k.All(short, week)
	assert.True(t, errors.Asc(err, CodeReading), "a list that cannot say so is refused: %v", err)
	assert.Less(t, time.Since(begun), 2*time.Second)

	goOn <- struct{}{} // the first part, which has old
	found, _, err = k.Having(context.Background(), week, has("old"))
	require.NoError(t, err)
	assert.Equal(t, map[string]bool{"new": true, "old": true}, found, "the part that is read is enough")
	close(goOn)
	found, err = k.All(context.Background(), week)
	require.NoError(t, err)
	assert.Len(t, found, 3)
}

// A part that fails is tried again in smaller ones, a few times, and what was read is kept.
func TestKeptGoesOnWhereItFailed(t *testing.T) {
	now, r := time.Now(), &readings{}
	table := records{"new": now.Add(-time.Hour), "old": now.Add(-50 * time.Hour), "far": now.Add(-100 * time.Hour)}
	broken := true
	r.fails = func(from, until time.Time) error {
		if broken && !until.IsZero() && from.Before(now.Add(-72*time.Hour)) {
			return errors.NewInternalf(errors.CodeInternal, "out of memory")
		}
		return nil
	}
	k := &Kept[string, bool]{Keeping: Keeping{TTL: time.Hour, Lookback: 24 * time.Hour}, Read: r.of(table)}
	week := now.Add(-7 * 24 * time.Hour)
	_, err := k.All(context.Background(), week)
	assert.ErrorContains(t, err, "out of memory")
	done(t, k)
	found, whole, err := k.Having(context.Background(), week, has("far"))
	require.NoError(t, err)
	assert.False(t, whole)
	assert.Equal(t, map[string]bool{"new": true, "old": true}, found)
	done(t, k)
	failed := 0
	for _, part := range r.all() {
		if !part[1].IsZero() && part[0].Before(now.Add(-72*time.Hour)) {
			failed++
		}
	}
	assert.LessOrEqual(t, failed, 4*tries, "and not for ever")

	r.mu.Lock()
	broken = false
	before := len(r.parts)
	r.mu.Unlock()
	found, err = k.All(context.Background(), week)
	require.NoError(t, err)
	assert.Len(t, found, 3)
	for _, part := range r.all()[before:] {
		assert.True(t, part[1].Before(now.Add(-47*time.Hour)), "what was read before the failure is not read again: %v", part)
	}
}

// Since 1970 is not too far.
func TestKeptReachesTheBeginning(t *testing.T) {
	r := &readings{}
	k := &Kept[string, bool]{Keeping: Keeping{TTL: time.Hour, Lookback: 24 * time.Hour}, Read: r.of(records{"a": time.Unix(86400, 0)})}
	found, err := k.All(context.Background(), time.Unix(0, 0))
	require.NoError(t, err)
	assert.True(t, found["a"])
	assert.Less(t, len(r.all()), 20)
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
		found, _, err := k.Having(context.Background(), Lately, has(name))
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
	table, broken := records{"a": time.Now()}, false
	k := Kept[string, bool]{Keeping: Keeping{TTL: time.Minute, Lookback: 48 * time.Hour}, Read: func(ctx context.Context, from, until time.Time, into map[string]bool) error {
		mu.Lock()
		defer mu.Unlock()
		if broken {
			return errors.NewInternalf(errors.CodeInternal, "out of memory")
		}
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
	mu.Lock()
	broken = true
	mu.Unlock()
	assert.Len(t, all(), 1)
	require.Eventually(t, func() bool { k.mu.Lock(); defer k.mu.Unlock(); return k.behind == nil }, 5*time.Second, time.Millisecond)
	assert.Len(t, all(), 1, "that failed, and is not tried again at once")
	k.mu.Lock()
	assert.Nil(t, k.behind)
	k.tried = k.tried.Add(-time.Minute)
	k.mu.Unlock()
	mu.Lock()
	broken = false
	mu.Unlock()
	assert.Len(t, all(), 1, "nobody waits for it")
	assert.Eventually(t, func() bool { return all()["of a job"] }, 5*time.Second, time.Millisecond)
	assert.False(t, all()["older"])
	assert.True(t, k.Covers(time.Now().Add(-47*time.Hour)), "what was covered is so still")

	// Sooner when a name is missed.
	mu.Lock()
	table["missed"] = time.Now().Add(-5 * time.Hour)
	mu.Unlock()
	k.mu.Lock()
	k.renewed, k.tried = k.renewed.Add(-sooner*time.Minute), k.tried.Add(-sooner*time.Minute)
	k.mu.Unlock()
	all()
	k.mu.Lock()
	assert.Nil(t, k.behind)
	k.mu.Unlock()
	found, _, err := k.Having(context.Background(), Lately, has("a"))
	require.NoError(t, err)
	assert.Len(t, found, 2, "nothing was missed")
	_, _, err = k.Having(context.Background(), Lately, has("missed"))
	require.NoError(t, err)
	assert.Eventually(t, func() bool { return all()["missed"] }, 5*time.Second, time.Millisecond)
	done(t, &k)
	k.Sooner()
	k.mu.Lock()
	defer k.mu.Unlock()
	assert.Nil(t, k.behind, "not at every miss")
}

// Who waits for older records is not told that what came late was not read.
func TestKeptWaitsOnWhereWhatCameLateFailed(t *testing.T) {
	now, r, late := time.Now(), &readings{}, make(chan struct{})
	var said bytes.Buffer
	r.fails = func(from, until time.Time) error {
		if until.IsZero() && len(r.parts) > 1 {
			<-late
			return errors.NewInternalf(errors.CodeInternal, "out of memory")
		}
		return nil
	}
	k := &Kept[string, bool]{Keeping: Keeping{TTL: time.Hour, Lookback: 24 * time.Hour, Logger: slog.New(slog.NewTextHandler(&said, nil))}, Read: r.of(records{"old": now.Add(-50 * time.Hour)})}
	_, err := k.All(t.Context(), Lately)
	require.NoError(t, err)
	k.mu.Lock()
	k.renewed = k.renewed.Add(-renewal * time.Hour)
	k.mu.Unlock()
	_, err = k.All(t.Context(), Lately)
	require.NoError(t, err)
	time.AfterFunc(50*time.Millisecond, func() { close(late) })
	found, err := k.All(t.Context(), now.Add(-72*time.Hour))
	require.NoError(t, err)
	assert.Equal(t, map[string]bool{"old": true}, found)
	done(t, k)
	assert.Contains(t, said.String(), "was not read")
	assert.Contains(t, said.String(), "out of memory")
}

func TestKeptAtAGlance(t *testing.T) {
	now, r, goOn := time.Now(), &readings{}, make(chan struct{})
	gone := false
	r.fails = func(_, until time.Time) error {
		if !until.IsZero() {
			<-goOn
		}
		if gone {
			return errors.NewInternalf(errors.CodeInternal, "not there")
		}
		return nil
	}
	k := &Kept[string, bool]{Keeping: Keeping{TTL: time.Hour, Lookback: 24 * time.Hour}, Read: r.of(records{"new": now.Add(-time.Hour), "old": now.Add(-50 * time.Hour)})}
	week, begun := now.Add(-7*24*time.Hour), time.Now()
	for name, from := range map[string]time.Time{"new": Lately, "none": now.Add(-23 * time.Hour)} {
		found, whole, err := k.Having(Glance(t.Context()), from, has(name))
		require.NoError(t, err)
		assert.True(t, whole)
		assert.Equal(t, map[string]bool{"new": true}, found)
	}
	assert.Len(t, r.all(), 1, "what is newer is not looked for")
	found, whole, err := k.Having(Glance(t.Context()), week, has("old"))
	require.NoError(t, err)
	assert.False(t, whole)
	assert.Equal(t, map[string]bool{"new": true}, found)
	_, err = k.All(Glance(t.Context()), week)
	assert.True(t, errors.Asc(err, CodeReading), "%v", err)
	assert.Less(t, time.Since(begun), time.Second, "nothing is waited for")
	close(goOn)
	require.Eventually(t, func() bool {
		found, whole, err := k.Having(Glance(t.Context()), week, has("old"))
		return err == nil && whole && found["old"]
	}, 5*time.Second, time.Millisecond, "but it is read")

	done(t, k)
	gone, k.at = true, k.at.Add(-2*time.Hour)
	_, _, err = k.Having(t.Context(), Lately, has("new"))
	require.Error(t, err)
	found, whole, err = k.Having(Glance(t.Context()), week, has("new"))
	require.NoError(t, err)
	assert.True(t, whole)
	assert.Equal(t, map[string]bool{"new": true, "old": true}, found, "what is known is known where nothing can be read")
}

// To make a statement some more is asked than names: the bounds of a histogram, which groups lead. At a glance it is not.
func TestAskAtAGlance(t *testing.T) {
	asked := 0
	reader := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		asked++
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer reader.Close()
	asks, err := client.New(client.Config{Endpoint: reader.URL})
	require.NoError(t, err)
	s := &store{client: asks}
	given, err := s.Ask(Glance(t.Context()), "select 1")
	require.NoError(t, err)
	assert.False(t, given.Next())
	require.NoError(t, given.Err())
	require.NoError(t, given.Close())
	assert.Zero(t, asked)

	k := &Kept[string, bool]{Keeping: Keeping{TTL: time.Hour}, Read: func(ctx context.Context, _, _ time.Time, _ map[string]bool) error {
		_, err := s.Ask(ctx, "select 1")
		return err
	}}
	_, err = k.All(Glance(t.Context()), Lately)
	require.Error(t, err)
	assert.Equal(t, 1, asked, "but the names are")
}

func TestTold(t *testing.T) {
	asked := 0
	ask := func(k *Told[int], question string, keep bool) int {
		answer, err := k.Of(question, func() (int, bool, error) { asked++; return asked, keep, nil })
		require.NoError(t, err)
		return answer
	}
	k := &Told[int]{Keeping: Keeping{TTL: time.Minute}, Size: func(int) int { return 8 }}
	assert.Equal(t, 1, ask(k, "nothing", false))
	assert.Equal(t, 2, ask(k, "nothing", true), "what is not to be kept is asked again")
	assert.Equal(t, 2, ask(k, "nothing", true))
	assert.Equal(t, 3, ask(k, "another", true))

	k = &Told[int]{Keeping: Keeping{TTL: time.Nanosecond}}
	ask(k, "a", true)
	assert.Equal(t, 5, ask(k, "a", true), "nothing is kept in the tests")
}

func TestToldHasABound(t *testing.T) {
	k := &Told[string]{Keeping: Keeping{TTL: time.Hour}, Size: func(answer string) int { return len(answer) }}
	tell := func(question string, size int) {
		_, err := k.Of(question, func() (string, bool, error) { return strings.Repeat("a", size), true, nil })
		require.NoError(t, err)
		size = 0
		for question, one := range k.told {
			size += len(question) + len(one.answer)
		}
		require.Equal(t, size, k.size)
		require.LessOrEqual(t, size, mostHeld)
		require.LessOrEqual(t, len(k.told), most)
	}
	for n := range most + 10 {
		tell(strconv.Itoa(n), 0)
	}
	assert.Less(t, len(k.told), 20)
	for n := range 200 {
		tell(strconv.Itoa(n), 1<<20)
	}
	assert.Greater(t, len(k.told), 1)
	tell("large", mostHeld)
	assert.NotContains(t, k.told, "large")
	tell("again", 1<<20)
	old := k.told["again"]
	old.at = old.at.Add(-2 * time.Hour)
	k.told["again"] = old
	tell("again", 5)
	assert.Len(t, k.told["again"].answer, 5)
}

func TestEach(t *testing.T) {
	made, e := 0, &Each[*int]{}
	of := func(name string) *int {
		return e.Of(name, func() *int { made++; n := made; return &n })
	}
	first := of("first")
	assert.Same(t, first, of("first"))
	for n := range 2 * most {
		of(strconv.Itoa(n))
		require.Same(t, first, of("first"), "what is asked for stays")
	}
	assert.Len(t, e.held, most)
	assert.Equal(t, 1+2*most, made)
	of("0")
	assert.Equal(t, 2+2*most, made, "the others are made again")
	for n := range 100 {
		of(strings.Repeat(strconv.Itoa(n%10), 1<<20) + strconv.Itoa(n))
	}
	assert.LessOrEqual(t, e.size, mostHeld)
	size := 0
	for name := range e.held {
		size += len(name)
	}
	assert.Equal(t, size, e.size)
}
