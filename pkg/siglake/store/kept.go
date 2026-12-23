package store

import (
	"context"
	"maps"
	"sync"
	"time"
)

// Keeping is how long what was found in the tables (the names of attributes, the operations of services) is kept, and
// how far back it is looked for.
type Keeping struct {
	// TTL is the time it is given as it is before newer records are read for more. Under a second nothing is kept at
	// all, and each question reads the whole lookback.
	TTL time.Duration
	// Lookback is how far back the first reading goes, 0 for everything. What asks about an older time has the older
	// records read when it does.
	Lookback time.Duration
}

// Lately is the time to ask from where a question says none.
var Lately time.Time

// Since is the time of a number of nanoseconds, and Lately where that is none.
func Since(nanos uint64) time.Time {
	if nanos == 0 {
		return Lately
	}
	return time.Unix(0, int64(nanos))
}

// overlap is how much of what was read before is read again: records arrive late, and out of order.
const overlap = 10 * time.Minute

// Kept is one thing that is found and kept.
type Kept[K comparable, V any] struct {
	Keeping
	// Read adds what the records from one time until another have, which is left out. A zero time is no bound.
	Read func(ctx context.Context, from, until time.Time, into map[K]V) error

	mu       sync.Mutex
	found    map[K]V
	at       time.Time
	since    time.Time
	reaching *reach
	// looked is when Having last read for more.
	looked time.Time
	// renewed is when the last day was last read whole.
	renewed time.Time
}

const (
	// Lateness is how long after their own time records are still found by themselves. A table has no time of arrival.
	Lateness = 24 * time.Hour
	// renewal is after how many times TTL records that came late are looked for, sooner after how many when a name is missed.
	renewal, sooner = 60, 10
)

// Sooner has what came late looked for before it would be, since something was not found.
func (k *Kept[K, V]) Sooner() {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.TTL >= time.Second && k.found != nil {
		k.renew(time.Now(), sooner)
	}
}

// renew has the last day read again behind whoever asks, for what came later than what is read of it for each TTL.
func (k *Kept[K, V]) renew(now time.Time, after time.Duration) {
	if k.reaching != nil || now.Sub(k.renewed) < after*k.TTL {
		return
	}
	from := now.Add(-Lateness)
	if from.Before(k.since) {
		from = k.since
	}
	k.renewed, k.reaching = now, &reach{from: from, done: make(chan struct{})}
	go k.readBack(k.reaching)
}

// longestReach is the time that one reading of older records may take.
const longestReach = 10 * time.Minute

// Covers reports whether what was found is of all the records since a time.
func (k *Kept[K, V]) Covers(from time.Time) bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.found != nil && !from.Before(k.since)
}

// All gives everything that was found, among it all that the records since a time have. It is not to be changed. The
// first who asks about an older time than anyone before waits until that has been read.
func (k *Kept[K, V]) All(ctx context.Context, from time.Time) (map[K]V, error) {
	found, err := k.lately(ctx, from)
	if err != nil || from.IsZero() || k.TTL < time.Second || k.Covers(from) {
		return found, err
	}
	if err := k.reach(ctx, from); err != nil {
		return nil, err
	}
	return k.lately(ctx, from)
}

// lately gives what was found, with what the newest records have once it is old. Where nothing is kept it reads all that
// is asked about.
func (k *Kept[K, V]) lately(ctx context.Context, asked time.Time) (map[K]V, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	now := time.Now()
	keeps := k.TTL >= time.Second && k.found != nil
	if keeps {
		k.renew(now, renewal)
	} else {
		k.renewed = now
	}
	if keeps && now.Sub(k.at) < k.TTL {
		return k.found, nil
	}
	from := time.Time{}
	if k.Lookback > 0 {
		from = now.Add(-k.Lookback)
	}
	known, since := map[K]V{}, from
	if keeps {
		since = k.since
		from = k.at.Add(-overlap)
		maps.Copy(known, k.found)
	} else if k.TTL < time.Second && !asked.IsZero() && asked.Before(from) {
		since, from = asked, asked
	}
	if err := k.Read(ctx, from, time.Time{}, known); err != nil {
		return nil, err
	}
	k.found, k.at, k.since = known, now, since
	return known, nil
}

const (
	// justNow is how lately a reading must have been for another to be no use.
	justNow = 2 * time.Second
	// late is how much of what was read before Having reads again.
	late = time.Minute
)

// Having gives what was found. When that has not what is looked for, what came since the last reading is read as well, for
// a service that began to send a moment ago is not one that is not there. And then the older records since a time, as in
// All.
func (k *Kept[K, V]) Having(ctx context.Context, from time.Time, has func(map[K]V) bool) (map[K]V, error) {
	found, err := k.lately(ctx, from)
	if err != nil || has(found) {
		return found, err
	}
	if found, err = k.newest(ctx); err != nil || has(found) || from.IsZero() {
		return found, err
	}
	return k.All(ctx, from)
}

func (k *Kept[K, V]) newest(ctx context.Context) (map[K]V, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	last := k.at
	if k.looked.After(last) {
		last = k.looked
	}
	now := time.Now()
	if k.TTL < time.Second || now.Sub(last) < justNow {
		return k.found, nil
	}
	known := maps.Clone(k.found)
	if err := k.Read(ctx, last.Add(-late), time.Time{}, known); err != nil {
		return nil, err
	}
	k.found, k.looked = known, now
	return known, nil
}

// Begin has the first reading done before anyone asks. Where it fails, whoever asks first reads.
func (k *Kept[K, V]) Begin() {
	if k.TTL < time.Second {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), longestReach)
		defer cancel()
		_, _ = k.All(ctx, Lately)
	}()
}

// reach is a reading of older records that is under way.
type reach struct {
	from, until time.Time
	done        chan struct{}
	err         error
}

// reach has the older records since a time read as well, and waits for it: a question about last week does so once. The
// reading goes on when who asked has gone.
func (k *Kept[K, V]) reach(ctx context.Context, from time.Time) error {
	k.mu.Lock()
	if k.found == nil || !from.Before(k.since) {
		k.mu.Unlock()
		return nil
	}
	r := k.reaching
	if r == nil || from.Before(r.from) {
		r = &reach{from: from, until: k.since, done: make(chan struct{})}
		k.reaching = r
		go k.readBack(r)
	}
	k.mu.Unlock()
	select {
	case <-r.done:
		return r.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (k *Kept[K, V]) readBack(r *reach) {
	ctx, cancel := context.WithTimeout(context.Background(), longestReach)
	defer cancel()
	k.mu.Lock()
	known := maps.Clone(k.found)
	k.mu.Unlock()
	err := k.Read(ctx, r.from, r.until, known)
	k.mu.Lock()
	defer k.mu.Unlock()
	defer close(r.done)
	if k.reaching == r {
		k.reaching = nil
	}
	if err != nil {
		r.err = err
		return
	}
	// What came meanwhile stays. Of a key that both have, Read has put the older records to what was known.
	for key, value := range k.found {
		if _, ok := known[key]; !ok {
			known[key] = value
		}
	}
	k.found = known
	if r.from.Before(k.since) {
		k.since = r.from
	}
}

// Told keeps the answers of single questions by their text for as long as Kept keeps what it found.
type Told[V any] struct {
	Keeping

	mu   sync.Mutex
	told map[string]told[V]
}

type told[V any] struct {
	answer V
	at     time.Time
}

// mostTold is how many answers are kept.
const mostTold = 4096

// Of gives the answer to a question, which find finds and says whether to keep.
func (k *Told[V]) Of(question string, find func() (answer V, keep bool, err error)) (V, error) {
	k.mu.Lock()
	held, ok := k.told[question]
	k.mu.Unlock()
	if ok && time.Since(held.at) < k.TTL {
		return held.answer, nil
	}
	at := time.Now()
	answer, keep, err := find()
	if err != nil || !keep || k.TTL < time.Second {
		return answer, err
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	for other, one := range k.told {
		if at.Sub(one.at) >= k.TTL {
			delete(k.told, other)
		}
	}
	if k.told == nil || len(k.told) >= mostTold {
		k.told = map[string]told[V]{}
	}
	k.told[question] = told[V]{answer, at}
	return answer, nil
}
