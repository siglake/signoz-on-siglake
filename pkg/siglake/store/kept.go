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
	// Lookback is how far back the first reading goes, 0 for everything.
	Lookback time.Duration
}

// overlap is how much of what was read before is read again: records arrive late, and out of order.
const overlap = 10 * time.Minute

// Kept is one thing that is found and kept.
type Kept[K comparable, V any] struct {
	Keeping
	// Read adds what the records since a time have, all of them when it is zero.
	Read func(ctx context.Context, from time.Time, into map[K]V) error

	mu       sync.Mutex
	found    map[K]V
	at       time.Time
	since    time.Time
	reaching *reach
	// looked is when Having last read for more.
	looked time.Time
}

// longestReach is the time that one reading of older records may take.
const longestReach = 10 * time.Minute

// Covers reports whether what was found is of all the records since a time.
func (k *Kept[K, V]) Covers(from time.Time) bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.found != nil && !from.Before(k.since)
}

// All gives everything that was found. It is not to be changed.
func (k *Kept[K, V]) All(ctx context.Context) (map[K]V, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	now := time.Now()
	keeps := k.TTL >= time.Second && k.found != nil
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
		for key, value := range k.found {
			known[key] = value
		}
	}
	if err := k.Read(ctx, from, known); err != nil {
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

// Having gives everything that was found, and when that has not what is looked for, with what came since the last reading
// as well: a service that began to send a moment ago is not one that is not there.
func (k *Kept[K, V]) Having(ctx context.Context, has func(map[K]V) bool) (map[K]V, error) {
	found, err := k.All(ctx)
	if err != nil || has(found) {
		return found, err
	}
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
	if err := k.Read(ctx, last.Add(-late), known); err != nil {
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
		_, _ = k.All(ctx)
	}()
}

// reach is a reading of older records that is under way.
type reach struct {
	from time.Time
	done chan struct{}
	err  error
}

// Reach has the older records since a time read as well, and waits for it: a question about last week does so once. The
// reading goes on when who asked has gone. Where nothing is kept it does nothing.
func (k *Kept[K, V]) Reach(ctx context.Context, from time.Time) error {
	k.mu.Lock()
	if k.TTL < time.Second || k.found == nil || !from.Before(k.since) {
		k.mu.Unlock()
		return nil
	}
	r := k.reaching
	if r == nil || from.Before(r.from) {
		r = &reach{from: from, done: make(chan struct{})}
		k.reaching = r
		go k.reach(r)
	}
	k.mu.Unlock()
	select {
	case <-r.done:
		return r.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (k *Kept[K, V]) reach(r *reach) {
	ctx, cancel := context.WithTimeout(context.Background(), longestReach)
	defer cancel()
	older := map[K]V{}
	err := k.Read(ctx, r.from, older)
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
	for key, value := range k.found {
		older[key] = value
	}
	k.found = older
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
