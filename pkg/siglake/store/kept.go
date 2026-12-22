package store

import (
	"context"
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

	mu    sync.Mutex
	found map[K]V
	at    time.Time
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
	known := map[K]V{}
	if keeps {
		from = k.at.Add(-overlap)
		for key, value := range k.found {
			known[key] = value
		}
	}
	if err := k.Read(ctx, from, known); err != nil {
		return nil, err
	}
	k.found, k.at = known, now
	return known, nil
}
