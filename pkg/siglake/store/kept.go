package store

import (
	"context"
	"log/slog"
	"maps"
	"sync"
	"time"

	"github.com/SigNoz/signoz/pkg/errors"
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
	// Logger is told why a reading failed that is part of nobody's question, where there is one.
	Logger *slog.Logger
}

// Lately is the time to ask from where a question says none.
var Lately time.Time

type glance struct{}

// Glance is for who looks at what is known now, as at the names that a question is made with and not the question itself:
// nothing is waited for but what is newest, which is left where it cannot be read, an answer of less than all says so, and Ask
// asks nothing and gives no rows.
func Glance(ctx context.Context) context.Context { return context.WithValue(ctx, glance{}, true) }

// Glances reports whether that is so.
func Glances(ctx context.Context) bool {
	glances, _ := ctx.Value(glance{}).(bool)
	return glances
}

// reads is for a reading of what is newest, which is done at a glance as well.
func reads(ctx context.Context) context.Context { return context.WithValue(ctx, glance{}, false) }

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

	mu    sync.Mutex
	found map[K]V
	at    time.Time
	// since is the time from which on all records were read.
	since time.Time
	// looked is when Having last read for more.
	looked time.Time
	// renewed is when the last day was last read whole, tried when that was last begun.
	renewed, tried time.Time
	// behind is the reading that is under way behind those who ask, one at a time, and wanted the earliest time that any of
	// them has asked about since it began.
	behind *behind
	wanted time.Time
}

// behind is a reading that is part of nobody's question.
type behind struct {
	// further is closed when a part of it is done, and is then another.
	further chan struct{}
	// err is why the last part of the older records failed.
	err error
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

// renew has the last day read again behind whoever asks, for what came later than what is read of it for each TTL. Where that
// fails it is begun again after a TTL.
func (k *Kept[K, V]) renew(now time.Time, after time.Duration) {
	if k.behind != nil || now.Sub(k.renewed) < after*k.TTL || now.Sub(k.tried) < k.TTL {
		return
	}
	from := now.Add(-Lateness)
	if from.Before(k.since) {
		from = k.since
	}
	k.tried, k.behind = now, &behind{further: make(chan struct{})}
	go func(b *behind) {
		if k.part(b, from, time.Time{}) {
			k.mu.Lock()
			k.renewed = now
			k.mu.Unlock()
		}
		k.readBack(b)
	}(k.behind)
}

const (
	// longestPart is the time that one part of a reading may take.
	longestPart = 10 * time.Minute
	// firstPart is how much of the older records is read at once. After a part that took less than quick it is four times as
	// much, after one that took longer than slow, or failed, half: what has begun long ago is reached in a few steps where there
	// is little, and where there is much no step takes long.
	firstPart, leastPart = 24 * time.Hour, time.Hour
	quick, slow          = 2 * time.Second, 10 * time.Second
	// tries is how many parts may fail one after another before nothing more is read until somebody asks again.
	tries = 3
)

// readBack reads the older records, the latest first, until all that is wanted is read. What each part had is kept, so
// that a reading that ends early is gone on with and not begun again.
func (k *Kept[K, V]) readBack(b *behind) {
	for length, failed := firstPart, 0; ; {
		k.mu.Lock()
		from, until := k.wanted, k.since
		if from.IsZero() || !from.Before(until) || failed == tries {
			k.behind, k.wanted = nil, time.Time{}
			close(b.further)
			k.mu.Unlock()
			return
		}
		k.mu.Unlock()
		if until.Sub(from) > length {
			from = until.Add(-length)
		}
		begun := time.Now()
		if !k.part(b, from, until) {
			failed++
			length = max(length/2, leastPart)
			continue
		}
		failed = 0
		switch took := time.Since(begun); {
		case took < quick:
			length *= 4
		case took > slow:
			length = max(length/2, leastPart)
		}
	}
}

// part reads the records from one time until another behind whoever asks, and reports whether that went well.
func (k *Kept[K, V]) part(b *behind, from, until time.Time) bool {
	ctx, cancel := context.WithTimeout(context.Background(), longestPart)
	defer cancel()
	k.mu.Lock()
	known, begun := maps.Clone(k.found), time.Now()
	k.mu.Unlock()
	err := k.Read(ctx, from, until, known)
	k.mu.Lock()
	defer k.mu.Unlock()
	defer func() {
		close(b.further)
		b.further = make(chan struct{})
	}()
	if !until.IsZero() { // nobody waits for what came late, only for what is older than all that was read
		b.err = err
	}
	if err != nil {
		if k.Logger != nil {
			k.Logger.WarnContext(ctx, "which names the records of a time have was not read", slog.Time("from", from), slog.Time("until", until), errors.Attr(err))
		}
		return false
	}
	// What came meanwhile stays. Of a key that both have, Read has put the records of this part to what was known when it
	// began, so that what is newer is read again when somebody asks next.
	for key, value := range k.found {
		if _, ok := known[key]; !ok {
			known[key] = value
		}
	}
	k.found = known
	if k.at.After(begun) {
		k.at = begun
	}
	if from.Before(k.since) {
		k.since = from
	}
	return true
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
	if err := k.Read(reads(ctx), from, time.Time{}, known); err != nil {
		if keeps && Glances(ctx) {
			return k.found, nil
		}
		return nil, err
	}
	if !keeps {
		k.renewed = now
	}
	k.found, k.at, k.since = known, now, since
	return known, nil
}

// longestWait is how long a question waits for older records to be read, or half the time that is left to it where that is
// less. The reading goes on without it.
const longestWait = 20 * time.Second

// CodeReading marks an answer that has to wait for older records to be read.
var CodeReading = errors.MustNewCode("siglake_reading")

// StillReading is said where an answer would lack what only the older records tell.
func StillReading() error {
	return errors.Newf(errors.TypeTimeout, CodeReading, "which names the older records of this time have is still being read: ask again in a while")
}

// Covers reports whether what was found is of all the records since a time.
func (k *Kept[K, V]) Covers(from time.Time) bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.found != nil && !from.Before(k.since)
}

// back has the older records since a time read, and waits for that until what is found is enough. It gives what is found then,
// and whether all of the records since the time were read for it. The error is why the reading failed, or that it goes on.
func (k *Kept[K, V]) back(ctx context.Context, from time.Time, enough func(map[K]V) bool) (found map[K]V, whole bool, err error) {
	wait := longestWait
	if ends, ok := ctx.Deadline(); ok {
		wait = min(wait, time.Until(ends)/2)
	}
	if Glances(ctx) {
		wait = 0
	}
	waited := time.NewTimer(wait)
	defer waited.Stop()
	for {
		k.mu.Lock()
		found := k.found
		if !from.Before(k.since) {
			k.mu.Unlock()
			return found, true, nil
		}
		// The start of an hour, so that those who ask one after another about the last month want the same.
		if hour := from.Truncate(time.Hour); k.wanted.IsZero() || hour.Before(k.wanted) {
			k.wanted = hour
		}
		if k.behind == nil {
			k.behind = &behind{further: make(chan struct{})}
			go k.readBack(k.behind)
		}
		b, further := k.behind, k.behind.further
		k.mu.Unlock()
		if enough(found) {
			return found, false, nil
		}
		select {
		case <-further:
			k.mu.Lock()
			err := b.err
			k.mu.Unlock()
			if err != nil {
				return found, false, err
			}
		case <-waited.C:
			return found, false, StillReading()
		case <-ctx.Done():
			return found, false, ctx.Err()
		}
	}
}

func never[K comparable, V any](map[K]V) bool { return false }

// All gives everything that was found, among it all that the records since a time have. It is not to be changed. Who asks about
// an older time than anyone before waits until that has been read, and is told so when it takes too long.
func (k *Kept[K, V]) All(ctx context.Context, from time.Time) (map[K]V, error) {
	found, err := k.lately(ctx, from)
	if err != nil || from.IsZero() || k.TTL < time.Second {
		return found, err
	}
	found, whole, err := k.back(ctx, from, never)
	if !whole {
		return nil, err
	}
	return found, nil
}

// Known is All where an answer of less can say so: whole is false when not all of the records since the time were read yet.
func (k *Kept[K, V]) Known(ctx context.Context, from time.Time) (found map[K]V, whole bool, err error) {
	if found, err = k.lately(ctx, from); err != nil || from.IsZero() || k.TTL < time.Second {
		return found, err == nil, err
	}
	return k.older(ctx, from, never)
}

// older is back for who goes on with what there is where that is not all.
func (k *Kept[K, V]) older(ctx context.Context, from time.Time, enough func(map[K]V) bool) (found map[K]V, whole bool, err error) {
	found, whole, err = k.back(ctx, from, enough)
	if ctx.Err() == nil {
		err = nil
	}
	return found, whole, err
}

const (
	// justNow is how lately a reading must have been for another to be no use.
	justNow = 2 * time.Second
	// late is how much of what was read before Having reads again.
	late = time.Minute
)

// Having gives what was found. When that has not what is looked for, what came since the last reading is read as well, for
// a service that began to send a moment ago is not one that is not there. And then the older records since a time, for which it
// waits as long as All does. Where it has what is looked for it does not wait: whole is then false, as in Known, and the older
// records are read behind it all the same, since they may have more of that name. What is not there in the end is looked for
// among what came late, soon.
func (k *Kept[K, V]) Having(ctx context.Context, from time.Time, has func(map[K]V) bool) (found map[K]V, whole bool, err error) {
	if found, err = k.lately(ctx, from); err != nil || k.TTL < time.Second {
		return found, err == nil, err
	}
	if !has(found) && !Glances(ctx) {
		if found, err = k.newest(ctx); err != nil {
			return nil, false, err
		}
	}
	whole = true
	if !from.IsZero() {
		found, whole, err = k.older(ctx, from, has)
	}
	if err == nil && !has(found) {
		k.Sooner()
	}
	return found, whole, err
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
		ctx, cancel := context.WithTimeout(context.Background(), longestPart)
		defer cancel()
		_, _ = k.All(ctx, Lately)
	}()
}

const (
	// most is how many things one of many names, or how many answers, are kept, and mostHeld how many bytes these take by
	// what is said of them, their names included.
	most, mostHeld = 4096, 64 << 20
)

// Each keeps a thing for each of many names. Where there are too many it forgets the one that nobody has asked for the
// longest.
type Each[V any] struct {
	mu   sync.Mutex
	held map[string]*one[V]
	size int
	turn uint64
}

type one[V any] struct {
	thing V
	turn  uint64
}

// Of gives the thing of a name, which make makes the first time.
func (e *Each[V]) Of(name string, make func() V) V {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.turn++
	if held := e.held[name]; held != nil {
		held.turn = e.turn
		return held.thing
	}
	if e.held == nil {
		e.held = map[string]*one[V]{}
	}
	made := &one[V]{make(), e.turn}
	e.held[name] = made
	e.size += len(name)
	for len(e.held) > 1 && (len(e.held) > most || e.size > mostHeld) {
		last := name
		for other, held := range e.held {
			if held.turn < e.held[last].turn {
				last = other
			}
		}
		delete(e.held, last)
		e.size -= len(last)
	}
	return made.thing
}

// Told keeps the answers of single questions by their text for as long as Kept keeps what it found.
type Told[V any] struct {
	Keeping
	// Size is about how many bytes an answer takes.
	Size func(V) int

	mu   sync.Mutex
	told map[string]told[V]
	size int
}

type told[V any] struct {
	answer V
	at     time.Time
	size   int
}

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
	size := len(question) + k.Size(answer)
	if size > mostHeld/16 {
		return answer, nil
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.told[question].at.After(at) { // another has asked it later
		return answer, nil
	}
	for other, one := range k.told {
		if other == question || at.Sub(one.at) >= k.TTL {
			delete(k.told, other)
			k.size -= one.size
		}
	}
	if k.told == nil || len(k.told) >= most || k.size+size > mostHeld {
		k.told, k.size = map[string]told[V]{}, 0
	}
	k.told[question] = told[V]{answer, at, size}
	k.size += size
	return answer, nil
}
