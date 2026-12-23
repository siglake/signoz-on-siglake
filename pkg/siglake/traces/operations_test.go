package traces

import (
	"context"
	"regexp"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/SigNoz/signoz/pkg/siglake/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// job is a span without a parent, which is there to be asked about when it has ended.
type job struct {
	service     string
	begun, over time.Time
}

// heldJobs is a Siglake that has these spans.
type heldJobs struct {
	store.Store
	lookback time.Duration
	mu       sync.Mutex
	jobs     []job
	shared   map[string]any
}

func (*heldJobs) Table(name string) string { return "w." + name }
func (h *heldJobs) Keeping() store.Keeping {
	return store.Keeping{TTL: time.Second, Lookback: h.lookback}
}

func (h *heldJobs) Shared(name string, make func() any) any {
	if h.shared == nil {
		h.shared = map[string]any{}
	}
	if h.shared[name] == nil {
		h.shared[name] = make()
	}
	return h.shared[name]
}

var since = regexp.MustCompile(`where timestamp_ns >= (\d+) and end_timestamp_ns >= (\d+)(?: and timestamp_ns < (\d+))? and parent_span_id is null group by`)

func (h *heldJobs) Ask(_ context.Context, sql string) (driver.Rows, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	answer := &lasts{}
	asked := since.FindStringSubmatch(sql)
	for _, one := range h.jobs {
		begun, _ := strconv.ParseInt(asked[1], 10, 64)
		over, _ := strconv.ParseInt(asked[2], 10, 64)
		until, err := strconv.ParseInt(asked[3], 10, 64)
		if one.begun.UnixNano() >= begun && one.over.UnixNano() >= over && (err != nil || one.begun.UnixNano() < until) {
			answer.jobs = append(answer.jobs, one)
		}
	}
	return answer, nil
}

type lasts struct {
	driver.Rows
	jobs []job
	at   int
}

func (l *lasts) Next() bool { l.at++; return l.at <= len(l.jobs) }
func (*lasts) Close() error { return nil }
func (*lasts) Err() error   { return nil }
func (l *lasts) Scan(into ...any) error {
	one := l.jobs[l.at-1]
	*into[0].(*string), *into[1].(*string), *into[2].(*int64) = one.service, "run", one.begun.UnixNano()
	return nil
}

// A span has the time at which it began and comes when it has ended. The list of services is made of these names, and one that
// is not among them is not in the list.
func TestOperationsOfLongSpans(t *testing.T) {
	now := time.Now()
	ago := func(minutes int) time.Time { return now.Add(-time.Duration(minutes) * time.Minute) }
	held := &heldJobs{lookback: time.Hour, jobs: []job{{"web", ago(1), ago(1)}, {"nightly", ago(90), ago(5)}, {"yesterday's", ago(1440), ago(1400)}}}
	services := func(minutes int) []string {
		found, err := OperationsOf(held).Since(context.Background(), uint64(ago(minutes).UnixNano()))
		require.NoError(t, err)
		var names []string
		for _, one := range found {
			names = append(names, one.Service)
		}
		return names
	}
	assert.ElementsMatch(t, []string{"web"}, services(30))
	kept := &OperationsOf(held).kept
	assert.False(t, kept.Covers(ago(61)), "an hour was read")
	found, err := kept.All(context.Background(), store.Lately)
	require.NoError(t, err)
	assert.Contains(t, found, Operation{"nightly", "run"}, "it began before what is read at first, and ended within it")
	assert.NotContains(t, found, Operation{"yesterday's", "run"})

	// One that comes while the server runs, of a service that is new and of one that was known by an older span.
	held.mu.Lock()
	held.jobs = append(held.jobs, job{"import", ago(40), ago(0)}, job{"nightly", ago(35), ago(0)})
	held.mu.Unlock()
	assert.Eventually(t, func() bool { return len(services(50)) == 3 }, 5*time.Second, 50*time.Millisecond)
	assert.ElementsMatch(t, []string{"web", "import", "nightly"}, services(50))
}
