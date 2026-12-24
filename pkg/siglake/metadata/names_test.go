package metadata

import (
	"context"
	"log/slog"
	"maps"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/SigNoz/signoz/pkg/flagger/flaggertest"
	"github.com/SigNoz/signoz/pkg/instrumentation/instrumentationtest"
	"github.com/SigNoz/signoz/pkg/siglake/logs"
	"github.com/SigNoz/signoz/pkg/siglake/metrics"
	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	"github.com/SigNoz/signoz/pkg/siglake/store"
	"github.com/SigNoz/signoz/pkg/siglake/traces"
	"github.com/SigNoz/signoz/pkg/types/metrictypes"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
	"github.com/SigNoz/signoz/pkg/types/spantypes"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes/telemetrytypestest"
	"github.com/SigNoz/signoz/pkg/valuer"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sent is a name that a log had at a time, in one of its maps: set 0 is the record's own, 1 the resource's.
type sent struct {
	at     time.Time
	set, m int
	name   string
}

// heldLogs is a Siglake that has logs with these names, and says what names they have.
type heldLogs struct {
	store.Store
	keeping store.Keeping

	mu     sync.Mutex
	logs   []sent
	reads  int
	shared map[string]any
	// goOn holds the reading of older records up.
	goOn chan struct{}
}

func (*heldLogs) Table(name string) string { return "w." + name }
func (h *heldLogs) Keeping() store.Keeping { return h.keeping }
func (h *heldLogs) Shared(name string, make func() any) any {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.shared == nil {
		h.shared = map[string]any{}
	}
	if h.shared[name] == nil {
		h.shared[name] = make()
	}
	return h.shared[name]
}

var readFrom = regexp.MustCompile(`^select distinct 0 as s, 0 as m, k from \(select unnest\(map_keys\(log_attributes\)\) as k from w\.logs where (?:timestamp_ns >= (\d+)|true)(?: and timestamp_ns < (\d+))?\)`)

func (h *heldLogs) Ask(_ context.Context, sql string) (driver.Rows, error) {
	if from := readFrom.FindStringSubmatch(sql); h.goOn != nil && from != nil && from[2] != "" {
		<-h.goOn
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	answer := &names{}
	nanos := func(text string) time.Time {
		n, _ := strconv.ParseInt(text, 10, 64)
		return time.Unix(0, n)
	}
	if from := readFrom.FindStringSubmatch(sql); from != nil {
		h.reads++
		for _, one := range h.logs {
			if !one.at.Before(nanos(from[1])) && (from[2] == "" || one.at.Before(nanos(from[2]))) {
				answer.rows = append(answer.rows, []any{one.set, one.m, one.name})
			}
		}
	}
	return answer, nil
}

type names struct {
	driver.Rows
	rows [][]any
	at   int
}

func (n *names) Next() bool { n.at++; return n.at <= len(n.rows) }
func (*names) Close() error { return nil }
func (*names) Err() error   { return nil }
func (n *names) Scan(into ...any) error {
	for i, value := range n.rows[n.at-1] {
		switch to := into[i].(type) {
		case *int:
			*to = value.(int)
		case *string:
			*to = value.(string)
		}
	}
	return nil
}

func TestNamesThatOnlyOlderRecordsHave(t *testing.T) {
	now := time.Now()
	ago := func(hours float64) time.Time { return now.Add(-time.Duration(hours * float64(time.Hour))) }
	const own, ofResource, text, yesOrNo = 0, 1, 0, 3
	// ask gives the contexts in which the names of a filter were found, over the hours before now that it is about.
	type question struct {
		names    []string
		from, to float64
		fuzzy    bool
	}
	begin := func(t *testing.T, lookback time.Duration, logs ...sent) (*heldLogs, func(question) map[string]string) {
		held := &heldLogs{logs: logs, keeping: store.Keeping{TTL: time.Minute, Lookback: lookback}}
		m := New(instrumentationtest.New().ToProviderSettings(), held, flaggertest.New(t)).(*metadata)
		require.Eventually(t, func() bool { return m.logs.Covers(now) }, 5*time.Second, time.Millisecond)
		return held, func(q question) map[string]string {
			var selectors []*telemetrytypes.FieldKeySelector
			for _, name := range q.names {
				one := &telemetrytypes.FieldKeySelector{Name: name, Signal: telemetrytypes.SignalLogs, SelectorMatchType: telemetrytypes.FieldSelectorMatchTypeExact}
				if q.fuzzy {
					one.SelectorMatchType = telemetrytypes.FieldSelectorMatchTypeFuzzy
				}
				selectors = append(selectors, one)
			}
			if q.from != 0 {
				sqlgen.Within(selectors, uint64(ago(q.from).UnixNano()), uint64(ago(q.to).UnixNano()))
			}
			keys, _, err := m.GetKeysMulti(context.Background(), valuer.UUID{}, selectors)
			require.NoError(t, err)
			found := map[string]string{}
			for name, each := range keys {
				var contexts []string
				for _, key := range each {
					// Those of every log are not of interest here.
					if key.FieldContext == telemetrytypes.FieldContextAttribute || key.FieldContext == telemetrytypes.FieldContextResource {
						contexts = append(contexts, key.FieldContext.StringValue()+" "+key.FieldDataType.StringValue())
					}
				}
				if len(contexts) > 0 {
					found[name] = strings.Join(contexts, ", ")
				}
			}
			return found
		}
	}
	day := 24 * time.Hour
	old, lately := sent{ago(50), ofResource, text, "cloud.region"}, sent{ago(1), own, text, "way"}

	t.Run("in a filter", func(t *testing.T) {
		held, ask := begin(t, day, old, lately)
		assert.Empty(t, ask(question{names: []string{"cloud.region"}}), "nobody said of when")
		assert.Empty(t, ask(question{names: []string{"cloud.region"}, from: 40}), "it was not sent since then")
		assert.Equal(t, map[string]string{"cloud.region": "resource string", "way": "attribute string"}, ask(question{names: []string{"cloud.region", "way"}, from: 60, to: 40}))
		reads := held.reads
		ask(question{names: []string{"cloud.region", "way"}, from: 60, to: 40})
		ask(question{names: []string{"cloud.region", "way"}, from: 55, to: 40})
		assert.Equal(t, reads, held.reads, "the older ones are read once")
	})
	t.Run("in a filter, when it was something else before", func(t *testing.T) {
		_, ask := begin(t, day, lately, sent{ago(50), own, yesOrNo, "way"}, sent{ago(51), ofResource, text, "way"}, sent{ago(50), own, text, "severity_text"})
		assert.Equal(t, map[string]string{"way": "attribute string"}, ask(question{names: []string{"way", "severity_text"}, from: 2}))
		before := question{names: []string{"way", "severity_text"}, from: 60}
		assert.Equal(t, map[string]string{"way": "attribute string"}, ask(before), "a name that is known is not waited for")
		assert.Eventually(t, func() bool {
			return maps.Equal(map[string]string{"way": "resource string, attribute bool, attribute string", "severity_text": "attribute string"}, ask(before))
		}, 5*time.Second, time.Millisecond)
	})
	t.Run("in a list", func(t *testing.T) {
		held, ask := begin(t, day, old, lately)
		assert.Equal(t, map[string]string{"way": "attribute string"}, ask(question{names: []string{""}, fuzzy: true}))
		assert.Equal(t, 1, held.reads)
		both := map[string]string{"cloud.region": "resource string", "way": "attribute string"}
		assert.Equal(t, both, ask(question{names: []string{""}, fuzzy: true, from: 60}))
		assert.Equal(t, 3, held.reads, "a day more, and the rest")
		assert.Equal(t, both, ask(question{names: []string{""}, fuzzy: true, from: 59}))
		assert.Equal(t, 3, held.reads)
	})
}

// A question whose names are known, or are columns', is answered before the older records are read for names, and says so where
// that may matter.
func TestAnswersSayWhatIsUnread(t *testing.T) {
	now, ctx, settings, fl := time.Now(), context.Background(), instrumentationtest.New().ToProviderSettings(), flaggertest.New(t)
	held := &heldLogs{logs: []sent{{now.Add(-time.Hour), 0, 0, "way"}}, keeping: store.Keeping{TTL: time.Minute, Lookback: 24 * time.Hour}, goOn: make(chan struct{})}
	m := New(settings, held, fl).(*metadata)
	require.Eventually(t, func() bool { return m.logs.Covers(now) }, 5*time.Second, time.Millisecond)
	ask := func(hours int, filter string, shown ...string) []string {
		var fields []telemetrytypes.TelemetryFieldKey
		for _, name := range shown {
			fields = append(fields, telemetrytypes.TelemetryFieldKey{Name: name})
		}
		var newest []qbtypes.OrderBy // as the explorer asks
		for _, name := range []string{"timestamp", "id"} {
			newest = append(newest, qbtypes.OrderBy{Key: qbtypes.OrderByKey{TelemetryFieldKey: telemetrytypes.TelemetryFieldKey{Name: name}}, Direction: qbtypes.OrderDirectionDesc})
		}
		statement, err := logs.NewStatementBuilder(settings, held, m, fl, 0).Build(ctx, valuer.UUID{}, uint64(now.Add(-time.Duration(hours)*time.Hour).UnixMilli()), uint64(now.UnixMilli()), qbtypes.RequestTypeRaw,
			qbtypes.QueryBuilderQuery[qbtypes.LogAggregation]{Signal: telemetrytypes.SignalLogs, Limit: 10, SelectFields: fields, Order: newest, Filter: &qbtypes.Filter{Expression: filter}}, nil)
		require.NoError(t, err)
		return statement.Warnings
	}
	begun := time.Now()
	assert.Empty(t, ask(1, "way = 'in'"))
	assert.Empty(t, ask(720, "", "body", "severity_text"), "every record has these")
	assert.Equal(t, []string{sqlgen.OlderUnread}, ask(720, "severity_text = 'ERROR'"), "an older one may have an attribute of the name")
	assert.Equal(t, []string{sqlgen.OlderUnread}, ask(720, "way = 'in' AND severity_text = 'ERROR'"))
	_, whole, err := m.GetKeysMulti(ctx, valuer.UUID{}, []*telemetrytypes.FieldKeySelector{{Name: "way", Signal: telemetrytypes.SignalLogs, SelectorMatchType: telemetrytypes.FieldSelectorMatchTypeExact, StartUnixMilli: now.Add(-720 * time.Hour).UnixMilli()}})
	require.NoError(t, err)
	assert.False(t, whole)
	assert.Less(t, time.Since(begun), 5*time.Second)
	close(held.goOn)
	assert.Eventually(t, func() bool { return len(ask(720, "way = 'in' AND severity_text = 'ERROR'")) == 0 }, 5*time.Second, time.Millisecond)
}

// whose keeps what it is asked for the names of.
type whose struct {
	telemetrytypes.MetadataStore
	asked []*telemetrytypes.FieldKeySelector
}

func (w *whose) GetKeysMulti(ctx context.Context, orgID valuer.UUID, selectors []*telemetrytypes.FieldKeySelector) (map[string][]*telemetrytypes.TelemetryFieldKey, bool, error) {
	w.asked = append(w.asked, selectors...)
	return w.MetadataStore.GetKeysMulti(ctx, orgID, selectors)
}

// A name that only older records have is found by the time that a question is about, so each kind of question tells it.
func TestQuestionsSayTheirTime(t *testing.T) {
	const start, end = 1_797_900_000_000, 1_797_903_600_000
	ctx, org, settings, fl := context.Background(), valuer.UUID{}, instrumentationtest.New().ToProviderSettings(), flaggertest.New(t)
	held, filter := &heldLogs{keeping: store.Keeping{TTL: time.Minute}}, &qbtypes.Filter{Expression: "way = 'in'"}
	bounds := &spantypes.TraceBounds{Start: time.UnixMilli(start), End: time.UnixMilli(end)}
	for name, ask := range map[string]func(telemetrytypes.MetadataStore){
		"logs": func(m telemetrytypes.MetadataStore) {
			_, _ = logs.NewStatementBuilder(settings, held, m, fl, 0).Build(ctx, org, start, end, qbtypes.RequestTypeScalar, qbtypes.QueryBuilderQuery[qbtypes.LogAggregation]{Signal: telemetrytypes.SignalLogs, Filter: filter, Aggregations: []qbtypes.LogAggregation{{Expression: "count()"}}}, nil)
		},
		"spans": func(m telemetrytypes.MetadataStore) {
			_, _ = traces.NewStatementBuilder(settings, held, m, fl, 0).Build(ctx, org, start, end, qbtypes.RequestTypeScalar, qbtypes.QueryBuilderQuery[qbtypes.TraceAggregation]{Signal: telemetrytypes.SignalTraces, Filter: filter, Aggregations: []qbtypes.TraceAggregation{{Expression: "count()"}}}, nil)
		},
		"a trace": func(m telemetrytypes.MetadataStore) {
			_, _ = traces.NewTraceStore(settings, held, m, fl).SearchTraceSpans(ctx, org, "0123", bounds, filter.Expression)
		},
		"a metric": func(m telemetrytypes.MetadataStore) {
			_, _ = metrics.NewStatementBuilder(settings, held, m, fl).Build(ctx, org, start, end, qbtypes.RequestTypeTimeSeries, qbtypes.QueryBuilderQuery[qbtypes.MetricAggregation]{Signal: telemetrytypes.SignalMetrics, Filter: filter, StepInterval: qbtypes.Step{Duration: time.Minute}, Aggregations: []qbtypes.MetricAggregation{{MetricName: "m", Type: metrictypes.GaugeType, TimeAggregation: metrictypes.TimeAggregationAvg, SpaceAggregation: metrictypes.SpaceAggregationSum}}}, nil)
		},
		"the metrics' pages": func(m telemetrytypes.MetadataStore) {
			_, _, _ = metrics.FilterOf(ctx, org, m, fl, slog.New(slog.DiscardHandler), filter.Expression, start, end)
		},
	} {
		asked := &whose{MetadataStore: telemetrytypestest.NewMockMetadataStore()}
		ask(asked)
		require.NotEmpty(t, asked.asked, name)
		for _, one := range asked.asked {
			assert.EqualValues(t, start, one.StartUnixMilli, "%s: %s", name, one.Name)
			assert.InDelta(t, end, one.EndUnixMilli, 1, "%s: %s", name, one.Name)
		}
	}
}
