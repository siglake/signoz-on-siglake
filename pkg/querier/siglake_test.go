package querier

import (
	"context"
	"log/slog"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/flagger/flaggertest"
	"github.com/SigNoz/signoz/pkg/instrumentation/instrumentationtest"
	"github.com/SigNoz/signoz/pkg/siglake/client"
	"github.com/SigNoz/signoz/pkg/siglake/logs"
	"github.com/SigNoz/signoz/pkg/siglake/metadata"
	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	siglakestore "github.com/SigNoz/signoz/pkg/siglake/store"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
	"github.com/SigNoz/signoz/pkg/valuer"
)

// oneValue is a Siglake that answers each question with one text. It keeps what it was asked.
type oneValue struct {
	siglakestore.Store
	keeping siglakestore.Keeping
	shared  map[string]any
	asked   []string
	fails   error
}

func (s *oneValue) Table(name string) string      { return "w." + name }
func (s *oneValue) Keeping() siglakestore.Keeping { return s.keeping }
func (s *oneValue) ClickhouseDB() clickhouse.Conn { return oneConn{s: s} }
func (s *oneValue) Shared(name string, make func() any) any {
	if s.shared[name] == nil {
		s.shared[name] = make()
	}
	return s.shared[name]
}

type oneConn struct {
	clickhouse.Conn
	s *oneValue
}

func (c oneConn) Query(_ context.Context, sql string, _ ...any) (driver.Rows, error) {
	if c.s.fails != nil {
		return nil, c.s.fails
	}
	text, _, ok := sqlgen.Open(sql)
	if !ok {
		return nil, errors.NewInternalf(errors.CodeInternal, "not this program's: %s", sql)
	}
	c.s.asked = append(c.s.asked, text)
	return &oneRow{}, nil
}

type oneRow struct {
	driver.Rows
	given bool
}

func (r *oneRow) Next() bool                       { given := r.given; r.given = true; return !given }
func (r *oneRow) Close() error                     { return nil }
func (r *oneRow) Err() error                       { return nil }
func (r *oneRow) ColumnTypes() []driver.ColumnType { return []driver.ColumnType{textColumn{}} }
func (r *oneRow) Scan(to ...any) error             { *(to[0].(*string)) = "a"; return nil }

type textColumn struct{ driver.ColumnType }

func (textColumn) ScanType() reflect.Type { return reflect.TypeFor[string]() }

// Why Siglake's reader does not answer is said to who asked. A fault is not, as in SigNoz.
func TestWhyTheReaderDoesNotAnswer(t *testing.T) {
	why := errors.NewInvalidInputf(client.CodeQuestion, "Siglake did not take the question: the question is too long a chain")
	for given, want := range map[error]error{why: why, errors.NewInternalf(client.CodeFailed, "a fault"): nil} {
		q := &builderQuery[qbtypes.LogAggregation]{telemetryStore: &oneValue{fails: given}}
		_, err := q.executeWithContext(t.Context(), "select 1", nil)
		if want == nil {
			assert.ErrorContains(t, err, "Something went wrong on our end")
			continue
		}
		assert.Equal(t, want, err)
	}
}

// How far back a dashboard's variable looks for the labels of series.
func TestVariableValuesLookBack(t *testing.T) {
	const asks = "SELECT DISTINCT JSONExtractString(labels, 'host.name') FROM signoz_metrics.distributed_time_series_v4 WHERE metric_name = 'm'"
	hoursAgo := func(n float64) map[string]any { // as the page of a dashboard sends its range
		return map[string]any{"start_timestamp_ms": float64(time.Now().UnixMilli()) - n*3.6e6}
	}
	for name, c := range map[string]struct {
		statement string
		lookback  time.Duration
		variables map[string]any
		back      time.Duration // 0 for no beginning
	}{
		"NoTime":                  {statement: asks, lookback: 24 * time.Hour, back: 24 * time.Hour},
		"ShorterRange":            {statement: asks, lookback: 24 * time.Hour, variables: hoursAgo(1), back: 24 * time.Hour},
		"LongerRange":             {statement: asks, lookback: 24 * time.Hour, variables: hoursAgo(72), back: 72 * time.Hour},
		"Everything":              {statement: asks, variables: hoursAgo(1)},
		"ItsOwnTime":              {statement: asks + " AND unix_milli >= {{.start_timestamp_ms}}", lookback: 24 * time.Hour, variables: hoursAgo(2), back: 2 * time.Hour},
		"ItsOwnLongerTime":        {statement: asks + " AND unix_milli >= {{.start_timestamp_ms}}", lookback: 24 * time.Hour, variables: hoursAgo(72), back: 72 * time.Hour},
		"ItsOwnTimeIsAnEnd":       {statement: asks + " AND unix_milli < {{.start_timestamp_ms}}", lookback: 24 * time.Hour, variables: hoursAgo(2)},
		"ItsOwnTimeAndEverything": {statement: asks + " AND unix_milli >= {{.start_timestamp_ms}}", variables: hoursAgo(2), back: 2 * time.Hour},
	} {
		t.Run(name, func(t *testing.T) {
			store := &oneValue{keeping: siglakestore.Keeping{TTL: time.Minute, Lookback: c.lookback}, shared: map[string]any{}}
			q := &querier{logger: slog.New(slog.DiscardHandler), fl: flaggertest.New(t), telemetryStore: store}
			answer, err := q.QueryVariableValues(t.Context(), valuer.UUID{}, &qbtypes.VariableValuesRequest{Query: c.statement, Variables: c.variables})
			require.NoError(t, err)
			assert.Equal(t, []any{"a"}, answer.VariableValues)
			require.Len(t, store.asked, 1)
			begins := regexp.MustCompile(`timestamp_ns >= (\d+)`).FindStringSubmatch(store.asked[0])
			if c.back == 0 {
				assert.Nil(t, begins, store.asked[0])
				return
			}
			require.NotNil(t, begins, store.asked[0])
			at, err := strconv.ParseInt(begins[1], 10, 64)
			require.NoError(t, err)
			// This program's own beginning is the start of the hour it is in. A time of the statement's own is one of series,
			// which the table named keeps by the hour: the next.
			middle := 30 * time.Minute
			if c.statement == asks {
				middle = -middle
				assert.Zero(t, at%time.Hour.Nanoseconds())
			}
			assert.WithinDuration(t, time.Now().Add(middle-c.back), time.Unix(0, at), 31*time.Minute)

			// The same question is not asked again within the minute, and another is.
			_, err = q.QueryVariableValues(t.Context(), valuer.UUID{}, &qbtypes.VariableValuesRequest{Query: c.statement, Variables: c.variables})
			require.NoError(t, err)
			assert.Len(t, store.asked, 1)
			_, err = q.QueryVariableValues(t.Context(), valuer.UUID{}, &qbtypes.VariableValuesRequest{Query: c.statement + " AND metric_name != 'n'", Variables: c.variables})
			require.NoError(t, err)
			assert.Len(t, store.asked, 2)
		})
	}
}

// moved is a Siglake with two logs, a new one in which something is a text and an old one in which it was a number. What the
// older records have it does not say before it may.
type moved struct {
	siglakestore.Store
	old, recent time.Time
	goOn        chan struct{}

	mu     sync.Mutex
	shared map[string]any
	asked  int
}

func (*moved) Table(name string) string { return "w." + name }
func (*moved) Keeping() siglakestore.Keeping {
	return siglakestore.Keeping{TTL: time.Minute, Lookback: 24 * time.Hour}
}
func (m *moved) ClickhouseDB() clickhouse.Conn { return movedConn{m: m} }
func (m *moved) Shared(name string, make func() any) any {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.shared[name] == nil {
		m.shared[name] = make()
	}
	return m.shared[name]
}

func (m *moved) Ask(_ context.Context, sql string) (driver.Rows, error) {
	if !strings.HasPrefix(sql, "select distinct 0 as s, 0 as m, k from (select unnest(map_keys(log_attributes))") {
		return &table{}, nil
	}
	if strings.Contains(sql, "timestamp_ns < ") {
		<-m.goOn
		return &table{rows: [][]any{{0, 1, "way"}}}, nil
	}
	return &table{rows: [][]any{{0, 0, "way"}}}, nil
}

type movedConn struct {
	clickhouse.Conn
	m *moved
}

var asksFrom = regexp.MustCompile(`timestamp_ns >= (\d+) and timestamp_ns < (\d+)`)

func (c movedConn) Query(_ context.Context, sealed string, _ ...any) (driver.Rows, error) {
	c.m.mu.Lock()
	defer c.m.mu.Unlock()
	c.m.asked++
	sql, _, _ := sqlgen.Open(sealed)
	during := asksFrom.FindStringSubmatch(sql)
	if during == nil {
		return nil, errors.NewInternalf(errors.CodeInternal, "of what time: %s", sql)
	}
	from, _ := strconv.ParseInt(during[1], 10, 64)
	until, _ := strconv.ParseInt(during[2], 10, 64)
	answer := &table{names: []string{"ts", "__result_0"}, types: []reflect.Type{reflect.TypeFor[time.Time](), reflect.TypeFor[float64]()}}
	for looked, at := range map[string]time.Time{"log_attributes_int['way']": c.m.old, "log_attributes['way']": c.m.recent, "severity_text": c.m.recent} {
		if ns := at.UnixNano(); ns >= from && ns < until && strings.Contains(sql, looked) {
			answer.rows = append(answer.rows, []any{at, 1.0})
		}
	}
	return answer, nil
}

type table struct {
	driver.Rows
	names []string
	types []reflect.Type
	rows  [][]any
	at    int
}

type columnOf struct {
	driver.ColumnType
	scans reflect.Type
}

func (c columnOf) ScanType() reflect.Type { return c.scans }

func (t *table) Next() bool        { t.at++; return t.at <= len(t.rows) }
func (*table) Close() error        { return nil }
func (*table) Err() error          { return nil }
func (t *table) Columns() []string { return t.names }
func (t *table) ColumnTypes() []driver.ColumnType {
	var types []driver.ColumnType
	for _, scans := range t.types {
		types = append(types, columnOf{scans: scans})
	}
	return types
}
func (t *table) Scan(into ...any) error {
	for i, value := range t.rows[t.at-1] {
		reflect.ValueOf(into[i]).Elem().Set(reflect.ValueOf(value))
	}
	return nil
}

// An answer that says that not all names were read is true for a moment only. It is not kept, in whichever way it was put
// together, so that who asks again has the older records too; and what is whole is kept as ever.
func TestAnswersThatSayWhatIsUnreadAreNotKept(t *testing.T) {
	hour := time.Now().Truncate(time.Hour).Add(-time.Hour)
	for name, c := range map[string]struct {
		kept  time.Duration // what was asked about before
		later time.Duration // by how much the start is after a whole step
	}{
		"NothingWasKept":                {},
		"SomeWasKept":                   {kept: 12 * time.Hour},
		"SomeWasKeptAndTwoPartsWereNot": {kept: 12 * time.Hour, later: 7 * time.Minute},
	} {
		t.Run(name, func(t *testing.T) {
			siglake := &moved{old: hour.Add(-50 * time.Hour), recent: hour.Add(-3 * time.Hour), goOn: make(chan struct{}), shared: map[string]any{}}
			settings, fl := instrumentationtest.New().ToProviderSettings(), flaggertest.New(t)
			names := metadata.New(settings, siglake, fl)
			q := New(settings, siglake, names, nil, nil, nil, logs.NewStatementBuilder(settings, siglake, names, fl, 0), nil, nil, nil, nil, NewBucketCache(settings, createTestCache(t), cacheTTL, defaultFluxInterval), fl, 0, 0)
			ask := func(start time.Time) (found int, unread bool) {
				answer, err := q.QueryRange(t.Context(), valuer.UUID{}, &qbtypes.QueryRangeRequest{
					Start: uint64(start.UnixMilli()), End: uint64(hour.UnixMilli()), RequestType: qbtypes.RequestTypeTimeSeries,
					CompositeQuery: qbtypes.CompositeQuery{Queries: []qbtypes.QueryEnvelope{{Type: qbtypes.QueryTypeBuilder, Spec: qbtypes.QueryBuilderQuery[qbtypes.LogAggregation]{
						Name: "A", Signal: telemetrytypes.SignalLogs, StepInterval: qbtypes.Step{Duration: time.Hour},
						Filter: &qbtypes.Filter{Expression: "way = '3'"}, Aggregations: []qbtypes.LogAggregation{{Expression: "count()"}},
					}}}},
				})
				require.NoError(t, err)
				for _, of := range answer.Data.Results[0].(*qbtypes.TimeSeriesData).Aggregations {
					for _, series := range of.Series {
						found += len(series.Values)
					}
				}
				if answer.Warning != nil {
					for _, one := range answer.Warning.Warnings {
						unread = unread || one.Message == sqlgen.OlderUnread
					}
				}
				time.Sleep(10 * time.Millisecond) // as long as the cache takes to have it
				return found, unread
			}
			if c.kept > 0 {
				found, unread := ask(hour.Add(-c.kept))
				assert.Equal(t, 1, found)
				assert.False(t, unread)
			}
			start := hour.Add(c.later - 72*time.Hour)
			for range 2 {
				found, unread := ask(start)
				assert.Equal(t, 1, found)
				assert.True(t, unread)
			}
			close(siglake.goOn)
			require.Eventually(t, func() bool {
				_, whole, err := names.(sqlgen.Names).KeysOf(t.Context(), []*telemetrytypes.FieldKeySelector{{Name: "way", Signal: telemetrytypes.SignalLogs, SelectorMatchType: telemetrytypes.FieldSelectorMatchTypeExact, StartUnixMilli: start.UnixMilli()}}, nil)
				return whole && err == nil
			}, 5*time.Second, time.Millisecond)
			found, unread := ask(start)
			assert.Equal(t, 2, found, "asked again when the older records are read")
			assert.False(t, unread)
			before := siglake.asked
			found, _ = ask(start)
			assert.Equal(t, 2, found)
			assert.LessOrEqual(t, siglake.asked, before+1, "of what is whole no more is asked again than a part of a step")
		})
	}
}

// asking asks for a chart of the logs that meet a filter, hour by hour, and gives how many there are.
func (m *moved) asking(t *testing.T) (ask func(filter string, start, end time.Time) int) {
	settings, fl := instrumentationtest.New().ToProviderSettings(), flaggertest.New(t)
	names := metadata.New(settings, m, fl)
	q := New(settings, m, names, nil, nil, nil, logs.NewStatementBuilder(settings, m, names, fl, 0), nil, nil, nil, nil, NewBucketCache(settings, createTestCache(t), cacheTTL, defaultFluxInterval), fl, 0, 0)
	return func(filter string, start, end time.Time) (found int) {
		answer, err := q.QueryRange(t.Context(), valuer.UUID{}, &qbtypes.QueryRangeRequest{
			Start: uint64(start.UnixMilli()), End: uint64(end.UnixMilli()), RequestType: qbtypes.RequestTypeTimeSeries,
			CompositeQuery: qbtypes.CompositeQuery{Queries: []qbtypes.QueryEnvelope{{Type: qbtypes.QueryTypeBuilder, Spec: qbtypes.QueryBuilderQuery[qbtypes.LogAggregation]{
				Name: "A", Signal: telemetrytypes.SignalLogs, StepInterval: qbtypes.Step{Duration: time.Hour},
				Filter: &qbtypes.Filter{Expression: filter}, Aggregations: []qbtypes.LogAggregation{{Expression: "count()"}},
			}}}},
		})
		require.NoError(t, err)
		for _, of := range answer.Data.Results[0].(*qbtypes.TimeSeriesData).Aggregations {
			for _, series := range of.Series {
				found += len(series.Values)
			}
		}
		time.Sleep(10 * time.Millisecond) // as long as the cache takes to have it
		return found
	}
}

// An answer that was kept is given again only while the names in the question are what they were for it.
func TestAnswersAreKeptForWhatTheNamesWere(t *testing.T) {
	hour := time.Now().Truncate(time.Hour).Add(-time.Hour)
	// The number came late: only who reads the older records learns of it.
	siglake := &moved{old: hour.Add(-5 * time.Hour), recent: hour.Add(-3 * time.Hour), goOn: make(chan struct{}), shared: map[string]any{}}
	ask := siglake.asking(t)
	half := hour.Add(-12 * time.Hour)
	assert.Equal(t, 1, ask("way = '3'", half, hour))
	before := siglake.asked
	assert.Equal(t, 1, ask("way = '3'", half, hour))
	assert.Equal(t, 1, ask("way = '3'", half.Add(time.Hour), hour))
	assert.Equal(t, before, siglake.asked, "it is kept, and for a part of that time as well")

	// For a column nothing is waited for. But an older record may have an attribute of its name.
	for range 2 {
		before = siglake.asked
		assert.Equal(t, 1, ask("severity_text = 'INFO'", hour.Add(-72*time.Hour), hour))
		assert.Equal(t, before+1, siglake.asked, "not kept")
	}

	close(siglake.goOn)
	require.Eventually(t, func() bool { return ask("way = '3'", half, hour) == 2 }, 5*time.Second, time.Millisecond, "asked anew now that the name is known as a number")
	before = siglake.asked
	assert.Equal(t, 2, ask("way = '3'", half, hour))
	assert.Equal(t, before, siglake.asked)
	require.Eventually(t, func() bool {
		before = siglake.asked
		assert.Equal(t, 1, ask("severity_text = 'INFO'", hour.Add(-72*time.Hour), hour))
		return siglake.asked == before
	}, 5*time.Second, time.Millisecond, "kept, now that all is read")
}

// A chart that is looked at again a little later is the same question, whose answers are kept.
func TestKeptAsIsTheSameAtAnyTime(t *testing.T) {
	siglake := &moved{goOn: make(chan struct{}), shared: map[string]any{}}
	settings, fl := instrumentationtest.New().ToProviderSettings(), flaggertest.New(t)
	names := metadata.New(settings, siglake, fl)
	end := time.Now()
	of := func(filter, aggregation string, start, end time.Time) string {
		spec := qbtypes.QueryBuilderQuery[qbtypes.LogAggregation]{Name: "A", Signal: telemetrytypes.SignalLogs, StepInterval: qbtypes.Step{Duration: time.Minute},
			Filter: &qbtypes.Filter{Expression: filter}, Aggregations: []qbtypes.LogAggregation{{Expression: aggregation}},
			GroupBy: []qbtypes.GroupByKey{{TelemetryFieldKey: telemetrytypes.TelemetryFieldKey{Name: "way"}}, {TelemetryFieldKey: telemetrytypes.TelemetryFieldKey{Name: "severity_text"}}}}
		asked := newBuilderQuery(slog.New(slog.DiscardHandler), siglake, valuer.UUID{}, logs.NewStatementBuilder(settings, siglake, names, fl, 0), qbtypes.QueryTypeBuilder, spec,
			qbtypes.TimeRange{From: uint64(start.UnixMilli()), To: uint64(end.UnixMilli())}, qbtypes.RequestTypeTimeSeries, nil, builderConfig{})
		kept, ok := asked.keptAs(t.Context())
		require.True(t, ok)
		return kept.Fingerprint()
	}
	first := of("way = '3' AND severity_number > 9", "rate()", end.Add(-6*time.Hour), end)
	for i := range 50 {
		assert.Equal(t, first, of("way = '3' AND severity_number > 9", "rate()", end.Add(-time.Duration(i+1)*13*time.Minute), end.Add(time.Duration(i)*time.Second)))
	}
	assert.NotEqual(t, first, of("way = '4' AND severity_number > 9", "rate()", end.Add(-6*time.Hour), end))
}

func TestBucketCacheOfWhatIsUnread(t *testing.T) {
	bc, step := createTestBucketCache(t), qbtypes.Step{Duration: time.Second}
	ask := func(until uint64) *mockQuery { return &mockQuery{fingerprint: "q", startMs: 1000, endMs: until} }
	put := func(until uint64, warnings ...string) {
		bc.Put(t.Context(), valuer.UUID{}, ask(until), step, &qbtypes.Result{Type: qbtypes.RequestTypeTimeSeries, Value: createTestTimeSeries("A", 1000, until, 1000), Warnings: warnings})
		time.Sleep(10 * time.Millisecond)
	}
	put(5000, "another", sqlgen.OlderUnread)
	kept, missing := bc.GetMissRanges(t.Context(), valuer.UUID{}, ask(5000), step)
	assert.Nil(t, kept)
	assert.Equal(t, []*qbtypes.TimeRange{{From: 1000, To: 5000}}, missing)

	// What was kept before stays, and has nothing of what is not.
	put(5000, "another")
	put(9000, sqlgen.OlderUnread)
	kept, missing = bc.GetMissRanges(t.Context(), valuer.UUID{}, ask(9000), step)
	require.NotNil(t, kept)
	assert.Equal(t, []string{"another"}, kept.Warnings)
	assert.Equal(t, []*qbtypes.TimeRange{{From: 5000, To: 9000}}, missing)
}
