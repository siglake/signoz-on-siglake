package querier

import (
	"context"
	"log/slog"
	"reflect"
	"regexp"
	"strconv"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/flagger/flaggertest"
	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	siglakestore "github.com/SigNoz/signoz/pkg/siglake/store"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
	"github.com/SigNoz/signoz/pkg/valuer"
)

// oneValue is a Siglake that answers each question with one text. It keeps what it was asked.
type oneValue struct {
	siglakestore.Store
	keeping siglakestore.Keeping
	shared  map[string]any
	asked   []string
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
