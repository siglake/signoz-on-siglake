package aistatementbuilder

import (
	"context"
	"testing"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/SigNoz/signoz/pkg/flagger/flaggertest"
	"github.com/SigNoz/signoz/pkg/instrumentation/instrumentationtest"
	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	"github.com/SigNoz/signoz/pkg/siglake/store"
	"github.com/SigNoz/signoz/pkg/siglake/traces"
	scopedtraces "github.com/SigNoz/signoz/pkg/statementbuilder/scopedtracesstatementbuilder"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes/telemetrytypestest"
	"github.com/SigNoz/signoz/pkg/valuer"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// nothing is a Siglake without rows. It keeps what it was asked.
type nothing struct {
	store.Store
	asked []string
}

func (n *nothing) Table(name string) string { return "w." + name }
func (n *nothing) Ask(_ context.Context, sql string) (driver.Rows, error) {
	n.asked = append(n.asked, sql)
	return noRows{}, nil
}

type noRows struct{ driver.Rows }

func (noRows) Next() bool   { return false }
func (noRows) Close() error { return nil }
func (noRows) Err() error   { return nil }

// timed sees to it that whoever asks for names says for which time.
type timed struct {
	telemetrytypes.MetadataStore
	t *testing.T
}

func (m timed) GetKeysMulti(ctx context.Context, orgID valuer.UUID, selectors []*telemetrytypes.FieldKeySelector) (map[string][]*telemetrytypes.TelemetryFieldKey, bool, error) {
	for _, selector := range selectors {
		assert.EqualValues(m.t, testStartMs, selector.StartUnixMilli, selector.Name)
	}
	return m.MetadataStore.GetKeysMulti(ctx, orgID, selectors)
}

func TestInSiglake(t *testing.T) {
	known := telemetrytypestest.NewMockMetadataStore()
	known.KeysMap = otelKeysMap()
	metadata := timed{known, t}
	settings, fl, asks := instrumentationtest.New().ToProviderSettings(), flaggertest.New(t), &nothing{}
	b := scopedtraces.InSiglake(settings, asks, metadata, Scope(), traces.NewStatementBuilder(settings, asks, metadata, fl, 0), fl)
	build := func(kind qbtypes.RequestType, filter string, aggregations ...string) (string, error) {
		query := qbtypes.QueryBuilderQuery[qbtypes.TraceAggregation]{Signal: telemetrytypes.SignalTraces, Limit: 20, Filter: &qbtypes.Filter{Expression: filter}}
		for _, aggregation := range aggregations {
			query.Aggregations = append(query.Aggregations, qbtypes.TraceAggregation{Expression: aggregation})
		}
		if kind == qbtypes.RequestTypeRaw {
			query.SelectFields = []telemetrytypes.TelemetryFieldKey{{Name: "name"}}
		}
		statement, err := b.Build(context.Background(), valuer.UUID{}, testStartMs, testEndMs, kind, query, nil)
		if err != nil {
			return "", err
		}
		sql, _, ok := sqlgen.Open(statement.Query)
		require.True(t, ok)
		t.Log(sql)
		return sql, nil
	}

	// Every column that the scope has is one that Siglake's builder knows how to make.
	list, err := build(qbtypes.RequestTypeTrace, "service.name = 'a' AND gen_ai.request.model = 'm' AND trace.output_tokens > 1000")
	require.NoError(t, err)
	for _, column := range Scope().Columns {
		assert.Contains(t, list, ` as "`+column.Alias+`"`)
	}
	t.Log(asks.asked)
	require.Len(t, asks.asked, 1)
	assert.Contains(t, asks.asked[0], `spans_met > 0 and "output_tokens" > 1000.0`)
	assert.Contains(t, asks.asked[0], "spans_met > 0 and", "the terms on a span are for one of the trace's")
	assert.Regexp(t, `where timestamp_ns >= \d+ and timestamp_ns < \d+ and .*service_name.* = 'a'.* and \(\(`, asks.asked[0], "the terms on the resource are for each")

	spans, err := build(qbtypes.RequestTypeRaw, "gen_ai.request.model = 'm' AND trace.output_tokens > 1000")
	require.NoError(t, err)
	assert.Contains(t, spans, "trace_id in (select trace_id from (select trace_id, sum(")

	for expression, want := range map[string]string{
		"avg(trace.output_tokens)":                       `select avg(cast("output_tokens" as double)) as "__result_0"`,
		"sum(trace.output_tokens)/count(trace.trace_id)": `cast(sum(cast("output_tokens" as double)) as double)`,
		"p50(trace.llm_call_count)":                      `percentile_cont(0.5`,
		"count(trace.trace_id)":                          `select count(*) as "__result_0"`,
		"rate(trace.trace_id)":                           "/ 36029.0",
		"count_distinct(trace.trace_id)":                 "count(distinct trace_id)",
	} {
		table, err := build(qbtypes.RequestTypeScalar, "", expression)
		require.NoError(t, err, expression)
		assert.Contains(t, table, want)
		assert.NotContains(t, table, "siglake_")
	}
	_, err = build(qbtypes.RequestTypeScalar, "search('x')", "avg(trace.output_tokens)")
	assert.ErrorContains(t, err, "function `search` is not supported in trace-scoped queries")
	_, err = build(qbtypes.RequestTypeScalar, "", "max(trace.last_activity_time)")
	assert.ErrorContains(t, err, "not supported on Siglake")
}
