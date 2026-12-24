package logs

import (
	"context"
	"slices"
	"testing"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/flagger/flaggertest"
	"github.com/SigNoz/signoz/pkg/instrumentation/instrumentationtest"
	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	"github.com/SigNoz/signoz/pkg/siglake/store"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes/telemetrytypestest"
	"github.com/SigNoz/signoz/pkg/valuer"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// held is a Siglake whose every count is the number.
type held struct {
	store.Store
	rows int64
}

func (held) Table(name string) string { return "w." + name }
func (h held) Ask(context.Context, string) (driver.Rows, error) {
	return &one{rows: h.rows}, nil
}

type one struct {
	driver.Rows
	rows int64
	read bool
}

func (o *one) Next() bool { defer func() { o.read = true }(); return !o.read }
func (o *one) Scan(into ...any) error {
	*into[0].(*int64) = o.rows
	return nil
}
func (*one) Close() error { return nil }
func (*one) Err() error   { return nil }

// A name that nobody knows is looked for among the attributes and not in the bodies, which is said; a path into a body
// that is asked for by name is refused.
func TestUnknownNamesAndBodies(t *testing.T) {
	metadata := telemetrytypestest.NewMockMetadataStore()
	metadata.KeysMap = map[string][]*telemetrytypes.TelemetryFieldKey{
		"host.name": {{Name: "host.name", Signal: telemetrytypes.SignalLogs, FieldContext: telemetrytypes.FieldContextResource, FieldDataType: telemetrytypes.FieldDataTypeString}},
	}
	b := NewStatementBuilder(instrumentationtest.New().ToProviderSettings(), held{}, metadata, flaggertest.New(t), 0)
	build := func(filter string) (*qbtypes.Statement, error) {
		query := qbtypes.QueryBuilderQuery[qbtypes.LogAggregation]{Signal: telemetrytypes.SignalLogs, Filter: &qbtypes.Filter{Expression: filter}, Aggregations: []qbtypes.LogAggregation{{Expression: "count()"}}}
		return b.Build(context.Background(), valuer.UUID{}, 1_797_900_000_000, 1_797_903_600_000, qbtypes.RequestTypeScalar, query, nil)
	}
	for filter, warned := range map[string]bool{"host.name = 'a'": false, "way = 'in'": true, "attribute.way = 'in'": false, "log.way = 'in'": true} {
		statement, err := build(filter)
		require.NoError(t, err, filter)
		assert.Equal(t, warned, slices.Contains(statement.Warnings, unread), "%s: %v", filter, statement.Warnings)
		sql, _, ok := sqlgen.Open(statement.Query)
		require.True(t, ok)
		assert.NotContains(t, sql, "body")
	}
	_, err := build("body.way = 'in'")
	require.Error(t, err)
}

// A search of every part of the records is refused where there are more of them than SigNoz's settings allow.
func TestSearchOfTooMany(t *testing.T) {
	for limit, refused := range map[int64]bool{0: false, 99: true, 100: false} {
		b := NewStatementBuilder(instrumentationtest.New().ToProviderSettings(), held{rows: 100}, telemetrytypestest.NewMockMetadataStore(), flaggertest.New(t), limit)
		query := qbtypes.QueryBuilderQuery[qbtypes.LogAggregation]{Signal: telemetrytypes.SignalLogs, Filter: &qbtypes.Filter{Expression: "search('x')"}, Limit: 10}
		_, err := b.Build(context.Background(), valuer.UUID{}, 1_797_900_000_000, 1_797_903_600_000, qbtypes.RequestTypeRaw, query, nil)
		if refused {
			require.Error(t, err)
			assert.True(t, errors.Ast(err, errors.TypeInvalidInput))
			assert.Contains(t, err.Error(), "about 100 rows")
			continue
		}
		require.NoError(t, err)
	}
}

// Neither the words of functions nor an order by an aggregation are names that logs have.
func TestSelectorsAreOfFields(t *testing.T) {
	query := qbtypes.QueryBuilderQuery[qbtypes.LogAggregation]{Aggregations: []qbtypes.LogAggregation{{Expression: "count()"}, {Expression: "sum(bytes)", Alias: "all"}}, Filter: &qbtypes.Filter{Expression: "k = 'x'"}}
	for _, name := range []string{"count()", "all", "way"} {
		query.Order = append(query.Order, qbtypes.OrderBy{Key: qbtypes.OrderByKey{TelemetryFieldKey: telemetrytypes.TelemetryFieldKey{Name: name}}})
	}
	var names []string
	for _, selector := range selectors(query) {
		assert.Equal(t, telemetrytypes.FieldSelectorMatchTypeExact, selector.SelectorMatchType)
		names = append(names, selector.Name)
	}
	assert.Equal(t, []string{"bytes", "k", "way"}, names)
}
