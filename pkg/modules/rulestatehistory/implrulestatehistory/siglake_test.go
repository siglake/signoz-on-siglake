package implrulestatehistory

import (
	"context"
	"log/slog"
	"path/filepath"
	"testing"

	"github.com/SigNoz/signoz/pkg/factory/factorytest"
	"github.com/SigNoz/signoz/pkg/sqlstore"
	"github.com/SigNoz/signoz/pkg/sqlstore/sqlitesqlstore"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
	"github.com/SigNoz/signoz/pkg/types/rulestatehistorytypes"
	"github.com/SigNoz/signoz/pkg/types/ruletypes"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes/telemetrytypestest"
	"github.com/SigNoz/signoz/pkg/valuer"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func historyInSQLite(t *testing.T) rulestatehistorytypes.Store {
	config := sqlstore.NewConfigFactory().New().(sqlstore.Config)
	config.Sqlite.Path = filepath.Join(t.TempDir(), "signoz.db")
	own, err := sqlitesqlstore.New(context.Background(), factorytest.NewSettings(), config)
	require.NoError(t, err)
	return NewSQLStore(own, telemetrytypestest.NewMockMetadataStore(), slog.Default())
}

const minute = int64(60_000)

func TestHistoryInSQLite(t *testing.T) {
	ctx, org := context.Background(), valuer.GenerateUUID()
	history := historyInSQLite(t)
	begin := (int64(1_797_900_000_000) / (2 * minute)) * 2 * minute
	add := func(at int64, fingerprint uint64, state ruletypes.AlertState, labels string) {
		require.NoError(t, history.AddRuleStateHistory(ctx, []rulestatehistorytypes.RuleStateHistory{{
			RuleID: "r", RuleName: "slow", State: state, StateChanged: true, OverallState: state, OverallStateChanged: true, UnixMilli: begin + at*minute, Labels: rulestatehistorytypes.LabelsString(labels), Fingerprint: fingerprint, Value: 1.5,
		}}))
	}
	const web, cart = 18_446_744_073_709_551_615, 7
	add(1, web, ruletypes.StateFiring, `{"service.name":"web","tier":"10"}`)
	add(3, web, ruletypes.StateInactive, `{"service.name":"web","tier":"10"}`)
	add(5, cart, ruletypes.StateFiring, `{"service.name":"cart 100%","why?":"it's slow"}`)
	add(6, web, ruletypes.StateFiring, `{"service.name":"web","tier":"10"}`)
	add(9, web, ruletypes.StateInactive, `{"service.name":"web","tier":"10"}`)

	asked := func(filter string) *rulestatehistorytypes.Query {
		return &rulestatehistorytypes.Query{Start: begin, End: begin + 10*minute, FilterExpression: qbtypes.Filter{Expression: filter}, Limit: 10, Order: qbtypes.OrderDirectionDesc}
	}
	for filter, want := range map[string]int{
		"": 5, "service.name = 'web'": 4, "service.name != 'web'": 1, "service.name CONTAINS '100%'": 1, "service.name CONTAINS 'CART'": 1, "service.name LIKE 'CART%'": 0, "service.name ILIKE 'CART%'": 1,
		"service.name REGEXP '^c.*[0-9]'": 1, "tier > 9": 4, "tier < 9": 0, "tier EXISTS": 4, "tier NOT EXISTS": 1, "tier != '10'": 1, "service.name IN ('web', 'other')": 4, "NOT service.name NOT IN ('web')": 4,
		"service.name = 'web' AND state = 'firing'": 2, "tier = 10 OR service.name LIKE 'c%'": 5, "value BETWEEN 1 AND 2": 5, "fingerprint = 7": 1,
	} {
		entries, total, err := history.ReadRuleStateHistoryByRuleID(ctx, org, "r", asked(filter))
		require.NoError(t, err, filter)
		assert.EqualValues(t, want, total, filter)
		assert.Len(t, entries, want, filter)
	}
	entries, _, err := history.ReadRuleStateHistoryByRuleID(ctx, org, "r", asked(""))
	require.NoError(t, err)
	assert.Equal(t, uint64(web), entries[0].Fingerprint)
	assert.Equal(t, begin+9*minute, entries[0].UnixMilli)

	last, err := history.GetLastSavedRuleStateHistory(ctx, "r")
	require.NoError(t, err)
	require.Len(t, last, 2)
	assert.Equal(t, ruletypes.StateInactive, last[0].State)
	assert.Equal(t, ruletypes.StateFiring, last[1].State)

	keys, err := history.ReadRuleStateHistoryFilterKeysByRuleID(ctx, org, "r", asked(""), "", 2)
	require.NoError(t, err)
	assert.False(t, keys.Complete)
	assert.Contains(t, keys.Keys, "service.name")
	values, err := history.ReadRuleStateHistoryFilterValuesByRuleID(ctx, org, "r", "service.name", asked(""), "", 0)
	require.NoError(t, err)
	assert.Equal(t, []string{"cart 100%", "web"}, values.Values.StringValues)

	contributors, err := history.ReadRuleStateHistoryTopContributorsByRuleID(ctx, org, "r", asked(""))
	require.NoError(t, err)
	require.Len(t, contributors, 2)
	assert.Equal(t, uint64(2), contributors[0].Count)

	windows, err := history.GetOverallStateTransitions(ctx, "r", asked(""))
	require.NoError(t, err)
	require.Len(t, windows, 6)
	assert.Equal(t, rulestatehistorytypes.GettableRuleStateWindow{State: ruletypes.StateInactive, Start: begin, End: begin + minute}, windows[0])
	assert.Equal(t, begin+10*minute, windows[5].End)

	total, err := history.GetTotalTriggers(ctx, "r", asked(""))
	require.NoError(t, err)
	assert.EqualValues(t, 3, total)
	average, err := history.GetAvgResolutionTime(ctx, "r", asked(""))
	require.NoError(t, err)
	assert.InDelta(t, (2+4+3)*60/3.0, average, 1e-9)
	triggers, err := history.GetTriggersByInterval(ctx, "r", asked(""))
	require.NoError(t, err)
	assert.Len(t, triggers.Values, 3)
}
