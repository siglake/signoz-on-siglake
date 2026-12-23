package implrulestatehistory

import (
	"cmp"
	"context"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/querybuilder"
	"github.com/SigNoz/signoz/pkg/sqlstore"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
	"github.com/SigNoz/signoz/pkg/types/rulestatehistorytypes"
	"github.com/SigNoz/signoz/pkg/types/ruletypes"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
	"github.com/SigNoz/signoz/pkg/valuer"
	"github.com/huandu/go-sqlbuilder"
	"github.com/uptrace/bun"
	"modernc.org/sqlite"
)

// sqlHistory keeps the alerts' history beside the rules, in SigNoz's own database, where the telemetry is in Siglake:
// a table there takes telemetry and nothing else. It answers what the store over ClickHouse does.
type sqlHistory struct {
	sqlstore sqlstore.SQLStore
	filters  *store // for its filters alone
	mu       sync.Mutex
	made     bool
}

// NewSQLStore gives the history that is kept in SigNoz's own database, which is SQLite.
func NewSQLStore(own sqlstore.SQLStore, metadata telemetrytypes.MetadataStore, logger *slog.Logger) rulestatehistorytypes.Store {
	return &sqlHistory{sqlstore: own, filters: &store{telemetryMetadataStore: metadata, storage: sqlStorage{newStorage()}, logger: logger}}
}

// historyKept is how long an entry is kept, which is what ClickHouse's table does.
const historyKept = 180 * 24 * time.Hour

type historyRow struct {
	bun.BaseModel `bun:"table:siglake_rule_state_history,alias:history"`

	ID                  int64   `bun:"id,pk,autoincrement"`
	RuleID              string  `bun:"rule_id,type:text,notnull"`
	RuleName            string  `bun:"rule_name,type:text,notnull"`
	OverallState        string  `bun:"overall_state,type:text,notnull"`
	OverallStateChanged bool    `bun:"overall_state_changed,notnull"`
	State               string  `bun:"state,type:text,notnull"`
	StateChanged        bool    `bun:"state_changed,notnull"`
	UnixMilli           int64   `bun:"unix_milli,notnull"`
	Labels              string  `bun:"labels,type:text,notnull"`
	Fingerprint         string  `bun:"fingerprint,type:text,notnull"` // a whole number that SQLite's do not reach
	Value               float64 `bun:"value,nullzero"`
}

func (r *historyRow) entry() rulestatehistorytypes.RuleStateHistory {
	fingerprint, _ := strconv.ParseUint(r.Fingerprint, 10, 64)
	return rulestatehistorytypes.RuleStateHistory{
		RuleID: r.RuleID, RuleName: r.RuleName,
		OverallState: ruletypes.AlertState{String: valuer.NewString(r.OverallState)}, OverallStateChanged: r.OverallStateChanged,
		State: ruletypes.AlertState{String: valuer.NewString(r.State)}, StateChanged: r.StateChanged,
		UnixMilli: r.UnixMilli, Labels: rulestatehistorytypes.LabelsString(r.Labels), Fingerprint: fingerprint, Value: r.Value,
	}
}

// table makes the table where there is none yet. It is made when it is first needed, and not by a migration of
// SigNoz's, whose numbers are its own to give.
func (s *sqlHistory) table(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.made {
		return nil
	}
	db := s.sqlstore.BunDB()
	if _, err := db.NewCreateTable().Model((*historyRow)(nil)).IfNotExists().Exec(ctx); err != nil {
		return errors.WrapInternalf(err, errors.CodeInternal, "the table of the alerts' history could not be made")
	}
	for name, columns := range map[string][]string{"siglake_rule_state_history_rule": {"rule_id", "unix_milli"}, "siglake_rule_state_history_time": {"unix_milli"}} {
		if _, err := db.NewCreateIndex().Model((*historyRow)(nil)).Index(name).Column(columns...).IfNotExists().Exec(ctx); err != nil {
			return errors.WrapInternalf(err, errors.CodeInternal, "the table of the alerts' history could not be made")
		}
	}
	s.made = true
	return nil
}

func (s *sqlHistory) AddRuleStateHistory(ctx context.Context, entries []rulestatehistorytypes.RuleStateHistory) error {
	if len(entries) == 0 {
		return nil
	}
	if err := s.table(ctx); err != nil {
		return err
	}
	rows := make([]*historyRow, len(entries))
	for i, e := range entries {
		rows[i] = &historyRow{
			RuleID: e.RuleID, RuleName: e.RuleName, OverallState: e.OverallState.StringValue(), OverallStateChanged: e.OverallStateChanged,
			State: e.State.StringValue(), StateChanged: e.StateChanged, UnixMilli: e.UnixMilli, Labels: string(e.Labels),
			Fingerprint: strconv.FormatUint(e.Fingerprint, 10), Value: e.Value,
		}
	}
	return s.sqlstore.RunInTxCtx(ctx, nil, func(ctx context.Context) error {
		db := s.sqlstore.BunDBCtx(ctx)
		if _, err := db.NewInsert().Model(&rows).Exec(ctx); err != nil {
			return err
		}
		_, err := db.NewDelete().Model((*historyRow)(nil)).Where("unix_milli < ?", time.Now().Add(-historyKept).UnixMilli()).Exec(ctx)
		return err
	})
}

// of are the entries of a rule in a range of time, its end left out.
func (s *sqlHistory) of(ctx context.Context, model any, ruleID string, query *rulestatehistorytypes.Query) (*bun.SelectQuery, error) {
	if err := s.table(ctx); err != nil {
		return nil, err
	}
	return s.sqlstore.BunDBCtx(ctx).NewSelect().Model(model).Where("rule_id = ?", ruleID).Where("unix_milli >= ? AND unix_milli < ?", query.Start, query.End), nil
}

// asked are those of them that the page's filters leave.
func (s *sqlHistory) asked(ctx context.Context, orgID valuer.UUID, model any, ruleID string, query *rulestatehistorytypes.Query) (*bun.SelectQuery, error) {
	of, err := s.of(ctx, model, ruleID, query)
	if err != nil {
		return nil, err
	}
	if !query.State.IsZero() {
		of = of.Where("state = ?", query.State.StringValue())
	}
	return s.filtered(ctx, orgID, of, query)
}

func (s *sqlHistory) filtered(ctx context.Context, orgID valuer.UUID, of *bun.SelectQuery, query *rulestatehistorytypes.Query) (*bun.SelectQuery, error) {
	clause, err := s.filters.buildFilterClause(ctx, orgID, query.FilterExpression, query.Start, query.End)
	if err != nil || clause == nil {
		return of, err
	}
	sql, args := clause.BuildWithFlavor(sqlbuilder.SQLite)
	return of.Where("("+strings.TrimPrefix(strings.TrimSpace(sql), "WHERE ")+")", args...), nil
}

func (s *sqlHistory) GetLastSavedRuleStateHistory(ctx context.Context, ruleID string) ([]rulestatehistorytypes.RuleStateHistory, error) {
	if err := s.table(ctx); err != nil {
		return nil, err
	}
	var rows []*historyRow
	db := s.sqlstore.BunDBCtx(ctx)
	last := db.NewSelect().Model((*historyRow)(nil)).ColumnExpr("id, row_number() OVER (PARTITION BY fingerprint ORDER BY unix_milli DESC, id DESC) AS place").
		Where("rule_id = ?", ruleID).Where("state_changed = ?", true)
	if err := db.NewSelect().Model(&rows).Where("id IN (SELECT id FROM (?) AS placed WHERE place = 1)", last).OrderExpr("unix_milli DESC, id DESC").Scan(ctx); err != nil {
		return nil, err
	}
	return entriesOf(rows), nil
}

func entriesOf(rows []*historyRow) []rulestatehistorytypes.RuleStateHistory {
	entries := make([]rulestatehistorytypes.RuleStateHistory, len(rows))
	for i, row := range rows {
		entries[i] = row.entry()
	}
	return entries
}

func (s *sqlHistory) ReadRuleStateHistoryByRuleID(ctx context.Context, orgID valuer.UUID, ruleID string, query *rulestatehistorytypes.Query) ([]rulestatehistorytypes.RuleStateHistory, uint64, error) {
	var rows []*historyRow
	asked, err := s.asked(ctx, orgID, &rows, ruleID, query)
	if err != nil {
		return nil, 0, err
	}
	total, err := asked.Count(ctx)
	if err != nil {
		return nil, 0, err
	}
	order := "ASC"
	if query.Order == qbtypes.OrderDirectionDesc {
		order = "DESC"
	}
	if query.Limit > 0 {
		if err := asked.OrderExpr(fmt.Sprintf("unix_milli %[1]s, id %[1]s", order)).Limit(int(query.Limit)).Offset(int(query.Offset)).Scan(ctx); err != nil {
			return nil, 0, err
		}
	}
	return entriesOf(rows), uint64(total), nil
}

// labelSets are the sets of labels, each once, of the entries that the page's filters leave.
func (s *sqlHistory) labelSets(ctx context.Context, orgID valuer.UUID, ruleID string, query *rulestatehistorytypes.Query) ([]map[string]any, error) {
	asked, err := s.asked(ctx, orgID, (*historyRow)(nil), ruleID, query)
	if err != nil {
		return nil, err
	}
	var texts []string
	if err := asked.ColumnExpr("DISTINCT labels").Scan(ctx, &texts); err != nil {
		return nil, err
	}
	sets := make([]map[string]any, 0, len(texts))
	for _, text := range texts {
		labels := map[string]any{}
		if json.Unmarshal([]byte(text), &labels) == nil {
			sets = append(sets, labels)
		}
	}
	return sets, nil
}

// chosen are the texts that hold what is searched, in their order, as many as asked for, and whether those are all.
func chosen(texts map[string]bool, search string, limit int64) ([]string, bool) {
	if limit <= 0 {
		limit = 50
	}
	search = strings.ToLower(strings.TrimSpace(search))
	list := []string{}
	for text := range texts {
		if text != "" && strings.Contains(strings.ToLower(text), search) {
			list = append(list, text)
		}
	}
	slices.Sort(list)
	complete := int64(len(list)) <= limit
	if !complete {
		list = list[:limit]
	}
	return list, complete
}

func (s *sqlHistory) ReadRuleStateHistoryFilterKeysByRuleID(ctx context.Context, orgID valuer.UUID, ruleID string, query *rulestatehistorytypes.Query, search string, limit int64) (*telemetrytypes.GettableFieldKeys, error) {
	sets, err := s.labelSets(ctx, orgID, ruleID, query)
	if err != nil {
		return nil, err
	}
	keys := map[string]bool{}
	for _, labels := range sets {
		for key := range labels {
			keys[strings.TrimSpace(key)] = true
		}
	}
	names, complete := chosen(keys, search, limit)
	found := make(map[string][]*telemetrytypes.TelemetryFieldKey, len(names))
	for _, name := range names {
		found[name] = []*telemetrytypes.TelemetryFieldKey{{Name: name, FieldDataType: telemetrytypes.FieldDataTypeString}}
	}
	return &telemetrytypes.GettableFieldKeys{Keys: found, Complete: complete}, nil
}

func (s *sqlHistory) ReadRuleStateHistoryFilterValuesByRuleID(ctx context.Context, orgID valuer.UUID, ruleID string, key string, query *rulestatehistorytypes.Query, search string, limit int64) (*telemetrytypes.GettableFieldValues, error) {
	sets, err := s.labelSets(ctx, orgID, ruleID, query)
	if err != nil {
		return nil, err
	}
	values := map[string]bool{}
	for _, labels := range sets {
		if value, ok := labels[key].(string); ok {
			values[strings.TrimSpace(value)] = true
		}
	}
	found, complete := chosen(values, search, limit)
	return &telemetrytypes.GettableFieldValues{Values: &telemetrytypes.TelemetryFieldValues{StringValues: found}, Complete: complete}, nil
}

// firings are the entries with which a series of the rule began to fire.
func (s *sqlHistory) firings(ctx context.Context, model any, ruleID string, query *rulestatehistorytypes.Query) (*bun.SelectQuery, error) {
	of, err := s.of(ctx, model, ruleID, query)
	if err != nil {
		return nil, err
	}
	return of.Where("state_changed = ?", true).Where("state = ?", ruletypes.StateFiring.StringValue()), nil
}

func (s *sqlHistory) ReadRuleStateHistoryTopContributorsByRuleID(ctx context.Context, orgID valuer.UUID, ruleID string, query *rulestatehistorytypes.Query) ([]rulestatehistorytypes.RuleStateHistoryContributor, error) {
	firings, err := s.firings(ctx, (*historyRow)(nil), ruleID, query)
	if err != nil {
		return nil, err
	}
	if firings, err = s.filtered(ctx, orgID, firings, query); err != nil {
		return nil, err
	}
	var each []struct {
		Fingerprint string `bun:"fingerprint"`
		Labels      string `bun:"labels"`
		Count       uint64 `bun:"n"`
		Last        int64  `bun:"last"`
	}
	if err := firings.ColumnExpr("fingerprint, labels, count(*) AS n, max(unix_milli) AS last").GroupExpr("fingerprint, labels").OrderExpr("last DESC").Scan(ctx, &each); err != nil {
		return nil, err
	}
	// The labels of a series are those of its last entry.
	place := map[string]int{}
	contributors := []rulestatehistorytypes.RuleStateHistoryContributor{}
	for _, one := range each {
		at, ok := place[one.Fingerprint]
		if !ok {
			at = len(contributors)
			place[one.Fingerprint] = at
			fingerprint, _ := strconv.ParseUint(one.Fingerprint, 10, 64)
			contributors = append(contributors, rulestatehistorytypes.RuleStateHistoryContributor{Fingerprint: fingerprint, Labels: rulestatehistorytypes.LabelsString(one.Labels)})
		}
		contributors[at].Count += one.Count
	}
	contributors = slices.DeleteFunc(contributors, func(c rulestatehistorytypes.RuleStateHistoryContributor) bool { return c.Labels == "{}" })
	slices.SortStableFunc(contributors, func(a, b rulestatehistorytypes.RuleStateHistoryContributor) int { return cmp.Compare(b.Count, a.Count) })
	return contributors, nil
}

func (s *sqlHistory) GetOverallStateTransitions(ctx context.Context, ruleID string, query *rulestatehistorytypes.Query) ([]rulestatehistorytypes.GettableRuleStateWindow, error) {
	if err := s.table(ctx); err != nil {
		return nil, err
	}
	type at struct {
		State     string `bun:"overall_state"`
		UnixMilli int64  `bun:"unix_milli"`
	}
	var before, changes []at
	entries := func() *bun.SelectQuery {
		return s.sqlstore.BunDBCtx(ctx).NewSelect().Model((*historyRow)(nil)).Column("overall_state", "unix_milli").Where("rule_id = ?", ruleID)
	}
	if err := entries().Where("unix_milli <= ?", query.Start).OrderExpr("unix_milli DESC, id DESC").Limit(1).Scan(ctx, &before); err != nil {
		return nil, err
	}
	if err := entries().Where("overall_state_changed = ?", true).Where("unix_milli > ? AND unix_milli < ?", query.Start, query.End).OrderExpr("unix_milli ASC, id ASC").Scan(ctx, &changes); err != nil {
		return nil, err
	}
	first := at{State: ruletypes.StateInactive.StringValue(), UnixMilli: query.Start}
	if len(before) > 0 {
		first.State = before[0].State
	}
	windows := []rulestatehistorytypes.GettableRuleStateWindow{}
	for i, one := range append([]at{first}, changes...) {
		end := query.End
		if i < len(changes) {
			end = changes[i].UnixMilli
		}
		if one.UnixMilli < end {
			windows = append(windows, rulestatehistorytypes.GettableRuleStateWindow{State: ruletypes.AlertState{String: valuer.NewString(one.State)}, Start: one.UnixMilli, End: end})
		}
	}
	return windows, nil
}

func (s *sqlHistory) GetTotalTriggers(ctx context.Context, ruleID string, query *rulestatehistorytypes.Query) (uint64, error) {
	firings, err := s.firings(ctx, (*historyRow)(nil), ruleID, query)
	if err != nil {
		return 0, err
	}
	total, err := firings.Count(ctx)
	return uint64(total), err
}

func (s *sqlHistory) GetTriggersByInterval(ctx context.Context, ruleID string, query *rulestatehistorytypes.Query) (*qbtypes.TimeSeries, error) {
	firings, err := s.firings(ctx, (*historyRow)(nil), ruleID, query)
	if err != nil {
		return nil, err
	}
	var times []int64
	if err := firings.Column("unix_milli").Scan(ctx, &times); err != nil {
		return nil, err
	}
	counts := map[int64]float64{}
	for _, at := range times {
		counts[stepOf(at, query)]++
	}
	return seriesOf(counts), nil
}

// stepOf is the beginning, in milliseconds, of the step of the page's chart that a time is in.
func stepOf(milli int64, query *rulestatehistorytypes.Query) int64 {
	step := minStepSeconds(query.Start, query.End)
	return milli / 1000 / step * step * 1000
}

func seriesOf(steps map[int64]float64) *qbtypes.TimeSeries {
	series := &qbtypes.TimeSeries{Labels: []*qbtypes.Label{}, Values: []*qbtypes.TimeSeriesValue{}}
	for at, value := range steps {
		series.Values = append(series.Values, &qbtypes.TimeSeriesValue{Timestamp: at, Value: value})
	}
	slices.SortFunc(series.Values, func(a, b *qbtypes.TimeSeriesValue) int { return cmp.Compare(a.Timestamp, b.Timestamp) })
	return series
}

// resolutions gives, for each time that the rule began to fire and came to rest after, how long it took.
func (s *sqlHistory) resolutions(ctx context.Context, ruleID string, query *rulestatehistorytypes.Query) (map[int64]int64, error) {
	of, err := s.of(ctx, (*historyRow)(nil), ruleID, query)
	if err != nil {
		return nil, err
	}
	var changes []struct {
		State     string `bun:"overall_state"`
		UnixMilli int64  `bun:"unix_milli"`
	}
	if err := of.Column("overall_state", "unix_milli").Where("overall_state_changed = ?", true).
		Where("overall_state IN (?)", bun.In([]string{ruletypes.StateFiring.StringValue(), ruletypes.StateInactive.StringValue()})).OrderExpr("unix_milli DESC").Scan(ctx, &changes); err != nil {
		return nil, err
	}
	took := map[int64]int64{}
	rests := []int64{} // the later first
	for _, change := range changes {
		if change.State == ruletypes.StateInactive.StringValue() {
			rests = append(rests, change.UnixMilli)
		}
	}
	for _, change := range changes {
		if change.State != ruletypes.StateFiring.StringValue() {
			continue
		}
		for i := len(rests) - 1; i >= 0; i-- {
			if rests[i] > change.UnixMilli {
				took[change.UnixMilli] = rests[i] - change.UnixMilli
				break
			}
		}
	}
	return took, nil
}

func (s *sqlHistory) GetAvgResolutionTime(ctx context.Context, ruleID string, query *rulestatehistorytypes.Query) (float64, error) {
	took, err := s.resolutions(ctx, ruleID, query)
	if err != nil || len(took) == 0 {
		return 0, err
	}
	sum := int64(0)
	for _, milli := range took {
		sum += milli
	}
	return float64(sum) / float64(len(took)) / 1000, nil
}

func (s *sqlHistory) GetAvgResolutionTimeByInterval(ctx context.Context, ruleID string, query *rulestatehistorytypes.Query) (*qbtypes.TimeSeries, error) {
	took, err := s.resolutions(ctx, ruleID, query)
	if err != nil {
		return nil, err
	}
	sums, counts := map[int64]int64{}, map[int64]int64{}
	for at, milli := range took {
		step := stepOf(at, query)
		sums[step] += milli
		counts[step]++
	}
	averages := map[int64]float64{}
	for step, sum := range sums {
		averages[step] = float64(sum) / float64(counts[step]) / 1000
	}
	return seriesOf(averages), nil
}

// sqlStorage gives the filters of the history's page their conditions in SQLite. What a condition says of a value is
// a function here and not SQL, since SQLite's LIKE and its regular expressions are not those that SigNoz has.
type sqlStorage struct{ *storage }

func (s sqlStorage) Read(_ context.Context, _ qbtypes.QueryInfo, key *telemetrytypes.TelemetryFieldKey) (qbtypes.Read, error) {
	if _, ok := ruleStateHistoryColumns[key.Name]; ok {
		return qbtypes.Read{SQL: "history." + key.Name, Presence: "true", Absence: "false", WhenAbsent: qbtypes.AlwaysPresent}, nil
	}
	name, err := json.Marshal(key.Name)
	if err != nil {
		return qbtypes.Read{}, err
	}
	// bun takes a bare question mark for the place of an argument.
	path := "'" + strings.NewReplacer("'", "''", "?", "\\?").Replace("$."+string(name)) + "'"
	return qbtypes.Read{
		SQL:        "coalesce(json_extract(history.labels, " + path + "), '')",
		Presence:   "json_type(history.labels, " + path + ") IS NOT NULL",
		Absence:    "json_type(history.labels, " + path + ") IS NULL",
		WhenAbsent: qbtypes.AbsentIsValue,
	}, nil
}

func (s sqlStorage) Compile(ctx context.Context, q qbtypes.QueryInfo, field *telemetrytypes.LogicalField, op qbtypes.FilterOperator, value any, sb *sqlbuilder.SelectBuilder) (qbtypes.Compiled, error) {
	read, err := s.Read(ctx, q, field.Single())
	if err != nil {
		return qbtypes.Compiled{}, err
	}
	switch op {
	case qbtypes.FilterOperatorExists:
		return qbtypes.Compiled{Condition: sqlbuilder.Escape(read.Presence)}, nil
	case qbtypes.FilterOperatorNotExists:
		return qbtypes.Compiled{Condition: sqlbuilder.Escape(read.Absence)}, nil
	}
	sign, not := op, false
	if positive, ok := positives[op]; ok {
		sign, not = positive, true
	}
	name, ok := meets[sign]
	if !ok {
		return qbtypes.Compiled{}, qbtypes.ErrUnsupportedOperator
	}
	if sign.IsStringSearchOperator() {
		value = querybuilder.FormatValueForContains(value)
	}
	if sign == qbtypes.FilterOperatorRegexp {
		if _, err := regexp.Compile(fmt.Sprint(value)); err != nil {
			return qbtypes.Compiled{}, errors.WrapInvalidInputf(err, errors.CodeInvalidInput, "the pattern is not a regular expression")
		}
	}
	operand, err := json.Marshal(value)
	if err != nil {
		return qbtypes.Compiled{}, err
	}
	return qbtypes.Compiled{Condition: fmt.Sprintf("signoz_meets(%s, '%s', %s) = %s", sqlbuilder.Escape(read.SQL), name, sb.Var(string(operand)), map[bool]string{false: "1", true: "0"}[not])}, nil
}

var positives = map[qbtypes.FilterOperator]qbtypes.FilterOperator{
	qbtypes.FilterOperatorNotEqual: qbtypes.FilterOperatorEqual, qbtypes.FilterOperatorNotIn: qbtypes.FilterOperatorIn,
	qbtypes.FilterOperatorNotBetween: qbtypes.FilterOperatorBetween, qbtypes.FilterOperatorNotLike: qbtypes.FilterOperatorLike,
	qbtypes.FilterOperatorNotILike: qbtypes.FilterOperatorILike, qbtypes.FilterOperatorNotContains: qbtypes.FilterOperatorContains,
	qbtypes.FilterOperatorNotRegexp: qbtypes.FilterOperatorRegexp,
}

// meets names the operators to the function.
var meets = map[qbtypes.FilterOperator]string{
	qbtypes.FilterOperatorEqual: "=", qbtypes.FilterOperatorLessThan: "<", qbtypes.FilterOperatorLessThanOrEq: "<=",
	qbtypes.FilterOperatorGreaterThan: ">", qbtypes.FilterOperatorGreaterThanOrEq: ">=", qbtypes.FilterOperatorIn: "in",
	qbtypes.FilterOperatorBetween: "between", qbtypes.FilterOperatorLike: "like", qbtypes.FilterOperatorILike: "ilike",
	qbtypes.FilterOperatorContains: "contains", qbtypes.FilterOperatorRegexp: "regexp",
}

func init() {
	sqlite.MustRegisterDeterministicScalarFunction("signoz_meets", 3, func(_ *sqlite.FunctionContext, args []driver.Value) (driver.Value, error) {
		op, _ := args[1].(string)
		text, _ := args[2].(string)
		var operand any
		if err := json.Unmarshal([]byte(text), &operand); err != nil {
			return nil, err
		}
		if holds(args[0], op, operand) {
			return int64(1), nil
		}
		return int64(0), nil
	})
}

// holds says whether a value held meets an operator with the filter's operand.
func holds(held any, op string, operand any) bool {
	switch op {
	case "in":
		each, _ := operand.([]any)
		return slices.ContainsFunc(each, func(one any) bool { return holds(held, "=", one) })
	case "between":
		each, _ := operand.([]any)
		return len(each) == 2 && holds(held, ">=", each[0]) && holds(held, "<=", each[1])
	case "like", "ilike", "contains", "regexp":
		pattern := fmt.Sprint(operand)
		switch op {
		case "contains":
			pattern = likeness("%"+pattern+"%", "(?is)")
		case "ilike":
			pattern = likeness(pattern, "(?is)")
		case "like":
			pattern = likeness(pattern, "(?s)")
		}
		compiled, err := patterned(pattern)
		return err == nil && compiled.MatchString(textOf(held))
	}
	var order int
	switch wanted := operand.(type) {
	case float64:
		number, ok := numberOf(held)
		if !ok {
			return false
		}
		order = cmp.Compare(number, wanted)
	case bool:
		order = strings.Compare(textOf(held), strconv.FormatBool(wanted))
		if n, ok := held.(int64); ok { // a column of truths
			order = strings.Compare(strconv.FormatBool(n != 0), strconv.FormatBool(wanted))
		}
	default:
		if _, isText := held.(string); !isText {
			if number, err := strconv.ParseFloat(fmt.Sprint(wanted), 64); err == nil {
				return holds(held, op, number)
			}
		}
		order = strings.Compare(textOf(held), fmt.Sprint(wanted))
	}
	switch op {
	case "=":
		return order == 0
	case "<":
		return order < 0
	case "<=":
		return order <= 0
	case ">":
		return order > 0
	case ">=":
		return order >= 0
	}
	return false
}

func textOf(held any) string {
	switch v := held.(type) {
	case nil:
		return ""
	case []byte:
		return string(v)
	case float64:
		return strconv.FormatFloat(v, 'g', -1, 64)
	}
	return fmt.Sprint(held)
}

func numberOf(held any) (float64, bool) {
	switch v := held.(type) {
	case int64:
		return float64(v), true
	case float64:
		return v, true
	}
	number, err := strconv.ParseFloat(textOf(held), 64)
	return number, err == nil && !math.IsNaN(number)
}

// likeness is a LIKE pattern as a regular expression.
func likeness(pattern, flags string) string {
	var b strings.Builder
	b.WriteString(flags + "^")
	escaped := false
	for _, r := range pattern {
		switch {
		case escaped:
			b.WriteString(regexp.QuoteMeta(string(r)))
			escaped = false
		case r == '\\':
			escaped = true
		case r == '%':
			b.WriteString(".*")
		case r == '_':
			b.WriteString(".")
		default:
			b.WriteString(regexp.QuoteMeta(string(r)))
		}
	}
	return b.String() + "$"
}

var patterns sync.Map

func patterned(pattern string) (*regexp.Regexp, error) {
	if known, ok := patterns.Load(pattern); ok {
		return known.(*regexp.Regexp), nil
	}
	compiled, err := regexp.Compile(pattern)
	if err == nil {
		patterns.Store(pattern, compiled)
	}
	return compiled, err
}
