package metadata

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/querybuilder"
	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	"github.com/SigNoz/signoz/pkg/telemetrymetadata"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
	"github.com/SigNoz/signoz/pkg/valuer"
)

const defaultValues = 50

// longest is the length in bytes over which SigNoz's collector does not note an attribute's value.
const longest = 256

func (m *metadata) GetAllValues(ctx context.Context, orgID valuer.UUID, selector *telemetrytypes.FieldValueSelector) (*telemetrytypes.TelemetryFieldValues, bool, error) {
	if selector.Name == "" {
		return nil, false, sqlgen.Unsupportedf("the values of every field at once: give the name of one")
	}
	each := selector.NameMatchSelectors()
	if len(each) == 1 {
		return m.values(ctx, orgID, selector)
	}
	all, complete := make([]*telemetrytypes.TelemetryFieldValues, 0, len(each)), true
	for _, one := range each {
		values, whole, err := m.values(ctx, orgID, one)
		if err != nil {
			return nil, false, err
		}
		all = append(all, values)
		complete = complete && whole
	}
	merged, whole := telemetrymetadata.MergeValues(selector.Limit, all...)
	return merged, complete && whole, nil
}

func (m *metadata) values(ctx context.Context, orgID valuer.UUID, selector *telemetrytypes.FieldValueSelector) (*telemetrytypes.TelemetryFieldValues, bool, error) {
	if err := here(selector.Source); err != nil {
		return nil, false, err
	}
	switch selector.Signal {
	case telemetrytypes.SignalLogs:
		return m.logs.values(ctx, selector, telemetrymetadata.Spellings(ctx, orgID, m.flagger, selector.Signal, selector))
	case telemetrytypes.SignalTraces:
		return m.traces.values(ctx, selector, telemetrymetadata.Spellings(ctx, orgID, m.flagger, selector.Signal, selector))
	case telemetrytypes.SignalMetrics:
		return m.metricValues(ctx, orgID, selector)
	}
	limit := selector.Limit
	if limit == 0 {
		limit = defaultValues
	}
	all, complete := &telemetrytypes.TelemetryFieldValues{}, true
	seen, seenRelated := map[any]bool{}, map[any]bool{}
	for _, signal := range []telemetrytypes.Signal{telemetrytypes.SignalTraces, telemetrytypes.SignalLogs, telemetrytypes.SignalMetrics} {
		one := selector.Copy()
		one.Signal = signal
		values, whole, err := m.values(ctx, orgID, one)
		if err != nil {
			return nil, false, err
		}
		complete = telemetrymetadata.AddValues(all, seen, seenRelated, values, limit) && whole && complete
	}
	return all, complete, nil
}

// holds tells of an attribute, by its name, its set and its type, whether some record since the time may have it. What
// the catalog has found is trusted when it is of all those records and knows one of the names; else all are looked for.
func (r *records) holds(ctx context.Context, startMilli int64, names []string) (func(attribute) bool, error) {
	// To look for the field in every set and type takes longer than to read what fields there were.
	some := func(known map[attribute]bool) bool {
		for a := range known {
			if slices.Contains(names, a.name) {
				return true
			}
		}
		return false
	}
	known, whole, err := r.Having(ctx, time.UnixMilli(startMilli), some)
	if err != nil {
		return nil, err
	}
	if !whole || !some(known) {
		return func(attribute) bool { return true }, nil
	}
	return func(a attribute) bool { return known[a] }, nil
}

// places are the columns that a field of this name and context may be read from.
func (r *records) places(context telemetrytypes.FieldContext, name string, holds func(attribute) bool) (places []sqlgen.Column, yesOrNo string) {
	is := func(c telemetrytypes.FieldContext) bool {
		return context == telemetrytypes.FieldContextUnspecified || context == c
	}
	has := func(c telemetrytypes.FieldContext, t string) bool {
		return is(c) && holds(attribute{c, name, dataType(t)})
	}
	if has(telemetrytypes.FieldContextAttribute, "string") {
		places = append(places, r.own.Text(name))
	}
	if has(telemetrytypes.FieldContextAttribute, "float64") {
		places = append(places, sqlgen.Column{Kind: sqlgen.Number, SQL: r.own.Whole(name)}, sqlgen.Column{Kind: sqlgen.Number, SQL: r.own.Decimal(name)})
	}
	if has(telemetrytypes.FieldContextAttribute, "bool") {
		yesOrNo = r.own.Bool(name).SQL
	}
	if has(telemetrytypes.FieldContextResource, "string") {
		if c, err := r.source.Column(qbtypes.QueryInfo{}, &telemetrytypes.TelemetryFieldKey{Name: name, FieldContext: telemetrytypes.FieldContextResource}); err == nil {
			places = append(places, c)
		}
	}
	if has(telemetrytypes.FieldContextScope, "string") {
		places = append(places, scope.Any(name))
	}
	if c, ok := r.fields[name]; ok && is(r.context) {
		places = append(places, c)
	}
	return places, yesOrNo
}

func since(startMilli, endMilli int64) []string {
	var conds []string
	if startMilli != 0 {
		conds = append(conds, fmt.Sprintf("timestamp_ns >= %d", startMilli*1e6))
	}
	if endMilli != 0 {
		conds = append(conds, fmt.Sprintf("timestamp_ns < %d", (endMilli+1)*1e6))
	}
	return conds
}

// values are the values a field has in the records since the start that is asked for, texts and numbers, and true and
// false for one that is either.
func (r *records) values(ctx context.Context, selector *telemetrytypes.FieldValueSelector, names []string) (*telemetrytypes.TelemetryFieldValues, bool, error) {
	if r.signal == telemetrytypes.SignalTraces {
		if values, ok := telemetrymetadata.SpanScopeValues(selector.Name, selector.Value); ok {
			return values, true, nil
		}
	}
	limit := selector.Limit
	if limit == 0 {
		limit = defaultValues
	}
	from := " from " + r.asks.Table(r.table)
	start := selector.StartUnixMilli
	if start == 0 && r.Lookback > 0 {
		start = time.Now().Add(-r.Lookback).UnixMilli()
	}
	when := since(start, 0)

	found := &telemetrytypes.TelemetryFieldValues{}
	known := telemetrymetadata.IsBool(selector, r.static...)
	if known {
		found.BoolValues = telemetrymetadata.BoolValues(selector.Value)
		if selector.FieldDataType == telemetrytypes.FieldDataTypeBool {
			return found, true, nil
		}
	}

	wants := func(t telemetrytypes.FieldDataType) bool {
		return selector.FieldDataType == telemetrytypes.FieldDataTypeUnspecified || selector.FieldDataType.TagDataType() == t.TagDataType()
	}
	holds, err := r.holds(ctx, start, names)
	if err != nil {
		return nil, false, err
	}
	// The questions for the values that have a text in them, of all where it is empty.
	having := func(text string) (each []string, numbers bool) {
		like := sqlgen.Str("%" + sqlgen.LikeText(text) + "%")
		for _, name := range names {
			places, _ := r.places(selector.FieldContext, name, holds)
			for _, place := range places {
				conds := append([]string{}, when...)
				texts, number := place.SQL, "cast(null as double)"
				if place.Kind == sqlgen.Text {
					if !wants(telemetrytypes.FieldDataTypeString) {
						continue
					}
					conds = append(conds, place.SQL+" <> ''", fmt.Sprintf("octet_length(%s) <= %d", place.SQL, longest))
					if text != "" {
						conds = append(conds, place.SQL+" ilike "+like)
					}
				} else {
					if !wants(telemetrytypes.FieldDataTypeFloat64) {
						continue
					}
					numbers = true
					texts, number = "cast(null as varchar)", place.Numbered()
					conds = append(conds, place.SQL+" <> 0")
					if text != "" {
						conds = append(conds, place.Texted()+" ilike "+like)
					}
				}
				each = append(each, fmt.Sprintf("select distinct %s as t, %s as n%s where %s", texts, number, from, strings.Join(conds, " and ")))
			}
		}
		return each, numbers
	}
	var either []string
	for _, name := range names {
		if _, yesOrNo := r.places(selector.FieldContext, name, holds); yesOrNo != "" {
			either = append(either, yesOrNo+" is not null")
		}
	}
	if !known && len(either) > 0 && selector.FieldDataType == telemetrytypes.FieldDataTypeUnspecified {
		conds := append(when, "("+strings.Join(either, " or ")+")")
		one, err := r.asks.Ask(ctx, fmt.Sprintf("select 1%s where %s limit 1", from, strings.Join(conds, " and ")))
		if err != nil {
			return nil, false, err
		}
		if one.Next() {
			found.BoolValues = telemetrymetadata.BoolValues(selector.Value)
		}
		one.Close()
		if err := one.Err(); err != nil {
			return nil, false, err
		}
	}
	each, numbers := having("")
	if len(each) == 0 {
		return found, true, nil
	}
	all, err := r.told.Of(strings.Join(each, "\n"), func() (listed, bool, error) {
		all, err := r.listed(ctx, each, max(limit, mostListed))
		return all, true, err
	})
	if err != nil {
		return nil, false, err
	}
	if selector.Value != "" {
		if all.whole && !numbers {
			all = all.having(selector.Value)
		} else {
			each, _ := having(selector.Value)
			if all, err = r.listed(ctx, each, limit); err != nil {
				return nil, false, err
			}
		}
	}
	whole := all.whole
	for i, one := range all.values {
		if i == limit {
			whole = false
			break
		}
		if one.text != nil {
			found.StringValues = append(found.StringValues, *one.text)
		} else if one.number != nil {
			found.NumberValues = append(found.NumberValues, *one.number)
		}
	}
	return found, whole, nil
}

// mostListed is how many values of a field are read so that what is typed next is looked for among them.
const mostListed = 1000

// listed are values of a field, all it has or some.
type listed struct {
	values []listedValue
	whole  bool
}

// size is about how many bytes they take.
func (l listed) size() int {
	size := 0
	for _, one := range l.values {
		size += 32
		if one.text != nil {
			size += len(*one.text)
		}
	}
	return size
}

type listedValue struct {
	text   *string
	number *float64
}

func (l listed) having(text string) listed {
	some := listed{whole: l.whole}
	for _, one := range l.values {
		if one.text != nil && strings.Contains(strings.ToLower(*one.text), strings.ToLower(text)) {
			some.values = append(some.values, one)
		}
	}
	return some
}

// listed asks for the values that the questions together give, no more than the limit.
func (r *records) listed(ctx context.Context, each []string, limit int) (listed, error) {
	sql := strings.Join(each, " union all ")
	if len(each) > 1 {
		sql = "select distinct t, n from (" + sql + ")"
	}
	// One more than the limit says whether there are more.
	asked, err := r.asks.Ask(ctx, fmt.Sprintf("%s limit %d", sql, limit+1))
	if err != nil {
		return listed{}, err
	}
	defer asked.Close()
	found := listed{whole: true}
	for asked.Next() {
		var one listedValue
		if err := asked.Scan(&one.text, &one.number); err != nil {
			return listed{}, err
		}
		if len(found.values) == limit {
			found.whole = false
			break
		}
		found.values = append(found.values, one)
	}
	return found, asked.Err()
}

func (m *metadata) GetRelatedValues(ctx context.Context, orgID valuer.UUID, selector *telemetrytypes.FieldValueSelector) ([]string, bool, error) {
	each := selector.NameMatchSelectors()
	if len(each) == 1 {
		return m.related(ctx, orgID, selector)
	}
	all, complete := make([]*telemetrytypes.TelemetryFieldValues, 0, len(each)), true
	for _, one := range each {
		values, whole, err := m.related(ctx, orgID, one)
		if err != nil {
			return nil, false, err
		}
		all = append(all, &telemetrytypes.TelemetryFieldValues{RelatedValues: values})
		complete = complete && whole
	}
	merged, whole := telemetrymetadata.MergeValues(selector.Limit, all...)
	return merged.RelatedValues, complete && whole, nil
}

// labels is a table to a filter over the attributes and the resources alone, all of them texts, which are what SigNoz
// knows to go together: a term on anything else says nothing.
type labels struct{ *records }

var _ sqlgen.Source = labels{}

func (l labels) Column(q qbtypes.QueryInfo, key *telemetrytypes.TelemetryFieldKey) (sqlgen.Column, error) {
	switch key.FieldContext {
	case telemetrytypes.FieldContextAttribute:
		return l.own.Any(key.Name), nil
	case telemetrytypes.FieldContextResource:
		if l.source == nil {
			return resource.Any(key.Name), nil
		}
		return l.source.Column(q, key)
	}
	return sqlgen.Column{}, qbtypes.ErrColumnNotFound
}

func (labels) Own(qbtypes.QueryInfo, *telemetrytypes.LogicalField, qbtypes.FilterOperator, any) (string, bool, error) {
	return "", false, nil
}

func (labels) Fallback(context.Context, qbtypes.QueryInfo, *telemetrytypes.TelemetryFieldKey, qbtypes.FilterOperator, any) ([]*telemetrytypes.LogicalField, error) {
	return nil, nil
}

func (labels) Traits() qbtypes.Traits { return qbtypes.Traits{UnknownKey: qbtypes.IgnoreUnknownKey} }

// firstOf is the first of some texts that is not empty.
func firstOf(reads []string) string {
	if len(reads) == 1 {
		return reads[0]
	}
	some := make([]string, len(reads))
	for i, read := range reads {
		some[i] = "nullif(" + read + ", '')"
	}
	return "coalesce(" + strings.Join(some, ", ") + ")"
}

// related are the values that a field has in the records that a filter leaves.
func (m *metadata) related(ctx context.Context, orgID valuer.UUID, selector *telemetrytypes.FieldValueSelector) ([]string, bool, error) {
	if selector.ExistingQuery == "" {
		return nil, true, nil
	}
	var from *records
	switch selector.Signal {
	case telemetrytypes.SignalLogs:
		from = m.logs
	case telemetrytypes.SignalTraces:
		from = m.traces
	case telemetrytypes.SignalMetrics:
		from = m.metrics
	default:
		// Without a signal: those of each.
		var all []*telemetrytypes.TelemetryFieldValues
		complete := true
		for _, signal := range []telemetrytypes.Signal{telemetrytypes.SignalTraces, telemetrytypes.SignalLogs, telemetrytypes.SignalMetrics} {
			one := selector.Copy()
			one.Signal = signal
			values, whole, err := m.related(ctx, orgID, one)
			if err != nil {
				return nil, false, err
			}
			all, complete = append(all, &telemetrytypes.TelemetryFieldValues{RelatedValues: values}), complete && whole
		}
		merged, whole := telemetrymetadata.MergeValues(selector.Limit, all...)
		return merged.RelatedValues, complete && whole, nil
	}
	source := labels{from}
	info := querybuilder.NewQueryInfo(ctx, orgID, m.flagger, selector.Signal, nil, 0, 0)

	start := selector.StartUnixMilli
	if start == 0 && from.Lookback > 0 {
		start = time.Now().Add(-from.Lookback).UnixMilli()
	}

	// The first spelling that has a value, and of each the resource's before the record's own.
	var reads []string
	within := map[telemetrytypes.FieldContext][]string{}
	names := telemetrymetadata.Spellings(ctx, orgID, m.flagger, selector.Signal, selector)
	holds, err := from.holds(ctx, start, names)
	if err != nil {
		return nil, false, err
	}
	for _, name := range names {
		contexts := []telemetrytypes.FieldContext{selector.FieldContext}
		if selector.FieldContext != telemetrytypes.FieldContextAttribute && selector.FieldContext != telemetrytypes.FieldContextResource {
			contexts = []telemetrytypes.FieldContext{telemetrytypes.FieldContextResource, telemetrytypes.FieldContextAttribute}
		}
		for _, context := range contexts {
			if !slices.ContainsFunc(mapTypes[1:], func(t string) bool { return holds(attribute{context, name, dataType(t)}) }) {
				if !holds(attribute{context, name, dataType(mapTypes[0])}) {
					continue
				}
				if context == telemetrytypes.FieldContextAttribute {
					read := from.own.Text(name).SQL
					reads, within[context] = append(reads, read), append(within[context], read)
					continue
				}
			}
			c, err := source.Column(info, &telemetrytypes.TelemetryFieldKey{Name: name, FieldContext: context})
			if err != nil {
				return nil, false, err
			}
			reads, within[context] = append(reads, c.SQL), append(within[context], c.SQL)
		}
	}
	if len(reads) == 0 {
		return nil, true, nil
	}
	value := firstOf(reads)

	conds := append(since(start, selector.EndUnixMilli), value+" <> ''", fmt.Sprintf("octet_length(%s) <= %d", value, longest))
	if selector.Value != "" {
		// A row counts where what it says in either place has the text, though the resource's is what is shown. In one
		// place it says its first spelling: a later one that has the text is not what the row reads as.
		var ways []string
		for _, context := range []telemetrytypes.FieldContext{telemetrytypes.FieldContextResource, telemetrytypes.FieldContextAttribute} {
			if len(within[context]) > 0 {
				ways = append(ways, firstOf(within[context])+" ilike "+sqlgen.Str("%"+sqlgen.LikeText(selector.Value)+"%"))
			}
		}
		conds = append(conds, "("+strings.Join(ways, " or ")+")")
	}

	wanted := querybuilder.QueryStringToKeysSelectors(selector.ExistingQuery)
	for _, one := range wanted {
		one.Signal = selector.Signal
		one.StartUnixMilli, one.EndUnixMilli = start, selector.EndUnixMilli
	}
	keys, _, err := m.GetKeysMulti(ctx, orgID, querybuilder.ExpandKeySelectorsForFamilies(ctx, orgID, m.flagger, wanted))
	if err != nil {
		return nil, false, err
	}
	filter, err := sqlgen.Where(ctx, source, selector.ExistingQuery, sqlgen.FilterOptions{Query: info, Keys: keys, Logger: m.logger})
	if err != nil {
		// Typed half way, a filter is often no filter yet. The values are then those of every record.
		m.logger.WarnContext(ctx, "the filter that values are to go with cannot be read", errors.Attr(err))
	} else if filter.SQL != "" {
		conds = append(conds, filter.SQL)
	}

	limit := selector.Limit
	if limit == 0 {
		limit = defaultValues
	}
	asked, err := m.asks.Ask(ctx, fmt.Sprintf("select distinct %s as v from %s where %s limit %d", value, m.asks.Table(from.table), strings.Join(conds, " and "), limit+1))
	if err != nil {
		return nil, false, err
	}
	defer asked.Close()
	var values []string
	rows := 0
	for asked.Next() {
		if rows++; rows > limit {
			break
		}
		var v string
		if err := asked.Scan(&v); err != nil {
			return nil, false, err
		}
		values = append(values, v)
	}
	return values, rows <= limit, asked.Err()
}
