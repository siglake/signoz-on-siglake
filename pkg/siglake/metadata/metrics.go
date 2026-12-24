package metadata

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/querybuilder"
	"github.com/SigNoz/signoz/pkg/siglake/metrics"
	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	"github.com/SigNoz/signoz/pkg/telemetrymetadata"
	"github.com/SigNoz/signoz/pkg/telemetryschema/metricstelemetryschema"
	"github.com/SigNoz/signoz/pkg/types/metrictypes"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
	"github.com/SigNoz/signoz/pkg/valuer"
)

// metricKeys are the labels that the metrics of the selectors have.
func (m *metadata) metricKeys(ctx context.Context, selectors []*telemetrytypes.FieldKeySelector) (keys []*telemetrytypes.TelemetryFieldKey, complete, whole bool, err error) {
	// With the metrics named the labels are looked for among theirs alone.
	var names []string
	all := false
	limit := 0
	for _, selector := range selectors {
		limit += selector.Limit
		if selector.MetricContext == nil || selector.MetricContext.MetricName == "" {
			all = true
			continue
		}
		names = append(names, selector.MetricContext.MetricName)
	}
	if limit == 0 {
		limit = 1000
	}
	var stored []string
	if !all {
		stored = metrics.StoredNames(names...)
		sort.Strings(stored)
	}
	var asked []string
	for _, selector := range selectors {
		if selector.SelectorMatchType == telemetrytypes.FieldSelectorMatchTypeExact && selector.Name != "" && !strings.HasPrefix(selector.Name, "__") && !metrics.IsMade(selector.Name) {
			asked = append(asked, selector.Name)
		}
	}
	known, whole, err := metrics.Labels(ctx, m.asks, stored, asked, startOf(selectors))
	if err != nil {
		return nil, false, false, err
	}

	of := func(selector *telemetrytypes.FieldKeySelector, l metrics.Labelled) bool {
		if selector.MetricContext == nil {
			return true
		}
		if name := selector.MetricContext.MetricName; name != "" {
			if _, ok := metrics.Has(name, l.Name, l.Kind); !ok {
				return false
			}
		}
		if within := selector.MetricContext.MetricNamespace; within != "" {
			any := false
			for _, suffix := range metrics.Ends(l.Kind) {
				any = any || strings.HasPrefix(l.Name+suffix, within)
			}
			return any
		}
		return true
	}
	matches := func(selector *telemetrytypes.FieldKeySelector, label string) bool {
		if strings.HasPrefix(label, "__") {
			return false
		}
		if selector.SelectorMatchType == telemetrytypes.FieldSelectorMatchTypeExact {
			return selector.Name == label
		}
		return strings.Contains(strings.ToLower(label), strings.ToLower(selector.Name))
	}
	found := map[attribute]bool{}
	for l := range known {
		for _, selector := range selectors {
			if !of(selector, l) {
				continue
			}
			if matches(selector, l.Label) {
				found[attribute{l.Context, l.Label, l.Type}] = true
			}
			for _, suffix := range metrics.Ends(l.Kind) {
				label := metrics.MadeLabel(suffix)
				if label == "" || !matches(selector, label) {
					continue
				}
				if c := selector.MetricContext; c != nil && (c.MetricName != "" && c.MetricName != l.Name+suffix || !strings.HasPrefix(l.Name+suffix, c.MetricNamespace)) {
					continue
				}
				found[attribute{telemetrytypes.FieldContextAttribute, label, telemetrytypes.FieldDataTypeString}] = true
			}
		}
	}
	matching := make([]attribute, 0, len(found))
	for a := range found {
		matching = append(matching, a)
	}
	place := map[telemetrytypes.FieldContext]int{telemetrytypes.FieldContextResource: 1, telemetrytypes.FieldContextScope: 2, telemetrytypes.FieldContextAttribute: 3}
	sort.Slice(matching, func(i, j int) bool {
		a, b := matching[i], matching[j]
		if place[a.context] != place[b.context] {
			return place[a.context] < place[b.context]
		}
		if a.name != b.name {
			return a.name < b.name
		}
		return a.dataType.StringValue() < b.dataType.StringValue()
	})
	complete = len(matching) <= limit
	if !complete {
		matching = matching[:limit]
	}
	keys = make([]*telemetrytypes.TelemetryFieldKey, len(matching))
	for i, a := range matching {
		keys[i] = &telemetrytypes.TelemetryFieldKey{Name: a.name, Signal: telemetrytypes.SignalMetrics, FieldContext: a.context, FieldDataType: a.dataType}
	}
	return keys, complete, whole, nil
}

// metricValues are the values that a label has among the points of a metric, and the names of the metrics where the
// field is their name.
func (m *metadata) metricValues(ctx context.Context, orgID valuer.UUID, selector *telemetrytypes.FieldValueSelector) (*telemetrytypes.TelemetryFieldValues, bool, error) {
	limit := selector.Limit
	if limit == 0 {
		limit = defaultValues
	}
	values, complete := &telemetrytypes.TelemetryFieldValues{}, true
	suits := func(value string) bool {
		switch {
		case selector.Value == "":
			return true
		case selector.SelectorMatchType == telemetrytypes.FieldSelectorMatchTypeExact:
			return value == selector.Value
		}
		return strings.Contains(strings.ToLower(value), strings.ToLower(selector.Value))
	}
	var names []string
	within := ""
	if c := selector.MetricContext; c != nil {
		within = c.MetricNamespace
		if c.MetricName != "" {
			names = querybuilder.FamilyMetricNames(ctx, orgID, m.flagger, c.MetricName)
		}
	}

	name := metricstelemetryschema.IntrinsicMetricFieldDefinitions["metric_name"]
	is := func(context telemetrytypes.FieldContext) bool {
		return selector.FieldContext == telemetrytypes.FieldContextUnspecified || selector.FieldContext == context
	}
	if selector.Name == name.Name && is(name.FieldContext) && (selector.FieldDataType == telemetrytypes.FieldDataTypeUnspecified || selector.FieldDataType == name.FieldDataType) {
		known, whole, err := metrics.CatalogOf(m.asks).Known(ctx, startOf([]*telemetrytypes.FieldKeySelector{selector.FieldKeySelector}))
		if err != nil {
			return nil, false, err
		}
		complete = whole
		seen := map[string]bool{}
		for stored, about := range known {
			for _, named := range stored.Names(about) {
				if len(names) > 0 && named.Name != selector.MetricContext.MetricName || !strings.HasPrefix(named.Name, within) || !suits(named.Name) {
					continue
				}
				if selector.StartUnixMilli > 0 && named.Last < selector.StartUnixMilli*1e6 || selector.EndUnixMilli > 0 && named.First > selector.EndUnixMilli*1e6 {
					continue
				}
				seen[named.Name] = true
			}
		}
		for name := range seen {
			values.StringValues = append(values.StringValues, name)
		}
		if len(seen) == 0 && selector.Value != "" {
			metrics.CatalogOf(m.asks).Sooner()
		}
		sort.Strings(values.StringValues)
		if len(values.StringValues) >= limit {
			values.StringValues = values.StringValues[:limit]
			return values, false, nil
		}
	}

	// Which stored metrics are meant, and as which of SigNoz's.
	conds := since(selector.StartUnixMilli, selector.EndUnixMilli)
	if selector.StartUnixMilli == 0 {
		if back := m.asks.Keeping().Lookback; back > 0 {
			conds = append(conds, metrics.From(time.Now().Add(-back))...)
		}
	}
	bySuffix := map[string]bool{}
	switch {
	case len(names) > 0:
		var each []string
		for _, name := range names {
			for _, stored := range metrics.StoredNames(name) {
				if suffix := strings.TrimPrefix(name, stored); suffix != "" {
					bySuffix[suffix] = true
					each = append(each, fmt.Sprintf("(metric_name = %s and metric_type in ('histogram', 'exponential_histogram', 'summary'))", sqlgen.Str(stored)))
				} else {
					each = append(each, fmt.Sprintf("(metric_name = %s and metric_type in ('gauge', 'sum', 'exponential_histogram'))", sqlgen.Str(stored)))
				}
			}
		}
		conds = append(conds, "("+strings.Join(each, " or ")+")")
	case within != "":
		known, whole, err := metrics.CatalogOf(m.asks).Known(ctx, startOf([]*telemetrytypes.FieldKeySelector{selector.FieldKeySelector}))
		if err != nil {
			return nil, false, err
		}
		complete = complete && whole
		var stored []string
		for s, about := range known {
			for _, named := range s.Names(about) {
				if strings.HasPrefix(named.Name, within) {
					stored = append(stored, s.Name)
					bySuffix[named.Suffix] = true
				}
			}
		}
		if len(stored) == 0 {
			return values, complete, nil
		}
		sort.Strings(stored)
		conds = append(conds, metrics.NamedIn(stored))
	default:
		bySuffix[".bucket"], bySuffix[".quantile"] = true, true
	}

	spellings := telemetrymetadata.Spellings(ctx, orgID, m.flagger, telemetrytypes.SignalMetrics, selector)
	var each []string
	from := fmt.Sprintf("from %s where %s", m.asks.Table("metrics"), strings.Join(append(conds, "true"), " and "))
	take := func(sql string) {
		each = append(each, fmt.Sprintf("select distinct v from (select %s as v %s) where v is not null", sql, from))
	}
	for _, label := range spellings {
		for _, set := range []struct {
			context telemetrytypes.FieldContext
			set     sqlgen.Attributes
		}{{telemetrytypes.FieldContextResource, resource}, {telemetrytypes.FieldContextScope, scope}, {telemetrytypes.FieldContextAttribute, "point_attributes"}} {
			if is(set.context) {
				take(set.set.Any(label).SQL)
			}
		}
		if is(telemetrytypes.FieldContextScope) {
			if column, ok := map[string]string{"__scope.name__": "scope_name", "__scope.version__": "scope_version", "__scope.schema_url__": "scope_schema_url"}[label]; ok {
				take(column)
			}
		}
		if is(telemetrytypes.FieldContextAttribute) {
			switch {
			case label == metrics.MadeLabel(".bucket") && bySuffix[".bucket"]:
				bounds, err := m.bounds(ctx, conds)
				if err != nil {
					return nil, false, err
				}
				values.StringValues = append(values.StringValues, filtered(bounds, suits)...)
			case label == metrics.MadeLabel(".quantile") && bySuffix[".quantile"]:
				take("unnest(string_to_array(array_to_string(quantiles, ','), ','))")
			}
		}
	}
	sql := fmt.Sprintf("select distinct v from (%s)", strings.Join(each, " union all "))
	if selector.Value != "" {
		if selector.SelectorMatchType == telemetrytypes.FieldSelectorMatchTypeExact {
			sql += " where v = " + sqlgen.Str(selector.Value)
		} else {
			sql += " where v ilike " + sqlgen.Str("%"+sqlgen.LikeText(selector.Value)+"%")
		}
	}
	left := limit - len(values.StringValues)
	if left <= 0 {
		values.StringValues = values.StringValues[:limit]
		return values, false, nil
	}
	asked, err := m.asks.Ask(ctx, fmt.Sprintf("%s limit %d", sql, left+1))
	if err != nil {
		return nil, false, err
	}
	defer asked.Close()
	for asked.Next() {
		var value string
		if err := asked.Scan(&value); err != nil {
			return nil, false, err
		}
		if len(values.StringValues) < limit {
			values.StringValues = append(values.StringValues, value)
		}
	}
	return values, complete && len(values.StringValues) < limit, asked.Err()
}

func filtered(values []string, suits func(string) bool) (kept []string) {
	for _, value := range values {
		if suits(value) {
			kept = append(kept, value)
		}
	}
	return kept
}

// bounds are those of the buckets of the histograms under the conditions.
func (m *metadata) bounds(ctx context.Context, conds []string) ([]string, error) {
	asked, err := m.asks.Ask(ctx, fmt.Sprintf("select distinct unnest(explicit_bounds) as b from %s where %s", m.asks.Table("metrics"), strings.Join(append(conds, "metric_type = 'histogram'"), " and ")))
	if err != nil {
		return nil, err
	}
	defer asked.Close()
	var bounds []float64
	for asked.Next() {
		var bound float64
		if err := asked.Scan(&bound); err != nil {
			return nil, err
		}
		bounds = append(bounds, bound)
	}
	if err := asked.Err(); err != nil {
		return nil, err
	}
	names := []string{"+Inf"}
	sort.Float64s(bounds)
	for _, bound := range bounds {
		if !math.IsInf(bound, 0) {
			names = append(names, metrics.BoundName(bound))
		}
	}
	return names, nil
}

// spans are how long a time the rows of SigNoz's tables of series stand for: a series is in one that its points only
// touch.
var spans = map[string]uint64{
	metricstelemetryschema.TimeseriesV4LocalTableName:      uint64(time.Hour.Milliseconds()),
	metricstelemetryschema.TimeseriesV46hrsLocalTableName:  uint64((6 * time.Hour).Milliseconds()),
	metricstelemetryschema.TimeseriesV41dayLocalTableName:  uint64((24 * time.Hour).Milliseconds()),
	metricstelemetryschema.TimeseriesV41weekLocalTableName: uint64((7 * 24 * time.Hour).Milliseconds()),
}

// named are the metrics of the names between two times in milliseconds, those of SigNoz's making as well. What metrics
// are is kept as long as the names of their labels: every panel of a dashboard asks it before its question, about hours
// begun and ended. That one is not there is not kept.
func (m *metadata) named(ctx context.Context, start, end uint64, names []string) (map[string][]metrics.Named, error) {
	return m.told.Of(fmt.Sprintf("%d %d %q", start, end, names), func() (map[string][]metrics.Named, bool, error) {
		stored := metrics.StoredNames(names...)
		sort.Strings(stored)
		metrics.LabelsSoon(m.asks, stored) // a question about a metric asks for these next
		found, err := m.namedNow(ctx, start, end, names)
		all := true
		for _, name := range names {
			all = all && len(found[name]) > 0
		}
		return found, all, err
	})
}

// sizeOf is about how many bytes they take.
func sizeOf(found map[string][]metrics.Named) int {
	size := 0
	for name, each := range found {
		size += len(name) + 64
		for _, named := range each {
			size += len(named.Name) + len(named.Description) + len(named.Unit) + 128
		}
	}
	return size
}

func (m *metadata) namedNow(ctx context.Context, start, end uint64, names []string) (map[string][]metrics.Named, error) {
	conds := []string{metrics.NamedIn(metrics.StoredNames(names...))}
	if start != 0 {
		conds = append(conds, fmt.Sprintf("timestamp_ns >= %d", start*1e6))
	}
	if end != 0 {
		conds = append(conds, fmt.Sprintf("timestamp_ns < %d", end*1e6))
	}
	known := map[metrics.Stored]metrics.About{}
	if err := metrics.Known(ctx, m.asks, conds, known); err != nil {
		return nil, err
	}
	wanted := map[string]bool{}
	for _, name := range names {
		wanted[name] = true
	}
	found := map[string][]metrics.Named{}
	for stored, about := range known {
		for _, named := range stored.Names(about) {
			if wanted[named.Name] {
				found[named.Name] = append(found[named.Name], named)
			}
		}
	}
	return found, nil
}

func (m *metadata) FetchTemporalityAndTypeMulti(ctx context.Context, _ valuer.UUID, start, end uint64, names ...string) (map[string]metrictypes.Temporality, map[string]metrictypes.Type, map[string]bool, error) {
	temporalities, types, reduced := map[string]metrictypes.Temporality{}, map[string]metrictypes.Type{}, map[string]bool{}
	if len(names) == 0 {
		return temporalities, types, reduced, nil
	}
	first, last, _, table := metricstelemetryschema.WhichTSTableToUse(start, end, false, nil)
	if span := spans[table]; span != 0 && last%span != 0 {
		last += span - last%span
	}
	found, err := m.named(ctx, first, last, names)
	if err != nil {
		return nil, nil, nil, err
	}
	for _, name := range names {
		temporalities[name], types[name] = metrictypes.Unknown, metrictypes.UnspecifiedType
		each := map[metrictypes.Temporality]bool{}
		for _, named := range found[name] {
			each[named.Temporality] = true
			temporalities[name], types[name] = named.Temporality, named.Type
			if named.Type == metrictypes.SumType && !named.Monotonic && named.Temporality == metrictypes.Cumulative {
				types[name] = metrictypes.GaugeType
			}
		}
		if len(each) > 1 {
			temporalities[name] = metrictypes.Multiple
		}
	}
	return temporalities, types, reduced, nil
}

func (m *metadata) FetchTemporality(ctx context.Context, orgID valuer.UUID, start, end uint64, name string) (metrictypes.Temporality, error) {
	if name == "" {
		return metrictypes.Unknown, errors.Newf(errors.TypeInternal, errors.CodeInternal, "metric name cannot be empty")
	}
	found, err := m.FetchTemporalityMulti(ctx, orgID, start, end, name)
	if err != nil {
		return metrictypes.Unknown, err
	}
	return found[name], nil
}

func (m *metadata) FetchTemporalityMulti(ctx context.Context, orgID valuer.UUID, start, end uint64, names ...string) (map[string]metrictypes.Temporality, error) {
	found, _, _, err := m.FetchTemporalityAndTypeMulti(ctx, orgID, start, end, names...)
	return found, err
}

// FetchLastSeenInfoMulti: the times are to the hour, as SigNoz's table of series has them.
func (m *metadata) FetchLastSeenInfoMulti(ctx context.Context, _ valuer.UUID, names ...string) (map[string]int64, error) {
	last := map[string]int64{}
	if len(names) == 0 {
		return last, nil
	}
	found, err := m.namedNow(ctx, 0, 0, names) // which is asked of a metric that was not found
	if err != nil {
		return nil, err
	}
	hour := time.Hour.Milliseconds()
	for name, each := range found {
		for _, named := range each {
			at := named.Last / 1e6
			last[name] = max(last[name], at-at%hour)
		}
	}
	return last, nil
}

// GetFirstSeenFromMetricMetadata gives the time of the first point of a metric with a value of a label.
func (m *metadata) GetFirstSeenFromMetricMetadata(ctx context.Context, lookups []telemetrytypes.MetricMetadataLookupKey) (map[telemetrytypes.MetricMetadataLookupKey]int64, error) {
	type label struct{ metric, name string }
	wanted := map[label][]string{}
	for _, lookup := range lookups {
		l := label{lookup.MetricName, lookup.AttributeName}
		wanted[l] = append(wanted[l], lookup.AttributeValue)
	}
	first := map[telemetrytypes.MetricMetadataLookupKey]int64{}
	for l, values := range wanted {
		parts, err := metrics.Parts(ctx, m.asks, []string{l.metric}, 0, 0)
		if err != nil {
			return nil, err
		}
		for _, part := range parts {
			seen, err := metrics.FirstSeen(ctx, m.asks, part, l.name, values)
			if err != nil {
				return nil, err
			}
			for value, at := range seen {
				key := telemetrytypes.MetricMetadataLookupKey{MetricName: l.metric, AttributeName: l.name, AttributeValue: value}
				if was, ok := first[key]; !ok || at < was {
					first[key] = at
				}
			}
		}
	}
	return first, nil
}
