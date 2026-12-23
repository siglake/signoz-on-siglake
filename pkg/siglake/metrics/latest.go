package metrics

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/SigNoz/signoz/pkg/flagger"
	"github.com/SigNoz/signoz/pkg/querybuilder"
	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	"github.com/SigNoz/signoz/pkg/siglake/store"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
	"github.com/SigNoz/signoz/pkg/valuer"
)

// FilterOf reads the filter of one of SigNoz's pages about metrics, on which a word on its own is looked for in the
// metrics' names, with the keys that it names. The times are milliseconds.
func FilterOf(ctx context.Context, orgID valuer.UUID, metadata telemetrytypes.MetadataStore, fl flagger.Flagger, logger *slog.Logger, expression string, start, end int64) (string, sqlgen.FilterOptions, error) {
	options := sqlgen.FilterOptions{
		Query:          querybuilder.NewQueryInfo(ctx, orgID, fl, telemetrytypes.SignalMetrics, nil, uint64(start)*1e6, uint64(end)*1e6),
		FullTextColumn: &telemetrytypes.TelemetryFieldKey{Name: "metric_name", FieldContext: telemetrytypes.FieldContextMetric},
		Logger:         logger,
	}
	expression = strings.TrimSpace(expression)
	if expression == "" {
		return "", options, nil
	}
	selectors := querybuilder.QueryStringToKeysSelectors(expression)
	for i := range selectors {
		selectors[i].Signal, selectors[i].SelectorMatchType = telemetrytypes.SignalMetrics, telemetrytypes.FieldSelectorMatchTypeExact
	}
	var err error
	options.Keys, _, err = metadata.GetKeysMulti(ctx, orgID, querybuilder.ExpandKeySelectorsForFamilies(ctx, orgID, fl, sqlgen.Within(selectors, options.Query.StartNs, options.Query.EndNs)))
	return expression, options, err
}

// among is the points of several gauges and sums, each a metric by the name it has.
func among(names []string) Part {
	p := simple("")
	p.name, p.kind = "metric_name", "case metric_type when 'gauge' then 'Gauge' else 'Sum' end"
	p.where[0] = NamedIn(names)
	return p
}

// Latest is the question for the last point of each combination of some labels' values.
type Latest struct {
	// Metrics are gauges and sums.
	Metrics []string
	// Start and End are nanoseconds, the end left out.
	Start, End uint64
	Filter     string
	Options    sqlgen.FilterOptions
	// By are the labels whose values tell the points apart. The first Held of them are to have a value.
	By   []string
	Held int
	// With are labels of which the values at the last point are given.
	With []string
	// While is a label of which the value at the last point that has the value 1 is given.
	While string
}

// Last is a last point. A label it is without is the empty text.
type Last struct {
	By, With []string
	While    string
	Value    float64
	// At is nanoseconds.
	At int64
}

func (q Latest) Read(ctx context.Context, asks store.Store) ([]Last, error) {
	part := among(q.Metrics)
	source := Source{Part: part, Places: PlacesOf(q.Options.Keys)}
	known, err := Labels(ctx, asks, q.Metrics, nil, time.Unix(0, int64(q.Start)))
	if err != nil {
		return nil, err
	}
	for _, s := range sets { // in the order in which one wins over another
		for l := range known {
			if l.Context == s.context && !contains(source.Places[l.Label], s.set) {
				source.Places[l.Label] = append(source.Places[l.Label], s.set)
			}
		}
	}
	filter, err := sqlgen.Where(ctx, source, q.Filter, q.Options)
	if err != nil {
		return nil, err
	}
	from, conds := part.Rows(asks, sqlgen.Between(q.Start, q.End)...)
	if filter.SQL != "" {
		conds = append(conds, "("+filter.SQL+")")
	}

	var columns, by, gives, held []string
	column := func(name, label string) string {
		columns = append(columns, fmt.Sprintf("%s as %s", source.Label(label).SQL, name))
		return name
	}
	for i, label := range q.By {
		by = append(by, column(fmt.Sprintf("b%d", i), label))
		if i < q.Held {
			held = append(held, by[i]+" <> ''")
		}
	}
	gives = append(gives, by...)
	if len(q.With) > 0 {
		with := make([]string, len(q.With))
		for i, label := range q.With {
			with[i] = column(fmt.Sprintf("w%d", i), label)
		}
		// One list, so that all of them are of one point where two have the same time.
		gives = append(gives, fmt.Sprintf("last_value(make_array(%s) order by at) as w", strings.Join(with, ", ")))
	}
	if q.While != "" {
		gives = append(gives, fmt.Sprintf("last_value(%s order by at) filter (where v = 1) as s", column("s", q.While)))
	}
	sql := fmt.Sprintf("select %s, last_value(v order by at) as v, max(at) as at from (select %s, %s as v, timestamp_ns as at from %s where %s)",
		strings.Join(gives, ", "), strings.Join(columns, ", "), part.Value(), from, strings.Join(conds, " and "))
	if len(held) > 0 {
		sql += " where " + strings.Join(held, " and ")
	}
	asked, err := asks.Ask(ctx, sql+" group by "+strings.Join(by, ", "))
	if err != nil {
		return nil, err
	}
	defer asked.Close()
	var found []Last
	for asked.Next() {
		one := Last{By: make([]string, len(by))}
		into := make([]any, 0, len(gives)+2)
		for i := range one.By {
			into = append(into, &one.By[i])
		}
		if len(q.With) > 0 {
			into = append(into, &one.With)
		}
		if q.While != "" {
			into = append(into, &one.While)
		}
		if err := asked.Scan(append(into, &one.Value, &one.At)...); err != nil {
			return nil, err
		}
		found = append(found, one)
	}
	return found, asked.Err()
}

func contains(sets []sqlgen.Attributes, set sqlgen.Attributes) bool {
	for _, s := range sets {
		if s == set {
			return true
		}
	}
	return false
}

// Newest is the last point that came of any of the metrics, whose names may be those of a histogram's parts: its
// metric, its labels, and its time in milliseconds. The name is empty when none did.
func Newest(ctx context.Context, asks store.Store, names []string) (name string, labels map[string]string, at int64, err error) {
	stored := append([]string{}, names...)
	for _, name := range names {
		for _, part := range []string{".count", ".sum", ".min", ".max", ".bucket", ".quantile"} {
			if whole, ok := strings.CutSuffix(name, part); ok {
				stored = append(stored, whole)
			}
		}
	}
	columns, shape := []string{"metric_name", "timestamp_ns / 1000000"}, []sqlgen.Out{{Name: "name"}, {Name: "at"}}
	for _, set := range []sqlgen.Attributes{own, scope, resource} { // the last wins
		columns = append(columns, set.Maps()...)
		shape = append(shape, sqlgen.Out{Name: string(set), As: sqlgen.AsTexts, From: 4})
	}
	asked, err := asks.ClickhouseDB().Query(ctx, sqlgen.Seal(fmt.Sprintf("select %s from %s where %s order by timestamp_ns desc limit 1", strings.Join(columns, ", "), asks.Table("metrics"), NamedIn(stored)), shape))
	if err != nil {
		return "", nil, 0, err
	}
	defer asked.Close()
	labels = map[string]string{}
	if asked.Next() {
		var sets [3]map[string]string
		if err := asked.Scan(&name, &at, &sets[0], &sets[1], &sets[2]); err != nil {
			return "", nil, 0, err
		}
		for _, set := range sets {
			for label, value := range set {
				labels[label] = value
			}
		}
	}
	return name, labels, at, asked.Err()
}
