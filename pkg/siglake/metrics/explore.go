package metrics

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	"github.com/SigNoz/signoz/pkg/siglake/store"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
)

// Summary is how much there is of a metric.
type Summary struct {
	Name            string
	Series, Samples uint64
	// Last is the time of its last point, nanoseconds.
	Last int64
}

// Summarized asks for the summaries of the metrics.
type Summarized struct {
	// Start and End, nanoseconds, are when the points are that are counted, both included. The series are those with a
	// point from SeriesFrom to before SeriesTo. All are 0 where every time is meant.
	Start, End           uint64
	SeriesFrom, SeriesTo uint64
	// Names are the metrics meant, all where there are none.
	Names   []string
	Filter  string
	Options sqlgen.FilterOptions
	// Rough: the points are counted and the series are not, which is the most of the work. Series is then only not zero.
	Rough bool
}

// kindName is SigNoz's type of a metric of the rows that Summaries makes, by its name's end.
const kindName = `case when suffix = '.bucket' then 'Histogram' when suffix = '.quantile' then 'Summary' when suffix in ('.min', '.max') or metric_type = 'gauge' then 'Gauge'
 when suffix = '' and metric_type = 'exponential_histogram' then 'ExponentialHistogram' else 'Sum' end`

// Summaries counts the series and the points of the metrics as SigNoz's collector would make them: a stored
// histogram's points are points of five metrics, in one of them for each bucket.
func Summaries(ctx context.Context, asks store.Store, q Summarized) ([]Summary, error) {
	conds := []string{fmt.Sprintf("(metric_type <> %s or aggregation_temporality = %d)", sqlgen.Str(exponential), delta), finite("value_double", "sum", "min", "max")}
	counted := ""
	if q.SeriesTo > 0 {
		conds = append(conds, sqlgen.Between(q.SeriesFrom, max(q.SeriesTo, q.End+1))...)
		counted = fmt.Sprintf(" filter (where timestamp_ns >= %d and timestamp_ns <= %d)", q.Start, q.End)
	}
	if len(q.Names) > 0 {
		conds = append(conds, NamedIn(StoredNames(q.Names...)))
	}
	meets := "true"
	if q.Filter != "" {
		source := summed{Source{
			Part: Part{
				name:        "(metric_name || suffix)",
				kind:        kindName,
				temporality: fmt.Sprintf("case when metric_type = 'gauge' or suffix in ('.min', '.max', '.quantile') then %d when metric_type = 'summary' then %d else aggregation_temporality end", unspecified, cumulative),
				monotonic:   "case metric_type when 'gauge' then false when 'sum' then is_monotonic else suffix not in ('.min', '.max', '.quantile') end",
			},
			Places: PlacesOf(q.Options.Keys),
		}}
		filter, err := sqlgen.Where(ctx, source, q.Filter, q.Options)
		if err != nil {
			return nil, err
		}
		if filter.SQL != "" {
			// What does not ask which of a histogram's metrics it is holds for the point as it does for the series.
			if strings.Contains(filter.SQL, "suffix") {
				meets, q.Rough = "("+filter.SQL+")", false
			} else {
				conds = append(conds, "("+filter.SQL+")")
			}
		}
	}
	// First the series, which are many times fewer than the points.
	by := "metric_name, metric_type, aggregation_temporality, is_monotonic"
	held := ""
	switch {
	case q.Rough:
	case meets == "true":
		by += ", " + seriesText
	default: // which asks for what a series has
		held = ", " + strings.Join(identity, ", ")
		by += held
	}
	series := fmt.Sprintf(`select metric_name, metric_type, aggregation_temporality, is_monotonic%[5]s, count(*)%[2]s as n, count(sum) as sums, count(sum)%[2]s as n_sums, count(min) as leasts, count(min)%[2]s as n_leasts, count(max) as mosts, count(max)%[2]s as n_mosts,
 coalesce(max(cardinality(explicit_bounds)), 0) + 1 as buckets, coalesce(sum(cardinality(explicit_bounds) + 1)%[2]s, 0) as n_buckets, coalesce(max(cardinality(quantile_values)), 0) as quantiles, coalesce(sum(cardinality(quantile_values))%[2]s, 0) as n_quantiles,
 max(timestamp_ns) as last from %[3]s where %[4]s group by %[1]s`, by, counted, asks.Table("metrics"), strings.Join(conds, " and "), held)
	named := fmt.Sprintf(`select *, unnest(case metric_type when 'histogram' then make_array('.count', '.sum', '.min', '.max', '.bucket') when 'summary' then make_array('.count', '.sum', '.quantile')
 when 'exponential_histogram' then make_array('.count', '.sum', '.min', '.max', '') else make_array('') end) as suffix from (%s)`, series)
	asked, err := asks.Ask(ctx, fmt.Sprintf(`select name, cast(sum(s) as bigint) as series, cast(sum(p) as bigint) as samples, max(last) as last from (select metric_name || suffix as name, last,
 case suffix when '.bucket' then buckets when '.quantile' then quantiles when '.min' then least(leasts, 1) when '.max' then least(mosts, 1) when '.sum' then case metric_type when 'summary' then 1 else least(sums, 1) end else 1 end as s,
 case suffix when '.bucket' then n_buckets when '.quantile' then n_quantiles when '.min' then n_leasts when '.max' then n_mosts when '.sum' then case metric_type when 'summary' then n else n_sums end
 else case when suffix = '' and metric_type = 'exponential_histogram' then 0 else n end end as p from (%s) where %s) where s > 0 group by name`, named, meets))
	if err != nil {
		return nil, err
	}
	defer asked.Close()
	wanted := map[string]bool{}
	for _, name := range q.Names {
		wanted[name] = true
	}
	var found []Summary
	for asked.Next() {
		var one Summary
		if err := asked.Scan(&one.Name, &one.Series, &one.Samples, &one.Last); err != nil {
			return nil, err
		}
		if len(wanted) == 0 || wanted[one.Name] {
			found = append(found, one)
		}
	}
	return found, asked.Err()
}

// summed refuses what the rows of Summaries have lost: the buckets and the quantiles, each of which is a series.
type summed struct{ Source }

func (s summed) Column(q qbtypes.QueryInfo, key *telemetrytypes.TelemetryFieldKey) (sqlgen.Column, error) {
	if key.Name == boundLabel || key.Name == quantileLabel {
		return sqlgen.Column{}, sqlgen.Unsupportedf("metrics counted under a filter by %q", key.Name)
	}
	return s.Source.Column(q, key)
}

// Values gives the values of each label of a metric between two times in nanoseconds, the end left out.
func Values(ctx context.Context, asks store.Store, name string, start, end uint64) (map[string]map[string]bool, error) {
	stored := StoredNames(name)
	sort.Strings(stored)
	known, err := Labels(ctx, asks, stored, nil, time.Unix(0, int64(start)))
	if err != nil {
		return nil, err
	}
	type place struct {
		set   sqlgen.Attributes
		label string
	}
	places := map[place]bool{}
	for l := range known {
		if _, ok := Has(name, l.Name, l.Kind); !ok || strings.HasPrefix(l.Label, "__") {
			continue
		}
		for _, s := range sets {
			if s.context == l.Context {
				places[place{s.set, l.Label}] = true
			}
		}
	}
	parts, err := Parts(ctx, asks, []string{name}, start, end)
	if err != nil {
		return nil, err
	}
	var each []string
	for _, part := range parts {
		from, conds := part.Rows(asks, sqlgen.Between(start, end)...)
		take := func(label, value string) {
			each = append(each, fmt.Sprintf("select distinct %s as k, v from (select %s as v from %s where %s) where v is not null", sqlgen.Str(label), value, from, strings.Join(conds, " and ")))
		}
		for p := range places {
			take(p.label, p.set.Any(p.label).Texted())
		}
		if part.label != "" {
			take(part.label, "label")
		}
	}
	found := map[string]map[string]bool{}
	sort.Strings(each)
	for len(each) > 0 {
		n := min(len(each), mostAtOnce)
		if err := pairs(ctx, asks, strings.Join(each[:n], " union all "), found); err != nil {
			return nil, err
		}
		each = each[n:]
	}
	return found, nil
}

// mostAtOnce is how many questions are put into one.
const mostAtOnce = 40

func pairs(ctx context.Context, asks store.Store, sql string, into map[string]map[string]bool) error {
	asked, err := asks.Ask(ctx, sql)
	if err != nil {
		return err
	}
	defer asked.Close()
	for asked.Next() {
		var k, v string
		if err := asked.Scan(&k, &v); err != nil {
			return err
		}
		if into[k] == nil {
			into[k] = map[string]bool{}
		}
		into[k][v] = true
	}
	return asked.Err()
}
