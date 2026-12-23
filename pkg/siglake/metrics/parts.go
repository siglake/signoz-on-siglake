// Package metrics builds the questions about metrics that SigNoz asks, over a workspace's `metrics` table.
//
// Siglake keeps a data point as OTLP has it, one row whatever its kind. SigNoz's collector takes a histogram and a
// summary apart when it writes them to ClickHouse, and SigNoz's screens know the metrics that come of it: `a.count`,
// `a.sum`, `a.min`, `a.max` and `a.bucket` of a histogram `a`, `a.quantile` of a summary. Here they are taken apart
// when they are asked for.
package metrics

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	"github.com/SigNoz/signoz/pkg/siglake/store"
	"github.com/SigNoz/signoz/pkg/types/metrictypes"
)

const (
	own      sqlgen.Attributes = "point_attributes"
	resource sqlgen.Attributes = "resource_attributes"
	scope    sqlgen.Attributes = "scope_attributes"
)

// What `metric_type` holds.
const (
	gauge       = "gauge"
	sum         = "sum"
	histogram   = "histogram"
	exponential = "exponential_histogram"
	summary     = "summary"
)

// What `aggregation_temporality` holds.
const (
	unspecified = 0
	delta       = 1
	cumulative  = 2
)

// Labels that a point has by its place in what it was taken from.
const (
	boundLabel    = "le"
	quantileLabel = "quantile"
)

// Part is points of the table as one metric of SigNoz's.
type Part struct {
	// Name is what SigNoz calls the metric.
	Name string
	// name and kind are SQL for it and for its type where the rows are of many metrics.
	name, kind string
	// where are the conditions that a row has such a point.
	where []string
	// value is the point's value, a decimal.
	value string
	// Type is what the metric is to SigNoz.
	Type metrictypes.Type
	// temporality is SQL for the point's, one of the numbers above.
	temporality string
	// monotonic is SQL for whether the metric only grows.
	monotonic string
	// unit is SQL.
	unit string
	// label is the label whose values are given in the rows that a point is made into, empty for a point of one row.
	label string
	// labels and values are lists, SQL, of a label's values and of the points' values for each.
	labels, values string
	// buckets are those lists of a histogram, one by one.
	buckets []bucket
}

func literals(names []string) string { return sqlgen.Strs(names) }

// finite leaves a point out that the collector does: one that has no number where it should.
func finite(columns ...string) string {
	each := make([]string, len(columns))
	for i, column := range columns {
		each[i] = fmt.Sprintf("isnan(coalesce(%s, 0.0))", column)
	}
	return "not (" + strings.Join(each, " or ") + ")"
}

// number is a gauge's or a sum's value. A point without one is stored as 0.
const number = "coalesce(value_double, cast(value_int as double), 0.0)"

// simple is a gauge or a sum, by the name it has.
func simple(name string, types ...string) Part {
	if len(types) == 0 {
		types = []string{gauge, sum}
	}
	kind := metrictypes.SumType
	if len(types) == 1 && types[0] == gauge {
		kind = metrictypes.GaugeType
	}
	return Part{
		Name:        name,
		where:       []string{"metric_name = " + sqlgen.Str(name), fmt.Sprintf("metric_type in (%s)", literals(types)), finite("value_double")},
		value:       number,
		Type:        kind,
		temporality: "case when metric_type = 'gauge' then 0 else aggregation_temporality end",
		monotonic:   "metric_type = 'sum' and is_monotonic",
		unit:        "metric_unit",
	}
}

// sketchOf is an exponential histogram as the one metric that SigNoz asks quantiles of: it has no value of its own.
func sketchOf(name string) Part {
	return Part{
		Name:        name,
		where:       []string{"metric_name = " + sqlgen.Str(name), "metric_type = " + sqlgen.Str(exponential), fmt.Sprintf("aggregation_temporality = %d", delta), finite("sum", "min", "max")},
		value:       "cast(count as double)",
		Type:        metrictypes.ExpHistogramType,
		temporality: strconv.Itoa(delta),
		monotonic:   "true",
		unit:        "metric_unit",
	}
}

var suffixes = []string{".count", ".sum", ".min", ".max", ".bucket", ".quantile"}

// whole is the name of the histogram or the summary that a name is a part of, by the name's end alone.
func whole(name string) (of, suffix string, ok bool) {
	for _, suffix := range suffixes {
		if of, ok := strings.CutSuffix(name, suffix); ok && of != "" {
			return of, suffix, true
		}
	}
	return "", "", false
}

// made is the part of a histogram or summary with the suffix, false where its kind has none such. bounds are those of
// the histogram's buckets.
func made(of, suffix, kind string, bounds []float64) (Part, bool) {
	p := Part{
		Name:        of + suffix,
		where:       []string{"metric_name = " + sqlgen.Str(of), "metric_type = " + sqlgen.Str(kind)},
		Type:        metrictypes.SumType,
		temporality: "aggregation_temporality",
		monotonic:   "true",
		unit:        "metric_unit",
	}
	switch kind {
	case histogram:
		p.where = append(p.where, finite("sum", "min", "max"))
	case exponential:
		p.where = append(p.where, fmt.Sprintf("aggregation_temporality = %d", delta), finite("sum", "min", "max"))
	case summary:
		// The collector takes a summary's count and sum for ones that grow.
		p.temporality = strconv.Itoa(cumulative)
		p.where = append(p.where, finite("sum"), "not coalesce(array_has(quantile_values, cast('NaN' as double)), false)")
	}
	likeGauge := func() {
		p.Type, p.temporality, p.monotonic = metrictypes.GaugeType, strconv.Itoa(unspecified), "false"
	}
	switch suffix {
	case ".count":
		p.value, p.unit = "cast(count as double)", "'1'"
		return p, true
	case ".sum":
		p.value = "sum"
		if kind == summary {
			p.value = "coalesce(sum, 0.0)"
		} else {
			p.where = append(p.where, "sum is not null")
		}
		return p, true
	case ".min", ".max":
		p.value = suffix[1:]
		p.where = append(p.where, p.value+" is not null")
		likeGauge()
		return p, kind != summary
	case ".bucket":
		if kind != histogram {
			return p, false
		}
		p.Type, p.label = metrictypes.HistogramType, boundLabel
		// Each bucket counts all that is under its bound, and the last counts the point's whole count. The lists of a
		// histogram are taken apart by the bounds it has, which were asked for.
		names, counts := make([]string, 0, len(bounds)+1), make([]string, 0, len(bounds)+1)
		under := ""
		for i, bound := range bounds {
			names = append(names, BoundName(bound))
			if i > 0 {
				under += " + "
			}
			under += fmt.Sprintf("bucket_counts[%d]", i+1)
			counts = append(counts, fmt.Sprintf("cast(%s as double)", under))
		}
		names, counts = append(names, "+Inf"), append(counts, "cast(count as double)")
		for i := range names {
			p.buckets = append(p.buckets, bucket{names[i], counts[i]})
		}
		p.labels, p.values = "make_array("+sqlgen.Strs(names)+")", "make_array("+strings.Join(counts, ", ")+")"
		return p, true
	case ".quantile":
		if kind != summary {
			return p, false
		}
		p.Type, p.label = metrictypes.SummaryType, quantileLabel
		p.temporality, p.monotonic = strconv.Itoa(unspecified), "false"
		p.labels, p.values = "string_to_array(array_to_string(quantiles, ','), ',')", "quantile_values"
		return p, true
	}
	return p, false
}

// mostBounds is how many buckets a histogram may have. Its question grows with their square.
const mostBounds = 200

// Parts finds what the names are in the table in a range of time: SigNoz's name for a part of a histogram may be a
// metric's own name as well.
func Parts(ctx context.Context, asks store.Store, names []string, start, end uint64) ([]Part, error) {
	var also []string
	for _, name := range names {
		if of, _, ok := whole(name); ok {
			also = append(also, of)
		}
	}
	if len(also) == 0 {
		parts := make([]Part, len(names))
		for i, name := range names {
			parts[i] = simple(name)
		}
		return parts, nil
	}

	bounds := fmt.Sprintf("case when metric_type = %s then array_to_string(explicit_bounds, ',') else '' end", sqlgen.Str(histogram))
	conds := append(sqlgen.Between(start, end), fmt.Sprintf("metric_name in (%s)", literals(append(append([]string{}, names...), also...))))
	asked, err := asks.Ask(ctx, fmt.Sprintf("select metric_name, metric_type, %s as bounds from %s where %s group by 1, 2, 3", bounds, asks.Table("metrics"), strings.Join(conds, " and ")))
	if err != nil {
		return nil, err
	}
	defer asked.Close()
	// Histograms of one name and different bounds are parts of their own.
	type kind struct{ name, kind string }
	found := map[kind][]string{}
	for asked.Next() {
		var k kind
		var bounds string
		if err := asked.Scan(&k.name, &k.kind, &bounds); err != nil {
			return nil, err
		}
		found[k] = append(found[k], bounds)
	}
	if err := asked.Err(); err != nil {
		return nil, err
	}

	var parts []Part
	for _, name := range names {
		_, isGauge := found[kind{name, gauge}]
		_, isSum := found[kind{name, sum}]
		if isGauge || isSum {
			parts = append(parts, simple(name))
		}
		of, suffix, ok := whole(name)
		if !ok {
			continue
		}
		for _, k := range []string{histogram, exponential, summary} {
			each, ok := found[kind{of, k}]
			if !ok {
				continue
			}
			if suffix != ".bucket" {
				if p, ok := made(of, suffix, k, nil); ok {
					parts = append(parts, p)
				}
				continue
			}
			if k != histogram {
				continue
			}
			sort.Strings(each)
			for _, text := range each {
				bounds, err := parseBounds(text)
				if err != nil {
					return nil, err
				}
				if len(bounds) > mostBounds {
					return nil, sqlgen.Unsupportedf("the histogram %q with %d buckets, of which it takes %d", of, len(bounds)+1, mostBounds)
				}
				p, _ := made(of, suffix, k, bounds)
				if len(each) > 1 {
					p.where = append(p.where, fmt.Sprintf("array_to_string(explicit_bounds, ',') = %s", sqlgen.Str(text)))
				}
				parts = append(parts, p)
			}
		}
	}
	if len(parts) == 0 {
		// Nothing of the name in the range: a question that finds nothing.
		parts = append(parts, simple(names[0]))
	}
	return parts, nil
}

func parseBounds(text string) ([]float64, error) {
	if text == "" {
		return nil, nil
	}
	var bounds []float64
	for _, each := range strings.Split(text, ",") {
		bound, err := strconv.ParseFloat(each, 64)
		if err != nil {
			return nil, err
		}
		bounds = append(bounds, bound)
	}
	return bounds, nil
}

// identity are the columns that make a series of a point: SigNoz's collector gives a series a number by the same.
var identity = func() []string {
	var columns []string
	for _, set := range []sqlgen.Attributes{resource, scope, own} {
		columns = append(columns, set.Maps()...)
	}
	return append(columns, "scope_name", "scope_version", "scope_schema_url")
}()

// seriesText is identity as one text, by which rows are put together in half the time that the columns take. Its parts
// are kept apart by the control characters that ASCII has for that.
var seriesText = func() string {
	var each []string
	for i, column := range identity {
		if i < len(identity)-3 { // a map
			column = fmt.Sprintf("array_to_string(map_keys(%[1]s), chr(31), chr(28)) || chr(29) || array_to_string(map_values(%[1]s), chr(31), chr(28))", column)
		}
		each = append(each, fmt.Sprintf("coalesce(%s, '')", column))
	}
	return strings.Join(each, " || chr(30) || ")
}()

// BoundName is a bucket's bound as SigNoz's collector writes it.
func BoundName(bound float64) string { return strconv.FormatFloat(bound, 'f', -1, 64) }

// Rows is the source of the part's rows for a question, and what a row of it must meet.
func (p Part) Rows(asks store.Store, conds ...string) (from string, where []string) {
	from, where = asks.Table("metrics"), append(append([]string{}, p.where...), conds...)
	if p.label == "" {
		return from, where
	}
	return fmt.Sprintf("(select *, unnest(%s) as label, unnest(%s) as number from %s where %s)", p.labels, p.values, from, strings.Join(where, " and ")), []string{"number is not null"}
}

// Value is the point's value in the part's rows.
func (p Part) Value() string {
	if p.label != "" {
		return "number"
	}
	return p.value
}

// FirstSeen gives, in milliseconds, when each value of a label was first seen.
func FirstSeen(ctx context.Context, asks store.Store, part Part, label string, values []string) (map[string]int64, error) {
	from, where := part.Rows(asks)
	read := Source{Part: part}.Label(label).SQL
	asked, err := asks.Ask(ctx, fmt.Sprintf("select %s as v, min(timestamp_ns) as first from %s where %s and %s in (%s) group by 1", read, from, strings.Join(where, " and "), read, sqlgen.Strs(values)))
	if err != nil {
		return nil, err
	}
	defer asked.Close()
	seen := map[string]int64{}
	for asked.Next() {
		var value string
		var ns int64
		if err := asked.Scan(&value, &ns); err != nil {
			return nil, err
		}
		seen[value] = ns / 1e6
	}
	return seen, asked.Err()
}

// Temporality is SQL for the temporality of the part's points.
func (p Part) Temporality() string { return p.temporality }
