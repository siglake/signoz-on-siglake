package metrics

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	"github.com/SigNoz/signoz/pkg/siglake/store"
)

// Series is one series of a metric with its points in the order of their times.
type Series struct {
	// Labels are all that SigNoz's collector would give it, those without a value as well.
	Labels map[string]string
	// At are nanoseconds.
	At     []int64
	Values []float64
	Flags  []int64
}

func (s *Series) Len() int           { return len(s.At) }
func (s *Series) Less(i, j int) bool { return s.At[i] < s.At[j] }
func (s *Series) Swap(i, j int) {
	s.At[i], s.At[j] = s.At[j], s.At[i]
	s.Values[i], s.Values[j] = s.Values[j], s.Values[i]
	s.Flags[i], s.Flags[j] = s.Flags[j], s.Flags[i]
}

// SeriesQuestion is the question for a part's series between two times: a row a series, with its points as lists.
type SeriesQuestion struct {
	Part Part
	// Start and End are nanoseconds, the end left out.
	Start, End uint64
	// Conds are what a point must meet besides.
	Conds []string
	// LastOf, where it is not empty, parts a series' points, and of each part only the last is given.
	LastOf string
	// Limit is how many series are given, any of them; 0 for all.
	Limit int
}

func (q SeriesQuestion) SQL(asks store.Store) (string, []sqlgen.Out) {
	table, where := q.Part.Rows(asks, sqlgen.Between(q.Start, q.End)...)
	where = append(where, q.Conds...)
	label := "''"
	if q.Part.label != "" {
		label = "label"
	}
	columns, names := make([]string, 0, len(identity)+2), make([]string, 0, len(identity)+2)
	for i, column := range append(append([]string{}, identity...), label, "cast("+q.Part.temporality+" as int)") {
		names = append(names, fmt.Sprintf("s%d", i))
		columns = append(columns, fmt.Sprintf("%s as s%d", column, i))
	}
	series, last := strings.Join(names, ", "), ""
	if q.LastOf != "" {
		last = q.LastOf + " as b, "
	}
	sql := fmt.Sprintf("select %s, timestamp_ns as at, %s%s as v, flags as f from %s where %s", strings.Join(columns, ", "), last, q.Part.Value(), table, strings.Join(where, " and "))
	if q.LastOf != "" {
		sql = fmt.Sprintf("select %[1]s, max(at) as at, last_value(v order by at) as v, last_value(f order by at) as f from (%[2]s) group by %[1]s, b", series, sql)
	}
	// The three lists of a series are of one order, and which it is is no matter: put in order by Siglake they take
	// it twice as long.
	sql = fmt.Sprintf("select %[1]s, array_agg(at) as at, array_agg(v) as v, array_agg(cast(f as bigint)) as f from (%[2]s) group by %[1]s", series, sql)
	if q.Limit > 0 {
		sql += fmt.Sprintf(" limit %d", q.Limit)
	}
	return sql, []sqlgen.Out{
		{Name: "resource", As: sqlgen.AsTexts, From: 4}, {Name: "scope", As: sqlgen.AsTexts, From: 4}, {Name: "own", As: sqlgen.AsTexts, From: 4},
		{Name: "scope_name"}, {Name: "scope_version"}, {Name: "scope_schema_url"}, {Name: "label"}, {Name: "temporality"},
		{Name: "at"}, {Name: "v"}, {Name: "f"},
	}
}

var temporalityNames = map[int64]string{unspecified: "Unspecified", delta: "Delta", cumulative: "Cumulative"}

// Read asks the question and gives each series.
func (q SeriesQuestion) Read(ctx context.Context, asks store.Store, each func(Series)) error {
	sql, shape := q.SQL(asks)
	asked, err := asks.ClickhouseDB().Query(ctx, sqlgen.Seal(sql, shape))
	if err != nil {
		return err
	}
	defer asked.Close()
	for asked.Next() {
		var ofResource, ofScope, ofPoint map[string]string
		var scopeName, scopeVersion, scopeURL, label string
		var temporality int64
		one := Series{Labels: map[string]string{}}
		if err := asked.Scan(&ofResource, &ofScope, &ofPoint, &scopeName, &scopeVersion, &scopeURL, &label, &temporality, &one.At, &one.Values, &one.Flags); err != nil {
			return err
		}
		if len(one.Values) != len(one.At) || len(one.Flags) != len(one.At) {
			return errors.NewInternalf(errors.CodeInternal, "a series of %d times has %d values", len(one.At), len(one.Values))
		}
		sort.Sort(&one)
		add := func(labels map[string]string) {
			for name, value := range labels {
				one.Labels[name] = value
			}
		}
		add(ofPoint)
		if q.Part.label != "" {
			one.Labels[q.Part.label] = label
		}
		one.Labels["__temporality__"] = temporalityNames[temporality]
		add(ofScope)
		one.Labels["__scope.name__"], one.Labels["__scope.version__"], one.Labels["__scope.schema_url__"] = scopeName, scopeVersion, scopeURL
		add(ofResource)
		one.Labels["__name__"] = q.Part.Name
		each(one)
	}
	return asked.Err()
}
