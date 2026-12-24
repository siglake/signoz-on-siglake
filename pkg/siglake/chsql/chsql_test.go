package chsql

import (
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	chparser "github.com/AfterShip/clickhouse-sql-parser/parser"
	"github.com/SigNoz/signoz/pkg/clickhousesql"
	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/siglake/metrics"
	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type tables struct{}

func (tables) Table(name string) string { return "w." + name }

// now is 2023-11-14 22:13:20.
var now = time.Unix(1700000000, 0)

// short writes the long parts of the SQL, which are other packages' and tested there, as {what they are}: a label, a
// label that is a value, and the points of an ending of names.
var short = func() *strings.Replacer {
	var pairs [][2]string
	add := func(long, short string) { pairs = append(pairs, [2]string{long, short}) }
	points := map[string]string{}
	for _, e := range metrics.Endings() {
		kind := strings.NewReplacer("metric_type in ('", "", "metric_type = '", "", "', '", "|", "')", "", "'", "").Replace(e.Conds()[0])
		if conds := joined(e.Conds(), true); points[conds] == "" { // the parts of a histogram are of the same points
			points[conds] = "{" + kind + e.Suffix + "}"
			add(conds, points[conds])
		}
	}
	for _, name := range []string{"a", "b.c", "it's", "le"} {
		column, _ := metrics.Endings()[0].Label(name)
		add(column.SQL, "{"+name+"}")
		for _, value := range []string{"x", "it's", "x' or 1=1 --"} {
			said, _ := column.Equals(value)
			add(said, "{"+name+" = "+value+"}")
		}
	}
	sort.SliceStable(pairs, func(i, j int) bool { return len(pairs[i][0]) > len(pairs[j][0]) })
	var flat []string
	for _, p := range pairs {
		flat = append(flat, p[0], p[1])
	}
	return strings.NewReplacer(flat...)
}()

// asked leaves the bound on the rows out, which TestMenusHaveABound looks at.
func asked(t *testing.T, statement string) (string, []sqlgen.Out) {
	t.Helper()
	sealed, err := translate(tables{}, statement, time.Time{}, now)
	require.NoError(t, err)
	sql, shape, ok := sqlgen.Open(sealed)
	require.True(t, ok)
	if rest, bound := strings.CutSuffix(sql, " limit 10001"); bound {
		sql, shape[0].Most = rest, 0
	}
	return short.Replace(sql), shape
}

const (
	hourly = "signoz_metrics.distributed_time_series_v4"
	daily  = "signoz_metrics.time_series_v4_1day"
	// named is the points of a metric whose name has none of SigNoz's ends.
	named = "({gauge|sum} or {exponential_histogram})"
	every = "({gauge|sum} or {exponential_histogram} or {histogram.count} or {summary.count})"
)

func TestSeries(t *testing.T) {
	const label = "JSONExtractString(labels, 'a')"
	for statement, want := range map[string]string{
		// The forms of public dashboards.
		"SELECT DISTINCT " + label + " FROM " + hourly + " WHERE metric_name = 'm'":                                                                             "select distinct {a} as v0 from w.metrics where (metric_name = 'm' and " + named + ") order by v0",
		"SELECT DISTINCT(" + label + ") AS x FROM " + hourly + " WHERE metric_name = 'm' GROUP BY x;":                                                           "select distinct {a} as v0 from w.metrics where (metric_name = 'm' and " + named + ") order by v0",
		"SELECT " + label + " AS `b.c` FROM " + daily + " WHERE metric_name = 'm' GROUP BY `b.c`":                                                               "select distinct {a} as v0 from w.metrics where (metric_name = 'm' and " + named + ") order by v0",
		"SELECT DISTINCT " + label + " AS x FROM " + daily + " WHERE metric_name = 'm' AND x != '' ORDER BY x DESC":                                             "select distinct {a} as v0 from w.metrics where ((metric_name = 'm' and {a} <> '') and " + named + ") order by v0 desc",
		"SELECT DISTINCT " + label + " FROM " + daily + " WHERE metric_name LIKE 'm%'":                                                                          "select distinct {a} as v0 from w.metrics where (metric_name like 'm%' and " + every + ") order by v0",
		"select distinct " + label + " as table from " + daily + " where metric_name = 'm' and JSONExtractString(labels, 'b.c') in ['x', 'y'] and table != 'x'": "select distinct {a} as v0 from w.metrics where ((metric_name = 'm' and {b.c} in ('x', 'y') and {a} <> 'x') and " + named + ") order by v0",
		"SELECT DISTINCT " + label + " FROM " + daily + " WHERE metric_name = 'm' and __normalized=false":                                                       "select distinct {a} as v0 from w.metrics where (metric_name = 'm' and " + named + ") order by v0",
		"SELECT DISTINCT " + label + " FROM " + daily + " WHERE (metric_name = 'm') AND (temporality = 'Delta') LIMIT 10": "select distinct v0 from (select distinct {a} as v0 from w.metrics where ((metric_name = 'm' and case case when metric_type = 'gauge' then 0 else aggregation_temporality end when 1 then 'Delta' when 2 then 'Cumulative' else 'Unspecified' end = 'Delta') and {gauge|sum}) union all " +
			"select distinct {a} as v0 from w.metrics where ((metric_name = 'm' and case 1 when 1 then 'Delta' when 2 then 'Cumulative' else 'Unspecified' end = 'Delta') and {exponential_histogram})) order by v0 limit 10",
		// Two of a kind, and what is selected twice.
		"SELECT " + label + " AS x, JSONExtractString(labels, 'b.c') AS y, " + label + " AS z FROM " + daily + " WHERE metric_name = 'm' GROUP BY y, x ORDER BY y": "select distinct {a} as v0, {b.c} as v1, {a} as v2 from w.metrics where (metric_name = 'm' and " + named + ") order by v1, v0, v2",
		// A value is looked for in the form that an index answers, and its opposite in one that a series without the label meets.
		"SELECT DISTINCT " + label + " FROM " + daily + " WHERE metric_name = 'm' AND JSONExtractString(labels, 'b.c') = 'x'":                                                                      "select distinct {a} as v0 from w.metrics where ((metric_name = 'm' and {b.c = x}) and " + named + ") order by v0",
		"SELECT DISTINCT " + label + " FROM " + daily + " WHERE metric_name = 'm' AND NOT (JSONExtractString(labels, 'b.c') = 'x')":                                                                "select distinct {a} as v0 from w.metrics where ((metric_name = 'm' and {b.c} <> 'x') and " + named + ") order by v0",
		"SELECT DISTINCT " + label + " FROM " + daily + " WHERE metric_name = 'm' AND NOT (JSONExtractString(labels, 'b.c') = 'x' OR " + label + " LIKE 'x%' AND " + label + " NOT IN ('x', 'y'))": "select distinct {a} as v0 from w.metrics where ((metric_name = 'm' and ({b.c} <> 'x' and ({a} not like 'x%' or {a} in ('x', 'y')))) and " + named + ") order by v0",
		"SELECT DISTINCT " + label + " FROM " + daily + " WHERE metric_name = 'm' AND " + label + " NOT LIKE 'x%' AND " + label + " <> 'y'":                                                        "select distinct {a} as v0 from w.metrics where ((metric_name = 'm' and {a} not like 'x%' and {a} <> 'y') and " + named + ") order by v0",
		// The names that SigNoz has for the parts of histograms and summaries.
		"SELECT DISTINCT " + label + " FROM " + daily + " WHERE metric_name = 'm.count'": "select distinct v0 from (select distinct {a} as v0 from w.metrics where (metric_name = 'm.count' and " + named + ") union all " +
			"select distinct {a} as v0 from w.metrics where (metric_name = 'm' and ({histogram.count} or {exponential_histogram} or {summary.count}))) order by v0",
		"SELECT DISTINCT " + label + " FROM " + daily + " WHERE metric_name IN ('m', 'n')": "select distinct {a} as v0 from w.metrics where (metric_name in ('m', 'n') and " + named + ") order by v0",
		"SELECT DISTINCT metric_name FROM " + daily + " WHERE " + label + " = 'x' AND metric_name = 'm.bucket'": "select distinct v0 from (select distinct metric_name as v0 from w.metrics where (({a = x} and metric_name = 'm.bucket') and " + named + ") union all " +
			"select distinct (metric_name || '.bucket') as v0 from w.metrics where (({a = x} and metric_name = 'm') and {histogram.count})) order by v0",
		// A label that is not read of a histogram's buckets is no matter where the name is of no such metric.
		"SELECT DISTINCT " + label + " FROM " + daily + " WHERE metric_name = 'm' AND JSONExtractString(labels, 'le') = 'x'": "select distinct {a} as v0 from w.metrics where ((metric_name = 'm' and {le = x}) and " + named + ") order by v0",
		// Of what no metric can meet nothing is asked.
		"SELECT DISTINCT " + label + " FROM " + daily + " WHERE metric_name = 'm' AND metric_name IN []": "select distinct '' as v0 from w.metrics where false order by v0",
	} {
		t.Run(statement, func(t *testing.T) {
			sql, shape := asked(t, statement)
			assert.Equal(t, want, sql)
			assert.NotEmpty(t, shape)
		})
	}
}

func TestNamesOfColumns(t *testing.T) {
	_, shape := asked(t, "SELECT JSONExtractString(labels, 'a'), JSONExtractString(labels, 'b.c') AS `b.c`, metric_name FROM "+daily+" WHERE metric_name = 'm' GROUP BY JSONExtractString(labels, 'a'), `b.c`, metric_name")
	assert.Equal(t, []sqlgen.Out{{Name: "JSONExtractString(labels, 'a')"}, {Name: "b.c"}, {Name: "metric_name"}}, shape)
}

// ClickHouse has a name that is given mean what it is given to in all of the statement, whether a column has the name as well
// or not, and before the place where it is given.
func TestNamesThatAreGiven(t *testing.T) {
	const of = " FROM signoz_metrics.time_series_v4 WHERE metric_name = 'm'"
	for statement, says := range map[string]string{
		"SELECT DISTINCT type, metric_name AS type" + of:                                  "the name type, which a column has",
		"SELECT DISTINCT metric_name AS type, type AS metric_name" + of:                   "the name metric_name, which a column has",
		"SELECT DISTINCT type AS metric_name, metric_name AS x" + of:                      "the name metric_name, which a column has",
		"SELECT DISTINCT JSONExtractString(labels, 'a') AS y, metric_name AS labels" + of: "JSONExtractString of anything but the labels",
		"SELECT DISTINCT x AS y, y AS x" + of:                                             "the name x",
	} {
		_, err := translate(tables{}, statement, time.Time{}, now)
		assert.ErrorContains(t, err, says, statement)
	}
	before, _ := asked(t, "SELECT DISTINCT y, JSONExtractString(labels, 'a') AS y"+of)
	after, _ := asked(t, "SELECT DISTINCT JSONExtractString(labels, 'a') AS y, y"+of)
	assert.Equal(t, after, before)
	same, _ := asked(t, "SELECT DISTINCT type AS type, metric_name AS metric_name"+of)
	plain, _ := asked(t, "SELECT DISTINCT type, metric_name"+of)
	assert.Equal(t, plain, same)
}

// What follows a statement is not passed over.
func TestStatementsAreReadToTheirEnd(t *testing.T) {
	const statement = "SELECT DISTINCT metric_name FROM " + hourly + " WHERE metric_name LIKE 'a%'"
	for _, rest := range []string{" /* AND type = 'Sum'", " /*", " garbage", "; garbage", ";garbage;", "; 5", "; )", ")", " 'x'", " 5", "; 'x", "; /* x", "; SELECT", " -- x\n garbage", "\x00", " LIMIT 5 garbage", " LIMIT 5; `x", " ORDER BY metric_name /* DESC", " ORDER BY metric_name; DESC", " ORDER BY metric_name NULLS FIRST"} {
		_, err := translate(tables{}, statement+rest, time.Time{}, now)
		require.Error(t, err, "%q", rest)
		assert.True(t, errors.Asc(err, sqlgen.CodeUnsupported), "%q", rest)
		assert.NotContains(t, err.Error(), "\n", "%q", rest)
	}
	whole, _ := asked(t, statement)
	for _, rest := range []string{";", " ; ;", "; -- x", " /* x */", " -- x"} {
		sql, _ := asked(t, statement+rest)
		assert.Equal(t, whole, sql, "%q", rest)
	}
}

func TestMenusHaveABound(t *testing.T) {
	const statement = "SELECT DISTINCT metric_name, type FROM " + hourly + " WHERE metric_name = 'm'"
	for limit, want := range map[string]struct {
		limit string
		most  int
	}{"": {"10001", 10000}, " LIMIT 5": {"5", 0}, " LIMIT 0": {"0", 0}, " LIMIT 10000": {"10000", 0}, " LIMIT 10001": {"10001", 10000}, " LIMIT 1000000": {"10001", 10000}} {
		sealed, err := translate(tables{}, statement+limit, time.Time{}, now)
		require.NoError(t, err)
		sql, shape, _ := sqlgen.Open(sealed)
		assert.True(t, strings.HasSuffix(sql, " order by v0, v1 limit "+want.limit), sql)
		assert.Equal(t, []sqlgen.Out{{Name: "metric_name", Most: want.most}, {Name: "type"}}, shape)
	}
}

func TestStatementsHaveABound(t *testing.T) {
	const statement = "SELECT DISTINCT metric_name FROM " + hourly + " WHERE metric_name = 'm'"
	refused := func(statement, says string) {
		t.Helper()
		_, err := translate(tables{}, statement, time.Time{}, now)
		require.Error(t, err)
		assert.True(t, errors.Asc(err, sqlgen.CodeUnsupported))
		assert.ErrorContains(t, err, says)
		assert.Less(t, len(err.Error()), 500)
	}
	for _, word := range []string{" OR type = 'x'", " AND NOT type LIKE 'x'", " OR unix_milli BETWEEN 1 AND 2"} {
		asked(t, statement+strings.Repeat(word, 99))
		refused(statement+strings.Repeat(word, 100), "more than 100 conditions")
		refused(statement+strings.Repeat(word, 5000), "more than 100 conditions")
	}
	refused("SELECT DISTINCT metric_name"+strings.Repeat(", type", 100)+" FROM "+hourly, "more than 100 things selected")
	refused(statement+" ORDER BY metric_name"+strings.Repeat(", metric_name", 100), "more than 100 things in ORDER BY")
	refused("SELECT metric_name FROM "+hourly+" GROUP BY metric_name"+strings.Repeat(", metric_name", 100), "more than 100 things in GROUP BY")

	asked(t, statement+strings.Repeat(" ", sqlgen.Longest-len(statement)))
	refused(statement+strings.Repeat(" ", sqlgen.Longest-len(statement)+1), "ClickHouse SQL of 262145 bytes, which is more than 262144")
	refused(statement+" AND "+strings.Repeat("(", 10*sqlgen.Longest), "which is more than 262144")
	refused(statement+strings.Repeat(" OR interval", 101), "ClickHouse SQL with more than 100 times INTERVAL")
	// The deepest that a statement can be is still read.
	refused(statement+" AND "+strings.Repeat("(", sqlgen.Longest-len(statement)-5), "is not understood")
	of := " AND metric_name NOT LIKE 'x%_%_%_%_%_%_%_%'" // which is as many as the end of a name is long
	asked(t, statement+strings.Repeat(of, 20))
	asked(t, statement+strings.Repeat(of, 40)) // no name with an end is 'm', so that none of these is looked at
	refused(strings.Replace(statement, "metric_name = 'm'", "type = 'x'", 1)+strings.Repeat(of, 40), "patterns of metric names that come to more than 250 conditions")
	list := statement + " AND type IN ('x'" + strings.Repeat(", 'x'", (sqlgen.Longest-len(statement)-20)/5) + ")"
	asked(t, list)
	refused("SELECT DISTINCT metric_name FROM "+hourly+" WHERE JSONExtractString(labels, '"+strings.Repeat("a", 200_000)+"') = 'x'", "come to more than 4194304 bytes")
}

// A pattern is compared with the ends of names in as many steps as both are long, at most one times the other.
func TestPatternsTakeNoTime(t *testing.T) {
	begun := time.Now()
	for _, signs := range []string{strings.Repeat("%", 40), strings.Repeat("%", 4000), strings.Repeat("%_", 500), strings.Repeat("%c%o%u%n%t", 100), strings.Repeat("%t", 499) + "%x", strings.Repeat("_", 1000), strings.Repeat("%u", 20) + "%"} {
		for _, not := range []string{"", "NOT "} {
			asked(t, "SELECT DISTINCT metric_name FROM "+hourly+" WHERE metric_name "+not+"LIKE '"+signs+"'")
			// As many as there can be of them, whether that is answered or not.
			_, _ = translate(tables{}, "SELECT DISTINCT metric_name FROM "+hourly+" WHERE metric_name = 'm'"+strings.Repeat(" OR metric_name "+not+"LIKE '"+signs+"'", min(99, sqlgen.Longest/len(signs)-2)), time.Time{}, now)
		}
	}
	assert.Less(t, time.Since(begun), 5*time.Second)

	text := strings.Repeat("a", 5000)
	begun = time.Now()
	signs, _ := pattern(strings.Repeat("%a", 499) + "%b")
	assert.False(t, meets(text, signs))
	signs, _ = pattern(strings.Repeat("%a", 499) + "%")
	assert.True(t, meets(text, signs))
	assert.Less(t, time.Since(begun), time.Second)

	signs, _ = pattern(strings.Repeat("%", 4000) + "a%%" + `\%%`)
	assert.Equal(t, `%a%\%%`, written(signs))
}

func TestMetricNames(t *testing.T) {
	for written, want := range map[string][]string{
		"= 'm'":             {"metric_name = 'm'", "", ""},
		"= 'm.count'":       {"metric_name = 'm.count'", "metric_name = 'm'", ""},
		"!= 'm.count'":      {"metric_name <> 'm.count'", "metric_name <> 'm'", "all"},
		"in ('m', 'n.sum')": {"metric_name in ('m', 'n.sum')", "", "metric_name = 'n'"},
		"= '.count'":        {"metric_name = '.count'", "", ""},
		"like 'm%'":         {"metric_name like 'm%'", "metric_name like 'm%'", "metric_name like 'm%'"},
		"like '%m%'":        {"metric_name like '%m%'", "metric_name like '%m%'", "all"},
		"like 'm.c%'":       {"metric_name like 'm.c%'", "(metric_name like 'm' or metric_name like 'm.c%')", "metric_name like 'm.c%'"},
		"not like 'm.c%'":   {"metric_name not like 'm.c%'", "(metric_name not like 'm' and metric_name not like 'm.c%')", "metric_name not like 'm.c%'"},
		"like 'm_count'":    {"metric_name like 'm_count'", "metric_name like 'm'", ""},
		"like '%_nt'":       {"metric_name like '%_nt'", "all", ""},
		`like 'm\_%'`:       {`metric_name like 'm\_%'`, `metric_name like 'm\_%'`, `metric_name like 'm\_%'`},
		"like 'a%c%t'":      {"metric_name like 'a%c%t'", "(metric_name like 'a%' or metric_name like 'a%c%')", ""},
	} {
		t.Run(written, func(t *testing.T) {
			q, err := read("SELECT DISTINCT metric_name FROM "+daily+" WHERE metric_name "+written, now)
			require.NoError(t, err)
			for i, end := range []string{"", ".count", ".sum"} {
				said, err := q.where.write(func(c *cond, not bool) (string, error) { said, _ := c.name(end, not); return said, nil }, false)
				require.NoError(t, err)
				want := map[string]string{"": never, "all": always}[want[i]] + strings.TrimPrefix(want[i], "all")
				assert.Equal(t, want, said, end)
			}
		})
	}
}

// slowly is meets in the shortest words there are for it, which take twice as long with each %.
func slowly(text string, signs []sign) bool {
	switch {
	case len(signs) == 0:
		return text == ""
	case signs[0].any:
		return slowly(text, signs[1:]) || text != "" && slowly(text[1:], signs)
	}
	return text != "" && (signs[0].one || signs[0].is == rune(text[0])) && slowly(text[1:], signs[1:])
}

// Whatever a pattern is, a name with an end meets it just where the stored name meets one of those that are made of it.
func TestPatternsOfNamesWithAnEnd(t *testing.T) {
	parts := []string{"%", "_", "a", "c", ".", "t", "count"}
	names := []string{"", "a", "t", "a.c", "c", ".", "a.count", "aa", "count", "a.c.t"}
	var each func(text string, left int)
	compared := 0
	each = func(text string, left int) {
		signs, ok := pattern(text)
		require.True(t, ok)
		for _, end := range []string{"", ".count"} {
			patterns := before(signs, end)
			for _, name := range names {
				met := slices.ContainsFunc(patterns, func(p string) bool { s, _ := pattern(p); return meets(name, s) })
				require.Equal(t, slowly(name+end, signs), met, "%s with %s like %s: %q", name, end, text, patterns)
				require.Equal(t, slowly(name+end, signs), meets(name+end, signs), "%s%s like %s", name, end, text)
				compared++
			}
		}
		if left > 0 {
			for _, part := range parts {
				each(text+part, left-1)
			}
		}
	}
	each("", 4)
	assert.Greater(t, compared, 50000)
}

// A row of SigNoz's table is of the beginning of its hour or day, and is there when a point is in it.
func TestTimesOfSeries(t *testing.T) {
	const hour, day = int64(3600), int64(86400)
	at := func(sign string, seconds int64) string { return fmt.Sprintf("timestamp_ns %s %d", sign, seconds*1e9) }
	begun, today := now.Unix()/hour*hour, now.Unix()/day*day
	for _, c := range []struct{ table, written, want string }{
		{hourly, ">= " + fmt.Sprint(begun*1000), at(">=", begun)},
		{hourly, ">= " + fmt.Sprint(begun*1000+1), at(">=", begun+hour)},
		{hourly, "> " + fmt.Sprint(begun*1000), at(">=", begun+hour)},
		{hourly, "< " + fmt.Sprint(begun*1000), at("<", begun)},
		{hourly, "< " + fmt.Sprint(begun*1000+1), at("<", begun+hour)},
		{hourly, "<= " + fmt.Sprint(begun*1000), at("<", begun+hour)},
		{daily, "<= " + fmt.Sprint(now.UnixMilli()), at("<", today+day)},
		{"signoz_metrics.time_series_v4_6hrs", "> " + fmt.Sprint(today*1000), at(">=", today+6*hour)},
		{"signoz_metrics.distributed_time_series_v4_1week", "> 0", at(">=", 7*day)},
		{hourly, ">= -1", at(">=", 0)},
		{hourly, "< 9223372036854775807", "timestamp_ns < 9223372036854000000"},
		{daily, ">= (toUnixTimestamp(now() - toIntervalDay(1)) * 1000)", at(">=", today)},
		{daily, ">= intDiv(1700000000123, 3600000) * 3600000", at(">=", today+day)},
		{hourly, "BETWEEN 7200000 AND 7200001", at(">=", 2*hour) + " and " + at("<", 3*hour)},
		{hourly, "NOT BETWEEN 7200000 AND 7200001", "(" + at("<", 2*hour) + " or " + at(">=", 3*hour) + ")"},
		// ClickHouse compares the seconds of a moment with the milliseconds.
		{daily, ">= now() - INTERVAL 1 DAY", at(">=", 20*day)},
		{hourly, ">= toUnixTimestamp(toDateTime(7200)) + 3600 - 3600 * 1", at(">=", hour)},
		// The numbers of variables as SigNoz writes them.
		{hourly, ">= 7200000.000000", at(">=", 2*hour)},
		{hourly, ">= intDiv(7200123.000000, 3600000) * 3600000", at(">=", 2*hour)},
	} {
		sql, _ := asked(t, "SELECT DISTINCT metric_name FROM "+c.table+" WHERE metric_name = 'm' AND unix_milli "+c.written)
		assert.Equal(t, "select distinct metric_name as v0 from w.metrics where ((metric_name = 'm' and "+c.want+") and "+named+") order by v0", sql, c.written)
	}
}

// Where the statement says nothing of time the question begins where it is told to; where it says anything it is left as
// it is.
func TestBeginning(t *testing.T) {
	const asks = "SELECT DISTINCT metric_name FROM " + hourly + " WHERE metric_name = 'm'"
	since := time.Unix(1600000000, 0)
	for _, c := range []struct {
		statement, want string
		since           time.Time
	}{
		{asks, "timestamp_ns >= 1600000000000000000 and ", since},
		{asks, "", time.Time{}},
		{asks + " AND unix_milli >= 7200000", "timestamp_ns >= 7200000000000) and ", since},
		{asks + " AND unix_milli < 7200000", "timestamp_ns < 7200000000000) and ", since},
		{asks + " AND NOT (metric_name = 'n' OR unix_milli < 7200000)", "(metric_name <> 'n' and timestamp_ns >= 7200000000000)) and ", since},
	} {
		sealed, err := translate(tables{}, c.statement, c.since, now)
		require.NoError(t, err)
		sql, _, _ := sqlgen.Open(sealed)
		own := strings.Repeat("(", strings.Count(c.want, ")")-strings.Count(c.want, "("))
		assert.Equal(t, "select distinct metric_name as v0 from w.metrics where ("+own+"metric_name = 'm' and "+c.want+named+") order by v0 limit 10001", short.Replace(sql), c.statement)
	}
	sealed, err := translate(tables{}, "SELECT DISTINCT metric_name FROM "+hourly, since, now)
	require.NoError(t, err)
	assert.Contains(t, sqlgen.Shown(sealed), "where (timestamp_ns >= 1600000000000000000 and ")
}

func TestExceptions(t *testing.T) {
	// What the form for an alert on exceptions begins with, its variables filled in.
	const form = `SELECT 
	count() as value,
	toStartOfInterval(timestamp, toIntervalMinute(1)) AS interval,
	serviceName
FROM signoz_traces.distributed_signoz_error_index_v2
WHERE exceptionType !='OSError'
AND timestamp BETWEEN toDateTime(1700000000) AND toDateTime(1700000300)
GROUP BY serviceName, interval;

-- available variables:
-- 	{{.start_datetime}}
-- 	{{.end_datetime}}
`
	sql, shape := asked(t, form)
	before, rest, _ := strings.Cut(sql, "(select service, trace")
	_, after, _ := strings.Cut(rest, "e['time_ns'] >= 1700000000000000000 and e['time_ns'] <= 1700000300000000000)")
	assert.Equal(t, "select count(*) as v0, at / 60000000000 * 60000000000 as v1, service as v2 from ", before)
	assert.Equal(t, " where (kind <> 'OSError' and at >= 1700000000000000000 and at < 1700000300000000001) group by at / 60000000000 * 60000000000, service order by v1, v0, v2", after)
	assert.Equal(t, []sqlgen.Out{{Name: "value"}, {Name: "interval", As: sqlgen.AsTime}, {Name: "serviceName"}}, shape)

	sql, shape = asked(t, "SELECT COUNT(), toStartOfInterval(timestamp, INTERVAL 5 MINUTE) FROM signoz_traces.signoz_error_index_v2 WHERE timestamp > toDateTime(1) AND timestamp < toDateTime(5) GROUP BY toStartOfInterval(timestamp, toIntervalMinute(5))")
	assert.True(t, strings.HasPrefix(sql, "select count(*) as v0, at / 300000000000 * 300000000000 as v1 from "), sql)
	assert.Equal(t, []sqlgen.Out{{Name: "COUNT()"}, {Name: "toStartOfInterval(timestamp, toIntervalMinute(5))", As: sqlgen.AsTime}}, shape)

	for conds, want := range map[string]string{
		"timestamp > toDateTime(1) AND timestamp < toDateTime(5) AND (timestamp >= toDateTime(2) OR timestamp >= toDateTime(3))": "[2000000000, 4999999999]",
		"NOT (timestamp < toDateTime(1) OR timestamp >= toDateTime(5))":                                                          "[1000000000, 4999999999]",
		"(timestamp > toDateTime(1) AND timestamp <= toDateTime(2) OR timestamp >= toDateTime(7) AND timestamp < toDateTime(9))": "[1000000001, 8999999999]",
		"timestamp >= now() - INTERVAL 5 MINUTE AND timestamp <= now() AND serviceName IN ('x') AND exceptionMessage LIKE '%x%'": "[1699999700000000000, 1700000000000000000]",
		"timestamp >= toDateTime(5) AND timestamp < toDateTime(2) AND exceptionStacktrace NOT LIKE 'x'":                          "[5000000000, 4999999999]",
		"timestamp >= toDateTime(1) AND timestamp < toDateTime(2) AND (exceptionType = 'x' OR timestamp > toDateTime(1))":        "[1000000000, 1999999999]",
	} {
		sql, _ := asked(t, "SELECT count() FROM signoz_traces.signoz_error_index_v2 WHERE "+conds)
		_, rest, _ := strings.Cut(sql, "e['time_ns'] >= ")
		from, rest, _ := strings.Cut(rest, " and e['time_ns'] <= ")
		to, _, _ := strings.Cut(rest, ")")
		assert.Equal(t, want, "["+from+", "+to+"]", conds)
	}
}

func TestRefused(t *testing.T) {
	const in = "SELECT DISTINCT JSONExtractString(labels, 'a') AS x FROM signoz_metrics.time_series_v4 WHERE metric_name = 'm'"
	const of, thrown = " FROM signoz_metrics.time_series_v4 WHERE metric_name = 'm'", " FROM signoz_traces.signoz_error_index_v2 WHERE timestamp BETWEEN toDateTime(1) AND toDateTime(2)"
	for _, c := range []struct{ statement, says string }{
		// Of the whole statement.
		{"SELECT", "that is not understood"},
		{in + "; " + in, "of 2 statements"},
		{"DROP TABLE signoz_metrics.time_series_v4", "a statement other than SELECT"},
		{"(" + in + ")", "a SELECT in parentheses"},
		{"WITH 1 AS y " + in, "WITH"},
		{"SELECT TOP 5 metric_name" + of, "TOP"},
		{"SELECT DISTINCT ON (metric_name) metric_name" + of, "DISTINCT ON"},
		{"SELECT DISTINCT metric_name FROM signoz_metrics.time_series_v4 PREWHERE metric_name = 'm'", "PREWHERE"},
		{"SELECT metric_name" + of + " GROUP BY metric_name WITH TOTALS", "TOTALS"},
		{"SELECT metric_name" + of + " GROUP BY metric_name HAVING metric_name != 'x'", "HAVING"},
		{in + " LIMIT 1 BY x", "LIMIT BY"},
		{in + " SETTINGS max_threads = 1", "SETTINGS"},
		{in + " FORMAT JSON", "FORMAT"},
		{in + " UNION ALL " + in, "UNION"},
		{in + " UNION DISTINCT " + in, "UNION"},
		{in + " EXCEPT " + in, "EXCEPT"},
		{in + " INTERSECT " + in, "INTERSECT"},
		{"SELECT 1", "a SELECT without FROM"},
		{"SELECT DISTINCT metric_name" + of + " WINDOW w AS (ORDER BY metric_name)", "WINDOW"},
		// Of the table.
		{"SELECT DISTINCT metric_name FROM signoz_metrics.time_series_v4 AS t", "a name given to a table"},
		{"SELECT DISTINCT metric_name FROM signoz_metrics.time_series_v4 FINAL", "FINAL"},
		{"SELECT DISTINCT metric_name FROM signoz_metrics.time_series_v4 SAMPLE 0.1", "SAMPLE"},
		{"SELECT DISTINCT metric_name FROM signoz_metrics.time_series_v4 JOIN signoz_metrics.time_series_v4_1day USING metric_name", "a join of tables"},
		{"SELECT DISTINCT metric_name FROM (SELECT metric_name" + of + ")", "a subquery in FROM"},
		{"SELECT DISTINCT metric_name FROM url('http://x')", "a table function in FROM"},
		{"SELECT DISTINCT metric_name FROM signoz_metrics.samples_v4", "the table signoz_metrics.samples_v4"},
		{"SELECT DISTINCT metric_name FROM time_series_v4", "the table time_series_v4"},
		{"SELECT DISTINCT metric_name FROM system.tables", "the table system.tables"},
		{"SELECT DISTINCT metric_name FROM `signoz_metrics.time_series_v4`", "the table signoz_metrics.time_series_v4 without its database"},
		// Of what is selected.
		{"SELECT DISTINCT fingerprint, labels" + of, "the column fingerprint"},
		{"SELECT DISTINCT labels" + of, "the column labels"},
		{"SELECT DISTINCT unix_milli" + of, "unix_milli other than in a condition"},
		{"SELECT DISTINCT *" + of, "the name *"},
		{"SELECT DISTINCT * EXCEPT(metric_name)" + of, "EXCEPT, APPLY or REPLACE of columns"},
		{"SELECT DISTINCT y" + of, "the name y"},
		{"SELECT DISTINCT t.metric_name" + of, "the name t.metric_name"},
		{"SELECT DISTINCT upper(metric_name)" + of, "the function upper"},
		{"SELECT DISTINCT attrs['a']" + of, "a part of a map"},
		{"SELECT DISTINCT 'a'" + of, "a text"},
		{"SELECT DISTINCT count()" + of, "the function count"},
		{"SELECT DISTINCT JSONExtractString(labels, 'a', 'b')" + of, "JSONExtractString of anything but"},
		{"SELECT DISTINCT JSONExtractString(labels, 1)" + of, "JSONExtractString of anything but"},
		{"SELECT DISTINCT JSONExtractString(labels, '')" + of, "JSONExtractString of anything but"},
		{"SELECT DISTINCT JSONExtractString(description, 'a')" + of, "JSONExtractString of anything but"},
		{"SELECT DISTINCT JSONExtractString(DISTINCT labels, 'a')" + of, "JSONExtractString of anything but"},
		{"SELECT DISTINCT metric_name AS labels, JSONExtractString(labels, 'a')" + of, "JSONExtractString of anything but"},
		{"SELECT DISTINCT jsonextractstring(labels, 'a')" + of, "the function jsonextractstring"},
		{"SELECT DISTINCT metric_name AS x, temporality AS x" + of, "the name x twice"},
		{"SELECT DISTINCT JSONExtractString(labels, 'type') AS type" + of + " AND type != ''", "the name type, which a column has"},
		{"SELECT DISTINCT JSONExtractString(labels, 'type') AS type" + of + " ORDER BY type", "the name type, which a column has"},
		{"SELECT JSONExtractString(labels, 'a')" + of, "a list of series without DISTINCT or GROUP BY"},
		// Of what it is grouped and ordered by.
		{"SELECT metric_name, temporality" + of + " GROUP BY metric_name", "something selected that is not in GROUP BY"},
		{"SELECT metric_name" + of + " GROUP BY metric_name, temporality", "GROUP BY of something that is not selected"},
		{"SELECT metric_name" + of + " GROUP BY ALL", "GROUP BY ALL"},
		{"SELECT metric_name" + of + " GROUP BY ROLLUP(metric_name)", "GROUP BY ROLLUP"},
		{"SELECT metric_name" + of + " GROUP BY metric_name WITH CUBE", "CUBE"},
		{in + " ORDER BY temporality", "ORDER BY of something that is not selected"},
		{in + " ORDER BY x WITH FILL", "WITH FILL"},
		{in + " ORDER BY x WITH FILL INTERPOLATE (x AS x)", "INTERPOLATE"},
		{in + " ORDER BY x AS y", "a name given in ORDER BY"},
		{in + " LIMIT 5, 10", "OFFSET"},
		{in + " LIMIT 5 OFFSET 10", "OFFSET"},
		{in + " LIMIT -1", "the operator - as a constant"},
		{in + " LIMIT 5.0", "LIMIT of something else"},
		{in + " LIMIT '1'", "LIMIT of something else"},
		// Of the conditions.
		{in + " AND x ILIKE 'a'", "a text compared with ILIKE"},
		{in + " AND x > 'a'", "a text compared with >"},
		{in + " AND x GLOBAL IN ('a')", "GLOBAL IN"},
		{in + " AND x = ['a', 'b']", "a text compared with a list by ="},
		{in + " AND x = 5", "a text compared with a number by ="},
		{in + " AND x IN (1, 2)", "a number in a list"},
		{in + " AND x IN (SELECT 'a')", "a subquery"},
		{in + " AND x BETWEEN 'a' AND 'b'", "a text compared with BETWEEN"},
		{in + " AND x = metric_name", "the name metric_name as a constant"},
		{in + ` AND x LIKE 'a\\d'`, `a pattern with a \`},
		{in + ` AND x LIKE 'a\\'`, `a pattern with a \`},
		{in + ` AND x = '\xff'`, "a text that is not UTF-8"},
		{in + ` AND x = 'a\0'`, `a text with a \0`},
		{in + " AND x LIKE '" + strings.Repeat("%a", 501) + "'", "a pattern of more than 1000 signs"},
		{in + " AND x IS NOT NULL", "IS NULL as a condition"},
		{in + " AND match(x, 'a')", "the function match as a condition"},
		{in + " AND x", "the name x as a condition"},
		{in + " AND -(x = 'a')", "the operator - as a condition"},
		{in + " AND 1", "a number as a condition"},
		{in + " AND 'a' = x", "a text"},
		{in + " AND __normalized = true", "__normalized other than = false"},
		{in + " AND __normalized != false", "__normalized other than = false"},
		{in + " AND unix_milli = 5", "a time compared with ="},
		{in + " AND unix_milli >= 'a'", "unix_milli compared with a text"},
		{in + " AND unix_milli >= 1.5", "a number that is not a whole one"},
		{in + " AND unix_milli >= 99999999999999999999", "a number that is not a whole one"},
		{in + " AND unix_milli >= 9223372036854775807 * 2", "over 64 bits"},
		{in + " AND unix_milli >= 9223372036854775807 + 1", "over 64 bits"},
		{in + " AND unix_milli >= 9007199254740993.0", "a number that a float does not hold"},
		{in + " AND unix_milli >= 1798037994261.000000 * 1000000", "a number that a float does not hold"},
		{in + " AND unix_milli >= 9007199254740992.0 + 1", "a number that a float does not hold"},
		{in + " AND unix_milli >= now() - toIntervalDay(1.0)", "an interval that is not a number of seconds"},
		{in + " AND unix_milli >= now() - INTERVAL 1 MONTH", "an interval that is not a number of seconds"},
		{in + " AND unix_milli >= now() - toIntervalMonth(1)", "the function toIntervalMonth"},
		{in + " AND unix_milli >= now() - toIntervalMINUTE(1)", "the function toIntervalMINUTE"},
		{in + " AND unix_milli >= now() - toIntervalDay(1 + 1)", "an interval that is not a number of seconds"},
		{in + " AND unix_milli >= now() - toIntervalDay(1, 2)", "the function toIntervalDay"},
		{in + " AND unix_milli >= now() - 5", "the operator - of a moment and a number"},
		{in + " AND unix_milli >= now('UTC')", "the function now with these arguments"},
		{in + " AND unix_milli >= now(DISTINCT 1)", "the function now with these arguments"},
		{in + " AND unix_milli >= toDateTime('2024-01-01')", "the function toDateTime with these arguments"},
		{in + " AND unix_milli >= toDateTime(-1)", "a moment before 1970"},
		{in + " AND unix_milli >= toDateTime(0) - INTERVAL 1 DAY", "a moment before 1970"},
		{in + " AND unix_milli >= intDiv(5, 0)", "the function intDiv with these arguments"},
		{in + " AND unix_milli >= 5 / 2", "the operator /"},
		{in + " AND unix_milli >= today()", "the function today"},
		// Of the labels that a histogram's and a summary's series have by their place.
		{"SELECT DISTINCT JSONExtractString(labels, 'le') FROM signoz_metrics.time_series_v4 WHERE metric_name = 'm.bucket'", "the label le"},
		{"SELECT DISTINCT metric_name FROM signoz_metrics.time_series_v4 WHERE metric_name = 'm.quantile' AND JSONExtractString(labels, 'quantile') = '0.5'", "the label quantile"},
		// Of exceptions.
		{"SELECT count(), errorID" + thrown + " GROUP BY errorID", "the column errorID"},
		{"SELECT count(), serviceName" + thrown, "something selected that is not in GROUP BY"},
		{"SELECT DISTINCT serviceName" + thrown, "without one count()"},
		{"SELECT count(), count() AS n" + thrown, "without one count()"},
		{"SELECT DISTINCT count()" + thrown, "DISTINCT beside a count"},
		{"SELECT count() AS n" + thrown + " GROUP BY n", "GROUP BY of a count"},
		{"SELECT count(DISTINCT serviceName)" + thrown, "the function count"},
		{"SELECT count(serviceName)" + thrown, "the function count"},
		{"SELECT count() FROM signoz_traces.signoz_error_index_v2", "leave its beginning or its end open"},
		{"SELECT count() FROM signoz_traces.signoz_error_index_v2 WHERE timestamp > toDateTime(1)", "leave its beginning or its end open"},
		{"SELECT count() FROM signoz_traces.signoz_error_index_v2 WHERE timestamp > toDateTime(1) AND timestamp < toDateTime(2) OR serviceName = 'x'", "leave its beginning or its end open"},
		{"SELECT count()" + thrown + " AND timestamp > 5", "timestamp compared with a number"},
		{"SELECT count(), timestamp" + thrown + " GROUP BY timestamp", "timestamp other than in a condition"},
		{"SELECT count(), toStartOfInterval(timestamp, INTERVAL 7 MINUTE) AS i" + thrown + " GROUP BY i", "an interval that does not divide the day"},
		{"SELECT count(), toStartOfInterval(timestamp, INTERVAL 2 DAY) AS i" + thrown + " GROUP BY i", "an interval that does not divide the day"},
		{"SELECT count(), toStartOfInterval(timestamp, INTERVAL 0 MINUTE) AS i" + thrown + " GROUP BY i", "an interval that does not divide the day"},
		{"SELECT count(), toStartOfInterval(serviceName, INTERVAL 1 MINUTE) AS i" + thrown + " GROUP BY i", "toStartOfInterval of these arguments"},
		{"SELECT count(), toStartOfInterval(timestamp, INTERVAL 1 MINUTE, 'UTC') AS i" + thrown + " GROUP BY i", "the function toStartOfInterval"},
		{"SELECT count(), toStartOfHour(timestamp) AS i" + thrown + " GROUP BY i", "the function toStartOfHour"},
	} {
		t.Run(c.statement, func(t *testing.T) {
			sealed, err := translate(tables{}, c.statement, time.Time{}, now)
			require.Error(t, err, sealed)
			assert.True(t, errors.Asc(err, sqlgen.CodeUnsupported) && errors.Ast(err, errors.TypeUnsupported))
			says, _, _ := strings.Cut(err.Error(), " in ClickHouse SQL (") // where it is, with the text there, does not count
			assert.Contains(t, says, c.says)
		})
	}
}

// What the two databases answer differently and without an error is written out, or refused.
func TestWhereTheTwoDiffer(t *testing.T) {
	refused := func(statement, says string) {
		_, err := translate(tables{}, statement, time.Time{}, now)
		require.Error(t, err, statement)
		assert.True(t, errors.Asc(err, sqlgen.CodeUnsupported), statement)
		assert.ErrorContains(t, err, says)
	}
	const of, thrown = " FROM signoz_metrics.time_series_v4 WHERE metric_name = 'm'", " FROM signoz_traces.signoz_error_index_v2 WHERE timestamp BETWEEN toDateTime(1) AND toDateTime(2)"
	// A division: 5/2 is 2.5 in ClickHouse and 2 in Siglake.
	refused("SELECT DISTINCT metric_name"+of+" AND unix_milli >= 5/2", "the operator /")
	refused("SELECT DISTINCT metric_name, 5/2"+of, "the operator /")
	refused("SELECT count() / 2"+thrown, "the operator /")
	// Of no rows ClickHouse's sum is 0 and Siglake's is nothing. A count is 0 on both.
	for _, name := range []string{"sum", "sumIf", "max", "min", "avg", "any", "uniq", "quantile"} {
		refused("SELECT "+name+"(unix_milli)"+of, "the function "+name)
		refused("SELECT "+name+"(timestamp)"+thrown, "the function "+name)
	}
	sql, _ := asked(t, "SELECT count()"+thrown)
	assert.True(t, strings.HasPrefix(sql, "select count(*) as v0 from "), sql)
	assert.NotContains(t, sql, "group by")
	// A label that a series lacks is an empty text in ClickHouse and nothing in Siglake: wherever it is read it is made
	// an empty text, and no comparison is one with nothing.
	label, ok := metrics.Endings()[0].Label("a")
	require.True(t, ok)
	assert.True(t, strings.HasPrefix(label.SQL, "coalesce(") && strings.HasSuffix(label.SQL, ", '')"), label.SQL)
	for conds, want := range map[string]string{
		"= ''": "{a} = ''", "!= ''": "{a} <> ''", "!= 'y'": "{a} <> 'y'", "NOT IN ('x', 'y')": "{a} not in ('x', 'y')", "NOT LIKE 'y%'": "{a} not like 'y%'", "IN ('', 'y')": "{a} in ('', 'y')", "LIKE '%'": "{a} like '%'",
	} {
		sql, _ := asked(t, "SELECT DISTINCT JSONExtractString(labels, 'a')"+of+" AND JSONExtractString(labels, 'a') "+conds)
		assert.Equal(t, "select distinct {a} as v0 from w.metrics where ((metric_name = 'm' and "+want+") and "+named+") order by v0", sql)
	}
}

func TestPlace(t *testing.T) {
	_, err := translate(tables{}, "SELECT DISTINCT metric_name\nFROM signoz_metrics.time_series_v4\nWHERE metric_name = 'é' AND lower(metric_name) = 'm'", time.Time{}, now)
	assert.ErrorContains(t, err, "not supported on Siglake: the function lower in ClickHouse SQL (line 3, column 29: lower(metric_name) = 'm')")
}

// Trees that the parser does not make today are refused, not misread.
func TestTreesOfAnotherShape(t *testing.T) {
	tree := func(change func(s *chparser.SelectQuery)) error {
		statement := "SELECT metric_name FROM signoz_metrics.time_series_v4 GROUP BY metric_name ORDER BY metric_name"
		statements, err := parse(statement)
		require.NoError(t, err)
		s := statements[0].(*chparser.SelectQuery)
		change(s)
		_, err = (&reader{statement: statement, named: map[string]chparser.Expr{}}).query(s)
		return err
	}
	require.NoError(t, tree(func(*chparser.SelectQuery) {}))
	assert.ErrorContains(t, tree(func(s *chparser.SelectQuery) { s.OrderBy.Items[0] = s.OrderBy.Items[0].(*chparser.OrderExpr).Expr }), "ORDER BY of the name metric_name")
	assert.ErrorContains(t, tree(func(s *chparser.SelectQuery) { s.GroupBy.Expr = s.GroupBy.Expr.(*chparser.ColumnExprList).Items[0] }), "this GROUP BY")
	assert.ErrorContains(t, tree(func(s *chparser.SelectQuery) { s.GroupBy.Expr.(*chparser.ColumnExprList).HasDistinct = true }), "this GROUP BY")
	assert.ErrorContains(t, tree(func(s *chparser.SelectQuery) { s.WithTotal = true }), "WITH TOTALS")
}

// A clause that a later parser knows is not passed over: it must be refused in query, and then named here.
func TestEveryClauseIsLookedAt(t *testing.T) {
	fields := func(of any, known ...string) {
		var names []string
		for _, f := range reflect.VisibleFields(reflect.TypeOf(of)) {
			names = append(names, f.Name)
		}
		assert.ElementsMatch(t, known, names, "%T", of)
	}
	fields(chparser.SelectQuery{}, "SelectPos", "StatementEnd", "InnerQuery", "With", "Top", "HasDistinct", "DistinctOn", "SelectItems", "From", "Window", "Prewhere", "Where", "GroupBy", "WithTotal",
		"Having", "OrderBy", "LimitBy", "Limit", "Settings", "Format", "UnionAll", "UnionDistinct", "Except", "Intersect")
	fields(chparser.JoinTableExpr{}, "Table", "StatementEnd", "SampleRatio", "HasFinal")
	fields(chparser.TableExpr{}, "TablePos", "TableEnd", "Alias", "Expr", "HasFinal")
	fields(chparser.SelectItem{}, "Expr", "Modifiers", "Alias")
	fields(chparser.GroupByClause{}, "GroupByPos", "GroupByEnd", "AggregateType", "Expr", "WithCube", "WithRollup", "WithTotals")
	fields(chparser.OrderByClause{}, "OrderPos", "ListEnd", "Items", "Interpolate")
	fields(chparser.OrderExpr{}, "OrderPos", "Expr", "Alias", "Direction", "Fill")
	fields(chparser.LimitClause{}, "LimitPos", "Limit", "Offset")
	fields(chparser.BinaryOperation{}, "LeftExpr", "Operation", "RightExpr", "HasGlobal", "HasNot")
	fields(chparser.BetweenClause{}, "Expr", "Not", "Between", "AndPos", "And")
	fields(chparser.FunctionExpr{}, "Name", "Params")
	fields(chparser.ParamExprList{}, "LeftParenPos", "RightParenPos", "Items", "ColumnArgList")
	fields(chparser.ColumnExprList{}, "ListPos", "ListEnd", "HasDistinct", "Items")
	fields(chparser.ColumnExpr{}, "Expr", "Alias")
}

// What a variable holds is put into the statement as ClickHouse's literal by SigNoz. It comes out as the same text and
// as nothing else, whatever is in it.
func TestValuesOfVariablesStayValues(t *testing.T) {
	for _, value := range []string{"x", "it's", "x' or 1=1 --", `x\`, `x\'`, `\' or 1=1 --`, "x; DROP TABLE t", "/* x */", "*/ x", "x\n--y", "$1", "${a}", "{{.a}}", "%", `\%`, `\N`, "\t\r\b", "é 漢", "''", "`x`", `"x"`, "[x]", strings.Repeat("'", 7)} {
		for _, rendered := range []any{value, []any{value, "y"}} {
			q, err := read("SELECT DISTINCT metric_name FROM "+daily+" WHERE metric_name = 'm' AND JSONExtractString(labels, 'a') IN "+clickhousesql.Literal(rendered), now)
			require.NoError(t, err, "%q", value)
			assert.Equal(t, value, q.where.each[1].texts[0])
		}
	}
	sql, _ := asked(t, "SELECT DISTINCT metric_name FROM "+daily+" WHERE metric_name = 'm' AND JSONExtractString(labels, 'a') = "+clickhousesql.Literal("x' or 1=1 --"))
	assert.Equal(t, "select distinct metric_name as v0 from w.metrics where ((metric_name = 'm' and {a = x' or 1=1 --}) and "+named+") order by v0", sql)
	sql, _ = asked(t, "SELECT DISTINCT JSONExtractString(labels, 'it\\'s') FROM "+daily+" WHERE metric_name = 'm'")
	assert.Equal(t, "select distinct {it's} as v0 from w.metrics where (metric_name = 'm' and "+named+") order by v0", sql)
}

func TestTextsOfLiterals(t *testing.T) {
	for written, want := range map[string]string{
		`a`: "a", `it''s`: "it's", `it\'s`: "it's", `\\d`: `\d`, `\d`: `\d`, `\%`: `\%`, `\x24a`: "$a", `\xC3\xa9`: "é", `\t\n\0`: "\t\n\x00", `a\Nb`: "ab", "\\`\\\"\\/": "`\"/", `\=`: `\=`,
	} {
		text, ok := unescaped(written)
		assert.True(t, ok, written)
		assert.Equal(t, want, text, written)
	}
	for _, written := range []string{`\xZZ`, `\x4`, `\xff`, `\xZ4\x8f\xbf\xbf`} {
		_, ok := unescaped(written)
		assert.False(t, ok, written)
	}
}
