package chsql

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/SigNoz/signoz/pkg/siglake/metrics"
	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	"github.com/SigNoz/signoz/pkg/siglake/traces"
)

const always, never = "true", "false"

// joined puts conditions together. What is always so, or never, is left out or is all that is left.
func joined(each []string, and bool) string {
	idle, final, word := always, never, " and "
	if !and {
		idle, final, word = never, always, " or "
	}
	var kept []string
	for _, c := range each {
		if c == final {
			return final
		}
		if c != idle && !slices.Contains(kept, c) {
			kept = append(kept, c)
		}
	}
	switch len(kept) {
	case 0:
		return idle
	case 1:
		return kept[0]
	}
	return "(" + strings.Join(kept, word) + ")"
}

// write gives the condition, or its opposite, as SQL. Opposites are written at the comparisons: none of them is ever
// without an answer, which NOT would leave without one.
func (c *cond) write(compared func(c *cond, not bool) (string, error), not bool) (string, error) {
	switch c.joins {
	case "":
		return compared(c, not)
	case "not":
		return c.each[0].write(compared, !not)
	}
	and := (c.joins == "and") != not
	settled := map[bool]string{true: never, false: always}[and]
	each := make([]string, 0, len(c.each))
	var failed error
	for _, one := range c.each {
		said, err := one.write(compared, not)
		if err != nil {
			failed = err
			continue
		}
		each = append(each, said)
	}
	said := joined(each, and)
	if failed != nil && said != settled { // else it does not matter what the refused one says
		return "", failed
	}
	return said, nil
}

// text is the comparison of a text that every row has.
func (c *cond) text(of sqlgen.Column, not bool) string {
	switch {
	case c.sign == "like" && not:
		return fmt.Sprintf("%s not like %s", of.SQL, sqlgen.Str(c.texts[0]))
	case c.sign == "like":
		return fmt.Sprintf("%s like %s", of.SQL, sqlgen.Str(c.texts[0]))
	case len(c.texts) == 0:
		return map[bool]string{false: never, true: always}[not]
	case len(c.texts) == 1 && not:
		return fmt.Sprintf("%s <> %s", of.SQL, sqlgen.Str(c.texts[0]))
	case len(c.texts) == 1:
		if of.Equals != nil {
			if said, ok := of.Equals(c.texts[0]); ok {
				return said
			}
		}
		return fmt.Sprintf("%s = %s", of.SQL, sqlgen.Str(c.texts[0]))
	case not:
		return fmt.Sprintf("%s not in (%s)", of.SQL, sqlgen.Strs(c.texts))
	}
	return fmt.Sprintf("%s in (%s)", of.SQL, sqlgen.Strs(c.texts))
}

// name is the comparison of a metric's name, which is the stored one with an end, as one of the stored name, and of how many
// it is made.
func (c *cond) name(end string, not bool) (string, int) {
	stored := sqlgen.Column{SQL: "metric_name"}
	if c.sign == "like" {
		signs, _ := pattern(c.texts[0])
		var each []string
		for _, p := range before(signs, end) {
			said := map[bool]string{false: always, true: never}[not]
			if p != "%" {
				said = (&cond{sign: "like", texts: []string{p}}).text(stored, not)
			}
			each = append(each, said)
		}
		return joined(each, not), len(each)
	}
	var names []string
	for _, name := range c.texts {
		if name, ok := strings.CutSuffix(name, end); ok && name != "" {
			names = append(names, name)
		}
	}
	return (&cond{sign: "in", texts: names}).text(stored, not), 1
}

// edge gives the time, in units that a row's time is a whole number of spans of, from which on (or, when before, up to
// which) the comparison holds for a row that stands for a span of time.
func (c *cond) edge(n, span int64) (at int64, from bool) {
	n = min(max(n, -1<<62), 1<<62)
	down := n - ((n%span)+span)%span
	switch c.sign {
	case ">=", "<":
		if down != n {
			down += span
		}
	default:
		down += span
	}
	return down, c.sign[0] == '>'
}

// nanos is a number of milliseconds in nanoseconds, the last that there are for one over them.
func nanos(ms int64) int64 {
	const most = math.MaxInt64 / 1_000_000
	return min(max(ms, -most), most) * 1_000_000
}

func (c *cond) time(column string, at int64, from, not bool) string {
	if from != not {
		return fmt.Sprintf("%s >= %d", column, at)
	}
	return fmt.Sprintf("%s < %d", column, at)
}

// mostCompared is how many conditions those on the names of metrics may come to. A pattern is as many as there are ways for
// it to meet the end of a name.
const mostCompared = 250

// series writes a question about the labels of series. A row of SigNoz's tables of series is there for each time of a
// span (an hour, a day) in which a series has a point; here the points themselves are looked at, which are many more, so a
// question that says nothing of time is given a beginning.
func (q *question) series(table string, since time.Time) (string, error) {
	type scan struct {
		reads []string
		where string
		of    [][]string
	}
	var scans []*scan
	for _, ending := range metrics.Endings() {
		read := func(f field) (sqlgen.Column, error) {
			if !f.label {
				column, _ := ending.Beside(f.name)
				return column, nil
			}
			column, ok := ending.Label(f.name)
			if !ok {
				// The bounds of a histogram's buckets are named by their numbers, which SQL writes in another form.
				return column, sqlgen.Unsupportedf("the label %s that the series of %ss have, in ClickHouse SQL", f.name, strings.TrimPrefix(ending.Suffix, "."))
			}
			return column, nil
		}
		where, compared := always, 0
		if q.where != nil {
			var err error
			if where, err = q.where.write(func(c *cond, not bool) (string, error) {
				if c.field.kind == hours {
					at, from := c.edge(c.n, q.table.span.Milliseconds())
					return c.time("timestamp_ns", nanos(at), from, not), nil
				}
				if !c.field.label && c.field.name == "metric_name" {
					said, of := c.name(ending.Suffix, not)
					if compared += of; compared > mostCompared {
						return "", sqlgen.Unsupportedf("patterns of metric names that come to more than %d conditions, in ClickHouse SQL", mostCompared)
					}
					return said, nil
				}
				column, err := read(c.field)
				if err != nil {
					return "", err
				}
				return c.text(column, not), nil
			}, false); err != nil {
				return "", err
			}
		}
		if where == never {
			continue
		}
		var reads []string
		for i, one := range q.items {
			column, err := read(one.field)
			if err != nil {
				return "", err
			}
			reads = append(reads, fmt.Sprintf("%s as v%d", column.SQL, i))
		}
		at := slices.IndexFunc(scans, func(s *scan) bool { return s.where == where && slices.Equal(s.reads, reads) })
		if at < 0 {
			at = len(scans)
			scans = append(scans, &scan{reads: reads, where: where})
		}
		s := scans[at]
		// Points that meet more than others already looked at are among them.
		if !slices.ContainsFunc(s.of, func(conds []string) bool { return within(conds, ending.Conds()) }) {
			s.of = append(s.of, ending.Conds())
		}
	}
	if len(scans) == 0 { // no metric can have such a name
		s := &scan{where: never, of: [][]string{nil}}
		for i := range q.items {
			s.reads = append(s.reads, fmt.Sprintf("'' as v%d", i))
		}
		scans = append(scans, s)
	}
	begins := always
	if !since.IsZero() && !q.where.timed() {
		begins = fmt.Sprintf("timestamp_ns >= %d", since.UnixNano())
	}
	each := make([]string, len(scans))
	for i, s := range scans {
		kinds := make([]string, len(s.of))
		for j, conds := range s.of {
			kinds[j] = joined(conds, true)
		}
		each[i] = fmt.Sprintf("select distinct %s from %s where %s", strings.Join(s.reads, ", "), table, joined([]string{s.where, begins, joined(kinds, false)}, true))
	}
	sql := each[0]
	if len(each) > 1 {
		names := make([]string, len(q.items))
		for i := range names {
			names[i] = fmt.Sprintf("v%d", i)
		}
		sql = fmt.Sprintf("select distinct %s from (%s)", strings.Join(names, ", "), strings.Join(each, " union all "))
	}
	return q.sealed(sql), nil
}

// timed reports whether the condition says anything of time.
func (c *cond) timed() bool {
	return c != nil && (c.joins == "" && c.field.kind == hours || slices.ContainsFunc(c.each, (*cond).timed))
}

func within(some, all []string) bool {
	for _, one := range some {
		if !slices.Contains(all, one) {
			return false
		}
	}
	return true
}

// mostValues is how many rows an answer about series may have. A menu of more is of no use, and one more is asked for so that
// it is refused and not cut.
const mostValues = 10_000

// sealed orders and limits the answer and marks the SQL for the store. Where the statement leaves the order open, and
// with it which rows a limit takes, ClickHouse gives any: here it is that of the values, those of time before the others, since
// an alert may look at the last value there is.
func (q *question) sealed(sql string) string {
	var by []string
	placed := map[int]bool{}
	for _, o := range q.order {
		if placed[o.item] {
			continue
		}
		placed[o.item] = true
		by = append(by, fmt.Sprintf("v%d%s", o.item, map[bool]string{true: " desc"}[o.down]))
	}
	for _, times := range []bool{true, false} {
		for i, one := range q.items {
			if !placed[i] && (one.step != 0) == times {
				by = append(by, fmt.Sprintf("v%d", i))
			}
		}
	}
	shape := make([]sqlgen.Out, len(q.items))
	for i, one := range q.items {
		shape[i].Name = one.name
		if one.step != 0 {
			shape[i].As = sqlgen.AsTime
		}
	}
	sql += " order by " + strings.Join(by, ", ")
	if q.table.span != 0 && (!q.limited || q.limit > mostValues) {
		q.limited, q.limit = true, mostValues+1
		shape[0].Most = mostValues
	}
	if q.limited {
		sql += fmt.Sprintf(" limit %d", q.limit)
	}
	return sqlgen.Seal(sql, shape)
}

// inExceptions are the names that the SQL for exceptions gives to SigNoz's columns.
var inExceptions = map[string]string{"timestamp": "at", "serviceName": "service", "exceptionType": "kind", "exceptionMessage": "said", "exceptionStacktrace": "stack"}

// exceptions writes the question of how many exceptions there were.
func (q *question) exceptions(table string) (string, error) {
	from, to := q.where.window(false)
	if from == math.MinInt64 || to == math.MaxInt64 {
		return "", sqlgen.Unsupportedf("a question about exceptions, in ClickHouse SQL, whose conditions on timestamp leave its beginning or its end open")
	}
	cond, err := q.where.write(func(c *cond, not bool) (string, error) {
		if c.field.kind == moments {
			at, from := c.edge(c.n*int64(time.Second), 1)
			return c.time("at", at, from, not), nil
		}
		return c.text(sqlgen.Column{SQL: inExceptions[c.field.name]}, not), nil
	}, false)
	if err != nil {
		return "", err
	}
	selects := make([]string, len(q.items))
	var by []string
	for i, one := range q.items {
		read := inExceptions[one.field.name]
		switch {
		case one.counts:
			read = "count(*)"
		case one.step != 0:
			read = fmt.Sprintf("at / %[1]d * %[1]d", int64(one.step))
		}
		selects[i] = fmt.Sprintf("%s as v%d", read, i)
		if !one.counts {
			by = append(by, read)
		}
	}
	sql := fmt.Sprintf("select %s from %s where %s", strings.Join(selects, ", "), traces.Exceptions(table, time.Unix(0, from), time.Unix(0, max(to, from)-1), nil), cond)
	if len(by) > 0 {
		sql += " group by " + strings.Join(by, ", ")
	}
	return q.sealed(sql), nil
}

// window gives times, nanoseconds, outside of which nothing meets the condition, the last left out.
func (c *cond) window(not bool) (from, to int64) {
	from, to = math.MinInt64, math.MaxInt64
	switch {
	case c == nil:
	case c.joins == "not":
		return c.each[0].window(!not)
	case c.joins == "" && c.field.kind == moments:
		at, after := c.edge(c.n*int64(time.Second), 1)
		if after != not {
			return at, to
		}
		return from, at
	case c.joins != "":
		for i, one := range c.each {
			f, t := one.window(not)
			switch {
			case (c.joins == "and") != not:
				from, to = max(from, f), min(to, t)
			case i == 0:
				from, to = f, t
			default:
				from, to = min(from, f), max(to, t)
			}
		}
	}
	return from, to
}
