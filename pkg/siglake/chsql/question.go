package chsql

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/SigNoz/signoz/pkg/clickhousesql"
	"github.com/SigNoz/signoz/pkg/telemetryschema/metricstelemetryschema"

	chparser "github.com/AfterShip/clickhouse-sql-parser/parser"
)

// question is what a statement asks, in this package's own words.
type question struct {
	table   table
	items   []item
	where   *cond
	order   []order
	limited bool
	limit   int64
}

// item is one column of the answer.
type item struct {
	name  string
	field field
	// counts: the number of the rows, in place of a field.
	counts bool
	// step is how long a time each value of a field stands for, 0 for the field itself.
	step time.Duration
}

func (i item) is(other item) bool {
	return i.field == other.field && i.counts == other.counts && i.step == other.step
}

type order struct {
	item int
	down bool
}

// field is something that a row of the table has.
type field struct {
	kind kind
	// label: a name among the labels of a series, not a column.
	label bool
	name  string
}

type kind int

const (
	texts kind = iota
	// hours: the time of a series' row in milliseconds, which is the beginning of the time it stands for.
	hours
	// moments: a time.
	moments
	// spelled: whether the names of a series are in the form that has no dots.
	spelled
)

// table is one of SigNoz's in ClickHouse.
type table struct {
	// span is how long a time a row of a table of series stands for, 0 for the table of exceptions.
	span time.Duration
	// columns are those that are known here.
	columns map[string]kind
	// others are the table's further columns. A name of one of them given to something else would be ambiguous.
	others []string
}

func (t table) has(name string) bool {
	_, ok := t.columns[name]
	return ok || slices.Contains(t.others, name)
}

var known = func() map[string]table {
	tables := map[string]table{}
	for name, span := range map[string]time.Duration{
		metricstelemetryschema.TimeseriesV4LocalTableName:      time.Hour,
		metricstelemetryschema.TimeseriesV46hrsLocalTableName:  6 * time.Hour,
		metricstelemetryschema.TimeseriesV41dayLocalTableName:  24 * time.Hour,
		metricstelemetryschema.TimeseriesV41weekLocalTableName: 7 * 24 * time.Hour,
	} {
		series := table{
			span:    span,
			columns: map[string]kind{"metric_name": texts, "temporality": texts, "type": texts, "unix_milli": hours, "__normalized": spelled},
			others:  []string{"env", "description", "unit", "is_monotonic", "fingerprint", "labels", "attrs", "scope_attrs", "resource_attrs"},
		}
		tables["signoz_metrics."+name], tables["signoz_metrics.distributed_"+name] = series, series
	}
	exceptions := table{
		columns: map[string]kind{"timestamp": moments, "serviceName": texts, "exceptionType": texts, "exceptionMessage": texts, "exceptionStacktrace": texts},
		others:  []string{"errorID", "groupID", "traceID", "spanID", "exceptionEscaped", "resourceTagsMap"},
	}
	tables["signoz_traces.signoz_error_index_v2"], tables["signoz_traces.distributed_signoz_error_index_v2"] = exceptions, exceptions
	return tables
}()

// item reads an expression that can be selected, ordered or grouped by.
func (r *reader) item(e chparser.Expr) (item, error) {
	at := bare(e)
	if name, ok := at.(*chparser.Ident); ok {
		of, err := r.meant(name)
		if err != nil {
			return item{}, err
		}
		if of != nil {
			at = bare(of)
		}
	}
	if f, ok := at.(*chparser.FunctionExpr); ok && r.table.span == 0 {
		arguments, plain := called(f)
		switch {
		case strings.EqualFold(f.Name.Name, "count") && plain && len(arguments) == 0:
			return item{name: f.Name.Name + "()", counts: true}, nil
		case f.Name.Name == "toStartOfInterval" && plain && len(arguments) == 2:
			of, err := r.field(arguments[0])
			if err != nil {
				return item{}, err
			}
			long, err := r.constant(arguments[1])
			if err != nil {
				return item{}, err
			}
			if of.kind != moments || long.kind != anInterval {
				return item{}, r.no(f, "toStartOfInterval of these arguments")
			}
			// The steps of ClickHouse begin with the day, those here in 1970: the same where a day has a whole number of them.
			step := time.Duration(long.n) * time.Second
			if long.n <= 0 || long.n > 86400 || 86400%long.n != 0 {
				return item{}, r.no(arguments[1], "an interval that does not divide the day")
			}
			return item{name: "toStartOfInterval(timestamp, " + long.text + ")", field: of, step: step}, nil
		}
	}
	of, err := r.field(at)
	if err != nil {
		return item{}, err
	}
	if of.kind != texts {
		return item{}, r.no(e, "%s other than in a condition", of.name)
	}
	name := of.name
	if of.label {
		name = "JSONExtractString(labels, " + clickhousesql.StringLiteral(of.name) + ")"
	}
	return item{name: name, field: of}, nil
}

// meant is the expression that a name was given to in the select list, nil where the name is a column's.
func (r *reader) meant(name *chparser.Ident) (chparser.Expr, error) {
	of := r.named[name.Name]
	if of != nil && r.table.has(name.Name) {
		return nil, r.no(name, "the name %s, which a column has and something selected as well", name.Name)
	}
	return of, nil
}

// field reads an expression that is a label or a column, or the name of one.
func (r *reader) field(e chparser.Expr) (field, error) {
	at := bare(e)
	if name, ok := at.(*chparser.Ident); ok {
		of, err := r.meant(name)
		if err != nil {
			return field{}, err
		}
		if of != nil {
			at = bare(of)
		}
	}
	switch at := at.(type) {
	case *chparser.Ident:
		if kind, ok := r.table.columns[at.Name]; ok {
			return field{kind: kind, name: at.Name}, nil
		}
		if r.table.has(at.Name) {
			return field{}, r.no(at, "the column %s", at.Name)
		}
	case *chparser.FunctionExpr:
		if at.Name.Name != "JSONExtractString" || r.table.span == 0 {
			break
		}
		arguments, plain := called(at)
		if !plain || len(arguments) != 2 {
			return field{}, r.no(at, "JSONExtractString of anything but the labels and one name")
		}
		if labels, ok := bare(arguments[0]).(*chparser.Ident); !ok || labels.Name != "labels" || r.named["labels"] != nil {
			return field{}, r.no(at, "JSONExtractString of anything but the labels and one name")
		}
		name, err := r.constant(arguments[1])
		if err != nil {
			return field{}, err
		}
		if name.kind != aText || name.text == "" {
			return field{}, r.no(at, "JSONExtractString of anything but the labels and one name")
		}
		return field{label: true, name: name.text}, nil
	}
	return field{}, r.no(e, "%s", kindOf(at))
}

// cond is a condition: a comparison of a field, or others joined.
type cond struct {
	// joins is "and", "or" or "not", empty for a comparison.
	joins string
	each  []*cond

	field field
	// sign is one of = in like >= > <= <.
	sign  string
	texts []string
	n     int64
}

// signs are the comparisons of texts, and whether each is the opposite of the one it is here.
var signs = map[string]struct {
	sign string
	not  bool
}{
	"=": {"=", false}, "==": {"=", false}, "!=": {"=", true}, "<>": {"=", true},
	"IN": {"in", false}, "NOT IN": {"in", true}, "LIKE": {"like", false}, "NOT LIKE": {"like", true},
}

func opposite(c *cond, not bool) *cond {
	if not {
		return &cond{joins: "not", each: []*cond{c}}
	}
	return c
}

func (r *reader) cond(e chparser.Expr) (*cond, error) {
	switch e := bare(e).(type) {
	case *chparser.BinaryOperation:
		sign := strings.ToUpper(string(e.Operation))
		if e.HasGlobal {
			return nil, r.no(e, "GLOBAL IN")
		}
		if sign != "AND" && sign != "OR" {
			return r.compared(e, sign)
		}
		both := &cond{joins: strings.ToLower(sign)}
		for _, side := range []chparser.Expr{e.LeftExpr, e.RightExpr} {
			of, err := r.cond(side)
			if err != nil {
				return nil, err
			}
			if of.joins == both.joins && len(of.each) > 0 {
				both.each = append(both.each, of.each...)
			} else {
				both.each = append(both.each, of)
			}
		}
		return both, nil
	case *chparser.UnaryExpr:
		if !strings.EqualFold(string(e.Kind), "NOT") {
			return nil, r.no(e, "%s as a condition", kindOf(e))
		}
		of, err := r.cond(e.Expr)
		if err != nil {
			return nil, err
		}
		return opposite(of, true), nil
	case *chparser.BetweenClause:
		if err := r.another(e); err != nil {
			return nil, err
		}
		of, err := r.field(e.Expr)
		if err != nil {
			return nil, err
		}
		from, err := r.time(of, ">=", e.Between)
		if err != nil {
			return nil, err
		}
		to, err := r.time(of, "<=", e.And)
		if err != nil {
			return nil, err
		}
		return opposite(&cond{joins: "and", each: []*cond{from, to}}, e.Not), nil
	default:
		return nil, r.no(e, "%s as a condition", kindOf(e))
	}
}

// another counts a condition.
func (r *reader) another(e chparser.Expr) error {
	if r.conds++; r.conds > most {
		return r.no(e, "more than %d conditions", most)
	}
	return nil
}

func (r *reader) compared(e *chparser.BinaryOperation, sign string) (*cond, error) {
	if err := r.another(e); err != nil {
		return nil, err
	}
	of, err := r.field(e.LeftExpr)
	if err != nil {
		return nil, err
	}
	switch of.kind {
	case hours, moments:
		return r.time(of, sign, e.RightExpr)
	case spelled:
		// SigNoz's collector writes series under the names they were sent with, and those are what is here. The ones in
		// the older form, without dots, are a second copy that an installation may have asked for.
		if no, ok := bare(e.RightExpr).(*chparser.Ident); ok && no.QuoteType == chparser.Unquoted && strings.EqualFold(no.Name, "false") && (sign == "=" || sign == "==") {
			return &cond{joins: "and"}, nil
		}
		return nil, r.no(e, "__normalized other than = false")
	}
	meant, ok := signs[sign]
	if !ok {
		return nil, r.no(e, "a text compared with %s", sign)
	}
	with, err := r.constant(e.RightExpr)
	if err != nil {
		return nil, err
	}
	switch {
	case with.kind == aText:
		with.list = []string{with.text}
	case with.kind != aList || meant.sign != "in":
		return nil, r.no(e, "a text compared with %s by %s", with.kind, sign)
	}
	if meant.sign == "like" {
		signs, ok := pattern(with.text)
		if !ok {
			return nil, r.no(e.RightExpr, `a pattern with a \ before anything but %%, _ and \`)
		}
		if len(signs) > mostSigns {
			return nil, r.no(e.RightExpr, "a pattern of more than %d signs", mostSigns)
		}
		with.list = []string{written(signs)}
	}
	return opposite(&cond{field: of, sign: meant.sign, texts: with.list}, meant.not), nil
}

// time reads the comparison of a time with a constant.
func (r *reader) time(of field, sign string, e chparser.Expr) (*cond, error) {
	if of.kind != hours && of.kind != moments {
		return nil, r.no(e, "a text compared with BETWEEN")
	}
	if !slices.Contains([]string{">=", ">", "<=", "<"}, sign) {
		return nil, r.no(e, "a time compared with %s", sign)
	}
	with, err := r.constant(e)
	if err != nil {
		return nil, err
	}
	c := &cond{field: of, sign: sign, n: with.n}
	switch {
	case of.kind == moments && with.kind == aMoment:
		return c, nil
	case of.kind == hours && (with.kind == aNumber || with.kind == aMoment):
		// A moment beside a number is its seconds, which is not what was meant where the number is of milliseconds, and is
		// what ClickHouse does.
		return c, nil
	}
	return nil, r.no(e, "%s compared with %s", of.name, with.kind)
}

// constant is a value that does not depend on a row.
type constant struct {
	kind constantKind
	// text is a text, or an interval as ClickHouse writes it in the name of a column.
	text string
	list []string
	// n is a number, the seconds since 1970 of a moment, or those of an interval.
	n int64
	// float is a number that ClickHouse has as a float, whole all the same.
	float bool
}

type constantKind string

const (
	aText      constantKind = "a text"
	aList      constantKind = "a list"
	aNumber    constantKind = "a number"
	aMoment    constantKind = "a moment"
	anInterval constantKind = "an interval"
)

// seconds are those of the units that always have as many.
var seconds = map[string]int64{"second": 1, "minute": 60, "hour": 3600, "day": 86400, "week": 7 * 86400}

// intervals are the functions that make them, by the unit. Their names are written in one way only.
var intervals = map[string]string{"toIntervalSecond": "second", "toIntervalMinute": "minute", "toIntervalHour": "hour", "toIntervalDay": "day", "toIntervalWeek": "week"}

func (r *reader) constant(e chparser.Expr) (constant, error) {
	var none constant
	switch e := bare(e).(type) {
	case *chparser.StringLiteral:
		text, ok := unescaped(e.Literal)
		if !ok {
			return none, r.no(e, "a text that is not UTF-8")
		}
		if strings.ContainsRune(text, 0) { // which Siglake's SQL has no way to write
			return none, r.no(e, `a text with a \0`)
		}
		return constant{kind: aText, text: text}, nil
	case *chparser.NumberLiteral:
		// SigNoz writes the numbers of variables with six places after the point.
		whole, places, float := strings.Cut(e.Literal, ".")
		n, err := strconv.ParseInt(whole, 10, 64)
		if err != nil || strings.Trim(places, "0") != "" {
			return none, r.no(e, "a number that is not a whole one of 64 bits")
		}
		return r.held(e, constant{kind: aNumber, n: n, float: float})
	case *chparser.ParamExprList:
		if e.ColumnArgList == nil && e.Items != nil && !e.Items.HasDistinct && len(e.Items.Items) > 1 {
			return r.list(e.Items.Items)
		}
	case *chparser.ArrayParamList:
		if e.Items != nil && !e.Items.HasDistinct {
			return r.list(e.Items.Items)
		}
	case *chparser.IntervalExpr:
		return r.interval(e, e.Expr, strings.TrimSuffix(strings.ToLower(e.Unit.Name), "s"))
	case *chparser.FunctionExpr:
		return r.computed(e)
	case *chparser.BinaryOperation:
		left, err := r.constant(e.LeftExpr)
		if err != nil {
			return none, err
		}
		right, err := r.constant(e.RightExpr)
		if err != nil {
			return none, err
		}
		switch {
		case e.Operation == chparser.TokenKindMul && left.kind == aNumber && right.kind == aNumber:
			return r.times(e, left, right)
		case (left.kind == aNumber && right.kind == aNumber) || (left.kind == aMoment && right.kind == anInterval):
			switch e.Operation {
			case chparser.TokenKindPlus:
				return r.plus(e, left, right.n, right.float)
			case chparser.TokenKindMinus:
				return r.plus(e, left, -right.n, right.float)
			}
		}
		return none, r.no(e, "%s of %s and %s", kindOf(e), left.kind, right.kind)
	}
	return none, r.no(e, "%s as a constant", kindOf(bare(e)))
}

func (r *reader) list(of []chparser.Expr) (constant, error) {
	list := constant{kind: aList}
	for _, each := range of {
		one, err := r.constant(each)
		if err != nil {
			return constant{}, err
		}
		if one.kind != aText {
			return constant{}, r.no(each, "%s in a list", one.kind)
		}
		list.list = append(list.list, one.text)
	}
	return list, nil
}

// interval is so many of a unit.
func (r *reader) interval(e, count chparser.Expr, unit string) (constant, error) {
	n, plain := bare(count).(*chparser.NumberLiteral)
	each, ok := seconds[unit]
	if !plain || !ok || strings.Contains(n.Literal, ".") {
		return constant{}, r.no(e, "an interval that is not a number of seconds, minutes, hours, days or weeks")
	}
	many, err := r.constant(n)
	if err != nil {
		return constant{}, err
	}
	long, err := r.times(e, constant{kind: anInterval, n: each}, many)
	long.text = fmt.Sprintf("toInterval%s%s(%d)", strings.ToUpper(unit[:1]), unit[1:], many.n)
	return long, err
}

// times and plus refuse what 64 bits do not hold, which would come out as another number.
func (r *reader) times(e chparser.Expr, a, b constant) (constant, error) {
	if product := a.n * b.n; a.n == 0 || product/a.n == b.n {
		return r.held(e, constant{kind: a.kind, n: product, float: a.float || b.float})
	}
	return constant{}, r.no(e, "a number over 64 bits")
}

func (r *reader) plus(e chparser.Expr, a constant, n int64, float bool) (constant, error) {
	sum := a.n + n
	if (sum > a.n) != (n > 0) && n != 0 {
		return constant{}, r.no(e, "a number over 64 bits")
	}
	return r.held(e, constant{kind: a.kind, n: sum, float: a.float || float})
}

// held refuses what ClickHouse's own type does not hold, which would come out as another there.
func (r *reader) held(e chparser.Expr, c constant) (constant, error) {
	switch {
	case c.kind == aMoment && (c.n < 0 || c.n > 1<<32-1):
		return constant{}, r.no(e, "a moment before 1970 or after 2106")
	case c.float && (c.n < -1<<53 || c.n > 1<<53):
		return constant{}, r.no(e, "a number that a float does not hold")
	}
	return c, nil
}

// computed works out a function of constants.
func (r *reader) computed(f *chparser.FunctionExpr) (constant, error) {
	arguments, plain := called(f)
	if !plain {
		return constant{}, r.no(f, "%s with these arguments", kindOf(f))
	}
	given := make([]constant, len(arguments))
	kinds := ""
	name := f.Name.Name
	switch {
	case strings.EqualFold(name, "now"), name == "toDateTime", name == "toUnixTimestamp", name == "intDiv":
	case intervals[name] != "" && len(arguments) == 1:
		return r.interval(f, arguments[0], intervals[name])
	default:
		return constant{}, r.no(f, "%s", kindOf(f))
	}
	for i, argument := range arguments {
		var err error
		if given[i], err = r.constant(argument); err != nil {
			return constant{}, err
		}
		kinds += string(given[i].kind) + ";"
	}
	number, moment := string(aNumber)+";", string(aMoment)+";"
	switch {
	case strings.EqualFold(name, "now") && kinds == "":
		return constant{kind: aMoment, n: r.now.Unix()}, nil
	case name == "toDateTime" && kinds == number:
		return r.held(f, constant{kind: aMoment, n: given[0].n})
	case name == "toUnixTimestamp" && kinds == moment:
		return constant{kind: aNumber, n: given[0].n}, nil
	case name == "intDiv" && kinds == number+number && given[1].n > 0:
		return constant{kind: aNumber, n: given[0].n / given[1].n}, nil
	}
	return constant{}, r.no(f, "%s with these arguments", kindOf(f))
}
