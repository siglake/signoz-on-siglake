// Package chsql answers some of the SQL that people write for SigNoz's tables in ClickHouse. A statement is read into a
// question of this package's own, made of the few things that it knows, and SQL for Siglake is written from that
// question. Nothing of the statement's text goes on: names are looked up, and values are written anew.
//
// Two questions are known: which values labels have among the series of metrics, which is what the variables of
// dashboards ask, and how many exceptions there were in each step of time, which is what SigNoz's form for an alert on
// exceptions starts from. Whatever else a statement holds is refused by its name and place. Nothing is passed over, and
// nothing is answered that would be answered differently: see the notes at each rule.
package chsql

import (
	"fmt"
	"strings"
	"time"

	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"

	chparser "github.com/AfterShip/clickhouse-sql-parser/parser"
)

// Tables names the tables of the workspace.
type Tables interface{ Table(name string) string }

// Translate gives SQL for Siglake, marked for the store, that answers a statement whose variables are filled in. A
// question about series that says nothing of time is one about those with a point since a time, the zero time being none.
func Translate(tables Tables, statement string, since time.Time) (string, error) {
	return translate(tables, statement, since, time.Now())
}

// longest is how many bytes a statement may have, which is as many as ClickHouse takes unless it is told otherwise.
const longest = 256 << 10

// Fits refuses a statement that is too long to be looked at. It is for before any parser reads it, SigNoz's own as well: one
// that is all of brackets takes a level of the program's stack for each, and with enough of them the program ends.
func Fits(statement string) error {
	if len(statement) > longest {
		return sqlgen.Unsupportedf("ClickHouse SQL of %d bytes, which is more than %d,", len(statement), longest)
	}
	return nil
}

func translate(tables Tables, statement string, since, now time.Time) (string, error) {
	if err := Fits(statement); err != nil {
		return "", err
	}
	q, err := read(statement, now)
	if err != nil {
		return "", err
	}
	var sql string
	if q.table.span == 0 {
		sql, err = q.exceptions(tables.Table("traces"))
	} else {
		sql, err = q.series(tables.Table("metrics"), since)
	}
	if err == nil && len(sql) > mostWritten {
		return "", sqlgen.Unsupportedf("ClickHouse SQL whose patterns and lists come to more than %d bytes", mostWritten)
	}
	return sql, err
}

// mostWritten is how many bytes of SQL are written for a statement, whose conditions are written once for each kind of metric.
const mostWritten = 4 << 20

// reader is a statement that is being read.
type reader struct {
	statement string
	now       time.Time
	table     table
	// named are the expressions of the select list by the names they are given.
	named map[string]chparser.Expr
	// conds is how many conditions were read.
	conds int
}

// most is how many conditions a statement may have, and how many things it may select or name in a clause. Siglake's
// program can end over a long chain of conditions.
const most = 100

// no refuses a part of the statement, and says what and where it is.
func (r *reader) no(at chparser.Expr, format string, args ...any) error {
	start := min(max(int(at.Pos()), 0), len(r.statement))
	before := r.statement[:start]
	text, _, _ := strings.Cut(strings.TrimSpace(r.statement[start:]), "\n")
	if runes := []rune(text); len(runes) > 60 {
		text = string(runes[:60]) + "..."
	}
	return sqlgen.Unsupportedf("%s in ClickHouse SQL (line %d, column %d: %s)", fmt.Sprintf(format, args...),
		strings.Count(before, "\n")+1, len([]rune(before[strings.LastIndex(before, "\n")+1:]))+1, text)
}

// parse guards against the parser as SigNoz does: there are statements over which it panics.
func parse(statement string) (statements []chparser.Expr, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = errors.NewInternalf(errors.CodeInternal, "%v", recovered)
		}
	}()
	return chparser.NewParser(statement).ParseStmts()
}

func read(statement string, now time.Time) (*question, error) {
	statements, err := parse(statement)
	if err != nil {
		said, _, _ := strings.Cut(err.Error(), "\n") // and then the line, which may be long
		return nil, sqlgen.Unsupportedf("ClickHouse SQL that is not understood: %s", said)
	}
	if len(statements) != 1 {
		return nil, sqlgen.Unsupportedf("ClickHouse SQL of %d statements", len(statements))
	}
	r := &reader{statement: statement, now: now, named: map[string]chparser.Expr{}}
	s, ok := statements[0].(*chparser.SelectQuery)
	if !ok {
		return nil, r.no(statements[0], "a statement other than SELECT")
	}
	return r.query(s)
}

func (r *reader) query(s *chparser.SelectQuery) (*question, error) {
	for _, clause := range []struct {
		name  string
		there bool
	}{
		{"a SELECT in parentheses", s.InnerQuery != nil},
		{"WITH", s.With != nil},
		{"TOP", s.Top != nil},
		{"DISTINCT ON", s.DistinctOn != nil},
		{"WINDOW", s.Window != nil},
		{"PREWHERE", s.Prewhere != nil},
		{"WITH TOTALS", s.WithTotal},
		{"HAVING", s.Having != nil},
		{"LIMIT BY", s.LimitBy != nil},
		{"SETTINGS", s.Settings != nil},
		{"FORMAT", s.Format != nil},
		{"UNION", s.UnionAll != nil || s.UnionDistinct != nil},
		{"EXCEPT", s.Except != nil},
		{"INTERSECT", s.Intersect != nil},
		{"a SELECT without FROM", s.InnerQuery == nil && s.From == nil},
	} {
		if clause.there {
			return nil, r.no(s, "%s", clause.name)
		}
	}
	if err := r.from(s.From); err != nil {
		return nil, err
	}

	q := &question{table: r.table}
	if len(s.SelectItems) > most {
		return nil, r.no(s.SelectItems[most], "more than %d things selected", most)
	}
	// The names that are given come first: ClickHouse has each mean the same in all of the statement, before the place where
	// it is given as well.
	items, names := make([]chparser.Expr, len(s.SelectItems)), make([]*chparser.Ident, len(s.SelectItems))
	for i, selected := range s.SelectItems {
		of, name := selected.Expr, selected.Alias
		if len(selected.Modifiers) > 0 {
			return nil, r.no(selected.Modifiers[0], "EXCEPT, APPLY or REPLACE of columns")
		}
		if named, ok := of.(*chparser.ColumnExpr); ok && name == nil {
			of, name = named.Expr, named.Alias
		}
		items[i], names[i] = of, name
		if name == nil {
			continue
		}
		if same, ok := bare(of).(*chparser.Ident); !ok || same.Name != name.Name {
			if r.named[name.Name] != nil {
				return nil, r.no(selected, "the name %s twice", name.Name)
			}
			r.named[name.Name] = of
		}
	}
	for i, of := range items {
		one, err := r.item(of)
		if err != nil {
			return nil, err
		}
		if names[i] != nil {
			one.name = names[i].Name
		}
		q.items = append(q.items, one)
	}
	var err error
	if s.Where != nil {
		if q.where, err = r.cond(s.Where.Expr); err != nil {
			return nil, err
		}
	}
	if err := r.rows(s, q); err != nil {
		return nil, err
	}
	if s.OrderBy != nil {
		if s.OrderBy.Interpolate != nil {
			return nil, r.no(s.OrderBy, "INTERPOLATE")
		}
		if len(s.OrderBy.Items) > most {
			return nil, r.no(s.OrderBy.Items[most], "more than %d things in ORDER BY", most)
		}
		for _, each := range s.OrderBy.Items {
			by, ok := each.(*chparser.OrderExpr)
			if !ok {
				return nil, r.no(each, "ORDER BY of %s", kindOf(each))
			}
			if by.Fill != nil {
				return nil, r.no(by, "WITH FILL")
			}
			if by.Alias != nil {
				return nil, r.no(by, "a name given in ORDER BY")
			}
			at, err := r.selected(by.Expr, q, "ORDER BY")
			if err != nil {
				return nil, err
			}
			q.order = append(q.order, order{at, by.Direction == chparser.OrderDirectionDesc})
		}
	}
	if s.Limit != nil {
		if s.Limit.Offset != nil {
			return nil, r.no(s.Limit.Offset, "OFFSET")
		}
		limit, err := r.constant(s.Limit.Limit)
		if err != nil {
			return nil, err
		}
		if limit.kind != aNumber || limit.float || limit.n < 0 {
			return nil, r.no(s.Limit.Limit, "LIMIT of something else than a whole number")
		}
		q.limited, q.limit = true, limit.n
	}
	return q, nil
}

func (r *reader) from(from *chparser.FromClause) error {
	joined, ok := from.Expr.(*chparser.JoinTableExpr)
	if !ok {
		return r.no(from.Expr, "a join of tables")
	}
	switch {
	case joined.HasFinal || joined.Table.HasFinal:
		return r.no(joined.Table, "FINAL")
	case joined.SampleRatio != nil:
		return r.no(joined.SampleRatio, "SAMPLE")
	}
	of, ok := joined.Table.Expr.(*chparser.TableIdentifier)
	if !ok {
		if _, named := joined.Table.Expr.(*chparser.AliasExpr); named || joined.Table.Alias != nil {
			return r.no(joined.Table, "a name given to a table")
		}
		return r.no(joined.Table, "%s in FROM", kindOf(joined.Table.Expr))
	}
	name := of.Table.Name
	if of.Database == nil { // though a name in quotes may have a point in it
		return r.no(of, "the table %s without its database", name)
	}
	name = of.Database.Name + "." + name
	if r.table, ok = known[name]; !ok {
		return r.no(of, "the table %s", name)
	}
	return nil
}

// rows reads which rows the answer has, and refuses where that would be more than one for the same values: how often
// ClickHouse's tables hold a series depends on the hours it was seen in and on what was merged.
func (r *reader) rows(s *chparser.SelectQuery, q *question) error {
	by := make([]bool, len(q.items))
	if s.GroupBy != nil {
		switch {
		case s.GroupBy.AggregateType != "":
			return r.no(s.GroupBy, "GROUP BY %s", s.GroupBy.AggregateType)
		case s.GroupBy.WithCube || s.GroupBy.WithRollup || s.GroupBy.WithTotals:
			return r.no(s.GroupBy, "GROUP BY with CUBE, ROLLUP or TOTALS")
		}
		list, ok := s.GroupBy.Expr.(*chparser.ColumnExprList)
		if !ok || list.HasDistinct {
			return r.no(s.GroupBy, "this GROUP BY")
		}
		if len(list.Items) > most {
			return r.no(list.Items[most], "more than %d things in GROUP BY", most)
		}
		for _, each := range list.Items {
			at, err := r.selected(each, q, "GROUP BY")
			if err != nil {
				return err
			}
			if q.items[at].counts {
				return r.no(each, "GROUP BY of a count")
			}
			by[at] = true
		}
	}
	counts := 0
	for at, one := range q.items {
		if one.counts {
			counts++
			continue
		}
		// An item that is the same as another is grouped by with it.
		for other := range q.items {
			by[at] = by[at] || by[other] && q.items[other].is(one)
		}
	}
	if q.table.span == 0 {
		if counts != 1 {
			return r.no(s, "a question about exceptions without one count()")
		}
		if s.HasDistinct {
			return r.no(s, "DISTINCT beside a count")
		}
	} else if s.GroupBy == nil && !s.HasDistinct {
		return r.no(s, "a list of series without DISTINCT or GROUP BY")
	}
	for at, one := range q.items {
		if !one.counts && !by[at] && (s.GroupBy != nil || q.table.span == 0) {
			return r.no(s.SelectItems[at], "something selected that is not in GROUP BY")
		}
	}
	return nil
}

// selected finds what is ordered or grouped by among what is selected.
func (r *reader) selected(e chparser.Expr, q *question, clause string) (int, error) {
	one, err := r.item(e)
	if err != nil {
		return 0, err
	}
	for i := range q.items {
		if q.items[i].is(one) {
			return i, nil
		}
	}
	return 0, r.no(e, "%s of something that is not selected", clause)
}

// bare is an expression without parentheses around it.
func bare(e chparser.Expr) chparser.Expr {
	for {
		switch in := e.(type) {
		case *chparser.ColumnExpr:
			if in.Alias != nil {
				return e
			}
			e = in.Expr
		case *chparser.ParamExprList:
			if in.ColumnArgList != nil || in.Items == nil || in.Items.HasDistinct || len(in.Items.Items) != 1 {
				return e
			}
			e = in.Items.Items[0]
		default:
			return e
		}
	}
}

// called gives the arguments of a call, false where it has more to it than arguments.
func called(f *chparser.FunctionExpr) ([]chparser.Expr, bool) {
	if f.Params == nil {
		return nil, true
	}
	if f.Params.ColumnArgList != nil || f.Params.Items == nil || f.Params.Items.HasDistinct {
		return nil, false
	}
	return f.Params.Items.Items, true
}

// kindOf is what an expression is called.
func kindOf(e chparser.Expr) string {
	switch e := e.(type) {
	case *chparser.FunctionExpr:
		return "the function " + e.Name.Name
	case *chparser.Ident:
		return "the name " + e.Name
	case *chparser.Path:
		names := make([]string, len(e.Fields))
		for i, field := range e.Fields {
			names[i] = field.Name
		}
		return "the name " + strings.Join(names, ".")
	case *chparser.BinaryOperation:
		return "the operator " + string(e.Operation)
	case *chparser.UnaryExpr:
		return "the operator " + string(e.Kind)
	case *chparser.WindowFunctionExpr:
		return "a window function"
	case *chparser.ObjectParams, *chparser.IndexOperation:
		return "a part of a map, a list or a tuple"
	case *chparser.SelectQuery, *chparser.SubQuery:
		return "a subquery"
	case *chparser.CaseExpr:
		return "CASE"
	case *chparser.CastExpr:
		return "CAST"
	case *chparser.TernaryOperation:
		return "the operator ?:"
	case *chparser.IsNullExpr, *chparser.IsNotNullExpr:
		return "IS NULL"
	case *chparser.BetweenClause:
		return "BETWEEN"
	case *chparser.StringLiteral:
		return "a text"
	case *chparser.NumberLiteral:
		return "a number"
	case *chparser.IntervalExpr:
		return "an interval"
	case *chparser.ParamExprList, *chparser.ArrayParamList:
		return "a list"
	case *chparser.TableFunctionExpr:
		return "a table function"
	case *chparser.ColumnExpr:
		if e.Alias != nil {
			return "a name given to a part of an expression"
		}
		return kindOf(e.Expr)
	}
	return strings.TrimPrefix(fmt.Sprintf("%T", e), "*parser.")
}
