package sqlgen

import (
	"context"
	"fmt"
	"strings"

	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
)

// List is a question for records themselves: log records or spans.
type List struct {
	Source  Source
	Asker   Asker
	Options FilterOptions
	From    string
	// Where are conditions beside the filter and the time.
	Where      []string
	Start, End uint64
	Filter     string
	// Selects and Shape are the columns an answer has before those of Fields.
	Selects []string
	Shape   []Out
	Fields  []Field
	Order   []qbtypes.OrderBy
	// Limit is always set.
	Limit, Offset int
}

// Field is a key made a column of the answer under the name SigNoz's reader of answers takes it by.
type Field struct {
	Key  *telemetrytypes.TelemetryFieldKey
	Name string
	// As and From are Out's.
	As   string
	From int
	// SQL is given for a column that is not a key's.
	SQL string
}

// FieldName is the name of the i-th field that was chosen for an answer.
func FieldName(i int, name string) string { return fmt.Sprintf("__SELECT_KEY_%d_%s", i, name) }

// Statement writes the list, having asked where it ends if it is ordered by the time.
func (l *List) Statement(ctx context.Context) (*qbtypes.Statement, Filter, error) {
	selects, shape := append([]string{}, l.Selects...), append([]Out{}, l.Shape...)
	var warnings []string
	for _, field := range l.Fields {
		if field.SQL != "" {
			selects = append(selects, field.SQL)
			shape = append(shape, Out{Name: field.Name, As: field.As, From: field.From})
			continue
		}
		selected, err := Select(ctx, l.Source, l.Options.Query, field.Key, telemetrytypes.FieldDataTypeUnspecified, l.Options.Keys)
		if err != nil {
			return nil, Filter{}, err
		}
		warnings = append(warnings, selected.Warnings...)
		selects = append(selects, selected.SQL)
		shape = append(shape, Out{Name: field.Name, Nullable: selected.Nullable, As: field.As})
	}

	filter, err := Where(ctx, l.Source, l.Filter, l.Options)
	if err != nil {
		return nil, Filter{}, err
	}
	conds := append(Between(l.Start, l.End), l.Where...)
	if filter.SQL != "" {
		conds = append(conds, filter.SQL)
	}
	var orders, ordered []string
	byTime := false
	for i := range l.Order {
		order := &l.Order[i]
		selected, err := Select(ctx, l.Source, l.Options.Query, &order.Key.TelemetryFieldKey, telemetrytypes.FieldDataTypeUnspecified, l.Options.Keys)
		if err != nil {
			return nil, Filter{}, err
		}
		warnings = append(warnings, selected.Warnings...)
		term := selected.SQL
		if strings.Contains(term, "attribute(") {
			// The reader takes its function in a select list and not in an order: a column behind those of the answer.
			term = fmt.Sprintf("o%d", i)
			ordered = append(ordered, fmt.Sprintf("%s as %s", selected.SQL, term))
			shape = append(shape, Out{As: AsNothing})
		}
		if i == 0 {
			byTime = term == "timestamp_ns"
		}
		if term, err = OrderTerm(term, order.Direction); err != nil {
			return nil, Filter{}, err
		}
		orders = append(orders, term)
	}
	if byTime {
		edge, err := l.edge(ctx, conds, l.Order[0].Direction)
		if err != nil {
			return nil, Filter{}, err
		}
		conds = append(conds, edge)
	}

	column := 0
	for i := range selects {
		// A column of the answer that is made of several of the table's is several here.
		if !strings.Contains(selects[i], "\x00") {
			selects[i] = fmt.Sprintf("%s as c%d", selects[i], column)
			column++
			continue
		}
		parts := strings.Split(selects[i], "\x00")
		for j := range parts {
			parts[j] = fmt.Sprintf("%s as c%d", parts[j], column)
			column++
		}
		selects[i] = strings.Join(parts, ", ")
	}
	sql := fmt.Sprintf("select %s from %s%s", strings.Join(append(selects, ordered...), ", "), l.From, where(conds))
	if len(orders) > 0 {
		sql += " order by " + strings.Join(orders, ", ")
	}
	sql += fmt.Sprintf(" limit %d", l.Limit)
	if l.Offset > 0 {
		sql += fmt.Sprintf(" offset %d", l.Offset)
	}
	return &qbtypes.Statement{Query: Seal(sql, shape), Warnings: append(filter.Warnings, warnings...), WarningsDocURL: filter.WarningsDocURL}, filter, nil
}

// Several puts the table's columns that one column of the answer is made of together, for Selects and Field.SQL.
func Several(columns ...string) string { return strings.Join(columns, "\x00") }

// edge finds how far a list of so many records reaches by time alone, which the reader answers without reading the
// range: ordered by time and by more it would read every row of it, and with all of a record's columns it would read
// them of many more records than it gives. The list is then asked for within that reach, and records of one nanosecond
// stay in the order of what is after the time. A range without a record is not read a second time. The direction is one that
// OrderTerm has let pass.
func (l *List) edge(ctx context.Context, conds []string, direction qbtypes.OrderDirection) (string, error) {
	asked, err := l.Asker.Ask(ctx, fmt.Sprintf("select timestamp_ns from %s%s order by timestamp_ns %s limit %d", l.From, where(conds), direction.StringValue(), l.Limit+max(l.Offset, 0)))
	if err != nil {
		return "", err
	}
	defer asked.Close()
	var ns int64
	found := false
	for asked.Next() {
		if err := asked.Scan(&ns); err != nil {
			return "", err
		}
		found = true
	}
	if err := asked.Err(); err != nil {
		return "", err
	}
	if !found {
		return "false", nil
	}
	if direction == qbtypes.OrderDirectionAsc {
		return fmt.Sprintf("timestamp_ns <= %d", ns), nil
	}
	return fmt.Sprintf("timestamp_ns >= %d", ns), nil
}
