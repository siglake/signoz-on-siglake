package sqlgen

import (
	"fmt"
	"math"
	"strings"

	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
)

// Kind is what a column's SQL gives.
type Kind int

const (
	Text Kind = iota
	Number
	// Whole is a number that is always whole: a column of the table that counts.
	Whole
	Bool
)

// Column is what a key reads from a Siglake table.
type Column struct {
	Kind Kind
	// SQL is the value in its own type, NULL in a row without the key.
	SQL string
	// Always: every row has a value, as a column of ClickHouse's table does, whose empty value stands for none.
	Always bool
	// Held is the test that a row has the key where Always is set and the empty value is not the sign of none.
	Held string
	// AsText is the value as text, empty to have it made of SQL.
	AsText string
	// Equals is a condition for "is this value" that the table's index can answer where `SQL = value` is not one,
	// nil otherwise. It gives false in place of a condition where it has none for the value.
	Equals func(value any) (string, bool)
	// Among is Equals for a list of values, "is one of these", nil where Equals is asked for each.
	Among func(values []any) (string, bool)
	// Truth is the value as a boolean, for a comparison with one, where text that says true or false is as good as one.
	// Without it such text is compared with the words.
	Truth string
	// FilterOnly: the key filters and cannot be selected.
	FilterOnly bool
}

// zero is what ClickHouse's maps and columns hold where a row has no value, and what a negative operator compares
// there: a row without the key is one that does not have the value.
func (c Column) zero() string {
	switch c.Kind {
	case Text:
		return "''"
	case Bool:
		return "false"
	case Whole:
		return "0"
	}
	return "0.0"
}

// Exists is the test that a row has the key: for a column every row has, that its value is not the empty one.
func (c Column) Exists() string {
	if c.Held != "" {
		return c.Held
	}
	if c.Always {
		return fmt.Sprintf("%s <> %s", c.SQL, c.zero())
	}
	return c.SQL + " is not null"
}

// Lacks is the test that it has not.
func (c Column) Lacks() string {
	if c.Held != "" {
		return "not " + c.Held
	}
	if c.Always {
		return fmt.Sprintf("%s = %s", c.SQL, c.zero())
	}
	return c.SQL + " is null"
}

// filled is SQL with ClickHouse's empty value where the row has none.
func (c Column) filled() string {
	if c.Always {
		return c.SQL
	}
	return fmt.Sprintf("coalesce(%s, %s)", c.SQL, c.zero())
}

// Texted is the column's value as text, as ClickHouse's toString gives it.
func (c Column) Texted() string {
	switch {
	case c.AsText != "":
		return c.AsText
	case c.Kind == Text:
		return c.SQL
	case c.Kind == Number:
		return DoubleText(c.SQL)
	}
	return fmt.Sprintf("cast(%s as varchar)", c.SQL)
}

func (c Column) textZero() string {
	switch c.Kind {
	case Text:
		return "''"
	case Bool:
		return "'false'"
	}
	return "'0'"
}

// DoubleText writes a decimal as ClickHouse does: a whole one without a point.
func DoubleText(sql string) string {
	return fmt.Sprintf("case when abs(%[1]s) < 1e18 and %[1]s = trunc(%[1]s) then cast(cast(%[1]s as bigint) as varchar) else cast(%[1]s as varchar) end", sql)
}

// Numbered is the column's value as a decimal, NULL where it is not one.
func (c Column) Numbered() string {
	switch c.Kind {
	case Text:
		return fmt.Sprintf("try_cast(%s as double)", c.SQL)
	case Bool:
		return fmt.Sprintf("cast(cast(%s as int) as double)", c.SQL)
	case Whole:
		return fmt.Sprintf("cast(%s as double)", c.SQL)
	}
	return c.SQL
}

// Truth reads a text as ClickHouse reads one for a boolean, NULL where it says neither.
func Truth(sql string) string {
	return fmt.Sprintf("case when lower(%[1]s) in ('true', '1', 't', 'yes', 'y', 'on', 'enable', 'enabled') then true when lower(%[1]s) in ('false', '0', 'f', 'no', 'n', 'off', 'disable', 'disabled') then false end", sql)
}

// Attributes is a set of attributes in its four maps: log_attributes, resource_attributes and so on.
type Attributes string

// Text is the key's value where it was sent as text.
func (a Attributes) Text(name string) Column {
	return Column{Kind: Text, SQL: fmt.Sprintf("%s[%s]", a, Str(name))}
}

// Number is the key's value where it was sent as a number, whole or decimal.
func (a Attributes) Number(name string) Column {
	whole, decimal := a.Whole(name), a.Decimal(name)
	return Column{
		Kind:   Number,
		SQL:    fmt.Sprintf("coalesce(cast(%s as double), %s)", whole, decimal),
		AsText: fmt.Sprintf("coalesce(cast(%s as varchar), %s)", whole, DoubleText(decimal)),
		Equals: func(value any) (string, bool) {
			f, ok := number(value)
			if !ok {
				return "", false
			}
			if i := int64(f); float64(i) == f && f < 1<<62 && f > -1<<62 {
				if exact, ok := value.(int64); ok {
					i = exact
				}
				return fmt.Sprintf("(%s = %s or %s = %s)", whole, Int(i), decimal, Double(f)), true
			}
			return fmt.Sprintf("%s = %s", decimal, Double(f)), true
		},
		Among: func(values []any) (string, bool) {
			var wholes, decimals []string
			for _, value := range values {
				f, ok := number(value)
				if !ok {
					return "", false
				}
				if exact, ok := value.(int64); ok {
					wholes = append(wholes, Int(exact))
				} else if f == math.Trunc(f) && math.Abs(f) < 1<<62 {
					wholes = append(wholes, Int(int64(f)))
				}
				decimals = append(decimals, Double(f))
			}
			cond := fmt.Sprintf("%s in (%s)", decimal, strings.Join(decimals, ", "))
			if len(wholes) > 0 {
				cond = fmt.Sprintf("(%s in (%s) or %s)", whole, strings.Join(wholes, ", "), cond)
			}
			return cond, true
		},
	}
}

// Whole and Decimal are the two readings of Number apart.
func (a Attributes) Whole(name string) string   { return fmt.Sprintf("%s_int[%s]", a, Str(name)) }
func (a Attributes) Decimal(name string) string { return fmt.Sprintf("%s_double[%s]", a, Str(name)) }

// Bool is the key's value where it was sent as a boolean.
func (a Attributes) Bool(name string) Column {
	return Column{Kind: Bool, SQL: fmt.Sprintf("%s_bool[%s]", a, Str(name))}
}

// Any is the key's value as text whatever it was sent as, which is how SigNoz stores a resource's and a scope's.
func (a Attributes) Any(name string) Column {
	return Column{Kind: Text, SQL: fmt.Sprintf("attribute(%s, %s)", a, Str(name))}
}

// Of is the key in the map its data type names, false when it names none.
func (a Attributes) Of(name string, dataType telemetrytypes.FieldDataType) (Column, bool) {
	switch dataType {
	case telemetrytypes.FieldDataTypeString:
		return a.Text(name), true
	case telemetrytypes.FieldDataTypeInt64, telemetrytypes.FieldDataTypeFloat64, telemetrytypes.FieldDataTypeNumber:
		return a.Number(name), true
	case telemetrytypes.FieldDataTypeBool:
		return a.Bool(name), true
	}
	return Column{}, false
}

// Maps names the set's four maps, for a select list.
func (a Attributes) Maps() []string {
	return []string{string(a), string(a) + "_int", string(a) + "_double", string(a) + "_bool"}
}

// Texts are the set's names and values made texts to look through, a line a name or value. Those of the decimal that is
// named hidden are left out: it is not the sender's, and nobody is shown it.
func (a Attributes) Texts(hidden string) []string {
	var texts []string
	for i, m := range a.Maps() {
		keys, values := fmt.Sprintf("map_keys(%s)", m), fmt.Sprintf("map_values(%s)", m)
		if m == string(a)+"_double" && hidden != "" {
			keys, values = fmt.Sprintf("array_remove(%s, %s)", keys, Str(hidden)), fmt.Sprintf("array_remove(%s, coalesce(%s, cast('NaN' as double)))", values, a.Decimal(hidden))
		}
		if i > 0 {
			values = fmt.Sprintf("arrow_cast(%s, 'List(Utf8)')", values)
		}
		texts = append(texts, fmt.Sprintf("array_to_string(%s, chr(10))", keys), fmt.Sprintf("array_to_string(%s, chr(10))", values))
	}
	return texts
}

// Family merges the columns of the spellings of one field, the current one first: the first that has a value.
func Family(members []Column, maps []*telemetrytypes.ValueMap) Column {
	kind := members[0].Kind
	reads := make([]string, 0, len(members))
	for i, member := range members {
		read := member.SQL
		if i < len(maps) && maps[i] != nil {
			read = translated(read, maps[i])
		}
		if kind == Text {
			read = fmt.Sprintf("nullif(%s, '')", read)
		}
		reads = append(reads, read)
	}
	merged := Column{Kind: kind, SQL: "coalesce(" + strings.Join(reads, ", ") + ")"}
	if kind != Text {
		return merged
	}
	merged.Equals = func(value any) (string, bool) {
		wanted, ok := value.(string)
		if !ok || wanted == "" {
			return "", false
		}
		// The value under the current spelling, or under an older one in a row without the ones before it.
		var ways, before []string
		for i, member := range members {
			stored := []string{wanted}
			if i < len(maps) && maps[i] != nil {
				stored = maps[i].StoredValues(wanted)
				if translates(maps[i], wanted) {
					stored = remove(stored, wanted)
				}
			}
			if len(stored) > 0 {
				is := fmt.Sprintf("%s in (%s)", member.SQL, Strs(stored))
				if len(stored) == 1 {
					is = fmt.Sprintf("%s = %s", member.SQL, Str(stored[0]))
				}
				ways = append(ways, strings.Join(append([]string{is}, before...), " and "))
			}
			before = append(before, fmt.Sprintf("coalesce(%s, '') = ''", member.SQL))
		}
		if len(ways) == 0 {
			return "false", true
		}
		return "(" + strings.Join(ways, " or ") + ")", true
	}
	return merged
}

func translated(read string, m *telemetrytypes.ValueMap) string {
	var b strings.Builder
	fmt.Fprintf(&b, "case %s", read)
	for i := range m.Stored {
		fmt.Fprintf(&b, " when %s then %s", Str(m.Stored[i]), Str(m.Current[i]))
	}
	fmt.Fprintf(&b, " else %s end", read)
	return b.String()
}

// translates reports whether the map turns the value itself, where a member stores it, into another.
func translates(m *telemetrytypes.ValueMap, value string) bool {
	for i, stored := range m.Stored {
		if stored == value {
			return m.Current[i] != value
		}
	}
	return false
}

func remove(values []string, value string) []string {
	out := values[:0:0]
	for _, v := range values {
		if v != value {
			out = append(out, v)
		}
	}
	return out
}
