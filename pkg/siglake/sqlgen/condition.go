package sqlgen

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/SigNoz/signoz/pkg/querybuilder"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
)

// number is a filter's operand as a number, false when it is not one.
func number(value any) (float64, bool) {
	switch v := value.(type) {
	case float64:
		return v, true
	case float32:
		return float64(v), true
	case int:
		return float64(v), true
	case int32:
		return float64(v), true
	case int64:
		return float64(v), true
	case uint8:
		return float64(v), true
	case uint32:
		return float64(v), true
	case uint64:
		return float64(v), true
	case json.Number:
		f, err := v.Float64()
		return f, err == nil
	}
	return 0, false
}

func allNumbers(values []any) bool {
	for _, v := range values {
		if _, ok := number(v); !ok {
			return false
		}
	}
	return true
}

// numberLiteral writes a number for a comparison with a column of the kind.
func numberLiteral(kind Kind, f float64) string {
	if kind == Whole && f == math.Trunc(f) && math.Abs(f) < 1<<62 {
		return Int(int64(f))
	}
	return Double(f)
}

var signs = map[qbtypes.FilterOperator]string{
	qbtypes.FilterOperatorEqual:           "=",
	qbtypes.FilterOperatorNotEqual:        "<>",
	qbtypes.FilterOperatorGreaterThan:     ">",
	qbtypes.FilterOperatorGreaterThanOrEq: ">=",
	qbtypes.FilterOperatorLessThan:        "<",
	qbtypes.FilterOperatorLessThanOrEq:    "<=",
}

// side is one side of a comparison: what the column gives in the type of the operand, and what stands there for a row
// without the key when the operator is a negative one. No stand-in means that such a row does not match, as where
// ClickHouse's own cast gives NULL.
type side struct {
	sql     string
	standIn string
}

func (s side) of(op qbtypes.FilterOperator) string {
	if s.standIn != "" && negative(op) {
		return fmt.Sprintf("coalesce(%s, %s)", s.sql, s.standIn)
	}
	return s.sql
}

func negative(op qbtypes.FilterOperator) bool {
	switch op {
	case qbtypes.FilterOperatorNotEqual, qbtypes.FilterOperatorNotLike, qbtypes.FilterOperatorNotILike,
		qbtypes.FilterOperatorNotContains, qbtypes.FilterOperatorNotRegexp, qbtypes.FilterOperatorNotBetween, qbtypes.FilterOperatorNotIn:
		return true
	}
	return false
}

func (c Column) native() side {
	if c.Always {
		return side{sql: c.SQL}
	}
	return side{c.SQL, c.zero()}
}

func (c Column) texted() side {
	if c.Always {
		return side{sql: c.Texted()}
	}
	return side{c.Texted(), c.textZero()}
}

func (c Column) numbered() side {
	switch {
	case c.Kind == Text:
		return side{sql: c.Numbered()}
	case c.Always:
		return side{sql: c.SQL}
	}
	return side{c.SQL, c.zero()}
}

// Condition is one operator on one column. A comparison between types follows SigNoz's own rules
// (querybuilder.DataTypeCollisionHandledFieldName): text against a number is compared as a number, a number against
// text as text unless the text is a number and the operator orders.
//
// twoValued has the condition be false, and not NULL, in a row without the key. It is asked for where the filter
// negates whole terms, since NOT NULL is not true; it is not always so because the added test keeps a condition from
// being answered by the table's index alone.
func Condition(c Column, op qbtypes.FilterOperator, value any, twoValued bool) (string, error) {
	cond, err := condition(c, op, value)
	// A column's own way to ask for a value (Equals, Among) reads the map, even where the column itself never reads NULL.
	never := c.Always && c.Equals == nil && c.Among == nil
	if err != nil || !twoValued || never || negative(op) || op == qbtypes.FilterOperatorExists || op == qbtypes.FilterOperatorNotExists {
		return cond, err
	}
	return fmt.Sprintf("coalesce(%s, false)", cond), nil
}

func condition(c Column, op qbtypes.FilterOperator, value any) (string, error) {
	switch op {
	case qbtypes.FilterOperatorExists:
		return c.Exists(), nil
	case qbtypes.FilterOperatorNotExists:
		return c.Lacks(), nil
	case qbtypes.FilterOperatorIn, qbtypes.FilterOperatorNotIn:
		values, ok := value.([]any)
		if !ok {
			return "", qbtypes.ErrInValues
		}
		return listed(c, op, values)
	case qbtypes.FilterOperatorBetween, qbtypes.FilterOperatorNotBetween:
		values, ok := value.([]any)
		if !ok || len(values) != 2 {
			return "", qbtypes.ErrBetweenValues
		}
		return between(c, op, values)
	}
	if op.IsStringSearchOperator() {
		return searched(c.texted().of(op), op, querybuilder.FormatValueForContains(value))
	}
	sign, ok := signs[op]
	if !ok {
		return "", qbtypes.ErrUnsupportedOperator
	}

	if op == qbtypes.FilterOperatorEqual && c.Equals != nil {
		if cond, ok := c.Equals(value); ok {
			return cond, nil
		}
	}
	if f, ok := number(value); ok {
		if c.Kind == Bool {
			return fmt.Sprintf("cast(%s as int) %s %s", c.native().of(op), sign, Double(f)), nil
		}
		return fmt.Sprintf("%s %s %s", c.numbered().of(op), sign, numberLiteral(c.Kind, f)), nil
	}
	switch v := value.(type) {
	case bool:
		if c.Truth != "" {
			return fmt.Sprintf("%s %s %t", c.Truth, sign, v), nil
		}
		if c.Kind == Bool {
			return fmt.Sprintf("%s %s %t", c.native().of(op), sign, v), nil
		}
		return fmt.Sprintf("%s %s %s", c.texted().of(op), sign, Str(strconv.FormatBool(v))), nil
	case string:
		if (c.Kind == Number || c.Kind == Whole) && op.IsComparisonOperator() {
			if f, err := strconv.ParseFloat(v, 64); err == nil {
				return fmt.Sprintf("%s %s %s", c.numbered().of(op), sign, numberLiteral(c.Kind, f)), nil
			}
		}
		return fmt.Sprintf("%s %s %s", c.texted().of(op), sign, Str(v)), nil
	}
	return "", Unsupportedf("a comparison with %T", value)
}

// searched is an operator that looks for a pattern in text.
func searched(sql string, op qbtypes.FilterOperator, pattern string) (string, error) {
	if op == qbtypes.FilterOperatorRegexp || op == qbtypes.FilterOperatorNotRegexp {
		if _, err := Regexp(pattern); err != nil {
			return "", err
		}
	}
	switch op {
	case qbtypes.FilterOperatorLike:
		return fmt.Sprintf("%s like %s", sql, Str(pattern)), nil
	case qbtypes.FilterOperatorNotLike:
		return fmt.Sprintf("%s not like %s", sql, Str(pattern)), nil
	case qbtypes.FilterOperatorILike:
		return fmt.Sprintf("%s ilike %s", sql, Str(pattern)), nil
	case qbtypes.FilterOperatorNotILike:
		return fmt.Sprintf("%s not ilike %s", sql, Str(pattern)), nil
	case qbtypes.FilterOperatorContains:
		return fmt.Sprintf("%s ilike %s", sql, Str("%"+pattern+"%")), nil
	case qbtypes.FilterOperatorNotContains:
		return fmt.Sprintf("%s not ilike %s", sql, Str("%"+pattern+"%")), nil
	case qbtypes.FilterOperatorRegexp:
		return fmt.Sprintf("regexp_like(%s, %s)", sql, Str(pattern)), nil
	case qbtypes.FilterOperatorNotRegexp:
		return fmt.Sprintf("not regexp_like(%s, %s)", sql, Str(pattern)), nil
	}
	return "", qbtypes.ErrUnsupportedOperator
}

// listed is IN: each item is compared as it would be alone, and the texts are given to the index as one list.
func listed(c Column, op qbtypes.FilterOperator, values []any) (string, error) {
	each, joins := qbtypes.FilterOperatorEqual, " or "
	if op == qbtypes.FilterOperatorNotIn {
		each, joins = qbtypes.FilterOperatorNotEqual, " and "
	} else if c.Among != nil && len(values) > 1 {
		if cond, ok := c.Among(values); ok {
			return cond, nil
		}
	}
	var texts []string
	var conds []string
	for _, value := range values {
		if v, ok := value.(string); ok && c.Equals == nil {
			texts = append(texts, v)
			continue
		}
		cond, err := condition(c, each, value)
		if err != nil {
			return "", err
		}
		conds = append(conds, cond)
	}
	if len(texts) > 0 {
		in := "in"
		if op == qbtypes.FilterOperatorNotIn {
			in = "not in"
		}
		conds = append(conds, fmt.Sprintf("%s %s (%s)", c.texted().of(op), in, Strs(texts)))
	}
	if len(conds) == 0 {
		return strconv.FormatBool(op == qbtypes.FilterOperatorNotIn), nil
	}
	if len(conds) == 1 {
		return conds[0], nil
	}
	return "(" + strings.Join(conds, joins) + ")", nil
}

func between(c Column, op qbtypes.FilterOperator, values []any) (string, error) {
	word := "between"
	if op == qbtypes.FilterOperatorNotBetween {
		word = "not between"
	}
	if allNumbers(values) && c.Kind != Bool {
		low, _ := number(values[0])
		high, _ := number(values[1])
		return fmt.Sprintf("%s %s %s and %s", c.numbered().of(op), word, numberLiteral(c.Kind, low), numberLiteral(c.Kind, high)), nil
	}
	return fmt.Sprintf("%s %s %s and %s", c.texted().of(op), word, Str(fmt.Sprintf("%v", values[0])), Str(fmt.Sprintf("%v", values[1]))), nil
}
