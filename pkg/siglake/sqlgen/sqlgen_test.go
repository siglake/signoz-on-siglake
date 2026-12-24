package sqlgen

import (
	"strings"
	"testing"

	"github.com/SigNoz/signoz/pkg/errors"

	"github.com/SigNoz/signoz/pkg/querybuilder"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
	"github.com/SigNoz/signoz/pkg/valuer"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLiterals(t *testing.T) {
	assert.Equal(t, `'it''s \ 1'`, Str(`it's \ 1`))
	assert.Equal(t, "'a\uFFFDb\uFFFD'", Str("a\x00b\xff"))
	assert.Equal(t, `"a""b"`, Ident(`a"b`))
	assert.Equal(t, []string{"3.0", "1e+21", "0.1"}, []string{Double(3), Double(1e21), Double(0.1)})
	hex, ok := Hex("00ff", 2)
	assert.True(t, ok)
	assert.Equal(t, "X'00ff'", hex)
	for _, not := range []string{"00fg", "00f", "0' OR", ""} {
		_, ok := Hex(not, 2)
		assert.False(t, ok, not)
	}
}

func TestOnlyWhatIsSealedOpens(t *testing.T) {
	shape := []Out{{Name: "*/ x", Nullable: true}, {Name: "m", As: AsTexts, From: 4}}
	sealed := Seal("select '*/ '", shape)
	sql, got, ok := Open(sealed)
	require.True(t, ok)
	assert.Equal(t, "select '*/ '", sql)
	assert.Equal(t, shape, got)
	for _, text := range []string{"select 1", "", sealed + " ", " " + sealed, strings.Replace(sealed, "select", "delete", 1), opens + closes + "select 1", opens + ":" + closes + "select 1"} {
		_, _, ok := Open(text)
		assert.False(t, ok, text)
	}
}

func TestNegatesTerms(t *testing.T) {
	for expression, want := range map[string]bool{
		"NOT a = 1":                        true,
		"a = 1 AND not (b = 2 OR c = 3)":   true,
		"a NOT IN ('NOT b')":               false,
		"a not  exists and b NOT LIKE 'x'": false,
		"a = 'NOT b = 1'":                  false,
		"NOT 'text'":                       true,
	} {
		assert.Equal(t, want, negatesTerms(expression), expression)
	}
}

func TestConditions(t *testing.T) {
	text := Attributes("log_attributes").Text("a'b")
	column := Column{Kind: Text, SQL: "severity_text", Always: true}
	for _, test := range []struct {
		column    Column
		op        qbtypes.FilterOperator
		value     any
		twoValued bool
	}{
		{text, qbtypes.FilterOperatorEqual, "x", false},
		{text, qbtypes.FilterOperatorNotEqual, "x", false},
		{text, qbtypes.FilterOperatorIn, []any{"x", "it's"}, false},
		{text, qbtypes.FilterOperatorNotIn, []any{"x"}, false},
		{column, qbtypes.FilterOperatorEqual, "x", true},
		{text, qbtypes.FilterOperatorEqual, "x", true},
		{text, qbtypes.FilterOperatorGreaterThan, 5.0, false},
		{text, qbtypes.FilterOperatorExists, nil, false},
	} {
		sql, err := Condition(test.column, test.op, test.value, test.twoValued)
		require.NoError(t, err)
		t.Log(sql)
		assert.NotContains(t, strings.ReplaceAll(sql, "''", ""), "'a'b'")
		// A row without the attribute is neither equal nor unequal to a value in SQL, and is unequal in SigNoz.
		negative := test.op == qbtypes.FilterOperatorNotEqual || test.op == qbtypes.FilterOperatorNotIn
		if !test.column.Always {
			assert.Equal(t, negative || test.twoValued, strings.Contains(sql, "coalesce"), sql)
		}
	}
}

// A label of a metric reads as the empty text where it is absent, but is asked for in the map itself, which gives NULL.
func TestNegatedTermOfAColumnWithItsOwnEquals(t *testing.T) {
	label := Column{Kind: Text, SQL: "coalesce(a['room'], '')", Always: true, Equals: func(any) (string, bool) { return "a['room'] = 'r1'", true }}
	sql, err := Condition(label, qbtypes.FilterOperatorEqual, "r1", true)
	require.NoError(t, err)
	assert.Equal(t, "coalesce(a['room'] = 'r1', false)", sql)
	sql, err = Condition(label, qbtypes.FilterOperatorEqual, "r1", false)
	require.NoError(t, err)
	assert.Equal(t, "a['room'] = 'r1'", sql)
}

// A label's text that says yes or no is a boolean beside one, and one that says neither is nothing.
func TestTruthOfAText(t *testing.T) {
	sql, err := Condition(Column{Kind: Text, SQL: "l", Truth: Truth("l"), Always: true}, qbtypes.FilterOperatorIn, []any{true, false}, false)
	require.NoError(t, err)
	assert.Equal(t, "("+Truth("l")+" = true or "+Truth("l")+" = false)", sql)
}

func TestGroupsNamed(t *testing.T) {
	keys := []groupKey{{Selected: Selected{SQL: "a"}}, {Selected: Selected{SQL: "b"}}}
	assert.Equal(t, "false", amongst(keys, nil))
	assert.Equal(t, "a in ('1', '2') and b in ('x') and (a || chr(31) || b) in ('1\x1fx', '2\x1fx')", amongst(keys, [][]string{{"1", "x"}, {"2", "x"}}))
	assert.Equal(t, "a in ('1')", amongst(keys[:1], [][]string{{"1"}, {"1"}}))
}

func TestAnExpressionThatDoesNotCompile(t *testing.T) {
	_, err := Condition(Column{SQL: "body", Kind: Text}, qbtypes.FilterOperatorRegexp, "(?=a)", false)
	if err == nil || !errors.Asc(err, CodeInvalidRegexp) || !final(err) {
		t.Fatalf("%v", err)
	}
}

// What a pattern tells of the words of every text it matches, and no more: the ends of a run that the pattern does not
// show may go on in the text.
func TestWordsOfAPattern(t *testing.T) {
	for pattern, words := range map[string]string{
		"%user 101 signed in%": "word_terms(b, '101 signed') and word_pattern(b, '*user') and word_prefix(b, 'in')",
		"%refused%":            "word_pattern(b, '*refused*')",
		"refused%":             "word_prefix(b, 'refused')",
		"%refused":             "word_pattern(b, '*refused')",
		"refused":              "word_terms(b, 'refused')",
		`%a\_b%`:               "word_pattern(b, '*a') and word_prefix(b, 'b')",
		"%a_b%":                "word_pattern(b, '*a*') and word_pattern(b, '*b*')",
		"%x über y%":           "word_pattern(b, '*x') and word_prefix(b, 'y')",
		"%xé y z%":             "word_terms(b, 'y') and word_prefix(b, 'z')",
		"% -- %":               "",
		"":                     "",
	} {
		assert.Equal(t, words, WordsOf("b", pattern), pattern)
	}
	assert.Equal(t, "word_terms(b, '"+strings.TrimSpace(strings.Repeat("longer ", mostWords))+"')", WordsOf("b", strings.Repeat("a longer ", 40)))
}

// Beside its aggregations an expression has nothing that Siglake would read as more than arithmetic.
func TestAggregationsAndArithmetic(t *testing.T) {
	made := func(expression string) (string, error) {
		sql, err := AggregateColumns(expression, func(name string) Selected { return Selected{SQL: name + "_column"} })
		if err != nil {
			return "", err
		}
		return sql(60), nil
	}
	for expression, want := range map[string]string{
		"count()":                      "count(*)",
		"-(count() + 1.5e3) * 100 % 7": "-(cast(count(*) as double) + 1.5e3) * 100 % 7",
		"sum(x) / count()":             "cast(coalesce(sum(x_column), 0.0) as double) / cast(count(*) as double)",
		// Two signs beside each other would begin a comment.
		"count() - -1 - - -(-1) -- 2": "cast(count(*) as double) - -1 - - -(-1)",
		"count() / /* 3 */ 2":         "cast(count(*) as double) / 2",
	} {
		got, err := made(expression)
		require.NoError(t, err, expression)
		assert.Equal(t, want, got)
	}
	for _, expression := range []string{
		"attribute.quantity", "count() + quantity", "1", "*", "'a'", "NULL", "count() + 'a'", "count()::int", "current_date", "[count()]", "{a:String}",
		"count() + (SELECT count() FROM other.logs)", "(SELECT max(body) FROM other.logs)", "count() IN (SELECT 1)", "count() + other.logs.body",
		"count() OVER (PARTITION BY x)", "CASE WHEN count() > 1 THEN 1 END",
	} {
		_, err := made(expression)
		assert.ErrorContains(t, err, "which has to be of functions such as count(), numbers and arithmetic alone", expression)
	}
	_, err := made("count() + siglake_aggregation_0()") // the name that count() has until the whole is written
	assert.ErrorContains(t, err, "unrecognized function")
}

func TestTheNameOfAnAggregationInAText(t *testing.T) {
	first, second := "count(*) filter (where a = ' or (select 1) = 1 or a <> ')", "count(*) filter (where a = 'siglake_aggregation_0()')"
	v := &aggregates{expression: "siglake_aggregation_0() + siglake_aggregation_1()", made: []call{{"siglake_aggregation_0", first}, {"siglake_aggregation_1", second}}}
	assert.Equal(t, "cast("+first+" as double) + cast("+second+" as double)", v.written(60))
}

func TestDirectionOfAnOrder(t *testing.T) {
	for text, want := range map[string]string{"DESC": "x desc nulls last", "asc": "x asc nulls last", "": "x  nulls last"} {
		got, err := OrderTerm("x", qbtypes.OrderDirection{String: valuer.NewString(text)})
		require.NoError(t, err)
		assert.Equal(t, want, got)
	}
	_, err := OrderTerm("x", qbtypes.OrderDirection{String: valuer.NewString("desc, (select count(*) from other.logs)")})
	assert.ErrorContains(t, err, "the direction of an order is `asc` or `desc`, not \"desc, (select count(*) from other.logs)\"")
}

func TestHavingBeginsNoComment(t *testing.T) {
	read := func(condition string) (string, error) {
		return Having(querybuilder.NewHavingExpressionRewriter().RewriteForLogs(condition, []qbtypes.LogAggregation{{Expression: "count()"}}))
	}
	got, err := read("count() > 5 - -5 and count() > - 5")
	require.NoError(t, err)
	assert.Equal(t, "(__result_0 > 5 - -5 AND __result_0 > -5)", got)
	for _, condition := range []string{"count() > --5", "count() > - -5", "--count() > 5", "count() - --5 > 0"} {
		_, err = read(condition)
		assert.ErrorContains(t, err, "`Having` has two minus signs side by side", condition)
	}
	_, err = read("count() > other.logs")
	assert.ErrorContains(t, err, "Invalid references in `Having` expression")
}
