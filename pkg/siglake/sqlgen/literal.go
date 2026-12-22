// Package sqlgen writes the DataFusion SQL that Siglake's reader answers: literals, the columns a key reads, filter
// conditions and aggregations. Siglake takes no bound parameters, so every value is written into the text here, and
// nowhere else.
package sqlgen

import (
	"math"
	"strconv"
	"strings"
	"time"
)

// Str is a text literal. A quote is doubled; a backslash is an ordinary character to DataFusion.
func Str(s string) string {
	s = strings.ReplaceAll(strings.ToValidUTF8(s, "\uFFFD"), "\x00", "\uFFFD")
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

// Strs is a list of text literals, for IN.
func Strs(values []string) string {
	out := make([]string, len(values))
	for i, v := range values {
		out[i] = Str(v)
	}
	return strings.Join(out, ", ")
}

// Double is a DOUBLE literal: always with a point or an exponent, so that arithmetic with it is never a whole
// number's.
func Double(f float64) string {
	switch {
	case math.IsNaN(f):
		return "cast('NaN' as double)"
	case math.IsInf(f, 1):
		return "cast('Infinity' as double)"
	case math.IsInf(f, -1):
		return "cast('-Infinity' as double)"
	}
	s := strconv.FormatFloat(f, 'g', -1, 64)
	if !strings.ContainsAny(s, ".e") {
		s += ".0"
	}
	return s
}

// Int is a BIGINT literal.
func Int(i int64) string { return strconv.FormatInt(i, 10) }

// Ident is a quoted name.
func Ident(name string) string { return `"` + strings.ReplaceAll(name, `"`, `""`) + `"` }

// Hex is a binary literal of an identifier's hexadecimal text, false when the text is not one of so many bytes.
func Hex(s string, bytes int) (string, bool) {
	if len(s) != 2*bytes {
		return "", false
	}
	for _, c := range []byte(s) {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return "", false
		}
	}
	return "X'" + s + "'", true
}

// Timestamp is a literal of the tables' `timestamp` column, whole microseconds, from nanoseconds.
func Timestamp(ns int64) string {
	return "timestamp '" + time.Unix(0, ns).UTC().Format("2006-01-02T15:04:05.000000") + "'"
}

var likeEscapes = strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)

// LikeText is a text as LIKE takes it for just that text.
func LikeText(text string) string { return likeEscapes.Replace(text) }
