package chsql

import (
	"strings"
	"unicode/utf8"
)

// escapes are the characters that ClickHouse writes with a backslash and another.
var escapes = map[byte]byte{'a': '\a', 'b': '\b', 'e': '\x1b', 'f': '\f', 'n': '\n', 'r': '\r', 't': '\t', 'v': '\v', '0': 0}

// unescaped is the text that a literal stands for, given what is between its quotes. ClickHouse keeps the backslash
// before a character that needs none, for the sake of patterns. False is a text that is not UTF-8, or not complete.
func unescaped(literal string) (string, bool) {
	var b strings.Builder
	for i := 0; i < len(literal); i++ {
		c := literal[i]
		if c == '\'' { // which is written twice
			i++
		}
		if c != '\\' {
			b.WriteByte(c)
			continue
		}
		if i++; i == len(literal) {
			return "", false
		}
		switch c = literal[i]; {
		case c == 'x':
			if i+2 >= len(literal) {
				return "", false
			}
			high, low := strings.IndexByte(digits, lower(literal[i+1])), strings.IndexByte(digits, lower(literal[i+2]))
			if high < 0 || low < 0 {
				return "", false
			}
			b.WriteByte(byte(high<<4 | low))
			i += 2
		case c == 'N': // no character at all
		case escapes[c] != 0 || c == '0':
			b.WriteByte(escapes[c])
		case strings.IndexByte("\\'\"`/", c) >= 0 || c < ' ':
			b.WriteByte(c)
		default:
			b.WriteByte('\\')
			b.WriteByte(c)
		}
	}
	return b.String(), utf8.ValidString(b.String())
}

const digits = "0123456789abcdef"

func lower(c byte) byte {
	if c >= 'A' && c <= 'F' {
		return c + 'a' - 'A'
	}
	return c
}

// sign is one of a pattern's: a character, any one (one) or any number of them (any).
type sign struct {
	is       rune
	one, any bool
}

// mostSigns is how many signs a pattern may have. To compare it with a text can take as many steps as both have signs, one
// times the other.
const mostSigns = 1000

// pattern takes a pattern of LIKE apart, several % in a row as one, which say no more. False is one with a backslash before
// anything but a sign of patterns, which ClickHouse and Siglake read differently.
func pattern(text string) ([]sign, bool) {
	var signs []sign
	runes := []rune(text)
	for i := 0; i < len(runes); i++ {
		switch c := runes[i]; c {
		case '%':
			if len(signs) == 0 || !signs[len(signs)-1].any {
				signs = append(signs, sign{any: true})
			}
		case '_':
			signs = append(signs, sign{one: true})
		case '\\':
			if i++; i == len(runes) || !strings.ContainsRune(`%_\`, runes[i]) {
				return nil, false
			}
			signs = append(signs, sign{is: runes[i]})
		default:
			signs = append(signs, sign{is: c})
		}
	}
	return signs, true
}

func written(signs []sign) string {
	var b strings.Builder
	for _, s := range signs {
		switch {
		case s.any:
			b.WriteByte('%')
		case s.one:
			b.WriteByte('_')
		default:
			if strings.ContainsRune(`%_\`, s.is) {
				b.WriteByte('\\')
			}
			b.WriteRune(s.is)
		}
	}
	return b.String()
}

// meets compares a text of ASCII with a pattern.
func meets(text string, signs []sign) bool {
	// Where what follows a % is not there, it takes one more character. Those before it need not be looked at again: what
	// the last one can take, it can take as well.
	i, at, any, taken := 0, 0, -1, 0
	for i < len(text) || at < len(signs) {
		switch {
		case at < len(signs) && signs[at].any:
			any, taken = at, i
			at++
		case at < len(signs) && i < len(text) && (signs[at].one || signs[at].is == rune(text[i])):
			at++
			i++
		case any >= 0 && taken < len(text):
			taken++
			at, i = any+1, taken
		default:
			return false
		}
	}
	return true
}

// before gives the patterns of which a text meets one where the text with an end to it meets the whole: the end, which
// is of ASCII, meets the rest of it. They are few, since the rest has no more signs than the end but for the %.
func before(signs []sign, end string) []string {
	if end == "" {
		return []string{written(signs)}
	}
	first := len(signs)
	for left := len(end); first > 0 && (left > 0 || signs[first-1].any); first-- {
		if !signs[first-1].any {
			left--
		}
	}
	var patterns []string
	for i := first; i < len(signs); i++ {
		if !meets(end, signs[i:]) {
			continue
		}
		upto := signs[:i]
		if signs[i].any { // which may begin before the end
			upto = signs[:i+1]
		}
		if p := written(upto); len(patterns) == 0 || patterns[len(patterns)-1] != p {
			patterns = append(patterns, p)
		}
	}
	return patterns
}
