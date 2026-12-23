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

// pattern takes a pattern of LIKE apart. False is one with a backslash before anything but a sign of patterns, which
// ClickHouse and Siglake read differently.
func pattern(text string) ([]sign, bool) {
	var signs []sign
	runes := []rune(text)
	for i := 0; i < len(runes); i++ {
		switch c := runes[i]; c {
		case '%':
			signs = append(signs, sign{any: true})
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

func meets(text string, signs []sign) bool {
	switch {
	case len(signs) == 0:
		return text == ""
	case signs[0].any:
		return meets(text, signs[1:]) || text != "" && meets(text[1:], signs)
	}
	return text != "" && (signs[0].one || signs[0].is == rune(text[0])) && meets(text[1:], signs[1:])
}

// before gives the patterns of which a text meets one where the text with an end to it meets the whole: the end, which
// is of ASCII, meets the rest of it.
func before(signs []sign, end string) []string {
	if end == "" {
		return []string{written(signs)}
	}
	var patterns []string
	for i := range signs {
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
