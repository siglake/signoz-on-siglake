package sqlgen

import (
	"fmt"
	"sort"
	"strings"
)

// mostWords is how many words of a pattern are asked for.
const mostWords = 16

// WordsOf is what every text that matches the LIKE pattern has among its words, as conditions on a column whose words
// the table's index holds: it finds the rows, and the pattern itself then judges them. A word is a run of letters and
// digits, so one that the pattern shows both ends of is a word of the text, and one it shows one end of is the start or
// the end of one. Empty where the pattern tells no word.
//
// Only ASCII is read, and a run beside any other character is left out: which of those are letters is Siglake's to say.
func WordsOf(column, pattern string) string {
	type run struct {
		text        string
		left, right bool // whether that end is the end of a word
	}
	var runs []run
	var text strings.Builder
	left, foreign := true, false
	end := func(right bool) {
		if text.Len() > 0 && !foreign {
			runs = append(runs, run{text.String(), left, right})
		}
		text.Reset()
		left, foreign = right, false
	}
	escaped := false
	for _, r := range pattern {
		switch {
		case r == '\\' && !escaped:
			escaped = true
			continue
		case (r == '%' || r == '_') && !escaped:
			end(false)
		case r >= 0x80:
			text.WriteByte('?')
			foreign = true
		case r >= '0' && r <= '9' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z':
			text.WriteRune(r)
		default:
			end(true)
		}
		escaped = false
	}
	end(true)

	// A few of them find the rows as well as all do: of a long text the longest are asked for.
	if len(runs) > mostWords {
		sort.SliceStable(runs, func(i, j int) bool { return len(runs[i].text) > len(runs[j].text) })
		runs = runs[:mostWords]
	}

	var whole, conds []string
	for _, r := range runs {
		if r.left && r.right {
			whole = append(whole, r.text)
		}
	}
	if len(whole) > 0 {
		conds = append(conds, fmt.Sprintf("word_terms(%s, %s)", column, Str(strings.Join(whole, " "))))
	}
	for _, r := range runs {
		switch {
		case r.left && r.right:
		case r.left:
			conds = append(conds, fmt.Sprintf("word_prefix(%s, %s)", column, Str(r.text)))
		case r.right:
			conds = append(conds, fmt.Sprintf("word_pattern(%s, %s)", column, Str("*"+r.text)))
		default:
			conds = append(conds, fmt.Sprintf("word_pattern(%s, %s)", column, Str("*"+r.text+"*")))
		}
	}
	return strings.Join(conds, " and ")
}
