package sqlgen

import "regexp"

const (
	// Longest is how many bytes a text may have, which is as many as ClickHouse takes unless it is told otherwise.
	Longest = 256 << 10
	// mostIntervals is how many times it may have the word.
	mostIntervals = 100
)

var interval = regexp.MustCompile(`(?i)\binterval\b`)

// Fits refuses a text in ClickHouse's SQL that is too long to be looked at. It is for before the parser reads it. One that is
// all of brackets takes a level of the program's stack for each, and with enough of them the program ends. And what comes after
// each INTERVAL is read twice, as a length of time and as a column's name, all that comes after it: of `interval [` 32 KiB
// take half a minute.
func Fits(what, text string) error {
	if len(text) > Longest {
		return Unsupportedf("%s of %d bytes, which is more than %d,", what, len(text), Longest)
	}
	if n := len(interval.FindAllStringIndex(text, mostIntervals+1)); n > mostIntervals {
		return Unsupportedf("%s with more than %d times INTERVAL", what, mostIntervals)
	}
	return nil
}
