package sqlgen

import (
	"regexp"

	"github.com/SigNoz/signoz/pkg/errors"
)

// CodeUnsupported marks everything this program refuses because Siglake cannot answer it, or not yet.
var CodeUnsupported = errors.MustNewCode("siglake_unsupported")

// Unsupportedf is the refusal: 501, with the reason in words. What cannot be answered is refused and never answered
// with something else, or with nothing.
func Unsupportedf(format string, args ...any) error {
	return errors.Newf(errors.TypeUnsupported, CodeUnsupported, "not supported on Siglake: "+format, args...)
}

// CodeInvalidRegexp is SigNoz's word for a regular expression that does not compile, which it has from ClickHouse.
var CodeInvalidRegexp = errors.MustNewCode("invalid_regexp")

// Regexp reads a regular expression. ClickHouse's, Siglake's and Go's are of one kind: no lookaround, no backreferences.
func Regexp(expression string) (*regexp.Regexp, error) {
	matcher, err := regexp.Compile(expression)
	if err != nil {
		return nil, errors.WrapInvalidInputf(err, CodeInvalidRegexp, "regular expression does not compile: %s", err.Error()).
			WithSuggestions("write the pattern in RE2 syntax, which has no lookaround or backreferences, and escape a backslash that is meant literally")
	}
	return matcher, nil
}

// final reports whether an error is the answer to the whole question, not one of the mistakes that SigNoz gathers from
// a filter and tells together.
func final(err error) bool {
	return errors.Asc(err, CodeUnsupported) || errors.Asc(err, CodeInvalidRegexp)
}
