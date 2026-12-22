package sqlgen

import "github.com/SigNoz/signoz/pkg/errors"

// CodeUnsupported marks everything this program refuses because Siglake cannot answer it, or not yet.
var CodeUnsupported = errors.MustNewCode("siglake_unsupported")

// Unsupportedf is the refusal: 501, with the reason in words. What cannot be answered is refused and never answered
// with something else, or with nothing.
func Unsupportedf(format string, args ...any) error {
	return errors.Newf(errors.TypeUnsupported, CodeUnsupported, "not supported on Siglake: "+format, args...)
}
