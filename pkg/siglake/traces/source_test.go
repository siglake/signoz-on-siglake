package traces

import (
	"testing"

	"github.com/SigNoz/signoz/pkg/errors"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
	"github.com/stretchr/testify/assert"
)

func TestColumnOfWhatIsNoField(t *testing.T) {
	of := func(name string) error {
		_, err := Source{}.Column(qbtypes.QueryInfo{}, &telemetrytypes.TelemetryFieldKey{Name: name, FieldContext: telemetrytypes.FieldContextSpan})
		return err
	}
	for _, name := range []string{"attributes", "attributes_promoted", "resource", "scope"} {
		err := of(name)
		assert.True(t, errors.Ast(err, errors.TypeInvalidInput), name)
		assert.ErrorContains(t, err, "`"+name+"` is a map of keys and cannot be used as a field")
	}
	assert.ErrorIs(t, of("no.such.field"), qbtypes.ErrColumnNotFound)
	assert.NoError(t, of("duration_nano"))
}
