package store

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/siglake/client"
	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// An answer that has more rows than it may is refused, and not cut.
func TestRowsHaveABound(t *testing.T) {
	reader := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		schema := arrow.NewSchema([]arrow.Field{{Name: "v0", Type: arrow.BinaryTypes.String}}, nil)
		out := ipc.NewWriter(w, ipc.WithSchema(schema))
		defer out.Close()
		for range 2 { // three rows each
			b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
			b.Field(0).(*array.StringBuilder).AppendValues([]string{"a", "b", "c"}, nil)
			_ = out.Write(b.NewRecordBatch())
			b.Release()
		}
	}))
	defer reader.Close()
	asks, err := client.New(client.Config{Endpoint: reader.URL})
	require.NoError(t, err)
	for most, want := range map[int]int{0: 6, 7: 6, 6: 6, 5: 5, 1: 1} {
		s := &store{client: asks}
		given, err := s.Query(context.Background(), sqlgen.Seal("select v0 from t", []sqlgen.Out{{Name: "name", Most: most}}))
		require.NoError(t, err)
		read := 0
		for given.Next() {
			read++
		}
		assert.Equal(t, want, read)
		assert.False(t, given.Next())
		if want == 6 {
			assert.NoError(t, given.Err())
		} else {
			assert.True(t, errors.Asc(given.Err(), sqlgen.CodeUnsupported))
			assert.ErrorContains(t, given.Err(), "an answer of more than")
		}
		require.NoError(t, given.Close())
	}
}
