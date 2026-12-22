package client

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
)

// Rows are an answer's rows. A value is nil where the row has none, and otherwise one of: string, int64, uint64,
// float64, bool, time.Time, map[string]string, map[string]int64, map[string]float64, map[string]bool, []any for a
// list, map[string]any for a struct or any other map. Bytes are lowercase hexadecimal text.
type Rows struct {
	ctx     context.Context
	reply   *http.Response
	reader  *ipc.Reader
	columns []string
	types   []arrow.DataType
	batch   arrow.RecordBatch
	at      int
	err     error
	ended   bool
	read    []func(int) any
}

func newRows(ctx context.Context, reply *http.Response) (*Rows, error) {
	reader, err := ipc.NewReader(reply.Body)
	if err != nil {
		reply.Body.Close()
		return nil, failure(ctx, err)
	}
	r := &Rows{ctx: ctx, reply: reply, reader: reader}
	for _, field := range reader.Schema().Fields() {
		r.columns = append(r.columns, field.Name)
		r.types = append(r.types, field.Type)
	}
	return r, nil
}

func (r *Rows) Columns() []string { return r.columns }

func (r *Rows) Types() []arrow.DataType { return r.types }

func (r *Rows) Next() bool {
	if r.err != nil || r.ended {
		return false
	}
	r.at++
	for r.batch == nil || r.at >= int(r.batch.NumRows()) {
		if !r.reader.Next() {
			r.finish()
			return false
		}
		r.batch, r.at = r.reader.RecordBatch(), 0
		r.read = r.read[:0]
		for i := range r.columns {
			read, err := reads(r.batch.Column(i))
			if err != nil {
				r.err = err
				return false
			}
			r.read = append(r.read, read)
		}
	}
	return true
}

// finish reads the reply to its end: an Arrow stream that was cut short between two batches is a shorter stream to a
// reader of Arrow, and only HTTP tells that the answer is not whole.
func (r *Rows) finish() {
	r.ended = true
	if err := r.reader.Err(); err != nil && !errors.Is(err, io.EOF) {
		r.err = failure(r.ctx, err)
		return
	}
	if _, err := io.Copy(io.Discard, r.reply.Body); err != nil {
		r.err = failure(r.ctx, err)
	}
}

// Value is a column's value in the present row.
func (r *Rows) Value(column int) any { return r.read[column](r.at) }

func (r *Rows) Err() error { return r.err }

func (r *Rows) Close() error {
	r.ended = true
	r.reader.Release()
	return r.reply.Body.Close()
}

// Stats is what the reader says of the answer after its last row: the rows and bytes of the files it read of.
func (r *Rows) Stats() (rows, size uint64) {
	var said struct {
		Bytes   uint64 `json:"bytes"`
		Planned struct {
			Rows  uint64 `json:"rows"`
			Bytes uint64 `json:"bytes"`
		} `json:"planned"`
	}
	if json.Unmarshal([]byte(r.reply.Trailer.Get("Siglake-Stats")), &said) != nil {
		return 0, 0
	}
	return said.Planned.Rows, said.Bytes
}

func reads(column arrow.Array) (func(int) any, error) {
	value, err := values(column)
	if err != nil {
		return nil, err
	}
	return func(i int) any {
		if column.IsNull(i) {
			return nil
		}
		return value(i)
	}, nil
}

func values(column arrow.Array) (func(int) any, error) {
	switch a := column.(type) {
	case *array.String:
		return func(i int) any { return a.Value(i) }, nil
	case *array.LargeString:
		return func(i int) any { return a.Value(i) }, nil
	case *array.StringView:
		return func(i int) any { return a.Value(i) }, nil
	case *array.Int8:
		return func(i int) any { return int64(a.Value(i)) }, nil
	case *array.Int16:
		return func(i int) any { return int64(a.Value(i)) }, nil
	case *array.Int32:
		return func(i int) any { return int64(a.Value(i)) }, nil
	case *array.Int64:
		return func(i int) any { return a.Value(i) }, nil
	case *array.Uint8:
		return func(i int) any { return uint64(a.Value(i)) }, nil
	case *array.Uint16:
		return func(i int) any { return uint64(a.Value(i)) }, nil
	case *array.Uint32:
		return func(i int) any { return uint64(a.Value(i)) }, nil
	case *array.Uint64:
		return func(i int) any { return a.Value(i) }, nil
	case *array.Float32:
		return func(i int) any { return float64(a.Value(i)) }, nil
	case *array.Float64:
		return func(i int) any { return a.Value(i) }, nil
	case *array.Boolean:
		return func(i int) any { return a.Value(i) }, nil
	case *array.Timestamp:
		unit := a.DataType().(*arrow.TimestampType).Unit
		return func(i int) any { return a.Value(i).ToTime(unit).UTC() }, nil
	case *array.FixedSizeBinary:
		return func(i int) any { return hex.EncodeToString(a.Value(i)) }, nil
	case *array.Binary:
		return func(i int) any { return hex.EncodeToString(a.Value(i)) }, nil
	case *array.Null:
		return func(int) any { return nil }, nil
	case array.ExtensionArray:
		return values(a.Storage())
	case *array.Dictionary:
		inner, err := reads(a.Dictionary())
		if err != nil {
			return nil, err
		}
		return func(i int) any { return inner(a.GetValueIndex(i)) }, nil
	case *array.Map:
		return mapped(a)
	case *array.List:
		// Lists of numbers are given as they are: a series' points are two of them.
		switch numbers := a.ListValues().(type) {
		case *array.Int64:
			if numbers.NullN() == 0 {
				return func(i int) any { from, to := a.ValueOffsets(i); return slices.Clone(numbers.Int64Values()[from:to]) }, nil
			}
		case *array.Float64:
			if numbers.NullN() == 0 {
				return func(i int) any { from, to := a.ValueOffsets(i); return slices.Clone(numbers.Float64Values()[from:to]) }, nil
			}
		}
		inner, err := reads(a.ListValues())
		if err != nil {
			return nil, err
		}
		return func(i int) any {
			from, to := a.ValueOffsets(i)
			return listed(inner, from, to)
		}, nil
	case *array.LargeList:
		inner, err := reads(a.ListValues())
		if err != nil {
			return nil, err
		}
		return func(i int) any {
			from, to := a.ValueOffsets(i)
			return listed(inner, from, to)
		}, nil
	case *array.Struct:
		names := a.DataType().(*arrow.StructType)
		inner := make([]func(int) any, a.NumField())
		for f := range inner {
			read, err := reads(a.Field(f))
			if err != nil {
				return nil, err
			}
			inner[f] = read
		}
		return func(i int) any {
			out := make(map[string]any, len(inner))
			for f, read := range inner {
				out[names.Field(f).Name] = read(i)
			}
			return out
		}, nil
	}
	return nil, errors.NewInternalf(CodeFailed, "an answer of Siglake has a column of a type that is not read here: %s", column.DataType())
}

func listed(inner func(int) any, from, to int64) []any {
	out := make([]any, 0, to-from)
	for j := from; j < to; j++ {
		out = append(out, inner(int(j)))
	}
	return out
}

func mapped(a *array.Map) (func(int) any, error) {
	keys, err := reads(a.Keys())
	if err != nil {
		return nil, err
	}
	items, err := reads(a.Items())
	if err != nil {
		return nil, err
	}
	switch a.Items().(type) {
	case *array.String, *array.LargeString, *array.StringView:
		return mapOf[string](a, keys, items), nil
	case *array.Int64:
		return mapOf[int64](a, keys, items), nil
	case *array.Float64:
		return mapOf[float64](a, keys, items), nil
	case *array.Boolean:
		return mapOf[bool](a, keys, items), nil
	}
	return mapOf[any](a, keys, items), nil
}

func mapOf[T any](a *array.Map, keys, items func(int) any) func(int) any {
	return func(i int) any {
		from, to := a.ValueOffsets(i)
		out := make(map[string]T, to-from)
		for j := from; j < to; j++ {
			name, _ := keys(int(j)).(string)
			value, _ := items(int(j)).(T)
			out[name] = value
		}
		return out
	}
}

// Text is a value as OTLP's own libraries write it as text, which is how SigNoz's exporter stores a resource's
// numbers.
func Text(value any) string {
	switch v := value.(type) {
	case nil:
		return ""
	case string:
		return v
	case int64:
		return strconv.FormatInt(v, 10)
	case uint64:
		return strconv.FormatUint(v, 10)
	case bool:
		return strconv.FormatBool(v)
	case float64:
		raw, err := json.Marshal(v)
		if err != nil {
			return strconv.FormatFloat(v, 'g', -1, 64)
		}
		return string(raw)
	case time.Time:
		return v.Format(time.RFC3339Nano)
	}
	raw, _ := json.Marshal(value)
	return string(raw)
}
