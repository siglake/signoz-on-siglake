package store

import (
	"database/sql"
	"encoding/json"
	"reflect"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/chcol"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/siglake/client"
	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	"github.com/SigNoz/signoz/pkg/types/spantypes"
	"github.com/SigNoz/signoz/pkg/types/telemetrystoretypes"
	"github.com/apache/arrow-go/v18/arrow"
)

// IDAttribute is the attribute that the collector puts on each log record so that two records of one nanosecond can
// be told apart (deploy/siglake/otel-collector-config.yaml). It is a part of the shown id and is shown nowhere else.
const IDAttribute = "siglake.id"

// rows gives Siglake's answers in the form in which SigNoz reads ClickHouse's.
type rows struct {
	*client.Rows
	columns []column
	scanned func(rows, size uint64)
	// most is how many rows there may be, 0 for any number, given how many there were, and over the refusal of one more.
	most, given int
	over        error
}

// none is an answer without rows.
type none struct{ driver.Rows }

func (none) Next() bool   { return false }
func (none) Err() error   { return nil }
func (none) Close() error { return nil }

type column struct {
	sqlgen.Out
	first int
	scan  reflect.Type
}

var _ driver.Rows = (*rows)(nil)

func newRows(asked *client.Rows, shape []sqlgen.Out) (*rows, error) {
	names, types := asked.Columns(), asked.Types()
	if len(shape) == 0 {
		for _, name := range names {
			shape = append(shape, sqlgen.Out{Name: name})
		}
	}
	r := &rows{Rows: asked}
	at := 0
	for _, out := range shape {
		r.most = max(r.most, out.Most)
		out.From = max(out.From, 1)
		if at+out.From > len(names) {
			return nil, errors.NewInternalf(client.CodeFailed, "an answer of %d columns was to have more", len(names))
		}
		if out.As == sqlgen.AsNothing {
			at += out.From
			continue
		}
		c := column{Out: out, first: at, scan: scanType(types[at])}
		switch out.As {
		case sqlgen.AsNumbers:
			c.scan = reflect.TypeFor[map[string]float64]()
		case sqlgen.AsTexts:
			c.scan = reflect.TypeFor[map[string]string]()
		case sqlgen.AsTime:
			c.scan = reflect.TypeFor[time.Time]()
		case sqlgen.AsEvents:
			c.scan = reflect.TypeFor[[]string]()
		case sqlgen.AsLinks:
			c.scan = reflect.TypeFor[string]()
		case sqlgen.AsScope:
			c.scan = reflect.TypeFor[map[string]any]()
		case sqlgen.AsDocument, sqlgen.AsScopeDocument:
			c.scan = reflect.TypeFor[telemetrystoretypes.JSONValue]()
		}
		if out.Nullable && c.scan.Kind() != reflect.Map && c.scan.Kind() != reflect.Interface {
			c.scan = reflect.PointerTo(c.scan)
		}
		r.columns = append(r.columns, c)
		at += out.From
	}
	if at != len(names) {
		return nil, errors.NewInternalf(client.CodeFailed, "an answer of %d columns was to have %d", len(names), at)
	}
	return r, nil
}

func scanType(t arrow.DataType) reflect.Type {
	switch t.ID() {
	case arrow.STRING, arrow.LARGE_STRING, arrow.STRING_VIEW, arrow.BINARY, arrow.FIXED_SIZE_BINARY:
		return reflect.TypeFor[string]()
	case arrow.INT8, arrow.INT16, arrow.INT32, arrow.INT64:
		return reflect.TypeFor[int64]()
	case arrow.UINT8, arrow.UINT16, arrow.UINT32, arrow.UINT64:
		return reflect.TypeFor[uint64]()
	case arrow.FLOAT32, arrow.FLOAT64:
		return reflect.TypeFor[float64]()
	case arrow.BOOL:
		return reflect.TypeFor[bool]()
	case arrow.TIMESTAMP:
		return reflect.TypeFor[time.Time]()
	case arrow.DICTIONARY:
		return scanType(t.(*arrow.DictionaryType).ValueType)
	case arrow.MAP:
		switch scanType(t.(*arrow.MapType).ItemType()).Kind() {
		case reflect.String:
			return reflect.TypeFor[map[string]string]()
		case reflect.Int64:
			return reflect.TypeFor[map[string]int64]()
		case reflect.Float64:
			return reflect.TypeFor[map[string]float64]()
		case reflect.Bool:
			return reflect.TypeFor[map[string]bool]()
		}
	}
	return reflect.TypeFor[any]()
}

func (r *rows) Columns() []string {
	names := make([]string, len(r.columns))
	for i, c := range r.columns {
		names[i] = c.Name
	}
	return names
}

func (r *rows) ColumnTypes() []driver.ColumnType {
	types := make([]driver.ColumnType, len(r.columns))
	for i := range r.columns {
		types[i] = columnType{&r.columns[i]}
	}
	return types
}

type columnType struct{ column *column }

func (t columnType) Name() string             { return t.column.Name }
func (t columnType) Nullable() bool           { return t.column.Nullable }
func (t columnType) ScanType() reflect.Type   { return t.column.scan }
func (t columnType) DatabaseTypeName() string { return strings.TrimPrefix(t.column.scan.String(), "*") }

func (r *rows) value(c *column) any {
	switch c.As {
	case sqlgen.AsNumbers:
		out := map[string]float64{}
		for i := range c.From {
			switch m := r.Value(c.first + i).(type) {
			case map[string]int64:
				for k, v := range m {
					out[k] = float64(v)
				}
			case map[string]float64:
				delete(m, IDAttribute)
				for k, v := range m {
					out[k] = v
				}
			}
		}
		return out
	case sqlgen.AsTexts:
		out := map[string]string{}
		for i := range c.From {
			switch m := r.Value(c.first + i).(type) {
			case map[string]string:
				for k, v := range m {
					out[k] = v
				}
			case map[string]int64:
				texts(out, m)
			case map[string]float64:
				delete(m, IDAttribute)
				texts(out, m)
			case map[string]bool:
				texts(out, m)
			}
		}
		return out
	case sqlgen.AsTime:
		ns, _ := r.Value(c.first).(int64)
		return time.Unix(0, ns).UTC()
	case sqlgen.AsEvents:
		return events(r.Value(c.first))
	case sqlgen.AsLinks:
		return links(r.Value(c.first), r.Value(c.first+1), r.Value(c.first+2))
	case sqlgen.AsScope:
		return map[string]any{"name": r.Value(c.first), "version": r.Value(c.first + 1), "attributes": r.merged(c.first + 2)}
	case sqlgen.AsDocument:
		return telemetrystoretypes.NewJSONValue(*document(r.merged(c.first)))
	case sqlgen.AsScopeDocument:
		return telemetrystoretypes.NewJSONValue(*document(map[string]any{"name": r.Value(c.first), "version": r.Value(c.first + 1), "attributes": document(r.merged(c.first + 2))}))
	}
	value := r.Value(c.first)
	if m, ok := value.(map[string]float64); ok {
		delete(m, IDAttribute)
	}
	return value
}

// merged is the four maps of a set of attributes as one.
func (r *rows) merged(first int) map[string]any {
	attributes := map[string]any{}
	for i := range 4 {
		switch m := r.Value(first + i).(type) {
		case map[string]string:
			whole(attributes, m)
		case map[string]int64:
			whole(attributes, m)
		case map[string]float64:
			delete(m, IDAttribute)
			whole(attributes, m)
		case map[string]bool:
			whole(attributes, m)
		}
	}
	return attributes
}

func document(paths map[string]any) *chcol.JSON {
	made := chcol.NewJSON()
	for path, value := range paths {
		made.SetValueAtPath(path, value)
	}
	return made
}

func whole[T any](out map[string]any, m map[string]T) {
	for k, v := range m {
		out[k] = v
	}
}

func events(value any) []string {
	list, _ := value.([]any)
	out := make([]string, 0, len(list))
	for _, one := range list {
		event, _ := one.(map[string]any)
		name, _ := event["name"].(string)
		ns, _ := event["time_ns"].(int64)
		attributes := map[string]any{}
		if m, ok := event["attributes"].(map[string]string); ok {
			whole(attributes, m)
		}
		text, err := json.Marshal(spantypes.Event{Name: name, TimeUnixNano: uint64(ns), AttributeMap: attributes, IsError: IsException(name)})
		if err == nil {
			out = append(out, string(text))
		}
	}
	return out
}

// IsException reports whether an event of a span is an exception, by the name SigNoz's collector knows them by.
func IsException(name string) bool {
	return name == "exception" || strings.HasSuffix(name, ".exception")
}

func links(trace, parent, value any) string {
	text := func(v any) string { s, _ := v.(string); return s }
	out := []spantypes.OtelSpanRef{{TraceId: text(trace), SpanId: text(parent), RefType: "CHILD_OF"}}
	list, _ := value.([]any)
	for _, one := range list {
		link, _ := one.(map[string]any)
		out = append(out, spantypes.OtelSpanRef{TraceId: text(link["trace_id"]), SpanId: text(link["span_id"]), RefType: "FOLLOWS_FROM"})
	}
	said, _ := json.Marshal(out)
	return string(said)
}

func texts[T any](out map[string]string, m map[string]T) {
	for k, v := range m {
		out[k] = client.Text(v)
	}
}

func (r *rows) Scan(dest ...any) error {
	if len(dest) != len(r.columns) {
		return errors.NewInternalf(client.CodeFailed, "%d values are read into %d places", len(r.columns), len(dest))
	}
	for i := range r.columns {
		if err := Assign(dest[i], r.value(&r.columns[i])); err != nil {
			return errors.WrapInternalf(err, client.CodeFailed, "column %q", r.columns[i].Name)
		}
	}
	return nil
}

func (r *rows) ScanStruct(dest any) error {
	into := reflect.ValueOf(dest)
	if into.Kind() != reflect.Pointer || into.Elem().Kind() != reflect.Struct {
		return errors.NewInternalf(client.CodeFailed, "a row is read into a struct, not into %T", dest)
	}
	into = into.Elem()
	places := map[string][]int{}
	for _, field := range reflect.VisibleFields(into.Type()) {
		// Of two fields for one column the outer one is the column's, as where a struct holds another.
		if name := field.Tag.Get("ch"); name != "" && (places[name] == nil || len(field.Index) < len(places[name])) {
			places[name] = field.Index
		}
	}
	for i := range r.columns {
		place, ok := places[r.columns[i].Name]
		if !ok {
			return errors.NewInternalf(client.CodeFailed, "%T has no place for column %q", dest, r.columns[i].Name)
		}
		if err := Assign(into.FieldByIndex(place).Addr().Interface(), r.value(&r.columns[i])); err != nil {
			return errors.WrapInternalf(err, client.CodeFailed, "column %q", r.columns[i].Name)
		}
	}
	return nil
}

func (r *rows) Totals(...any) error {
	return errors.NewInternalf(client.CodeFailed, "Siglake gives no totals")
}

func (r *rows) HasData() bool { return true }

func (r *rows) Err() error {
	if r.over != nil {
		return r.over
	}
	return r.Rows.Err()
}

func (r *rows) Next() bool {
	if r.over != nil {
		return false
	}
	if r.Rows.Next() {
		if r.given++; r.most > 0 && r.given > r.most {
			r.over = sqlgen.Unsupportedf("an answer of more than %d rows to this question: ask for fewer, with another condition or a LIMIT", r.most)
			return false
		}
		return true
	}
	if r.scanned != nil && r.Err() == nil {
		r.scanned(r.Stats())
		r.scanned = nil
	}
	return false
}

// Assign puts a value of an answer into the place a caller gives. No value is the type's empty value, or nil where
// the place is a pointer's.
func Assign(dest, value any) error {
	switch d := dest.(type) {
	case *any:
		*d = value
		return nil
	case *string:
		if s, ok := value.(string); ok {
			*d = s
			return nil
		}
	case *int64:
		if n, ok := value.(int64); ok {
			*d = n
			return nil
		}
	case *float64:
		if f, ok := value.(float64); ok {
			*d = f
			return nil
		}
	case sql.Scanner:
		return d.Scan(value)
	}
	into := reflect.ValueOf(dest)
	if into.Kind() != reflect.Pointer || into.IsNil() {
		return errors.NewInternalf(errors.CodeInternal, "%T is no place for a value", dest)
	}
	return assign(into.Elem(), value)
}

func assign(into reflect.Value, value any) error {
	if value == nil {
		into.SetZero()
		if into.Kind() == reflect.Map {
			into.Set(reflect.MakeMap(into.Type()))
		}
		return nil
	}
	if into.Kind() == reflect.Pointer {
		place := reflect.New(into.Type().Elem())
		if err := Assign(place.Interface(), value); err != nil {
			return err
		}
		into.Set(place)
		return nil
	}
	from := reflect.ValueOf(value)
	switch {
	case from.Type().AssignableTo(into.Type()):
		into.Set(from)
		return nil
	case into.Kind() == reflect.String && from.Kind() != reflect.String:
		return errors.NewInternalf(errors.CodeInternal, "%T is not read into %s", value, into.Type())
	case into.Kind() == reflect.Bool && from.CanInt():
		into.SetBool(from.Int() != 0)
		return nil
	case into.Kind() == reflect.Slice && from.Kind() == reflect.Slice:
		out := reflect.MakeSlice(into.Type(), from.Len(), from.Len())
		for i := range from.Len() {
			if err := assign(out.Index(i), from.Index(i).Interface()); err != nil {
				return err
			}
		}
		into.Set(out)
		return nil
	case into.Kind() == reflect.Map && from.Kind() == reflect.Map:
		out := reflect.MakeMapWithSize(into.Type(), from.Len())
		for each := from.MapRange(); each.Next(); {
			place := reflect.New(into.Type().Elem()).Elem()
			if err := assign(place, each.Value().Interface()); err != nil {
				return err
			}
			out.SetMapIndex(each.Key().Convert(into.Type().Key()), place)
		}
		into.Set(out)
		return nil
	case from.Type().ConvertibleTo(into.Type()) && from.Kind() != reflect.Slice:
		into.Set(from.Convert(into.Type()))
		return nil
	}
	return errors.NewInternalf(errors.CodeInternal, "%T is not read into %s", value, into.Type())
}
