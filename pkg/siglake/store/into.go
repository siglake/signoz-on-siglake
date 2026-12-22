package store

import (
	"database/sql"
	"reflect"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/siglake/client"
)

var errNoRows = sql.ErrNoRows

// into reads all rows into a slice: of structs, by their `ch` tags, or of single values.
func into(asked driver.Rows, dest any) error {
	place := reflect.ValueOf(dest)
	if place.Kind() != reflect.Pointer || place.Elem().Kind() != reflect.Slice {
		return errors.NewInternalf(client.CodeFailed, "rows are read into a slice, not into %T", dest)
	}
	slice := place.Elem()
	each := slice.Type().Elem()
	for asked.Next() {
		one := reflect.New(each)
		var err error
		if each.Kind() == reflect.Struct && len(asked.Columns()) > 0 && tagged(each) {
			err = asked.ScanStruct(one.Interface())
		} else {
			err = asked.Scan(one.Interface())
		}
		if err != nil {
			return err
		}
		slice = reflect.Append(slice, one.Elem())
	}
	if err := asked.Err(); err != nil {
		return err
	}
	place.Elem().Set(slice)
	return nil
}

func tagged(t reflect.Type) bool {
	for _, field := range reflect.VisibleFields(t) {
		if field.Tag.Get("ch") != "" {
			return true
		}
	}
	return false
}
