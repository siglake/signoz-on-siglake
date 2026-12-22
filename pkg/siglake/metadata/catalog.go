// Package metadata answers what SigNoz asks about the telemetry there is: the names and types of attributes, their
// values, and the metrics. ClickHouse is given tables of these beside the telemetry; here they are read from the
// telemetry itself and kept for a while.
package metadata

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	"github.com/SigNoz/signoz/pkg/siglake/store"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
)

type attribute struct {
	context  telemetrytypes.FieldContext
	name     string
	dataType telemetrytypes.FieldDataType
}

// catalog keeps the attributes that a table's records have.
type catalog struct {
	store.Kept[attribute, bool]
	asks  store.Store
	table string
	sets  []set
}

func newCatalog(asks store.Store, table string, sets ...set) *catalog {
	c := &catalog{asks: asks, table: table, sets: sets}
	c.Keeping, c.Read = asks.Keeping(), c.read
	return c
}

// set is a set of attributes and what SigNoz calls it. A resource's and a scope's are texts to SigNoz whatever they
// were sent as.
type set struct {
	attributes sqlgen.Attributes
	context    telemetrytypes.FieldContext
	texts      bool
}

var mapTypes = []string{"string", "float64", "float64", "bool"}

func dataType(name string) telemetrytypes.FieldDataType {
	var t telemetrytypes.FieldDataType
	_ = t.Scan(name)
	return t
}

func (c *catalog) read(ctx context.Context, from time.Time, into map[attribute]bool) error {
	where := ""
	if !from.IsZero() {
		where = fmt.Sprintf(" where timestamp_ns >= %d", from.UnixNano())
	}
	var each []string
	for i, s := range c.sets {
		for j, m := range s.attributes.Maps() {
			each = append(each, fmt.Sprintf("select distinct %d as s, %d as m, k from (select unnest(map_keys(%s)) as k from %s%s)", i, j, m, c.asks.Table(c.table), where))
		}
	}
	asked, err := c.asks.Ask(ctx, strings.Join(each, " union all "))
	if err != nil {
		return err
	}
	defer asked.Close()
	for asked.Next() {
		var s, m int
		var name string
		if err := asked.Scan(&s, &m, &name); err != nil {
			return err
		}
		if name == store.IDAttribute && c.sets[s].context == telemetrytypes.FieldContextAttribute {
			continue
		}
		t := mapTypes[m]
		if c.sets[s].texts {
			t = mapTypes[0]
		}
		into[attribute{c.sets[s].context, name, dataType(t)}] = true
	}
	return asked.Err()
}
