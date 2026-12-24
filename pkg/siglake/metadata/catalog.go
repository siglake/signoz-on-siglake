// Package metadata answers what SigNoz asks about the telemetry there is: the names and types of attributes, their
// values, and the metrics. ClickHouse is given tables of these beside the telemetry; here they are read from the
// telemetry itself and kept for a while.
package metadata

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	"github.com/SigNoz/signoz/pkg/siglake/store"
	"github.com/SigNoz/signoz/pkg/siglake/traces"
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

// named gives the attributes that were found, for a question about records since a time that has these names, or one for every
// name where there are none. Whole tells whether all of those records were read for names: a name that is known may have had
// another type before, or been the resource's. It waits for that only while there is a name that is not known and is not a
// column's, which static tells, and not for as long as it may take. Where all are columns it is whole as it is.
//
// All names are read and not these alone: no index tells of a name whether a record has it, and to look for one through a day
// takes longer than to read what names there are, which is done once.
func (c *catalog) named(ctx context.Context, names []string, static func(string) bool, from time.Time) (known map[attribute]bool, whole bool, err error) {
	if len(names) == 0 {
		return c.Known(ctx, from)
	}
	names = slices.DeleteFunc(slices.Clone(names), static)
	known, whole, err = c.Having(ctx, from, func(known map[attribute]bool) bool {
		has := map[string]bool{}
		for a := range known {
			has[a.name] = true
		}
		return !slices.ContainsFunc(names, func(name string) bool { return !has[name] })
	})
	return known, whole || len(names) == 0, err
}

func (c *catalog) read(ctx context.Context, from, until time.Time, into map[attribute]bool) error {
	when := []string{"true"}
	if !from.IsZero() {
		when[0] = fmt.Sprintf("timestamp_ns >= %d", from.UnixNano())
		if c.table == "traces" {
			when[0] = traces.EndedSince(from)
		}
	}
	if !until.IsZero() {
		when = append(when, fmt.Sprintf("timestamp_ns < %d", until.UnixNano()))
	}
	where := " where " + strings.Join(when, " and ")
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
