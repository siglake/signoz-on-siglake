package traces

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	"github.com/SigNoz/signoz/pkg/siglake/store"
)

// Operation is a name of spans at which traces enter a service: they have no parent, or one of another service.
type Operation struct{ Service, Name string }

// Operations finds them, with the time of the last span of each. ClickHouse has a table of these, filled as spans are
// written, for which a parent counts only when it came in one block with its child; here it counts whenever it came.
type Operations struct {
	kept store.Kept[Operation, int64]
}

// OperationsOf gives those of a store.
func OperationsOf(asks store.Store) *Operations {
	return asks.Shared("operations", func() any {
		return &Operations{store.Kept[Operation, int64]{Keeping: asks.Keeping(), Read: func(ctx context.Context, from, until time.Time, into map[Operation]int64) error {
			return read(ctx, asks, from, until, into)
		}}}
	}).(*Operations)
}

// parents is how long before a span its parent is looked for, and after it, since clocks differ.
const parents = time.Hour

// EndedSince is the condition that a span ended at or after a time. A span's own time is that at which it began, and it is sent
// when it has ended: by its beginning alone one of a job of an hour would be an hour late. The beginning is asked about too,
// since the files are in its order.
func EndedSince(from time.Time) string {
	return fmt.Sprintf("timestamp_ns >= %d and end_timestamp_ns >= %d", from.Add(-store.Lateness).UnixNano(), from.UnixNano())
}

func read(ctx context.Context, asks store.Store, from, until time.Time, into map[Operation]int64) error {
	child, parent := "true", "true"
	if !from.IsZero() {
		child, parent = EndedSince(from), EndedSince(from.Add(-parents))
	}
	if !until.IsZero() {
		child += fmt.Sprintf(" and timestamp_ns < %d", until.UnixNano())
		parent += fmt.Sprintf(" and timestamp_ns < %d", until.Add(parents).UnixNano())
	}
	table := asks.Table("traces")
	asked, err := asks.Ask(ctx, fmt.Sprintf(`select service_name, span_name, max(timestamp_ns) from %[1]s where %[2]s and parent_span_id is null group by 1, 2
union all select c.service_name, c.span_name, max(c.timestamp_ns) from (select trace_id, parent_span_id, service_name, span_name, timestamp_ns from %[1]s where %[2]s and parent_span_id is not null) c
join (select trace_id, span_id, service_name from %[1]s where %[3]s) p on c.trace_id = p.trace_id and c.parent_span_id = p.span_id where c.service_name <> p.service_name group by 1, 2`, table, child, parent))
	if err != nil {
		return err
	}
	defer asked.Close()
	for asked.Next() {
		var found Operation
		var last int64
		if err := asked.Scan(&found.Service, &found.Name, &last); err != nil {
			return err
		}
		into[found] = max(into[found], last)
	}
	return asked.Err()
}

// Begin has them read before anyone asks.
func (o *Operations) Begin() { o.kept.Begin() }

// Since gives the operations with a span at or after a time, in nanoseconds.
func (o *Operations) Since(ctx context.Context, start uint64) ([]Operation, error) {
	all, err := o.kept.All(ctx, store.Since(start))
	if err == nil && len(all) == 0 {
		all, _, err = o.kept.Having(ctx, store.Lately, func(all map[Operation]int64) bool { return len(all) > 0 })
	}
	if err != nil {
		return nil, err
	}
	var since []Operation
	for operation, last := range all {
		if uint64(last) >= start {
			since = append(since, operation)
		}
	}
	slices.SortFunc(since, func(a, b Operation) int {
		return cmp.Or(cmp.Compare(a.Service, b.Service), cmp.Compare(a.Name, b.Name))
	})
	return since, nil
}

// Among is the condition that a span is of one of the operations.
func Among(operations []Operation) string {
	if len(operations) == 0 {
		return "false"
	}
	names, seen := []string{}, map[string]bool{}
	both := make([]string, len(operations))
	for i, operation := range operations {
		if !seen[operation.Name] {
			seen[operation.Name] = true
			names = append(names, operation.Name)
		}
		both[i] = operation.Service + "\x1f" + operation.Name
	}
	return fmt.Sprintf("span_name in (%s) and (service_name || chr(31) || span_name) in (%s)", sqlgen.Strs(names), sqlgen.Strs(both))
}

// ByService gives the names of the operations with a span at or after a time, those of the latest spans first, for the
// services named or for all. SigNoz's pages expect the name of what a collector counts past its limit before them.
func ByService(ctx context.Context, asks store.Store, start time.Time, services []string) (map[string][]string, error) {
	kept := &OperationsOf(asks).kept
	if _, err := kept.All(ctx, start); err != nil {
		return nil, err
	}
	all, _, err := kept.Having(ctx, start, func(all map[Operation]int64) bool {
		sent := map[string]bool{}
		for operation, last := range all {
			if last >= start.UnixNano() {
				sent[operation.Service] = true
			}
		}
		for _, service := range services {
			if !sent[service] {
				return false
			}
		}
		return len(all) > 0
	})
	if err != nil {
		return nil, err
	}
	var found []Operation
	for operation, last := range all {
		if last >= start.UnixNano() && (len(services) == 0 || slices.Contains(services, operation.Service)) {
			found = append(found, operation)
		}
	}
	slices.SortFunc(found, func(a, b Operation) int {
		return cmp.Or(cmp.Compare(all[b], all[a]), cmp.Compare(a.Service, b.Service), cmp.Compare(a.Name, b.Name))
	})
	names := map[string][]string{}
	for _, operation := range found[:min(len(found), mostOperations)] {
		if names[operation.Service] == nil {
			names[operation.Service] = []string{"overflow_operation"}
		}
		names[operation.Service] = append(names[operation.Service], operation.Name)
	}
	return names, nil
}

// mostOperations is how many SigNoz asks for.
const mostOperations = 5000
