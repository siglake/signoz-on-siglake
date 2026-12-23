package traces

import (
	"fmt"
	"strings"
	"time"

	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
)

// SigNoz's collector writes a row for each exception it finds among the events of a span. Here they are found among
// the events when they are asked for.

// beforeEvent and afterEvent are how far from an event its span is taken to start: an event comes after the start of
// its span as a rule, and a span may have been going on for long.
const beforeEvent, afterEvent = 6 * time.Hour, time.Minute

// Exceptions is SQL for the exceptions of a time, as a table to ask: the last time is included. The conditions are on
// the spans of the table.
func Exceptions(table string, start, end time.Time, conds []string) string {
	of := func(name string) string { return fmt.Sprintf("coalesce(e['attributes'][%s], '')", sqlgen.Str(name)) }
	within := append(sqlgen.Between(uint64(max(start.Add(-beforeEvent).UnixNano(), 0)), uint64(end.Add(afterEvent).UnixNano())), "cardinality(events) > 0")
	return fmt.Sprintf(`(select service, trace, span, e['time_ns'] as at, %s as kind, %s as said, %s as stack, %s as escaped
from (select service_name as service, %s as trace, %s as span, unnest(events) as e from %s where %s)
where (e['name'] = 'exception' or e['name'] like '%%.exception') and e['time_ns'] >= %d and e['time_ns'] <= %d)`,
		of("exception.type"), of("exception.message"), of("exception.stacktrace"), of("exception.escaped"),
		Columns["trace_id"].SQL, Columns["span_id"].SQL, table, strings.Join(append(within, conds...), " and "), start.UnixNano(), end.UnixNano())
}
