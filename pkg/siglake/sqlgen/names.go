package sqlgen

import "github.com/SigNoz/signoz/pkg/types/telemetrytypes"

// Within says of the names that a question has which time the question is about, in nanoseconds, its end left out. SigNoz
// keeps lists of all names ever sent and does not look at it. Here names are read from the records, first from the newest,
// and one that only older records have is found by the time.
func Within(selectors []*telemetrytypes.FieldKeySelector, start, end uint64) []*telemetrytypes.FieldKeySelector {
	for _, selector := range selectors {
		selector.StartUnixMilli, selector.EndUnixMilli = int64(start/1e6), int64((end+1e6-1)/1e6)
	}
	return selectors
}
