package sqlgen

import (
	"context"
	"strings"

	"github.com/SigNoz/signoz/pkg/querybuilder"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
	"github.com/SigNoz/signoz/pkg/valuer"
)

// Within says of the names that a question has which time the question is about, in nanoseconds, its end left out. SigNoz
// keeps lists of all names ever sent and does not look at it. Here names are read from the records, first from the newest,
// and one that only older records have is found by the time.
func Within(selectors []*telemetrytypes.FieldKeySelector, start, end uint64) []*telemetrytypes.FieldKeySelector {
	for _, selector := range selectors {
		selector.StartUnixMilli, selector.EndUnixMilli = int64(start/1e6), int64((end+1e6-1)/1e6)
	}
	return selectors
}

// Names is a store of the names there are that tells whether all records of the time that is asked about were read for them, in
// so far as they have to be. Where a question has the names of columns alone they have not, since each record has a column's
// value; but a condition on one of those that are filtered is one on an attribute of its name too, where some record has that.
type Names interface {
	KeysOf(ctx context.Context, selectors []*telemetrytypes.FieldKeySelector, filtered []string) (keys map[string][]*telemetrytypes.TelemetryFieldKey, whole bool, err error)
}

// OlderUnread is the warning beside an answer for which they were not.
const OlderUnread = "Not all records of this time have been read for the names of their fields yet. Those that only the older ones have, or have as another type or as the resource's, may be missed in them: ask again in a while."

// Keys are what the names are that a question has, and what is to be said beside its answer. Conditions are its texts that have
// any: its filter, and aggregations as sumIf.
func Keys(ctx context.Context, metadata telemetrytypes.MetadataStore, orgID valuer.UUID, selectors []*telemetrytypes.FieldKeySelector, conditions ...string) (map[string][]*telemetrytypes.TelemetryFieldKey, []string, error) {
	names, ok := metadata.(Names)
	if !ok {
		keys, _, err := metadata.GetKeysMulti(ctx, orgID, selectors)
		return keys, nil, err
	}
	var filtered []string
	for _, text := range conditions {
		for _, selector := range querybuilder.QueryStringToKeysSelectors(text) {
			filtered = append(filtered, selector.Name)
		}
	}
	keys, whole, err := names.KeysOf(ctx, selectors, filtered)
	if err != nil || whole {
		return keys, nil, err
	}
	return keys, []string{OlderUnread}, nil
}

// Conditions are those texts of a question that have conditions.
func Conditions(filter string, aggregations ...string) []string {
	conditions := []string{filter}
	for _, aggregation := range aggregations {
		if strings.Contains(strings.ToLower(aggregation), "if") {
			conditions = append(conditions, aggregation)
		}
	}
	return conditions
}
