package telemetrymetadata

import (
	"context"

	"github.com/SigNoz/signoz/pkg/flagger"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
	"github.com/SigNoz/signoz/pkg/valuer"
)

// What pkg/siglake shares with the metadata store here: what is done to keys and values once they are found, which
// is the same wherever they were found.

// WithAliases adds the older names of keys, and the fields that every metric has, to keys found by the selectors.
func WithAliases(keys map[string][]*telemetrytypes.TelemetryFieldKey, selectors []*telemetrytypes.FieldKeySelector) map[string][]*telemetrytypes.TelemetryFieldKey {
	applyBackwardCompatibleKeys(keys)
	return enrichWithIntrinsicMetricKeys(keys, selectors)
}

// KeyPriority orders keys by where they are, a resource's before a record's own.
func KeyPriority(context telemetrytypes.FieldContext) int { return getPriorityForContext(context) }

// MergeValues puts the values found for one field by several lookups together, each once, up to the limit.
func MergeValues(limit int, values ...*telemetrytypes.TelemetryFieldValues) (*telemetrytypes.TelemetryFieldValues, bool) {
	return mergeFieldValues(limit, values...)
}

// AddValues is MergeValues' way for the values of one field in the several signals, a signal at a time.
func AddValues(all *telemetrytypes.TelemetryFieldValues, seen, seenRelated map[any]bool, values *telemetrytypes.TelemetryFieldValues, limit int) bool {
	return populateAllUnspecifiedValues(all, seen, seenRelated, values, limit)
}

// BoolValues are the values a field of true and false is suggested.
func BoolValues(search string) []bool { return boolFieldValues(search).BoolValues }

// IsBool reports whether the field is known for one of true and false before any record is looked at.
func IsBool(selector *telemetrytypes.FieldValueSelector, static ...map[string]telemetrytypes.TelemetryFieldKey) bool {
	return isKnownBoolField(selector, static...)
}

// SpanScopeValues are those of isRoot and isEntryPoint, false for another name.
func SpanScopeValues(name, search string) (*telemetrytypes.TelemetryFieldValues, bool) {
	return spanSearchScopeFieldValues(name, search)
}

// Spellings are the names whose values are suggested together for the field.
func Spellings(ctx context.Context, orgID valuer.UUID, fl flagger.Flagger, signal telemetrytypes.Signal, selector *telemetrytypes.FieldValueSelector) []string {
	return (&telemetryMetaStore{fl: fl}).familyValueNames(ctx, orgID, signal, selector)
}
