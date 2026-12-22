package querybuilder

import "github.com/SigNoz/signoz/pkg/types/telemetrytypes"

// What pkg/siglake shares with the aggregation rewriter here, so that both read one language.

// AggregationArguments replaces the arguments of the aggregation calls in expr with placeholders and keeps the
// arguments under them.
func AggregationArguments(expr string, arguments map[string]string) string {
	return extractArguments(expr, arguments)
}

// AggregationKey reads an argument of an aggregation call as a field.
func AggregationKey(function, text string) (telemetrytypes.TelemetryFieldKey, error) {
	return fieldKeyFromArgument(function, text)
}
