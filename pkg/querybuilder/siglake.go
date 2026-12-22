package querybuilder

import (
	chparser "github.com/AfterShip/clickhouse-sql-parser/parser"

	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
)

// What pkg/siglake shares with the aggregation rewriter here, so that both read one language.

// ParseAggregation reads an aggregation expression, with a placeholder for each argument of its calls and the arguments
// under these.
func ParseAggregation(expr string) (*chparser.SelectItem, map[string]string, error) {
	return parseAggregation(expr)
}

// AggregationKey reads an argument of an aggregation call as a field.
func AggregationKey(function, text string) (telemetrytypes.TelemetryFieldKey, error) {
	return fieldKeyFromArgument(function, text)
}
