package querybuilder

import (
	"strings"

	chparser "github.com/AfterShip/clickhouse-sql-parser/parser"
	"github.com/antlr4-go/antlr/v4"

	grammar "github.com/SigNoz/signoz/pkg/parser/filterquery/grammar"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
)

// What pkg/siglake shares with the aggregation rewriter here, so that both read one language.

// ParseAggregation reads an aggregation expression, with a placeholder for each argument of its calls and the arguments
// under these.
func ParseAggregation(expr string) (*chparser.SelectItem, map[string]string, error) {
	return parseAggregation(expr)
}

// AggregationSelectors are the names in an aggregation expression as QueryStringToKeysSelectors gives them, without those of its
// functions: `count` in `count()` is no field, and one that nobody sent is looked for long.
func AggregationSelectors(expression string) []*telemetrytypes.FieldKeySelector {
	var kept []string
	tokens := grammar.NewFilterQueryLexer(antlr.NewInputStream(expression)).GetAllTokens()
	for i, token := range tokens {
		if token.GetTokenType() == grammar.FilterQueryLexerKEY && i+1 < len(tokens) && tokens[i+1].GetTokenType() == grammar.FilterQueryLexerLPAREN {
			continue
		}
		kept = append(kept, token.GetText())
	}
	return QueryStringToKeysSelectors(strings.Join(kept, " "))
}

// AggregationKey reads an argument of an aggregation call as a field.
func AggregationKey(function, text string) (telemetrytypes.TelemetryFieldKey, error) {
	return fieldKeyFromArgument(function, text)
}
