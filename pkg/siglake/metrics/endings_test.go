package metrics

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestEndingsAreAllOfEachKind(t *testing.T) {
	found := map[string][]string{}
	for _, e := range Endings() {
		assert.Contains(t, e.Conds()[0], "metric_type", "the first condition is not on the name, which is left out")
		for _, kind := range []string{gauge, sum, histogram, exponential, summary} {
			if strings.Contains(e.Conds()[0], "'"+kind+"'") {
				found[kind] = append(found[kind], e.Suffix)
			}
		}
		// The rest is that the point has a number, without which SigNoz's collector does not write it.
		assert.Contains(t, strings.Join(e.Conds()[1:], " and "), "isnan(", e.Suffix)
		assert.Equal(t, map[string]string{".bucket": "le", ".quantile": "quantile"}[e.Suffix], e.Made)
		_, ok := e.Label("le")
		assert.Equal(t, e.Suffix != ".bucket", ok)
		name, _ := e.Beside("metric_name")
		assert.Equal(t, map[bool]string{true: "metric_name", false: "(metric_name || '" + e.Suffix + "')"}[e.Suffix == ""], name.SQL)
	}
	for _, kind := range []string{gauge, sum, histogram, exponential, summary} {
		assert.ElementsMatch(t, Ends(kind), found[kind], kind)
	}
}
