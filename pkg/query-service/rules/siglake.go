package rules

import (
	siglakestore "github.com/SigNoz/signoz/pkg/siglake/store"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
	"github.com/SigNoz/signoz/pkg/types/ruletypes"
)

// answerable refuses a rule in ClickHouse's SQL where the telemetry is in Siglake, when it is made and not each time it
// is looked at.
func (m *Manager) answerable(rule *ruletypes.PostableRule) error {
	if _, ok := siglakestore.Of(m.opts.TelemetryStore); !ok || rule.RuleCondition == nil || rule.RuleCondition.CompositeQuery == nil {
		return nil
	}
	for _, query := range rule.RuleCondition.CompositeQuery.Queries {
		if spec, ok := query.Spec.(qbtypes.ClickHouseQuery); ok {
			return siglakestore.Foreign(spec.Query)
		}
	}
	return nil
}
