package rules

import (
	"context"

	"github.com/SigNoz/signoz/pkg/querier"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
	"github.com/SigNoz/signoz/pkg/types/ruletypes"
)

// answerable refuses a rule in ClickHouse's SQL that is not answered where the telemetry is in Siglake, when it is made
// and not each time it is looked at.
func (m *Manager) answerable(ctx context.Context, rule *ruletypes.PostableRule) error {
	if rule.RuleCondition == nil || rule.RuleCondition.CompositeQuery == nil {
		return nil
	}
	for _, query := range rule.RuleCondition.CompositeQuery.Queries {
		if spec, ok := query.Spec.(qbtypes.ClickHouseQuery); ok {
			if err := querier.AnswerableInSiglake(ctx, m.opts.TelemetryStore, spec); err != nil {
				return err
			}
		}
	}
	return nil
}
