package signoz

import (
	"context"

	"github.com/SigNoz/signoz/pkg/modules/metricsexplorer"
	"github.com/SigNoz/signoz/pkg/modules/metricsexplorer/implmetricsexplorer"
	"github.com/SigNoz/signoz/pkg/modules/rulestatehistory/implrulestatehistory"
	"github.com/SigNoz/signoz/pkg/sqlstore"
	"github.com/SigNoz/signoz/pkg/types/rulestatehistorytypes"

	"github.com/SigNoz/signoz/pkg/cache"
	"github.com/SigNoz/signoz/pkg/factory"
	"github.com/SigNoz/signoz/pkg/flagger"
	"github.com/SigNoz/signoz/pkg/modules/tracedetail/impltracedetail"
	"github.com/SigNoz/signoz/pkg/querier"
	siglakelogs "github.com/SigNoz/signoz/pkg/siglake/logs"
	siglakemetadata "github.com/SigNoz/signoz/pkg/siglake/metadata"
	siglakemetrics "github.com/SigNoz/signoz/pkg/siglake/metrics"
	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	siglakestore "github.com/SigNoz/signoz/pkg/siglake/store"
	siglaketraces "github.com/SigNoz/signoz/pkg/siglake/traces"
	"github.com/SigNoz/signoz/pkg/statementbuilder/aistatementbuilder"
	"github.com/SigNoz/signoz/pkg/statementbuilder/scopedtracesstatementbuilder"
	"github.com/SigNoz/signoz/pkg/telemetrystore"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
	"github.com/SigNoz/signoz/pkg/types/spantypes"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
	"github.com/SigNoz/signoz/pkg/valuer"
)

// newSiglakeQueryStack is newQueryStack where the telemetry is in Siglake: the same parts, each asking Siglake's
// tables. A part that is not there refuses what it is asked.
func newSiglakeQueryStack(settings factory.ProviderSettings, config Config, asks siglakestore.Store, cache cache.Cache, fl flagger.Flagger) (
	telemetrytypes.MetadataStore,
	telemetrytypes.SchemaMetadataStore,
	qbtypes.StatementBuilder[qbtypes.TraceAggregation],
	qbtypes.StatementBuilder[qbtypes.TraceAggregation],
	qbtypes.StatementBuilder[qbtypes.LogAggregation],
	qbtypes.StatementBuilder[qbtypes.LogAggregation],
	qbtypes.StatementBuilder[qbtypes.MetricAggregation],
	qbtypes.StatementBuilder[qbtypes.MetricAggregation],
	qbtypes.TraceOperatorStatementBuilder,
	querier.BucketCache,
	error,
) {
	metadata := siglakemetadata.New(settings, asks, fl)
	spans := siglaketraces.NewStatementBuilder(settings, asks, metadata, fl, config.Querier.SearchMaxScanRows)
	return metadata,
		metadata.(telemetrytypes.SchemaMetadataStore),
		spans,
		scopedtracesstatementbuilder.InSiglake(settings, asks, metadata, aistatementbuilder.Scope(), spans, fl),
		siglakelogs.NewStatementBuilder(settings, asks, metadata, fl, config.Querier.SearchMaxScanRows),
		refuses[qbtypes.LogAggregation]("audit logs"),
		siglakemetrics.NewStatementBuilder(settings, asks, metadata, fl),
		refuses[qbtypes.MetricAggregation]("the cost meter"),
		siglaketraces.NewOperatorStatementBuilder(settings, asks, metadata, fl),
		querier.NewBucketCache(settings, cache, config.Querier.CacheTTL, config.Querier.FluxInterval),
		nil
}

type refuses[T any] string

func (r refuses[T]) Build(context.Context, valuer.UUID, uint64, uint64, qbtypes.RequestType, qbtypes.QueryBuilderQuery[T], map[string]qbtypes.VariableItem) (*qbtypes.Statement, error) {
	return nil, sqlgen.Unsupportedf("%s", string(r))
}

func newTraceStore(telemetryStore telemetrystore.TelemetryStore, metadata telemetrytypes.MetadataStore, schema telemetrytypes.SchemaMetadataStore, fl flagger.Flagger, settings factory.ProviderSettings) spantypes.TraceStore {
	if asks, ok := siglakestore.Of(telemetryStore); ok {
		return siglaketraces.NewTraceStore(settings, asks, metadata, fl)
	}
	return impltracedetail.NewTraceStore(telemetryStore, metadata, schema, fl)
}

// newRuleStateHistoryStore gives the alerts' history, which SigNoz keeps in ClickHouse, a place in its own database
// where there is none.
func newRuleStateHistoryStore(telemetryStore telemetrystore.TelemetryStore, own sqlstore.SQLStore, metadata telemetrytypes.MetadataStore, settings factory.ProviderSettings) rulestatehistorytypes.Store {
	if _, ok := siglakestore.Of(telemetryStore); ok {
		return implrulestatehistory.NewSQLStore(own, metadata, settings.Logger)
	}
	return implrulestatehistory.NewStore(telemetryStore, metadata, settings.Logger)
}

// newMetricsExplorer gives the metrics' own pages, asking Siglake where the telemetry is there.
func newMetricsExplorer(own metricsexplorer.Module, telemetryStore telemetrystore.TelemetryStore, sqlstore sqlstore.SQLStore) metricsexplorer.Module {
	if asks, ok := siglakestore.Of(telemetryStore); ok {
		return implmetricsexplorer.InSiglake(own, asks, sqlstore)
	}
	return own
}
