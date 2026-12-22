package signoz

import (
	"context"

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
	return metadata,
		metadata.(telemetrytypes.SchemaMetadataStore),
		siglaketraces.NewStatementBuilder(settings, asks, metadata, fl),
		refuses[qbtypes.TraceAggregation]("questions about spans of AI, yet"),
		siglakelogs.NewStatementBuilder(settings, asks, metadata, fl),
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
