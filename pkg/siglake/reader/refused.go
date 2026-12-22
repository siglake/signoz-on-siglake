package reader

import (
	"context"

	"github.com/SigNoz/signoz/pkg/query-service/model"
	v3 "github.com/SigNoz/signoz/pkg/query-service/model/v3"
	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	"github.com/SigNoz/signoz/pkg/types/retentiontypes"
	"github.com/SigNoz/signoz/pkg/valuer"
)

// What is refused here. Each says why, so that nobody takes nothing for an answer.

const retention = "how long rows are kept is not said by Siglake's reader and is not set from here: a table is told with `siglake retention <workspace>.<logs|traces|metrics> --retention-secs N`"

func (*reader) GetTTL(context.Context, string, *retentiontypes.GetTTLParams) (*retentiontypes.GetTTLResponseItem, *model.ApiError) {
	return nil, refused(retention)
}

func (*reader) GetCustomRetentionTTL(context.Context, string) (*retentiontypes.GetCustomRetentionTTLResponse, error) {
	return nil, sqlgen.Unsupportedf(retention)
}

func (*reader) SetTTL(context.Context, string, *retentiontypes.TTLParams) (*retentiontypes.SetTTLResponseItem, *model.ApiError) {
	return nil, refused(retention)
}

func (*reader) SetTTLV2(context.Context, string, *retentiontypes.CustomRetentionTTLParams) (*retentiontypes.CustomRetentionTTLResponse, error) {
	return nil, sqlgen.Unsupportedf(retention)
}

func (*reader) GetDisks(context.Context) (*[]model.DiskItem, *model.ApiError) {
	return nil, refused("disks to move old rows to: the tables are in one store")
}

const fields = "a list of the columns that attributes were given: every attribute is asked for the same way"

func (*reader) GetLogFields(context.Context) (*model.GetFieldsResponse, *model.ApiError) {
	return nil, refused(fields)
}

func (*reader) GetTraceFields(context.Context) (*model.GetFieldsResponse, *model.ApiError) {
	return nil, refused(fields)
}

func (*reader) UpdateLogField(context.Context, *model.UpdateField) *model.ApiError {
	return refused("giving an attribute a column of its own")
}

func (*reader) UpdateTraceField(context.Context, *model.UpdateField) *model.ApiError {
	return refused("giving an attribute a column of its own")
}

// The questions that SigNoz itself has turned off, for which it has newer ones.

const old = "this older question, for which SigNoz has a newer one"

func (*reader) GetTimeSeriesResultV3(context.Context, string) ([]*v3.Series, error) {
	return nil, sqlgen.Unsupportedf(old)
}

func (*reader) GetListResultV3(context.Context, string) ([]*v3.Row, error) {
	return nil, sqlgen.Unsupportedf(old)
}

func (*reader) GetTraceAggregateAttributes(context.Context, *v3.AggregateAttributeRequest) (*v3.AggregateAttributeResponse, error) {
	return nil, sqlgen.Unsupportedf(old)
}

func (*reader) GetTraceAttributeKeys(context.Context, *v3.FilterAttributeKeyRequest) (*v3.FilterAttributeKeyResponse, error) {
	return nil, sqlgen.Unsupportedf(old)
}

func (*reader) GetTraceAttributeValues(context.Context, *v3.FilterAttributeValueRequest) (*v3.FilterAttributeValueResponse, error) {
	return nil, sqlgen.Unsupportedf(old)
}

func (*reader) GetSpanAttributeKeysByNames(context.Context, []string) (map[string]v3.AttributeKey, error) {
	return nil, sqlgen.Unsupportedf(old)
}

func (*reader) FetchTemporality(context.Context, valuer.UUID, []string) (map[string]map[v3.Temporality]bool, error) {
	return nil, sqlgen.Unsupportedf(old)
}

func (*reader) GetMetricAggregateAttributes(context.Context, valuer.UUID, *v3.AggregateAttributeRequest, bool) (*v3.AggregateAttributeResponse, error) {
	return nil, sqlgen.Unsupportedf(old)
}

func (*reader) GetMeterAggregateAttributes(context.Context, valuer.UUID, *v3.AggregateAttributeRequest) (*v3.AggregateAttributeResponse, error) {
	return nil, sqlgen.Unsupportedf(old)
}

func (*reader) GetMetricAttributeKeys(context.Context, valuer.UUID, *v3.FilterAttributeKeyRequest) (*v3.FilterAttributeKeyResponse, error) {
	return nil, sqlgen.Unsupportedf(old)
}

func (*reader) GetMeterAttributeKeys(context.Context, *v3.FilterAttributeKeyRequest) (*v3.FilterAttributeKeyResponse, error) {
	return nil, sqlgen.Unsupportedf(old)
}

func (*reader) GetMetricAttributeValues(context.Context, valuer.UUID, *v3.FilterAttributeValueRequest) (*v3.FilterAttributeValueResponse, error) {
	return nil, sqlgen.Unsupportedf(old)
}

func (*reader) GetLogAttributeKeys(context.Context, *v3.FilterAttributeKeyRequest) (*v3.FilterAttributeKeyResponse, error) {
	return nil, sqlgen.Unsupportedf(old)
}

func (*reader) GetLogAttributeValues(context.Context, *v3.FilterAttributeValueRequest) (*v3.FilterAttributeValueResponse, error) {
	return nil, sqlgen.Unsupportedf(old)
}

func (*reader) GetLogAggregateAttributes(context.Context, *v3.AggregateAttributeRequest) (*v3.AggregateAttributeResponse, error) {
	return nil, sqlgen.Unsupportedf(old)
}

func (*reader) GetQBFilterSuggestionsForLogs(context.Context, *v3.QBFilterSuggestionsRequest) (*v3.QBFilterSuggestionsResponse, *model.ApiError) {
	return nil, refused(old)
}

func (*reader) GetMetricMetadata(context.Context, valuer.UUID, string, string) (*v3.MetricMetadataResponse, error) {
	return nil, sqlgen.Unsupportedf(old)
}

func (*reader) UpdateMetricsMetadata(context.Context, valuer.UUID, *model.UpdateMetricsMetadata) *model.ApiError {
	return refused(old)
}

func (*reader) GetUpdatedMetricsMetadata(context.Context, valuer.UUID, ...string) (map[string]*model.UpdateMetricsMetadata, *model.ApiError) {
	return nil, refused(old)
}

func (*reader) CheckForLabelsInMetric(context.Context, valuer.UUID, string, []string) (bool, *model.ApiError) {
	return false, refused(old)
}
