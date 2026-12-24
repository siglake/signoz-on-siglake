package metricsstatementbuilder

import (
	"context"
	"slices"

	"github.com/SigNoz/signoz/pkg/flagger"
	"github.com/SigNoz/signoz/pkg/querybuilder"
	"github.com/SigNoz/signoz/pkg/types/metrictypes"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
	"github.com/SigNoz/signoz/pkg/valuer"
)

// What pkg/siglake shares with the statement builder here: what is done to a question before any SQL is written.

// KeySelectors are the names of labels that a question uses, for each of the names that its metric goes by. An order by the
// aggregation has none.
func KeySelectors(ctx context.Context, orgID valuer.UUID, fl flagger.Flagger, query qbtypes.QueryBuilderQuery[qbtypes.MetricAggregation], metricNames []string) []*telemetrytypes.FieldKeySelector {
	var orders []qbtypes.OrderBy
	for _, order := range query.ResolvedOrder() {
		if !order.IsAggregation {
			orders = append(orders, order.OrderBy)
		}
	}
	query.Order = orders
	return expandSelectorsForMetricNames(querybuilder.ExpandKeySelectorsForFamilies(ctx, orgID, fl, GetKeySelectors(query)), metricNames)
}

// OfHistogram makes a question about a histogram's buckets the one that is asked by bucket, and gives the question
// itself back without a bucket among its groups. Any other question is both as it is.
func OfHistogram(requestType qbtypes.RequestType, query qbtypes.QueryBuilderQuery[qbtypes.MetricAggregation]) (asked, byBucket qbtypes.QueryBuilderQuery[qbtypes.MetricAggregation]) {
	if query.Aggregations[0].Type != metrictypes.HistogramType {
		return query, query
	}
	query.GroupBy = slices.DeleteFunc(slices.Clone(query.GroupBy), isHistogramBucket)
	return query, rewriteQueryForHistogramCTE(requestType, query)
}
