package metrics

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"strconv"
	"strings"

	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/factory"
	"github.com/SigNoz/signoz/pkg/flagger"
	"github.com/SigNoz/signoz/pkg/querybuilder"
	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	"github.com/SigNoz/signoz/pkg/siglake/store"
	"github.com/SigNoz/signoz/pkg/statementbuilder/metricsstatementbuilder"
	"github.com/SigNoz/signoz/pkg/telemetryschema/metricstelemetryschema"
	"github.com/SigNoz/signoz/pkg/types/metrictypes"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
	"github.com/SigNoz/signoz/pkg/valuer"
)

type builder struct {
	logger   *slog.Logger
	asks     store.Store
	metadata telemetrytypes.MetadataStore
	flagger  flagger.Flagger
}

var _ qbtypes.StatementBuilder[qbtypes.MetricAggregation] = (*builder)(nil)

func NewStatementBuilder(settings factory.ProviderSettings, asks store.Store, metadata telemetrytypes.MetadataStore, fl flagger.Flagger) qbtypes.StatementBuilder[qbtypes.MetricAggregation] {
	return &builder{logger: factory.NewScopedProviderSettings(settings, "github.com/SigNoz/signoz/pkg/siglake/metrics").Logger(), asks: asks, metadata: metadata, flagger: fl}
}

type query = qbtypes.QueryBuilderQuery[qbtypes.MetricAggregation]

const milli = 1_000_000

// question is a question about one metric on its way to SQL. Its steps are SigNoz's own: the points of each series in
// each step of time made one number, the difference to the step before where a rate is asked, and the series of a
// group made one number.
type question struct {
	parts []Part
	// start and end are milliseconds, end itself left out.
	start, end uint64
	step       int64
	agg        qbtypes.MetricAggregation
	options    sqlgen.FilterOptions
	filter     string
	groupBy    []qbtypes.GroupByKey
	names      []string
	warnings   []string
	asks       store.Store
}

func (b *builder) Build(ctx context.Context, orgID valuer.UUID, start, end uint64, requestType qbtypes.RequestType, q query, variables map[string]qbtypes.VariableItem) (*qbtypes.Statement, error) {
	metricNames := querybuilder.FamilyMetricNames(ctx, orgID, b.flagger, q.Aggregations[0].MetricName)
	keys, _, err := b.metadata.GetKeysMulti(ctx, orgID, metricsstatementbuilder.KeySelectors(ctx, orgID, b.flagger, q, metricNames))
	if err != nil {
		return nil, err
	}
	start, end = querybuilder.AdjustedMetricTimeRange(start, end, uint64(q.StepInterval.Seconds()), q)

	histogram := q.Aggregations[0].Type == metrictypes.HistogramType
	q, byBucket := metricsstatementbuilder.OfHistogram(requestType, q)
	agg := byBucket.Aggregations[0]
	question := &question{
		start:   start,
		end:     end,
		step:    int64(q.StepInterval.Seconds()),
		agg:     agg,
		groupBy: byBucket.GroupBy,
		asks:    b.asks,
		options: sqlgen.FilterOptions{
			Query:          querybuilder.NewQueryInfo(ctx, orgID, b.flagger, telemetrytypes.SignalMetrics, &telemetrytypes.MetricContext{MetricName: agg.MetricName}, start, end),
			Keys:           keys,
			FullTextColumn: &telemetrytypes.TelemetryFieldKey{Name: labels},
			Variables:      variables,
			Logger:         b.logger,
		},
	}
	if q.Filter != nil {
		question.filter = q.Filter.Expression
	}
	for i, by := range byBucket.GroupBy {
		name := fmt.Sprintf("__GROUP_BY_KEY_%d_%s", i, by.Name)
		if by.Name == boundLabel {
			name = boundLabel
		}
		question.names = append(question.names, name)
	}

	sketches := agg.Type == metrictypes.ExpHistogramType && agg.SpaceAggregation.IsPercentile()
	if !sketches {
		// SigNoz's own word on what may be asked of a metric's points.
		if err := validated(agg, start, end); err != nil {
			return nil, err
		}
	}
	if sketches {
		for _, name := range metricNames {
			question.parts = append(question.parts, sketchOf(name))
		}
	} else if question.parts, err = Parts(ctx, b.asks, metricNames, start*milli, end*milli); err != nil {
		return nil, err
	}

	var spatial string
	if sketches {
		spatial, err = question.quantiles(ctx, agg.SpaceAggregation.Percentile())
	} else {
		spatial, err = question.spatial(ctx)
	}
	if err != nil {
		return nil, err
	}

	// The groups of the answer, which are not those of the steps before where buckets were asked for.
	groups := make([]string, len(q.GroupBy))
	for i := range q.GroupBy {
		groups[i] = fmt.Sprintf("g%d", i)
	}
	bound := fmt.Sprintf("g%d", len(byBucket.GroupBy)-1)
	var answer answer
	switch {
	case requestType.CountsIntoBuckets() && histogram:
		answer = bucketed(spatial, groups, bound)
	case requestType.CountsIntoBuckets():
		answer = spread(spatial, groups, *q.Aggregations[0].HeatmapBucketing)
	case histogram && q.Aggregations[0].SpaceAggregation.IsPercentile():
		answer = answering(quantileOf(spatial, groups, bound, q.Aggregations[0].SpaceAggregation.Percentile()), groups)
	case histogram && q.Aggregations[0].SpaceAggregation == metrictypes.SpaceAggregationCount && q.Aggregations[0].ComparisonSpaceAggregationParam != nil:
		sql, err := countedTo(spatial, groups, bound, q.Aggregations[0].ComparisonSpaceAggregationParam)
		if err != nil {
			return nil, err
		}
		answer = answering(sql, groups)
	case histogram:
		answer = answering(spatial, append(groups, bound))
		if q.Aggregations[0].SpaceAggregation == metrictypes.SpaceAggregationCount {
			answer.orders = append(groups, "ts", asBound(bound))
		} else {
			answer.orders = append(groups, "ts")
		}
	default:
		answer = answering(spatial, groups)
	}

	where := ""
	if q.Having != nil && q.Having.Expression != "" && !requestType.CountsIntoBuckets() {
		having, err := querybuilder.NewHavingExpressionRewriter().RewriteForMetrics(q.Having.Expression, q.Aggregations)
		if err != nil {
			return nil, err
		}
		where = " where " + having
	}
	selects := []string{"ts"}
	shape := []sqlgen.Out{{Name: "ts"}}
	for i, group := range answer.groups {
		selects = append(selects, group)
		shape = append(shape, sqlgen.Out{Name: question.names[i]})
	}
	for _, value := range answer.values {
		selects = append(selects, value)
		shape = append(shape, sqlgen.Out{Name: value})
	}
	sql := fmt.Sprintf("select %s from (%s)%s order by %s", strings.Join(selects, ", "), answer.sql, where, strings.Join(answer.orders, ", "))
	return &qbtypes.Statement{Query: sqlgen.Seal(sql, shape), Warnings: question.warnings}, nil
}

// answer is the last step: its columns ts, the groups and the values, and what it is ordered by.
type answer struct {
	sql    string
	groups []string
	values []string
	orders []string
}

func answering(sql string, groups []string) answer {
	return answer{sql: sql, groups: groups, values: []string{"value"}, orders: append(append([]string{}, groups...), "ts")}
}

func validated(agg qbtypes.MetricAggregation, start, end uint64) error {
	table, _ := metricstelemetryschema.WhichSamplesTableToUse(start, end, agg.Type, agg.TimeAggregation, false, agg.TableHints)
	temporalities := []metrictypes.Temporality{agg.Temporality}
	if agg.Temporality == metrictypes.Multiple {
		temporalities = []metrictypes.Temporality{metrictypes.Delta, metrictypes.Cumulative}
	}
	for _, temporality := range temporalities {
		if _, err := metricstelemetryschema.AggregationColumnForSamplesTable(table, temporality, agg.TimeAggregation); err != nil {
			return err
		}
	}
	switch agg.SpaceAggregation {
	case metrictypes.SpaceAggregationSum, metrictypes.SpaceAggregationAvg, metrictypes.SpaceAggregationMin, metrictypes.SpaceAggregationMax, metrictypes.SpaceAggregationCount:
		return nil
	}
	return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid space aggregation %q for a metric of type %q", agg.SpaceAggregation.StringValue(), agg.Type.StringValue())
}

func list(columns ...[]string) string {
	var all []string
	for _, each := range columns {
		all = append(all, each...)
	}
	return strings.Join(all, ", ")
}

func (q *question) groups() []string {
	groups := make([]string, len(q.groupBy))
	for i := range q.groupBy {
		groups[i] = fmt.Sprintf("g%d", i)
	}
	return groups
}

// rows are a part's points that meet the filter, with what is named by columns, the time and the groups of each.
// Every column is given a name by its place, so that the parts of a metric can be put under one another.
func (q *question) rows(ctx context.Context, part Part, columns []string) (string, error) {
	source := Source{Part: part, Places: PlacesOf(q.options.Keys)}
	filter, err := sqlgen.Where(ctx, source, q.filter, q.options)
	if err != nil {
		return "", err
	}
	first := len(q.warnings) == 0
	if first {
		q.warnings = append(q.warnings, filter.Warnings...)
	}
	selects := append([]string{}, columns...)
	for i := range q.groupBy {
		selected, err := sqlgen.Select(ctx, source, q.options.Query, &q.groupBy[i].TelemetryFieldKey, telemetrytypes.FieldDataTypeString, q.options.Keys)
		if err != nil {
			return "", err
		}
		// The bucket is a group that was not asked for, so what is said of its name is not for the one who asked.
		if first && !(q.agg.Type == metrictypes.HistogramType && q.groupBy[i].Name == boundLabel) {
			q.warnings = append(q.warnings, selected.Warnings...)
		}
		sql := selected.SQL
		if selected.Nullable {
			sql = fmt.Sprintf("coalesce(%s, '')", sql)
		}
		selects = append(selects, fmt.Sprintf("%s as g%d", sql, i))
	}
	from, conds := part.Rows(q.asks, sqlgen.Between(q.start*milli, q.end*milli)...)
	if filter.SQL != "" {
		conds = append(conds, "("+filter.SQL+")")
	}
	if wanted, ok := map[metrictypes.Temporality]int{metrictypes.Delta: delta, metrictypes.Cumulative: cumulative, metrictypes.Unspecified: unspecified}[q.agg.Temporality]; ok {
		conds = append(conds, fmt.Sprintf("(%s) = %d", part.temporality, wanted))
	}
	return fmt.Sprintf("select %s from %s where %s", strings.Join(selects, ", "), from, strings.Join(conds, " and ")), nil
}

// points are the points of all the parts: ts, at, v, t, the columns of a series and the groups.
func (q *question) points(ctx context.Context) (sql string, series []string, err error) {
	var each []string
	// A histogram whose buckets changed is a part for each set of them, and one metric all the same.
	metric := map[string]int{}
	for _, part := range q.parts {
		if _, ok := metric[part.Name]; !ok {
			metric[part.Name] = len(metric)
		}
		label := "''"
		if part.label != "" {
			label = "label"
		}
		columns := []string{sqlgen.Bin(q.step) + " as ts", "timestamp_ns as at", part.Value() + " as v", fmt.Sprintf("cast(%s as int) as t", part.temporality)}
		series = nil
		for j, column := range identity {
			columns = append(columns, fmt.Sprintf("%s as s%d", column, j))
			series = append(series, fmt.Sprintf("s%d", j))
		}
		columns = append(columns, label+" as label", fmt.Sprintf("%d as metric", metric[part.Name]))
		one, err := q.rows(ctx, part, columns)
		if err != nil {
			return "", nil, err
		}
		each = append(each, one)
	}
	series = append(series, "label", "t")
	if len(metric) > 1 {
		series = append(series, "metric")
	}
	return strings.Join(each, " union all "), series, nil
}

// over is what the points of one series in one step come to. A rate's are added up where they are changes, and the
// last of them is taken, as the greatest, where they are counts so far.
func over(v string, aggregation metrictypes.TimeAggregation, temporality string) string {
	switch aggregation {
	case metrictypes.TimeAggregationLatest:
		return "last_value(" + v + " order by at)"
	case metrictypes.TimeAggregationSum:
		return "sum(" + v + ")"
	case metrictypes.TimeAggregationAvg:
		return "avg(" + v + ")"
	case metrictypes.TimeAggregationMin:
		return "min(" + v + ")"
	case metrictypes.TimeAggregationMax:
		return "max(" + v + ")"
	case metrictypes.TimeAggregationCount:
		return "cast(count(" + v + ") as double)"
	case metrictypes.TimeAggregationCountDistinct:
		return "cast(count(distinct " + v + ") as double)"
	}
	switch temporality {
	case "delta", "unspecified":
		return "sum(" + v + ")"
	case "cumulative":
		return "max(" + v + ")"
	}
	return fmt.Sprintf("case when t = %[1]d then sum(%[2]s) else max(%[2]s) end", delta, v)
}

// temporality is that of the points as the steps take it, empty where they are of both kinds.
func (q *question) temporality() string {
	switch q.agg.Temporality {
	case metrictypes.Multiple:
		return ""
	case metrictypes.Delta, metrictypes.Cumulative:
		return q.agg.Temporality.StringValue()
	}
	return "unspecified"
}

// spatial gives ts, the groups and value: a number a group and step.
func (q *question) spatial(ctx context.Context) (string, error) {
	if ok, err := q.sideBySide(ctx); err != nil {
		return "", err
	} else if ok {
		return q.buckets(ctx)
	}
	points, series, err := q.points(ctx)
	if err != nil {
		return "", err
	}
	groups := q.groups()
	if qbtypes.CanShortCircuitDelta(q.agg) {
		// What the series come to in a step is what their points do.
		value := over("v", q.agg.TimeAggregation, "delta")
		if q.agg.TimeAggregation == metrictypes.TimeAggregationRate {
			value = fmt.Sprintf("%s / %d", value, q.step)
		}
		return fmt.Sprintf("select ts%s, %s as value from (%s) group by %s", comma(groups), value, points, list([]string{"ts"}, groups)), nil
	}

	temporality := q.temporality()
	each := fmt.Sprintf("select %s, %s as v from (%s) group by %s", list([]string{"ts"}, groups, series), over("v", q.agg.TimeAggregation, temporality), points, list([]string{"ts"}, groups, series))
	if q.agg.TimeAggregation == metrictypes.TimeAggregationRate || q.agg.TimeAggregation == metrictypes.TimeAggregationIncrease {
		each = q.changes(each, temporality, groups, series)
	}
	conds := []string{"v is not null", "not isnan(v)"}
	if q.agg.ValueFilter != nil {
		conds = append(conds, "v = "+sqlgen.Double(q.agg.ValueFilter.Value))
	}
	space := q.agg.SpaceAggregation.StringValue() + "(v)"
	if q.agg.SpaceAggregation == metrictypes.SpaceAggregationCount {
		space = "cast(count(v) as double)"
	}
	return fmt.Sprintf("select ts%s, %s as value from (%s) where %s group by %s", comma(groups), space, each, strings.Join(conds, " and "), list([]string{"ts"}, groups)), nil
}

// changes makes what the series come to in each step (each: ts, the groups, the series' columns and v) what they have
// grown by since the step before, by the second where a rate is asked. A series' first step has none before it. One
// that is less than before has begun anew, from nothing. A delta's step is its growth as it is.
func (q *question) changes(each, temporality string, groups, series []string) string {
	perStep, perSecond := "", ""
	if q.agg.TimeAggregation == metrictypes.TimeAggregationRate {
		perStep = fmt.Sprintf(" / %d", q.step)
		perSecond = " / (extract(epoch from ts) - extract(epoch from lag(ts) over w))"
	}
	if temporality == "delta" {
		return fmt.Sprintf("select ts%s, v%s as v from (%s)", comma(groups), perStep, each)
	}
	return fmt.Sprintf("select ts%s, %s as v from (%s) window w as (partition by %s order by ts)", comma(groups), grown("v", "lag(v) over w", temporality, perStep, perSecond), each, list(series))
}

// grown is what v has grown by since the step before.
func grown(v, before, temporality, perStep, perSecond string) string {
	sql := fmt.Sprintf("case when %[2]s is null then null when %[1]s < %[2]s then %[1]s%[3]s else (%[1]s - %[2]s)%[3]s end", v, before, perSecond)
	if temporality == "" {
		sql = fmt.Sprintf("case when t = %d then %s%s else %s end", delta, v, perStep, sql)
	}
	return sql
}

func comma(columns []string) string {
	if len(columns) == 0 {
		return ""
	}
	return ", " + strings.Join(columns, ", ")
}

// asBound is a bucket's bound as a number.
func asBound(label string) string {
	return fmt.Sprintf("case when %[1]s = '+Inf' then %[2]s else try_cast(%[1]s as double) end", label, sqlgen.Double(math.Inf(1)))
}

func partition(groups []string) string { return list(groups, []string{"ts"}) }

// quantileOf is SigNoz's histogramQuantile, which is Prometheus's: the buckets in the order of their bounds, a count
// that falls from one to the next held at what it was, and the place in the bucket that the quantile falls into taken
// as evenly filled.
func quantileOf(spatial string, groups []string, bound string, quantile float64) string {
	by := partition(groups)
	q := sqlgen.Double(rounded(quantile, 3))
	inf := sqlgen.Double(math.Inf(1))
	raised := fmt.Sprintf("select %s, le, max(value) over (partition by %s order by le rows between unbounded preceding and current row) as c from (select %s, %s as le, sum(value) as value from (%s) group by %s)",
		by, by, by, asBound(bound), spatial, list(groups, []string{"ts", asBound(bound)}))
	placed := fmt.Sprintf("select %s, le, c, lag(c) over (partition by %s order by le) as pc, lag(le) over (partition by %s order by le) as ple, max(c) over (partition by %s) as total, max(le) over (partition by %s) as top, count(*) over (partition by %s) as n from (%s)",
		by, by, by, by, by, by, raised)
	value := fmt.Sprintf(`case when total = 0 or n < 2 or top < %[1]s then cast('NaN' as double)
 when le = %[1]s then ple
 when pc is null and le <= 0 then le
 else coalesce(ple, 0.0) + (le - coalesce(ple, 0.0)) * ((%[2]s * total - coalesce(pc, 0.0)) / (c - coalesce(pc, 0.0))) end`, inf, q)
	return fmt.Sprintf("select %s, %s as value from (%s) where c >= %s * total and (pc is null or pc < %s * total)", by, value, placed, q, q)
}

// rounded is a number as the format with so many places after the point writes it.
func rounded(f float64, places int) float64 {
	made, _ := strconv.ParseFloat(strconv.FormatFloat(f, 'f', places, 64), 64)
	return made
}

// countedTo is how many observations are under a threshold, or over it: those of the buckets under it, and of the one
// that it falls into the part that it is at.
func countedTo(spatial string, groups []string, bound string, param *metrictypes.ComparisonSpaceAggregationParam) (string, error) {
	if _, err := metricstelemetryschema.AggregationQueryForHistogramCountWithParams(param); err != nil {
		return "", err
	}
	by := partition(groups)
	at := sqlgen.Double(rounded(param.Threshold, 6))
	parts := fmt.Sprintf(`select %[1]s, coalesce(last_value(value order by le) filter (where le <= %[2]s), 0.0) as under, coalesce(max(le) filter (where le <= %[2]s), 0.0) as low,
 coalesce(first_value(value order by le) filter (where le > %[2]s), 0.0) as above, coalesce(min(le) filter (where le > %[2]s), 0.0) as high, last_value(value order by le) as total
 from (select %[1]s, %[3]s as le, value from (%[4]s)) group by %[1]s`, by, at, asBound(bound), spatial)
	value := fmt.Sprintf("under + (above - under) * (%s - low) / (high - low)", at)
	if param.Operater == ">" {
		value = fmt.Sprintf("total - (%s)", value)
	}
	return fmt.Sprintf("select %s, %s as value from (%s)", by, value, parts), nil
}

// bucketed is a histogram's heatmap: a row a bucket, with what it counts and the one under it does not.
func bucketed(spatial string, groups []string, bound string) answer {
	by := partition(groups)
	least, most := qbtypes.HeatmapBucketMinColumn, qbtypes.HeatmapBucketMaxColumn
	sql := fmt.Sprintf("select %[1]s, coalesce(lag(le) over w, %[2]s) as %[3]s, le as %[4]s, greatest(value - coalesce(lag(value) over w, 0.0), 0.0) as __result_0 from (select %[1]s, %[5]s as le, value from (%[6]s)) window w as (partition by %[1]s order by le)",
		by, sqlgen.Double(math.Inf(-1)), least, most, asBound(bound), spatial)
	return answer{sql: sql, groups: groups, values: []string{least, most, "__result_0"}, orders: append(append([]string{}, groups...), "ts", most)}
}

// spread is the heatmap of a metric of numbers: each group's number in a step counts once in the bucket it falls in.
func spread(spatial string, groups []string, bucketing qbtypes.HeatmapBucketing) answer {
	least, most := qbtypes.HeatmapBucketMinColumn, qbtypes.HeatmapBucketMaxColumn
	low, high := sqlgen.Buckets(bucketing, "value")
	sql := fmt.Sprintf("select %s, %s as %s, %s as %s, 1.0 as __result_0 from (%s)", partition(groups), low, least, high, most, spatial)
	return answer{sql: sql, groups: groups, values: []string{least, most, "__result_0"}, orders: append(append([]string{}, groups...), "ts", most)}
}

// quantiles are those of exponential histograms: the counts of all that fall into a group and a step put together, in
// the buckets of the coarsest of them, and the middle of the bucket in which the quantile is. The buckets are those
// that SigNoz's sketches are made of, which it makes a little coarser when it puts them together.
func (q *question) quantiles(ctx context.Context, quantile float64) (string, error) {
	var each []string
	for _, part := range q.parts {
		one, err := q.rows(ctx, part, []string{sqlgen.Bin(q.step) + " as ts", "scale", "zero_count", "positive_offset", "positive_counts", "negative_offset", "negative_counts"})
		if err != nil {
			return "", err
		}
		each = append(each, one)
	}
	points := strings.Join(each, " union all ")
	groups := q.groups()
	by := partition(groups)
	side := func(name string, sign int) string {
		return fmt.Sprintf("select %[1]s, scale, %[2]d as sign, coalesce(%[3]s_offset, 0) + unnest(range(0, cardinality(%[3]s_counts))) as i, unnest(%[3]s_counts) as c from (%[4]s)", by, sign, name, points)
	}
	zeros := fmt.Sprintf("select %s, scale, 0 as sign, 0 as i, zero_count as c from (%s)", by, points)
	cells := fmt.Sprintf("select *, min(scale) over (partition by %s) as m from (%s union all %s union all %s) where c > 0", by, side("positive", 1), side("negative", -1), zeros)
	// 2^(2^-m) is the base of the buckets of scale m, and of two scales the finer one's buckets fall into the coarser's
	// by halves.
	placed := fmt.Sprintf(`select %[1]s, case when sign = 0 then 0.0 else sign * power(2.0, floor(i / power(2.0, scale - m)) * power(2.0, -m)) * 2.0 * power(2.0, power(2.0, -m)) / (1.0 + power(2.0, power(2.0, -m))) end as at, c from (%[2]s)`, by, cells)
	counted := fmt.Sprintf("select %[1]s, at, sum(c) as c from (%[2]s) group by %[1]s, at", by, placed)
	running := fmt.Sprintf("select %[1]s, at, c, sum(c) over (partition by %[1]s order by at rows between unbounded preceding and current row) as upto, sum(c) over (partition by %[1]s) as total from (%[2]s)", by, counted)
	return fmt.Sprintf("select %[1]s, min(at) as value from (%[2]s) where upto > %[3]s * (total - 1) group by %[1]s", by, running, sqlgen.Double(quantile)), nil
}
