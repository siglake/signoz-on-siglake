// Package reader is the part of SigNoz's API that asks the telemetry itself, past the querier: the older pages of
// services, the service map, exceptions, usage and a trace by its id.
package reader

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/flagger"
	"github.com/SigNoz/signoz/pkg/query-service/app/traces/smart"
	"github.com/SigNoz/signoz/pkg/query-service/interfaces"
	"github.com/SigNoz/signoz/pkg/query-service/model"
	"github.com/SigNoz/signoz/pkg/semconv"
	"github.com/SigNoz/signoz/pkg/siglake/metrics"
	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	"github.com/SigNoz/signoz/pkg/siglake/store"
	"github.com/SigNoz/signoz/pkg/siglake/traces"
	"github.com/SigNoz/signoz/pkg/types/featuretypes"
	"github.com/SigNoz/signoz/pkg/types/spantypes"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
	"github.com/SigNoz/signoz/pkg/valuer"
)

// reader answers what is asked of Siglake here. What SigNoz's own reader asks of others than ClickHouse, PromQL and
// what is kept in its own database, stays that reader's.
type reader struct {
	interfaces.Reader
	asks     store.Store
	metadata telemetrytypes.MetadataStore
	flagger  flagger.Flagger
	spans    spantypes.TraceStore
}

// New puts Siglake in the place of ClickHouse under SigNoz's own reader.
func New(own interfaces.Reader, asks store.Store, metadata telemetrytypes.MetadataStore, spans spantypes.TraceStore, fl flagger.Flagger) interfaces.Reader {
	return &reader{Reader: own, asks: asks, metadata: metadata, spans: spans, flagger: fl}
}

// failed is what a page of these is told. A refusal goes to it whole, as its type is what the handlers look for.
func failed(err error) *model.ApiError {
	return &model.ApiError{Typ: model.ErrorExec, Err: err}
}

func refused(what string) *model.ApiError {
	return &model.ApiError{Typ: model.ErrorNotImplemented, Err: sqlgen.Unsupportedf("%s", what)}
}

func (r *reader) spansTable() string { return r.asks.Table("traces") }

// between is the condition on spans that start from one time to another, the last included.
func between(start, end time.Time) []string {
	return sqlgen.Between(uint64(start.UnixNano()), uint64(end.UnixNano())+1)
}

func (r *reader) GetServicesList(ctx context.Context) (*[]string, error) {
	now := time.Now()
	services := []string{}
	asked, err := r.asks.Ask(ctx, fmt.Sprintf("select distinct service_name from %s where %s", r.spansTable(), strings.Join(between(now.Add(-24*time.Hour), now.Add(24*time.Hour)), " and ")))
	if err != nil {
		return nil, err
	}
	defer asked.Close()
	for asked.Next() {
		var service string
		if err := asked.Scan(&service); err != nil {
			return nil, err
		}
		services = append(services, service)
	}
	return &services, asked.Err()
}

func (r *reader) GetTopLevelOperations(ctx context.Context, start, _ time.Time, services []string) (*map[string][]string, *model.ApiError) {
	operations, err := traces.ByService(ctx, r.asks, start, services)
	if err != nil {
		return nil, failed(err)
	}
	return &operations, nil
}

// resourceText is a resource attribute's text, or that of the names that OpenTelemetry has had for it where SigNoz is
// told to take them as one.
func (r *reader) resourceText(ctx context.Context, orgID valuer.UUID, name string) string {
	names := []string{name}
	if r.flagger.BooleanOrEmpty(ctx, flagger.FeatureResolveSemconvFamilies, featuretypes.NewFlaggerEvaluationContext(orgID)) {
		if members := semconv.Members(semconv.KindAttribute, telemetrytypes.FieldKeySelector{Name: name, Signal: telemetrytypes.SignalTraces, FieldContext: telemetrytypes.FieldContextResource}); len(members) > 0 {
			names = members
		}
	}
	reads := make([]string, len(names))
	for i, one := range names {
		reads[i] = sqlgen.Attributes("resource_attributes").Any(one).Texted()
	}
	return "coalesce(" + strings.Join(reads, ", ") + ", '')"
}

// ofResource are the conditions of the tags of the services' pages, which are of the resource whatever they say.
func (r *reader) ofResource(ctx context.Context, orgID valuer.UUID, tags []model.TagQueryParam) ([]string, error) {
	var conds []string
	for _, tag := range tags {
		if tag.Key == "signoz.collector.id" {
			continue
		}
		text := r.resourceText(ctx, orgID, tag.Key)
		switch tag.Operator {
		case model.InOperator:
			conds = append(conds, fmt.Sprintf("%s in (%s)", text, sqlgen.Strs(tag.StringValues)))
		case model.NotInOperator:
			conds = append(conds, fmt.Sprintf("%s not in (%s)", text, sqlgen.Strs(tag.StringValues)))
		default:
			return nil, fmt.Errorf("operator %s not supported", tag.Operator) //nolint:forbidigo // SigNoz's words
		}
	}
	return conds, nil
}

func (r *reader) GetServices(ctx context.Context, orgID valuer.UUID, params *model.GetServicesParams) (*[]model.ServiceItem, *model.ApiError) {
	services := []model.ServiceItem{}
	operations, err := traces.OperationsOf(r.asks).Since(ctx, uint64(params.Start.UnixNano()))
	if err != nil {
		return nil, failed(err)
	}
	tagged, err := r.ofResource(ctx, orgID, params.Tags)
	if err != nil {
		// SigNoz's own reader leaves out every service it could not write the question for, and that is all of them.
		return &services, nil
	}
	names, apiErr := r.GetTopLevelOperations(ctx, *params.Start, *params.End, nil)
	if apiErr != nil {
		return nil, apiErr
	}
	conds := append(append(between(*params.Start, *params.End), traces.Among(operations)), tagged...)
	asked, err := r.asks.Ask(ctx, fmt.Sprintf(`select service_name, %s, avg(cast(duration_ns as double)), count(*), count(*) filter (where status_code = 2) from %s where %s group by service_name order by service_name`,
		sqlgen.Percentile("0.99", "cast(duration_ns as double)", ""), r.spansTable(), strings.Join(conds, " and ")))
	if err != nil {
		return nil, failed(err)
	}
	defer asked.Close()
	for asked.Next() {
		var item model.ServiceItem
		if err := asked.Scan(&item.ServiceName, &item.Percentile99, &item.AvgDuration, &item.NumCalls, &item.NumErrors); err != nil {
			return nil, failed(err)
		}
		item.CallRate = float64(item.NumCalls) / float64(params.Period)
		item.ErrorRate = float64(item.NumErrors) * 100 / float64(item.NumCalls)
		item.DataWarning = model.DataWarning{TopLevelOps: (*names)[item.ServiceName]}
		services = append(services, item)
	}
	if err := asked.Err(); err != nil {
		return nil, failed(err)
	}
	return &services, nil
}

func (r *reader) GetTopOperations(ctx context.Context, orgID valuer.UUID, params *model.GetTopOperationsParams) (*[]model.TopOperationsItem, *model.ApiError) {
	tagged, err := r.ofResource(ctx, orgID, params.Tags)
	if err != nil {
		return nil, failed(fmt.Errorf("error in processing sql query")) //nolint:forbidigo // SigNoz's words
	}
	conds := append(append(between(*params.Start, *params.End), "service_name = "+sqlgen.Str(params.ServiceName)), tagged...)
	limit := ""
	if params.Limit > 0 {
		limit = fmt.Sprintf(" limit %d", params.Limit)
	}
	duration := "cast(duration_ns as double)"
	asked, err := r.asks.Ask(ctx, fmt.Sprintf("select %s, %s, %s as p99, count(*), count(*) filter (where status_code = 2), span_name from %s where %s group by span_name order by p99 desc, span_name%s",
		sqlgen.Percentile("0.5", duration, ""), sqlgen.Percentile("0.95", duration, ""), sqlgen.Percentile("0.99", duration, ""), r.spansTable(), strings.Join(conds, " and "), limit))
	if err != nil {
		return nil, failed(err)
	}
	defer asked.Close()
	operations := []model.TopOperationsItem{}
	for asked.Next() {
		var item model.TopOperationsItem
		if err := asked.Scan(&item.Percentile50, &item.Percentile95, &item.Percentile99, &item.NumCalls, &item.ErrorCount, &item.Name); err != nil {
			return nil, failed(err)
		}
		operations = append(operations, item)
	}
	if err := asked.Err(); err != nil {
		return nil, failed(err)
	}
	return &operations, nil
}

// GetUsage counts the spans of each stretch of hours. SigNoz keeps these counts by the hour, so an hour is counted
// whole when it begins in the time asked for.
func (r *reader) GetUsage(ctx context.Context, params *model.GetUsageParams) (*[]model.UsageItem, error) {
	hour := time.Hour.Nanoseconds()
	first := (params.Start.UnixNano() + hour - 1) / hour * hour
	last := params.End.UnixNano()/hour*hour + hour
	step := int64(max(params.StepHour, 1)) * hour
	conds := sqlgen.Between(uint64(first), uint64(last))
	if params.ServiceName != "" {
		conds = append(conds, "service_name = "+sqlgen.Str(params.ServiceName))
	}
	items := []model.UsageItem{}
	if first >= last {
		return &items, nil
	}
	asked, err := r.asks.Ask(ctx, fmt.Sprintf("select timestamp_ns / %[1]d * %[1]d as at, count(*) from %[2]s where %[3]s group by 1 order by 1", step, r.spansTable(), strings.Join(conds, " and ")))
	if err != nil {
		return nil, err
	}
	defer asked.Close()
	for asked.Next() {
		var at int64
		var item model.UsageItem
		if err := asked.Scan(&at, &item.Count); err != nil {
			return nil, err
		}
		item.Time, item.Timestamp = time.Unix(0, at).UTC(), uint64(at)
		items = append(items, item)
	}
	return &items, asked.Err()
}

// ofMap are the attributes that the service map is filtered by, by the names that its page has for them.
var ofMap = map[string]string{"deployment_environment": "deployment.environment", "k8s_cluster_name": "k8s.cluster.name", "k8s_namespace_name": "k8s.namespace.name"}

// ofMapTags are the conditions of the service map's tags. A tag of another name is passed over, as SigNoz does.
func (r *reader) ofMapTags(ctx context.Context, orgID valuer.UUID, tags []model.TagQueryParam) ([]string, error) {
	var conds []string
	for _, tag := range tags {
		name, ok := ofMap[strings.ReplaceAll(tag.Key, ".", "_")]
		if !ok && r.flagger.BooleanOrEmpty(ctx, flagger.FeatureResolveSemconvFamilies, featuretypes.NewFlaggerEvaluationContext(orgID)) {
			name, ok = "deployment.environment", tag.Key == "deployment.environment.name"
		}
		if !ok || len(tag.StringValues) == 0 {
			continue
		}
		text := "coalesce(" + sqlgen.Attributes("resource_attributes").Any(name).Texted() + ", '')"
		switch tag.Operator {
		case model.InOperator, model.EqualOperator:
			conds = append(conds, fmt.Sprintf("%s in (%s)", text, sqlgen.Strs(tag.StringValues)))
		case model.NotInOperator, model.NotEqualOperator:
			conds = append(conds, fmt.Sprintf("%s not in (%s)", text, sqlgen.Strs(tag.StringValues)))
		case model.ExistsOperator: // the column of the map is never without a value
		case model.NotExistsOperator:
			conds = append(conds, "false")
		default:
			return nil, sqlgen.Unsupportedf("the operator %s on the service map", tag.Operator)
		}
	}
	return conds, nil
}

// beforeChild is how long before a span its parent is looked for.
const beforeChild = time.Hour

// GetDependencyGraph says which service calls which, and which database and queue. SigNoz keeps this by the minute as
// spans are written, where a parent counts only when it came in one block with its child; here it counts whenever it
// came.
func (r *reader) GetDependencyGraph(ctx context.Context, orgID valuer.UUID, params *model.GetServicesParams) (*[]model.ServiceMapDependencyResponseItem, error) {
	tagged, err := r.ofMapTags(ctx, orgID, params.Tags)
	if err != nil {
		return nil, err
	}
	// The minutes that begin in the time asked for, by whole seconds.
	minute := int64(60)
	first, last := (params.Start.Unix()+minute-1)/minute*minute, params.End.Unix()/minute*minute+minute
	graph := []model.ServiceMapDependencyResponseItem{}
	if first >= last {
		return &graph, nil
	}
	start, end := uint64(first)*uint64(time.Second), uint64(last)*uint64(time.Second)
	in := strings.Join(append(sqlgen.Between(start, end), tagged...), " and ")
	parents := strings.Join(sqlgen.Between(start-uint64(beforeChild), end), " and ")
	of := func(name string) string { return sqlgen.Attributes("span_attributes").Text(name).SQL }
	duration := "cast(d as double)"
	var quantiles []string
	for _, level := range []string{"0.5", "0.75", "0.9", "0.95", "0.99"} {
		quantiles = append(quantiles, sqlgen.Percentile(level, duration, ""))
	}
	asked, err := r.asks.Ask(ctx, fmt.Sprintf(`select src, dest, %[1]s, count(*), count(*) filter (where s = 2) from (
select src, dest, d, s from (select service_name as src, unnest(make_array(%[2]s, %[3]s)) as dest, duration_ns as d, status_code as s from %[4]s where %[5]s and span_kind <> 2) where dest <> ''
union all select p.service_name as src, c.service_name as dest, c.duration_ns as d, c.status_code as s
from (select trace_id, parent_span_id, service_name, duration_ns, status_code from %[4]s where %[5]s and parent_span_id is not null) c
join (select trace_id, span_id, service_name from %[4]s where %[6]s) p on c.trace_id = p.trace_id and c.parent_span_id = p.span_id where c.service_name <> p.service_name
) group by src, dest order by src, dest`, strings.Join(quantiles, ", "), of("db.system"), of("messaging.system"), r.spansTable(), in, parents))
	if err != nil {
		return nil, err
	}
	defer asked.Close()
	seconds := float64(params.End.Unix() - params.Start.Unix())
	for asked.Next() {
		var item model.ServiceMapDependencyResponseItem
		var wrong uint64
		if err := asked.Scan(&item.Parent, &item.Child, &item.P50, &item.P75, &item.P90, &item.P95, &item.P99, &item.CallCount, &wrong); err != nil {
			return nil, err
		}
		item.CallRate = float64(item.CallCount) / seconds
		item.ErrorRate = float64(wrong) / float64(item.CallCount) * 100
		graph = append(graph, item)
	}
	return &graph, asked.Err()
}

func (r *reader) GetMinAndMaxTimestampForTraceID(ctx context.Context, traceIDs []string) (int64, int64, error) {
	first, last, exists, err := r.asks.TraceTimes(ctx, traceIDs)
	if err == nil && !exists {
		first = time.Now().UnixNano()
		last = first
	}
	return first, last, err
}

// SearchTraces gives a trace's spans as rows, in the form of SigNoz's first page of a trace.
func (r *reader) SearchTraces(ctx context.Context, params *model.SearchTracesParams) (*[]model.SearchSpansResult, error) {
	result := []model.SearchSpansResult{{
		Columns: []string{"__time", "SpanId", "TraceId", "ServiceName", "Name", "Kind", "DurationNano", "TagsKeys", "TagsValues", "References", "Events", "HasError", "StatusMessage", "StatusCodeString", "SpanKind"},
		Events:  [][]any{},
	}}
	bounds, err := r.spans.GetTraceBounds(ctx, params.TraceID)
	if err != nil {
		if errors.Ast(err, errors.TypeNotFound) {
			return &result, nil
		}
		return nil, err
	}
	if bounds.NumSpans > uint64(params.MaxSpansInTrace) {
		return nil, fmt.Errorf("max spans allowed in trace limit reached, please contact support for more details") //nolint:forbidigo // SigNoz's words
	}
	kept, err := traces.OldSpans(ctx, r.asks, params.TraceID, bounds)
	if err != nil {
		return nil, err
	}
	var start, end, longest uint64
	items := make([]model.SearchSpanResponseItem, len(kept))
	for i, span := range kept {
		tags := span.Texts
		for name, value := range span.Bools {
			tags[name] = strconv.FormatBool(value)
		}
		for name, value := range span.Numbers {
			tags[name] = strconv.FormatFloat(value, 'f', -1, 64)
		}
		for name, value := range span.Resource {
			tags[name] = value
		}
		item := model.SearchSpanResponseItem{
			SpanID: span.SpanID, TraceID: params.TraceID, ServiceName: span.Service, Name: span.Name, Kind: int32(span.Kind), DurationNano: span.Duration,
			HasError: span.HasError, StatusMessage: span.StatusMessage, StatusCodeString: span.StatusCodeString, SpanKind: span.KindString,
			Events: span.Events, TagMap: tags, TimeUnixNano: uint64(span.Start.UnixMilli()),
		}
		if err := json.Unmarshal([]byte(span.References), &item.References); err != nil {
			return nil, err
		}
		if start == 0 || item.TimeUnixNano < start {
			start = item.TimeUnixNano
		}
		end, longest = max(end, item.TimeUnixNano), max(longest, uint64(item.DurationNano))
		items[i] = item
	}
	if len(items) > params.SpansRenderLimit {
		if result, err = smart.SmartTraceAlgorithm(items, params.SpanID, params.LevelUp, params.LevelDown, params.SpansRenderLimit); err != nil {
			return nil, err
		}
	} else {
		for i := range items {
			result[0].Events = append(result[0].Events, items[i].GetValues())
		}
	}
	result[0].StartTimestampMillis = start - longest/1_000_000
	result[0].EndTimestampMillis = end + longest/1_000_000
	return &result, nil
}

// GetLogFieldsFromNames says what the attributes of these names are, for the filters of log pipelines.
func (r *reader) GetLogFieldsFromNames(ctx context.Context, names []string) (*model.GetFieldsResponse, *model.ApiError) {
	response := &model.GetFieldsResponse{Selected: []model.Field{}, Interesting: []model.Field{}}
	selectors := make([]*telemetrytypes.FieldKeySelector, len(names))
	for i, name := range names {
		selectors[i] = &telemetrytypes.FieldKeySelector{Name: name, Signal: telemetrytypes.SignalLogs, SelectorMatchType: telemetrytypes.FieldSelectorMatchTypeExact}
	}
	keys, _, err := r.metadata.GetKeysMulti(ctx, valuer.UUID{}, selectors)
	if err != nil {
		return nil, failed(err)
	}
	for _, each := range keys {
		for _, key := range each {
			field := model.Field{Name: key.Name, DataType: key.FieldDataType.StringValue()}
			switch key.FieldContext {
			case telemetrytypes.FieldContextResource:
				field.Type = "resources"
			case telemetrytypes.FieldContextAttribute:
				field.Type = "attributes"
			default:
				continue
			}
			response.Interesting = append(response.Interesting, field)
		}
	}
	slices.SortFunc(response.Interesting, func(a, b model.Field) int {
		return strings.Compare(a.Name+a.Type+a.DataType, b.Name+b.Type+b.DataType)
	})
	return response, nil
}

func (r *reader) CheckClickHouse(ctx context.Context) error {
	asked, err := r.asks.Ask(ctx, "select 1")
	if err != nil {
		return err
	}
	return asked.Close()
}

// GetLatestReceivedMetric is asked by the page of an integration, which shows whether its metrics come in and from where.
func (r *reader) GetLatestReceivedMetric(ctx context.Context, _ valuer.UUID, names []string, _ map[string]string) (*model.MetricStatus, *model.ApiError) {
	if len(names) == 0 {
		return nil, model.BadRequest(fmt.Errorf("atleast 1 metric name must be specified")) //nolint:forbidigo // SigNoz's words
	}
	name, labels, at, err := metrics.Newest(ctx, r.asks, names)
	if err != nil {
		return nil, failed(err)
	}
	if name == "" {
		return nil, nil
	}
	return &model.MetricStatus{MetricName: name, LastReceivedLabels: labels, LastReceivedTsMillis: at}, nil
}
