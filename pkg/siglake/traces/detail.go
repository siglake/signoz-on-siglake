package traces

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/factory"
	"github.com/SigNoz/signoz/pkg/flagger"
	"github.com/SigNoz/signoz/pkg/querybuilder"
	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	"github.com/SigNoz/signoz/pkg/siglake/store"
	"github.com/SigNoz/signoz/pkg/types/aiobservabilitytypes"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
	"github.com/SigNoz/signoz/pkg/types/spantypes"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
	"github.com/SigNoz/signoz/pkg/valuer"
)

// detail reads one trace: its waterfall, its flame graph, its figures and its thread of messages.
type detail struct{ *Builder }

var _ spantypes.TraceStore = detail{}

func NewTraceStore(settings factory.ProviderSettings, asks store.Store, metadata telemetrytypes.MetadataStore, fl flagger.Flagger) spantypes.TraceStore {
	return detail{newBuilder(settings, asks, metadata, fl)}
}

// at is the condition that a span is of the trace, whose spans start in the bounds.
func at(traceID string, start, end time.Time) string {
	is, _ := Columns["trace_id"].Equals(traceID)
	if start.IsZero() && end.IsZero() {
		return is
	}
	return is + " and " + strings.Join(sqlgen.Between(uint64(start.UnixNano()), uint64(end.UnixNano())+1), " and ")
}

// answer is a question of columns under the names that a struct's tags have.
type answer struct {
	selects []string
	shape   []sqlgen.Out
}

func (a *answer) add(name, sql string) { a.as(name, "", sql) }

func (a *answer) as(name, as string, sqls ...string) {
	a.selects = append(a.selects, sqls...)
	a.shape = append(a.shape, sqlgen.Out{Name: name, As: as, From: len(sqls)})
}

func (a *answer) columns(names ...string) {
	for _, name := range names {
		a.add(name, Columns[name].SQL)
	}
}

func (a *answer) sql(from string, conds []string, rest string) string {
	selects := make([]string, len(a.selects))
	for i, one := range a.selects {
		selects[i] = fmt.Sprintf("%s as c%d", one, i)
	}
	return sqlgen.Seal(fmt.Sprintf("select %s from %s where %s %s", strings.Join(selects, ", "), from, strings.Join(conds, " and "), rest), a.shape)
}

const serviceTag = "resource_string_service$$name"

// documents are the attributes, the resource and the scope as SigNoz's JSON columns give them.
func (a *answer) documents() {
	a.as("attributes", sqlgen.AsDocument, own.Maps()...)
	a.as("resource", sqlgen.AsDocument, resource.Maps()...)
	a.as("scope", sqlgen.AsScopeDocument, append([]string{"scope_name", "scope_version"}, scope.Maps()...)...)
}

func (a *answer) events() { a.as("events", sqlgen.AsEvents, "events") }
func (a *answer) links()  { a.as("references", sqlgen.AsLinks, "trace_id", "parent_span_id", "links") }

const inOrder = "order by timestamp_ns, span_name, span_id"

// firsts keeps the first row of each span: one can have been sent more than once.
func firsts[T any](spans []T, id func(*T) string) []T {
	seen := make(map[string]struct{}, len(spans))
	return slices.DeleteFunc(spans, func(span T) bool {
		if _, ok := seen[id(&span)]; ok {
			return true
		}
		seen[id(&span)] = struct{}{}
		return false
	})
}

func failed(err error, what string) error {
	return errors.WrapInternalf(err, errors.CodeInternal, "error querying %s", what)
}

func (d detail) table() string { return d.asks.Table("traces") }

func (d detail) GetTraceBounds(ctx context.Context, traceID string) (*spantypes.TraceBounds, error) {
	asked, err := d.asks.Ask(ctx, fmt.Sprintf("select min(timestamp_ns), max(timestamp_ns), count(*) from %s where %s having count(*) > 0", d.table(), at(traceID, time.Time{}, time.Time{})))
	if err != nil {
		return nil, failed(err, "trace bounds")
	}
	defer asked.Close()
	if !asked.Next() {
		if err := asked.Err(); err != nil {
			return nil, failed(err, "trace bounds")
		}
		return nil, spantypes.ErrTraceNotFound
	}
	var first, last int64
	bounds := &spantypes.TraceBounds{TraceID: traceID}
	if err := asked.Scan(&first, &last, &bounds.NumSpans); err != nil {
		return nil, failed(err, "trace bounds")
	}
	bounds.Start, bounds.End = time.Unix(0, first).UTC(), time.Unix(0, last).UTC()
	return bounds, nil
}

var storable = func() answer {
	var a answer
	a.as("timestamp", sqlgen.AsTime, "timestamp_ns")
	a.columns("duration_nano", "span_id", "has_error", "name", "status_message", "status_code_string", "kind_string", "parent_span_id", "flags", "is_remote", "trace_state", "status_code",
		"db_name", "db_operation", "http_method", "http_url", "http_host", "external_http_method", "external_http_url", "response_status_code")
	a.add(serviceTag, "service_name")
	a.documents()
	a.events()
	a.links()
	return a
}()

func (d detail) storable(ctx context.Context, what string, conds []string, rest string) ([]spantypes.StorableSpan, error) {
	spans := []spantypes.StorableSpan{}
	if err := d.asks.ClickhouseDB().Select(ctx, &spans, storable.sql(d.table(), conds, rest)); err != nil {
		return nil, failed(err, what)
	}
	return firsts(spans, func(span *spantypes.StorableSpan) string { return span.SpanID }), nil
}

func (d detail) GetTraceSpans(ctx context.Context, traceID string, bounds *spantypes.TraceBounds) ([]spantypes.StorableSpan, error) {
	return d.storable(ctx, "trace spans", []string{at(traceID, bounds.Start, bounds.End)}, inOrder)
}

// these is the condition that a span is one of those named.
func these(spanIDs []string) string {
	ids := make([]any, len(spanIDs))
	for i, id := range spanIDs {
		ids[i] = id
	}
	cond, _ := Columns["span_id"].Among(ids)
	return cond
}

func (d detail) GetTraceSpansByIDs(ctx context.Context, traceID string, start, end time.Time, spanIDs []string) ([]spantypes.StorableSpan, error) {
	if len(spanIDs) == 0 {
		return []spantypes.StorableSpan{}, nil
	}
	return d.storable(ctx, "trace spans by IDs", []string{at(traceID, start, end), these(spanIDs)}, inOrder)
}

func (d detail) GetFlamegraphSpans(ctx context.Context, traceID string, start, end time.Time, spanIDs []string) ([]spantypes.StorableSpan, error) {
	conds := []string{at(traceID, start, end)}
	if len(spanIDs) > 0 {
		conds = append(conds, these(spanIDs))
	}
	var a answer
	a.as("timestamp", sqlgen.AsTime, "timestamp_ns")
	a.columns("span_id", "parent_span_id", "duration_nano", "has_error", "name")
	a.events()
	a.documents()
	spans := []spantypes.StorableSpan{}
	if err := d.asks.ClickhouseDB().Select(ctx, &spans, a.sql(d.table(), conds, inOrder)); err != nil {
		return nil, failed(err, "flamegraph spans")
	}
	return firsts(spans, func(span *spantypes.StorableSpan) string { return span.SpanID }), nil
}

func (d detail) GetMinimalSpans(ctx context.Context, traceID string, start, end time.Time) ([]spantypes.MinimalSpan, error) {
	var a answer
	a.as("timestamp", sqlgen.AsTime, "timestamp_ns")
	a.columns("span_id", "parent_span_id", "duration_nano", "has_error")
	a.add(serviceTag, "service_name")
	spans := []spantypes.MinimalSpan{}
	if err := d.asks.ClickhouseDB().Select(ctx, &spans, a.sql(d.table(), []string{at(traceID, start, end)}, inOrder)); err != nil {
		return nil, failed(err, "minimal spans")
	}
	return firsts(spans, func(span *spantypes.MinimalSpan) string { return span.SpanID }), nil
}

// usage are the attributes that say what a call of a model used, in the order in which they are read.
var usage = []string{
	aiobservabilitytypes.GenAIUsageInputTokens, aiobservabilitytypes.GenAIUsageOutputTokens, aiobservabilitytypes.GenAIUsageCacheReadInputTokens,
	aiobservabilitytypes.GenAIUsageCacheCreationInputTokens, aiobservabilitytypes.GenAIUsageReasoningOutputTokens, aiobservabilitytypes.SignozGenAITotalCost,
}

func attribute(name string, dataType telemetrytypes.FieldDataType) *telemetrytypes.TelemetryFieldKey {
	return &telemetrytypes.TelemetryFieldKey{Name: name, Signal: telemetrytypes.SignalTraces, FieldContext: telemetrytypes.FieldContextAttribute, FieldDataType: dataType}
}

// attributes reads what the attributes of these names are known as.
func (b *Builder) attributes(ctx context.Context, orgID valuer.UUID, bounds *spantypes.TraceBounds, names []string) (map[string][]*telemetrytypes.TelemetryFieldKey, error) {
	selectors := make([]*telemetrytypes.FieldKeySelector, len(names))
	for i, name := range names {
		selectors[i] = &telemetrytypes.FieldKeySelector{Name: name, Signal: telemetrytypes.SignalTraces, FieldContext: telemetrytypes.FieldContextAttribute, SelectorMatchType: telemetrytypes.FieldSelectorMatchTypeExact}
	}
	keys, _, err := b.keys(ctx, orgID, uint64(bounds.Start.UnixNano()), uint64(bounds.End.UnixNano())+1, selectors)
	return keys, err
}

// used are the columns of usage.
func (b *Builder) used(ctx context.Context, info qbtypes.QueryInfo, keys map[string][]*telemetrytypes.TelemetryFieldKey) ([]string, error) {
	columns := make([]string, len(usage))
	for i, name := range usage {
		made, err := sqlgen.Select(ctx, Source{}, info, attribute(name, telemetrytypes.FieldDataTypeNumber), telemetrytypes.FieldDataTypeFloat64, keys)
		if err != nil {
			return nil, err
		}
		columns[i] = made.SQL
	}
	return columns, nil
}

// has is the condition that a span has one of the attributes.
func (b *Builder) has(ctx context.Context, info qbtypes.QueryInfo, keys map[string][]*telemetrytypes.TelemetryFieldKey, names ...string) (string, error) {
	conds := make([]string, len(names))
	for i, name := range names {
		filter, err := sqlgen.Exists(ctx, Source{}, info, attribute(name, telemetrytypes.FieldDataTypeString), keys)
		if err != nil {
			return "", err
		}
		conds[i] = filter
	}
	return "(" + strings.Join(conds, " or ") + ")", nil
}

func (d detail) over(ctx context.Context, orgID valuer.UUID, bounds *spantypes.TraceBounds) qbtypes.QueryInfo {
	return d.info(ctx, orgID, uint64(bounds.Start.UnixNano()), uint64(bounds.End.UnixNano()))
}

func (d detail) GetTraceStats(ctx context.Context, orgID valuer.UUID, traceID string, bounds *spantypes.TraceBounds) (*spantypes.TraceStats, error) {
	keys, err := d.attributes(ctx, orgID, bounds, append(slices.Clone(aiobservabilitytypes.GenAISpanGateKeys), usage...))
	if err != nil {
		return nil, failed(err, "trace stats")
	}
	info := d.over(ctx, orgID, bounds)
	ofAI, err := d.has(ctx, info, keys, aiobservabilitytypes.GenAISpanGateKeys...)
	if err != nil {
		return nil, err
	}
	call, err := d.has(ctx, info, keys, aiobservabilitytypes.GenAIRequestModel)
	if err != nil {
		return nil, err
	}
	tool, err := d.has(ctx, info, keys, aiobservabilitytypes.GenAIToolName)
	if err != nil {
		return nil, err
	}
	used, err := d.used(ctx, info, keys)
	if err != nil {
		return nil, err
	}

	var a answer
	a.columns("timestamp", "duration_nano", "span_id", "parent_span_id", "has_error", "name")
	a.add("service", "service_name")
	a.columns("response_status_code")
	a.add("of_ai", ofAI)
	a.add("call", call)
	a.add("tool", tool)
	for _, column := range used {
		a.selects = append(a.selects, column)
		a.shape = append(a.shape, sqlgen.Out{Name: "used", Nullable: true})
	}
	asked, err := d.asks.ClickhouseDB().Query(ctx, a.sql(d.table(), []string{at(traceID, bounds.Start, bounds.End)}, inOrder))
	if err != nil {
		return nil, failed(err, "trace stats")
	}
	stats, err := counted(asked)
	if err != nil {
		return nil, failed(err, "trace stats")
	}
	return stats, nil
}

// counted reads the spans of a trace in their order and counts them.
func counted(asked driver.Rows) (*spantypes.TraceStats, error) {
	defer asked.Close()
	type root struct {
		parent, name, service, status string
		start                         int64
	}
	stats := &spantypes.TraceStats{}
	spans := map[string]struct{}{}
	var roots []root
	var first, last int64
	tokens := make([]float64, len(usage)-1)
	for asked.Next() {
		var start, duration int64
		var id string
		var one root
		var wrong, ofAI, call, tool bool
		used := make([]*float64, len(usage))
		places := []any{&start, &duration, &id, &one.parent, &wrong, &one.name, &one.service, &one.status, &ofAI, &call, &tool}
		for i := range used {
			places = append(places, &used[i])
		}
		if err := asked.Scan(places...); err != nil {
			return nil, err
		}
		if _, ok := spans[id]; ok {
			continue
		}
		spans[id] = struct{}{}
		if stats.TotalSpans == 0 {
			first = start
		}
		first, last = min(first, start), max(last, start+duration)
		stats.TotalSpans++
		for _, count := range []struct {
			is bool
			of *uint64
		}{{wrong, &stats.TotalErrorSpans}, {ofAI, &stats.GenAISpanCount}, {call, &stats.LLMCallCount}, {tool, &stats.ToolCallCount}} {
			if count.is {
				*count.of++
			}
		}
		for i, value := range used {
			if value == nil {
				continue
			}
			if i < len(tokens) {
				tokens[i] += *value
				continue
			}
			if stats.TotalCost == nil {
				stats.TotalCost = new(float64)
			}
			*stats.TotalCost += *value
		}
		one.start = start
		roots = append(roots, one)
	}
	if err := asked.Err(); err != nil {
		return nil, err
	}
	stats.StartNs, stats.EndNs = uint64(first), uint64(last)
	stats.Tokens = spantypes.TraceAITokens{Input: uint64(tokens[0]), Output: uint64(tokens[1]), CacheRead: uint64(tokens[2]), CacheWrite: uint64(tokens[3]), Reasoning: uint64(tokens[4])}

	// The root is the first of the spans without a parent in the trace. One whose parent was never sent stands for
	// that parent.
	var lead *root
	for i := range roots {
		one := &roots[i]
		if one.parent != "" {
			if _, ok := spans[one.parent]; ok {
				continue
			}
			stats.HasMissingSpans = true
			one.name, one.service, one.status = "Missing Span", "", ""
		}
		if lead == nil || one.start < lead.start || (one.start == lead.start && one.name < lead.name) {
			lead = one
		}
	}
	if lead != nil {
		stats.RootServiceName, stats.RootEntryPoint, stats.RootSpanStatusCode = lead.service, lead.name, lead.status
	}
	return stats, nil
}

func (d detail) GetThreadSpans(ctx context.Context, orgID valuer.UUID, traceID string, bounds *spantypes.TraceBounds, page spantypes.ThreadPage) ([]spantypes.StorableSpan, error) {
	keys, err := d.attributes(ctx, orgID, bounds, aiobservabilitytypes.GenAISpanGateKeys)
	if err != nil {
		return nil, failed(err, "thread spans")
	}
	ofAI, err := d.has(ctx, d.over(ctx, orgID, bounds), keys, aiobservabilitytypes.GenAISpanGateKeys...)
	if err != nil {
		return nil, err
	}
	conds := []string{at(traceID, bounds.Start, bounds.End), ofAI}
	order := "asc"
	if page.From == spantypes.ThreadBefore {
		order = "desc"
	}
	if cursor := page.Cursor; cursor != nil {
		sign, strict := ">=", ">"
		switch page.From {
		case spantypes.ThreadBefore:
			sign, strict = "<=", "<"
		case spantypes.ThreadAt:
			strict = ">="
		}
		conds = append(conds, fmt.Sprintf("timestamp_ns %[1]s %[2]d and (timestamp_ns <> %[2]d or %[3]s %[4]s %[5]s)", sign, cursor.TimeUnixNano, Columns["span_id"].SQL, strict, sqlgen.Str(cursor.SpanID)))
	}
	return d.storable(ctx, "thread spans", conds, fmt.Sprintf("order by timestamp_ns %[1]s, span_id %[1]s limit %[2]d", order, page.Limit))
}

func (d detail) GetThreadCursor(ctx context.Context, traceID string, bounds *spantypes.TraceBounds, spanID string) (*spantypes.ThreadCursor, error) {
	asked, err := d.asks.Ask(ctx, fmt.Sprintf("select timestamp_ns from %s where %s and %s limit 1", d.table(), at(traceID, bounds.Start, bounds.End), these([]string{spanID})))
	if err != nil {
		return nil, failed(err, "thread span")
	}
	defer asked.Close()
	if !asked.Next() {
		if err := asked.Err(); err != nil {
			return nil, failed(err, "thread span")
		}
		return nil, errors.NewNotFoundf(spantypes.ErrCodeThreadSpanNotFound, "span %s not found in trace %s", spanID, traceID)
	}
	var ns int64
	if err := asked.Scan(&ns); err != nil {
		return nil, failed(err, "thread span")
	}
	return &spantypes.ThreadCursor{TimeUnixNano: uint64(ns), SpanID: spanID}, nil
}

func (d detail) GetTraceSkeleton(ctx context.Context, orgID valuer.UUID, traceID string, bounds *spantypes.TraceBounds) (*spantypes.TraceSkeleton, error) {
	keys, err := d.attributes(ctx, orgID, bounds, usage)
	if err != nil {
		return nil, failed(err, "trace skeleton")
	}
	used, err := d.used(ctx, d.over(ctx, orgID, bounds), keys)
	if err != nil {
		return nil, err
	}
	var a answer
	a.columns("span_id", "parent_span_id")
	a.as("timestamp", sqlgen.AsTime, "timestamp_ns")
	a.columns("duration_nano", "has_error", "name")
	a.add("service", "service_name")
	a.columns("kind_string", "response_status_code", "status_code_string", "status_message")
	a.events()
	a.links()
	for _, column := range used {
		a.selects = append(a.selects, column)
		a.shape = append(a.shape, sqlgen.Out{Name: "used", Nullable: true})
	}
	asked, err := d.asks.ClickhouseDB().Query(ctx, a.sql(d.table(), []string{at(traceID, bounds.Start, bounds.End)}, inOrder))
	if err != nil {
		return nil, failed(err, "trace skeleton")
	}
	defer asked.Close()
	built := spantypes.NewTraceSkeletonBuilder(traceID, int(bounds.NumSpans))
	seen := make(map[string]struct{}, bounds.NumSpans)
	for asked.Next() {
		var span spantypes.SkeletonSpan
		var events []string
		if err := asked.Scan(&span.SpanID, &span.ParentSpanID, &span.StartTime, &span.DurationNano, &span.HasError, &span.Name, &span.ServiceName,
			&span.KindString, &span.ResponseStatusCode, &span.StatusCodeString, &span.StatusMessage, &events, &span.OtherReferences,
			&span.AIUsage.InputTokens, &span.AIUsage.OutputTokens, &span.AIUsage.CacheReadTokens, &span.AIUsage.CacheWriteTokens, &span.AIUsage.ReasoningTokens, &span.AIUsage.Cost); err != nil {
			return nil, failed(err, "trace skeleton")
		}
		if _, ok := seen[span.SpanID]; ok {
			continue
		}
		seen[span.SpanID] = struct{}{}
		span.HasExceptionEvent = !span.HasError && slices.ContainsFunc(events, func(event string) bool { return strings.Contains(event, `"isError":true`) })
		span.HasLink = strings.Contains(span.OtherReferences, `"refType":"FOLLOWS_FROM"`)
		if !span.HasLink {
			// What is left is the parent alone, which the tree says already.
			span.OtherReferences = ""
		}
		built.Add(&span)
	}
	if err := asked.Err(); err != nil {
		return nil, failed(err, "trace skeleton")
	}
	if len(seen) == 0 {
		return nil, spantypes.ErrTraceNotFound
	}
	return built.Build(), nil
}

func (d detail) SearchTraceSpans(ctx context.Context, orgID valuer.UUID, traceID string, bounds *spantypes.TraceBounds, query string) (*spantypes.SpanSearch, error) {
	selectors := querybuilder.QueryStringToKeysSelectors(query)
	for _, selector := range selectors {
		selector.Signal = telemetrytypes.SignalTraces
		selector.SelectorMatchType = telemetrytypes.FieldSelectorMatchTypeExact
	}
	keys, warnings, err := d.keys(ctx, orgID, uint64(bounds.Start.UnixNano()), uint64(bounds.End.UnixNano())+1, selectors, query)
	if err != nil {
		return nil, failed(err, "field keys")
	}
	source, err := d.SourceFor(ctx, &qbtypes.Filter{Expression: query}, uint64(bounds.Start.UnixNano()))
	if err != nil {
		return nil, failed(err, "entry points")
	}
	filter, err := sqlgen.Where(ctx, source, query, sqlgen.FilterOptions{Query: d.over(ctx, orgID, bounds), Keys: keys, Logger: d.logger})
	if err != nil {
		return nil, err
	}
	conds := []string{at(traceID, bounds.Start, bounds.End)}
	if filter.SQL != "" {
		conds = append(conds, filter.SQL)
	}
	search := &spantypes.SpanSearch{Warnings: append(filter.Warnings, warnings...), SpanIDs: []string{}}
	for _, term := range filter.SearchTerms {
		search.Words = append(search.Words, spantypes.SearchWord{Text: term.Text, Contexts: term.Contexts})
	}
	asked, err := d.asks.Ask(ctx, fmt.Sprintf("select distinct span_id from %s where %s", d.table(), strings.Join(conds, " and ")))
	if err != nil {
		return nil, failed(err, "trace spans of a search")
	}
	defer asked.Close()
	for asked.Next() {
		var id string
		if err := asked.Scan(&id); err != nil {
			return nil, failed(err, "trace spans of a search")
		}
		search.SpanIDs = append(search.SpanIDs, id)
	}
	if err := asked.Err(); err != nil {
		return nil, failed(err, "trace spans of a search")
	}
	return search, nil
}

// byField reads a resource attribute, the times and the id of each span that has it, in their order.
func (d detail) byField(ctx context.Context, traceID string, bounds *spantypes.TraceBounds, key telemetrytypes.TelemetryFieldKey, each func(value string, start, end int64)) error {
	if key.FieldContext != telemetrytypes.FieldContextResource {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "unsupported field context: %v", key.FieldContext)
	}
	column, err := Source{}.Column(qbtypes.QueryInfo{}, &key)
	if err != nil {
		return err
	}
	asked, err := d.asks.Ask(ctx, fmt.Sprintf("select span_id, %[1]s, timestamp_ns, duration_ns from %[2]s where %[3]s and %[1]s <> '' %[4]s", column.SQL, d.table(), at(traceID, bounds.Start, bounds.End), inOrder))
	if err != nil {
		return failed(err, "spans by field")
	}
	defer asked.Close()
	seen := map[string]struct{}{}
	for asked.Next() {
		var id, value string
		var start, duration int64
		if err := asked.Scan(&id, &value, &start, &duration); err != nil {
			return failed(err, "spans by field")
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		each(value, start, start+duration)
	}
	if err := asked.Err(); err != nil {
		return failed(err, "spans by field")
	}
	return nil
}

func (d detail) GetSpanCountByField(ctx context.Context, traceID string, bounds *spantypes.TraceBounds, key telemetrytypes.TelemetryFieldKey) (map[string]uint64, error) {
	counts := map[string]uint64{}
	return counts, d.byField(ctx, traceID, bounds, key, func(value string, _, _ int64) { counts[value]++ })
}

// GetSpanDurationByField counts time that several spans of one value cover together once.
func (d detail) GetSpanDurationByField(ctx context.Context, traceID string, bounds *spantypes.TraceBounds, key telemetrytypes.TelemetryFieldKey) (map[string]uint64, error) {
	durations, reached := map[string]uint64{}, map[string]int64{}
	return durations, d.byField(ctx, traceID, bounds, key, func(value string, start, end int64) {
		durations[value] += uint64(max(end-max(start, reached[value]), 0))
		reached[value] = max(reached[value], end)
	})
}

// OldSpan is a span of a trace as SigNoz's first page of one has it.
type OldSpan struct {
	Start                                                              time.Time
	Duration                                                           int64
	SpanID, Service, Name, StatusMessage, StatusCodeString, KindString string
	Kind                                                               int64
	HasError                                                           bool
	References                                                         string
	Events                                                             []string
	Texts, Resource                                                    map[string]string
	Numbers                                                            map[string]float64
	Bools                                                              map[string]bool
}

// OldSpans reads the spans of a trace in their order.
func OldSpans(ctx context.Context, asks store.Store, traceID string, bounds *spantypes.TraceBounds) ([]OldSpan, error) {
	var a answer
	a.as("timestamp", sqlgen.AsTime, "timestamp_ns")
	a.columns("duration_nano", "span_id", "has_error", "kind")
	a.add("service", "service_name")
	a.columns("name")
	a.links()
	a.add("texts", own.Maps()[0])
	a.as("numbers", sqlgen.AsNumbers, own.Maps()[1:3]...)
	a.add("bools", own.Maps()[3])
	a.as("resource", sqlgen.AsTexts, resource.Maps()...)
	a.events()
	a.columns("status_message", "status_code_string", "kind_string")
	asked, err := asks.ClickhouseDB().Query(ctx, a.sql(asks.Table("traces"), []string{at(traceID, bounds.Start, bounds.End)}, inOrder))
	if err != nil {
		return nil, failed(err, "trace spans")
	}
	defer asked.Close()
	spans := []OldSpan{}
	for asked.Next() {
		span := OldSpan{}
		if err := asked.Scan(&span.Start, &span.Duration, &span.SpanID, &span.HasError, &span.Kind, &span.Service, &span.Name, &span.References,
			&span.Texts, &span.Numbers, &span.Bools, &span.Resource, &span.Events, &span.StatusMessage, &span.StatusCodeString, &span.KindString); err != nil {
			return nil, failed(err, "trace spans")
		}
		if span.Texts == nil {
			span.Texts = map[string]string{}
		}
		spans = append(spans, span)
	}
	if err := asked.Err(); err != nil {
		return nil, failed(err, "trace spans")
	}
	return firsts(spans, func(span *OldSpan) string { return span.SpanID }), nil
}
