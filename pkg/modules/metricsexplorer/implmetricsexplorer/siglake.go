package implmetricsexplorer

import (
	"context"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/modules/metricsexplorer"
	"github.com/SigNoz/signoz/pkg/siglake/metrics"
	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	siglakestore "github.com/SigNoz/signoz/pkg/siglake/store"
	"github.com/SigNoz/signoz/pkg/sqlstore"
	"github.com/SigNoz/signoz/pkg/telemetryschema/metricstelemetryschema"
	"github.com/SigNoz/signoz/pkg/types/metricsexplorertypes"
	"github.com/SigNoz/signoz/pkg/types/metrictypes"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
	"github.com/SigNoz/signoz/pkg/valuer"
	"github.com/uptrace/bun"
)

// inSiglake is the module where the telemetry is in Siglake. What was said of a metric by hand is kept in SigNoz's own
// database, since the tables there take telemetry and nothing else.
type inSiglake struct {
	*module
	asks     siglakestore.Store
	sqlstore sqlstore.SQLStore
	mu       sync.Mutex
	made     bool
}

// InSiglake makes the module ask Siglake, where the telemetry is there.
func InSiglake(own metricsexplorer.Module, asks siglakestore.Store, sqlstore sqlstore.SQLStore) metricsexplorer.Module {
	return &inSiglake{module: own.(*module), asks: asks, sqlstore: sqlstore}
}

const milli = uint64(1_000_000)

// window is the time, in nanoseconds, in which SigNoz's table of series has a series for a question from start to end
// in milliseconds: a row of it stands for a whole hour or more.
func window(start, end int64) (from, to uint64) {
	first, last, _, table := metricstelemetryschema.WhichTSTableToUse(uint64(start), uint64(end), false, nil)
	span := uint64(time.Hour.Milliseconds()) * map[string]uint64{
		metricstelemetryschema.TimeseriesV46hrsLocalTableName: 6, metricstelemetryschema.TimeseriesV41dayLocalTableName: 24, metricstelemetryschema.TimeseriesV41weekLocalTableName: 7 * 24,
		metricstelemetryschema.TimeseriesV4LocalTableName: 1,
	}[table]
	return first * milli, (last - last%span + span) * milli
}

// own reports whether a metric is one of SigNoz's own, which its pages leave out.
func own(name string) bool { return strings.HasPrefix(name, "signoz") }

type metadataRow struct {
	bun.BaseModel `bun:"table:siglake_metric_metadata"`

	MetricName  string `bun:"metric_name,pk,type:text"`
	Temporality string `bun:"temporality,type:text,notnull"`
	IsMonotonic bool   `bun:"is_monotonic,notnull"`
	Type        string `bun:"type,type:text,notnull"`
	Description string `bun:"description,type:text,notnull"`
	Unit        string `bun:"unit,type:text,notnull"`
	CreatedAt   int64  `bun:"created_at,notnull"`
}

func (m *inSiglake) table(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.made {
		return nil
	}
	if _, err := m.sqlstore.BunDB().NewCreateTable().Model((*metadataRow)(nil)).IfNotExists().Exec(ctx); err != nil {
		return errors.WrapInternalf(err, errors.CodeInternal, "the table of what is said of metrics could not be made")
	}
	m.made = true
	return nil
}

func (m *inSiglake) ListMetrics(ctx context.Context, orgID valuer.UUID, params *metricsexplorertypes.ListMetricsParams) (*metricsexplorertypes.ListMetricsResponse, error) {
	if err := params.Validate(); err != nil {
		return nil, err
	}
	if params.Source == "meter" {
		return nil, sqlgen.Unsupportedf("the metrics of the cost meter")
	}
	hasRange := params.Start != nil && params.End != nil
	var from, to uint64
	if hasRange {
		from, to = window(*params.Start, *params.End)
	}
	known, err := metrics.CatalogOf(m.asks).All(ctx, siglakestore.Since(from))
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	for stored, about := range known {
		if hasRange && (uint64(about.Last) < from || uint64(about.First) >= to) {
			continue
		}
		for _, named := range stored.Names(about) {
			if strings.Contains(strings.ToLower(named.Name), strings.ToLower(params.Search)) {
				seen[named.Name] = true
			}
		}
	}
	if len(seen) == 0 && params.Search != "" {
		metrics.CatalogOf(m.asks).Sooner()
	}
	names := make([]string, 0, len(seen))
	for name := range seen {
		names = append(names, name)
	}
	sort.Strings(names)
	if len(names) > params.Limit {
		names = names[:params.Limit]
	}
	metadata, err := m.GetMetricMetadataMulti(ctx, orgID, names)
	if err != nil {
		return nil, err
	}
	list := make([]metricsexplorertypes.ListMetric, len(names))
	for i, name := range names {
		list[i].MetricName = name
		if meta := metadata[name]; meta != nil {
			list[i].Description, list[i].MetricType, list[i].MetricUnit, list[i].Temporality, list[i].IsMonotonic = meta.Description, meta.MetricType, meta.MetricUnit, meta.Temporality, meta.IsMonotonic
		}
	}
	return &metricsexplorertypes.ListMetricsResponse{Metrics: list}, nil
}

func (m *inSiglake) GetMetricMetadataMulti(ctx context.Context, _ valuer.UUID, metricNames []string) (map[string]*metricsexplorertypes.MetricMetadata, error) {
	metadata := map[string]*metricsexplorertypes.MetricMetadata{}
	if len(metricNames) == 0 {
		return metadata, nil
	}
	if err := m.table(ctx); err != nil {
		return nil, err
	}
	known, err := metrics.CatalogOf(m.asks).All(ctx, siglakestore.Lately)
	if err != nil {
		return nil, err
	}
	wanted := map[string]bool{}
	for _, name := range metricNames {
		wanted[name] = true
	}
	lately := map[string]bool{}
	for stored, about := range known {
		for _, named := range stored.Names(about) {
			lately[named.Name] = true
		}
	}
	if older := slices.DeleteFunc(slices.Clone(metricNames), func(name string) bool { return lately[name] }); len(older) > 0 {
		ever, err := metrics.Ever(ctx, m.asks, older)
		if err != nil {
			return nil, err
		}
		known = maps.Clone(known)
		maps.Copy(known, ever)
	}
	last := map[string]int64{}
	for stored, about := range known {
		for _, named := range stored.Names(about) {
			if !wanted[named.Name] || metadata[named.Name] != nil && last[named.Name] >= named.Last {
				continue
			}
			last[named.Name] = named.Last
			metadata[named.Name] = &metricsexplorertypes.MetricMetadata{Description: named.Description, MetricType: named.Type, MetricUnit: named.Unit, Temporality: named.Temporality, IsMonotonic: named.Monotonic}
		}
	}
	var said []*metadataRow
	if err := m.sqlstore.BunDBCtx(ctx).NewSelect().Model(&said).Where("metric_name IN (?)", bun.In(metricNames)).Scan(ctx); err != nil {
		return nil, errors.WrapInternalf(err, errors.CodeInternal, "what is said of the metrics could not be read")
	}
	for _, row := range said {
		meta := &metricsexplorertypes.MetricMetadata{Description: row.Description, MetricUnit: row.Unit, IsMonotonic: row.IsMonotonic, MetricType: metrictypes.Type{String: valuer.NewString(row.Type)}, Temporality: metrictypes.Temporality{String: valuer.NewString(row.Temporality)}}
		metadata[row.MetricName] = meta
	}
	return metadata, nil
}

func (m *inSiglake) UpdateMetricMetadata(ctx context.Context, _ valuer.UUID, req *metricsexplorertypes.UpdateMetricMetadataRequest) error {
	if req == nil {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "request is nil")
	}
	if req.MetricName == "" {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "metric name is required")
	}
	if err := m.validateAndNormalizeMetricType(req); err != nil {
		return err
	}
	if req.Type == metrictypes.HistogramType || req.Type == metrictypes.SummaryType {
		label, kind, why := "le", "histogram", "histogram metrics require the 'le' (less than or equal) label for bucket boundaries"
		if req.Type == metrictypes.SummaryType {
			label, kind, why = "quantile", "summary", "summary metrics require the 'quantile' label for quantile values"
		}
		values, err := metrics.Values(ctx, m.asks, req.MetricName, 0, uint64(time.Now().Add(time.Hour).UnixNano()))
		if err != nil {
			return err
		}
		if len(values[label]) == 0 {
			return errors.NewInvalidInputf(errors.CodeInvalidInput, "metric '%s' cannot be set as %s type: %s", req.MetricName, kind, why)
		}
	}
	if err := m.table(ctx); err != nil {
		return err
	}
	row := &metadataRow{MetricName: req.MetricName, Temporality: req.Temporality.StringValue(), IsMonotonic: req.IsMonotonic, Type: req.Type.StringValue(), Description: req.Description, Unit: req.Unit, CreatedAt: time.Now().UnixMilli()}
	if _, err := m.sqlstore.BunDBCtx(ctx).NewInsert().Model(row).
		On("CONFLICT (metric_name) DO UPDATE").Set("temporality = EXCLUDED.temporality, is_monotonic = EXCLUDED.is_monotonic, type = EXCLUDED.type, description = EXCLUDED.description, unit = EXCLUDED.unit, created_at = EXCLUDED.created_at").Exec(ctx); err != nil {
		return errors.WrapInternalf(err, errors.CodeInternal, "failed to insert metrics metadata")
	}
	return nil
}

func (m *inSiglake) filter(ctx context.Context, orgID valuer.UUID, filter *qbtypes.Filter, start, end int64) (string, sqlgen.FilterOptions, error) {
	expression := ""
	if filter != nil {
		expression = filter.Expression
	}
	return metrics.FilterOf(ctx, orgID, m.telemetryMetadataStore, m.fl, m.logger, expression, start, end)
}

func (m *inSiglake) summaries(ctx context.Context, orgID valuer.UUID, filter *qbtypes.Filter, start, end int64, rough bool, names ...string) ([]metrics.Summary, bool, error) {
	expression, options, err := m.filter(ctx, orgID, filter, start, end)
	if err != nil {
		return nil, false, err
	}
	from, to := window(start, end)
	found, err := metrics.Summaries(ctx, m.asks, metrics.Summarized{Start: uint64(start) * milli, End: uint64(end)*milli + milli - 1, SeriesFrom: from, SeriesTo: to, Names: names, Filter: expression, Options: options, Rough: rough})
	return found, expression != "", err
}

func (m *inSiglake) GetStats(ctx context.Context, orgID valuer.UUID, req *metricsexplorertypes.StatsRequest) (*metricsexplorertypes.StatsResponse, error) {
	if err := req.Validate(); err != nil {
		return nil, err
	}
	column, direction, err := getStatsOrderByColumn(req.OrderBy)
	if err != nil {
		return nil, err
	}
	// The page is known from the points alone where it is of the metrics of most points: only its series are counted.
	rough := column != sqlColumnTimeSeries
	found, _, err := m.summaries(ctx, orgID, req.Filter, req.Start, req.End, rough)
	if err != nil {
		return nil, err
	}
	stats := []metricsexplorertypes.Stat{}
	for _, one := range found {
		if !own(one.Name) {
			stats = append(stats, metricsexplorertypes.Stat{MetricName: one.Name, TimeSeries: one.Series, Samples: one.Samples})
		}
	}
	sort.Slice(stats, func(i, j int) bool {
		a, b := stats[i].Samples, stats[j].Samples
		if column == sqlColumnTimeSeries {
			a, b = stats[i].TimeSeries, stats[j].TimeSeries
		}
		if a != b {
			return (a > b) == (direction == qbtypes.OrderDirectionDesc.StringValue())
		}
		return stats[i].MetricName < stats[j].MetricName
	})
	total := len(stats)
	stats = stats[min(req.Offset, total):min(req.Offset+req.Limit, total)]
	if len(stats) == 0 {
		return &metricsexplorertypes.StatsResponse{Metrics: []metricsexplorertypes.Stat{}}, nil
	}
	names := make([]string, len(stats))
	for i := range stats {
		names[i] = stats[i].MetricName
	}
	if rough {
		counted, _, err := m.summaries(ctx, orgID, req.Filter, req.Start, req.End, false, names...)
		if err != nil {
			return nil, err
		}
		series := make(map[string]uint64, len(counted))
		for _, one := range counted {
			series[one.Name] = one.Series
		}
		for i := range stats {
			stats[i].TimeSeries = series[stats[i].MetricName]
		}
	}
	metadata, err := m.GetMetricMetadataMulti(ctx, orgID, names)
	if err != nil {
		return nil, err
	}
	enrichStatsWithMetadata(stats, metadata)
	return &metricsexplorertypes.StatsResponse{Metrics: stats, Total: uint64(total)}, nil
}

func (m *inSiglake) GetTreemap(ctx context.Context, orgID valuer.UUID, req *metricsexplorertypes.TreemapRequest) (*metricsexplorertypes.TreemapResponse, error) {
	if err := req.Validate(); err != nil {
		return nil, err
	}
	found, filtered, err := m.summaries(ctx, orgID, req.Filter, req.Start, req.End, false)
	if err != nil {
		return nil, err
	}
	all := found
	if filtered { // a share is of all there is
		if all, _, err = m.summaries(ctx, orgID, nil, req.Start, req.End, false); err != nil {
			return nil, err
		}
	}
	samples := req.Mode == metricsexplorertypes.TreemapModeSamples
	total := uint64(0)
	for _, one := range all {
		if samples {
			total += one.Samples
		} else {
			total += one.Series
		}
	}
	sort.Slice(found, func(i, j int) bool {
		if found[i].Series != found[j].Series {
			return found[i].Series > found[j].Series
		}
		return found[i].Name < found[j].Name
	})
	entries := []metricsexplorertypes.TreemapEntry{}
	for _, one := range found {
		// SigNoz looks for the metrics of most samples among those of most series.
		if own(one.Name) || samples && len(entries) == req.Limit+50 {
			continue
		}
		entry := metricsexplorertypes.TreemapEntry{MetricName: one.Name, TotalValue: one.Series}
		if samples {
			entry.TotalValue = one.Samples
		}
		if total > 0 {
			entry.Percentage = float64(entry.TotalValue) * 100 / float64(total)
		}
		entries = append(entries, entry)
	}
	sort.SliceStable(entries, func(i, j int) bool { return entries[i].TotalValue > entries[j].TotalValue })
	entries = entries[:min(len(entries), req.Limit)]
	if samples {
		return &metricsexplorertypes.TreemapResponse{Samples: entries}, nil
	}
	return &metricsexplorertypes.TreemapResponse{TimeSeries: entries}, nil
}

func (m *inSiglake) GetMetricHighlights(ctx context.Context, _ valuer.UUID, metricName string) (*metricsexplorertypes.MetricHighlightsResponse, error) {
	if metricName == "" {
		return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "metric name is required")
	}
	response := &metricsexplorertypes.MetricHighlightsResponse{}
	ever, err := metrics.Summaries(ctx, m.asks, metrics.Summarized{Names: []string{metricName}})
	if err != nil {
		return nil, err
	}
	for _, one := range ever {
		response.DataPoints, response.TotalTimeSeries, response.LastReceived = one.Samples, one.Series, uint64(one.Last)/milli
	}
	// The series of the last two hours are, in SigNoz's table, those of the hours that began in them.
	now := time.Now()
	since := now.Add(-2 * time.Hour).Truncate(time.Hour).Add(time.Hour)
	from, to := uint64(since.UnixNano()), uint64(now.Add(time.Hour).UnixNano())
	lately, err := metrics.Summaries(ctx, m.asks, metrics.Summarized{Names: []string{metricName}, Start: from, End: to, SeriesFrom: from, SeriesTo: to})
	if err != nil {
		return nil, err
	}
	for _, one := range lately {
		response.ActiveTimeSeries = one.Series
	}
	return response, nil
}

// mostValues is how many of a label's values SigNoz gives.
const mostValues = 1000

func (m *inSiglake) GetMetricAttributes(ctx context.Context, _ valuer.UUID, req *metricsexplorertypes.MetricAttributesRequest) (*metricsexplorertypes.MetricAttributesResponse, error) {
	if err := req.Validate(); err != nil {
		return nil, err
	}
	start, end := uint64(0), uint64(time.Now().Add(time.Hour).UnixNano())
	if req.Start != nil {
		start = uint64(*req.Start) * milli
	}
	if req.End != nil {
		end = uint64(*req.End+1) * milli
	}
	found, err := metrics.Values(ctx, m.asks, req.MetricName, start, end)
	if err != nil {
		return nil, err
	}
	attributes := []metricsexplorertypes.MetricAttribute{}
	for label, each := range found {
		values := make([]string, 0, len(each))
		for value := range each {
			values = append(values, value)
		}
		sort.Strings(values)
		attributes = append(attributes, metricsexplorertypes.MetricAttribute{Key: label, Values: values[:min(len(values), mostValues)], ValueCount: uint64(len(values))})
	}
	sort.Slice(attributes, func(i, j int) bool {
		if attributes[i].ValueCount != attributes[j].ValueCount {
			return attributes[i].ValueCount > attributes[j].ValueCount
		}
		return attributes[i].Key < attributes[j].Key
	})
	return &metricsexplorertypes.MetricAttributesResponse{Attributes: attributes, TotalKeys: int64(len(attributes))}, nil
}

func (m *inSiglake) CheckMetricExists(ctx context.Context, _ valuer.UUID, metricName string) (bool, error) {
	is := func(name string) bool { return name == metricName }
	known, err := metrics.CatalogOf(m.asks).All(ctx, siglakestore.Lately)
	if err != nil || anyOf(known, is) {
		return err == nil, err
	}
	known, err = metrics.Ever(ctx, m.asks, []string{metricName})
	return anyOf(known, is), err
}

func (m *inSiglake) HasNonSigNozMetrics(ctx context.Context) (bool, error) {
	known, err := metrics.CatalogOf(m.asks).All(ctx, siglakestore.Lately)
	if err != nil || anyOf(known, func(name string) bool { return !strings.HasPrefix(name, "signoz") || len(name) == len("signoz") }) {
		return err == nil, err
	}
	return metrics.Some(ctx, m.asks, "metric_name not like 'signoz_%'")
}

func anyOf(known map[metrics.Stored]metrics.About, is func(string) bool) bool {
	for stored, about := range known {
		for _, named := range stored.Names(about) {
			if is(named.Name) {
				return true
			}
		}
	}
	return false
}

// mostInspected is how many series the page of a metric's points shows.
const mostInspected = 50

func (m *inSiglake) InspectMetrics(ctx context.Context, orgID valuer.UUID, req *metricsexplorertypes.InspectMetricsRequest) (*metricsexplorertypes.InspectMetricsResponse, error) {
	if err := req.Validate(); err != nil {
		return nil, err
	}
	expression, options, err := m.filter(ctx, orgID, req.Filter, req.Start, req.End)
	if err != nil {
		return nil, err
	}
	start, end := uint64(req.Start)*milli, uint64(req.End+1)*milli
	from, _ := window(req.Start, req.End)
	parts, err := metrics.Parts(ctx, m.asks, []string{req.MetricName}, from, end)
	if err != nil {
		return nil, err
	}
	series := []*qbtypes.TimeSeries{}
	for _, part := range parts {
		filter, err := sqlgen.Where(ctx, metrics.Source{Part: part, Places: metrics.PlacesOf(options.Keys)}, expression, options)
		if err != nil {
			return nil, err
		}
		question := metrics.SeriesQuestion{Part: part, Start: from, End: end, Limit: mostInspected - len(series)}
		if filter.SQL != "" {
			question.Conds = []string{"(" + filter.SQL + ")"}
		}
		if err := question.Read(ctx, m.asks, func(one metrics.Series) {
			made := &qbtypes.TimeSeries{Labels: make([]*qbtypes.Label, 0, len(one.Labels)), Values: []*qbtypes.TimeSeriesValue{}}
			for name, value := range one.Labels {
				made.Labels = append(made.Labels, &qbtypes.Label{Key: telemetrytypes.TelemetryFieldKey{Name: name}, Value: value})
			}
			for i, at := range one.At {
				if uint64(at) >= start {
					made.Values = append(made.Values, &qbtypes.TimeSeriesValue{Timestamp: at / int64(milli), Value: one.Values[i]})
				}
			}
			series = append(series, made)
		}); err != nil {
			return nil, err
		}
		if len(series) >= mostInspected {
			break
		}
	}
	return &metricsexplorertypes.InspectMetricsResponse{Series: series}, nil
}
