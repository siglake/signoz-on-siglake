package metadata

import (
	"context"
	"log/slog"
	"math"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/SigNoz/signoz/pkg/factory"
	"github.com/SigNoz/signoz/pkg/flagger"
	"github.com/SigNoz/signoz/pkg/siglake/logs"
	"github.com/SigNoz/signoz/pkg/siglake/metrics"
	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	"github.com/SigNoz/signoz/pkg/siglake/store"
	"github.com/SigNoz/signoz/pkg/siglake/traces"
	"github.com/SigNoz/signoz/pkg/telemetrymetadata"
	"github.com/SigNoz/signoz/pkg/telemetryschema/logstelemetryschema"
	"github.com/SigNoz/signoz/pkg/telemetryschema/tracestelemetryschema"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
	"github.com/SigNoz/signoz/pkg/valuer"
)

type metadata struct {
	logger  *slog.Logger
	asks    store.Store
	flagger flagger.Flagger
	logs    *records
	traces  *records
	// metrics is what the related values of metrics' labels are read with, and no more.
	metrics *records
	told    *store.Told[map[string][]metrics.Named]
}

// records are what the fields of one signal are and where the table has them.
type records struct {
	*catalog
	signal telemetrytypes.Signal
	own    sqlgen.Attributes
	// fields are the columns whose values are suggested, by the name and under the context that they have in SigNoz.
	fields  map[string]sqlgen.Column
	context telemetrytypes.FieldContext
	static  []map[string]telemetrytypes.TelemetryFieldKey
	// unlisted are columns that are in none of SigNoz's lists of fields.
	unlisted []string
	source   sqlgen.Source
	// told are the values of a field, for as long as the names of fields are kept: a menu asks for them again at every
	// letter that is typed into it.
	told *store.Told[listed]
}

var _ telemetrytypes.MetadataStore = (*metadata)(nil)

func New(settings factory.ProviderSettings, asks store.Store, fl flagger.Flagger) telemetrytypes.MetadataStore {
	of := func(table string, own sqlgen.Attributes, scopes bool) *catalog {
		sets := []set{{own, telemetrytypes.FieldContextAttribute, false}, {resource, telemetrytypes.FieldContextResource, true}}
		if scopes {
			sets = append(sets, set{scope, telemetrytypes.FieldContextScope, true})
		}
		return newCatalog(asks, table, sets...)
	}
	m := &metadata{
		told:    &store.Told[map[string][]metrics.Named]{Keeping: asks.Keeping(), Size: sizeOf},
		metrics: &records{catalog: of("metrics", "point_attributes", false), signal: telemetrytypes.SignalMetrics, own: "point_attributes"},
		logger:  factory.NewScopedProviderSettings(settings, "github.com/SigNoz/signoz/pkg/siglake/metadata").Logger(),
		asks:    asks,
		flagger: fl,
		logs: &records{
			catalog: of("logs", "log_attributes", true),
			signal:  telemetrytypes.SignalLogs,
			own:     "log_attributes",
			source:  logs.Source{},
			context: telemetrytypes.FieldContextLog,
			fields: map[string]sqlgen.Column{
				"severity_text":   {Kind: sqlgen.Text, SQL: "severity_text"},
				"severity_number": {Kind: sqlgen.Whole, SQL: "severity_number"},
			},
			static:   []map[string]telemetrytypes.TelemetryFieldKey{logstelemetryschema.IntrinsicFields},
			unlisted: []string{"timestamp", "id"}, // which the explorer orders its lists by
		},
		traces: &records{
			catalog: of("traces", "span_attributes", true),
			signal:  telemetrytypes.SignalTraces,
			own:     "span_attributes",
			source:  traces.Source{},
			context: telemetrytypes.FieldContextSpan,
			fields:  traces.Suggested,
			static:  []map[string]telemetrytypes.TelemetryFieldKey{tracestelemetryschema.SpanSearchScopeFields, tracestelemetryschema.IntrinsicFields, tracestelemetryschema.CalculatedFields},
		},
	}
	m.logs.told, m.traces.told = &store.Told[listed]{Keeping: asks.Keeping(), Size: listed.size}, &store.Told[listed]{Keeping: asks.Keeping(), Size: listed.size}
	// Each reads a day of a table the first time, which nobody need wait for.
	m.logs.Begin()
	m.traces.Begin()
	traces.OperationsOf(asks).Begin()
	metrics.CatalogOf(asks).Begin()
	return m
}

func (m *metadata) GetKeys(ctx context.Context, orgID valuer.UUID, selector *telemetrytypes.FieldKeySelector) (map[string][]*telemetrytypes.TelemetryFieldKey, bool, error) {
	return m.GetKeysMulti(ctx, orgID, []*telemetrytypes.FieldKeySelector{selector})
}

func (m *metadata) GetKey(ctx context.Context, orgID valuer.UUID, selector *telemetrytypes.FieldKeySelector) ([]*telemetrytypes.TelemetryFieldKey, error) {
	keys, _, err := m.GetKeys(ctx, orgID, selector)
	if err != nil {
		return nil, err
	}
	return keys[selector.Name], nil
}

// here refuses the names and values of audit logs and of the cost meter, stores of SigNoz's paid edition and of its cloud
// which nothing fills here.
func here(source telemetrytypes.Source) error {
	switch source {
	case telemetrytypes.SourceAudit:
		return sqlgen.Unsupportedf("audit logs")
	case telemetrytypes.SourceMeter:
		return sqlgen.Unsupportedf("the metrics of the cost meter")
	}
	return nil
}

func (m *metadata) GetKeysMulti(ctx context.Context, _ valuer.UUID, selectors []*telemetrytypes.FieldKeySelector) (map[string][]*telemetrytypes.TelemetryFieldKey, bool, error) {
	keys, complete, whole, err := m.keysOf(ctx, selectors, nil)
	return keys, complete && whole, err
}

var _ sqlgen.Names = (*metadata)(nil)

func (m *metadata) KeysOf(ctx context.Context, selectors []*telemetrytypes.FieldKeySelector, filtered []string) (map[string][]*telemetrytypes.TelemetryFieldKey, bool, error) {
	keys, _, whole, err := m.keysOf(ctx, selectors, filtered)
	return keys, whole, err
}

// keysOf gives the keys that are selected, and tells whether there are no more than those, and whether all records of the time
// that is asked about were read for names, as KeysOf does.
func (m *metadata) keysOf(ctx context.Context, selectors []*telemetrytypes.FieldKeySelector, filtered []string) (found map[string][]*telemetrytypes.TelemetryFieldKey, complete, whole bool, err error) {
	bySignal := map[telemetrytypes.Signal][]*telemetrytypes.FieldKeySelector{}
	for _, selector := range selectors {
		if err := here(selector.Source); err != nil {
			return nil, false, false, err
		}
		switch selector.Signal {
		case telemetrytypes.SignalLogs, telemetrytypes.SignalTraces, telemetrytypes.SignalMetrics:
			bySignal[selector.Signal] = append(bySignal[selector.Signal], selector)
		case telemetrytypes.SignalUnspecified:
			for _, signal := range []telemetrytypes.Signal{telemetrytypes.SignalLogs, telemetrytypes.SignalTraces, telemetrytypes.SignalMetrics} {
				bySignal[signal] = append(bySignal[signal], selector)
			}
		}
	}
	found, complete, whole = map[string][]*telemetrytypes.TelemetryFieldKey{}, true, true
	take := func(keys []*telemetrytypes.TelemetryFieldKey, allGiven, allRead bool) {
		for _, key := range keys {
			found[key.Name] = append(found[key.Name], key)
		}
		complete, whole = complete && allGiven, whole && allRead
	}
	if wanted := bySignal[telemetrytypes.SignalLogs]; len(wanted) > 0 {
		keys, allGiven, allRead, err := m.logs.keys(ctx, wanted, filtered)
		if err != nil {
			return nil, false, false, err
		}
		take(keys, allGiven, allRead)
	}
	if wanted := bySignal[telemetrytypes.SignalTraces]; len(wanted) > 0 {
		keys, allGiven, allRead, err := m.traces.keys(ctx, wanted, filtered)
		if err != nil {
			return nil, false, false, err
		}
		take(keys, allGiven, allRead)
	}
	if wanted := bySignal[telemetrytypes.SignalMetrics]; len(wanted) > 0 {
		keys, allGiven, allRead, err := m.metricKeys(ctx, wanted)
		if err != nil {
			return nil, false, false, err
		}
		take(keys, allGiven, allRead)
	}
	return telemetrymetadata.WithAliases(found, selectors), complete, whole, nil
}

const (
	resource sqlgen.Attributes = "resource_attributes"
	scope    sqlgen.Attributes = "scope_attributes"
)

func (r *records) keys(ctx context.Context, selectors []*telemetrytypes.FieldKeySelector, filtered []string) (keys []*telemetrytypes.TelemetryFieldKey, complete, whole bool, err error) {
	var names []string
	for _, selector := range selectors {
		if selector.SelectorMatchType == telemetrytypes.FieldSelectorMatchTypeExact && selector.Name != "" {
			names = append(names, selector.Name)
		}
	}
	known, whole, err := r.named(ctx, names, r.isStatic, startOf(selectors))
	if err != nil {
		return nil, false, false, err
	}
	// Who glances is told all the same: more of the names may be known soon.
	if len(names) > 0 && !store.Glances(ctx) && !slices.ContainsFunc(names, func(name string) bool { return !r.isStatic(name) || slices.Contains(filtered, name) }) {
		whole = true
	}
	limit := 0
	for _, selector := range selectors {
		limit += selector.Limit
	}
	if limit == 0 {
		limit = 1000
	}
	var matching []attribute
	for a := range known {
		if a.context == telemetrytypes.FieldContextScope && r.signal == telemetrytypes.SignalLogs {
			continue // SigNoz keeps no list of the attributes that the scopes of logs have
		}
		for _, selector := range selectors {
			if selects(selector, a, r.signal) {
				matching = append(matching, a)
				break
			}
		}
	}
	sort.Slice(matching, func(i, j int) bool {
		a, b := matching[i], matching[j]
		if p, q := telemetrymetadata.KeyPriority(a.context), telemetrymetadata.KeyPriority(b.context); p != q {
			return p < q
		}
		if a.name != b.name {
			return a.name < b.name
		}
		return a.dataType.StringValue() < b.dataType.StringValue()
	})
	complete = len(matching) <= limit
	if !complete {
		matching = matching[:limit]
	}
	keys = make([]*telemetrytypes.TelemetryFieldKey, 0, len(matching))
	added := map[attribute]bool{}
	for _, a := range matching {
		added[a] = true
		keys = append(keys, &telemetrytypes.TelemetryFieldKey{Name: a.name, Signal: r.signal, FieldContext: a.context, FieldDataType: a.dataType})
	}
	for _, fields := range r.static {
		for _, field := range fields {
			if added[attribute{field.FieldContext, field.Name, field.FieldDataType}] {
				continue
			}
			for _, selector := range selectors {
				if selector.MatchesKey(&field) {
					keys = append(keys, &field)
					break
				}
			}
		}
	}
	return keys, complete, whole, nil
}

// startOf is the earliest time that is asked about, none where one selector says none.
func startOf(selectors []*telemetrytypes.FieldKeySelector) time.Time {
	start := int64(math.MaxInt64)
	for _, selector := range selectors {
		start = min(start, selector.StartUnixMilli)
	}
	if start <= 0 || start == math.MaxInt64 {
		return store.Lately
	}
	return time.UnixMilli(start)
}

// isStatic reports whether a field of the name is a column.
func (r *records) isStatic(name string) bool {
	for _, fields := range r.static {
		if _, ok := fields[name]; ok {
			return true
		}
	}
	return slices.Contains(r.unlisted, name)
}

// selects follows SigNoz's own conditions on its tables of keys: an exact name with regard to case, a part of a name
// without, a data type by the name under which it is stored.
func selects(selector *telemetrytypes.FieldKeySelector, a attribute, signal telemetrytypes.Signal) bool {
	if selector.SelectorMatchType == telemetrytypes.FieldSelectorMatchTypeExact {
		if selector.Name != a.name {
			return false
		}
	} else if !strings.Contains(strings.ToLower(a.name), strings.ToLower(selector.Name)) {
		return false
	}
	if selector.FieldDataType != telemetrytypes.FieldDataTypeUnspecified && selector.FieldDataType.TagDataType() != a.dataType.TagDataType() {
		return false
	}
	switch selector.FieldContext {
	case telemetrytypes.FieldContextUnspecified:
		return true
	case telemetrytypes.FieldContextAttribute, telemetrytypes.FieldContextResource, telemetrytypes.FieldContextScope:
		return selector.FieldContext == a.context
	}
	// A context that is no set of attributes narrows nothing for spans, and matches nothing for logs.
	return signal == telemetrytypes.SignalTraces
}

// Nothing in Siglake's tables is made a column of its own, indexed by a path or moved: these are ClickHouse's.

func (m *metadata) ListJSONIndexes(context.Context, telemetrytypes.JSONIndexLookup, ...string) ([]telemetrytypes.TelemetryFieldKeySkipIndex, error) {
	return nil, nil
}

func (m *metadata) GetPromotedPaths(context.Context, telemetrytypes.EvolutionEntry, ...string) (map[string]bool, error) {
	return map[string]bool{}, nil
}

func (m *metadata) PromotePaths(context.Context, telemetrytypes.EvolutionEntry, ...string) error {
	return sqlgen.Unsupportedf("a path into the body made a column of its own")
}

func (m *metadata) GetMaterializedKeys(context.Context, telemetrytypes.Signal) ([]*telemetrytypes.TelemetryFieldKey, error) {
	return nil, nil
}

// GetBaseColumnEvolutions: the tables have no older form that part of their rows were written in.
func (m *metadata) GetBaseColumnEvolutions(context.Context, telemetrytypes.Signal, telemetrytypes.FieldContext) ([]*telemetrytypes.EvolutionEntry, error) {
	return nil, nil
}
