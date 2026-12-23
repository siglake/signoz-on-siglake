// Package prom answers PromQL: Prometheus's own engine over the points of a workspace's `metrics` table.
package prom

import (
	"context"
	"fmt"
	"math"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/SigNoz/signoz/pkg/factory"
	"github.com/SigNoz/signoz/pkg/prometheus"
	"github.com/SigNoz/signoz/pkg/prometheus/clickhouseprometheusv2"
	"github.com/SigNoz/signoz/pkg/siglake/metrics"
	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	"github.com/SigNoz/signoz/pkg/siglake/store"
	"github.com/SigNoz/signoz/pkg/types/metrictypes"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	promvalue "github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/util/annotations"
)

type provider struct {
	asks     store.Store
	engine   *prometheus.Engine
	parser   prometheus.Parser
	lookback time.Duration
}

var _ prometheus.Prometheus = (*provider)(nil)

// NewFactory gives the provider under the name that SigNoz's configuration has for PromQL.
func NewFactory(asks store.Store) factory.ProviderFactory[prometheus.Prometheus, prometheus.Config] {
	return factory.NewProviderFactory(factory.MustNewName(prometheus.Config{}.Provider()), func(_ context.Context, settings factory.ProviderSettings, config prometheus.Config) (prometheus.Prometheus, error) {
		lookback := config.LookbackDelta
		if lookback <= 0 {
			lookback = 5 * time.Minute // the engine's own
		}
		logger := factory.NewScopedProviderSettings(settings, "github.com/SigNoz/signoz/pkg/siglake/prom").Logger()
		return &provider{asks: asks, engine: prometheus.NewEngine(logger, config), parser: prometheus.NewParser(), lookback: lookback}, nil
	})
}

func (p *provider) QueryRange(ctx context.Context, query string, start, end time.Time, step time.Duration) (*prometheus.Result, error) {
	asked, err := p.engine.NewRangeQuery(p.traits(ctx, query), p.over(nil), nil, query, start, end, step)
	if err != nil {
		return nil, err
	}
	return finished(ctx, asked)
}

func (p *provider) Query(ctx context.Context, query string, at time.Time) (*prometheus.Result, error) {
	asked, err := p.engine.NewInstantQuery(p.traits(ctx, query), p.over(nil), nil, query, at)
	if err != nil {
		return nil, err
	}
	return finished(ctx, asked)
}

func (p *provider) Statements(ctx context.Context, query string, start, end time.Time, step time.Duration) ([]prometheus.CapturedStatement, error) {
	noted := &notes{}
	asked, err := p.engine.NewRangeQuery(p.traits(ctx, query), p.over(noted), nil, query, start, end, step)
	if err != nil {
		return nil, err
	}
	defer asked.Close()
	if result := asked.Exec(ctx); result.Err != nil {
		return nil, result.Err
	}
	return noted.statements, nil
}

// traits says to the storage, through the engine, what it cannot see of the question.
func (p *provider) traits(ctx context.Context, query string) context.Context {
	expression, err := p.parser.ParseExpr(query)
	if err != nil {
		return ctx
	}
	return prometheus.NewContextWithQueryTraits(ctx, prometheus.DetectQueryTraits(expression))
}

// finished: a question is closed only when it failed, since closing one takes its samples back.
func finished(ctx context.Context, asked promql.Query) (*prometheus.Result, error) {
	result := asked.Exec(ctx)
	if result.Err != nil {
		asked.Close()
		return nil, result.Err
	}
	return &prometheus.Result{Value: result.Value, Warnings: result.Warnings, Stats: asked.Stats()}, nil
}

// notes keeps the questions to the table in place of asking them.
type notes struct {
	mu         sync.Mutex
	statements []prometheus.CapturedStatement
}

func (n *notes) add(sql string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.statements = append(n.statements, prometheus.CapturedStatement{Query: sql})
}

func (p *provider) over(noted *notes) storage.Queryable {
	return storage.QueryableFunc(func(from, to int64) (storage.Querier, error) {
		return &querier{provider: p, from: from, to: to, noted: noted}, nil
	})
}

// querier reads the points between two times in milliseconds, both of them included.
type querier struct {
	*provider
	from, to int64
	noted    *notes
}

var _ storage.Querier = (*querier)(nil)

func (q *querier) Close() error { return nil }

const milli = 1_000_000

func (q *querier) Select(ctx context.Context, _ bool, hints *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet {
	from, to := q.from, q.to
	if hints != nil && hints.Start != 0 && hints.End != 0 && hints.Start <= hints.End {
		from, to = hints.Start, hints.End
	}
	parts, err := q.parts(ctx, from, to, matchers)
	if err != nil {
		return storage.ErrSeriesSet(err)
	}
	var found []clickhouseprometheusv2.Points
	for _, part := range parts {
		conds, err := conditions(part, matchers)
		if err != nil {
			return storage.ErrSeriesSet(err)
		}
		asked := metrics.SeriesQuestion{Part: part, Start: uint64(from) * milli, End: uint64(to+1) * milli, Conds: conds, LastOf: q.lastOfStep(ctx, hints)}
		if q.noted != nil {
			sql, _ := asked.SQL(q.asks)
			q.noted.add(sql)
			continue
		}
		if found, err = q.read(ctx, asked, found); err != nil {
			return storage.ErrSeriesSet(err)
		}
	}
	if len(found) == 0 {
		return storage.EmptySeriesSet()
	}
	return clickhouseprometheusv2.SeriesSetOf(found)
}

// lastOfStep is the part of a step that a point falls in, where of the points of a part only the last can matter: a
// selector of an instant takes the last point before each moment that the question is evaluated at, and the parts end
// at those moments. Empty where every point matters or it is not known: in a selector of a range, and in a subquery,
// whose moments are its own.
func (q *querier) lastOfStep(ctx context.Context, hints *storage.SelectHints) string {
	if hints == nil || hints.Range != 0 || hints.Start <= 0 {
		return ""
	}
	if traits, ok := prometheus.QueryTraitsFromContext(ctx); !ok || !traits.SubqueryFree {
		return ""
	}
	if hints.Step <= 0 {
		return "0"
	}
	first := min(hints.Start+q.lookback.Milliseconds()-1, hints.End)
	at := fmt.Sprintf("timestamp_ns / %d", milli)
	return fmt.Sprintf("case when %[1]s <= %[2]d then 0 else (%[1]s - %[2]d - 1) / %[3]d + 1 end", at, first, hints.Step)
}

// parts are the metrics that the matchers may mean. PromQL is asked of metrics that count on or have no temporality;
// of a delta it sees nothing.
func (q *querier) parts(ctx context.Context, from, to int64, matchers []*labels.Matcher) ([]metrics.Part, error) {
	start, end := uint64(from)*milli, uint64(to+1)*milli
	for _, m := range matchers {
		if m.Name == model.MetricNameLabel && m.Type == labels.MatchEqual && m.Value != "" {
			return metrics.Parts(ctx, q.asks, []string{m.Value}, start, end)
		}
	}
	known := map[metrics.Stored]metrics.About{}
	if err := metrics.Known(ctx, q.asks, sqlgen.Between(start, end), known); err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	for stored, about := range known {
		for _, named := range stored.Names(about) {
			if named.Temporality == metrictypes.Delta || named.Type == metrictypes.ExpHistogramType {
				continue
			}
			fits := true
			for _, m := range matchers {
				fits = fits && (m.Name != model.MetricNameLabel || m.Matches(named.Name))
			}
			if fits {
				seen[named.Name] = true
			}
		}
	}
	names := make([]string, 0, len(seen))
	for name := range seen {
		names = append(names, name)
	}
	if len(names) == 0 {
		return nil, nil
	}
	sort.Strings(names)
	if len(names) > mostMetrics {
		return nil, sqlgen.Unsupportedf("a PromQL selector that %d metrics meet, of which it takes %d", len(names), mostMetrics)
	}
	return metrics.Parts(ctx, q.asks, names, start, end)
}

// mostMetrics is how many metrics a selector without a metric's name may meet. Each is a question to the table.
const mostMetrics = 200

func conditions(part metrics.Part, matchers []*labels.Matcher) ([]string, error) {
	source := metrics.Source{Part: part}
	conds := []string{fmt.Sprintf("(%s) in (0, 2)", part.Temporality())}
	for _, m := range matchers {
		if m.Name == model.MetricNameLabel {
			// The part is one of a name that fits, except where the name asked for is no metric's.
			if !m.Matches(part.Name) {
				conds = append(conds, "false")
			}
			continue
		}
		label := source.Label(m.Name)
		switch m.Type {
		case labels.MatchEqual, labels.MatchNotEqual:
			cond := fmt.Sprintf("%s = %s", label.SQL, sqlgen.Str(m.Value))
			if m.Type == labels.MatchNotEqual {
				cond = fmt.Sprintf("%s <> %s", label.SQL, sqlgen.Str(m.Value))
			} else if label.Equals != nil {
				if indexed, ok := label.Equals(m.Value); ok {
					cond = indexed
				}
			}
			conds = append(conds, cond)
		case labels.MatchRegexp, labels.MatchNotRegexp:
			cond := fmt.Sprintf("regexp_like(%s, %s)", label.SQL, sqlgen.Str("^(?:"+m.Value+")$"))
			if each := m.SetMatches(); len(each) > 0 {
				cond = fmt.Sprintf("%s in (%s)", label.SQL, sqlgen.Strs(each))
			}
			if m.Type == labels.MatchNotRegexp {
				cond = "not " + cond
			}
			conds = append(conds, cond)
		default:
			return nil, sqlgen.Unsupportedf("a PromQL matcher of the kind %q", m.Type)
		}
	}
	return conds, nil
}

// read asks for a part's series.
func (q *querier) read(ctx context.Context, asked metrics.SeriesQuestion, found []clickhouseprometheusv2.Points) ([]clickhouseprometheusv2.Points, error) {
	stale := math.Float64frombits(promvalue.StaleNaN)
	err := asked.Read(ctx, q.asks, func(one metrics.Series) {
		builder := labels.NewScratchBuilder(len(one.Labels))
		for name, value := range one.Labels {
			if value != "" { // to Prometheus the label is not there
				builder.Add(name, value)
			}
		}
		builder.Sort()
		for i := range one.At {
			one.At[i] /= milli
			if one.Flags[i]&1 == 1 {
				one.Values[i] = stale
			}
		}
		found = append(found, clickhouseprometheusv2.Points{Labels: builder.Labels(), Times: one.At, Values: one.Values})
	})
	return found, err
}

// LabelNames and LabelValues read the series that the matchers meet, as Select does.

func (q *querier) series(ctx context.Context, matchers []*labels.Matcher) ([]labels.Labels, error) {
	set := q.Select(ctx, false, nil, matchers...)
	var found []labels.Labels
	for set.Next() {
		found = append(found, set.At().Labels())
	}
	return found, set.Err()
}

func gathered(limit int, each func(add func(string))) []string {
	seen := map[string]bool{}
	each(func(text string) { seen[text] = true })
	texts := make([]string, 0, len(seen))
	for text := range seen {
		texts = append(texts, text)
	}
	slices.Sort(texts)
	if limit > 0 && len(texts) > limit {
		texts = texts[:limit]
	}
	return texts
}

func limitOf(hints *storage.LabelHints) int {
	if hints == nil {
		return 0
	}
	return hints.Limit
}

func (q *querier) LabelNames(ctx context.Context, hints *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	series, err := q.series(ctx, matchers)
	if err != nil {
		return nil, nil, err
	}
	return gathered(limitOf(hints), func(add func(string)) {
		for _, one := range series {
			one.Range(func(l labels.Label) { add(l.Name) })
		}
	}), nil, nil
}

func (q *querier) LabelValues(ctx context.Context, name string, hints *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	series, err := q.series(ctx, matchers)
	if err != nil {
		return nil, nil, err
	}
	return gathered(limitOf(hints), func(add func(string)) {
		for _, one := range series {
			if value := one.Get(name); value != "" {
				add(value)
			}
		}
	}), nil, nil
}
