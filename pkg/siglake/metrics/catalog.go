package metrics

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	"github.com/SigNoz/signoz/pkg/siglake/store"
	"github.com/SigNoz/signoz/pkg/types/metrictypes"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
)

// Stored is a metric as the table has it, in one of its kinds and temporalities.
type Stored struct {
	Name, Kind  string
	Temporality int
}

// About is what its points say of it.
type About struct {
	Monotonic         bool
	Unit, Description string
	// Sums, Leasts and Mosts: some of its points have a sum, a minimum and a maximum.
	Sums, Leasts, Mosts bool
	// First and Last are the times of its first and last points, nanoseconds.
	First, Last int64
}

// Named is a metric as SigNoz knows it.
type Named struct {
	Name              string
	Type              metrictypes.Type
	Temporality       metrictypes.Temporality
	Monotonic         bool
	Unit, Description string
	First, Last       int64
	Stored            Stored
	// Suffix is what the name adds to the stored one's.
	Suffix string
}

var temporalities = map[int]metrictypes.Temporality{unspecified: metrictypes.Unspecified, delta: metrictypes.Delta, cumulative: metrictypes.Cumulative}

// Names are the metrics that SigNoz's collector would make of a stored one.
func (s Stored) Names(about About) []Named {
	named := func(suffix string, kind metrictypes.Type, temporality int, monotonic bool, unit string) Named {
		return Named{Name: s.Name + suffix, Type: kind, Temporality: temporalities[temporality], Monotonic: monotonic, Unit: unit, Description: about.Description, First: about.First, Last: about.Last, Stored: s, Suffix: suffix}
	}
	switch s.Kind {
	case gauge:
		return []Named{named("", metrictypes.GaugeType, unspecified, false, about.Unit)}
	case sum:
		return []Named{named("", metrictypes.SumType, s.Temporality, about.Monotonic, about.Unit)}
	case summary:
		return []Named{
			named(".count", metrictypes.SumType, cumulative, true, "1"),
			named(".sum", metrictypes.SumType, cumulative, true, about.Unit),
			named(".quantile", metrictypes.SummaryType, unspecified, false, about.Unit),
		}
	case histogram, exponential:
		if s.Kind == exponential && s.Temporality != delta {
			// SigNoz's collector writes none of it. It is named all the same, so that a question about it is told why there
			// is no answer.
			return []Named{named("", metrictypes.ExpHistogramType, s.Temporality, true, about.Unit)}
		}
		names := []Named{named(".count", metrictypes.SumType, s.Temporality, true, "1")}
		if about.Sums {
			names = append(names, named(".sum", metrictypes.SumType, s.Temporality, true, about.Unit))
		}
		if about.Leasts {
			names = append(names, named(".min", metrictypes.GaugeType, unspecified, false, about.Unit))
		}
		if about.Mosts {
			names = append(names, named(".max", metrictypes.GaugeType, unspecified, false, about.Unit))
		}
		if s.Kind == histogram {
			return append(names, named(".bucket", metrictypes.HistogramType, s.Temporality, true, about.Unit))
		}
		return append(names, named("", metrictypes.ExpHistogramType, s.Temporality, true, about.Unit))
	}
	return nil
}

// Known asks which metrics the table has under a condition.
func Known(ctx context.Context, asks store.Store, conds []string, into map[Stored]About) error {
	where := ""
	if len(conds) > 0 {
		where = " where " + strings.Join(conds, " and ")
	}
	asked, err := asks.Ask(ctx, fmt.Sprintf(`select metric_name, metric_type, aggregation_temporality, last_value(is_monotonic order by timestamp_ns) as monotonic, last_value(metric_unit order by timestamp_ns) as unit,
 last_value(metric_description order by timestamp_ns) as description, count(sum) > 0 as sums, count(min) > 0 as leasts, count(max) > 0 as mosts, min(timestamp_ns) as first, max(timestamp_ns) as last from %s%s group by 1, 2, 3`, asks.Table("metrics"), where))
	if err != nil {
		return err
	}
	defer asked.Close()
	for asked.Next() {
		var s Stored
		var a About
		if err := asked.Scan(&s.Name, &s.Kind, &s.Temporality, &a.Monotonic, &a.Unit, &a.Description, &a.Sums, &a.Leasts, &a.Mosts, &a.First, &a.Last); err != nil {
			return err
		}
		if was, ok := into[s]; ok {
			a.First = min(a.First, was.First)
			a.Sums, a.Leasts, a.Mosts = a.Sums || was.Sums, a.Leasts || was.Leasts, a.Mosts || was.Mosts
			if was.Last > a.Last {
				a.Last, a.Monotonic, a.Unit, a.Description = was.Last, was.Monotonic, was.Unit, was.Description
			}
		}
		into[s] = a
	}
	return asked.Err()
}

// StoredNames are the names under which the table may have the metrics of SigNoz's names.
func StoredNames(names ...string) []string {
	var stored []string
	seen := map[string]bool{}
	add := func(name string) {
		if !seen[name] {
			seen[name] = true
			stored = append(stored, name)
		}
	}
	for _, name := range names {
		add(name)
		if of, _, ok := whole(name); ok {
			add(of)
		}
	}
	return stored
}

// NamedIn is the condition that a row's metric is one of the stored names.
func NamedIn(stored []string) string { return fmt.Sprintf("metric_name in (%s)", sqlgen.Strs(stored)) }

// Catalog keeps the metrics of a workspace.
type Catalog struct {
	store.Kept[Stored, About]
}

func CatalogOf(asks store.Store) *Catalog {
	return asks.Shared("metrics", func() any {
		c := &Catalog{}
		c.Keeping = asks.Keeping()
		c.Read = func(ctx context.Context, from, until time.Time, into map[Stored]About) error {
			return Known(ctx, asks, during(from, until), into)
		}
		return c
	}).(*Catalog)
}

// Ever is what the table has ever had of the metrics of these names, for what SigNoz asks of its list of metrics without a
// time: whether there is such a metric, since when, and what it is. It is kept for each such list of names, as many of them as
// store.Each keeps, and read whole once: a metric's points lie together.
func Ever(ctx context.Context, asks store.Store, names []string) (map[Stored]About, error) {
	stored := StoredNames(names...)
	slices.Sort(stored)
	each := asks.Shared("metrics of names", func() any { return &store.Each[*store.Kept[Stored, About]]{} }).(*store.Each[*store.Kept[Stored, About]])
	return each.Of(strings.Join(stored, "\x00"), func() *store.Kept[Stored, About] {
		return &store.Kept[Stored, About]{Keeping: store.Keeping{TTL: asks.Keeping().TTL}, Read: func(ctx context.Context, from, until time.Time, into map[Stored]About) error {
			return Known(ctx, asks, append(during(from, until), NamedIn(stored)), into)
		}}
	}).All(ctx, store.Lately)
}

// Some reports whether the table has ever had a metric whose stored name meets a condition.
func Some(ctx context.Context, asks store.Store, meets string) (bool, error) {
	asked, err := asks.Ask(ctx, fmt.Sprintf("select 1 from %s where %s limit 1", asks.Table("metrics"), meets))
	if err != nil {
		return false, err
	}
	defer asked.Close()
	return asked.Next(), asked.Err()
}

// From is the condition that a point is not before a time, none for the zero time.
func From(from time.Time) []string {
	if from.IsZero() {
		return nil
	}
	return []string{fmt.Sprintf("timestamp_ns >= %d", from.UnixNano())}
}

// during is From, and that a point is before another time, which may be none as well.
func during(from, until time.Time) []string {
	conds := From(from)
	if !until.IsZero() {
		conds = append(conds, fmt.Sprintf("timestamp_ns < %d", until.UnixNano()))
	}
	return conds
}

// Labelled is a label of a stored metric's points: the set it is in and the type it was sent as.
type Labelled struct {
	Name, Kind string
	Context    telemetrytypes.FieldContext
	Label      string
	Type       telemetrytypes.FieldDataType
}

var sets = []struct {
	set     sqlgen.Attributes
	context telemetrytypes.FieldContext
}{{resource, telemetrytypes.FieldContextResource}, {scope, telemetrytypes.FieldContextScope}, {own, telemetrytypes.FieldContextAttribute}}

var sentAs = []telemetrytypes.FieldDataType{telemetrytypes.FieldDataTypeString, telemetrytypes.FieldDataTypeNumber, telemetrytypes.FieldDataTypeNumber, telemetrytypes.FieldDataTypeBool}

func readLabels(ctx context.Context, asks store.Store, conds []string, into map[Labelled]bool) error {
	where := fmt.Sprintf(" where (metric_type <> %s or aggregation_temporality = %d)", sqlgen.Str(exponential), delta)
	for _, cond := range conds {
		where += " and " + cond
	}
	// The points of a metric have few different lists of labels: one reading gives them all.
	selects := []string{"metric_name", "metric_type"}
	var found []Labelled
	for _, s := range sets {
		for i, m := range s.set.Maps() {
			selects = append(selects, fmt.Sprintf("map_keys(%s) as k%d", m, len(found)))
			found = append(found, Labelled{Context: s.context, Type: sentAs[i]})
		}
	}
	labels, name, kind := make([][]string, len(found)), "", ""
	places := []any{&name, &kind}
	for i := range labels {
		places = append(places, &labels[i])
	}
	asked, err := asks.Ask(ctx, fmt.Sprintf("select distinct %s from %s%s", strings.Join(selects, ", "), asks.Table("metrics"), where))
	if err != nil {
		return err
	}
	defer asked.Close()
	for asked.Next() {
		if err := asked.Scan(places...); err != nil {
			return err
		}
		for i, l := range found {
			l.Name, l.Kind = name, kind
			for _, l.Label = range labels[i] {
				into[l] = true
			}
		}
	}
	return asked.Err()
}

// Labels are the labels that the metrics have which the table has under the stored names, all metrics when there are none.
// They are kept for each such list of names. The labels asked for that are not among those kept are looked for once more, and
// whole tells whether that was among all records since a time: a label that is known may have been the resource's before.
func Labels(ctx context.Context, asks store.Store, stored, asked []string, from time.Time) (known map[Labelled]bool, whole bool, err error) {
	kept := labelsOf(asks, stored)
	if len(asked) == 0 {
		return kept.Known(ctx, from)
	}
	return kept.Having(ctx, from, func(known map[Labelled]bool) bool {
		names := map[string]bool{}
		for l := range known {
			names[l.Label] = true
		}
		for _, name := range asked {
			if !names[name] {
				return false
			}
		}
		return true
	})
}

// labelsSince are all labels that the metrics have had since a time in nanoseconds, for answers that have no place to say that
// there may be more.
func labelsSince(ctx context.Context, asks store.Store, stored []string, start uint64) (map[Labelled]bool, error) {
	known, whole, err := Labels(ctx, asks, stored, nil, time.Unix(0, int64(start)))
	if err == nil && !whole {
		err = store.StillReading()
	}
	return known, err
}

// LabelsSoon has them read beside whoever is going to ask for them.
func LabelsSoon(asks store.Store, stored []string) { labelsOf(asks, stored).Begin() }

func labelsOf(asks store.Store, stored []string) *store.Kept[Labelled, bool] {
	each := asks.Shared("labels of names", func() any { return &store.Each[*store.Kept[Labelled, bool]]{} }).(*store.Each[*store.Kept[Labelled, bool]])
	return each.Of(strings.Join(stored, "\x00"), func() *store.Kept[Labelled, bool] {
		k := &store.Kept[Labelled, bool]{Keeping: asks.Keeping()}
		k.Read = func(ctx context.Context, from, until time.Time, into map[Labelled]bool) error {
			conds := during(from, until)
			if len(stored) > 0 {
				conds = append(conds, NamedIn(stored))
			}
			return readLabels(ctx, asks, conds, into)
		}
		return k
	})
}

// Has reports whether SigNoz's metric is made of the stored one, and with which suffix.
func Has(name, stored, kind string) (suffix string, ok bool) {
	suffix, ok = strings.CutPrefix(name, stored)
	if !ok {
		return "", false
	}
	switch suffix {
	case "":
		return "", kind == gauge || kind == sum || kind == exponential
	case ".count", ".sum":
		return suffix, kind == histogram || kind == exponential || kind == summary
	case ".min", ".max":
		return suffix, kind == histogram || kind == exponential
	case ".bucket":
		return suffix, kind == histogram
	case ".quantile":
		return suffix, kind == summary
	}
	return "", false
}

// Ends are the suffixes of the metrics that SigNoz makes of a kind.
func Ends(kind string) []string {
	switch kind {
	case histogram:
		return []string{".count", ".sum", ".min", ".max", ".bucket"}
	case exponential:
		return []string{".count", ".sum", ".min", ".max", ""}
	case summary:
		return []string{".count", ".sum", ".quantile"}
	}
	return []string{""}
}

// IsMade reports whether a label is one that SigNoz makes and no point was sent with.
func IsMade(label string) bool {
	return label == boundLabel || label == quantileLabel || label == "metric_name"
}

// MadeLabel is the label that the points of a stored metric have by their place in it when SigNoz makes the metric with
// the suffix of it, empty for none.
func MadeLabel(suffix string) string {
	switch suffix {
	case ".bucket":
		return boundLabel
	case ".quantile":
		return quantileLabel
	}
	return ""
}
