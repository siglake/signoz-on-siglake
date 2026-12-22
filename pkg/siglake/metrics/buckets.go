package metrics

import (
	"context"
	"fmt"
	"regexp"
	"strings"

	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	"github.com/SigNoz/signoz/pkg/types/metrictypes"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
)

// bucket is one of a histogram's: the value of its label, and SQL for how many of a point's observations are under its
// bound.
type bucket struct{ name, count string }

var byLabel = regexp.MustCompile(`\blabel\b`)

// sideBySide reports whether the buckets can be columns of one row rather than rows of their own: those of one
// histogram with one set of bounds, whose rates are added up, where nothing but the last group asks for the bound.
func (q *question) sideBySide(ctx context.Context) (bool, error) {
	last := len(q.groupBy) - 1
	if q.agg.Type != metrictypes.HistogramType || len(q.parts) != 1 || len(q.parts[0].buckets) == 0 || last < 0 || q.groupBy[last].Name != boundLabel ||
		q.agg.ValueFilter != nil || q.agg.SpaceAggregation != metrictypes.SpaceAggregationSum ||
		q.agg.TimeAggregation != metrictypes.TimeAggregationRate && q.agg.TimeAggregation != metrictypes.TimeAggregationIncrease {
		return false, nil
	}
	filter, err := sqlgen.Where(ctx, Source{Part: q.parts[0], Places: PlacesOf(q.options.Keys)}, q.filter, q.options)
	return !byLabel.MatchString(filter.SQL), err
}

// buckets is what spatial gives for such a histogram. A point stays one row with a column for each bucket until the
// series of each group are added up: apart, each of its rows would carry all the labels of the point.
func (q *question) buckets(ctx context.Context) (string, error) {
	part := q.parts[0]
	buckets := part.buckets
	part.label = ""
	bare := *q
	bare.groupBy = q.groupBy[:len(q.groupBy)-1]
	groups := bare.groups()

	each := func(form string) string {
		made := make([]string, len(buckets))
		for i := range buckets {
			made[i] = strings.ReplaceAll(form, "#", fmt.Sprint(i))
		}
		return strings.Join(made, ", ")
	}
	columns := []string{sqlgen.Bin(q.step) + " as ts", fmt.Sprintf("cast(%s as int) as t", part.temporality)}
	for i, bucket := range buckets {
		columns = append(columns, fmt.Sprintf("%s as v%d", bucket.count, i))
	}
	short := qbtypes.CanShortCircuitDelta(q.agg)
	series := []string{"t"}
	if !short {
		for i, column := range identity {
			columns = append(columns, fmt.Sprintf("%s as s%d", column, i))
			series = append(series, fmt.Sprintf("s%d", i))
		}
	}
	points, err := bare.rows(ctx, part, columns)
	if err != nil {
		return "", err
	}
	q.warnings = bare.warnings

	perStep := ""
	if q.agg.TimeAggregation == metrictypes.TimeAggregationRate {
		perStep = fmt.Sprintf(" / %d", q.step)
	}
	by := list([]string{"ts"}, groups)
	var added string
	if short {
		added = fmt.Sprintf("select %s, %s from (%s) group by %s", by, each("sum(v#)"+perStep+" as v#"), points, by)
	} else {
		temporality := q.temporality()
		stepped := fmt.Sprintf("select %s, %s from (%s) group by %s", list([]string{"ts"}, groups, series), each(over("v#", q.agg.TimeAggregation, temporality)+" as v#"), points, list([]string{"ts"}, groups, series))
		if temporality == "delta" {
			added = fmt.Sprintf("select %s, %s from (%s) group by %s", by, each("sum(v#"+perStep+") as v#"), stepped, by)
		} else {
			before := fmt.Sprintf("select %s, t, %s, %s, extract(epoch from ts) - extract(epoch from lag(ts) over w) as took from (%s) window w as (partition by %s order by ts)",
				by, each("v#"), each("lag(v#) over w as p#"), stepped, list(series))
			perSecond := ""
			if q.agg.TimeAggregation == metrictypes.TimeAggregationRate {
				perSecond = " / took"
			}
			added = fmt.Sprintf("select %s, %s from (%s) group by %s", by, each("sum("+grown("v#", "p#", temporality, perStep, perSecond)+") as v#"), before, by)
		}
	}
	names := make([]string, len(buckets))
	for i, bucket := range buckets {
		names[i] = bucket.name
	}
	return fmt.Sprintf("select %s, bound as g%d, value from (select %s, unnest(make_array(%s)) as bound, unnest(make_array(%s)) as value from (%s)) where value is not null", by, len(groups), by, sqlgen.Strs(names), each("v#"), added), nil
}
