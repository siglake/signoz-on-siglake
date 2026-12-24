package sqlgen

import (
	"context"
	"fmt"
	"math"
	"strings"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/querybuilder"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
)

// Asker sends a question written here.
type Asker interface {
	Ask(ctx context.Context, sql string) (driver.Rows, error)
}

// Grouped is a question that counts, over logs or spans: a series, a table or a heatmap.
type Grouped struct {
	Source  Source
	Asker   Asker
	Options FilterOptions
	// From is the table, or a subquery in parentheses.
	From string
	// Whole is From where the leading groups are looked for, when the rows of From are made for each step.
	Whole string
	// Where are conditions beside the filter and the time.
	Where []string
	// Start and End are nanoseconds, End itself left out. 0 is no bound.
	Start, End   uint64
	Filter       string
	Aggregations []Aggregation
	GroupBy      []qbtypes.GroupByKey
	Order        []qbtypes.ResolvedOrderBy
	// Having is a condition on the columns __result_0 and so on, already checked.
	Having        string
	Limit, Offset int
	StepSeconds   int64
	// Heatmap is the field whose value falls into buckets, nil for the other kinds.
	Heatmap       *telemetrytypes.TelemetryFieldKey
	BucketOptions *qbtypes.BucketOptions
	// Made are the groups and the results where From has columns for them, in place of what GroupBy and Aggregations say.
	Made func(rateInterval uint64) (groups []Selected, results []string)
}

type Aggregation struct {
	Expression string
	// Moment is the SQL of an aggregation whose result is a time in nanoseconds and is shown as a date.
	Moment string
}

// Between is the condition on a record's time.
func Between(start, end uint64) []string {
	var conds []string
	if start != 0 {
		conds = append(conds, fmt.Sprintf("timestamp_ns >= %d", start))
	}
	if end != 0 {
		conds = append(conds, fmt.Sprintf("timestamp_ns < %d", end))
	}
	return conds
}

// Bin is the start of the step that a record's time falls in, counted from 1970 as ClickHouse counts.
func Bin(seconds int64) string {
	return fmt.Sprintf("date_bin(interval '%d seconds', timestamp)", seconds)
}

type groupKey struct {
	Selected
	alias string
}

func (g *Grouped) keys(ctx context.Context, warnings *[]string) ([]groupKey, error) {
	keys := make([]groupKey, len(g.GroupBy))
	for i, by := range g.GroupBy {
		if strings.Contains(by.Name, telemetrytypes.ArraySep) || strings.Contains(by.Name, telemetrytypes.ArrayAnyIndex) {
			return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "Group by/Aggregation isn't available for the Array Paths: %s", by.Name)
		}
		selected, err := Select(ctx, g.Source, g.Options.Query, &by.TelemetryFieldKey, telemetrytypes.FieldDataTypeString, g.Options.Keys)
		if err != nil {
			return nil, err
		}
		*warnings = append(*warnings, selected.Warnings...)
		keys[i] = groupKey{selected, fmt.Sprintf("__GROUP_BY_KEY_%d_%s", i, by.Name)}
	}
	return keys, nil
}

func (g *Grouped) results(ctx context.Context, rateInterval uint64, warnings *[]string) ([]string, error) {
	results := make([]string, len(g.Aggregations))
	for i, aggregation := range g.Aggregations {
		if aggregation.Moment != "" {
			results[i] = aggregation.Moment
			continue
		}
		made, err := Aggregate(ctx, g.Source, aggregation.Expression, rateInterval, g.Options)
		if err != nil {
			return nil, err
		}
		*warnings = append(*warnings, made.Warnings...)
		results[i] = made.SQL
	}
	return results, nil
}

func (g *Grouped) groupOrder(order qbtypes.ResolvedOrderBy) (string, error) {
	for i := range g.GroupBy {
		if g.GroupBy[i].Name == order.Key.Name {
			return OrderTerm(Ident(fmt.Sprintf("__GROUP_BY_KEY_%d_%s", i, order.Key.Name)), order.Direction)
		}
	}
	return "", errors.NewInvalidInputf(errors.CodeInvalidInput, "the result cannot be ordered by `%s`: it is neither grouped by nor an aggregation", order.Key.Name)
}

// OrderTerm puts the rows without a value last either way, as ClickHouse does. Only the two directions that there are become
// SQL; anything else is refused. None is asc, as in SQL.
func OrderTerm(sql string, direction qbtypes.OrderDirection) (string, error) {
	switch direction {
	case qbtypes.OrderDirectionAsc, qbtypes.OrderDirectionDesc, qbtypes.OrderDirection{}:
		return fmt.Sprintf("%s %s nulls last", sql, direction.StringValue()), nil
	}
	return "", errors.NewInvalidInputf(errors.CodeInvalidInput, "the direction of an order is `asc` or `desc`, not %q", direction.StringValue())
}

func where(conds []string) string {
	if len(conds) == 0 {
		return ""
	}
	return " where " + strings.Join(conds, " and ")
}

// conditions is everything a row must meet.
func (g *Grouped) conditions(ctx context.Context) ([]string, Filter, error) {
	filter, err := Where(ctx, g.Source, g.Filter, g.Options)
	if err != nil {
		return nil, Filter{}, err
	}
	conds := append(Between(g.Start, g.End), g.Where...)
	if filter.SQL != "" {
		conds = append(conds, filter.SQL)
	}
	return conds, filter, nil
}

type groupedSQL struct {
	filter   Filter
	warnings []string
	conds    []string
	keys     []groupKey
	results  []string
}

func (g *Grouped) parts(ctx context.Context, rateInterval uint64) (groupedSQL, error) {
	var p groupedSQL
	var err error
	if g.Made != nil {
		var groups []Selected
		groups, p.results = g.Made(rateInterval)
		for i, group := range groups {
			p.keys = append(p.keys, groupKey{group, fmt.Sprintf("__GROUP_BY_KEY_%d_%s", i, g.GroupBy[i].Name)})
		}
		p.conds, p.filter, err = g.conditions(ctx)
		return p, err
	}
	if p.keys, err = g.keys(ctx, &p.warnings); err != nil {
		return p, err
	}
	if p.results, err = g.results(ctx, rateInterval, &p.warnings); err != nil {
		return p, err
	}
	p.conds, p.filter, err = g.conditions(ctx)
	return p, err
}

func (g *Grouped) statement(sql string, shape []Out, p groupedSQL) *qbtypes.Statement {
	return &qbtypes.Statement{
		Query:          Seal(sql, shape),
		Warnings:       append(p.filter.Warnings, p.warnings...),
		WarningsDocURL: p.filter.WarningsDocURL,
	}
}

func positions(n int) string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprint(i + 1)
	}
	return strings.Join(out, ", ")
}

func grouping(n int) string {
	if n == 0 {
		return ""
	}
	return " group by " + positions(n)
}

// Having takes a condition whose names are ours by now, beside numbers and signs. Two minus signs side by side are the one
// thing in it that means something else in SQL, the beginning of a comment that hides what follows.
func Having(condition string, err error) (string, error) {
	if err == nil && strings.Contains(condition, "--") {
		return "", errors.NewInvalidInputf(errors.CodeInvalidInput, "`Having` has two minus signs side by side")
	}
	return condition, err
}

func (g *Grouped) having(sql string) string {
	if g.Having == "" {
		return sql
	}
	return fmt.Sprintf("select * from (%s) where %s", sql, g.Having)
}

// table writes the question of a table: a row a group over the whole range.
func (g *Grouped) table(p groupedSQL) (string, []Out, error) {
	var selects []string
	var shape []Out
	for _, key := range p.keys {
		selects = append(selects, key.SQL+" as "+Ident(key.alias))
		shape = append(shape, Out{Name: key.alias, Nullable: key.Nullable})
	}
	for i, result := range p.results {
		name := fmt.Sprintf("__result_%d", i)
		selects = append(selects, result+" as "+Ident(name))
		if i < len(g.Aggregations) && g.Aggregations[i].Moment != "" {
			shape = append(shape, Out{Name: name, As: AsTime})
			continue
		}
		shape = append(shape, Out{Name: name, Nullable: true})
	}
	sql := g.having(fmt.Sprintf("select %s from %s%s%s", strings.Join(selects, ", "), g.From, where(p.conds), grouping(len(p.keys))))
	var orders []string
	for _, order := range g.Order {
		var term string
		var err error
		if order.IsAggregation {
			term, err = OrderTerm(Ident(fmt.Sprintf("__result_%d", order.AggregationIndex)), order.Direction)
		} else {
			term, err = g.groupOrder(order)
		}
		if err != nil {
			return "", nil, err
		}
		orders = append(orders, term)
	}
	if len(orders) == 0 && len(p.results) > 0 {
		orders = append(orders, `"__result_0" desc nulls last`)
	}
	if len(orders) > 0 && (len(p.keys) > 0 || g.Having != "") {
		sql += " order by " + strings.Join(orders, ", ")
	}
	if g.Limit > 0 {
		sql += fmt.Sprintf(" limit %d", g.Limit)
	}
	if g.Offset > 0 {
		sql += fmt.Sprintf(" offset %d", g.Offset)
	}
	return sql, shape, nil
}

// Table is the statement of a table.
func (g *Grouped) Table(ctx context.Context) (*qbtypes.Statement, Filter, error) {
	p, err := g.parts(ctx, (g.End-g.Start)/querybuilder.NsToSeconds)
	if err != nil {
		return nil, Filter{}, err
	}
	sql, shape, err := g.table(p)
	if err != nil {
		return nil, Filter{}, err
	}
	return g.statement(sql, shape, p), p.filter, nil
}

// Series is the statement of a series or, with Heatmap, of a heatmap: a row a step and group. With a limit the groups
// are those that lead the table over the whole range; they are asked for first, and named in the question by their
// values, which the table's index answers from.
func (g *Grouped) Series(ctx context.Context) (*qbtypes.Statement, Filter, error) {
	p, err := g.parts(ctx, uint64(g.StepSeconds))
	if err != nil {
		return nil, Filter{}, err
	}
	from := g.From
	if g.Limit > 0 && len(p.keys) > 0 {
		cond, err := g.leading(ctx, p)
		if err != nil {
			return nil, Filter{}, err
		}
		p.conds = append(p.conds, cond)
	}

	selects := []string{Bin(g.StepSeconds) + " as ts"}
	shape := []Out{{Name: "ts"}}
	for _, key := range p.keys {
		selects = append(selects, key.SQL+" as "+Ident(key.alias))
		shape = append(shape, Out{Name: key.alias, Nullable: key.Nullable})
	}
	groups := len(selects)
	var sql string
	if g.Heatmap != nil {
		value, err := Select(ctx, g.Source, g.Options.Query, g.Heatmap, telemetrytypes.FieldDataTypeFloat64, g.Options.Keys)
		if err != nil {
			return nil, Filter{}, err
		}
		p.warnings = append(p.warnings, value.Warnings...)
		inner := append(selects, fmt.Sprintf("coalesce(%s, 0.0) as v", value.SQL))
		outer := []string{"ts"}
		for _, key := range p.keys {
			outer = append(outer, Ident(key.alias))
		}
		least, most := Buckets(g.BucketOptions.ToHeatmapBucketing(), "v")
		outer = append(outer, least+" as "+Ident(qbtypes.HeatmapBucketMinColumn), most+" as "+Ident(qbtypes.HeatmapBucketMaxColumn))
		shape = append(shape, Out{Name: qbtypes.HeatmapBucketMinColumn}, Out{Name: qbtypes.HeatmapBucketMaxColumn})
		groups = len(outer)
		// A heatmap counts, whatever it counts by: its one aggregation is count().
		outer = append(outer, `count(*) as "__result_0"`)
		sql = fmt.Sprintf("select %s from (select %s from %s%s)%s", strings.Join(outer, ", "), strings.Join(inner, ", "), from, where(p.conds), grouping(groups))
	} else {
		for i, result := range p.results {
			selects = append(selects, result+" as "+Ident(fmt.Sprintf("__result_%d", i)))
		}
		sql = fmt.Sprintf("select %s from %s%s%s", strings.Join(selects, ", "), from, where(p.conds), grouping(groups))
	}
	for i := range p.results {
		shape = append(shape, Out{Name: fmt.Sprintf("__result_%d", i), Nullable: true})
	}
	sql = g.having(sql)

	if len(g.Order) != 0 {
		var orders []string
		for _, order := range g.Order {
			if order.IsAggregation {
				continue
			}
			term, err := g.groupOrder(order)
			if err != nil {
				return nil, Filter{}, err
			}
			orders = append(orders, term)
		}
		sql += " order by " + strings.Join(append(orders, "ts desc"), ", ")
	} else {
		sql += " order by ts"
	}
	return g.statement(sql, shape, p), p.filter, nil
}

// leading is the condition that a row is of a group that leads the table of the same question.
func (g *Grouped) leading(ctx context.Context, p groupedSQL) (string, error) {
	whole := *g
	if g.Whole != "" {
		whole.From = g.Whole
	}
	lead, err := whole.parts(ctx, (g.End-g.Start)/querybuilder.NsToSeconds)
	if err != nil {
		return "", err
	}
	if g.Heatmap != nil {
		lead.results = []string{"count(*)"}
	}
	sql, shape, err := whole.table(lead)
	if err != nil {
		return "", err
	}
	asked, err := g.Asker.Ask(ctx, sql)
	if err != nil {
		return "", err
	}
	defer asked.Close()
	var groups [][]string
	for asked.Next() {
		values := make([]*string, len(p.keys))
		places := make([]any, len(shape))
		var rest any
		for i := range places {
			if i < len(values) {
				places[i] = &values[i]
			} else {
				places[i] = &rest
			}
		}
		if err := asked.Scan(places...); err != nil {
			return "", err
		}
		// A group without a value for a key is in the table and not in the series: ClickHouse finds no NULL in a set.
		group := make([]string, 0, len(values))
		for _, value := range values {
			if value != nil {
				group = append(group, *value)
			}
		}
		if len(group) == len(values) {
			groups = append(groups, group)
		}
	}
	if err := asked.Err(); err != nil {
		return "", err
	}
	return amongst(p.keys, groups), nil
}

// amongst is the condition that a row's keys are one of the groups.
func amongst(keys []groupKey, groups [][]string) string {
	if len(groups) == 0 {
		return "false"
	}
	conds := make([]string, 0, len(keys)+1)
	for i, key := range keys {
		seen := map[string]bool{}
		var values []string
		for _, group := range groups {
			if !seen[group[i]] {
				seen[group[i]] = true
				values = append(values, group[i])
			}
		}
		conds = append(conds, fmt.Sprintf("%s in (%s)", key.SQL, Strs(values)))
	}
	if len(keys) > 1 {
		// The lists hold for each key alone; which of them go together is said once more, as one text a group.
		together := make([]string, len(groups))
		for i, group := range groups {
			together[i] = strings.Join(group, "\x1f")
		}
		texts := make([]string, len(keys))
		for i, key := range keys {
			texts[i] = key.SQL
		}
		conds = append(conds, fmt.Sprintf("(%s) in (%s)", strings.Join(texts, " || chr(31) || "), Strs(together)))
	}
	return strings.Join(conds, " and ")
}

// Buckets gives the bounds of the bucket that a value falls in, as querybuilder.RenderHeatmapBucketExprs does for
// ClickHouse.
func Buckets(bucketing qbtypes.HeatmapBucketing, value string) (least, most string) {
	inf := math.Inf(1)
	if bucketing.Kind == qbtypes.BucketsKindLinear {
		highest, buckets := Double(bucketing.MaxValue), Double(float64(bucketing.NumBuckets))
		index := fmt.Sprintf("least(greatest(ceil(%s * %s / %s), 1.0), %s)", value, buckets, highest, buckets)
		return fmt.Sprintf("case when %[1]s <= 0 then %[2]s when %[1]s > %[3]s then %[3]s else (%[4]s - 1.0) * %[3]s / %[5]s end", value, Double(-inf), highest, index, buckets),
			fmt.Sprintf("case when %[1]s <= 0 then 0.0 when %[1]s > %[2]s then %[3]s else %[4]s * %[2]s / %[5]s end", value, highest, Double(inf), index, buckets)
	}
	doubling := Double(math.Exp2(qbtypes.MaxLogScale))
	lowest, highest := Double(qbtypes.MinLogUpperBound), Double(qbtypes.MaxLogUpperBound)
	return fmt.Sprintf("case when %[1]s <= 0 then %[2]s when %[1]s <= %[3]s then 0.0 when %[1]s > %[4]s then %[4]s else power(2.0, (ceil(log2(%[1]s) * %[5]s) - 1.0) / %[5]s) end", value, Double(-inf), lowest, highest, doubling),
		fmt.Sprintf("case when %[1]s <= 0 then 0.0 when %[1]s <= %[2]s then %[2]s when %[1]s > %[3]s then %[4]s else power(2.0, ceil(log2(%[1]s) * %[5]s) / %[5]s) end", value, lowest, highest, Double(inf), doubling)
}
