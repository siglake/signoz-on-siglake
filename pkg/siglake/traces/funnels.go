package traces

import (
	"context"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/query-service/constants"
	v3 "github.com/SigNoz/signoz/pkg/query-service/model/v3"
	"github.com/SigNoz/signoz/pkg/query-service/utils"
	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	"github.com/SigNoz/signoz/pkg/siglake/store"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
	"github.com/SigNoz/signoz/pkg/types/tracefunneltypes"
)

// Funnel is a question about traces that go through steps: spans of a service and a name, one after the other.
type Funnel struct {
	Steps      []*tracefunneltypes.FunnelStep
	Start, End int64 // nanoseconds, both included
	// From and To are two of the steps, counted from 1, for the questions about what is between them.
	From, To int64
}

// Rows are an answer in the form of the funnels' pages.
type Rows = []*v3.Row

func row(values map[string]any) *v3.Row { return &v3.Row{Data: values} }

// step is a step made SQL. Its time is of its first span in the trace.
type step struct {
	is, meets, at, wrong string
}

func (f Funnel) steps(given []*tracefunneltypes.FunnelStep, ends func(pointer string) bool) ([]step, error) {
	steps := make([]step, len(given))
	for i, one := range given {
		is := fmt.Sprintf("service_name = %s and span_name = %s", sqlgen.Str(one.ServiceName), sqlgen.Str(one.SpanName))
		meets := is
		if one.HasErrors {
			meets += " and status_code = 2"
		}
		conds, err := filtered(one.Filters)
		if err != nil {
			return nil, err
		}
		for _, cond := range conds {
			meets += " and " + cond
		}
		at := fmt.Sprintf("min(timestamp_ns) filter (where %s)", is)
		if ends(one.LatencyPointer) {
			at += fmt.Sprintf(" + min(duration_ns) filter (where %s)", is)
		}
		// Any of the step's spans says whether the step went wrong; to ClickHouse it is the first it reads, and those
		// without an error are before the others.
		steps[i] = step{is: is, meets: meets, at: at, wrong: fmt.Sprintf("coalesce(bool_and(status_code = 2) filter (where %s), false)", is)}
	}
	return steps, nil
}

// through is a row for each trace with a span of any of the steps: the steps' times t1, t2, ... and whether they went
// wrong e1, e2, ...
func (f Funnel) through(asks store.Store, steps []step) string {
	columns := []string{Columns["trace_id"].SQL + " as id", "count(*) as n"}
	meets := make([]string, len(steps))
	for i, one := range steps {
		columns = append(columns, fmt.Sprintf("%s as t%d", one.at, i+1), fmt.Sprintf("%s as e%d", one.wrong, i+1))
		meets[i] = "(" + one.meets + ")"
	}
	return fmt.Sprintf("(select %s from %s where %s and (%s) group by trace_id)", strings.Join(columns, ", "), asks.Table("traces"),
		strings.Join(sqlgen.Between(uint64(max(f.Start, 0)), uint64(max(f.End, 0))+1), " and "), strings.Join(meets, " or "))
}

// inOrderFrom is the condition that the steps from one to another came one after the other.
func inOrderFrom(from, to int) string {
	var conds []string
	for i := from; i < to; i++ {
		conds = append(conds, fmt.Sprintf("t%d > t%d", i+1, i))
	}
	return strings.Join(conds, " and ")
}

func never(string) bool          { return false }
func end(pointer string) bool    { return pointer == "end" }
func anyEnd(pointer string) bool { return strings.EqualFold(pointer, "end") }

// Validate names five traces that begin the funnel.
func (f Funnel) Validate(ctx context.Context, asks store.Store) (Rows, error) {
	steps, err := f.steps(f.Steps, never)
	if err != nil {
		return nil, err
	}
	asked, err := asks.Ask(ctx, fmt.Sprintf("select id from %s where t1 is not null order by t1, id limit 5", f.through(asks, steps)))
	if err != nil {
		return nil, err
	}
	defer asked.Close()
	var rows Rows
	for asked.Next() {
		var id string
		if err := asked.Scan(&id); err != nil {
			return nil, err
		}
		rows = append(rows, row(map[string]any{"trace_id": id}))
	}
	return rows, asked.Err()
}

// between counts the traces at a step and at a later one that they came to in order, with the time between the two.
type between struct {
	first, last, wrongFirst, wrongLast uint64
	average, latency                   *float64
}

// rates is the answer about the way from one step to another.
func (f Funnel) rates(b between, wrong uint64) *v3.Row {
	var conversion any
	if b.first > 0 {
		conversion = math.RoundToEven(float64(b.last)*100/float64(b.first)*100) / 100
	}
	return row(map[string]any{"conversion_rate": conversion, "avg_rate": float64(b.last) / (float64(f.End-f.Start) / float64(time.Second)), "errors": wrong, "avg_duration": b.average, "latency": b.latency})
}

func (f Funnel) one(ctx context.Context, asks store.Store, sql string, places ...any) error {
	asked, err := asks.Ask(ctx, sql)
	if err != nil {
		return err
	}
	defer asked.Close()
	if asked.Next() {
		if err := asked.Scan(places...); err != nil {
			return err
		}
	}
	return asked.Err()
}

func took(from, to int) string { return fmt.Sprintf("cast(t%d - t%d as double) / 1e6", to, from) }

// Overview is the way from the first step to the last.
func (f Funnel) Overview(ctx context.Context, asks store.Store) (Rows, error) {
	steps, err := f.steps(f.Steps, anyEnd)
	if err != nil {
		return nil, err
	}
	n := len(steps)
	if n == 0 {
		return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "a funnel without steps")
	}
	columns := []string{"count(*)"}
	var b between
	places := []any{&b.first}
	wrong := make([]uint64, n)
	for i := range steps {
		columns = append(columns, fmt.Sprintf("count(*) filter (where e%d)", i+1))
		places = append(places, &wrong[i])
	}
	if n > 1 {
		through := fmt.Sprintf(" filter (where %s)", inOrderFrom(1, n))
		columns = append(columns, "count(*)"+through, fmt.Sprintf("avg(%s)%s", took(1, n), through), sqlgen.Percentile("0.99", took(1, n), through))
		places = append(places, &b.last, &b.average, &b.latency)
	}
	if err := f.one(ctx, asks, fmt.Sprintf("select %s from %s where t1 is not null", strings.Join(columns, ", "), f.through(asks, steps)), places...); err != nil {
		return nil, err
	}
	most := uint64(0)
	for _, count := range wrong {
		most = max(most, count)
	}
	if n == 1 {
		b.last = b.first
	}
	answer := f.rates(b, most)
	if b.first == 0 {
		answer.Data["conversion_rate"] = 0.0
	}
	return Rows{answer}, nil
}

// Counts are the traces that came to each step in order, and those of them where the step went wrong.
func (f Funnel) Counts(ctx context.Context, asks store.Store) (Rows, error) {
	steps, err := f.steps(f.Steps, never)
	if err != nil {
		return nil, err
	}
	if len(steps) == 0 {
		return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "a funnel without steps")
	}
	var columns []string
	var places []any
	counts := make([][2]uint64, len(steps))
	for i := range steps {
		in, and := "true", fmt.Sprintf("e%d", i+1)
		if i > 0 {
			in = inOrderFrom(1, i+1)
		}
		columns = append(columns, fmt.Sprintf("count(*) filter (where %s)", in), fmt.Sprintf("count(*) filter (where %s and %s)", in, and))
		places = append(places, &counts[i][0], &counts[i][1])
	}
	if err := f.one(ctx, asks, fmt.Sprintf("select %s from %s where t1 is not null", strings.Join(columns, ", "), f.through(asks, steps)), places...); err != nil {
		return nil, err
	}
	values := map[string]any{}
	for i, count := range counts {
		values[fmt.Sprintf("total_s%d_spans", i+1)], values[fmt.Sprintf("total_s%d_errored_spans", i+1)] = count[0], count[1]
	}
	return Rows{row(values)}, nil
}

// StepOverview is the way from one step to a later one.
func (f Funnel) StepOverview(ctx context.Context, asks store.Store) (Rows, error) {
	if f.From < 1 || f.To < 1 || f.From > int64(len(f.Steps)) || f.To > int64(len(f.Steps)) || f.From >= f.To {
		return Rows{row(map[string]any{"conversion_rate": 0, "avg_rate": 0, "errors": 0, "avg_duration": 0, "latency": 0})}, nil
	}
	steps, err := f.steps(f.Steps, end)
	if err != nil {
		return nil, err
	}
	from, to := int(f.From), int(f.To)
	level := map[string]string{"p90": "0.9", "p95": "0.95"}[strings.ToLower(f.Steps[to-1].LatencyType)]
	if level == "" {
		level = "0.99"
	}
	through := fmt.Sprintf(" filter (where %s)", inOrderFrom(from, to))
	var b between
	if err := f.one(ctx, asks, fmt.Sprintf("select count(*), count(*)%s, count(*) filter (where e%d), count(*) filter (where e%d), avg(%s)%s, %s from %s where t%d is not null",
		through, from, to, took(from, to), through, sqlgen.Percentile(level, took(from, to), through), f.through(asks, steps), from),
		&b.first, &b.last, &b.wrongFirst, &b.wrongLast, &b.average, &b.latency); err != nil {
		return nil, err
	}
	return Rows{f.rates(b, max(b.wrongFirst, b.wrongLast))}, nil
}

// Slowest names the five traces that took longest from one step to another, of all or of those where one of the two
// went wrong.
func (f Funnel) Slowest(ctx context.Context, asks store.Store, wrong bool) (Rows, error) {
	from, to := 0, 1
	if f.From != f.To {
		from, to = int(f.From)-1, int(f.To)-1
	}
	if min(from, to) < 0 || max(from, to) >= len(f.Steps) {
		return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "the funnel has %d steps", len(f.Steps))
	}
	first, last := *f.Steps[from], *f.Steps[to]
	if f.From == f.To {
		first.HasErrors, last.HasErrors = false, false
	}
	steps, err := f.steps([]*tracefunneltypes.FunnelStep{&first, &last}, end)
	if err != nil {
		return nil, err
	}
	cond := "t2 > t1"
	if wrong {
		cond += " and (e1 or e2)"
	}
	asked, err := asks.Ask(ctx, fmt.Sprintf("select id, %s as took, n from %s where %s order by took desc, id limit 5", took(1, 2), f.through(asks, steps), cond))
	if err != nil {
		return nil, err
	}
	defer asked.Close()
	var rows Rows
	for asked.Next() {
		var id string
		var duration float64
		var spans uint64
		if err := asked.Scan(&id, &duration, &spans); err != nil {
			return nil, err
		}
		rows = append(rows, row(map[string]any{"trace_id": id, "duration_ms": duration, "span_count": spans}))
	}
	return rows, asked.Err()
}

var olderOperators = map[v3.FilterOperator]qbtypes.FilterOperator{
	v3.FilterOperatorIn: qbtypes.FilterOperatorIn, v3.FilterOperatorNotIn: qbtypes.FilterOperatorNotIn,
	v3.FilterOperatorEqual: qbtypes.FilterOperatorEqual, v3.FilterOperatorNotEqual: qbtypes.FilterOperatorNotEqual,
	v3.FilterOperatorLessThan: qbtypes.FilterOperatorLessThan, v3.FilterOperatorLessThanOrEq: qbtypes.FilterOperatorLessThanOrEq,
	v3.FilterOperatorGreaterThan: qbtypes.FilterOperatorGreaterThan, v3.FilterOperatorGreaterThanOrEq: qbtypes.FilterOperatorGreaterThanOrEq,
	v3.FilterOperatorLike: qbtypes.FilterOperatorILike, v3.FilterOperatorNotLike: qbtypes.FilterOperatorNotILike,
	v3.FilterOperatorILike: qbtypes.FilterOperatorILike, v3.FilterOperatorNotILike: qbtypes.FilterOperatorNotILike,
	v3.FilterOperatorContains: qbtypes.FilterOperatorContains, v3.FilterOperatorNotContains: qbtypes.FilterOperatorNotContains,
	v3.FilterOperatorRegex: qbtypes.FilterOperatorRegexp, v3.FilterOperatorNotRegex: qbtypes.FilterOperatorNotRegexp,
	v3.FilterOperatorExists: qbtypes.FilterOperatorExists, v3.FilterOperatorNotExists: qbtypes.FilterOperatorNotExists,
}

// filtered are the conditions of a filter in the form it had before SigNoz's filter language.
func filtered(filter *v3.FilterSet) ([]string, error) {
	if filter == nil {
		return nil, nil
	}
	var conds []string
	for _, item := range filter.Items {
		op, ok := olderOperators[v3.FilterOperator(strings.ToLower(strings.TrimSpace(string(item.Operator))))]
		if !ok {
			return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "unsupported operator %s", item.Operator)
		}
		key := telemetrytypes.TelemetryFieldKey{Name: item.Key.Key, Signal: telemetrytypes.SignalTraces, FieldContext: telemetrytypes.FieldContextAttribute, FieldDataType: telemetrytypes.FieldDataTypeString}
		switch item.Key.DataType {
		case v3.AttributeKeyDataTypeInt64, v3.AttributeKeyDataTypeFloat64:
			key.FieldDataType = telemetrytypes.FieldDataTypeNumber
		case v3.AttributeKeyDataTypeBool:
			key.FieldDataType = telemetrytypes.FieldDataTypeBool
		}
		if _, static := constants.StaticFieldsTraces[item.Key.Key]; static {
			key.FieldContext = telemetrytypes.FieldContextSpan
		} else if item.Key.Type == v3.AttributeKeyTypeResource {
			key.FieldContext = telemetrytypes.FieldContextResource
		}
		column, err := Source{}.Column(qbtypes.QueryInfo{}, &key)
		if err != nil {
			return nil, sqlgen.Unsupportedf("a funnel's filter by %q", item.Key.Key)
		}
		value := item.Value
		if op != qbtypes.FilterOperatorExists && op != qbtypes.FilterOperatorNotExists {
			if value, err = utils.ValidateAndCastValue(value, item.Key.DataType); err != nil {
				return nil, errors.WrapInvalidInputf(err, errors.CodeInvalidInput, "invalid value for key %s", item.Key.Key)
			}
		}
		cond, err := sqlgen.Condition(column, op, value, false)
		if err != nil {
			return nil, err
		}
		conds = append(conds, cond)
	}
	return conds, nil
}
