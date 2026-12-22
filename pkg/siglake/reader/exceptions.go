package reader

import (
	"cmp"
	"context"
	"crypto/md5" //nolint:gosec // SigNoz's name of a group of exceptions, not a secret
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/SigNoz/signoz/pkg/flagger"
	"github.com/SigNoz/signoz/pkg/query-service/constants"
	"github.com/SigNoz/signoz/pkg/query-service/model"
	"github.com/SigNoz/signoz/pkg/semconv"
	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	"github.com/SigNoz/signoz/pkg/siglake/traces"
	"github.com/SigNoz/signoz/pkg/types/featuretypes"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
	"github.com/SigNoz/signoz/pkg/valuer"
)

// SigNoz's collector writes a row for each exception it finds among the events of a span. Here they are found among
// the events when they are asked for.

// beforeEvent and afterEvent are how far from an event its span is taken to start: an event comes after the start of
// its span as a rule, and a span may have been going on for long.
const beforeEvent, afterEvent = 6 * time.Hour, time.Minute

// exceptions is SQL for the exceptions of a time, as a table to ask: the last time is included.
func (r *reader) exceptions(start, end time.Time, conds []string) string {
	of := func(name string) string { return fmt.Sprintf("coalesce(e['attributes'][%s], '')", sqlgen.Str(name)) }
	within := append(sqlgen.Between(uint64(max(start.Add(-beforeEvent).UnixNano(), 0)), uint64(end.Add(afterEvent).UnixNano())), "cardinality(events) > 0")
	return fmt.Sprintf(`(select service, trace, span, e['time_ns'] as at, %s as kind, %s as said, %s as stack, %s as escaped
from (select service_name as service, %s as trace, %s as span, unnest(events) as e from %s where %s)
where (e['name'] = 'exception' or e['name'] like '%%.exception') and e['time_ns'] >= %d and e['time_ns'] <= %d)`,
		of("exception.type"), of("exception.message"), of("exception.stacktrace"), of("exception.escaped"),
		traces.Columns["trace_id"].SQL, traces.Columns["span_id"].SQL, r.spansTable(), strings.Join(append(within, conds...), " and "), start.UnixNano(), end.UnixNano())
}

func groupOf(service, kind, said string) string {
	sum := md5.Sum([]byte(service + kind + said)) //nolint:gosec // as above
	return hex.EncodeToString(sum[:])
}

// tagsOf are the conditions of the tags of the exceptions' page: on the resource, which is all that SigNoz keeps with
// an exception. With families an attribute of several names is one: the first of them that has a value.
func tagsOf(tags []model.TagQueryParam, families bool) ([]string, *model.ApiError) {
	var conds []string
	for _, tag := range tags {
		if len(tag.StringValues) == 0 && len(tag.NumberValues) == 0 && len(tag.BoolValues) == 0 {
			continue
		}
		if tag.TagType != model.ResourceAttributeTagType || len(tag.StringValues) == 0 {
			return nil, refused("exceptions by something else than an attribute of the resource")
		}
		names := []string{tag.Key}
		if families {
			names = semconv.Members(semconv.KindAttribute, telemetrytypes.FieldKeySelector{Name: tag.Key, Signal: telemetrytypes.SignalTraces, FieldContext: telemetrytypes.FieldContextResource})
		}
		family := len(names) > 1
		values, there := make([]string, len(names)), make([]string, len(names))
		for i, name := range names {
			attribute := sqlgen.Attributes("resource_attributes").Any(name)
			values[i], there[i] = attribute.Texted(), attribute.Exists()
			if family {
				values[i] = "nullif(" + values[i] + ", '')"
			}
		}
		text := "coalesce(" + strings.Join(values, ", ") + ", '')"
		each := make([]string, len(tag.StringValues))
		negated := false
		for i, value := range tag.StringValues {
			switch tag.Operator {
			case model.InOperator, model.NotInOperator, model.EqualOperator:
				each[i] = fmt.Sprintf("%s = %s", text, sqlgen.Str(value))
				negated = tag.Operator == model.NotInOperator
			case model.NotEqualOperator:
				// SigNoz has none of the values for a family, and not all of them for a single name.
				if negated = family; family {
					each[i] = fmt.Sprintf("%s = %s", text, sqlgen.Str(value))
				} else {
					each[i] = fmt.Sprintf("%s <> %s", text, sqlgen.Str(value))
				}
			case model.LessThanOperator, model.GreaterThanOperator, model.LessThanEqualOperator, model.GreaterThanEqualOperator:
				sign := map[model.Operator]string{model.LessThanOperator: "<", model.GreaterThanOperator: ">", model.LessThanEqualOperator: "<=", model.GreaterThanEqualOperator: ">="}[tag.Operator]
				each[i] = fmt.Sprintf("%s %s %s", text, sign, sqlgen.Str(value))
			case model.ContainsOperator, model.NotContainsOperator, model.StartsWithOperator, model.NotStartsWithOperator:
				// SigNoz looks for a beginning anywhere in the text.
				each[i] = fmt.Sprintf("%s ilike %s", text, sqlgen.Str("%"+value+"%"))
				negated = tag.Operator == model.NotContainsOperator || tag.Operator == model.NotStartsWithOperator
			case model.ExistsOperator, model.NotExistsOperator:
				each[i] = strings.Join(there, " or ")
				negated = tag.Operator == model.NotExistsOperator
			default:
				return nil, failed(fmt.Errorf("filter operator %s not supported", tag.Operator))
			}
		}
		cond := "(" + strings.Join(each, " or ") + ")"
		if negated {
			cond = "not coalesce(" + cond + ", false)"
		}
		conds = append(conds, cond)
	}
	return conds, nil
}

func (r *reader) found(ctx context.Context, orgID valuer.UUID, start, end time.Time, service, kind string, tags []model.TagQueryParam) (string, *model.ApiError) {
	conds, apiErr := tagsOf(tags, r.flagger.BooleanOrEmpty(ctx, flagger.FeatureResolveSemconvFamilies, featuretypes.NewFlaggerEvaluationContext(orgID)))
	if apiErr != nil {
		return "", apiErr
	}
	from := r.exceptions(start, end, conds)
	var where []string
	if service != "" {
		where = append(where, "service ilike "+sqlgen.Str("%"+service+"%"))
	}
	if kind != "" {
		where = append(where, "kind ilike "+sqlgen.Str("%"+kind+"%"))
	}
	if len(where) > 0 {
		from += " where " + strings.Join(where, " and ")
	}
	return from, nil
}

func (r *reader) ListErrors(ctx context.Context, orgID valuer.UUID, params *model.ListErrorsParams) (*[]model.Error, *model.ApiError) {
	from, apiErr := r.found(ctx, orgID, *params.Start, *params.End, params.ServiceName, params.ExceptionType, params.Tags)
	if apiErr != nil {
		return nil, apiErr
	}
	order := map[string]string{"exceptionType": "kind", "exceptionCount": "n", "firstSeen": "first", "lastSeen": "last", "serviceName": "service"}[params.OrderParam]
	switch {
	case order == "":
		order = "service, kind, said"
	case params.Order == constants.Descending:
		order += " desc, service, kind, said"
	default:
		order += " asc, service, kind, said"
	}
	rest := ""
	if params.Limit > 0 {
		rest += fmt.Sprintf(" limit %d", params.Limit)
	}
	if params.Offset > 0 {
		rest += fmt.Sprintf(" offset %d", params.Offset)
	}
	asked, err := r.asks.Ask(ctx, fmt.Sprintf("select service, kind, said, count(*) as n, min(at) as first, max(at) as last from %s group by service, kind, said order by %s%s", from, order, rest))
	if err != nil {
		return nil, failed(err)
	}
	defer asked.Close()
	var groups []model.Error // none are null, as with SigNoz's own
	for asked.Next() {
		var group model.Error
		var first, last int64
		if err := asked.Scan(&group.ServiceName, &group.ExceptionType, &group.ExceptionMsg, &group.ExceptionCount, &first, &last); err != nil {
			return nil, failed(err)
		}
		group.FirstSeen, group.LastSeen = time.Unix(0, first).UTC(), time.Unix(0, last).UTC()
		group.GroupID = groupOf(group.ServiceName, group.ExceptionType, group.ExceptionMsg)
		groups = append(groups, group)
	}
	if err := asked.Err(); err != nil {
		return nil, failed(err)
	}
	return &groups, nil
}

func (r *reader) CountErrors(ctx context.Context, orgID valuer.UUID, params *model.CountErrorsParams) (uint64, *model.ApiError) {
	from, apiErr := r.found(ctx, orgID, *params.Start, *params.End, params.ServiceName, params.ExceptionType, params.Tags)
	if apiErr != nil {
		return 0, apiErr
	}
	asked, err := r.asks.Ask(ctx, "select count(distinct service || chr(31) || kind || chr(31) || said) from "+from)
	if err != nil {
		return 0, failed(err)
	}
	defer asked.Close()
	var count uint64
	if asked.Next() {
		if err := asked.Scan(&count); err != nil {
			return 0, failed(err)
		}
	}
	if err := asked.Err(); err != nil {
		return 0, failed(err)
	}
	return count, nil
}

// read gives the exceptions of the SQL. The id of one is made of all that it is, so that it is the same each time:
// SigNoz's collector gives each a chance one.
func (r *reader) read(ctx context.Context, from string) ([]model.ErrorWithSpan, *model.ApiError) {
	asked, err := r.asks.Ask(ctx, "select service, trace, span, at, kind, said, stack, escaped from "+from)
	if err != nil {
		return nil, failed(err)
	}
	defer asked.Close()
	var each []model.ErrorWithSpan
	for asked.Next() {
		var one model.ErrorWithSpan
		var at int64
		var escaped string
		if err := asked.Scan(&one.ServiceName, &one.TraceID, &one.SpanID, &at, &one.ExceptionType, &one.ExceptionMsg, &one.ExceptionStacktrace, &escaped); err != nil {
			return nil, failed(err)
		}
		one.Timestamp, one.ExceptionEscaped = time.Unix(0, at).UTC(), strings.EqualFold(escaped, "true")
		one.GroupID = groupOf(one.ServiceName, one.ExceptionType, one.ExceptionMsg)
		one.ErrorID = groupOf(one.TraceID+one.SpanID, fmt.Sprint(at), one.ExceptionType+one.ExceptionMsg+one.ExceptionStacktrace)
		each = append(each, one)
	}
	if err := asked.Err(); err != nil {
		return nil, failed(err)
	}
	slices.SortFunc(each, func(a, b model.ErrorWithSpan) int {
		return cmp.Or(a.Timestamp.Compare(b.Timestamp), cmp.Compare(a.ErrorID, b.ErrorID))
	})
	return each, nil
}

var errNoException = &model.ApiError{Typ: model.ErrorNotFound, Err: fmt.Errorf("Error/Exception not found")} //nolint:staticcheck // SigNoz's words

// at finds the exception of a group at a time, the one of an id or the first.
func (r *reader) at(ctx context.Context, params *model.GetErrorParams, id string) (*model.ErrorWithSpan, *model.ApiError) {
	each, apiErr := r.read(ctx, r.exceptions(*params.Timestamp, *params.Timestamp, nil))
	if apiErr != nil {
		return nil, apiErr
	}
	for i := range each {
		if each[i].GroupID == params.GroupID && (id == "" || each[i].ErrorID == id) {
			return &each[i], nil
		}
	}
	return nil, errNoException
}

var errNoID = &model.ApiError{Typ: model.ErrorBadData, Err: fmt.Errorf("ErrorID missing from params")} //nolint:staticcheck // SigNoz's words

func (r *reader) GetErrorFromErrorID(ctx context.Context, params *model.GetErrorParams) (*model.ErrorWithSpan, *model.ApiError) {
	if params.ErrorID == "" {
		return nil, errNoID
	}
	return r.at(ctx, params, params.ErrorID)
}

func (r *reader) GetErrorFromGroupID(ctx context.Context, params *model.GetErrorParams) (*model.ErrorWithSpan, *model.ApiError) {
	return r.at(ctx, params, "")
}

// around is how far before and after an exception the next of its group is looked for.
const around = 30 * 24 * time.Hour

func (r *reader) GetNextPrevErrorIDs(ctx context.Context, params *model.GetErrorParams) (*model.NextPrevErrorIDs, *model.ApiError) {
	if params.ErrorID == "" {
		return nil, errNoID
	}
	both := &model.NextPrevErrorIDs{GroupID: params.GroupID}
	this, apiErr := r.at(ctx, params, "")
	if apiErr == errNoException {
		return both, nil
	}
	if apiErr != nil {
		return nil, apiErr
	}
	group := fmt.Sprintf(" where service = %s and kind = %s and said = %s", sqlgen.Str(this.ServiceName), sqlgen.Str(this.ExceptionType), sqlgen.Str(this.ExceptionMsg))
	at := *params.Timestamp
	// beside is the exception of the group next to this one, on the side that later says: of those at one time by their
	// ids. The first other time is asked for before its exceptions are.
	beside := func(later bool) (string, time.Time, *model.ApiError) {
		same, apiErr := r.read(ctx, r.exceptions(at, at, nil)+group)
		if apiErr != nil {
			return "", time.Time{}, apiErr
		}
		if !later {
			slices.Reverse(same)
		}
		others := 0
		for _, one := range same {
			if one.ErrorID != params.ErrorID {
				others++
			}
			if (later && one.ErrorID > params.ErrorID) || (!later && one.ErrorID < params.ErrorID) {
				return one.ErrorID, one.Timestamp, nil
			}
		}
		which, from, to, past := "min", at, at.Add(around), "at > "
		if !later {
			which, from, to, past = "max", at.Add(-around), at, "at < "
		}
		asked, err := r.asks.Ask(ctx, fmt.Sprintf("select coalesce(%s(at), 0) from %s%s and %s%d", which, r.exceptions(from, to, nil), group, past, at.UnixNano()))
		if err != nil {
			return "", time.Time{}, failed(err)
		}
		defer asked.Close()
		var other int64
		if asked.Next() {
			if err := asked.Scan(&other); err != nil {
				return "", time.Time{}, failed(err)
			}
		}
		if err := asked.Err(); err != nil {
			return "", time.Time{}, failed(err)
		}
		if other == 0 {
			if others == 1 {
				// SigNoz gives the one other exception there is on both sides.
				for _, one := range same {
					if one.ErrorID != params.ErrorID {
						return one.ErrorID, one.Timestamp, nil
					}
				}
			}
			return "", time.Time{}, nil
		}
		then := time.Unix(0, other)
		next, apiErr := r.read(ctx, r.exceptions(then, then, nil)+group)
		if apiErr != nil || len(next) == 0 {
			return "", time.Time{}, apiErr
		}
		one := next[0]
		if !later {
			one = next[len(next)-1]
		}
		return one.ErrorID, one.Timestamp, nil
	}
	if both.NextErrorID, both.NextTimestamp, apiErr = beside(true); apiErr != nil {
		return nil, apiErr
	}
	if both.PrevErrorID, both.PrevTimestamp, apiErr = beside(false); apiErr != nil {
		return nil, apiErr
	}
	return both, nil
}
