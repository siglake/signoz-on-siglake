package querier

import (
	"context"
	"crypto/sha256"
	"fmt"
	"log/slog"
	"math"
	"regexp"
	"slices"
	"time"

	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/siglake/chsql"
	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	siglakestore "github.com/SigNoz/signoz/pkg/siglake/store"
	"github.com/SigNoz/signoz/pkg/telemetrystore"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
)

// since is when the labels of series are looked for from where the question does not say: as far back as the names of the
// fork's other menus are, or at the beginning of what is looked at, in nanoseconds, where that is earlier. It is the start of
// an hour, so that a question asked again a moment later has the same words.
func since(asks siglakestore.Store, start uint64) time.Time {
	back := asks.Keeping().Lookback
	if back <= 0 {
		return time.Time{}
	}
	at := time.Now().Add(-back)
	if begins := time.Unix(0, int64(start)); start > 0 && begins.Before(at) {
		at = begins
	}
	return at.Truncate(time.Hour)
}

// variableValuesInSiglake gives an answer again for as long as the names of the other menus are kept, unless it was
// nothing.
func (q *querier) variableValuesInSiglake(ctx context.Context, asks siglakestore.Store, statement string, variables map[string]any) (*qbtypes.VariableValuesResponse, error) {
	// The page of a dashboard sends its range among the variables.
	start, _ := variables["start_timestamp_ms"].(float64)
	from := since(asks, uint64(math.Max(start, 0)*1e6))
	kept := asks.Shared("values of variables", func() any {
		return &siglakestore.Told[*qbtypes.VariableValuesResponse]{Keeping: asks.Keeping(), Size: sizeOf}
	}).(*siglakestore.Told[*qbtypes.VariableValuesResponse])
	return kept.Of(fmt.Sprintf("%d %s", from.Unix(), statement), func() (*qbtypes.VariableValuesResponse, bool, error) {
		query, err := chsql.Translate(asks, statement, from)
		if err != nil {
			return nil, false, err
		}
		answer, err := q.variableValues(ctx, query)
		return answer, err == nil && len(answer.VariableValues) > 0, err
	})
}

// readerSaid is true of an error in which Siglake's reader says why it did not answer: that the question is too long a chain,
// or needs more memory than there is. Whoever asked can do something about that, which a fault within is not.
func readerSaid(store telemetrystore.TelemetryStore, err error) bool {
	_, inSiglake := siglakestore.Of(store)
	return inSiglake && !errors.Ast(err, errors.TypeInternal)
}

// sizeOf is about how many bytes the values take.
func sizeOf(answer *qbtypes.VariableValuesResponse) int {
	size := 0
	for _, value := range answer.VariableValues {
		text, _ := value.(string)
		size += len(text) + 32
	}
	return size
}

// inSiglake is a question that is made SQL with the names that the records are known to have.
type inSiglake interface {
	keptAs(ctx context.Context) (as qbtypes.Query, ok bool)
}

// moments are the times in a statement, in milliseconds and in nanoseconds.
var moments = regexp.MustCompile(`\d{13,}`)

// keptAs gives a question as its answers are kept, false where they are not. ClickHouse is told of a name with the first record
// that has it. Here it is found a while after a record that came late, and that it is the resource's too, or was sent as
// another type, perhaps never where a record is older than what was read. An answer is therefore kept for the statement that
// the names make of the question now, whose times are the answer's own: when more is known of them it is another, and the
// question is asked anew. With names that are still being read nothing is kept, nor is anything kept given.
func (q *builderQuery[T]) keptAs(ctx context.Context) (qbtypes.Query, bool) {
	if _, ok := siglakestore.Of(q.telemetryStore); !ok {
		return q, true
	}
	statement, err := q.Statement(siglakestore.Glance(ctx))
	if err != nil || slices.Contains(statement.Warnings, sqlgen.OlderUnread) {
		return nil, false
	}
	sql, _, ok := sqlgen.Open(statement.Query) // without its seal, which is another each time
	if !ok {
		return nil, false
	}
	as := *q
	as.names = fmt.Sprintf("%x", sha256.Sum256([]byte(moments.ReplaceAllString(sql, ""))))
	return &as, true
}

// AnswerableInSiglake refuses a statement in ClickHouse's SQL that would be refused each time it is asked, when the
// telemetry is in Siglake. It is looked at as if it were asked now, about the last five minutes.
func AnswerableInSiglake(ctx context.Context, telemetryStore telemetrystore.TelemetryStore, query qbtypes.ClickHouseQuery) error {
	if _, ok := siglakestore.Of(telemetryStore); !ok {
		return nil
	}
	now := uint64(time.Now().UnixMilli())
	of := qbtypes.TimeRange{From: now - uint64((5 * time.Minute).Milliseconds()), To: now}
	_, err := newchSQLQuery(slog.New(slog.DiscardHandler), telemetryStore, query, nil, of, qbtypes.RequestTypeTimeSeries, nil, false).Statement(ctx)
	return err
}

// collectInSiglake is Collect over Siglake's tables. Of metrics it counts the points as they were sent, where SigNoz's
// tables have a histogram's as many.
func (q *querier) collectInSiglake(ctx context.Context, asks siglakestore.Store) map[string]any {
	stats := map[string]any{}
	for _, signal := range []string{"traces", "logs", "metrics"} {
		count, last, err := counted(ctx, asks, signal)
		if err != nil {
			q.logger.DebugContext(ctx, "failed to collect stats", slog.String("signal", signal), errors.Attr(err))
			continue
		}
		stats["telemetry."+signal+".count"] = uint64(count)
		if count > 0 {
			seen := time.Unix(0, last)
			if signal == "metrics" { // which are to the second in SigNoz's own words
				seen = seen.Truncate(time.Second)
			}
			stats["telemetry."+signal+".last_observed.time"] = seen.UTC()
			stats["telemetry."+signal+".last_observed.time_unix"] = seen.Unix()
		}
	}
	return stats
}

func counted(ctx context.Context, asks siglakestore.Store, signal string) (count, last int64, err error) {
	asked, err := asks.Ask(ctx, fmt.Sprintf("select count(*), coalesce(max(timestamp_ns), 0) from %s", asks.Table(signal)))
	if err != nil {
		return 0, 0, err
	}
	defer asked.Close()
	if asked.Next() {
		if err := asked.Scan(&count, &last); err != nil {
			return 0, 0, err
		}
	}
	return count, last, asked.Err()
}
