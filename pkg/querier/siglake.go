package querier

import (
	"context"
	"fmt"
	"time"

	"github.com/SigNoz/signoz/pkg/errors"
	siglakestore "github.com/SigNoz/signoz/pkg/siglake/store"
)

// collectInSiglake is Collect over Siglake's tables. Of metrics it counts the points as they were sent, where SigNoz's
// tables have a histogram's as many.
func (q *querier) collectInSiglake(ctx context.Context, asks siglakestore.Store) map[string]any {
	stats := map[string]any{}
	for _, signal := range []string{"traces", "logs", "metrics"} {
		count, last, err := counted(ctx, asks, signal)
		if err != nil {
			q.logger.DebugContext(ctx, "failed to collect stats of "+signal, errors.Attr(err))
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
