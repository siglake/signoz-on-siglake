package logs

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	"github.com/SigNoz/signoz/pkg/siglake/store"
)

// Newest is the last record since a time that has an attribute of the value: its time in milliseconds and what its
// resource is. The time is 0 when there is none.
func Newest(ctx context.Context, asks store.Store, attribute, value string, since time.Time) (at int64, from map[string]string, err error) {
	conds := append(sqlgen.Between(uint64(since.UnixNano()), uint64(time.Now().UnixNano())), fmt.Sprintf("%s = %s", own.Text(attribute).SQL, sqlgen.Str(value)))
	sql := fmt.Sprintf("select timestamp_ns / 1000000, %s from %s where %s order by timestamp_ns desc limit 1", strings.Join(resource.Maps(), ", "), asks.Table("logs"), strings.Join(conds, " and "))
	asked, err := asks.ClickhouseDB().Query(ctx, sqlgen.Seal(sql, []sqlgen.Out{{Name: "at"}, {Name: "from", As: sqlgen.AsTexts, From: 4}}))
	if err != nil {
		return 0, nil, err
	}
	defer asked.Close()
	if asked.Next() {
		if err := asked.Scan(&at, &from); err != nil {
			return 0, nil, err
		}
	}
	return at, from, asked.Err()
}
