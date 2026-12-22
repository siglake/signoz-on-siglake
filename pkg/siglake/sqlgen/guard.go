package sqlgen

import (
	"context"
	"fmt"
	"strings"

	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/querybuilder"
)

// SearchedRows refuses a filter that looks for a text in every part of a record where there are more records than the
// limit to look through: those of its time that have the resource it names. SigNoz reads that number off ClickHouse's
// plan and has the limit from its settings; 0 is none.
func SearchedRows(ctx context.Context, asks Asker, source Source, from string, start, end uint64, expression string, options FilterOptions, limit int64) error {
	if limit <= 0 {
		return nil
	}
	options.Terms = ResourceTerms
	resource, err := Where(ctx, source, expression, options)
	if err != nil {
		return err
	}
	conds := Between(start, end)
	if resource.SQL != "" {
		conds = append(conds, "("+resource.SQL+")")
	}
	asked, err := asks.Ask(ctx, fmt.Sprintf("select count(*) from %s where %s", from, strings.Join(conds, " and ")))
	if err != nil {
		return err
	}
	defer asked.Close()
	var rows int64
	if asked.Next() {
		if err := asked.Scan(&rows); err != nil {
			return err
		}
	}
	if err := asked.Err(); err != nil || rows <= limit {
		return err
	}
	return errors.NewInvalidInputf(errors.CodeInvalidInput, "This query would scan about %d rows per shard in this range, over the per-shard limit of %d", rows, limit).
		WithSuggestions(querybuilder.SearchWarning, "Narrow the time range or add a more selective filter.")
}
