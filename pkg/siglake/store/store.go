// Package store is SigNoz's telemetry store on Siglake: a connection of the shape SigNoz knows that sends Siglake's
// reader the SQL this program wrote for it and refuses every other text.
package store

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/factory"
	"github.com/SigNoz/signoz/pkg/siglake/client"
	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	"github.com/SigNoz/signoz/pkg/telemetrystore"
	"github.com/SigNoz/signoz/pkg/types/telemetrystoretypes"
)

// Provider is this store's name in `telemetrystore::provider`.
const Provider = "siglake"

// Store is what the packages under pkg/siglake ask through.
type Store interface {
	telemetrystore.TelemetryStore
	telemetrystore.TraceTimes
	// Ask sends a question written by this program and gives its rows.
	Ask(ctx context.Context, sql string) (driver.Rows, error)
	// Table is a table of the workspace this SigNoz shows: logs, traces or metrics.
	Table(name string) string
	// Keeping is how long what is found in the tables is kept.
	Keeping() Keeping
	// Shared gives the one thing of a name that all who ask through this store use, made the first time.
	Shared(name string, make func() any) any
}

type store struct {
	settings  factory.ScopedProviderSettings
	client    *client.Client
	workspace string
	hooks     []telemetrystore.TelemetryStoreHook
	keeping   Keeping
	mu        sync.Mutex
	shared    map[string]any
}

var _ Store = (*store)(nil)
var _ clickhouse.Conn = (*store)(nil)

func NewFactory(hooks ...factory.ProviderFactory[telemetrystore.TelemetryStoreHook, telemetrystore.Config]) factory.ProviderFactory[telemetrystore.TelemetryStore, telemetrystore.Config] {
	return factory.NewProviderFactory(factory.MustNewName(Provider), func(ctx context.Context, settings factory.ProviderSettings, config telemetrystore.Config) (telemetrystore.TelemetryStore, error) {
		asks, err := client.New(client.Config{
			Endpoint:     config.Siglake.Endpoint,
			Token:        config.Siglake.Token,
			MaxIdleConns: config.Connection.MaxIdleConns,
			DialTimeout:  config.Connection.DialTimeout,
		})
		if err != nil {
			return nil, err
		}
		if config.Siglake.Workspace == "" {
			return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "telemetrystore::siglake::workspace names no workspace")
		}
		s := &store{settings: factory.NewScopedProviderSettings(settings, "github.com/SigNoz/signoz/pkg/siglake/store"), client: asks, workspace: config.Siglake.Workspace,
			keeping: Keeping{TTL: config.Siglake.KeysTTL, Lookback: config.Siglake.KeysLookback}, shared: map[string]any{}}
		s.keeping.Logger = s.settings.Logger()
		for _, made := range hooks {
			hook, err := made.New(ctx, settings, config)
			if err != nil {
				return nil, err
			}
			s.hooks = append(s.hooks, hook)
		}
		return s, nil
	})
}

// Of gives the Siglake store behind a telemetry store, false when it is ClickHouse's.
func Of(s telemetrystore.TelemetryStore) (Store, bool) {
	ours, ok := s.(Store)
	return ours, ok
}

func (s *store) Table(name string) string { return s.workspace + "." + name }

func (s *store) Keeping() Keeping { return s.keeping }

func (s *store) Shared(name string, make func() any) any {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.shared[name] == nil {
		s.shared[name] = make()
	}
	return s.shared[name]
}

func (s *store) Ask(ctx context.Context, sql string) (driver.Rows, error) {
	if Glances(ctx) {
		return none{}, nil
	}
	return s.Query(ctx, sqlgen.Seal(sql, nil))
}

var _ telemetrystore.TraceTimes = (*store)(nil)

func (s *store) TraceTimes(ctx context.Context, traceIDs []string) (first, last int64, exists bool, err error) {
	var ids []string
	for _, id := range traceIDs {
		if literal, ok := sqlgen.Hex(id, 16); ok {
			ids = append(ids, literal)
		}
	}
	if len(ids) == 0 {
		return 0, 0, false, nil
	}
	asked, err := s.Ask(ctx, fmt.Sprintf("select min(timestamp_ns), max(timestamp_ns) from %s where trace_id in (%s) having count(*) > 0", s.Table("traces"), strings.Join(ids, ", ")))
	if err != nil {
		return 0, 0, false, err
	}
	defer asked.Close()
	if asked.Next() {
		exists = true
		err = asked.Scan(&first, &last)
	}
	return first, last, exists, errors.Join(err, asked.Err())
}

func (s *store) ClickhouseDB() clickhouse.Conn { return s }

func (s *store) Cluster() string { return "" }

func opened(query string, args []any) (string, []sqlgen.Out, error) {
	sql, shape, ok := sqlgen.Open(query)
	if !ok {
		return "", nil, Foreign(query)
	}
	if len(args) > 0 {
		return "", nil, errors.NewInternalf(client.CodeFailed, "a question to Siglake came with %d arguments", len(args))
	}
	return sql, shape, nil
}

// Foreign refuses SQL that somebody wrote for SigNoz's own tables.
func Foreign(query string) error {
	return sqlgen.Unsupportedf("this SQL is written for ClickHouse, and there is no ClickHouse here: %s", beginning(query))
}

func beginning(query string) string {
	query = strings.Join(strings.Fields(query), " ")
	if len(query) > 120 {
		return query[:120] + "..."
	}
	return query
}

func (s *store) Query(ctx context.Context, query string, args ...any) (driver.Rows, error) {
	sql, shape, err := opened(query, args)
	if err != nil {
		return nil, err
	}
	event := telemetrystore.NewQueryEvent(sql, nil)
	ctx = telemetrystore.WrapBeforeQuery(s.hooks, ctx, event)
	asked, err := s.client.Ask(ctx, sql)
	if err == nil {
		var given *rows
		if given, err = newRows(asked, shape); err == nil {
			if told := telemetrystore.ScannedFrom(ctx); told != nil {
				given.scanned = func(rows, bytes uint64) { told(rows, bytes, time.Since(event.StartTime)) }
			}
			return &hooked{rows: given, ended: func(err error) {
				event.Err = err
				telemetrystore.WrapAfterQuery(s.hooks, ctx, event)
			}}, nil
		}
		asked.Close()
	}
	event.Err = err
	telemetrystore.WrapAfterQuery(s.hooks, ctx, event)
	return nil, err
}

// hooked tells the hooks of the end of a question once its rows are closed.
type hooked struct {
	*rows
	ended func(error)
}

func (h *hooked) Close() error {
	if h.ended != nil {
		h.ended(h.Err())
		h.ended = nil
	}
	return h.rows.Close()
}

func (s *store) QueryRow(ctx context.Context, query string, args ...any) driver.Row {
	asked, err := s.Query(ctx, query, args...)
	return &row{rows: asked, err: err}
}

type row struct {
	rows driver.Rows
	err  error
}

func (r *row) Err() error { return r.err }

func (r *row) Scan(dest ...any) error {
	return r.one(func() error { return r.rows.Scan(dest...) })
}

func (r *row) ScanStruct(dest any) error {
	return r.one(func() error { return r.rows.ScanStruct(dest) })
}

func (r *row) one(read func() error) error {
	if r.err != nil {
		return r.err
	}
	defer r.rows.Close()
	if !r.rows.Next() {
		if err := r.rows.Err(); err != nil {
			return err
		}
		return errNoRows
	}
	return read()
}

func (s *store) Select(ctx context.Context, dest any, query string, args ...any) error {
	asked, err := s.Query(ctx, query, args...)
	if err != nil {
		return err
	}
	defer asked.Close()
	return into(asked, dest)
}

func (s *store) refuseWrite(query string) error {
	return sqlgen.Unsupportedf("nothing is written to the telemetry store from here: %s", beginning(query))
}

func (s *store) PrepareBatch(_ context.Context, query string, _ ...driver.PrepareBatchOption) (driver.Batch, error) {
	return nil, s.refuseWrite(query)
}

func (s *store) Exec(_ context.Context, query string, _ ...any) error { return s.refuseWrite(query) }

func (s *store) AsyncInsert(_ context.Context, query string, _ bool, _ ...any) error {
	return s.refuseWrite(query)
}

func (s *store) Ping(ctx context.Context) error { return s.client.Ping(ctx) }

func (s *store) Stats() driver.Stats { return driver.Stats{} }

func (s *store) Contributors() []string { return nil }

func (s *store) ServerVersion() (*driver.ServerVersion, error) {
	return nil, sqlgen.Unsupportedf("the store has no ClickHouse version")
}

func (s *store) Close() error {
	s.client.Close()
	return nil
}

// Estimate is what the preview of a query shows of its cost. Siglake's plan is text without such figures.
func (s *store) Estimate(_ context.Context, stmt string, args ...any) ([]telemetrystoretypes.EstimateEntry, error) {
	if _, _, err := opened(stmt, args); err != nil {
		return nil, err
	}
	return nil, nil
}

func (s *store) Plan(ctx context.Context, stmt string, args ...any) error {
	sql, _, err := opened(stmt, args)
	if err != nil {
		return err
	}
	_, err = s.client.Explain(ctx, sql)
	return err
}

func (s *store) Indexes(_ context.Context, stmt string, args ...any) (telemetrystoretypes.Granules, bool, error) {
	_, _, err := opened(stmt, args)
	return telemetrystoretypes.Granules{}, false, err
}
