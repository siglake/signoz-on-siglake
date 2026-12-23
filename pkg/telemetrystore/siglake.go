package telemetrystore

import (
	"context"
	"time"
)

// SiglakeConfig says where Siglake answers and which of its workspaces this SigNoz shows.
type SiglakeConfig struct {
	// Endpoint is the address of Siglake's reader (`siglake-query serve`).
	Endpoint string `mapstructure:"endpoint"`

	// Workspace holds the tables: `<workspace>.logs`, `.traces` and `.metrics`.
	Workspace string `mapstructure:"workspace"`

	// Token is one that the reader's tokens file names for the workspace, empty where the reader has no tokens.
	Token string `mapstructure:"token"`

	// KeysTTL is how long the names of attributes and metrics that were found in the tables are taken as they are
	// before the newest records are looked at again.
	KeysTTL time.Duration `mapstructure:"keys_ttl"`

	// KeysLookback is how far back the tables are read for those names at first, 0 for all there is. What is asked about an
	// older time has the names of that time looked for.
	KeysLookback time.Duration `mapstructure:"keys_lookback"`
}

type scannedKey struct{}

// WithScanned has a store that knows it say what a question read, the rows and bytes and the time, once its last row is given.
func WithScanned(ctx context.Context, told func(rows, bytes uint64, took time.Duration)) context.Context {
	return context.WithValue(ctx, scannedKey{}, told)
}

// ScannedFrom is what WithScanned put there, or nil.
func ScannedFrom(ctx context.Context) func(rows, bytes uint64, took time.Duration) {
	told, _ := ctx.Value(scannedKey{}).(func(rows, bytes uint64, took time.Duration))
	return told
}

// TraceTimes is a store that finds when traces were itself, where ClickHouse has a table of that beside the spans. The
// times are of the first and the last start of a span, in nanoseconds.
type TraceTimes interface {
	TraceTimes(ctx context.Context, traceIDs []string) (first, last int64, exists bool, err error)
}
