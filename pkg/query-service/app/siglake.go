package app

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/http/render"
	"github.com/SigNoz/signoz/pkg/query-service/app/clickhouseReader"
	"github.com/SigNoz/signoz/pkg/query-service/app/integrations"
	"github.com/SigNoz/signoz/pkg/query-service/interfaces"
	"github.com/SigNoz/signoz/pkg/query-service/model"
	v3 "github.com/SigNoz/signoz/pkg/query-service/model/v3"
	siglakelogs "github.com/SigNoz/signoz/pkg/siglake/logs"
	siglakereader "github.com/SigNoz/signoz/pkg/siglake/reader"
	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	siglakestore "github.com/SigNoz/signoz/pkg/siglake/store"
	siglaketraces "github.com/SigNoz/signoz/pkg/siglake/traces"
	"github.com/SigNoz/signoz/pkg/signoz"
	traceFunnels "github.com/SigNoz/signoz/pkg/types/tracefunneltypes"
)

// readerOf is SigNoz's own reader, over Siglake where the telemetry is there.
func readerOf(own *clickhouseReader.ClickHouseReader, signoz *signoz.SigNoz) interfaces.Reader {
	asks, ok := siglakestore.Of(signoz.TelemetryStore)
	if !ok {
		return own
	}
	settings := signoz.Instrumentation.ToProviderSettings()
	return siglakereader.New(own, asks, signoz.TelemetryMetadataStore, siglaketraces.NewTraceStore(settings, asks, signoz.TelemetryMetadataStore, signoz.Flagger), signoz.Flagger)
}

// refusedBySiglake answers with the refusal, where the error is one, in the form that the newer parts of the API have.
func refusedBySiglake(w http.ResponseWriter, err error) bool {
	if err == nil || !errors.Asc(err, sqlgen.CodeUnsupported) {
		return false
	}
	render.Error(w, err)
	return true
}

// funnelRows asks a funnel's question, of Siglake where the telemetry is there and else in SigNoz's own words.
func (aH *APIHandler) funnelRows(ctx context.Context, sql string, req traceFunnels.PostableFunnel, ask func(siglaketraces.Funnel, context.Context, siglakestore.Store) (siglaketraces.Rows, error)) ([]*v3.Row, error) {
	if asks, ok := siglakestore.Of(aH.Signoz.TelemetryStore); ok {
		return ask(siglaketraces.Funnel{Steps: req.Steps, Start: req.StartTime, End: req.EndTime, From: req.StepStart, To: req.StepEnd}, ctx, asks)
	}
	return aH.reader.GetListResultV3(ctx, sql)
}

func slowest(f siglaketraces.Funnel, ctx context.Context, asks siglakestore.Store) (siglaketraces.Rows, error) {
	return f.Slowest(ctx, asks, false)
}

func slowestWrong(f siglaketraces.Funnel, ctx context.Context, asks siglakestore.Store) (siglaketraces.Rows, error) {
	return f.Slowest(ctx, asks, true)
}

// lastLogInSiglake says whether an integration's logs come in, and from where.
func lastLogInSiglake(ctx context.Context, asks siglakestore.Store, test *integrations.LogsConnectionTest, lookbackSeconds int64) (*integrations.SignalConnectionStatus, *model.ApiError) {
	at, from, err := siglakelogs.Newest(ctx, asks, test.AttributeKey, test.AttributeValue, time.Now().Add(-time.Duration(lookbackSeconds)*time.Second))
	if err != nil {
		return nil, model.InternalError(fmt.Errorf("could not query for integration connection status: %w", err))
	}
	if at == 0 {
		return nil, nil
	}
	var parts []string
	for name, value := range from {
		parts = append(parts, name+"="+value)
	}
	return &integrations.SignalConnectionStatus{LastReceivedTsMillis: at, LastReceivedFrom: strings.Join(parts, ", ")}, nil
}
