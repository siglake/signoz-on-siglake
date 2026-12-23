// Package traces builds the questions about spans that SigNoz asks: lists, tables, series, heatmaps, traces and what
// joins them, over a workspace's `traces` table.
package traces

import (
	"context"
	"fmt"
	"regexp"
	"strings"

	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/querybuilder"
	"github.com/SigNoz/signoz/pkg/siglake/logs"
	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	"github.com/SigNoz/signoz/pkg/telemetryschema/tracestelemetryschema"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
)

const (
	own      sqlgen.Attributes = "span_attributes"
	resource sqlgen.Attributes = "resource_attributes"
	scope    sqlgen.Attributes = "scope_attributes"
)

// Columns are what SigNoz's names for the parts of a span read. Those that its collector derives from a span's
// attributes when it writes the span are derived here when they are read.
var Columns = map[string]sqlgen.Column{
	"timestamp":          whole("timestamp_ns"),
	"trace_id":           logs.Identifier("trace_id", 16),
	"span_id":            logs.Identifier("span_id", 8),
	"parent_span_id":     logs.Identifier("parent_span_id", 8),
	"trace_state":        text("trace_state"),
	"flags":              whole("trace_flags"),
	"name":               text("span_name"),
	"kind":               whole("span_kind"),
	"kind_string":        named("span_kind", "Unspecified", "Internal", "Server", "Client", "Producer", "Consumer"),
	"duration_nano":      whole("duration_ns"),
	"status_code":        whole("status_code"),
	"status_message":     text("status_message"),
	"status_code_string": named("status_code", "Unset", "Ok", "Error"),

	"response_status_code": text(fmt.Sprintf("coalesce(%s, %s, %s, %s, '')", statusOf("http.response.status_code"), statusOf("http.status_code"), statusOf("rpc.grpc.status_code"), own.Text("rpc.jsonrpc.error_code").SQL)),
	"http_url":             text(first("url.full", "http.url")),
	"http_method":          text(first("http.request.method", "http.method")),
	"http_host":            text(fmt.Sprintf("coalesce(%s, %s, '')", strings.TrimSuffix(strings.TrimPrefix(first("server.address", "http.host", "http.request.header.host", "net.peer.name", "client.address"), "coalesce("), ", '')"), clientHost)),
	"external_http_url":    text("coalesce(" + clientHost + ", '')"),
	"external_http_method": text(fmt.Sprintf("case when span_kind = 3 then %s else '' end", first("http.request.method", "http.method"))),
	"db_name":              text(first("db.namespace", "db.name")),
	"db_operation":         text(first("db.operation.name", "db.operation")),
	"has_error": {Kind: sqlgen.Bool, SQL: "(status_code = 2)", Always: true, Equals: func(value any) (string, bool) {
		is, ok := value.(bool)
		if !ok {
			return "", false
		}
		if is {
			return "status_code = 2", true
		}
		return "status_code <> 2", true
	}},
	"is_remote": text("case when trace_flags & 256 = 0 then 'unknown' when trace_flags & 512 = 0 then 'no' else 'yes' end"),
}

// Suggested are the columns whose values SigNoz's collector notes for its suggestions.
var Suggested = func() map[string]sqlgen.Column {
	columns := map[string]sqlgen.Column{}
	for _, name := range []string{"name", "kind_string", "kind", "status_code_string", "status_code", "http_method", "http_host", "http_url", "response_status_code", "db_name", "db_operation", "external_http_method", "external_http_url", "is_remote"} {
		columns[name] = Columns[name]
	}
	return columns
}()

func text(sql string) sqlgen.Column {
	return sqlgen.Column{Kind: sqlgen.Text, SQL: sql, Always: true}
}
func whole(sql string) sqlgen.Column {
	return sqlgen.Column{Kind: sqlgen.Whole, SQL: sql, Always: true}
}

// first is the value of the first of the names that a span has an attribute of, the newer name of a thing first. A
// span with several has them alike as a rule; SigNoz's collector takes the last in the order they were sent, which is
// not kept.
func first(names ...string) string {
	reads := make([]string, len(names))
	for i, name := range names {
		reads[i] = own.Text(name).SQL
	}
	return "coalesce(" + strings.Join(reads, ", ") + ", '')"
}

// statusOf is a status code sent as a number or as the text of one; another text counts as 0.
func statusOf(name string) string {
	text := own.Text(name).SQL
	return fmt.Sprintf("cast(%s as varchar), case when %s is not null then cast(coalesce(try_cast(%s as bigint), 0) as varchar) end", own.Whole(name), text, text)
}

// clientHost is the host that a client's span called, of the URL it says: as Go's net/url has it, so nothing where the
// URL has no host.
var clientHost = func() string {
	url := fmt.Sprintf("coalesce(%s, %s)", own.Text("url.full").SQL, own.Text("http.url").SQL)
	return fmt.Sprintf(`case when span_kind = 3 then case when %[1]s ~ '^([A-Za-z][A-Za-z0-9+.-]*:)?//' then regexp_replace(%[1]s, '^([A-Za-z][A-Za-z0-9+.-]*:)?//([^/?#@]*@)?(\[([^\]]*)\]|([^:/?#]*)).*$', '\4\5') when %[1]s is not null then '' end end`, url)
}()

// named is a number of the table by the names that OpenTelemetry has for it.
func named(column string, names ...string) sqlgen.Column {
	var b strings.Builder
	fmt.Fprintf(&b, "case %s", column)
	for i, name := range names {
		fmt.Fprintf(&b, " when %d then %s", i, sqlgen.Str(name))
	}
	b.WriteString(" else '' end")
	c := text(b.String())
	c.Among = func(values []any) (string, bool) {
		var numbers []string
		for _, value := range values {
			wanted, ok := value.(string)
			if !ok || wanted == "" {
				return "", false
			}
			for i, name := range names {
				if name == wanted {
					numbers = append(numbers, fmt.Sprint(i))
				}
			}
		}
		if len(numbers) == 0 {
			return "false", true
		}
		return fmt.Sprintf("%s in (%s)", column, strings.Join(numbers, ", ")), true
	}
	c.Equals = func(value any) (string, bool) { return c.Among([]any{value}) }
	return c
}

// older are the names that parts of a span had in older versions of SigNoz, which its saved views still use.
var older = map[string]string{
	"traceID": "trace_id", "spanID": "span_id", "parentSpanID": "parent_span_id", "spanKind": "kind_string", "durationNano": "duration_nano",
	"statusCode": "status_code", "statusMessage": "status_message", "statusCodeString": "status_code_string",
	"responseStatusCode": "response_status_code", "externalHttpUrl": "external_http_url", "httpUrl": "http_url", "externalHttpMethod": "external_http_method",
	"httpMethod": "http_method", "httpHost": "http_host", "dbName": "db_name", "dbOperation": "db_operation", "hasError": "has_error", "isRemote": "is_remote",
}

// olderAttributes are older names of what is an attribute today.
var olderAttributes = map[string]string{
	"httpRoute": "http.route", "msgSystem": "messaging.system", "msgOperation": "messaging.operation", "dbSystem": "db.system",
	"rpcSystem": "rpc.system", "rpcService": "rpc.service", "rpcMethod": "rpc.method", "peerService": "peer.service",
}

const service = "nullif(service_name, '')"

// Source is the traces table to SigNoz's field resolution.
type Source struct {
	// EntryPoint is the condition that a span is where its trace enters a service, empty where no filter asks for it.
	EntryPoint string
	// From is the table, for the conditions that look at it once more.
	From string
}

var _ sqlgen.Source = Source{}

func (Source) Column(q qbtypes.QueryInfo, key *telemetrytypes.TelemetryFieldKey) (sqlgen.Column, error) {
	switch key.FieldContext {
	case telemetrytypes.FieldContextResource:
		if key.Name == "service.name" {
			return sqlgen.Column{Kind: sqlgen.Text, SQL: service}, nil
		}
		return resource.Any(key.Name), nil
	case telemetrytypes.FieldContextScope:
		switch key.Name {
		case "scope.name":
			return text("scope_name"), nil
		case "scope.version":
			return text("scope_version"), nil
		}
		return scope.Any(strings.TrimPrefix(key.Name, "attribute.")), nil
	case telemetrytypes.FieldContextAttribute:
		if c, ok := own.Of(key.Name, key.FieldDataType); ok {
			return c, nil
		}
	case telemetrytypes.FieldContextSpan:
		if isScope(key.Name) {
			// It filters by a condition of its own.
			return sqlgen.Column{Kind: sqlgen.Bool, SQL: "true", Always: true, FilterOnly: true}, nil
		}
		if key.Name == "serviceName" {
			return text("service_name"), nil
		}
		if name, ok := olderAttributes[key.Name]; ok {
			return text("coalesce(" + own.Text(name).SQL + ", '')"), nil
		}
		name := key.Name
		if newer, ok := older[name]; ok {
			name = newer
		}
		if c, ok := Columns[name]; ok {
			return c, nil
		}
		// SigNoz says of some of its own columns why they are no field: they hold a map.
		if _, err := tracestelemetryschema.NewStorage(nil).Read(context.Background(), q, key); errors.Ast(err, errors.TypeInvalidInput) {
			return sqlgen.Column{}, err
		}
	}
	return sqlgen.Column{}, qbtypes.ErrColumnNotFound
}

func (Source) Traits() qbtypes.Traits { return tracestelemetryschema.NewStorage(nil).Traits() }

func (Source) Fallback(ctx context.Context, q qbtypes.QueryInfo, key *telemetrytypes.TelemetryFieldKey, op qbtypes.FilterOperator, value any) ([]*telemetrytypes.LogicalField, error) {
	return tracestelemetryschema.NewStorage(nil).Fallback(ctx, q, key, op, value)
}

func isScope(name string) bool {
	name = strings.ToLower(name)
	return name == tracestelemetryschema.SpanSearchScopeRoot || name == tracestelemetryschema.SpanSearchScopeEntryPoint
}

var entryPoint = regexp.MustCompile(`(?i)\bisEntryPoint\b`)

// AsksEntryPoint reports whether a filter may ask for entry points.
func AsksEntryPoint(filter string) bool { return entryPoint.MatchString(filter) }

func (s Source) Own(q qbtypes.QueryInfo, field *telemetrytypes.LogicalField, op qbtypes.FilterOperator, value any) (string, bool, error) {
	switch {
	case op == qbtypes.FilterOperatorSearch:
		cond, err := s.search(q, field.FieldContext, fmt.Sprintf("%v", value))
		return cond, true, err
	case isScope(field.Name):
		cond, err := s.spanScope(field.Name, op, value)
		return cond, true, err
	case field.Name == "duration_nano" || field.Name == "durationNano":
		coerced, err := querybuilder.CoerceDurationValue(value)
		if err != nil {
			return "", true, err
		}
		c, err := s.Column(q, field.Single())
		if err != nil {
			return "", true, err
		}
		cond, err := sqlgen.Condition(c, op, coerced, false)
		return cond, true, err
	}
	return "", false, nil
}

func (s Source) spanScope(name string, op qbtypes.FilterOperator, value any) (string, error) {
	if op != qbtypes.FilterOperatorEqual {
		return "", errors.NewInvalidInputf(errors.CodeInvalidInput, "span scope field %s only supports '=' operator", name)
	}
	var is bool
	switch v := value.(type) {
	case bool:
		is = v
	case string:
		is = strings.EqualFold(v, "true")
	default:
		return "", errors.NewInvalidInputf(errors.CodeInvalidInput, "span scope field %s expects boolean value, got %T", name, value)
	}
	if !is {
		return "", errors.NewInvalidInputf(errors.CodeInvalidInput, "span scope field %s can only be filtered with value 'true'", name)
	}
	if strings.EqualFold(name, tracestelemetryschema.SpanSearchScopeRoot) {
		return "parent_span_id is null", nil
	}
	if s.EntryPoint == "" {
		return "", errors.NewInternalf(errors.CodeInternal, "a filter asks for entry points, and they were not looked for")
	}
	return "(" + s.EntryPoint + " and parent_span_id is not null)", nil
}

// spanKey tells one span from all others in one text.
const spanKey = "encode(trace_id, 'hex') || encode(span_id, 'hex')"

// search looks for a text, without regard to case, in the parts of a span that its scope names.
func (s Source) search(q qbtypes.QueryInfo, context telemetrytypes.FieldContext, wanted string) (string, error) {
	pattern := sqlgen.Str("%" + sqlgen.LikeText(wanted) + "%")
	has := func(sql string) string { return fmt.Sprintf("%s ilike %s", sql, pattern) }
	set := func(a sqlgen.Attributes) []string {
		var conds []string
		for _, text := range a.Texts("") {
			conds = append(conds, has(text))
		}
		return conds
	}
	// The events of a span are a list in its row: they are looked through as rows of their own, by their span.
	events := func() []string {
		when := append(sqlgen.Between(q.StartNs, q.EndNs), "array_length(events) > 0")
		return []string{fmt.Sprintf("%[1]s in (select k from (select %[1]s as k, unnest(events) as e from %[2]s where %[3]s) where %[4]s or %[5]s or %[6]s)", spanKey, s.From, strings.Join(when, " and "),
			has("e['name']"), has("array_to_string(map_keys(e['attributes']), chr(10))"), has("array_to_string(map_values(e['attributes']), chr(10))"))}
	}
	var conds []string
	switch context {
	case telemetrytypes.FieldContextUnspecified:
		conds = append(append(append([]string{has("span_name"), has("status_message")}, set(own)...), set(resource)...), events()...)
	case telemetrytypes.FieldContextSpan:
		conds = []string{has("span_name"), has("status_message")}
	case telemetrytypes.FieldContextAttribute:
		conds = set(own)
	case telemetrytypes.FieldContextResource:
		conds = set(resource)
	case telemetrytypes.FieldContextEvent:
		conds = events()
	default:
		return "", errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid search scope %q for traces; expected span, attribute, resource or event", context.StringValue())
	}
	return "coalesce(" + strings.Join(conds, " or ") + ", false)", nil
}
