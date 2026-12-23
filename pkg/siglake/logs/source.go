// Package logs builds the questions about logs that SigNoz asks: lists, tables, series, heatmaps and the live tail,
// over a workspace's `logs` table.
package logs

import (
	"context"
	"fmt"
	"regexp"
	"regexp/syntax"
	"slices"
	"strings"

	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/querybuilder"
	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	"github.com/SigNoz/signoz/pkg/siglake/store"
	"github.com/SigNoz/signoz/pkg/telemetryschema/logstelemetryschema"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
)

const (
	own      sqlgen.Attributes = "log_attributes"
	resource sqlgen.Attributes = "resource_attributes"
	scope    sqlgen.Attributes = "scope_attributes"
)

// columns are what SigNoz's names for the parts of a log record read. Each row has each: one that OTLP left out reads
// as ClickHouse's empty value.
var columns = map[string]sqlgen.Column{
	"timestamp":          {Kind: sqlgen.Whole, SQL: "timestamp_ns", Always: true},
	"observed_timestamp": {Kind: sqlgen.Whole, SQL: "coalesce(observed_timestamp_ns, 0)", Always: true},
	"trace_id":           Identifier("trace_id", 16),
	"span_id":            Identifier("span_id", 8),
	"trace_flags":        {Kind: sqlgen.Whole, SQL: "coalesce(trace_flags, 0)", Always: true},
	"severity_text":      {Kind: sqlgen.Text, SQL: "coalesce(severity_text, '')", Always: true},
	"severity_number":    {Kind: sqlgen.Whole, SQL: "coalesce(severity_number, 0)", Always: true},
	"body":               {Kind: sqlgen.Text, SQL: "coalesce(body, '')", Always: true},
	"scope_name":         {Kind: sqlgen.Text, SQL: "coalesce(scope_name, '')", Always: true},
	"scope_version":      {Kind: sqlgen.Text, SQL: "coalesce(scope_version, '')", Always: true},
	"id":                 {Kind: sqlgen.Text, SQL: idSQL, Always: true},
}

// Identifier is a trace's or a span's id: bytes in the table, and hexadecimal text to SigNoz.
func Identifier(name string, bytes int) sqlgen.Column {
	among := func(values []any) (string, bool) {
		var ids, conds []string
		for _, value := range values {
			text, ok := value.(string)
			if !ok {
				return "", false
			}
			if text == "" {
				conds = append(conds, name+" is null")
			} else if id, ok := sqlgen.Hex(text, bytes); ok {
				ids = append(ids, id)
			}
		}
		switch len(ids) {
		case 0:
		case 1:
			conds = append(conds, fmt.Sprintf("%s = %s", name, ids[0]))
		default:
			conds = append(conds, fmt.Sprintf("%s in (%s)", name, strings.Join(ids, ", ")))
		}
		switch len(conds) {
		case 0:
			return "false", true
		case 1:
			return conds[0], true
		}
		return "(" + strings.Join(conds, " or ") + ")", true
	}
	return sqlgen.Column{
		Kind:   sqlgen.Text,
		SQL:    fmt.Sprintf("coalesce(encode(%s, 'hex'), '')", name),
		Always: true,
		Equals: func(value any) (string, bool) { return among([]any{value}) },
		Among:  among,
	}
}

// Source is the logs table to SigNoz's field resolution.
type Source struct {
	// Unread are the names in a filter that SigNoz would guess to be paths into the bodies, if it knows them from nowhere.
	Unread map[string]bool
}

// unread is said of one that it knows from nowhere. SigNoz, which can read JSON, looks there too.
const unread = "a name that no record was found to have is not looked for inside the JSON of a log's body on Siglake"

var _ sqlgen.Source = Source{}

func (Source) Column(_ qbtypes.QueryInfo, key *telemetrytypes.TelemetryFieldKey) (sqlgen.Column, error) {
	switch key.FieldContext {
	case telemetrytypes.FieldContextResource:
		if key.Name == "service.name" {
			return sqlgen.Column{Kind: sqlgen.Text, SQL: "nullif(service_name, '')"}, nil
		}
		return resource.Any(key.Name), nil
	case telemetrytypes.FieldContextScope:
		switch key.Name {
		case "name", "scope.name", "scope_name":
			return columns["scope_name"], nil
		case "version", "scope.version", "scope_version":
			return columns["scope_version"], nil
		}
		return scope.Any(key.Name), nil
	case telemetrytypes.FieldContextAttribute:
		if c, ok := own.Of(key.Name, key.FieldDataType); ok {
			return c, nil
		}
	case telemetrytypes.FieldContextBody:
		// A path into the body. It is refused where it is compiled, and cannot be selected, as in SigNoz without its
		// JSON body.
		return sqlgen.Column{Kind: sqlgen.Text, SQL: "body", FilterOnly: true}, nil
	case telemetrytypes.FieldContextLog:
		if c, ok := columns[key.Name]; ok {
			return c, nil
		}
	}
	return sqlgen.Column{}, qbtypes.ErrColumnNotFound
}

func (Source) Traits() qbtypes.Traits { return logstelemetryschema.NewStorage().Traits() }

// Fallback is what SigNoz takes for a name that no record was found to have; its own rules, which are about names
// and not about ClickHouse. Its last guess is a path into the body, which cannot be read here: a guess is passed over,
// where a path that was asked for by name is refused.
func (s Source) Fallback(ctx context.Context, q qbtypes.QueryInfo, key *telemetrytypes.TelemetryFieldKey, op qbtypes.FilterOperator, value any) ([]*telemetrytypes.LogicalField, error) {
	guesses, err := logstelemetryschema.NewStorage().Fallback(ctx, q, key, op, value)
	if err != nil || key.FieldContext == telemetrytypes.FieldContextBody {
		return guesses, err
	}
	return slices.DeleteFunc(guesses, func(guess *telemetrytypes.LogicalField) bool {
		body := !guess.IsFamily() && guess.Single().FieldContext == telemetrytypes.FieldContextBody
		if body && op != qbtypes.FilterOperatorUnknown && s.Unread != nil {
			s.Unread[key.Name] = true
		}
		return body
	}), nil
}

func isBody(key *telemetrytypes.TelemetryFieldKey) bool {
	return key.Name == "body" && (key.FieldContext == telemetrytypes.FieldContextLog || key.FieldContext == telemetrytypes.FieldContextUnspecified)
}

func (Source) Own(_ qbtypes.QueryInfo, field *telemetrytypes.LogicalField, op qbtypes.FilterOperator, value any) (string, bool, error) {
	if op == qbtypes.FilterOperatorSearch {
		cond, err := search(field.FieldContext, fmt.Sprintf("%v", value))
		return cond, true, err
	}
	if field.IsFamily() {
		return "", false, nil
	}
	key := field.Single()
	switch {
	case op == qbtypes.FilterOperatorHasToken:
		cond, err := hasToken(key, value)
		return cond, true, err
	case op.IsArrayFunctionOperator() || key.FieldContext == telemetrytypes.FieldContextBody:
		return "", true, sqlgen.Unsupportedf("a condition on a path into the JSON of a log's body (`body.%s`)", key.Name)
	case key.Name == "id" && key.FieldContext == telemetrytypes.FieldContextLog:
		return idCondition(op, value)
	case isBody(key):
		return bodyCondition(op, value)
	}
	return "", false, nil
}

// bodyCondition: on the body LIKE does not see case, and a regular expression is matched lowercased against the
// body lowercased, both as SigNoz has it.
func bodyCondition(op qbtypes.FilterOperator, value any) (string, bool, error) {
	text := querybuilder.FormatValueForContains(value)
	switch op {
	case qbtypes.FilterOperatorLike:
		return inBody(text), true, nil
	case qbtypes.FilterOperatorNotLike:
		return "body not ilike " + sqlgen.Str(text), true, nil
	case qbtypes.FilterOperatorRegexp, qbtypes.FilterOperatorNotRegexp:
		cond, err := bodyMatches(strings.ToLower(text))
		if op == qbtypes.FilterOperatorNotRegexp && err == nil {
			cond = "not (" + cond + ")"
		}
		return cond, true, err
	case qbtypes.FilterOperatorContains:
		return inBody("%" + text + "%"), true, nil
	case qbtypes.FilterOperatorNotContains:
		return "body not ilike " + sqlgen.Str("%"+text+"%"), true, nil
	}
	return "", false, nil
}

// inBody is a pattern on the body, without regard to case. The words it tells are asked for beside it: the table's index
// holds the body's words, and the pattern alone would read every row.
func inBody(pattern string) string {
	cond := "body ilike " + sqlgen.Str(pattern)
	if words := sqlgen.WordsOf("body", pattern); words != "" {
		return "(" + words + " and " + cond + ")"
	}
	return cond
}

// bodyMatches is a lowercased regular expression on the body lowercased. One that is plain text is looked for as text,
// which reads no expression engine's way through every row.
func bodyMatches(lowered string) (string, error) {
	if text, plain := plainText(lowered); plain {
		return inBody("%" + sqlgen.LikeText(text) + "%"), nil
	}
	if _, err := sqlgen.Regexp(lowered); err != nil {
		return "", err
	}
	return fmt.Sprintf("regexp_like(lower(body), %s)", sqlgen.Str(lowered)), nil
}

// plainText is the text that an expression matches when that is all it does.
func plainText(expression string) (string, bool) {
	parsed, err := syntax.Parse(expression, syntax.Perl)
	if err != nil || parsed.Op != syntax.OpLiteral || parsed.Flags&syntax.FoldCase != 0 {
		return "", false
	}
	return string(parsed.Rune), true
}

// search looks for a text, without regard to case, in every part of a record that its scope names. The attributes'
// names and values are looked through as one text each, a line a name or value.
func search(context telemetrytypes.FieldContext, text string) (string, error) {
	pattern := sqlgen.Str("%" + sqlgen.LikeText(text) + "%")
	var conds []string
	column := func(sql string) { conds = append(conds, fmt.Sprintf("%s ilike %s", sql, pattern)) }
	set := func(a sqlgen.Attributes) {
		for _, text := range a.Texts(store.IDAttribute) {
			column(text)
		}
	}
	log := func() {
		column("severity_text")
		column("encode(trace_id, 'hex')")
		column("encode(span_id, 'hex')")
	}
	switch context {
	case telemetrytypes.FieldContextLog:
		log()
	case telemetrytypes.FieldContextBody:
		conds = append(conds, inBody("%"+sqlgen.LikeText(text)+"%"))
	case telemetrytypes.FieldContextAttribute:
		set(own)
	case telemetrytypes.FieldContextResource:
		set(resource)
	default:
		log()
		column("body")
		set(own)
		set(resource)
	}
	// A part that a row does not have is no text at all, and a search that is negated must not lose the row for it.
	return "coalesce(" + strings.Join(conds, " or ") + ", false)", nil
}

const hasTokenURL = "https://signoz.io/docs/userguide/functions-reference/#hastoken-function"

// hasToken is one whole word of the body.
func hasToken(key *telemetrytypes.TelemetryFieldKey, value any) (string, error) {
	if args, ok := value.([]any); ok && len(args) > 0 {
		value = args[0]
	}
	word, ok := value.(string)
	if !ok {
		return "", errors.NewInvalidInputf(errors.CodeInvalidInput, "function `hasToken` expects value parameter to be a string").WithUrl(hasTokenURL)
	}
	for _, r := range word {
		if (r < '0' || r > '9') && (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') {
			return "", errors.NewInvalidInputf(errors.CodeInvalidInput,
				"function `hasToken` matches a single whole token, but %q contains the separator %q; use a substring filter (e.g. `body CONTAINS '%s'`) to search across separators",
				word, string(r), word).WithUrl(hasTokenURL)
		}
	}
	if key.Name != "body" {
		return "", errors.NewInvalidInputf(errors.CodeInvalidInput, "function `hasToken` only supports body field as first parameter").WithUrl(hasTokenURL)
	}
	if word == "" {
		return "false", nil
	}
	return fmt.Sprintf("word_terms(body, %s)", sqlgen.Str(word)), nil
}

// An id is the record's nanosecond and the number the collector gave it, in hexadecimal digits, so that ids order records as their times do
// and one of them says where in the table its record is.
var (
	digits = fmt.Sprintf("coalesce(lpad(to_hex(cast(%s as bigint)), 12, '0'), '')", own.Decimal(store.IDAttribute))
	idSQL  = fmt.Sprintf("concat(lpad(cast(timestamp_ns as varchar), 19, '0'), '-', %s)", digits)
	idText = regexp.MustCompile(`^(\d{19})-([0-9a-f]*)$`)
)

func idCondition(op qbtypes.FilterOperator, value any) (string, bool, error) {
	text, ok := value.(string)
	if !ok {
		return "", false, nil
	}
	parts := idText.FindStringSubmatch(text)
	if parts == nil {
		// Not an id of ours: compared as the text it is.
		return "", false, nil
	}
	ns, rest := strings.TrimLeft(parts[1][:18], "0")+parts[1][18:], sqlgen.Str(parts[2])
	switch op {
	case qbtypes.FilterOperatorEqual:
		return fmt.Sprintf("(timestamp_ns = %s and %s = %s)", ns, digits, rest), true, nil
	case qbtypes.FilterOperatorNotEqual:
		return fmt.Sprintf("(timestamp_ns <> %s or %s <> %s)", ns, digits, rest), true, nil
	case qbtypes.FilterOperatorGreaterThan, qbtypes.FilterOperatorGreaterThanOrEq:
		sign := map[bool]string{true: ">", false: ">="}[op == qbtypes.FilterOperatorGreaterThan]
		return fmt.Sprintf("(timestamp_ns >= %[1]s and (timestamp_ns > %[1]s or %[2]s %[3]s %[4]s))", ns, digits, sign, rest), true, nil
	case qbtypes.FilterOperatorLessThan, qbtypes.FilterOperatorLessThanOrEq:
		sign := map[bool]string{true: "<", false: "<="}[op == qbtypes.FilterOperatorLessThan]
		return fmt.Sprintf("(timestamp_ns <= %[1]s and (timestamp_ns < %[1]s or %[2]s %[3]s %[4]s))", ns, digits, sign, rest), true, nil
	}
	return "", false, nil
}
