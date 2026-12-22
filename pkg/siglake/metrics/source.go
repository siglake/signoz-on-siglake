package metrics

import (
	"context"
	"fmt"
	"regexp"
	"regexp/syntax"
	"strings"

	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/querybuilder"
	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
	"github.com/SigNoz/signoz/pkg/telemetryschema/metricstelemetryschema"
	"github.com/SigNoz/signoz/pkg/types/metrictypes"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
)

// Source is a part's points to SigNoz's field resolution. SigNoz puts the attributes of a point, of its scope and of
// its resource into one bag of labels, all texts, in which a resource's wins over a scope's and that over a point's; a
// label that a point is without reads as the empty text.
type Source struct {
	Part Part
	// Places are the sets that an attribute is known to be in, by its name. A name that is not there is looked for in
	// all three.
	Places map[string][]sqlgen.Attributes
}

var _ sqlgen.Source = Source{}

// PlacesOf reads out of keys which sets hold each.
func PlacesOf(keys map[string][]*telemetrytypes.TelemetryFieldKey) map[string][]sqlgen.Attributes {
	places := map[string][]sqlgen.Attributes{}
	for name, each := range keys {
		var in [3]bool
		for _, key := range each {
			switch key.FieldContext {
			case telemetrytypes.FieldContextResource:
				in[0] = true
			case telemetrytypes.FieldContextScope:
				in[1] = true
			case telemetrytypes.FieldContextAttribute:
				in[2] = true
			}
		}
		for i, set := range []sqlgen.Attributes{resource, scope, own} {
			if in[i] {
				places[name] = append(places[name], set)
			}
		}
	}
	return places
}

func constant(value string) sqlgen.Column {
	return sqlgen.Column{Kind: sqlgen.Text, SQL: sqlgen.Str(value), Always: true, Held: "true"}
}

func (p Part) named() sqlgen.Column {
	if p.name == "" {
		return constant(p.Name)
	}
	return sqlgen.Column{Kind: sqlgen.Text, SQL: p.name, Always: true, Held: "true"}
}

// typeNames and temporality are as the collector writes them.
var typeNames = map[metrictypes.Type]string{
	metrictypes.GaugeType:        "Gauge",
	metrictypes.SumType:          "Sum",
	metrictypes.HistogramType:    "Histogram",
	metrictypes.SummaryType:      "Summary",
	metrictypes.ExpHistogramType: "ExponentialHistogram",
}

func temporalityName(sql string) string {
	return fmt.Sprintf("case %s when %d then 'Delta' when %d then 'Cumulative' else 'Unspecified' end", sql, delta, cumulative)
}

func (p Part) typeName() string {
	if p.kind != "" {
		return p.kind
	}
	if p.Type == metrictypes.SumType && strings.HasPrefix(p.monotonic, "metric_type") {
		return "case metric_type when 'gauge' then 'Gauge' else 'Sum' end"
	}
	return sqlgen.Str(typeNames[p.Type])
}

// intrinsic are the columns that SigNoz's table of series has beside the labels.
func (s Source) intrinsic(name string) (sqlgen.Column, bool) {
	switch name {
	case "metric_name":
		return s.Part.named(), true
	case "temporality":
		return sqlgen.Column{Kind: sqlgen.Text, SQL: temporalityName(s.Part.temporality), Always: true, Held: "true"}, true
	case "type":
		return sqlgen.Column{Kind: sqlgen.Text, SQL: s.Part.typeName(), Always: true, Held: "true"}, true
	case "is_monotonic":
		return sqlgen.Column{Kind: sqlgen.Bool, SQL: "(" + s.Part.monotonic + ")", Always: true, Held: "true"}, true
	}
	return sqlgen.Column{}, false
}

// Label is the label of the name.
func (s Source) Label(name string) sqlgen.Column {
	switch name {
	case s.Part.label:
		return sqlgen.Column{Kind: sqlgen.Text, SQL: "label", Always: true, Held: "true"}
	case "__name__":
		return s.Part.named()
	case "__temporality__":
		return sqlgen.Column{Kind: sqlgen.Text, SQL: temporalityName(s.Part.temporality), Always: true, Held: "true"}
	case "__scope.name__":
		return sqlgen.Column{Kind: sqlgen.Text, SQL: "scope_name", Always: true, Held: "true"}
	case "__scope.version__":
		return sqlgen.Column{Kind: sqlgen.Text, SQL: "scope_version", Always: true, Held: "true"}
	case "__scope.schema_url__":
		return sqlgen.Column{Kind: sqlgen.Text, SQL: "scope_schema_url", Always: true, Held: "true"}
	}
	places := s.Places[name]
	if len(places) == 0 {
		places = []sqlgen.Attributes{resource, scope, own}
	}
	reads, held := make([]string, len(places)), make([]string, len(places))
	for i, set := range places {
		reads[i] = set.Any(name).SQL
		held[i] = reads[i] + " is not null"
	}
	value := fmt.Sprintf("coalesce(%s, '')", strings.Join(reads, ", "))
	return sqlgen.Column{
		Kind:   sqlgen.Text,
		SQL:    value,
		Truth:  sqlgen.Truth(value),
		Always: true,
		Held:   "(" + strings.Join(held, " or ") + ")",
		// The value in the first of the sets that has the label, each asked in the form that the table's index answers.
		Equals: func(value any) (string, bool) {
			text, ok := value.(string)
			if !ok || text == "" {
				return "", false
			}
			ways := make([]string, len(reads))
			before := ""
			for i, read := range reads {
				ways[i] = fmt.Sprintf("%s = %s%s", read, sqlgen.Str(text), before)
				before += fmt.Sprintf(" and %s is null", read)
			}
			if len(ways) == 1 {
				return ways[0], true
			}
			return "(" + strings.Join(ways, " or ") + ")", true
		},
	}
}

func (s Source) Column(_ qbtypes.QueryInfo, key *telemetrytypes.TelemetryFieldKey) (sqlgen.Column, error) {
	switch key.FieldContext {
	case telemetrytypes.FieldContextResource, telemetrytypes.FieldContextScope, telemetrytypes.FieldContextAttribute:
		return s.Label(key.Name), nil
	case telemetrytypes.FieldContextMetric:
		if c, ok := s.intrinsic(key.Name); ok {
			return c, nil
		}
		return sqlgen.Column{}, qbtypes.ErrColumnNotFound
	case telemetrytypes.FieldContextUnspecified:
		if c, ok := s.intrinsic(key.Name); ok {
			return c, nil
		}
		return s.Label(key.Name), nil
	}
	return sqlgen.Column{}, qbtypes.ErrColumnNotFound
}

func (Source) Traits() qbtypes.Traits { return metricstelemetryschema.NewStorage().Traits() }

func (Source) Fallback(ctx context.Context, q qbtypes.QueryInfo, key *telemetrytypes.TelemetryFieldKey, op qbtypes.FilterOperator, value any) ([]*telemetrytypes.LogicalField, error) {
	return metricstelemetryschema.NewStorage().Fallback(ctx, q, key, op, value)
}

// labels is the name that a word on its own in a filter is looked for in: SigNoz's column of the labels as one JSON
// text.
const labels = "labels"

func (s Source) Own(_ qbtypes.QueryInfo, field *telemetrytypes.LogicalField, op qbtypes.FilterOperator, value any) (string, bool, error) {
	if field.IsFamily() || field.Single().Name != labels {
		return "", false, nil
	}
	expression := querybuilder.FormatValueForContains(value)
	negated := false
	switch op {
	case qbtypes.FilterOperatorRegexp:
	case qbtypes.FilterOperatorNotRegexp:
		negated = true
	default:
		return "", false, nil
	}
	cond, err := s.searched(expression)
	if err == nil && negated {
		cond = "not " + cond
	}
	return cond, true, err
}

// searched looks for a regular expression in the names and values of a point's labels, a line for each. SigNoz looks
// for it in the labels as one JSON text, so an expression that reaches over a name and its value finds nothing here.
func (s Source) searched(expression string) (string, error) {
	matcher, err := regexp.Compile(expression)
	if err != nil {
		return "", errors.WrapInvalidInputf(err, errors.CodeInvalidInput, "regular expression does not compile: %q", expression)
	}
	for _, text := range []string{"__name__", "__temporality__", "__scope.name__", "__scope.version__", "__scope.schema_url__", s.Part.Name, s.Part.label} {
		if text != "" && matcher.MatchString(text) {
			return "true", nil
		}
	}
	in := func(sql string) string { return fmt.Sprintf("regexp_like(%s, %s)", sql, sqlgen.Str(expression)) }
	if parsed, err := syntax.Parse(expression, syntax.Perl); err == nil && parsed.Op == syntax.OpLiteral && parsed.Flags&syntax.FoldCase == 0 {
		in = func(sql string) string {
			return fmt.Sprintf("%s like %s", sql, sqlgen.Str("%"+sqlgen.LikeText(string(parsed.Rune))+"%"))
		}
	}
	conds := []string{in(s.Part.named().SQL), in("scope_name"), in("scope_version"), in("scope_schema_url"), in(temporalityName(s.Part.temporality))}
	if s.Part.label != "" {
		conds = append(conds, in("label"))
	}
	for _, set := range []sqlgen.Attributes{resource, scope, own} {
		for _, text := range set.Texts() {
			conds = append(conds, in(text))
		}
	}
	return "coalesce(" + strings.Join(conds, " or ") + ", false)", nil
}
