package sqlgen

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"github.com/SigNoz/signoz/pkg/errors"
	grammar "github.com/SigNoz/signoz/pkg/parser/filterquery/grammar"
	"github.com/SigNoz/signoz/pkg/querybuilder"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
	"github.com/SigNoz/signoz/pkg/types/telemetrytypes"
	"github.com/antlr4-go/antlr/v4"
	"github.com/huandu/go-sqlbuilder"
)

// Source is one of Siglake's tables as SigNoz's field resolution and the conditions see it.
type Source interface {
	// Column is what a key reads, qbtypes.ErrColumnNotFound where the table has nothing of the kind.
	Column(q qbtypes.QueryInfo, key *telemetrytypes.TelemetryFieldKey) (Column, error)
	// Own compiles the terms that this table answers in its own way, and says whether the term was one.
	Own(q qbtypes.QueryInfo, field *telemetrytypes.LogicalField, op qbtypes.FilterOperator, value any) (cond string, own bool, err error)
	Fallback(ctx context.Context, q qbtypes.QueryInfo, key *telemetrytypes.TelemetryFieldKey, op qbtypes.FilterOperator, value any) ([]*telemetrytypes.LogicalField, error)
	Traits() qbtypes.Traits
}

// storage gives a Source to SigNoz's resolution and filter visitor, for one filter: it keeps what the visitor does
// not carry, which is whether the filter negates whole terms, and a refusal, which the visitor would turn into text.
type storage struct {
	Source
	twoValued bool
	refused   error
}

var _ qbtypes.Storage = (*storage)(nil)

func (s *storage) Read(_ context.Context, q qbtypes.QueryInfo, key *telemetrytypes.TelemetryFieldKey) (qbtypes.Read, error) {
	c, err := s.Column(q, key)
	if err != nil {
		return qbtypes.Read{}, err
	}
	read := qbtypes.Read{SQL: c.SQL, Presence: c.Exists(), Absence: c.Lacks(), WhenAbsent: qbtypes.AbsentIsNull, FilterOnly: c.FilterOnly}
	switch {
	case c.Always && c.Held != "" && c.Held != "true":
		read.WhenAbsent = qbtypes.AbsentIsValue
	case c.Always:
		read.WhenAbsent = qbtypes.AlwaysPresent
	}
	return read, nil
}

func (s *storage) Compile(_ context.Context, q qbtypes.QueryInfo, field *telemetrytypes.LogicalField, op qbtypes.FilterOperator, value any, _ *sqlbuilder.SelectBuilder) (qbtypes.Compiled, error) {
	cond, err := s.compile(q, field, op, value)
	if err != nil {
		if errors.Asc(err, CodeUnsupported) && s.refused == nil {
			s.refused = err
		}
		return qbtypes.Compiled{}, err
	}
	return qbtypes.Compiled{Condition: sqlbuilder.Escape(cond)}, nil
}

func (s *storage) compile(q qbtypes.QueryInfo, field *telemetrytypes.LogicalField, op qbtypes.FilterOperator, value any) (string, error) {
	if cond, own, err := s.Own(q, field, op, value); own || err != nil {
		return cond, err
	}
	c, err := fieldColumn(s.Source, q, field)
	if err != nil {
		return "", err
	}
	return Condition(c, op, value, s.twoValued)
}

func fieldColumn(source Source, q qbtypes.QueryInfo, field *telemetrytypes.LogicalField) (Column, error) {
	members := make([]Column, 0, len(field.Members))
	for _, member := range field.Members {
		c, err := source.Column(q, member)
		if err != nil {
			return Column{}, err
		}
		members = append(members, c)
	}
	if len(members) == 1 && (len(field.ValueMaps) == 0 || field.ValueMaps[0] == nil) {
		return members[0], nil
	}
	return Family(members, field.ValueMaps), nil
}

// Filter is a filter expression made a condition.
type Filter struct {
	// SQL is the condition, empty when the filter is.
	SQL            string
	Warnings       []string
	WarningsDocURL string
	SearchesAll    bool
	// SearchTerms are the texts that the filter looks for everywhere.
	SearchTerms []querybuilder.SearchTerm
}

// FilterOptions are what a filter is read with.
type FilterOptions struct {
	Query          qbtypes.QueryInfo
	Keys           map[string][]*telemetrytypes.TelemetryFieldKey
	FullTextColumn *telemetrytypes.TelemetryFieldKey
	Variables      map[string]qbtypes.VariableItem
	Logger         *slog.Logger
	// Terms are the terms of the filter that are made a condition, all of them by default.
	Terms Terms
}

// Terms says which of a filter's terms are read. A question about whole traces has those on a span's resource hold for
// every span that it looks at, and the others for one span of the trace. SigNoz parts them by asking its table of
// resources first, and an expression with an OR in it is not parted: its other terms are then all of them.
type Terms int

const (
	AllTerms Terms = iota
	ResourceTerms
	OtherTerms
)

// ofResource is a source that reads nothing but the terms on a resource, as SigNoz's table of resources does.
type ofResource struct{ Source }

func (ofResource) Traits() qbtypes.Traits {
	return qbtypes.Traits{Split: qbtypes.FingerprintOfSplit, UnknownKey: qbtypes.IgnoreUnknownKey}
}

func (ofResource) Fallback(context.Context, qbtypes.QueryInfo, *telemetrytypes.TelemetryFieldKey, qbtypes.FilterOperator, any) ([]*telemetrytypes.LogicalField, error) {
	return nil, nil
}

// Where makes a filter expression a condition, through SigNoz's own grammar, visitor and field resolution.
func Where(ctx context.Context, source Source, expression string, options FilterOptions) (Filter, error) {
	if expression == "" {
		return Filter{}, nil
	}
	if options.Terms == ResourceTerms {
		source = ofResource{source}
	}
	s := &storage{Source: source, twoValued: negatesTerms(expression)}
	prepared, err := querybuilder.PrepareWhereClause(expression, querybuilder.FilterExprVisitorOpts{
		Context:        ctx,
		Query:          options.Query,
		Storage:        s,
		Logger:         options.Logger,
		FieldKeys:      options.Keys,
		FullTextColumn: options.FullTextColumn,
		Variables:      options.Variables,

		SkipFullTextFilter: options.Terms == ResourceTerms,
		SkipResourceFilter: options.Terms == OtherTerms,
	})
	if s.refused != nil {
		return Filter{}, s.refused
	}
	if err != nil {
		return Filter{}, err
	}
	filter := Filter{Warnings: prepared.Warnings, WarningsDocURL: prepared.WarningsDocURL, SearchesAll: prepared.RequiresCostGuard, SearchTerms: prepared.SearchTerms}
	if !prepared.IsEmpty() {
		// No value was bound, so what is left of the builder's marks is the escaped dollar.
		filter.SQL = strings.ReplaceAll(prepared.Expr, "$$", "$")
	}
	return filter, nil
}

// negatesTerms reports whether a filter has a NOT before a term, as in `NOT (a = 1 OR b = 2)`. The NOT of an operator
// (`a NOT IN ...`) is not one.
func negatesTerms(expression string) bool {
	lexer := grammar.NewFilterQueryLexer(antlr.NewInputStream(expression))
	lexer.RemoveErrorListeners()
	tokens := lexer.GetAllTokens()
	for i, token := range tokens {
		if token.GetTokenType() != grammar.FilterQueryLexerNOT {
			continue
		}
		for i++; i < len(tokens) && tokens[i].GetChannel() != antlr.TokenDefaultChannel; i++ {
		}
		if i == len(tokens) {
			return false
		}
		switch tokens[i].GetTokenType() {
		case grammar.FilterQueryLexerLIKE, grammar.FilterQueryLexerILIKE, grammar.FilterQueryLexerBETWEEN, grammar.FilterQueryLexerEXISTS,
			grammar.FilterQueryLexerREGEXP, grammar.FilterQueryLexerCONTAINS, grammar.FilterQueryLexerIN:
		default:
			return true
		}
	}
	return false
}

// Selected is a key made a column of an answer.
type Selected struct {
	SQL string
	// Nullable: a row can be without a value.
	Nullable bool
	// Always: the key is a column every row has, which is read first.
	Always   bool
	Warnings []string
}

// Select resolves a key as SigNoz does for a select field, a group key, an order or an aggregation, and makes it a
// column of the wanted type: text, a decimal, or its own (unspecified).
func Select(ctx context.Context, source Source, q qbtypes.QueryInfo, key *telemetrytypes.TelemetryFieldKey, wanted telemetrytypes.FieldDataType, keys map[string][]*telemetrytypes.TelemetryFieldKey) (Selected, error) {
	resolved, err := querybuilder.Resolve(ctx, q, &storage{Source: source}, key, qbtypes.FilterOperatorUnknown, nil, keys)
	if err != nil {
		return Selected{}, err
	}
	selected, err := column(source, q, resolved, wanted)
	selected.Warnings = resolved.Warnings
	return selected, err
}

func column(source Source, q qbtypes.QueryInfo, resolved qbtypes.Resolved, wanted telemetrytypes.FieldDataType) (Selected, error) {
	var columns []Column
	filterOnly := false
	for _, field := range resolved.Fields {
		c, err := fieldColumn(source, q, field)
		if err != nil {
			return Selected{}, err
		}
		if c.FilterOnly {
			filterOnly = true
			continue
		}
		columns = append(columns, c)
		if c.Always {
			break
		}
	}
	if len(columns) == 0 {
		if filterOnly {
			return Selected{}, errors.NewInvalidInputf(errors.CodeInvalidInput, "`%s` can be filtered but not selected or grouped", resolved.Key.Name)
		}
		return Selected{}, querybuilder.NewKeyNotFoundError(resolved.Key.Name, nil)
	}

	read := func(c Column) string {
		switch {
		case wanted == telemetrytypes.FieldDataTypeFloat64:
			return c.Numbered()
		case wanted == telemetrytypes.FieldDataTypeString || len(columns) > 1:
			return c.Texted()
		}
		return c.SQL
	}
	last := columns[len(columns)-1]
	selected := Selected{Nullable: !last.Always, Always: columns[0].Always}
	if len(columns) == 1 {
		selected.SQL = read(last)
		return selected, nil
	}
	// The first of them that a row has is read, even where it cannot be made the wanted type.
	var b strings.Builder
	b.WriteString("case")
	for i, c := range columns {
		if i == len(columns)-1 && c.Always {
			fmt.Fprintf(&b, " else %s", read(c))
			break
		}
		fmt.Fprintf(&b, " when %s is not null then %s", c.SQL, read(c))
	}
	b.WriteString(" end")
	selected.SQL = b.String()
	return selected, nil
}

// Exists is the condition that a row has the key, in one of the places that it may be in.
func Exists(ctx context.Context, source Source, q qbtypes.QueryInfo, key *telemetrytypes.TelemetryFieldKey, keys map[string][]*telemetrytypes.TelemetryFieldKey) (string, error) {
	conds, _, err := querybuilder.Conditions(ctx, q, &storage{Source: source}, key, qbtypes.FilterOperatorExists, nil, keys, false, sqlbuilder.NewSelectBuilder())
	if err != nil {
		return "", err
	}
	if len(conds) == 0 {
		return "false", nil
	}
	return strings.ReplaceAll("("+strings.Join(conds, " or ")+")", "$$", "$"), nil
}

// MayBeAbsent reports whether a row can be without the key.
func MayBeAbsent(ctx context.Context, source Source, q qbtypes.QueryInfo, key *telemetrytypes.TelemetryFieldKey, keys map[string][]*telemetrytypes.TelemetryFieldKey) (bool, error) {
	return querybuilder.HeatmapFieldMayBeAbsent(ctx, q, &storage{Source: source}, key, keys)
}
