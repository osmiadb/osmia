// Package emittm generates the TextMate grammar osmia-sql.tmLanguage.json
// from an immutable validated model.Bundle.
//
// Invariants:
//   - Emit performs no filesystem reads and mutates no state in Bundle.
//   - All alternations are sorted deterministically (longest first, phrases by
//     word count then length then lexicographically).
//   - Every dialect keyword must appear in the collected OsmiaDB SQL keyword set.
package emittm

import (
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/tools/defgen/internal/model"
)

// FileName is the output file name of the generated TextMate grammar.
const FileName = "osmia-sql.tmLanguage.json"

var contextualSQLKeywords = []string{
	"ADD",
	"AFTER",
	"ANY",
	"ASYNC",
	"AT",
	"AUTO_INCREMENT",
	"BACKGROUND",
	"BY",
	"CASCADE",
	"CATALOG",
	"CLUSTER",
	"COLUMN",
	"CONFLICT",
	"CONSUMER",
	"DATA",
	"DEFER",
	"DELAY",
	"DELIVERY",
	"EARLIEST",
	"ENFORCED",
	"ERROR",
	"ESCAPE",
	"EXCLUDING",
	"EXISTS",
	"EXPIRES",
	"EXPRESSION",
	"EXTEND",
	"FENCE",
	"FENCED",
	"FIELD",
	"FILL",
	"FILTER",
	"FINALIZE",
	"FIRST",
	"FORCE",
	"GLOBAL",
	"HEADERS",
	"ID",
	"IF",
	"IGNORE",
	"INDEX",
	"ISSUER",
	"JOB",
	"KEY",
	"KILL",
	"LAST",
	"LATEST",
	"LEADER",
	"LEARNER",
	"LINK",
	"NAMED",
	"NODE",
	"NOTHING",
	"NULLS",
	"OF",
	"ONLY",
	"OPTIONAL",
	"ORDERING",
	"OUTBOX",
	"PAUSE",
	"PAYLOAD",
	"PIN",
	"PRIVILEGES",
	"QUERY",
	"QUEUE",
	"READ",
	"REASON",
	"REBUILD",
	"RECEIPT",
	"REDRIVE",
	"REJECT",
	"REMOVE",
	"RENAME",
	"REPLACE",
	"RESUME",
	"ROLE",
	"ROW",
	"SCHEDULE",
	"SCHEDULED",
	"SCHEMA",
	"SEEK",
	"SEQ",
	"SET",
	"SHARD",
	"SHARED",
	"SKIP",
	"START",
	"STEP",
	"STORED",
	"STREAM",
	"SUBSCRIBE",
	"SWITCH",
	"TABLE",
	"TENANT",
	"TIME",
	"TOKEN",
	"TRANSFER",
	"TRIGGER",
	"TTL",
	"TYPE",
	"UNFENCE",
	"UNIQUE",
	"UNPIN",
	"UPGRADE",
	"VALUES",
	"VISIBLE",
	"WATCH",
	"ZONE",
}

var dialectSQLKeywords = []string{
	"ACK",
	"ASYNC",
	"CANCEL",
	"CONSUMER",
	"DEFER",
	"DELAY",
	"EARLIEST",
	"EMIT",
	"ENFORCED",
	"HEADERS",
	"LATEST",
	"LINK",
	"NAK",
	"NAMED",
	"OPTIONAL",
	"OUTBOX",
	"PAYLOAD",
	"QUEUE",
	"REASON",
	"RECEIPT",
	"REDRIVE",
	"SCHEDULE",
	"SEEK",
	"SEQ",
	"SHARED",
	"STREAM",
	"SWITCH",
	"TENANT",
	"TERM",
	"TTL",
}

var dialectSQLPhrases = [][]string{
	{"ADD", "LEARNER"},
	{"ADD", "NODE"},
	{"ALTER", "CLUSTER"},
	{"ALTER", "QUEUE"},
	{"ALTER", "TOKEN", "ISSUER"},
	{"ALTER", "TOKEN"},
	{"ANY", "TENANT"},
	{"BEGIN", "CATALOG"},
	{"BEGIN", "READ", "ONLY"},
	{"CREATE", "CONSUMER"},
	{"CREATE", "QUEUE"},
	{"CREATE", "SCHEDULE"},
	{"CREATE", "STREAM"},
	{"CREATE", "TENANT", "TYPE"},
	{"CREATE", "TOKEN", "ISSUER"},
	{"CREATE", "TOKEN"},
	{"CREATE", "TYPE"},
	{"CROSS", "TENANT", "EXCLUDING", "FENCED"},
	{"CROSS", "TENANT"},
	{"DROP", "CONSUMER"},
	{"DROP", "OUTBOX"},
	{"DROP", "QUEUE"},
	{"DROP", "SCHEDULE"},
	{"DROP", "STREAM"},
	{"DROP", "TOKEN", "ISSUER"},
	{"DROP", "TOKEN"},
	{"DROP", "TYPE"},
	{"EMIT", "ASYNC"},
	{"EXCLUDING", "FENCED"},
	{"EXTEND", "ON"},
	{"FENCE", "TENANT"},
	{"FINALIZE", "UPGRADE"},
	{"FOR", "TENANT"},
	{"IN", "BACKGROUND"},
	{"KILL", "JOB"},
	{"KILL", "QUERY"},
	{"KILL", "WATCH"},
	{"ON", "ROW", "ERROR", "SKIP"},
	{"ON", "TENANT", "TYPE"},
	{"ORDERING", "KEY"},
	{"PAUSE", "BACKGROUND"},
	{"PAUSE", "CONSUMER"},
	{"PAUSE", "JOB"},
	{"PAUSE", "OUTBOX"},
	{"PAUSE", "QUEUE"},
	{"PAUSE", "SCHEDULE"},
	{"PIN", "TENANT"},
	{"PURGE", "TENANT"},
	{"REDRIVE", "CONSUMER"},
	{"REDRIVE", "FROM"},
	{"REMOVE", "LEARNER"},
	{"REMOVE", "NODE"},
	{"RESUME", "BACKGROUND"},
	{"RESUME", "CONSUMER"},
	{"RESUME", "JOB"},
	{"RESUME", "OUTBOX"},
	{"RESUME", "QUEUE"},
	{"RESUME", "SCHEDULE"},
	{"SEEK", "CONSUMER"},
	{"START", "AT"},
	{"START", "JOB", "CROSS", "TENANT"},
	{"START", "JOB"},
	{"TENANT", "KEY"},
	{"TENANT", "TYPE"},
	{"TRANSFER", "LEADER"},
	{"TRIGGER", "SCHEDULE"},
	{"TRUNCATE", "QUEUE"},
	{"TRUNCATE", "STREAM"},
	{"UNFENCE", "TENANT"},
	{"UNPIN", "TENANT"},
	{"VISIBLE", "AFTER"},
	{"VISIBLE", "AT"},
}

// ContextualSQLKeywords returns a copy of the contextual non-reserved SQL keywords.
func ContextualSQLKeywords() []string { return slices.Clone(contextualSQLKeywords) }

// DialectSQLKeywords returns a copy of the OsmiaDB dialect SQL keywords.
func DialectSQLKeywords() []string { return slices.Clone(dialectSQLKeywords) }

// Grammar is the top-level TextMate grammar JSON structure.
type Grammar struct {
	Schema      string              `json:"$schema"`
	Name        string              `json:"name"`
	DisplayName string              `json:"displayName"`
	ScopeName   string              `json:"scopeName"`
	FileTypes   []string            `json:"fileTypes"`
	Patterns    []Pattern           `json:"patterns"`
	Repository  map[string]RepoItem `json:"repository"`
}

// RepoItem wraps a repository entry's pattern list.
type RepoItem struct {
	Patterns []Pattern `json:"patterns"`
}

// Pattern represents one TextMate grammar match or begin/end rule.
type Pattern struct {
	Include       string             `json:"include,omitempty"`
	Name          string             `json:"name,omitempty"`
	Match         string             `json:"match,omitempty"`
	Begin         string             `json:"begin,omitempty"`
	End           string             `json:"end,omitempty"`
	Captures      map[string]Capture `json:"captures,omitempty"`
	BeginCaptures map[string]Capture `json:"beginCaptures,omitempty"`
	EndCaptures   map[string]Capture `json:"endCaptures,omitempty"`
	Patterns      []Pattern          `json:"patterns,omitempty"`
}

// Capture names a TextMate capture scope.
type Capture struct {
	Name string `json:"name"`
}

// Emit builds osmia-sql.tmLanguage.json from b.
func Emit(b *model.Bundle) ([]byte, error) {
	rw := b.ReservedWords()
	if rw == nil {
		return nil, fmt.Errorf("defs/reservedwords.txtpb is missing")
	}
	stmts := b.Statements()
	if stmts == nil {
		return nil, fmt.Errorf("defs/statements.txtpb is missing")
	}
	types := b.SQLTypes()
	if types == nil {
		return nil, fmt.Errorf("defs/sqltypes.txtpb is missing")
	}
	funcs := b.Functions()
	if funcs == nil {
		return nil, fmt.Errorf("defs/functions.txtpb is missing")
	}
	views := b.SystemViews()
	if views == nil {
		return nil, fmt.Errorf("defs/systemviews.txtpb is missing")
	}
	ops := b.Operators()
	if ops == nil {
		return nil, fmt.Errorf("defs/operators.txtpb is missing")
	}

	viewDefs := views.Views()
	viewNames := make([]string, 0, len(viewDefs))
	for _, v := range viewDefs {
		viewNames = append(viewNames, regexp.QuoteMeta(v.Name()))
	}
	sortLongestFirst(viewNames)

	funcDefs := funcs.Functions()
	funcNames := make([]string, 0, len(funcDefs))
	for _, f := range funcDefs {
		funcNames = append(funcNames, regexp.QuoteMeta(f.Name()))
	}
	sortLongestFirst(funcNames)

	typeSet := map[string]bool{"NULLABLE": true}
	for _, t := range types.Types() {
		typeSet[strings.ToUpper(t.Name())] = true
	}
	typeNames := make([]string, 0, len(typeSet))
	for name := range maps.Keys(typeSet) {
		typeNames = append(typeNames, regexp.QuoteMeta(name))
	}
	sortLongestFirst(typeNames)

	constantSet := map[string]bool{
		"TRUE":  true,
		"FALSE": true,
		"NULL":  true,
	}

	kwSet := map[string]bool{}
	addKeyword := func(w string) {
		u := strings.ToUpper(w)
		if !constantSet[u] && !typeSet[u] && model.IsReservedWord(u) {
			kwSet[u] = true
		}
	}
	for _, w := range rw.Words() {
		addKeyword(w)
	}
	for _, s := range stmts.Statements() {
		for w := range strings.SplitSeq(s.Name(), " ") {
			if !strings.HasSuffix(w, "()") {
				addKeyword(w)
			}
		}
	}
	for _, w := range contextualSQLKeywords {
		addKeyword(w)
	}
	for _, op := range ops.Operators() {
		for _, syn := range op.Syntax() {
			cleaned := strings.NewReplacer("[", " ", "]", " ").Replace(syn)
			for w := range strings.FieldsSeq(cleaned) {
				if model.IsReservedWord(w) {
					addKeyword(w)
				}
			}
		}
	}
	dialectWords, err := TakeDialectKeywords(kwSet, dialectSQLKeywords)
	if err != nil {
		return nil, err
	}
	keywords := make([]string, 0, len(kwSet))
	for w := range maps.Keys(kwSet) {
		keywords = append(keywords, regexp.QuoteMeta(w))
	}
	sortLongestFirst(keywords)

	phrases := make([]string, 0, len(dialectSQLPhrases))
	for _, parts := range dialectSQLPhrases {
		escaped := make([]string, len(parts))
		for i, p := range parts {
			escaped[i] = regexp.QuoteMeta(p)
		}
		phrases = append(phrases, strings.Join(escaped, `\s+`))
	}
	sortPhrases(phrases)

	symSet := map[string]bool{"=>": true}
	for _, op := range ops.Operators() {
		for _, syn := range op.Syntax() {
			if isSymbolOperator(syn) {
				symSet[syn] = true
			}
		}
	}
	rawSymbols := slices.Collect(maps.Keys(symSet))
	sortLongestFirst(rawSymbols)
	quotedSymbols := make([]string, len(rawSymbols))
	for i, s := range rawSymbols {
		quotedSymbols[i] = regexp.QuoteMeta(s)
	}

	g := Grammar{
		Schema:      "https://raw.githubusercontent.com/martinring/tmlanguage/master/tmlanguage.json",
		Name:        "osmia-sql",
		DisplayName: "OsmiaDB SQL",
		ScopeName:   "source.osmia-sql",
		FileTypes:   []string{"sql"},
		Patterns: []Pattern{
			{Include: "#comments"},
			{Include: "#strings"},
			{Include: "#quoted_identifiers"},
			{Include: "#constants"},
			{Include: "#parameters"},
			{Include: "#system_views"},
			{Include: "#functions"},
			{Include: "#constructors"},
			{Include: "#types"},
			{Include: "#dialect_phrases"},
			{Include: "#dialect_keywords"},
			{Include: "#keywords"},
			{Include: "#operators"},
			{Include: "#punctuation"},
		},
		Repository: map[string]RepoItem{
			"comments": {
				Patterns: []Pattern{
					{
						Name:  "comment.line.double-dash.sql",
						Match: `--.*$`,
					},
					{
						Include: "#block_comment",
					},
				},
			},
			"block_comment": {
				Patterns: []Pattern{
					{
						Name:          "comment.block.sql",
						Begin:         `/\*`,
						End:           `\*/`,
						BeginCaptures: map[string]Capture{"0": {Name: "punctuation.definition.comment.sql"}},
						EndCaptures:   map[string]Capture{"0": {Name: "punctuation.definition.comment.sql"}},
						Patterns:      []Pattern{{Include: "#block_comment"}},
					},
				},
			},
			"strings": {
				Patterns: []Pattern{
					{
						Name:          "string.quoted.single.bytes.sql",
						Begin:         `(?i)\bx'`,
						End:           `'`,
						BeginCaptures: map[string]Capture{"0": {Name: "punctuation.definition.string.begin.sql"}},
						EndCaptures:   map[string]Capture{"0": {Name: "punctuation.definition.string.end.sql"}},
						Patterns: []Pattern{
							{Name: "constant.character.escape.sql", Match: `''`},
						},
					},
					{
						Name:          "string.quoted.single.sql",
						Begin:         `'`,
						End:           `'`,
						BeginCaptures: map[string]Capture{"0": {Name: "punctuation.definition.string.begin.sql"}},
						EndCaptures:   map[string]Capture{"0": {Name: "punctuation.definition.string.end.sql"}},
						Patterns: []Pattern{
							{Name: "constant.character.escape.sql", Match: `''`},
						},
					},
				},
			},
			"quoted_identifiers": {
				Patterns: []Pattern{
					{
						Name:          "variable.other.quoted.sql",
						Begin:         `"`,
						End:           `"`,
						BeginCaptures: map[string]Capture{"0": {Name: "punctuation.definition.identifier.begin.sql"}},
						EndCaptures:   map[string]Capture{"0": {Name: "punctuation.definition.identifier.end.sql"}},
						Patterns: []Pattern{
							{Name: "constant.character.escape.sql", Match: `""`},
						},
					},
				},
			},
			"constants": {
				Patterns: []Pattern{
					{
						Name:  "constant.language.boolean.sql",
						Match: `(?i)(?<!\.)\b(?:TRUE|FALSE)\b`,
					},
					{
						Name:  "constant.language.null.sql",
						Match: `(?i)(?<!\.)\bNULL\b`,
					},
					{
						Name:  "constant.numeric.sql",
						Match: `\b(?:\d+\.\d*|\.\d+|\d+)(?:[eE][+-]?\d+)?\b`,
					},
				},
			},
			"parameters": {
				Patterns: []Pattern{
					{
						Name:  "variable.parameter.sql",
						Match: `\$[a-z_][a-z0-9_]*`,
					},
				},
			},
			"system_views": {
				Patterns: []Pattern{
					{
						Match: `(?i)(?<!\.)\b(system)\.(` + strings.Join(viewNames, "|") + `)\b`,
						Captures: map[string]Capture{
							"1": {Name: "entity.name.namespace.sql"},
							"2": {Name: "support.class.system-view.sql"},
						},
					},
				},
			},
			"functions": {
				Patterns: []Pattern{
					{
						Name:  "support.function.builtin.sql",
						Match: `(?i)(?<!\.)\b(?:` + strings.Join(funcNames, "|") + `)(?=\s*\()`,
					},
				},
			},
			"constructors": {
				Patterns: []Pattern{
					{
						Name:  "keyword.other.constructor.osmia.sql",
						Match: `(?i)(?<!\.)\b(?:ARRAY|MAP)(?=\s*\[)`,
					},
				},
			},
			"types": {
				Patterns: []Pattern{
					{
						Name:  "storage.type.sql",
						Match: `(?i)(?<!\.)\b(?:` + strings.Join(typeNames, "|") + `)\b`,
					},
				},
			},
			"dialect_phrases": {
				Patterns: []Pattern{
					{
						Name:  "keyword.other.osmia.sql",
						Match: `(?i)(?<!\.)\b(?:` + strings.Join(phrases, "|") + `)\b`,
					},
				},
			},
			"dialect_keywords": {
				Patterns: []Pattern{
					{
						Name:  "keyword.other.osmia.sql",
						Match: `(?i)(?<!\.)\b(?:` + strings.Join(dialectWords, "|") + `)\b`,
					},
				},
			},
			"keywords": {
				Patterns: []Pattern{
					{
						Name:  "keyword.other.sql",
						Match: `(?i)(?<!\.)\b(?:` + strings.Join(keywords, "|") + `)\b`,
					},
				},
			},
			"operators": {
				Patterns: []Pattern{
					{
						Name:  "keyword.operator.sql",
						Match: strings.Join(quotedSymbols, "|"),
					},
				},
			},
			"punctuation": {
				Patterns: []Pattern{
					{
						Name:  "punctuation.sql",
						Match: `[,;.()\[\]]`,
					},
				},
			},
		},
	}

	out, err := json.MarshalIndent(g, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(out, '\n'), nil
}

// TakeDialectKeywords removes words from keywords and returns them regexp-quoted,
// longest first. It fails when any word is absent from keywords.
func TakeDialectKeywords(keywords map[string]bool, words []string) ([]string, error) {
	out := make([]string, 0, len(words))
	for _, w := range words {
		if !keywords[w] {
			return nil, fmt.Errorf("the dialect keyword %s is not a keyword of OsmiaDB SQL", w)
		}
		delete(keywords, w)
		out = append(out, regexp.QuoteMeta(w))
	}
	sortLongestFirst(out)
	return out, nil
}

func sortLongestFirst(items []string) {
	slices.SortFunc(items, func(a, b string) int {
		if c := cmp.Compare(len(b), len(a)); c != 0 {
			return c
		}
		return cmp.Compare(a, b)
	})
}

func sortPhrases(phrases []string) {
	slices.SortFunc(phrases, func(a, b string) int {
		ca, cb := strings.Count(a, `\s+`), strings.Count(b, `\s+`)
		if c := cmp.Compare(cb, ca); c != 0 {
			return c
		}
		if c := cmp.Compare(len(b), len(a)); c != 0 {
			return c
		}
		return cmp.Compare(a, b)
	})
}

func isSymbolOperator(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		switch s[i] {
		case '+', '-', '*', '/', '%', '=', '!', '<', '>', '|':
		default:
			return false
		}
	}
	return true
}
