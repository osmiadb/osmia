package main

import (
	"cmp"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
)

// tmLanguageFile is the file name of the generated TextMate grammar for
// OsmiaDB SQL. Shiki and editors that read TextMate grammars load this file.
const tmLanguageFile = "osmia-sql.tmLanguage.json"

// contextualSQLKeywords are the non-reserved SQL keywords that OsmiaDB SQL
// clauses use beyond defs/reservedwords.txtpb and the leading keywords in
// defs/statements.txtpb.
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
	"DEDUP",
	"DEFER",
	"DELAY",
	"DELIVERY",
	"EARLIEST",
	"ENFORCED",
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
	"SCHEDULE",
	"SCHEDULED",
	"SCHEMA",
	"SEEK",
	"SEQ",
	"SET",
	"SHARD",
	"SHARED",
	"START",
	"STEP",
	"STORED",
	"STREAM",
	"SUBJECT",
	"SUBSCRIBE",
	"SWITCH",
	"TABLE",
	"TENANT",
	"TIME",
	"TOKEN",
	"TRAIL",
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

// dialectSQLKeywords are the single words of the data model and the event
// model of OsmiaDB SQL: tenants, shared tables, links, TTL, Trails, Streams,
// Consumers, Schedules, and the statements and clauses that act on events.
// They receive the same sub-scope as dialectSQLPhrases. Each must be a
// keyword of OsmiaDB SQL.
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
	"TRAIL",
	"TTL",
}

// dialectSQLPhrases are multi-word OsmiaDB SQL clauses that receive a
// dedicated sub-scope under keyword.other so a theme can highlight dialect
// constructs while standard TextMate themes still color them as keywords.
// Clauses that standard SQL also has, such as PRIMARY KEY, are not here.
var dialectSQLPhrases = [][]string{
	{"ADD", "LEARNER"},
	{"ADD", "NODE"},
	{"ALTER", "CLUSTER"},
	{"ALTER", "QUEUE"},
	{"ALTER", "TOKEN", "ISSUER"},
	{"ALTER", "TOKEN"},
	{"ALTER", "TRAIL"},
	{"ANY", "TENANT"},
	{"APPEND", "ONLY"},
	{"BEGIN", "CATALOG"},
	{"BEGIN", "READ", "ONLY"},
	{"CREATE", "APPEND", "ONLY", "TABLE"},
	{"CREATE", "CONSUMER"},
	{"CREATE", "QUEUE"},
	{"CREATE", "SCHEDULE"},
	{"CREATE", "STREAM"},
	{"CREATE", "TENANT", "TYPE"},
	{"CREATE", "TOKEN", "ISSUER"},
	{"CREATE", "TOKEN"},
	{"CREATE", "TRAIL"},
	{"CREATE", "TYPE"},
	{"CROSS", "TENANT", "EXCLUDING", "FENCED"},
	{"CROSS", "TENANT"},
	{"DEDUP", "KEY"},
	{"DROP", "CONSUMER"},
	{"DROP", "OUTBOX"},
	{"DROP", "QUEUE"},
	{"DROP", "SCHEDULE"},
	{"DROP", "STREAM"},
	{"DROP", "TOKEN", "ISSUER"},
	{"DROP", "TOKEN"},
	{"DROP", "TRAIL"},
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
	{"ON", "TENANT", "TYPE"},
	{"ORDERING", "KEY"},
	{"PAUSE", "BACKGROUND"},
	{"PAUSE", "CONSUMER"},
	{"PAUSE", "JOB"},
	{"PAUSE", "OUTBOX"},
	{"PAUSE", "QUEUE"},
	{"PAUSE", "SCHEDULE"},
	{"PIN", "TENANT"},
	{"PURGE", "SUBJECT"},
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
	{"SUBJECT", "KEY"},
	{"TENANT", "KEY"},
	{"TENANT", "TYPE"},
	{"TIME", "INDEX"},
	{"TIME", "KEY"},
	{"TRANSFER", "LEADER"},
	{"TRIGGER", "SCHEDULE"},
	{"TRUNCATE", "QUEUE"},
	{"TRUNCATE", "STREAM"},
	{"TRUNCATE", "TRAIL"},
	{"UNFENCE", "TENANT"},
	{"UNPIN", "TENANT"},
	{"VISIBLE", "AFTER"},
	{"VISIBLE", "AT"},
}

type tmGrammar struct {
	Schema      string                `json:"$schema"`
	Name        string                `json:"name"`
	DisplayName string                `json:"displayName"`
	ScopeName   string                `json:"scopeName"`
	FileTypes   []string              `json:"fileTypes"`
	Patterns    []tmPattern           `json:"patterns"`
	Repository  map[string]tmRepoItem `json:"repository"`
}

type tmRepoItem struct {
	Patterns []tmPattern `json:"patterns"`
}

type tmPattern struct {
	Include       string               `json:"include,omitempty"`
	Name          string               `json:"name,omitempty"`
	Match         string               `json:"match,omitempty"`
	Begin         string               `json:"begin,omitempty"`
	End           string               `json:"end,omitempty"`
	Captures      map[string]tmCapture `json:"captures,omitempty"`
	BeginCaptures map[string]tmCapture `json:"beginCaptures,omitempty"`
	EndCaptures   map[string]tmCapture `json:"endCaptures,omitempty"`
	Patterns      []tmPattern          `json:"patterns,omitempty"`
}

type tmCapture struct {
	Name string `json:"name"`
}

// buildTextMateGrammar builds osmia-sql.tmLanguage.json from the validated
// SQL definition lists.
func buildTextMateGrammar(lists map[string]source) ([]byte, error) {
	rw, ok := lists["defs/reservedwords.txtpb"].(*reservedWordList)
	if !ok {
		return nil, fmt.Errorf("defs/reservedwords.txtpb is missing")
	}
	stmts, ok := lists["defs/statements.txtpb"].(*statementList)
	if !ok {
		return nil, fmt.Errorf("defs/statements.txtpb is missing")
	}
	types, ok := lists["defs/sqltypes.txtpb"].(*sqlTypeList)
	if !ok {
		return nil, fmt.Errorf("defs/sqltypes.txtpb is missing")
	}
	funcs, ok := lists["defs/functions.txtpb"].(*functionList)
	if !ok {
		return nil, fmt.Errorf("defs/functions.txtpb is missing")
	}
	views, ok := lists["defs/systemviews.txtpb"].(*systemViewList)
	if !ok {
		return nil, fmt.Errorf("defs/systemviews.txtpb is missing")
	}
	ops, ok := lists["defs/operators.txtpb"].(*operatorList)
	if !ok {
		return nil, fmt.Errorf("defs/operators.txtpb is missing")
	}

	viewNames := make([]string, 0, len(views.views))
	for _, v := range views.views {
		viewNames = append(viewNames, regexp.QuoteMeta(v.name))
	}
	sortLongestFirst(viewNames)

	funcNames := make([]string, 0, len(funcs.functions))
	for _, f := range funcs.functions {
		funcNames = append(funcNames, regexp.QuoteMeta(f.name))
	}
	sortLongestFirst(funcNames)

	typeSet := map[string]bool{"NULLABLE": true}
	for _, t := range types.types {
		typeSet[strings.ToUpper(t.name)] = true
	}
	typeNames := make([]string, 0, len(typeSet))
	for name := range typeSet {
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
		if !constantSet[u] && !typeSet[u] && reservedWordRE.MatchString(u) {
			kwSet[u] = true
		}
	}
	for _, w := range rw.words {
		addKeyword(w)
	}
	for _, s := range stmts.statements {
		for w := range strings.SplitSeq(s.name, " ") {
			if !strings.HasSuffix(w, "()") {
				addKeyword(w)
			}
		}
	}
	for _, w := range contextualSQLKeywords {
		addKeyword(w)
	}
	for _, op := range ops.operators {
		for _, syn := range op.syntax {
			cleaned := strings.NewReplacer("[", " ", "]", " ").Replace(syn)
			for w := range strings.FieldsSeq(cleaned) {
				if reservedWordRE.MatchString(w) {
					addKeyword(w)
				}
			}
		}
	}
	dialectWords, err := takeDialectKeywords(kwSet, dialectSQLKeywords)
	if err != nil {
		return nil, err
	}
	keywords := make([]string, 0, len(kwSet))
	for w := range kwSet {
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
	for _, op := range ops.operators {
		for _, syn := range op.syntax {
			if isSymbolOperator(syn) {
				symSet[syn] = true
			}
		}
	}
	rawSymbols := make([]string, 0, len(symSet))
	for s := range symSet {
		rawSymbols = append(rawSymbols, s)
	}
	sortLongestFirst(rawSymbols)
	quotedSymbols := make([]string, len(rawSymbols))
	for i, s := range rawSymbols {
		quotedSymbols[i] = regexp.QuoteMeta(s)
	}

	g := tmGrammar{
		Schema:      "https://raw.githubusercontent.com/martinring/tmlanguage/master/tmlanguage.json",
		Name:        "osmia-sql",
		DisplayName: "OsmiaDB SQL",
		ScopeName:   "source.osmia-sql",
		FileTypes:   []string{"sql"},
		Patterns: []tmPattern{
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
		Repository: map[string]tmRepoItem{
			"comments": {
				Patterns: []tmPattern{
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
				Patterns: []tmPattern{
					{
						Name:          "comment.block.sql",
						Begin:         `/\*`,
						End:           `\*/`,
						BeginCaptures: map[string]tmCapture{"0": {Name: "punctuation.definition.comment.sql"}},
						EndCaptures:   map[string]tmCapture{"0": {Name: "punctuation.definition.comment.sql"}},
						Patterns:      []tmPattern{{Include: "#block_comment"}},
					},
				},
			},
			"strings": {
				Patterns: []tmPattern{
					{
						Name:          "string.quoted.single.bytes.sql",
						Begin:         `(?i)\bx'`,
						End:           `'`,
						BeginCaptures: map[string]tmCapture{"0": {Name: "punctuation.definition.string.begin.sql"}},
						EndCaptures:   map[string]tmCapture{"0": {Name: "punctuation.definition.string.end.sql"}},
						Patterns: []tmPattern{
							{Name: "constant.character.escape.sql", Match: `''`},
						},
					},
					{
						Name:          "string.quoted.single.sql",
						Begin:         `'`,
						End:           `'`,
						BeginCaptures: map[string]tmCapture{"0": {Name: "punctuation.definition.string.begin.sql"}},
						EndCaptures:   map[string]tmCapture{"0": {Name: "punctuation.definition.string.end.sql"}},
						Patterns: []tmPattern{
							{Name: "constant.character.escape.sql", Match: `''`},
						},
					},
				},
			},
			"quoted_identifiers": {
				Patterns: []tmPattern{
					{
						Name:          "variable.other.quoted.sql",
						Begin:         `"`,
						End:           `"`,
						BeginCaptures: map[string]tmCapture{"0": {Name: "punctuation.definition.identifier.begin.sql"}},
						EndCaptures:   map[string]tmCapture{"0": {Name: "punctuation.definition.identifier.end.sql"}},
						Patterns: []tmPattern{
							{Name: "constant.character.escape.sql", Match: `""`},
						},
					},
				},
			},
			"constants": {
				Patterns: []tmPattern{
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
				Patterns: []tmPattern{
					{
						Name:  "variable.parameter.sql",
						Match: `\$[a-z_][a-z0-9_]*|\?`,
					},
				},
			},
			"system_views": {
				Patterns: []tmPattern{
					{
						Match: `(?i)(?<!\.)\b(system)\.(` + strings.Join(viewNames, "|") + `)\b`,
						Captures: map[string]tmCapture{
							"1": {Name: "entity.name.namespace.sql"},
							"2": {Name: "support.class.system-view.sql"},
						},
					},
				},
			},
			"functions": {
				Patterns: []tmPattern{
					{
						Name:  "support.function.builtin.sql",
						Match: `(?i)(?<!\.)\b(?:` + strings.Join(funcNames, "|") + `)(?=\s*\()`,
					},
				},
			},
			"constructors": {
				Patterns: []tmPattern{
					{
						Name:  "keyword.other.constructor.osmia.sql",
						Match: `(?i)(?<!\.)\b(?:ARRAY|MAP)(?=\s*\[)`,
					},
				},
			},
			"types": {
				Patterns: []tmPattern{
					{
						Name:  "storage.type.sql",
						Match: `(?i)(?<!\.)\b(?:` + strings.Join(typeNames, "|") + `)\b`,
					},
				},
			},
			"dialect_phrases": {
				Patterns: []tmPattern{
					{
						Name:  "keyword.other.osmia.sql",
						Match: `(?i)(?<!\.)\b(?:` + strings.Join(phrases, "|") + `)\b`,
					},
				},
			},
			"dialect_keywords": {
				Patterns: []tmPattern{
					{
						Name:  "keyword.other.osmia.sql",
						Match: `(?i)(?<!\.)\b(?:` + strings.Join(dialectWords, "|") + `)\b`,
					},
				},
			},
			"keywords": {
				Patterns: []tmPattern{
					{
						Name:  "keyword.other.sql",
						Match: `(?i)(?<!\.)\b(?:` + strings.Join(keywords, "|") + `)\b`,
					},
				},
			},
			"operators": {
				Patterns: []tmPattern{
					{
						Name:  "keyword.operator.sql",
						Match: strings.Join(quotedSymbols, "|"),
					},
				},
			},
			"punctuation": {
				Patterns: []tmPattern{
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

// takeDialectKeywords removes words from keywords, and returns them quoted for
// a regular expression, longest first. It fails when a word is not in
// keywords, because the grammar would then give the dialect scope to a word
// that OsmiaDB SQL does not have.
func takeDialectKeywords(keywords map[string]bool, words []string) ([]string, error) {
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
