package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/yuin/goldmark/ast"
	"github.com/yuin/goldmark/text"

	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// placeholder matches a part that the reader replaces, such as <table> or
// <tenant ID>. The syntax of a statement has them, and an example does not.
// "<>", "<=", and a "<" followed by a space are operators.
var placeholder = regexp.MustCompile(`<[^\s<>=](?:[^<>\n]*[^\s<>=])?>`)

// optionalClause matches an optional uppercase keyword clause in syntax
// notation, such as [FORCE] or [IF NOT EXISTS].
var optionalClause = regexp.MustCompile(`(?:^|\s)\[[A-Z]+(?:\s+[A-Z]+)*\]`)

// hasOptionalClause reports whether code (with comments and quoted text
// blanked) holds an optional keyword clause rather than an ARRAY[...] or
// MAP[...] literal.
func hasOptionalClause(code string) bool {
	for _, loc := range optionalClause.FindAllStringIndex(code, -1) {
		bracket := loc[0]
		if code[bracket] != '[' {
			bracket++
		}
		prev := strings.TrimRight(code[:bracket], " \t\n\r")
		j := len(prev)
		for j > 0 && isWordByte(prev[j-1]) {
			j--
		}
		w := prev[j:]
		if !strings.EqualFold(w, "ARRAY") && !strings.EqualFold(w, "MAP") {
			return true
		}
	}
	return false
}

// checkSQL parses the SQL examples of the Markdown files under root. It
// checks each statement of a fenced code block with the language sql whose
// kind the parser parses in full. It does not check the statements that
// unchecked names. It does not check a statement that begins with no keyword
// of a kind, such as a column definition shown alone.
func checkSQL(root string) ([]problem, error) {
	files, err := markdownFiles(root)
	if err != nil {
		return nil, err
	}
	var problems []problem
	for _, file := range files {
		src, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(file)))
		if err != nil {
			return nil, err
		}
		for _, b := range sqlBlocks(src) {
			for _, s := range splitStatements(b.text) {
				msg, at := checkStatement(s)
				if msg != "" {
					problems = append(problems, problem{file: file, line: b.line(s.start + at), msg: msg})
				}
			}
		}
	}
	return problems, nil
}

// checkStatement returns why the statement fails the check, with the offset
// in the statement that the reason points to, or "" when it passes or is not
// checked.
func checkStatement(s statement) (string, int) {
	if unchecked(s) {
		return "", 0
	}
	_, perr := syntax.Parse(s.text)
	if perr == nil {
		return "", 0
	}
	kind := leadingKind(s.code)
	if kind == (statements.Kind{}) || !parsedInFull(kind) {
		return "", 0
	}
	at, ok := perr.Offset()
	if !ok {
		at = s.first
	}
	return fmt.Sprintf("the %s example does not parse: %s", kind, perr.Error()), at
}

// unchecked reports whether the statement is not an example to parse: it
// holds "..." outside its quotes and comments, which leaves out a part, or
// it is the syntax of a statement, which holds a placeholder such as <table>,
// an optional clause such as [FORCE], or a choice such as { A | B }. A "..."
// inside a quoted string is a value of the example, which is checked.
func unchecked(s statement) bool {
	return strings.Contains(s.code, "...") || placeholder.MatchString(s.prose) || strings.Contains(s.code, "{") || hasOptionalClause(s.code)
}

// needsNameProbe reports the statement kinds whose bare name needs a dummy
// trailing identifier when probing parsedInFull.
var needsNameProbe = statements.NewTable(statements.Cases[bool]{
	CreateTokenIssuer:      true,
	AlterTokenIssuer:       true,
	DropTokenIssuer:        true,
	Select:                 false,
	Explain:                false,
	Insert:                 false,
	Update:                 false,
	Delete:                 false,
	TruncateTable:          false,
	SetAutoIncrement:       false,
	Emit:                   false,
	Cancel:                 false,
	Ack:                    false,
	Nak:                    false,
	Defer:                  false,
	Term:                   false,
	InsertIntoDeadLetters:  false,
	RedriveFromDeadLetters: false,
	DeleteFromDeadLetters:  false,
	TruncateEvent:          false,
	TruncateStream:         false,
	TruncateQueue:          false,
	TriggerSchedule:        false,
	PurgeTenant:            false,
	FenceTenant:            false,
	UnfenceTenant:          false,
	CreateSchema:           false,
	DropSchema:             false,
	CreateType:             false,
	DropType:               false,
	CreateTable:            false,
	AlterTable:             false,
	DropTable:              false,
	CreateEvent:            false,
	AlterEvent:             false,
	DropEvent:              false,
	CreateStream:           false,
	AlterStream:            false,
	DropStream:             false,
	CreateQueue:            false,
	AlterQueue:             false,
	DropQueue:              false,
	CreateConsumer:         false,
	AlterConsumer:          false,
	DropConsumer:           false,
	CreateSchedule:         false,
	AlterSchedule:          false,
	DropSchedule:           false,
	CreateRole:             false,
	DropRole:               false,
	Grant:                  false,
	Revoke:                 false,
	CreateToken:            false,
	AlterToken:             false,
	DropToken:              false,
	StartJob:               false,
	PauseJob:               false,
	ResumeJob:              false,
	KillJob:                false,
	PauseConsumer:          false,
	ResumeConsumer:         false,
	PauseQueue:             false,
	ResumeQueue:            false,
	PauseSchedule:          false,
	ResumeSchedule:         false,
	PauseOutbox:            false,
	ResumeOutbox:           false,
	PauseBackground:        false,
	ResumeBackground:       false,
	DropOutbox:             false,
	KillQuery:              false,
	KillWatch:              false,
	AlterCluster:           false,
	Begin:                  false,
	Commit:                 false,
	Rollback:               false,
})

// parsedInFull reports whether the parser parses the statements of the kind
// in full. The parser reads only the first keywords of the other kinds, and
// so gives no reason to trust an error in one of them. The name of a kind is
// its first keywords: the parser answers them with an Unparsed statement when
// it does not parse the kind.
func parsedInFull(kind statements.Kind) bool {
	probe := kind.Name()
	if needsNameProbe.Get(kind) {
		// Append an identifier so bare "TOKEN ISSUER" is not parsed as a static
		// token literally named "issuer".
		probe += " foo"
	}
	parsed, err := syntax.Parse(probe)
	if err != nil {
		return true
	}
	_, unparsed := parsed.Statement.(*syntax.Unparsed)
	return !unparsed && parsed.Statement.Kind() == kind
}

// leadingKind returns the kind that the first keywords of the statement name,
// or the zero Kind. The code has its comments and the contents of its quotes
// blanked. It serves a statement that does not parse, which has no kind from
// the parser.
func leadingKind(code string) statements.Kind {
	words := wordsOf(strings.ToUpper(code), 3)
	if len(words) == 0 {
		if strings.HasPrefix(strings.TrimSpace(code), "(") {
			return statements.Select
		}
		return statements.Kind{}
	}
	if words[0] == "WITH" || words[0] == "CROSS" {
		return statements.Select
	}
	var best statements.Kind
	bestLen := 0
	for _, k := range statements.All() {
		name := wordsOf(k.Name(), 3)
		if len(name) > bestLen && len(name) <= len(words) && equalWords(name, words[:len(name)]) {
			best, bestLen = k, len(name)
		}
	}
	return best
}

// wordsOf returns up to n words at the start of s. A word is a run of
// letters, digits, and underscores. Only white space may come between two
// words; another character ends the list.
func wordsOf(s string, n int) []string {
	var out []string
	i := 0
	for len(out) < n {
		for i < len(s) && isSpace(s[i]) {
			i++
		}
		j := i
		for j < len(s) && isWordByte(s[j]) {
			j++
		}
		if j == i {
			break
		}
		out = append(out, s[i:j])
		i = j
		if i < len(s) && !isSpace(s[i]) {
			break
		}
	}
	return out
}

func equalWords(a, b []string) bool {
	for i := range a {
		if !strings.EqualFold(a[i], b[i]) {
			return false
		}
	}
	return true
}

func isSpace(c byte) bool { return c == ' ' || c == '\t' || c == '\n' || c == '\r' }

func isWordByte(c byte) bool {
	return c == '_' || c >= '0' && c <= '9' || c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z'
}

// sqlBlock is the text of a fenced code block with the language sql.
type sqlBlock struct {
	text string
	// starts holds the offset in text where each line begins, and lines the
	// number of that line in the file.
	starts []int
	lines  []int
}

// line returns the number of the line in the file of an offset in the text.
func (b sqlBlock) line(off int) int {
	i := len(b.starts) - 1
	for i > 0 && b.starts[i] > off {
		i--
	}
	return b.lines[i]
}

func sqlBlocks(src []byte) []sqlBlock {
	var blocks []sqlBlock
	tree := markdown.Parser().Parse(text.NewReader(src))
	// The walk returns no error, because the function returns none.
	_ = ast.Walk(tree, func(n ast.Node, entering bool) (ast.WalkStatus, error) {
		cb, ok := n.(*ast.FencedCodeBlock)
		if !entering || !ok || string(cb.Language(src)) != "sql" {
			return ast.WalkContinue, nil
		}
		var b sqlBlock
		var sb strings.Builder
		for i := 0; i < cb.Lines().Len(); i++ {
			seg := cb.Lines().At(i)
			b.starts = append(b.starts, sb.Len())
			b.lines = append(b.lines, bytes.Count(src[:seg.Start], []byte("\n"))+1)
			sb.Write(seg.Value(src))
		}
		b.text = sb.String()
		if len(b.starts) > 0 {
			blocks = append(blocks, b)
		}
		return ast.WalkSkipChildren, nil
	})
	return blocks
}

// statement is one statement of a block.
type statement struct {
	// start is the offset of the statement in the block, and first the offset
	// in the statement of its first character that is not white space or a
	// comment.
	start, first int
	// text is the statement without its ';'. prose is the text with its
	// comments blanked, and code is prose with the contents of its quotes
	// blanked as well. Blanking keeps the offsets.
	text, prose, code string
}

// splitStatements splits a block at each ';' outside quotes and comments. It
// drops the parts that hold only white space and comments.
func splitStatements(block string) []statement {
	prose := []byte(block)
	code := []byte(block)
	blank := func(b []byte, from, to int) {
		for k := from; k < to; k++ {
			if b[k] != '\n' {
				b[k] = ' '
			}
		}
	}
	var out []statement
	start := 0
	keep := func(end int) {
		c := string(code[start:end])
		if t := strings.TrimSpace(c); t != "" {
			out = append(out, statement{
				start: start,
				first: strings.Index(c, t[:1]),
				text:  block[start:end],
				prose: string(prose[start:end]),
				code:  c,
			})
		}
	}
	for i := 0; i < len(block); i++ {
		switch {
		case block[i] == '\'' || block[i] == '"':
			// A doubled quote inside a quote ends it and begins it again, so
			// the scan stays in step.
			end := len(block)
			if j := strings.IndexByte(block[i+1:], block[i]); j >= 0 {
				end = i + 1 + j
			}
			blank(code, i+1, end)
			i = end
		case strings.HasPrefix(block[i:], "--"):
			end := len(block)
			if j := strings.IndexByte(block[i:], '\n'); j >= 0 {
				end = i + j
			}
			blank(prose, i, end)
			blank(code, i, end)
			i = end - 1
		case strings.HasPrefix(block[i:], "/*"):
			end := len(block)
			if j := strings.Index(block[i+2:], "*/"); j >= 0 {
				end = i + 2 + j + 2
			}
			blank(prose, i, end)
			blank(code, i, end)
			i = end - 1
		case block[i] == ';':
			keep(i)
			start = i + 1
		}
	}
	keep(len(block))
	return out
}
