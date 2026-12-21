package syntax

import (
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/gen/defs/statements"
)

// statementKind is a kind of statement, with the keywords that begin it,
// such as DROP and TABLE.
type statementKind struct {
	kind  statements.Kind
	words []string
}

// statementKinds holds the kinds of statements with the keywords of their
// names. The parser finds the kind of a statement that it does not parse
// further by them. A kind whose name has a word that is not a keyword, such
// as DELETE FROM dead_letters(), is not in it: the parser parses the
// statement.
var statementKinds = func() []statementKind {
	var out []statementKind
	for _, k := range statements.All() {
		words := strings.Fields(k.Name())
		if !slices.ContainsFunc(words, func(w string) bool { return strings.HasSuffix(w, "()") }) {
			out = append(out, statementKind{kind: k, words: words})
		}
	}
	return out
}()

var issuerToTokenKind = statements.NewTable(statements.Cases[statements.Kind]{
	CreateTokenIssuer:      statements.CreateToken,
	DropTokenIssuer:        statements.DropToken,
	Select:                 statements.Kind{},
	Explain:                statements.Kind{},
	Insert:                 statements.Kind{},
	Update:                 statements.Kind{},
	Delete:                 statements.Kind{},
	TruncateTable:          statements.Kind{},
	SetAutoIncrement:       statements.Kind{},
	Emit:                   statements.Kind{},
	Cancel:                 statements.Kind{},
	Ack:                    statements.Kind{},
	Nak:                    statements.Kind{},
	Defer:                  statements.Kind{},
	Term:                   statements.Kind{},
	InsertIntoDeadLetters:  statements.Kind{},
	RedriveFromDeadLetters: statements.Kind{},
	DeleteFromDeadLetters:  statements.Kind{},
	SeekConsumer:           statements.Kind{},
	TruncateStream:         statements.Kind{},
	TruncateQueue:          statements.Kind{},
	TriggerSchedule:        statements.Kind{},
	PurgeTenant:            statements.Kind{},
	FenceTenant:            statements.Kind{},
	UnfenceTenant:          statements.Kind{},
	CreateSchema:           statements.Kind{},
	DropSchema:             statements.Kind{},
	CreateType:             statements.Kind{},
	DropType:               statements.Kind{},
	CreateTable:            statements.Kind{},
	AlterTable:             statements.Kind{},
	DropTable:              statements.Kind{},
	CreateStream:           statements.Kind{},
	AlterStream:            statements.Kind{},
	DropStream:             statements.Kind{},
	CreateQueue:            statements.Kind{},
	AlterQueue:             statements.Kind{},
	DropQueue:              statements.Kind{},
	CreateConsumer:         statements.Kind{},
	AlterConsumer:          statements.Kind{},
	DropConsumer:           statements.Kind{},
	CreateSchedule:         statements.Kind{},
	AlterSchedule:          statements.Kind{},
	DropSchedule:           statements.Kind{},
	CreateRole:             statements.Kind{},
	DropRole:               statements.Kind{},
	Grant:                  statements.Kind{},
	Revoke:                 statements.Kind{},
	CreateToken:            statements.Kind{},
	DropToken:              statements.Kind{},
	AlterTokenIssuer:       statements.Kind{},
	StartJob:               statements.Kind{},
	PauseJob:               statements.Kind{},
	ResumeJob:              statements.Kind{},
	KillJob:                statements.Kind{},
	PauseConsumer:          statements.Kind{},
	ResumeConsumer:         statements.Kind{},
	PauseQueue:             statements.Kind{},
	ResumeQueue:            statements.Kind{},
	PauseSchedule:          statements.Kind{},
	ResumeSchedule:         statements.Kind{},
	PauseOutbox:            statements.Kind{},
	ResumeOutbox:           statements.Kind{},
	DropOutbox:             statements.Kind{},
	KillQuery:              statements.Kind{},
	AlterCluster:           statements.Kind{},
	Begin:                  statements.Kind{},
	Commit:                 statements.Kind{},
	Rollback:               statements.Kind{},
	ExtendOn:               statements.Kind{},
})

// otherKind returns the kind of a statement that the parser does not parse
// further, by its first keywords: the kind with the longest name that they
// spell.
func (p *parser) otherKind() (statements.Kind, bool) {
	var kind statements.Kind
	n := 0
	for _, k := range statementKinds {
		if len(k.words) > n && p.spells(k.words) {
			kind, n = k.kind, len(k.words)
		}
	}
	if n == 0 {
		return statements.Kind{}, false
	}
	// TOKEN ISSUER is a kind of object of its own. CREATE TOKEN and DROP
	// TOKEN name a token, which can itself be named "issuer": the word
	// after the name tells the two apart.
	if after := p.peekAt(3); isKeyword(after, "FOR") || isKeyword(after, "WITH") || after.kind == tEOF || after.kind == tSemicolon {
		if tok := issuerToTokenKind.Get(kind); tok != (statements.Kind{}) {
			return tok, true
		}
	}
	return kind, true
}

// spells reports whether the next tokens are the keywords words.
func (p *parser) spells(words []string) bool {
	for i, w := range words {
		if !isWord(p.peekAt(i), w) {
			return false
		}
	}
	return true
}

// beginsKind reports whether the token t is the first keyword of a kind of
// statement.
func beginsKind(t token) bool {
	return slices.ContainsFunc(statementKinds, func(k statementKind) bool { return isWord(t, k.words[0]) })
}
