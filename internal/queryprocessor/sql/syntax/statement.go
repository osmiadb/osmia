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
	Select:                 statements.Select,
	Explain:                statements.Explain,
	Insert:                 statements.Insert,
	Update:                 statements.Update,
	Delete:                 statements.Delete,
	TruncateTable:          statements.TruncateTable,
	SetAutoIncrement:       statements.SetAutoIncrement,
	Emit:                   statements.Emit,
	Cancel:                 statements.Cancel,
	Ack:                    statements.Ack,
	Nak:                    statements.Nak,
	Defer:                  statements.Defer,
	Term:                   statements.Term,
	InsertIntoDeadLetters:  statements.InsertIntoDeadLetters,
	RedriveFromDeadLetters: statements.RedriveFromDeadLetters,
	DeleteFromDeadLetters:  statements.DeleteFromDeadLetters,
	SeekConsumer:           statements.SeekConsumer,
	TruncateStream:         statements.TruncateStream,
	TruncateQueue:          statements.TruncateQueue,
	TriggerSchedule:        statements.TriggerSchedule,
	PurgeTenant:            statements.PurgeTenant,
	FenceTenant:            statements.FenceTenant,
	UnfenceTenant:          statements.UnfenceTenant,
	CreateSchema:           statements.CreateSchema,
	DropSchema:             statements.DropSchema,
	CreateType:             statements.CreateType,
	DropType:               statements.DropType,
	CreateTable:            statements.CreateTable,
	AlterTable:             statements.AlterTable,
	DropTable:              statements.DropTable,
	CreateStream:           statements.CreateStream,
	AlterStream:            statements.AlterStream,
	DropStream:             statements.DropStream,
	CreateQueue:            statements.CreateQueue,
	AlterQueue:             statements.AlterQueue,
	DropQueue:              statements.DropQueue,
	CreateConsumer:         statements.CreateConsumer,
	AlterConsumer:          statements.AlterConsumer,
	DropConsumer:           statements.DropConsumer,
	CreateSchedule:         statements.CreateSchedule,
	AlterSchedule:          statements.AlterSchedule,
	DropSchedule:           statements.DropSchedule,
	CreateRole:             statements.CreateRole,
	DropRole:               statements.DropRole,
	Grant:                  statements.Grant,
	Revoke:                 statements.Revoke,
	CreateToken:            statements.CreateToken,
	AlterToken:             statements.AlterToken,
	DropToken:              statements.DropToken,
	AlterTokenIssuer:       statements.AlterToken,
	StartJob:               statements.StartJob,
	PauseJob:               statements.PauseJob,
	ResumeJob:              statements.ResumeJob,
	KillJob:                statements.KillJob,
	PauseConsumer:          statements.PauseConsumer,
	ResumeConsumer:         statements.ResumeConsumer,
	PauseQueue:             statements.PauseQueue,
	ResumeQueue:            statements.ResumeQueue,
	PauseSchedule:          statements.PauseSchedule,
	ResumeSchedule:         statements.ResumeSchedule,
	PauseOutbox:            statements.PauseOutbox,
	ResumeOutbox:           statements.ResumeOutbox,
	DropOutbox:             statements.DropOutbox,
	KillQuery:              statements.KillQuery,
	AlterCluster:           statements.AlterCluster,
	Begin:                  statements.Begin,
	Commit:                 statements.Commit,
	Rollback:               statements.Rollback,
	ExtendOn:               statements.ExtendOn,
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
	// TOKEN ISSUER is a kind of object of its own. CREATE TOKEN, ALTER
	// TOKEN, and DROP TOKEN name a token, which can itself be named
	// "issuer": the tokens after the name tell the two apart.
	if after := p.peekAt(3); isKeyword(after, "FOR") || isKeyword(after, "WITH") || (kind == statements.AlterTokenIssuer && isWord(after, "SET") && p.peekAt(4).kind == tLParen) || after.kind == tEOF || after.kind == tSemicolon {
		return issuerToTokenKind.Get(kind), true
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
