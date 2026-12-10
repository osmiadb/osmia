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

// otherKind returns the kind of a statement that the parser does not parse
// further, by its first keywords: the kind with the longest name that they
// spell.
func (p *parser) otherKind() (statements.Kind, bool) {
	if p.spells([]string{"CREATE", "OR", "REPLACE", "TOKEN", "ISSUER"}) {
		return statements.CreateTokenIssuer, true
	}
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
	if after := p.peekAt(3); isKeyword(after, "FOR") || after.kind == tEOF || after.kind == tSemicolon {
		switch kind {
		case statements.CreateTokenIssuer:
			return statements.CreateToken, true
		case statements.DropTokenIssuer:
			return statements.DropToken, true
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
