package syntax

import "github.com/osmiadb/osmia/internal/gen/defs/statements"

// SplitScript splits text into statements at each ';' that is not in a
// string literal, a bytes literal, a quoted name, or a comment. It returns
// the text of each statement without its ';', and the text after the last
// ';' as rest. It leaves out a statement that has only white space and
// comments. When rest has a literal, a quoted name, or a comment that does
// not close, rest holds it, because more text can close it.
func SplitScript(text string) (statements []string, rest string) {
	l := lexer{src: text}
	start := 0
	for {
		if !skipped(func() { l.skipSpace() }) {
			return statements, text[start:]
		}
		if l.off >= len(text) {
			return statements, text[start:]
		}
		switch c := text[l.off]; c {
		case ';':
			if s := text[start:l.off]; !Blank(s) {
				statements = append(statements, s)
			}
			l.off++
			start = l.off
		case '\'', '"':
			if !skipped(func() { l.quoted(l.off, c, "") }) {
				return statements, text[start:]
			}
		default:
			l.off++
		}
	}
}

// skipped runs skip, and returns false when skip stops at text that does not
// close.
func skipped(skip func()) (ok bool) {
	defer func() {
		if r := recover(); r != nil {
			if _, isErr := r.(*Error); !isErr {
				panic(r)
			}
			ok = false
		}
	}()
	skip()
	return true
}

// Blank says whether text has only white space and comments. A comment that
// does not close is not blank.
func Blank(text string) bool {
	l := lexer{src: text}
	return skipped(func() { l.skipSpace() }) && l.off >= len(text)
}

// TxControl is a statement that begins or ends an interactive transaction
// in the CLI: BEGIN [CATALOG | [READ ONLY] [FOR TENANT [<type>] '<tenant ID>']],
// COMMIT, or ROLLBACK. The CLI does not send it to the server as SQL.
type TxControl struct {
	// Kind is statements.Begin, statements.Commit, or statements.Rollback.
	Kind statements.Kind
	// Catalog says whether the statement is BEGIN CATALOG.
	Catalog bool
	// ReadOnly says whether the statement is BEGIN READ ONLY.
	ReadOnly bool
	// Tenant is the tenant of BEGIN FOR TENANT, or nil.
	Tenant *ForTenant
}

// ForTenant is the tenant that FOR TENANT of BEGIN names: the name of a
// tenant type and a tenant ID.
type ForTenant struct {
	// Type is the name of the tenant type, with or without its namespace,
	// or nil when the statement leaves it out.
	Type *ObjectName
	// ID is the tenant ID.
	ID string
}

// ParseTxControl reads a statement that begins with BEGIN, COMMIT, or
// ROLLBACK. ok is false when the statement begins with another word. err is
// not nil when the rest of the statement is not valid, which includes an
// empty tenant ID after FOR TENANT. The statement can end with ';'.
func ParseTxControl(sql string) (tc TxControl, ok bool, err *Error) {
	p := &parser{lex: lexer{src: sql}}
	defer func() {
		if r := recover(); r != nil {
			e, isErr := r.(*Error)
			if !isErr {
				panic(r)
			}
			tc, ok, err = TxControl{}, true, e
		}
	}()
	switch first := p.peek(); {
	case isWord(first, "BEGIN"):
		tc.Kind = statements.Begin
	case isWord(first, "COMMIT"):
		tc.Kind = statements.Commit
	case isWord(first, "ROLLBACK"):
		tc.Kind = statements.Rollback
	default:
		return TxControl{}, false, nil
	}
	p.advance()
	if tc.Kind == statements.Begin {
		switch {
		case p.acceptKeyword("CATALOG"):
			tc.Catalog = true
		case p.acceptKeyword("READ"):
			if !p.acceptKeyword("ONLY") {
				p.unexpected("ONLY")
			}
			tc.ReadOnly = true
		}
		if !tc.Catalog && p.acceptKeyword("FOR") {
			if !p.acceptKeyword("TENANT") {
				p.unexpected("TENANT")
			}
			var typ *ObjectName
			if p.peek().kind != tString {
				typ = p.objectName("the name of a tenant type")
			}
			id := p.expect(tString)
			if id.text == "" {
				fail(id.pos, "the tenant ID of FOR TENANT is empty; a tenant ID is not empty")
			}
			tc.Tenant = &ForTenant{Type: typ, ID: id.text}
		}
	}
	if p.peek().kind == tSemicolon {
		p.advance()
	}
	if p.peek().kind != tEOF {
		p.unexpected("the end of the statement")
	}
	return tc, true, nil
}

// ParseObjectName reads text as the name of an object, with or without its
// namespace, and nothing else.
func ParseObjectName(text string) (name *ObjectName, err *Error) {
	p := &parser{lex: lexer{src: text}}
	defer func() {
		if r := recover(); r != nil {
			e, isErr := r.(*Error)
			if !isErr {
				panic(r)
			}
			name, err = nil, e
		}
	}()
	name = p.objectName("the name of an object")
	if p.peek().kind != tEOF {
		p.unexpected("the end of the name")
	}
	return name, nil
}
