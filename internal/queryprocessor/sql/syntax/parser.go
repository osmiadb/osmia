// Package syntax parses one SQL statement into a syntax tree.
//
// The parser is a hand-written lexer, recursive descent for the statements,
// and a Pratt parser for the expressions. It covers the whole grammar of
// SELECT, INSERT, UPDATE, DELETE, TRUNCATE TABLE, PURGE TENANT, CREATE
// TABLE, ALTER TABLE, DROP TABLE, CREATE SCHEMA, DROP SCHEMA, CREATE [TENANT]
// TYPE, DROP TYPE, EMIT [ASYNC], CANCEL, ACK, NAK, DEFER, TERM,
// TRUNCATE STREAM,
// CREATE STREAM, ALTER STREAM, DROP STREAM, CREATE CONSUMER, ALTER CONSUMER,
// DROP CONSUMER, and
// EXPLAIN. It recognizes every other statement by its first keywords, and
// returns it as an Unparsed statement of its kind, so that the caller can
// refuse it by its kind and its class.
//
// The parser checks the grammar, and the limits on the size and the nesting
// of a statement (MaxStatementBytes and MaxDepth). It does not check names,
// types, the names of functions, or the range of a value.
//
// An error names the kind of a token, and never its text, because the text
// can hold a data value. The offset of the error lets a client point at the
// place in its own copy of the statement.
//
// FormatExpr, FormatObjectName, and FormatIdent write a tree back as text.
// The text parses to the same tree, apart from the offsets and the levels of
// nesting, and it has no comments. It has parentheses only where the tree
// needs them, so it never nests deeper than the text that the tree was
// parsed from: a tree that the parser returned stays within MaxDepth.
//
// Walk and SameExpr cover every semantic field of every AST node. Walk skips
// nil nodes and typed-nil node pointers, and panics on an unexpected concrete
// Statement, Expr, or TableRef type. SameExpr ignores byte offsets (At),
// nesting depths (Depth), and parameter occurrence indices (Param.Index).
//
// # Names for errors and logs
//
// Ident, ObjectName, and Param implement dberr.Named. Their Name fields hold
// only text parsed from a name position of a SQL statement (never a literal
// data value), and no code parses SQL built from a data value. Tools in
// tools/msgcheck forbid constructing these types or writing their Name fields
// outside package syntax.
package syntax

import (
	"cmp"
	"slices"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
)

// MaxStatementBytes is the limit on the size of a statement, in bytes. The
// limit protects the memory of the parser.
const MaxStatementBytes = 1 << 20

// MaxDepth is the limit on the nesting of a statement. One level is a pair
// of parentheses, a subquery, the arguments of a function, a unary operator,
// a CASE, an ARRAY[...], the index of an element of an array, or an item of
// the FROM of a query. A chain of AND, OR, or '||' is one node, and does not
// add levels. The limit protects the stack of the parser, of each later walk
// over the tree, and of the run of a join: a Go program stops when its stack
// overflows, and recover cannot catch it.
//
// Each item of the FROM of a query is a level around everything that the
// query holds, in each of its clauses: a join reads an item again for each
// row of the items before it, so an expression of the query can run inside
// the reads of every item. A query with UNION counts the items of its SELECT
// with the most.
const MaxDepth = 1000

// Parsed is a parsed statement.
type Parsed struct {
	// Text is the text of the statement.
	Text      string
	Statement Statement
	// Params is the number of the occurrences of the parameters '$<name>'
	// in the statement.
	Params int
	// ParamNames holds the name of each parameter of the statement once, in
	// the order of their first occurrences in the text. A statement that the
	// parser does not parse further has the names of its parameters too.
	ParamNames []string
	// ParamTokens holds the first parsed *Param of each entry in ParamNames,
	// in the same order.
	ParamTokens []*Param
	// Canonical is the canonical token stream of the query of a SELECT, or
	// of the SELECT of an EXPLAIN, that ParseCanonical gives, and nil for
	// another statement and from Parse. canonical.go says what it holds.
	Canonical []byte
	// roles holds at most one entry per unquoted identifier token consumed as
	// a user name (roleName) or call (roleCall), in strictly increasing byte
	// offset order. Unquoted identifier tokens absent from roles are
	// contextual keywords, built-in type names, or typed-literal keywords.
	roles []identRole
}

// identRoleKind classifies how the grammar consumed an unquoted tIdent token.
type identRoleKind uint8

const (
	// roleKeywordOrType is the default for unquoted identifier tokens absent
	// from roles: contextual keywords, built-in type names, and typed-literal
	// type keywords.
	roleKeywordOrType identRoleKind = iota
	// roleName marks an unquoted identifier consumed as a user name.
	roleName
	// roleCall marks an unquoted identifier consumed as a function,
	// table-function, or dead_letters target name.
	roleCall
)

// identRole records the lexical role assigned to the unquoted identifier token
// at byte offset offset.
type identRole struct {
	offset int
	kind   identRoleKind
}

// roleAt returns the lexical role recorded for the unquoted identifier token
// at byte offset pos, or roleKeywordOrType when pos is absent.
func roleAt(roles []identRole, pos int) identRoleKind {
	i, found := slices.BinarySearchFunc(roles, pos, func(r identRole, target int) int {
		return cmp.Compare(r.offset, target)
	})
	if !found {
		return roleKeywordOrType
	}
	return roles[i].kind
}

// Error is an error in a statement.
type Error struct {
	reason reasons.Error
	// offset is the byte offset of the error in the statement, or -1 when
	// the error has no position.
	offset  int
	message dberr.Msg
}

// Error returns the message.
func (e *Error) Error() string { return e.message.String() }

// Reason returns the error of the list: SQL_SYNTAX, INVALID_REQUEST, or
// INVALID_VALUE.
func (e *Error) Reason() reasons.Error { return e.reason }

// Offset returns the byte offset of the error in the statement, counted from
// 0, and true. It returns false when the error has no position.
func (e *Error) Offset() (int, bool) { return e.offset, e.offset >= 0 }

// DBError returns the error that the server sends, with the fields of the
// metadata that the caller adds, such as the number of the statement. An
// error with a position has the field sqlOffset.
func (e *Error) DBError(fields ...dberr.FieldValue) *dberr.Error {
	if e.offset >= 0 {
		fields = append(fields, dberr.FieldInt(reasons.MetadataSqlOffset, int64(e.offset)))
	}
	return dberr.NewMsg(e.reason, e.message, fields...)
}

// Parse parses one statement. The statement can end with ';'. The error is
// nil or an *Error.
func Parse(sql string) (*Parsed, *Error) { return parse(sql, false) }

// ParseCanonical parses one statement as Parse does, and gives a SELECT,
// and an EXPLAIN of a SELECT, its Canonical token stream from the same
// pass over the text.
func ParseCanonical(sql string) (*Parsed, *Error) { return parse(sql, true) }

// parse parses one statement, recording each unquoted identifier's lexical
// role in roles. When canonical is true, it also records consumed tokens for
// the canonical token stream of a query.
func parse(sql string, canonical bool) (parsed *Parsed, err *Error) {
	if len(sql) > MaxStatementBytes {
		return nil, &Error{
			reason:  reasons.InvalidValue,
			offset:  -1,
			message: dberr.Sprintf("the statement is %d bytes, which exceeds the limit of %d bytes", len(sql), MaxStatementBytes),
		}
	}
	p := &parser{lex: lexer{src: sql}, record: canonical}
	if err := confine(func() {
		if at, ok := invalidUTF8(sql); ok {
			fail(at, "the statement has a byte that is not valid UTF-8")
		}
		s := p.statement()
		if p.peek().kind == tSemicolon {
			p.advance()
			if p.peek().kind != tEOF {
				panic(&Error{reason: reasons.InvalidRequest, offset: p.peek().pos, message: dberr.Sprintf("the text has more than one statement; send each statement in its own step")}) // caught by confine in parse
			}
		}
		if p.peek().kind != tEOF {
			p.unexpected("the end of the statement")
		}
		parsed = &Parsed{Text: sql, Statement: s, Params: p.params, ParamNames: p.paramNames, ParamTokens: p.paramTokens, roles: p.roles}
		if canonical {
			parsed.Canonical = p.canonical(s)
		}
	}); err != nil {
		return nil, err
	}
	return parsed, nil
}

// confine runs parse, and returns the error that stops it. A part of the
// parser that finds an error in the text stops the parse with a panic of
// the *Error, as fail does, and confine is the one place that turns it
// back into a value: each function of the package that reads text runs its
// reading in confine, so no *Error leaves the package as a panic. A panic
// of another value is a defect of the parser, and goes on.
func confine(parse func()) (err *Error) {
	defer func() {
		if r := recover(); r != nil {
			e, ok := r.(*Error)
			if !ok {
				panic(r) // re-panics non-*Error defects so confine never swallows bugs
			}
			err = e
		}
	}()
	parse()
	return nil
}

// ParseType parses a type as a statement writes it, such as
// "Array(Nullable(INT64))", with nothing after it. The error is nil or an
// *Error, whose offset is in text.
func ParseType(text string) (typ *Type, err *Error) {
	if len(text) > MaxStatementBytes {
		return nil, &Error{
			reason:  reasons.InvalidValue,
			offset:  -1,
			message: dberr.Sprintf("the type is %d bytes, which exceeds the limit of %d bytes", len(text), MaxStatementBytes),
		}
	}
	p := &parser{lex: lexer{src: text}}
	if err := confine(func() {
		if at, ok := invalidUTF8(text); ok {
			fail(at, "the type has a byte that is not valid UTF-8")
		}
		typ = p.typ()
		if p.peek().kind != tEOF {
			p.unexpected("the end of the type")
		}
	}); err != nil {
		return nil, err
	}
	return typ, nil
}

// ParseExpression parses an expression as a statement writes it, such as
// the text of the condition of a CHECK constraint that the catalog holds,
// with nothing after it. The error is nil or an *Error, whose offset is in
// text.
func ParseExpression(text string) (expr Expr, err *Error) {
	if len(text) > MaxStatementBytes {
		return nil, &Error{
			reason:  reasons.InvalidValue,
			offset:  -1,
			message: dberr.Sprintf("the expression is %d bytes, which exceeds the limit of %d bytes", len(text), MaxStatementBytes),
		}
	}
	p := &parser{lex: lexer{src: text}}
	if err := confine(func() {
		if at, ok := invalidUTF8(text); ok {
			fail(at, "the expression has a byte that is not valid UTF-8")
		}
		expr = p.expr()
		if p.peek().kind != tEOF {
			p.unexpected("the end of the expression")
		}
	}); err != nil {
		return nil, err
	}
	return expr, nil
}

// invalidUTF8 returns the offset of the first byte of s that is not valid
// UTF-8, and true. It returns false when s is valid UTF-8.
func invalidUTF8(s string) (int, bool) {
	if utf8.ValidString(s) {
		return 0, false
	}
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			return i, true
		}
		i += size
	}
	return 0, false
}

// fail stops the parse with a syntax error at the offset at.
func fail(at int, msg dberr.ConstMsg) {
	failMsg(at, dberr.Const(msg))
}

// failMsg stops the parse with a syntax error message at the offset at.
func failMsg(at int, msg dberr.Msg) {
	panic(&Error{reason: reasons.SqlSyntax, offset: at, message: msg}) // caught by confine at every parser entry point
}

// parser parses one statement.
type parser struct {
	lex lexer
	// ahead holds the tokens that peek read and advance did not consume.
	ahead []token
	// params counts the occurrences of the parameters, and paramNames holds
	// the name of each parameter once, in the order of their first
	// occurrences.
	params      int
	paramNames  []string
	paramTokens []*Param
	paramSeen   map[string]struct{}
	// depth is the level of nesting at the current place, without the items
	// of the FROM of the queries around it.
	depth int
	// high is the deepest level of what the parser read of the query that
	// it parses: the greatest depth, and the nesting of each query inside
	// that query, with the items of its FROM.
	high int
	// last is the offset after the last byte of the last token that
	// advance consumed.
	last int
	// queries counts the queries that the parser read, subqueries included.
	queries int
	// allowOptional is true while parsing the top-level AND terms of WHERE
	// or HAVING, where OPTIONAL (<condition>) is permitted.
	allowOptional bool
	// inOptional is true while parsing the inside of an OPTIONAL item, where
	// no WHERE or HAVING of a subquery permits OPTIONAL again.
	inOptional bool
	// roles records at most one entry per unquoted identifier token consumed
	// as a user name or call, in strictly increasing byte offset order.
	// record is true while the parser also records each consumed token in
	// consumed for the canonical token stream of a query.
	roles    []identRole
	record   bool
	consumed []token
}

// recordRole appends the lexical role for the unquoted identifier token at pos.
// Callers invoke it once per consumed token in statement order, so offsets
// stay strictly increasing without sorting.
func (p *parser) recordRole(pos int, kind identRoleKind) {
	if n := len(p.roles); n > 0 && pos <= p.roles[n-1].offset {
		panic("syntax: identifier role offset is not strictly increasing") // unreachable: tokens are recorded once at consumption
	}
	p.roles = append(p.roles, identRole{offset: pos, kind: kind})
}

// peek returns the next token without consuming it.
func (p *parser) peek() token { return p.peekAt(0) }

// peekAt returns the token i places after the next token, without consuming
// any token.
func (p *parser) peekAt(i int) token {
	for len(p.ahead) <= i {
		p.ahead = append(p.ahead, p.lex.next())
	}
	return p.ahead[i]
}

// advance consumes the next token and returns it.
func (p *parser) advance() token {
	t := p.peek()
	p.ahead = p.ahead[:copy(p.ahead, p.ahead[1:])]
	p.last = t.end
	if p.record {
		p.consumed = append(p.consumed, t)
	}
	return t
}

// exprText parses an expression, and returns it with its text: the bytes
// of the statement from the start of its first token to the end of its last
// token.
func (p *parser) exprText() (Expr, string) {
	start := p.peek().pos
	e := p.expr()
	return e, p.lex.src[start:p.last]
}

// unexpected stops the parse at the next token. want says what the grammar
// expects at that place.
func (p *parser) unexpected(want dberr.ConstMsg) {
	p.unexpectedMsg(dberr.Const(want))
}

func (p *parser) unexpectedMsg(want dberr.Msg) {
	t := p.peek()
	failMsg(t.pos, dberr.Sprintf("expected %s, found %s", want, t.kind.msg()))
}

// expect consumes a token of the kind k, or stops the parse.
func (p *parser) expect(k tokenKind) token {
	if p.peek().kind != k {
		p.unexpectedMsg(k.msg())
	}
	return p.advance()
}

// isKeyword says whether the next token is the reserved word w.
func (p *parser) isKeyword(w string) bool { return isKeyword(p.peek(), w) }

func isKeyword(t token, w string) bool { return t.kind == tKeyword && t.text == w }

// isWord says whether the token t is the keyword w: a reserved word, or an
// unquoted identifier that spells w in any case.
func isWord(t token, w string) bool {
	if t.kind == tIdent {
		return equalFold(t.text, w)
	}
	return t.kind == tKeyword && t.text == w
}

// acceptKeyword consumes the keyword w and returns true, or returns false
// and consumes nothing.
func (p *parser) acceptKeyword(w string) bool {
	t := p.peek()
	if !isWord(t, w) {
		return false
	}
	p.advance()
	return true
}

// expectKeyword consumes the keyword w and returns its offset, or stops the
// parse.
func (p *parser) expectKeyword(w dberr.ConstMsg) int {
	t := p.peek()
	if !isWord(t, string(w)) {
		p.unexpected(w)
	}
	return p.advance().pos
}

// enter adds a level of nesting, and stops the parse when the nesting
// exceeds MaxDepth. Each call has a call of leave after it.
func (p *parser) enter() {
	p.depth++
	p.nests(p.depth)
	p.high = max(p.high, p.depth)
}

// nests stops the parse when levels, a number of levels of nesting of the
// statement, exceeds MaxDepth.
func (p *parser) nests(levels int) {
	if levels > MaxDepth {
		panic(&Error{ // caught by confine at every parser entry point
			reason:  reasons.InvalidValue,
			offset:  -1,
			message: dberr.Sprintf("the statement nests more than the limit of %d levels", MaxDepth),
		})
	}
}

// leave removes the level that enter added.
func (p *parser) leave() { p.depth-- }

// ident consumes a name: an unquoted identifier that is not a reserved word,
// or a quoted name, and records roleName when it is unquoted.
func (p *parser) ident(want dberr.ConstMsg) *Ident {
	t := p.peek()
	if !isName(t) {
		p.unexpected(want)
	}
	if t.kind == tIdent {
		p.recordRole(t.pos, roleName)
	}
	p.advance()
	return &Ident{At: t.pos, Name: t.text, Quoted: t.kind == tQuotedIdent}
}

// callIdent consumes a function or table-function name and records roleCall
// when it is an unquoted identifier.
func (p *parser) callIdent(want dberr.ConstMsg) *Ident {
	t := p.peek()
	if !isName(t) {
		p.unexpected(want)
	}
	if t.kind == tIdent {
		p.recordRole(t.pos, roleCall)
	}
	p.advance()
	return &Ident{At: t.pos, Name: t.text, Quoted: t.kind == tQuotedIdent}
}

// deadLettersIdent consumes the already-peeked dead_letters token and records
// roleCall when it is an unquoted identifier.
func (p *parser) deadLettersIdent() {
	t := p.advance()
	if t.kind == tIdent {
		p.recordRole(t.pos, roleCall)
	}
}

// identList consumes '(' <name>, ... ')'.
func (p *parser) identList(want dberr.ConstMsg) []*Ident {
	p.expect(tLParen)
	var list []*Ident
	for {
		list = append(list, p.ident(want))
		if p.peek().kind != tComma {
			break
		}
		p.advance()
	}
	p.expect(tRParen)
	return list
}

// objectName consumes the name of an object, with an optional namespace.
func (p *parser) objectName(want dberr.ConstMsg) *ObjectName {
	first := p.ident(want)
	if p.peek().kind != tDot {
		return &ObjectName{Name: first}
	}
	p.advance()
	return &ObjectName{Schema: first, Name: p.ident(want)}
}

// alias consumes AS <name> and returns the name, or returns nil when the
// next token is not AS.
func (p *parser) alias() *Ident {
	if !p.isKeyword("AS") {
		return nil
	}
	p.advance()
	return p.ident("a name after AS")
}

// statement parses a statement.
func (p *parser) statement() Statement {
	t := p.peek()
	switch {
	case isKeyword(t, "SELECT") || isKeyword(t, "WITH"):
		return p.query()
	case isKeyword(t, "CROSS") && isWord(p.peekAt(1), "TENANT"):
		return p.crossTenantQuery()
	case isWord(t, "EXPLAIN"):
		p.advance()
		p.enter()
		defer p.leave()
		return &Explain{At: t.pos, Statement: p.statement()}
	case isWord(t, "START") && isWord(p.peekAt(1), "JOB"):
		return p.startJob()
	case isWord(t, "INSERT"):
		return p.insert()
	case isWord(t, "UPDATE"):
		return p.update()
	case isWord(t, "DELETE"):
		return p.delete()
	case isWord(t, "TRUNCATE") && isWord(p.peekAt(1), "TABLE"):
		return p.truncateTable()
	case isWord(t, "PURGE") && isWord(p.peekAt(1), "TENANT"):
		return p.purgeTenant()
	case isWord(t, "FENCE") && isWord(p.peekAt(1), "TENANT"):
		return p.fenceTenant()
	case isWord(t, "UNFENCE") && isWord(p.peekAt(1), "TENANT"):
		return p.unfenceTenant()
	case isWord(t, "SET") && isWord(p.peekAt(1), "AUTO_INCREMENT"):
		return p.setAutoIncrement()
	case isWord(t, "CREATE") && isWord(p.peekAt(1), "TABLE"):
		return p.createTable()
	case isWord(t, "DROP") && isWord(p.peekAt(1), "TABLE"):
		return p.dropTable()
	case isWord(t, "ALTER") && isWord(p.peekAt(1), "TABLE"):
		return p.alterTable()
	case isWord(t, "CREATE") && isWord(p.peekAt(1), "SCHEMA"):
		return p.createSchema()
	case isWord(t, "DROP") && isWord(p.peekAt(1), "SCHEMA"):
		return p.dropSchema()
	case isWord(t, "CREATE") && (isWord(p.peekAt(1), "TYPE") || isWord(p.peekAt(1), "TENANT") && isWord(p.peekAt(2), "TYPE")):
		return p.createType()
	case isWord(t, "DROP") && isWord(p.peekAt(1), "TYPE"):
		return p.dropType()
	case isWord(t, "EMIT"):
		return p.emit()
	case isWord(t, "CANCEL"):
		return p.cancel()
	case isWord(t, "ACK"):
		return p.settle(statements.Ack)
	case isWord(t, "NAK"):
		return p.settle(statements.Nak)
	case isWord(t, "DEFER"):
		return p.settle(statements.Defer)
	case isWord(t, "TERM"):
		return p.settle(statements.Term)
	case isWord(t, "REDRIVE"):
		return p.redrive()
	case isWord(t, "TRUNCATE") && isWord(p.peekAt(1), "EVENT"):
		return p.truncateEvent()
	case isWord(t, "CREATE") && isWord(p.peekAt(1), "EVENT"):
		return p.createEvent()
	case isWord(t, "ALTER") && isWord(p.peekAt(1), "EVENT"):
		return p.alterEvent()
	case isWord(t, "DROP") && isWord(p.peekAt(1), "EVENT"):
		return p.dropEvent()
	case isWord(t, "TRUNCATE") && isWord(p.peekAt(1), "STREAM"):
		return p.truncateStream()
	case isWord(t, "CREATE") && isWord(p.peekAt(1), "STREAM"):
		return p.createStream()
	case isWord(t, "ALTER") && isWord(p.peekAt(1), "STREAM"):
		return p.alterStream()
	case isWord(t, "DROP") && isWord(p.peekAt(1), "STREAM"):
		return p.dropStream()
	case isWord(t, "TRUNCATE") && isWord(p.peekAt(1), "QUEUE"):
		return p.truncateQueue()
	case isWord(t, "CREATE") && isWord(p.peekAt(1), "QUEUE"):
		return p.createQueue()
	case isWord(t, "ALTER") && isWord(p.peekAt(1), "QUEUE"):
		return p.alterQueue()
	case isWord(t, "DROP") && isWord(p.peekAt(1), "QUEUE"):
		return p.dropQueue()
	case isWord(t, "CREATE") && isWord(p.peekAt(1), "CONSUMER"):
		return p.createConsumer()
	case isWord(t, "ALTER") && isWord(p.peekAt(1), "CONSUMER"):
		return p.alterConsumer()
	case isWord(t, "DROP") && isWord(p.peekAt(1), "CONSUMER"):
		return p.dropConsumer()
	case isWord(t, "CREATE") && isWord(p.peekAt(1), "SCHEDULE"):
		return p.createSchedule()
	case isWord(t, "ALTER") && isWord(p.peekAt(1), "SCHEDULE"):
		return p.alterSchedule()
	case isWord(t, "DROP") && isWord(p.peekAt(1), "SCHEDULE"):
		return p.dropSchedule()
	case isWord(t, "TRIGGER") && isWord(p.peekAt(1), "SCHEDULE"):
		return p.triggerSchedule()
	case (isWord(t, "PAUSE") || isWord(t, "RESUME")) && isWord(p.peekAt(1), "OUTBOX"):
		return p.pauseOutbox()
	case (isWord(t, "PAUSE") || isWord(t, "RESUME")) && isWord(p.peekAt(1), "BACKGROUND"):
		return pauseBackground(p)
	case isWord(t, "DROP") && isWord(p.peekAt(1), "OUTBOX"):
		return p.dropOutbox()
	case isWord(t, "KILL") && isWord(p.peekAt(1), "QUERY"):
		return parseKillQuery(p)
	case isWord(t, "KILL") && isWord(p.peekAt(1), "WATCH"):
		return parseKillWatch(p)
	case isWord(t, "PAUSE") && isWord(p.peekAt(1), "JOB"):
		return parseJobControl(p, JobControlPause)
	case isWord(t, "RESUME") && isWord(p.peekAt(1), "JOB"):
		return parseJobControl(p, JobControlResume)
	case isWord(t, "KILL") && isWord(p.peekAt(1), "JOB"):
		return parseJobControl(p, JobControlKill)
	case isWord(t, "PAUSE") && p.controlObject() != 0:
		return p.pause(p.controlObject())
	case isWord(t, "RESUME") && p.controlObject() != 0:
		return p.resume(p.controlObject())
	case isWord(t, "CREATE") && isWord(p.peekAt(1), "ROLE"):
		return parseCreateRole(p)
	case isWord(t, "DROP") && isWord(p.peekAt(1), "ROLE"):
		return parseDropRole(p)
	case isKeyword(t, "GRANT"):
		return parseGrant(p)
	case isWord(t, "REVOKE"):
		return parseRevoke(p)
	case isWord(t, "CREATE") && isWord(p.peekAt(1), "TOKEN"):
		if isStaticTokenStmt(p) {
			return parseCreateToken(p)
		}
		return parseCreateTokenIssuer(p)
	case isWord(t, "ALTER") && isWord(p.peekAt(1), "TOKEN"):
		if isStaticTokenStmt(p) {
			return parseAlterToken(p)
		}
		return parseAlterTokenIssuer(p)
	case isWord(t, "DROP") && isWord(p.peekAt(1), "TOKEN"):
		if isStaticTokenStmt(p) {
			return parseDropToken(p)
		}
		return parseDropTokenIssuer(p)
	}
	if k, ok := p.otherKind(); ok {
		// The rest of the statement is not parsed, only split into tokens
		// up to its end.
		for k := p.peek().kind; k != tEOF && k != tSemicolon; k = p.peek().kind {
			if t := p.advance(); k == tParam {
				p.param(t)
			}
		}
		return &Unparsed{At: t.pos, kind: k}
	}
	if beginsKind(t) {
		// The first keyword alone names a statement, but the keyword after
		// it does not.
		t = p.peekAt(1)
		failMsg(t.pos, dberr.Sprintf("expected the kind of the statement, found %s", t.kind.msg()))
	}
	p.unexpected("a statement")
	return nil
}

// upperASCII returns s with the ASCII letters in upper case.
func upperASCII(s string) string {
	for i := range len(s) {
		if 'a' <= s[i] && s[i] <= 'z' {
			b := []byte(s)
			for j := i; j < len(b); j++ {
				if 'a' <= b[j] && b[j] <= 'z' {
					b[j] -= 'a' - 'A'
				}
			}
			return string(b)
		}
	}
	return s
}

// equalFold says whether s spells the upper-case ASCII keyword w in any
// case.
func equalFold(s, w string) bool {
	if len(s) != len(w) {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if 'a' <= c && c <= 'z' {
			c -= 'a' - 'A'
		}
		if c != w[i] {
			return false
		}
	}
	return true
}

// param returns the occurrence of the parameter of the token t, and records
// it.
func (p *parser) param(t token) *Param {
	p.params++
	node := &Param{At: t.pos, Index: p.params - 1, Name: t.text}
	if _, ok := p.paramSeen[t.text]; !ok {
		if p.paramSeen == nil {
			p.paramSeen = map[string]struct{}{}
		}
		p.paramSeen[t.text] = struct{}{}
		p.paramNames = append(p.paramNames, t.text)
		p.paramTokens = append(p.paramTokens, node)
	}
	return node
}
