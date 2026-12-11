package syntax

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/gen/defs/statements"
)

// Setting is <name> = <value> in the settings of a DDL statement, such as
// max_age = '7 days'. The parser keeps the value as an expression: the
// checker of the settings decides which values a setting takes.
type Setting struct {
	Name  *Ident
	Value Expr
}

// CreateStream is CREATE STREAM.
type CreateStream struct {
	At          int
	IfNotExists bool
	Name        *ObjectName
	Columns     []*ColumnDef
	Constraints []*Constraint
	Indexes     []*IndexDef
	Links       []*LinkDef
	Shares      []int
	TenantKeys  []*Ident
	TimeIndexes []*Ident
	TimeKeys    []*Ident
	DedupKeys   [][]*Ident
	SubjectKeys []*Ident
	TTL         Expr
	TTLAt       int
	// WithSettings is true when settings were written after WITH (...).
	WithSettings bool
	// Settings is nil when the statement writes no settings.
	Settings []*Setting
}

// HasSchemaOrWith reports whether the statement uses the typed Stream syntax:
// column/constraint/table elements, a trailing TTL clause, or WITH (...).
func (n *CreateStream) HasSchemaOrWith() bool {
	return n.WithSettings || len(n.Columns) > 0 || len(n.Constraints) > 0 ||
		len(n.Indexes) > 0 || len(n.Links) > 0 || len(n.Shares) > 0 ||
		len(n.TenantKeys) > 0 || len(n.TimeIndexes) > 0 || len(n.TimeKeys) > 0 ||
		len(n.DedupKeys) > 0 || len(n.SubjectKeys) > 0 || n.TTL != nil
}

// AlterStream is ALTER STREAM ... SET (...) or ALTER STREAM ... <action>.
type AlterStream struct {
	At       int
	Name     *ObjectName
	Settings []*Setting
	// Alter holds a column, constraint, rename, or other table-style action
	// when Settings is nil.
	Alter *AlterTable
}

// DropStream is DROP STREAM.
type DropStream struct {
	At       int
	IfExists bool
	Name     *ObjectName
	Cascade  bool
}

// TruncateStream is TRUNCATE STREAM.
type TruncateStream struct {
	At     int
	Stream *ObjectName
}

// Emit is EMIT [ASYNC] INTO.
type Emit struct {
	At     int
	Async  bool
	Stream *ObjectName
	// Type is non-nil only for the legacy EMIT INTO <stream> TYPE <expr> form.
	Type Expr
	// Columns and Values hold (<column>, ...) VALUES (<expr>, ...), ... for
	// typed EMIT statements. Both are nil for 0-column / all-omitted EMIT.
	Columns []*Ident
	Values  [][]Expr
	// OrderingKey is nil when the statement has no ORDERING KEY.
	OrderingKey Expr
	// Headers is nil when the statement has no HEADERS.
	Headers Expr
	// Payload is nil when the statement has no PAYLOAD.
	Payload Expr
	// Visibility is nil when the statement has neither VISIBLE AT nor
	// VISIBLE AFTER.
	Visibility *Visibility
	// From is nil when the statement has no FROM. Where and OrderBy are
	// nil when the statement does not have them; they come only with From.
	From    *From
	Where   Expr
	OrderBy []*OrderItem
	// Returning is nil when the statement has no RETURNING.
	Returning []*SelectItem
}

// Cancel is CANCEL ON <stream> { RECEIPT <receipt> | NAMED <name> }, CANCEL
// <receipt>, or CANCEL FROM <stream> NAMED <name>.
type Cancel struct {
	At int
	// On is true when the statement writes CANCEL ON <stream>.
	On bool
	// Receipt is nil when the statement names the event by NAMED.
	Receipt Expr
	// Stream is nil only when the statement writes CANCEL <receipt> without
	// ON <stream>. Name is nil when the statement gives a receipt.
	Stream *ObjectName
	Name   Expr
}

// Visibility is VISIBLE AT <time> or VISIBLE AFTER <interval>, with an
// optional NAMED and ON CONFLICT.
type Visibility struct {
	At int
	// After says VISIBLE AFTER; otherwise the statement says VISIBLE AT.
	After bool
	Time  Expr
	// Named is nil when the statement has no NAMED.
	Named Expr
	// OnConflict is what ON CONFLICT says, or 0 when the statement has no
	// ON CONFLICT.
	OnConflict EmitConflict
}

// EmitConflict is the ON CONFLICT of a named event.
type EmitConflict uint8

// The choices of ON CONFLICT of a named event.
const (
	ConflictReject EmitConflict = iota + 1
	ConflictIgnore
)

// Pos returns the offset of CREATE.
func (n *CreateStream) Pos() int { return n.At }

// Pos returns the offset of ALTER.
func (n *AlterStream) Pos() int { return n.At }

// Pos returns the offset of DROP.
func (n *DropStream) Pos() int { return n.At }

// Pos returns the offset of TRUNCATE.
func (n *TruncateStream) Pos() int { return n.At }

// Pos returns the offset of EMIT.
func (n *Emit) Pos() int { return n.At }

// Pos returns the offset of CANCEL.
func (n *Cancel) Pos() int { return n.At }

// Kind returns statements.CreateStream.
func (*CreateStream) Kind() statements.Kind { return statements.CreateStream }

// Kind returns statements.AlterStream.
func (*AlterStream) Kind() statements.Kind { return statements.AlterStream }

// Kind returns statements.DropStream.
func (*DropStream) Kind() statements.Kind { return statements.DropStream }

// Kind returns statements.TruncateStream.
func (*TruncateStream) Kind() statements.Kind { return statements.TruncateStream }

// Kind returns statements.Emit.
func (*Emit) Kind() statements.Kind { return statements.Emit }

// Kind returns statements.Cancel.
func (*Cancel) Kind() statements.Kind { return statements.Cancel }

// createStream parses CREATE STREAM [IF NOT EXISTS] <stream> [(<column or
// constraint>, ...)] [WITH (<setting>, ...)] (as well as the legacy
// (<setting> = <value>, ...) form).
func (p *parser) createStream() *CreateStream {
	c := &CreateStream{At: p.advance().pos}
	p.expectKeyword("STREAM")
	if isWord(p.peek(), "IF") && p.isKeywordAt(1, "NOT") {
		p.advance()
		p.advance()
		p.expectKeyword("EXISTS")
		c.IfNotExists = true
	}
	c.Name = p.objectName("the name of a stream")
	hasElems := false
	if p.peek().kind == tLParen {
		if !p.startsStreamElements() {
			c.Settings = p.settings()
			return c
		}
		hasElems = true
		elems := &CreateTable{}
		p.tableElements(elems)
		c.Columns = elems.Columns
		c.Constraints = elems.Constraints
		c.Indexes = elems.Indexes
		c.Links = elems.Links
		c.Shares = elems.Shares
		c.TenantKeys = elems.TenantKeys
		c.TimeIndexes = elems.TimeIndexes
		c.TimeKeys = elems.TimeKeys
		c.DedupKeys = elems.DedupKeys
		c.SubjectKeys = elems.SubjectKeys
		if len(elems.InTupleTTLs) > 0 {
			c.TTL = elems.InTupleTTLs[0]
		}
		if isWord(p.peek(), "TENANT") && isWord(p.peekAt(1), "KEY") && p.peekAt(2).kind == tLParen {
			c.TenantKeys = append(c.TenantKeys, p.tenantKey())
		}
	}
	if p.acceptKeyword("WITH") {
		c.WithSettings = true
		c.Settings = p.settings()
	}
	if (hasElems || c.WithSettings) && isWord(p.peek(), "TTL") {
		c.TTLAt = p.peek().pos
		p.acceptKeyword("TTL")
		c.TTL = p.expr()
	}
	return c
}

// startsStreamElements reports whether a '(' after the Stream name in CREATE
// STREAM begins column or constraint definitions rather than legacy
// (<setting> = <value>, ...) settings.
func (p *parser) startsStreamElements() bool {
	t1, t2 := p.peekAt(1), p.peekAt(2)
	if isKeyword(t1, "CONSTRAINT") || isKeyword(t1, "PRIMARY") || isKeyword(t1, "UNIQUE") || isKeyword(t1, "CHECK") {
		return true
	}
	if (isWord(t1, "INDEX") && t2.kind == tLParen) || (isWord(t1, "TTL") && t2.kind == tLParen) || (isWord(t1, "SHARED") && (t2.kind == tComma || t2.kind == tRParen)) {
		return true
	}
	if (isWord(t1, "TENANT") && isWord(t2, "KEY")) ||
		(isWord(t1, "TIME") && (isWord(t2, "KEY") || isWord(t2, "INDEX"))) ||
		(isWord(t1, "DEDUP") && isWord(t2, "KEY")) ||
		(isWord(t1, "SUBJECT") && isWord(t2, "KEY")) {
		return true
	}
	if isWord(t1, "LINK") && (isName(t2) || t2.kind == tKeyword) {
		return true
	}
	return isName(t1) && (isName(t2) || isKeyword(t2, "ARRAY") || isKeyword(t2, "MAP"))
}

// alterStream parses ALTER STREAM <stream> SET (<setting>, ...) or
// ALTER STREAM <stream> <action> [IN BACKGROUND].
func (p *parser) alterStream() *AlterStream {
	a := &AlterStream{At: p.advance().pos}
	p.expectKeyword("STREAM")
	a.Name = p.objectName("the name of a stream")
	if isWord(p.peek(), "SET") && !isWord(p.peekAt(1), "TTL") {
		p.expectKeyword("SET")
		a.Settings = p.settings()
		return a
	}
	act := &AlterTable{At: a.At, Name: a.Name}
	p.alterAction(act, "the name of a stream")
	a.Alter = act
	return a
}

// dropStream parses DROP STREAM [IF EXISTS] <stream> [CASCADE].
func (p *parser) dropStream() *DropStream {
	d := &DropStream{At: p.advance().pos}
	p.expectKeyword("STREAM")
	if isWord(p.peek(), "IF") && isWord(p.peekAt(1), "EXISTS") {
		p.advance()
		p.advance()
		d.IfExists = true
	}
	d.Name = p.objectName("the name of a stream")
	d.Cascade = p.acceptKeyword("CASCADE")
	return d
}

// settings parses '(' <name> = <expression>, ... ')' with at least one
// setting.
func (p *parser) settings() []*Setting {
	p.expect(tLParen)
	p.enter()
	var list []*Setting
	for {
		name := p.ident("the name of a setting")
		p.expect(tEq)
		list = append(list, &Setting{Name: name, Value: p.expr()})
		if p.peek().kind != tComma {
			break
		}
		p.advance()
	}
	p.leave()
	p.expect(tRParen)
	return list
}

// truncateStream parses TRUNCATE STREAM <stream>.
func (p *parser) truncateStream() *TruncateStream {
	tr := &TruncateStream{At: p.advance().pos}
	p.expectKeyword("STREAM")
	tr.Stream = p.objectName("the name of a stream")
	return tr
}

// cancel parses CANCEL ON <stream> { RECEIPT <expression> | NAMED
// <expression> }, CANCEL <expression>, or CANCEL FROM <stream> NAMED
// <expression>.
func (p *parser) cancel() *Cancel {
	c := &Cancel{At: p.advance().pos}
	switch {
	case p.acceptKeyword("ON"):
		c.On = true
		c.Stream = p.objectName("the name of a stream")
		switch {
		case p.acceptKeyword("RECEIPT"):
			c.Receipt = p.expr()
		case p.acceptKeyword("NAMED"):
			c.Name = p.expr()
		default:
			p.unexpected("RECEIPT or NAMED")
		}
	case p.acceptKeyword("FROM"):
		c.Stream = p.objectName("the name of a stream")
		p.expectKeyword("NAMED")
		c.Name = p.expr()
	default:
		c.Receipt = p.expr()
	}
	return c
}

// emit parses EMIT [ASYNC] INTO.
//
// The items of FROM are levels of nesting around everything that the
// statement holds, as in a query: each expression of the statement runs
// once for each row that FROM reads. The parser reads the expressions
// before FROM, so it counts the items at the end, as query does.
func (p *parser) emit() *Emit {
	around := p.high
	p.high = p.depth
	e := &Emit{At: p.advance().pos}
	e.Async = p.acceptKeyword("ASYNC")
	p.expectKeyword("INTO")
	e.Stream = p.objectName("the name of a stream")
	switch {
	case p.acceptKeyword("TYPE"):
		e.Type = p.expr()
	case p.peek().kind == tLParen:
		e.Columns = p.identList("the name of a column")
		p.expectKeyword("VALUES")
		for {
			p.expect(tLParen)
			p.enter()
			e.Values = append(e.Values, p.exprList())
			p.leave()
			p.expect(tRParen)
			if p.peek().kind != tComma {
				break
			}
			p.advance()
		}
	case isWord(p.peek(), "VALUES") && p.peekAt(1).kind == tLParen:
		fail(p.peek().pos, fmt.Sprintf("expected the list of the columns that the EMIT writes, found %s; an EMIT with VALUES names its columns after the name of the stream", p.peek().kind))
	}
	if p.acceptKeyword("ORDERING") {
		p.expectKeyword("KEY")
		e.OrderingKey = p.expr()
	}
	if p.acceptKeyword("HEADERS") {
		e.Headers = p.expr()
	}
	if e.Type != nil && p.acceptKeyword("PAYLOAD") {
		e.Payload = p.expr()
	}
	if isWord(p.peek(), "VISIBLE") {
		e.Visibility = p.visibility()
	}
	fromPos := p.peek().pos
	if p.acceptKeyword("FROM") {
		if len(e.Values) > 1 {
			fail(fromPos, "an EMIT with FROM takes at most one VALUES row")
		}
		e.From = p.from()
		if p.acceptKeyword("WHERE") {
			e.Where = p.topCondition()
		}
		if p.acceptKeyword("ORDER") {
			p.expectKeyword("BY")
			e.OrderBy = p.orderItems()
		}
	}
	e.Returning = p.returning()
	items := 0
	if e.From != nil {
		items = e.From.Items()
	}
	p.nests(p.high + items)
	p.high = max(around, p.high+items)
	return e
}

// visibility parses { VISIBLE AT <expression> | VISIBLE AFTER <expression> }
// [NAMED <expression> [ON CONFLICT { IGNORE | REJECT }]].
func (p *parser) visibility() *Visibility {
	v := &Visibility{At: p.advance().pos}
	switch {
	case p.acceptKeyword("AT"):
	case p.acceptKeyword("AFTER"):
		v.After = true
	default:
		p.unexpected("AT or AFTER")
	}
	v.Time = p.expr()
	if !p.acceptKeyword("NAMED") {
		return v
	}
	v.Named = p.expr()
	if p.acceptKeyword("ON") {
		p.expectKeyword("CONFLICT")
		switch {
		case p.acceptKeyword("IGNORE"):
			v.OnConflict = ConflictIgnore
		case p.acceptKeyword("REJECT"):
			v.OnConflict = ConflictReject
		default:
			p.unexpected("IGNORE or REJECT")
		}
	}
	return v
}
