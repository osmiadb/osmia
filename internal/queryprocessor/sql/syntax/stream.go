package syntax

import "github.com/osmiadb/osmia/internal/gen/defs/statements"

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
	// Settings is nil when the statement writes no settings.
	Settings []*Setting
}

// AlterStream is ALTER STREAM ... SET (...). Settings is not empty.
type AlterStream struct {
	At       int
	Name     *ObjectName
	Settings []*Setting
}

// DropStream is DROP STREAM.
type DropStream struct {
	At       int
	IfExists bool
	Name     *ObjectName
	Cascade  bool
}

// TruncateStream is TRUNCATE STREAM. It has at most one of Tenant and
// NoTenant.
type TruncateStream struct {
	At     int
	Stream *ObjectName
	// Tenant is the expression of FOR TENANT, or nil.
	Tenant Expr
	// NoTenant says FOR NO TENANT.
	NoTenant bool
}

// Emit is EMIT INTO.
type Emit struct {
	At     int
	Stream *ObjectName
	Type   Expr
	// Tenant and OrderingKey are nil when the statement does not write
	// them.
	Tenant      Expr
	OrderingKey Expr
	// Headers is nil when the statement has no HEADERS.
	Headers []*Header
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

// Cancel is CANCEL <receipt>.
type Cancel struct {
	At      int
	Receipt Expr
}

// Header is '<name>' = <value> in HEADERS. Name is a string literal.
type Header struct {
	Name  *Literal
	Value Expr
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

// createStream parses CREATE STREAM [IF NOT EXISTS] <stream> [(<setting>,
// ...)].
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
	if p.peek().kind == tLParen {
		c.Settings = p.settings()
	}
	return c
}

// alterStream parses ALTER STREAM <stream> SET (<setting>, ...).
func (p *parser) alterStream() *AlterStream {
	a := &AlterStream{At: p.advance().pos}
	p.expectKeyword("STREAM")
	a.Name = p.objectName("the name of a stream")
	p.expectKeyword("SET")
	a.Settings = p.settings()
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

// truncateStream parses TRUNCATE STREAM <stream> [FOR { TENANT <expression>
// | NO TENANT }].
func (p *parser) truncateStream() *TruncateStream {
	tr := &TruncateStream{At: p.advance().pos}
	p.expectKeyword("STREAM")
	tr.Stream = p.objectName("the name of a stream")
	if p.acceptKeyword("FOR") {
		if p.acceptKeyword("NO") {
			p.expectKeyword("TENANT")
			tr.NoTenant = true
			return tr
		}
		if !p.acceptKeyword("TENANT") {
			p.unexpected("TENANT or NO TENANT")
		}
		tr.Tenant = p.expr()
	}
	return tr
}

// cancel parses CANCEL <expression>.
func (p *parser) cancel() *Cancel {
	c := &Cancel{At: p.advance().pos}
	c.Receipt = p.expr()
	return c
}

// emit parses EMIT INTO.
//
// The items of FROM are levels of nesting around everything that the
// statement holds, as in a query: each expression of the statement runs
// once for each row that FROM reads. The parser reads the expressions
// before FROM, so it counts the items at the end, as query does.
func (p *parser) emit() *Emit {
	around := p.high
	p.high = p.depth
	e := &Emit{At: p.advance().pos}
	p.expectKeyword("INTO")
	e.Stream = p.objectName("the name of a stream")
	p.expectKeyword("TYPE")
	e.Type = p.expr()
	if p.acceptKeyword("TENANT") {
		e.Tenant = p.expr()
	}
	if p.acceptKeyword("ORDERING") {
		p.expectKeyword("KEY")
		e.OrderingKey = p.expr()
	}
	if p.acceptKeyword("HEADERS") {
		e.Headers = p.headers()
	}
	p.expectKeyword("PAYLOAD")
	e.Payload = p.expr()
	if isWord(p.peek(), "VISIBLE") {
		e.Visibility = p.visibility()
	}
	if p.acceptKeyword("FROM") {
		e.From = p.from()
		if p.acceptKeyword("WHERE") {
			e.Where = p.expr()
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

// headers parses '(' '<name>' = <expression>, ... ')' with at least one
// header. A name is a string literal.
func (p *parser) headers() []*Header {
	p.expect(tLParen)
	p.enter()
	var list []*Header
	for {
		t := p.peek()
		if t.kind != tString {
			p.unexpected("the name of a header as a string literal")
		}
		p.advance()
		name := &Literal{At: t.pos, Kind: LiteralString, Text: t.text}
		p.expect(tEq)
		list = append(list, &Header{Name: name, Value: p.expr()})
		if p.peek().kind != tComma {
			break
		}
		p.advance()
	}
	p.leave()
	p.expect(tRParen)
	return list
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
