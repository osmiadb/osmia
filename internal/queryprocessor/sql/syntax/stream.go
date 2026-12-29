package syntax

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
)

// Setting is <name> = <value> in the settings of a DDL statement, such as
// max_age = 7d. The parser keeps the value as an expression: the checker of
// the settings decides which values a setting takes.
type Setting struct {
	Name  *Ident
	Value Expr
	// valueStart and valueEnd hold the byte span of Value's tokens in the
	// statement text, including any outer parentheses.
	valueStart int
	valueEnd   int
}

// EventDef is the definition of the events of a CREATE STREAM or a CREATE
// QUEUE: the elements in (...), TENANT KEY (<column>) after them, and the
// settings of SET <name> = <expr>, .... The parser takes the elements that a
// table has, so that the binder refuses those that the events do not have with
// their reason.
type EventDef struct {
	SchemaElements
	// TenantKey is the column of TENANT KEY (<column>) after the elements,
	// or nil.
	TenantKey *Ident
	// Settings is nil when the statement writes no settings clause.
	Settings     []*Setting
	SettingsForm SettingsForm
}

// CreateStream is CREATE STREAM.
type CreateStream struct {
	At          int
	IfNotExists bool
	Name        *ObjectName
	EventDef
}

// CreateQueue is CREATE QUEUE.
type CreateQueue struct {
	At          int
	IfNotExists bool
	Name        *ObjectName
	EventDef
}

// AlterEvents is the part of ALTER STREAM and ALTER QUEUE after ALTER:
// SET <name> = <expr>, ..., or an action of the form of an action of ALTER
// TABLE.
type AlterEvents struct {
	At           int
	Name         *ObjectName
	Settings     []*Setting
	SettingsForm SettingsForm
	// Alter holds a column, constraint, rename, or other action of the
	// form of an action of ALTER TABLE when Settings is nil.
	Alter *SchemaAlteration
}

// AlterStream is ALTER STREAM ... SET <name> = <expr>, ... or ALTER STREAM
// ... <action>.
type AlterStream struct{ AlterEvents }

// AlterQueue is ALTER QUEUE ... SET <name> = <expr>, ... or ALTER QUEUE ...
// <action>.
type AlterQueue struct{ AlterEvents }

// DropStream is DROP STREAM.
type DropStream struct {
	At       int
	IfExists bool
	Name     *ObjectName
	Cascade  bool
}

// DropQueue is DROP QUEUE. CASCADE drops what DROP QUEUE drops without it.
type DropQueue struct {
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

// TruncateQueue is TRUNCATE QUEUE.
type TruncateQueue struct {
	At    int
	Queue *ObjectName
}

// Emit is EMIT [ASYNC] INTO.
type Emit struct {
	At    int
	Async bool
	// Stream is the target, a Stream or a Queue.
	Stream *ObjectName
	// Columns and Values hold (<column>, ...) VALUES (<expr>, ...), ....
	// Both are nil for a statement that writes no VALUES.
	Columns []*Ident
	Values  [][]Expr
	// OrderingKey is nil when the statement has no ORDERING KEY.
	OrderingKey Expr
	// Headers is nil when the statement has no HEADERS.
	Headers Expr
	// Visibility is nil when the statement has neither VISIBLE AT nor
	// VISIBLE AFTER.
	Visibility *Visibility
	// From is nil when the statement has no FROM. Where, OrderBy, and
	// OrderSwitch are nil when the statement does not have them; they come
	// only with From.
	From           *From
	Where          Expr
	OrderBy        []*OrderItem
	OrderSwitch    *OrderSwitch
	OnRowErrorSkip bool
	// Returning is nil when the statement has no RETURNING.
	Returning []*SelectItem
}

// Cancel is CANCEL ON <target> { RECEIPT <receipt> | NAMED <name> }: the
// cancel of a scheduled event of the Stream or the Queue target.
type Cancel struct {
	At     int
	Target *ObjectName
	// Receipt is nil when the statement names the event by NAMED, and Name
	// when it gives a receipt.
	Receipt Expr
	Name    Expr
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

// Pos returns the offset of CREATE.
func (n *CreateQueue) Pos() int { return n.At }

// Pos returns the offset of ALTER.
func (n *AlterEvents) Pos() int { return n.At }

// Pos returns the offset of DROP.
func (n *DropStream) Pos() int { return n.At }

// Pos returns the offset of DROP.
func (n *DropQueue) Pos() int { return n.At }

// Pos returns the offset of TRUNCATE.
func (n *TruncateStream) Pos() int { return n.At }

// Pos returns the offset of TRUNCATE.
func (n *TruncateQueue) Pos() int { return n.At }

// Pos returns the offset of EMIT.
func (n *Emit) Pos() int { return n.At }

// Pos returns the offset of CANCEL.
func (n *Cancel) Pos() int { return n.At }

// Kind returns statements.CreateStream.
func (*CreateStream) Kind() statements.Kind { return statements.CreateStream }

// Kind returns statements.CreateQueue.
func (*CreateQueue) Kind() statements.Kind { return statements.CreateQueue }

// Kind returns statements.AlterStream.
func (*AlterStream) Kind() statements.Kind { return statements.AlterStream }

// Kind returns statements.AlterQueue.
func (*AlterQueue) Kind() statements.Kind { return statements.AlterQueue }

// Kind returns statements.DropStream.
func (*DropStream) Kind() statements.Kind { return statements.DropStream }

// Kind returns statements.DropQueue.
func (*DropQueue) Kind() statements.Kind { return statements.DropQueue }

// Kind returns statements.TruncateStream.
func (*TruncateStream) Kind() statements.Kind { return statements.TruncateStream }

func (*CreateStream) syntaxNode()   {}
func (*CreateQueue) syntaxNode()    {}
func (*AlterEvents) syntaxNode()    {}
func (*DropStream) syntaxNode()     {}
func (*DropQueue) syntaxNode()      {}
func (*TruncateStream) syntaxNode() {}
func (*TruncateQueue) syntaxNode()  {}
func (*Emit) syntaxNode()           {}
func (*Cancel) syntaxNode()         {}

// Kind returns statements.TruncateQueue.
func (*TruncateQueue) Kind() statements.Kind { return statements.TruncateQueue }

// Kind returns statements.Emit.
func (*Emit) Kind() statements.Kind { return statements.Emit }

// Kind returns statements.Cancel.
func (*Cancel) Kind() statements.Kind { return statements.Cancel }

// createStream parses CREATE STREAM [IF NOT EXISTS] <stream> [(<column,
// constraint, or link>, ...) [TENANT KEY (<column>)]] [SET <setting>, ...].
func (p *parser) createStream() *CreateStream {
	c := &CreateStream{At: p.advance().pos}
	p.expectKeyword("STREAM")
	c.IfNotExists = p.ifNotExists()
	c.Name = p.objectName("the name of a stream")
	p.eventDef(&c.EventDef)
	return c
}

// createQueue parses CREATE QUEUE [IF NOT EXISTS] <queue> [(<column,
// constraint, or link>, ...) [TENANT KEY (<column>)]] [SET <setting>, ...].
func (p *parser) createQueue() *CreateQueue {
	c := &CreateQueue{At: p.advance().pos}
	p.expectKeyword("QUEUE")
	c.IfNotExists = p.ifNotExists()
	c.Name = p.objectName("the name of a queue")
	p.eventDef(&c.EventDef)
	return c
}

// ifNotExists parses IF NOT EXISTS, and reports whether the statement has
// it.
func (p *parser) ifNotExists() bool {
	if !isWord(p.peek(), "IF") || !p.isKeywordAt(1, "NOT") {
		return false
	}
	p.advance()
	p.advance()
	p.expectKeyword("EXISTS")
	return true
}

// eventDef parses [(<element>, ...) [TENANT KEY (<column>)]] [SET <setting>,
// ...] into d. The elements are the elements of a table, and TENANT KEY is
// the only scope: SHARED is no part of the statement.
func (p *parser) eventDef(d *EventDef) {
	if p.peek().kind == tLParen {
		p.tableElements(&d.SchemaElements)
		_, _, d.TenantKey = p.parseTrailingScope(false)
	}
	d.Settings, d.SettingsForm = p.parseOptionalCreateSettings()
}

// alterStream parses ALTER STREAM <stream> SET <setting>, ... or
// ALTER STREAM <stream> <action>.
func (p *parser) alterStream() *AlterStream {
	return &AlterStream{p.alterEvents("STREAM", "the name of a stream")}
}

// alterQueue parses ALTER QUEUE <queue> SET <setting>, ... or ALTER QUEUE
// <queue> <action>.
func (p *parser) alterQueue() *AlterQueue {
	return &AlterQueue{p.alterEvents("QUEUE", "the name of a queue")}
}

// alterEvents parses ALTER <object> <name> SET <setting>, ... or ALTER
// <object> <name> <action>, where object is the keyword of the kind of the
// object and want names its name in an error.
func (p *parser) alterEvents(object, want dberr.ConstMsg) AlterEvents {
	a := AlterEvents{At: p.advance().pos}
	p.expectKeyword(object)
	a.Name = p.objectName(want)
	if p.isSetSettingsClause() {
		a.Settings = p.parseSettingsClause()
		a.SettingsForm = SettingsClauseSet
		return a
	}
	if p.tryLegacyAlterSettings(&a) {
		return a
	}
	act := &SchemaAlteration{}
	p.alterAction(act, want)
	a.Alter = act
	return a
}

// dropStream parses DROP STREAM [IF EXISTS] <stream> [CASCADE].
func (p *parser) dropStream() *DropStream {
	d := &DropStream{At: p.advance().pos}
	p.expectKeyword("STREAM")
	d.IfExists = p.ifExists()
	d.Name = p.objectName("the name of a stream")
	d.Cascade = p.acceptKeyword("CASCADE")
	return d
}

// dropQueue parses DROP QUEUE [IF EXISTS] <queue> [CASCADE].
func (p *parser) dropQueue() *DropQueue {
	d := &DropQueue{At: p.advance().pos}
	p.expectKeyword("QUEUE")
	d.IfExists = p.ifExists()
	d.Name = p.objectName("the name of a queue")
	d.Cascade = p.acceptKeyword("CASCADE")
	return d
}

// ifExists parses IF EXISTS, and reports whether the statement has it.
func (p *parser) ifExists() bool {
	if !isWord(p.peek(), "IF") || !isWord(p.peekAt(1), "EXISTS") {
		return false
	}
	p.advance()
	p.advance()
	return true
}

// isSetSettingsClause reports whether the upcoming tokens begin a
// parenthesless SET <ident> = ... clause.
func (p *parser) isSetSettingsClause() bool {
	return isWord(p.peek(), "SET") && isName(p.peekAt(1)) && p.peekAt(2).kind == tEq
}

// parseOptionalCreateSettings parses an optional trailing settings clause on a
// CREATE statement.
func (p *parser) parseOptionalCreateSettings() ([]*Setting, SettingsForm) {
	if isWord(p.peek(), "SET") {
		return p.parseSettingsClause(), SettingsClauseSet
	}
	if list, form, ok := p.tryLegacyCreateSettings(); ok {
		return list, form
	}
	return nil, SettingsClauseNone
}

// parseRequiredCreateSettings parses a required trailing settings clause on a
// CREATE statement.
func (p *parser) parseRequiredCreateSettings() ([]*Setting, SettingsForm) {
	if isWord(p.peek(), "SET") {
		return p.parseSettingsClause(), SettingsClauseSet
	}
	if list, form, ok := p.tryLegacyCreateSettings(); ok {
		return list, form
	}
	p.unexpected("SET")
	return nil, SettingsClauseNone
}

// parseAlterSettings parses the settings clause of an ALTER statement.
func (p *parser) parseAlterSettings() ([]*Setting, SettingsForm) {
	if isWord(p.peek(), "SET") && p.peekAt(1).kind == tLParen {
		return p.parseLegacyAlterSettings()
	}
	return p.parseSettingsClause(), SettingsClauseSet
}

// parseSettingsClause parses SET <name> = <expression> [, <name> = <expression>]*
// without parentheses. It requires at least one setting and rejects unquoted
// DEFAULT immediately after '=' with SQL_SYNTAX.
func (p *parser) parseSettingsClause() []*Setting {
	p.expectKeyword("SET")
	p.enter()
	var list []*Setting
	for {
		name := p.ident("the name of a setting")
		p.expect(tEq)
		if isWord(p.peek(), "DEFAULT") {
			fail(p.peek().pos, "SET requires an explicit value or NULL, not DEFAULT")
		}
		start := p.peek().pos
		val := p.expr()
		list = append(list, &Setting{Name: name, Value: val, valueStart: start, valueEnd: p.last})
		if p.peek().kind != tComma {
			break
		}
		p.advance()
	}
	p.leave()
	return list
}

func matchesSettingName(id *Ident, wantLower string) bool {
	if id == nil {
		return false
	}
	return id.Name == wantLower || !id.Quoted && equalFold(id.Name, wantLower)
}

func lowerCreateTableTTL(p *parser, c *CreateTable) {
	for _, s := range c.Settings {
		if matchesSettingName(s.Name, "ttl") {
			c.InTupleTTLs = append(c.InTupleTTLs, TTLClause{
				Expr: s.Value,
				Text: p.lex.src[s.valueStart:s.valueEnd],
			})
		}
	}
}

func lowerAlterTableTTL(p *parser, a *AlterTable) {
	if len(a.Settings) != 1 || !matchesSettingName(a.Settings[0].Name, "ttl") {
		return
	}
	s := a.Settings[0]
	if lit, ok := s.Value.(*Literal); ok && lit.Kind == LiteralNull {
		a.Action = AlterDropTTL
		return
	}
	a.Action = AlterSetTTL
	a.TTL = s.Value
	a.TTLText = p.lex.src[s.valueStart:s.valueEnd]
}

// truncateStream parses TRUNCATE STREAM <stream>.
func (p *parser) truncateStream() *TruncateStream {
	tr := &TruncateStream{At: p.advance().pos}
	p.expectKeyword("STREAM")
	tr.Stream = p.objectName("the name of a stream")
	return tr
}

// truncateQueue parses TRUNCATE QUEUE <queue>.
func (p *parser) truncateQueue() *TruncateQueue {
	tr := &TruncateQueue{At: p.advance().pos}
	p.expectKeyword("QUEUE")
	tr.Queue = p.objectName("the name of a queue")
	return tr
}

// cancel parses CANCEL ON <target> { RECEIPT <expression> | NAMED
// <expression> }.
func (p *parser) cancel() *Cancel {
	c := &Cancel{At: p.advance().pos}
	p.expectKeyword("ON")
	c.Target = p.objectName("the name of a stream or a queue")
	switch {
	case p.acceptKeyword("RECEIPT"):
		c.Receipt = p.expr()
	case p.acceptKeyword("NAMED"):
		c.Name = p.expr()
	default:
		p.unexpected("RECEIPT or NAMED")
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
	e.Stream = p.objectName("the name of a stream or a queue")
	switch {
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
		failMsg(p.peek().pos, dberr.Sprintf("expected the list of the columns that the EMIT writes, found %s; an EMIT with VALUES names its columns after the name of the stream", p.peek().kind.msg()))
	}
	if p.acceptKeyword("ORDERING") {
		p.expectKeyword("KEY")
		e.OrderingKey = p.expr()
	}
	if p.acceptKeyword("HEADERS") {
		e.Headers = p.expr()
	}
	if isWord(p.peek(), "VISIBLE") {
		e.Visibility = p.visibility()
	}
	if p.acceptKeyword("FROM") {
		e.From = p.from()
		if p.acceptKeyword("WHERE") {
			e.Where = p.topCondition()
		}
		e.OrderBy, e.OrderSwitch = p.orderBy()
	}
	if p.isKeyword("ON") && isWord(p.peekAt(1), "ROW") {
		e.OnRowErrorSkip = p.onRowErrorSkip()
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
	if p.isKeyword("ON") && !isWord(p.peekAt(1), "ROW") {
		p.advance()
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
