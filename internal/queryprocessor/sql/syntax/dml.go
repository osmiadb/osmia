package syntax

import "fmt"

// insert parses INSERT. The statement names the columns that it writes: a
// statement without the list would give its values to the columns by their
// order, and a column added to the table would move them to other columns.
func (p *parser) insert() *Insert {
	ins := &Insert{At: p.advance().pos}
	p.expectKeyword("INTO")
	ins.Table = p.objectName("the name of a table")
	if p.peek().kind != tLParen || p.startsQuery(1) {
		fail(p.peek().pos, fmt.Sprintf("expected the list of the columns that the INSERT writes, found %s; an INSERT names its columns after the name of the table", p.peek().kind))
	}
	ins.Columns = p.identList("the name of a column")
	switch {
	case p.acceptKeyword("VALUES"):
		for {
			p.expect(tLParen)
			p.enter()
			ins.Values = append(ins.Values, p.exprList())
			p.leave()
			p.expect(tRParen)
			if p.peek().kind != tComma {
				break
			}
			p.advance()
		}
	case p.startsQuery(0):
		ins.Query = p.query()
	default:
		p.unexpected("VALUES or a query")
	}
	if p.isKeyword("ON") {
		ins.OnConflict = p.onConflict()
	}
	ins.Returning = p.returning()
	ins.InBackground = p.inBackground()
	return ins
}

// onConflict parses ON CONFLICT [(<column>, ...)] DO NOTHING, or ON
// CONFLICT [(<column>, ...)] DO UPDATE SET ... [WHERE ...].
func (p *parser) onConflict() *OnConflict {
	c := &OnConflict{At: p.advance().pos}
	p.expectKeyword("CONFLICT")
	if p.peek().kind == tLParen {
		c.Columns = p.identList("the name of a column")
	}
	p.expectKeyword("DO")
	if p.acceptKeyword("NOTHING") {
		c.DoNothing = true
		return c
	}
	if !p.acceptKeyword("UPDATE") {
		p.unexpected("NOTHING or UPDATE")
	}
	p.expectKeyword("SET")
	c.Set = p.assignments()
	if p.acceptKeyword("WHERE") {
		c.Where = p.topCondition()
	}
	return c
}

// assignments parses [OPTIONAL] <column> = <expression>, ...
func (p *parser) assignments() []*Assignment {
	var list []*Assignment
	for {
		at := p.peek().pos
		opt := false
		if isWord(p.peek(), "OPTIONAL") && isName(p.peekAt(1)) && p.peekAt(2).kind == tEq {
			p.acceptKeyword("OPTIONAL")
			opt = true
		}
		col := p.ident("the name of a column")
		p.expect(tEq)
		list = append(list, &Assignment{At: at, Optional: opt, Column: col, Value: p.expr()})
		if p.peek().kind != tComma {
			return list
		}
		p.advance()
	}
}

// update parses UPDATE.
func (p *parser) update() *Update {
	u := &Update{At: p.advance().pos}
	u.Table = p.objectName("the name of a table")
	p.expectKeyword("SET")
	u.Set = p.assignments()
	if p.acceptKeyword("WHERE") {
		u.Where = p.topCondition()
	}
	u.Returning = p.returning()
	u.InBackground = p.inBackground()
	return u
}

// delete parses DELETE, from a table or from dead_letters(<target>) [AS
// <alias>]. Only a delete from dead_letters() takes AS <alias> or LIMIT, and
// only a delete from a table takes IN BACKGROUND.
func (p *parser) delete() *Delete {
	d := &Delete{At: p.advance().pos}
	p.expectKeyword("FROM")
	if t := p.peek(); isWord(t, "DEAD_LETTERS") && p.peekAt(1).kind == tLParen {
		p.markFold(t.pos)
		p.advance()
		p.advance()
		p.enter()
		d.DeadLetters = p.expr()
		p.leave()
		p.expect(tRParen)
		d.Alias = p.alias()
	} else {
		d.Table = p.objectName("the name of a table")
	}
	if p.acceptKeyword("WHERE") {
		d.Where = p.topCondition()
	}
	if d.DeadLetters != nil && p.acceptKeyword("LIMIT") {
		d.Limit = p.expr()
	}
	d.Returning = p.returning()
	if d.Table != nil {
		d.InBackground = p.inBackground()
	}
	return d
}

// truncateTable parses TRUNCATE TABLE <table>.
func (p *parser) truncateTable() *TruncateTable {
	tr := &TruncateTable{At: p.advance().pos}
	p.advance()
	tr.Table = p.objectName("the name of a table")
	return tr
}

// purgeTenant parses PURGE TENANT [<type_name>] <expression> [FORCE].
func (p *parser) purgeTenant() *PurgeTenant {
	pt := &PurgeTenant{At: p.advance().pos}
	p.expectKeyword("TENANT")
	if p.startsPurgeTenantType() {
		pt.Type = p.objectName("the name of a tenant type")
	}
	pt.Tenant = p.expr()
	if pt.Type != nil {
		pt.Force = p.acceptKeyword("FORCE")
	}
	return pt
}

// startsPurgeTenantType reports whether the tokens after PURGE TENANT begin
// <type_name> followed by a tenant ID expression, rather than a standalone
// tenant ID expression.
func (p *parser) startsPurgeTenantType() bool {
	if !isName(p.peek()) {
		return false
	}
	afterIdx, qualified := 1, false
	if p.peekAt(1).kind == tDot && isName(p.peekAt(2)) {
		afterIdx, qualified = 3, true
	}
	after := p.peekAt(afterIdx)
	// The other kinds take the path after the switch.
	//exhaustive:ignore
	switch after.kind {
	case tString, tBytes, tInt, tDecimal, tFloat, tParam:
		return true
	case tLParen:
		return qualified
	}
	if isName(after) && !isWord(after, "FORCE") {
		return true
	}
	return isKeyword(after, "CAST") || isKeyword(after, "CASE") ||
		isKeyword(after, "NULL") || isKeyword(after, "TRUE") || isKeyword(after, "FALSE") ||
		isKeyword(after, "ARRAY") || isKeyword(after, "MAP")
}

// returning parses RETURNING <item>, ..., or returns nil when the next token
// is not RETURNING.
func (p *parser) returning() []*SelectItem {
	if !p.acceptKeyword("RETURNING") {
		return nil
	}
	return p.selectItems()
}

// inBackground parses IN BACKGROUND and returns true, or returns false when
// the next tokens are not IN BACKGROUND.
func (p *parser) inBackground() bool {
	if !p.isKeyword("IN") || !isWord(p.peekAt(1), "BACKGROUND") {
		return false
	}
	p.advance()
	p.advance()
	return true
}
