package syntax

import "github.com/osmiadb/osmia/internal/dberr"

// insert parses INSERT, into a table or into dead_letters(<target>).
// The statement names the columns that it writes: a statement without the list
// would give its values to the columns by their order, and a column added to
// the target would move them to other columns.
func (p *parser) insert() *Insert {
	ins := &Insert{At: p.advance().pos}
	p.expectKeyword("INTO")
	target := dberr.Sprintf("the name of the table")
	if p.startsDeadLettersInsert(0) {
		p.markFold(p.peek().pos)
		p.advance()
		p.advance()
		p.enter()
		ins.DeadLetters = p.expr()
		p.leave()
		p.expect(tRParen)
		target = dberr.Sprintf("dead_letters()")
	} else {
		ins.Table = p.objectName("the name of a table")
	}
	if p.peek().kind != tLParen || p.startsQuery(1) {
		failMsg(p.peek().pos, dberr.Sprintf("expected the list of the columns that the INSERT writes, found %s; an INSERT names its columns after %s", p.peek().kind.msg(), target))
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
	if p.isKeyword("ON") && !isWord(p.peekAt(1), "ROW") {
		ins.OnConflict = p.onConflict()
	}
	if p.isKeyword("ON") && isWord(p.peekAt(1), "ROW") {
		ins.OnRowErrorSkip = p.onRowErrorSkip()
	}
	ins.Returning = p.returning()
	return ins
}

// startsDeadLettersInsert reports whether the tokens from the token at the
// index at after INSERT INTO begin dead_letters(<target>) rather than a table
// named dead_letters followed by its column list.
func (p *parser) startsDeadLettersInsert(at int) bool {
	if !p.startsDeadLetters(at) {
		return false
	}
	if !isName(p.peekAt(at + 2)) {
		return true
	}
	i := at + 3
	for p.peekAt(i).kind == tComma {
		if !isName(p.peekAt(i + 1)) {
			return true
		}
		i += 2
	}
	if p.peekAt(i).kind != tRParen {
		return true
	}
	return p.peekAt(i+1).kind == tLParen && !p.startsQuery(i+2)
}

// startsDeadLetters reports whether the tokens from the token at the index at
// begin dead_letters(, rather than the name of a table named dead_letters.
func (p *parser) startsDeadLetters(at int) bool {
	return isWord(p.peekAt(at), "DEAD_LETTERS") && p.peekAt(at+1).kind == tLParen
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

// onRowErrorSkip parses ON ROW ERROR SKIP.
func (p *parser) onRowErrorSkip() bool {
	p.expectKeyword("ON")
	p.expectKeyword("ROW")
	p.expectKeyword("ERROR")
	p.expectKeyword("SKIP")
	return true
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
		value := p.expr
		if opt {
			value = func() Expr { return p.optionalPart(p.expr) }
		}
		list = append(list, &Assignment{At: at, Optional: opt, Column: col, Value: value()})
		if p.peek().kind != tComma {
			return list
		}
		p.advance()
	}
}

// update parses UPDATE <table> [AS <alias>] SET ... [WHERE ...] [ORDER BY
// ...] [LIMIT ...] [RETURNING ...].
func (p *parser) update() *Update {
	u := &Update{At: p.advance().pos}
	u.Table = p.objectName("the name of a table")
	u.Alias = p.alias()
	p.expectKeyword("SET")
	u.Set = p.assignments()
	if p.acceptKeyword("WHERE") {
		u.Where = p.topCondition()
	}
	u.OrderBy, u.OrderSwitch = p.orderBy()
	if p.acceptKeyword("LIMIT") {
		u.Limit = p.expr()
	}
	u.Returning = p.returning()
	return u
}

// delete parses DELETE FROM <table> [AS <alias>] [WHERE ...] [ORDER BY ...]
// [LIMIT ...] [RETURNING ...], and DELETE FROM dead_letters(<target>) [AS
// <alias>] [WHERE ...] [LIMIT ...] [RETURNING ...].
func (p *parser) delete() *Delete {
	d := &Delete{At: p.advance().pos}
	p.expectKeyword("FROM")
	if p.startsDeadLetters(0) {
		p.markFold(p.peek().pos)
		p.advance()
		p.advance()
		p.enter()
		d.DeadLetters = p.expr()
		p.leave()
		p.expect(tRParen)
		d.Alias = p.alias()
	} else {
		d.Table = p.objectName("the name of a table")
		d.Alias = p.alias()
	}
	if p.acceptKeyword("WHERE") {
		d.Where = p.topCondition()
	}
	if d.Table != nil {
		d.OrderBy, d.OrderSwitch = p.orderBy()
	}
	if p.acceptKeyword("LIMIT") {
		d.Limit = p.expr()
	}
	d.Returning = p.returning()
	return d
}

// truncateTable parses TRUNCATE TABLE <table>.
func (p *parser) truncateTable() *TruncateTable {
	tr := &TruncateTable{At: p.advance().pos}
	p.expectKeyword("TABLE")
	tr.Table = p.objectName("the name of a table")
	return tr
}

// purgeTenant parses PURGE TENANT [FORCE]. The tenant of the request is the
// tenant that the statement removes, so the statement names none.
func (p *parser) purgeTenant() *PurgeTenant {
	pt := &PurgeTenant{At: p.advance().pos}
	p.expectKeyword("TENANT")
	pt.Force = p.acceptKeyword("FORCE")
	return pt
}

// returning parses RETURNING <item>, ..., or returns nil when the next token
// is not RETURNING.
func (p *parser) returning() []*SelectItem {
	if !p.acceptKeyword("RETURNING") {
		return nil
	}
	return p.selectItems()
}

// startJob parses START JOB ALTER TABLE <table> <action>, and START JOB
// [CROSS TENANT] followed by UPDATE, DELETE from a table, or INSERT. An
// INSERT INTO dead_letters() parses too: the binder rejects it with
// INVALID_REQUEST.
func (p *parser) startJob() *StartJob {
	j := &StartJob{At: p.advance().pos}
	p.expectKeyword("JOB")
	t := p.peek()
	if isWord(t, "ALTER") && isWord(p.peekAt(1), "TABLE") {
		j.Statement = p.alterTable()
		return j
	}
	if isKeyword(t, "CROSS") {
		p.advance()
		p.expectKeyword("TENANT")
		j.CrossTenant = true
		t = p.peek()
	}
	switch {
	case isWord(t, "UPDATE"):
		j.Statement = p.update()
	case isWord(t, "DELETE") && !p.startsDeadLetters(2):
		j.Statement = p.delete()
	case isWord(t, "INSERT"):
		j.Statement = p.insert()
	case j.CrossTenant:
		p.unexpected("UPDATE, DELETE FROM <table>, or INSERT INTO <table>")
	default:
		p.unexpected("ALTER TABLE, CROSS TENANT, UPDATE, DELETE FROM <table>, or INSERT INTO <table>")
	}
	return j
}
