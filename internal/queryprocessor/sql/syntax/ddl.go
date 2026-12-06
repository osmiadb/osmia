package syntax

// createTable parses CREATE TABLE and CREATE APPEND ONLY TABLE.
func (p *parser) createTable() *CreateTable {
	c := &CreateTable{At: p.advance().pos}
	if p.acceptKeyword("APPEND") {
		p.expectKeyword("ONLY")
		c.AppendOnly = true
	}
	p.advance()
	if isWord(p.peek(), "IF") && p.isKeywordAt(1, "NOT") {
		p.advance()
		p.advance()
		p.expectKeyword("EXISTS")
		c.IfNotExists = true
	}
	c.Name = p.objectName("the name of a table")
	p.expect(tLParen)
	for {
		t := p.peek()
		switch {
		case isKeyword(t, "CONSTRAINT"):
			p.advance()
			name := p.ident("the name of a constraint")
			c.Constraints = append(c.Constraints, p.constraint(t.pos, name))
		case isKeyword(t, "PRIMARY") || isKeyword(t, "UNIQUE") || isKeyword(t, "CHECK"):
			c.Constraints = append(c.Constraints, p.constraint(t.pos, nil))
		case isWord(t, "INDEX") && p.peekAt(1).kind == tLParen:
			c.Indexes = append(c.Indexes, p.indexDef())
		case isWord(t, "TENANT") && isWord(p.peekAt(1), "KEY") && p.peekAt(2).kind == tLParen:
			c.TenantKeys = append(c.TenantKeys, p.tenantKey())
		case isWord(t, "TIME") && isWord(p.peekAt(1), "INDEX") && p.peekAt(2).kind == tLParen:
			c.TimeIndexes = append(c.TimeIndexes, p.timeIndex())
		default:
			c.Columns = append(c.Columns, p.columnDef())
		}
		if p.peek().kind != tComma {
			break
		}
		p.advance()
	}
	p.expect(tRParen)
	if t := p.peek(); isWord(t, "TTL") {
		c.TTLAt = t.pos
		p.acceptKeyword("TTL")
		c.TTL = p.expr()
	}
	return c
}

// isKeywordAt says whether the token i places after the next token is the
// reserved word w.
func (p *parser) isKeywordAt(i int, w string) bool { return isKeyword(p.peekAt(i), w) }

// constraint parses PRIMARY KEY (...), UNIQUE (...), or CHECK (...). at is
// the offset of the constraint, and name is the name that CONSTRAINT gives,
// or nil.
func (p *parser) constraint(at int, name *Ident) *Constraint {
	c := &Constraint{At: at, Name: name}
	switch {
	case p.acceptKeyword("PRIMARY"):
		p.expectKeyword("KEY")
		c.Kind = ConstraintPrimaryKey
		c.Columns = p.identList("the name of a column")
	case p.acceptKeyword("UNIQUE"):
		c.Kind = ConstraintUnique
		c.Columns = p.identList("the name of a column")
	case p.acceptKeyword("CHECK"):
		c.Kind = ConstraintCheck
		p.expect(tLParen)
		p.enter()
		c.Check, c.CheckText = p.exprText()
		p.leave()
		p.expect(tRParen)
	default:
		p.unexpected("PRIMARY KEY, UNIQUE, or CHECK")
	}
	return c
}

// columnDef parses <column> <type> [DEFAULT <expression> | AUTO_INCREMENT |
// AS (<expression>) STORED] [TTL <expression> SET <expression>].
func (p *parser) columnDef() *ColumnDef {
	c := &ColumnDef{Name: p.ident("the name of a column or a constraint")}
	c.Type = p.typ()
	switch {
	case p.acceptKeyword("DEFAULT"):
		c.Default, c.DefaultText = p.exprText()
	case p.acceptKeyword("AUTO_INCREMENT"):
		c.AutoIncrement = true
	case p.acceptKeyword("AS"):
		p.expect(tLParen)
		p.enter()
		c.Generated, c.GeneratedText = p.exprText()
		p.leave()
		p.expect(tRParen)
		p.expectKeyword("STORED")
	}
	if t := p.peek(); isWord(t, "TTL") {
		c.TTLAt = t.pos
		p.acceptKeyword("TTL")
		c.TTL = p.expr()
		p.expectKeyword("SET")
		c.TTLSet = p.expr()
	}
	return c
}

// indexDef parses INDEX (<column>).
func (p *parser) indexDef() *IndexDef {
	at := p.advance().pos
	p.expect(tLParen)
	col := p.ident("the name of a column")
	p.expect(tRParen)
	return &IndexDef{At: at, Column: col}
}

// tenantKey parses TENANT KEY (<column>) and returns the column.
func (p *parser) tenantKey() *Ident {
	p.acceptKeyword("TENANT")
	p.acceptKeyword("KEY")
	p.expect(tLParen)
	col := p.ident("the name of a column")
	p.expect(tRParen)
	return col
}

// timeIndex parses TIME INDEX (<column>) and returns the column.
func (p *parser) timeIndex() *Ident {
	p.acceptKeyword("TIME")
	p.acceptKeyword("INDEX")
	p.expect(tLParen)
	col := p.ident("the name of a column")
	p.expect(tRParen)
	return col
}

// dropTable parses DROP TABLE [IF EXISTS] <table> [CASCADE].
func (p *parser) dropTable() *DropTable {
	d := &DropTable{At: p.advance().pos}
	p.advance()
	if isWord(p.peek(), "IF") && isWord(p.peekAt(1), "EXISTS") {
		p.advance()
		p.advance()
		d.IfExists = true
	}
	d.Name = p.objectName("the name of a table")
	d.Cascade = p.acceptKeyword("CASCADE")
	return d
}
