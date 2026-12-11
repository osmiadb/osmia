package syntax

// createTable parses CREATE TABLE, CREATE APPEND ONLY TABLE, and CREATE TRAIL.
func (p *parser) createTable() *CreateTable {
	c := &CreateTable{At: p.advance().pos}
	want := "the name of a table"
	switch {
	case p.acceptKeyword("TRAIL"):
		c.Trail = true
		c.AppendOnly = true
		want = "the name of a trail"
	case p.acceptKeyword("APPEND"):
		p.expectKeyword("ONLY")
		p.expectKeyword("TABLE")
		c.AppendOnly = true
	default:
		p.expectKeyword("TABLE")
	}
	if isWord(p.peek(), "IF") && p.isKeywordAt(1, "NOT") {
		p.advance()
		p.advance()
		p.expectKeyword("EXISTS")
		c.IfNotExists = true
	}
	c.Name = p.objectName(want)
	p.tableElements(c)
	switch {
	case !c.AppendOnly && isWord(p.peek(), "SHARED"):
		c.Shares = append(c.Shares, p.expectKeyword("SHARED"))
		c.TrailingScope = true
	case isWord(p.peek(), "TENANT") && isWord(p.peekAt(1), "KEY") && p.peekAt(2).kind == tLParen:
		c.TenantKeys = append(c.TenantKeys, p.tenantKey())
		c.TrailingScope = true
	}
	if c.AppendOnly && p.acceptKeyword("WITH") {
		c.Settings = p.settings()
	} else if t := p.peek(); isWord(t, "TTL") {
		c.TTLAt = t.pos
		p.acceptKeyword("TTL")
		c.TTL = p.expr()
	}
	return c
}

// tableElements parses '(' <column or table element>, ... ')' into c.
func (p *parser) tableElements(c *CreateTable) {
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
		case isWord(t, "SHARED") && (p.peekAt(1).kind == tComma || p.peekAt(1).kind == tRParen):
			c.Shares = append(c.Shares, p.advance().pos)
		case p.startsLink():
			c.Links = append(c.Links, p.linkDef())
		case isWord(t, "TENANT") && isWord(p.peekAt(1), "KEY") && p.peekAt(2).kind == tLParen:
			c.TenantKeys = append(c.TenantKeys, p.tenantKey())
		case isWord(t, "TIME") && isWord(p.peekAt(1), "KEY") && p.peekAt(2).kind == tLParen:
			c.TimeKeys = append(c.TimeKeys, p.timeKey())
		case isWord(t, "TIME") && isWord(p.peekAt(1), "INDEX") && p.peekAt(2).kind == tLParen:
			c.TimeIndexes = append(c.TimeIndexes, p.timeIndex())
		case isWord(t, "DEDUP") && isWord(p.peekAt(1), "KEY") && p.peekAt(2).kind == tLParen:
			c.DedupKeys = append(c.DedupKeys, p.dedupKey())
		case isWord(t, "SUBJECT") && isWord(p.peekAt(1), "KEY") && p.peekAt(2).kind == tLParen:
			c.SubjectKeys = append(c.SubjectKeys, p.subjectKey())
		case isWord(t, "TTL") && p.peekAt(1).kind == tLParen:
			p.advance()
			p.expect(tLParen)
			p.enter()
			e := p.expr()
			p.leave()
			p.expect(tRParen)
			c.InTupleTTLs = append(c.InTupleTTLs, e)
		default:
			c.Columns = append(c.Columns, p.columnDef())
		}
		if p.peek().kind != tComma {
			break
		}
		p.advance()
	}
	p.expect(tRParen)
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

// startsLink reports whether the next tokens begin a LINK table element, and
// not a column named "link". It scans past p.ahead on a copy of p.lex so that
// a column named "link" does not buffer the rest of the statement in p.ahead.
func (p *parser) startsLink() bool {
	if !isWord(p.peek(), "LINK") {
		return false
	}
	second := p.peekAt(1)
	if !isName(second) && second.kind != tKeyword {
		return false
	}
	if p.peekAt(2).kind != tLParen {
		return false
	}
	i := 3
	lex := p.lex
	next := func() token {
		var t token
		if i < len(p.ahead) {
			t = p.ahead[i]
		} else {
			t = lex.next()
		}
		i++
		return t
	}
	t := next()
	if t.kind != tRParen {
		for {
			if !isName(t) && t.kind != tKeyword {
				return false
			}
			t = next()
			if t.kind == tRParen {
				break
			}
			if t.kind != tComma {
				return false
			}
			t = next()
		}
	}
	return isWord(next(), "TO")
}

// linkDef parses LINK <name> (<column>, ...) TO <table> [ENFORCED].
func (p *parser) linkDef() *LinkDef {
	at := p.expectKeyword("LINK")
	name := p.ident("the name of a link")
	cols := p.identList("the name of a column")
	p.expectKeyword("TO")
	target := p.objectName("the name of a table")
	enforced := p.acceptKeyword("ENFORCED")
	return &LinkDef{At: at, Name: name, Columns: cols, Target: target, Enforced: enforced}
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

// timeKey parses TIME KEY (<column>) and returns the column.
func (p *parser) timeKey() *Ident {
	p.acceptKeyword("TIME")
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

// dedupKey parses DEDUP KEY (<column>, ...) and returns the columns.
func (p *parser) dedupKey() []*Ident {
	p.acceptKeyword("DEDUP")
	p.acceptKeyword("KEY")
	return p.identList("the name of a column")
}

// subjectKey parses SUBJECT KEY (<column>) and returns the column.
func (p *parser) subjectKey() *Ident {
	p.acceptKeyword("SUBJECT")
	p.acceptKeyword("KEY")
	p.expect(tLParen)
	col := p.ident("the name of a column")
	p.expect(tRParen)
	return col
}

// dropTable parses DROP TABLE [IF EXISTS] <table> [CASCADE] and DROP TRAIL
// [IF EXISTS] <trail> [CASCADE].
func (p *parser) dropTable() *DropTable {
	d := &DropTable{At: p.advance().pos}
	want := "the name of a table"
	if p.acceptKeyword("TRAIL") {
		d.Trail = true
		want = "the name of a trail"
	} else {
		p.expectKeyword("TABLE")
	}
	if isWord(p.peek(), "IF") && isWord(p.peekAt(1), "EXISTS") {
		p.advance()
		p.advance()
		d.IfExists = true
	}
	d.Name = p.objectName(want)
	d.Cascade = p.acceptKeyword("CASCADE")
	return d
}

// createType parses CREATE [TENANT] TYPE [IF NOT EXISTS] <name> AS <type>.
func (p *parser) createType() *CreateType {
	c := &CreateType{At: p.advance().pos}
	c.Tenant = p.acceptKeyword("TENANT")
	p.expectKeyword("TYPE")
	if isWord(p.peek(), "IF") && p.isKeywordAt(1, "NOT") {
		p.advance()
		p.advance()
		p.expectKeyword("EXISTS")
		c.IfNotExists = true
	}
	c.Name = p.objectName("the name of a type")
	p.expectKeyword("AS")
	c.Base = p.typ()
	return c
}

// dropType parses DROP TYPE [IF EXISTS] <name> [CASCADE].
func (p *parser) dropType() *DropType {
	d := &DropType{At: p.advance().pos}
	p.advance()
	if isWord(p.peek(), "IF") && isWord(p.peekAt(1), "EXISTS") {
		p.advance()
		p.advance()
		d.IfExists = true
	}
	d.Name = p.objectName("the name of a type")
	d.Cascade = p.acceptKeyword("CASCADE")
	return d
}
