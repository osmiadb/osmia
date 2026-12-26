package syntax

// parseParenthesizedTTLExpr parses '(' <expression> ')' after a TTL keyword
// and returns the expression together with its raw SQL text inside the
// parentheses.
func parseParenthesizedTTLExpr(p *parser) (Expr, string) {
	p.expect(tLParen)
	p.enter()
	e, text := p.exprText()
	p.leave()
	p.expect(tRParen)
	return e, text
}

// parseTableTTL parses a table-level TTL (<expression>) element into c.
func parseTableTTL(p *parser, c *SchemaElements) {
	p.advance()
	e, text := parseParenthesizedTTLExpr(p)
	c.InTupleTTLs = append(c.InTupleTTLs, e)
	c.InTupleTTLTexts = append(c.InTupleTTLTexts, text)
}

// parseColumnTTL parses an optional column-level TTL (<expression>) SET
// <expression> clause into c.
func parseColumnTTL(p *parser, c *ColumnDef) {
	t := p.peek()
	if !isWord(t, "TTL") {
		return
	}
	c.TTLAt = t.pos
	p.advance()
	c.TTL, c.TTLText = parseParenthesizedTTLExpr(p)
	p.expectKeyword("SET")
	c.TTLSet, c.TTLSetText = p.exprText()
}

// parseAlterSetTTL parses SET TTL (<expression>) after SET into a.
func parseAlterSetTTL(p *parser, a *SchemaAlteration) {
	p.expectKeyword("TTL")
	a.Action = AlterSetTTL
	a.TTL, a.TTLText = parseParenthesizedTTLExpr(p)
}

// parseAlterSetColumnTTL parses TTL (<expression>) SET <expression> after
// ALTER COLUMN <column> SET into a.
func parseAlterSetColumnTTL(p *parser, a *SchemaAlteration) {
	a.Action = AlterSetColumnTTL
	a.TTL, a.TTLText = parseParenthesizedTTLExpr(p)
	p.expectKeyword("SET")
	a.TTLSet, a.TTLSetText = p.exprText()
}
