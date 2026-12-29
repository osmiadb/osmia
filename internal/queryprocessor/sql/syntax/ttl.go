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

// parseAlterSetColumnTTL parses TTL (<expression>) SET <expression> after
// ALTER COLUMN <column> SET into a.
func parseAlterSetColumnTTL(p *parser, a *SchemaAlteration) {
	a.Action = AlterSetColumnTTL
	a.TTL, a.TTLText = parseParenthesizedTTLExpr(p)
	p.expectKeyword("SET")
	a.TTLSet, a.TTLSetText = p.exprText()
}
