package syntax

// SettingsForm identifies how a DDL statement wrote its settings clause.
type SettingsForm uint8

const (
	// SettingsClauseNone means the statement wrote no settings clause.
	SettingsClauseNone SettingsForm = iota
	// SettingsClauseSet means the statement wrote SET <name> = <expr>, ...
	// without parentheses.
	SettingsClauseSet
	// SettingsClauseLegacyParen means the statement wrote parenthesized
	// WITH (...) or SET (...).
	SettingsClauseLegacyParen
)

// settings parses '(' <name> = <expression>, ... ')' with at least one
// setting.
func (p *parser) settings() []*Setting {
	p.expect(tLParen)
	p.enter()
	var list []*Setting
	for {
		name := p.ident("the name of a setting")
		p.expect(tEq)
		start := p.peek().pos
		val := p.expr()
		list = append(list, &Setting{Name: name, Value: val, valueStart: start, valueEnd: p.last})
		if p.peek().kind != tComma {
			break
		}
		p.advance()
	}
	p.leave()
	p.expect(tRParen)
	return list
}

// tryLegacyCreateSettings parses a parenthesized WITH (<setting>, ...) clause
// when the next token is WITH.
func (p *parser) tryLegacyCreateSettings() ([]*Setting, SettingsForm, bool) {
	if !p.acceptKeyword("WITH") {
		return nil, SettingsClauseNone, false
	}
	return p.settings(), SettingsClauseLegacyParen, true
}

// tryLegacyAlterSettings parses SET (<setting>, ...) into a when the next
// tokens begin a parenthesized event-settings clause.
func (p *parser) tryLegacyAlterSettings(a *AlterEvents) bool {
	if isWord(p.peek(), "SET") && p.peekAt(1).kind == tLParen {
		p.expectKeyword("SET")
		a.Settings = p.settings()
		a.SettingsForm = SettingsClauseLegacyParen
		return true
	}
	return false
}

// isLegacyAlterSetTTL reports whether the next tokens begin the legacy
// SET TTL (<expression>) action (SET followed by unquoted TTL and not '=').
func (p *parser) isLegacyAlterSetTTL() bool {
	return isWord(p.peek(), "SET") && isWord(p.peekAt(1), "TTL") && p.peekAt(2).kind != tEq
}

// parseLegacyAlterSettings parses SET (<setting>, ...).
func (p *parser) parseLegacyAlterSettings() ([]*Setting, SettingsForm) {
	p.expectKeyword("SET")
	return p.settings(), SettingsClauseLegacyParen
}

// legacyIsStaticTokenStmt reports whether the tokens after an unquoted ISSUER
// token at nameIdx begin a parenthesized WITH (...) or SET (...) clause.
func legacyIsStaticTokenStmt(p *parser, nameIdx int) bool {
	after := p.peekAt(nameIdx + 1)
	return (isWord(after, "WITH") || isWord(after, "SET")) && p.peekAt(nameIdx+2).kind == tLParen
}

// parseLegacyTableTTL parses a table-level TTL (<expression>) element into c.
func parseLegacyTableTTL(p *parser, c *SchemaElements) {
	p.advance()
	e, text := parseParenthesizedTTLExpr(p)
	c.InTupleTTLs = append(c.InTupleTTLs, TTLClause{Expr: e, Text: text})
}

// parseLegacyAlterSetTTL parses SET TTL (<expression>) after SET into a.
func parseLegacyAlterSetTTL(p *parser, a *SchemaAlteration) {
	p.expectKeyword("TTL")
	a.Action = AlterSetTTL
	a.TTL, a.TTLText = parseParenthesizedTTLExpr(p)
}

// tryLegacyAlterDropTTL parses DROP TTL after DROP into a when the next token
// is TTL.
func (p *parser) tryLegacyAlterDropTTL(a *SchemaAlteration) bool {
	if !p.acceptKeyword("TTL") {
		return false
	}
	a.Action = AlterDropTTL
	return true
}
