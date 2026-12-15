package syntax

// fenceTenant parses FENCE TENANT [REPLACE <expr> | FORCE]. The tenant of
// the request is the tenant that the statement fences, so the statement
// names none. REPLACE and FORCE exclude each other: after one of them, the
// statement ends.
func (p *parser) fenceTenant() *FenceTenant {
	f := &FenceTenant{At: p.advance().pos}
	p.expectKeyword("TENANT")
	switch {
	case p.acceptKeyword("REPLACE"):
		f.Replace = p.expr()
	case p.acceptKeyword("FORCE"):
		f.Force = true
	}
	return f
}

// unfenceTenant parses UNFENCE TENANT [FORCE].
func (p *parser) unfenceTenant() *UnfenceTenant {
	u := &UnfenceTenant{At: p.advance().pos}
	p.expectKeyword("TENANT")
	u.Force = p.acceptKeyword("FORCE")
	return u
}

// setAutoIncrement parses SET AUTO_INCREMENT ON <table> (<column>) =
// <expr>.
func (p *parser) setAutoIncrement() *SetAutoIncrement {
	s := &SetAutoIncrement{At: p.advance().pos}
	p.expectKeyword("AUTO_INCREMENT")
	p.expectKeyword("ON")
	s.Table = p.objectName("the name of a table")
	p.expect(tLParen)
	s.Column = p.ident("the name of a column")
	p.expect(tRParen)
	p.expect(tEq)
	s.Value = p.expr()
	return s
}
