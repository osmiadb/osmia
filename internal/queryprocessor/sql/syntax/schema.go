package syntax

import "github.com/osmiadb/osmia/internal/gen/defs/statements"

// CreateSchema is CREATE SCHEMA.
type CreateSchema struct {
	At          int
	IfNotExists bool
	Name        *Ident
}

// DropSchema is DROP SCHEMA.
type DropSchema struct {
	At       int
	IfExists bool
	Name     *Ident
	Cascade  bool
}

// Pos returns the offset of CREATE.
func (n *CreateSchema) Pos() int { return n.At }

// Pos returns the offset of DROP.
func (n *DropSchema) Pos() int { return n.At }

// Kind returns statements.CreateSchema.
func (*CreateSchema) Kind() statements.Kind { return statements.CreateSchema }

// Kind returns statements.DropSchema.
func (*DropSchema) Kind() statements.Kind { return statements.DropSchema }

func (*CreateSchema) syntaxNode() {}
func (*DropSchema) syntaxNode()   {}

// createSchema parses CREATE SCHEMA [IF NOT EXISTS] <namespace>.
func (p *parser) createSchema() *CreateSchema {
	c := &CreateSchema{At: p.advance().pos}
	p.advance()
	if isWord(p.peek(), "IF") && p.isKeywordAt(1, "NOT") {
		p.advance()
		p.advance()
		p.expectKeyword("EXISTS")
		c.IfNotExists = true
	}
	c.Name = p.ident("the name of a namespace")
	return c
}

// dropSchema parses DROP SCHEMA [IF EXISTS] <namespace> [CASCADE].
func (p *parser) dropSchema() *DropSchema {
	d := &DropSchema{At: p.advance().pos}
	p.advance()
	if isWord(p.peek(), "IF") && isWord(p.peekAt(1), "EXISTS") {
		p.advance()
		p.advance()
		d.IfExists = true
	}
	d.Name = p.ident("the name of a namespace")
	d.Cascade = p.acceptKeyword("CASCADE")
	return d
}
