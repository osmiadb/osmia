package syntax

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/opt"
)

// ExprText pairs a parsed expression with its raw SQL text slice.
type ExprText struct {
	Expr Expr
	Text string
}

// OnDeleteEmitDef defines a table-level ON DELETE [<name>] EMIT INTO hook
// declaration. Name is nil when the name is omitted. Columns and Values are
// both nil when the target column list is omitted; otherwise Values holds one
// ExprText per entry in order.
type OnDeleteEmitDef struct {
	At          int
	Name        *Ident
	Target      *ObjectName
	Columns     []*Ident
	Values      []ExprText
	OrderingKey opt.Val[ExprText]
	Headers     opt.Val[ExprText]
	Where       opt.Val[ExprText]
}

// parseParenthesizedExprText parses '(' <expression> ')' and returns the
// parsed expression together with its raw SQL text inside the parentheses.
func parseParenthesizedExprText(p *parser) ExprText {
	p.expect(tLParen)
	p.enter()
	e, text := p.exprText()
	p.leave()
	p.expect(tRParen)
	return ExprText{Expr: e, Text: text}
}

// parseTableOnDeleteEmit parses a table-level ON DELETE EMIT INTO element into c.
func parseTableOnDeleteEmit(p *parser, c *SchemaElements) {
	c.OnDeleteEmits = append(c.OnDeleteEmits, parseOnDeleteEmit(p))
}

// parseAlterAddOnDelete parses ADD ON DELETE [<name>] EMIT INTO ... after ADD.
func parseAlterAddOnDelete(p *parser, a *SchemaAlteration) {
	a.Action = AlterAddOnDelete
	a.OnDelete = parseOnDeleteEmit(p)
}

// parseAlterDropOnDelete parses DROP ON DELETE <name> after DROP ON.
func parseAlterDropOnDelete(p *parser, a *SchemaAlteration) {
	p.expectKeyword("DELETE")
	a.Action = AlterDropOnDelete
	a.OnDeleteName = p.ident("the name of a delete hook")
}

// parseOnDeleteEmit parses ON DELETE [<name>] EMIT INTO <queue_or_stream>
// [ (<columns>) VALUES (<exprs>) ] [ ORDERING KEY (<expr>) ]
// [ HEADERS (<expr>) ] [ WHERE (<cond>) ].
func parseOnDeleteEmit(p *parser) *OnDeleteEmitDef {
	d := &OnDeleteEmitDef{At: p.expectKeyword("ON")}
	p.expectKeyword("DELETE")
	if !isWord(p.peek(), "EMIT") || !isWord(p.peekAt(1), "INTO") {
		d.Name = p.ident("the name of a delete hook")
	}
	p.expectKeyword("EMIT")
	p.expectKeyword("INTO")
	d.Target = p.objectName("the name of a stream or a queue")
	switch {
	case p.peek().kind == tLParen:
		d.Columns = p.identList("the name of a column")
		p.expectKeyword("VALUES")
		p.expect(tLParen)
		p.enter()
		for {
			e, text := p.exprText()
			d.Values = append(d.Values, ExprText{Expr: e, Text: text})
			if p.peek().kind != tComma {
				break
			}
			p.advance()
		}
		p.leave()
		p.expect(tRParen)
	case isWord(p.peek(), "VALUES") && p.peekAt(1).kind == tLParen:
		failMsg(p.peek().pos, dberr.Sprintf("expected the list of the columns that ON DELETE EMIT INTO writes, found %s; a delete hook with VALUES names its columns after the target", p.peek().kind.msg()))
	}
	if p.acceptKeyword("ORDERING") {
		p.expectKeyword("KEY")
		d.OrderingKey = opt.Some(parseParenthesizedExprText(p))
	}
	if p.acceptKeyword("HEADERS") {
		d.Headers = opt.Some(parseParenthesizedExprText(p))
	}
	if p.acceptKeyword("WHERE") {
		d.Where = opt.Some(parseParenthesizedExprText(p))
	}
	return d
}
