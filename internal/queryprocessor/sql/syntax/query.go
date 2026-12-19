package syntax

import "strings"

// query parses a query: [WITH ...] SELECT ... [UNION ...] [ORDER BY ...]
// [LIMIT ...].
//
// The items of the FROM of the query are levels of nesting around
// everything that the query holds. The parser reads the items of a SELECT
// before its FROM, so it counts the items of FROM at the end of the query:
// it adds their number to the deepest level of what the query holds.
// crossTenantQuery parses CROSS TENANT [EXCLUDING FENCED] <query>.
func (p *parser) crossTenantQuery() *Query {
	at := p.expectKeyword("CROSS")
	p.expectKeyword("TENANT")
	excludingFenced := false
	if p.acceptKeyword("EXCLUDING") {
		p.expectKeyword("FENCED")
		excludingFenced = true
	}
	q := p.query()
	q.At = at
	q.CrossTenant = true
	q.ExcludingFenced = excludingFenced
	return q
}

func (p *parser) query() *Query {
	p.queries++
	around := p.high
	p.high = p.depth
	q := p.clauses()
	items := 0
	for _, s := range q.Selects {
		if s.From != nil {
			items = max(items, s.From.Items())
		}
	}
	p.nests(p.high + items)
	p.high = max(around, p.high+items)
	return q
}

// clauses parses the clauses of a query.
func (p *parser) clauses() *Query {
	q := &Query{At: p.peek().pos}
	if p.acceptKeyword("WITH") {
		for {
			name := p.ident("the name of a query")
			p.expectKeyword("AS")
			p.expect(tLParen)
			p.enter()
			sub := p.query()
			p.leave()
			p.expect(tRParen)
			q.With = append(q.With, &CTE{Name: name, Query: sub})
			if p.peek().kind != tComma {
				break
			}
			p.advance()
		}
	}
	q.Selects = append(q.Selects, p.selectCore())
	for p.isKeyword("UNION") {
		at := p.advance().pos
		q.Unions = append(q.Unions, Union{At: at, All: p.acceptKeyword("ALL")})
		q.Selects = append(q.Selects, p.selectCore())
	}
	q.OrderBy, q.OrderSwitch = p.orderBy()
	if p.acceptKeyword("LIMIT") {
		q.Limit = p.expr()
	}
	return q
}

// orderBy parses [ORDER BY { <order_item>, ... | SWITCH ... }]: the items
// of ORDER BY, or ORDER BY SWITCH. Both are nil without ORDER BY.
func (p *parser) orderBy() ([]*OrderItem, *OrderSwitch) {
	if !p.acceptKeyword("ORDER") {
		return nil, nil
	}
	p.expectKeyword("BY")
	if isWord(p.peek(), "SWITCH") && (p.peekAt(1).kind == tParam || isWord(p.peekAt(2), "WHEN") || isWord(p.peekAt(2), "DEFAULT")) {
		return nil, p.orderSwitch()
	}
	return p.orderItems(), nil
}

// orderSwitch parses SWITCH $<param> [DEFAULT '<label>'] WHEN '<label>' THEN
// <order_item>, ... END after ORDER BY.
func (p *parser) orderSwitch() *OrderSwitch {
	sw := &OrderSwitch{At: p.expectKeyword("SWITCH")}
	sw.Param = p.param(p.expect(tParam))
	if p.acceptKeyword("DEFAULT") {
		dt := p.expect(tString)
		sw.Default = &Literal{At: dt.pos, Kind: LiteralString, Text: NewLiteralText(dt.text)}
	}
	for first := true; ; first = false {
		var whenAt int
		if first {
			whenAt = p.expectKeyword("WHEN")
		} else {
			if !p.isKeyword("WHEN") {
				break
			}
			whenAt = p.advance().pos
		}
		lt := p.expect(tString)
		p.expectKeyword("THEN")
		sw.Branches = append(sw.Branches, &OrderWhen{
			At:      whenAt,
			Label:   &Literal{At: lt.pos, Kind: LiteralString, Text: NewLiteralText(lt.text)},
			OrderBy: p.orderItems(),
		})
	}
	if p.isKeyword("ELSE") {
		fail(p.peek().pos, "ORDER BY SWITCH does not take ELSE; use DEFAULT")
	}
	p.expectKeyword("END")
	return sw
}

// orderItems parses the items of ORDER BY, after BY.
func (p *parser) orderItems() []*OrderItem {
	var items []*OrderItem
	for {
		item := &OrderItem{Expr: p.expr()}
		if !p.acceptKeyword("ASC") {
			item.Desc = p.acceptKeyword("DESC")
		}
		if p.acceptKeyword("NULLS") {
			switch {
			case p.acceptKeyword("FIRST"):
				item.Nulls = NullsFirst
			case p.acceptKeyword("LAST"):
				item.Nulls = NullsLast
			default:
				p.unexpected("FIRST or LAST")
			}
		}
		items = append(items, item)
		if p.peek().kind != tComma {
			return items
		}
		p.advance()
	}
}

// selectCore parses SELECT ... [FROM ...] [WHERE ...] [GROUP BY ...]
// [HAVING ...].
func (p *parser) selectCore() *Select {
	s := &Select{At: p.expectKeyword("SELECT")}
	s.Distinct = p.acceptKeyword("DISTINCT")
	s.Items = p.selectItems()
	if p.acceptKeyword("FROM") {
		s.From = p.from()
	}
	if p.acceptKeyword("WHERE") {
		s.Where = p.topCondition()
	}
	if p.acceptKeyword("GROUP") {
		p.expectKeyword("BY")
		s.GroupBy = p.exprList()
		if isWord(p.peek(), "FILL") {
			s.Fill = p.fill()
		}
	}
	if p.acceptKeyword("HAVING") {
		s.Having = p.topCondition()
	}
	return s
}

// fill parses FILL FROM <expr> TO <expr> STEP <expr> [TIME ZONE <expr>].
func (p *parser) fill() *Fill {
	f := &Fill{At: p.expectKeyword("FILL")}
	p.expectKeyword("FROM")
	f.From = p.expr()
	p.expectKeyword("TO")
	f.To = p.expr()
	p.expectKeyword("STEP")
	f.Step = p.expr()
	if p.acceptKeyword("TIME") {
		p.expectKeyword("ZONE")
		f.TimeZone = p.expr()
	}
	return f
}

// selectItems parses the list of a SELECT or of RETURNING.
func (p *parser) selectItems() []*SelectItem {
	var items []*SelectItem
	for {
		items = append(items, p.selectItem())
		if p.peek().kind != tComma {
			return items
		}
		p.advance()
	}
}

// selectItem parses '*', <table>.*, or an expression with an optional AS.
func (p *parser) selectItem() *SelectItem {
	t := p.peek()
	if t.kind == tStar {
		p.advance()
		return &SelectItem{At: t.pos, Star: true}
	}
	if isName(t) && p.peekAt(1).kind == tDot {
		switch {
		case p.peekAt(2).kind == tStar:
			name := &ObjectName{Name: p.ident("a name")}
			p.advance()
			p.advance()
			return &SelectItem{At: t.pos, Star: true, Table: name}
		case isName(p.peekAt(2)) && p.peekAt(3).kind == tDot && p.peekAt(4).kind == tStar:
			name := &ObjectName{Schema: p.ident("a name")}
			p.advance()
			name.Name = p.ident("a name")
			p.advance()
			p.advance()
			return &SelectItem{At: t.pos, Star: true, Table: name}
		}
	}
	item := &SelectItem{At: t.pos, Expr: p.expr()}
	item.Alias = p.alias()
	return item
}

// isName says whether the token t is a name.
func isName(t token) bool { return t.kind == tIdent || t.kind == tQuotedIdent }

// from parses the items of FROM: one item, and after a comma unnest(...) when
// the first item is not unnest(...) AS <alias>(<column>, ...). The argument of
// that second unnest reads the row of the first item, so it has no subquery:
// with one, the item would read any table for each row, as a join does. JOIN
// and a second item of another kind are not in the grammar, so the parse stops
// at them.
func (p *parser) from() *From {
	f := &From{First: p.firstTableRef()}
	if tf, ok := f.First.(*TableFunc); ok && len(tf.Columns) > 0 {
		return f
	}
	t := p.peek()
	if t.kind != tComma {
		return f
	}
	n := p.peekAt(1)
	if n.kind != tIdent || !strings.EqualFold(n.text, "unnest") || p.peekAt(2).kind != tLParen {
		return f
	}
	p.advance()
	queries := p.queries
	f.Unnest = p.tableRef().(*TableFunc)
	if p.queries != queries {
		fail(n.pos, "unnest after a comma in FROM takes no subquery")
	}
	return f
}

// firstTableRef parses the first item of FROM, allowing a column list after
// AS <alias> when the item is unnest(...).
func (p *parser) firstTableRef() TableRef {
	ref := p.tableRef()
	if f, ok := ref.(*TableFunc); ok && f.Alias != nil && strings.EqualFold(f.Name.Name, "unnest") && p.peek().kind == tLParen {
		f.Columns = p.tableFuncColumns()
	}
	return ref
}

// tableFuncColumns parses (<column> [<type>], ...) after AS <alias> of
// standalone unnest in FROM. Either every column names its type, or none
// does.
func (p *parser) tableFuncColumns() []*TableFuncColumn {
	p.expect(tLParen)
	p.enter()
	var cols []*TableFuncColumn
	for {
		col := &TableFuncColumn{Name: p.ident("the name of a column")}
		at := p.peek().pos
		if p.peek().kind != tComma && p.peek().kind != tRParen {
			col.Type = p.typ()
		}
		if len(cols) > 0 && (col.Type == nil) != (cols[0].Type == nil) {
			fail(at, "the columns of unnest have types, all of them or none")
		}
		cols = append(cols, col)
		if p.peek().kind != tComma {
			break
		}
		p.advance()
	}
	p.leave()
	p.expect(tRParen)
	return cols
}

// tableRef parses a table by its name, or a function that returns a table,
// with an optional AS.
func (p *parser) tableRef() TableRef {
	if p.peek().kind == tIdent && p.peekAt(1).kind == tLParen {
		name := p.ident("the name of a function")
		p.markFold(name.At)
		f := &TableFunc{Name: name}
		p.advance()
		p.enter()
		if p.peek().kind != tRParen {
			f.Args = p.exprList()
		}
		p.leave()
		p.expect(tRParen)
		f.Alias = p.alias()
		return f
	}
	t := &TableName{Name: p.objectName("the name of a table")}
	t.Alias = p.alias()
	return t
}
