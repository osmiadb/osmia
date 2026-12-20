package syntax

import (
	"math"
	"strconv"

	"github.com/osmiadb/osmia/internal/gen/defs/operators"
)

// The levels of the operators: the precedence of each level of the list of
// the operators, from 1 for the loosest. The precedences of two levels next
// to each other differ by 1.
var (
	precOr      = operators.LevelOr.Precedence()
	precAnd     = operators.LevelAnd.Precedence()
	precNot     = operators.LevelNot.Precedence()
	precIs      = operators.LevelTest.Precedence()
	precCmp     = operators.LevelComparison.Precedence()
	precRange   = operators.LevelRange.Precedence()
	precConcat  = operators.LevelConcatenation.Precedence()
	precAdd     = operators.LevelAdditive.Precedence()
	precMul     = operators.LevelMultiplicative.Precedence()
	precUnary   = operators.LevelUnary.Precedence()
	precPostfix = operators.LevelPostfix.Precedence()
)

// expr parses an expression outside a top-level WHERE or HAVING clause.
func (p *parser) expr() Expr {
	saved := p.allowOptional
	p.allowOptional = false
	x := p.exprPrec(precOr)
	p.allowOptional = saved
	return x
}

// topCondition parses the condition of WHERE or HAVING, allowing OPTIONAL
// (<condition>) only as the whole condition or as direct operands of top-level
// AND, and not inside another OPTIONAL item.
func (p *parser) topCondition() Expr {
	saved := p.allowOptional
	p.allowOptional = !p.inOptional
	x := p.exprPrec(precOr)
	p.allowOptional = saved
	checkTopOptional(x)
	return x
}

// checkTopOptional checks that OPTIONAL appears only as x itself or as direct
// terms of a top-level AND chain.
func checkTopOptional(x Expr) {
	if _, ok := x.(*Optional); ok {
		return
	}
	if ch, ok := x.(*Chain); ok && ch.Op == OpAnd {
		for _, term := range ch.Terms {
			if _, ok := term.(*Optional); ok {
				continue
			}
			checkNoOptional(term)
		}
		return
	}
	checkNoOptional(x)
}

func checkNoOptional(x Expr) {
	if x == nil {
		return
	}
	switch e := x.(type) {
	case *Optional:
		fail(e.At, "OPTIONAL is allowed only as a top-level term of WHERE or HAVING")
	case *Unary:
		checkNoOptional(e.X)
	case *Binary:
		checkNoOptional(e.L)
		checkNoOptional(e.R)
	case *Chain:
		for _, t := range e.Terms {
			checkNoOptional(t)
		}
	case *Fold:
		checkNoOptional(e.First)
		for _, st := range e.Steps {
			checkNoOptional(st.Y)
		}
	case *IsNull:
		checkNoOptional(e.X)
	case *Between:
		checkNoOptional(e.X)
		checkNoOptional(e.Low)
		checkNoOptional(e.High)
	case *In:
		checkNoOptional(e.X)
		for _, it := range e.List {
			checkNoOptional(it)
		}
	case *Like:
		checkNoOptional(e.X)
		checkNoOptional(e.Pattern)
		checkNoOptional(e.Escape)
	}
}

// exprPrec parses an expression whose operators are at the level min or
// tighter.
//
// After an operator at a level, an operator at a tighter level cannot
// follow: in "a IS NULL = b", the '=' would have to bind tighter than IS, so
// the expression is an error. An operator that does not associate cannot
// follow an operator at its own level either: "a < b < c" is an error.
// ceil is the tightest level that can follow.
func (p *parser) exprPrec(min int) Expr {
	x, ceil := p.prefix(min)
	for {
		t := p.peek()
		prec := p.infixPrec()
		if prec == 0 || prec < min {
			return x
		}
		if prec > ceil {
			fail(t.pos, "an operator at this place needs parentheses around the expression before it")
		}
		switch prec {
		case precOr, precAnd, precConcat:
			x = p.chain(x, prec)
			ceil = prec
		case precAdd, precMul, precPostfix:
			x = p.fold(x, prec)
			ceil = prec
		case precCmp:
			op := p.advance()
			x = &Binary{At: op.pos, Op: cmpOps[op.kind], L: x, R: p.exprPrec(precCmp + 1)}
			ceil = prec - 1
		case precIs:
			x = p.is(x)
			ceil = prec - 1
		case precRange:
			x = p.rangeOp(x)
			ceil = prec - 1
		}
	}
}

var cmpOps = map[tokenKind]BinaryOp{
	tEq: OpEq,
	tNe: OpNe,
	tLt: OpLt,
	tLe: OpLe,
	tGt: OpGt,
	tGe: OpGe,
}

// infixPrec returns the level of the operator that the next token begins,
// or 0 when the next token begins no operator after an operand.
func (p *parser) infixPrec() int {
	t := p.peek()
	switch t.kind {
	case tKeyword:
		switch t.text {
		case "OR":
			return precOr
		case "AND":
			return precAnd
		case "IS":
			return precIs
		case "LIKE":
			return precRange
		case "IN":
			// IN is an operator only before '(', which begins its list.
			if p.peekAt(1).kind == tLParen {
				return precRange
			}
		case "NOT":
			n := p.peekAt(1)
			if isKeyword(n, "IN") && p.peekAt(2).kind == tLParen || isKeyword(n, "LIKE") || isWord(n, "BETWEEN") {
				return precRange
			}
		}
	case tIdent:
		if isWord(t, "BETWEEN") {
			return precRange
		}
	case tEq, tNe, tLt, tLe, tGt, tGe:
		return precCmp
	case tConcat:
		return precConcat
	case tPlus, tMinus:
		return precAdd
	case tStar, tSlash, tPercent:
		return precMul
	case tLBracket, tDot, tArrow, tArrowText:
		return precPostfix
	case tEOF, tQuotedIdent, tInt, tDecimal, tFloat, tString, tBytes, tParam,
		tComma, tSemicolon, tLParen, tRParen, tRBracket, tFatArrow:
	}
	return 0
}

// prefix parses an operand with its prefix operators. It returns the
// tightest level that can follow it.
func (p *parser) prefix(min int) (Expr, int) {
	t := p.peek()
	switch {
	case isKeyword(t, "NOT"):
		if min > precNot {
			fail(t.pos, "NOT at this place needs parentheses around it")
		}
		p.advance()
		p.enter()
		saved := p.allowOptional
		p.allowOptional = false
		x := p.exprPrec(precNot)
		p.allowOptional = saved
		p.leave()
		return &Unary{At: t.pos, Op: OpNot, X: x}, precNot
	case t.kind == tMinus:
		p.advance()
		p.enter()
		saved := p.allowOptional
		p.allowOptional = false
		x := p.exprPrec(precUnary)
		p.allowOptional = saved
		p.leave()
		return &Unary{At: t.pos, Op: OpNeg, X: x}, precUnary
	}
	return p.primary(), precPostfix
}

// chain parses a chain of the operator at the level prec after its first
// operand x.
func (p *parser) chain(x Expr, prec int) Expr {
	var op ChainOp
	switch prec {
	case precOr:
		op = OpOr
	case precAnd:
		op = OpAnd
	default:
		op = OpConcat
	}
	terms := []Expr{x}
	for p.infixPrec() == prec {
		p.advance()
		terms = append(terms, p.exprPrec(prec+1))
	}
	return &Chain{Op: op, Terms: terms}
}

var arithOps = map[tokenKind]BinaryOp{
	tPlus:    OpAdd,
	tMinus:   OpSub,
	tStar:    OpMul,
	tSlash:   OpDiv,
	tPercent: OpMod,
}

// fold parses a chain of the operators at the level prec after its first
// operand x, with a loop.
func (p *parser) fold(x Expr, prec int) Expr {
	f := &Fold{First: x, Depth: p.depth}
	for p.infixPrec() == prec {
		if prec == precPostfix {
			f.Steps = append(f.Steps, p.postfix())
			continue
		}
		op := p.advance()
		f.Steps = append(f.Steps, Step{At: op.pos, Op: arithOps[op.kind], Y: p.exprPrec(prec + 1)})
	}
	return f
}

// is parses IS [NOT] NULL and IS [NOT] DISTINCT FROM after the operand x.
func (p *parser) is(x Expr) Expr {
	at := p.advance().pos
	not := p.acceptKeyword("NOT")
	switch {
	case p.acceptKeyword("NULL"):
		return &IsNull{At: at, X: x, Not: not}
	case p.acceptKeyword("DISTINCT"):
		p.expectKeyword("FROM")
		op := OpDistinct
		if not {
			op = OpNotDistinct
		}
		return &Binary{At: at, Op: op, L: x, R: p.exprPrec(precIs + 1)}
	}
	p.unexpected("NULL or DISTINCT FROM")
	return nil
}

// rangeOp parses [NOT] BETWEEN, [NOT] IN, and [NOT] LIKE after the operand
// x.
func (p *parser) rangeOp(x Expr) Expr {
	at := p.peek().pos
	not := p.acceptKeyword("NOT")
	switch {
	case p.acceptKeyword("BETWEEN"):
		low := p.exprPrec(precRange + 1)
		p.expectKeyword("AND")
		high := p.exprPrec(precRange + 1)
		return &Between{At: at, X: x, Not: not, Low: low, High: high}
	case p.acceptKeyword("LIKE"):
		like := &Like{At: at, X: x, Not: not, Pattern: p.exprPrec(precRange + 1)}
		if p.acceptKeyword("ESCAPE") {
			like.Escape = p.exprPrec(precRange + 1)
		}
		return like
	}
	p.expectKeyword("IN")
	in := &In{At: at, X: x, Not: not}
	p.expect(tLParen)
	p.enter()
	if p.startsQuery(0) {
		in.Query = p.query()
	} else {
		in.List = p.exprList()
	}
	p.leave()
	p.expect(tRParen)
	return in
}

// postfix parses [i], .name, .(...), ->'k', or ->>'k' after an operand.
func (p *parser) postfix() Step {
	t := p.advance()
	switch t.kind {
	case tLBracket:
		p.enter()
		i := p.expr()
		p.leave()
		p.expect(tRBracket)
		return Step{At: t.pos, Op: OpIndex, Y: i}
	case tDot:
		if p.peek().kind == tLParen {
			return Step{At: t.pos, Op: OpProject, Project: p.projectItems()}
		}
		return Step{At: t.pos, Op: OpField, Name: p.ident("the name of a field")}
	case tArrow, tArrowText:
		k := p.expect(tString)
		op := OpJSON
		if t.kind == tArrowText {
			op = OpJSONText
		}
		return Step{At: t.pos, Op: op, Y: &Literal{At: k.pos, Kind: LiteralString, Text: NewLiteralText(k.text)}}
	case tEOF, tIdent, tQuotedIdent, tKeyword, tInt, tDecimal, tFloat, tString, tBytes, tParam,
		tComma, tSemicolon, tLParen, tRParen, tRBracket, tPlus, tMinus, tStar, tSlash, tPercent,
		tEq, tNe, tLt, tLe, tGt, tGe, tConcat, tFatArrow:
	}
	panic("postfix: not a postfix operator") // unreachable: fold calls postfix only when infixPrec == precPostfix
}

// projectItems parses (<item>, ...) after '.', where each item is a relative
// path of names with an optional nested .(...) and an optional AS.
func (p *parser) projectItems() []*ProjectItem {
	p.expect(tLParen)
	p.enter()
	if p.peek().kind == tRParen {
		fail(p.peek().pos, "a projection .(...) has at least one item")
	}
	var items []*ProjectItem
	for {
		it := &ProjectItem{Parts: []*Ident{p.ident("the name of a field")}}
		for p.peek().kind == tDot {
			if p.peekAt(1).kind == tLParen {
				p.advance()
				it.Items = p.projectItems()
				break
			}
			p.advance()
			it.Parts = append(it.Parts, p.ident("the name of a field"))
		}
		it.Alias = p.alias()
		items = append(items, it)
		if p.peek().kind != tComma {
			break
		}
		p.advance()
	}
	p.leave()
	p.expect(tRParen)
	return items
}

// exprList parses <expression>, ... with at least one expression.
func (p *parser) exprList() []Expr {
	list := []Expr{p.expr()}
	for p.peek().kind == tComma {
		p.advance()
		list = append(list, p.expr())
	}
	return list
}

// startsQuery says whether the token i places after the next token begins a
// query.
func (p *parser) startsQuery(i int) bool {
	t := p.peekAt(i)
	return isKeyword(t, "SELECT") || isKeyword(t, "WITH")
}

// typedLiterals are the types whose name can come before a string literal.
var typedLiterals = map[string]TypeKind{
	"UUID":      TypeUUID,
	"TIMESTAMP": TypeTimestamp,
	"DATE":      TypeDate,
	"INTERVAL":  TypeInterval,
	"JSON":      TypeJSON,
}

var literalKinds = map[tokenKind]LiteralKind{
	tInt:     LiteralInt,
	tDecimal: LiteralDecimal,
	tFloat:   LiteralFloat,
	tString:  LiteralString,
	tBytes:   LiteralBytes,
}

// primary parses an operand without operators.
func (p *parser) primary() Expr {
	t := p.peek()
	switch t.kind {
	case tInt, tDecimal, tFloat, tString, tBytes:
		p.advance()
		return &Literal{At: t.pos, Kind: literalKinds[t.kind], Text: NewLiteralText(t.text)}
	case tParam:
		p.advance()
		return p.param(t)
	case tLParen:
		p.advance()
		p.enter()
		defer p.leave()
		if p.startsQuery(0) {
			saved := p.allowOptional
			p.allowOptional = false
			q := p.query()
			p.allowOptional = saved
			p.expect(tRParen)
			return &Subquery{At: t.pos, Query: q}
		}
		x := p.expr()
		if p.peek().kind == tComma {
			p.advance()
			tuple := &Tuple{At: t.pos, Elems: append([]Expr{x}, p.exprList()...)}
			p.expect(tRParen)
			return tuple
		}
		p.expect(tRParen)
		return x
	case tKeyword:
		switch t.text {
		case "TRUE", "FALSE":
			p.advance()
			return &Literal{At: t.pos, Kind: LiteralBool, Text: NewLiteralText(t.text)}
		case "NULL":
			p.advance()
			return &Literal{At: t.pos, Kind: LiteralNull}
		case "CASE":
			return p.caseExpr()
		case "CAST":
			return p.cast()
		case "ARRAY":
			return p.arrayLit()
		case "MAP":
			return p.mapLit()
		}
	case tIdent:
		next := p.peekAt(1)
		if isWord(t, "STRUCT") && next.kind == tLParen {
			return p.structLit()
		}
		if k, ok := typedLiterals[upperASCII(t.text)]; ok && next.kind == tString {
			p.markFold(t.pos)
			p.advance()
			p.advance()
			return &TypedLiteral{At: t.pos, Type: k, Text: NewLiteralText(next.text)}
		}
		if next.kind == tLParen {
			if isWord(t, "OPTIONAL") {
				return p.optional()
			}
			if isWord(t, "EXISTS") && p.startsQuery(2) {
				return p.exists()
			}
			return p.call()
		}
		return p.columnRef()
	case tQuotedIdent:
		return p.columnRef()
	case tEOF, tComma, tSemicolon, tDot, tRParen, tLBracket, tRBracket,
		tPlus, tMinus, tStar, tSlash, tPercent, tEq, tNe, tLt, tLe, tGt, tGe,
		tConcat, tArrow, tArrowText, tFatArrow:
	}
	p.unexpected("an expression")
	return nil
}

// columnRef parses a reference to a column, or to a field of a column: names
// joined by '.'.
func (p *parser) columnRef() Expr {
	ref := &ColumnRef{Parts: []*Ident{p.ident("a name")}, Depth: p.depth}
	for p.peek().kind == tDot && p.peekAt(1).kind != tLParen {
		p.advance()
		ref.Parts = append(ref.Parts, p.ident("a name"))
	}
	return ref
}

// call parses a call of a function, with an optional FILTER (WHERE ...).
func (p *parser) call() Expr {
	name := p.ident("the name of a function")
	if !name.Quoted {
		p.markFold(name.At)
	}
	c := &Call{Name: name}
	p.expect(tLParen)
	p.enter()
	switch {
	case p.peek().kind == tRParen:
	case p.peek().kind == tStar:
		p.advance()
		c.Star = true
	default:
		c.Distinct = p.acceptKeyword("DISTINCT")
		c.Args = p.exprList()
	}
	p.leave()
	p.expect(tRParen)
	if isWord(p.peek(), "FILTER") && p.peekAt(1).kind == tLParen {
		p.acceptKeyword("FILTER")
		p.expect(tLParen)
		p.enter()
		p.expectKeyword("WHERE")
		c.Filter = p.expr()
		p.leave()
		p.expect(tRParen)
	}
	return c
}

// optional parses OPTIONAL (<condition>).
func (p *parser) optional() Expr {
	if !p.allowOptional {
		fail(p.peek().pos, "OPTIONAL is allowed only as a top-level term of WHERE or HAVING")
	}
	at := p.advance().pos
	p.markFold(at)
	p.expect(tLParen)
	p.enter()
	cond := p.optionalPart(p.expr)
	p.leave()
	p.expect(tRParen)
	return &Optional{At: at, Cond: cond}
}

// optionalPart parses the inside of an OPTIONAL item with parse.
func (p *parser) optionalPart(parse func() Expr) Expr {
	saved := p.inOptional
	p.inOptional = true
	defer func() { p.inOptional = saved }()
	return parse()
}

// exists parses EXISTS (subquery).
func (p *parser) exists() Expr {
	at := p.advance().pos
	p.markFold(at)
	p.expect(tLParen)
	p.enter()
	q := p.query()
	p.leave()
	p.expect(tRParen)
	return &Exists{At: at, Query: q}
}

// caseExpr parses CASE ... END.
func (p *parser) caseExpr() Expr {
	c := &Case{At: p.advance().pos}
	p.enter()
	defer p.leave()
	if !p.isKeyword("WHEN") {
		c.Operand = p.expr()
	}
	if !p.isKeyword("WHEN") {
		p.unexpected("WHEN")
	}
	for p.acceptKeyword("WHEN") {
		cond := p.expr()
		p.expectKeyword("THEN")
		c.Whens = append(c.Whens, &When{Cond: cond, Then: p.expr()})
	}
	if p.acceptKeyword("ELSE") {
		c.Else = p.expr()
	}
	p.expectKeyword("END")
	return c
}

// cast parses CAST(<expression> AS <type>).
func (p *parser) cast() Expr {
	at := p.advance().pos
	p.expect(tLParen)
	p.enter()
	x := p.expr()
	p.expectKeyword("AS")
	typ := p.typ()
	p.leave()
	p.expect(tRParen)
	return &Cast{At: at, X: x, Type: typ}
}

// arrayLit parses ARRAY[<expression>, ...], which can be empty, and
// ARRAY(<query>).
func (p *parser) arrayLit() Expr {
	a := &ArrayLit{At: p.advance().pos}
	if p.peek().kind == tLParen {
		p.advance()
		p.enter()
		if !p.startsQuery(0) {
			p.unexpected("a query")
		}
		q := p.query()
		p.leave()
		p.expect(tRParen)
		return &ArrayQuery{At: a.At, Query: q}
	}
	p.expect(tLBracket)
	p.enter()
	if p.peek().kind != tRBracket {
		a.Elems = p.exprList()
	}
	p.leave()
	p.expect(tRBracket)
	return a
}

// structLit parses STRUCT(<expression> [AS <name>], ...). The fields have
// names with AS, all of them or none.
func (p *parser) structLit() Expr {
	at := p.advance().pos
	p.markFold(at)
	s := &StructLit{At: at}
	p.expect(tLParen)
	p.enter()
	if p.peek().kind == tRParen {
		fail(p.peek().pos, "a STRUCT(...) has at least one field")
	}
	for {
		f := &StructField{X: p.expr()}
		at := p.peek().pos
		if p.acceptKeyword("AS") {
			f.Name = p.ident("the name of a field")
		}
		if len(s.Fields) > 0 && (f.Name == nil) != (s.Fields[0].Name == nil) {
			fail(at, "the fields of a STRUCT(...) have names with AS, all of them or none")
		}
		s.Fields = append(s.Fields, f)
		if p.peek().kind != tComma {
			break
		}
		p.advance()
	}
	p.leave()
	p.expect(tRParen)
	return s
}

// mapLit parses MAP[<key> => <value>, ...], which can be empty.
func (p *parser) mapLit() Expr {
	m := &MapLit{At: p.advance().pos}
	p.expect(tLBracket)
	p.enter()
	for p.peek().kind != tRBracket {
		if len(m.Keys) > 0 {
			p.expect(tComma)
		}
		m.Keys = append(m.Keys, p.expr())
		p.expect(tFatArrow)
		m.Values = append(m.Values, p.expr())
	}
	p.leave()
	p.expect(tRBracket)
	return m
}

// typ parses a type.
func (p *parser) typ() *Type {
	t := p.peek()
	if !isName(t) && !isKeyword(t, "ARRAY") && !isKeyword(t, "MAP") {
		p.unexpected("a type")
	}
	var kind TypeKind
	var ok bool
	if t.kind != tQuotedIdent && p.peekAt(1).kind != tDot {
		kind, ok = typeNames[upperASCII(t.text)]
	}
	if !ok {
		name := p.objectName("the name of a type")
		if p.peek().kind == tLParen {
			fail(t.pos, "expected a type, found a name that is not a type")
		}
		return &Type{At: t.pos, Kind: TypeNamed, Name: name}
	}
	if t.kind == tIdent {
		p.markFold(t.pos)
	}
	p.advance()
	typ := &Type{At: t.pos, Kind: kind}
	switch kind {
	case TypeDecimal:
		p.expect(tLParen)
		p.enter()
		typ.Precision = p.intArg()
		p.expect(tComma)
		typ.Scale = p.intArg()
		p.leave()
		p.expect(tRParen)
	case TypeArray, TypeNullable:
		p.expect(tLParen)
		p.enter()
		typ.Elem = p.typ()
		p.leave()
		p.expect(tRParen)
	case TypeMap:
		p.expect(tLParen)
		p.enter()
		typ.Key = p.typ()
		p.expect(tComma)
		typ.Elem = p.typ()
		p.leave()
		p.expect(tRParen)
	case TypeStruct:
		p.expect(tLParen)
		p.enter()
		for {
			name := p.ident("the name of a field")
			typ.Fields = append(typ.Fields, &TypeField{Name: name, Type: p.typ()})
			if p.peek().kind != tComma {
				break
			}
			p.advance()
		}
		p.leave()
		p.expect(tRParen)
	case TypeBool, TypeInt64, TypeUint64, TypeFloat64, TypeString, TypeBytes,
		TypeUUID, TypeTimestamp, TypeDate, TypeInterval, TypeJSON, TypeNamed:
	}
	return typ
}

// intArg parses a non-negative integer argument of a type such as
// DECIMAL(p, s). A value that overflows int saturates to math.MaxInt.
func (p *parser) intArg() int {
	t := p.expect(tInt)
	n, err := strconv.Atoi(t.text)
	if err != nil {
		return math.MaxInt
	}
	return n
}
