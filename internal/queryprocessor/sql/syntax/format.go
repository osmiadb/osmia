package syntax

import (
	"strconv"
	"strings"
)

// FormatIdent returns the text of the name n in a statement: the name in
// double quotes when n is quoted, and the name itself otherwise.
func FormatIdent(n *Ident) string {
	var f formatter
	f.ident(n)
	return f.b.String()
}

// FormatObjectName returns the text of the name of an object in a
// statement.
func FormatObjectName(n *ObjectName) string {
	var f formatter
	f.objectName(n)
	return f.b.String()
}

// FormatExpr returns the text of the expression e in a statement. Parsing
// the text gives back the tree of e, apart from the offsets and the levels
// of nesting. The text has parentheses only where the tree needs them, so it
// is not nested deeper than the text that e was parsed from.
func FormatExpr(e Expr) string {
	var f formatter
	f.expr(e)
	return f.b.String()
}

// precAtom is the level of an operand without operators, tighter than every
// operator.
var precAtom = precPostfix + 1

// formatter writes the text of a tree.
type formatter struct {
	b strings.Builder
}

func (f *formatter) ident(n *Ident) {
	if !n.Quoted {
		f.b.WriteString(n.Name)
		return
	}
	f.quote(n.Name, '"')
}

// quote writes s between the quotes q, with each q in s doubled.
func (f *formatter) quote(s string, q byte) {
	f.b.WriteByte(q)
	for i := range len(s) {
		if s[i] == q {
			f.b.WriteByte(q)
		}
		f.b.WriteByte(s[i])
	}
	f.b.WriteByte(q)
}

func (f *formatter) objectName(n *ObjectName) {
	if n.Schema != nil {
		f.ident(n.Schema)
		f.b.WriteByte('.')
	}
	f.ident(n.Name)
}

// level returns the level of the operator at the top of e, or precAtom for
// an operand without operators.
func level(e Expr) int {
	switch e := e.(type) {
	case *Unary:
		return unaryLevel(e.Op)
	case *Binary:
		_, prec := binaryOp(e.Op)
		return prec
	case *Chain:
		_, prec := chainOp(e.Op)
		return prec
	case *Fold:
		_, prec := stepOp(e.Steps[0].Op)
		return prec
	case *IsNull:
		return precIs
	case *Between, *In, *Like:
		return precRange
	case *Literal, *TypedLiteral, *Param, *ColumnRef, *Tuple, *Case, *Cast, *Call, *Optional, *Exists, *Subquery, *ArrayLit, *ArrayQuery, *StructLit, *MapLit:
		return precAtom
	}
	panic("syntax: an expression of an unknown type") // unreachable: Expr is sealed to the cases above
}

func unaryLevel(op UnaryOp) int {
	switch op {
	case OpNot:
		return precNot
	case OpNeg:
		return precUnary
	}
	panic("syntax: an unknown unary operator") // unreachable: UnaryOp has only OpNot and OpNeg
}

// binaryOp returns the text and the level of the operator of a Binary: a
// comparison, or IS [NOT] DISTINCT FROM.
func binaryOp(op BinaryOp) (string, int) {
	switch op {
	case OpEq:
		return " = ", precCmp
	case OpNe:
		return " <> ", precCmp
	case OpLt:
		return " < ", precCmp
	case OpLe:
		return " <= ", precCmp
	case OpGt:
		return " > ", precCmp
	case OpGe:
		return " >= ", precCmp
	case OpDistinct:
		return " IS DISTINCT FROM ", precIs
	case OpNotDistinct:
		return " IS NOT DISTINCT FROM ", precIs
	case OpAdd, OpSub, OpMul, OpDiv, OpMod, OpJSON, OpJSONText, OpIndex, OpField, OpProject:
	}
	panic("syntax: a Binary holds only a comparison or IS [NOT] DISTINCT FROM") // unreachable: parser puts only comparison/distinct ops in Binary
}

// stepOp returns the text and the level of the operator of a Step of a
// Fold. The text of OpIndex, OpField, and OpProject is the text before the
// operand.
func stepOp(op BinaryOp) (string, int) {
	switch op {
	case OpAdd:
		return " + ", precAdd
	case OpSub:
		return " - ", precAdd
	case OpMul:
		return " * ", precMul
	case OpDiv:
		return " / ", precMul
	case OpMod:
		return " % ", precMul
	case OpJSON:
		return "->", precPostfix
	case OpJSONText:
		return "->>", precPostfix
	case OpIndex:
		return "[", precPostfix
	case OpField:
		return ".", precPostfix
	case OpProject:
		return ".(", precPostfix
	case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe, OpDistinct, OpNotDistinct:
	}
	panic("syntax: a Step holds only an arithmetic or a postfix operator") // unreachable: fold puts only arithmetic/postfix ops in Step
}

func chainOp(op ChainOp) (string, int) {
	switch op {
	case OpOr:
		return " OR ", precOr
	case OpAnd:
		return " AND ", precAnd
	case OpConcat:
		return " || ", precConcat
	}
	panic("syntax: an unknown chain operator") // unreachable: ChainOp has only OpOr, OpAnd, and OpConcat
}

// operand writes e as an operand that must be at the level min or tighter,
// in parentheses when e is looser.
func (f *formatter) operand(e Expr, min int) {
	if level(e) >= min {
		f.expr(e)
		return
	}
	f.b.WriteByte('(')
	f.expr(e)
	f.b.WriteByte(')')
}

// expr writes e.
func (f *formatter) expr(e Expr) {
	switch e := e.(type) {
	case *Literal:
		f.literal(e)
	case *TypedLiteral:
		f.b.WriteString(typeKindName(e.Type))
		f.b.WriteByte(' ')
		f.quote(e.Text.Raw(), '\'')
	case *Param:
		f.b.WriteByte('$')
		f.b.WriteString(e.Name)
	case *ColumnRef:
		f.path(e.Parts)
	case *Unary:
		f.unary(e)
	case *Binary:
		text, prec := binaryOp(e.Op)
		f.operand(e.L, prec+1)
		f.b.WriteString(text)
		f.operand(e.R, prec+1)
	case *Chain:
		text, prec := chainOp(e.Op)
		for i, t := range e.Terms {
			if i > 0 {
				f.b.WriteString(text)
			}
			f.operand(t, prec+1)
		}
	case *Fold:
		f.fold(e)
	case *IsNull:
		f.operand(e.X, precIs+1)
		f.b.WriteString(" IS ")
		f.not(e.Not)
		f.b.WriteString("NULL")
	case *Between:
		f.operand(e.X, precRange+1)
		f.b.WriteByte(' ')
		f.not(e.Not)
		f.b.WriteString("BETWEEN ")
		f.operand(e.Low, precRange+1)
		f.b.WriteString(" AND ")
		f.operand(e.High, precRange+1)
	case *In:
		f.operand(e.X, precRange+1)
		f.b.WriteByte(' ')
		f.not(e.Not)
		f.b.WriteString("IN (")
		if e.Query != nil {
			f.query(e.Query)
		} else {
			f.exprs(e.List)
		}
		f.b.WriteByte(')')
	case *Like:
		f.operand(e.X, precRange+1)
		f.b.WriteByte(' ')
		f.not(e.Not)
		f.b.WriteString("LIKE ")
		f.operand(e.Pattern, precRange+1)
		if e.Escape != nil {
			f.b.WriteString(" ESCAPE ")
			f.operand(e.Escape, precRange+1)
		}
	case *Tuple:
		f.b.WriteByte('(')
		f.exprs(e.Elems)
		f.b.WriteByte(')')
	case *Case:
		f.caseExpr(e)
	case *Cast:
		f.b.WriteString("CAST(")
		f.expr(e.X)
		f.b.WriteString(" AS ")
		f.typ(e.Type)
		f.b.WriteByte(')')
	case *Call:
		f.call(e)
	case *Optional:
		f.b.WriteString("OPTIONAL (")
		f.expr(e.Cond)
		f.b.WriteByte(')')
	case *Exists:
		f.b.WriteString("EXISTS (")
		f.query(e.Query)
		f.b.WriteByte(')')
	case *Subquery:
		f.b.WriteByte('(')
		f.query(e.Query)
		f.b.WriteByte(')')
	case *ArrayLit:
		f.b.WriteString("ARRAY[")
		f.exprs(e.Elems)
		f.b.WriteByte(']')
	case *ArrayQuery:
		f.b.WriteString("ARRAY(")
		f.query(e.Query)
		f.b.WriteByte(')')
	case *StructLit:
		f.b.WriteString("STRUCT(")
		for i, fd := range e.Fields {
			if i > 0 {
				f.b.WriteString(", ")
			}
			f.expr(fd.X)
			f.alias(fd.Name)
		}
		f.b.WriteByte(')')
	case *MapLit:
		f.b.WriteString("MAP[")
		for i, k := range e.Keys {
			if i > 0 {
				f.b.WriteString(", ")
			}
			f.expr(k)
			f.b.WriteString(" => ")
			f.expr(e.Values[i])
		}
		f.b.WriteByte(']')
	default:
		panic("syntax: an expression of an unknown type") // unreachable: Expr is sealed to the cases above
	}
}

func (f *formatter) not(not bool) {
	if not {
		f.b.WriteString("NOT ")
	}
}

func (f *formatter) literal(e *Literal) {
	switch e.Kind {
	case LiteralInt, LiteralDecimal, LiteralFloat, LiteralInterval, LiteralSize, LiteralBool:
		f.b.WriteString(e.Text.Raw())
		return
	case LiteralString:
		f.quote(e.Text.Raw(), '\'')
		return
	case LiteralBytes:
		f.b.WriteByte('X')
		f.quote(e.Text.Raw(), '\'')
		return
	case LiteralNull:
		f.b.WriteString("NULL")
		return
	}
	panic("syntax: a literal of an unknown kind") // unreachable: parser constructs only the LiteralKind constants above
}

// path writes names joined by '.'.
func (f *formatter) path(parts []*Ident) {
	for i, p := range parts {
		if i > 0 {
			f.b.WriteByte('.')
		}
		f.ident(p)
	}
}

func (f *formatter) unary(e *Unary) {
	prec := unaryLevel(e.Op)
	switch e.Op {
	case OpNot:
		f.b.WriteString("NOT ")
		f.operand(e.X, prec)
	case OpNeg:
		// Two '-' in a row begin a comment.
		var inner formatter
		inner.operand(e.X, prec)
		f.b.WriteByte('-')
		if strings.HasPrefix(inner.b.String(), "-") {
			f.b.WriteByte(' ')
		}
		f.b.WriteString(inner.b.String())
	}
}

func (f *formatter) fold(e *Fold) {
	_, prec := stepOp(e.Steps[0].Op)
	first := e.Steps[0].Op
	switch x := e.First.(type) {
	case *ColumnRef:
		// The names of a reference take each .name after them.
		if first == OpField {
			f.b.WriteByte('(')
			f.expr(x)
			f.b.WriteByte(')')
		} else {
			f.operand(x, prec+1)
		}
	case *Literal:
		f.operand(x, prec+1)
		// A number, interval, or size literal rejects '.' right after it.
		if (first == OpField || first == OpProject) && (x.Kind == LiteralInt || x.Kind == LiteralDecimal || x.Kind == LiteralFloat || x.Kind == LiteralInterval || x.Kind == LiteralSize) {
			f.b.WriteByte(' ')
		}
	default:
		f.operand(x, prec+1)
	}
	for _, st := range e.Steps {
		text, _ := stepOp(st.Op)
		f.b.WriteString(text)
		switch st.Op {
		case OpIndex:
			f.expr(st.Y)
			f.b.WriteByte(']')
		case OpField:
			f.ident(st.Name)
		case OpProject:
			f.projectItems(st.Project)
			f.b.WriteByte(')')
		case OpAdd, OpSub, OpMul, OpDiv, OpMod, OpJSON, OpJSONText:
			f.operand(st.Y, prec+1)
		case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe, OpDistinct, OpNotDistinct:
		}
	}
}

func (f *formatter) projectItems(items []*ProjectItem) {
	for i, it := range items {
		if i > 0 {
			f.b.WriteString(", ")
		}
		f.path(it.Parts)
		if it.Items != nil {
			f.b.WriteString(".(")
			f.projectItems(it.Items)
			f.b.WriteByte(')')
		}
		f.alias(it.Alias)
	}
}

// alias writes AS and the name a, or nothing for nil.
func (f *formatter) alias(a *Ident) {
	if a == nil {
		return
	}
	f.b.WriteString(" AS ")
	f.ident(a)
}

func (f *formatter) exprs(list []Expr) {
	for i, x := range list {
		if i > 0 {
			f.b.WriteString(", ")
		}
		f.expr(x)
	}
}

func (f *formatter) caseExpr(e *Case) {
	f.b.WriteString("CASE")
	if e.Operand != nil {
		f.b.WriteByte(' ')
		f.expr(e.Operand)
	}
	for _, w := range e.Whens {
		f.when()
		f.expr(w.Cond)
		f.b.WriteString(" THEN ")
		f.expr(w.Then)
	}
	if e.Else != nil {
		f.b.WriteString(" ELSE ")
		f.expr(e.Else)
	}
	f.b.WriteString(" END")
}

// when writes WHEN after an expression or the items of ORDER BY. The parser
// reads ORDER BY SWITCH when the token after ORDER BY is the word SWITCH and
// the third token is WHEN. So when the text ends with a query in parentheses
// whose ORDER BY is the one unquoted column switch, when writes ASC after
// that column. The tree has no field for ASC, so the tree stays the same,
// and the text has no parenthesis more, so it does not nest deeper.
func (f *formatter) when() {
	const by = " ORDER BY "
	s := f.b.String()
	if n := len(s) - len(by+"switch)"); n >= 0 && s[n:n+len(by)] == by && equalFold(s[n+len(by):len(s)-1], "SWITCH") && s[len(s)-1] == ')' {
		f.b.Reset()
		f.b.WriteString(s[:len(s)-1])
		f.b.WriteString(" ASC)")
	}
	f.b.WriteString(" WHEN ")
}

func (f *formatter) call(e *Call) {
	f.ident(e.Name)
	f.b.WriteByte('(')
	switch {
	case e.Star:
		f.b.WriteByte('*')
	case e.Distinct:
		f.b.WriteString("DISTINCT ")
		f.exprs(e.Args)
	default:
		f.exprs(e.Args)
	}
	f.b.WriteByte(')')
	if e.Filter != nil {
		f.b.WriteString(" FILTER (WHERE ")
		f.expr(e.Filter)
		f.b.WriteByte(')')
	}
}

// typeKindName returns the name of a built-in type.
func typeKindName(k TypeKind) string {
	switch k {
	case TypeBool:
		return "BOOL"
	case TypeInt64:
		return "INT64"
	case TypeUint64:
		return "UINT64"
	case TypeDecimal:
		return "DECIMAL"
	case TypeFloat64:
		return "FLOAT64"
	case TypeString:
		return "STRING"
	case TypeBytes:
		return "BYTES"
	case TypeUUID:
		return "UUID"
	case TypeTimestamp:
		return "TIMESTAMP"
	case TypeDate:
		return "DATE"
	case TypeInterval:
		return "INTERVAL"
	case TypeJSON:
		return "JSON"
	case TypeArray:
		return "ARRAY"
	case TypeNullable:
		return "NULLABLE"
	case TypeStruct:
		return "STRUCT"
	case TypeMap:
		return "MAP"
	case TypeNamed:
	}
	panic("syntax: a named type or a type of an unknown kind has no built-in name") // unreachable: typ handles TypeNamed before calling typeKindName
}

func (f *formatter) typ(t *Type) {
	if t.Kind == TypeNamed {
		f.objectName(t.Name)
		return
	}
	f.b.WriteString(typeKindName(t.Kind))
	switch t.Kind {
	case TypeDecimal:
		f.b.WriteByte('(')
		f.b.WriteString(strconv.Itoa(t.Precision))
		f.b.WriteString(", ")
		f.b.WriteString(strconv.Itoa(t.Scale))
		f.b.WriteByte(')')
	case TypeArray, TypeNullable:
		f.b.WriteByte('(')
		f.typ(t.Elem)
		f.b.WriteByte(')')
	case TypeMap:
		f.b.WriteByte('(')
		f.typ(t.Key)
		f.b.WriteString(", ")
		f.typ(t.Elem)
		f.b.WriteByte(')')
	case TypeStruct:
		f.b.WriteByte('(')
		for i, fd := range t.Fields {
			if i > 0 {
				f.b.WriteString(", ")
			}
			f.ident(fd.Name)
			f.b.WriteByte(' ')
			f.typ(fd.Type)
		}
		f.b.WriteByte(')')
	case TypeBool, TypeInt64, TypeUint64, TypeFloat64, TypeString, TypeBytes, TypeUUID, TypeTimestamp, TypeDate, TypeInterval, TypeJSON, TypeNamed:
	}
}

// query writes a query.
func (f *formatter) query(q *Query) {
	if q.CrossTenant {
		f.b.WriteString("CROSS TENANT ")
		if q.ExcludingFenced {
			f.b.WriteString("EXCLUDING FENCED ")
		}
	}
	for i, c := range q.With {
		if i == 0 {
			f.b.WriteString("WITH ")
		} else {
			f.b.WriteString(", ")
		}
		f.ident(c.Name)
		f.b.WriteString(" AS (")
		f.query(c.Query)
		f.b.WriteByte(')')
	}
	if q.With != nil {
		f.b.WriteByte(' ')
	}
	for i, s := range q.Selects {
		if i > 0 {
			f.b.WriteString(" UNION ")
			if q.Unions[i-1].All {
				f.b.WriteString("ALL ")
			}
		}
		f.selectCore(s)
	}
	if q.OrderSwitch != nil {
		f.b.WriteString(" ORDER BY ")
		f.orderSwitch(q.OrderSwitch)
	} else if q.OrderBy != nil {
		f.b.WriteString(" ORDER BY ")
		f.orderItems(q.OrderBy)
	}
	if q.Limit != nil {
		f.b.WriteString(" LIMIT ")
		f.expr(q.Limit)
	}
}

func (f *formatter) selectCore(s *Select) {
	f.b.WriteString("SELECT ")
	if s.Distinct {
		f.b.WriteString("DISTINCT ")
	}
	f.selectItems(s.Items)
	if s.From != nil {
		f.b.WriteString(" FROM ")
		f.tableRef(s.From.First)
		if s.From.Unnest != nil {
			f.b.WriteString(", ")
			f.tableRef(s.From.Unnest)
		}
	}
	if s.Where != nil {
		f.b.WriteString(" WHERE ")
		f.expr(s.Where)
	}
	if s.GroupBy != nil {
		f.b.WriteString(" GROUP BY ")
		f.exprs(s.GroupBy)
		if s.Fill != nil {
			f.b.WriteString(" FILL FROM ")
			f.expr(s.Fill.From)
			f.b.WriteString(" TO ")
			f.expr(s.Fill.To)
			f.b.WriteString(" STEP ")
			f.expr(s.Fill.Step)
			if s.Fill.TimeZone != nil {
				f.b.WriteString(" TIME ZONE ")
				f.expr(s.Fill.TimeZone)
			}
		}
	}
	if s.Having != nil {
		f.b.WriteString(" HAVING ")
		f.expr(s.Having)
	}
}

func (f *formatter) selectItems(items []*SelectItem) {
	for i, it := range items {
		if i > 0 {
			f.b.WriteString(", ")
		}
		switch {
		case it.Star && it.Table != nil:
			f.objectName(it.Table)
			f.b.WriteString(".*")
		case it.Star:
			f.b.WriteByte('*')
		default:
			f.expr(it.Expr)
			f.alias(it.Alias)
		}
	}
}

func (f *formatter) tableRef(r TableRef) {
	switch r := r.(type) {
	case *TableName:
		f.objectName(r.Name)
		f.alias(r.Alias)
	case *TableFunc:
		f.ident(r.Name)
		f.b.WriteByte('(')
		f.exprs(r.Args)
		f.b.WriteByte(')')
		f.alias(r.Alias)
		if len(r.Columns) > 0 {
			f.b.WriteByte('(')
			for i, c := range r.Columns {
				if i > 0 {
					f.b.WriteString(", ")
				}
				f.ident(c.Name)
				if c.Type != nil {
					f.b.WriteByte(' ')
					f.typ(c.Type)
				}
			}
			f.b.WriteByte(')')
		}
	default:
		panic("syntax: a table of an unknown type") // unreachable: TableRef is sealed to TableName and TableFunc
	}
}

func (f *formatter) orderItems(items []*OrderItem) {
	for i, it := range items {
		if i > 0 {
			f.b.WriteString(", ")
		}
		f.expr(it.Expr)
		if it.Desc {
			f.b.WriteString(" DESC")
		}
		switch it.Nulls {
		case NullsFirst:
			f.b.WriteString(" NULLS FIRST")
		case NullsLast:
			f.b.WriteString(" NULLS LAST")
		}
	}
}

func (f *formatter) orderSwitch(sw *OrderSwitch) {
	f.b.WriteString("SWITCH $")
	f.b.WriteString(sw.Param.Name)
	if sw.Default != nil {
		f.b.WriteString(" DEFAULT ")
		f.literal(sw.Default)
	}
	for _, w := range sw.Branches {
		f.when()
		f.literal(w.Label)
		f.b.WriteString(" THEN ")
		f.orderItems(w.OrderBy)
	}
	f.b.WriteString(" END")
}
