package sqlmodel

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// Unparse returns the canonical text of the bound statement b as its text
// writes it, with its OPTIONAL parts and ORDER BY SWITCH, for the catalog
// cat of a later state of the same objects: each table, column, link, and
// field of a Struct gets its name in cat, by its ID. So a statement of a
// transaction that ran on a snapshot before RENAME TABLE or RENAME COLUMN
// runs on cat as it ran on its snapshot.
//
// The text keeps the result of the snapshot: each item of a SELECT and of
// RETURNING that is no '*' gets AS with the name of its column of the
// result at the snapshot, and '*' and <name>.* become the columns of the
// snapshot, each with AS; a FROM item whose name changed gets AS with the
// name of the snapshot, so that the references keep their qualifiers, but
// for the namespace public, which a FROM item with AS does not have; GROUP
// BY and HAVING give the expressions of the keys of GROUP BY, and not the
// names of the items of the SELECT; and ORDER BY names a column of the
// result whose name no column before it has, or else gives its expression,
// with the qualifier of each column that it names alone, so that no name of
// the result hides a column of the catalog or another column of the result.
// Unparse prints the tree, so a string literal, a keyword, an alias, or the
// name of a query of WITH that is equal to an old name stays as it is.
//
// Unparse fails with an error that wraps ErrNoTable or ErrNoColumn when cat
// has no object of an ID of the binding: a table, a column, a link, or a
// field of a Struct.
// UnparseRenamed binds s against snap without resolving OPTIONAL parts or
// ORDER BY SWITCH and unparses it using the names in cur. Callers pass
// non-omitted placeholders for unresolved step_params slots.
func UnparseRenamed(snap, cur *Catalog, s syntax.Statement, params []Value) (string, error) {
	tb, err := bind(snap, cloneStatement(s), params)
	if err != nil {
		return "", err
	}
	return Unparse(&Bound{text: tb}, cur)
}

func Unparse(b *Bound, cat *Catalog) (string, error) {
	tb := b.text
	u := &unparser{b: tb, cat: cat}
	switch s := tb.stmt.(type) {
	case *syntax.Query:
		u.query(s, nil)
	case *syntax.Insert:
		u.insert(s)
	case *syntax.Update:
		u.update(s)
	case *syntax.Delete:
		u.delete(s)
	case *syntax.Emit:
		u.emit(s)
	default:
		return "", NotRunForm("Unparse of the statement %T", s)
	}
	if u.err != nil {
		return "", u.err
	}
	return u.out.String(), nil
}

// unparser prints one bound statement.
type unparser struct {
	b   *Bound
	cat *Catalog
	out strings.Builder
	err error
}

// uscope is a level of the statement as the unparser prints it: the FROM
// items of the level, the level around it, and the SELECT part whose keys
// of GROUP BY its expressions read.
type uscope struct {
	items []uitem
	outer *uscope
	sel   *selectBind
}

// uitem is a FROM item: its definition at the binding, and whether it is a
// table of the catalog. qual, when it is not nil, is the qualifier that a
// reference to it prints, for a table whose statement gives it no alias.
// name is the name by which the text names it, and aliased says that the
// text gives it AS.
type uitem struct {
	def     *catalog.Table
	catalog bool
	qual    []string
	name    string
	aliased bool
}

func (u *unparser) w(parts ...string) {
	for _, p := range parts {
		u.out.WriteString(p)
	}
}

// fail keeps the first error.
func (u *unparser) fail(err error) {
	if u.err == nil {
		u.err = err
	}
}

// quoteIdent returns the name in double quotes.
func quoteIdent(name string) string { return `"` + strings.ReplaceAll(name, `"`, `""`) + `"` }

// quoteString returns s as a string literal.
func quoteString(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

// ident returns the text of a name as the statement writes it.
func ident(id *syntax.Ident) string { return quoteIdent(id.Name) }

// table returns the table id of cat and its name.
func (u *unparser) table(id catalog.ObjectID) (*catalog.Table, string) {
	t, name, ok := u.cat.TableByID(id)
	if !ok {
		u.fail(fmt.Errorf("%w: the catalog has no table %d", ErrNoTable, id))
		return nil, ""
	}
	return t, name
}

// columnName returns the name in cat of the column at pos of the definition
// def of the binding.
func (u *unparser) columnName(def *catalog.Table, isTable bool, pos int) string {
	c := def.Columns[pos]
	if !isTable || c.ID == 0 {
		// A system column of the events of a Stream or a Queue has the
		// column ID 0 and keeps its name.
		return c.Name
	}
	t, _ := u.table(def.ID)
	if t == nil {
		return c.Name
	}
	i, ok := t.ColumnIndex(c.ID)
	if !ok {
		u.fail(fmt.Errorf("%w %s: the table %d has no column %d in the catalog", ErrNoColumn, c.Name, def.ID, c.ID))
		return c.Name
	}
	return t.Columns[i].Name
}

// columnType returns the type in cat of the column at pos of the definition
// def of the binding, or its type at the binding when cat has no column of
// its ID, which columnName reports.
func (u *unparser) columnType(def *catalog.Table, isTable bool, pos int) types.Type {
	c := def.Columns[pos]
	if isTable && c.ID != 0 {
		if t, _, ok := u.cat.TableByID(def.ID); ok {
			if i, ok := t.ColumnIndex(c.ID); ok {
				return t.Columns[i].Type.ValueType()
			}
		}
	}
	return c.Type.ValueType()
}

// linkName returns the name in cat of the link lnk of the table def of the
// binding.
func (u *unparser) linkName(def *catalog.Table, lnk catalog.Link) string {
	t, _ := u.table(def.ID)
	if t == nil {
		return lnk.Name
	}
	l, ok := t.LinkByID(lnk.ID)
	if !ok {
		u.fail(fmt.Errorf("%w %s: the table %d has no link %d in the catalog", ErrNoColumn, lnk.Name, def.ID, lnk.ID))
		return lnk.Name
	}
	return l.Name
}

// fieldNames returns the names in cat of the fields ids, whose names at the
// binding are names, of a value of the type t in cat, and the type of the
// last field. A field of the ID 0 is one that no catalog defines, such as a
// field of a projection, and keeps its name. The zero Type is a type that
// the unparser does not know, whose fields it cannot name: it fails for one
// of an ID. It fails with ErrNoColumn for a field that t does not have.
func (u *unparser) fieldNames(t types.Type, ids []types.FieldID, names []string) ([]string, types.Type) {
	out := slices.Clone(names)
	for i, id := range ids {
		if t.Kind() == 0 {
			if id != 0 {
				u.fail(NotRunForm("Unparse of the field %s of a value whose type in the catalog it does not know", names[i]))
			}
			continue
		}
		st := t.ValueType().NonNull()
		k := -1
		if st.Kind() == types.Struct {
			k = slices.IndexFunc(st.Fields(), func(f types.Field) bool { return id != 0 && f.ID == id || id == 0 && f.Name == names[i] })
		}
		if k < 0 {
			u.fail(fmt.Errorf("%w %s: the type %s in the catalog has no field %d", ErrNoColumn, names[i], st, id))
			return out, types.Type{}
		}
		out[i] = st.Fields()[k].Name
		t = st.Fields()[k].Type.ValueType()
	}
	return out, t
}

// elemType returns the type of an element of a value of the type t in cat:
// of an Array, or of a value of a Map. It returns the zero Type for another
// type.
func elemType(t types.Type) types.Type {
	if t.Kind() == 0 {
		return t
	}
	t = t.ValueType().NonNull()
	if t.Kind() == types.Array {
		return t.Elem().ValueType()
	}
	if t.Kind() == types.Map {
		return t.Value().ValueType()
	}
	return types.Type{}
}

// pathNames returns the names of the path p from a row of the definition
// def in cat, and the type in cat of the value before its projection.
func (u *unparser) pathNames(def *catalog.Table, isTable bool, p *path) ([]string, types.Type) {
	var names []string
	var t types.Type
	if p.col >= 0 {
		names = append(names, u.columnName(def, isTable, p.col))
		t = u.columnType(def, isTable, p.col)
	} else {
		from := def
		for _, h := range p.hops {
			names = append(names, u.linkName(from, h.link))
			from = h.target
		}
		if p.last >= 0 {
			names = append(names, u.columnName(from, true, p.last))
			t = u.columnType(from, true, p.last)
		}
	}
	fields, t := u.fieldNames(t, p.fieldIDs, p.fieldNames)
	return append(names, fields...), t
}

// projection prints the projection proj of a value of the type t in cat, or
// of the row of its table, and returns the type in cat of its Struct, or the
// zero Type when it does not know the type of an item.
func (u *unparser) projection(proj *projection, t types.Type) types.Type {
	u.w(".(")
	fields := make([]types.Field, len(proj.items))
	known := true
	for i, it := range proj.items {
		if i > 0 {
			u.w(", ")
		}
		var names []string
		var after types.Type
		var sub *projection
		if proj.table != nil {
			names, after = u.pathNames(proj.table, true, it.path)
			sub = it.path.proj
		} else {
			names, after = u.fieldNames(t, it.fieldIDs, it.fieldNames)
			sub = it.sub
		}
		for k, n := range names {
			if k > 0 {
				u.w(".")
			}
			u.w(quoteIdent(n))
		}
		if sub != nil {
			after = u.projection(sub, after)
		}
		u.w(" AS ", quoteIdent(it.name))
		fields[i] = types.Field{Name: it.name, Type: after}
		known = known && after.Complete()
	}
	u.w(")")
	if !known {
		return types.Type{}
	}
	st, err := types.StructOf(fields)
	if err != nil {
		return types.Type{}
	}
	return st
}

// columnRef prints the column reference e in the level sc, and returns the
// type in cat of its value, or the zero Type when it does not know it.
func (u *unparser) columnRef(e *syntax.ColumnRef, sc *uscope) types.Type {
	ref, ok := u.b.refs[e]
	if !ok {
		u.fail(fmt.Errorf("the column reference %s has no binding", refText(e)))
		return types.Type{}
	}
	l := sc
	for range ref.up {
		l = l.outer
	}
	it := l.items[ref.item]
	var parts []string
	for _, q := range e.Parts[:ref.qual] {
		parts = append(parts, quoteIdent(q.Name))
	}
	if it.qual != nil && ref.qual > 0 {
		parts[len(parts)-1] = quoteIdent(it.qual[0])
	}
	if it.aliased && ref.qual == 2 {
		// A FROM item with AS has no qualifier with the namespace public.
		parts = parts[1:]
	}
	names, t := u.pathNames(it.def, it.catalog, ref.path)
	for _, n := range names {
		parts = append(parts, quoteIdent(n))
	}
	u.w(strings.Join(parts, "."))
	if ref.path.proj != nil {
		t = u.projection(ref.path.proj, t)
	}
	return t
}

// atomic reports whether e prints as one operand without parentheses.
func atomic(e syntax.Expr) bool {
	switch e.(type) {
	case *syntax.Literal, *syntax.TypedLiteral, *syntax.Param, *syntax.ColumnRef, *syntax.Call, *syntax.Cast, *syntax.Case,
		*syntax.ArrayLit, *syntax.ArrayQuery, *syntax.StructLit, *syntax.MapLit, *syntax.Exists, *syntax.Subquery, *syntax.Optional,
		*syntax.Tuple:
		return true
	}
	return false
}

// key returns the key of GROUP BY that the expression e in the level sc
// reads, with the level of the FROM items that the key reads, or e and sc
// when e reads no key.
func (u *unparser) key(e syntax.Expr, sc *uscope) (syntax.Expr, *uscope) {
	if k, ok := u.b.keys[e]; ok && sc != nil && sc.sel != nil {
		return sc.sel.keys[k], &uscope{items: sc.items, outer: sc.outer}
	}
	return e, sc
}

// operand prints e, in parentheses when it, or the key of GROUP BY that it
// reads, is not atomic.
func (u *unparser) operand(e syntax.Expr, sc *uscope) {
	e, sc = u.key(e, sc)
	if atomic(e) {
		u.expr(e, sc)
		return
	}
	u.w("(")
	u.expr(e, sc)
	u.w(")")
}

// binaryOps holds the text of each operator of a Binary and of a Fold.
var binaryOps = map[syntax.BinaryOp]string{
	syntax.OpAdd: "+", syntax.OpSub: "-", syntax.OpMul: "*", syntax.OpDiv: "/", syntax.OpMod: "%",
	syntax.OpEq: "=", syntax.OpNe: "<>", syntax.OpLt: "<", syntax.OpLe: "<=", syntax.OpGt: ">", syntax.OpGe: ">=",
	syntax.OpDistinct: "IS DISTINCT FROM", syntax.OpNotDistinct: "IS NOT DISTINCT FROM",
}

// chainOps holds the text of each operator of a Chain.
var chainOps = map[syntax.ChainOp]string{syntax.OpAnd: " AND ", syntax.OpOr: " OR ", syntax.OpConcat: " || "}

// typedNames holds the name of each type of a typed literal.
var typedNames = map[syntax.TypeKind]string{
	syntax.TypeUUID: "UUID", syntax.TypeTimestamp: "TIMESTAMP", syntax.TypeDate: "DATE", syntax.TypeJSON: "JSON",
}

// expr prints the expression e in the level sc.
func (u *unparser) expr(e syntax.Expr, sc *uscope) {
	e, sc = u.key(e, sc)
	switch e := e.(type) {
	case *syntax.Literal:
		switch e.Kind {
		case syntax.LiteralString:
			u.w(quoteString(e.Text.Raw()))
		case syntax.LiteralBytes:
			u.w("X", quoteString(e.Text.Raw()))
		case syntax.LiteralNull:
			u.w("NULL")
		case syntax.LiteralInt, syntax.LiteralDecimal, syntax.LiteralFloat, syntax.LiteralBool, syntax.LiteralInterval, syntax.LiteralSize:
			u.w(e.Text.Raw())
		}
	case *syntax.TypedLiteral:
		if e.Type == syntax.TypeInterval {
			iv, err := timeval.ParseInterval(e.Text.Raw())
			if err != nil {
				u.err = err
				return
			}
			if iv.Micros() < 0 {
				u.w("(", iv.Format(), ")")
			} else {
				u.w(iv.Format())
			}
			return
		}
		u.w(typedNames[e.Type], " ", quoteString(e.Text.Raw()))
	case *syntax.Param:
		u.w("$", e.Name)
	case *syntax.ColumnRef:
		u.columnRef(e, sc)
	case *syntax.Unary:
		if e.Op == syntax.OpNot {
			u.w("NOT ")
		} else {
			u.w("-")
		}
		u.operand(e.X, sc)
	case *syntax.Binary:
		u.operand(e.L, sc)
		u.w(" ", binaryOps[e.Op], " ")
		u.operand(e.R, sc)
	case *syntax.Chain:
		for i, t := range e.Terms {
			if i > 0 {
				u.w(chainOps[e.Op])
			}
			u.operand(t, sc)
		}
	case *syntax.Fold:
		u.fold(e, sc)
	case *syntax.IsNull:
		u.operand(e.X, sc)
		if e.Not {
			u.w(" IS NOT NULL")
		} else {
			u.w(" IS NULL")
		}
	case *syntax.Between:
		u.operand(e.X, sc)
		u.w(not(e.Not), " BETWEEN ")
		u.operand(e.Low, sc)
		u.w(" AND ")
		u.operand(e.High, sc)
	case *syntax.Tuple:
		u.w("(")
		u.exprs(e.Elems, sc)
		u.w(")")
	case *syntax.In:
		u.operand(e.X, sc)
		u.w(not(e.Not), " IN (")
		if e.Query != nil {
			u.query(e.Query, sc)
		} else {
			u.exprs(e.List, sc)
		}
		u.w(")")
	case *syntax.Like:
		u.operand(e.X, sc)
		u.w(not(e.Not), " LIKE ")
		u.operand(e.Pattern, sc)
		if e.Escape != nil {
			u.w(" ESCAPE ")
			u.operand(e.Escape, sc)
		}
	case *syntax.Case:
		u.w("CASE")
		if e.Operand != nil {
			u.w(" ")
			u.operand(e.Operand, sc)
		}
		for _, wh := range e.Whens {
			u.w(" WHEN ")
			u.expr(wh.Cond, sc)
			u.w(" THEN ")
			u.expr(wh.Then, sc)
		}
		if e.Else != nil {
			u.w(" ELSE ")
			u.expr(e.Else, sc)
		}
		u.w(" END")
	case *syntax.Cast:
		u.w("CAST(")
		u.expr(e.X, sc)
		u.w(" AS ", typeText(e.Type), ")")
	case *syntax.Call:
		u.call(e, sc)
	case *syntax.Optional:
		u.w("OPTIONAL (")
		u.expr(e.Cond, sc)
		u.w(")")
	case *syntax.Exists:
		u.w("EXISTS (")
		u.query(e.Query, sc)
		u.w(")")
	case *syntax.Subquery:
		u.w("(")
		u.query(e.Query, sc)
		u.w(")")
	case *syntax.ArrayQuery:
		u.w("ARRAY(")
		u.query(e.Query, sc)
		u.w(")")
	case *syntax.ArrayLit:
		u.w("ARRAY[")
		u.exprs(e.Elems, sc)
		u.w("]")
	case *syntax.StructLit:
		u.w("STRUCT(")
		for i, f := range e.Fields {
			if i > 0 {
				u.w(", ")
			}
			u.expr(f.X, sc)
			if f.Name != nil {
				u.w(" AS ", ident(f.Name))
			}
		}
		u.w(")")
	case *syntax.MapLit:
		u.w("MAP[")
		for i := range e.Keys {
			if i > 0 {
				u.w(", ")
			}
			u.expr(e.Keys[i], sc)
			u.w(" => ")
			u.expr(e.Values[i], sc)
		}
		u.w("]")
	default:
		u.fail(NotRunForm("Unparse of the expression %T", e))
	}
}

// not returns " NOT" when n is true.
func not(n bool) string {
	if n {
		return " NOT"
	}
	return ""
}

// exprs prints the expressions es, separated by commas.
func (u *unparser) exprs(es []syntax.Expr, sc *uscope) {
	for i, x := range es {
		if i > 0 {
			u.w(", ")
		}
		u.expr(x, sc)
	}
}

// fold prints the Fold e, and returns the type in cat of its value, or the
// zero Type when it does not know it. It follows the type in cat of the
// value so far, so that a step .name or .(...) names the fields of cat.
func (u *unparser) fold(e *syntax.Fold, sc *uscope) types.Type {
	steps := e.Steps
	var cur types.Type
	if ref, ok := e.First.(*syntax.ColumnRef); ok && len(steps) > 0 && steps[0].Op == syntax.OpProject && u.b.steps[&e.Steps[0]] == nil {
		cur = u.columnRef(ref, sc)
		steps = steps[1:]
	} else {
		cur = u.typedOperand(e.First, sc)
	}
	for k, s := range steps {
		at := &e.Steps[len(e.Steps)-len(steps)+k]
		sb := u.b.steps[at]
		if (s.Op == syntax.OpField || s.Op == syntax.OpProject) && sb == nil {
			u.fail(errors.New("a step .name or .(...) of a Fold has no binding"))
			return types.Type{}
		}
		switch s.Op {
		case syntax.OpIndex:
			u.w("[")
			u.expr(s.Y, sc)
			u.w("]")
			cur = elemType(cur)
		case syntax.OpField:
			var names []string
			names, cur = u.fieldNames(cur, []types.FieldID{sb.fieldID}, []string{s.Name.Name})
			u.w(".", quoteIdent(names[0]))
		case syntax.OpProject:
			cur = u.projection(sb.proj, cur)
		case syntax.OpJSON, syntax.OpJSONText:
			if s.Op == syntax.OpJSON {
				u.w("->")
			} else {
				u.w("->>")
			}
			u.expr(s.Y, sc)
			cur = types.Type{}
		case syntax.OpAdd, syntax.OpSub, syntax.OpMul, syntax.OpDiv, syntax.OpMod:
			u.w(" ", binaryOps[s.Op], " ")
			u.operand(s.Y, sc)
			cur = types.Type{}
		case syntax.OpEq, syntax.OpNe, syntax.OpLt, syntax.OpLe, syntax.OpGt, syntax.OpGe,
			syntax.OpDistinct, syntax.OpNotDistinct:
			u.fail(fmt.Errorf("a step of a Fold has the operator %d of a Binary", s.Op))
			return types.Type{}
		}
	}
	return cur
}

// typedOperand prints e as an operand in the level sc, and returns the type
// in cat of a column reference or of a Fold, or of the key of GROUP BY that
// e reads, and the zero Type for another expression.
func (u *unparser) typedOperand(e syntax.Expr, sc *uscope) types.Type {
	e, sc = u.key(e, sc)
	switch e := e.(type) {
	case *syntax.ColumnRef:
		return u.columnRef(e, sc)
	case *syntax.Fold:
		u.w("(")
		t := u.fold(e, sc)
		u.w(")")
		return t
	}
	u.operand(e, sc)
	return types.Type{}
}

// call prints the call e.
func (u *unparser) call(e *syntax.Call, sc *uscope) {
	u.w(e.Name.Name, "(")
	switch {
	case e.Star:
		u.w("*")
	default:
		if e.Distinct {
			u.w("DISTINCT ")
		}
		u.exprs(e.Args, sc)
	}
	u.w(")")
	if e.Filter != nil {
		u.w(" FILTER (WHERE ")
		u.expr(e.Filter, sc)
		u.w(")")
	}
}

// typeText returns the text of the type t of a statement.
func typeText(t *syntax.Type) string {
	if t.Kind == syntax.TypeNullable {
		return "Nullable(" + typeText(t.Elem) + ")"
	}
	if t.Kind == syntax.TypeNamed {
		if t.Name.Schema != nil {
			return ident(t.Name.Schema) + "." + ident(t.Name.Name)
		}
		return ident(t.Name.Name)
	}
	typ, ok := sqlTypeOf(t.Kind)
	if !ok {
		panic(fmt.Sprintf("harness: a type of the kind %d, which the check does not know", t.Kind))
	}
	// The other types have no argument and no part.
	simple := func() string { return typ.Name() }
	return typ.Match(sqltypes.Cases[func() string]{
		Bool:   simple,
		Int64:  simple,
		Uint64: simple,
		Decimal: func() string {
			return fmt.Sprintf("DECIMAL(%d, %d)", t.Precision, t.Scale)
		},
		Float64:   simple,
		String:    simple,
		Bytes:     simple,
		Uuid:      simple,
		Timestamp: simple,
		Date:      simple,
		Interval:  simple,
		Json:      simple,
		Array: func() string {
			return "Array(" + typeText(t.Elem) + ")"
		},
		Struct: func() string {
			fields := make([]string, len(t.Fields))
			for i, f := range t.Fields {
				fields[i] = ident(f.Name) + " " + typeText(f.Type)
			}
			return "Struct(" + strings.Join(fields, ", ") + ")"
		},
		Map: func() string {
			return "Map(" + typeText(t.Key) + ", " + typeText(t.Elem) + ")"
		},
	})()
}

// query prints the query q in the level outer around it.
func (u *unparser) query(q *syntax.Query, outer *uscope) {
	qb := u.b.queries[q]
	if q.CrossTenant {
		u.w("CROSS TENANT ")
		if q.ExcludingFenced {
			u.w("EXCLUDING FENCED ")
		}
	}
	if len(q.With) > 0 {
		u.w("WITH ")
		for i, c := range q.With {
			if i > 0 {
				u.w(", ")
			}
			u.w(ident(c.Name), " AS (")
			u.query(c.Query, outer)
			u.w(")")
		}
		u.w(" ")
	}
	var items *uscope
	for i, s := range q.Selects {
		if i > 0 {
			u.w(" UNION ")
			if q.Unions[i-1].All {
				u.w("ALL ")
			}
		}
		if sc := u.selectPart(s, outer); i == 0 {
			items = sc
		}
	}
	if qb.orderErr != nil && (len(q.OrderBy) > 0 || q.OrderSwitch != nil) {
		u.fail(qb.orderErr)
		return
	}
	if len(q.OrderBy) > 0 {
		u.w(" ORDER BY ")
		u.orderItems(qb.order, qb.cols, items)
	}
	if sw := q.OrderSwitch; sw != nil {
		u.w(" ORDER BY SWITCH $", sw.Param.Name)
		if sw.Default != nil {
			u.w(" DEFAULT ", quoteString(sw.Default.Text.Raw()))
		}
		for i, br := range sw.Branches {
			u.w(" WHEN ", quoteString(br.Label.Text.Raw()), " THEN ")
			u.orderItems(qb.branches[i], qb.cols, items)
		}
		u.w(" END")
	}
	if q.Limit != nil {
		u.w(" LIMIT ")
		u.expr(q.Limit, nil)
	}
}

// orderItems prints the items of ORDER BY with the keys keys of a query
// whose result has the columns cols, and whose first SELECT part has its
// items in the level sc. A key of a column of the result names it when the
// name is of no column before it: the server reads a name alone as the
// first item of the SELECT with that name after AS, and the text gives
// each named item AS. Another key gives its expression.
func (u *unparser) orderItems(keys []sortKey, cols []catalog.Column, sc *uscope) {
	for i, k := range keys {
		if i > 0 {
			u.w(", ")
		}
		if k.pos < len(cols) && slices.IndexFunc(cols, func(c catalog.Column) bool { return c.Name == cols[k.pos].Name }) == k.pos {
			u.w(quoteIdent(cols[k.pos].Name))
		} else {
			u.sortExpr(k.expr, sc)
		}
		if k.desc {
			u.w(" DESC")
		}
		if k.nullsFirst {
			u.w(" NULLS FIRST")
		} else {
			u.w(" NULLS LAST")
		}
	}
}

// sortExpr prints the expression e of ORDER BY in the level sc. A name
// alone gets the qualifier of its FROM item, so that the server does not
// read it as the name of a column of the result. A path of more names keeps
// its text, which the server reads as the key of GROUP BY of the same text.
func (u *unparser) sortExpr(e syntax.Expr, sc *uscope) {
	e, sc = u.key(e, sc)
	ref, ok := e.(*syntax.ColumnRef)
	if !ok {
		u.expr(e, sc)
		return
	}
	if cr := u.b.refs[ref]; cr != nil && cr.qual == 0 && len(ref.Parts) == 1 {
		l := sc
		for range cr.up {
			l = l.outer
		}
		it := l.items[cr.item]
		if it.qual != nil {
			u.w(quoteIdent(it.qual[0]), ".")
		} else {
			u.w(quoteIdent(it.name), ".")
		}
	}
	u.columnRef(ref, sc)
}

// selectPart prints the SELECT part s in the level outer around it, and
// returns the level that its items read.
func (u *unparser) selectPart(s *syntax.Select, outer *uscope) *uscope {
	sb := u.b.selects[s]
	sc := &uscope{outer: outer}
	from := ""
	if sb.from != nil {
		var it uitem
		it, from = u.fromItem(s.From, sb.from)
		sc.items = []uitem{it}
	}
	items := sc
	if sb.grouped {
		items = &uscope{items: sc.items, outer: outer, sel: sb}
	}
	u.w("SELECT ")
	if s.Distinct {
		u.w("DISTINCT ")
	}
	u.items(s.Items, sb, items, firstName(s.From))
	if from != "" {
		u.w(" FROM ", from)
	}
	if s.Where != nil {
		u.w(" WHERE ")
		u.expr(s.Where, sc)
	}
	if len(s.GroupBy) > 0 {
		u.w(" GROUP BY ")
		for i := range s.GroupBy {
			if i > 0 {
				u.w(", ")
			}
			u.expr(sb.keys[i], sc)
		}
	}
	if f := s.Fill; f != nil {
		base := &uscope{outer: outer}
		u.w(" FILL FROM ")
		u.expr(f.From, base)
		u.w(" TO ")
		u.expr(f.To, base)
		u.w(" STEP ")
		u.expr(f.Step, base)
		if f.TimeZone != nil {
			u.w(" TIME ZONE ")
			u.expr(f.TimeZone, base)
		}
	}
	if s.Having != nil {
		u.w(" HAVING ")
		u.expr(s.Having, items)
	}
	return items
}

// firstName returns the name by which the SELECT names its FROM item, or ""
// for none.
func firstName(from *syntax.From) string {
	if from == nil {
		return ""
	}
	switch t := from.First.(type) {
	case *syntax.TableName:
		if t.Alias != nil {
			return t.Alias.Name
		}
		return t.Name.Name.Name
	case *syntax.TableFunc:
		if t.Alias != nil {
			return t.Alias.Name
		}
	}
	return ""
}

// fromItem returns the FROM item fb of from, and its text.
func (u *unparser) fromItem(from *syntax.From, fb *fromBind) (uitem, string) {
	switch {
	case fb.cte != nil:
		t := from.First.(*syntax.TableName)
		text := ident(t.Name.Name)
		it := uitem{def: fb.def, name: t.Name.Name.Name}
		if t.Alias != nil {
			text += " AS " + ident(t.Alias)
			it.name, it.aliased = t.Alias.Name, true
		}
		return it, text
	case fb.unnest != nil:
		tf := fb.unnest
		var b strings.Builder
		sub := &unparser{b: u.b, cat: u.cat}
		sub.expr(tf.Args[0], nil)
		u.fail(sub.err)
		b.WriteString(tf.Name.Name + "(" + sub.out.String() + ") AS " + ident(tf.Alias) + "(")
		for i, c := range tf.Columns {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(ident(c.Name))
			if c.Type != nil {
				b.WriteString(" " + typeText(c.Type))
			}
		}
		b.WriteString(")")
		return uitem{def: fb.def, name: tf.Alias.Name, aliased: true}, b.String()
	case fb.events != nil && fb.events.scheduled != nil:
		tf := fb.events.scheduled
		_, name := u.table(fb.table)
		text := tf.Name.Name + "(" + quoteIdent(name) + ")"
		it := uitem{def: fb.def, catalog: true, name: fb.name}
		if tf.Alias != nil {
			text += " AS " + ident(tf.Alias)
			it.aliased = true
		} else {
			it.qual = []string{name}
		}
		return it, text
	}
	t := from.First.(*syntax.TableName)
	_, name := u.table(fb.table)
	text := quoteIdent(name)
	it := uitem{def: fb.def, catalog: true, name: t.Name.Name.Name, aliased: true}
	switch {
	case t.Alias != nil:
		text += " AS " + ident(t.Alias)
		it.name = t.Alias.Name
	case name != t.Name.Name.Name:
		text += " AS " + ident(t.Name.Name)
	default:
		it.aliased = false
	}
	return it, text
}

// items prints the items of a SELECT or of RETURNING with the binding sb in
// the level sc, whose FROM item the statement names name.
func (u *unparser) items(list []*syntax.SelectItem, sb *selectBind, sc *uscope, name string) {
	col := 0
	for i, it := range list {
		if i > 0 {
			u.w(", ")
		}
		if it.Star {
			def := sb.from.def
			isTable := sb.from.table != 0
			qual := quoteIdent(name)
			if len(sc.items) > 0 && sc.items[0].qual != nil {
				qual = quoteIdent(sc.items[0].qual[0])
			}
			for k := range def.Columns {
				if k > 0 {
					u.w(", ")
				}
				u.w(qual, ".", quoteIdent(u.columnName(def, isTable, k)), " AS ", quoteIdent(sb.cols[col].Name))
				col++
			}
			continue
		}
		u.expr(it.Expr, sc)
		if n := sb.cols[col].Name; n != "" {
			u.w(" AS ", quoteIdent(n))
		}
		col++
	}
}

// target returns the level of the table that a write w changes, which no
// alias names, so that a reference to it prints the name of cat.
func (u *unparser) target(w *writeBind) (*uscope, string) {
	_, name := u.table(w.def.ID)
	return &uscope{items: []uitem{{def: w.def, catalog: true, qual: []string{name}}}}, name
}

// returning prints RETURNING of the write w in the level sc, where name
// qualifies the columns of '*'.
func (u *unparser) returning(w *writeBind, sc *uscope, name string) {
	if w.returning == nil {
		return
	}
	u.w(" RETURNING ")
	u.items(w.returning.Items, u.b.selects[w.returning], sc, name)
}

// assignments prints the items of SET, whose columns are at pos of the
// table of w.
func (u *unparser) assignments(set []*syntax.Assignment, pos []int, w *writeBind, sc *uscope) {
	for i, a := range set {
		if i > 0 {
			u.w(", ")
		}
		if a.Optional {
			u.w("OPTIONAL ")
		}
		u.w(quoteIdent(u.columnName(w.def, true, pos[i])), " = ")
		u.expr(a.Value, sc)
	}
}

// insert prints the INSERT s.
func (u *unparser) insert(s *syntax.Insert) {
	w := u.b.write
	sc, name := u.target(w)
	u.w("INSERT INTO ", quoteIdent(name), " (")
	for i, pos := range w.cols {
		if i > 0 {
			u.w(", ")
		}
		u.w(quoteIdent(u.columnName(w.def, true, pos)))
	}
	u.w(")")
	if s.Query != nil {
		u.w(" ")
		u.query(s.Query, nil)
	} else {
		u.w(" VALUES ")
		for i, tuple := range s.Values {
			if i > 0 {
				u.w(", ")
			}
			u.w("(")
			u.exprs(tuple, nil)
			u.w(")")
		}
	}
	if oc := s.OnConflict; oc != nil {
		u.w(" ON CONFLICT")
		if !w.conflict.any {
			u.w(" (")
			for i, pos := range w.conflict.cols {
				if i > 0 {
					u.w(", ")
				}
				u.w(quoteIdent(u.columnName(w.def, true, pos)))
			}
			u.w(")")
		}
		if oc.DoNothing {
			u.w(" DO NOTHING")
		} else {
			both := &uscope{items: []uitem{sc.items[0], {def: w.def, catalog: true}}}
			u.w(" DO UPDATE SET ")
			u.assignments(oc.Set, w.conflict.set, w, both)
			if oc.Where != nil {
				u.w(" WHERE ")
				u.expr(oc.Where, both)
			}
		}
	}
	if s.OnRowErrorSkip {
		u.w(" ON ROW ERROR SKIP")
	}
	u.returning(w, sc, name)
}

// update prints the UPDATE s.
func (u *unparser) update(s *syntax.Update) {
	w := u.b.write
	sc, name, qual := u.writtenTarget(w, s.Alias)
	u.w("UPDATE ", quoteIdent(name))
	if s.Alias != nil {
		u.w(" AS ", ident(s.Alias))
	}
	u.w(" SET ")
	u.assignments(s.Set, w.set, w, sc)
	if s.Where != nil {
		u.w(" WHERE ")
		u.expr(s.Where, sc)
	}
	u.writtenRows(w, sc)
	u.returning(w, sc, qual)
}

// delete prints the DELETE s.
func (u *unparser) delete(s *syntax.Delete) {
	w := u.b.write
	sc, name, qual := u.writtenTarget(w, s.Alias)
	u.w("DELETE FROM ", quoteIdent(name))
	if s.Alias != nil {
		u.w(" AS ", ident(s.Alias))
	}
	if s.Where != nil {
		u.w(" WHERE ")
		u.expr(s.Where, sc)
	}
	u.writtenRows(w, sc)
	u.returning(w, sc, qual)
}

// writtenTarget returns the level of the row of the UPDATE or the DELETE w,
// whose table has the name alias when it is not nil, the name of its table
// in cat, and the name that qualifies its columns: the alias when there is
// one, since the alias hides the name of the table.
func (u *unparser) writtenTarget(w *writeBind, alias *syntax.Ident) (*uscope, string, string) {
	if alias == nil {
		sc, name := u.target(w)
		return sc, name, name
	}
	_, name := u.table(w.def.ID)
	return &uscope{items: []uitem{{def: w.def, catalog: true, name: alias.Name, aliased: true}}}, name, alias.Name
}

// writtenRows prints ORDER BY and LIMIT of the UPDATE or the DELETE w,
// whose row is the level sc.
func (u *unparser) writtenRows(w *writeBind, sc *uscope) {
	if len(w.order) > 0 {
		u.w(" ORDER BY ")
		u.orderItems(w.order, nil, sc)
	}
	if w.limit != nil {
		u.w(" LIMIT ")
		u.expr(w.limit, nil)
	}
}

// emit prints the EMIT s: its target and its columns by their names in cat,
// and the expressions of its values, of its clauses, and of its FROM in the
// level of the row of its FROM.
func (u *unparser) emit(s *syntax.Emit) {
	w := u.b.write
	_, name := u.table(w.def.ID)
	u.w("EMIT ")
	if s.Async {
		u.w("ASYNC ")
	}
	u.w("INTO ", quoteIdent(name))
	var row *uscope
	var from string
	var q *syntax.Query
	if ins := u.b.emit; ins.Query != nil {
		q = ins.Query
		var it uitem
		it, from = u.fromItem(s.From, u.b.selects[q.Selects[0]].from)
		row = &uscope{items: []uitem{it}}
	}
	if s.Columns != nil {
		u.w(" (")
		for i, pos := range w.cols {
			if i > 0 {
				u.w(", ")
			}
			u.w(quoteIdent(u.columnName(w.def, true, pos)))
		}
		u.w(") VALUES ")
		for i, tuple := range s.Values {
			if i > 0 {
				u.w(", ")
			}
			u.w("(")
			u.exprs(tuple, row)
			u.w(")")
		}
	}
	if s.OrderingKey != nil {
		u.w(" ORDERING KEY ")
		u.expr(s.OrderingKey, row)
	}
	if s.Headers != nil {
		u.w(" HEADERS ")
		u.expr(s.Headers, row)
	}
	if v := s.Visibility; v != nil {
		if v.After {
			u.w(" VISIBLE AFTER ")
		} else {
			u.w(" VISIBLE AT ")
		}
		u.expr(v.Time, row)
		if v.Named != nil {
			u.w(" NAMED ")
			u.expr(v.Named, row)
		}
		switch v.OnConflict {
		case syntax.ConflictIgnore:
			u.w(" ON CONFLICT IGNORE")
		case syntax.ConflictReject:
			u.w(" ON CONFLICT REJECT")
		}
	}
	if q != nil {
		qb := u.b.queries[q]
		u.w(" FROM ", from)
		if s.Where != nil {
			u.w(" WHERE ")
			u.expr(s.Where, row)
		}
		if qb.orderErr != nil && (len(q.OrderBy) > 0 || q.OrderSwitch != nil) {
			u.fail(qb.orderErr)
			return
		}
		if len(q.OrderBy) > 0 {
			u.w(" ORDER BY ")
			u.emitOrder(qb.order, row)
		}
		if sw := q.OrderSwitch; sw != nil {
			u.w(" ORDER BY SWITCH $", sw.Param.Name)
			if sw.Default != nil {
				u.w(" DEFAULT ", quoteString(sw.Default.Text.Raw()))
			}
			for i, br := range sw.Branches {
				u.w(" WHEN ", quoteString(br.Label.Text.Raw()), " THEN ")
				u.emitOrder(qb.branches[i], row)
			}
			u.w(" END")
		}
	}
	if s.OnRowErrorSkip {
		u.w(" ON ROW ERROR SKIP")
	}
	if w.returning != nil {
		sb := u.b.selects[w.returning]
		sc := &uscope{items: []uitem{{def: sb.from.def, catalog: true, qual: []string{name}}}}
		u.returning(w, sc, name)
	}
}

// emitOrder prints the keys of ORDER BY of the FROM of an EMIT, whose row is
// in the level row. An EMIT has no columns of a result that ORDER BY can
// name, so each key gives its expression.
func (u *unparser) emitOrder(keys []sortKey, row *uscope) {
	for i, k := range keys {
		if i > 0 {
			u.w(", ")
		}
		u.sortExpr(k.expr, row)
		if k.desc {
			u.w(" DESC")
		}
		if k.nullsFirst {
			u.w(" NULLS FIRST")
		} else {
			u.w(" NULLS LAST")
		}
	}
}
