package sqlmodel

import (
	"fmt"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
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
// name of the snapshot, so that the references keep their qualifiers; and
// ORDER BY names the columns of the result. Unparse prints the tree, so a
// string literal, a keyword, an alias, or the name of a query of WITH that
// is equal to an old name stays as it is.
//
// Unparse fails with an error that wraps errNoTable or errNoColumn when cat
// has no object of an ID of the binding.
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
	default:
		return "", notRunForm("Unparse of the statement %T", s)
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
type uitem struct {
	def     *catalog.Table
	catalog bool
	qual    []string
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
		u.fail(fmt.Errorf("%w: the catalog has no table %d", errNoTable, id))
		return nil, ""
	}
	return t, name
}

// columnName returns the name in cat of the column at pos of the definition
// def of the binding.
func (u *unparser) columnName(def *catalog.Table, isTable bool, pos int) string {
	c := def.Columns[pos]
	if !isTable {
		return c.Name
	}
	t, _ := u.table(def.ID)
	if t == nil {
		return c.Name
	}
	i, ok := t.ColumnIndex(c.ID)
	if !ok {
		u.fail(fmt.Errorf("%w %s: the table %d has no column %d in the catalog", errNoColumn, c.Name, def.ID, c.ID))
		return c.Name
	}
	return t.Columns[i].Name
}

// fieldNames returns the names in the type t of cat of the fields ids, or
// names, their names at the binding, where t has no field of an ID.
func fieldNames(t types.Type, ids []types.FieldID, names []string) []string {
	out := slices.Clone(names)
	for i, id := range ids {
		if t.Kind() != types.Struct {
			break
		}
		k := slices.IndexFunc(t.Fields(), func(f types.Field) bool { return f.ID == id && id != 0 })
		if k < 0 {
			break
		}
		out[i] = t.Fields()[k].Name
		t = t.Fields()[k].Type.ValueType()
	}
	return out
}

// pathNames returns the names of the path p from a row of the definition
// def in cat, and the type in cat of the value before its fields.
func (u *unparser) pathNames(def *catalog.Table, isTable bool, p *path) ([]string, types.Type) {
	var names []string
	var t types.Type
	if p.col >= 0 {
		names = append(names, u.columnName(def, isTable, p.col))
		t = def.Columns[p.col].Type.ValueType()
		if isTable {
			if ct, _ := u.table(def.ID); ct != nil {
				if i, ok := ct.ColumnIndex(def.Columns[p.col].ID); ok {
					t = ct.Columns[i].Type.ValueType()
				}
			}
		}
	} else {
		from := def
		for _, h := range p.hops {
			name := h.link.Name
			if ct, _ := u.table(from.ID); ct != nil {
				if l, ok := ct.LinkByID(h.link.ID); ok {
					name = l.Name
				}
			}
			names = append(names, name)
			from = h.target
		}
		if p.last >= 0 {
			names = append(names, u.columnName(from, true, p.last))
			t = from.Columns[p.last].Type.ValueType()
			if ct, _ := u.table(from.ID); ct != nil {
				if i, ok := ct.ColumnIndex(from.Columns[p.last].ID); ok {
					t = ct.Columns[i].Type.ValueType()
				}
			}
		}
	}
	names = append(names, fieldNames(t, p.fieldIDs, p.fieldNames)...)
	if p.col >= 0 || p.last >= 0 {
		for _, id := range p.fieldIDs {
			if t.Kind() != types.Struct {
				break
			}
			k := slices.IndexFunc(t.Fields(), func(f types.Field) bool { return f.ID == id })
			if k < 0 {
				break
			}
			t = t.Fields()[k].Type.ValueType()
		}
	}
	return names, t
}

// projection prints the projection proj of a value of the type t in cat, or
// of the row of its table.
func (u *unparser) projection(proj *projection, t types.Type) {
	u.w(".(")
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
			names = fieldNames(t.NonNull(), it.fieldIDs, it.fieldNames)
			after = t.NonNull()
			for _, id := range it.fieldIDs {
				if after.Kind() != types.Struct {
					break
				}
				k := slices.IndexFunc(after.Fields(), func(f types.Field) bool { return f.ID == id })
				if k < 0 {
					break
				}
				after = after.Fields()[k].Type.ValueType()
			}
			sub = it.sub
		}
		for k, n := range names {
			if k > 0 {
				u.w(".")
			}
			u.w(quoteIdent(n))
		}
		if sub != nil {
			u.projection(sub, after)
		}
		u.w(" AS ", quoteIdent(it.name))
	}
	u.w(")")
}

// columnRef prints the column reference e in the level sc.
func (u *unparser) columnRef(e *syntax.ColumnRef, sc *uscope) {
	ref, ok := u.b.refs[e]
	if !ok {
		u.fail(fmt.Errorf("the column reference %s has no binding", refText(e)))
		return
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
	names, t := u.pathNames(it.def, it.catalog, ref.path)
	for _, n := range names {
		parts = append(parts, quoteIdent(n))
	}
	u.w(strings.Join(parts, "."))
	if ref.path.proj != nil {
		u.projection(ref.path.proj, t)
	}
}

// atomic reports whether e prints as one operand without parentheses.
func atomic(e syntax.Expr) bool {
	switch e.(type) {
	case *syntax.Literal, *syntax.TypedLiteral, *syntax.Param, *syntax.ColumnRef, *syntax.Call, *syntax.Cast, *syntax.Case,
		*syntax.ArrayLit, *syntax.ArrayQuery, *syntax.StructLit, *syntax.MapLit, *syntax.Exists, *syntax.Subquery, *syntax.Optional:
		return true
	}
	return false
}

// operand prints e, in parentheses when it is not atomic.
func (u *unparser) operand(e syntax.Expr, sc *uscope) {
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
	syntax.TypeUUID: "UUID", syntax.TypeTimestamp: "TIMESTAMP", syntax.TypeDate: "DATE", syntax.TypeInterval: "INTERVAL", syntax.TypeJSON: "JSON",
}

// expr prints the expression e in the level sc.
func (u *unparser) expr(e syntax.Expr, sc *uscope) {
	if k, ok := u.b.keys[e]; ok && sc != nil && sc.sel != nil {
		if ref, isRef := e.(*syntax.ColumnRef); isRef && len(ref.Parts) == 1 && sc.sel.aliases[k] == ref.Parts[0].Name {
			u.w(ident(ref.Parts[0]))
			return
		}
		u.expr(sc.sel.keys[k], &uscope{items: sc.items, outer: sc.outer})
		return
	}
	switch e := e.(type) {
	case *syntax.Literal:
		switch e.Kind {
		case syntax.LiteralString:
			u.w(quoteString(e.Text))
		case syntax.LiteralBytes:
			u.w("X", quoteString(e.Text))
		case syntax.LiteralNull:
			u.w("NULL")
		case syntax.LiteralInt, syntax.LiteralDecimal, syntax.LiteralFloat, syntax.LiteralBool:
			u.w(e.Text)
		}
	case *syntax.TypedLiteral:
		u.w(typedNames[e.Type], " ", quoteString(e.Text))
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
		u.fail(notRunForm("Unparse of the expression %T", e))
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

// fold prints the Fold e.
func (u *unparser) fold(e *syntax.Fold, sc *uscope) {
	steps := e.Steps
	if ref, ok := e.First.(*syntax.ColumnRef); ok && len(steps) > 0 && steps[0].Op == syntax.OpProject && u.b.steps[&e.Steps[0]] == nil {
		u.columnRef(ref, sc)
		steps = steps[1:]
	} else {
		u.operand(e.First, sc)
	}
	for k, s := range steps {
		at := &e.Steps[len(e.Steps)-len(steps)+k]
		// The operators of arithmetic take the default.
		//exhaustive:ignore
		switch s.Op {
		case syntax.OpIndex:
			u.w("[")
			u.expr(s.Y, sc)
			u.w("]")
		case syntax.OpField:
			u.w(".", ident(s.Name))
		case syntax.OpProject:
			if sb := u.b.steps[at]; sb != nil {
				u.projection(sb.proj, types.Type{})
			}
		case syntax.OpJSON, syntax.OpJSONText:
			if s.Op == syntax.OpJSON {
				u.w("->")
			} else {
				u.w("->>")
			}
			u.expr(s.Y, sc)
		default:
			u.w(" ", binaryOps[s.Op], " ")
			u.operand(s.Y, sc)
		}
	}
}

// call prints the call e.
func (u *unparser) call(e *syntax.Call, sc *uscope) {
	if ref, ok := u.b.inserted[e]; ok {
		_, name := u.table(ref.table.ID)
		u.w(e.Name.Name, "(", quoteIdent(name), ".", quoteIdent(u.columnName(ref.table, true, ref.pos)), ")")
		return
	}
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
	//exhaustive:ignore
	switch t.Kind {
	case syntax.TypeDecimal:
		return "DECIMAL(" + t.Precision.Text + ", " + t.Scale.Text + ")"
	case syntax.TypeArray:
		return "Array(" + typeText(t.Elem) + ")"
	case syntax.TypeNullable:
		return "Nullable(" + typeText(t.Elem) + ")"
	case syntax.TypeMap:
		return "Map(" + typeText(t.Key) + ", " + typeText(t.Elem) + ")"
	case syntax.TypeStruct:
		fields := make([]string, len(t.Fields))
		for i, f := range t.Fields {
			fields[i] = ident(f.Name) + " " + typeText(f.Type)
		}
		return "Struct(" + strings.Join(fields, ", ") + ")"
	case syntax.TypeNamed:
		if t.Name.Schema != nil {
			return ident(t.Name.Schema) + "." + ident(t.Name.Name)
		}
		return ident(t.Name.Name)
	}
	return simpleTypeNames[t.Kind]
}

// simpleTypeNames holds the name of each type of a statement that has no
// argument and no part.
var simpleTypeNames = map[syntax.TypeKind]string{
	syntax.TypeBool: "BOOL", syntax.TypeInt64: "INT64", syntax.TypeUint64: "UINT64", syntax.TypeFloat64: "FLOAT64",
	syntax.TypeString: "STRING", syntax.TypeBytes: "BYTES", syntax.TypeUUID: "UUID", syntax.TypeTimestamp: "TIMESTAMP",
	syntax.TypeDate: "DATE", syntax.TypeInterval: "INTERVAL", syntax.TypeJSON: "JSON",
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
	for i, s := range q.Selects {
		if i > 0 {
			u.w(" UNION ")
			if q.Unions[i-1].All {
				u.w("ALL ")
			}
		}
		u.selectPart(s, outer)
	}
	if len(q.OrderBy) > 0 {
		u.w(" ORDER BY ")
		u.orderItems(q.OrderBy, qb.cols)
	}
	if sw := q.OrderSwitch; sw != nil {
		u.w(" ORDER BY SWITCH $", sw.Param.Name)
		if sw.Default != nil {
			u.w(" DEFAULT ", quoteString(sw.Default.Text))
		}
		for _, br := range sw.Branches {
			u.w(" WHEN ", quoteString(br.Label.Text), " THEN ")
			u.orderItems(br.OrderBy, qb.cols)
		}
		u.w(" END")
	}
	if q.Limit != nil {
		u.w(" LIMIT ")
		u.expr(q.Limit, nil)
	}
}

// orderItems prints the items of ORDER BY, which name the columns cols of
// the result.
func (u *unparser) orderItems(items []*syntax.OrderItem, cols []catalog.Column) {
	for i, o := range items {
		if i > 0 {
			u.w(", ")
		}
		k, err := sortKeyOf(o, cols)
		if err != nil {
			u.fail(err)
			return
		}
		u.w(quoteIdent(cols[k.pos].Name))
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

// selectPart prints the SELECT part s in the level outer around it.
func (u *unparser) selectPart(s *syntax.Select, outer *uscope) {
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
		for i, e := range s.GroupBy {
			if i > 0 {
				u.w(", ")
			}
			if sb.aliases[i] != "" {
				u.w(quoteIdent(sb.aliases[i]))
				continue
			}
			u.expr(e, sc)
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
		if t.Alias != nil {
			text += " AS " + ident(t.Alias)
		}
		return uitem{def: fb.def}, text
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
		return uitem{def: fb.def}, b.String()
	}
	t := from.First.(*syntax.TableName)
	_, name := u.table(fb.table)
	text := quoteIdent(name)
	switch {
	case t.Alias != nil:
		text += " AS " + ident(t.Alias)
	case name != t.Name.Name.Name:
		text += " AS " + ident(t.Name.Name)
	}
	return uitem{def: fb.def, catalog: true}, text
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

// returning prints RETURNING of the write w in the level sc.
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
	sc, name := u.target(w)
	u.w("UPDATE ", quoteIdent(name), " SET ")
	u.assignments(s.Set, w.set, w, sc)
	if s.Where != nil {
		u.w(" WHERE ")
		u.expr(s.Where, sc)
	}
	u.returning(w, sc, name)
}

// delete prints the DELETE s.
func (u *unparser) delete(s *syntax.Delete) {
	w := u.b.write
	sc, name := u.target(w)
	u.w("DELETE FROM ", quoteIdent(name))
	if s.Where != nil {
		u.w(" WHERE ")
		u.expr(s.Where, sc)
	}
	u.returning(w, sc, name)
}
