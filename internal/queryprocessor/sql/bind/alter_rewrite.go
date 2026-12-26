package bind

import (
	"fmt"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reservedwords"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// The definition of a table keeps the texts of the expressions of its
// generated columns and of the conditions of its CHECK constraints, and
// each statement that writes the table binds them again by the names in
// them. So a statement that renames a table or a column writes the new
// name into each text that names it, and a statement that drops a column
// finds each text that reads it. The binder resolves each name of such a
// text as it binds it, and passes it to the rule of the expression, so the
// names that a statement changes are the names that the binder resolved,
// and no other text that only looks the same:
//
//   - a column of the table, whose name can follow the name of the table
//     in a CHECK constraint, as in t.a or public.t.a.
//
// The DEFAULT of a column reads no column, so it has no name to change.

// nameUse is what a name of a kept expression names: the table table when
// column is 0, and its column column otherwise.
type nameUse struct {
	table  catalog.ObjectID
	column catalog.ColumnID
}

// columnNames passes the names parts to the names of r: the last one names
// the column of the table of r that x reads, and the one before it, when
// parts has one, names the table.
func (r *exprRule) columnNames(parts []*syntax.Ident, x *Expr) {
	if r == nil || r.names == nil {
		return
	}
	last := len(parts) - 1
	if slot, ok := x.LocalSlot(); ok {
		r.names(parts[last], nameUse{table: r.def.objectID(), column: r.def.columns().Columns[slot].ID})
	}
	if last > 0 {
		r.names(parts[last-1], nameUse{table: r.def.objectID()})
	}
}

// keptText is the sealed set of expressions of a definition that read names:
// the expression of a generated column, the condition of a CHECK constraint,
// the row TTL expression, a column TTL expiration expression, or an expression
// of an ON DELETE EMIT INTO delete hook.
type keptText interface {
	sql(d schemaDef) string
	set(d schemaDef, text string)
}

type keptGenerated struct{ col int }
type keptCheck struct{ check int }
type keptRowTTL struct{}
type keptColumnTTL struct{ col int }
type keptDeleteHookValue struct{ hook, val int }
type keptDeleteHookOrderingKey struct{ hook int }
type keptDeleteHookHeaders struct{ hook int }
type keptDeleteHookWhere struct{ hook int }

func (k keptGenerated) sql(d schemaDef) string {
	return d.columns().Columns[k.col].Generated.SQL
}

// set writes text as the expression text of the generated column. The
// definition shares the expressions with the catalog, so set gives the
// column a new one.
func (k keptGenerated) set(d schemaDef, text string) {
	d.columns().Columns[k.col].Generated = &catalog.Expression{SQL: text}
}

func (k keptCheck) sql(d schemaDef) string {
	return d.columns().Checks[k.check].Condition.SQL
}

func (k keptCheck) set(d schemaDef, text string) {
	d.columns().Checks[k.check].Condition = catalog.Expression{SQL: text}
}

func (keptRowTTL) sql(d schemaDef) string {
	t, _ := d.table()
	spec, _ := t.RowTTL.Get()
	return spec.Expr.SQL
}

func (keptRowTTL) set(d schemaDef, text string) {
	if t, ok := d.table(); ok {
		if spec, has := t.RowTTL.Get(); has {
			spec.Expr = catalog.Expression{SQL: text}
			t.RowTTL = opt.Some(spec)
		}
	}
}

func (k keptColumnTTL) sql(d schemaDef) string {
	spec, _ := d.columns().Columns[k.col].TTL.Get()
	return spec.Expr.SQL
}

func (k keptColumnTTL) set(d schemaDef, text string) {
	def := d.columns()
	if spec, ok := def.Columns[k.col].TTL.Get(); ok {
		spec.Expr = catalog.Expression{SQL: text}
		def.Columns[k.col].TTL = opt.Some(spec)
	}
}

func (k keptDeleteHookValue) sql(d schemaDef) string {
	t, _ := d.table()
	return t.OnDeleteEmits[k.hook].Values[k.val].SQL
}

func (k keptDeleteHookValue) set(d schemaDef, text string) {
	if t, ok := d.table(); ok {
		t.OnDeleteEmits[k.hook].Values[k.val] = catalog.Expression{SQL: text}
	}
}

func (k keptDeleteHookOrderingKey) sql(d schemaDef) string {
	t, _ := d.table()
	x, _ := t.OnDeleteEmits[k.hook].OrderingKey.Get()
	return x.SQL
}

func (k keptDeleteHookOrderingKey) set(d schemaDef, text string) {
	if t, ok := d.table(); ok {
		t.OnDeleteEmits[k.hook].OrderingKey = opt.Some(catalog.Expression{SQL: text})
	}
}

func (k keptDeleteHookHeaders) sql(d schemaDef) string {
	t, _ := d.table()
	x, _ := t.OnDeleteEmits[k.hook].Headers.Get()
	return x.SQL
}

func (k keptDeleteHookHeaders) set(d schemaDef, text string) {
	if t, ok := d.table(); ok {
		t.OnDeleteEmits[k.hook].Headers = opt.Some(catalog.Expression{SQL: text})
	}
}

func (k keptDeleteHookWhere) sql(d schemaDef) string {
	t, _ := d.table()
	x, _ := t.OnDeleteEmits[k.hook].Where.Get()
	return x.SQL
}

func (k keptDeleteHookWhere) set(d schemaDef, text string) {
	if t, ok := d.table(); ok {
		t.OnDeleteEmits[k.hook].Where = opt.Some(catalog.Expression{SQL: text})
	}
}

// namedAt is a name of the text of a kept expression, and what it names.
type namedAt struct {
	n   *syntax.Ident
	use nameUse
}

// keptNames binds each expression of the definition d that reads names,
// and calls f with the expression and the names in its text that name a
// table or a column. full is the name of d with its namespace. b reads the
// targets of the links of d through Uses. The definition keeps the texts,
// so a text that does not parse is a defect, which fails with INTERNAL; a
// text that does not bind fails with the error of the bind.
func (b alterBinder) keptNames(d schemaDef, full string, f func(k keptText, names []namedAt) error) error {
	var names []namedAt
	record := func(n *syntax.Ident, use nameUse) { names = append(names, namedAt{n: n, use: use}) }
	def := d.columns()
	for i, c := range def.Columns {
		if c.Generated == nil {
			continue
		}
		e, err := parseKept(d, c.Generated.SQL)
		if err != nil {
			return err
		}
		rule := generatedRule(d, c)
		rule.names, names = record, nil
		cb := newBinder(bindConfig{catalog: b.s.cfg.catalog, scope: b.s.cfg.scope}, nil, 0)
		if _, err := ddlBinder(cb).kept(rule, full, func(eb exprBinder, sc *scope) (*Expr, error) { return eb.assigned(e, c, sc) }); err != nil {
			return err
		}
		if err := f(keptGenerated{col: i}, names); err != nil {
			return err
		}
	}
	for i, c := range def.Checks {
		e, err := parseKept(d, c.Condition.SQL)
		if err != nil {
			return err
		}
		names = nil
		cb := newBinder(bindConfig{catalog: b.s.cfg.catalog, scope: b.s.cfg.scope}, nil, 0)
		cb.s.ec.rule = &exprRule{what: dberr.Sprintf("the condition of a CHECK constraint"), def: d, deterministic: true, names: record}
		if _, err := exprBinder(cb).condition(e, checkScope(d, full, nil), "CHECK"); err != nil {
			return err
		}
		if err := f(keptCheck{check: i}, names); err != nil {
			return err
		}
	}
	if t, isTable := d.table(); isTable {
		cb := newBinder(bindConfig{catalog: b.s.cfg.catalog, scope: b.s.cfg.scope}, nil, 0)
		if spec, ok := t.RowTTL.Get(); ok {
			e, err := parseKept(d, spec.Expr.SQL)
			if err != nil {
				return err
			}
			names = nil
			if _, _, err := bindTTLExpr(ddlBinder(cb), t, full, e, dberr.Sprintf("the row TTL of the table %s", qualifiedIdent(full)), nil, record); err != nil {
				return err
			}
			if err := f(keptRowTTL{}, names); err != nil {
				return err
			}
		}
		for i, c := range t.Columns {
			spec, ok := c.TTL.Get()
			if !ok {
				continue
			}
			e, err := parseKept(d, spec.Expr.SQL)
			if err != nil {
				return err
			}
			names = nil
			if _, _, err := bindTTLExpr(ddlBinder(cb), t, full, e, dberr.Sprintf("the TTL of the column %s of the table %s", dberr.IdentOf(c), qualifiedIdent(full)), nil, record); err != nil {
				return err
			}
			if err := f(keptColumnTTL{col: i}, names); err != nil {
				return err
			}
		}
		for hi, h := range t.OnDeleteEmits {
			what := dberr.Sprintf("the delete hook %s of the table %s", nameIdent("delete hook", h.Name), qualifiedIdent(full))
			visit := func(k keptText, exprSQL string) error {
				e, err := parseKept(d, exprSQL)
				if err != nil {
					return err
				}
				names = nil
				if err := bindOnDeleteExpr(ddlBinder(cb), t, full, what, nil, record, func(eb stmtBinder, sc *scope) (*Expr, error) {
					return exprBinder(eb).compile(e, sc)
				}); err != nil {
					return err
				}
				return f(k, names)
			}
			for vi, v := range h.Values {
				if err := visit(keptDeleteHookValue{hook: hi, val: vi}, v.SQL); err != nil {
					return err
				}
			}
			if x, ok := h.OrderingKey.Get(); ok {
				if err := visit(keptDeleteHookOrderingKey{hook: hi}, x.SQL); err != nil {
					return err
				}
			}
			if x, ok := h.Headers.Get(); ok {
				if err := visit(keptDeleteHookHeaders{hook: hi}, x.SQL); err != nil {
					return err
				}
			}
			if x, ok := h.Where.Get(); ok {
				if err := visit(keptDeleteHookWhere{hook: hi}, x.SQL); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// parseKept parses sql, the text of an expression that the definition d
// keeps.
func parseKept(d schemaDef, sql string) (syntax.Expr, error) {
	e, perr := syntax.ParseExpression(sql)
	if perr != nil {
		return nil, dberr.Internal(fmt.Errorf("the object %d keeps an expression that does not parse: %w", d.objectID(), perr))
	}
	return e, nil
}

// renameIn writes to in place of each name of names that names use in
// sql, the text of a kept expression, and returns the text. It returns sql
// when no name names use.
func renameIn(sql string, names []namedAt, use nameUse, to string) string {
	var at []*syntax.Ident
	for _, n := range names {
		if n.use == use {
			at = append(at, n.n)
		}
	}
	if len(at) == 0 {
		return sql
	}
	slices.SortFunc(at, func(a, b *syntax.Ident) int { return a.At - b.At })
	at = slices.CompactFunc(at, func(a, b *syntax.Ident) bool { return a.At == b.At })
	var out strings.Builder
	last := 0
	for _, n := range at {
		out.WriteString(sql[last:n.At])
		out.WriteString(quoteName(to))
		last = identEnd(sql, n)
	}
	out.WriteString(sql[last:])
	return out.String()
}

// identEnd returns the offset after the name n in sql: after the closing
// quote of a quoted name, where two quotes stand for one.
func identEnd(sql string, n *syntax.Ident) int {
	if !n.Quoted {
		return n.At + len(n.Name)
	}
	i := n.At + 1
	for {
		j := strings.IndexByte(sql[i:], '"')
		i += j + 1
		if i < len(sql) && sql[i] == '"' {
			i++
			continue
		}
		return i
	}
}

// quoteName returns the name name as an expression writes it: in double
// quotes when it is a reserved word, which is a name only in quotes. A
// name has lowercase letters, digits, and _ alone, so it needs no other
// quotes.
func quoteName(name string) string {
	if len(name) <= reservedwords.MaxLen {
		if _, reserved := reservedwords.Lookup([]byte(strings.ToUpper(name))); reserved {
			return `"` + name + `"`
		}
	}
	return name
}

// changedObjects is a catalog that gives the definitions defs, which a
// statement changes, in place of the ones of base.
type changedObjects struct {
	base catalog.Reader
	defs []catalog.Descriptor
}

func (c changedObjects) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	return c.base.Name(ns, name)
}

func (c changedObjects) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	if i := slices.IndexFunc(c.defs, func(d catalog.Descriptor) bool { return d.Object().ID == id }); i >= 0 {
		return c.defs[i], true, nil
	}
	return c.base.Descriptor(id)
}

// checkKept binds the expressions that read names of the definitions that
// the statement a changes, after the change: the expressions of the object
// of a, whose name with its namespace is full after the change, and of each
// table of a.peers. The paths of the expressions read the definitions
// after the change. An expression that no longer binds fails with the
// error of the bind, such as a name that now names both the table and a
// column.
func (b alterBinder) checkKept(a *alteration, full string) error {
	defs := []catalog.Descriptor{a.object}
	for _, p := range a.peers {
		defs = append(defs, p.Def)
	}
	cb := newBinder(bindConfig{catalog: Catalog{Uses: changedObjects{base: b.s.cfg.catalog.Uses, defs: defs}, Reads: b.s.cfg.catalog.Reads, Snapshot: b.s.cfg.catalog.Snapshot}, scope: b.s.cfg.scope}, nil, 0)
	none := func(keptText, []namedAt) error { return nil }
	if err := alterBinder(cb).keptNames(a.def, full, none); err != nil {
		return err
	}
	for _, p := range a.peers {
		if err := alterBinder(cb).keptNames(tableDef{p.Def}, p.Name, none); err != nil {
			return err
		}
	}
	return nil
}
