package bind

import (
	"fmt"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reservedwords"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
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
//     in a CHECK constraint, as in t.a or public.t.a;
//   - the column of the primary key of the target of a link, after the
//     name of the link, as in r.id: the value of the link gives it, and the
//     expression reads no other row.
//
// The DEFAULT of a column reads no column, so it has no name to change.

// nameUse is what a name of a kept expression names: the table table when
// column is 0, and its column column otherwise.
type nameUse struct {
	table  catalog.ObjectID
	column catalog.ColumnID
}

// named passes the name n, which names use, to the names of r.
func (r *exprRule) named(n *syntax.Ident, use nameUse) {
	if r != nil && r.names != nil {
		r.names(n, use)
	}
}

// columnNames passes the names parts to the names of r: the last one names
// the column of the table of r that x reads, and the one before it, when
// parts has one, names the table.
func (r *exprRule) columnNames(parts []*syntax.Ident, x *Expr) {
	if r == nil || r.names == nil {
		return
	}
	last := len(parts) - 1
	r.names(parts[last], nameUse{table: r.table.ID, column: r.table.Columns[x.Slot].ID})
	if last > 0 {
		r.names(parts[last-1], nameUse{table: r.table.ID})
	}
}

// keptText is an expression of the definition of a table that reads names:
// the expression of the generated column at the position col, or else the
// condition of the CHECK constraint at the position check.
type keptText struct {
	col, check int
}

// sql returns the text of k in the definition def.
func (k keptText) sql(def *catalog.Table) string {
	if k.check >= 0 {
		return def.Checks[k.check].Condition.SQL
	}
	return def.Columns[k.col].Generated.SQL
}

// set writes text as the text of k in the definition def. The definition
// shares the expressions with the catalog, so set gives the column a new
// one.
func (k keptText) set(def *catalog.Table, text string) {
	if k.check >= 0 {
		def.Checks[k.check].Condition = catalog.Expression{SQL: text}
		return
	}
	def.Columns[k.col].Generated = &catalog.Expression{SQL: text}
}

// namedAt is a name of the text of a kept expression, and what it names.
type namedAt struct {
	n   *syntax.Ident
	use nameUse
}

// keptNames binds each expression of the definition def that reads names,
// and calls f with the expression and the names in its text that name a
// table or a column. full is the name of def with its namespace. b reads
// the targets of the links of def through Uses. The table keeps the texts,
// so a text that does not parse is a defect, which fails with INTERNAL; a
// text that does not bind fails with the error of the bind.
func (b *binder) keptNames(def *catalog.Table, full string, f func(k keptText, names []namedAt) error) error {
	short := full[strings.LastIndexByte(full, '.')+1:]
	var names []namedAt
	record := func(n *syntax.Ident, use nameUse) { names = append(names, namedAt{n: n, use: use}) }
	for i, c := range def.Columns {
		if c.Generated == nil {
			continue
		}
		e, err := parseKept(def, c.Generated.SQL)
		if err != nil {
			return err
		}
		rule := generatedRule(def, c)
		rule.names, names = record, nil
		cb := &binder{catalog: b.catalog, tenant: b.tenant}
		if _, err := cb.kept(rule, short, func(sc *scope) (*Expr, error) { return cb.assigned(e, c, sc) }); err != nil {
			return err
		}
		if err := f(keptText{col: i, check: -1}, names); err != nil {
			return err
		}
	}
	t := Table{Table: access.Table{Def: def, Name: full}, Schema: strings.TrimSuffix(full, "."+short), Object: short, As: short}
	for i, c := range def.Checks {
		e, err := parseKept(def, c.Condition.SQL)
		if err != nil {
			return err
		}
		names = nil
		cb := &binder{catalog: b.catalog, tenant: b.tenant, rule: &exprRule{what: "the condition of a CHECK constraint", table: def, deterministic: true, names: record}}
		if _, err := cb.condition(e, tableScope(t, nil), "CHECK"); err != nil {
			return err
		}
		if err := f(keptText{col: -1, check: i}, names); err != nil {
			return err
		}
	}
	return nil
}

// parseKept parses sql, the text of an expression that the definition def
// keeps.
func parseKept(def *catalog.Table, sql string) (syntax.Expr, error) {
	e, perr := syntax.ParseExpression(sql)
	if perr != nil {
		return nil, dberr.Internal(fmt.Errorf("the table %d keeps an expression that does not parse: %w", def.ID, perr))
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

// changedTables is a catalog that gives the definitions defs, which a
// statement changes, in place of the ones of base.
type changedTables struct {
	base catalog.Reader
	defs []*catalog.Table
}

func (c changedTables) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	return c.base.Name(ns, name)
}

func (c changedTables) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	if i := slices.IndexFunc(c.defs, func(d *catalog.Table) bool { return d.ID == id }); i >= 0 {
		return c.defs[i], true, nil
	}
	return c.base.Descriptor(id)
}

// checkKept binds the expressions that read names of the definitions that
// the statement a changes, after the change: the expressions of the table,
// whose name with its namespace is full after the change, and of each
// table of a.Peers. The paths of the expressions read the definitions
// after the change. An expression that no longer binds fails with the
// error of the bind, such as a name that now names both the table and a
// column.
func (b *binder) checkKept(a *AlterTable, full string) error {
	defs := []*catalog.Table{a.Def}
	for _, p := range a.Peers {
		defs = append(defs, p.Def)
	}
	cb := &binder{catalog: Catalog{Uses: changedTables{base: b.catalog.Uses, defs: defs}, Reads: b.catalog.Reads, Snapshot: b.catalog.Snapshot}, tenant: b.tenant}
	none := func(keptText, []namedAt) error { return nil }
	if err := cb.keptNames(a.Def, full, none); err != nil {
		return err
	}
	for _, p := range a.Peers {
		if err := cb.keptNames(p.Def, p.Name, none); err != nil {
			return err
		}
	}
	return nil
}
