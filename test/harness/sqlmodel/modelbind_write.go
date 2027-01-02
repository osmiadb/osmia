package sqlmodel

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// writeBind is the binding of an INSERT, an UPDATE, or a DELETE of a table:
// the definition of the table, the name by which the statement names it,
// its rules, and the positions of the columns that the statement names.
type writeBind struct {
	def   *catalog.Table
	name  string
	rules *tableRules
	// cols are the positions of the columns of an INSERT, or nil when it
	// names none, and fill the position of the tenant column that it leaves
	// out, which a batch of a tenant fills, or -1.
	cols []int
	fill int
	// anyTenant says that the rows can have another tenant than the
	// transaction, as those of EMIT ASYNC INTO.
	anyTenant bool
	// set are the positions of the columns of SET of an UPDATE.
	set []int
	// order holds the keys of ORDER BY of an UPDATE or a DELETE, which read
	// the row of the table, and limit is its LIMIT, or nil.
	order []sortKey
	limit syntax.Expr
	// conflict is ON CONFLICT of an INSERT, or nil.
	conflict *conflictBind
	// returning is RETURNING as a SELECT of the row of the table, or nil.
	// deferred marks the RETURNING items whose values are populated at commit
	// time rather than during statement execution.
	returning *syntax.Select
	deferred  []bool
}

// conflictBind is the binding of ON CONFLICT: the key that its columns
// name, the primary key or the unique constraint unique of the rules, or
// every key in their order when the statement names no column; and the
// positions of the columns of DO UPDATE SET.
type conflictBind struct {
	any    bool
	pk     bool
	unique int
	set    []int
	// cols are the positions of the columns of ON CONFLICT.
	cols []int
}

// bindWrite binds the INSERT, UPDATE, or DELETE s of a table. A write of a
// generated column, and DO UPDATE SET of a column of the primary key, of the
// tenant column, or of a generated column, are forms that the model does not
// run.
//
// An UPDATE and a DELETE can give the table another name with AS, which the
// row takes in place of the name of the table, and have ORDER BY, whose
// items read the row, and LIMIT. ORDER BY SWITCH there is refused with
// INVALID_REQUEST.
func (bd *binder) bindWrite(s syntax.Statement) error {
	var (
		name      *syntax.ObjectName
		alias     *syntax.Ident
		where     syntax.Expr
		order     []*syntax.OrderItem
		limit     syntax.Expr
		returning []*syntax.SelectItem
	)
	switch s := s.(type) {
	case *syntax.Insert:
		name, returning = s.Table, s.Returning
	case *syntax.Update:
		if s.OrderSwitch != nil {
			return refused(reasons.InvalidRequest, "ORDER BY SWITCH is only allowed in the top-level query of a SELECT, and not in an UPDATE")
		}
		name, alias, where, order, limit, returning = s.Table, s.Alias, s.Where, s.OrderBy, s.Limit, s.Returning
	case *syntax.Delete:
		if s.OrderSwitch != nil {
			return refused(reasons.InvalidRequest, "ORDER BY SWITCH is only allowed in the top-level query of a SELECT, and not in a DELETE")
		}
		name, alias, where, order, limit, returning = s.Table, s.Alias, s.Where, s.OrderBy, s.Limit, s.Returning
	}
	if name == nil {
		return NotRunForm("a write of dead_letters(), which Bind does not bind")
	}
	def, ok := bd.cat.Table(name.Name.Name)
	if !ok {
		return fmt.Errorf("%w %s", ErrNoTable, name.Name.Name)
	}
	bd.read(def.ID)
	rules, err := bd.rulesOf(def)
	if err != nil {
		return err
	}
	w := &writeBind{def: def, name: name.Name.Name, rules: rules, fill: -1, limit: limit}
	item := scopeItem{name: w.name, def: def, public: true}
	if alias != nil {
		item = scopeItem{name: alias.Name, def: def}
	}
	row := &scope{items: []scopeItem{item}}
	switch s := s.(type) {
	case *syntax.Insert:
		if err := bd.bindInsert(w, s); err != nil {
			return err
		}
	case *syntax.Update:
		for _, a := range s.Set {
			pos, err := bd.column(w, a.Column)
			if err != nil {
				return err
			}
			if _, generated := rules.generated[pos]; generated {
				return NotRunForm("an UPDATE of the generated column %s", a.Column.Name)
			}
			w.set = append(w.set, pos)
			if err := bd.bindExpr(a.Value, row); err != nil {
				return err
			}
		}
	}
	if err := bd.bindExpr(where, row); err != nil {
		return err
	}
	for _, o := range order {
		if err := bd.bindExpr(o.Expr, row); err != nil {
			return err
		}
		w.order = append(w.order, sortKey{desc: o.Desc, nullsFirst: nullsFirst(o), expr: o.Expr})
	}
	if err := bd.bindExpr(limit, nil); err != nil {
		return err
	}
	if returning != nil {
		w.returning = &syntax.Select{Items: returning}
		sb := &selectBind{from: &fromBind{def: def, table: def.ID}, stars: map[int]bool{}}
		for _, it := range returning {
			if !it.Star {
				if err := bd.bindExpr(it.Expr, row); err != nil {
					return err
				}
			}
		}
		if sb.cols, err = bd.selectColumns(w.returning, sb, row); err != nil {
			return err
		}
		bd.b.selects[w.returning] = sb
		bd.b.columns = sb.cols
	}
	bd.b.write = w
	return nil
}

// column returns the position of the column c of the table of w. It fails
// with ErrNoColumn when the table has no such column.
func (bd *binder) column(w *writeBind, c *syntax.Ident) (int, error) {
	pos, ok := w.def.ColumnIndexByName(c.Name)
	if !ok {
		return 0, fmt.Errorf("%w %s: the table %s has no column of the name", ErrNoColumn, c.Name, w.name)
	}
	bd.name(w.def, int(pos))
	return int(pos), nil
}

// bindInsert binds the columns, the input rows, and ON CONFLICT of the
// INSERT s.
func (bd *binder) bindInsert(w *writeBind, s *syntax.Insert) error {
	def := w.def
	var colTypes []types.Type
	if s.Columns != nil {
		for _, c := range s.Columns {
			pos, err := bd.column(w, c)
			if err != nil {
				return err
			}
			if _, generated := w.rules.generated[pos]; generated {
				return NotRunForm("an INSERT of the generated column %s", c.Name)
			}
			w.cols = append(w.cols, pos)
			colTypes = append(colTypes, def.Columns[pos].Type)
		}
		if pos, ok := def.ColumnIndex(def.TenantColumn); ok && def.HasTenant() && !slices.Contains(w.cols, int(pos)) {
			w.fill = int(pos)
		}
	} else {
		for _, c := range def.Columns {
			colTypes = append(colTypes, c.Type)
		}
	}
	if s.Query != nil {
		bd.unnestTypes = colTypes
		_, err := bd.bindQuery(s.Query, nil, nil)
		bd.unnestTypes = nil
		if err != nil {
			return err
		}
	}
	for _, tuple := range s.Values {
		for _, e := range tuple {
			if err := bd.bindExpr(e, nil); err != nil {
				return err
			}
		}
	}
	oc := s.OnConflict
	if oc == nil {
		return nil
	}
	cb := &conflictBind{unique: -1}
	if oc.Columns == nil {
		cb.any = true
	} else {
		var at []int
		for _, c := range oc.Columns {
			pos, err := bd.column(w, c)
			if err != nil {
				return err
			}
			at = append(at, pos)
		}
		same := func(pos []int) bool {
			return slices.Equal(slices.Sorted(slices.Values(at)), slices.Sorted(slices.Values(pos)))
		}
		pk, err := positions(def, def.PrimaryKey.Columns, "the primary key")
		if err != nil {
			return err
		}
		cb.pk, cb.cols = same(pk), at
		if !cb.pk {
			cb.unique = slices.IndexFunc(w.rules.uniques, same)
			if cb.unique < 0 {
				return NotRunForm("ON CONFLICT on columns that are no key of the table")
			}
		}
	}
	both := &scope{items: []scopeItem{{name: w.name, def: def, public: true}, {name: "excluded", def: def}}}
	for _, a := range oc.Set {
		pos, err := bd.column(w, a.Column)
		if err != nil {
			return err
		}
		if _, generated := w.rules.generated[pos]; generated || (def.HasTenant() && def.Columns[pos].ID == def.TenantColumn) || slices.Contains(def.PrimaryKey.Columns, def.Columns[pos].ID) {
			return NotRunForm("DO UPDATE SET of the column %s", a.Column.Name)
		}
		cb.set = append(cb.set, pos)
		if err := bd.bindExpr(a.Value, both); err != nil {
			return err
		}
	}
	if err := bd.bindExpr(oc.Where, both); err != nil {
		return err
	}
	w.conflict = cb
	return nil
}

// bindEmit binds the EMIT s as the INSERT into the table of the name of its
// target that gives the rows of its events (emitInsert). A column of the
// tenant that the EMIT leaves out takes the tenant ID of the transaction.
// EMIT ASYNC INTO names its receiver in the column of TENANT KEY alone: a
// column that it leaves out takes no tenant, and its rows can have any
// tenant. ORDERING KEY, HEADERS, and the clauses of VISIBLE read the row of
// FROM, as the values do, and RETURNING reads the event with its system
// columns.
func (bd *binder) bindEmit(s *syntax.Emit) error {
	ins, err := emitInsert(s)
	if err != nil {
		return err
	}
	if err := bd.bindWrite(ins); err != nil {
		return err
	}
	w := bd.b.write
	if s.Async {
		w.fill, w.anyTenant = -1, true
	} else if pos, ok := w.def.ColumnIndex(w.def.TenantColumn); ok && w.def.HasTenant() && !slices.Contains(w.cols, int(pos)) {
		w.fill = int(pos)
	}
	var row *scope
	if ins.Query != nil {
		sel := ins.Query.Selects[0]
		row = &scope{items: []scopeItem{fromItemScope(sel.From, bd.b.selects[sel].from)}}
	}
	clauses := []syntax.Expr{s.OrderingKey, s.Headers}
	if v := s.Visibility; v != nil {
		clauses = append(clauses, v.Time, v.Named)
	}
	for _, e := range clauses {
		if err := bd.bindExpr(e, row); err != nil {
			return err
		}
	}
	if s.Returning != nil {
		def := eventsRead(w.def, catalog.ScheduledSystemColumns())
		event := &scope{items: []scopeItem{{name: w.name, def: def, public: true}}}
		w.returning = &syntax.Select{Items: s.Returning}
		sb := &selectBind{from: &fromBind{def: def, table: def.ID, events: &eventsBind{}, name: w.name}, stars: map[int]bool{}}
		for _, it := range s.Returning {
			if !it.Star {
				if err := bd.bindExpr(it.Expr, event); err != nil {
					return err
				}
			}
		}
		if sb.cols, err = bd.selectColumns(w.returning, sb, event); err != nil {
			return err
		}
		w.deferred = EmitDeferredFlags(s, sb.cols)
		bd.b.selects[w.returning] = sb
		bd.b.columns = sb.cols
	}
	bd.b.emit = ins
	return nil
}

// emitDeferredNames holds the system column names of an EMIT whose values are
// populated at commit time rather than during statement execution.
var emitDeferredNames = map[string]bool{
	"_seq":        true,
	"_emitted_at": true,
	"_visible_at": true,
	"_caused_by":  true,
}

// EmitDeferredFlags reports, for each column of cols produced by s.Returning,
// whether the column depends on a commit-time deferred event column.
func EmitDeferredFlags(s *syntax.Emit, cols []catalog.Column) []bool {
	if s == nil || len(s.Returning) == 0 || len(cols) == 0 {
		return nil
	}
	hasStar := slices.ContainsFunc(s.Returning, func(it *syntax.SelectItem) bool { return it.Star })
	out := make([]bool, len(cols))
	if hasStar || len(s.Returning) != len(cols) {
		for i, col := range cols {
			out[i] = emitDeferredNames[col.Name]
		}
		return out
	}
	for i, it := range s.Returning {
		deferred := false
		_ = WalkExpr(it.Expr, func(x syntax.Expr) error {
			if ref, ok := x.(*syntax.ColumnRef); ok && len(ref.Parts) > 0 && emitDeferredNames[ref.Parts[len(ref.Parts)-1].Name] {
				deferred = true
			}
			return nil
		})
		out[i] = deferred
	}
	return out
}

// emitInsert returns the INSERT that gives the rows of the EMIT s: of each
// row of its VALUES, of its Query, of each row of its FROM, or one row for an
// EMIT without columns, which takes the DEFAULT of each column.
func emitInsert(s *syntax.Emit) (*syntax.Insert, error) {
	ins := &syntax.Insert{Table: s.Stream, Columns: s.Columns}
	switch {
	case s.Columns == nil && s.From == nil && s.Query == nil:
		ins.Values = [][]syntax.Expr{{}}
	case s.Columns == nil && s.Query != nil:
		return nil, NotRunForm("an EMIT with a query and without the names of its columns")
	case s.Columns == nil:
		return nil, NotRunForm("an EMIT with FROM and without the names of its columns")
	case s.Query != nil:
		ins.Query = s.Query
	case s.From == nil:
		ins.Values = s.Values
	case len(s.Values) != 1:
		return nil, NotRunForm("an EMIT with FROM and %d rows of VALUES", len(s.Values))
	default:
		items := make([]*syntax.SelectItem, len(s.Values[0]))
		for k, e := range s.Values[0] {
			items[k] = &syntax.SelectItem{Expr: e}
		}
		ins.Query = &syntax.Query{Selects: []*syntax.Select{{Items: items, From: s.From, Where: s.Where}}, OrderBy: s.OrderBy, OrderSwitch: s.OrderSwitch}
	}
	return ins, nil
}

// emitRunsFrom reports whether the model gives the rows of the query or FROM
// of the EMIT ins of emitInsert: none, or one that reads no table but unnest.
func emitRunsFrom(ins *syntax.Insert) bool {
	if ins.Query == nil {
		return true
	}
	if len(ins.Query.With) > 0 || len(ins.Query.Selects) != 1 || ins.Query.Selects[0].From == nil {
		return false
	}
	from := ins.Query.Selects[0].From
	_, ok := from.First.(*syntax.TableFunc)
	return ok && from.Unnest == nil
}
