package sqlmodel

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/history"
)

// A path is a reference to a value of a row that Bind resolved against the
// definitions of one catalog: a column of the row, or a link of its table
// and then, through the rows that the links name, a column of the last
// target; then the fields of Structs; and at the end an optional projection
// .(...). Bind keeps the position of each column and field, and the object
// ID of each target, so the evaluation reads the values by positions in the
// layout of that catalog, and finds the target rows by their keys: it
// resolves no name.
//
// A step of a path from a LINK reads the row of the target of the link that
// the constituent column values name, in the tenant of the row of the link.
// The last step to a primary key column of the target of a link with
// ENFORCED reads no row, and gives the value of the corresponding
// constituent column. After an unset (NULL) link, each step gives NULL. A
// link with ENFORCED that names no row fails with REFERENCE_VIOLATION, and a
// link without it gives NULL.
type path struct {
	// col is the position of the column of the start row, or -1 when the
	// path starts at a link of its table.
	col int
	// hops are the links that the path follows, in order.
	hops []hop
	// last is the position of the column of the last target that the path
	// reads after its hops, or -1 when a projection of the last target
	// follows. pk is the position of that column in the primary key of the
	// target, when the path reads it with no field after it through a link
	// with ENFORCED, and -1 otherwise.
	last, pk int
	// fields are the positions of the fields of the Structs after the
	// column, and fieldIDs and fieldNames their IDs and their names at the
	// catalog of the binding.
	fields     []int
	fieldIDs   []types.FieldID
	fieldNames []string
	// proj is the projection at the end, or nil.
	proj *projection
	// t is the type of the value of the path.
	t types.Type
}

// hop is a link that a path follows.
type hop struct {
	link catalog.Link
	// cols are the positions of the constituent columns of the link in the
	// row that the hop starts from.
	cols []int
	// target is the definition of the target of the link, at the catalog of
	// the binding.
	target *catalog.Table
	// nullable says that a constituent column of a link so far allows NULL,
	// or that a link so far has no ENFORCED.
	nullable bool
}

// projection is .(<item>, ...) of a path or of a Struct. table is the
// target of a link whose row the items read, or nil for the items of a
// Struct.
type projection struct {
	table *catalog.Table
	items []projItem
}

// projItem is one item of a projection: its name, and either the path of
// the item from the row of the target, or the positions of the fields of
// the Struct and an optional projection after them.
type projItem struct {
	name       string
	path       *path
	fields     []int
	fieldIDs   []types.FieldID
	fieldNames []string
	sub        *projection
}

// bindPath binds the names names, which a reference reads from a row of t,
// and the projection items after them, or nil for none. It returns an error
// that wraps ErrNoColumn when t has no column or link of the first name.
func (b *binder) bindPath(t *catalog.Table, names []string, items []*syntax.ProjectItem) (*path, error) {
	p := &path{col: -1, last: -1, pk: -1}
	if i, ok := t.ColumnIndexByName(names[0]); ok {
		p.col = int(i)
		b.name(t, int(i))
		ft, fields, ids, err := fieldsOf(t.Columns[i].Type.ValueType(), names[1:])
		if err != nil {
			return nil, err
		}
		p.fields, p.fieldIDs, p.fieldNames, p.t = fields, ids, names[1:], ft
		b.nameFields(t, int(i), ids)
		if items != nil {
			if p.proj, p.t, err = b.bindStructProjection(ft, items); err != nil {
				return nil, err
			}
			b.nameProjection(t, int(i), ids, p.proj)
		}
		return p, nil
	}
	lnk, ok := t.LinkByName(names[0])
	if !ok {
		return nil, fmt.Errorf("%w %s: the table %d has no column or link of the name", ErrNoColumn, names[0], t.ID)
	}
	if len(names) == 1 && items == nil {
		return nil, NotRunForm("bare link %s without a target column", lnk.Name)
	}
	cur, nullable := t, false
	rest := names[1:]
	for {
		h, err := b.hopOf(cur, lnk, nullable)
		if err != nil {
			return nil, err
		}
		nullable = h.nullable
		p.hops = append(p.hops, h)
		if len(rest) == 0 {
			// A projection of the row of the target.
			proj, st, err := b.bindTableProjection(h.target, items)
			if err != nil {
				return nil, err
			}
			if nullable {
				st = orNull(st)
			}
			p.proj, p.t = proj, st
			return p, nil
		}
		name := rest[0]
		rest = rest[1:]
		if next, isLink := h.target.LinkByName(name); isLink {
			if len(rest) == 0 && items == nil {
				return nil, NotRunForm("bare link %s without a target column", name)
			}
			cur, lnk = h.target, next
			continue
		}
		at, ok := h.target.ColumnIndexByName(name)
		if !ok {
			return nil, fmt.Errorf("%w %s: the target %d of the link %s has no column or link of the name", ErrNoColumn, name, h.target.ID, h.link.Name)
		}
		p.last = int(at)
		b.name(h.target, int(at))
		ct := h.target.Columns[at].Type.ValueType()
		if nullable {
			ct = orNull(ct)
		}
		key, _ := h.target.TargetKey(h.link.TargetUnique)
		if pk := slices.Index(key, h.target.Columns[at].ID); h.link.Enforced && len(rest) == 0 && items == nil && pk >= 0 && pk < len(h.cols) {
			p.pk = pk
		}
		ft, fields, ids, err := fieldsOf(ct, rest)
		if err != nil {
			return nil, err
		}
		if nullable {
			ft = orNull(ft)
		}
		p.fields, p.fieldIDs, p.fieldNames, p.t = fields, ids, rest, ft
		b.nameFields(h.target, int(at), ids)
		if items != nil {
			if p.proj, p.t, err = b.bindStructProjection(ft, items); err != nil {
				return nil, err
			}
			b.nameProjection(h.target, int(at), ids, p.proj)
		}
		return p, nil
	}
}

// hopOf returns the hop of the link lnk of the table t, after hops whose
// nullable is nullable. The target of the link is the table of its object
// ID in the catalog of the binding.
func (b *binder) hopOf(t *catalog.Table, lnk catalog.Link, nullable bool) (hop, error) {
	h := hop{link: lnk, cols: make([]int, len(lnk.Columns)), nullable: nullable || !lnk.Enforced}
	b.nameLink(t, lnk.ID)
	for i, id := range lnk.Columns {
		pos, ok := t.ColumnIndex(id)
		if !ok {
			return hop{}, NotRunForm("link %s column %d not found", lnk.Name, id)
		}
		h.cols[i] = int(pos)
		b.name(t, int(pos))
		h.nullable = h.nullable || t.Columns[pos].Type.Nullable()
	}
	target, _, ok := b.cat.TableByID(lnk.TargetTable)
	if !ok {
		return hop{}, fmt.Errorf("%w %s: the target %d of the link %s", ErrNoTable, lnk.TargetName, lnk.TargetTable, lnk.Name)
	}
	h.target = target
	b.read(target.ID)
	return h, nil
}

// fieldsOf returns the type of the fields names of a value of the type t,
// their positions, and their IDs. A field of a Nullable Struct allows NULL.
func fieldsOf(t types.Type, names []string) (types.Type, []int, []types.FieldID, error) {
	var out []int
	var ids []types.FieldID
	for _, name := range names {
		if t.Kind() != types.Struct {
			return types.Type{}, nil, nil, NotRunForm("the field %s of %s", name, t)
		}
		i := slices.IndexFunc(t.Fields(), func(f types.Field) bool { return f.Name == name })
		if i < 0 {
			return types.Type{}, nil, nil, fmt.Errorf("%w %s: the type %s has no field of the name", ErrNoColumn, name, t)
		}
		out = append(out, i)
		ids = append(ids, t.Fields()[i].ID)
		null := t.Nullable()
		t = t.Fields()[i].Type.ValueType()
		if null {
			t = orNull(t)
		}
	}
	return t, out, ids, nil
}

// bindStructProjection binds the items of a projection of a Struct of the
// type st, and returns its type.
func (b *binder) bindStructProjection(st types.Type, items []*syntax.ProjectItem) (*projection, types.Type, error) {
	if st.Kind() != types.Struct {
		return nil, types.Type{}, NotRunForm("projection on %s", st)
	}
	proj := &projection{}
	fields := make([]types.Field, len(items))
	for i, item := range items {
		names := make([]string, len(item.Parts))
		for k, p := range item.Parts {
			names[k] = p.Name
		}
		ft, at, ids, err := fieldsOf(st.NonNull(), names)
		if err != nil {
			return nil, types.Type{}, err
		}
		pi := projItem{name: projectItemName(item), fields: at, fieldIDs: ids, fieldNames: names}
		if len(item.Items) > 0 {
			null := ft.Nullable()
			if pi.sub, ft, err = b.bindStructProjection(ft, item.Items); err != nil {
				return nil, types.Type{}, err
			}
			if null {
				ft = orNull(ft)
			}
		}
		proj.items = append(proj.items, pi)
		fields[i] = types.Field{Name: pi.name, Type: ft}
	}
	t, err := types.StructOf(fields)
	if err != nil {
		return nil, types.Type{}, NotRunForm("projection struct: %v", err)
	}
	if st.Nullable() {
		t = orNull(t)
	}
	return proj, t, nil
}

// bindTableProjection binds the items of a projection of a row of the
// table t, and returns its Struct type, which does not allow NULL.
func (b *binder) bindTableProjection(t *catalog.Table, items []*syntax.ProjectItem) (*projection, types.Type, error) {
	proj := &projection{table: t}
	fields := make([]types.Field, len(items))
	for i, item := range items {
		names := make([]string, len(item.Parts))
		for k, p := range item.Parts {
			names[k] = p.Name
		}
		var sub []*syntax.ProjectItem
		if len(item.Items) > 0 {
			sub = item.Items
		}
		p, err := b.bindPath(t, names, sub)
		if err != nil {
			return nil, types.Type{}, err
		}
		pi := projItem{name: projectItemName(item), path: p}
		proj.items = append(proj.items, pi)
		fields[i] = types.Field{Name: pi.name, Type: p.t}
	}
	st, err := types.StructOf(fields)
	if err != nil {
		return nil, types.Type{}, NotRunForm("projection struct: %v", err)
	}
	return proj, st, nil
}

// projectItemName returns the name of the field of a projection item: its
// alias, or its last name.
func projectItemName(item *syntax.ProjectItem) string {
	if item.Alias != nil {
		return item.Alias.Name
	}
	return item.Parts[len(item.Parts)-1].Name
}

// evalPath returns the outcome of the path p from the row r.
func (ev *evaluator) evalPath(r *rowScope, p *path) (outcome, error) {
	if len(p.hops) == 0 {
		o := give(r.row[p.col], r.t.Columns[p.col].Type.ValueType())
		o, err := fieldsAt(o, p.fields)
		if err != nil || p.proj == nil {
			return o, err
		}
		return projectStruct(o, p.proj)
	}
	if ev.queries == nil {
		return outcome{}, NotRunForm("a path outside a statement on a state")
	}
	cur := r
	for k, h := range p.hops {
		vals, anyNull := linkValues(cur, h)
		if k < len(p.hops)-1 || p.last < 0 {
			if k == len(p.hops)-1 {
				return ev.projectLink(cur, h, vals, anyNull, p)
			}
			if anyNull {
				return give(history.NullValue(), p.t), nil
			}
			row, found, err := ev.targetRow(cur, h, vals)
			if err != nil {
				return outcome{}, err
			}
			if !found {
				return missingTarget(&h.link, p.t), nil
			}
			cur = &rowScope{t: h.target, row: row}
			continue
		}
		ct := h.target.Columns[p.last].Type.ValueType()
		if h.nullable {
			ct = orNull(ct)
		}
		var o outcome
		switch {
		case anyNull:
			o = give(history.NullValue(), ct)
		case p.pk >= 0:
			return give(vals[p.pk], ct), nil
		default:
			row, found, err := ev.targetRow(cur, h, vals)
			if err != nil {
				return outcome{}, err
			}
			if found {
				o = give(row[p.last], ct)
			} else {
				o = missingTarget(&h.link, ct)
			}
		}
		o, err := fieldsAt(o, p.fields)
		if err != nil || p.proj == nil {
			return o, err
		}
		return projectStruct(o, p.proj)
	}
	return outcome{}, fmt.Errorf("a path of %d hops ends without a value", len(p.hops))
}

// linkValues returns the values of the constituent columns of the link of
// h in the row cur, and whether one is NULL.
func linkValues(cur *rowScope, h hop) ([]Value, bool) {
	vals := make([]Value, len(h.cols))
	anyNull := false
	for i, pos := range h.cols {
		vals[i] = cur.row[pos]
		anyNull = anyNull || vals[i].IsNull()
	}
	return vals, anyNull
}

// targetRow returns the row of the target of h that the values vals of the
// link of the row cur name, in the tenant of cur.
func (ev *evaluator) targetRow(cur *rowScope, h hop, vals []Value) ([]Value, bool, error) {
	target, err := ev.queries.table(h.target.ID)
	if err != nil {
		return nil, false, err
	}
	tn, _ := ev.b.cat.Layout().RowTenant(cur.t, cur.row)
	key, err := LinkKey(target.t, h.link.TargetUnique, tn, vals)
	if err != nil {
		return nil, false, err
	}
	return target.rowOfLink(h.link.TargetUnique, key)
}

// missingTarget returns the outcome of a path of type t over the link lnk
// whose row names no row of the target: NULL for a link without ENFORCED,
// whose path reads the row only when it exists, and the failure of a
// reference for LINK ... ENFORCED, whose committed rows always name a row.
func missingTarget(lnk *catalog.Link, t types.Type) outcome {
	if !lnk.Enforced {
		return give(history.NullValue(), orNull(t))
	}
	return fail(t, FailReference)
}

// projectLink returns the outcome of the projection of p on the row of the
// target of its last hop h, which the values vals of the row cur name.
func (ev *evaluator) projectLink(cur *rowScope, h hop, vals []Value, anyNull bool, p *path) (outcome, error) {
	if anyNull {
		return give(history.NullValue(), orNull(p.t)), nil
	}
	row, found, err := ev.targetRow(cur, h, vals)
	if err != nil {
		return outcome{}, err
	}
	if !found {
		return missingTarget(&h.link, p.t), nil
	}
	target := &rowScope{t: h.target, row: row}
	fields := make([]types.Field, len(p.proj.items))
	fvals := make([]Value, len(p.proj.items))
	allOK := true
	var fails Failures
	for i, item := range p.proj.items {
		fo, err := ev.evalPath(target, item.path)
		if err != nil {
			return outcome{}, err
		}
		fails |= fo.fails
		allOK = allOK && fo.ok
		fields[i] = types.Field{Name: item.name, Type: fo.t}
		fvals[i] = fo.v
	}
	st, err := types.StructOf(fields)
	if err != nil {
		return outcome{}, NotRunForm("projection struct: %v", err)
	}
	if h.nullable {
		st = orNull(st)
	}
	if !allOK {
		return fail(st, fails), nil
	}
	return outcome{v: history.StructValue(fvals...), t: st, ok: true, fails: fails}, nil
}

// fieldAt returns the outcome of the field at position i of the Struct of
// the outcome o: NULL of the type of the field when the Struct is NULL.
func fieldAt(o outcome, i int) (outcome, error) {
	if o.t.Kind() != types.Struct || i >= len(o.t.Fields()) {
		return outcome{}, NotRunForm("the field %d of %s", i, o.t)
	}
	ft := o.t.Fields()[i].Type
	if o.t.Nullable() {
		ft = orNull(ft)
	}
	if !o.ok {
		return withType(o, ft), nil
	}
	if o.v.IsNull() {
		return o.then(give(history.NullValue(), ft)), nil
	}
	return o.then(give((*o.v.Struct)[i], ft)), nil
}

// fieldsAt applies fieldAt for each position of at.
func fieldsAt(o outcome, at []int) (outcome, error) {
	for _, i := range at {
		var err error
		if o, err = fieldAt(o, i); err != nil {
			return outcome{}, err
		}
	}
	return o, nil
}

// projectStruct returns the outcome of the projection proj of the Struct
// (or Nullable(Struct)) of the outcome o.
func projectStruct(o outcome, proj *projection) (outcome, error) {
	if o.t.Kind() != types.Struct {
		return outcome{}, NotRunForm("projection on %s", o.t)
	}
	st, err := projectStructType(o.t, proj)
	if err != nil {
		return outcome{}, err
	}
	if o.t.Nullable() {
		st = orNull(st)
	}
	if !o.ok {
		return fail(st, o.fails), nil
	}
	if o.v.IsNull() {
		return o.then(give(history.NullValue(), st)), nil
	}
	nonNull := outcome{v: o.v, t: o.t.NonNull(), ok: true}
	vals := make([]Value, len(proj.items))
	allOK := true
	fails := o.fails
	for i, item := range proj.items {
		cur, err := fieldsAt(nonNull, item.fields)
		if err != nil {
			return outcome{}, err
		}
		if item.sub != nil {
			if cur, err = projectStruct(cur, item.sub); err != nil {
				return outcome{}, err
			}
		}
		fails |= cur.fails
		allOK = allOK && cur.ok
		vals[i] = cur.v
	}
	if !allOK {
		return fail(st, fails), nil
	}
	return outcome{v: history.StructValue(vals...), t: st, ok: true, fails: fails}, nil
}

// projectStructType returns the Struct type, which does not allow NULL, of
// the projection proj of a Struct of the type st.
func projectStructType(st types.Type, proj *projection) (types.Type, error) {
	fields := make([]types.Field, len(proj.items))
	for i, item := range proj.items {
		ft := st.NonNull()
		for _, at := range item.fields {
			if ft.Kind() != types.Struct || at >= len(ft.Fields()) {
				return types.Type{}, NotRunForm("the field %d of %s", at, ft)
			}
			null := ft.Nullable()
			ft = ft.Fields()[at].Type.ValueType()
			if null {
				ft = orNull(ft)
			}
		}
		if item.sub != nil {
			null := ft.Nullable()
			var err error
			if ft, err = projectStructType(ft, item.sub); err != nil {
				return types.Type{}, err
			}
			if null {
				ft = orNull(ft)
			}
		}
		fields[i] = types.Field{Name: item.name, Type: ft}
	}
	return types.StructOf(fields)
}
