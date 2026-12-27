package txmodel

import (
	"errors"
	"fmt"
	"iter"
	"maps"
	"slices"
	"sort"
	"strings"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// Catalog returns the catalog of the tables and the types of the state of m.
func (m *Model) Catalog() *sqlmodel.Catalog { return m.cat }

// buildCatalog builds the catalog of the tables and the types of the state of m.
func (m *Model) buildCatalog() error {
	cat := sqlmodel.NewCatalog(m.layout)
	for _, name := range slices.Sorted(maps.Keys(m.typeNames)) {
		if nt := m.types[m.typeNames[name]]; nt != nil {
			cat.PutType(name, nt)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(m.names)) {
		if t := m.tables[m.names[name]]; t != nil {
			if err := cat.PutTable(name, t); err != nil {
				return err
			}
		}
	}
	hasDeleteHooks := false
	for _, id := range slices.Sorted(maps.Keys(m.tables)) {
		if t := m.tables[id]; t != nil && len(t.OnDeleteEmits) > 0 {
			hasDeleteHooks = true
			break
		}
	}
	if hasDeleteHooks {
		for _, name := range slices.Sorted(maps.Keys(m.streams)) {
			id := m.streams[name]
			switch {
			case m.streamDefs[id] != nil:
				if err := cat.PutEvents(name, sqlmodel.EventTable(id, m.streamDefs[id].Schema)); err != nil {
					return err
				}
			case m.queues[id] != nil:
				if err := cat.PutEvents(name, sqlmodel.EventTable(id, m.queues[id].Schema)); err != nil {
					return err
				}
			}
		}
	}
	m.cat = cat
	return nil
}

// CatalogAt returns the catalog of the tables of the state at lsn, with the
// types of the state of m: the table of each name at lsn.
func (m *Model) CatalogAt(lsn logentry.LSN) (*sqlmodel.Catalog, error) {
	if cat, ok := m.catalogs[lsn]; ok {
		return cat, nil
	}
	cat := sqlmodel.NewCatalog(m.layout)
	for _, name := range slices.Sorted(maps.Keys(m.typeNames)) {
		if nt := m.types[m.typeNames[name]]; nt != nil {
			cat.PutType(name, nt)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(m.versions)) {
		if v := m.Version(name, lsn); v.Table != nil {
			if err := cat.PutTable(name, v.Table); err != nil {
				return nil, err
			}
		}
	}
	m.catalogs[lsn] = cat
	return cat, nil
}

// Version returns the state of the table name at lsn.
func (m *Model) Version(name string, lsn logentry.LSN) *TableVersion {
	vs := m.versions[name]
	k := sort.Search(len(vs), func(k int) bool { return vs[k].LSN > lsn })
	if k == 0 {
		return &TableVersion{LSN: 0, Table: nil, Rows: nil, all: nil, seen: nil, layout: m.layout}
	}
	return vs[k-1]
}

// Changes returns the LSNs from lower to upper at which the state of a table
// of the observations can differ from the LSN before: lower, and each LSN
// after it up to upper at which a version starts.
func (m *Model) Changes(obs []checkcore.Observation, lower, upper logentry.LSN) []logentry.LSN {
	set := map[logentry.LSN]bool{lower: true}
	for _, o := range obs {
		for _, name := range m.Linked(o.Spec.Tables) {
			for _, v := range m.versions[name] {
				if v.LSN > lower && v.LSN <= upper {
					set[v.LSN] = true
				}
			}
		}
	}
	return slices.Sorted(maps.Keys(set))
}

// Linked returns the names, and the names of the tables that the tables of
// the names link to or that link to them, and so on: the tables whose rows a
// statement on the tables of the names can read through its paths, or check
// through the links. A link of any definition of a table so far counts
// (linkedTo), as a statement on a state before a change that took the link
// away still reads through it.
func (m *Model) Linked(names []string) []string {
	out := slices.Clone(names)
	for k := 0; k < len(out); k++ {
		for _, id := range slices.Sorted(maps.Keys(m.ids[out[k]])) {
			for _, target := range slices.Sorted(maps.Keys(m.linkedTo[id])) {
				if target != id {
					out = appendNames(out, m, target)
				}
			}
			for _, child := range slices.Sorted(maps.Keys(m.linkedTo)) {
				if child != id && m.linkedTo[child][id] {
					out = appendNames(out, m, child)
				}
			}
		}
	}
	return out
}

// appendNames appends to names each name that the table id of m had so far
// and that names does not have.
func appendNames(names []string, m *Model, id catalog.ObjectID) []string {
	for _, name := range slices.Sorted(maps.Keys(m.named[id])) {
		if !slices.Contains(names, name) {
			names = append(names, name)
		}
	}
	return names
}

// MatchesWithSource reports whether each observation matches srcOf (and uses
// whole-table fast paths when wholeLSN is non-zero).
func (m *Model) MatchesWithSource(
	obs []checkcore.Observation,
	srcOf func(tn string) checkcore.Source,
	wholeLSN logentry.LSN,
	tokenBounds map[string]checkcore.PageBoundary,
	matchPageResult func(*sqlmodel.Paged, history.Step, history.StepResult, string, *checkcore.PageBoundary, map[string]checkcore.PageBoundary) (string, error),
) (bool, error) {
	stepBounds := map[string]checkcore.PageBoundary{}
	anyStepParams := slices.ContainsFunc(obs, func(o checkcore.Observation) bool { return len(o.Step.StepParams) > 0 })
	prior := map[int]sqlmodel.Result{}
	view := m.View(matchPageResult)
	for _, o := range obs {
		params := o.Params
		spec := o.Spec
		if len(o.Step.StepParams) > 0 {
			st, err := checkcore.StateOf(view, srcOf(o.Tenant), spec.Tables)
			if err != nil {
				return false, err
			}
			maxStep := max(0, o.StepIdx)
			for _, key := range slices.Sorted(maps.Keys(o.Step.StepParams)) {
				maxStep = max(maxStep, int(o.Step.StepParams[key].Step)+1)
			}
			pList := make([]sqlmodel.Result, maxStep)
			for _, idx := range slices.Sorted(maps.Keys(prior)) {
				if idx >= 0 && idx < len(pList) {
					pList[idx] = prior[idx]
				}
			}
			p := o.Parsed
			if p == nil {
				var perr *syntax.Error
				if p, perr = syntax.Parse(o.Step.SQL); perr != nil {
					return false, perr
				}
			}
			params, err = sqlmodel.ResolveStepParams(st.Catalog(), p, o.Params, o.Step.StepParams, o.StepIdx, pList)
			if _, refused := errors.AsType[*sqlmodel.Refusal](err); refused {
				return false, nil
			}
			if err != nil {
				return false, err
			}
			resolvedStmt, rerr := sqlmodel.Resolve(p.Statement, params)
			if _, refused := errors.AsType[*sqlmodel.Refusal](rerr); refused {
				return false, nil
			}
			if rerr != nil {
				return false, rerr
			}
			if rq, ok := resolvedStmt.(*syntax.Query); ok {
				if spec, err = checkcore.ReadOf(rq); err != nil {
					return false, err
				}
			}
		}
		if o.Step.PageSize > 0 {
			ps, err := spec.Page(view, srcOf(o.Tenant), o.Tenant, params)
			if sqlmodel.MissingName(err) {
				if o.Exists {
					return false, nil
				}
				continue
			}
			if _, failed := errors.AsType[*sqlmodel.FailError](err); failed {
				return false, nil
			}
			if err != nil {
				return false, err
			}
			if !o.Exists {
				return false, nil
			}
			var b *checkcore.PageBoundary
			if o.Step.PageToken != "" {
				if tb, ok := stepBounds[o.Step.PageToken]; ok {
					b = &tb
				} else if tb, ok := tokenBounds[o.Step.PageToken]; ok {
					b = &tb
				} else {
					return false, nil
				}
			}
			mismatch, err := matchPageResult(ps, o.Step, o.Result, o.Method, b, stepBounds)
			if err != nil {
				return false, err
			}
			if mismatch != "" {
				return false, nil
			}
			continue
		}
		if !anyStepParams && wholeLSN != 0 && spec.Whole != "" && o.Exists {
			// The rows of a read of a whole table without a tenant ID are
			// all the rows of the table.
			if v := m.Version(spec.Whole, wholeLSN); v.Table != nil && (o.Tenant == "" || !v.Table.HasTenant()) {
				if !slices.Equal(v.AllRows(), o.Rows) {
					return false, nil
				}
				continue
			}
		}
		res, err := spec.Run(view, srcOf(o.Tenant), o.Tenant, params)
		if sqlmodel.MissingName(err) {
			if o.Exists {
				return false, nil
			}
			continue
		}
		if _, failed := errors.AsType[*sqlmodel.FailError](err); failed {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if !o.Exists || !res.Gives(o.Rows) {
			return false, nil
		}
		switch spec.Order.(type) {
		case checkcore.ExprOrder:
			ok, err := orderExprMatches(view, srcOf(o.Tenant), spec, o.Tenant, o.Result, params)
			if err != nil {
				return false, err
			}
			if !ok {
				return false, nil
			}
		case checkcore.NoOrder, checkcore.ColumnOrder:
		}
		prior[o.StepIdx] = *res
	}
	return true, nil
}

// orderExprMatches verifies that result.Rows follows spec.Q.OrderBy when at
// least one ORDER BY item is an expression outside the SELECT list. It
// re-evaluates the query with the ORDER BY expressions appended so each
// projected row maps to its sort-key tuple, then checks non-decreasing order
// (and LIMIT cutoff when present). Rows whose identical projected text maps to
// distinct sort keys are skipped because duplicate non-key rows are
// indistinguishable.
func orderExprMatches(view checkcore.ModelView, src checkcore.Source, spec checkcore.ReadSpec, tenant string, result history.StepResult, params []history.Value) (bool, error) {
	q := spec.Q
	if len(q.Selects) != 1 || q.Selects[0].Distinct || len(q.Selects[0].GroupBy) > 0 || len(q.OrderBy) == 0 || len(result.Rows) == 0 {
		return true, nil
	}
	origCols := len(result.Columns)
	if origCols == 0 {
		return true, nil
	}
	origSel := q.Selects[0]
	aliases := make(map[string]syntax.Expr)
	for _, si := range origSel.Items {
		if si.Alias == nil {
			continue
		}
		if _, exists := aliases[si.Alias.Name]; !exists {
			aliases[si.Alias.Name] = si.Expr
		}
	}
	sel := *origSel
	sel.Items = slices.Clone(sel.Items)
	for _, item := range q.OrderBy {
		expr := item.Expr
		if ref, ok := expr.(*syntax.ColumnRef); ok && len(ref.Parts) == 1 {
			if aliased, found := aliases[ref.Parts[0].Name]; found {
				expr = aliased
			}
		}
		sel.Items = append(sel.Items, &syntax.SelectItem{
			Expr: expr,
		})
	}
	cq := *q
	cq.Selects = []*syntax.Select{&sel}
	cq.OrderBy = nil
	cq.Limit = nil
	st, err := checkcore.StateOf(view, src, spec.Tables)
	if err != nil {
		return false, err
	}
	bound, err := sqlmodel.Bind(st.Catalog(), &cq, params)
	if sqlmodel.MissingName(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	keyRes, err := sqlmodel.NewTx(st, tenant, view.TenantLayout(), sqlmodel.TxOptions{}).Run(bound)
	if sqlmodel.MissingName(err) {
		return false, nil
	}
	if _, failed := errors.AsType[*sqlmodel.FailError](err); failed {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	keysByRow := make(map[string][]history.Value, len(keyRes.Rows))
	ambiguous := map[string]bool{}
	rowKeyOf := func(row []history.Value) string {
		return sqlmodel.ResultSet([][]history.Value{row})[0]
	}
	for _, row := range keyRes.Rows {
		if len(row) < origCols+len(q.OrderBy) {
			return true, nil
		}
		rk := rowKeyOf(row[:origCols])
		sk := row[origCols : origCols+len(q.OrderBy)]
		if prev, exists := keysByRow[rk]; exists {
			if !sqlmodel.SameStoredValues(prev, sk) {
				ambiguous[rk] = true
			}
			continue
		}
		keysByRow[rk] = sk
	}
	cmpKeys := func(a, b []history.Value) (int, bool) {
		for k, item := range q.OrderBy {
			nullsFirst := item.Desc
			switch item.Nulls {
			case syntax.NullsFirst:
				nullsFirst = true
			case syntax.NullsLast:
				nullsFirst = false
			}
			c, cerr := sqlmodel.SortOrder(a[k], b[k], item.Desc, nullsFirst)
			if cerr != nil {
				return 0, false
			}
			if c != 0 {
				return c, true
			}
		}
		return 0, true
	}
	for _, row := range result.Rows {
		rk := rowKeyOf(row)
		if ambiguous[rk] {
			return true, nil
		}
		if _, ok := keysByRow[rk]; !ok {
			return false, nil
		}
	}
	for r := 1; r < len(result.Rows); r++ {
		prev := keysByRow[rowKeyOf(result.Rows[r-1])]
		cur := keysByRow[rowKeyOf(result.Rows[r])]
		c, ok := cmpKeys(prev, cur)
		if !ok || c > 0 {
			return false, nil
		}
	}
	if q.Limit != nil {
		returned := map[string]int{}
		for _, row := range result.Rows {
			returned[rowKeyOf(row)]++
		}
		total := map[string]int{}
		for _, row := range keyRes.Rows {
			total[rowKeyOf(row[:origCols])]++
		}
		lastKey := keysByRow[rowKeyOf(result.Rows[len(result.Rows)-1])]
		for _, rk := range slices.Sorted(maps.Keys(total)) {
			tot := total[rk]
			if returned[rk] >= tot {
				continue
			}
			if ambiguous[rk] {
				return true, nil
			}
			c, ok := cmpKeys(keysByRow[rk], lastKey)
			if !ok || c < 0 {
				return false, nil
			}
		}
	}
	return true, nil
}

// Source returns the tables of the state at lsn, as a read with the tenant ID
// tn sees them, or a read without one when tn is "".
func (m *Model) Source(lsn logentry.LSN, tn string) checkcore.Source {
	return func(name string) (*catalog.Table, []sqlmodel.Row, error) {
		v := m.Version(name, lsn)
		if v.Table == nil {
			return nil, nil, fmt.Errorf("%w %s", sqlmodel.ErrNoTable, name)
		}
		return v.Table, v.Keyed(tn), nil
	}
}

// StateAt returns a Model containing only the linked tables of names at lsn.
func (m *Model) StateAt(names []string, lsn logentry.LSN) (*Model, error) {
	s := NewModel(m.layout)
	s.types, s.typeNames = m.types, m.typeNames
	for _, name := range m.Linked(names) {
		v := m.Version(name, lsn)
		if v.Table == nil {
			continue
		}
		s.names[name], s.tables[v.Table.ID] = v.Table.ID, v.Table
		for _, r := range v.Keyed("") {
			s.PutRow(v.Table.ID, r.Key, StoredRow{Key: r.Key, Values: r.Values, RowID: 0})
		}
	}
	return s, s.buildCatalog()
}

// TenantColumn returns the tenant column name and tenant type ID of table name
// if any committed version of name had a tenant column.
func (m *Model) TenantColumn(name string) (col string, typeID uint64, ok bool) {
	for _, v := range m.versions[name] {
		if v.Table == nil || !v.Table.HasTenant() {
			continue
		}
		if i, ok := v.Table.ColumnIndex(v.Table.TenantColumn); ok {
			return v.Table.Columns[i].Name, uint64(v.Table.TenantTypeID()), true
		}
	}
	return "", 0, false
}

// CompositeSource returns a table Source reading Meta definitions from
// snapByShard[MetaID], GLOBAL rows from GlobalID, and tenant rows from their
// owning data shards.
func (m *Model) CompositeSource(snapByShard map[ids.ShardID]logentry.LSN, sm shardmap.Map) checkcore.Source {
	metaLSN := snapByShard[shardmap.MetaID]
	return func(name string) (*catalog.Table, []sqlmodel.Row, error) {
		mv := m.Version(name, metaLSN)
		if mv.Table == nil {
			return nil, nil, fmt.Errorf("%w %s", sqlmodel.ErrNoTable, name)
		}
		// The read uses the definition of Meta, and a shard can hold its rows
		// as an older definition gives them: the rows follow the changes of
		// the definition between the two (ProjectKeyed).
		if !mv.Table.HasTenant() {
			gv := m.Version(name, snapByShard[shardmap.GlobalID])
			rows := gv.Keyed("")
			if gv.Table != nil && gv.Table != mv.Table {
				var err error
				if rows, err = checkcore.ProjectKeyed(gv.Table, mv.Table, rows); err != nil {
					return nil, nil, err
				}
			}
			return mv.Table, rows, nil
		}
		var combined []sqlmodel.Row
		for _, sid := range shardmap.DefaultDataShardIDs() {
			sv := m.Version(name, snapByShard[sid])
			if sv.Table == nil {
				continue
			}
			for _, row := range sv.Rows {
				tn, ok := m.layout.RowTenant(sv.Table, row)
				if !ok || tn == "" || ids.ShardID(m.layout.ShardOfTenant(sm, tn)) != sid {
					continue
				}
				key, err := sqlmodel.RowKey(sv.Table, row)
				if err != nil {
					key = history.RowText(row)
				}
				kr := []sqlmodel.Row{{Key: key, Values: row}}
				if sv.Table != mv.Table {
					if kr, err = checkcore.ProjectKeyed(sv.Table, mv.Table, kr); err != nil {
						return nil, nil, err
					}
				}
				combined = append(combined, kr...)
			}
		}
		slices.SortFunc(combined, func(a, b sqlmodel.Row) int { return strings.Compare(a.Key, b.Key) })
		return mv.Table, combined, nil
	}
}

// StateViolation returns a violation of TX-5 that the check of the state found.
func StateViolation(format string, args ...any) history.Violation {
	return history.Violation{Check: history.CheckNameState, Invariant: "TX-5", Message: fmt.Sprintf(format, args...)}
}

// CheckRow decodes and checks NULLability of the row of t at key/value.
func CheckRow(t *catalog.Table, key, value []byte) (StoredRow, string) {
	r, err := DecodeRow(t, key, value)
	if err != nil {
		return StoredRow{Key: "", Values: nil, RowID: 0}, fmt.Sprintf("does not decode: %v", err)
	}
	var cols []string
	for i, c := range t.Columns {
		if r.Values[i].IsNull() && !c.Type.Nullable() {
			cols = append(cols, c.Name)
		}
	}
	if len(cols) > 0 {
		return r, fmt.Sprintf("has NULL in the columns %s, which do not allow NULL", strings.Join(cols, ", "))
	}
	return r, ""
}

// DecodeRow decodes the row of t with the key and the value. The row keeps a
// NULL in a column that does not allow NULL, which CheckState reports.
func DecodeRow(t *catalog.Table, key, value []byte) (StoredRow, error) {
	return DecodeRowWithLookup(t, key, value, nil)
}

// DecodeRowWithLookup decodes the row of t with the key and the value,
// resolving external row_cell marks through look. The row keeps a NULL in a
// column that does not allow NULL, which CheckState reports.
func DecodeRowWithLookup(t *catalog.Table, key, value []byte, look codec.Lookup) (StoredRow, error) {
	st, err := (codec.Table{TableRef: catalog.TableRef{Def: checkcore.Nullable(t)}}).DecodeStored(key, value)
	if err != nil {
		return StoredRow{Key: "", Values: nil, RowID: 0}, err
	}
	kv, err := st.Row(look, codec.Every())
	if err != nil {
		return StoredRow{Key: "", Values: nil, RowID: 0}, err
	}
	typed, rowID := kv.Values(), kv.RowID()
	row := make([]history.Value, len(typed))
	for i, v := range typed {
		if row[i], err = sqlmodel.ValueOf(v, t.Columns[i].Type); err != nil {
			return StoredRow{Key: "", Values: nil, RowID: 0}, fmt.Errorf("the column %s: %w", t.Columns[i].Name, err)
		}
	}
	text, err := sqlmodel.RowKey(t, row)
	if err != nil {
		return StoredRow{Key: "", Values: nil, RowID: 0}, err
	}
	return StoredRow{Key: text, Values: row, RowID: uint64(rowID)}, nil
}

// keyText returns the text of the key of the row of t whose key is key, as
// rowKey returns it.
func keyText(t *catalog.Table, key []byte) (string, error) {
	// The row of a table that has only the columns of the key has no value.
	k := *t
	k.Columns = nil
	for _, c := range t.Columns {
		if t.HasTenant() && c.ID == t.TenantColumn || slices.Contains(t.PrimaryKey.Columns, c.ID) {
			k.Columns = append(k.Columns, c)
		}
	}
	r, err := DecodeRow(&k, key, nil)
	if err != nil {
		return "", err
	}
	return r.Key, nil
}

// EntryRowViolations returns the violations of TX-5 of the rows that the entry
// at lsn with the changes ch writes.
func EntryRowViolations(lsn logentry.LSN, ch *EntryChanges) []history.Violation {
	return EntryRowViolationsWithModel(nil, lsn, ch)
}

// EntryRowViolationsWithModel returns the violations of TX-5 of the rows that
// the entry at lsn with the changes ch writes, waiving physically absent
// fields of pending BackfillColumn columns that the server legitimately omits
// (StageDeleteOnly columns, and StageWriteOnly AUTO_INCREMENT columns on
// updates of existing rows that already lacked the field).
func EntryRowViolationsWithModel(m *Model, lsn logentry.LSN, ch *EntryChanges) []history.Violation {
	var vs []history.Violation
	look := ch.cellLookup(m)
	for _, key := range slices.Sorted(maps.Keys(ch.Puts)) {
		t := ch.RowTables[key]
		value := ch.Puts[key]
		r, err := DecodeRowWithLookup(t, []byte(key), value, look)
		if err != nil {
			vs = append(vs, StateViolation("the committed entry at LSN %d writes the row %x of the table %d, which does not decode: %v", lsn, key, t.ID, err))
			continue
		}
		var cols []string
		for i, c := range t.Columns {
			if !r.Values[i].IsNull() || c.Type.Nullable() {
				continue
			}
			if mayOmitPendingColumn(m, t, key, value, c) {
				continue
			}
			cols = append(cols, c.Name)
		}
		if len(cols) > 0 {
			vs = append(vs, StateViolation("the committed entry at LSN %d writes the row %x of the table %d, which has NULL in the columns %s, which do not allow NULL", lsn, key, t.ID, strings.Join(cols, ", ")))
		}
	}
	return vs
}

func mayOmitPendingColumn(m *Model, t *catalog.Table, rawKey string, newVal []byte, c catalog.Column) bool {
	if c.Stage == catalog.StagePublic {
		return false
	}
	isPending := slices.ContainsFunc(t.PendingDDL, func(p catalog.PendingDDL) bool {
		op, ok := p.(catalog.PendingBackfillColumn)
		return ok && op.ColumnID == c.ID
	})
	if !isPending {
		return false
	}
	newFields, err := codec.RowFieldIDs(t.ID, newVal)
	if err != nil || slices.Contains(newFields, c.ID) {
		return false
	}
	if c.Stage == catalog.StageDeleteOnly {
		return true
	}
	if c.Stage == catalog.StageWriteOnly && c.AutoIncrement {
		if m == nil {
			return true
		}
		prevRaw, existed := m.rawRows[t.ID][rawKey]
		if !existed {
			return false
		}
		prevFields, perr := codec.RowFieldIDs(t.ID, prevRaw)
		return perr == nil && !slices.Contains(prevFields, c.ID)
	}
	return false
}

// View returns a read-only checkcore.ModelView backed by m. matchPageResult is
// used by MatchesWithSource when evaluating paginated observations.
func (m *Model) View(matchPageResult func(*sqlmodel.Paged, history.Step, history.StepResult, string, *checkcore.PageBoundary, map[string]checkcore.PageBoundary) (string, error)) checkcore.ModelView {
	return modelView{m: m, matchPageResult: matchPageResult}
}

//exhaustruct:enforce
type modelView struct {
	m               *Model
	matchPageResult func(*sqlmodel.Paged, history.Step, history.StepResult, string, *checkcore.PageBoundary, map[string]checkcore.PageBoundary) (string, error)
}

func makeTableVersionView(tv *TableVersion) checkcore.TableVersionView {
	return checkcore.NewTableVersionView(tv.LSN, tv.Table, tv.Keyed, tv.Rows)
}

func (v modelView) TenantLayout() sqlmodel.TenantLayout { return v.m.layout }

func (v modelView) CatalogClone() *sqlmodel.Catalog { return v.m.Catalog().Clone() }

func (v modelView) CatalogAt(lsn logentry.LSN) (*sqlmodel.Catalog, error) {
	return v.m.CatalogAt(lsn)
}

func (v modelView) TypeNames() iter.Seq[string] {
	return slices.Values(slices.Sorted(maps.Keys(v.m.typeNames)))
}

func (v modelView) TypeByName(name string) (catalog.NominalType, bool) {
	id, ok := v.m.typeNames[name]
	if !ok {
		return catalog.NominalType{}, false
	}
	nt := v.m.types[id]
	if nt == nil {
		return catalog.NominalType{}, false
	}
	return *nt.Clone(), true
}

func (v modelView) TableID(name string) (catalog.ObjectID, bool) {
	id, ok := v.m.names[name]
	return id, ok && id != 0
}

func (v modelView) TableByID(id catalog.ObjectID) (catalog.Table, bool) {
	t := v.m.tables[id]
	if t == nil {
		return catalog.Table{}, false
	}
	return *t.Clone(), true
}

func (v modelView) LatestTable(name string) (catalog.Table, bool) {
	if id, ok := v.m.names[name]; ok {
		if t := v.m.tables[id]; t != nil {
			return *t.Clone(), true
		}
	}
	vs := v.m.versions[name]
	for k := len(vs) - 1; k >= 0; k-- {
		if vs[k].Table != nil {
			return *vs[k].Table.Clone(), true
		}
	}
	return catalog.Table{}, false
}

func (v modelView) NamedTableIDs() iter.Seq[catalog.ObjectID] {
	return slices.Values(slices.Sorted(maps.Values(v.m.names)))
}

func (v modelView) TableIDs() iter.Seq[catalog.ObjectID] {
	return slices.Values(slices.Sorted(maps.Keys(v.m.rows)))
}

func (v modelView) NamedTables(id catalog.ObjectID) []string {
	var out []string
	for _, name := range slices.Sorted(maps.Keys(v.m.names)) {
		if v.m.names[name] == id {
			out = append(out, name)
		}
	}
	return out
}

func (v modelView) IDsNamed(name string) []catalog.ObjectID {
	return slices.Sorted(maps.Keys(v.m.ids[name]))
}

func (v modelView) Linked(names []string) []string {
	return v.m.Linked(names)
}

func (v modelView) Version(name string, lsn logentry.LSN) (checkcore.TableVersionView, bool) {
	vs := v.m.versions[name]
	k := sort.Search(len(vs), func(k int) bool { return vs[k].LSN > lsn })
	if k == 0 {
		return checkcore.TableVersionView{}, false
	}
	return makeTableVersionView(vs[k-1]), true
}

func (v modelView) VersionOf(id catalog.ObjectID, lsn logentry.LSN) (checkcore.TableVersionView, bool) {
	for _, name := range slices.Sorted(maps.Keys(v.m.named[id])) {
		vs := v.m.versions[name]
		k := sort.Search(len(vs), func(k int) bool { return vs[k].LSN > lsn })
		if k > 0 && vs[k-1].Table != nil && vs[k-1].Table.ID == id {
			return makeTableVersionView(vs[k-1]), true
		}
	}
	return checkcore.TableVersionView{}, false
}

func (v modelView) VersionLSNs(name string) iter.Seq[logentry.LSN] {
	return func(yield func(logentry.LSN) bool) {
		for _, tv := range v.m.versions[name] {
			if !yield(tv.LSN) {
				return
			}
		}
	}
}

func (v modelView) TenantColumn(name string) (col string, typeID uint64, ok bool) {
	return v.m.TenantColumn(name)
}

func (v modelView) Renames() []sqlmodel.Rename { return v.m.renames }

func (v modelView) FwdChunk(key string) ([]byte, bool) {
	b, ok := v.m.fwdChunks[key]
	return b, ok
}

func (v modelView) Rows(id catalog.ObjectID) iter.Seq2[string, uint64] {
	return func(yield func(string, uint64) bool) {
		for _, rawKey := range slices.Sorted(maps.Keys(v.m.rows[id])) {
			if !yield(rawKey, v.m.rows[id][rawKey].RowID) {
				return
			}
		}
	}
}

func (v modelView) RowIDOf(id catalog.ObjectID, rawKey string) (uint64, bool) {
	sr, ok := v.m.rows[id][rawKey]
	if !ok {
		return 0, false
	}
	return sr.RowID, true
}

func (v modelView) HasRow(id catalog.ObjectID, rawKey string) bool {
	_, ok := v.m.rows[id][rawKey]
	return ok
}

func (v modelView) Changes(obs []checkcore.Observation, lower, upper logentry.LSN) []logentry.LSN {
	return v.m.Changes(obs, lower, upper)
}

func (v modelView) MatchesWithSource(obs []checkcore.Observation, srcOf func(tn string) checkcore.Source, wholeLSN logentry.LSN, tokenBounds map[string]checkcore.PageBoundary) (bool, error) {
	return v.m.MatchesWithSource(obs, srcOf, wholeLSN, tokenBounds, v.matchPageResult)
}

func (v modelView) Source(lsn logentry.LSN, tn string) checkcore.Source {
	return v.m.Source(lsn, tn)
}
