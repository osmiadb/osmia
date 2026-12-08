package rangegen

import (
	"fmt"
	"slices"
	"strings"
)

// KeySpaceKind identifies the physical KV keyspace family of a read or write.
type KeySpaceKind int

const (
	KSRow KeySpaceKind = iota
	KSUnique
	KSBitmapFwd
	KSBitmapRev
	KSRowIDMap
)

// String returns the short name of k.
func (k KeySpaceKind) String() string {
	switch k {
	case KSRow:
		return "table_row"
	case KSUnique:
		return "unique_entry"
	case KSBitmapFwd:
		return "bitmap_fwd(0x00)"
	case KSBitmapRev:
		return "bitmap_rev(0x01)"
	case KSRowIDMap:
		return "row_id_map"
	default:
		return "unknown"
	}
}

// WriteKey is one symbolic physical KV key written (PUT, DELETE, or bitmap bit
// mutation) by a DML mutation.
type WriteKey struct {
	Tenant     string
	Table      string
	Kind       KeySpaceKind
	IndexName  string // UNIQUE constraint name, or INDEX/REF column name
	PK         []Value
	UniqueVals []Value
	BitmapVal  Value  // scalar value, array element, or Null=true for 0x01 NULL bucket
	RowID      uint64 // RowID for KSRowIDMap/KSBitmapRev, and RowID for chunkID=RowID>>12 in KSBitmapFwd
}

// WriteRange is a whole-table/tenant range-delete emitted by TRUNCATE TABLE.
type WriteRange struct {
	Tenant string
	Table  string
}

// WriteFootprint holds the exact set of symbolic physical KV writes produced
// by one transaction (Tx B).
type WriteFootprint struct {
	Keys   []WriteKey
	Ranges []WriteRange
}

// MutationKind enumerates all 7 Tx B DML mutation classes.
type MutationKind int

const (
	MutInsert MutationKind = iota
	MutDelete
	MutUpdateUnindexed
	MutUpdateIndexedCol
	MutUpdateUniqueCol
	MutUpdateMovePK
	MutTruncateTable
)

// String returns the name of k.
func (k MutationKind) String() string {
	switch k {
	case MutInsert:
		return "MutInsert"
	case MutDelete:
		return "MutDelete"
	case MutUpdateUnindexed:
		return "MutUpdateUnindexed"
	case MutUpdateIndexedCol:
		return "MutUpdateIndexedCol"
	case MutUpdateUniqueCol:
		return "MutUpdateUniqueCol"
	case MutUpdateMovePK:
		return "MutUpdateMovePK"
	case MutTruncateTable:
		return "MutTruncateTable"
	default:
		return "MutUnknown"
	}
}

// AllMutationKinds returns all 7 Tx B mutation classes in canonical order.
func AllMutationKinds() []MutationKind {
	return []MutationKind{
		MutInsert,
		MutDelete,
		MutUpdateUnindexed,
		MutUpdateIndexedCol,
		MutUpdateUniqueCol,
		MutUpdateMovePK,
		MutTruncateTable,
	}
}

// Mutation describes one concurrent Tx B write operation.
type Mutation struct {
	Kind      MutationKind
	Tenant    string
	Table     string
	SQLs      []string
	Params    []Value
	OldPK     []Value // non-nil for Delete and Updates
	NewValues []Value // full row values (in TableDef.Columns order) for Insert and Updates
}

// ShadowRow is a single live row in ShadowDB with its monotonic internal RowID.
type ShadowRow struct {
	RowID  uint64
	Values []Value
}

// Clone returns a deep copy of r.
func (r ShadowRow) Clone() ShadowRow {
	vals := make([]Value, len(r.Values))
	for i, v := range r.Values {
		vals[i] = v
		if v.Kind == StringArray {
			vals[i].Elems = slices.Clone(v.Elems)
		}
	}
	return ShadowRow{RowID: r.RowID, Values: vals}
}

// TableState holds all live rows of one (table, tenant) sorted by primary key,
// plus the monotonic RowID counter preserved across TRUNCATE TABLE.
type TableState struct {
	Rows      []ShadowRow
	NextRowID uint64
}

// Clone returns a deep copy of ts.
func (ts *TableState) Clone() *TableState {
	rows := make([]ShadowRow, len(ts.Rows))
	for i, r := range ts.Rows {
		rows[i] = r.Clone()
	}
	return &TableState{Rows: rows, NextRowID: ts.NextRowID}
}

// ShadowDB is an independent in-memory model of the Cluster's exact relational
// state and RowID counters across all tenants.
type ShadowDB struct {
	Cluster *Cluster
	State   map[string]map[string]*TableState // tenant -> tableName -> TableState
}

// NewShadowDB initializes an empty ShadowDB for c.
func NewShadowDB(c *Cluster) *ShadowDB {
	db := &ShadowDB{
		Cluster: c,
		State:   make(map[string]map[string]*TableState),
	}
	for _, ten := range c.AllTenants() {
		db.ensureTenant(ten)
	}
	return db
}

func (db *ShadowDB) ensureTenant(ten string) map[string]*TableState {
	m, ok := db.State[ten]
	if !ok {
		m = make(map[string]*TableState, len(db.Cluster.TableOrder))
		for _, name := range db.Cluster.TableOrder {
			m[name] = &TableState{NextRowID: 1}
		}
		db.State[ten] = m
	}
	return m
}

// Table returns the TableState for (ten, tableName).
func (db *ShadowDB) Table(ten, tableName string) *TableState {
	return db.ensureTenant(ten)[tableName]
}

// Clone returns a deep copy of db.
func (db *ShadowDB) Clone() *ShadowDB {
	cp := &ShadowDB{
		Cluster: db.Cluster,
		State:   make(map[string]map[string]*TableState, len(db.State)),
	}
	for ten, tables := range db.State {
		tm := make(map[string]*TableState, len(tables))
		for name, ts := range tables {
			tm[name] = ts.Clone()
		}
		cp.State[ten] = tm
	}
	return cp
}

// ExtractPK extracts the primary key values of row according to t.PK.
func ExtractPK(t *TableDef, row []Value) []Value {
	pk := make([]Value, len(t.PK))
	for i, c := range t.PK {
		pk[i] = row[c]
	}
	return pk
}

// ExtractUnique extracts the column values of unique constraint u from row.
func ExtractUnique(u UniqueDef, row []Value) []Value {
	vals := make([]Value, len(u.Columns))
	for i, c := range u.Columns {
		vals[i] = row[c]
	}
	return vals
}

// CompareTuple compares two value tuples lexicographically (non-null PKs or
// nullable UNIQUE tuples with NULLs first).
func CompareTuple(a, b []Value) int {
	n := min(len(a), len(b))
	for i := range n {
		if c := CompareNullable(a[i], b[i], false, true); c != 0 {
			return c
		}
	}
	return len(a) - len(b)
}

// TuplesEqual reports whether two value tuples have identical length and values.
func TuplesEqual(a, b []Value) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !a[i].Equal(b[i]) {
			return false
		}
	}
	return true
}

// FindByPK returns the index and pointer to the row with primary key pk in
// (ten, tableName), or (-1, nil) if absent.
func (db *ShadowDB) FindByPK(ten, tableName string, pk []Value) (int, *ShadowRow) {
	t := db.Cluster.Tables[tableName]
	ts := db.Table(ten, tableName)
	for i := range ts.Rows {
		if TuplesEqual(ExtractPK(t, ts.Rows[i].Values), pk) {
			return i, &ts.Rows[i]
		}
	}
	return -1, nil
}

// InsertRow inserts a new row into (ten, tableName), assigning a monotonic
// RowID when the table has bitmap indexes, and returns the exact WriteFootprint.
func (db *ShadowDB) InsertRow(ten, tableName string, values []Value) (WriteFootprint, error) {
	t := db.Cluster.Tables[tableName]
	if len(values) != len(t.Columns) {
		return WriteFootprint{}, fmt.Errorf("insert %s: got %d values, want %d", tableName, len(values), len(t.Columns))
	}
	pk := ExtractPK(t, values)
	if idx, _ := db.FindByPK(ten, tableName, pk); idx >= 0 {
		return WriteFootprint{}, fmt.Errorf("duplicate primary key %v on %s", pk, tableName)
	}
	// Check non-NULL UNIQUE constraints.
	ts := db.Table(ten, tableName)
	for _, u := range t.Uniques {
		uVals := ExtractUnique(u, values)
		if hasAnyNull(uVals) {
			continue
		}
		for _, existing := range ts.Rows {
			if TuplesEqual(ExtractUnique(u, existing.Values), uVals) {
				return WriteFootprint{}, fmt.Errorf("unique violation on %s.%s: %v", tableName, u.Name, uVals)
			}
		}
	}
	// Assign RowID when the table has bitmap indexes.
	var rowID uint64
	if t.HasBitmapIndexes() {
		rowID = ts.NextRowID
		ts.NextRowID++
	}
	row := ShadowRow{RowID: rowID, Values: slices.Clone(values)}
	for i, v := range row.Values {
		if v.Kind == StringArray {
			row.Values[i].Elems = slices.Clone(v.Elems)
		}
	}
	if t.HasTenant {
		row.Values[t.TenantCol] = StrVal(ten)
	}
	// Check forward REF targets (note: self-REF can point to the row itself).
	ts.Rows = append(ts.Rows, row)
	slices.SortFunc(ts.Rows, func(a, b ShadowRow) int {
		return CompareTuple(ExtractPK(t, a.Values), ExtractPK(t, b.Values))
	})
	for _, col := range t.RefColumns() {
		v := row.Values[col]
		if v.Null {
			continue
		}
		target := t.Columns[col].RefTarget
		if idx, _ := db.FindByPK(ten, target, []Value{v}); idx < 0 {
			// Roll back insert.
			delIdx, _ := db.FindByPK(ten, tableName, pk)
			ts.Rows = slices.Delete(ts.Rows, delIdx, delIdx+1)
			return WriteFootprint{}, fmt.Errorf("reference violation on %s.%s -> %s(%v)", tableName, t.Columns[col].Name, target, v)
		}
	}
	return writeFootprintChange(t, ten, nil, &row), nil
}

// ApplyMutation applies m to db in place, enforcing PK/UNIQUE/REF constraints,
// and returns the exact symbolic WriteFootprint produced by m.
func (db *ShadowDB) ApplyMutation(m Mutation) (WriteFootprint, error) {
	t := db.Cluster.Tables[m.Table]
	if t == nil {
		return WriteFootprint{}, fmt.Errorf("unknown table %q", m.Table)
	}
	switch m.Kind {
	case MutInsert:
		return db.InsertRow(m.Tenant, m.Table, m.NewValues)

	case MutDelete:
		idx, existing := db.FindByPK(m.Tenant, m.Table, m.OldPK)
		if idx < 0 {
			return WriteFootprint{}, fmt.Errorf("delete %s: row %v not found", m.Table, m.OldPK)
		}
		old := existing.Clone()
		// Check incoming REF links (excluding self-reference to the deleted row itself).
		if err := db.checkIncomingRemoved(m.Tenant, t, old, nil); err != nil {
			return WriteFootprint{}, err
		}
		ts := db.Table(m.Tenant, m.Table)
		ts.Rows = slices.Delete(ts.Rows, idx, idx+1)
		return writeFootprintChange(t, m.Tenant, &old, nil), nil

	case MutUpdateUnindexed, MutUpdateIndexedCol, MutUpdateUniqueCol, MutUpdateMovePK:
		idx, existing := db.FindByPK(m.Tenant, m.Table, m.OldPK)
		if idx < 0 {
			return WriteFootprint{}, fmt.Errorf("update %s: row %v not found", m.Table, m.OldPK)
		}
		old := existing.Clone()
		next := ShadowRow{RowID: old.RowID, Values: slices.Clone(m.NewValues)}
		for i, v := range next.Values {
			if v.Kind == StringArray {
				next.Values[i].Elems = slices.Clone(v.Elems)
			}
		}
		if t.HasTenant {
			next.Values[t.TenantCol] = StrVal(m.Tenant)
		}
		oldPK := ExtractPK(t, old.Values)
		newPK := ExtractPK(t, next.Values)
		moved := !TuplesEqual(oldPK, newPK)
		if moved {
			if dupIdx, _ := db.FindByPK(m.Tenant, m.Table, newPK); dupIdx >= 0 {
				return WriteFootprint{}, fmt.Errorf("update %s: target PK %v already exists", m.Table, newPK)
			}
		}
		ts := db.Table(m.Tenant, m.Table)
		for _, u := range t.Uniques {
			uVals := ExtractUnique(u, next.Values)
			if hasAnyNull(uVals) {
				continue
			}
			for i, r := range ts.Rows {
				if i == idx {
					continue
				}
				if TuplesEqual(ExtractUnique(u, r.Values), uVals) {
					return WriteFootprint{}, fmt.Errorf("unique violation on %s.%s: %v", m.Table, u.Name, uVals)
				}
			}
		}
		// Tentatively update row so self-REF checks see the post-update state.
		saved := ts.Rows[idx]
		ts.Rows[idx] = next
		if moved {
			slices.SortFunc(ts.Rows, func(a, b ShadowRow) int {
				return CompareTuple(ExtractPK(t, a.Values), ExtractPK(t, b.Values))
			})
		}
		// Check forward REFs.
		for _, col := range t.RefColumns() {
			v := next.Values[col]
			if v.Null || v.Equal(old.Values[col]) {
				continue
			}
			target := t.Columns[col].RefTarget
			if fIdx, _ := db.FindByPK(m.Tenant, target, []Value{v}); fIdx < 0 {
				// Restore on error.
				curIdx, _ := db.FindByPK(m.Tenant, m.Table, newPK)
				ts.Rows[curIdx] = saved
				if moved {
					slices.SortFunc(ts.Rows, func(a, b ShadowRow) int {
						return CompareTuple(ExtractPK(t, a.Values), ExtractPK(t, b.Values))
					})
				}
				return WriteFootprint{}, fmt.Errorf("reference violation on %s.%s -> %s(%v)", m.Table, t.Columns[col].Name, target, v)
			}
		}
		// Check incoming REFs when PK moved.
		if moved {
			if err := db.checkIncomingRemoved(m.Tenant, t, old, &next); err != nil {
				curIdx, _ := db.FindByPK(m.Tenant, m.Table, newPK)
				ts.Rows[curIdx] = saved
				slices.SortFunc(ts.Rows, func(a, b ShadowRow) int {
					return CompareTuple(ExtractPK(t, a.Values), ExtractPK(t, b.Values))
				})
				return WriteFootprint{}, err
			}
		}
		return writeFootprintChange(t, m.Tenant, &old, &next), nil

	case MutTruncateTable:
		var fp WriteFootprint
		tables := []string{m.Table}
		if m.Table == "p" {
			// Must truncate dependent tables first in the same transaction.
			tables = []string{"c_ref", "c_lead", "p"}
		}
		for _, tn := range tables {
			ts := db.Table(m.Tenant, tn)
			ts.Rows = nil // NextRowID preserved across TRUNCATE TABLE!
			fp.Ranges = append(fp.Ranges, WriteRange{Tenant: m.Tenant, Table: tn})
		}
		return fp, nil

	default:
		return WriteFootprint{}, fmt.Errorf("unknown mutation kind %v", m.Kind)
	}
}

func (db *ShadowDB) checkIncomingRemoved(ten string, t *TableDef, old ShadowRow, replacement *ShadowRow) error {
	if len(t.Incoming) == 0 {
		return nil
	}
	oldKeyVal := old.Values[t.PK[0]]
	for _, in := range t.Incoming {
		childState := db.Table(ten, in.Table)
		for _, row := range childState.Rows {
			if in.Table == t.Name && replacement == nil && row.RowID == old.RowID && TuplesEqual(ExtractPK(t, row.Values), ExtractPK(t, old.Values)) {
				continue
			}
			if !row.Values[in.ColPos].Null && row.Values[in.ColPos].Equal(oldKeyVal) {
				return fmt.Errorf("dependents exist: %s.%s points to %s(%v)", in.Table, in.ColName, t.Name, oldKeyVal)
			}
		}
	}
	return nil
}

func hasAnyNull(vs []Value) bool {
	for _, v := range vs {
		if v.Null {
			return true
		}
	}
	return false
}

// writeFootprintChange computes the EXACT physical KV write-set for a row
// insertion (old == nil), deletion (next == nil), or same-tenant update (both
// non-nil, including PK-move with RowID reuse and zero unchanged bitmap writes).
func writeFootprintChange(t *TableDef, ten string, old, next *ShadowRow) WriteFootprint {
	var fp WriteFootprint
	add := func(wk WriteKey) { fp.Keys = append(fp.Keys, wk) }

	switch {
	case old == nil && next != nil:
		pk := ExtractPK(t, next.Values)
		add(WriteKey{Tenant: ten, Table: t.Name, Kind: KSRow, PK: pk})
		if t.HasBitmapIndexes() {
			add(WriteKey{Tenant: ten, Table: t.Name, Kind: KSRowIDMap, RowID: next.RowID})
			for _, ix := range t.Indexes {
				for _, fv := range bitmapForwardValues(next.Values[ix.Col], ix.IsArray) {
					add(WriteKey{Tenant: ten, Table: t.Name, Kind: KSBitmapFwd, IndexName: ix.Name, BitmapVal: fv, RowID: next.RowID})
				}
				add(WriteKey{Tenant: ten, Table: t.Name, Kind: KSBitmapRev, IndexName: ix.Name, RowID: next.RowID})
			}
		}
		for _, u := range t.Uniques {
			add(WriteKey{Tenant: ten, Table: t.Name, Kind: KSUnique, IndexName: u.Name, UniqueVals: ExtractUnique(u, next.Values), PK: pk})
		}

	case old != nil && next == nil:
		pk := ExtractPK(t, old.Values)
		add(WriteKey{Tenant: ten, Table: t.Name, Kind: KSRow, PK: pk})
		if t.HasBitmapIndexes() {
			add(WriteKey{Tenant: ten, Table: t.Name, Kind: KSRowIDMap, RowID: old.RowID})
			for _, ix := range t.Indexes {
				for _, fv := range bitmapForwardValues(old.Values[ix.Col], ix.IsArray) {
					add(WriteKey{Tenant: ten, Table: t.Name, Kind: KSBitmapFwd, IndexName: ix.Name, BitmapVal: fv, RowID: old.RowID})
				}
				add(WriteKey{Tenant: ten, Table: t.Name, Kind: KSBitmapRev, IndexName: ix.Name, RowID: old.RowID})
			}
		}
		for _, u := range t.Uniques {
			add(WriteKey{Tenant: ten, Table: t.Name, Kind: KSUnique, IndexName: u.Name, UniqueVals: ExtractUnique(u, old.Values), PK: pk})
		}

	case old != nil && next != nil:
		oldPK := ExtractPK(t, old.Values)
		newPK := ExtractPK(t, next.Values)
		moved := !TuplesEqual(oldPK, newPK)
		add(WriteKey{Tenant: ten, Table: t.Name, Kind: KSRow, PK: oldPK})
		if moved {
			add(WriteKey{Tenant: ten, Table: t.Name, Kind: KSRow, PK: newPK})
		}
		if t.HasBitmapIndexes() {
			// Same-tenant UPDATE writes row_id_map ONLY when PK moves; RowID is reused.
			if moved {
				add(WriteKey{Tenant: ten, Table: t.Name, Kind: KSRowIDMap, RowID: old.RowID})
			}
			// Bitmap 0x00 and 0x01 are written ONLY for columns whose encoded value changed.
			for _, ix := range t.Indexes {
				ov, nv := old.Values[ix.Col], next.Values[ix.Col]
				if ov.Equal(nv) {
					continue
				}
				if ix.IsArray {
					for _, elem := range ChangedArrayElems(ov, nv) {
						add(WriteKey{Tenant: ten, Table: t.Name, Kind: KSBitmapFwd, IndexName: ix.Name, BitmapVal: StrVal(elem), RowID: old.RowID})
					}
				} else {
					add(WriteKey{Tenant: ten, Table: t.Name, Kind: KSBitmapFwd, IndexName: ix.Name, BitmapVal: ov, RowID: old.RowID})
					add(WriteKey{Tenant: ten, Table: t.Name, Kind: KSBitmapFwd, IndexName: ix.Name, BitmapVal: nv, RowID: old.RowID})
				}
				add(WriteKey{Tenant: ten, Table: t.Name, Kind: KSBitmapRev, IndexName: ix.Name, RowID: old.RowID})
			}
		}
		// UNIQUE entry key is (unique_cols, PK): any column change OR PK move
		// removes the old entry and inserts the new entry.
		for _, u := range t.Uniques {
			oVals := ExtractUnique(u, old.Values)
			nVals := ExtractUnique(u, next.Values)
			if moved || !TuplesEqual(oVals, nVals) {
				add(WriteKey{Tenant: ten, Table: t.Name, Kind: KSUnique, IndexName: u.Name, UniqueVals: oVals, PK: oldPK})
				add(WriteKey{Tenant: ten, Table: t.Name, Kind: KSUnique, IndexName: u.Name, UniqueVals: nVals, PK: newPK})
			}
		}
	}
	return fp
}

// bitmapForwardValues returns the forward 0x00 values written for v.
// Empty Array(STRING) writes zero 0x00 entries; NULL writes NullVal.
func bitmapForwardValues(v Value, isArray bool) []Value {
	if !isArray {
		return []Value{v}
	}
	if v.Null {
		return []Value{v}
	}
	elems := DistinctElems(v)
	out := make([]Value, len(elems))
	for i, s := range elems {
		out[i] = StrVal(s)
	}
	return out
}

// BuildUpdateSQL builds an UPDATE statement changing the columns in setCols of
// row (identified by oldPK) to the values in newVals.
func BuildUpdateSQL(t *TableDef, oldPK []Value, setCols []int, newVals []Value) string {
	sets := make([]string, len(setCols))
	for i, col := range setCols {
		sets[i] = t.Columns[col].Name + " = " + newVals[col].SQL()
	}
	conds := make([]string, len(t.PK))
	for i, col := range t.PK {
		conds[i] = t.Columns[col].Name + " = " + oldPK[i].SQL()
	}
	return "UPDATE " + t.Name + " SET " + strings.Join(sets, ", ") + " WHERE " + strings.Join(conds, " AND ")
}

// BuildDeleteSQL builds a DELETE statement removing the row identified by pk.
func BuildDeleteSQL(t *TableDef, pk []Value) string {
	conds := make([]string, len(t.PK))
	for i, col := range t.PK {
		conds[i] = t.Columns[col].Name + " = " + pk[i].SQL()
	}
	return "DELETE FROM " + t.Name + " WHERE " + strings.Join(conds, " AND ")
}

// BuildTruncateSQLs builds the TRUNCATE TABLE statement list for tableName.
// Truncating parent p truncates dependent tables c_ref and c_lead first.
func BuildTruncateSQLs(tableName string) []string {
	if tableName == "p" {
		return []string{"TRUNCATE TABLE c_ref", "TRUNCATE TABLE c_lead", "TRUNCATE TABLE p"}
	}
	return []string{"TRUNCATE TABLE " + tableName}
}

// CompareDBStates reports the first difference between two ShadowDB snapshots
// for the target tenant (and all seeded tenants), or "" if identical.
func CompareDBStates(got, want *ShadowDB) string {
	for _, ten := range want.Cluster.AllTenants() {
		for _, name := range want.Cluster.TableOrder {
			if name == "log" {
				continue
			}
			t := want.Cluster.Tables[name]
			gRows := got.Table(ten, name).Rows
			wRows := want.Table(ten, name).Rows
			if len(gRows) != len(wRows) {
				return fmt.Sprintf("tenant %q table %s: got %d rows, want %d rows", ten, name, len(gRows), len(wRows))
			}
			for i := range wRows {
				if !TuplesEqual(gRows[i].Values, wRows[i].Values) {
					return fmt.Sprintf("tenant %q table %s row %d (PK %v): got %v, want %v",
						ten, name, i, ExtractPK(t, wRows[i].Values), gRows[i].Values, wRows[i].Values)
				}
			}
		}
	}
	return ""
}
