package check

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
)

// The model of SQL runs the rules of the tables on the writes of the
// statements (sqlmodel). The checks give it the numbers of the
// AUTO_INCREMENT columns that the server gave: the numbers of a committed
// entry are the values of the column in the new rows of the entry, which
// each counter gives in the order of the inserts (recordNumbers). Elsewhere,
// the model gives a number that no row has.
//
// The entries of the indexes, of the unique constraints, and of the keys of
// the links of a row are the keys that access.Table gives for the row. A
// statement that changes a row removes the entries of the old row that the
// new row does not have, and writes those of the new row that the old row
// does not have (writeEntries). The checks of the reads compare the rows
// that a read through an index returns with the rows of the model, so an
// entry that access.Table derives wrongly gives other rows than the model.

// rowChange is the change of one row by a statement: the row before it and
// the row after it, either nil for an insert or a delete.
type rowChange struct {
	old, new []history.Value
}

// CounterKey returns the key of the counter of the AUTO_INCREMENT column at
// pos of t for the tenant ref tn, or for the table when t has no tenant
// column.
func CounterKey(t *catalog.Table, pos int, tn string) (string, error) {
	kt := keyspace.NoTenant()
	if t.HasTenant() {
		kt = sqlmodel.TenantKeyspace(tn)
	}
	key, err := tablekey.AutoIncrementKey(t.ID, t.Columns[pos].ID, kt)
	return string(key), err
}

// number returns the number that the AUTO_INCREMENT column at pos of t takes
// for the new row row: the next number of its counter that the committed
// entry of the batch recorded, or false, so that the model gives a number
// that no row has (sqlmodel.TxOptions.Number). It notes that the batch used
// the counter.
func (b *batchRun) number(t *catalog.Table, pos int, row []history.Value) (history.Value, bool, error) {
	tn, _ := sqlmodel.RowTenant(t, row)
	key, err := CounterKey(t, pos, tn)
	if err != nil {
		return history.Value{}, false, err
	}
	b.counters[key] = true
	if ns := b.numbers[key]; len(ns) > 0 {
		b.numbers[key] = ns[1:]
		return ns[0], true, nil
	}
	return history.Value{}, false, nil
}

// setAutoIncrement runs the statement SET AUTO_INCREMENT s with the
// parameters params: it notes the floor that it gives the counter of its
// column for the tenant of the batch. A floor above 0 raises the counter in
// the entry of the batch, and the numbers that the batch takes after the
// statement are above it (tablecheck.go). The load gives the value in a
// parameter or a literal of digits.
func (b *batchRun) setAutoIncrement(s *syntax.SetAutoIncrement, params []history.Value) error {
	t, err := b.table(s.Table.Name.Name)
	if err != nil {
		return err
	}
	pos, ok := t.ColumnIndexByName(s.Column.Name)
	if !ok || !t.Columns[pos].AutoIncrement {
		return sqlmodel.NotRunForm("a SET AUTO_INCREMENT of a column without AUTO_INCREMENT")
	}
	var n uint64
	switch v := s.Value.(type) {
	case *syntax.Param:
		pv, given := sqlmodel.ParamOf(params, v)
		num, isNum := counterUint64(pv)
		if !given || !isNum {
			return sqlmodel.NotRunForm("a SET AUTO_INCREMENT with a value that is not a number of 0 or more")
		}
		n = num
	case *syntax.Literal:
		num, perr := strconv.ParseUint(v.Text, 10, 64)
		if v.Kind != syntax.LiteralInt || perr != nil {
			return sqlmodel.NotRunForm("a SET AUTO_INCREMENT with a literal that is not digits")
		}
		n = num
	default:
		return sqlmodel.NotRunForm("a SET AUTO_INCREMENT with the value %T", s.Value)
	}
	if n == 0 {
		return nil
	}
	key, err := CounterKey(t, pos, b.tenant)
	if err != nil {
		return err
	}
	b.counters[key] = true
	floor := n
	if rs := b.raises[key]; len(rs) > 0 {
		floor = max(floor, rs[len(rs)-1].floor)
	}
	b.raises[key] = append(b.raises[key], counterRaise{at: len(b.recorded[key]) - len(b.numbers[key]), floor: floor})
	return nil
}

// counterRaise is a SET AUTO_INCREMENT of a batch that raises a counter:
// at is the count of the numbers of the counter that the batch had taken
// when it ran, and floor the largest value that it and the statements
// before it in the batch give the counter. The numbers that the batch takes
// after it are above floor.
type counterRaise struct {
	at    int
	floor uint64
}

// unused takes back the number that number gave the AUTO_INCREMENT column at
// pos of t for the row row, which then failed (sqlmodel.TxOptions.Unused):
// no row of the entry has it, so the next row takes it again.
func (b *batchRun) unused(t *catalog.Table, pos int, row []history.Value) {
	tn, _ := sqlmodel.RowTenant(t, row)
	key, err := CounterKey(t, pos, tn)
	if err != nil {
		b.wrong = append(b.wrong, fmt.Sprintf("has a row of the table %d whose counter has no key: %v", t.ID, err))
		return
	}
	v := row[pos]
	if slices.ContainsFunc(b.recorded[key], func(n history.Value) bool {
		return history.RowText([]history.Value{n}) == history.RowText([]history.Value{v})
	}) {
		b.numbers[key] = append([]history.Value{v}, b.numbers[key]...)
	}
}

// recordNumbers returns the numbers that the committed entry with the
// changes ch gave to the AUTO_INCREMENT columns, on the state of m before
// the entry: by the key of each counter, the values of the column in the
// rows that the entry writes or deletes and that the state does not have,
// in their order. A counter gives its numbers in order, so the order of the
// numbers is the order of the inserts. The value of a row that the entry
// deletes comes from its key, so it is known for a column of the primary
// key.
func recordNumbers(m *txModel, ch *entryChanges) (map[string][]history.Value, error) {
	out := map[string][]history.Value{}
	add := func(t *catalog.Table, row []history.Value) error {
		for i, c := range t.Columns {
			if !c.AutoIncrement || row[i].IsNull() {
				continue
			}
			tn, _ := sqlmodel.RowTenant(t, row)
			key, err := CounterKey(t, i, tn)
			if err != nil {
				return err
			}
			out[key] = append(out[key], row[i])
		}
		return nil
	}
	for key, r := range ch.stored {
		t := ch.rowTables[key]
		if _, old := m.rows[t.ID][key]; old || !slices.ContainsFunc(t.Columns, func(c catalog.Column) bool { return c.AutoIncrement }) {
			continue
		}
		if err := add(t, r.values); err != nil {
			return nil, err
		}
	}
	for key := range ch.deletedRows {
		id, err := RowTable([]byte(key))
		if err != nil {
			return nil, err
		}
		t := m.tables[id]
		if t == nil || !slices.ContainsFunc(t.Columns, func(c catalog.Column) bool { return c.AutoIncrement }) {
			continue
		}
		if _, old := m.rows[t.ID][key]; old {
			continue
		}
		row, err := keyRow(t, []byte(key))
		if err != nil {
			return nil, err
		}
		if err := add(t, row); err != nil {
			return nil, err
		}
	}
	for key, ns := range out {
		slices.SortFunc(ns, func(a, b history.Value) int {
			c, _ := sqlmodel.CompareValues(a, b)
			return c
		})
		out[key] = ns
	}
	return out, nil
}

// keyRow returns a row of t with the values of the key of the row whose key
// is key, and NULL in the other columns.
func keyRow(t *catalog.Table, key []byte) ([]history.Value, error) {
	k := *t
	k.Columns = nil
	var at []int
	for i, c := range t.Columns {
		if t.HasTenant() && c.ID == t.TenantColumn || slices.Contains(t.PrimaryKey.Columns, c.ID) {
			k.Columns = append(k.Columns, c)
			at = append(at, i)
		}
	}
	r, err := decodeRow(&k, key, nil)
	if err != nil {
		return nil, err
	}
	row := make([]history.Value, len(t.Columns))
	for i := range row {
		row[i] = history.NullValue()
	}
	for j, i := range at {
		row[i] = r.values[j]
	}
	return row, nil
}

// dropped reports whether a statement of the batch dropped the table t.
func (b *batchRun) dropped(t *catalog.Table) bool {
	for name, nt := range b.names {
		if nt == nil && b.m.names[name] == t.ID {
			return true
		}
	}
	return false
}

// writeEntries notes the writes of unique entries, 0x01 reverse bitmap
// entries, row_id_map entries, and 0x00 forward bitmap deltas for changes of
// rows of t.
func (b *batchRun) writeEntries(t *catalog.Table, changes []rowChange) error {
	hasRowIDs := catalog.HasRowIDs(t)
	tbl := access.Table{Def: t}
	// Pre-resolve old row IDs before updating b.rowIDs so multi-row PK swaps
	// read each row's pre-statement row ID.
	type preparedEntry struct {
		oldTyped, newTyped   []types.Value
		oldRawKey, newRawKey []byte
		oldRowID             uint64
		sameTen              bool
	}
	// A table with row IDs and no other entry needs only the key of a row,
	// and no value of its other columns.
	typed := catalog.HasBitmapIndexes(t) || len(t.Uniques) > 0
	encode := func(row []history.Value) ([]types.Value, []byte, error) {
		if !typed {
			key, err := RowRawKey(t, row)
			return nil, key, err
		}
		values, err := typedRow(t, row)
		if err != nil {
			return nil, nil, err
		}
		key, _, err := tbl.EncodeRow(values)
		return values, key, err
	}
	preps := make([]preparedEntry, len(changes))
	for i, ch := range changes {
		var pe preparedEntry
		var err error
		if ch.old != nil {
			if pe.oldTyped, pe.oldRawKey, err = encode(ch.old); err != nil {
				return err
			}
			if hasRowIDs {
				if id, ok := b.rowIDs[string(pe.oldRawKey)]; ok {
					pe.oldRowID = id
				} else if sr, ok := b.m.rows[t.ID][string(pe.oldRawKey)]; ok {
					pe.oldRowID = sr.rowID
				}
			}
		}
		if ch.new != nil {
			if pe.newTyped, pe.newRawKey, err = encode(ch.new); err != nil {
				return err
			}
		}
		pe.sameTen = ch.old != nil && ch.new != nil
		if pe.sameTen && t.HasTenant() {
			_, oldKt, _, oerr := tablekey.DecodeTableRowPrefix(pe.oldRawKey, ids.TenantTypeID(t.TenantTypeID()))
			_, newKt, _, nerr := tablekey.DecodeTableRowPrefix(pe.newRawKey, ids.TenantTypeID(t.TenantTypeID()))
			if oerr != nil || nerr != nil {
				return errors.Join(oerr, nerr)
			}
			pe.sameTen = oldKt == newKt
		}
		preps[i] = pe
	}
	if hasRowIDs {
		for i, ch := range changes {
			pe := preps[i]
			if ch.old != nil && (ch.new == nil || !bytes.Equal(pe.oldRawKey, pe.newRawKey)) {
				delete(b.rowIDs, string(pe.oldRawKey))
				delete(b.expectedRowIDs, string(pe.oldRawKey))
			}
		}
	}
	for i, ch := range changes {
		pe := preps[i]
		oldTyped, newTyped := pe.oldTyped, pe.newTyped
		oldRawKey, newRawKey := pe.oldRawKey, pe.newRawKey
		oldU, err := uniqueKeySet(t, oldTyped)
		if err != nil {
			return err
		}
		nextU, err := uniqueKeySet(t, newTyped)
		if err != nil {
			return err
		}
		for k := range oldU {
			if !nextU[k] {
				b.entries[k] = false
			}
		}
		for k := range nextU {
			if !oldU[k] {
				b.entries[k] = true
			}
		}
		if !hasRowIDs {
			continue
		}
		oldRowID := pe.oldRowID
		sameTen := pe.sameTen
		var newRowID uint64
		var isTransient bool
		if ch.new != nil {
			if sameTen {
				newRowID = oldRowID
				if newRowID != 0 {
					b.expectedRowIDs[string(newRawKey)] = newRowID
				}
			} else {
				_, kt, _, kerr := tablekey.DecodeTableRowPrefix(newRawKey, ids.TenantTypeID(t.TenantTypeID()))
				if kerr == nil {
					if ctrKey, cerr := tablekey.RowIdCounterKey(t.ID, kt); cerr == nil {
						b.rowIDCounters[string(ctrKey)] = true
					}
				}
				newRowID, isTransient = b.takeNewRowID(t, newRawKey)
			}
			if newRowID != 0 {
				b.rowIDs[string(newRawKey)] = newRowID
			}
		}
		if ch.old != nil && ch.new == nil && oldRowID != 0 {
			if _, existed := b.m.rows[t.ID][string(oldRawKey)]; !existed {
				isTransient = true
			}
		}
		var oldBE, newBE access.BitmapRowEntries
		if ch.old != nil && oldRowID != 0 {
			oldBE, err = rowIDEntries(tbl, oldTyped, oldRawKey, oldRowID)
			if err != nil {
				return err
			}
		}
		if ch.new != nil && newRowID != 0 {
			newBE, err = rowIDEntries(tbl, newTyped, newRawKey, newRowID)
			if err != nil {
				return err
			}
		}
		// row_id_map
		if ch.old != nil && oldRowID != 0 && (ch.new == nil || !sameTen) {
			k := string(oldBE.RowIDMapKey)
			b.entries[k] = false
			delete(b.rowIDMapValues, k)
		}
		if ch.new != nil && newRowID != 0 && (ch.old == nil || !sameTen || !bytes.Equal(oldRawKey, newRawKey)) {
			k := string(newBE.RowIDMapKey)
			b.entries[k] = true
			b.rowIDMapValues[k] = newBE.PKBytes
		}
		// 0x01 reverse entries
		if ch.old != nil && oldRowID != 0 && (ch.new == nil || !sameTen) {
			for _, rv := range oldBE.Reverse {
				k := string(rv.Key)
				b.entries[k] = false
				delete(b.revValues, k)
			}
		}
		if ch.new != nil && newRowID != 0 && (ch.old == nil || !sameTen) {
			for _, rv := range newBE.Reverse {
				k := string(rv.Key)
				b.entries[k] = true
				b.revValues[k] = rv.Value
			}
		}
		if sameTen && oldRowID != 0 && newRowID != 0 {
			for j := range oldBE.Reverse {
				if !bytes.Equal(oldBE.Reverse[j].Value, newBE.Reverse[j].Value) {
					k := string(newBE.Reverse[j].Key)
					b.entries[k] = true
					b.revValues[k] = newBE.Reverse[j].Value
				}
			}
		}
		// 0x00 forward bitmap deltas
		if ch.old != nil && oldRowID != 0 && (ch.new == nil || !sameTen) {
			off := tablekey.BitmapChunkOffset(ids.RowID(oldRowID))
			for _, fk := range oldBE.ForwardKeys {
				b.editBitmap(string(fk), off, false, isTransient)
			}
		}
		if ch.new != nil && newRowID != 0 && (ch.old == nil || !sameTen) {
			off := tablekey.BitmapChunkOffset(ids.RowID(newRowID))
			for _, fk := range newBE.ForwardKeys {
				b.editBitmap(string(fk), off, true, isTransient)
			}
		}
		if sameTen && oldRowID != 0 && newRowID != 0 {
			off := tablekey.BitmapChunkOffset(ids.RowID(oldRowID))
			oldFwd := map[string]bool{}
			for _, fk := range oldBE.ForwardKeys {
				oldFwd[string(fk)] = true
			}
			newFwd := map[string]bool{}
			for _, fk := range newBE.ForwardKeys {
				newFwd[string(fk)] = true
			}
			for k := range oldFwd {
				if !newFwd[k] {
					b.editBitmap(k, off, false, isTransient)
				}
			}
			for k := range newFwd {
				if !oldFwd[k] {
					b.editBitmap(k, off, true, isTransient)
				}
			}
		}
	}
	return nil
}

// takeNewRowID returns the next newly allocated row ID in ascending order for
// table t and the tenant of rawRowKey (discovered from newly created rows in
// b.ch.stored and deleted transient row_id_map entries in b.ch.entries). It
// also reports whether that row ID was deleted before commit (transient).
func (b *batchRun) takeNewRowID(t *catalog.Table, rawRowKey []byte) (uint64, bool) {
	if !b.newRowIDsInit[t.ID] {
		b.newRowIDsInit[t.ID] = true
		type tenantRowID struct {
			tenant string
			rowID  uint64
		}
		preExisting := map[tenantRowID]bool{}
		for rawKey, sr := range b.m.rows[t.ID] {
			if sr.rowID == 0 {
				continue
			}
			if slices.ContainsFunc(b.ch.ranges, func(dr logentry.TableDeleteRange) bool {
				return (keyspace.Span{Start: dr.Lower, End: dr.Upper}).Contains([]byte(rawKey))
			}) {
				continue
			}
			_, kt, _, err := tablekey.DecodeTableRowPrefix([]byte(rawKey), ids.TenantTypeID(t.TenantTypeID()))
			if err != nil {
				continue
			}
			tnID, _ := kt.ID()
			preExisting[tenantRowID{tenant: tnID, rowID: sr.rowID}] = true
		}
		seen := map[tenantRowID]bool{}
		for rawKey, sr := range b.ch.stored {
			if sr.rowID == 0 || b.ch.rowTables[rawKey] != t {
				continue
			}
			_, kt, _, err := tablekey.DecodeTableRowPrefix([]byte(rawKey), ids.TenantTypeID(t.TenantTypeID()))
			if err != nil {
				continue
			}
			tnID, _ := kt.ID()
			tr := tenantRowID{tenant: tnID, rowID: sr.rowID}
			if preExisting[tr] || seen[tr] {
				continue
			}
			seen[tr] = true
			tk := transientKey{table: t.ID, tenant: tnID}
			b.newRowIDs[tk] = append(b.newRowIDs[tk], sr.rowID)
		}
		for k, written := range b.ch.entries {
			if written || !bytes.HasPrefix([]byte(k), keys.RowIdMap.Tag()) {
				continue
			}
			tid, kt, rid, err := tablekey.DecodeRowIdMapKey([]byte(k), ids.TenantTypeID(t.TenantTypeID()))
			if err != nil || catalog.ObjectID(tid) != t.ID || rid == 0 {
				continue
			}
			tnID, _ := kt.ID()
			tr := tenantRowID{tenant: tnID, rowID: uint64(rid)}
			if preExisting[tr] || seen[tr] {
				continue
			}
			seen[tr] = true
			tk := transientKey{table: t.ID, tenant: tnID}
			b.newRowIDs[tk] = append(b.newRowIDs[tk], uint64(rid))
		}
		for tk := range b.newRowIDs {
			slices.Sort(b.newRowIDs[tk])
		}
	}
	_, kt, _, err := tablekey.DecodeTableRowPrefix(rawRowKey, ids.TenantTypeID(t.TenantTypeID()))
	if err != nil {
		return 0, false
	}
	tnID, _ := kt.ID()
	tk := transientKey{table: t.ID, tenant: tnID}
	pending := b.newRowIDs[tk]
	if len(pending) == 0 {
		return 0, false
	}
	rid := pending[0]
	b.newRowIDs[tk] = pending[1:]
	mapKey, merr := tablekey.RowIdMapKey(t.ID, kt, ids.RowID(rid))
	var isTransient bool
	if merr == nil {
		written, ok := b.ch.entries[string(mapKey)]
		isTransient = ok && !written
	}
	return rid, isTransient
}

// uniqueKeySet returns the unique entry keys of the row typed of t, or none
// for a nil row.
func uniqueKeySet(t *catalog.Table, typed []types.Value) (map[string]bool, error) {
	out := map[string]bool{}
	if typed == nil {
		return out, nil
	}
	ks, err := access.Table{Def: t}.UniqueKeys(typed)
	if err != nil {
		return nil, fmt.Errorf("the unique entries of a row of the table %d: %w", t.ID, err)
	}
	for _, k := range ks {
		out[string(k)] = true
	}
	return out, nil
}

// rowIDEntries returns the row ID entries of the row of tbl with the key
// rawKey, the row ID rowID, and the values typed: with the entries of its
// bitmap indexes when the table has them, and otherwise its row ID map
// entry alone, which the key gives.
func rowIDEntries(tbl access.Table, typed []types.Value, rawKey []byte, rowID uint64) (access.BitmapRowEntries, error) {
	if catalog.HasBitmapIndexes(tbl.Def) {
		return tbl.BitmapRowEntries(typed, rowID)
	}
	_, kt, pk, err := tablekey.DecodeTableRowPrefix(rawKey, ids.TenantTypeID(tbl.Def.TenantTypeID()))
	if err != nil {
		return access.BitmapRowEntries{}, err
	}
	mapKey, err := tablekey.RowIdMapKey(tbl.Def.ID, kt, ids.RowID(rowID))
	if err != nil {
		return access.BitmapRowEntries{}, err
	}
	return access.BitmapRowEntries{RowIDMapKey: mapKey, PKBytes: pk}, nil
}

// RowRawKey returns the key of the row row of t in the state, from the
// values of its primary key and of its tenant column alone.
func RowRawKey(t *catalog.Table, row []history.Value) ([]byte, error) {
	typedAt := func(id catalog.ColumnID) (types.Value, error) {
		pos, ok := t.ColumnIndex(id)
		if !ok {
			return types.Value{}, fmt.Errorf("the key of the table %d has the column ID %d, which the table does not have", t.ID, id)
		}
		v, err := typedValue(row[pos], t.Columns[pos].Type.ValueType())
		if err != nil {
			return types.Value{}, fmt.Errorf("the column %s of a row of the table %d: %w", t.Columns[pos].Name, t.ID, err)
		}
		return v, nil
	}
	ten := tenant.Key{}
	if t.HasTenant() {
		v, err := typedAt(t.TenantColumn)
		if err != nil {
			return nil, err
		}
		if ten, err = tenant.Of(t.TenantTypeID(), v, "the tenant column"); err != nil {
			return nil, err
		}
	}
	pk := make([]types.Value, len(t.PrimaryKey.Columns))
	for i, id := range t.PrimaryKey.Columns {
		v, err := typedAt(id)
		if err != nil {
			return nil, err
		}
		pk[i] = v
	}
	return access.Table{Def: t, Tenant: ten}.RowKey(pk)
}

// typedRow returns the row row of t as the values of the types of its
// columns.
func typedRow(t *catalog.Table, row []history.Value) ([]types.Value, error) {
	out := make([]types.Value, len(row))
	for i, v := range row {
		tv, err := typedValue(v, t.Columns[i].Type.ValueType())
		if err != nil {
			return nil, fmt.Errorf("the column %s of a row of the table %d: %w", t.Columns[i].Name, t.ID, err)
		}
		out[i] = tv
	}
	return out, nil
}

// typedValue returns v as a value of the type t. It takes the kinds of the
// columns of the tables with entries of the load, and the scalar kinds of
// the columns of a primary key.
func typedValue(v history.Value, t types.Type) (types.Value, error) {
	if v.IsNull() {
		return types.Null(), nil
	}
	//exhaustive:ignore
	switch sqlmodel.KindOf(v) {
	case types.Bool:
		return types.BoolValue(*v.Bool), nil
	case types.Int64:
		return types.Int64Value(*v.Int64), nil
	case types.Uint64:
		return types.Uint64Value(*v.Uint64), nil
	case types.Float64:
		return types.Float64Value(*v.Float64), nil
	case types.Decimal:
		d, err := decimal.Parse(*v.Decimal)
		if err != nil {
			return types.Value{}, err
		}
		return types.DecimalValue(d), nil
	case types.Bytes:
		b, err := hex.DecodeString(*v.Bytes)
		if err != nil {
			return types.Value{}, fmt.Errorf("a BYTES is not in hexadecimal: %w", err)
		}
		return types.BytesValue(string(b)), nil
	case types.Timestamp:
		ts, err := timeval.ParseTimestamp(*v.Timestamp)
		if err != nil {
			return types.Value{}, err
		}
		return types.TimestampValue(ts), nil
	case types.Date:
		d, err := timeval.ParseDate(*v.Date)
		if err != nil {
			return types.Value{}, err
		}
		return types.DateValue(d), nil
	case types.Interval:
		iv, err := timeval.ParseInterval(*v.Interval)
		if err != nil {
			return types.Value{}, err
		}
		return types.IntervalValue(iv), nil
	case types.String:
		return types.StringValue(*v.String), nil
	case types.UUID:
		u, err := uuidvalue.Parse(*v.UUID)
		if err != nil {
			return types.Value{}, err
		}
		return types.UUIDValue(u), nil
	case types.Array:
		elems := make([]types.Value, len(*v.Array))
		elemType := t.Elem().ValueType()
		for i, e := range *v.Array {
			tv, err := typedValue(e, elemType)
			if err != nil {
				return types.Value{}, err
			}
			elems[i] = tv
		}
		return types.ArrayValue(elems), nil
	}
	return types.Value{}, sqlmodel.NotRunForm("a value of the kind %s in a table with entries", sqlmodel.KindOf(v))
}

// selfLinked reports whether the rows rows of t have a row and a row whose
// link with ENFORCED names it, in the tenant of the row.
func selfLinked(t *catalog.Table, rows [][]history.Value) bool {
	keys := map[string]bool{}
	for _, row := range rows {
		for _, lnk := range t.Links {
			if lnk.TargetTable != t.ID || !lnk.Enforced {
				continue
			}
			if key, ok, err := sqlmodel.OwnedKey(t, lnk.TargetUnique, row); err == nil && ok {
				keys[key] = true
			}
		}
	}
	for _, row := range rows {
		tn, _ := sqlmodel.RowTenant(t, row)
		for _, lnk := range t.Links {
			if lnk.TargetTable != t.ID || !lnk.Enforced {
				continue
			}
			vals := make([]history.Value, len(lnk.Columns))
			anyNull := false
			missing := false
			for i, colID := range lnk.Columns {
				pos, ok := t.ColumnIndex(colID)
				if !ok {
					missing = true
					break
				}
				if row[pos].IsNull() {
					anyNull = true
					break
				}
				vals[i] = row[pos]
			}
			if anyNull || missing {
				continue
			}
			if key, err := sqlmodel.LinkKey(t, lnk.TargetUnique, tn, vals); err == nil && keys[key] {
				if own, _, _ := sqlmodel.OwnedKey(t, lnk.TargetUnique, row); own != key {
					return true
				}
			}
		}
	}
	return false
}

// equalNumbers reports whether a row of a table with a tenant column that
// the numbers of the committed entry, by the keys of their counters, gave
// has the key of a row of another tenant on the state of m after the entry.
func equalNumbers(m *txModel, numbers map[string][]history.Value) bool {
	for _, t := range m.tables {
		pk := t.PrimaryKey.Columns
		if !t.HasTenant() || len(pk) != 1 {
			continue
		}
		pos, ok := t.ColumnIndex(pk[0])
		if !ok || !t.Columns[pos].AutoIncrement {
			continue
		}
		tenants := map[string]map[string]bool{}
		for _, r := range m.rows[t.ID] {
			tn, _ := sqlmodel.RowTenant(t, r.values)
			text := history.RowText([]history.Value{r.values[pos]})
			if tenants[text] == nil {
				tenants[text] = map[string]bool{}
			}
			tenants[text][tn] = true
		}
		for _, tn := range m.tenantsOf(t) {
			key, err := CounterKey(t, pos, tn)
			if err != nil {
				continue
			}
			for _, n := range numbers[key] {
				if len(tenants[history.RowText([]history.Value{n})]) > 1 {
					return true
				}
			}
		}
	}
	return false
}

// tenantsOf returns the tenants of the rows of t on the state of m.
func (m *txModel) tenantsOf(t *catalog.Table) []string {
	set := map[string]bool{}
	for _, r := range m.rows[t.ID] {
		tn, _ := sqlmodel.RowTenant(t, r.values)
		set[tn] = true
	}
	return slices.Sorted(maps.Keys(set))
}
