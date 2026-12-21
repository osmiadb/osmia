package txmodel

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// number returns the number that the AUTO_INCREMENT column at pos of t takes
// for the new row row: the next number of its counter that the committed entry
// of the batch recorded, or false, so that the model gives a number that no
// row has (sqlmodel.TxOptions.Number). It notes that the batch used the
// counter.
func (b *BatchRun) number(t *catalog.Table, pos int, row []history.Value) (history.Value, bool, error) {
	tn, _ := sqlmodel.RowTenant(t, row)
	key, err := checkcore.CounterKey(t, pos, tn)
	if err != nil {
		return history.Value{}, false, err
	}
	b.Counters[key] = true
	if ns := b.Numbers[key]; len(ns) > 0 {
		b.Numbers[key] = ns[1:]
		return ns[0], true, nil
	}
	return history.Value{}, false, nil
}

// unused takes back the number that number gave the AUTO_INCREMENT column at
// pos of t for the row row, which then failed (sqlmodel.TxOptions.Unused): no
// row of the entry has it, so the next row takes it again.
func (b *BatchRun) unused(t *catalog.Table, pos int, row []history.Value) {
	tn, _ := sqlmodel.RowTenant(t, row)
	key, err := checkcore.CounterKey(t, pos, tn)
	if err != nil {
		b.Wrong = append(b.Wrong, fmt.Sprintf("has a row of the table %d whose counter has no key: %v", t.ID, err))
		return
	}
	v := row[pos]
	if slices.ContainsFunc(b.Recorded[key], func(n history.Value) bool {
		return history.RowText([]history.Value{n}) == history.RowText([]history.Value{v})
	}) {
		b.Numbers[key] = append([]history.Value{v}, b.Numbers[key]...)
	}
}

// RecordNumbers returns the numbers that the committed entry with the changes
// ch gave to the AUTO_INCREMENT columns, on the state of m before the entry.
func RecordNumbers(m *Model, ch *EntryChanges) (map[string][]history.Value, error) {
	out := map[string][]history.Value{}
	add := func(t *catalog.Table, row []history.Value) error {
		for i, c := range t.Columns {
			if !c.AutoIncrement || row[i].IsNull() {
				continue
			}
			tn, _ := sqlmodel.RowTenant(t, row)
			key, err := checkcore.CounterKey(t, i, tn)
			if err != nil {
				return err
			}
			out[key] = append(out[key], row[i])
		}
		return nil
	}
	for key, r := range ch.Stored {
		t := ch.RowTables[key]
		if _, old := m.rows[t.ID][key]; old || !slices.ContainsFunc(t.Columns, func(c catalog.Column) bool { return c.AutoIncrement }) {
			continue
		}
		if err := add(t, r.Values); err != nil {
			return nil, err
		}
	}
	for key := range ch.DeletedRows {
		id, err := checkcore.RowTable([]byte(key))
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

// keyRow returns a row of t with the values of the key of the row whose key is
// key, and NULL in the other columns.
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
	r, err := DecodeRow(&k, key, nil)
	if err != nil {
		return nil, err
	}
	row := make([]history.Value, len(t.Columns))
	for i := range row {
		row[i] = history.NullValue()
	}
	for j, i := range at {
		row[i] = r.Values[j]
	}
	return row, nil
}

// writeEntries notes the writes of unique entries, 0x01 reverse bitmap
// entries, row_id_map entries, and 0x00 forward bitmap deltas for changes of
// rows of t.
func (b *BatchRun) writeEntries(t *catalog.Table, changes []RowChange) error {
	hasRowIDs := catalog.HasRowIDs(t)
	tbl := codec.Table{Def: t}
	type preparedEntry struct {
		oldTyped, newTyped   []types.Value
		oldRawKey, newRawKey []byte
		oldRowID             uint64
		sameTen              bool
	}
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
		if ch.Old != nil {
			if pe.oldTyped, pe.oldRawKey, err = encode(ch.Old); err != nil {
				return err
			}
			if hasRowIDs {
				if id, ok := b.rowIDs[string(pe.oldRawKey)]; ok {
					pe.oldRowID = id
				} else if sr, ok := b.M.rows[t.ID][string(pe.oldRawKey)]; ok {
					pe.oldRowID = sr.RowID
				}
			}
		}
		if ch.New != nil {
			if pe.newTyped, pe.newRawKey, err = encode(ch.New); err != nil {
				return err
			}
		}
		pe.sameTen = ch.Old != nil && ch.New != nil
		if pe.sameTen && t.HasTenant() {
			_, oldKt, _, oerr := tablekey.DecodeTableRowPrefix(pe.oldRawKey, t.TenantTypeID())
			_, newKt, _, nerr := tablekey.DecodeTableRowPrefix(pe.newRawKey, t.TenantTypeID())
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
			if ch.Old != nil && (ch.New == nil || !bytes.Equal(pe.oldRawKey, pe.newRawKey)) {
				delete(b.rowIDs, string(pe.oldRawKey))
				delete(b.ExpectedRowIDs, string(pe.oldRawKey))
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
				b.Entries[k] = false
			}
		}
		for k := range nextU {
			if !oldU[k] {
				b.Entries[k] = true
			}
		}
		if !hasRowIDs {
			continue
		}
		oldRowID := pe.oldRowID
		sameTen := pe.sameTen
		var newRowID uint64
		var isTransient bool
		if ch.New != nil {
			if sameTen {
				newRowID = oldRowID
				if newRowID != 0 {
					b.ExpectedRowIDs[string(newRawKey)] = newRowID
				}
			} else {
				_, kt, _, kerr := tablekey.DecodeTableRowPrefix(newRawKey, t.TenantTypeID())
				if kerr == nil {
					if ctrKey, cerr := tablekey.RowIdCounterKey(t.ID, kt); cerr == nil {
						b.RowIDCounters[string(ctrKey)] = true
					}
				}
				newRowID, isTransient = b.takeNewRowID(t, newRawKey)
			}
			if newRowID != 0 {
				b.rowIDs[string(newRawKey)] = newRowID
			}
		}
		if ch.Old != nil && ch.New == nil && oldRowID != 0 {
			if _, existed := b.M.rows[t.ID][string(oldRawKey)]; !existed {
				isTransient = true
			}
		}
		var oldBE, newBE codec.BitmapRowEntries
		if ch.Old != nil && oldRowID != 0 {
			oldBE, err = rowIDEntries(tbl, oldTyped, oldRawKey, oldRowID)
			if err != nil {
				return err
			}
		}
		if ch.New != nil && newRowID != 0 {
			newBE, err = rowIDEntries(tbl, newTyped, newRawKey, newRowID)
			if err != nil {
				return err
			}
		}
		// row_id_map
		if ch.Old != nil && oldRowID != 0 && (ch.New == nil || !sameTen) {
			k := string(oldBE.RowIDMapKey)
			b.Entries[k] = false
			delete(b.RowIDMapValues, k)
		}
		if ch.New != nil && newRowID != 0 && (ch.Old == nil || !sameTen || !bytes.Equal(oldRawKey, newRawKey)) {
			k := string(newBE.RowIDMapKey)
			b.Entries[k] = true
			b.RowIDMapValues[k] = newBE.PKBytes
		}
		// 0x01 reverse entries
		if ch.Old != nil && oldRowID != 0 && (ch.New == nil || !sameTen) {
			for _, rv := range oldBE.Reverse {
				k := string(rv.Key)
				b.Entries[k] = false
				delete(b.RevValues, k)
			}
		}
		if ch.New != nil && newRowID != 0 && (ch.Old == nil || !sameTen) {
			for _, rv := range newBE.Reverse {
				k := string(rv.Key)
				b.Entries[k] = true
				b.RevValues[k] = rv.Value
			}
		}
		if sameTen && oldRowID != 0 && newRowID != 0 {
			for j := range oldBE.Reverse {
				if !bytes.Equal(oldBE.Reverse[j].Value, newBE.Reverse[j].Value) {
					k := string(newBE.Reverse[j].Key)
					b.Entries[k] = true
					b.RevValues[k] = newBE.Reverse[j].Value
				}
			}
		}
		// 0x00 forward bitmap deltas
		if ch.Old != nil && oldRowID != 0 && (ch.New == nil || !sameTen) {
			off := tablekey.BitmapChunkOffset(ids.RowID(oldRowID))
			for _, fk := range oldBE.ForwardKeys {
				b.EditBitmap(string(fk), off, false, isTransient)
			}
		}
		if ch.New != nil && newRowID != 0 && (ch.Old == nil || !sameTen) {
			off := tablekey.BitmapChunkOffset(ids.RowID(newRowID))
			for _, fk := range newBE.ForwardKeys {
				b.EditBitmap(string(fk), off, true, isTransient)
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
					b.EditBitmap(k, off, false, isTransient)
				}
			}
			for k := range newFwd {
				if !oldFwd[k] {
					b.EditBitmap(k, off, true, isTransient)
				}
			}
		}
	}
	return nil
}

// takeNewRowID returns the next newly allocated row ID in ascending order for
// table t and the tenant of rawRowKey.
func (b *BatchRun) takeNewRowID(t *catalog.Table, rawRowKey []byte) (uint64, bool) {
	if !b.newRowIDsInit[t.ID] {
		b.newRowIDsInit[t.ID] = true
		type tenantRowID struct {
			tenant string
			rowID  uint64
		}
		preExisting := map[tenantRowID]bool{}
		for rawKey, sr := range b.M.rows[t.ID] {
			if sr.RowID == 0 {
				continue
			}
			if slices.ContainsFunc(b.Ch.Ranges, func(dr logentry.TableDeleteRange) bool {
				return (keyspace.Span{Start: dr.Lower, End: dr.Upper}).Contains([]byte(rawKey))
			}) {
				continue
			}
			_, kt, _, err := tablekey.DecodeTableRowPrefix([]byte(rawKey), t.TenantTypeID())
			if err != nil {
				continue
			}
			tnID, _ := kt.ID()
			preExisting[tenantRowID{tenant: tnID, rowID: sr.RowID}] = true
		}
		seen := map[tenantRowID]bool{}
		for rawKey, sr := range b.Ch.Stored {
			if sr.RowID == 0 || b.Ch.RowTables[rawKey] != t {
				continue
			}
			_, kt, _, err := tablekey.DecodeTableRowPrefix([]byte(rawKey), t.TenantTypeID())
			if err != nil {
				continue
			}
			tnID, _ := kt.ID()
			tr := tenantRowID{tenant: tnID, rowID: sr.RowID}
			if preExisting[tr] || seen[tr] {
				continue
			}
			seen[tr] = true
			tk := TransientKey{Table: t.ID, Tenant: tnID}
			b.newRowIDs[tk] = append(b.newRowIDs[tk], sr.RowID)
		}
		for k, written := range b.Ch.Entries {
			if written || !bytes.HasPrefix([]byte(k), keys.RowIdMap.Tag()) {
				continue
			}
			tid, kt, rid, err := tablekey.DecodeRowIdMapKey([]byte(k), t.TenantTypeID())
			if err != nil || catalog.ObjectID(tid) != t.ID || rid == 0 {
				continue
			}
			tnID, _ := kt.ID()
			tr := tenantRowID{tenant: tnID, rowID: uint64(rid)}
			if preExisting[tr] || seen[tr] {
				continue
			}
			seen[tr] = true
			tk := TransientKey{Table: t.ID, Tenant: tnID}
			b.newRowIDs[tk] = append(b.newRowIDs[tk], uint64(rid))
		}
		for tk := range b.newRowIDs {
			slices.Sort(b.newRowIDs[tk])
		}
	}
	_, kt, _, err := tablekey.DecodeTableRowPrefix(rawRowKey, t.TenantTypeID())
	if err != nil {
		return 0, false
	}
	tnID, _ := kt.ID()
	tk := TransientKey{Table: t.ID, Tenant: tnID}
	pending := b.newRowIDs[tk]
	if len(pending) == 0 {
		return 0, false
	}
	rid := pending[0]
	b.newRowIDs[tk] = pending[1:]
	mapKey, merr := tablekey.RowIdMapKey(t.ID, kt, ids.RowID(rid))
	var isTransient bool
	if merr == nil {
		written, ok := b.Ch.Entries[string(mapKey)]
		isTransient = ok && !written
	}
	return rid, isTransient
}

func uniqueKeySet(t *catalog.Table, typed []types.Value) (map[string]bool, error) {
	out := map[string]bool{}
	if typed == nil {
		return out, nil
	}
	ks, err := codec.Table{Def: t}.UniqueKeys(typed)
	if err != nil {
		return nil, fmt.Errorf("the unique entries of a row of the table %d: %w", t.ID, err)
	}
	for _, k := range ks {
		out[string(k)] = true
	}
	return out, nil
}

func rowIDEntries(tbl codec.Table, typed []types.Value, rawKey []byte, rowID uint64) (codec.BitmapRowEntries, error) {
	if catalog.HasBitmapIndexes(tbl.Def) {
		return tbl.BitmapRowEntries(typed, ids.RowID(rowID))
	}
	_, kt, pk, err := tablekey.DecodeTableRowPrefix(rawKey, tbl.Def.TenantTypeID())
	if err != nil {
		return codec.BitmapRowEntries{}, err
	}
	mapKey, err := tablekey.RowIdMapKey(tbl.Def.ID, kt, ids.RowID(rowID))
	if err != nil {
		return codec.BitmapRowEntries{}, err
	}
	return codec.BitmapRowEntries{RowIDMapKey: mapKey, PKBytes: pk}, nil
}

// RowRawKey returns the key of the row row of t in the state, from the values
// of its primary key and of its tenant column alone.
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
	return codec.Table{Def: t, Tenant: ten}.RowKey(pk)
}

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

func typedValue(v history.Value, t types.Type) (types.Value, error) {
	if v.IsNull() {
		return types.Null(), nil
	}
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
	case types.JSON, types.Struct, types.Map, types.Nominal:
	}
	return types.Value{}, sqlmodel.NotRunForm("a value of the kind %s in a table with entries", sqlmodel.KindOf(v))
}

// EqualNumbers reports whether a row of a table with a tenant column that the
// numbers of the committed entry, by the keys of their counters, gave has the
// key of a row of another tenant on the state of m after the entry.
func EqualNumbers(m *Model, numbers map[string][]history.Value) bool {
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
			tn, _ := sqlmodel.RowTenant(t, r.Values)
			text := history.RowText([]history.Value{r.Values[pos]})
			if tenants[text] == nil {
				tenants[text] = map[string]bool{}
			}
			tenants[text][tn] = true
		}
		for _, tn := range m.tenantsOf(t) {
			key, err := checkcore.CounterKey(t, int(pos), tn)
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

func (m *Model) tenantsOf(t *catalog.Table) []string {
	set := map[string]bool{}
	for _, r := range m.rows[t.ID] {
		tn, _ := sqlmodel.RowTenant(t, r.Values)
		set[tn] = true
	}
	return slices.Sorted(maps.Keys(set))
}
