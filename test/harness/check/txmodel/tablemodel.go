package txmodel

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// The model of SQL runs the rules of the tables on the writes of the
// statements (sqlmodel). The checks give it the numbers of the
// AUTO_INCREMENT columns that the server gave: the numbers of a committed
// entry are the values of the column in the new rows of the entry, which
// each counter gives in the order of the inserts (RecordNumbers). Elsewhere,
// the model gives a number that no row has.
//
// The entries of the indexes, of the unique constraints, and of the keys of
// the links of a row are the keys that codec.Table gives for the row. A
// statement that changes a row removes the entries of the old row that the
// new row does not have, and writes those of the new row that the old row
// does not have (writeEntries). The checks of the reads compare the rows
// that a read through an index returns with the rows of the model, so an
// entry that codec.Table derives wrongly gives other rows than the model.

// number returns the number that the AUTO_INCREMENT column at pos of t takes
// for the new row row: the next number of its counter that the committed entry
// of the batch recorded, or false, so that the model gives a number that no
// row has (sqlmodel.TxOptions.Number). It notes that the batch used the
// counter.
func (b *BatchRun) number(t *catalog.Table, pos int, row []history.Value) (history.Value, bool, error) {
	tn, _ := b.model.layout.RowTenant(t, row)
	key, err := checkcore.CounterKey(b.model.layout, t, pos, tn)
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

// unused takes back the number that number gave the AUTO_INCREMENT column at
// pos of t for the row row, which then failed (sqlmodel.TxOptions.Unused): no
// row of the entry has it, so the next row takes it again.
func (b *BatchRun) unused(t *catalog.Table, pos int, row []history.Value) {
	tn, _ := b.model.layout.RowTenant(t, row)
	key, err := checkcore.CounterKey(b.model.layout, t, pos, tn)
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

// RecordNumbers returns the numbers that the committed entry with the
// changes ch gave to the AUTO_INCREMENT columns, on the state of m before
// the entry: by the key of each counter, the values of the column in the
// rows that the entry writes or deletes and that the state does not have,
// in their order. A counter gives its numbers in order, so the order of the
// numbers is the order of the inserts. The value of a row that the entry
// deletes comes from its key, so it is known for a column of the primary
// key.
func RecordNumbers(m *Model, ch *EntryChanges) (map[string][]history.Value, error) {
	out := map[string][]history.Value{}
	add := func(t *catalog.Table, row []history.Value) error {
		for i, c := range t.Columns {
			if !c.AutoIncrement || row[i].IsNull() {
				continue
			}
			tn, _ := m.layout.RowTenant(t, row)
			key, err := checkcore.CounterKey(m.layout, t, i, tn)
			if err != nil {
				return err
			}
			out[key] = append(out[key], row[i])
		}
		return nil
	}
	for _, key := range slices.Sorted(maps.Keys(ch.Stored)) {
		r := ch.Stored[key]
		t := ch.RowTables[key]
		if _, old := m.rows[t.ID][key]; old || !slices.ContainsFunc(t.Columns, func(c catalog.Column) bool { return c.AutoIncrement }) {
			continue
		}
		if err := add(t, r.Values); err != nil {
			return nil, err
		}
	}
	for _, key := range slices.Sorted(maps.Keys(ch.DeletedRows)) {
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
	for _, key := range slices.Sorted(maps.Keys(out)) {
		ns := out[key]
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
	typed := catalog.HasMaintenanceBitmapIndexes(t) || len(t.Uniques) > 0
	encode := func(row []history.Value) ([]types.Value, []byte, error) {
		if !typed {
			// A table with row IDs and no other entry needs only the key of a row,
			// and no value of its other columns.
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
				} else if sr, ok := b.model.rows[t.ID][string(pe.oldRawKey)]; ok {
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
		// Pre-resolve old row IDs before updating b.rowIDs so multi-row PK swaps
		// read each row's pre-statement row ID.
		for i, ch := range changes {
			pe := preps[i]
			if ch.Old != nil && (ch.New == nil || !bytes.Equal(pe.oldRawKey, pe.newRawKey)) {
				delete(b.rowIDs, string(pe.oldRawKey))
				delete(b.expectedRowIDs, string(pe.oldRawKey))
			}
		}
	}
	for i, ch := range changes {
		pe := preps[i]
		oldTyped, newTyped := pe.oldTyped, pe.newTyped
		oldRawKey, newRawKey := pe.oldRawKey, pe.newRawKey
		oldU, err := uniqueKeySet(t, oldTyped, true)
		if err != nil {
			return err
		}
		nextU, err := uniqueKeySet(t, newTyped, false)
		if err != nil {
			return err
		}
		for _, k := range slices.Sorted(maps.Keys(oldU)) {
			if !nextU[k] {
				b.entries[k] = false
			}
		}
		for _, k := range slices.Sorted(maps.Keys(nextU)) {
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
		if ch.New != nil {
			if sameTen && oldRowID != 0 {
				newRowID = oldRowID
				b.expectedRowIDs[string(newRawKey)] = newRowID
			} else {
				_, kt, _, kerr := tablekey.DecodeTableRowPrefix(newRawKey, t.TenantTypeID())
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
		if ch.Old != nil && ch.New == nil && oldRowID != 0 {
			if _, existed := b.model.rows[t.ID][string(oldRawKey)]; !existed {
				isTransient = true
			}
		}
		var oldBE, newBE codec.BitmapRowEntries
		var delOnlyOld []indexBitmapEntry
		if ch.Old != nil && oldRowID != 0 {
			oldBE, delOnlyOld, err = rowIDEntries(tbl, oldTyped, oldRawKey, oldRowID, true)
			if err != nil {
				return err
			}
		}
		if ch.New != nil && newRowID != 0 {
			newBE, _, err = rowIDEntries(tbl, newTyped, newRawKey, newRowID, false)
			if err != nil {
				return err
			}
		}
		// row_id_map
		if ch.Old != nil && oldRowID != 0 && (ch.New == nil || !sameTen) {
			k := string(oldBE.RowIDMapKey)
			b.entries[k] = false
			delete(b.rowIDMapValues, k)
		}
		if ch.New != nil && newRowID != 0 && (ch.Old == nil || oldRowID == 0 || !sameTen || !bytes.Equal(oldRawKey, newRawKey)) {
			k := string(newBE.RowIDMapKey)
			b.entries[k] = true
			b.rowIDMapValues[k] = newBE.PKBytes
		}
		// 0x01 reverse entries
		if ch.Old != nil && oldRowID != 0 && (ch.New == nil || !sameTen) {
			for _, rv := range oldBE.Reverse {
				k := string(rv.Key)
				b.entries[k] = false
				delete(b.revValues, k)
			}
		}
		if ch.New != nil && newRowID != 0 && (ch.Old == nil || oldRowID == 0 || !sameTen) {
			for _, rv := range newBE.Reverse {
				k := string(rv.Key)
				b.entries[k] = true
				b.revValues[k] = rv.Value
			}
		}
		if sameTen && oldRowID != 0 && newRowID != 0 {
			for _, de := range delOnlyOld {
				k := string(de.revKey)
				b.entries[k] = false
				delete(b.revValues, k)
				off := tablekey.BitmapChunkOffset(ids.RowID(oldRowID))
				for _, fk := range de.fwdKeys {
					b.editBitmap(string(fk), off, false, isTransient)
				}
			}
			for j := range newBE.Reverse {
				oldRev := findReverseValue(oldBE.Reverse, newBE.Reverse[j].Key)
				if !bytes.Equal(oldRev, newBE.Reverse[j].Value) {
					k := string(newBE.Reverse[j].Key)
					b.entries[k] = true
					b.revValues[k] = newBE.Reverse[j].Value
				}
			}
		}
		// 0x00 forward bitmap deltas
		if ch.Old != nil && oldRowID != 0 && (ch.New == nil || !sameTen) {
			off := tablekey.BitmapChunkOffset(ids.RowID(oldRowID))
			for _, fk := range oldBE.ForwardKeys {
				b.editBitmap(string(fk), off, false, isTransient)
			}
		}
		if ch.New != nil && newRowID != 0 && (ch.Old == nil || oldRowID == 0 || !sameTen) {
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
			for _, k := range slices.Sorted(maps.Keys(oldFwd)) {
				if !newFwd[k] {
					b.editBitmap(k, off, false, isTransient)
				}
			}
			for _, k := range slices.Sorted(maps.Keys(newFwd)) {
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
// b.ch.Stored and deleted transient row_id_map entries in b.ch.Entries). It
// also reports whether that row ID was deleted before commit (transient).
func (b *BatchRun) takeNewRowID(t *catalog.Table, rawRowKey []byte) (uint64, bool) {
	if !b.newRowIDsInit[t.ID] {
		b.newRowIDsInit[t.ID] = true
		type tenantRowID struct {
			tenant string
			rowID  uint64
		}
		preExisting := map[tenantRowID]bool{}
		for _, rawKey := range slices.Sorted(maps.Keys(b.model.rows[t.ID])) {
			sr := b.model.rows[t.ID][rawKey]
			if sr.RowID == 0 {
				continue
			}
			if slices.ContainsFunc(b.ch.Ranges, func(dr logentry.TableDeleteRange) bool {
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
		for _, rawKey := range slices.Sorted(maps.Keys(b.ch.Stored)) {
			sr := b.ch.Stored[rawKey]
			if sr.RowID == 0 || b.ch.RowTables[rawKey] != t {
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
		for _, k := range slices.Sorted(maps.Keys(b.ch.Entries)) {
			written := b.ch.Entries[k]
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
		for _, tk := range slices.SortedFunc(maps.Keys(b.newRowIDs), compareTransientKey) {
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
		written, ok := b.ch.Entries[string(mapKey)]
		isTransient = ok && !written
	}
	return rid, isTransient
}

// uniqueKeySet returns the unique entry keys of the row typed of t, or none
// for a nil row. When includeDeleteOnly is false, StageDeleteOnly unique
// constraints are omitted (matching write maintenance).
func uniqueKeySet(t *catalog.Table, typed []types.Value, includeDeleteOnly bool) (map[string]bool, error) {
	out := map[string]bool{}
	if typed == nil {
		return out, nil
	}
	ks, err := codec.Table{Def: t}.UniqueKeys(typed)
	if err != nil {
		return nil, fmt.Errorf("the unique entries of a row of the table %d: %w", t.ID, err)
	}
	for i, k := range ks {
		if !includeDeleteOnly && t.Uniques[i].Stage == catalog.StageDeleteOnly {
			continue
		}
		out[string(k)] = true
	}
	return out, nil
}

type indexBitmapEntry struct {
	fwdKeys [][]byte
	revKey  []byte
}

func findReverseValue(list []codec.BitmapReverseKV, key []byte) []byte {
	for _, rv := range list {
		if bytes.Equal(rv.Key, key) {
			return rv.Value
		}
	}
	return nil
}

// rowIDEntries returns the row ID entries of the row of tbl with the key
// rawKey, the row ID rowID, and the values typed. When includeDeleteOnly is
// false, StageDeleteOnly bitmap indexes are omitted from the returned
// BitmapRowEntries.
func rowIDEntries(tbl codec.Table, typed []types.Value, rawKey []byte, rowID uint64, includeDeleteOnly bool) (codec.BitmapRowEntries, []indexBitmapEntry, error) {
	_, kt, pk, err := tablekey.DecodeTableRowPrefix(rawKey, tbl.Def.TenantTypeID())
	if err != nil {
		return codec.BitmapRowEntries{}, nil, err
	}
	mapKey, err := tablekey.RowIdMapKey(tbl.Def.ID, kt, ids.RowID(rowID))
	if err != nil {
		return codec.BitmapRowEntries{}, nil, err
	}
	if !catalog.HasMaintenanceBitmapIndexes(tbl.Def) {
		return codec.BitmapRowEntries{RowIDMapKey: mapKey, PKBytes: pk}, nil, nil
	}
	specs, err := codec.MaintenanceBitmapIndexSpecs(tbl.Def)
	if err != nil {
		return codec.BitmapRowEntries{}, nil, err
	}
	chunkID := tablekey.BitmapChunkID(ids.RowID(rowID))
	out := codec.BitmapRowEntries{RowIDMapKey: mapKey, PKBytes: pk}
	var delOnly []indexBitmapEntry
	for _, spec := range specs {
		if !includeDeleteOnly && spec.Stage == catalog.StageDeleteOnly {
			continue
		}
		enc, eerr := spec.Encode(typed)
		if eerr != nil {
			return codec.BitmapRowEntries{}, nil, eerr
		}
		revKey, rerr := tablekey.BitmapReverseKey(tbl.Def.ID, spec.ID, kt, ids.RowID(rowID))
		if rerr != nil {
			return codec.BitmapRowEntries{}, nil, rerr
		}
		var fwdKeys [][]byte
		for _, fwdVal := range enc.FwdVals {
			fk, ferr := tablekey.BitmapForwardKeyEncoded(tbl.Def.ID, spec.ID, kt, fwdVal, chunkID)
			if ferr != nil {
				return codec.BitmapRowEntries{}, nil, ferr
			}
			fwdKeys = append(fwdKeys, fk)
		}
		if spec.Stage == catalog.StageDeleteOnly {
			delOnly = append(delOnly, indexBitmapEntry{fwdKeys: fwdKeys, revKey: revKey})
			continue
		}
		out.ForwardKeys = append(out.ForwardKeys, fwdKeys...)
		out.Reverse = append(out.Reverse, codec.BitmapReverseKV{Key: revKey, Value: enc.RevVal})
	}
	return out, delOnly, nil
}

// RecordChunkNumbers returns the AUTO_INCREMENT numbers allocated by a
// BackfillColumn chunk commit for rows that previously lacked colID.
func RecordChunkNumbers(m *Model, ch *EntryChanges) (map[string][]history.Value, error) {
	out := map[string][]history.Value{}
	for _, rk := range slices.Sorted(maps.Keys(ch.Stored)) {
		t := ch.RowTables[rk]
		if t == nil {
			continue
		}
		prevRaw, hasRaw := m.rawRows[t.ID][rk]
		if !hasRaw {
			continue
		}
		fids, ferr := codec.RowFieldIDs(t.ID, prevRaw)
		if ferr != nil {
			continue
		}
		r := ch.Stored[rk]
		for i, c := range t.Columns {
			if !c.AutoIncrement || r.Values[i].IsNull() || slices.Contains(fids, c.ID) {
				continue
			}
			tn, _ := m.layout.RowTenant(t, r.Values)
			key, err := checkcore.CounterKey(m.layout, t, i, tn)
			if err != nil {
				return nil, err
			}
			out[key] = append(out[key], r.Values[i])
		}
	}
	for _, key := range slices.Sorted(maps.Keys(out)) {
		ns := out[key]
		slices.SortFunc(ns, func(a, b history.Value) int {
			c, _ := sqlmodel.CompareValues(a, b)
			return c
		})
		out[key] = ns
	}
	return out, nil
}

func (b *BatchRun) missingColumn(id catalog.ObjectID, key string, colID catalog.ColumnID) bool {
	rawKey, ok := b.model.keys[id][key]
	if !ok {
		return false
	}
	raw, ok := b.model.rawRows[id][rawKey]
	if !ok {
		return false
	}
	fids, err := codec.RowFieldIDs(id, raw)
	if err != nil {
		return false
	}
	return !slices.Contains(fids, colID)
}

func (b *BatchRun) defaultVolatile(t *catalog.Table, pos int, row []history.Value, kind types.Kind) (history.Value, bool) {
	col := t.Columns[pos]
	if col.Default == nil {
		return history.Value{}, false
	}
	expr := strings.ToLower(strings.TrimSpace(col.Default.SQL))
	if kind == types.UUID && expr != "uuidv7()" {
		return history.Value{}, false
	}
	if kind == types.Timestamp && expr != "now()" {
		return history.Value{}, false
	}
	rawKey, err := RowRawKey(t, row)
	if err != nil {
		return history.Value{}, false
	}
	sr, ok := b.ch.Stored[string(rawKey)]
	if !ok || pos >= len(sr.Values) || sr.Values[pos].IsNull() {
		return history.Value{}, false
	}
	v := sr.Values[pos]
	if kind == types.UUID {
		if v.UUID == nil {
			return history.Value{}, false
		}
		u, err := uuidvalue.Parse(*v.UUID)
		if err != nil || u[6]>>4 != 7 || u[8]>>6 != 2 {
			return history.Value{}, false
		}
		return v, true
	}
	if kind == types.Timestamp {
		if v.Timestamp == nil {
			return history.Value{}, false
		}
		ts, err := history.ParseTimestamp(*v.Timestamp)
		if err != nil {
			return history.Value{}, false
		}
		if stamp, ok := b.commitStamp.Get(); ok {
			if commit := stamp.Time(); ts.After(commit.Truncate(time.Microsecond).Add(time.Microsecond - 1)) {
				return history.Value{}, false
			}
		}
		return v, true
	}
	return history.Value{}, false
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
		iv, err := timeval.ParseUnitInterval(*v.Interval)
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
	for _, tid := range slices.Sorted(maps.Keys(m.tables)) {
		t := m.tables[tid]
		pk := t.PrimaryKey.Columns
		if !t.HasTenant() || len(pk) != 1 {
			continue
		}
		pos, ok := t.ColumnIndex(pk[0])
		if !ok || !t.Columns[pos].AutoIncrement {
			continue
		}
		tenants := map[string]map[string]bool{}
		for _, rawKey := range slices.Sorted(maps.Keys(m.rows[t.ID])) {
			r := m.rows[t.ID][rawKey]
			tn, _ := m.layout.RowTenant(t, r.Values)
			text := history.RowText([]history.Value{r.Values[pos]})
			if tenants[text] == nil {
				tenants[text] = map[string]bool{}
			}
			tenants[text][tn] = true
		}
		for _, tn := range m.tenantsOf(t) {
			key, err := checkcore.CounterKey(m.layout, t, int(pos), tn)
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
func (m *Model) tenantsOf(t *catalog.Table) []string {
	set := map[string]bool{}
	for _, rawKey := range slices.Sorted(maps.Keys(m.rows[t.ID])) {
		r := m.rows[t.ID][rawKey]
		tn, _ := m.layout.RowTenant(t, r.Values)
		set[tn] = true
	}
	return slices.Sorted(maps.Keys(set))
}

// noteExplicitAutoRaises marks the AUTO_INCREMENT counters touched by explicit
// positive writes in INSERT, DO UPDATE SET, or UPDATE statements and checks
// that the committed entry wrote each counter at or above that value.
func (b *BatchRun) noteExplicitAutoRaises(s syntax.Statement, writes []sqlmodel.Write) error {
	if len(writes) == 0 {
		return nil
	}
	hasCol := func(t *catalog.Table, names []*syntax.Ident, pos int) bool {
		return slices.ContainsFunc(names, func(n *syntax.Ident) bool { return n.Name == t.Columns[pos].Name })
	}
	hasSet := func(t *catalog.Table, set []*syntax.Assignment, pos int) bool {
		return slices.ContainsFunc(set, func(a *syntax.Assignment) bool { return a.Column.Name == t.Columns[pos].Name })
	}
	for _, w := range writes {
		if w.New == nil || w.Def == nil {
			continue
		}
		for pos, col := range w.Def.Columns {
			if !col.AutoIncrement {
				continue
			}
			written := false
			switch st := s.(type) {
			case *syntax.Insert:
				if w.Old == nil {
					written = hasCol(w.Def, st.Columns, pos)
				} else if st.OnConflict != nil && !st.OnConflict.DoNothing {
					written = hasSet(w.Def, st.OnConflict.Set, pos)
				}
			case *syntax.Update:
				written = hasSet(w.Def, st.Set, pos)
			}
			if !written {
				continue
			}
			val, ok := sqlmodel.CounterUint64(w.New[pos])
			if !ok || val == 0 {
				continue
			}
			tn, _ := b.model.layout.RowTenant(w.Def, w.New)
			key, err := checkcore.CounterKey(b.model.layout, w.Def, pos, tn)
			if err != nil {
				return err
			}
			b.counters[key] = true
			raw, ok := b.ch.Counters[key]
			if !ok {
				if slices.ContainsFunc(b.ch.Ranges, func(dr logentry.TableDeleteRange) bool {
					return (keyspace.Span{Start: dr.Lower, End: dr.Upper}).Contains([]byte(key))
				}) {
					continue
				}
				b.wrong = append(b.wrong, fmt.Sprintf("does not write the counter %x of AUTO_INCREMENT column %s after an explicit write of %d", key, col.Name, val))
				continue
			}
			highest, err := codec.DecodeCounter(raw)
			if err != nil {
				return err
			}
			if highest < val {
				b.wrong = append(b.wrong, fmt.Sprintf("writes the counter %x of AUTO_INCREMENT column %s at %d, below the explicit write of %d", key, col.Name, highest, val))
			}
		}
	}
	return nil
}
