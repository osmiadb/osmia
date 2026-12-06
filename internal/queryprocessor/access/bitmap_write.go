package access

import (
	"bytes"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// BitmapTxn extends ReverseTxn with internal row ID allocation and forward
// bitmap chunk bit mutations used by single-column bitmap indexes.
type BitmapTxn interface {
	ReverseTxn
	// SetBitmapBit buffers setting bit offset (0..4095) in the 4,096-bit
	// forward bitmap chunk at chunkKey.
	SetBitmapBit(chunkKey []byte, offset uint16) error
	// ClearBitmapBit buffers clearing bit offset (0..4095) in the 4,096-bit
	// forward bitmap chunk at chunkKey.
	ClearBitmapBit(chunkKey []byte, offset uint16) error
	// TakeRowID allocates the next monotonic uint64 row ID (1..math.MaxUint64)
	// for tableID and ten, failing with VALUE_OUT_OF_RANGE past math.MaxUint64.
	TakeRowID(tableID catalog.ObjectID, ten keyspace.Tenant) (uint64, error)
}

var _ BitmapTxn = (*txn.Tx)(nil)

// HasBitmapIndexes reports whether def maintains internal row IDs and
// single-column bitmap indexes (explicit INDEX (<col>) or automatic RefKey).
func HasBitmapIndexes(def *catalog.Table) bool {
	return len(def.Indexes) > 0 || len(def.RefKeys) > 0
}

// bitmapIndexSpec describes one single-column bitmap index on a table (either
// an explicit INDEX (<col>) or an automatic REF column key).
type bitmapIndexSpec struct {
	id      uint64
	what    string
	colPos  int
	colType types.Type
	isArray bool
}

// bitmapIndexSpecs builds the bitmap index descriptors for def.
func bitmapIndexSpecs(def *catalog.Table) ([]bitmapIndexSpec, error) {
	n := len(def.Indexes) + len(def.RefKeys)
	if n == 0 {
		return nil, nil
	}
	specs := make([]bitmapIndexSpec, 0, n)
	for _, ix := range def.Indexes {
		pos, found := def.ColumnIndex(ix.Column)
		if !found {
			return nil, fmt.Errorf("bitmap index %d of the table %d references missing column ID %d", ix.ID, def.ID, ix.Column)
		}
		col := def.Columns[pos]
		specs = append(specs, bitmapIndexSpec{
			id:      uint64(ix.ID),
			what:    "the index " + col.Name,
			colPos:  pos,
			colType: col.Type,
			isArray: col.Type.Kind() == types.Array,
		})
	}
	for _, rk := range def.RefKeys {
		pos, found := def.ColumnIndex(rk.Column)
		if !found {
			return nil, fmt.Errorf("ref key %d of the table %d references missing column ID %d", rk.ID, def.ID, rk.Column)
		}
		col := def.Columns[pos]
		specs = append(specs, bitmapIndexSpec{
			id:      uint64(rk.ID),
			what:    "the key of the REF column " + col.Name,
			colPos:  pos,
			colType: col.Type,
			isArray: false,
		})
	}
	return specs, nil
}

// bitmapIndexByID finds a single-column bitmap index specification on def by
// its index or ref-key ID.
func bitmapIndexByID(def *catalog.Table, indexID uint32) (bitmapIndexSpec, error) {
	specs, err := bitmapIndexSpecs(def)
	if err != nil {
		return bitmapIndexSpec{}, err
	}
	for _, s := range specs {
		if s.id == uint64(indexID) {
			return s, nil
		}
	}
	return bitmapIndexSpec{}, fmt.Errorf("the table %d has no bitmap index with ID %d", def.ID, indexID)
}

// uniqueEntrySets builds entrySet descriptors for the UNIQUE constraints of def
// alone (excluding Indexes and RefKeys, which use single-column bitmaps).
func uniqueEntrySets(def *catalog.Table) ([]entrySet, error) {
	if len(def.Uniques) == 0 {
		return nil, nil
	}
	sets := make([]entrySet, 0, len(def.Uniques))
	for _, u := range def.Uniques {
		s, err := uniqueEntries(def, u)
		if err != nil {
			return nil, err
		}
		sets = append(sets, s)
	}
	return sets, nil
}

// bitmapEncodedValue holds the forward 0x00 value encodings (sorted distinct) and
// the reverse 0x01 payload for one column of one row.
type bitmapEncodedValue struct {
	fwdVals [][]byte
	revVal  []byte
}

var bitmapNullEncoded = []byte{0x01}

// encodeRowBitmapValue encodes the value of spec's column in row into its
// forward (0x00) value encodings and reverse (0x01) payload.
func (spec bitmapIndexSpec) encode(row []types.Value) (bitmapEncodedValue, error) {
	v := row[spec.colPos]
	if !spec.isArray {
		if v.IsNull() {
			return bitmapEncodedValue{
				fwdVals: [][]byte{bitmapNullEncoded},
				revVal:  bitmapNullEncoded,
			}, nil
		}
		kv, err := keyValue(spec.colType, v)
		if err != nil {
			return bitmapEncodedValue{}, fmt.Errorf("%s: %w", spec.what, err)
		}
		enc, err := keyspace.EncodeBitmapValue(keyspace.BitmapOf(kv))
		if err != nil {
			return bitmapEncodedValue{}, fmt.Errorf("%s: %w", spec.what, err)
		}
		return bitmapEncodedValue{
			fwdVals: [][]byte{enc},
			revVal:  enc,
		}, nil
	}

	if v.IsNull() {
		return bitmapEncodedValue{
			fwdVals: [][]byte{bitmapNullEncoded},
			revVal:  bitmapNullEncoded,
		}, nil
	}
	elems := v.Elems()
	if len(elems) == 0 {
		rev, err := keyspace.EncodeBitmapReverseArrayValues(nil)
		if err != nil {
			return bitmapEncodedValue{}, fmt.Errorf("%s: %w", spec.what, err)
		}
		return bitmapEncodedValue{fwdVals: nil, revVal: rev}, nil
	}
	elemType := spec.colType.Elem()
	kvs := make([]keyspace.Value, len(elems))
	fwd := make([][]byte, len(elems))
	for i, e := range elems {
		kv, err := keyValue(elemType, e)
		if err != nil {
			return bitmapEncodedValue{}, fmt.Errorf("%s: %w", spec.what, err)
		}
		kvs[i] = kv
		enc, err := keyspace.EncodeBitmapValue(keyspace.BitmapOf(kv))
		if err != nil {
			return bitmapEncodedValue{}, fmt.Errorf("%s: %w", spec.what, err)
		}
		fwd[i] = enc
	}
	slices.SortFunc(fwd, bytes.Compare)
	fwd = slices.CompactFunc(fwd, bytes.Equal)
	rev, err := keyspace.EncodeBitmapReverseArrayValues(kvs)
	if err != nil {
		return bitmapEncodedValue{}, fmt.Errorf("%s: %w", spec.what, err)
	}
	return bitmapEncodedValue{fwdVals: fwd, revVal: rev}, nil
}

// diffSortedBytes returns elements of a not present in b. Both slices must be
// strictly ascending and deduplicated.
func diffSortedBytes(a, b [][]byte) [][]byte {
	var out [][]byte
	j := 0
	for _, x := range a {
		for j < len(b) && bytes.Compare(b[j], x) < 0 {
			j++
		}
		if j < len(b) && bytes.Equal(b[j], x) {
			continue
		}
		out = append(out, x)
	}
	return out
}

func checkBitmapKeySize(t Table, what string, key []byte, which string) error {
	if len(key) <= keyMaxBytes {
		return nil
	}
	//msgcheck:allow the message holds the names of an index and a table, and sizes, which the rule allows; which is built from constants and numbers
	return dberr.New(reasons.InvalidValue, fmt.Sprintf("%s of the table %s has an entry of %d bytes for %s, more than the limit of %d bytes of a key", what, t.Name, len(key), which, keyMaxBytes))
}

// BitmapReverseKV is one 0x01 reverse bitmap entry (row_id -> encoded value).
type BitmapReverseKV struct {
	Key   []byte
	Value []byte
}

// BitmapRowEntries holds the single-column bitmap index contributions of one
// row with its assigned rowID: its row_id_map key and primary-key payload, its
// forward (0x00) chunk keys, and its reverse (0x01) key-value pairs.
type BitmapRowEntries struct {
	RowIDMapKey []byte
	PKBytes     []byte
	ForwardKeys [][]byte
	Reverse     []BitmapReverseKV
}

// BitmapRowEntries returns the single-column bitmap index contributions of the
// row with values and assigned rowID. When the table has no bitmap indexes, it
// returns a zero BitmapRowEntries.
func (t Table) BitmapRowEntries(values []types.Value, rowID uint64) (BitmapRowEntries, error) {
	if !HasBitmapIndexes(t.Def) {
		return BitmapRowEntries{}, nil
	}
	specs, err := bitmapIndexSpecs(t.Def)
	if err != nil {
		return BitmapRowEntries{}, err
	}
	rowKey, _, err := t.EncodeRow(values)
	if err != nil {
		return BitmapRowEntries{}, err
	}
	_, kt, pkBytes, err := keyspace.DecodeTableRowPrefix(rowKey, t.Def.HasTenant())
	if err != nil {
		return BitmapRowEntries{}, err
	}
	tableID := uint64(t.Def.ID)
	mapKey, err := keyspace.RowIdMapKey(tableID, kt, rowID)
	if err != nil {
		return BitmapRowEntries{}, err
	}
	out := BitmapRowEntries{
		RowIDMapKey: mapKey,
		PKBytes:     pkBytes,
	}
	chunkID := keyspace.BitmapChunkID(rowID)
	for _, spec := range specs {
		enc, err := spec.encode(values)
		if err != nil {
			return BitmapRowEntries{}, err
		}
		for _, fwdVal := range enc.fwdVals {
			fk, err := keyspace.BitmapForwardKeyEncoded(tableID, spec.id, kt, fwdVal, chunkID)
			if err != nil {
				return BitmapRowEntries{}, err
			}
			out.ForwardKeys = append(out.ForwardKeys, fk)
		}
		rk, err := keyspace.BitmapReverseKey(tableID, spec.id, kt, rowID)
		if err != nil {
			return BitmapRowEntries{}, err
		}
		out.Reverse = append(out.Reverse, BitmapReverseKV{Key: rk, Value: enc.revVal})
	}
	return out, nil
}

func rowKeyTenantAndPK(def *catalog.Table, row *Row) (keyspace.Tenant, []byte, error) {
	_, kt, pkBytes, err := keyspace.DecodeTableRowPrefix(row.key, def.HasTenant())
	if err != nil {
		return keyspace.Tenant{}, nil, err
	}
	return kt, pkBytes, nil
}

// ApplyBitmap writes changes to t using single-column bitmap indexes and
// internal row IDs when HasBitmapIndexes(t.Def) is true, and writes only
// table_row (plus unique_entry when present) with zero row ID overhead when
// HasBitmapIndexes(t.Def) is false.
func ApplyBitmap(tx BitmapTxn, acct *account.Statement, t *Table, of string, changes ...Change) error {
	return Apply(tx, acct, t, of, changes...)
}

// ApplyBitmap writes changes to t as ApplyBitmap does, deferring REF link
// checks until FinishBitmap.
func (c *Checks) ApplyBitmap(tx BitmapTxn, acct *account.Statement, t *Table, of string, changes ...Change) error {
	return c.Apply(tx, acct, t, of, changes...)
}

// FinishBitmap runs deferred REF link checks using single-column bitmap 0x00
// scans for incoming RefKeys and table_row prefix scans when the primary key
// leads with the REF column.
func (c *Checks) FinishBitmap(tx BitmapTxn, acct *account.Statement) error {
	return c.Finish(tx, acct)
}

func bitmapLinkSpan(in Incoming, id tenant.ID, v types.Value) (keyspace.Span, error) {
	def := in.Def
	col := def.Columns[in.Column]
	kt := keyspace.NoTenant()
	if def.HasTenant() {
		var err error
		if kt, err = keyTenant(def, id); err != nil {
			return keyspace.Span{}, err
		}
	}
	kv, err := keyValue(col.Type, v)
	if err != nil {
		return keyspace.Span{}, fmt.Errorf("the value of the link %q of the table %d: %w", col.Name, def.ID, err)
	}
	if def.KeyLeads(col.ID) {
		return keyspace.TableRowValuesSpan(uint64(def.ID), kt, []keyspace.Value{kv})
	}
	k, found := def.RefKeyOf(col.ID)
	if !found {
		return keyspace.Span{}, fmt.Errorf("the link %q of the table %d has no key", col.Name, def.ID)
	}
	return keyspace.BitmapForwardValueSpan(uint64(def.ID), uint64(k.ID), kt, keyspace.BitmapOf(kv))
}

type preparedChange struct {
	oldKt   keyspace.Tenant
	newKt   keyspace.Tenant
	newPK   []byte
	oldEnc  []bitmapEncodedValue
	newEnc  []bitmapEncodedValue
	sameTen bool
}

func applyBitmap(tx BitmapTxn, acct *account.Statement, t *Table, of string, specs []bitmapIndexSpec, uniqueSets []entrySet, changes []Change) error {
	tableID := uint64(t.Def.ID)
	keepOnUpdate := testport.Enabled && testport.Defect(defectEntryKeptOnUpdate)

	prep := make([]preparedChange, len(changes))
	for i, ch := range changes {
		var pc preparedChange
		if ch.Old != nil {
			if ch.Old.rowID == 0 {
				return fmt.Errorf("change a row of bitmap-indexed table %d: old row has no row ID", t.Def.ID)
			}
			kt, _, err := rowKeyTenantAndPK(t.Def, ch.Old)
			if err != nil {
				return err
			}
			pc.oldKt = kt
			pc.oldEnc = make([]bitmapEncodedValue, len(specs))
			for j, spec := range specs {
				pc.oldEnc[j], err = spec.encode(ch.Old.Values)
				if err != nil {
					return err
				}
			}
		}
		if ch.New != nil {
			kt, pkBytes, err := rowKeyTenantAndPK(t.Def, ch.New)
			if err != nil {
				return err
			}
			pc.newKt = kt
			pc.newPK = pkBytes
			pc.newEnc = make([]bitmapEncodedValue, len(specs))
			for j, spec := range specs {
				pc.newEnc[j], err = spec.encode(ch.New.Values)
				if err != nil {
					return err
				}
			}
		}
		pc.sameTen = ch.Old != nil && ch.New != nil && pc.oldKt == pc.newKt
		prep[i] = pc
	}

	// Phase 1: remove deleted/moved table_rows, unique entries, and stale bitmap bits.
	for i, ch := range changes {
		pc := prep[i]
		if removed, _, _ := writes(ch); removed != nil {
			tx.DeleteRow(removed.key, (*rows)(t))
			if err := acct.Pass(len(removed.key)); err != nil {
				return err
			}
		}
		if err := removeEntries(tx, acct, *t, uniqueSets, ch); err != nil {
			return err
		}
		if ch.Old == nil {
			continue
		}
		oldID := ch.Old.rowID
		chunkID := keyspace.BitmapChunkID(oldID)
		offset := keyspace.BitmapChunkOffset(oldID)
		if ch.New == nil || !pc.sameTen {
			mapKey, err := keyspace.RowIdMapKey(tableID, pc.oldKt, oldID)
			if err != nil {
				return err
			}
			tx.Delete(mapKey)
			if err := acct.Pass(len(mapKey)); err != nil {
				return err
			}
			for j, spec := range specs {
				revKey, err := keyspace.BitmapReverseKey(tableID, spec.id, pc.oldKt, oldID)
				if err != nil {
					return err
				}
				tx.Delete(revKey)
				if err := acct.Pass(len(revKey)); err != nil {
					return err
				}
				if ch.New != nil && keepOnUpdate {
					continue
				}
				for _, encVal := range pc.oldEnc[j].fwdVals {
					fwdKey, err := keyspace.BitmapForwardKeyEncoded(tableID, spec.id, pc.oldKt, encVal, chunkID)
					if err != nil {
						return err
					}
					if err := tx.ClearBitmapBit(fwdKey, offset); err != nil {
						return err
					}
					if err := acct.Pass(len(fwdKey)); err != nil {
						return err
					}
				}
			}
			continue
		}
		// Same-tenant UPDATE: clear removed 0x00 bits only for columns whose value changed.
		if keepOnUpdate {
			continue
		}
		for j, spec := range specs {
			if bytes.Equal(pc.oldEnc[j].revVal, pc.newEnc[j].revVal) {
				continue
			}
			for _, encVal := range diffSortedBytes(pc.oldEnc[j].fwdVals, pc.newEnc[j].fwdVals) {
				fwdKey, err := keyspace.BitmapForwardKeyEncoded(tableID, spec.id, pc.oldKt, encVal, chunkID)
				if err != nil {
					return err
				}
				if err := tx.ClearBitmapBit(fwdKey, offset); err != nil {
					return err
				}
				if err := acct.Pass(len(fwdKey)); err != nil {
					return err
				}
			}
		}
	}

	// Phase 2: write inserted/updated table_rows, row_id_map, 0x00/0x01 bitmaps, and unique entries.
	written := make([][]writtenEntry, len(uniqueSets))
	for i, ch := range changes {
		pc := prep[i]
		_, put, free := writes(ch)
		if put == nil {
			continue
		}
		which := rowName(ch.N, of)
		if free {
			_, found, err := tx.Get(keyOf(*t, Key{Kind: PrimaryKey}), put.key)
			if err != nil {
				return err
			}
			if found {
				return duplicateKey(*t, which)
			}
		}
		var rowID uint64
		if ch.Old == nil || !pc.sameTen {
			var err error
			rowID, err = tx.TakeRowID(t.Def.ID, pc.newKt)
			if err != nil {
				return err
			}
		} else {
			rowID = ch.Old.rowID
		}
		put.rowID = rowID
		storedVal := prependRowID(put.value, rowID)
		tx.PutRow(put.key, storedVal, (*rows)(t))
		if err := acct.Pass(len(put.key) + len(storedVal)); err != nil {
			return err
		}

		// Write row_id_map on INSERT, tenant move, or PK change; leave untouched on same-PK UPDATE.
		if ch.Old == nil || !pc.sameTen || ch.moves() {
			mapKey, err := keyspace.RowIdMapKey(tableID, pc.newKt, rowID)
			if err != nil {
				return err
			}
			tx.Put(mapKey, bytes.Clone(pc.newPK))
			if err := acct.Pass(len(mapKey) + len(pc.newPK)); err != nil {
				return err
			}
		}

		chunkID := keyspace.BitmapChunkID(rowID)
		offset := keyspace.BitmapChunkOffset(rowID)
		for j, spec := range specs {
			var toSet [][]byte
			writeRev := false
			if ch.Old == nil || !pc.sameTen {
				toSet = pc.newEnc[j].fwdVals
				writeRev = true
			} else if !bytes.Equal(pc.oldEnc[j].revVal, pc.newEnc[j].revVal) {
				toSet = diffSortedBytes(pc.newEnc[j].fwdVals, pc.oldEnc[j].fwdVals)
				writeRev = true
			}
			for _, encVal := range toSet {
				fwdKey, err := keyspace.BitmapForwardKeyEncoded(tableID, spec.id, pc.newKt, encVal, chunkID)
				if err != nil {
					return err
				}
				if err := checkBitmapKeySize(*t, spec.what, fwdKey, which); err != nil {
					return err
				}
				if err := tx.SetBitmapBit(fwdKey, offset); err != nil {
					return err
				}
				if err := acct.Pass(len(fwdKey)); err != nil {
					return err
				}
			}
			if writeRev {
				revKey, err := keyspace.BitmapReverseKey(tableID, spec.id, pc.newKt, rowID)
				if err != nil {
					return err
				}
				tx.Put(revKey, pc.newEnc[j].revVal)
				if err := acct.Pass(len(revKey) + len(pc.newEnc[j].revVal)); err != nil {
					return err
				}
			}
		}

		if err := addEntries(tx, acct, *t, uniqueSets, ch, which, written); err != nil {
			return err
		}
	}
	return verifyEntries(tx, acct, *t, uniqueSets, written)
}
