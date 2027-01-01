package ttlcheck

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

type bitmapDelta struct {
	clear []uint16
}

func (d *bitmapDelta) clearOff(off uint16) {
	i, found := slices.BinarySearch(d.clear, off)
	if found {
		return
	}
	d.clear = slices.Insert(d.clear, i, off)
}

type entryDeltaAccum struct {
	uniqueDels map[string]bool
	rowIDDels  map[string]bool
	revDels    map[string]bool
	fwdDeltas  map[string]*bitmapDelta
	touched    bool
}

func newEntryDeltaAccum() *entryDeltaAccum {
	return &entryDeltaAccum{
		uniqueDels: map[string]bool{},
		rowIDDels:  map[string]bool{},
		revDels:    map[string]bool{},
		fwdDeltas:  map[string]*bitmapDelta{},
	}
}

func (a *entryDeltaAccum) recordFwdClear(key string, off uint16) {
	d := a.fwdDeltas[key]
	if d == nil {
		d = &bitmapDelta{}
		a.fwdDeltas[key] = d
	}
	d.clearOff(off)
	a.touched = true
}

func (a *entryDeltaAccum) addRowDelete(tbl *catalog.Table, rawKey []byte, oldVals []history.Value, oldRowID ids.RowID) error {
	oldTyped, err := typedRowForEntries(tbl, oldVals)
	if err != nil {
		return err
	}
	oldU, err := codec.Table{Def: tbl}.UniqueKeys(oldTyped)
	if err != nil {
		return err
	}
	for _, k := range oldU {
		a.uniqueDels[string(k)] = true
		a.touched = true
	}

	if !catalog.HasRowIDs(tbl) || oldRowID == 0 {
		return nil
	}
	_, kt, _, err := tablekey.DecodeTableRowPrefix(rawKey, tbl.TenantTypeID())
	if err != nil {
		return err
	}
	mk, err := tablekey.RowIdMapKey(tbl.ID, kt, oldRowID)
	if err != nil {
		return err
	}
	a.rowIDDels[string(mk)] = true
	a.touched = true
	if !catalog.HasMaintenanceBitmapIndexes(tbl) {
		return nil
	}
	specs, err := codec.MaintenanceBitmapIndexSpecs(tbl)
	if err != nil {
		return err
	}
	oldOff := tablekey.BitmapChunkOffset(oldRowID)
	oldChunk := tablekey.BitmapChunkID(oldRowID)
	for _, spec := range specs {
		enc, eerr := spec.Encode(oldTyped)
		if eerr != nil {
			return eerr
		}
		oldRevKey, rerr := tablekey.BitmapReverseKey(tbl.ID, spec.ID, kt, oldRowID)
		if rerr != nil {
			return rerr
		}
		a.revDels[string(oldRevKey)] = true
		a.touched = true
		for _, fv := range enc.FwdVals {
			fk, ferr := tablekey.BitmapForwardKeyEncoded(tbl.ID, spec.ID, kt, fv, oldChunk)
			if ferr != nil {
				return ferr
			}
			a.recordFwdClear(string(fk), oldOff)
		}
	}
	return nil
}

func (c *Checker) checkEntryDeltas(f *checkcore.Findings, shard ids.ShardID, lsn logentry.LSN, st *shardKV, pe parsedTTLEntry, deltas *entryDeltaAccum) error {
	wantPuts := map[string][]byte{}
	wantDels := map[string]bool{}

	for _, k := range slices.Sorted(maps.Keys(deltas.uniqueDels)) {
		wantDels[k] = true
	}
	for _, k := range slices.Sorted(maps.Keys(deltas.rowIDDels)) {
		wantDels[k] = true
	}
	for _, k := range slices.Sorted(maps.Keys(deltas.revDels)) {
		wantDels[k] = true
	}
	for _, k := range slices.Sorted(maps.Keys(deltas.fwdDeltas)) {
		d := deltas.fwdDeltas[k]
		base := st.fwdChunks[k]
		next, err := bitmap.ApplyChunk(base, nil, d.clear)
		if err != nil {
			return fmt.Errorf("ttlcheck: apply bitmap chunk %x: %w", k, err)
		}
		if len(next) == 0 {
			if len(base) > 0 {
				wantDels[k] = true
			}
			continue
		}
		if !bytes.Equal(base, next) {
			wantPuts[k] = next
		}
	}

	addJB5 := func(format string, args ...any) {
		if f != nil {
			f.AddViolation("JB-5", "shard %s LSN %d TableTTLChunk "+format, append([]any{shard, lsn}, args...)...)
		}
	}
	for _, k := range slices.Sorted(maps.Keys(wantPuts)) {
		got, ok := pe.entryPuts[k]
		if !ok {
			addJB5("is missing entry put %x", k)
			continue
		}
		if !bytes.Equal(got, wantPuts[k]) {
			addJB5("entry put %x has %d bytes, want %d bytes", k, len(got), len(wantPuts[k]))
		}
	}
	for _, k := range slices.Sorted(maps.Keys(pe.entryPuts)) {
		if _, p := wantPuts[k]; !p {
			addJB5("writes unexpected entry put %x", k)
		}
	}
	for _, k := range slices.Sorted(maps.Keys(wantDels)) {
		if !pe.entryDels[k] {
			addJB5("is missing entry delete %x", k)
		}
	}
	for _, k := range slices.Sorted(maps.Keys(pe.entryDels)) {
		if !wantDels[k] {
			addJB5("deletes unexpected entry key %x", k)
		}
	}
	if deltas.touched && f != nil {
		f.RecordScene(SceneTTLIndexDeltaChecked, 1)
	}
	return nil
}

func typedRowForEntries(tbl *catalog.Table, row []history.Value) ([]types.Value, error) {
	need := make([]bool, len(tbl.Columns))
	if tbl.HasTenant() {
		if pos, ok := tbl.ColumnIndex(tbl.TenantColumn); ok {
			need[pos] = true
		}
	}
	for _, cid := range tbl.PrimaryKey.Columns {
		if pos, ok := tbl.ColumnIndex(cid); ok {
			need[pos] = true
		}
	}
	for _, ix := range tbl.Indexes {
		if pos, ok := tbl.ColumnIndex(ix.Column); ok {
			need[pos] = true
		}
	}
	for _, u := range tbl.Uniques {
		for _, cid := range u.Columns {
			if pos, ok := tbl.ColumnIndex(cid); ok {
				need[pos] = true
			}
		}
	}
	out := make([]types.Value, len(row))
	for i, v := range row {
		if !need[i] {
			out[i] = types.Null()
			continue
		}
		tv, err := typedValue(v, tbl.Columns[i].Type.ValueType())
		if err != nil {
			return nil, fmt.Errorf("column %s of table %d: %w", tbl.Columns[i].Name, tbl.ID, err)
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
			return types.Value{}, fmt.Errorf("BYTES value is not valid hex: %w", err)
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
	return types.Value{}, sqlmodel.NotRunForm("a value of kind %s in a table with entries", sqlmodel.KindOf(v))
}
