package ttlcheck

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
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

type eventKey struct {
	targetID ids.ObjectID
	tenant   opt.Val[string]
	cols     string
	orderKey opt.Val[string]
	headers  string
}

func (c *Checker) expectedEventKey(ev sqlmodel.TTLEmittedEvent, tnOpt opt.Val[string]) (eventKey, error) {
	targetID, ok := eventTargetID(ev.Target)
	if !ok {
		return eventKey{}, fmt.Errorf("ttlcheck: unsupported ON DELETE hook target %T", ev.Target)
	}
	var cols []catalog.Column
	switch {
	case c.streams[targetID] != nil:
		cols = c.streams[targetID].Schema.Columns
	case c.queues[targetID] != nil:
		cols = c.queues[targetID].Schema.Columns
	default:
		return eventKey{}, fmt.Errorf("ttlcheck: missing event target descriptor %d", targetID)
	}
	ek := eventKey{
		targetID: targetID,
		tenant:   tnOpt,
		cols:     checkcore.EventValuesText(cols, ev.Row),
	}
	if okVal, has := ev.OrderingKey.Get(); has && !okVal.IsNull() && okVal.String != nil {
		ek.orderKey = opt.Some(*okVal.String)
	}
	hdrMap := map[string]string{}
	if hv, has := ev.Headers.Get(); has && !hv.IsNull() && hv.Map != nil {
		for _, pair := range *hv.Map {
			if pair.Key.String != nil && pair.Value.String != nil {
				hdrMap[*pair.Key.String] = *pair.Value.String
			}
		}
	}
	ek.headers = checkcore.HeadersText(hdrMap)
	return ek, nil
}

func (c *Checker) actualEventKey(targetID ids.ObjectID, ev logentry.StreamEvent) (eventKey, error) {
	var cols []catalog.Column
	switch {
	case c.streams[targetID] != nil:
		cols = c.streams[targetID].Schema.Columns
	case c.queues[targetID] != nil:
		cols = c.queues[targetID].Schema.Columns
	default:
		return eventKey{}, fmt.Errorf("ttlcheck: missing event target descriptor %d", targetID)
	}
	vals, err := checkcore.DecodeEventValues(cols, ev.Payload.Bytes())
	if err != nil {
		return eventKey{}, err
	}
	var tnRef opt.Val[string]
	if ev.HasTenant {
		tnRef = opt.Some(c.layout.Ref(ev.TenantTypeID, ev.Tenant))
	}
	var orderKey opt.Val[string]
	if ev.HasOrderingKey {
		orderKey = opt.Some(ev.OrderingKey.Raw())
	}
	ek := eventKey{
		targetID: targetID,
		tenant:   tnRef,
		cols:     checkcore.EventValuesText(cols, vals),
		orderKey: orderKey,
	}
	hdrMap := map[string]string{}
	for _, h := range ev.Headers {
		hdrMap[h.Name] = h.Value.Raw()
	}
	ek.headers = checkcore.HeadersText(hdrMap)
	return ek, nil
}

func eventTargetID(t catalog.EmitTarget) (ids.ObjectID, bool) {
	switch tg := t.(type) {
	case catalog.StreamTarget:
		return tg.ID, true
	case catalog.QueueTarget:
		return tg.ID, true
	default:
		return 0, false
	}
}

type bitmapDelta struct {
	set   []uint16
	clear []uint16
}

func (d *bitmapDelta) edit(off uint16, set bool) {
	insert := func(s []uint16, v uint16) []uint16 {
		i, found := slices.BinarySearch(s, v)
		if found {
			return s
		}
		return slices.Insert(s, i, v)
	}
	remove := func(s []uint16, v uint16) []uint16 {
		i, found := slices.BinarySearch(s, v)
		if !found {
			return s
		}
		return slices.Delete(s, i, i+1)
	}
	if set {
		d.clear = remove(d.clear, off)
		d.set = insert(d.set, off)
	} else {
		d.set = remove(d.set, off)
		d.clear = insert(d.clear, off)
	}
}

type entryDeltaAccum struct {
	uniquePuts map[string]bool
	uniqueDels map[string]bool
	rowIDDels  map[string]bool
	revPuts    map[string][]byte
	revDels    map[string]bool
	fwdDeltas  map[string]*bitmapDelta
	touched    bool
}

func newEntryDeltaAccum() *entryDeltaAccum {
	return &entryDeltaAccum{
		uniquePuts: map[string]bool{},
		uniqueDels: map[string]bool{},
		rowIDDels:  map[string]bool{},
		revPuts:    map[string][]byte{},
		revDels:    map[string]bool{},
		fwdDeltas:  map[string]*bitmapDelta{},
	}
}

func (a *entryDeltaAccum) recordFwd(key string, off uint16, set bool) {
	d := a.fwdDeltas[key]
	if d == nil {
		d = &bitmapDelta{}
		a.fwdDeltas[key] = d
	}
	d.edit(off, set)
	a.touched = true
}

func (a *entryDeltaAccum) addRowDelta(tbl *catalog.Table, rawKey []byte, oldVals []history.Value, oldRowID ids.RowID, newVals []history.Value, newRowID ids.RowID) error {
	var oldTyped, newTyped []types.Value
	var err error
	if oldVals != nil {
		oldTyped, err = typedRowForEntries(tbl, oldVals)
		if err != nil {
			return err
		}
	}
	if newVals != nil {
		newTyped, err = typedRowForEntries(tbl, newVals)
		if err != nil {
			return err
		}
	}

	oldU, err := uniqueKeys(tbl, oldTyped, true)
	if err != nil {
		return err
	}
	newU, err := uniqueKeys(tbl, newTyped, false)
	if err != nil {
		return err
	}
	for _, k := range slices.Sorted(maps.Keys(oldU)) {
		if !newU[k] {
			a.uniqueDels[k] = true
			delete(a.uniquePuts, k)
			a.touched = true
		}
	}
	for _, k := range slices.Sorted(maps.Keys(newU)) {
		if !oldU[k] {
			a.uniquePuts[k] = true
			delete(a.uniqueDels, k)
			a.touched = true
		}
	}

	if !catalog.HasRowIDs(tbl) {
		return nil
	}
	_, kt, _, err := tablekey.DecodeTableRowPrefix(rawKey, tbl.TenantTypeID())
	if err != nil {
		return err
	}
	if oldVals != nil && newVals == nil && oldRowID != 0 {
		mk, merr := tablekey.RowIdMapKey(tbl.ID, kt, oldRowID)
		if merr != nil {
			return merr
		}
		a.rowIDDels[string(mk)] = true
		a.touched = true
	}
	if !catalog.HasMaintenanceBitmapIndexes(tbl) {
		return nil
	}
	specs, err := codec.MaintenanceBitmapIndexSpecs(tbl)
	if err != nil {
		return err
	}
	oldOff := tablekey.BitmapChunkOffset(oldRowID)
	oldChunk := tablekey.BitmapChunkID(oldRowID)
	newOff := tablekey.BitmapChunkOffset(newRowID)
	newChunk := tablekey.BitmapChunkID(newRowID)
	for _, spec := range specs {
		oldFwd := map[string]bool{}
		var oldRevKey []byte
		var oldRevVal []byte
		if oldVals != nil && oldRowID != 0 {
			enc, eerr := spec.Encode(oldTyped)
			if eerr != nil {
				return eerr
			}
			oldRevKey, err = tablekey.BitmapReverseKey(tbl.ID, spec.ID, kt, oldRowID)
			if err != nil {
				return err
			}
			oldRevVal = enc.RevVal
			for _, fv := range enc.FwdVals {
				fk, ferr := tablekey.BitmapForwardKeyEncoded(tbl.ID, spec.ID, kt, fv, oldChunk)
				if ferr != nil {
					return ferr
				}
				oldFwd[string(fk)] = true
			}
		}
		newFwd := map[string]bool{}
		var newRevKey []byte
		var newRevVal []byte
		if newVals != nil && newRowID != 0 && spec.Stage != catalog.StageDeleteOnly {
			enc, eerr := spec.Encode(newTyped)
			if eerr != nil {
				return eerr
			}
			newRevKey, err = tablekey.BitmapReverseKey(tbl.ID, spec.ID, kt, newRowID)
			if err != nil {
				return err
			}
			newRevVal = enc.RevVal
			for _, fv := range enc.FwdVals {
				fk, ferr := tablekey.BitmapForwardKeyEncoded(tbl.ID, spec.ID, kt, fv, newChunk)
				if ferr != nil {
					return ferr
				}
				newFwd[string(fk)] = true
			}
		}
		switch {
		case oldRevKey != nil && newRevKey == nil:
			rk := string(oldRevKey)
			a.revDels[rk] = true
			delete(a.revPuts, rk)
			a.touched = true
		case newRevKey != nil && (oldRevKey == nil || !bytes.Equal(oldRevVal, newRevVal)):
			rk := string(newRevKey)
			a.revPuts[rk] = bytes.Clone(newRevVal)
			delete(a.revDels, rk)
			a.touched = true
		}
		for _, fk := range slices.Sorted(maps.Keys(oldFwd)) {
			if !newFwd[fk] {
				a.recordFwd(fk, oldOff, false)
			}
		}
		for _, fk := range slices.Sorted(maps.Keys(newFwd)) {
			if !oldFwd[fk] {
				a.recordFwd(fk, newOff, true)
			}
		}
	}
	return nil
}

func (c *Checker) checkEntryDeltas(f *checkcore.Findings, shard ids.ShardID, lsn logentry.LSN, st *shardKV, pe parsedTTLEntry, deltas *entryDeltaAccum) error {
	wantPuts := map[string][]byte{}
	wantDels := map[string]bool{}
	wantUniquePuts := map[string]bool{}

	for _, k := range slices.Sorted(maps.Keys(deltas.uniquePuts)) {
		wantUniquePuts[k] = true
	}
	for _, k := range slices.Sorted(maps.Keys(deltas.uniqueDels)) {
		wantDels[k] = true
	}
	for _, k := range slices.Sorted(maps.Keys(deltas.rowIDDels)) {
		wantDels[k] = true
	}
	for _, k := range slices.Sorted(maps.Keys(deltas.revPuts)) {
		wantPuts[k] = deltas.revPuts[k]
	}
	for _, k := range slices.Sorted(maps.Keys(deltas.revDels)) {
		wantDels[k] = true
	}
	for _, k := range slices.Sorted(maps.Keys(deltas.fwdDeltas)) {
		d := deltas.fwdDeltas[k]
		base := st.fwdChunks[k]
		next, err := bitmap.ApplyChunk(base, d.set, d.clear)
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
	for _, k := range slices.Sorted(maps.Keys(wantUniquePuts)) {
		if _, ok := pe.entryPuts[k]; !ok {
			addJB5("is missing unique_entry put %x", k)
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
		_, u := wantUniquePuts[k]
		_, p := wantPuts[k]
		if !u && !p {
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

func uniqueKeys(tbl *catalog.Table, typed []types.Value, includeDeleteOnly bool) (map[string]bool, error) {
	out := map[string]bool{}
	if typed == nil {
		return out, nil
	}
	ks, err := codec.Table{Def: tbl}.UniqueKeys(typed)
	if err != nil {
		return nil, err
	}
	for i, k := range ks {
		if !includeDeleteOnly && tbl.Uniques[i].Stage == catalog.StageDeleteOnly {
			continue
		}
		out[string(k)] = true
	}
	return out, nil
}

// logicalUniqueKeys returns one key per non-StageDeleteOnly UNIQUE constraint
// whose constrained columns are all non-NULL, omitting the row primary key so
// distinct rows carrying the same tuple collide.
func logicalUniqueKeys(tbl *catalog.Table, kt keyspace.Tenant, typed []types.Value) ([]string, error) {
	if typed == nil || len(tbl.Uniques) == 0 {
		return nil, nil
	}
	var out []string
	for _, u := range tbl.Uniques {
		if u.Stage == catalog.StageDeleteOnly {
			continue
		}
		vals := make([]tablekey.EntryValue, len(u.Columns))
		hasNull := false
		for i, cid := range u.Columns {
			col, err := codec.EntryColumnOf(tbl, cid)
			if err != nil {
				return nil, fmt.Errorf("unique constraint %q of table %d: %w", u.Name, tbl.ID, err)
			}
			v := typed[col.Pos]
			if v.IsNull() {
				hasNull = true
				break
			}
			kv, err := codec.KeyValue(col.Typ, v)
			if err != nil {
				return nil, fmt.Errorf("unique constraint %q of table %d: %w", u.Name, tbl.ID, err)
			}
			vals[i] = tablekey.EntryOf(kv, false)
		}
		if hasNull {
			continue
		}
		k, err := tablekey.UniqueEntryKey(tbl.ID, u.ID, kt, vals, nil)
		if err != nil {
			return nil, err
		}
		out = append(out, string(k))
	}
	return out, nil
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
