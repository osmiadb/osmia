package jobcheck

import (
	"bytes"
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func crossBucketGapStart(srcTableID ids.ObjectID, tt ids.TenantTypeID, bucket uint16, prior opt.Val[jobfmt.JobProgress]) ([]byte, error) {
	bSpan, err := tablekey.TableRowSpan(srcTableID, keyspace.BucketsForType(tt, bucket, bucket+1))
	if err != nil {
		return nil, err
	}
	p, has := prior.Get()
	if !has {
		return bSpan.Start, nil
	}
	switch c := p.Cursor.(type) {
	case jobfmt.CursorAfterTenant:
		tSpan, terr := tablekey.TableRowSpan(srcTableID, keyspace.ForTenant(tt, c.TenantID).Scope())
		if terr != nil {
			return nil, terr
		}
		return tSpan.End, nil
	case jobfmt.CursorBucketDone:
		if c.ThroughBucket >= bucket {
			dSpan, derr := tablekey.TableRowSpan(srcTableID, keyspace.BucketsForType(tt, bucket, c.ThroughBucket+1))
			if derr != nil {
				return nil, derr
			}
			return dSpan.End, nil
		}
	case jobfmt.CursorAfterRow, jobfmt.CursorNotStarted:
	}
	return bSpan.Start, nil
}

func hasAnyRowInSpan(kv map[string][]byte, lo, hi []byte) bool {
	sp := keyspace.Span{Start: lo, End: hi}
	for _, k := range slices.Sorted(maps.Keys(kv)) {
		if sp.Contains([]byte(k)) {
			return true
		}
	}
	return false
}

func (dt *dmlTracker) assertNoDataOrStreamMutations(sid ids.ShardID, fr RawFrame, jid ids.JobID, why string) {
	for _, m := range fr.Entry.Mutations {
		switch mm := m.(type) {
		case logentry.TablePut:
			if isDMLDataKey(mm.Key) {
				dt.addViolation("JB-2", "shard %s LSN %d DML job %s (%s) unexpectedly wrote key %x", sid, fr.LSN, jid, why, mm.Key)
			}
		case logentry.TableDelete:
			if isDMLDataKey(mm.Key) {
				dt.addViolation("JB-2", "shard %s LSN %d DML job %s (%s) unexpectedly deleted key %x", sid, fr.LSN, jid, why, mm.Key)
			}
		case logentry.StreamAppend:
			dt.addViolation("JB-2", "shard %s LSN %d DML job %s (%s) unexpectedly appended to stream %d", sid, fr.LSN, jid, why, mm.Stream)
		}
	}
}

func isDMLDataKey(key []byte) bool {
	return bytes.HasPrefix(key, keys.TableRow.Tag()) ||
		bytes.HasPrefix(key, keys.IndexEntry.Tag()) ||
		bytes.HasPrefix(key, keys.UniqueEntry.Tag()) ||
		bytes.HasPrefix(key, keys.RowIdMap.Tag())
}

func (dt *dmlTracker) checkDMLChunkBarriers(sid ids.ShardID, lsn logentry.LSN, jid ids.JobID, stopSeq uint64, barriers []dmlStopBarrier, resumes []dmlResumeRecord) {
	for _, b := range barriers {
		if lsn < b.lsn {
			continue
		}
		if b.terminal {
			if stopSeq <= b.stopSeq {
				dt.addViolation("JB-3", "shard %s LSN %d committed DML chunk for job %s (stop_seq %d) after terminal %s barrier at LSN %d (stopped_seq %d)", sid, lsn, jid, stopSeq, b.reason, b.lsn, b.stopSeq)
			}
			continue
		}
		resumed := false
		for _, re := range resumes {
			if re.lsn > b.lsn && re.lsn <= lsn && re.stopSeq > b.stopSeq && stopSeq >= re.stopSeq {
				resumed = true
				break
			}
		}
		if !resumed && stopSeq <= b.stopSeq {
			dt.addViolation("JB-3", "shard %s LSN %d committed DML chunk for job %s (stop_seq %d) after %s barrier at LSN %d (stopped_seq %d) without valid RESUME", sid, lsn, jid, stopSeq, b.reason, b.lsn, b.stopSeq)
		}
	}
	for _, ack := range dt.stopAcks {
		if ack.ShardID != sid || ack.JobID != jid || lsn <= ack.LocalBarrierLSN {
			continue
		}
		if ack.Terminal {
			dt.addViolation("JB-3", "shard %s LSN %d committed DML chunk for terminal job %s after stop barrier ack LSN %d", sid, lsn, jid, ack.LocalBarrierLSN)
			continue
		}
		resumed := false
		for _, re := range resumes {
			if re.lsn > ack.LocalBarrierLSN && re.lsn <= lsn && re.stopSeq > ack.StopSeq && stopSeq >= re.stopSeq {
				resumed = true
				break
			}
		}
		if !resumed {
			dt.addViolation("JB-3", "shard %s LSN %d committed DML chunk for job %s after stop barrier ack LSN %d (stop_seq %d, chunk stop_seq %d) without valid RESUME", sid, lsn, jid, ack.LocalBarrierLSN, ack.StopSeq, stopSeq)
		}
	}
}

func (dt *dmlTracker) checkChunkTenantIsolation(st *dmlShardState, fr RawFrame, jid ids.JobID, wantTenant opt.Val[keyspace.Tenant]) {
	var seen opt.Val[keyspace.Tenant]
	checkKey := func(key []byte) {
		if !bytes.HasPrefix(key, keys.TableRow.Tag()) &&
			!bytes.HasPrefix(key, keys.IndexEntry.Tag()) &&
			!bytes.HasPrefix(key, keys.UniqueEntry.Tag()) &&
			!bytes.HasPrefix(key, keys.RowIdMap.Tag()) {
			return
		}
		_, oid, ok := keyspace.GroupID(key)
		if !ok {
			return
		}
		tbl := st.tables[ids.ObjectID(oid)]
		if tbl == nil || !tbl.HasTenant() {
			return
		}
		var kt keyspace.Tenant
		var err error
		switch {
		case bytes.HasPrefix(key, keys.TableRow.Tag()):
			_, kt, _, err = tablekey.DecodeTableRowPrefix(key, tbl.TenantTypeID())
		case bytes.HasPrefix(key, keys.IndexEntry.Tag()):
			_, _, kt, _, err = tablekey.DecodeIndexEntryPrefix(key, tbl.TenantTypeID())
		case bytes.HasPrefix(key, keys.UniqueEntry.Tag()):
			_, _, kt, _, err = tablekey.DecodeUniqueEntryPrefix(key, tbl.TenantTypeID())
		case bytes.HasPrefix(key, keys.RowIdMap.Tag()):
			_, kt, _, err = tablekey.DecodeRowIdMapKey(key, tbl.TenantTypeID())
		}
		if err != nil || !kt.HasTenant() {
			return
		}
		if want, hasWant := wantTenant.Get(); hasWant && kt != want {
			dt.addViolation("JB-4", "shard %s LSN %d DML job %s violated TN-1: mutated key %x of tenant %v, want %v", st.shard, fr.LSN, jid, key, kt, want)
			return
		}
		if first, hasSeen := seen.Get(); hasSeen && kt != first {
			dt.addViolation("JB-4", "shard %s LSN %d DML job %s violated TN-1: mutated keys of multiple tenants (%v and %v) in one chunk", st.shard, fr.LSN, jid, first, kt)
			return
		}
		seen = opt.Some(kt)
	}
	for _, m := range fr.Entry.Mutations {
		switch mm := m.(type) {
		case logentry.TablePut:
			checkKey(mm.Key)
		case logentry.TableDelete:
			checkKey(mm.Key)
		}
	}
}

func (dt *dmlTracker) checkChunkFence(st *dmlShardState, lsn logentry.LSN, jid ids.JobID, kt keyspace.Tenant, reg jobfmt.DMLRegistrationScope) {
	tf, fenced := st.fences[kt]
	if !fenced {
		return
	}
	if bound, isBound := reg.(jobfmt.DMLRegistrationBoundTenant); isBound && bound.FenceTokenSHA256 == tf.TokenDigest {
		return
	}
	dt.addViolation("JB-4", "shard %s LSN %d DML job %s violated TN-4: committed chunk for fenced tenant %v without matching fence token digest", st.shard, lsn, jid, kt)
}

type kvCellLookup struct {
	entryPuts map[string][]byte
	entryDels map[string]bool
	kv        map[string][]byte
	extra     map[string][]byte
}

func (l kvCellLookup) Lookup(key []byte) ([]byte, bool, error) {
	if v, ok := l.entryPuts[string(key)]; ok {
		return v, true, nil
	}
	if l.entryDels[string(key)] {
		return nil, false, nil
	}
	if v, ok := l.kv[string(key)]; ok {
		return v, true, nil
	}
	if l.extra != nil {
		if v, ok := l.extra[string(key)]; ok {
			return v, true, nil
		}
	}
	return nil, false, nil
}

type frozenVolatile struct {
	now time.Time
}

func (v frozenVolatile) Next(kind types.Kind) history.Value {
	if kind == types.UUID {
		return history.UUIDValue("00000000-0000-7000-8000-000000000000")
	}
	t := v.now.Truncate(time.Microsecond)
	return history.TimestampValue(t.Unix(), int32(t.Nanosecond()))
}

func (dt *dmlTracker) replayAndCompareChunk(
	st *dmlShardState,
	fr RawFrame,
	jid ids.JobID,
	spec jobfmt.DMLJobSpec,
	payload jobfmt.DMLExecPayload,
	kt keyspace.Tenant,
	srcTableID ids.ObjectID,
	lo, hi []byte,
) error {
	srcTbl := st.tables[srcTableID]
	dstTbl := st.tables[spec.TargetTableID]
	if srcTbl == nil || dstTbl == nil {
		dt.addViolation("JB-2", "shard %s LSN %d DML job %s references missing descriptor (src=%d dst=%d)", st.shard, fr.LSN, jid, srcTableID, spec.TargetTableID)
		return nil
	}

	parsed, perr := syntax.Parse(payload.RawSQL)
	if perr != nil {
		return fmt.Errorf("jobcheck: shard %s LSN %d parse DML SQL for %s: %w", st.shard, fr.LSN, jid, perr)
	}
	params, err := decodePayloadParams(parsed.ParamNames, payload.Params)
	if err != nil {
		return fmt.Errorf("jobcheck: shard %s LSN %d decode DML params for %s: %w", st.shard, fr.LSN, jid, err)
	}

	cat := sqlmodel.NewCatalog(dt.layout)
	for _, name := range slices.Sorted(maps.Keys(st.typeNames)) {
		tid := st.typeNames[name]
		if nt := st.types[tid]; nt != nil {
			cat.PutType(name, nt)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(st.names)) {
		id := st.names[name]
		if tbl := st.tables[id]; tbl != nil {
			if err := cat.PutTable(name, tbl); err != nil {
				return err
			}
		}
	}
	for _, name := range slices.Sorted(maps.Keys(st.streamNames)) {
		id := st.streamNames[name]
		switch {
		case st.streams[id] != nil:
			if err := cat.PutEvents(name, sqlmodel.EventTable(id, st.streams[id].Schema)); err != nil {
				return err
			}
		case st.queues[id] != nil:
			if err := cat.PutEvents(name, sqlmodel.EventTable(id, st.queues[id].Schema)); err != nil {
				return err
			}
		}
	}

	modelState := sqlmodel.NewState(cat)
	preLook := kvCellLookup{kv: st.kv}
	globalSnap := dt.globalSnapshotAt(fr.RefLSN)

	// Load source rows strictly inside (C_prev, C_next].
	srcKeyVals := map[string][]history.Value{}
	srcRowIDs := map[string]uint64{}
	srcRawKeys := map[string]string{}
	srcSpan := keyspace.Span{Start: lo, End: hi}
	for _, k := range slices.Sorted(maps.Keys(st.kv)) {
		kb := []byte(k)
		if !srcSpan.Contains(kb) {
			continue
		}
		row, rowID, err := decodeKVRowToHistory(srcTbl, kb, st.kv[k], preLook)
		if err != nil {
			return fmt.Errorf("jobcheck: shard %s LSN %d decode source row %x: %w", st.shard, fr.LSN, kb, err)
		}
		if err := modelState.Put(srcTableID, row); err != nil {
			return err
		}
		rk, err := sqlmodel.RowKey(srcTbl, row)
		if err != nil {
			return err
		}
		srcKeyVals[rk] = row
		srcRowIDs[rk] = rowID
		srcRawKeys[rk] = k
	}

	// Load target table rows when INSERT ... SELECT reads a different source table.
	dstRowIDs := map[string]uint64{}
	dstPreRows := map[string][]history.Value{}
	dstPreRawKeys := map[string]string{}
	if spec.TargetTableID != srcTableID {
		tSpan, terr := tablekey.TableRowSpan(spec.TargetTableID, kt.Scope())
		if terr != nil {
			return terr
		}
		for _, k := range slices.Sorted(maps.Keys(st.kv)) {
			kb := []byte(k)
			if !tSpan.Contains(kb) {
				continue
			}
			row, rowID, derr := decodeKVRowToHistory(dstTbl, kb, st.kv[k], preLook)
			if derr != nil {
				return derr
			}
			if err := modelState.Put(spec.TargetTableID, row); err != nil {
				return err
			}
			rk, rerr := sqlmodel.RowKey(dstTbl, row)
			if rerr != nil {
				return rerr
			}
			dstRowIDs[rk] = rowID
			dstPreRows[rk] = row
			dstPreRawKeys[rk] = k
		}
	} else {
		dstRowIDs = srcRowIDs
		dstPreRows = srcKeyVals
		dstPreRawKeys = srcRawKeys
	}

	// Load referenced tables (subqueries, WITH CTEs, LINK targets) from shard KV or Global SHARED snapshot.
	refSet := map[ids.ObjectID]bool{}
	for _, id := range payload.ReferencedTableIDs {
		if id != srcTableID && id != spec.TargetTableID {
			refSet[id] = true
		}
	}
	for _, id := range slices.Sorted(maps.Keys(refSet)) {
		rt := st.tables[id]
		if rt == nil {
			continue
		}
		if rt.Shared && st.shard != shardmap.GlobalID && globalSnap != nil {
			gLook := kvCellLookup{kv: globalSnap.cells}
			for _, k := range slices.Sorted(maps.Keys(globalSnap.rows[id])) {
				row, _, derr := decodeKVRowToHistory(rt, []byte(k), globalSnap.rows[id][k], gLook)
				if derr != nil {
					return derr
				}
				if err := modelState.Put(id, row); err != nil {
					return err
				}
			}
			continue
		}
		rSpan, rerr := tablekey.TableRowSpan(id, kt.Scope())
		if rerr != nil {
			return rerr
		}
		for _, k := range slices.Sorted(maps.Keys(st.kv)) {
			kb := []byte(k)
			if !rSpan.Contains(kb) {
				continue
			}
			row, _, derr := decodeKVRowToHistory(rt, kb, st.kv[k], preLook)
			if derr != nil {
				return derr
			}
			if err := modelState.Put(id, row); err != nil {
				return err
			}
		}
	}

	bound, err := sqlmodel.BindNamed(cat, parsed, params)
	if err != nil {
		return fmt.Errorf("jobcheck: shard %s LSN %d bind DML SQL for %s: %w", st.shard, fr.LSN, jid, err)
	}
	var tnRef string
	if tid, ok := kt.ID(); ok {
		tnRef = dt.layout.Ref(kt.TypeID(), tid)
	}
	tx := sqlmodel.NewTx(modelState, tnRef, dt.layout, sqlmodel.TxOptions{
		Volatile: frozenVolatile{now: time.UnixMicro(int64(spec.FrozenNow)).UTC()},
	})
	res, err := tx.Run(bound)
	if err != nil {
		return fmt.Errorf("jobcheck: shard %s LSN %d replay DML SQL for %s: %w", st.shard, fr.LSN, jid, err)
	}

	// Collect actual WAL mutations, ignoring 0x2c row_cell mutations (owned by external cell checks).
	entryCellPuts := map[string][]byte{}
	entryCellDels := map[string]bool{}
	actualRowPuts := map[string][]byte{}
	actualRowDels := map[string]bool{}
	actualEntries := map[string]opt.Val[[]byte]{} // None = deleted, Some = put bytes
	var actualStreams []logentry.StreamAppend

	for _, m := range fr.Entry.Mutations {
		switch mm := m.(type) {
		case logentry.TablePut:
			switch {
			case bytes.HasPrefix(mm.Key, keys.RowCell.Tag()):
				entryCellPuts[string(mm.Key)] = mm.Value
				delete(entryCellDels, string(mm.Key))
			case bytes.HasPrefix(mm.Key, keys.TableRow.Tag()):
				actualRowPuts[string(mm.Key)] = mm.Value
			case bytes.HasPrefix(mm.Key, keys.IndexEntry.Tag()),
				bytes.HasPrefix(mm.Key, keys.UniqueEntry.Tag()),
				bytes.HasPrefix(mm.Key, keys.RowIdMap.Tag()):
				actualEntries[string(mm.Key)] = opt.Some(bytes.Clone(mm.Value))
			}
		case logentry.TableDelete:
			switch {
			case bytes.HasPrefix(mm.Key, keys.RowCell.Tag()):
				entryCellDels[string(mm.Key)] = true
				delete(entryCellPuts, string(mm.Key))
			case bytes.HasPrefix(mm.Key, keys.TableRow.Tag()):
				actualRowDels[string(mm.Key)] = true
			case bytes.HasPrefix(mm.Key, keys.IndexEntry.Tag()),
				bytes.HasPrefix(mm.Key, keys.UniqueEntry.Tag()),
				bytes.HasPrefix(mm.Key, keys.RowIdMap.Tag()):
				actualEntries[string(mm.Key)] = opt.None[[]byte]()
			}
		case logentry.StreamAppend:
			actualStreams = append(actualStreams, mm)
		}
	}

	postLook := kvCellLookup{entryPuts: entryCellPuts, entryDels: entryCellDels, kv: st.kv}

	// Build expected row changes from sqlmodel, filtering unchanged UPDATE rows.
	type rowDelta struct {
		rawKey  string
		oldVals []history.Value
		newVals []history.Value
		rowID   uint64
		deleted bool
	}
	wantRows := map[string]rowDelta{}
	for _, ch := range tx.Changes() {
		if ch.Table != spec.TargetTableID {
			continue
		}
		if ch.Deleted {
			oldVals, had := dstPreRows[ch.Key]
			if !had {
				continue
			}
			rk := dstPreRawKeys[ch.Key]
			wantRows[rk] = rowDelta{rawKey: rk, oldVals: oldVals, rowID: dstRowIDs[ch.Key], deleted: true}
			continue
		}
		newTyped, derr := typedRowFromHistory(dstTbl, ch.Values)
		if derr != nil {
			return fmt.Errorf("jobcheck: shard %s LSN %d typed row for %s: %w", st.shard, fr.LSN, jid, derr)
		}
		ct := codec.Table{TableRef: catalog.TableRef{Def: dstTbl}}
		encKey, _, eerr := ct.EncodeRow(newTyped)
		if eerr != nil {
			return fmt.Errorf("jobcheck: shard %s LSN %d encode row key for %s: %w", st.shard, fr.LSN, jid, eerr)
		}
		rk := string(encKey)
		oldVals, hadOld := dstPreRows[ch.Key]
		if hadOld && history.RowText(oldVals) == history.RowText(ch.Values) {
			continue
		}
		var rid uint64
		if hadOld {
			rid = dstRowIDs[ch.Key]
		} else if gotRaw, ok := actualRowPuts[rk]; ok {
			if decodedID, _, rerr := codec.DecodeRowIDPrefix(dstTbl.ID, gotRaw); rerr == nil {
				rid = uint64(decodedID)
			}
		}
		wantRows[rk] = rowDelta{rawKey: rk, oldVals: oldVals, newVals: ch.Values, rowID: rid}
	}

	// Compare row puts & deletes (decoded via postLook so > 512 B external 0x2c
	// cells are checked accurately without false positives from cell marks).
	for _, rk := range slices.Sorted(maps.Keys(wantRows)) {
		w := wantRows[rk]
		if w.deleted {
			if !actualRowDels[rk] {
				dt.addViolation("JB-2", "shard %s LSN %d DML job %s omitted DELETE of table_row %x", st.shard, fr.LSN, jid, []byte(rk))
			}
			continue
		}
		gotRaw, ok := actualRowPuts[rk]
		if !ok {
			dt.addViolation("JB-2", "shard %s LSN %d DML job %s omitted PUT of table_row %x", st.shard, fr.LSN, jid, []byte(rk))
			continue
		}
		gotVals, gotRID, derr := decodeKVRowToHistory(dstTbl, []byte(rk), gotRaw, postLook)
		if derr != nil {
			dt.addViolation("JB-2", "shard %s LSN %d DML job %s wrote undecodable table_row %x: %v", st.shard, fr.LSN, jid, []byte(rk), derr)
			continue
		}
		if history.RowText(gotVals) != history.RowText(w.newVals) {
			dt.addViolation("JB-2", "shard %s LSN %d DML job %s table_row %x value mismatch: got %s, want %s", st.shard, fr.LSN, jid, []byte(rk), history.RowText(gotVals), history.RowText(w.newVals))
		}
		if w.oldVals != nil && gotRID != w.rowID {
			dt.addViolation("JB-2", "shard %s LSN %d DML job %s table_row %x changed row_id from %d to %d", st.shard, fr.LSN, jid, []byte(rk), w.rowID, gotRID)
		}
	}
	for _, rk := range slices.Sorted(maps.Keys(actualRowPuts)) {
		if w, ok := wantRows[rk]; !ok || w.deleted {
			dt.addViolation("JB-2", "shard %s LSN %d DML job %s wrote unexpected table_row %x", st.shard, fr.LSN, jid, []byte(rk))
		}
	}
	for _, rk := range slices.Sorted(maps.Keys(actualRowDels)) {
		if w, ok := wantRows[rk]; !ok || !w.deleted {
			dt.addViolation("JB-2", "shard %s LSN %d DML job %s deleted unexpected table_row %x", st.shard, fr.LSN, jid, []byte(rk))
		}
	}

	// Compare exact index_entry, unique_entry, and row_id_map byte deltas.
	wantEntries, err := computeExpectedAuxDeltas(st.kv, dstTbl, wantRowsToAuxInput(wantRows))
	if err != nil {
		return fmt.Errorf("jobcheck: shard %s LSN %d compute aux deltas for %s: %w", st.shard, fr.LSN, jid, err)
	}
	for _, ek := range slices.Sorted(maps.Keys(wantEntries)) {
		wantVal := wantEntries[ek]
		gotVal, exists := actualEntries[ek]
		if !exists {
			dt.addViolation("JB-2", "shard %s LSN %d DML job %s omitted auxiliary key mutation %x", st.shard, fr.LSN, jid, []byte(ek))
			continue
		}
		wv, wPut := wantVal.Get()
		gv, gPut := gotVal.Get()
		if wPut != gPut || (wPut && !bytes.Equal(gv, wv)) {
			dt.addViolation("JB-2", "shard %s LSN %d DML job %s auxiliary key %x mismatch (put=%t/%t)", st.shard, fr.LSN, jid, []byte(ek), gPut, wPut)
		}
	}
	for _, ek := range slices.Sorted(maps.Keys(actualEntries)) {
		if _, ok := wantEntries[ek]; !ok {
			dt.addViolation("JB-2", "shard %s LSN %d DML job %s mutated unexpected auxiliary key %x", st.shard, fr.LSN, jid, []byte(ek))
		}
	}

	// Compare StreamAppend payloads from StagePublic ON DELETE hooks.
	dt.compareStreamEmits(st, fr.LSN, jid, kt, res.Emits, actualStreams)
	return nil
}

type auxRowDelta struct {
	rawKey  string
	oldVals []history.Value
	newVals []history.Value
	rowID   uint64
	deleted bool
}

func wantRowsToAuxInput[T ~struct {
	rawKey  string
	oldVals []history.Value
	newVals []history.Value
	rowID   uint64
	deleted bool
}](in map[string]T) []auxRowDelta {
	out := make([]auxRowDelta, 0, len(in))
	for _, k := range slices.Sorted(maps.Keys(in)) {
		v := in[k]
		out = append(out, auxRowDelta(v))
	}
	return out
}

func computeExpectedAuxDeltas(preKV map[string][]byte, tbl *catalog.Table, deltas []auxRowDelta) (map[string]opt.Val[[]byte], error) {
	out := map[string]opt.Val[[]byte]{}
	if len(deltas) == 0 {
		return out, nil
	}
	ct := codec.Table{TableRef: catalog.TableRef{Def: tbl}}
	type bmEdit struct {
		set   []uint16
		clear []uint16
	}
	bmEdits := map[string]*bmEdit{}
	addBit := func(key string, off uint16, set bool) {
		e := bmEdits[key]
		if e == nil {
			e = &bmEdit{}
			bmEdits[key] = e
		}
		if set {
			e.set = append(e.set, off)
		} else {
			e.clear = append(e.clear, off)
		}
	}

	for _, d := range deltas {
		_, kt, pkBytes, err := tablekey.DecodeTableRowPrefix([]byte(d.rawKey), tbl.TenantTypeID())
		if err != nil {
			return nil, err
		}
		if d.oldVals != nil {
			oldTyped, oerr := typedRowFromHistory(tbl, d.oldVals)
			if oerr != nil {
				return nil, oerr
			}
			oldUks, uerr := ct.UniqueKeys(oldTyped)
			if uerr != nil {
				return nil, uerr
			}
			for _, uk := range oldUks {
				out[string(uk)] = opt.None[[]byte]()
			}
			if d.rowID != 0 {
				if d.deleted {
					mk, merr := tablekey.RowIdMapKey(tbl.ID, kt, ids.RowID(d.rowID))
					if merr != nil {
						return nil, merr
					}
					out[string(mk)] = opt.None[[]byte]()
				}
				chunkID := tablekey.BitmapChunkID(ids.RowID(d.rowID))
				off := tablekey.BitmapChunkOffset(ids.RowID(d.rowID))
				for _, ix := range tbl.Indexes {
					if ix.Stage == catalog.StageDeleteOnly {
						continue
					}
					spec, serr := codec.BitmapIndexByID(tbl, ix.ID)
					if serr != nil {
						return nil, serr
					}
					enc, eerr := spec.Encode(oldTyped)
					if eerr != nil {
						return nil, eerr
					}
					for _, fv := range enc.FwdVals {
						fk, ferr := tablekey.BitmapForwardKeyEncoded(tbl.ID, ix.ID, kt, fv, chunkID)
						if ferr != nil {
							return nil, ferr
						}
						addBit(string(fk), off, false)
					}
					rk, rerr := tablekey.BitmapReverseKey(tbl.ID, ix.ID, kt, ids.RowID(d.rowID))
					if rerr != nil {
						return nil, rerr
					}
					if d.deleted {
						out[string(rk)] = opt.None[[]byte]()
					}
				}
			}
		}
		if !d.deleted {
			newTyped, nerr := typedRowFromHistory(tbl, d.newVals)
			if nerr != nil {
				return nil, nerr
			}
			newUks, uerr := ct.UniqueKeys(newTyped)
			if uerr != nil {
				return nil, uerr
			}
			for _, uk := range newUks {
				ks := string(uk)
				// Preserve or write empty unique entry value matching existing entries.
				if _, existed := out[ks]; existed {
					delete(out, ks)
					continue
				}
				if _, inPre := preKV[ks]; !inPre {
					out[ks] = opt.Some([]byte(nil))
				}
			}
			if d.rowID != 0 {
				if d.oldVals == nil {
					mk, merr := tablekey.RowIdMapKey(tbl.ID, kt, ids.RowID(d.rowID))
					if merr != nil {
						return nil, merr
					}
					out[string(mk)] = opt.Some(bytes.Clone(pkBytes))
				}
				chunkID := tablekey.BitmapChunkID(ids.RowID(d.rowID))
				off := tablekey.BitmapChunkOffset(ids.RowID(d.rowID))
				for _, ix := range tbl.Indexes {
					if ix.Stage == catalog.StageDeleteOnly {
						continue
					}
					spec, serr := codec.BitmapIndexByID(tbl, ix.ID)
					if serr != nil {
						return nil, serr
					}
					enc, eerr := spec.Encode(newTyped)
					if eerr != nil {
						return nil, eerr
					}
					for _, fv := range enc.FwdVals {
						fk, ferr := tablekey.BitmapForwardKeyEncoded(tbl.ID, ix.ID, kt, fv, chunkID)
						if ferr != nil {
							return nil, ferr
						}
						addBit(string(fk), off, true)
					}
					rk, rerr := tablekey.BitmapReverseKey(tbl.ID, ix.ID, kt, ids.RowID(d.rowID))
					if rerr != nil {
						return nil, rerr
					}
					if prev, inPre := preKV[string(rk)]; !inPre || !bytes.Equal(prev, enc.RevVal) {
						out[string(rk)] = opt.Some(bytes.Clone(enc.RevVal))
					} else {
						delete(out, string(rk))
					}
				}
			}
		}
	}
	for _, fk := range slices.Sorted(maps.Keys(bmEdits)) {
		e := bmEdits[fk]
		nextRaw, err := bitmap.ApplyChunk(preKV[fk], e.set, e.clear)
		if err != nil {
			return nil, err
		}
		if len(nextRaw) == 0 {
			if _, existed := preKV[fk]; existed {
				out[fk] = opt.None[[]byte]()
			}
			continue
		}
		if !bytes.Equal(preKV[fk], nextRaw) {
			out[fk] = opt.Some(nextRaw)
		}
	}
	return out, nil
}

func (dt *dmlTracker) compareStreamEmits(st *dmlShardState, lsn logentry.LSN, jid ids.JobID, kt keyspace.Tenant, wantEmits []sqlmodel.TTLEmittedEvent, actual []logentry.StreamAppend) {
	type normEmit struct {
		targetID ids.ObjectID
		cols     string
		ordKey   string
		hasOrd   bool
		headers  string
	}
	var want []normEmit
	for _, em := range wantEmits {
		_, tid, ok := catalog.OnDeleteEmitTargetID(em.Target)
		if !ok {
			continue
		}
		var cols []catalog.Column
		if s := st.streams[tid]; s != nil {
			cols = s.Schema.Columns
		} else if q := st.queues[tid]; q != nil {
			cols = q.Schema.Columns
		}
		var ord string
		hasOrd := false
		if ov, has := em.OrderingKey.Get(); has && ov.String != nil {
			ord, hasOrd = *ov.String, true
		}
		var hdrs string
		if hv, has := em.Headers.Get(); has && hv.Map != nil {
			hdrs, _ = checkcore.MapHeaders(*hv.Map)
		}
		want = append(want, normEmit{
			targetID: tid,
			cols:     checkcore.EventValuesText(cols, em.Row),
			ordKey:   ord,
			hasOrd:   hasOrd,
			headers:  hdrs,
		})
	}
	var got []normEmit
	for _, sa := range actual {
		tid := ids.ObjectID(sa.Stream)
		var cols []catalog.Column
		if s := st.streams[tid]; s != nil {
			cols = s.Schema.Columns
		} else if q := st.queues[tid]; q != nil {
			cols = q.Schema.Columns
		}
		for _, rawEv := range sa.Events {
			ev, err := logentry.DecodeStreamEvent(rawEv)
			if err != nil {
				dt.addViolation("JB-2", "shard %s LSN %d DML job %s wrote undecodable stream event on %d: %v", st.shard, lsn, jid, sa.Stream, err)
				continue
			}
			if kt.HasTenant() {
				evTnID, _ := kt.ID()
				if !ev.HasTenant || ev.TenantTypeID != kt.TypeID() || ev.Tenant != evTnID {
					dt.addViolation("JB-4", "shard %s LSN %d DML job %s emitted event on stream %d for wrong tenant", st.shard, lsn, jid, sa.Stream)
				}
			}
			vals, derr := checkcore.DecodeEventValues(cols, ev.Payload.Bytes())
			if derr != nil {
				dt.addViolation("JB-2", "shard %s LSN %d DML job %s event payload on stream %d failed to decode: %v", st.shard, lsn, jid, sa.Stream, derr)
				continue
			}
			hm := make(map[string]string, len(ev.Headers))
			for _, h := range ev.Headers {
				hm[h.Name] = h.Value.Raw()
			}
			got = append(got, normEmit{
				targetID: tid,
				cols:     checkcore.EventValuesText(cols, vals),
				ordKey:   ev.OrderingKey.Raw(),
				hasOrd:   ev.HasOrderingKey,
				headers:  checkcore.HeadersText(hm),
			})
		}
	}
	cmpEmit := func(a, b normEmit) int {
		return cmp.Or(
			cmp.Compare(a.targetID, b.targetID),
			strings.Compare(a.cols, b.cols),
			strings.Compare(a.ordKey, b.ordKey),
			strings.Compare(a.headers, b.headers),
		)
	}
	slices.SortFunc(want, cmpEmit)
	slices.SortFunc(got, cmpEmit)
	if len(want) != len(got) {
		dt.addViolation("JB-2", "shard %s LSN %d DML job %s emitted %d StreamAppend events, want %d", st.shard, lsn, jid, len(got), len(want))
		return
	}
	for i := range want {
		if want[i] != got[i] {
			dt.addViolation("JB-2", "shard %s LSN %d DML job %s StreamAppend[%d] mismatch: got stream=%d cols=%s ord=%q hdr=%q, want stream=%d cols=%s ord=%q hdr=%q",
				st.shard, lsn, jid, i,
				got[i].targetID, got[i].cols, got[i].ordKey, got[i].headers,
				want[i].targetID, want[i].cols, want[i].ordKey, want[i].headers)
		}
	}
}

func (dt *dmlTracker) globalSnapshotAt(refLSN opt.Val[logentry.LSN]) *dmlGlobalSnapshot {
	if len(dt.globalSnaps) == 0 {
		return nil
	}
	target, has := refLSN.Get()
	if !has {
		return &dt.globalSnaps[len(dt.globalSnaps)-1]
	}
	for i := len(dt.globalSnaps) - 1; i >= 0; i-- {
		if dt.globalSnaps[i].lsn <= target {
			return &dt.globalSnaps[i]
		}
	}
	return nil
}

// checkCompleteness enforces JB-1 across all SUCCEEDED single-partition and
// cross-tenant DML jobs.
func (dt *dmlTracker) checkCompleteness() {
	for _, sid := range slices.Sorted(maps.Keys(dt.shards)) {
		st := dt.shards[sid]
		for _, jid := range slices.SortedFunc(maps.Keys(st.jobs), func(a, b ids.JobID) int { return a.Compare(b) }) {
			sj := st.jobs[jid]
			if !sj.succeeded {
				continue
			}
			scope, err := tablekey.TableRowSpan(sj.srcTableID, sj.tenant.Scope())
			if err != nil {
				continue
			}
			dt.checkIntervalCover(sid, jid, scope.Start, scope.End, sj.intervals)
		}
	}
	for _, jid := range slices.SortedFunc(maps.Keys(dt.metaDML), func(a, b ids.JobID) int { return a.Compare(b) }) {
		mj := dt.metaDML[jid]
		if !mj.succeeded {
			continue
		}
		if _, isCross := mj.spec.Scope.(jobfmt.DMLCrossTenant); !isCross {
			continue
		}
		srcID := mj.spec.TargetTableID
		if s, ok := dmlSpecSourceID(mj.spec).Get(); ok {
			srcID = s
		}
		var tt ids.TenantTypeID
		for _, sid := range slices.Sorted(maps.Keys(dt.shards)) {
			if tbl := dt.shards[sid].tables[srcID]; tbl != nil && tbl.HasTenant() {
				tt = tbl.TenantTypeID()
				break
			}
		}
		if tt == ids.NoTenantType {
			continue
		}
		for _, sid := range dt.tenantShards() {
			owned := dt.ownedBuckets(sid, tt)
			st := dt.shards[sid]
			var cs *dmlCrossShardState
			if st != nil {
				cs = st.cross[jid]
			}
			if cs == nil {
				if len(owned) > 0 {
					dt.addViolation("JB-1", "cross-tenant DML job %s SUCCEEDED with no progress on shard %s", jid, sid)
				}
				continue
			}
			covered := make([]bool, keyspace.BucketCount)
			for _, r := range cs.doneRanges {
				for b := int(r[0]); b <= int(r[1]) && b < keyspace.BucketCount; b++ {
					covered[b] = true
				}
			}
			for _, b := range owned {
				if !covered[b] {
					dt.addViolation("JB-1", "cross-tenant DML job %s SUCCEEDED before shard %s completed virtual bucket %d", jid, sid, b)
					break
				}
			}
			// Verify no overlapping intervals inside any bucket.
			for _, b := range slices.Sorted(maps.Keys(cs.byBucket)) {
				var all []keyInterval
				for _, entry := range cs.byBucket[b] {
					all = append(all, entry.intervals...)
				}
				slices.SortFunc(all, func(a, b keyInterval) int {
					return cmp.Or(bytes.Compare(a.start, b.start), bytes.Compare(a.end, b.end))
				})
				for i := 1; i < len(all); i++ {
					if bytes.Compare(all[i].start, all[i-1].end) < 0 {
						dt.addViolation("JB-1", "cross-tenant DML job %s on shard %s bucket %d has overlapping intervals [%x, %x) and [%x, %x)", jid, sid, b, all[i-1].start, all[i-1].end, all[i].start, all[i].end)
					}
				}
			}
		}
	}
}

func (dt *dmlTracker) checkIntervalCover(sid ids.ShardID, jid ids.JobID, scopeStart, scopeEnd []byte, ivs []keyInterval) {
	if len(ivs) == 0 {
		dt.addViolation("JB-1", "shard %s DML job %s SUCCEEDED with no committed chunk interval covering [%x, %x)", sid, jid, scopeStart, scopeEnd)
		return
	}
	sorted := slices.Clone(ivs)
	slices.SortFunc(sorted, func(a, b keyInterval) int {
		return cmp.Or(bytes.Compare(a.start, b.start), bytes.Compare(a.end, b.end))
	})
	cursor := scopeStart
	for _, iv := range sorted {
		if c := bytes.Compare(iv.start, cursor); c > 0 {
			dt.addViolation("JB-1", "shard %s DML job %s SUCCEEDED with uncovered gap [%x, %x)", sid, jid, cursor, iv.start)
			return
		} else if c < 0 {
			dt.addViolation("JB-1", "shard %s DML job %s SUCCEEDED with overlapping chunk interval [%x, %x) before %x", sid, jid, iv.start, iv.end, cursor)
			return
		}
		if bytes.Compare(iv.end, cursor) > 0 {
			cursor = iv.end
		}
	}
	if bytes.Compare(cursor, scopeEnd) < 0 {
		dt.addViolation("JB-1", "shard %s DML job %s SUCCEEDED before covering scope end [%x, %x)", sid, jid, cursor, scopeEnd)
	}
}

func (dt *dmlTracker) tenantShards() []ids.ShardID {
	if !dt.multiShard {
		return []ids.ShardID{shardmap.GlobalID}
	}
	var out []ids.ShardID
	for _, r := range dt.sm.Ranges {
		if r.ShardID != "" && r.ShardID != shardmap.MetaID && r.ShardID != shardmap.GlobalID && !slices.Contains(out, r.ShardID) {
			out = append(out, r.ShardID)
		}
	}
	slices.Sort(out)
	return out
}

func (dt *dmlTracker) ownedBuckets(sid ids.ShardID, tt ids.TenantTypeID) []uint16 {
	_ = tt
	if !dt.multiShard {
		out := make([]uint16, keyspace.BucketCount)
		for i := range out {
			out[i] = uint16(i)
		}
		return out
	}
	var out []uint16
	for _, r := range dt.sm.Ranges {
		if r.ShardID != sid {
			continue
		}
		for b := r.Start; b < r.End; b++ {
			out = append(out, b)
		}
	}
	return out
}
