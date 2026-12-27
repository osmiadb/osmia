package jobcheck

import (
	"bytes"
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	internalv1 "github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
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
	case jobfmt.CursorAfterRow:
		if aID, hasA := c.TenantID.Get(); hasA {
			aSpan, aerr := tablekey.TableRowSpan(srcTableID, keyspace.ForTenant(tt, aID).Scope())
			if aerr != nil {
				return nil, aerr
			}
			return aSpan.End, nil
		}
	case jobfmt.CursorBucketDone:
		if c.ThroughBucket >= bucket {
			dSpan, derr := tablekey.TableRowSpan(srcTableID, keyspace.BucketsForType(tt, bucket, c.ThroughBucket+1))
			if derr != nil {
				return nil, derr
			}
			return dSpan.End, nil
		}
	case jobfmt.CursorNotStarted:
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

func (dt *dmlTracker) checkDMLChunkBarriers(sid ids.ShardID, lsn logentry.LSN, jid ids.JobID, stopSeq uint64, barriers []dmlStopBarrier, resumes []dmlResumeRecord, allowEqualAckStopSeq bool) {
	if len(barriers) > 0 {
		dt.findings.RecordScene(SceneDMLStopBarrierChecked, 1)
	}
	for _, b := range barriers {
		if lsn < b.lsn {
			continue
		}
		if b.terminal {
			dt.addViolation("JB-3", "shard %s LSN %d committed DML chunk for job %s (stop_seq %d) after terminal %s barrier at LSN %d (stopped_seq %d)", sid, lsn, jid, stopSeq, b.reason, b.lsn, b.stopSeq)
			continue
		}
		var nextResume opt.Val[dmlResumeRecord]
		for _, re := range resumes {
			if re.lsn > b.lsn {
				if prev, has := nextResume.Get(); !has || re.lsn < prev.lsn {
					nextResume = opt.Some(re)
				}
			}
		}
		re, resumed := nextResume.Get()
		if !resumed {
			dt.addViolation("JB-3", "shard %s LSN %d committed DML chunk for job %s (stop_seq %d) after %s barrier at LSN %d (stopped_seq %d) without valid RESUME", sid, lsn, jid, stopSeq, b.reason, b.lsn, b.stopSeq)
			continue
		}
		if lsn < re.lsn {
			dt.addViolation("JB-3", "shard %s LSN %d committed DML chunk for job %s (stop_seq %d) inside stopped %s interval [%d, %d)", sid, lsn, jid, stopSeq, b.reason, b.lsn, re.lsn)
			continue
		}
		if stopSeq < re.stopSeq {
			dt.addViolation("JB-3", "shard %s LSN %d committed DML chunk for job %s after RESUME at LSN %d with stale stop_seq %d < %d", sid, lsn, jid, re.lsn, stopSeq, re.stopSeq)
		}
	}
	for _, ack := range dt.stopAcks {
		if ack.ShardID != sid || ack.JobID != jid {
			continue
		}
		dt.findings.RecordScene(SceneDMLStopBarrierChecked, 1)
		if lsn <= ack.LocalBarrierLSN {
			continue
		}
		if ack.Terminal {
			dt.addViolation("JB-3", "shard %s LSN %d committed DML chunk for terminal job %s after stop barrier ack LSN %d", sid, lsn, jid, ack.LocalBarrierLSN)
			continue
		}
		resumed := false
		for _, re := range resumes {
			seqOK := re.stopSeq > ack.StopSeq || (allowEqualAckStopSeq && re.stopSeq == ack.StopSeq)
			if re.lsn > ack.LocalBarrierLSN && re.lsn <= lsn && seqOK && stopSeq >= re.stopSeq {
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

type dmlVolatile struct {
	now       time.Time
	seq       uint64
	reserved  map[string]bool
	sentinels map[string]bool
}

func newDMLVolatile(now time.Time, existing, actual map[string]bool) *dmlVolatile {
	reserved := make(map[string]bool, len(existing)+len(actual))
	maps.Copy(reserved, existing)
	maps.Copy(reserved, actual)
	return &dmlVolatile{
		now:       now,
		reserved:  reserved,
		sentinels: map[string]bool{},
	}
}

func (v *dmlVolatile) Next(kind types.Kind) history.Value {
	if kind == types.UUID {
		for {
			v.seq++
			cand := fmt.Sprintf("00000000-0000-7fff-8000-%012x", v.seq)
			if !v.reserved[cand] {
				v.sentinels[cand] = true
				return history.UUIDValue(cand)
			}
		}
	}
	t := v.now.Truncate(time.Microsecond)
	return history.TimestampValue(t.Unix(), int32(t.Nanosecond()))
}

func isValidUUIDv7(s string) bool {
	u, err := uuidvalue.Parse(s)
	return err == nil && u[6]>>4 == 7 && u[8]>>6 == 2
}

func isSentinelUUID(v history.Value, sentinels map[string]bool) (string, bool) {
	if v.UUID == nil || !sentinels[*v.UUID] {
		return "", false
	}
	return *v.UUID, true
}

func canBindUUIDv7(sent string, got history.Value, existing map[string]bool, sentToAct, actToSent map[string]string) bool {
	if got.IsNull() || got.UUID == nil {
		return false
	}
	gv := *got.UUID
	if !isValidUUIDv7(gv) || existing[gv] {
		return false
	}
	if bound, ok := sentToAct[sent]; ok {
		return bound == gv
	}
	_, used := actToSent[gv]
	return !used
}

func cloneRowWithSentinelBindings(want, got []history.Value, sentinels, existing map[string]bool, sentToAct, actToSent map[string]string) []history.Value {
	out := slices.Clone(want)
	for pos := range min(len(out), len(got)) {
		sent, ok := isSentinelUUID(out[pos], sentinels)
		if !ok || !canBindUUIDv7(sent, got[pos], existing, sentToAct, actToSent) {
			continue
		}
		gv := *got[pos].UUID
		sentToAct[sent] = gv
		actToSent[gv] = sent
		out[pos] = got[pos]
	}
	return out
}

func matchSentinelPKRow(want, got []history.Value, sentinels, existing map[string]bool, sentToAct, actToSent map[string]string) bool {
	if len(want) != len(got) {
		return false
	}
	localSent := maps.Clone(sentToAct)
	localAct := maps.Clone(actToSent)
	for pos := range want {
		sent, ok := isSentinelUUID(want[pos], sentinels)
		if !ok {
			if history.RowText(want[pos:pos+1]) != history.RowText(got[pos:pos+1]) {
				return false
			}
			continue
		}
		if !canBindUUIDv7(sent, got[pos], existing, localSent, localAct) {
			return false
		}
		gv := *got[pos].UUID
		localSent[sent] = gv
		localAct[gv] = sent
	}
	return true
}

func decodeAutoIncValue(raw []byte) (uint64, error) {
	var c internalv1.AutoIncrementCounter
	if err := proto.Unmarshal(raw, &c); err != nil {
		return 0, err
	}
	return c.GetHighestNumber(), nil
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
	dt.findings.RecordScene(SceneDMLReplayChecked, 1)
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

	// Load referenced tables (subqueries, WITH CTEs, LINK targets) from shard KV or Global SHARED deltas.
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
		if rt.Shared && st.shard != shardmap.GlobalID {
			gRows := dt.globalTableRowsAt(id, fr.RefLSN)
			gLook := dt.globalCellLookupAt(fr.RefLSN)
			for _, k := range slices.Sorted(maps.Keys(gRows)) {
				row, _, derr := decodeKVRowToHistory(rt, []byte(k), gRows[k], gLook)
				if derr != nil {
					return derr
				}
				if err := modelState.Put(id, row); err != nil {
					return err
				}
			}
			continue
		}
		rScope := kt.Scope()
		if !rt.HasTenant() {
			rScope = keyspace.NoTenant().Scope()
		}
		rSpan, rerr := tablekey.TableRowSpan(id, rScope)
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

	// Collect actual WAL mutations before replay so Volatile, DefaultVolatile,
	// and Number supply committed uuidv7() and AUTO_INCREMENT values matching
	// txmodel.BatchRun. Ignore 0x2c row_cell mutations in key comparison (owned
	// by external cell checks).
	entryCellPuts := map[string][]byte{}
	entryCellDels := map[string]bool{}
	actualRowPuts := map[string][]byte{}
	actualRowDels := map[string]bool{}
	actualEntries := map[string]opt.Val[[]byte]{} // None = deleted, Some = put bytes
	actualCounters := map[string]uint64{}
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
			case bytes.HasPrefix(mm.Key, keys.AutoIncrement.Tag()):
				val, cerr := decodeAutoIncValue(mm.Value)
				if cerr != nil {
					return fmt.Errorf("jobcheck: shard %s LSN %d decode auto_increment counter %x: %w", st.shard, fr.LSN, mm.Key, cerr)
				}
				actualCounters[string(mm.Key)] = val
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

	// Track pre-existing UUIDs (from source/target rows) and actual target
	// UUIDs so fresh uuidv7() placeholders never collide with real values and
	// committed UUIDv7 outputs are validated independently of scan/column order
	// or ON CONFLICT skips.
	existingUUIDs := map[string]bool{}
	collectUUIDs := func(row []history.Value) {
		for _, v := range row {
			if v.UUID != nil {
				existingUUIDs[*v.UUID] = true
			}
		}
	}
	for _, k := range slices.Sorted(maps.Keys(srcKeyVals)) {
		collectUUIDs(srcKeyVals[k])
	}
	for _, k := range slices.Sorted(maps.Keys(dstPreRows)) {
		collectUUIDs(dstPreRows[k])
	}
	actualUUIDSet := map[string]bool{}
	autoPools := map[string][]history.Value{}
	decodedActual := make(map[string][]history.Value, len(actualRowPuts))
	dstSpan, derr := tablekey.TableRowSpan(spec.TargetTableID, kt.Scope())
	if derr != nil {
		return derr
	}
	for _, rk := range slices.Sorted(maps.Keys(actualRowPuts)) {
		if !dstSpan.Contains([]byte(rk)) {
			continue
		}
		vals, _, err := decodeKVRowToHistory(dstTbl, []byte(rk), actualRowPuts[rk], postLook)
		if err != nil {
			continue
		}
		decodedActual[rk] = vals
		_, hadPre := st.kv[rk]
		for pos, col := range dstTbl.Columns {
			if pos >= len(vals) || vals[pos].IsNull() {
				continue
			}
			if vals[pos].UUID != nil {
				actualUUIDSet[*vals[pos].UUID] = true
			}
			if col.AutoIncrement && !hadPre {
				tn, _ := dt.layout.RowTenant(dstTbl, vals)
				ck, cerr := checkcore.CounterKey(dt.layout, dstTbl, pos, tn)
				if cerr != nil {
					return cerr
				}
				autoPools[ck] = append(autoPools[ck], vals[pos])
			}
		}
	}
	frozenNow := time.UnixMicro(int64(spec.FrozenNow)).UTC()
	vol := newDMLVolatile(frozenNow, existingUUIDs, actualUUIDSet)
	for _, ck := range slices.Sorted(maps.Keys(autoPools)) {
		pool := autoPools[ck]
		slices.SortFunc(pool, func(a, b history.Value) int {
			au, _ := sqlmodel.CounterUint64(a)
			bu, _ := sqlmodel.CounterUint64(b)
			return cmp.Compare(au, bu)
		})
		autoPools[ck] = pool
	}
	assignedAuto := map[string][]uint64{}
	numberFn := func(t *catalog.Table, pos int, row []history.Value) (history.Value, bool, error) {
		tn, _ := dt.layout.RowTenant(t, row)
		ck, cerr := checkcore.CounterKey(dt.layout, t, pos, tn)
		if cerr != nil {
			return history.Value{}, false, cerr
		}
		pool := autoPools[ck]
		if len(pool) == 0 {
			return history.Value{}, false, nil
		}
		v := pool[0]
		autoPools[ck] = pool[1:]
		n, _ := sqlmodel.CounterUint64(v)
		assignedAuto[ck] = append(assignedAuto[ck], n)
		return v, true, nil
	}
	unusedFn := func(t *catalog.Table, pos int, row []history.Value) {
		tn, _ := dt.layout.RowTenant(t, row)
		ck, cerr := checkcore.CounterKey(dt.layout, t, pos, tn)
		if cerr != nil {
			return
		}
		autoPools[ck] = append([]history.Value{row[pos]}, autoPools[ck]...)
		if list := assignedAuto[ck]; len(list) > 0 {
			assignedAuto[ck] = list[:len(list)-1]
		}
	}
	defaultVolatileFn := func(t *catalog.Table, pos int, row []history.Value, kind types.Kind) (history.Value, bool) {
		col := t.Columns[pos]
		if col.Default == nil {
			return history.Value{}, false
		}
		expr := strings.ToLower(strings.TrimSpace(col.Default.SQL))
		if kind == types.UUID && expr == "uuidv7()" {
			return vol.Next(types.UUID), true
		}
		if kind != types.Timestamp || expr != "now()" {
			return history.Value{}, false
		}
		typed, terr := typedRowFromHistory(t, row)
		if terr != nil {
			return history.Value{}, false
		}
		ct := codec.Table{TableRef: catalog.TableRef{Def: checkcore.Nullable(t)}}
		encKey, _, eerr := ct.EncodeRow(typed)
		if eerr != nil {
			return history.Value{}, false
		}
		vals, ok := decodedActual[string(encKey)]
		if !ok || pos >= len(vals) || vals[pos].IsNull() || vals[pos].Timestamp == nil {
			return history.Value{}, false
		}
		v := vals[pos]
		ts, err := history.ParseTimestamp(*v.Timestamp)
		if err != nil || ts.After(frozenNow.Truncate(time.Microsecond).Add(time.Microsecond-1)) {
			return history.Value{}, false
		}
		return v, true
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
		Volatile:        vol,
		Number:          numberFn,
		Unused:          unusedFn,
		DefaultVolatile: defaultVolatileFn,
	})
	res, err := tx.Run(bound)
	if err != nil {
		return fmt.Errorf("jobcheck: shard %s LSN %d replay DML SQL for %s: %w", st.shard, fr.LSN, jid, err)
	}

	// Verify auto_increment counter mutations stay monotonic and cover all assigned numbers.
	for _, ck := range slices.Sorted(maps.Keys(actualCounters)) {
		var prev uint64
		if raw, had := st.kv[ck]; had {
			p, perr := decodeAutoIncValue(raw)
			if perr != nil {
				return fmt.Errorf("jobcheck: shard %s LSN %d decode prior auto_increment counter %x: %w", st.shard, fr.LSN, []byte(ck), perr)
			}
			prev = p
		}
		if actualCounters[ck] < prev {
			dt.addViolation("JB-2", "shard %s LSN %d DML job %s auto_increment counter %x regressed from %d to %d", st.shard, fr.LSN, jid, []byte(ck), prev, actualCounters[ck])
		}
	}
	for _, ck := range slices.Sorted(maps.Keys(assignedAuto)) {
		nums := assignedAuto[ck]
		if len(nums) == 0 {
			continue
		}
		var prev uint64
		if raw, had := st.kv[ck]; had {
			p, perr := decodeAutoIncValue(raw)
			if perr != nil {
				return fmt.Errorf("jobcheck: shard %s LSN %d decode prior auto_increment counter %x: %w", st.shard, fr.LSN, []byte(ck), perr)
			}
			prev = p
		}
		maxAssigned := slices.Max(nums)
		minAssigned := slices.Min(nums)
		if minAssigned <= prev {
			dt.addViolation("JB-2", "shard %s LSN %d DML job %s assigned auto_increment %d <= prior highest %d on counter %x", st.shard, fr.LSN, jid, minAssigned, prev, []byte(ck))
		}
		next, hasPut := actualCounters[ck]
		if !hasPut || next < maxAssigned {
			dt.addViolation("JB-2", "shard %s LSN %d DML job %s auto_increment counter %x put=%t highest=%d does not cover assigned max %d", st.shard, fr.LSN, jid, []byte(ck), hasPut, next, maxAssigned)
		}
	}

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

	// Resolve synthetic uuidv7() placeholders against committed row values
	// regardless of scan order, SELECT column order, or ON CONFLICT skips.
	if len(vol.sentinels) > 0 {
		sentToAct := map[string]string{}
		actToSent := map[string]string{}
		matchedActual := map[string]bool{}
		var unmatchedSentPK []string
		pkPositions := make([]bool, len(dstTbl.Columns))
		for pos, col := range dstTbl.Columns {
			if slices.Contains(dstTbl.PrimaryKey.Columns, col.ID) {
				pkPositions[pos] = true
			}
		}
		for _, rk := range slices.Sorted(maps.Keys(wantRows)) {
			w := wantRows[rk]
			if w.deleted {
				continue
			}
			if gotVals, ok := decodedActual[rk]; ok {
				matchedActual[rk] = true
				w.newVals = cloneRowWithSentinelBindings(w.newVals, gotVals, vol.sentinels, existingUUIDs, sentToAct, actToSent)
				wantRows[rk] = w
				continue
			}
			for pos, isPK := range pkPositions {
				if isPK && pos < len(w.newVals) {
					if _, isSent := isSentinelUUID(w.newVals[pos], vol.sentinels); isSent {
						unmatchedSentPK = append(unmatchedSentPK, rk)
						break
					}
				}
			}
		}
		if len(unmatchedSentPK) > 0 {
			var candidateActual []string
			for _, ark := range slices.Sorted(maps.Keys(decodedActual)) {
				if !matchedActual[ark] {
					candidateActual = append(candidateActual, ark)
				}
			}
			for _, oldRK := range unmatchedSentPK {
				w := wantRows[oldRK]
				for _, ark := range candidateActual {
					if matchedActual[ark] {
						continue
					}
					gotVals := decodedActual[ark]
					if !matchSentinelPKRow(w.newVals, gotVals, vol.sentinels, existingUUIDs, sentToAct, actToSent) {
						continue
					}
					w.newVals = cloneRowWithSentinelBindings(w.newVals, gotVals, vol.sentinels, existingUUIDs, sentToAct, actToSent)
					w.rawKey = ark
					if gotRaw, exists := actualRowPuts[ark]; exists {
						if decodedID, _, rerr := codec.DecodeRowIDPrefix(dstTbl.ID, gotRaw); rerr == nil {
							w.rowID = uint64(decodedID)
						}
					}
					delete(wantRows, oldRK)
					wantRows[ark] = w
					matchedActual[ark] = true
					break
				}
			}
		}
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
