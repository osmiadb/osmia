package jobcheck

import (
	"bytes"
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// DML job scene names owned by jobcheck.
const (
	SceneDMLSingleTenantChecked = "dml_job_single_tenant_checked"
	SceneDMLGlobalChecked       = "dml_job_global_checked"
	SceneDMLCrossTenantChecked  = "dml_job_cross_tenant_checked"
	SceneDMLStopBarrierChecked  = "dml_job_stop_barrier_checked"
	SceneDMLReplayChecked       = "dml_job_replay_checked"
)

var allDMLSceneNames = []string{
	SceneDMLSingleTenantChecked,
	SceneDMLGlobalChecked,
	SceneDMLCrossTenantChecked,
	SceneDMLStopBarrierChecked,
	SceneDMLReplayChecked,
}

// DMLSceneNames returns a fresh copy of jobcheck's DML job scene names.
func DMLSceneNames() []string {
	return slices.Clone(allDMLSceneNames)
}

type keyInterval struct {
	start []byte
	end   []byte
	lsn   logentry.LSN
}

type dmlStopBarrier struct {
	lsn      logentry.LSN
	stopSeq  uint64
	terminal bool
	reason   string
}

type dmlChunkRecord struct {
	shard   ids.ShardID
	lsn     logentry.LSN
	jobID   ids.JobID
	stopSeq uint64
}

type dmlResumeRecord struct {
	lsn     logentry.LSN
	stopSeq uint64
}

type dmlActiveEntry struct {
	tenant keyspace.Tenant
	rec    jobfmt.JobRecord
	spec   jobfmt.DMLJobSpec
}

type dmlMetaJob struct {
	rec         jobfmt.JobRecord
	spec        jobfmt.DMLJobSpec
	payload     opt.Val[jobfmt.DMLExecPayload]
	succeeded   bool
	succeededAt logentry.LSN
	tableID     ids.ObjectID
}

type dmlShardJob struct {
	spec        jobfmt.DMLJobSpec
	tenant      keyspace.Tenant
	srcTableID  ids.ObjectID
	isGlobal    bool
	lastRec     opt.Val[jobfmt.JobRecord]
	intervals   []keyInterval
	chunks      []dmlChunkRecord
	barriers    []dmlStopBarrier
	resumes     []dmlResumeRecord
	succeeded   bool
	succeededAt logentry.LSN
}

type dmlCrossBucketProgress struct {
	bucket    uint16
	prog      jobfmt.JobProgress
	lsn       logentry.LSN
	intervals []keyInterval
	doneEnd   opt.Val[uint16]
}

type dmlCrossShardState struct {
	jobID      ids.JobID
	byBucket   map[uint16][]dmlCrossBucketProgress
	doneRanges [][2]uint16
	chunks     []dmlChunkRecord
}

// globalValVersion records one mutation to a SHARED table row or row_cell on
// the Global Shard at a Global-local LSN. None represents a deletion.
type globalValVersion struct {
	lsn logentry.LSN
	val opt.Val[[]byte]
}

type dmlShardState struct {
	shard         ids.ShardID
	kv            map[string][]byte
	tables        map[ids.ObjectID]*catalog.Table
	names         map[string]ids.ObjectID
	types         map[ids.ObjectID]*catalog.NominalType
	typeNames     map[string]ids.ObjectID
	streams       map[ids.ObjectID]*catalog.Stream
	streamNames   map[string]ids.ObjectID
	queues        map[ids.ObjectID]*catalog.Queue
	droppedTables map[ids.ObjectID]logentry.LSN
	activeDML     map[string]dmlActiveEntry
	jobs          map[ids.JobID]*dmlShardJob
	cross         map[ids.JobID]*dmlCrossShardState
	reservations  map[ids.ObjectID]catalog.DMLSlotReservation
	crossBarriers map[ids.JobID][]dmlStopBarrier
	crossResumes  map[ids.JobID][]dmlResumeRecord
	fences        map[keyspace.Tenant]keyspace.TenantFence
	dropReported  map[string]bool
}

func newDMLShardState(shard ids.ShardID) *dmlShardState {
	return &dmlShardState{
		shard:         shard,
		kv:            map[string][]byte{},
		tables:        map[ids.ObjectID]*catalog.Table{},
		names:         map[string]ids.ObjectID{},
		types:         map[ids.ObjectID]*catalog.NominalType{},
		typeNames:     map[string]ids.ObjectID{},
		streams:       map[ids.ObjectID]*catalog.Stream{},
		streamNames:   map[string]ids.ObjectID{},
		queues:        map[ids.ObjectID]*catalog.Queue{},
		droppedTables: map[ids.ObjectID]logentry.LSN{},
		activeDML:     map[string]dmlActiveEntry{},
		jobs:          map[ids.JobID]*dmlShardJob{},
		cross:         map[ids.JobID]*dmlCrossShardState{},
		reservations:  map[ids.ObjectID]catalog.DMLSlotReservation{},
		crossBarriers: map[ids.JobID][]dmlStopBarrier{},
		crossResumes:  map[ids.JobID][]dmlResumeRecord{},
		fences:        map[keyspace.Tenant]keyspace.TenantFence{},
		dropReported:  map[string]bool{},
	}
}

type dmlTracker struct {
	layout            sqlmodel.TenantLayout
	sm                shardmap.Map
	multiShard        bool
	findings          *checkcore.Findings
	metaKV            map[string][]byte
	metaTables        map[ids.ObjectID]*catalog.Table
	metaDroppedTables map[ids.ObjectID]logentry.LSN
	metaDropReported  map[string]bool
	metaDML           map[ids.JobID]*dmlMetaJob
	globalRows        map[ids.ObjectID]map[string][]globalValVersion
	globalCells       map[string][]globalValVersion
	shards            map[ids.ShardID]*dmlShardState
	stopAcks          []StopBarrierAck
}

func newDMLTracker(layout sqlmodel.TenantLayout, sm shardmap.Map, stopAcks []StopBarrierAck, f *checkcore.Findings) *dmlTracker {
	multi := false
	for _, r := range sm.Ranges {
		if r.ShardID != "" && r.ShardID != shardmap.MetaID && r.ShardID != shardmap.GlobalID {
			multi = true
			break
		}
	}
	if !multi {
		for _, pk := range slices.SortedFunc(maps.Keys(sm.Pins), func(a, b shardmap.Tenant) int {
			return cmp.Or(cmp.Compare(a.TypeID, b.TypeID), strings.Compare(a.ID, b.ID))
		}) {
			sid := sm.Pins[pk]
			if sid != "" && sid != shardmap.MetaID && sid != shardmap.GlobalID {
				multi = true
				break
			}
		}
	}
	return &dmlTracker{
		layout:            layout,
		sm:                sm,
		multiShard:        multi,
		findings:          f,
		metaKV:            map[string][]byte{},
		metaTables:        map[ids.ObjectID]*catalog.Table{},
		metaDroppedTables: map[ids.ObjectID]logentry.LSN{},
		metaDropReported:  map[string]bool{},
		metaDML:           map[ids.JobID]*dmlMetaJob{},
		globalRows:        map[ids.ObjectID]map[string][]globalValVersion{},
		globalCells:       map[string][]globalValVersion{},
		shards:            map[ids.ShardID]*dmlShardState{},
		stopAcks:          stopAcks,
	}
}

func (dt *dmlTracker) addViolation(invariant, format string, args ...any) {
	dt.findings.AddViolationIn(history.CheckNameHistory, invariant, format, args...)
}

func (dt *dmlTracker) isCrossTenantDML(jid ids.JobID) bool {
	mj, ok := dt.metaDML[jid]
	if !ok {
		return false
	}
	_, isCross := mj.spec.Scope.(jobfmt.DMLCrossTenant)
	return isCross
}

func (dt *dmlTracker) ensureMetaJob(jid ids.JobID) *dmlMetaJob {
	mj, ok := dt.metaDML[jid]
	if !ok {
		mj = &dmlMetaJob{}
		dt.metaDML[jid] = mj
	}
	return mj
}

func (dt *dmlTracker) checkDMLTransition(where string, prev, next jobfmt.JobRecord) {
	ps := prev.State()
	ns := next.State()
	if next.StopSeq < prev.StopSeq {
		dt.addViolation("JB-3", "%s DML job %s StopSeq regressed from %d to %d (%s -> %s)", where, next.ID, prev.StopSeq, next.StopSeq, ps, ns)
	}
	allowed := false
	switch ps {
	case jobfmt.JobStateRunning:
		allowed = ns == jobfmt.JobStateRunning ||
			ns == jobfmt.JobStatePaused ||
			ns == jobfmt.JobStateFailed ||
			ns == jobfmt.JobStateKilled ||
			ns == jobfmt.JobStateSucceeded
	case jobfmt.JobStatePaused:
		allowed = ns == jobfmt.JobStatePaused ||
			ns == jobfmt.JobStateRunning ||
			ns == jobfmt.JobStateKilled
	case jobfmt.JobStateFailed:
		allowed = ns == jobfmt.JobStateRunning ||
			ns == jobfmt.JobStateKilled
	case jobfmt.JobStateSucceeded, jobfmt.JobStateKilled:
		allowed = false
	}
	if !allowed {
		dt.addViolation("JB-3", "%s DML job %s made invalid state transition %s -> %s (stop_seq %d -> %d)", where, next.ID, ps, ns, prev.StopSeq, next.StopSeq)
	}
}

func lastJobPutByKey(muts []logentry.Mutation) map[string]int {
	var out map[string]int
	for i, m := range muts {
		put, ok := m.(logentry.TablePut)
		if !ok {
			continue
		}
		if bytes.HasPrefix(put.Key, keys.Job.Tag()) ||
			bytes.HasPrefix(put.Key, keys.TenantJob.Tag()) ||
			bytes.HasPrefix(put.Key, keys.ActiveDmlJob.Tag()) {
			if out == nil {
				out = map[string]int{}
			}
			out[string(put.Key)] = i
		}
	}
	return out
}

func (dt *dmlTracker) observeMetaFrame(fr RawFrame) error {
	lastPut := lastJobPutByKey(fr.Entry.Mutations)
	for i, m := range fr.Entry.Mutations {
		switch mm := m.(type) {
		case logentry.TablePut:
			dt.metaKV[string(mm.Key)] = bytes.Clone(mm.Value)
			switch {
			case bytes.HasPrefix(mm.Key, keys.Descriptor.Tag()):
				oid, err := catalog.DecodeDescriptorKey(mm.Key)
				if err != nil {
					return err
				}
				d, err := catalog.DecodeDescriptor(oid, mm.Value)
				if err != nil {
					return err
				}
				if tbl, ok := d.(*catalog.Table); ok {
					dt.metaTables[oid] = tbl
				}
			case bytes.HasPrefix(mm.Key, keys.Job.Tag()):
				if i != lastPut[string(mm.Key)] {
					continue
				}
				jid, err := keyspace.DecodeJobKey(mm.Key)
				if err != nil {
					return err
				}
				rec, err := jobfmt.DecodeJobRecord(mm.Value)
				if err != nil {
					return err
				}
				if dmlSpec, isDML := rec.Spec.(jobfmt.DMLJobSpec); isDML {
					mj := dt.ensureMetaJob(jid)
					prev := mj.rec
					hadPrev := !prev.ID.IsZero()
					if hadPrev {
						dt.checkDMLTransition(fmt.Sprintf("meta LSN %d", fr.LSN), prev, rec)
					}
					mj.rec = rec
					mj.spec = dmlSpec
					mj.tableID = dmlSpec.TargetTableID
					if rec.State() == jobfmt.JobStateSucceeded {
						mj.succeeded = true
						mj.succeededAt = fr.LSN
					}
				}
			case bytes.HasPrefix(mm.Key, keys.JobData.Tag()):
				tn, jid, err := keyspace.DecodeJobPayloadKey(mm.Key)
				if err != nil || tn.HasTenant() {
					continue
				}
				payload, err := jobfmt.DecodeDMLExecPayload(mm.Value)
				if err != nil {
					return fmt.Errorf("meta LSN %d invalid job_data payload for %s: %w", fr.LSN, jid, err)
				}
				mj := dt.ensureMetaJob(jid)
				mj.payload = opt.Some(payload)
			}
		case logentry.TableDelete:
			delete(dt.metaKV, string(mm.Key))
			if bytes.HasPrefix(mm.Key, keys.Descriptor.Tag()) {
				oid, err := catalog.DecodeDescriptorKey(mm.Key)
				if err != nil {
					return err
				}
				if _, wasTable := dt.metaTables[oid]; wasTable {
					dt.metaDroppedTables[oid] = fr.LSN
					delete(dt.metaTables, oid)
				}
			}
		case logentry.TableDeleteRange:
			deleteRangeFromMap(dt.metaKV, mm.Lower, mm.Upper)
		}
	}
	// Check post-drop Meta table_job_lease (0x29) invariant.
	if len(dt.metaDroppedTables) > 0 {
		for _, k := range slices.Sorted(maps.Keys(dt.metaKV)) {
			kb := []byte(k)
			if !bytes.HasPrefix(kb, keys.TableJobLease.Tag()) {
				continue
			}
			tid, _, err := keyspace.DecodeTableJobLeaseKey(kb)
			if err != nil {
				continue
			}
			dropLSN, dropped := dt.metaDroppedTables[tid]
			if !dropped {
				continue
			}
			reportKey := fmt.Sprintf("meta:%d:%x", tid, kb)
			if dt.metaDropReported[reportKey] {
				continue
			}
			dt.metaDropReported[reportKey] = true
			dt.addViolation("JB-3", "meta LSN %d still holds table_job_lease (0x29) %x for dropped table %d (dropped at meta LSN %d)", fr.LSN, kb, tid, dropLSN)
		}
	}
	return nil
}

func (dt *dmlTracker) observeDataFrame(sid ids.ShardID, fr RawFrame) error {
	st := dt.shards[sid]
	if st == nil {
		st = newDMLShardState(sid)
		dt.shards[sid] = st
	}
	if !fr.IsSync {
		if err := dt.checkDataChunkBeforeApply(st, fr); err != nil {
			return err
		}
	}
	if err := dt.applyDataFrame(st, fr); err != nil {
		return err
	}
	if sid == shardmap.GlobalID {
		dt.recordGlobalDeltas(st, fr)
	}
	dt.checkPostDropActiveDML(st, fr.LSN)
	return nil
}

func appendGlobalVersion(list []globalValVersion, lsn logentry.LSN, val opt.Val[[]byte]) []globalValVersion {
	if n := len(list); n > 0 && list[n-1].lsn == lsn {
		list[n-1].val = val
		return list
	}
	return append(list, globalValVersion{lsn: lsn, val: val})
}

func (dt *dmlTracker) recordGlobalDeltas(st *dmlShardState, fr RawFrame) {
	for _, m := range fr.Entry.Mutations {
		switch mm := m.(type) {
		case logentry.TablePut:
			switch {
			case bytes.HasPrefix(mm.Key, keys.TableRow.Tag()):
				_, oid, ok := keyspace.GroupID(mm.Key)
				if !ok {
					continue
				}
				tbl := st.tables[ids.ObjectID(oid)]
				if tbl == nil || !tbl.Shared {
					continue
				}
				rows := dt.globalRows[ids.ObjectID(oid)]
				if rows == nil {
					rows = map[string][]globalValVersion{}
					dt.globalRows[ids.ObjectID(oid)] = rows
				}
				ks := string(mm.Key)
				rows[ks] = appendGlobalVersion(rows[ks], fr.LSN, opt.Some(bytes.Clone(mm.Value)))
			case bytes.HasPrefix(mm.Key, keys.RowCell.Tag()):
				ks := string(mm.Key)
				dt.globalCells[ks] = appendGlobalVersion(dt.globalCells[ks], fr.LSN, opt.Some(bytes.Clone(mm.Value)))
			}
		case logentry.TableDelete:
			switch {
			case bytes.HasPrefix(mm.Key, keys.TableRow.Tag()):
				_, oid, ok := keyspace.GroupID(mm.Key)
				if !ok {
					continue
				}
				rows := dt.globalRows[ids.ObjectID(oid)]
				if rows == nil {
					continue
				}
				ks := string(mm.Key)
				if _, tracked := rows[ks]; tracked {
					rows[ks] = appendGlobalVersion(rows[ks], fr.LSN, opt.None[[]byte]())
				}
			case bytes.HasPrefix(mm.Key, keys.RowCell.Tag()):
				ks := string(mm.Key)
				if _, tracked := dt.globalCells[ks]; tracked {
					dt.globalCells[ks] = appendGlobalVersion(dt.globalCells[ks], fr.LSN, opt.None[[]byte]())
				}
			case bytes.HasPrefix(mm.Key, keys.Descriptor.Tag()):
				oid, err := catalog.DecodeDescriptorKey(mm.Key)
				if err != nil {
					continue
				}
				rows := dt.globalRows[oid]
				for _, ks := range slices.Sorted(maps.Keys(rows)) {
					rows[ks] = appendGlobalVersion(rows[ks], fr.LSN, opt.None[[]byte]())
				}
			}
		case logentry.TableDeleteRange:
			sp := keyspace.Span{Start: mm.Lower, End: mm.Upper}
			for _, oid := range slices.Sorted(maps.Keys(dt.globalRows)) {
				rows := dt.globalRows[oid]
				for _, ks := range slices.Sorted(maps.Keys(rows)) {
					if sp.Contains([]byte(ks)) {
						rows[ks] = appendGlobalVersion(rows[ks], fr.LSN, opt.None[[]byte]())
					}
				}
			}
			for _, ks := range slices.Sorted(maps.Keys(dt.globalCells)) {
				if sp.Contains([]byte(ks)) {
					dt.globalCells[ks] = appendGlobalVersion(dt.globalCells[ks], fr.LSN, opt.None[[]byte]())
				}
			}
		}
	}
}

func (dt *dmlTracker) checkPostDropActiveDML(st *dmlShardState, lsn logentry.LSN) {
	if len(st.droppedTables) == 0 || len(st.activeDML) == 0 {
		return
	}
	for _, ak := range slices.Sorted(maps.Keys(st.activeDML)) {
		ae := st.activeDML[ak]
		slots, err := ae.spec.SlotTableIDs()
		if err != nil {
			continue
		}
		for _, tid := range slots {
			dropLSN, dropped := st.droppedTables[tid]
			if !dropped {
				continue
			}
			reportKey := fmt.Sprintf("%s:%d:%s", st.shard, tid, ae.rec.ID)
			if st.dropReported[reportKey] {
				continue
			}
			st.dropReported[reportKey] = true
			dt.addViolation("JB-3", "shard %s LSN %d still holds active_dml_job (0x2a) %s for dropped table %d (dropped at LSN %d)", st.shard, lsn, ae.rec.ID, tid, dropLSN)
		}
	}
}

func appendUniqueBarrier(list []dmlStopBarrier, b dmlStopBarrier) []dmlStopBarrier {
	for _, prev := range list {
		if prev.lsn == b.lsn && prev.stopSeq == b.stopSeq && prev.terminal == b.terminal {
			return list
		}
	}
	return append(list, b)
}

func appendUniqueResume(list []dmlResumeRecord, r dmlResumeRecord) []dmlResumeRecord {
	for _, prev := range list {
		if prev.lsn == r.lsn && prev.stopSeq == r.stopSeq {
			return list
		}
	}
	return append(list, r)
}

func (dt *dmlTracker) applyDataFrame(st *dmlShardState, fr RawFrame) error {
	if fr.IsSync {
		for _, m := range fr.Entry.Mutations {
			del, ok := m.(logentry.TableDelete)
			if !ok || !bytes.HasPrefix(del.Key, keys.Descriptor.Tag()) {
				continue
			}
			oid, err := catalog.DecodeDescriptorKey(del.Key)
			if err != nil {
				return fmt.Errorf("jobcheck: shard %s LSN %d decode deleted descriptor key: %w", st.shard, fr.LSN, err)
			}
			if _, wasTable := st.tables[oid]; wasTable {
				st.droppedTables[oid] = fr.LSN
				for _, ak := range slices.Sorted(maps.Keys(st.activeDML)) {
					ae := st.activeDML[ak]
					if ae.spec.TargetTableID == oid || dmlSpecSourceID(ae.spec) == opt.Some(oid) {
						sj := st.jobs[ae.rec.ID]
						if sj != nil {
							sj.barriers = appendUniqueBarrier(sj.barriers, dmlStopBarrier{lsn: fr.LSN, stopSeq: ae.rec.StopSeq, terminal: true, reason: "DROP TABLE"})
						}
					}
				}
			}
			if res, hadRes := st.reservations[oid]; hadRes {
				st.crossBarriers[res.JobID] = appendUniqueBarrier(st.crossBarriers[res.JobID], dmlStopBarrier{lsn: fr.LSN, stopSeq: res.StopSeq, terminal: true, reason: "DROP TABLE"})
				delete(st.reservations, oid)
			}
		}
	}
	lastPut := lastJobPutByKey(fr.Entry.Mutations)
	for i, m := range fr.Entry.Mutations {
		switch mm := m.(type) {
		case logentry.TablePut:
			st.kv[string(mm.Key)] = bytes.Clone(mm.Value)
			switch {
			case bytes.HasPrefix(mm.Key, keys.Descriptor.Tag()):
				oid, err := catalog.DecodeDescriptorKey(mm.Key)
				if err != nil {
					return fmt.Errorf("jobcheck: shard %s LSN %d decode descriptor key: %w", st.shard, fr.LSN, err)
				}
				d, err := catalog.DecodeDescriptor(oid, mm.Value)
				if err != nil {
					return fmt.Errorf("jobcheck: shard %s LSN %d decode descriptor %d: %w", st.shard, fr.LSN, oid, err)
				}
				switch v := d.(type) {
				case *catalog.Table:
					if fr.IsSync {
						prevRes, hadPrevRes := st.reservations[oid]
						nextRes, hasNextRes := v.DMLReservation.Get()
						if hadPrevRes && (!hasNextRes || nextRes.JobID != prevRes.JobID) {
							st.crossBarriers[prevRes.JobID] = appendUniqueBarrier(st.crossBarriers[prevRes.JobID], dmlStopBarrier{lsn: fr.LSN, stopSeq: prevRes.StopSeq, terminal: true, reason: "RESERVATION CLEARED"})
						}
						switch {
						case hasNextRes && nextRes.Paused && (!hadPrevRes || nextRes.JobID != prevRes.JobID || !prevRes.Paused || nextRes.StopSeq > prevRes.StopSeq):
							st.crossBarriers[nextRes.JobID] = appendUniqueBarrier(st.crossBarriers[nextRes.JobID], dmlStopBarrier{lsn: fr.LSN, stopSeq: nextRes.StopSeq, terminal: false, reason: "PAUSE"})
						case hadPrevRes && hasNextRes && nextRes.JobID == prevRes.JobID && prevRes.Paused && !nextRes.Paused:
							st.crossResumes[nextRes.JobID] = appendUniqueResume(st.crossResumes[nextRes.JobID], dmlResumeRecord{lsn: fr.LSN, stopSeq: nextRes.StopSeq})
						}
						if hasNextRes {
							st.reservations[oid] = nextRes
						} else {
							delete(st.reservations, oid)
						}
					}
					st.tables[oid] = v
				case *catalog.NominalType:
					st.types[oid] = v
				case *catalog.Stream:
					st.streams[oid] = v
				case *catalog.Queue:
					st.queues[oid] = v
				}
			case bytes.HasPrefix(mm.Key, keys.Name.Tag()):
				ns, name, err := keyspace.DecodeNameKey(mm.Key)
				if err != nil {
					return fmt.Errorf("jobcheck: shard %s LSN %d decode name key: %w", st.shard, fr.LSN, err)
				}
				if ns != catalog.PublicID {
					continue
				}
				target, err := catalog.DecodeNameTarget(mm.Value)
				if err != nil {
					return fmt.Errorf("jobcheck: shard %s LSN %d decode name target: %w", st.shard, fr.LSN, err)
				}
				switch target.Kind {
				case catalog.KindTable:
					st.names[name] = target.ID
				case catalog.KindType:
					st.typeNames[name] = target.ID
				case catalog.KindStream, catalog.KindQueue:
					st.streamNames[name] = target.ID
				case catalog.KindNamespace, catalog.KindConsumer, catalog.KindSchedule:
				}
			case bytes.HasPrefix(mm.Key, keys.TenantFence.Tag()):
				kt, err := keyspace.DecodeTenantFenceKey(mm.Key)
				if err != nil {
					return fmt.Errorf("jobcheck: shard %s LSN %d decode tenant fence key: %w", st.shard, fr.LSN, err)
				}
				tf, err := keyspace.DecodeTenantFence(mm.Value)
				if err != nil {
					return fmt.Errorf("jobcheck: shard %s LSN %d decode tenant fence value: %w", st.shard, fr.LSN, err)
				}
				st.fences[kt] = tf
				for _, ak := range slices.Sorted(maps.Keys(st.activeDML)) {
					ae := st.activeDML[ak]
					if ae.tenant != kt {
						continue
					}
					if sc, ok := ae.spec.Scope.(jobfmt.DMLSingleTenant); ok {
						if bound, isBound := sc.Registration.(jobfmt.DMLRegistrationBoundTenant); isBound && bound.FenceTokenSHA256 != tf.TokenDigest {
							if sj := st.jobs[ae.rec.ID]; sj != nil {
								sj.barriers = appendUniqueBarrier(sj.barriers, dmlStopBarrier{lsn: fr.LSN, stopSeq: ae.rec.StopSeq, terminal: false, reason: "FENCE"})
							}
						}
					}
				}
			case bytes.HasPrefix(mm.Key, keys.ActiveDmlJob.Tag()):
				if i != lastPut[string(mm.Key)] {
					continue
				}
				kt, jid, err := keyspace.DecodeActiveDmlJobKey(mm.Key)
				if err != nil {
					return fmt.Errorf("jobcheck: shard %s LSN %d decode active_dml_job key: %w", st.shard, fr.LSN, err)
				}
				rec, err := jobfmt.DecodeJobRecord(mm.Value)
				if err != nil {
					return fmt.Errorf("jobcheck: shard %s LSN %d decode active_dml_job %s: %w", st.shard, fr.LSN, jid, err)
				}
				dmlSpec, isDML := rec.Spec.(jobfmt.DMLJobSpec)
				if !isDML {
					continue
				}
				prevAE, hadPrev := st.activeDML[string(mm.Key)]
				if hadPrev {
					dt.checkDMLTransition(fmt.Sprintf("shard %s LSN %d", st.shard, fr.LSN), prevAE.rec, rec)
				}
				st.activeDML[string(mm.Key)] = dmlActiveEntry{tenant: kt, rec: rec, spec: dmlSpec}
				srcID := dmlSpec.TargetTableID
				if s, ok := dmlSpecSourceID(dmlSpec).Get(); ok {
					srcID = s
				}
				_, isGlobal := dmlSpec.Scope.(jobfmt.DMLGlobal)
				sj := st.jobs[jid]
				if sj == nil {
					sj = &dmlShardJob{spec: dmlSpec, tenant: kt, srcTableID: srcID, isGlobal: isGlobal}
					st.jobs[jid] = sj
				} else {
					sj.spec = dmlSpec
					sj.srcTableID = srcID
				}
				sj.lastRec = opt.Some(rec)
				if hadPrev {
					ps := prevAE.rec.State()
					ns := rec.State()
					switch {
					case ps == jobfmt.JobStateRunning && ns == jobfmt.JobStatePaused:
						sj.barriers = appendUniqueBarrier(sj.barriers, dmlStopBarrier{lsn: fr.LSN, stopSeq: rec.StopSeq, terminal: false, reason: "PAUSE"})
					case ps == jobfmt.JobStateRunning && ns == jobfmt.JobStateFailed:
						sj.barriers = appendUniqueBarrier(sj.barriers, dmlStopBarrier{lsn: fr.LSN, stopSeq: rec.StopSeq, terminal: false, reason: "FAILED"})
					case (ps == jobfmt.JobStatePaused || ps == jobfmt.JobStateFailed) && ns == jobfmt.JobStateRunning:
						sj.resumes = appendUniqueResume(sj.resumes, dmlResumeRecord{lsn: fr.LSN, stopSeq: rec.StopSeq})
					case (ps == jobfmt.JobStateRunning || ps == jobfmt.JobStatePaused || ps == jobfmt.JobStateFailed) && ns == jobfmt.JobStateKilled:
						sj.barriers = appendUniqueBarrier(sj.barriers, dmlStopBarrier{lsn: fr.LSN, stopSeq: rec.StopSeq, terminal: true, reason: "KILL"})
					}
				}
			case bytes.HasPrefix(mm.Key, keys.TenantJob.Tag()), bytes.HasPrefix(mm.Key, keys.Job.Tag()):
				if i != lastPut[string(mm.Key)] {
					continue
				}
				var jid ids.JobID
				var err error
				if bytes.HasPrefix(mm.Key, keys.TenantJob.Tag()) {
					_, jid, err = keyspace.DecodeTenantJobKey(mm.Key)
				} else {
					jid, err = keyspace.DecodeJobKey(mm.Key)
				}
				if err != nil {
					return fmt.Errorf("jobcheck: shard %s LSN %d decode job key %x: %w", st.shard, fr.LSN, mm.Key, err)
				}
				rec, err := jobfmt.DecodeJobRecord(mm.Value)
				if err != nil {
					return fmt.Errorf("jobcheck: shard %s LSN %d decode job record %s: %w", st.shard, fr.LSN, jid, err)
				}
				if _, isDML := rec.Spec.(jobfmt.DMLJobSpec); !isDML {
					continue
				}
				sj := st.jobs[jid]
				if sj == nil {
					continue
				}
				if prev, hasPrev := sj.lastRec.Get(); hasPrev {
					dt.checkDMLTransition(fmt.Sprintf("shard %s LSN %d", st.shard, fr.LSN), prev, rec)
				}
				sj.lastRec = opt.Some(rec)
				switch rec.State() {
				case jobfmt.JobStateSucceeded:
					sj.succeeded = true
					sj.succeededAt = fr.LSN
					sj.barriers = appendUniqueBarrier(sj.barriers, dmlStopBarrier{lsn: fr.LSN, stopSeq: rec.StopSeq, terminal: true, reason: "SUCCEEDED"})
				case jobfmt.JobStateKilled:
					sj.barriers = appendUniqueBarrier(sj.barriers, dmlStopBarrier{lsn: fr.LSN, stopSeq: rec.StopSeq, terminal: true, reason: "KILL"})
				case jobfmt.JobStateFailed:
					sj.barriers = appendUniqueBarrier(sj.barriers, dmlStopBarrier{lsn: fr.LSN, stopSeq: rec.StopSeq, terminal: false, reason: "FAILED"})
				case jobfmt.JobStateRunning, jobfmt.JobStatePaused:
				}
			}
		case logentry.TableDelete:
			delete(st.kv, string(mm.Key))
			switch {
			case bytes.HasPrefix(mm.Key, keys.Descriptor.Tag()):
				oid, err := catalog.DecodeDescriptorKey(mm.Key)
				if err != nil {
					return fmt.Errorf("jobcheck: shard %s LSN %d decode deleted descriptor key: %w", st.shard, fr.LSN, err)
				}
				delete(st.tables, oid)
				delete(st.types, oid)
				delete(st.streams, oid)
				delete(st.queues, oid)
			case bytes.HasPrefix(mm.Key, keys.Name.Tag()):
				ns, name, err := keyspace.DecodeNameKey(mm.Key)
				if err != nil {
					return fmt.Errorf("jobcheck: shard %s LSN %d decode deleted name key: %w", st.shard, fr.LSN, err)
				}
				if ns != catalog.PublicID {
					continue
				}
				delete(st.names, name)
				delete(st.typeNames, name)
				delete(st.streamNames, name)
			case bytes.HasPrefix(mm.Key, keys.TenantFence.Tag()):
				kt, err := keyspace.DecodeTenantFenceKey(mm.Key)
				if err != nil {
					return fmt.Errorf("jobcheck: shard %s LSN %d decode deleted tenant fence key: %w", st.shard, fr.LSN, err)
				}
				delete(st.fences, kt)
				for _, ak := range slices.Sorted(maps.Keys(st.activeDML)) {
					ae := st.activeDML[ak]
					if ae.tenant != kt {
						continue
					}
					if sc, ok := ae.spec.Scope.(jobfmt.DMLSingleTenant); ok {
						if _, isBound := sc.Registration.(jobfmt.DMLRegistrationBoundTenant); isBound {
							if sj := st.jobs[ae.rec.ID]; sj != nil {
								sj.barriers = appendUniqueBarrier(sj.barriers, dmlStopBarrier{lsn: fr.LSN, stopSeq: ae.rec.StopSeq, terminal: false, reason: "UNFENCE"})
							}
						}
					}
				}
			case bytes.HasPrefix(mm.Key, keys.ActiveDmlJob.Tag()):
				delete(st.activeDML, string(mm.Key))
			}
		case logentry.TableDeleteRange:
			deleteRangeFromMap(st.kv, mm.Lower, mm.Upper)
			sp := keyspace.Span{Start: mm.Lower, End: mm.Upper}
			for _, ak := range slices.Sorted(maps.Keys(st.activeDML)) {
				if sp.Contains([]byte(ak)) {
					delete(st.activeDML, ak)
				}
			}
		}
	}
	return nil
}

func deleteRangeFromMap(m map[string][]byte, lower, upper []byte) {
	sp := keyspace.Span{Start: lower, End: upper}
	for _, k := range slices.Sorted(maps.Keys(m)) {
		if sp.Contains([]byte(k)) {
			delete(m, k)
		}
	}
}

func dmlSpecSourceID(spec jobfmt.DMLJobSpec) opt.Val[ids.ObjectID] {
	if ins, ok := spec.Statement.(jobfmt.DMLInsertSelect); ok {
		return opt.Some(ins.Source)
	}
	return opt.None[ids.ObjectID]()
}

func (dt *dmlTracker) checkDataChunkBeforeApply(st *dmlShardState, fr RawFrame) error {
	var (
		cursorPut  opt.Val[logentry.TablePut]
		progPut    opt.Val[logentry.TablePut]
		termDMLPut opt.Val[logentry.TablePut]
		termDMLRec opt.Val[jobfmt.JobRecord]
		termJobID  ids.JobID
		hasActive  bool
	)
	for _, m := range fr.Entry.Mutations {
		switch mm := m.(type) {
		case logentry.TablePut:
			switch {
			case bytes.HasPrefix(mm.Key, keys.JobData.Tag()):
				if _, _, derr := keyspace.DecodeJobRowCursorKey(mm.Key); derr == nil {
					cursorPut = opt.Some(mm)
				} else if _, _, perr := keyspace.DecodeJobPayloadKey(mm.Key); perr != nil {
					if _, _, serr := keyspace.DecodeJobStatementKey(mm.Key); serr != nil {
						return fmt.Errorf("jobcheck: shard %s LSN %d invalid job_data key %x: %w", st.shard, fr.LSN, mm.Key, derr)
					}
				}
			case bytes.HasPrefix(mm.Key, keys.JobProgress.Tag()):
				progPut = opt.Some(mm)
			case bytes.HasPrefix(mm.Key, keys.TenantJob.Tag()):
				_, jid, derr := keyspace.DecodeTenantJobKey(mm.Key)
				if derr != nil {
					return fmt.Errorf("jobcheck: shard %s LSN %d invalid tenant_job key %x: %w", st.shard, fr.LSN, mm.Key, derr)
				}
				rec, rerr := jobfmt.DecodeJobRecord(mm.Value)
				if rerr != nil {
					return fmt.Errorf("jobcheck: shard %s LSN %d invalid tenant_job record %s: %w", st.shard, fr.LSN, jid, rerr)
				}
				if _, isDML := rec.Spec.(jobfmt.DMLJobSpec); isDML && rec.State() == jobfmt.JobStateSucceeded {
					termDMLPut = opt.Some(mm)
					termDMLRec = opt.Some(rec)
					termJobID = jid
				}
			case bytes.HasPrefix(mm.Key, keys.Job.Tag()) && st.shard == shardmap.GlobalID:
				jid, derr := keyspace.DecodeJobKey(mm.Key)
				if derr != nil {
					return fmt.Errorf("jobcheck: shard %s LSN %d invalid job key %x: %w", st.shard, fr.LSN, mm.Key, derr)
				}
				rec, rerr := jobfmt.DecodeJobRecord(mm.Value)
				if rerr != nil {
					return fmt.Errorf("jobcheck: shard %s LSN %d invalid job record %s: %w", st.shard, fr.LSN, jid, rerr)
				}
				if _, isDML := rec.Spec.(jobfmt.DMLJobSpec); isDML && rec.State() == jobfmt.JobStateSucceeded {
					termDMLPut = opt.Some(mm)
					termDMLRec = opt.Some(rec)
					termJobID = jid
				}
			case bytes.HasPrefix(mm.Key, keys.ActiveDmlJob.Tag()):
				hasActive = true
			}
		}
	}
	// A control or register entry that touches 0x2a with no cursor, progress,
	// or SUCCEEDED record is not a chunk.
	if hasActive && !cursorPut.IsSome() && !progPut.IsSome() && !termDMLPut.IsSome() {
		return nil
	}
	// Cross-tenant DML chunk: identified by 0x27 put belonging to a DMLCrossTenant job.
	if pp, ok := progPut.Get(); ok {
		tt, bucket, keyJID, err := keyspace.DecodeJobProgressKey(pp.Key)
		if err != nil {
			return fmt.Errorf("jobcheck: shard %s LSN %d invalid job_progress key: %w", st.shard, fr.LSN, err)
		}
		prog, err := jobfmt.DecodeJobProgress(pp.Value)
		if err != nil {
			return fmt.Errorf("jobcheck: shard %s LSN %d invalid job_progress value: %w", st.shard, fr.LSN, err)
		}
		jid := prog.JobID
		if jid.IsZero() {
			jid = keyJID
		}
		if mj, isCross := dt.metaDML[jid]; isCross {
			if _, ok := mj.spec.Scope.(jobfmt.DMLCrossTenant); ok {
				return dt.checkCrossTenantChunk(st, fr, mj, tt, bucket, pp.Key, prog, cursorPut)
			}
		}
		// Non-DML (online DDL) backfill chunk is handled by existing jobcheck logic.
		return nil
	}
	// Single-partition DML chunk: identified by 0x2b(0x02) put or terminal SUCCEEDED put.
	if cp, ok := cursorPut.Get(); ok {
		kt, jid, err := keyspace.DecodeJobRowCursorKey(cp.Key)
		if err != nil {
			return fmt.Errorf("jobcheck: shard %s LSN %d invalid job_data cursor key: %w", st.shard, fr.LSN, err)
		}
		cur, err := jobfmt.DecodeJobRowCursor(cp.Value)
		if err != nil {
			return fmt.Errorf("jobcheck: shard %s LSN %d invalid job_data cursor value: %w", st.shard, fr.LSN, err)
		}
		return dt.checkSinglePartitionChunk(st, fr, kt, jid, opt.Some(cur), opt.None[jobfmt.JobRecord]())
	}
	if _, ok := termDMLPut.Get(); ok {
		rec, _ := termDMLRec.Get()
		dmlSpec, _ := rec.Spec.(jobfmt.DMLJobSpec)
		kt := keyspace.NoTenant()
		if sc, isSingle := dmlSpec.Scope.(jobfmt.DMLSingleTenant); isSingle {
			kt = keyspace.ForTenant(sc.Tenant.TypeID, sc.Tenant.ID)
		}
		return dt.checkSinglePartitionChunk(st, fr, kt, termJobID, opt.None[jobfmt.JobRowCursor](), termDMLRec)
	}
	return nil
}

func (dt *dmlTracker) checkDMLChunkKeyAllowlist(
	st *dmlShardState,
	fr RawFrame,
	jid ids.JobID,
	isCross bool,
	isTerminal bool,
	hasTenant bool,
	activeKey, payloadKey, cursorKey []byte,
) {
	isAllowedDataKey := func(k []byte) bool {
		return bytes.HasPrefix(k, keys.TableRow.Tag()) ||
			bytes.HasPrefix(k, keys.IndexEntry.Tag()) ||
			bytes.HasPrefix(k, keys.UniqueEntry.Tag()) ||
			bytes.HasPrefix(k, keys.RowIdMap.Tag()) ||
			bytes.HasPrefix(k, keys.RowCell.Tag()) ||
			bytes.HasPrefix(k, keys.ColumnarMark.Tag()) ||
			bytes.HasPrefix(k, keys.StreamEvent.Tag()) ||
			bytes.HasPrefix(k, keys.StreamMeta.Tag())
	}
	for _, m := range fr.Entry.Mutations {
		switch mm := m.(type) {
		case logentry.TablePut:
			k := mm.Key
			ok := isAllowedDataKey(k) ||
				bytes.HasPrefix(k, keys.RowIdCounter.Tag()) ||
				bytes.HasPrefix(k, keys.AutoIncrement.Tag())
			if !ok {
				if isCross {
					if bytes.HasPrefix(k, keys.JobProgress.Tag()) {
						ok = true
					} else if _, _, err := keyspace.DecodeJobRowCursorKey(k); err == nil {
						ok = true
					}
				} else {
					switch {
					case !isTerminal && bytes.Equal(k, cursorKey):
						ok = true
					case isTerminal && !hasTenant && st.shard == shardmap.GlobalID && bytes.HasPrefix(k, keys.Job.Tag()):
						ok = true
					case isTerminal && hasTenant && bytes.HasPrefix(k, keys.TenantJob.Tag()):
						ok = true
					}
				}
			}
			if !ok {
				dt.addViolation("JB-2", "shard %s LSN %d DML job %s wrote unexpected key %x", st.shard, fr.LSN, jid, k)
			}
		case logentry.TableDelete:
			k := mm.Key
			ok := isAllowedDataKey(k)
			if !ok {
				if isCross {
					if _, _, err := keyspace.DecodeJobRowCursorKey(k); err == nil {
						ok = true
					}
				} else if isTerminal {
					ok = bytes.Equal(k, activeKey) || bytes.Equal(k, payloadKey) || bytes.Equal(k, cursorKey)
				}
			}
			if !ok {
				dt.addViolation("JB-2", "shard %s LSN %d DML job %s deleted unexpected key %x", st.shard, fr.LSN, jid, k)
			}
		case logentry.TableDeleteRange:
			dt.addViolation("JB-2", "shard %s LSN %d DML job %s unexpectedly executed DeleteRange [%x, %x)", st.shard, fr.LSN, jid, mm.Lower, mm.Upper)
		case logentry.StreamAppend:
		}
	}
}

func (dt *dmlTracker) checkSinglePartitionChunk(
	st *dmlShardState,
	fr RawFrame,
	kt keyspace.Tenant,
	jid ids.JobID,
	nextCurOpt opt.Val[jobfmt.JobRowCursor],
	termRecOpt opt.Val[jobfmt.JobRecord],
) error {
	activeKey, err := keyspace.ActiveDmlJobKey(kt, jid)
	if err != nil {
		return err
	}
	payloadKey, err := keyspace.JobPayloadKey(kt, jid)
	if err != nil {
		return err
	}
	cursorKey, err := keyspace.JobRowCursorKey(kt, jid)
	if err != nil {
		return err
	}
	isTerminal := termRecOpt.IsSome()
	dt.checkDMLChunkKeyAllowlist(st, fr, jid, false, isTerminal, kt.HasTenant(), activeKey, payloadKey, cursorKey)

	ae, ok := st.activeDML[string(activeKey)]
	if !ok {
		dt.addViolation("JB-3", "shard %s LSN %d committed DML chunk for inactive job %s (no live 0x2a)", st.shard, fr.LSN, jid)
		return nil
	}
	spec := ae.spec
	rec := ae.rec
	srcTableID := spec.TargetTableID
	if s, hasSrc := dmlSpecSourceID(spec).Get(); hasSrc {
		srcTableID = s
	}
	_, isGlobal := spec.Scope.(jobfmt.DMLGlobal)
	if isGlobal {
		dt.findings.RecordScene(SceneDMLGlobalChecked, 1)
	} else {
		dt.findings.RecordScene(SceneDMLSingleTenantChecked, 1)
	}
	sj := st.jobs[jid]
	if sj == nil {
		sj = &dmlShardJob{spec: spec, tenant: kt, srcTableID: srcTableID, isGlobal: isGlobal}
		st.jobs[jid] = sj
	}

	if rec.State() != jobfmt.JobStateRunning {
		dt.addViolation("JB-3", "shard %s LSN %d committed DML chunk for job %s while active 0x2a is %s (stop_seq %d)", st.shard, fr.LSN, jid, rec.State(), rec.StopSeq)
	}

	stopSeq := rec.StopSeq
	if nextCur, hasCur := nextCurOpt.Get(); hasCur {
		stopSeq = nextCur.StopSeq
		if nextCur.StopSeq != rec.StopSeq {
			dt.addViolation("JB-3", "shard %s LSN %d DML chunk for job %s wrote stop_seq %d, active 0x2a has %d", st.shard, fr.LSN, jid, nextCur.StopSeq, rec.StopSeq)
		}
	} else if tr, hasTerm := termRecOpt.Get(); hasTerm {
		stopSeq = tr.StopSeq
		if tr.StopSeq != rec.StopSeq {
			dt.addViolation("JB-3", "shard %s LSN %d terminal DML chunk for job %s wrote stop_seq %d, active 0x2a has %d", st.shard, fr.LSN, jid, tr.StopSeq, rec.StopSeq)
		}
	}
	sj.chunks = append(sj.chunks, dmlChunkRecord{shard: st.shard, lsn: fr.LSN, jobID: jid, stopSeq: stopSeq})

	// Check JB-3 stop barriers (single-partition RESUME keeps StopSeq unchanged).
	dt.checkDMLChunkBarriers(st.shard, fr.LSN, jid, stopSeq, sj.barriers, sj.resumes, true)

	// Check JB-4 / TN-1 tenant isolation on ALL mutated row/index/unique/row_id_map/stream keys.
	var wantTenant opt.Val[keyspace.Tenant]
	if _, isSingle := spec.Scope.(jobfmt.DMLSingleTenant); isSingle {
		wantTenant = opt.Some(kt)
	}
	dt.checkChunkTenantIsolation(st, fr, jid, wantTenant)

	// Check TN-4 fence precondition against pre-commit 0x1e.
	if sc, isSingle := spec.Scope.(jobfmt.DMLSingleTenant); isSingle {
		dt.checkChunkFence(st, fr.LSN, jid, kt, sc.Registration)
	}

	// Decode 0x2b(0x01) payload.
	rawPayload, hasPayload := st.kv[string(payloadKey)]
	if !hasPayload {
		dt.addViolation("JB-2", "shard %s LSN %d DML chunk for job %s has no pre-commit 0x2b(0x01) payload", st.shard, fr.LSN, jid)
		return nil
	}
	payload, err := jobfmt.DecodeDMLExecPayload(rawPayload)
	if err != nil {
		return fmt.Errorf("jobcheck: shard %s LSN %d decode DML payload for %s: %w", st.shard, fr.LSN, jid, err)
	}

	// Decode pre-commit cursor C_prev and post-commit cursor C_next.
	rawPrev, hadPrev := st.kv[string(cursorKey)]
	var prevPK opt.Val[[]byte]
	if hadPrev {
		pc, perr := jobfmt.DecodeJobRowCursor(rawPrev)
		if perr != nil {
			return fmt.Errorf("jobcheck: shard %s LSN %d decode prior cursor for %s: %w", st.shard, fr.LSN, jid, perr)
		}
		prevPK = opt.Some(pc.PrimaryKey)
	}
	if isTerminal {
		deleted := map[string]bool{}
		for _, m := range fr.Entry.Mutations {
			if d, ok := m.(logentry.TableDelete); ok {
				deleted[string(d.Key)] = true
			}
		}
		if !deleted[string(activeKey)] {
			dt.addViolation("JB-3", "shard %s LSN %d terminal SUCCEEDED DML chunk for job %s did not delete active_dml_job (0x2a)", st.shard, fr.LSN, jid)
		}
		if !deleted[string(payloadKey)] {
			dt.addViolation("JB-3", "shard %s LSN %d terminal SUCCEEDED DML chunk for job %s did not delete job_data payload (0x2b/0x01)", st.shard, fr.LSN, jid)
		}
		if hadPrev && !deleted[string(cursorKey)] {
			dt.addViolation("JB-3", "shard %s LSN %d terminal SUCCEEDED DML chunk for job %s did not delete prior job_data cursor (0x2b/0x02)", st.shard, fr.LSN, jid)
		}
	}

	scope, err := tablekey.TableRowSpan(srcTableID, kt.Scope())
	if err != nil {
		return err
	}
	lo := scope.Start
	if pk, has := prevPK.Get(); has {
		prevKey, kerr := codec.TableRowKeyFromPK(srcTableID, kt, pk)
		if kerr != nil {
			return fmt.Errorf("jobcheck: shard %s LSN %d build prior row key for %s: %w", st.shard, fr.LSN, jid, kerr)
		}
		lo = codec.KeyAfter(prevKey)
	}

	var hi []byte
	if isTerminal {
		hi = scope.End
	} else {
		nextCur, _ := nextCurOpt.Get()
		if pk, has := prevPK.Get(); has && bytes.Compare(nextCur.PrimaryKey, pk) <= 0 {
			dt.addViolation("JB-2", "shard %s LSN %d DML chunk for job %s did not advance cursor strictly (prev=%x next=%x)", st.shard, fr.LSN, jid, pk, nextCur.PrimaryKey)
			return nil
		}
		nextKey, kerr := codec.TableRowKeyFromPK(srcTableID, kt, nextCur.PrimaryKey)
		if kerr != nil {
			return fmt.Errorf("jobcheck: shard %s LSN %d build next row key for %s: %w", st.shard, fr.LSN, jid, kerr)
		}
		hi = codec.KeyAfter(nextKey)
		if bytes.Compare(lo, hi) >= 0 {
			dt.addViolation("JB-2", "shard %s LSN %d DML chunk for job %s produced empty or backwards interval [%x, %x)", st.shard, fr.LSN, jid, lo, hi)
			return nil
		}
	}
	sj.intervals = append(sj.intervals, keyInterval{start: bytes.Clone(lo), end: bytes.Clone(hi), lsn: fr.LSN})

	// Replay DML statement strictly over source rows in (C_prev, C_next].
	return dt.replayAndCompareChunk(st, fr, jid, spec, payload, kt, srcTableID, lo, hi)
}
