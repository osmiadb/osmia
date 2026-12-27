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
	barriers    []dmlStopBarrier
	resumes     []dmlResumeRecord
	succeeded   bool
	succeededAt logentry.LSN
	tableID     ids.ObjectID
}

type dmlShardJob struct {
	spec        jobfmt.DMLJobSpec
	tenant      keyspace.Tenant
	srcTableID  ids.ObjectID
	isGlobal    bool
	intervals   []keyInterval
	chunks      []dmlChunkRecord
	barriers    []dmlStopBarrier
	resumes     []dmlResumeRecord
	succeeded   bool
	succeededAt logentry.LSN
	reachedEnd  bool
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

type dmlGlobalSnapshot struct {
	lsn    logentry.LSN
	tables map[ids.ObjectID]*catalog.Table
	rows   map[ids.ObjectID]map[string][]byte
	cells  map[string][]byte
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
	globalSnaps       []dmlGlobalSnapshot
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
		shards:            map[ids.ShardID]*dmlShardState{},
		stopAcks:          stopAcks,
	}
}

func (dt *dmlTracker) addViolation(invariant, format string, args ...any) {
	dt.findings.AddViolationIn(history.CheckNameHistory, invariant, format, args...)
}

func (dt *dmlTracker) ensureMetaJob(jid ids.JobID) *dmlMetaJob {
	mj, ok := dt.metaDML[jid]
	if !ok {
		mj = &dmlMetaJob{}
		dt.metaDML[jid] = mj
	}
	return mj
}

func (dt *dmlTracker) observeMetaFrame(fr RawFrame) error {
	for _, m := range fr.Entry.Mutations {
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
					mj.rec = rec
					mj.spec = dmlSpec
					mj.tableID = dmlSpec.TargetTableID
					if hadPrev {
						prevState := prev.State()
						nextState := rec.State()
						switch {
						case prevState == jobfmt.JobStateRunning && nextState == jobfmt.JobStatePaused:
							mj.barriers = append(mj.barriers, dmlStopBarrier{lsn: fr.LSN, stopSeq: prev.StopSeq, terminal: false, reason: "PAUSE"})
						case prevState == jobfmt.JobStatePaused && nextState == jobfmt.JobStateRunning:
							mj.resumes = append(mj.resumes, dmlResumeRecord{lsn: fr.LSN, stopSeq: rec.StopSeq})
						case (prevState == jobfmt.JobStateRunning || prevState == jobfmt.JobStatePaused) && nextState == jobfmt.JobStateKilled:
							mj.barriers = append(mj.barriers, dmlStopBarrier{lsn: fr.LSN, stopSeq: prev.StopSeq, terminal: true, reason: "KILL"})
						case prevState == jobfmt.JobStateRunning && nextState == jobfmt.JobStateFailed:
							mj.barriers = append(mj.barriers, dmlStopBarrier{lsn: fr.LSN, stopSeq: prev.StopSeq, terminal: true, reason: "FAILED"})
						case prevState == jobfmt.JobStateRunning && nextState == jobfmt.JobStateSucceeded:
							mj.succeeded = true
							mj.succeededAt = fr.LSN
							mj.barriers = append(mj.barriers, dmlStopBarrier{lsn: fr.LSN, stopSeq: rec.StopSeq, terminal: true, reason: "SUCCEEDED"})
						}
					} else if rec.State() == jobfmt.JobStateSucceeded {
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
					for _, jid := range slices.SortedFunc(maps.Keys(dt.metaDML), func(a, b ids.JobID) int { return a.Compare(b) }) {
						mj := dt.metaDML[jid]
						if mj.spec.TargetTableID == oid || dmlSpecSourceID(mj.spec) == opt.Some(oid) {
							mj.barriers = append(mj.barriers, dmlStopBarrier{lsn: fr.LSN, stopSeq: mj.rec.StopSeq, terminal: true, reason: "DROP TABLE"})
						}
					}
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
	dt.applyDataFrame(st, fr)
	if sid == shardmap.GlobalID {
		dt.recordGlobalSnapshot(st, fr.LSN)
	}
	dt.checkPostDropActiveDML(st, fr.LSN)
	return nil
}

func (dt *dmlTracker) recordGlobalSnapshot(st *dmlShardState, lsn logentry.LSN) {
	snap := dmlGlobalSnapshot{
		lsn:    lsn,
		tables: map[ids.ObjectID]*catalog.Table{},
		rows:   map[ids.ObjectID]map[string][]byte{},
		cells:  map[string][]byte{},
	}
	for _, id := range slices.Sorted(maps.Keys(st.tables)) {
		tbl := st.tables[id]
		if !tbl.Shared {
			continue
		}
		snap.tables[id] = tbl
		sp := catalog.RowSpan(id)
		var rows map[string][]byte
		for _, k := range slices.Sorted(maps.Keys(st.kv)) {
			if sp.Contains([]byte(k)) {
				if rows == nil {
					rows = map[string][]byte{}
				}
				rows[k] = st.kv[k]
			}
		}
		if len(rows) > 0 {
			snap.rows[id] = rows
		}
	}
	if len(snap.tables) > 0 {
		for _, k := range slices.Sorted(maps.Keys(st.kv)) {
			if bytes.HasPrefix([]byte(k), keys.RowCell.Tag()) {
				snap.cells[k] = st.kv[k]
			}
		}
	}
	dt.globalSnaps = append(dt.globalSnaps, snap)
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

func (dt *dmlTracker) applyDataFrame(st *dmlShardState, fr RawFrame) {
	if fr.IsSync {
		for _, m := range fr.Entry.Mutations {
			del, ok := m.(logentry.TableDelete)
			if !ok || !bytes.HasPrefix(del.Key, keys.Descriptor.Tag()) {
				continue
			}
			oid, err := catalog.DecodeDescriptorKey(del.Key)
			if err != nil {
				continue
			}
			if _, wasTable := st.tables[oid]; wasTable {
				st.droppedTables[oid] = fr.LSN
				for _, jid := range slices.SortedFunc(maps.Keys(st.jobs), func(a, b ids.JobID) int { return a.Compare(b) }) {
					sj := st.jobs[jid]
					if sj.spec.TargetTableID == oid || dmlSpecSourceID(sj.spec) == opt.Some(oid) {
						sj.barriers = append(sj.barriers, dmlStopBarrier{lsn: fr.LSN, stopSeq: highestKnownStopSeq(sj), terminal: true, reason: "DROP TABLE"})
					}
				}
			}
		}
	}
	for _, m := range fr.Entry.Mutations {
		switch mm := m.(type) {
		case logentry.TablePut:
			st.kv[string(mm.Key)] = bytes.Clone(mm.Value)
			switch {
			case bytes.HasPrefix(mm.Key, keys.Descriptor.Tag()):
				oid, err := catalog.DecodeDescriptorKey(mm.Key)
				if err != nil {
					continue
				}
				d, err := catalog.DecodeDescriptor(oid, mm.Value)
				if err != nil {
					continue
				}
				switch v := d.(type) {
				case *catalog.Table:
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
				if err != nil || ns != catalog.PublicID {
					continue
				}
				target, err := catalog.DecodeNameTarget(mm.Value)
				if err != nil {
					continue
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
					continue
				}
				tf, err := keyspace.DecodeTenantFence(mm.Value)
				if err != nil {
					continue
				}
				st.fences[kt] = tf
				for _, jid := range slices.SortedFunc(maps.Keys(st.jobs), func(a, b ids.JobID) int { return a.Compare(b) }) {
					sj := st.jobs[jid]
					if sj.tenant != kt {
						continue
					}
					if sc, ok := sj.spec.Scope.(jobfmt.DMLSingleTenant); ok {
						if bound, isBound := sc.Registration.(jobfmt.DMLRegistrationBoundTenant); isBound && bound.FenceTokenSHA256 != tf.TokenDigest {
							sj.barriers = append(sj.barriers, dmlStopBarrier{lsn: fr.LSN, stopSeq: highestKnownStopSeq(sj), terminal: true, reason: "FENCE"})
						}
					}
				}
			case bytes.HasPrefix(mm.Key, keys.ActiveDmlJob.Tag()):
				kt, jid, err := keyspace.DecodeActiveDmlJobKey(mm.Key)
				if err != nil {
					continue
				}
				rec, err := jobfmt.DecodeJobRecord(mm.Value)
				if err != nil {
					continue
				}
				dmlSpec, isDML := rec.Spec.(jobfmt.DMLJobSpec)
				if !isDML {
					continue
				}
				prevAE, hadPrev := st.activeDML[string(mm.Key)]
				st.activeDML[string(mm.Key)] = dmlActiveEntry{tenant: kt, rec: rec, spec: dmlSpec}
				sj := st.jobs[jid]
				if sj == nil {
					srcID := dmlSpec.TargetTableID
					if s, ok := dmlSpecSourceID(dmlSpec).Get(); ok {
						srcID = s
					}
					_, isGlobal := dmlSpec.Scope.(jobfmt.DMLGlobal)
					sj = &dmlShardJob{spec: dmlSpec, tenant: kt, srcTableID: srcID, isGlobal: isGlobal}
					st.jobs[jid] = sj
				}
				if hadPrev {
					ps := prevAE.rec.State()
					ns := rec.State()
					switch {
					case ps == jobfmt.JobStateRunning && ns == jobfmt.JobStatePaused:
						sj.barriers = append(sj.barriers, dmlStopBarrier{lsn: fr.LSN, stopSeq: prevAE.rec.StopSeq, terminal: false, reason: "PAUSE"})
					case ps == jobfmt.JobStatePaused && ns == jobfmt.JobStateRunning:
						sj.resumes = append(sj.resumes, dmlResumeRecord{lsn: fr.LSN, stopSeq: rec.StopSeq})
					case (ps == jobfmt.JobStateRunning || ps == jobfmt.JobStatePaused) && ns == jobfmt.JobStateKilled:
						sj.barriers = append(sj.barriers, dmlStopBarrier{lsn: fr.LSN, stopSeq: prevAE.rec.StopSeq, terminal: true, reason: "KILL"})
					case ps == jobfmt.JobStateRunning && ns == jobfmt.JobStateFailed:
						sj.barriers = append(sj.barriers, dmlStopBarrier{lsn: fr.LSN, stopSeq: prevAE.rec.StopSeq, terminal: true, reason: "FAILED"})
					}
				}
			case bytes.HasPrefix(mm.Key, keys.TenantJob.Tag()), bytes.HasPrefix(mm.Key, keys.Job.Tag()):
				var jid ids.JobID
				var err error
				if bytes.HasPrefix(mm.Key, keys.TenantJob.Tag()) {
					_, jid, err = keyspace.DecodeTenantJobKey(mm.Key)
				} else {
					jid, err = keyspace.DecodeJobKey(mm.Key)
				}
				if err != nil {
					continue
				}
				rec, err := jobfmt.DecodeJobRecord(mm.Value)
				if err != nil {
					continue
				}
				if _, isDML := rec.Spec.(jobfmt.DMLJobSpec); !isDML {
					continue
				}
				sj := st.jobs[jid]
				if sj == nil {
					continue
				}
				switch rec.State() {
				case jobfmt.JobStateSucceeded:
					sj.succeeded = true
					sj.succeededAt = fr.LSN
					sj.reachedEnd = true
					sj.barriers = append(sj.barriers, dmlStopBarrier{lsn: fr.LSN, stopSeq: rec.StopSeq, terminal: true, reason: "SUCCEEDED"})
				case jobfmt.JobStateKilled:
					sj.barriers = append(sj.barriers, dmlStopBarrier{lsn: fr.LSN, stopSeq: rec.StopSeq, terminal: true, reason: "KILL"})
				case jobfmt.JobStateFailed:
					sj.barriers = append(sj.barriers, dmlStopBarrier{lsn: fr.LSN, stopSeq: rec.StopSeq, terminal: true, reason: "FAILED"})
				case jobfmt.JobStateRunning, jobfmt.JobStatePaused:
				}
			}
		case logentry.TableDelete:
			delete(st.kv, string(mm.Key))
			switch {
			case bytes.HasPrefix(mm.Key, keys.Descriptor.Tag()):
				oid, err := catalog.DecodeDescriptorKey(mm.Key)
				if err != nil {
					continue
				}
				delete(st.tables, oid)
				delete(st.types, oid)
				delete(st.streams, oid)
				delete(st.queues, oid)
			case bytes.HasPrefix(mm.Key, keys.Name.Tag()):
				ns, name, err := keyspace.DecodeNameKey(mm.Key)
				if err != nil || ns != catalog.PublicID {
					continue
				}
				delete(st.names, name)
				delete(st.typeNames, name)
				delete(st.streamNames, name)
			case bytes.HasPrefix(mm.Key, keys.TenantFence.Tag()):
				kt, err := keyspace.DecodeTenantFenceKey(mm.Key)
				if err != nil {
					continue
				}
				delete(st.fences, kt)
				for _, jid := range slices.SortedFunc(maps.Keys(st.jobs), func(a, b ids.JobID) int { return a.Compare(b) }) {
					sj := st.jobs[jid]
					if sj.tenant != kt {
						continue
					}
					if sc, ok := sj.spec.Scope.(jobfmt.DMLSingleTenant); ok {
						if _, isBound := sc.Registration.(jobfmt.DMLRegistrationBoundTenant); isBound {
							sj.barriers = append(sj.barriers, dmlStopBarrier{lsn: fr.LSN, stopSeq: highestKnownStopSeq(sj), terminal: true, reason: "UNFENCE"})
						}
					}
				}
			case bytes.HasPrefix(mm.Key, keys.ActiveDmlJob.Tag()):
				delete(st.activeDML, string(mm.Key))
			}
		case logentry.TableDeleteRange:
			deleteRangeFromMap(st.kv, mm.Lower, mm.Upper)
			for _, ak := range slices.Sorted(maps.Keys(st.activeDML)) {
				sp := keyspace.Span{Start: mm.Lower, End: mm.Upper}
				if sp.Contains([]byte(ak)) {
					delete(st.activeDML, ak)
				}
			}
		}
	}
}

func deleteRangeFromMap(m map[string][]byte, lower, upper []byte) {
	sp := keyspace.Span{Start: lower, End: upper}
	for _, k := range slices.Sorted(maps.Keys(m)) {
		if sp.Contains([]byte(k)) {
			delete(m, k)
		}
	}
}

func highestKnownStopSeq(sj *dmlShardJob) uint64 {
	var best uint64
	for _, c := range sj.chunks {
		if c.stopSeq > best {
			best = c.stopSeq
		}
	}
	for _, b := range sj.barriers {
		if b.stopSeq > best {
			best = b.stopSeq
		}
	}
	return best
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
		termDMLKey []byte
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
				}
			case bytes.HasPrefix(mm.Key, keys.JobProgress.Tag()):
				progPut = opt.Some(mm)
			case bytes.HasPrefix(mm.Key, keys.TenantJob.Tag()):
				_, jid, derr := keyspace.DecodeTenantJobKey(mm.Key)
				if derr != nil {
					continue
				}
				rec, rerr := jobfmt.DecodeJobRecord(mm.Value)
				if rerr != nil {
					continue
				}
				if _, isDML := rec.Spec.(jobfmt.DMLJobSpec); isDML && rec.State() == jobfmt.JobStateSucceeded {
					termDMLPut = opt.Some(mm)
					termDMLRec = opt.Some(rec)
					termDMLKey = mm.Key
					termJobID = jid
				}
			case bytes.HasPrefix(mm.Key, keys.Job.Tag()) && st.shard == shardmap.GlobalID:
				jid, derr := keyspace.DecodeJobKey(mm.Key)
				if derr != nil {
					continue
				}
				rec, rerr := jobfmt.DecodeJobRecord(mm.Value)
				if rerr != nil {
					continue
				}
				if _, isDML := rec.Spec.(jobfmt.DMLJobSpec); isDML && rec.State() == jobfmt.JobStateSucceeded {
					termDMLPut = opt.Some(mm)
					termDMLRec = opt.Some(rec)
					termDMLKey = mm.Key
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
		return dt.checkSinglePartitionChunk(st, fr, kt, jid, opt.Some(cp.Key), opt.Some(cur), opt.None[jobfmt.JobRecord]())
	}
	if _, ok := termDMLPut.Get(); ok {
		_ = termDMLKey
		rec, _ := termDMLRec.Get()
		dmlSpec, _ := rec.Spec.(jobfmt.DMLJobSpec)
		kt := keyspace.NoTenant()
		if sc, isSingle := dmlSpec.Scope.(jobfmt.DMLSingleTenant); isSingle {
			kt = keyspace.ForTenant(sc.Tenant.TypeID, sc.Tenant.ID)
		}
		return dt.checkSinglePartitionChunk(st, fr, kt, termJobID, opt.None[[]byte](), opt.None[jobfmt.JobRowCursor](), termDMLRec)
	}
	return nil
}

func (dt *dmlTracker) checkSinglePartitionChunk(
	st *dmlShardState,
	fr RawFrame,
	kt keyspace.Tenant,
	jid ids.JobID,
	cursorKeyOpt opt.Val[[]byte],
	nextCurOpt opt.Val[jobfmt.JobRowCursor],
	termRecOpt opt.Val[jobfmt.JobRecord],
) error {
	activeKey, err := keyspace.ActiveDmlJobKey(kt, jid)
	if err != nil {
		return err
	}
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
	sj := st.jobs[jid]
	if sj == nil {
		sj = &dmlShardJob{spec: spec, tenant: kt, srcTableID: srcTableID, isGlobal: isGlobal}
		st.jobs[jid] = sj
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

	// Check JB-3 stop barriers (including PAUSE, KILL, FAILED, DROP, FENCE, UNFENCE).
	dt.checkDMLChunkBarriers(st.shard, fr.LSN, jid, stopSeq, sj.barriers, sj.resumes)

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
	payloadKey, err := keyspace.JobPayloadKey(kt, jid)
	if err != nil {
		return err
	}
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
	cursorKey, err := keyspace.JobRowCursorKey(kt, jid)
	if err != nil {
		return err
	}
	var prevPK opt.Val[[]byte]
	if rawPrev, hadPrev := st.kv[string(cursorKey)]; hadPrev {
		pc, perr := jobfmt.DecodeJobRowCursor(rawPrev)
		if perr != nil {
			return fmt.Errorf("jobcheck: shard %s LSN %d decode prior cursor for %s: %w", st.shard, fr.LSN, jid, perr)
		}
		prevPK = opt.Some(pc.PrimaryKey)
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

	isTerminal := termRecOpt.IsSome()
	var hi []byte
	if isTerminal {
		hi = scope.End
		sj.reachedEnd = true
	} else {
		nextCur, _ := nextCurOpt.Get()
		_ = cursorKeyOpt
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

func (dt *dmlTracker) checkCrossTenantChunk(
	st *dmlShardState,
	fr RawFrame,
	mj *dmlMetaJob,
	tt ids.TenantTypeID,
	bucket uint16,
	progKey []byte,
	prog jobfmt.JobProgress,
	cursorPut opt.Val[logentry.TablePut],
) error {
	jid := mj.rec.ID
	cs := st.cross[jid]
	if cs == nil {
		cs = &dmlCrossShardState{jobID: jid, byBucket: map[uint16][]dmlCrossBucketProgress{}}
		st.cross[jid] = cs
	}
	cs.chunks = append(cs.chunks, dmlChunkRecord{shard: st.shard, lsn: fr.LSN, jobID: jid, stopSeq: prog.StopSeq})
	dt.checkDMLChunkBarriers(st.shard, fr.LSN, jid, prog.StopSeq, mj.barriers, mj.resumes)

	var prior opt.Val[jobfmt.JobProgress]
	if hist := cs.byBucket[bucket]; len(hist) > 0 {
		prior = opt.Some(hist[len(hist)-1].prog)
	} else if rawPrior, ok := st.kv[string(progKey)]; ok {
		pp, perr := jobfmt.DecodeJobProgress(rawPrior)
		if perr == nil {
			prior = opt.Some(pp)
		}
	}

	srcTableID := mj.spec.TargetTableID
	if s, hasSrc := dmlSpecSourceID(mj.spec).Get(); hasSrc {
		srcTableID = s
	}
	bp := dmlCrossBucketProgress{bucket: bucket, prog: prog, lsn: fr.LSN}

	switch cur := prog.Cursor.(type) {
	case jobfmt.CursorBucketDone:
		if cur.ThroughBucket < bucket || cur.ThroughBucket >= keyspace.BucketCount {
			dt.addViolation("JB-1", "shard %s LSN %d cross-tenant DML job %s wrote invalid CursorBucketDone through %d for bucket %d", st.shard, fr.LSN, jid, cur.ThroughBucket, bucket)
			return nil
		}
		if p, has := prior.Get(); has {
			if pd, isDone := p.Cursor.(jobfmt.CursorBucketDone); isDone && pd.ThroughBucket >= cur.ThroughBucket {
				dt.addViolation("JB-2", "shard %s LSN %d cross-tenant DML job %s did not advance CursorBucketDone (prev=%d next=%d)", st.shard, fr.LSN, jid, pd.ThroughBucket, cur.ThroughBucket)
			}
		}
		gapStart, err := crossBucketGapStart(srcTableID, tt, bucket, prior)
		if err != nil {
			return err
		}
		endSpan, err := tablekey.TableRowSpan(srcTableID, keyspace.BucketsForType(tt, bucket, cur.ThroughBucket+1))
		if err != nil {
			return err
		}
		if hasAnyRowInSpan(st.kv, gapStart, endSpan.End) {
			dt.addViolation("JB-2", "shard %s LSN %d cross-tenant DML job %s marked buckets [%d..%d] done while source rows exist in [%x, %x)", st.shard, fr.LSN, jid, bucket, cur.ThroughBucket, gapStart, endSpan.End)
		}
		dt.assertNoDataOrStreamMutations(st.shard, fr, jid, "empty cross-tenant bucket span")
		bp.doneEnd = opt.Some(cur.ThroughBucket)
		cs.doneRanges = append(cs.doneRanges, [2]uint16{bucket, cur.ThroughBucket})
		cs.byBucket[bucket] = append(cs.byBucket[bucket], bp)
		return nil

	case jobfmt.CursorAfterTenant:
		kt := keyspace.ForTenant(tt, cur.TenantID)
		tSpan, err := tablekey.TableRowSpan(srcTableID, kt.Scope())
		if err != nil {
			return err
		}
		// Purged mid-job check: prior CursorAfterRow for same tenant with no 0x2b(0x02).
		cursorKey, err := keyspace.JobRowCursorKey(kt, jid)
		if err != nil {
			return err
		}
		rawPrevCur, hadPrevCur := st.kv[string(cursorKey)]
		if p, has := prior.Get(); has {
			if par, isAR := p.Cursor.(jobfmt.CursorAfterRow); isAR && par.TenantID == opt.Some(cur.TenantID) && !hadPrevCur && len(par.PrimaryKey) == 0 {
				dt.assertNoDataOrStreamMutations(st.shard, fr, jid, "purged tenant skip")
				bp.intervals = append(bp.intervals, keyInterval{start: tSpan.Start, end: tSpan.End, lsn: fr.LSN})
				cs.byBucket[bucket] = append(cs.byBucket[bucket], bp)
				return nil
			}
		}
		// Newly discovered tenant that vanished before chunk execution (0 rows).
		if !hadPrevCur && !hasAnyRowInSpan(st.kv, tSpan.Start, tSpan.End) {
			dt.assertNoDataOrStreamMutations(st.shard, fr, jid, "vanished tenant skip")
			bp.intervals = append(bp.intervals, keyInterval{start: tSpan.Start, end: tSpan.End, lsn: fr.LSN})
			cs.byBucket[bucket] = append(cs.byBucket[bucket], bp)
			return nil
		}
		dt.checkChunkTenantIsolation(st, fr, jid, opt.Some(kt))
		dt.checkChunkFence(st, fr.LSN, jid, kt, jobfmt.DMLRegistrationUnbound{})
		lo := tSpan.Start
		if hadPrevCur {
			pc, perr := jobfmt.DecodeJobRowCursor(rawPrevCur)
			if perr != nil {
				return fmt.Errorf("jobcheck: shard %s LSN %d decode prior cross cursor: %w", st.shard, fr.LSN, perr)
			}
			pkKey, kerr := codec.TableRowKeyFromPK(srcTableID, kt, pc.PrimaryKey)
			if kerr != nil {
				return kerr
			}
			lo = codec.KeyAfter(pkKey)
		}
		payload, hasPayload := mj.payload.Get()
		if !hasPayload {
			dt.addViolation("JB-2", "shard %s LSN %d cross-tenant DML job %s missing Meta 0x2b(0x01) payload", st.shard, fr.LSN, jid)
			return nil
		}
		bp.intervals = append(bp.intervals, keyInterval{start: bytes.Clone(lo), end: bytes.Clone(tSpan.End), lsn: fr.LSN})
		cs.byBucket[bucket] = append(cs.byBucket[bucket], bp)
		return dt.replayAndCompareChunk(st, fr, jid, mj.spec, payload, kt, srcTableID, lo, tSpan.End)

	case jobfmt.CursorAfterRow:
		tid, hasTID := cur.TenantID.Get()
		if !hasTID {
			dt.addViolation("JB-2", "shard %s LSN %d cross-tenant DML job %s wrote CursorAfterRow without tenant_id", st.shard, fr.LSN, jid)
			return nil
		}
		kt := keyspace.ForTenant(tt, tid)
		dt.checkChunkTenantIsolation(st, fr, jid, opt.Some(kt))
		dt.checkChunkFence(st, fr.LSN, jid, kt, jobfmt.DMLRegistrationUnbound{})
		cp, hasCP := cursorPut.Get()
		if !hasCP {
			dt.addViolation("JB-2", "shard %s LSN %d cross-tenant DML job %s wrote CursorAfterRow without 0x2b(0x02) put", st.shard, fr.LSN, jid)
			return nil
		}
		nextCur, err := jobfmt.DecodeJobRowCursor(cp.Value)
		if err != nil {
			return fmt.Errorf("jobcheck: shard %s LSN %d decode cross cursor put: %w", st.shard, fr.LSN, err)
		}
		tSpan, err := tablekey.TableRowSpan(srcTableID, kt.Scope())
		if err != nil {
			return err
		}
		cursorKey, err := keyspace.JobRowCursorKey(kt, jid)
		if err != nil {
			return err
		}
		lo := tSpan.Start
		if rawPrev, hadPrev := st.kv[string(cursorKey)]; hadPrev {
			pc, perr := jobfmt.DecodeJobRowCursor(rawPrev)
			if perr != nil {
				return perr
			}
			if bytes.Compare(nextCur.PrimaryKey, pc.PrimaryKey) <= 0 {
				dt.addViolation("JB-2", "shard %s LSN %d cross-tenant DML job %s did not advance cursor strictly (prev=%x next=%x)", st.shard, fr.LSN, jid, pc.PrimaryKey, nextCur.PrimaryKey)
				return nil
			}
			pkKey, kerr := codec.TableRowKeyFromPK(srcTableID, kt, pc.PrimaryKey)
			if kerr != nil {
				return kerr
			}
			lo = codec.KeyAfter(pkKey)
		}
		nextKey, err := codec.TableRowKeyFromPK(srcTableID, kt, nextCur.PrimaryKey)
		if err != nil {
			return err
		}
		hi := codec.KeyAfter(nextKey)
		payload, hasPayload := mj.payload.Get()
		if !hasPayload {
			dt.addViolation("JB-2", "shard %s LSN %d cross-tenant DML job %s missing Meta 0x2b(0x01) payload", st.shard, fr.LSN, jid)
			return nil
		}
		bp.intervals = append(bp.intervals, keyInterval{start: bytes.Clone(lo), end: bytes.Clone(hi), lsn: fr.LSN})
		cs.byBucket[bucket] = append(cs.byBucket[bucket], bp)
		return dt.replayAndCompareChunk(st, fr, jid, mj.spec, payload, kt, srcTableID, lo, hi)

	case jobfmt.CursorNotStarted:
		dt.addViolation("JB-2", "shard %s LSN %d cross-tenant DML job %s committed CursorNotStarted", st.shard, fr.LSN, jid)
		return nil
	default:
		return fmt.Errorf("jobcheck: unexpected progress cursor %T", prog.Cursor)
	}
}
