package txmodel

import (
	"bytes"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/history"
)

// JobCommit is the sealed set of markerless background-DDL and job-lifecycle
// WAL commit shapes classified from committed entries.
type JobCommit interface {
	acceptJobCommit(jobCommitVisitor)
	IsClientOp() bool
}

// JobCommitCases handles every JobCommit variant exhaustively.
//
//exhaustruct:enforce
type JobCommitCases[R any] struct {
	Register        func(JobRegisterCommit) R
	Control         func(JobControlCommit) R
	Stage           func(JobStageCommit) R
	BackfillChunk   func(JobBackfillChunkCommit) R
	ProgressCleanup func(JobProgressCleanupCommit) R
	RetentionGC     func(JobRetentionGCCommit) R
}

type jobCommitVisitor interface {
	register(JobRegisterCommit)
	control(JobControlCommit)
	stage(JobStageCommit)
	backfillChunk(JobBackfillChunkCommit)
	progressCleanup(JobProgressCleanupCommit)
	retentionGC(JobRetentionGCCommit)
}

type jobCommitMatcher[R any] struct {
	cases JobCommitCases[R]
	out   R
}

func (m *jobCommitMatcher[R]) register(c JobRegisterCommit) { m.out = m.cases.Register(c) }
func (m *jobCommitMatcher[R]) control(c JobControlCommit)   { m.out = m.cases.Control(c) }
func (m *jobCommitMatcher[R]) stage(c JobStageCommit)       { m.out = m.cases.Stage(c) }
func (m *jobCommitMatcher[R]) backfillChunk(c JobBackfillChunkCommit) {
	m.out = m.cases.BackfillChunk(c)
}
func (m *jobCommitMatcher[R]) progressCleanup(c JobProgressCleanupCommit) {
	m.out = m.cases.ProgressCleanup(c)
}
func (m *jobCommitMatcher[R]) retentionGC(c JobRetentionGCCommit) { m.out = m.cases.RetentionGC(c) }

// MatchJobCommit dispatches jc exhaustively over c.
func MatchJobCommit[R any](jc JobCommit, c JobCommitCases[R]) R {
	m := &jobCommitMatcher[R]{cases: c}
	jc.acceptJobCommit(m)
	return m.out
}

// JobCommitMeta carries correlation metadata shared across job commit shapes.
type JobCommitMeta struct {
	JobID          ids.JobID
	Stage          opt.Val[catalog.SchemaStage]
	StopSeq        uint64
	Paused         bool
	BucketSpan     keyspace.Span
	CatalogVersion logentry.LSN
	LocalLSN       logentry.LSN
}

// JobStageAction distinguishes the four autonomous Meta DDL stage commits.
type JobStageAction uint8

const (
	JobStagePromote JobStageAction = iota + 1
	JobStageFinalize
	JobStageFail
	JobStageProgress
)

// JobRegisterCommit represents a StartJob Meta commit attaching PendingDDL and
// creating an initial RUNNING 0x06 job record.
type JobRegisterCommit struct {
	Meta    JobCommitMeta
	Record  jobfmt.JobRecord
	TableID ids.ObjectID
}

func (c JobRegisterCommit) acceptJobCommit(v jobCommitVisitor) { v.register(c) }
func (JobRegisterCommit) IsClientOp() bool                     { return true }

// JobControlCommit represents a PAUSE JOB, RESUME JOB, or KILL JOB Meta commit.
type JobControlCommit struct {
	Meta    JobCommitMeta
	Prev    jobfmt.JobRecord
	Record  jobfmt.JobRecord
	TableID ids.ObjectID
}

func (c JobControlCommit) acceptJobCommit(v jobCommitVisitor) { v.control(c) }
func (JobControlCommit) IsClientOp() bool                     { return true }

// JobStageCommit represents an autonomous Meta DDL stage transition
// (promote, finalize, fail, or progress update).
type JobStageCommit struct {
	Meta    JobCommitMeta
	Action  JobStageAction
	Prev    opt.Val[jobfmt.JobRecord]
	Record  opt.Val[jobfmt.JobRecord]
	TableID ids.ObjectID
}

func (c JobStageCommit) acceptJobCommit(v jobCommitVisitor) { v.stage(c) }
func (JobStageCommit) IsClientOp() bool                     { return false }

// JobBackfillChunkCommit represents a Data Shard backfill or validation chunk
// writing 0x27 job_progress and strictly scoped auxiliary/row writes.
type JobBackfillChunkCommit struct {
	Meta         JobCommitMeta
	TableID      ids.ObjectID
	TenantTypeID ids.TenantTypeID
	Bucket       uint16
	Progress     jobfmt.JobProgress
}

func (c JobBackfillChunkCommit) acceptJobCommit(v jobCommitVisitor) { v.backfillChunk(c) }
func (JobBackfillChunkCommit) IsClientOp() bool                     { return false }

// JobProgressCleanupCommit represents an orphan 0x27 job_progress sweep on a
// Data Shard.
type JobProgressCleanupCommit struct {
	CatalogVersion logentry.LSN
	LocalLSN       logentry.LSN
	JobIDs         []ids.JobID
}

func (c JobProgressCleanupCommit) acceptJobCommit(v jobCommitVisitor) { v.progressCleanup(c) }
func (JobProgressCleanupCommit) IsClientOp() bool                     { return false }

// JobRetentionGCCommit represents finished 0x06 job record eviction.
type JobRetentionGCCommit struct {
	CatalogVersion logentry.LSN
	LocalLSN       logentry.LSN
	JobIDs         []ids.JobID
}

func (c JobRetentionGCCommit) acceptJobCommit(v jobCommitVisitor) { v.retentionGC(c) }
func (JobRetentionGCCommit) IsClientOp() bool                     { return false }

// CollapseJobMutations collapses repeated TablePut writes to the same job key
// (such as stampJobSend placeholder + finalized timestamp writes) into the
// last write per job ID, plus deleted job IDs.
func collapseJobMutations(muts []logentry.Mutation) (puts map[ids.JobID]jobfmt.JobRecord, dels []ids.JobID, err error) {
	puts = map[ids.JobID]jobfmt.JobRecord{}
	for _, mut := range muts {
		switch mm := mut.(type) {
		case logentry.TablePut:
			jid, derr := keyspace.DecodeJobKey(mm.Key)
			if derr != nil {
				return nil, nil, fmt.Errorf("invalid job key %x: %w", mm.Key, derr)
			}
			rec, rerr := jobfmt.DecodeJobRecord(mm.Value)
			if rerr != nil {
				return nil, nil, fmt.Errorf("invalid job record for %s: %w", jid, rerr)
			}
			if rec.ID != jid {
				return nil, nil, fmt.Errorf("job key %s holds record ID %s", jid, rec.ID)
			}
			puts[jid] = rec
		case logentry.TableDelete:
			jid, derr := keyspace.DecodeJobKey(mm.Key)
			if derr != nil {
				return nil, nil, fmt.Errorf("invalid deleted job key %x: %w", mm.Key, derr)
			}
			delete(puts, jid)
			dels = append(dels, jid)
		default:
			return nil, nil, fmt.Errorf("unexpected job mutation %T", mut)
		}
	}
	return puts, dels, nil
}

func (m *Model) applyJobMutations(muts []logentry.Mutation) {
	if len(muts) == 0 {
		return
	}
	puts, dels, err := collapseJobMutations(muts)
	if err != nil {
		return
	}
	for _, jid := range dels {
		delete(m.jobRecords, jid)
	}
	for _, jid := range slices.SortedFunc(maps.Keys(puts), func(a, b ids.JobID) int { return a.Compare(b) }) {
		m.jobRecords[jid] = puts[jid]
	}
}

// JobRecord returns the latest committed Meta job record for jid, if known.
func (m *Model) JobRecord(jid ids.JobID) (jobfmt.JobRecord, bool) {
	rec, ok := m.jobRecords[jid]
	return rec, ok
}

// ClassifyJobCommit classifies a markerless entry into one of the six sealed
// JobCommit variants, or returns (nil, false) when the entry is not a job
// commit.
func ClassifyJobCommit(m *Model, _ ids.ShardID, localLSN, catVer logentry.LSN, ch *EntryChanges) (JobCommit, bool) {
	if len(ch.JobProgress) > 0 {
		hasPut := false
		hasDel := false
		var delIDs []ids.JobID
		var firstPut logentry.TablePut
		for _, mut := range ch.JobProgress {
			switch mm := mut.(type) {
			case logentry.TablePut:
				if !hasPut {
					firstPut = mm
				}
				hasPut = true
			case logentry.TableDelete:
				hasDel = true
				if _, _, jid, err := keyspace.DecodeJobProgressKey(mm.Key); err == nil {
					delIDs = append(delIDs, jid)
				}
			default:
				return nil, false
			}
		}
		if hasPut {
			tt, bucket, jid, err := keyspace.DecodeJobProgressKey(firstPut.Key)
			if err != nil {
				return nil, false
			}
			prog, err := jobfmt.DecodeJobProgress(firstPut.Value)
			if err != nil {
				return nil, false
			}
			var tblID ids.ObjectID
			var stageOpt opt.Val[catalog.SchemaStage]
			var paused bool
			var span keyspace.Span
			if tbl, hdr, ok := findTableWithPendingJob(m, jid); ok {
				tblID = tbl.ID
				stageOpt = opt.Some(hdr.Stage)
				paused = hdr.Paused
				span = catalog.RowSpan(tbl.ID)
			}
			return JobBackfillChunkCommit{
				Meta: JobCommitMeta{
					JobID:          jid,
					Stage:          stageOpt,
					StopSeq:        prog.StopSeq,
					Paused:         paused,
					BucketSpan:     span,
					CatalogVersion: catVer,
					LocalLSN:       localLSN,
				},
				TableID:      tblID,
				TenantTypeID: tt,
				Bucket:       bucket,
				Progress:     prog,
			}, true
		}
		if hasDel {
			return JobProgressCleanupCommit{
				CatalogVersion: catVer,
				LocalLSN:       localLSN,
				JobIDs:         delIDs,
			}, true
		}
		return nil, false
	}

	if len(ch.Jobs) > 0 {
		puts, dels, err := collapseJobMutations(ch.Jobs)
		if err != nil {
			return nil, false
		}
		if len(puts) == 0 && len(dels) > 0 {
			return JobRetentionGCCommit{
				CatalogVersion: catVer,
				LocalLSN:       localLSN,
				JobIDs:         dels,
			}, true
		}
		if len(puts) != 1 || len(dels) != 0 {
			return nil, false
		}
		onlyID := slices.SortedFunc(maps.Keys(puts), func(a, b ids.JobID) int { return a.Compare(b) })[0]
		rec := puts[onlyID]
		ddlSpec, isDDL := rec.Spec.(jobfmt.DDLJobSpec)
		if !isDDL {
			return nil, false
		}
		prev, existed := m.jobRecords[rec.ID]
		stageOpt := opt.None[catalog.SchemaStage]()
		if tbl := ch.Tables[ddlSpec.TableID]; tbl != nil {
			if hdr, ok := tbl.PendingHeader(rec.ID); ok {
				stageOpt = opt.Some(hdr.Stage)
			}
		} else if tbl := m.tables[ddlSpec.TableID]; tbl != nil {
			if hdr, ok := tbl.PendingHeader(rec.ID); ok {
				stageOpt = opt.Some(hdr.Stage)
			}
		}
		meta := JobCommitMeta{
			JobID:          rec.ID,
			Stage:          stageOpt,
			StopSeq:        rec.StopSeq,
			Paused:         rec.State() == jobfmt.JobStatePaused,
			BucketSpan:     catalog.RowSpan(ddlSpec.TableID),
			CatalogVersion: catVer,
			LocalLSN:       localLSN,
		}
		if !existed && rec.State() == jobfmt.JobStateRunning && rec.StopSeq == 0 && rec.ProcessedRows == 0 {
			return JobRegisterCommit{Meta: meta, Record: rec, TableID: ddlSpec.TableID}, true
		}
		if !existed {
			return nil, false
		}
		switch {
		case (prev.State() == jobfmt.JobStateRunning && rec.State() == jobfmt.JobStatePaused) ||
			(prev.State() == jobfmt.JobStatePaused && rec.State() == jobfmt.JobStateRunning) ||
			((prev.State() == jobfmt.JobStateRunning || prev.State() == jobfmt.JobStatePaused) && rec.State() == jobfmt.JobStateKilled):
			return JobControlCommit{Meta: meta, Prev: prev, Record: rec, TableID: ddlSpec.TableID}, true
		case prev.State() == jobfmt.JobStateRunning && rec.State() == jobfmt.JobStateSucceeded:
			return JobStageCommit{
				Meta:    meta,
				Action:  JobStageFinalize,
				Prev:    opt.Some(prev),
				Record:  opt.Some(rec),
				TableID: ddlSpec.TableID,
			}, true
		case prev.State() == jobfmt.JobStateRunning && rec.State() == jobfmt.JobStateFailed:
			return JobStageCommit{
				Meta:    meta,
				Action:  JobStageFail,
				Prev:    opt.Some(prev),
				Record:  opt.Some(rec),
				TableID: ddlSpec.TableID,
			}, true
		case prev.State() == jobfmt.JobStateRunning && rec.State() == jobfmt.JobStateRunning &&
			len(ch.Tables) == 0 && len(ch.Types) == 0 && len(ch.Ranges) == 0:
			return JobStageCommit{
				Meta:    meta,
				Action:  JobStageProgress,
				Prev:    opt.Some(prev),
				Record:  opt.Some(rec),
				TableID: ddlSpec.TableID,
			}, true
		default:
			return nil, false
		}
	}

	// Autonomous PromoteToWriteOnly updates 0x08 without touching 0x06.
	if len(ch.Tables) == 1 && len(ch.Names) == 0 && len(ch.Puts) == 0 && len(ch.Deletes) == 0 &&
		len(ch.Ranges) == 0 && len(ch.Entries) == 0 && len(ch.Records) == 0 && len(ch.Types) == 0 {
		tblID := slices.Sorted(maps.Keys(ch.Tables))[0]
		newTbl := ch.Tables[tblID]
		oldTbl := m.tables[tblID]
		if oldTbl == nil {
			return nil, false
		}
		if jid, hdr, ok := singlePromotedPendingDDL(oldTbl, newTbl); ok {
			return JobStageCommit{
				Meta: JobCommitMeta{
					JobID:          jid,
					Stage:          opt.Some(hdr.Stage),
					StopSeq:        hdr.StopSeq,
					Paused:         hdr.Paused,
					BucketSpan:     catalog.RowSpan(tblID),
					CatalogVersion: catVer,
					LocalLSN:       localLSN,
				},
				Action:  JobStagePromote,
				TableID: tblID,
			}, true
		}
	}
	return nil, false
}

func findTableWithPendingJob(m *Model, jid ids.JobID) (*catalog.Table, catalog.PendingDDLHeader, bool) {
	for _, id := range slices.Sorted(maps.Keys(m.tables)) {
		t := m.tables[id]
		if t == nil {
			continue
		}
		if hdr, ok := t.PendingHeader(jid); ok {
			return t, hdr, true
		}
	}
	return nil, catalog.PendingDDLHeader{}, false
}

func singlePromotedPendingDDL(oldTbl, newTbl *catalog.Table) (ids.JobID, catalog.PendingDDLHeader, bool) {
	if len(oldTbl.PendingDDL) != len(newTbl.PendingDDL) || len(oldTbl.PendingDDL) == 0 {
		return ids.JobID{}, catalog.PendingDDLHeader{}, false
	}
	var (
		promotedID  ids.JobID
		promotedHdr catalog.PendingDDLHeader
		changes     int
	)
	for _, np := range newTbl.PendingDDL {
		nh := np.DDLHeader()
		oh, existed := oldTbl.PendingHeader(nh.JobID)
		if !existed {
			return ids.JobID{}, catalog.PendingDDLHeader{}, false
		}
		if oh == nh {
			continue
		}
		if oh.Stage == catalog.StageDeleteOnly && nh.Stage == catalog.StageWriteOnly && !oh.Paused && !nh.Paused && oh.StopSeq == nh.StopSeq {
			changes++
			promotedID = nh.JobID
			promotedHdr = nh
			continue
		}
		return ids.JobID{}, catalog.PendingDDLHeader{}, false
	}
	if changes != 1 {
		return ids.JobID{}, catalog.PendingDDLHeader{}, false
	}
	return promotedID, promotedHdr, true
}

func checkNoForbiddenJobEffects(ch *EntryChanges, allowRecords bool, add func(invariant, format string, args ...any)) {
	if len(ch.Names) > 0 || len(ch.TypeNames) > 0 || ch.Counter || ch.System {
		add("TX-2", "job commit mutates unexpected catalog names or instance metadata")
	}
	if len(ch.Orphans) > 0 || len(ch.Deletes) > 0 || len(ch.Other) > 0 || len(ch.RecordDeletes) > 0 {
		add("TX-2", "job commit has unexpected orphan, delete, other, or record-delete mutations")
	}
	if !allowRecords && len(ch.Records) > 0 {
		add("TX-2", "job commit unexpectedly writes %d idempotency records", len(ch.Records))
	}
	if len(ch.Streams) > 0 || len(ch.StreamNames) > 0 || len(ch.Queues) > 0 || len(ch.Events) > 0 || len(ch.DroppedObjects) > 0 {
		add("TX-2", "job commit unexpectedly mutates stream or queue state")
	}
	if len(ch.Consumers) > 0 || len(ch.ConsumerNames) > 0 || len(ch.CState) > 0 || len(ch.Fences) > 0 {
		add("TX-2", "job commit unexpectedly mutates consumer or fence state")
	}
	if len(ch.Schedules) > 0 || len(ch.ScheduleNames) > 0 || len(ch.SchedState) > 0 || len(ch.Outbox) > 0 {
		add("TX-2", "job commit unexpectedly mutates schedule or outbox state")
	}
	if len(ch.Stats) > 0 || len(ch.Completed) > 0 || len(ch.Auth) > 0 {
		add("TX-2", "job commit unexpectedly mutates stats, completed_event, or auth keys")
	}
}

func checkNoDataEffects(ch *EntryChanges, add func(invariant, format string, args ...any)) {
	if len(ch.Puts) > 0 || len(ch.Entries) > 0 || len(ch.Counters) > 0 || len(ch.RowIDCounters) > 0 {
		add("TX-2", "meta job commit unexpectedly mutates rows, entries, or counters")
	}
	if len(ch.JobProgress) > 0 {
		add("TX-2", "meta job commit unexpectedly mutates job_progress keys")
	}
}

func checkExactDroppedRanges(oldTbl, newTbl *catalog.Table, got []logentry.TableDeleteRange, add func(invariant, format string, args ...any)) {
	if oldTbl == nil || newTbl == nil {
		if len(got) > 0 {
			add("TX-2", "job commit deletes %d ranges without a table descriptor transition", len(got))
		}
		return
	}
	spans, err := catalog.DroppedSpans(oldTbl, newTbl)
	if err != nil {
		add("TX-2", "compute dropped spans for table %d: %v", oldTbl.ID, err)
		return
	}
	want := make(map[RangeKey]bool, len(spans))
	for _, sp := range spans {
		want[RangeKey{Lower: string(sp.Start), Upper: string(sp.End)}] = true
	}
	seen := make(map[RangeKey]bool, len(got))
	for _, r := range got {
		rk := RangeKey{Lower: string(r.Lower), Upper: string(r.Upper)}
		seen[rk] = true
		if !want[rk] {
			add("TX-2", "job commit deletes unexpected range [%x, %x)", r.Lower, r.Upper)
		}
	}
	for _, sp := range spans {
		rk := RangeKey{Lower: string(sp.Start), Upper: string(sp.End)}
		if !seen[rk] {
			add("TX-2", "job commit omits expected dropped range [%x, %x)", sp.Start, sp.End)
		}
	}
}

// CheckJobCommit validates that ch contains ONLY the exact allowed key effects
// for jc, failing TX-2 on any extra or unrelated row/entry/descriptor write.
func CheckJobCommit(m *Model, shard ids.ShardID, jc JobCommit, ch *EntryChanges, add func(invariant, format string, args ...any)) {
	MatchJobCommit(jc, JobCommitCases[struct{}]{
		Register: func(c JobRegisterCommit) struct{} {
			checkNoForbiddenJobEffects(ch, true, add)
			checkNoDataEffects(ch, add)
			if len(ch.Ranges) > 0 {
				add("TX-2", "job register commit %s deletes %d ranges", c.Meta.JobID, len(ch.Ranges))
			}
			if len(ch.Records) > 1 {
				add("TX-2", "job register commit %s writes %d idempotency records, want at most 1", c.Meta.JobID, len(ch.Records))
			}
			for _, k := range slices.Sorted(maps.Keys(ch.Records)) {
				tn, rest, err := keyspace.DecodeIdempotencyKeyPrefix([]byte(k))
				if err != nil || tn.HasTenant() || len(rest) == 0 {
					add("TX-2", "job register commit %s writes invalid idempotency key %x", c.Meta.JobID, []byte(k))
				}
			}
			newTbl := ch.Tables[c.TableID]
			if newTbl == nil {
				add("TX-2", "job register commit %s does not update target table %d", c.Meta.JobID, c.TableID)
				return struct{}{}
			}
			hdr, ok := newTbl.PendingHeader(c.Meta.JobID)
			if !ok {
				add("TX-2", "job register commit %s does not attach PendingDDL on table %d", c.Meta.JobID, c.TableID)
			} else if hdr.Paused || hdr.StopSeq != 0 || (hdr.Stage != catalog.StageDeleteOnly && hdr.Stage != catalog.StageWriteOnly) {
				add("TX-2", "job register commit %s attaches unexpected PendingDDL header %+v", c.Meta.JobID, hdr)
			}
			oldTbl := m.tables[c.TableID]
			allowedTables := map[ids.ObjectID]bool{c.TableID: true}
			allowedTypes := map[ids.ObjectID]bool{}
			for _, p := range newTbl.PendingDDL {
				if p.DDLHeader().JobID != c.Meta.JobID {
					continue
				}
				switch op := p.(type) {
				case catalog.PendingAddLink:
					if l, found := newTbl.LinkByID(op.LinkID); found {
						allowedTables[l.TargetTable] = true
					}
				case catalog.PendingSetColumnTenantType:
					allowedTypes[ids.ObjectID(op.TenantTypeID)] = true
				case catalog.PendingBackfillColumn:
					if pos, found := newTbl.ColumnIndex(op.ColumnID); found {
						if newTbl.Columns[pos].Type.Kind() == types.Nominal {
							allowedTypes[newTbl.Columns[pos].Type.NonNull().NominalTarget().ID] = true
						}
					}
				}
			}
			if oldTbl != nil && len(newTbl.PendingDDL) != len(oldTbl.PendingDDL)+1 {
				add("TX-2", "job register commit %s changed PendingDDL count from %d to %d", c.Meta.JobID, len(oldTbl.PendingDDL), len(newTbl.PendingDDL))
			}
			for _, tid := range slices.Sorted(maps.Keys(ch.Tables)) {
				if !allowedTables[tid] {
					add("TX-2", "job register commit %s unexpectedly updates table %d", c.Meta.JobID, tid)
				}
			}
			for _, tid := range slices.Sorted(maps.Keys(ch.Types)) {
				if !allowedTypes[tid] {
					add("TX-2", "job register commit %s unexpectedly updates nominal type %d", c.Meta.JobID, tid)
				}
			}
			return struct{}{}
		},
		Control: func(c JobControlCommit) struct{} {
			checkNoForbiddenJobEffects(ch, false, add)
			checkNoDataEffects(ch, add)
			oldTbl := m.tables[c.TableID]
			newTbl := ch.Tables[c.TableID]
			switch c.Record.State() {
			case jobfmt.JobStatePaused, jobfmt.JobStateRunning:
				wantPaused := c.Record.State() == jobfmt.JobStatePaused
				if len(ch.Ranges) > 0 || len(ch.Types) > 0 {
					add("TX-2", "job pause/resume commit %s mutates ranges or nominal types", c.Meta.JobID)
				}
				for _, tid := range slices.Sorted(maps.Keys(ch.Tables)) {
					if tid != c.TableID {
						add("TX-2", "job pause/resume commit %s unexpectedly updates table %d", c.Meta.JobID, tid)
					}
				}
				if newTbl != nil {
					hdr, ok := newTbl.PendingHeader(c.Meta.JobID)
					if !ok || hdr.Paused != wantPaused || hdr.StopSeq != c.Record.StopSeq {
						add("TX-2", "job pause/resume commit %s mismatched PendingDDL header %+v vs job state %s stop_seq %d", c.Meta.JobID, hdr, c.Record.State(), c.Record.StopSeq)
					}
				}
			case jobfmt.JobStateKilled:
				if c.Record.StopSeq < c.Prev.StopSeq {
					add("TX-2", "job kill commit %s decreased stop_seq from %d to %d", c.Meta.JobID, c.Prev.StopSeq, c.Record.StopSeq)
				}
				if oldTbl != nil {
					if _, hadPending := oldTbl.PendingHeader(c.Meta.JobID); hadPending {
						if newTbl == nil {
							add("TX-2", "job kill commit %s did not remove PendingDDL on table %d", c.Meta.JobID, c.TableID)
						} else if _, still := newTbl.PendingHeader(c.Meta.JobID); still {
							add("TX-2", "job kill commit %s left PendingDDL on table %d", c.Meta.JobID, c.TableID)
						}
						checkExactDroppedRanges(oldTbl, newTbl, ch.Ranges, add)
					} else if len(ch.Ranges) > 0 {
						add("TX-2", "job kill commit %s deleted %d ranges without pending DDL", c.Meta.JobID, len(ch.Ranges))
					}
				}
			case jobfmt.JobStateSucceeded, jobfmt.JobStateFailed:
				add("TX-2", "job control commit %s transitioned to invalid state %s", c.Meta.JobID, c.Record.State())
			default:
				add("TX-2", "job control commit %s transitioned to invalid state %s", c.Meta.JobID, c.Record.State())
			}
			return struct{}{}
		},
		Stage: func(c JobStageCommit) struct{} {
			checkNoForbiddenJobEffects(ch, false, add)
			checkNoDataEffects(ch, add)
			oldTbl := m.tables[c.TableID]
			newTbl := ch.Tables[c.TableID]
			switch c.Action {
			case JobStagePromote:
				if len(ch.Jobs) > 0 || len(ch.Ranges) > 0 || len(ch.Types) > 0 {
					add("TX-2", "job promote commit %s has unexpected job, range, or type mutations", c.Meta.JobID)
				}
				if rec, ok := m.jobRecords[c.Meta.JobID]; ok && rec.State() != jobfmt.JobStateRunning {
					add("TX-2", "job promote commit %s ran while job state is %s", c.Meta.JobID, rec.State())
				}
			case JobStageFinalize:
				if oldTbl == nil || newTbl == nil {
					add("TX-2", "job finalize commit %s missing old/new descriptor for table %d", c.Meta.JobID, c.TableID)
				} else {
					oh, had := oldTbl.PendingHeader(c.Meta.JobID)
					if !had || oh.Stage != catalog.StageWriteOnly || oh.Paused {
						add("TX-2", "job finalize commit %s finalized invalid PendingDDL header %+v", c.Meta.JobID, oh)
					}
					if _, still := newTbl.PendingHeader(c.Meta.JobID); still {
						add("TX-2", "job finalize commit %s left PendingDDL on table %d", c.Meta.JobID, c.TableID)
					}
					checkExactDroppedRanges(oldTbl, newTbl, ch.Ranges, add)
				}
			case JobStageFail:
				if oldTbl != nil {
					if _, had := oldTbl.PendingHeader(c.Meta.JobID); had {
						if newTbl == nil {
							add("TX-2", "job fail commit %s did not abort PendingDDL on table %d", c.Meta.JobID, c.TableID)
						} else if _, still := newTbl.PendingHeader(c.Meta.JobID); still {
							add("TX-2", "job fail commit %s left PendingDDL on table %d", c.Meta.JobID, c.TableID)
						}
						checkExactDroppedRanges(oldTbl, newTbl, ch.Ranges, add)
					}
				}
			case JobStageProgress:
				prev, hasPrev := c.Prev.Get()
				rec, hasRec := c.Record.Get()
				if len(ch.Tables) > 0 || len(ch.Types) > 0 || len(ch.Ranges) > 0 {
					add("TX-2", "job progress update commit %s mutated descriptors or ranges", c.Meta.JobID)
				}
				if hasPrev && hasRec {
					if rec.ProcessedRows < prev.ProcessedRows {
						add("TX-2", "job progress update commit %s decreased processed_rows from %d to %d", c.Meta.JobID, prev.ProcessedRows, rec.ProcessedRows)
					}
					if rec.StopSeq != prev.StopSeq {
						add("TX-2", "job progress update commit %s changed stop_seq from %d to %d", c.Meta.JobID, prev.StopSeq, rec.StopSeq)
					}
				}
			}
			return struct{}{}
		},
		BackfillChunk: func(c JobBackfillChunkCommit) struct{} {
			checkBackfillChunk(m, shard, c, ch, add)
			return struct{}{}
		},
		ProgressCleanup: func(c JobProgressCleanupCommit) struct{} {
			checkNoForbiddenJobEffects(ch, false, add)
			if len(ch.Puts) > 0 || len(ch.Entries) > 0 || len(ch.Counters) > 0 || len(ch.RowIDCounters) > 0 ||
				len(ch.Tables) > 0 || len(ch.Types) > 0 || len(ch.Ranges) > 0 || len(ch.Jobs) > 0 {
				add("TX-2", "job progress cleanup commit mixes non-0x27 mutations")
			}
			for _, jid := range c.JobIDs {
				if rec, ok := m.jobRecords[jid]; ok && !rec.State().IsTerminal(rec.Spec.Kind()) {
					add("TX-2", "job progress cleanup deleted 0x27 for non-terminal job %s in state %s", jid, rec.State())
				}
			}
			return struct{}{}
		},
		RetentionGC: func(c JobRetentionGCCommit) struct{} {
			checkNoForbiddenJobEffects(ch, false, add)
			checkNoDataEffects(ch, add)
			if len(ch.Tables) > 0 || len(ch.Types) > 0 || len(ch.Ranges) > 0 {
				add("TX-2", "job retention GC commit mixes descriptor or range mutations")
			}
			for _, jid := range c.JobIDs {
				rec, ok := m.jobRecords[jid]
				if !ok {
					add("TX-2", "job retention GC deleted unknown job %s", jid)
					continue
				}
				if !rec.State().IsTerminal(rec.Spec.Kind()) {
					add("TX-2", "job retention GC deleted non-terminal job %s in state %s", jid, rec.State())
				}
			}
			return struct{}{}
		},
	})
}

func checkBackfillChunk(m *Model, _ ids.ShardID, c JobBackfillChunkCommit, ch *EntryChanges, add func(invariant, format string, args ...any)) {
	checkNoForbiddenJobEffects(ch, false, add)
	if len(ch.Jobs) > 0 || len(ch.Tables) > 0 || len(ch.Types) > 0 || len(ch.Ranges) > 0 {
		add("TX-2", "backfill chunk for job %s mutates job, descriptor, or range keys", c.Meta.JobID)
	}
	if len(ch.JobProgress) != 1 {
		add("TX-2", "backfill chunk for job %s has %d job_progress mutations, want 1", c.Meta.JobID, len(ch.JobProgress))
	}
	tbl, pending, ok := findPendingDDLForJob(m, c.Meta.JobID)
	if !ok {
		add("TX-2", "backfill chunk writes progress for job %s with no active PendingDDL", c.Meta.JobID)
		return
	}
	hdr := pending.DDLHeader()
	if hdr.Stage != catalog.StageWriteOnly {
		add("TX-2", "backfill chunk for job %s committed while PendingDDL stage is %s, want WRITE_ONLY", c.Meta.JobID, hdr.Stage)
	}
	if hdr.Paused {
		add("TX-2", "backfill chunk for job %s committed while PendingDDL is paused", c.Meta.JobID)
	}
	if c.Progress.StopSeq != hdr.StopSeq {
		add("TX-2", "backfill chunk for job %s has progress stop_seq %d, want %d", c.Meta.JobID, c.Progress.StopSeq, hdr.StopSeq)
	}
	if c.TenantTypeID != tbl.TenantTypeID() || c.Bucket != 0 {
		add("TX-2", "backfill chunk for job %s has job_progress prefix (%d, %d), want (%d, 0)", c.Meta.JobID, c.TenantTypeID, c.Bucket, tbl.TenantTypeID())
	}
	if c.Progress.JobID != c.Meta.JobID {
		add("TX-2", "backfill chunk key job ID %s mismatches payload job ID %s", c.Meta.JobID, c.Progress.JobID)
	}

	catalog.MatchPendingDDL(pending, catalog.PendingDDLCases[struct{}]{
		AddIndex: func(op catalog.PendingAddIndex) struct{} {
			checkIndexBackfillChunk(m, tbl, op.IndexID, ch, add)
			return struct{}{}
		},
		AddUnique: func(op catalog.PendingAddUnique) struct{} {
			checkUniqueBackfillChunk(m, tbl, op.ConstraintID, ch, add)
			return struct{}{}
		},
		AddCheck: func(catalog.PendingAddCheck) struct{} {
			checkValidationOnlyChunk(tbl.ID, c.Meta.JobID, ch, add)
			return struct{}{}
		},
		AddLink: func(catalog.PendingAddLink) struct{} {
			checkValidationOnlyChunk(tbl.ID, c.Meta.JobID, ch, add)
			return struct{}{}
		},
		SetNotNull: func(catalog.PendingSetNotNull) struct{} {
			checkValidationOnlyChunk(tbl.ID, c.Meta.JobID, ch, add)
			return struct{}{}
		},
		SetColumnTenantType: func(catalog.PendingSetColumnTenantType) struct{} {
			checkValidationOnlyChunk(tbl.ID, c.Meta.JobID, ch, add)
			return struct{}{}
		},
		BackfillColumn: func(op catalog.PendingBackfillColumn) struct{} {
			checkColumnBackfillChunk(m, tbl, op.ColumnID, ch, add)
			return struct{}{}
		},
		RebuildKey: func(op catalog.PendingRebuildKey) struct{} {
			if op.Target == nil {
				add("TX-2", "rebuild_key PendingDDL for job %s has nil target", c.Meta.JobID)
				return struct{}{}
			}
			catalog.MatchRebuildKeyTarget(op.Target, catalog.RebuildKeyTargetCases[struct{}]{
				Index: func(rt catalog.RebuildIndexTarget) struct{} {
					checkIndexBackfillChunk(m, tbl, rt.IndexID, ch, add)
					return struct{}{}
				},
				Unique: func(rt catalog.RebuildUniqueTarget) struct{} {
					checkUniqueBackfillChunk(m, tbl, rt.ConstraintID, ch, add)
					return struct{}{}
				},
			})
			return struct{}{}
		},
	})
}

func findPendingDDLForJob(m *Model, jid ids.JobID) (*catalog.Table, catalog.PendingDDL, bool) {
	for _, id := range slices.Sorted(maps.Keys(m.tables)) {
		t := m.tables[id]
		if t == nil {
			continue
		}
		for _, p := range t.PendingDDL {
			if p != nil && p.DDLHeader().JobID == jid {
				return t, p, true
			}
		}
	}
	return nil, nil, false
}

func checkValidationOnlyChunk(tableID ids.ObjectID, jid ids.JobID, ch *EntryChanges, add func(invariant, format string, args ...any)) {
	if len(ch.Puts) > 0 || len(ch.Entries) > 0 || len(ch.Counters) > 0 || len(ch.RowIDCounters) > 0 {
		add("TX-2", "validation chunk for job %s on table %d modified data, index, or counter keys", jid, tableID)
	}
}

func checkUniqueBackfillChunk(m *Model, tbl *catalog.Table, constraintID catalog.ConstraintID, ch *EntryChanges, add func(invariant, format string, args ...any)) {
	if len(ch.Puts) > 0 || len(ch.Counters) > 0 || len(ch.RowIDCounters) > 0 {
		add("TX-2", "unique backfill chunk on table %d constraint %d modified row or counter keys", tbl.ID, constraintID)
	}
	allowed := map[string]bool{}
	ct := codec.Table{Def: tbl}
	for _, key := range slices.Sorted(maps.Keys(m.rows[tbl.ID])) {
		r := m.rows[tbl.ID][key]
		vals, err := typedRow(tbl, r.Values)
		if err != nil {
			continue
		}
		uks, err := ct.UniqueKeys(vals)
		if err != nil {
			continue
		}
		for _, uk := range uks {
			tid, cid, _, _, derr := tablekey.DecodeUniqueEntryPrefix(uk, tbl.TenantTypeID())
			if derr == nil && catalog.ObjectID(tid) == tbl.ID && cid == constraintID {
				allowed[string(uk)] = true
			}
		}
	}
	for _, ek := range slices.Sorted(maps.Keys(ch.Entries)) {
		if !ch.Entries[ek] {
			add("TX-2", "unique backfill chunk on table %d deletes entry %x", tbl.ID, []byte(ek))
			continue
		}
		if !allowed[ek] {
			add("TX-2", "unique backfill chunk on table %d writes unexpected or unrelated entry %x", tbl.ID, []byte(ek))
		}
	}
}

func checkIndexBackfillChunk(m *Model, tbl *catalog.Table, indexID ids.IndexID, ch *EntryChanges, add func(invariant, format string, args ...any)) {
	if len(ch.Counters) > 0 {
		add("TX-2", "index backfill chunk on table %d writes auto_increment counters", tbl.ID)
	}
	for _, ck := range slices.Sorted(maps.Keys(ch.RowIDCounters)) {
		if !tbl.Shared {
			add("TX-2", "index backfill chunk on non-SHARED table %d writes row_id_counter %x", tbl.ID, []byte(ck))
			continue
		}
		tid, err := checkcoreRowIDCounterTableID([]byte(ck))
		if err != nil || tid != tbl.ID {
			add("TX-2", "index backfill chunk on table %d writes unrelated row_id_counter %x", tbl.ID, []byte(ck))
		}
	}
	// Check row rewrites: only allowed for SHARED rows lacking a RowID, and no
	// column value may change.
	for _, rk := range slices.Sorted(maps.Keys(ch.Puts)) {
		rt := ch.RowTables[rk]
		if rt == nil || rt.ID != tbl.ID {
			add("TX-2", "index backfill chunk on table %d modifies unrelated row %x", tbl.ID, []byte(rk))
			continue
		}
		if !tbl.Shared {
			add("TX-2", "index backfill chunk on non-SHARED table %d rewrites row %x", tbl.ID, []byte(rk))
			continue
		}
		oldRow, existed := m.rows[tbl.ID][rk]
		if !existed {
			add("TX-2", "index backfill chunk on SHARED table %d inserts non-existent row %x", tbl.ID, []byte(rk))
			continue
		}
		if oldRow.RowID != 0 {
			add("TX-2", "index backfill chunk on SHARED table %d rewrites row %x that already has row_id %d", tbl.ID, []byte(rk), oldRow.RowID)
			continue
		}
		newRow, decoded := ch.Stored[rk]
		if !decoded || newRow.RowID == 0 {
			add("TX-2", "index backfill chunk on SHARED table %d rewrites row %x without valid non-zero row_id", tbl.ID, []byte(rk))
			continue
		}
		if history.RowText(oldRow.Values) != history.RowText(newRow.Values) {
			add("TX-2", "index backfill chunk on SHARED table %d altered column values of row %x", tbl.ID, []byte(rk))
		}
	}
	if len(ch.Entries) == 0 {
		return
	}
	spec, err := codec.BitmapIndexByID(tbl, indexID)
	if err != nil {
		add("TX-2", "index backfill chunk references invalid index %d on table %d: %v", indexID, tbl.ID, err)
		return
	}
	allowedFwd := map[string]map[uint16]bool{}
	allowedRev := map[string][]byte{}
	allowedMap := map[string][]byte{}
	for _, rk := range slices.Sorted(maps.Keys(m.rows[tbl.ID])) {
		row := m.rows[tbl.ID][rk]
		rowID := row.RowID
		if nr, rewritten := ch.Stored[rk]; rewritten && nr.RowID != 0 {
			rowID = nr.RowID
		}
		if rowID == 0 {
			continue
		}
		vals, verr := typedRow(tbl, row.Values)
		if verr != nil {
			continue
		}
		_, kt, pkBytes, kerr := tablekey.DecodeTableRowPrefix([]byte(rk), tbl.TenantTypeID())
		if kerr != nil {
			continue
		}
		if tbl.Shared {
			if mk, merr := tablekey.RowIdMapKey(tbl.ID, kt, ids.RowID(rowID)); merr == nil {
				allowedMap[string(mk)] = pkBytes
			}
		}
		enc, eerr := spec.Encode(vals)
		if eerr != nil {
			continue
		}
		chunkID := tablekey.BitmapChunkID(ids.RowID(rowID))
		off := tablekey.BitmapChunkOffset(ids.RowID(rowID))
		for _, fwdVal := range enc.FwdVals {
			fk, ferr := tablekey.BitmapForwardKeyEncoded(tbl.ID, indexID, kt, fwdVal, chunkID)
			if ferr != nil {
				continue
			}
			ks := string(fk)
			if allowedFwd[ks] == nil {
				allowedFwd[ks] = map[uint16]bool{}
			}
			allowedFwd[ks][off] = true
		}
		if revKey, rerr := tablekey.BitmapReverseKey(tbl.ID, indexID, kt, ids.RowID(rowID)); rerr == nil {
			allowedRev[string(revKey)] = enc.RevVal
		}
	}
	for _, ek := range slices.Sorted(maps.Keys(ch.Entries)) {
		if !ch.Entries[ek] {
			add("TX-2", "index backfill chunk on table %d deletes entry %x", tbl.ID, []byte(ek))
			continue
		}
		eb := []byte(ek)
		switch {
		case bytes.HasPrefix(eb, keys.RowIdMap.Tag()):
			wantPK, ok := allowedMap[ek]
			if !ok || !bytes.Equal(ch.EntryValues[ek], wantPK) {
				add("TX-2", "index backfill chunk on table %d writes unexpected row_id_map entry %x", tbl.ID, eb)
			}
		case bytes.HasPrefix(eb, keys.IndexEntry.Tag()):
			if wantOffs, isFwd := allowedFwd[ek]; isFwd {
				bm, derr := bitmap.DecodeChunk(ch.EntryValues[ek])
				if derr != nil {
					add("TX-2", "index backfill chunk on table %d writes undecodable bitmap chunk %x: %v", tbl.ID, eb, derr)
					continue
				}
				if prevRaw, hadPrev := m.fwdChunks[ek]; hadPrev {
					prevBM, perr := bitmap.DecodeChunk(prevRaw)
					if perr == nil {
						prevBM.ForEach(func(o uint16) bool {
							if !bm.Contains(o) {
								add("TX-2", "index backfill chunk on table %d cleared existing bit %d in bitmap chunk %x", tbl.ID, o, eb)
							}
							return true
						})
					}
				}
				bm.ForEach(func(o uint16) bool {
					if !wantOffs[o] {
						add("TX-2", "index backfill chunk on table %d set unrelated bit %d in bitmap chunk %x", tbl.ID, o, eb)
					}
					return true
				})
				continue
			}
			if wantRev, isRev := allowedRev[ek]; isRev {
				if !bytes.Equal(ch.EntryValues[ek], wantRev) {
					add("TX-2", "index backfill chunk on table %d writes mismatched reverse bitmap entry %x", tbl.ID, eb)
				}
				continue
			}
			add("TX-2", "index backfill chunk on table %d writes unrelated index entry %x", tbl.ID, eb)
		default:
			add("TX-2", "index backfill chunk on table %d writes unexpected entry %x", tbl.ID, eb)
		}
	}
}

func checkColumnBackfillChunk(m *Model, tbl *catalog.Table, colID catalog.ColumnID, ch *EntryChanges, add func(invariant, format string, args ...any)) {
	if len(ch.Entries) > 0 || len(ch.RowIDCounters) > 0 {
		add("TX-2", "column backfill chunk on table %d mutates index or row_id_counter keys", tbl.ID)
	}
	pos, found := tbl.ColumnIndex(colID)
	if !found {
		add("TX-2", "column backfill chunk on table %d references missing column %d", tbl.ID, colID)
		return
	}
	targetCol := tbl.Columns[pos]
	for _, ck := range slices.Sorted(maps.Keys(ch.Counters)) {
		if !targetCol.AutoIncrement {
			add("TX-2", "column backfill chunk on non-AUTO_INCREMENT column %d writes counter %x", colID, []byte(ck))
			continue
		}
		_, cid, _, err := tablekey.DecodeAutoIncrementKey([]byte(ck), tbl.TenantTypeID())
		if err != nil {
			add("TX-2", "column backfill chunk writes invalid auto_increment counter %x: %v", []byte(ck), err)
			continue
		}
		if _, tid, ok := keyspace.GroupID([]byte(ck)); !ok || catalog.ObjectID(tid) != tbl.ID || cid != colID {
			add("TX-2", "column backfill chunk writes unrelated auto_increment counter %x", []byte(ck))
		}
	}
	for _, rk := range slices.Sorted(maps.Keys(ch.Puts)) {
		rt := ch.RowTables[rk]
		if rt == nil || rt.ID != tbl.ID {
			add("TX-2", "column backfill chunk on table %d modifies unrelated row %x", tbl.ID, []byte(rk))
			continue
		}
		oldRow, existed := m.rows[tbl.ID][rk]
		if !existed {
			add("TX-2", "column backfill chunk on table %d inserts non-existent row %x", tbl.ID, []byte(rk))
			continue
		}
		if prevRaw, hasRaw := m.rawRows[tbl.ID][rk]; hasRaw {
			if fids, ferr := codec.RowFieldIDs(tbl.ID, prevRaw); ferr == nil && slices.Contains(fids, colID) {
				add("TX-2", "column backfill chunk on table %d rewrites row %x that already has column %d", tbl.ID, []byte(rk), colID)
			}
		}
		newRow, decoded := ch.Stored[rk]
		if !decoded {
			add("TX-2", "column backfill chunk on table %d wrote undecodable row %x", tbl.ID, []byte(rk))
			continue
		}
		if newRow.RowID != oldRow.RowID {
			add("TX-2", "column backfill chunk on table %d changed row_id of row %x from %d to %d", tbl.ID, []byte(rk), oldRow.RowID, newRow.RowID)
		}
		for i := range tbl.Columns {
			if catalog.ColPos(i) == pos {
				continue
			}
			if history.RowText([]history.Value{oldRow.Values[i]}) != history.RowText([]history.Value{newRow.Values[i]}) {
				add("TX-2", "column backfill chunk on table %d altered non-target column %s of row %x", tbl.ID, tbl.Columns[i].Name, []byte(rk))
			}
		}
	}
}

func checkcoreRowIDCounterTableID(key []byte) (catalog.ObjectID, error) {
	_, id, ok := keyspace.GroupID(key)
	if !ok {
		return 0, fmt.Errorf("row_id_counter key %x does not decode", key)
	}
	return catalog.ObjectID(id), nil
}
