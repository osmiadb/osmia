package txmodel

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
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
	Promote         func(JobPromoteCommit) R
	Finalize        func(JobFinalizeCommit) R
	Fail            func(JobFailCommit) R
	Progress        func(JobProgressCommit) R
	BackfillChunk   func(JobBackfillChunkCommit) R
	ProgressCleanup func(JobProgressCleanupCommit) R
	RetentionGC     func(JobRetentionGCCommit) R
}

type jobCommitVisitor interface {
	register(JobRegisterCommit)
	control(JobControlCommit)
	promote(JobPromoteCommit)
	finalize(JobFinalizeCommit)
	fail(JobFailCommit)
	progress(JobProgressCommit)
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
func (m *jobCommitMatcher[R]) promote(c JobPromoteCommit)   { m.out = m.cases.Promote(c) }
func (m *jobCommitMatcher[R]) finalize(c JobFinalizeCommit) { m.out = m.cases.Finalize(c) }
func (m *jobCommitMatcher[R]) fail(c JobFailCommit)         { m.out = m.cases.Fail(c) }
func (m *jobCommitMatcher[R]) progress(c JobProgressCommit) { m.out = m.cases.Progress(c) }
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
	JobID ids.JobID
}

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

// JobPromoteCommit represents an autonomous Meta StageDeleteOnly ->
// StageWriteOnly descriptor promotion with no 0x06 update.
type JobPromoteCommit struct {
	Meta    JobCommitMeta
	TableID ids.ObjectID
}

func (c JobPromoteCommit) acceptJobCommit(v jobCommitVisitor) { v.promote(c) }
func (JobPromoteCommit) IsClientOp() bool                     { return false }

// JobFinalizeCommit represents an autonomous Meta StageWriteOnly ->
// StagePublic finalization writing SUCCEEDED to 0x06.
type JobFinalizeCommit struct {
	Meta    JobCommitMeta
	Prev    jobfmt.JobRecord
	Record  jobfmt.JobRecord
	TableID ids.ObjectID
}

func (c JobFinalizeCommit) acceptJobCommit(v jobCommitVisitor) { v.finalize(c) }
func (JobFinalizeCommit) IsClientOp() bool                     { return false }

// JobFailCommit represents an autonomous Meta job failure aborting any active
// PendingDDL and writing FAILED to 0x06.
type JobFailCommit struct {
	Meta    JobCommitMeta
	Prev    jobfmt.JobRecord
	Record  jobfmt.JobRecord
	TableID ids.ObjectID
}

func (c JobFailCommit) acceptJobCommit(v jobCommitVisitor) { v.fail(c) }
func (JobFailCommit) IsClientOp() bool                     { return false }

// JobProgressCommit represents an autonomous Meta 0x06 progress-only update.
type JobProgressCommit struct {
	Meta    JobCommitMeta
	Prev    jobfmt.JobRecord
	Record  jobfmt.JobRecord
	TableID ids.ObjectID
}

func (c JobProgressCommit) acceptJobCommit(v jobCommitVisitor) { v.progress(c) }
func (JobProgressCommit) IsClientOp() bool                     { return false }

// JobBackfillChunkCommit represents a Data Shard backfill or validation chunk
// writing 0x27 job_progress and strictly scoped auxiliary/row writes.
type JobBackfillChunkCommit struct {
	Meta         JobCommitMeta
	TableID      opt.Val[ids.ObjectID]
	TenantTypeID ids.TenantTypeID
	Bucket       uint16
	ProgressKey  string
	Progress     jobfmt.JobProgress
	LeaderTime   time.Time
}

func (c JobBackfillChunkCommit) acceptJobCommit(v jobCommitVisitor) { v.backfillChunk(c) }
func (JobBackfillChunkCommit) IsClientOp() bool                     { return false }

// JobProgressCleanupCommit represents an orphan 0x27 job_progress sweep on a
// Data Shard. PhysicallyTerminal names deleted jobs whose terminal Meta 0x06
// record physically preceded this cleanup entry in the CommitLog.
type JobProgressCleanupCommit struct {
	JobIDs             []ids.JobID
	PhysicallyTerminal []ids.JobID
}

func (c JobProgressCleanupCommit) acceptJobCommit(v jobCommitVisitor) { v.progressCleanup(c) }
func (JobProgressCleanupCommit) IsClientOp() bool                     { return false }

// JobRetentionGCCommit represents finished 0x06 job record eviction on Meta.
type JobRetentionGCCommit struct {
	JobIDs []ids.JobID
}

func (c JobRetentionGCCommit) acceptJobCommit(v jobCommitVisitor) { v.retentionGC(c) }
func (JobRetentionGCCommit) IsClientOp() bool                     { return false }

// shardProgressKey names a 0x27 record. shard is missing in a history of one
// log, which has no shard IDs.
type shardProgressKey struct {
	shard opt.Val[ids.ShardID]
	key   string
}

func compareShardProgressKey(a, b shardProgressKey) int {
	as, aok := a.shard.Get()
	bs, bok := b.shard.Get()
	switch {
	case aok != bok && bok:
		return -1
	case aok != bok:
		return 1
	}
	return cmp.Or(cmp.Compare(as, bs), strings.Compare(a.key, b.key))
}

// appliedProgress is the latest 0x27 record of a key and the LSN that wrote it.
type appliedProgress struct {
	progress jobfmt.JobProgress
	lsn      logentry.LSN
}

func (m *Model) isReverseIndexEntryKey(key []byte) bool {
	_, id, ok := keyspace.GroupID(key)
	var tt ids.TenantTypeID
	if ok {
		if t := m.tables[catalog.ObjectID(id)]; t != nil {
			tt = t.TenantTypeID()
		}
	}
	_, _, _, _, err := tablekey.DecodeBitmapReverseKey(key, tt)
	return err == nil
}

func (m *Model) tableFullName(id ids.ObjectID) (string, bool) {
	for _, name := range slices.Sorted(maps.Keys(m.names)) {
		if m.names[name] == id {
			return "public." + name, true
		}
	}
	return "", false
}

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

func (m *Model) applyJobMutations(lsn logentry.LSN, muts []logentry.Mutation) error {
	if len(muts) == 0 {
		return nil
	}
	puts, dels, err := collapseJobMutations(muts)
	if err != nil {
		return err
	}
	for _, jid := range dels {
		delete(m.jobRecords, jid)
		delete(m.jobSince, jid)
	}
	for _, jid := range slices.SortedFunc(maps.Keys(puts), func(a, b ids.JobID) int { return a.Compare(b) }) {
		if _, known := m.jobRecords[jid]; !known {
			m.jobSince[jid] = lsn
		}
		m.jobRecords[jid] = puts[jid]
	}
	return nil
}

func (m *Model) applyJobProgressMutations(shard opt.Val[ids.ShardID], lsn logentry.LSN, muts []logentry.Mutation) error {
	for _, mut := range muts {
		switch mm := mut.(type) {
		case logentry.TablePut:
			if _, _, _, err := keyspace.DecodeJobProgressKey(mm.Key); err != nil {
				return fmt.Errorf("invalid job_progress key %x: %w", mm.Key, err)
			}
			prog, err := jobfmt.DecodeJobProgress(mm.Value)
			if err != nil {
				return fmt.Errorf("invalid job_progress value for key %x: %w", mm.Key, err)
			}
			m.jobProgress[shardProgressKey{shard: shard, key: string(mm.Key)}] = appliedProgress{progress: prog, lsn: lsn}
		case logentry.TableDelete:
			if _, _, _, err := keyspace.DecodeJobProgressKey(mm.Key); err != nil {
				return fmt.Errorf("invalid deleted job_progress key %x: %w", mm.Key, err)
			}
			delete(m.jobProgress, shardProgressKey{shard: shard, key: string(mm.Key)})
		case logentry.TableDeleteRange:
			sp := keyspace.Span{Start: mm.Lower, End: mm.Upper}
			for _, pk := range slices.SortedFunc(maps.Keys(m.jobProgress), compareShardProgressKey) {
				if sp.Contains([]byte(pk.key)) {
					delete(m.jobProgress, pk)
				}
			}
		default:
			return fmt.Errorf("unexpected job_progress mutation %T", mut)
		}
	}
	return nil
}

// DataShardCommitClass is the sealed validation class assigned to a Data Shard
// WAL entry. Every valid Data Shard entry maps to exactly one class.
type DataShardCommitClass interface {
	acceptDataShardCommitClass(dataShardCommitClassVisitor)
	String() string
}

// DataShardCommitCases handles every DataShardCommitClass exhaustively.
//
//exhaustruct:enforce
type DataShardCommitCases[R any] struct {
	CatalogSync             func() R
	PreStartFixup           func() R
	FenceOrPurge            func() R
	TableTTLChunk           func() R
	BackgroundJobChunk      func() R
	DMLJobControlOrRegister func() R
	ProgressCleanup         func() R
	RetentionGC             func() R
	ForegroundSQL           func() R
}

type dataShardCommitClassVisitor interface {
	catalogSync()
	preStartFixup()
	fenceOrPurge()
	tableTTLChunk()
	backgroundJobChunk()
	dmlJobControlOrRegister()
	progressCleanup()
	retentionGC()
	foregroundSQL()
}

type dataShardCommitClassMatcher[R any] struct {
	cases DataShardCommitCases[R]
	out   R
}

func (m *dataShardCommitClassMatcher[R]) catalogSync() { m.out = m.cases.CatalogSync() }
func (m *dataShardCommitClassMatcher[R]) preStartFixup() {
	m.out = m.cases.PreStartFixup()
}
func (m *dataShardCommitClassMatcher[R]) fenceOrPurge()  { m.out = m.cases.FenceOrPurge() }
func (m *dataShardCommitClassMatcher[R]) tableTTLChunk() { m.out = m.cases.TableTTLChunk() }
func (m *dataShardCommitClassMatcher[R]) backgroundJobChunk() {
	m.out = m.cases.BackgroundJobChunk()
}
func (m *dataShardCommitClassMatcher[R]) dmlJobControlOrRegister() {
	m.out = m.cases.DMLJobControlOrRegister()
}
func (m *dataShardCommitClassMatcher[R]) progressCleanup() { m.out = m.cases.ProgressCleanup() }
func (m *dataShardCommitClassMatcher[R]) retentionGC()     { m.out = m.cases.RetentionGC() }
func (m *dataShardCommitClassMatcher[R]) foregroundSQL()   { m.out = m.cases.ForegroundSQL() }

// MatchDataShardCommitClass dispatches c exhaustively over cases.
func MatchDataShardCommitClass[R any](c DataShardCommitClass, cases DataShardCommitCases[R]) R {
	m := &dataShardCommitClassMatcher[R]{cases: cases}
	c.acceptDataShardCommitClass(m)
	return m.out
}

// CommitClassCatalogSync marks a Data Shard entry advancing CatalogVersion.
type CommitClassCatalogSync struct{}

func (CommitClassCatalogSync) acceptDataShardCommitClass(v dataShardCommitClassVisitor) {
	v.catalogSync()
}
func (CommitClassCatalogSync) String() string { return "CatalogSync" }

// CommitClassPreStartFixup marks a pre-start fixup entry on a Data Shard.
type CommitClassPreStartFixup struct{}

func (CommitClassPreStartFixup) acceptDataShardCommitClass(v dataShardCommitClassVisitor) {
	v.preStartFixup()
}
func (CommitClassPreStartFixup) String() string { return "PreStartFixup" }

// CommitClassFenceOrPurge marks a fence or tenant purge entry on a Data Shard.
type CommitClassFenceOrPurge struct{}

func (CommitClassFenceOrPurge) acceptDataShardCommitClass(v dataShardCommitClassVisitor) {
	v.fenceOrPurge()
}
func (CommitClassFenceOrPurge) String() string { return "FenceOrPurge" }

// CommitClassTableTTLChunk marks a table TTL chunk entry on a Data Shard.
type CommitClassTableTTLChunk struct{}

func (CommitClassTableTTLChunk) acceptDataShardCommitClass(v dataShardCommitClassVisitor) {
	v.tableTTLChunk()
}
func (CommitClassTableTTLChunk) String() string { return "TableTTLChunk" }

// CommitClassBackgroundJobChunk marks a background DDL or DML chunk entry.
type CommitClassBackgroundJobChunk struct{}

func (CommitClassBackgroundJobChunk) acceptDataShardCommitClass(v dataShardCommitClassVisitor) {
	v.backgroundJobChunk()
}
func (CommitClassBackgroundJobChunk) String() string { return "BackgroundJobChunk" }

// CommitClassDMLJobControlOrRegister marks a DML job register or control entry.
type CommitClassDMLJobControlOrRegister struct{}

func (CommitClassDMLJobControlOrRegister) acceptDataShardCommitClass(v dataShardCommitClassVisitor) {
	v.dmlJobControlOrRegister()
}
func (CommitClassDMLJobControlOrRegister) String() string { return "DMLJobControlOrRegister" }

// CommitClassProgressCleanup marks an orphan job_progress deletion entry.
type CommitClassProgressCleanup struct{}

func (CommitClassProgressCleanup) acceptDataShardCommitClass(v dataShardCommitClassVisitor) {
	v.progressCleanup()
}
func (CommitClassProgressCleanup) String() string { return "ProgressCleanup" }

// CommitClassRetentionGC marks a finished job record retention GC entry.
type CommitClassRetentionGC struct{}

func (CommitClassRetentionGC) acceptDataShardCommitClass(v dataShardCommitClassVisitor) {
	v.retentionGC()
}
func (CommitClassRetentionGC) String() string { return "RetentionGC" }

// CommitClassForegroundSQL marks a foreground SQL entry on a Data Shard.
type CommitClassForegroundSQL struct{}

func (CommitClassForegroundSQL) acceptDataShardCommitClass(v dataShardCommitClassVisitor) {
	v.foregroundSQL()
}
func (CommitClassForegroundSQL) String() string { return "ForegroundSQL" }

// DataShardCommitInput carries the entry context required to dispatch one Data
// Shard WAL entry into a unique non-overlapping validation class.
//
//exhaustruct:enforce
type DataShardCommitInput struct {
	Model              *Model
	Shard              ids.ShardID
	PrevCatalogVersion logentry.LSN
	IsPreStartFixup    bool
	Entry              logentry.Entry
	Changes            *EntryChanges
}

// DispatchDataShardCommit classifies one Data Shard WAL entry into exactly one
// class by evaluating the rules in strict precedence order:
//
//  1. CatalogSync: Entry.CatalogVersion > PrevCatalogVersion
//  2. PreStartFixup: IsPreStartFixup
//  3. FenceOrPurge: mutates 0x1e or contains a tenant range delete
//  4. TableTTLChunk: Entry.TTLOrigin
//  5. BackgroundJobChunk: puts 0x2b(0x02), puts 0x27, or puts a SUCCEEDED 0x28 /
//     Global 0x06 record (with or without row or stream mutations)
//  6. DMLJobControlOrRegister: mutates 0x2a, puts 0x2b(0x01 or 0x03), puts
//     0x28, or puts a Global DML 0x06 record with no row or stream mutation
//  7. ProgressCleanup: deletes only 0x27 keys with no row or stream mutation
//  8. RetentionGC: deletes only 0x28 or Global 0x06 keys with no row or stream
//     mutation
//  9. ForegroundSQL: all remaining Data Shard entries that carry no job keys
//
// Meta Shard entries, nil Model, nil Changes, unknown tables in table-keyed
// range deletes, undecodable job records or job_data keys, and entries carrying
// job keys (0x06/0x27/0x28/0x2a/0x2b) that match no class return an error
// instead of falling through to ForegroundSQL.
func DispatchDataShardCommit(in DataShardCommitInput) (DataShardCommitClass, error) {
	if in.Shard == shardmap.MetaID {
		return nil, fmt.Errorf("dispatch data shard commit: shard %q is the Meta shard", in.Shard)
	}
	if in.Model == nil {
		return nil, fmt.Errorf("dispatch data shard commit on %q at LSN %d: model is nil", in.Shard, in.Entry.LSN)
	}
	if in.Changes == nil {
		return nil, fmt.Errorf("dispatch data shard commit on %q at LSN %d: changes are nil", in.Shard, in.Entry.LSN)
	}
	ch := in.Changes
	if in.Entry.CatalogVersion > in.PrevCatalogVersion {
		return CommitClassCatalogSync{}, nil
	}
	if in.IsPreStartFixup {
		return CommitClassPreStartFixup{}, nil
	}
	isTenantRangeDel, err := hasTenantRangeDelete(in.Model, ch.Ranges, ch.Stats)
	if err != nil {
		return nil, fmt.Errorf("dispatch data shard commit on %q at LSN %d: %w", in.Shard, in.Entry.LSN, err)
	}
	if len(ch.Fences) > 0 || isTenantRangeDel {
		return CommitClassFenceOrPurge{}, nil
	}
	if in.Entry.TTLOrigin {
		return CommitClassTableTTLChunk{}, nil
	}
	rowOrStream := hasRowOrStreamMutation(ch)
	hasCursorPut, hasPayloadOrStmtPut, err := inspectJobDataPuts(ch.JobData)
	if err != nil {
		return nil, fmt.Errorf("dispatch data shard commit on %q at LSN %d: %w", in.Shard, in.Entry.LSN, err)
	}
	succeededPut, hasJobPut, hasGlobalDMLPut, err := inspectDataShardJobPuts(in.Shard, ch)
	if err != nil {
		return nil, fmt.Errorf("dispatch data shard commit on %q at LSN %d: %w", in.Shard, in.Entry.LSN, err)
	}
	if hasCursorPut || hasTablePut(ch.JobProgress) || succeededPut {
		return CommitClassBackgroundJobChunk{}, nil
	}
	if !rowOrStream && (len(ch.ActiveDMLJobs) > 0 || hasPayloadOrStmtPut || hasJobPut || hasGlobalDMLPut) {
		return CommitClassDMLJobControlOrRegister{}, nil
	}
	if !rowOrStream && len(ch.JobProgress) > 0 && hasOnlyTableDeletes(ch.JobProgress) {
		return CommitClassProgressCleanup{}, nil
	}
	if !rowOrStream && hasRetentionGCDeletes(in.Shard, ch) {
		return CommitClassRetentionGC{}, nil
	}
	if hasAnyJobKey(ch) {
		return nil, fmt.Errorf("dispatch data shard commit on %q at LSN %d: entry carries job keys matching no job class", in.Shard, in.Entry.LSN)
	}
	return CommitClassForegroundSQL{}, nil
}

func hasAnyJobKey(ch *EntryChanges) bool {
	return len(ch.Jobs) > 0 || len(ch.JobProgress) > 0 || len(ch.TenantJobs) > 0 ||
		len(ch.ActiveDMLJobs) > 0 || len(ch.JobData) > 0
}

func hasRowOrStreamMutation(ch *EntryChanges) bool {
	return len(ch.Puts) > 0 || len(ch.Orphans) > 0 || len(ch.Deletes) > 0 ||
		len(ch.Entries) > 0 || len(ch.Ranges) > 0 || len(ch.Events) > 0
}

func hasTablePut(muts []logentry.Mutation) bool {
	return slices.ContainsFunc(muts, func(m logentry.Mutation) bool {
		_, ok := m.(logentry.TablePut)
		return ok
	})
}

func hasOnlyTableDeletes(muts []logentry.Mutation) bool {
	if len(muts) == 0 {
		return false
	}
	for _, m := range muts {
		if _, ok := m.(logentry.TableDelete); !ok {
			return false
		}
	}
	return true
}

func inspectJobDataPuts(muts []logentry.Mutation) (hasCursorPut, hasPayloadOrStmtPut bool, err error) {
	for _, m := range muts {
		put, ok := m.(logentry.TablePut)
		if !ok {
			continue
		}
		if _, _, derr := keyspace.DecodeJobRowCursorKey(put.Key); derr == nil {
			hasCursorPut = true
			continue
		}
		if _, _, derr := keyspace.DecodeJobPayloadKey(put.Key); derr == nil {
			hasPayloadOrStmtPut = true
			continue
		}
		if _, _, derr := keyspace.DecodeJobStatementKey(put.Key); derr == nil {
			hasPayloadOrStmtPut = true
			continue
		}
		return false, false, fmt.Errorf("invalid job_data put key %x", put.Key)
	}
	return hasCursorPut, hasPayloadOrStmtPut, nil
}

func inspectDataShardJobPuts(shard ids.ShardID, ch *EntryChanges) (hasSucceeded, hasTenantJobPut, hasGlobalDMLPut bool, err error) {
	for _, m := range ch.TenantJobs {
		put, ok := m.(logentry.TablePut)
		if !ok {
			continue
		}
		if _, _, derr := keyspace.DecodeTenantJobKey(put.Key); derr != nil {
			return false, false, false, fmt.Errorf("invalid tenant_job put key %x: %w", put.Key, derr)
		}
		rec, rerr := jobfmt.DecodeJobRecord(put.Value)
		if rerr != nil {
			return false, false, false, fmt.Errorf("invalid tenant_job record: %w", rerr)
		}
		hasTenantJobPut = true
		if rec.State() == jobfmt.JobStateSucceeded {
			hasSucceeded = true
		}
	}
	if shard == shardmap.GlobalID {
		for _, m := range ch.Jobs {
			put, ok := m.(logentry.TablePut)
			if !ok {
				continue
			}
			if _, derr := keyspace.DecodeJobKey(put.Key); derr != nil {
				return false, false, false, fmt.Errorf("invalid job put key %x: %w", put.Key, derr)
			}
			rec, rerr := jobfmt.DecodeJobRecord(put.Value)
			if rerr != nil {
				return false, false, false, fmt.Errorf("invalid job record: %w", rerr)
			}
			if rec.Spec != nil && rec.Spec.Kind() == jobfmt.JobKindDML {
				hasGlobalDMLPut = true
			}
			if rec.State() == jobfmt.JobStateSucceeded {
				hasSucceeded = true
			}
		}
	}
	return hasSucceeded, hasTenantJobPut, hasGlobalDMLPut, nil
}

func hasRetentionGCDeletes(shard ids.ShardID, ch *EntryChanges) bool {
	if len(ch.ActiveDMLJobs) > 0 || hasTablePut(ch.JobData) || hasTablePut(ch.JobProgress) {
		return false
	}
	if hasOnlyTableDeletes(ch.TenantJobs) {
		return true
	}
	return shard == shardmap.GlobalID && hasOnlyTableDeletes(ch.Jobs)
}

type tenantRangeCheck func(m *Model, lower []byte) (bool, error)

func notTenantRange(*Model, []byte) (bool, error) { return false, nil }

func statelessTenantRange(fn func(lower []byte) bool) tenantRangeCheck {
	return func(_ *Model, lower []byte) (bool, error) {
		return fn(lower), nil
	}
}

func tableTenantRange(fn func(lower []byte, tt ids.TenantTypeID) bool) tenantRangeCheck {
	return func(m *Model, lower []byte) (bool, error) {
		if m == nil {
			return false, errors.New("tenant range check: model is nil")
		}
		_, id, ok := keyspace.GroupID(lower)
		if !ok {
			return false, fmt.Errorf("tenant range key %x has no table group ID", lower)
		}
		tbl := m.tables[catalog.ObjectID(id)]
		if tbl == nil {
			return false, fmt.Errorf("tenant range key %x references unknown table %d", lower, id)
		}
		if !tbl.HasTenant() {
			return false, nil
		}
		return fn(lower, tbl.TenantTypeID()), nil
	}
}

var tenantRangeChecks = keys.NewTable(keys.Cases[tenantRangeCheck]{
	TableRow: tableTenantRange(func(lower []byte, tt ids.TenantTypeID) bool {
		_, tn, rest, err := tablekey.DecodeTableRowPrefix(lower, tt)
		return err == nil && tn.HasTenant() && len(rest) == 0
	}),
	IndexEntry: tableTenantRange(func(lower []byte, tt ids.TenantTypeID) bool {
		_, _, tn, rest, err := tablekey.DecodeIndexEntryPrefix(lower, tt)
		return err == nil && tn.HasTenant() && len(rest) == 0
	}),
	UniqueEntry: tableTenantRange(func(lower []byte, tt ids.TenantTypeID) bool {
		_, _, tn, rest, err := tablekey.DecodeUniqueEntryPrefix(lower, tt)
		return err == nil && tn.HasTenant() && len(rest) == 0
	}),
	AutoIncrement: tableTenantRange(func(lower []byte, tt ids.TenantTypeID) bool {
		_, _, tn, err := tablekey.DecodeAutoIncrementKey(lower, tt)
		return err == nil && tn.HasTenant()
	}),
	IdempotencyKey: statelessTenantRange(func(lower []byte) bool {
		tn, rest, err := keyspace.DecodeIdempotencyKeyPrefix(lower)
		return err == nil && tn.HasTenant() && len(rest) == 0
	}),
	Job:            notTenantRange,
	StatementStats: notTenantRange,
	Descriptor:     notTenantRange,
	Name:           notTenantRange,
	IdCounter:      notTenantRange,
	ConsumerState:  notTenantRange,
	Role:           notTenantRange,
	Grant:          notTenantRange,
	Token:          notTenantRange,
	Issuer:         notTenantRange,
	TokenHash:      notTenantRange,
	ClusterState:   notTenantRange,
	StreamEnd:      notTenantRange,
	ColumnarPart:   notTenantRange,
	ColumnarWatermark: tableTenantRange(func(lower []byte, tt ids.TenantTypeID) bool {
		_, tn, err := tablekey.DecodeColumnarWatermarkKey(lower, tt)
		return err == nil && tn.HasTenant()
	}),
	ShardMap: notTenantRange,
	RowIdCounter: tableTenantRange(func(lower []byte, tt ids.TenantTypeID) bool {
		_, tn, err := tablekey.DecodeRowIdCounterKey(lower, tt)
		return err == nil && tn.HasTenant()
	}),
	RowIdMap:      notTenantRange,
	ColumnarMark:  notTenantRange,
	StreamEvent:   notTenantRange,
	StreamMeta:    notTenantRange,
	ScheduleState: notTenantRange,
	TenantFence:   notTenantRange,
	OutboxMeta:    notTenantRange,
	OutboxPayload: notTenantRange,
	InboxDedup:    notTenantRange,
	RetiredDedup:  notTenantRange,
	ControlState:  notTenantRange,
	DatabaseId:    notTenantRange,
	TenantStats: statelessTenantRange(func(lower []byte) bool {
		tn, rest, err := keyspace.DecodeTenantStatsPrefix(lower)
		return err == nil && tn.HasTenant() && len(rest) == 0
	}),
	CompletedEvent: notTenantRange,
	JobProgress:    notTenantRange,
	TenantJob: statelessTenantRange(func(lower []byte) bool {
		tn, rest, err := keyspace.DecodeTenantJobPrefix(lower)
		return err == nil && tn.HasTenant() && len(rest) == 0
	}),
	TableJobLease: notTenantRange,
	ActiveDmlJob: statelessTenantRange(func(lower []byte) bool {
		tn, rest, err := keyspace.DecodeActiveDmlJobPrefix(lower)
		return err == nil && tn.HasTenant() && len(rest) == 0
	}),
	JobData: statelessTenantRange(func(lower []byte) bool {
		tn, rest, err := keyspace.DecodeJobDataPrefix(lower)
		return err == nil && tn.HasTenant() && len(rest) == 0
	}),
})

func isTenantRange(m *Model, lower []byte) (bool, error) {
	k, ok := keys.KindOf(lower)
	if !ok {
		return false, nil
	}
	return tenantRangeChecks.Get(k)(m, lower)
}

func hasTenantRangeDelete(m *Model, ranges []logentry.TableDeleteRange, stats []logentry.Mutation) (bool, error) {
	for _, r := range ranges {
		ok, err := isTenantRange(m, r.Lower)
		if err != nil || ok {
			return ok, err
		}
	}
	for _, mut := range stats {
		if r, ok := mut.(logentry.TableDeleteRange); ok {
			isTn, err := isTenantRange(m, r.Lower)
			if err != nil || isTn {
				return isTn, err
			}
		}
	}
	return false, nil
}

// JobRecord returns the latest committed Meta job record for jid, if known.
func (m *Model) JobRecord(jid ids.JobID) (jobfmt.JobRecord, bool) {
	rec, ok := m.jobRecords[jid]
	return rec, ok
}

// ClassifyJobCommit classifies a markerless entry into one of the nine sealed
// JobCommit variants, rejecting commits on the wrong owner shard, or returns
// (nil, false) when the entry is not a valid job commit for shard.
func ClassifyJobCommit(m *Model, shard opt.Val[ids.ShardID], leaderTime time.Time, ch *EntryChanges) (JobCommit, bool) {
	if len(ch.JobProgress) > 0 {
		if sid, known := shard.Get(); known && sid == shardmap.MetaID {
			return nil, false
		}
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
				_, _, jid, err := keyspace.DecodeJobProgressKey(mm.Key)
				if err != nil {
					return nil, false
				}
				delIDs = append(delIDs, jid)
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
			tblID := opt.None[ids.ObjectID]()
			if tbl, _, ok := findPendingDDLForJob(m, jid); ok {
				tblID = opt.Some(tbl.ID)
			}
			return JobBackfillChunkCommit{
				Meta:         JobCommitMeta{JobID: jid},
				TableID:      tblID,
				TenantTypeID: tt,
				Bucket:       bucket,
				ProgressKey:  string(firstPut.Key),
				Progress:     prog,
				LeaderTime:   leaderTime,
			}, true
		}
		if hasDel {
			return JobProgressCleanupCommit{JobIDs: delIDs}, true
		}
		return nil, false
	}

	if len(ch.Jobs) > 0 {
		if sid, known := shard.Get(); known && sid != shardmap.MetaID {
			return nil, false
		}
		puts, dels, err := collapseJobMutations(ch.Jobs)
		if err != nil {
			return nil, false
		}
		if len(puts) == 0 && len(dels) > 0 {
			return JobRetentionGCCommit{JobIDs: dels}, true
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
		meta := JobCommitMeta{JobID: rec.ID}
		if !existed && rec.State() == jobfmt.JobStateRunning && rec.StopSeq == 0 && rec.ProcessedRows == 0 {
			return JobRegisterCommit{Meta: meta, Record: rec, TableID: ddlSpec.TableID}, true
		}
		if !existed {
			return nil, false
		}
		prevSpec, prevDDL := prev.Spec.(jobfmt.DDLJobSpec)
		if !prevDDL {
			return nil, false
		}
		switch {
		case (prev.State() == jobfmt.JobStateRunning && rec.State() == jobfmt.JobStatePaused) ||
			(prev.State() == jobfmt.JobStatePaused && rec.State() == jobfmt.JobStateRunning) ||
			((prev.State() == jobfmt.JobStateRunning || prev.State() == jobfmt.JobStatePaused) && rec.State() == jobfmt.JobStateKilled):
			return JobControlCommit{Meta: meta, Prev: prev, Record: rec, TableID: prevSpec.TableID}, true
		case prev.State() == jobfmt.JobStateRunning && rec.State() == jobfmt.JobStateSucceeded:
			return JobFinalizeCommit{Meta: meta, Prev: prev, Record: rec, TableID: prevSpec.TableID}, true
		case prev.State() == jobfmt.JobStateRunning && rec.State() == jobfmt.JobStateFailed:
			return JobFailCommit{Meta: meta, Prev: prev, Record: rec, TableID: prevSpec.TableID}, true
		case prev.State() == jobfmt.JobStateRunning && rec.State() == jobfmt.JobStateRunning &&
			len(ch.Tables) == 0 && len(ch.Types) == 0 && len(ch.Ranges) == 0:
			return JobProgressCommit{Meta: meta, Prev: prev, Record: rec, TableID: prevSpec.TableID}, true
		default:
			return nil, false
		}
	}

	// Autonomous PromoteToWriteOnly updates 0x08 without touching 0x06.
	if len(ch.Tables) == 1 && len(ch.Names) == 0 && len(ch.Puts) == 0 && len(ch.Deletes) == 0 &&
		len(ch.Ranges) == 0 && len(ch.Entries) == 0 && len(ch.Records) == 0 && len(ch.Types) == 0 {
		if sid, known := shard.Get(); known && sid != shardmap.MetaID {
			return nil, false
		}
		tblID := slices.Sorted(maps.Keys(ch.Tables))[0]
		newTbl := ch.Tables[tblID]
		oldTbl := m.tables[tblID]
		if oldTbl == nil {
			return nil, false
		}
		if jid, ok := singlePromotedPendingDDL(oldTbl, newTbl); ok {
			return JobPromoteCommit{Meta: JobCommitMeta{JobID: jid}, TableID: tblID}, true
		}
	}
	return nil, false
}

func singlePromotedPendingDDL(oldTbl, newTbl *catalog.Table) (ids.JobID, bool) {
	if len(oldTbl.PendingDDL) != len(newTbl.PendingDDL) || len(oldTbl.PendingDDL) == 0 {
		return ids.JobID{}, false
	}
	var (
		promotedID ids.JobID
		changes    int
	)
	for _, np := range newTbl.PendingDDL {
		nh := np.DDLHeader()
		oh, existed := oldTbl.PendingHeader(nh.JobID)
		if !existed {
			return ids.JobID{}, false
		}
		if oh == nh {
			continue
		}
		if oh.Stage == catalog.StageDeleteOnly && nh.Stage == catalog.StageWriteOnly && !oh.Paused && !nh.Paused && oh.StopSeq == nh.StopSeq {
			changes++
			promotedID = nh.JobID
			continue
		}
		return ids.JobID{}, false
	}
	if changes != 1 {
		return ids.JobID{}, false
	}
	return promotedID, true
}

// checkImmutableJobFields fails TX-2 when rec differs from prev in any field
// but the ones that the life of a job changes: Status, ProcessedRows, and
// StopSeq.
func checkImmutableJobFields(prev, rec jobfmt.JobRecord, what string, add func(invariant, format string, args ...any)) {
	rec.Status, rec.ProcessedRows, rec.StopSeq = prev.Status, prev.ProcessedRows, prev.StopSeq
	want, err := jobfmt.EncodeJobRecord(prev)
	if err != nil {
		add("TX-2", "%s cannot encode the prior job record: %v", what, err)
		return
	}
	got, err := jobfmt.EncodeJobRecord(rec)
	if err != nil {
		add("TX-2", "%s cannot encode the new job record: %v", what, err)
		return
	}
	if !bytes.Equal(got, want) {
		add("TX-2", "%s changed an immutable field of the job record", what)
	}
}

// CheckJobCommit validates that ch contains ONLY the exact allowed descriptors,
// peer descriptors, nominal types, dropped ranges, and row/entry/counter
// effects for jc on shard, failing TX-2 on any mismatch or extra write.
func CheckJobCommit(m *Model, shard opt.Val[ids.ShardID], jc JobCommit, ch *EntryChanges, add func(invariant, format string, args ...any)) {
	MatchJobCommit(jc, JobCommitCases[struct{}]{
		Register: func(c JobRegisterCommit) struct{} {
			what := fmt.Sprintf("job register commit %s", c.Meta.JobID)
			checkMetaOwnerShard(shard, "job register", c.Meta.JobID, add)
			checkNoForbiddenJobEffects(ch, true, add)
			checkNoDataEffects(ch, add)
			if len(ch.Ranges) > 0 {
				add("TX-2", "%s deletes %d ranges", what, len(ch.Ranges))
			}
			if len(ch.Records) > 1 {
				add("TX-2", "%s writes %d idempotency records, want at most 1", what, len(ch.Records))
			}
			for _, k := range slices.Sorted(maps.Keys(ch.Records)) {
				tn, rest, err := keyspace.DecodeIdempotencyKeyPrefix([]byte(k))
				if err != nil || tn.HasTenant() || len(rest) == 0 {
					add("TX-2", "%s writes invalid idempotency key %x", what, []byte(k))
				}
			}
			oldTbl := m.tables[c.TableID]
			newTbl := ch.Tables[c.TableID]
			if oldTbl == nil || newTbl == nil {
				add("TX-2", "%s missing old or new descriptor for table %d", what, c.TableID)
				return struct{}{}
			}
			var added catalog.PendingDDL
			for _, p := range newTbl.PendingDDL {
				if p != nil && p.DDLHeader().JobID == c.Meta.JobID {
					added = p
					break
				}
			}
			if added == nil {
				add("TX-2", "%s does not attach PendingDDL on table %d", what, c.TableID)
				return struct{}{}
			}
			hdr := added.DDLHeader()
			wantStage := initialStageOfPending(added)
			if hdr.Paused || hdr.StopSeq != 0 || hdr.Stage != wantStage {
				add("TX-2", "%s attaches unexpected PendingDDL header %+v, want stage %s stop_seq 0 paused false", what, hdr, wantStage)
			}
			if len(newTbl.PendingDDL) != len(oldTbl.PendingDDL)+1 {
				add("TX-2", "%s changed PendingDDL count from %d to %d", what, len(oldTbl.PendingDDL), len(newTbl.PendingDDL))
			}
			// Collect the parent peer only for a non-self PendingAddLink; other
			// Register operations never touch peer descriptors.
			var regPeers []catalog.Descriptor
			wantTables := map[ids.ObjectID]*catalog.Table{c.TableID: newTbl}
			var wantParentID opt.Val[ids.ObjectID]
			if op, ok := added.(catalog.PendingAddLink); ok {
				if l, found := newTbl.LinkByID(op.LinkID); found && l.TargetTable != c.TableID {
					wantParentID = opt.Some(l.TargetTable)
					if newParent, has := ch.Tables[l.TargetTable]; has {
						regPeers = append(regPeers, newParent)
						wantTables[l.TargetTable] = newParent
					}
				}
			}
			undone, undonePeers, err := catalog.AbortOnlineDDL(newTbl, c.Meta.JobID, regPeers)
			if err != nil {
				add("TX-2", "%s cannot undo PendingDDL on table %d: %v", what, c.TableID, err)
			} else {
				checkRegisterMaxIDs(oldTbl, undone, added, what, add)
				norm := undone.Clone()
				norm.MaxColumnID = oldTbl.MaxColumnID
				norm.MaxIndexID = oldTbl.MaxIndexID
				norm.MaxConstraintID = oldTbl.MaxConstraintID
				norm.MaxLinkID = oldTbl.MaxLinkID
				eq, eerr := descriptorBytesEqual(norm, oldTbl)
				if eerr != nil || !eq {
					add("TX-2", "%s modified existing fields of table %d beyond attaching PendingDDL (err=%v)", what, c.TableID, eerr)
				}
				if pid, hasParent := wantParentID.Get(); hasParent {
					oldParent := m.tables[pid]
					if oldParent == nil || len(undonePeers) != 1 {
						add("TX-2", "%s missing or invalid parent peer descriptor %d", what, pid)
					} else if peq, perr := descriptorBytesEqual(undonePeers[0], oldParent); perr != nil || !peq {
						add("TX-2", "%s modified parent peer descriptor %d beyond adding incoming link (err=%v)", what, pid, perr)
					}
				}
			}
			tableFull, _ := m.tableFullName(c.TableID)
			wantTypes, err := expectedRegisterTypes(m, newTbl, c.Meta.JobID, tableFull)
			if err != nil {
				add("TX-2", "%s cannot compute expected nominal types: %v", what, err)
				return struct{}{}
			}
			checkExactDescriptors(wantTables, nil, nil, wantTypes, ch, what, add)
			return struct{}{}
		},
		Control: func(c JobControlCommit) struct{} {
			what := fmt.Sprintf("job control commit %s", c.Meta.JobID)
			checkMetaOwnerShard(shard, "job control", c.Meta.JobID, add)
			checkNoForbiddenJobEffects(ch, false, add)
			checkNoDataEffects(ch, add)
			checkImmutableJobFields(c.Prev, c.Record, what, add)
			oldTbl := m.tables[c.TableID]
			switch c.Record.State() {
			case jobfmt.JobStatePaused, jobfmt.JobStateRunning:
				wantPaused := c.Record.State() == jobfmt.JobStatePaused
				if len(ch.Ranges) > 0 {
					add("TX-2", "%s mutates %d ranges", what, len(ch.Ranges))
				}
				if oldTbl == nil {
					add("TX-2", "%s missing prior descriptor for table %d", what, c.TableID)
					return struct{}{}
				}
				wantDef, err := catalog.SetPendingDDLPaused(oldTbl, c.Meta.JobID, wantPaused)
				if err != nil {
					add("TX-2", "%s cannot compute SetPendingDDLPaused for table %d: %v", what, c.TableID, err)
					return struct{}{}
				}
				if hdr, ok := wantDef.PendingHeader(c.Meta.JobID); !ok || hdr.StopSeq != c.Record.StopSeq || hdr.Paused != wantPaused {
					add("TX-2", "%s mismatched job record state %s stop_seq %d vs expected header %+v", what, c.Record.State(), c.Record.StopSeq, hdr)
				}
				checkExactDescriptors(map[ids.ObjectID]*catalog.Table{c.TableID: wantDef}, nil, nil, nil, ch, what, add)
			case jobfmt.JobStateKilled:
				if c.Record.StopSeq < c.Prev.StopSeq {
					add("TX-2", "%s decreased stop_seq from %d to %d", what, c.Prev.StopSeq, c.Record.StopSeq)
				}
				checkAbortTransition(m, c.TableID, c.Meta.JobID, what, ch, add)
			case jobfmt.JobStateSucceeded, jobfmt.JobStateFailed:
				add("TX-2", "%s transitioned to invalid state %s", what, c.Record.State())
			default:
				add("TX-2", "%s transitioned to invalid state %s", what, c.Record.State())
			}
			return struct{}{}
		},
		Promote: func(c JobPromoteCommit) struct{} {
			what := fmt.Sprintf("job promote commit %s", c.Meta.JobID)
			checkMetaOwnerShard(shard, "job promote", c.Meta.JobID, add)
			checkNoForbiddenJobEffects(ch, false, add)
			checkNoDataEffects(ch, add)
			if len(ch.Jobs) > 0 || len(ch.Ranges) > 0 {
				add("TX-2", "%s has unexpected job or range mutations", what)
			}
			if rec, ok := m.jobRecords[c.Meta.JobID]; ok && rec.State() != jobfmt.JobStateRunning {
				add("TX-2", "%s ran while job state is %s", what, rec.State())
			}
			oldTbl := m.tables[c.TableID]
			if oldTbl == nil {
				add("TX-2", "%s missing prior descriptor for table %d", what, c.TableID)
				return struct{}{}
			}
			wantDef, err := catalog.PromoteToWriteOnly(oldTbl, c.Meta.JobID)
			if err != nil {
				add("TX-2", "%s cannot compute PromoteToWriteOnly for table %d: %v", what, c.TableID, err)
				return struct{}{}
			}
			checkExactDescriptors(map[ids.ObjectID]*catalog.Table{c.TableID: wantDef}, nil, nil, nil, ch, what, add)
			return struct{}{}
		},
		Finalize: func(c JobFinalizeCommit) struct{} {
			what := fmt.Sprintf("job finalize commit %s", c.Meta.JobID)
			checkMetaOwnerShard(shard, "job finalize", c.Meta.JobID, add)
			checkNoForbiddenJobEffects(ch, false, add)
			checkNoDataEffects(ch, add)
			checkImmutableJobFields(c.Prev, c.Record, what, add)
			if c.Record.StopSeq != c.Prev.StopSeq {
				add("TX-2", "%s changed stop_seq from %d to %d", what, c.Prev.StopSeq, c.Record.StopSeq)
			}
			oldTbl := m.tables[c.TableID]
			if oldTbl == nil {
				add("TX-2", "%s missing prior descriptor for table %d", what, c.TableID)
				return struct{}{}
			}
			oh, had := oldTbl.PendingHeader(c.Meta.JobID)
			if !had || oh.Stage != catalog.StageWriteOnly || oh.Paused {
				add("TX-2", "%s finalized invalid PendingDDL header %+v", what, oh)
				return struct{}{}
			}
			peers, err := loadPeersFromModel(m, oldTbl, c.Meta.JobID)
			if err != nil {
				add("TX-2", "%s cannot load peers for table %d: %v", what, c.TableID, err)
				return struct{}{}
			}
			wantDef, wantPeers, err := catalog.FinalizeOnlineDDL(oldTbl, c.Meta.JobID, peers)
			if err != nil {
				add("TX-2", "%s cannot compute FinalizeOnlineDDL for table %d: %v", what, c.TableID, err)
				return struct{}{}
			}
			wt, ws, wq, err := splitPeerDescriptors(wantDef, wantPeers)
			if err != nil {
				add("TX-2", "%s invalid peer descriptor: %v", what, err)
				return struct{}{}
			}
			checkExactDescriptors(wt, ws, wq, nil, ch, what, add)
			checkExactDroppedRanges(oldTbl, wantDef, ch.Ranges, add)
			return struct{}{}
		},
		Fail: func(c JobFailCommit) struct{} {
			what := fmt.Sprintf("job fail commit %s", c.Meta.JobID)
			checkMetaOwnerShard(shard, "job fail", c.Meta.JobID, add)
			checkNoForbiddenJobEffects(ch, false, add)
			checkNoDataEffects(ch, add)
			checkImmutableJobFields(c.Prev, c.Record, what, add)
			checkAbortTransition(m, c.TableID, c.Meta.JobID, what, ch, add)
			return struct{}{}
		},
		Progress: func(c JobProgressCommit) struct{} {
			what := fmt.Sprintf("job progress update commit %s", c.Meta.JobID)
			checkMetaOwnerShard(shard, "job progress update", c.Meta.JobID, add)
			checkNoForbiddenJobEffects(ch, false, add)
			checkNoDataEffects(ch, add)
			checkImmutableJobFields(c.Prev, c.Record, what, add)
			if len(ch.Ranges) > 0 {
				add("TX-2", "%s mutated %d ranges", what, len(ch.Ranges))
			}
			checkExactDescriptors(nil, nil, nil, nil, ch, what, add)
			if c.Record.ProcessedRows < c.Prev.ProcessedRows {
				add("TX-2", "%s decreased processed_rows from %d to %d", what, c.Prev.ProcessedRows, c.Record.ProcessedRows)
			}
			if c.Record.StopSeq != c.Prev.StopSeq {
				add("TX-2", "%s changed stop_seq from %d to %d", what, c.Prev.StopSeq, c.Record.StopSeq)
			}
			return struct{}{}
		},
		BackfillChunk: func(c JobBackfillChunkCommit) struct{} {
			checkBackfillChunk(m, shard, c, ch, add)
			return struct{}{}
		},
		ProgressCleanup: func(c JobProgressCleanupCommit) struct{} {
			if sid, known := shard.Get(); known && sid == shardmap.MetaID {
				add("TX-2", "job progress cleanup commit appeared on Meta shard")
			}
			checkNoForbiddenJobEffects(ch, false, add)
			if len(ch.Puts) > 0 || len(ch.Entries) > 0 || len(ch.Counters) > 0 || len(ch.RowIDCounters) > 0 ||
				len(ch.Ranges) > 0 || len(ch.Jobs) > 0 {
				add("TX-2", "job progress cleanup commit mixes non-0x27 mutations")
			}
			checkExactDescriptors(nil, nil, nil, nil, ch, "job progress cleanup commit", add)
			for _, jid := range c.JobIDs {
				if slices.Contains(c.PhysicallyTerminal, jid) {
					continue
				}
				if rec, ok := m.jobRecords[jid]; ok && !rec.State().IsTerminal(rec.Spec.Kind()) {
					add("TX-2", "job progress cleanup deleted 0x27 for non-terminal job %s in state %s", jid, rec.State())
				}
			}
			return struct{}{}
		},
		RetentionGC: func(c JobRetentionGCCommit) struct{} {
			checkMetaOwnerShard(shard, "job retention GC", ids.JobID{}, add)
			checkNoForbiddenJobEffects(ch, false, add)
			checkNoDataEffects(ch, add)
			if len(ch.Ranges) > 0 {
				add("TX-2", "job retention GC commit deletes %d ranges", len(ch.Ranges))
			}
			checkExactDescriptors(nil, nil, nil, nil, ch, "job retention GC commit", add)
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
