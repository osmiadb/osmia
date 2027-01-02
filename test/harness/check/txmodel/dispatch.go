package txmodel

import (
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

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
// job keys (0x06/0x27/0x28/0x29/0x2a/0x2b) that match no class return an error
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
		len(ch.JobLeases) > 0 || len(ch.ActiveDMLJobs) > 0 || len(ch.JobData) > 0
}

func hasRowOrStreamMutation(ch *EntryChanges) bool {
	return len(ch.Puts) > 0 || len(ch.Orphans) > 0 || len(ch.Deletes) > 0 ||
		len(ch.Entries) > 0 || len(ch.Ranges) > 0 || len(ch.Events) > 0 ||
		len(ch.EventEntries) > 0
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

// exhaustruct in golangci-lint (not the Go compiler) checks keys.Cases.
var tenantRangeChecks = keys.NewTable(keys.Cases[tenantRangeCheck]{
	TableRow: tableTenantRange(func(lower []byte, tt ids.TenantTypeID) bool {
		_, tn, rest, err := tablekey.DecodeTableRowPrefix(lower, tt)
		return err == nil && tn.HasTenant() && len(rest) == 0
	}),
	RowCell: tableTenantRange(func(lower []byte, tt ids.TenantTypeID) bool {
		_, tn, rest, err := tablekey.DecodeRowCellPrefix(lower, tt)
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
	RowIdMap:        notTenantRange,
	ColumnarMark:    notTenantRange,
	StreamEvent:     notTenantRange,
	StreamMeta:      notTenantRange,
	ScheduleState:   notTenantRange,
	TenantFence:     notTenantRange,
	OutboxMeta:      notTenantRange,
	OutboxPayload:   notTenantRange,
	InboxDedup:      notTenantRange,
	RetiredDedup:    notTenantRange,
	ControlState:    notTenantRange,
	DatabaseId:      notTenantRange,
	StampSigningKey: notTenantRange,
	EventEntry:      notTenantRange,
	EventMeta:       notTenantRange,
	TenantStats: statelessTenantRange(func(lower []byte) bool {
		tn, rest, err := keyspace.DecodeTenantStatsPrefix(lower)
		return err == nil && tn.HasTenant() && len(rest) == 0
	}),
	JobProgress: notTenantRange,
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
