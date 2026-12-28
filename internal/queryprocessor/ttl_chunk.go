package queryprocessor

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/diskfull"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/interactive"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// TTLAppliedRow describes one row deleted or updated within a TTL chunk.
type TTLAppliedRow = exec.TTLAppliedRow

// TTLSkippedRow describes one row left untouched for a skippable TTL reason.
type TTLSkippedRow = exec.TTLSkippedRow

// TTLClearedColumn holds the cleared-value count for one column in a chunk.
type TTLClearedColumn struct {
	Name  string
	Count uint64
}

// TTLTableTarget identifies one live table that declares a row TTL or at least
// one public column TTL on a Data Shard.
type TTLTableTarget struct {
	TableID      ids.ObjectID
	SchemaName   string
	TableName    string
	SchemaIdent  dberr.Ident
	TableIdent   dberr.Ident
	HasTenant    bool
	TenantTypeID ids.TenantTypeID
	HasRowTTL    bool
	IsShared     bool
}

// TTLChunkRequest supplies chunk parameters and pass-local resume/retry state
// for ExecuteTTLChunk.
type TTLChunkRequest struct {
	TableID     ids.ObjectID
	Tenant      opt.Val[keyspace.Tenant]
	AfterPK     opt.Val[[]byte]
	OnlyPKs     [][]byte
	MaxScanRows opt.Val[int]
	// BlockedTargets holds pass-local (target, tenant) buffer_full blocks.
	BlockedTargets []TTLBlockedTarget
}

// TTLBlockedTarget identifies a hook target (and optional tenant) that returned
// BUFFER_FULL or TENANT_QUOTA_EXCEEDED earlier in the current TTL pass.
type TTLBlockedTarget = exec.TTLBlockedTarget

// TTLChunkOutcome is the sealed outcome of running one table TTL chunk.
type TTLChunkOutcome interface {
	ttlChunkOutcome()
}

// TTLChunkCommitted reports that a chunk finished evaluating (and committed
// when len(Applied) > 0).
type TTLChunkCommitted struct {
	LeaderNow          time.Time
	DeletedRows        uint64
	ClearedColumns     []TTLClearedColumn
	Applied            []TTLAppliedRow
	Skipped            []TTLSkippedRow
	OldestOverdue      opt.Val[time.Time]
	NextFutureDeadline opt.Val[time.Time]
	LastPK             opt.Val[[]byte]
	ReachedEnd         bool
	UsedIndex          bool
	// PeekIncomplete reports that the post-commit future-deadline peek did not
	// complete (either because PeekErr is non-nil or because a transient outcome
	// such as conflict, hold, fence, or leadership loss interrupted it).
	PeekIncomplete bool
	// PeekErr holds the fatal error returned by the post-commit future-deadline
	// peek, when one occurred.
	PeekErr error
}

// TTLChunkConflict reports a retryable OCC, SharedConflict, or catalog change.
type TTLChunkConflict struct{}

// TTLChunkFenced reports that the chunk's tenant is fenced and must be held
// without recording skip counts or warn logs.
type TTLChunkFenced struct{}

// TTLChunkHeld reports that BackgroundPaused or DISK_FULL held execution.
type TTLChunkHeld struct {
	DiskFull bool
}

// TTLChunkTableGone reports that the table no longer exists or has no TTL.
type TTLChunkTableGone struct{}

// TTLChunkNotLeader reports that the shard is not currently leading.
type TTLChunkNotLeader struct{}

// TTLChunkSharedDataSize reports that commit rejected the chunk for exceeding
// shared_data_size.
type TTLChunkSharedDataSize struct {
	Applied            []exec.TTLAppliedRow
	Skipped            []exec.TTLSkippedRow
	OldestOverdue      opt.Val[time.Time]
	NextFutureDeadline opt.Val[time.Time]
	LastPK             opt.Val[[]byte]
	ReachedEnd         bool
}

// TTLChunkTooLarge reports that building the chunk hit TX_TOO_LARGE or
// statement_memory and must be retried with a smaller scan cap down to a
// single row. When ScannedRows is 0, FailedPK identifies the single row whose
// scan, evaluation, or write failed when known.
type TTLChunkTooLarge struct {
	ScannedRows int
	FailedPK    opt.Val[[]byte]
}

// TTLChunkBufferFull reports that commit rejected the chunk for BUFFER_FULL or
// TENANT_QUOTA_EXCEEDED. AppliedPKs, LastPK, and ReachedEnd let the runner
// split multi-row chunks down to one row before marking Blocked full; Skipped,
// OldestOverdue, and NextFutureDeadline preserve observations from the
// rejected scan when the runner splits instead of rebuilding the same range.
type TTLChunkBufferFull struct {
	Blocked            TTLBlockedTarget
	AppliedPKs         [][]byte
	Skipped            []exec.TTLSkippedRow
	OldestOverdue      opt.Val[time.Time]
	NextFutureDeadline opt.Val[time.Time]
	LastPK             opt.Val[[]byte]
	ReachedEnd         bool
}

func (TTLChunkCommitted) ttlChunkOutcome()      {}
func (TTLChunkConflict) ttlChunkOutcome()       {}
func (TTLChunkFenced) ttlChunkOutcome()         {}
func (TTLChunkHeld) ttlChunkOutcome()           {}
func (TTLChunkTableGone) ttlChunkOutcome()      {}
func (TTLChunkNotLeader) ttlChunkOutcome()      {}
func (TTLChunkSharedDataSize) ttlChunkOutcome() {}
func (TTLChunkTooLarge) ttlChunkOutcome()       {}
func (TTLChunkBufferFull) ttlChunkOutcome()     {}

func tableHasTTL(t *catalog.Table) bool {
	if t.RowTTL.IsSome() {
		return true
	}
	return slices.ContainsFunc(t.Columns, func(c catalog.Column) bool {
		return c.Stage == catalog.StagePublic && c.TTL.IsSome()
	})
}

func tableTTLHasSharedRef(cat catalog.Reader, t *catalog.Table) (bool, error) {
	checkRefs := func(refs []catalog.LinkedTableColumnRef) (bool, error) {
		for _, ref := range refs {
			d, found, err := cat.Descriptor(ref.TargetTable)
			if err != nil {
				return false, err
			}
			if !found {
				continue
			}
			if target, ok := d.(*catalog.Table); ok && target.Shared {
				return true, nil
			}
		}
		return false, nil
	}
	if spec, ok := t.RowTTL.Get(); ok {
		if has, err := checkRefs(spec.LinkedRefs); err != nil || has {
			return has, err
		}
	}
	for _, c := range t.Columns {
		if c.Stage != catalog.StagePublic {
			continue
		}
		if spec, ok := c.TTL.Get(); ok {
			if has, err := checkRefs(spec.LinkedRefs); err != nil || has {
				return has, err
			}
		}
	}
	return false, nil
}

func quoteSQLIdent(s string) string {
	return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
}

func shardOwnsTable(p *Processor, shardID ids.ShardID, t *catalog.Table) bool {
	if shardID == shardmap.MetaID {
		return false
	}
	if !p.sharedRefs.IsMultiShard() {
		return true
	}
	if t.HasTenant() {
		return shardID != shardmap.GlobalID
	}
	return shardID == shardmap.GlobalID
}

// ListShardTTLTables returns every live table owned by shardID that declares a
// row TTL or at least one public column TTL. It reads locally applied state
// without opening a foreground snapshot.
func (c *JobCoordinator) ListShardTTLTables(_ context.Context, shardID ids.ShardID) ([]TTLTableTarget, error) {
	p, ok := c.processorFor(shardID)
	if !ok {
		return nil, nil
	}
	v, err := p.storage.View()
	if err != nil {
		return nil, snapshots.StateStopped()
	}
	var out []TTLTableTarget
	catScan := catalog.Scan(v.Scan)
	scanErr := v.Scan(keys.Descriptor.Tag(), keys.Descriptor.End(), func(key, value []byte) error {
		id, derr := keyspace.DecodeDescriptorKey(key)
		if derr != nil {
			return derr
		}
		d, derr := catalog.DecodeDescriptor(id, value)
		if derr != nil {
			return derr
		}
		tbl, isTbl := d.(*catalog.Table)
		if !isTbl || !tableHasTTL(tbl) || !shardOwnsTable(p, shardID, tbl) {
			return nil
		}
		sn, on, found, nerr := catScan.ObjectValidNamesByID(catalog.KindTable, id)
		if nerr != nil {
			return nerr
		}
		if !found {
			return nil
		}
		schemaName, tableName := sn.String(), on.String()
		schemaIdent := dberr.IdentOf(sn)
		tableIdent := dberr.IdentOf(on)
		out = append(out, TTLTableTarget{
			TableID:      id,
			SchemaName:   schemaName,
			TableName:    tableName,
			SchemaIdent:  schemaIdent,
			TableIdent:   tableIdent,
			HasTenant:    tbl.HasTenant(),
			TenantTypeID: tbl.TenantTypeID(),
			HasRowTTL:    tbl.RowTTL.IsSome(),
			IsShared:     tbl.Shared,
		})
		return nil
	})
	if cerr := v.Close(); cerr != nil {
		return nil, errors.Join(scanErr, cerr)
	}
	if scanErr != nil {
		return nil, scanErr
	}
	slices.SortFunc(out, func(a, b TTLTableTarget) int {
		return cmp.Compare(a.TableID, b.TableID)
	})
	return out, nil
}

// ListTTLTableTenants returns every tenant holding at least one row of tableID
// on shardID using one seek per tenant.
func (c *JobCoordinator) ListTTLTableTenants(_ context.Context, shardID ids.ShardID, tableID ids.ObjectID, tenantTypeID ids.TenantTypeID) (out []keyspace.Tenant, retErr error) {
	p, ok := c.processorFor(shardID)
	if !ok {
		return nil, nil
	}
	v, err := p.storage.View()
	if err != nil {
		return nil, snapshots.StateStopped()
	}
	defer func() { retErr = errors.Join(retErr, v.Close()) }()
	return exec.ListTTLTableTenants(v.Scan, tableID, tenantTypeID)
}

// IsTTLTenantFenced reports whether kt is currently fenced on shardID.
func (c *JobCoordinator) IsTTLTenantFenced(_ context.Context, shardID ids.ShardID, kt keyspace.Tenant) (bool, error) {
	p, ok := c.processorFor(shardID)
	if !ok {
		return false, nil
	}
	_, fenced, err := p.adj.TenantFence(kt)
	if err != nil {
		if isLeaderLost(err) {
			return false, nil
		}
		return false, err
	}
	return fenced, nil
}

// ExecuteTTLChunk runs one bounded table TTL chunk for req on shardID. It opens
// a fresh snapshot and uses snapshot.Taken() (never Machine.LeaderTime()) as
// leaderNow so idle shards expire deadlines promptly while preserving
// deadline <= leaderNow <= entry.LeaderTime.
func (c *JobCoordinator) ExecuteTTLChunk(ctx context.Context, shardID ids.ShardID, req TTLChunkRequest) (out TTLChunkOutcome, retErr error) {
	p, ok := c.processorFor(shardID)
	if !ok {
		return TTLChunkNotLeader{}, nil
	}
	paused, err := c.IsBackgroundPaused(ctx)
	if err == nil && !paused {
		paused, err = c.IsShardBackgroundPaused(ctx, shardID)
	}
	if err != nil {
		if isLeaderLost(err) {
			return TTLChunkNotLeader{}, nil
		}
		return nil, err
	}
	if paused && (!testport.Enabled || !testport.Defect(testport.DefectTableTTLIgnoreBackgroundPaused)) {
		return TTLChunkHeld{DiskFull: false}, nil
	}
	if diskfull.IsFull(p.diskFull) {
		return TTLChunkHeld{DiskFull: true}, nil
	}

	ktn := keyspace.NoTenant()
	var tn tenant.Key
	if tk, hasTn := req.Tenant.Get(); hasTn {
		ktn = tk
		idStr, _ := tk.ID()
		var terr error
		tn, terr = tenant.Parse(tk.TypeID(), idStr, "the tenant ID of table TTL")
		if terr != nil {
			return nil, terr
		}
	}

	s, err := p.sharedRefs.TenantSnapshot(ctx, tn, 0)
	if err != nil {
		return classifyTTLChunkErr(err)
	}
	s, shared, err := p.sharedRefs.Align(ctx, tn, s, 0, func(sh *snapshots.Handle) (bool, error) {
		cat := sh.Catalog().Reader(sh.Get)
		d, found, derr := cat.Descriptor(req.TableID)
		if derr != nil || !found {
			return false, derr
		}
		tbl, isTbl := d.(*catalog.Table)
		if !isTbl || !tableHasTTL(tbl) {
			return false, nil
		}
		return tableTTLHasSharedRef(cat, tbl)
	})
	if err != nil {
		return classifyTTLChunkErr(err)
	}
	ctrl, cerr := catalog.Get(s.Get).ControlState()
	if cerr != nil {
		return nil, errors.Join(cerr, s.Close())
	}
	if ctrl.BackgroundPaused && (!testport.Enabled || !testport.Defect(testport.DefectTableTTLIgnoreBackgroundPaused)) {
		return TTLChunkHeld{DiskFull: false}, s.Close()
	}
	leaderNow := s.Taken().Truncate(time.Microsecond)
	tx := p.newTxWithShared(s, shared, newRequest(ctx, tn))
	txOpen := true
	closeTx := func() error {
		if !txOpen {
			return nil
		}
		txOpen = false
		return tx.Close()
	}
	defer func() {
		if cerr := closeTx(); cerr != nil {
			retErr = errors.Join(retErr, cerr)
		}
	}()

	// Point-read DescriptorKey(T) so concurrent DROP/ALTER conflicts cleanly.
	rawDesc, foundDesc, err := tx.Get(nil, keyspace.DescriptorKey(req.TableID))
	if err != nil {
		return classifyTTLChunkErr(err)
	}
	if !foundDesc {
		return TTLChunkTableGone{}, nil
	}
	desc, err := catalog.DecodeDescriptor(req.TableID, rawDesc)
	if err != nil {
		return nil, err
	}
	tbl, isTbl := desc.(*catalog.Table)
	if !isTbl || !tableHasTTL(tbl) {
		return TTLChunkTableGone{}, nil
	}
	fullName, foundName, err := catalog.Scan(s.Scan).ObjectFullNameByID(catalog.KindTable, req.TableID)
	if err != nil {
		return classifyTTLChunkErr(err)
	}
	if !foundName {
		return TTLChunkTableGone{}, nil
	}
	schemaName, tableName := catalog.SplitName(fullName)

	skipFenceDefect := testport.Enabled && testport.Defect(testport.DefectTableTTLSkipFenceCheck)
	var fencePre *commitrequest.FencePrecondition
	if tbl.HasTenant() && !skipFenceDefect {
		pre := commitrequest.FencePrecondition{}
		fencePre = &pre
		cur, fenced, ferr := interactive.FenceAt(tx.Lookup, tn)
		if ferr != nil {
			return classifyTTLChunkErr(ferr)
		}
		if _, derr := commitrequest.DecideFence(cur, fenced, pre, commitrequest.FenceTransition{}); derr != nil {
			return TTLChunkFenced{}, nil
		}
	}

	selPlan, updPlan, opts, err := buildTTLPlans(tx, s.Scan, tbl, schemaName, tableName, tn, leaderNow, req)
	if err != nil {
		return classifyTTLChunkErr(err)
	}
	acct := tx.Account().Statement()
	chunkRes, err := exec.ExecuteTTLChunk(tx, acct, selPlan, nil, updPlan, p.lead, opts)
	if err != nil {
		if exec.IsTTLChunkSplitErr(err) {
			var failedPK opt.Val[[]byte]
			if chunkRes.VisitedRows == 0 {
				failedPK = chunkRes.FailedPK
			}
			return TTLChunkTooLarge{
				ScannedRows: chunkRes.VisitedRows,
				FailedPK:    failedPK,
			}, nil
		}
		return classifyTTLChunkErr(err)
	}
	nextFuture := chunkRes.NextFutureDeadline
	mergeOptTime := mergeTTLOptTime
	if len(chunkRes.Applied) == 0 && chunkRes.UsedIndex && chunkRes.ReachedEnd {
		peek, perr := peekTTLFutureDeadline(tx, acct, tbl, schemaName, tableName, tn, leaderNow, p.lead)
		if perr != nil {
			return classifyTTLChunkErr(perr)
		}
		nextFuture = mergeOptTime(nextFuture, peek)
	}

	deletedRows := uint64(0)
	clearedCounts := map[string]uint64{}
	for _, a := range chunkRes.Applied {
		if a.Deleted {
			deletedRows++
		}
		for _, cn := range a.ClearedCols {
			clearedCounts[cn]++
		}
	}
	var clearedCols []TTLClearedColumn
	for name, cnt := range clearedCounts {
		clearedCols = append(clearedCols, TTLClearedColumn{Name: name, Count: cnt})
	}
	slices.SortFunc(clearedCols, func(a, b TTLClearedColumn) int {
		return cmp.Compare(a.Name, b.Name)
	})
	committedOut := TTLChunkCommitted{
		LeaderNow:          leaderNow,
		DeletedRows:        deletedRows,
		ClearedColumns:     clearedCols,
		Applied:            chunkRes.Applied,
		Skipped:            chunkRes.Skipped,
		OldestOverdue:      chunkRes.OldestOverdue,
		NextFutureDeadline: nextFuture,
		LastPK:             chunkRes.LastPK,
		ReachedEnd:         chunkRes.ReachedEnd,
		UsedIndex:          chunkRes.UsedIndex,
	}
	if len(chunkRes.Applied) == 0 {
		return committedOut, nil
	}

	commitReq, failure, err := tx.Request()
	if err != nil {
		return classifyTTLChunkErr(err)
	}
	if failure != nil {
		return classifyTTLChunkErr(failure)
	}
	if len(commitReq.Mutations) == 0 && len(commitReq.BitmapEdits) == 0 {
		if chunkRes.UsedIndex && chunkRes.ReachedEnd {
			peek, perr := peekTTLFutureDeadline(tx, acct, tbl, schemaName, tableName, tn, leaderNow, p.lead)
			if perr != nil {
				return classifyTTLChunkErr(perr)
			}
			committedOut.NextFutureDeadline = mergeOptTime(committedOut.NextFutureDeadline, peek)
		}
		committedOut.Applied = nil
		committedOut.DeletedRows = 0
		committedOut.ClearedColumns = nil
		return committedOut, nil
	}
	commitReq.Tenant = ktn
	commitReq.FencePrecondition = fencePre
	commitReq.TTLOrigin = true
	commitReq.MinCommitTime = leaderNow
	commitReq.DiskFullPolicy = commitrequest.DiskFullRejectClient
	if p.holdsShared() {
		if err := ComputeSharedDataDelta(&commitReq, tx.PostStepSnapshot().Get, tx.SnapshotCatalog()); err != nil {
			return classifyTTLChunkErr(err)
		}
	}
	if err := closeTx(); err != nil {
		return nil, err
	}

	ans, err := p.adj.Commit(ctx, commitReq)
	if err != nil {
		if _, isFence := errors.AsType[*commitrequest.FenceRejected](err); isFence {
			return TTLChunkFenced{}, nil
		}
		if de, isDB := errors.AsType[*dberr.Error](err); isDB {
			errClass := ttlCommitErrClasses.Get(de.Reason())
			peekAfterReject := func() (opt.Val[time.Time], TTLChunkOutcome, error) {
				if !chunkRes.UsedIndex || !chunkRes.ReachedEnd {
					return nextFuture, nil, nil
				}
				return c.mergeTTLPeekAfterCommit(ctx, p, req.TableID, tn, leaderNow, nextFuture)
			}
			switch errClass {
			case ttlCommitErrDiskFull:
				return TTLChunkHeld{DiskFull: true}, nil
			case ttlCommitErrSizeLimit:
				if lim, _ := de.Value(reasons.MetadataLimit); lim == "shared_data_size" {
					nf, failOut, perr := peekAfterReject()
					if perr != nil {
						return nil, perr
					}
					if failOut != nil {
						return failOut, nil
					}
					return TTLChunkSharedDataSize{
						Applied:            chunkRes.Applied,
						Skipped:            chunkRes.Skipped,
						OldestOverdue:      chunkRes.OldestOverdue,
						NextFutureDeadline: nf,
						LastPK:             chunkRes.LastPK,
						ReachedEnd:         chunkRes.ReachedEnd,
					}, nil
				}
			case ttlCommitErrBufferFull, ttlCommitErrTenantQuota:
				target, _ := de.Value(reasons.MetadataObjectName)
				tnOpt := opt.None[keyspace.Tenant]()
				if errClass == ttlCommitErrTenantQuota && ktn.HasTenant() {
					tnOpt = opt.Some(ktn)
				}
				nf, failOut, perr := peekAfterReject()
				if perr != nil {
					return nil, perr
				}
				if failOut != nil {
					return failOut, nil
				}
				return TTLChunkBufferFull{
					Blocked:            TTLBlockedTarget{Target: target, Tenant: tnOpt},
					AppliedPKs:         appliedPKsOf(chunkRes.Applied),
					Skipped:            chunkRes.Skipped,
					OldestOverdue:      chunkRes.OldestOverdue,
					NextFutureDeadline: nf,
					LastPK:             chunkRes.LastPK,
					ReachedEnd:         chunkRes.ReachedEnd,
				}, nil
			case ttlCommitErrOther:
			}
		}
		return classifyTTLChunkErr(err)
	}
	switch ans.Kind {
	case commitrequest.Aborted, commitrequest.BuildAgain, commitrequest.Unknown:
		return TTLChunkConflict{}, nil
	case commitrequest.Committed:
		p.snapshots.Expire()
		if err := p.applied(ctx, ans.Ticket); err != nil {
			return nil, err
		}
		if chunkRes.ReachedEnd && chunkRes.UsedIndex {
			nf, failOut, perr := c.mergeTTLPeekAfterCommit(ctx, p, req.TableID, tn, leaderNow, committedOut.NextFutureDeadline)
			if perr != nil {
				committedOut.PeekIncomplete = true
				committedOut.PeekErr = perr
			} else if failOut != nil {
				committedOut.PeekIncomplete = true
			} else {
				committedOut.NextFutureDeadline = nf
			}
		}
		return committedOut, nil
	default:
		return TTLChunkConflict{}, nil
	}
}

func appliedPKsOf(applied []exec.TTLAppliedRow) [][]byte {
	if len(applied) == 0 {
		return nil
	}
	pks := make([][]byte, len(applied))
	for i, row := range applied {
		pks[i] = row.PK
	}
	return pks
}

func formatTTLTimestampLiteral(t time.Time) string {
	return "TIMESTAMP '" + t.UTC().Truncate(time.Microsecond).Format("2006-01-02T15:04:05.000000Z") + "'"
}

func buildTTLPlans(
	tx exec.Txn,
	scan catalog.Scan,
	tbl *catalog.Table,
	schemaName, tableName string,
	tn tenant.Key,
	leaderNow time.Time,
	req TTLChunkRequest,
) (*plan.Select, *plan.Update, exec.TTLChunkOptions, error) {
	fullTable := quoteSQLIdent(schemaName) + "." + quoteSQLIdent(tableName)
	nowLit := formatTTLTimestampLiteral(leaderNow)
	var (
		selectExprs []string
		whereTerms  []string
		setClauses  []string
		colTargets  []exec.TTLColumnTarget
		hasRowTTL   bool
		rowExprIdx  int
	)
	if spec, ok := tbl.RowTTL.Get(); ok {
		hasRowTTL = true
		rowExprIdx = len(selectExprs)
		selectExprs = append(selectExprs, "("+spec.Expr.SQL+")")
		whereTerms = append(whereTerms, "("+spec.Expr.SQL+") <= "+nowLit)
	}
	for pos, col := range tbl.Columns {
		if col.Stage != catalog.StagePublic {
			continue
		}
		spec, ok := col.TTL.Get()
		if !ok {
			continue
		}
		exprIdx := len(selectExprs)
		setIdx := len(setClauses)
		selectExprs = append(selectExprs, "("+spec.Expr.SQL+")")
		whereTerms = append(whereTerms, "("+spec.Expr.SQL+") <= "+nowLit)
		setClauses = append(setClauses, quoteSQLIdent(col.Name)+" = "+spec.SetExpr.SQL)
		colTargets = append(colTargets, exec.TTLColumnTarget{
			Pos:     catalog.ColPos(pos),
			Name:    col.Name,
			ExprIdx: exprIdx,
			SetIdx:  setIdx,
		})
	}
	pkOrder := make([]string, len(tbl.PrimaryKey.Columns))
	for i, cid := range tbl.PrimaryKey.Columns {
		ppos, found := tbl.ColumnIndex(cid)
		if !found {
			return nil, nil, exec.TTLChunkOptions{}, dberr.Internal(fmt.Errorf("table %d primary key column %d missing", tbl.ID, cid))
		}
		pkOrder[i] = quoteSQLIdent(tbl.Columns[ppos].Name)
	}
	selSQL := "SELECT " + strings.Join(selectExprs, ", ") +
		" FROM " + fullTable +
		" WHERE " + strings.Join(whereTerms, " OR ") +
		" ORDER BY " + strings.Join(pkOrder, ", ")

	parsedSel, perr := syntax.Parse(selSQL)
	if perr != nil {
		return nil, nil, exec.TTLChunkOptions{}, perr
	}
	cat := bind.Catalog{Uses: tx.Catalog(), Reads: tx.Catalog(), Snapshot: tx.Catalog(), Scan: scan}
	bReq := bind.Request{Scope: bind.ScopeOf(tn)}
	deleteHooks, err := bind.CompileDeleteHooks(cat, tbl, schemaName+"."+tableName, false)
	if err != nil {
		return nil, nil, exec.TTLChunkOptions{}, err
	}
	boundSel, err := bind.Bind(parsedSel, cat, bReq)
	if err != nil {
		return nil, nil, exec.TTLChunkOptions{}, err
	}
	selPlan, isSel := plan.Build(boundSel.Statement).(*plan.Select)
	if !isSel {
		return nil, nil, exec.TTLChunkOptions{}, dberr.Internal(errors.New("TTL select did not produce *plan.Select"))
	}

	var updPlan *plan.Update
	if len(setClauses) > 0 {
		updSQL := "UPDATE " + fullTable + " SET " + strings.Join(setClauses, ", ") + " WHERE FALSE"
		parsedUpd, uperr := syntax.Parse(updSQL)
		if uperr != nil {
			return nil, nil, exec.TTLChunkOptions{}, uperr
		}
		boundUpd, uerr := bind.Bind(parsedUpd, cat, bReq)
		if uerr != nil {
			return nil, nil, exec.TTLChunkOptions{}, uerr
		}
		var isUpd bool
		updPlan, isUpd = plan.Build(boundUpd.Statement).(*plan.Update)
		if !isUpd {
			return nil, nil, exec.TTLChunkOptions{}, dberr.Internal(errors.New("TTL update did not produce *plan.Update"))
		}
	}

	var onlyPKs map[string]bool
	if len(req.OnlyPKs) > 0 {
		onlyPKs = make(map[string]bool, len(req.OnlyPKs))
		for _, pk := range req.OnlyPKs {
			onlyPKs[string(pk)] = true
		}
	}
	opts := exec.TTLChunkOptions{
		HasRowTTL:            hasRowTTL,
		RowExprIdx:           rowExprIdx,
		ColTTLs:              colTargets,
		LeaderNow:            leaderNow,
		MaxReadBytes:         exec.TTLChunkDefaultReadBytes,
		MaxWriteBytes:        exec.TTLChunkDefaultWriteBytes,
		MaxScanRows:          req.MaxScanRows,
		AfterPK:              req.AfterPK,
		OnlyPKs:              onlyPKs,
		DeleteHooks:          deleteHooks,
		BlockedTargets:       req.BlockedTargets,
		ExpireBeforeDeadline: testport.Enabled && testport.Defect(testport.DefectTableTTLExpireBeforeDeadline),
	}
	return selPlan, updPlan, opts, nil
}

func mergeTTLOptTime(a, b opt.Val[time.Time]) opt.Val[time.Time] {
	bv, hasB := b.Get()
	if !hasB {
		return a
	}
	av, hasA := a.Get()
	if !hasA || bv.Before(av) {
		return opt.Some(bv)
	}
	return a
}

func (c *JobCoordinator) mergeTTLPeekAfterCommit(ctx context.Context, p *Processor, tableID ids.ObjectID, tn tenant.Key, leaderNow time.Time, cur opt.Val[time.Time]) (opt.Val[time.Time], TTLChunkOutcome, error) {
	peek, perr := c.peekTTLFutureAfterCommit(ctx, p, tableID, tn, leaderNow)
	if perr != nil {
		out, coutErr := classifyTTLChunkErr(perr)
		if coutErr != nil {
			return cur, nil, coutErr
		}
		return cur, out, nil
	}
	return mergeTTLOptTime(cur, peek), nil, nil
}

func (c *JobCoordinator) peekTTLFutureAfterCommit(ctx context.Context, p *Processor, tableID ids.ObjectID, tn tenant.Key, leaderNow time.Time) (res opt.Val[time.Time], retErr error) {
	s, err := p.sharedRefs.TenantSnapshot(ctx, tn, 0)
	if err != nil {
		return opt.None[time.Time](), err
	}
	s, shared, err := p.sharedRefs.Align(ctx, tn, s, 0, func(sh *snapshots.Handle) (bool, error) {
		cat := sh.Catalog().Reader(sh.Get)
		d, found, derr := cat.Descriptor(tableID)
		if derr != nil || !found {
			return false, derr
		}
		tbl, isTbl := d.(*catalog.Table)
		if !isTbl || !tableHasTTL(tbl) {
			return false, nil
		}
		return tableTTLHasSharedRef(cat, tbl)
	})
	if err != nil {
		return opt.None[time.Time](), err
	}
	tx := p.newTxWithShared(s, shared, newRequest(ctx, tn))
	defer func() { retErr = errors.Join(retErr, tx.Close()) }()
	d, found, err := tx.Catalog().Descriptor(tableID)
	if err != nil || !found {
		return opt.None[time.Time](), err
	}
	tbl, isTbl := d.(*catalog.Table)
	if !isTbl || !tableHasTTL(tbl) {
		return opt.None[time.Time](), nil
	}
	fullName, foundName, err := catalog.Scan(s.Scan).ObjectFullNameByID(catalog.KindTable, tableID)
	if err != nil || !foundName {
		return opt.None[time.Time](), err
	}
	schemaName, tableName := catalog.SplitName(fullName)
	return peekTTLFutureDeadline(tx, tx.Account().Statement(), tbl, schemaName, tableName, tn, leaderNow, p.lead)
}

func peekTTLFutureDeadline(
	tx exec.Txn,
	acct *account.Statement,
	tbl *catalog.Table,
	schemaName, tableName string,
	tn tenant.Key,
	leaderNow time.Time,
	lead exec.Leader,
) (opt.Val[time.Time], error) {
	fullTable := quoteSQLIdent(schemaName) + "." + quoteSQLIdent(tableName)
	nowLit := formatTTLTimestampLiteral(leaderNow)
	cat := bind.Catalog{Uses: tx.Catalog(), Reads: tx.Catalog(), Snapshot: tx.Catalog()}
	bReq := bind.Request{Scope: bind.ScopeOf(tn)}
	var exprs []string
	if spec, has := tbl.RowTTL.Get(); has {
		exprs = append(exprs, spec.Expr.SQL)
	}
	for _, col := range tbl.Columns {
		if col.Stage == catalog.StagePublic {
			if spec, has := col.TTL.Get(); has {
				exprs = append(exprs, spec.Expr.SQL)
			}
		}
	}
	var best opt.Val[time.Time]
	for _, e := range exprs {
		sql := "SELECT (" + e + ") FROM " + fullTable + " WHERE (" + e + ") > " + nowLit + " ORDER BY (" + e + ") LIMIT 1"
		parsed, perr := syntax.Parse(sql)
		if perr != nil {
			return opt.None[time.Time](), perr
		}
		bound, berr := bind.Bind(parsed, cat, bReq)
		if berr != nil {
			return opt.None[time.Time](), berr
		}
		sp, isSel := plan.Build(bound.Statement).(*plan.Select)
		if !isSel {
			return opt.None[time.Time](), dberr.Internal(errors.New("TTL deadline peek did not produce *plan.Select"))
		}
		dOpt, derr := exec.EvalTTLFutureDeadline(tx, acct, sp, nil, lead, leaderNow)
		if derr != nil {
			if _, ok := exec.TTLSkipReasonOf(derr); !ok {
				return opt.None[time.Time](), derr
			}
			// A single row's TTL expression failed (e.g., timestamp overflow):
			// fall back to a row-by-row scan so valid rows still schedule wake.
			scanSQL := "SELECT (" + e + ") FROM " + fullTable
			parsedScan, sperr := syntax.Parse(scanSQL)
			if sperr != nil {
				return opt.None[time.Time](), sperr
			}
			boundScan, sberr := bind.Bind(parsedScan, cat, bReq)
			if sberr != nil {
				return opt.None[time.Time](), sberr
			}
			scanPlan, isScanSel := plan.Build(boundScan.Statement).(*plan.Select)
			if !isScanSel {
				return opt.None[time.Time](), dberr.Internal(errors.New("TTL deadline scan did not produce *plan.Select"))
			}
			dOpt, derr = exec.EvalTTLFutureDeadlineScan(tx, acct, scanPlan, nil, lead, leaderNow)
			if derr != nil {
				return opt.None[time.Time](), derr
			}
		}
		if d, has := dOpt.Get(); has {
			if prev, hasPrev := best.Get(); !hasPrev || d.Before(prev) {
				best = opt.Some(d)
			}
		}
	}
	return best, nil
}

type ttlCommitErrClass uint8

const (
	ttlCommitErrOther ttlCommitErrClass = iota
	ttlCommitErrDiskFull
	ttlCommitErrSizeLimit
	ttlCommitErrBufferFull
	ttlCommitErrTenantQuota
)

var ttlCommitErrClasses = reasons.NewTable(reasons.Cases[ttlCommitErrClass]{
	DiskFull:              ttlCommitErrDiskFull,
	SizeLimitExceeded:     ttlCommitErrSizeLimit,
	BufferFull:            ttlCommitErrBufferFull,
	TenantQuotaExceeded:   ttlCommitErrTenantQuota,
	TxConflict:            ttlCommitErrOther,
	LeaderUnavailable:     ttlCommitErrOther,
	IssuerKeysUnavailable: ttlCommitErrOther,
	CommitResultUnknown:   ttlCommitErrOther,
	QueryKilled:           ttlCommitErrOther,
	AssertionFailed:       ttlCommitErrOther,
	ReceiptInvalid:        ttlCommitErrOther,
	WatermarkInvalid:      ttlCommitErrOther,
	IdempotencyKeyReused:  ttlCommitErrOther,
	JobInProgress:         ttlCommitErrOther,
	InvalidState:          ttlCommitErrOther,
	TenantNotDrained:      ttlCommitErrOther,
	TenantFenced:          ttlCommitErrOther,
	CheckViolation:        ttlCommitErrOther,
	NotNullViolation:      ttlCommitErrOther,
	ReferenceViolation:    ttlCommitErrOther,
	DependentsExist:       ttlCommitErrOther,
	UniqueViolation:       ttlCommitErrOther,
	NamedEventExists:      ttlCommitErrOther,
	ObjectAlreadyExists:   ttlCommitErrOther,
	ObjectNotFound:        ttlCommitErrOther,
	SqlSyntax:             ttlCommitErrOther,
	TypeMismatch:          ttlCommitErrOther,
	TenantMismatch:        ttlCommitErrOther,
	InvalidRequest:        ttlCommitErrOther,
	InvalidValue:          ttlCommitErrOther,
	ValueOutOfRange:       ttlCommitErrOther,
	DivisionByZero:        ttlCommitErrOther,
	TxTooLarge:            ttlCommitErrOther,
	SnapshotExpired:       ttlCommitErrOther,
	ServerBusy:            ttlCommitErrOther,
	DeadlineExceeded:      ttlCommitErrOther,
	Cancelled:             ttlCommitErrOther,
	PermissionDenied:      ttlCommitErrOther,
	Unauthenticated:       ttlCommitErrOther,
	Unimplemented:         ttlCommitErrOther,
	Internal:              ttlCommitErrOther,
})

type ttlChunkErrClass uint8

const (
	ttlChunkErrFatal ttlChunkErrClass = iota
	ttlChunkErrNotLeader
	ttlChunkErrConflict
	ttlChunkErrDiskFull
	ttlChunkErrFenced
)

var ttlChunkErrClasses = reasons.NewTable(reasons.Cases[ttlChunkErrClass]{
	LeaderUnavailable:     ttlChunkErrNotLeader,
	TxConflict:            ttlChunkErrConflict,
	CommitResultUnknown:   ttlChunkErrConflict,
	SnapshotExpired:       ttlChunkErrConflict,
	ServerBusy:            ttlChunkErrConflict,
	DiskFull:              ttlChunkErrDiskFull,
	TenantFenced:          ttlChunkErrFenced,
	IssuerKeysUnavailable: ttlChunkErrFatal,
	QueryKilled:           ttlChunkErrFatal,
	AssertionFailed:       ttlChunkErrFatal,
	ReceiptInvalid:        ttlChunkErrFatal,
	WatermarkInvalid:      ttlChunkErrFatal,
	IdempotencyKeyReused:  ttlChunkErrFatal,
	JobInProgress:         ttlChunkErrFatal,
	InvalidState:          ttlChunkErrFatal,
	TenantNotDrained:      ttlChunkErrFatal,
	CheckViolation:        ttlChunkErrFatal,
	NotNullViolation:      ttlChunkErrFatal,
	ReferenceViolation:    ttlChunkErrFatal,
	DependentsExist:       ttlChunkErrFatal,
	UniqueViolation:       ttlChunkErrFatal,
	NamedEventExists:      ttlChunkErrFatal,
	ObjectAlreadyExists:   ttlChunkErrFatal,
	ObjectNotFound:        ttlChunkErrFatal,
	SqlSyntax:             ttlChunkErrFatal,
	TypeMismatch:          ttlChunkErrFatal,
	TenantMismatch:        ttlChunkErrFatal,
	InvalidRequest:        ttlChunkErrFatal,
	InvalidValue:          ttlChunkErrFatal,
	ValueOutOfRange:       ttlChunkErrFatal,
	DivisionByZero:        ttlChunkErrFatal,
	BufferFull:            ttlChunkErrFatal,
	TenantQuotaExceeded:   ttlChunkErrFatal,
	TxTooLarge:            ttlChunkErrFatal,
	SizeLimitExceeded:     ttlChunkErrFatal,
	DeadlineExceeded:      ttlChunkErrFatal,
	Cancelled:             ttlChunkErrFatal,
	PermissionDenied:      ttlChunkErrFatal,
	Unauthenticated:       ttlChunkErrFatal,
	Unimplemented:         ttlChunkErrFatal,
	Internal:              ttlChunkErrFatal,
})

func classifyTTLChunkErr(err error) (TTLChunkOutcome, error) {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return nil, err
	}
	if isLeaderLost(err) {
		return TTLChunkNotLeader{}, nil
	}
	if _, deleted := errors.AsType[commitrequest.CounterDeleted](err); deleted {
		return TTLChunkConflict{}, nil
	}
	if _, isConflict := errors.AsType[conflictError](err); isConflict {
		return TTLChunkConflict{}, nil
	}
	if _, defChanged := errors.AsType[txn.DefinitionChanged](err); defChanged {
		return TTLChunkConflict{}, nil
	}
	if de, isDB := errors.AsType[*dberr.Error](err); isDB {
		switch ttlChunkErrClasses.Get(de.Reason()) {
		case ttlChunkErrNotLeader:
			return TTLChunkNotLeader{}, nil
		case ttlChunkErrConflict:
			return TTLChunkConflict{}, nil
		case ttlChunkErrDiskFull:
			return TTLChunkHeld{DiskFull: true}, nil
		case ttlChunkErrFenced:
			return TTLChunkFenced{}, nil
		case ttlChunkErrFatal:
		}
	}
	return nil, err
}
