package queryprocessor

import (
	"context"
	"errors"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/inflight"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// SnapshotOrigin identifies the snapshot LSN at which a snapshot-holding
// operation (Query, Watch Phase 1, ExecuteTx, or Transaction) began.
type SnapshotOrigin struct{ LSN logentry.LSN }

// CommitOrigin identifies the commit LSN of a commit-triggered event
// (Consumer/Queue/Schedule delivery or automatic Schedule firing).
type CommitOrigin struct{ LSN logentry.LSN }

// StatsRecorder records completed SQL statement executions and tenant workload
// deltas on the shard where they executed. Implementations must be safe for
// concurrent use and must not block on I/O.
type StatsRecorder interface {
	RecordStatement(sample StatementSample)
	RecordTenantQuery(sample TenantQuerySample)
	RecordTenantTx(sample TenantTxSample)
	RecordWatchPhase1Tenant(sample WatchPhase1TenantSample)
}

// StatementSample holds the metrics of one executed SQL statement recorded for
// system.statement_stats.
type StatementSample struct {
	PeriodStart          ids.StatsPeriodStart
	Tag                  opt.Val[ids.Tag]
	Fingerprint          ids.StatementFingerprint
	Statement            string
	StatementTruncated   bool
	GRPCCode             uint32
	Reason               opt.Val[string]
	DurationUs           uint64
	TraceID              ids.TraceID
	MatchedCount         uint64
	ChangedCount         uint64
	RowErrorCount        uint64
	MaxValueBytes        uint64
	MaxMemoryBytes       uint64
	MaxScanBytes         uint64
	MaxPageOrderKeyBytes uint64
	MaxWriteBytes        uint64
	MaxReadRecordBytes   uint64
}

// TenantQuerySample holds the tenant_stats delta of one completed read-only
// Query execution.
type TenantQuerySample struct {
	Origin          SnapshotOrigin
	Tenant          keyspace.Tenant
	PeriodStart     ids.StatsPeriodStart
	ExecutionTimeUs uint64
	ScanBytes       uint64
}

// WatchPhase1TenantSample holds the tenant_stats delta of one completed Watch
// Phase 1 snapshot evaluation (excluding query_count and Phase 2 wait time).
type WatchPhase1TenantSample struct {
	Origin          SnapshotOrigin
	Tenant          keyspace.Tenant
	PeriodStart     ids.StatsPeriodStart
	ExecutionTimeUs uint64
	ScanBytes       uint64
}

// TenantTxOutcome classifies the outcome of a transaction or DML job chunk
// attempt recorded in system.tenant_stats.
type TenantTxOutcome uint8

const (
	// TenantTxAborted increments tx_abort_count.
	TenantTxAborted TenantTxOutcome = iota
	// TenantTxCommitted increments tx_commit_count and records write, emitted,
	// and settled counts.
	TenantTxCommitted
	// TenantTxRetry records a retried attempt's conflict count, execution
	// time, and scan bytes without incrementing tx_commit_count or
	// tx_abort_count.
	TenantTxRetry
)

// TenantTxSample holds the tenant_stats delta of one completed ExecuteTx,
// Transaction, or DML job chunk attempt.
type TenantTxSample struct {
	Origin            SnapshotOrigin
	Tenant            keyspace.Tenant
	PeriodStart       ids.StatsPeriodStart
	Outcome           TenantTxOutcome
	ConflictCount     uint64
	ExecutionTimeUs   uint64
	ScanBytes         uint64
	WriteBytes        uint64
	EmittedEventCount uint64
	SettledEventCount uint64
}

func statsTenantOf(tn tenant.Key) keyspace.Tenant {
	id, ok := tn.Get()
	if !ok {
		return keyspace.NoTenant()
	}
	return keyspace.ForTenant(tn.TypeID(), id)
}

type stmtStats struct {
	rec  StatsRecorder
	wall clock.Clock
	now  func() time.Time
}

func stmtStatsOf(p *Processor) stmtStats {
	return stmtStats{rec: p.stats, wall: p.wall, now: p.now}
}

func globalStatsRecorder(p *Processor) StatsRecorder {
	if p.sharedRefs.IsMultiShard() {
		if g := p.router.Global(); g != nil {
			if gp, ok := g.Processor(); ok {
				return gp.stats
			}
		}
		return nil
	}
	return p.stats
}

func statsPeriodOf(t time.Time) ids.StatsPeriodStart {
	return ids.StatsPeriodStartOf(ids.EpochMicrosOf(t))
}

func (s stmtStats) startTime() clock.Mono {
	if s.rec == nil || s.wall == nil {
		return clock.Mono{}
	}
	return s.wall.MonoNow()
}

func (s stmtStats) elapsedSince(start clock.Mono) time.Duration {
	if s.rec == nil || s.wall == nil || start.IsZero() {
		return 0
	}
	return max(0, s.wall.MonoNow().Sub(start))
}

func (s stmtStats) recordTenantQuery(origin SnapshotOrigin, tn tenant.Key, snapTaken time.Time, elapsed time.Duration, st *account.Statement) {
	if s.rec == nil {
		return
	}
	var scan uint64
	if st != nil {
		scan = st.ScannedBytes()
	}
	s.rec.RecordTenantQuery(TenantQuerySample{
		Origin:          origin,
		Tenant:          statsTenantOf(tn),
		PeriodStart:     statsPeriodOf(snapTaken.Add(elapsed)),
		ExecutionTimeUs: uint64(max(0, elapsed.Microseconds())),
		ScanBytes:       scan,
	})
}

func (s stmtStats) recordWatchPhase1Tenant(origin SnapshotOrigin, tn tenant.Key, snapTaken time.Time, elapsed time.Duration, st *account.Statement) {
	if s.rec == nil {
		return
	}
	var scan uint64
	if st != nil {
		scan = st.ScannedBytes()
	}
	s.rec.RecordWatchPhase1Tenant(WatchPhase1TenantSample{
		Origin:          origin,
		Tenant:          statsTenantOf(tn),
		PeriodStart:     statsPeriodOf(snapTaken.Add(elapsed)),
		ExecutionTimeUs: uint64(max(0, elapsed.Microseconds())),
		ScanBytes:       scan,
	})
}

type tenantTxState uint8

const (
	tenantTxIdle tenantTxState = iota
	tenantTxUnadmitted
	tenantTxAdmitted
	tenantTxReplayed
	tenantTxSuppressed
)

type tenantTxAccum struct {
	state      tenantTxState
	sawStep    bool
	origin     opt.Val[SnapshotOrigin]
	snapTaken  time.Time
	execTime   time.Duration
	scanBytes  uint64
	conflicts  uint64
	committed  bool
	commitTime time.Time
	writeBytes uint64
	emitted    uint64
	settled    uint64
	purged     bool
}

func (a *tenantTxAccum) beginUnadmitted(lsn logentry.LSN, snapTaken time.Time) {
	a.state = tenantTxUnadmitted
	a.origin = opt.Some(SnapshotOrigin{LSN: lsn})
	a.snapTaken = snapTaken
}

func (a *tenantTxAccum) admit() {
	if a.state == tenantTxUnadmitted {
		a.state = tenantTxAdmitted
	}
}

func (a *tenantTxAccum) beginAdmitted(lsn logentry.LSN, snapTaken time.Time) {
	if a.state == tenantTxReplayed || a.state == tenantTxSuppressed {
		return
	}
	a.state = tenantTxAdmitted
	if !a.origin.IsSome() {
		a.origin = opt.Some(SnapshotOrigin{LSN: lsn})
	}
	a.snapTaken = snapTaken
}

func (a *tenantTxAccum) markReplayed() {
	a.state = tenantTxReplayed
}

func (a *tenantTxAccum) suppressStep0() {
	a.state = tenantTxSuppressed
}

func (a *tenantTxAccum) markSawStep() {
	a.sawStep = true
}

func (a *tenantTxAccum) addStep(elapsed time.Duration, st *account.Statement) {
	if a == nil || a.state != tenantTxAdmitted {
		return
	}
	var scan uint64
	if st != nil {
		scan = st.ScannedBytes()
	}
	a.addStepRaw(elapsed, scan)
}

func (a *tenantTxAccum) addStepRaw(elapsed time.Duration, scanBytes uint64) {
	if a == nil || a.state != tenantTxAdmitted {
		return
	}
	a.execTime += max(0, elapsed)
	a.scanBytes += scanBytes
}

func (a *tenantTxAccum) addConflict() {
	if a != nil && a.state == tenantTxAdmitted {
		a.conflicts++
	}
}

func (a *tenantTxAccum) setCommitted(cr commitResult) {
	a.committed = true
	a.commitTime = cr.commitTime
	a.writeBytes = cr.writeBytes
	a.emitted = cr.emitted
	a.settled = cr.settled
	a.purged = cr.purged
}

func (a *tenantTxAccum) finish(rec StatsRecorder, tn tenant.Key, committed bool) {
	outcome := TenantTxAborted
	if committed {
		outcome = TenantTxCommitted
	}
	a.finishOutcome(rec, tn, outcome)
}

func (a *tenantTxAccum) finishOutcome(rec StatsRecorder, tn tenant.Key, outcome TenantTxOutcome) {
	origin, began := a.origin.Get()
	if rec == nil || !began || a.state != tenantTxAdmitted {
		return
	}
	if outcome == TenantTxCommitted && a.purged {
		return
	}
	endTime := a.snapTaken.Add(a.execTime)
	if outcome == TenantTxCommitted && !a.commitTime.IsZero() {
		endTime = a.commitTime
	}
	sample := TenantTxSample{
		Origin:          origin,
		Tenant:          statsTenantOf(tn),
		PeriodStart:     statsPeriodOf(endTime),
		Outcome:         outcome,
		ConflictCount:   a.conflicts,
		ExecutionTimeUs: uint64(max(0, a.execTime.Microseconds())),
		ScanBytes:       a.scanBytes,
	}
	if outcome == TenantTxCommitted {
		sample.WriteBytes = a.writeBytes
		sample.EmittedEventCount = a.emitted
		sample.SettledEventCount = a.settled
	}
	rec.RecordTenantTx(sample)
}

func (a *tenantTxAccum) finishBatch(rec StatsRecorder, tn tenant.Key, err error) {
	a.finish(rec, tn, err == nil)
}

var admissionRejectReasons = reasons.NewTable(reasons.Cases[bool]{
	TxConflict:            false,
	LeaderUnavailable:     false,
	IssuerKeysUnavailable: false,
	CommitResultUnknown:   false,
	QueryKilled:           false,
	AssertionFailed:       false,
	ReceiptInvalid:        false,
	WatermarkInvalid:      false,
	IdempotencyKeyReused:  true,
	CheckViolation:        false,
	NotNullViolation:      false,
	ReferenceViolation:    false,
	DependentsExist:       false,
	JobInProgress:         false,
	InvalidState:          false,
	TenantNotDrained:      false,
	TenantFenced:          true,
	UniqueViolation:       false,
	NamedEventExists:      false,
	ObjectAlreadyExists:   false,
	ObjectNotFound:        false,
	SqlSyntax:             false,
	TypeMismatch:          false,
	TenantMismatch:        false,
	InvalidRequest:        false,
	InvalidValue:          false,
	ValueOutOfRange:       false,
	DivisionByZero:        false,
	BufferFull:            false,
	TenantQuotaExceeded:   false,
	DiskFull:              false,
	TxTooLarge:            false,
	SnapshotExpired:       false,
	SizeLimitExceeded:     false,
	ServerBusy:            false,
	DeadlineExceeded:      false,
	Cancelled:             false,
	PermissionDenied:      true,
	Unauthenticated:       true,
	Unimplemented:         false,
	Internal:              false,
})

var queryValidityRejectReasons = reasons.NewTable(reasons.Cases[bool]{
	TxConflict:            false,
	LeaderUnavailable:     false,
	IssuerKeysUnavailable: false,
	CommitResultUnknown:   false,
	QueryKilled:           false,
	AssertionFailed:       false,
	ReceiptInvalid:        false,
	WatermarkInvalid:      false,
	IdempotencyKeyReused:  false,
	CheckViolation:        false,
	NotNullViolation:      false,
	ReferenceViolation:    false,
	DependentsExist:       false,
	JobInProgress:         false,
	InvalidState:          false,
	TenantNotDrained:      false,
	TenantFenced:          false,
	UniqueViolation:       false,
	NamedEventExists:      false,
	ObjectAlreadyExists:   false,
	ObjectNotFound:        false,
	SqlSyntax:             false,
	TypeMismatch:          false,
	TenantMismatch:        false,
	InvalidRequest:        true,
	InvalidValue:          true,
	ValueOutOfRange:       false,
	DivisionByZero:        false,
	BufferFull:            false,
	TenantQuotaExceeded:   false,
	DiskFull:              false,
	TxTooLarge:            false,
	SnapshotExpired:       false,
	SizeLimitExceeded:     false,
	ServerBusy:            false,
	DeadlineExceeded:      false,
	Cancelled:             false,
	PermissionDenied:      false,
	Unauthenticated:       false,
	Unimplemented:         true,
	Internal:              false,
})

func isAdmissionRejection(err error) bool {
	de, ok := errors.AsType[*dberr.Error](err)
	return ok && admissionRejectReasons.Get(de.Reason())
}

func isQueryValidityRejection(err error) bool {
	de, ok := errors.AsType[*dberr.Error](err)
	return ok && queryValidityRejectReasons.Get(de.Reason())
}

func (s stmtStats) build(req *account.Request, parsed *syntax.Parsed, err error, elapsed time.Duration, matched, changed, rowErrors uint64, st *account.Statement, paginated, readOnly bool, tx *account.Transaction) opt.Val[StatementSample] {
	if s.rec == nil || parsed == nil || parsed.Statement == nil {
		return opt.None[StatementSample]()
	}
	if err != nil && req != nil {
		if h, ok := inflight.LookupHandle(req.Context()); ok {
			err = h.MapErr(err)
		}
	}
	var ctxErr error
	if req != nil {
		ctxErr = req.Context().Err()
	}
	code, reason, skip := classifyStatementErr(err, ctxErr)
	if skip {
		return opt.None[StatementSample]()
	}
	shape := syntax.StatementShapeOf(parsed)
	var tag opt.Val[ids.Tag]
	var traceID ids.TraceID
	if req != nil {
		tag = req.Tag
		traceID = req.TraceID
	}
	var maxVal, maxMem, maxScan, maxOrderKey uint64
	if st != nil {
		maxVal = st.MaxValueBytes()
		maxMem = uint64(max(st.PeakMemory(), 0))
		if paginated {
			maxScan = st.PageScannedBytes()
			maxOrderKey = st.MaxPageOrderKeyBytes()
		}
	}
	var maxWrite, maxReadRec uint64
	if !readOnly && tx != nil {
		maxWrite = uint64(max(tx.Writes(), 0))
		maxReadRec = uint64(max(tx.ReadRecord(), 0))
	}
	now := time.Time{}
	if s.now != nil {
		now = s.now()
	} else if s.wall != nil {
		now = s.wall.WallNow().Time()
	}
	return opt.Some(StatementSample{
		PeriodStart:          statsPeriodOf(now),
		Tag:                  tag,
		Fingerprint:          shape.Fingerprint,
		Statement:            shape.Statement.String(),
		StatementTruncated:   shape.Truncated,
		GRPCCode:             code,
		Reason:               reason,
		DurationUs:           uint64(max(0, elapsed.Microseconds())),
		TraceID:              traceID,
		MatchedCount:         matched,
		ChangedCount:         changed,
		RowErrorCount:        rowErrors,
		MaxValueBytes:        maxVal,
		MaxMemoryBytes:       maxMem,
		MaxScanBytes:         maxScan,
		MaxPageOrderKeyBytes: maxOrderKey,
		MaxWriteBytes:        maxWrite,
		MaxReadRecordBytes:   maxReadRec,
	})
}

func (s stmtStats) emit(sample opt.Val[StatementSample]) {
	if s.rec == nil {
		return
	}
	if v, ok := sample.Get(); ok {
		s.rec.RecordStatement(v)
	}
}

func (s stmtStats) record(req *account.Request, parsed *syntax.Parsed, err error, elapsed time.Duration, matched, changed, rowErrors uint64, st *account.Statement, paginated, readOnly bool, tx *account.Transaction) {
	s.emit(s.build(req, parsed, err, elapsed, matched, changed, rowErrors, st, paginated, readOnly, tx))
}

func streamOpStats(ops []commitrequest.StreamOp, domainOps []commitrequest.DomainOp) (emitted, settled uint64, purged bool) {
	v := &streamOpStatsVisitor{}
	for _, op := range ops {
		_ = op.AcceptStreamOp(v)
	}
	for _, op := range domainOps {
		switch op.(type) {
		case commitrequest.EventEmit:
			v.emitted++
		case commitrequest.EventPurgeTenant:
			v.purged = true
		case commitrequest.EventTruncate, commitrequest.EventExpire:
		default:
			// Ignore unexpected or typed-nil pointer values.
		}
	}
	return v.emitted, v.settled, v.purged
}

type streamOpStatsVisitor struct {
	emitted uint64
	settled uint64
	purged  bool
}

var _ commitrequest.StreamOpVisitor = (*streamOpStatsVisitor)(nil)

func (v *streamOpStatsVisitor) VisitStreamEmit(commitrequest.StreamEmit) error {
	v.emitted++
	return nil
}

func (v *streamOpStatsVisitor) VisitOutboxEmit(commitrequest.OutboxEmit) error {
	v.emitted++
	return nil
}

func (v *streamOpStatsVisitor) VisitConsumerSettle(op commitrequest.ConsumerSettle) error {
	switch op.Action {
	case commitrequest.SettleAck, commitrequest.SettleNak, commitrequest.SettleDefer, commitrequest.SettleTerm:
		v.settled++
	case commitrequest.SettleExtend:
	}
	return nil
}

func (v *streamOpStatsVisitor) VisitTenantPurge(commitrequest.TenantPurge) error {
	v.purged = true
	return nil
}

func (v *streamOpStatsVisitor) VisitStreamPurgeTenant(commitrequest.StreamPurgeTenant) error {
	v.purged = true
	return nil
}

func (*streamOpStatsVisitor) VisitStreamTruncate(commitrequest.StreamTruncate) error { return nil }
func (*streamOpStatsVisitor) VisitStreamExpire(commitrequest.StreamExpire) error     { return nil }
func (*streamOpStatsVisitor) VisitStreamPromote(commitrequest.StreamPromote) error   { return nil }
func (*streamOpStatsVisitor) VisitStreamCancel(commitrequest.StreamCancel) error     { return nil }
func (*streamOpStatsVisitor) VisitStreamExtend(commitrequest.StreamExtend) error     { return nil }
func (*streamOpStatsVisitor) VisitConsumerDeliver(commitrequest.ConsumerDeliver) error {
	return nil
}
func (*streamOpStatsVisitor) VisitConsumerExpire(commitrequest.ConsumerExpire) error { return nil }
func (*streamOpStatsVisitor) VisitConsumerBackfill(commitrequest.ConsumerBackfill) error {
	return nil
}
func (*streamOpStatsVisitor) VisitConsumerRedrive(commitrequest.ConsumerRedrive) error { return nil }
func (*streamOpStatsVisitor) VisitConsumerDeleteDLQ(commitrequest.ConsumerDeleteDLQ) error {
	return nil
}
func (*streamOpStatsVisitor) VisitConsumerInsertDLQ(commitrequest.ConsumerInsertDLQ) error {
	return nil
}
func (*streamOpStatsVisitor) VisitScheduleFire(commitrequest.ScheduleFire) error { return nil }
func (*streamOpStatsVisitor) VisitScheduleLiquidate(commitrequest.ScheduleLiquidate) error {
	return nil
}
func (*streamOpStatsVisitor) VisitOutboxDeliver(commitrequest.OutboxDeliver) error { return nil }
func (*streamOpStatsVisitor) VisitOutboxAck(commitrequest.OutboxAck) error         { return nil }
func (*streamOpStatsVisitor) VisitOutboxRetireDedup(commitrequest.OutboxRetireDedup) error {
	return nil
}
func (*streamOpStatsVisitor) VisitOutboxClearPendingRetire(commitrequest.OutboxClearPendingRetire) error {
	return nil
}
func (*streamOpStatsVisitor) VisitOutboxDiscard(commitrequest.OutboxDiscard) error { return nil }
func (*streamOpStatsVisitor) VisitOutboxDrop(commitrequest.OutboxDrop) error       { return nil }
func (*streamOpStatsVisitor) VisitOutboxRecordCutoff(commitrequest.OutboxRecordCutoff) error {
	return nil
}
func (*streamOpStatsVisitor) VisitOutboxSweep(commitrequest.OutboxSweep) error { return nil }

// classifyStatementErr maps a statement execution outcome and request context
// error to its canonical gRPC status code number and optional error reason,
// matching the RPC error mapping order (dberr -> DeadlineExceeded -> Canceled
// -> INTERNAL). OK always yields a nil reason. Conflicts (commit-time or
// counter deletion during execution) return skip=true because they are not
// attributed to one statement.
func classifyStatementErr(err, ctxErr error) (code uint32, reason opt.Val[string], skip bool) {
	if err == nil {
		return 0, opt.None[string](), false
	}
	if errors.Is(err, errConflict) {
		return 0, opt.None[string](), true
	}
	if _, ok := errors.AsType[commitrequest.CounterDeleted](err); ok {
		return 0, opt.None[string](), true
	}
	if e, ok := errors.AsType[*dberr.Error](err); ok {
		code = uint32(e.Reason().Code())
		if code != 0 {
			if r := e.Reason().Reason(); r != "" {
				reason = opt.Some(r)
			}
		}
		return code, reason, false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctxErr, context.DeadlineExceeded) {
		return uint32(connect.CodeDeadlineExceeded), opt.None[string](), false
	}
	if errors.Is(err, context.Canceled) || errors.Is(ctxErr, context.Canceled) {
		return uint32(connect.CodeCanceled), opt.None[string](), false
	}
	return uint32(connect.CodeInternal), opt.None[string](), false
}

type countingRows struct {
	out   exec.Rows
	count uint64
	yield func()
	acct  *account.Transaction
}

func (c *countingRows) Columns(cols []exec.Column) error {
	return c.out.Columns(cols)
}

func (c *countingRows) Row(row []types.Value) error {
	if c.yield != nil {
		c.yield()
	}
	if err := c.out.Row(row); err != nil {
		return err
	}
	c.count++
	if c.acct != nil {
		return c.acct.PassRows(0, 0)
	}
	return nil
}
