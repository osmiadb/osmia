package workload

import (
	"fmt"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"
)

// TxOp is one request of the load. Its Body is a sealed variant distinguishing
// plain batches, paginated batches, single queries, paginated query walks,
// interactive transactions, and paginated interactive transactions so invalid
// field combinations cannot compile.
type TxOp struct {
	// Tenant is the tenant of the request as a tenant ref (TenantLayout.Ref),
	// or "" for none.
	Tenant string
	// FenceToken is the fence_token of the request, or "" for none.
	FenceToken string
	// Wait is the time for which the client waits before sending the request.
	Wait time.Duration
	// AwaitParts, when non-zero, is the number of live .cpart files on the
	// server that the client waits for before sending the request.
	AwaitParts int
	// MinLatestCatalog asks the worker to attach the latest catalog version
	// seen from a prior DDL response via x-osmia-min-catalog-version.
	MinLatestCatalog bool
	// AfterLastStamp asks the worker to attach the signed stamp from the
	// previous OK response in the same worker as ExecuteTx.after_stamp or
	// CommitTx.after_stamp.
	AfterLastStamp bool
	// Planned says that the request belongs to the online-change worker, whose
	// client neither cuts it nor assigns it a generated idempotency key.
	Planned bool
	// FailsWith is the error reason expected from a planned request or probe,
	// or "".
	FailsWith string
	// Body holds the sealed RPC variant payload.
	Body TxOpBody
}

// TxOpBody is the sealed set of RPC request payloads carried by a TxOp.
type TxOpBody interface {
	accept(txOpBodyVisitor)
}

// TxOpBodyCases holds one handler for each TxOpBody variant.
//
//exhaustruct:enforce
type TxOpBodyCases[R any] struct {
	ExecuteTx           func(ExecuteTxBody) R
	ExecuteTxPageWalk   func(ExecuteTxPageWalkBody) R
	Query               func(QueryBody) R
	QueryPageWalk       func(QueryPageWalkBody) R
	Transaction         func(TransactionBody) R
	TransactionPageWalk func(TransactionPageWalkBody) R
}

type txOpBodyVisitor interface {
	executeTx(ExecuteTxBody)
	executeTxPageWalk(ExecuteTxPageWalkBody)
	query(QueryBody)
	queryPageWalk(QueryPageWalkBody)
	transaction(TransactionBody)
	transactionPageWalk(TransactionPageWalkBody)
}

type txOpBodyMatcher[R any] struct {
	cases TxOpBodyCases[R]
	out   R
}

func (m *txOpBodyMatcher[R]) executeTx(b ExecuteTxBody) { m.out = m.cases.ExecuteTx(b) }
func (m *txOpBodyMatcher[R]) executeTxPageWalk(b ExecuteTxPageWalkBody) {
	m.out = m.cases.ExecuteTxPageWalk(b)
}
func (m *txOpBodyMatcher[R]) query(b QueryBody)                 { m.out = m.cases.Query(b) }
func (m *txOpBodyMatcher[R]) queryPageWalk(b QueryPageWalkBody) { m.out = m.cases.QueryPageWalk(b) }
func (m *txOpBodyMatcher[R]) transaction(b TransactionBody)     { m.out = m.cases.Transaction(b) }
func (m *txOpBodyMatcher[R]) transactionPageWalk(b TransactionPageWalkBody) {
	m.out = m.cases.TransactionPageWalk(b)
}

// Match runs the handler in c for the variant held in op.Body.
func (op TxOp) Match[R any](c TxOpBodyCases[R]) R {
	m := &txOpBodyMatcher[R]{cases: c}
	op.Body.accept(m)
	return m.out
}

// Method returns the history RPC method name of op.
func (op TxOp) Method() string {
	return op.Match(TxOpBodyCases[string]{
		ExecuteTx:           func(ExecuteTxBody) string { return history.MethodExecuteTx },
		ExecuteTxPageWalk:   func(ExecuteTxPageWalkBody) string { return history.MethodExecuteTx },
		Query:               func(QueryBody) string { return history.MethodQuery },
		QueryPageWalk:       func(QueryPageWalkBody) string { return history.MethodQuery },
		Transaction:         func(TransactionBody) string { return history.MethodTransaction },
		TransactionPageWalk: func(TransactionPageWalkBody) string { return history.MethodTransaction },
	})
}

// Steps returns the statements carried by op. Query and page-walk variants
// return a single-element slice holding their seed step.
func (op TxOp) Steps() []history.Step {
	return op.Match(TxOpBodyCases[[]history.Step]{
		ExecuteTx:           func(b ExecuteTxBody) []history.Step { return b.Steps },
		ExecuteTxPageWalk:   func(b ExecuteTxPageWalkBody) []history.Step { return []history.Step{b.Step} },
		Query:               func(b QueryBody) []history.Step { return []history.Step{b.Step} },
		QueryPageWalk:       func(b QueryPageWalkBody) []history.Step { return []history.Step{b.Step} },
		Transaction:         func(b TransactionBody) []history.Step { return b.Steps },
		TransactionPageWalk: func(b TransactionPageWalkBody) []history.Step { return []history.Step{b.Step} },
	})
}

// IdempotencyKey returns the idempotency key of op, or "" when op carries none.
func (op TxOp) IdempotencyKey() string {
	return op.Match(TxOpBodyCases[string]{
		ExecuteTx: func(b ExecuteTxBody) string {
			if id, ok := b.Idempotency.Get(); ok {
				return id.Key
			}
			return ""
		},
		ExecuteTxPageWalk: func(ExecuteTxPageWalkBody) string { return "" },
		Query:             func(QueryBody) string { return "" },
		QueryPageWalk:     func(QueryPageWalkBody) string { return "" },
		Transaction: func(b TransactionBody) string {
			if id, ok := b.Idempotency.Get(); ok {
				return id.Key
			}
			return ""
		},
		TransactionPageWalk: func(TransactionPageWalkBody) string { return "" },
	})
}

// IsRefusal reports whether op is a static rule refusal probe.
func (op TxOp) IsRefusal() bool {
	return op.Match(TxOpBodyCases[bool]{
		ExecuteTx:         func(b ExecuteTxBody) bool { return b.Mode.IsRefusal() },
		ExecuteTxPageWalk: func(ExecuteTxPageWalkBody) bool { return false },
		Query:             func(b QueryBody) bool { return b.Probe == opt.Some(history.RefusalQueryProbe()) },
		QueryPageWalk:     func(QueryPageWalkBody) bool { return false },
		Transaction:       func(TransactionBody) bool { return false },
		TransactionPageWalk: func(TransactionPageWalkBody) bool {
			return false
		},
	})
}

// ExecuteTx returns the ExecuteTxBody of op and true when op is a
// non-paginated ExecuteTx batch.
func (op TxOp) ExecuteTx() (ExecuteTxBody, bool) {
	type res struct {
		b  ExecuteTxBody
		ok bool
	}
	got := op.Match(TxOpBodyCases[res]{
		ExecuteTx:           func(b ExecuteTxBody) res { return res{b: b, ok: true} },
		ExecuteTxPageWalk:   func(ExecuteTxPageWalkBody) res { return res{} },
		Query:               func(QueryBody) res { return res{} },
		QueryPageWalk:       func(QueryPageWalkBody) res { return res{} },
		Transaction:         func(TransactionBody) res { return res{} },
		TransactionPageWalk: func(TransactionPageWalkBody) res { return res{} },
	})
	return got.b, got.ok
}

// Query returns the QueryBody of op and true when op is a single Query.
func (op TxOp) Query() (QueryBody, bool) {
	type res struct {
		b  QueryBody
		ok bool
	}
	got := op.Match(TxOpBodyCases[res]{
		ExecuteTx:           func(ExecuteTxBody) res { return res{} },
		ExecuteTxPageWalk:   func(ExecuteTxPageWalkBody) res { return res{} },
		Query:               func(b QueryBody) res { return res{b: b, ok: true} },
		QueryPageWalk:       func(QueryPageWalkBody) res { return res{} },
		Transaction:         func(TransactionBody) res { return res{} },
		TransactionPageWalk: func(TransactionPageWalkBody) res { return res{} },
	})
	return got.b, got.ok
}

// Transaction returns the TransactionBody of op and true when op is a
// non-paginated interactive Transaction.
func (op TxOp) Transaction() (TransactionBody, bool) {
	type res struct {
		b  TransactionBody
		ok bool
	}
	got := op.Match(TxOpBodyCases[res]{
		ExecuteTx:           func(ExecuteTxBody) res { return res{} },
		ExecuteTxPageWalk:   func(ExecuteTxPageWalkBody) res { return res{} },
		Query:               func(QueryBody) res { return res{} },
		QueryPageWalk:       func(QueryPageWalkBody) res { return res{} },
		Transaction:         func(b TransactionBody) res { return res{b: b, ok: true} },
		TransactionPageWalk: func(TransactionPageWalkBody) res { return res{} },
	})
	return got.b, got.ok
}

// ExecuteTxMode is the sealed mode/probe classification of an ExecuteTxBody.
// Mutually exclusive flags (read_only, dry_run, fold pair, boundary probe,
// static refusal, step refusal, redrive probe, key reuse probe) cannot be
// combined.
type ExecuteTxMode struct {
	impl executeTxModeImpl
}

type executeTxModeImpl interface {
	accept(executeTxModeVisitor)
}

// ExecuteTxModeCases holds one handler for each ExecuteTxMode variant.
//
//exhaustruct:enforce
type ExecuteTxModeCases[R any] struct {
	ReadWrite     func() R
	ReadOnly      func() R
	DryRun        func() R
	FoldPair      func() R
	RedriveProbe  func() R
	BoundaryProbe func() R
	RefusalProbe  func() R
	StepRefusal   func() R
	KeyReuse      func() R
}

type executeTxModeVisitor interface {
	readWrite()
	readOnly()
	dryRun()
	foldPair()
	redriveProbe()
	boundaryProbe()
	refusalProbe()
	stepRefusal()
	keyReuse()
}

type executeTxModeMatcher[R any] struct {
	cases ExecuteTxModeCases[R]
	out   R
}

func (m *executeTxModeMatcher[R]) readWrite()     { m.out = m.cases.ReadWrite() }
func (m *executeTxModeMatcher[R]) readOnly()      { m.out = m.cases.ReadOnly() }
func (m *executeTxModeMatcher[R]) dryRun()        { m.out = m.cases.DryRun() }
func (m *executeTxModeMatcher[R]) foldPair()      { m.out = m.cases.FoldPair() }
func (m *executeTxModeMatcher[R]) redriveProbe()  { m.out = m.cases.RedriveProbe() }
func (m *executeTxModeMatcher[R]) boundaryProbe() { m.out = m.cases.BoundaryProbe() }
func (m *executeTxModeMatcher[R]) refusalProbe()  { m.out = m.cases.RefusalProbe() }
func (m *executeTxModeMatcher[R]) stepRefusal()   { m.out = m.cases.StepRefusal() }
func (m *executeTxModeMatcher[R]) keyReuse()      { m.out = m.cases.KeyReuse() }

type (
	batchModeReadWrite     struct{}
	batchModeReadOnly      struct{}
	batchModeDryRun        struct{}
	batchModeFoldPair      struct{}
	batchModeRedriveProbe  struct{}
	batchModeBoundaryProbe struct{}
	batchModeRefusalProbe  struct{}
	batchModeStepRefusal   struct{}
	batchModeKeyReuse      struct{}
)

func (batchModeReadWrite) accept(v executeTxModeVisitor)     { v.readWrite() }
func (batchModeReadOnly) accept(v executeTxModeVisitor)      { v.readOnly() }
func (batchModeDryRun) accept(v executeTxModeVisitor)        { v.dryRun() }
func (batchModeFoldPair) accept(v executeTxModeVisitor)      { v.foldPair() }
func (batchModeRedriveProbe) accept(v executeTxModeVisitor)  { v.redriveProbe() }
func (batchModeBoundaryProbe) accept(v executeTxModeVisitor) { v.boundaryProbe() }
func (batchModeRefusalProbe) accept(v executeTxModeVisitor)  { v.refusalProbe() }
func (batchModeStepRefusal) accept(v executeTxModeVisitor)   { v.stepRefusal() }
func (batchModeKeyReuse) accept(v executeTxModeVisitor)      { v.keyReuse() }

// BatchReadWrite returns the mode for a normal read-write batch.
func BatchReadWrite() ExecuteTxMode { return ExecuteTxMode{impl: batchModeReadWrite{}} }

// BatchReadOnly returns the mode for a read_only snapshot batch: it reads one
// snapshot, and records no read.
func BatchReadOnly() ExecuteTxMode { return ExecuteTxMode{impl: batchModeReadOnly{}} }

// BatchDryRun returns the mode for a dry_run batch: it commits nothing.
func BatchDryRun() ExecuteTxMode { return ExecuteTxMode{impl: batchModeDryRun{}} }

// BatchFoldPair returns the mode for a two-step read_only batch comparing a
// tenant-folded link condition with its equivalent subquery form.
func BatchFoldPair() ExecuteTxMode { return ExecuteTxMode{impl: batchModeFoldPair{}} }

// BatchRedriveProbe returns the mode for a batch that REDRIVEs the events of a
// DLQ after writes just under the limit of the writes of a transaction, which
// the REDRIVE passes.
func BatchRedriveProbe() ExecuteTxMode { return ExecuteTxMode{impl: batchModeRedriveProbe{}} }

// BatchBoundaryProbe returns the mode for an intentional boundary test that
// expects INVALID_REQUEST.
func BatchBoundaryProbe() ExecuteTxMode { return ExecuteTxMode{impl: batchModeBoundaryProbe{}} }

// BatchRefusalProbe returns the mode for a request that breaks a rule that
// refuses it with INVALID_REQUEST before it runs, whose answer the checks
// judge, so that its client records a success as it records any other.
func BatchRefusalProbe() ExecuteTxMode { return ExecuteTxMode{impl: batchModeRefusalProbe{}} }

// BatchStepRefusalProbe returns the mode for a request that exercises
// intentional step_params or dynamic CountBound refusal semantics
// (INVALID_STATE, INVALID_REQUEST, TYPE_MISMATCH, INVALID_VALUE, or
// ASSERTION_FAILED).
func BatchStepRefusalProbe() ExecuteTxMode { return ExecuteTxMode{impl: batchModeStepRefusal{}} }

// BatchKeyReuse returns the mode for an intentional idempotency-key reuse
// probe expecting IDEMPOTENCY_KEY_REUSED.
func BatchKeyReuse() ExecuteTxMode { return ExecuteTxMode{impl: batchModeKeyReuse{}} }

// Match runs the handler in c for m.
func (m ExecuteTxMode) Match[R any](c ExecuteTxModeCases[R]) R {
	mt := &executeTxModeMatcher[R]{cases: c}
	m.impl.accept(mt)
	return mt.out
}

// IsRefusal reports whether m is a static rule refusal probe.
func (m ExecuteTxMode) IsRefusal() bool {
	return m.Match(ExecuteTxModeCases[bool]{
		ReadWrite:     func() bool { return false },
		ReadOnly:      func() bool { return false },
		DryRun:        func() bool { return false },
		FoldPair:      func() bool { return false },
		RedriveProbe:  func() bool { return false },
		BoundaryProbe: func() bool { return false },
		RefusalProbe:  func() bool { return true },
		StepRefusal:   func() bool { return false },
		KeyReuse:      func() bool { return false },
	})
}

// TransactionMode is the sealed mode/probe classification of a
// TransactionBody. Mutually exclusive flags (read_only, rollback,
// step refusal, and key reuse probe) cannot be combined.
type TransactionMode struct {
	impl transactionModeImpl
}

type transactionModeImpl interface {
	accept(transactionModeVisitor)
}

// TxReadWriteMode is the normal read-write mode of an interactive Transaction.
// Rollback says that the Transaction ends with RollbackTx after its
// statements, and not with CommitTx.
//
//exhaustruct:enforce
type TxReadWriteMode struct {
	Rollback bool
}

// TxReadOnlyMode is the read_only mode of an interactive Transaction: it reads
// one snapshot, and records no read.
//
//exhaustruct:enforce
type TxReadOnlyMode struct{}

// TxStepRefusalMode marks an interactive Transaction that exercises
// intentional dynamic CountBound refusal semantics (ASSERTION_FAILED).
//
//exhaustruct:enforce
type TxStepRefusalMode struct{}

// TxKeyReuseProbeMode marks an interactive Transaction that intentionally
// reuses an idempotency key expecting IDEMPOTENCY_KEY_REUSED.
//
//exhaustruct:enforce
type TxKeyReuseProbeMode struct{}

// TransactionModeCases holds one handler for each TransactionMode variant.
//
//exhaustruct:enforce
type TransactionModeCases[R any] struct {
	ReadWrite     func(TxReadWriteMode) R
	ReadOnly      func(TxReadOnlyMode) R
	StepRefusal   func(TxStepRefusalMode) R
	KeyReuseProbe func(TxKeyReuseProbeMode) R
}

type transactionModeVisitor interface {
	readWrite(TxReadWriteMode)
	readOnly(TxReadOnlyMode)
	stepRefusal(TxStepRefusalMode)
	keyReuseProbe(TxKeyReuseProbeMode)
}

type transactionModeMatcher[R any] struct {
	cases TransactionModeCases[R]
	out   R
}

func (m *transactionModeMatcher[R]) readWrite(v TxReadWriteMode)     { m.out = m.cases.ReadWrite(v) }
func (m *transactionModeMatcher[R]) readOnly(v TxReadOnlyMode)       { m.out = m.cases.ReadOnly(v) }
func (m *transactionModeMatcher[R]) stepRefusal(v TxStepRefusalMode) { m.out = m.cases.StepRefusal(v) }
func (m *transactionModeMatcher[R]) keyReuseProbe(v TxKeyReuseProbeMode) {
	m.out = m.cases.KeyReuseProbe(v)
}

func (v TxReadWriteMode) accept(vis transactionModeVisitor)     { vis.readWrite(v) }
func (v TxReadOnlyMode) accept(vis transactionModeVisitor)      { vis.readOnly(v) }
func (v TxStepRefusalMode) accept(vis transactionModeVisitor)   { vis.stepRefusal(v) }
func (v TxKeyReuseProbeMode) accept(vis transactionModeVisitor) { vis.keyReuseProbe(v) }

// TxReadWrite returns a read-write TransactionMode that rolls back when
// rollback is true and commits otherwise.
func TxReadWrite(rollback bool) TransactionMode {
	return TransactionMode{impl: TxReadWriteMode{Rollback: rollback}}
}

// TxCommit returns the mode for a normal committing interactive Transaction.
func TxCommit() TransactionMode { return TxReadWrite(false) }

// TxRollback returns the mode for an interactive Transaction ending with
// RollbackTx after its statements, and not with CommitTx.
func TxRollback() TransactionMode { return TxReadWrite(true) }

// TxReadOnly returns the mode for a read_only interactive Transaction.
func TxReadOnly() TransactionMode { return TransactionMode{impl: TxReadOnlyMode{}} }

// TxStepRefusal returns the mode for an interactive Transaction exercising
// dynamic CountBound refusal semantics.
func TxStepRefusal() TransactionMode { return TransactionMode{impl: TxStepRefusalMode{}} }

// TxKeyReuseProbe returns the mode for an interactive Transaction
// intentionally reusing an idempotency key expecting IDEMPOTENCY_KEY_REUSED.
func TxKeyReuseProbe() TransactionMode { return TransactionMode{impl: TxKeyReuseProbeMode{}} }

// Match runs the handler in c for m.
func (m TransactionMode) Match[R any](c TransactionModeCases[R]) R {
	mt := &transactionModeMatcher[R]{cases: c}
	m.impl.accept(mt)
	return mt.out
}

// IsValid reports whether m was created by a TransactionMode constructor.
func (m TransactionMode) IsValid() bool { return m.impl != nil }

// IsRollback reports whether m is a read-write mode that ends with RollbackTx.
func (m TransactionMode) IsRollback() bool {
	return m.Match(TransactionModeCases[bool]{
		ReadWrite:     func(v TxReadWriteMode) bool { return v.Rollback },
		ReadOnly:      func(TxReadOnlyMode) bool { return false },
		StepRefusal:   func(TxStepRefusalMode) bool { return false },
		KeyReuseProbe: func(TxKeyReuseProbeMode) bool { return false },
	})
}

// IsReadOnly reports whether m is a read_only mode.
func (m TransactionMode) IsReadOnly() bool {
	return m.Match(TransactionModeCases[bool]{
		ReadWrite:     func(TxReadWriteMode) bool { return false },
		ReadOnly:      func(TxReadOnlyMode) bool { return true },
		StepRefusal:   func(TxStepRefusalMode) bool { return false },
		KeyReuseProbe: func(TxKeyReuseProbeMode) bool { return false },
	})
}

// IsStepRefusal reports whether m is a step refusal probe mode.
func (m TransactionMode) IsStepRefusal() bool {
	return m.Match(TransactionModeCases[bool]{
		ReadWrite:     func(TxReadWriteMode) bool { return false },
		ReadOnly:      func(TxReadOnlyMode) bool { return false },
		StepRefusal:   func(TxStepRefusalMode) bool { return true },
		KeyReuseProbe: func(TxKeyReuseProbeMode) bool { return false },
	})
}

// BatchIdempotency holds the idempotency key and optional TTL seconds for an
// ExecuteTx batch. Key, when it is not "", is the idempotency key of the
// batch, and TTLSeconds its TTL in seconds, or 0 to leave the TTL out. The
// client sends a request with a key again, with the same key, while its
// outcome is unknown (keys.go). Fingerprints belong exclusively to interactive
// transactions.
//
//exhaustruct:enforce
type BatchIdempotency struct {
	Key        string
	TTLSeconds int64
}

// TxIdempotency holds the idempotency key, optional TTL seconds, and optional
// BeginTx fingerprint for an interactive Transaction. Key, when it is not "",
// is the idempotency key of the Transaction, and TTLSeconds its TTL in
// seconds, or 0 to leave the TTL out. The client sends a request with a key
// again, with the same key, while its outcome is unknown (keys.go).
// Fingerprint is the idempotency_fingerprint of the BeginTx of a Transaction
// with a key, or "" for none.
//
//exhaustruct:enforce
type TxIdempotency struct {
	Key         string
	TTLSeconds  int64
	Fingerprint string
}

// BatchCut describes where a client disconnects in the middle of an ExecuteTx
// request.
//
//exhaustruct:enforce
type BatchCut struct {
	Delay time.Duration
}

// TxPipeline describes the number of trailing statements pipelined before
// CommitTx{} on an interactive Transaction stream.
type TxPipeline struct {
	steps int
}

// NewTxPipeline returns a TxPipeline covering the last steps statements. It
// panics when steps is not positive.
func NewTxPipeline(steps int) TxPipeline {
	if steps <= 0 {
		panic(fmt.Sprintf("workload.NewTxPipeline: steps must be positive, got %d", steps))
	}
	return TxPipeline{steps: steps}
}

// Steps returns the number of trailing statements pipelined before CommitTx{}.
func (p TxPipeline) Steps() int { return p.steps }

// TxStreamCut describes where an interactive Transaction client disconnects.
type TxStreamCut struct {
	impl txStreamCutImpl
}

type txStreamCutImpl interface {
	accept(txStreamCutVisitor)
}

// AfterCommitCut disconnects Delay after CommitTx is sent.
//
//exhaustruct:enforce
type AfterCommitCut struct {
	Delay time.Duration
}

// AtStepCut disconnects at statement Step (1-based), either before its reply
// or after its reply when Answered is true.
//
//exhaustruct:enforce
type AtStepCut struct {
	Step     int
	Answered bool
}

// TxStreamCutCases holds one handler for each TxStreamCut variant.
//
//exhaustruct:enforce
type TxStreamCutCases[R any] struct {
	AfterCommit func(AfterCommitCut) R
	AtStep      func(AtStepCut) R
}

type txStreamCutVisitor interface {
	afterCommit(AfterCommitCut)
	atStep(AtStepCut)
}

type txStreamCutMatcher[R any] struct {
	cases TxStreamCutCases[R]
	out   R
}

func (m *txStreamCutMatcher[R]) afterCommit(c AfterCommitCut) { m.out = m.cases.AfterCommit(c) }
func (m *txStreamCutMatcher[R]) atStep(c AtStepCut)           { m.out = m.cases.AtStep(c) }

func (c AfterCommitCut) accept(v txStreamCutVisitor) { v.afterCommit(c) }
func (c AtStepCut) accept(v txStreamCutVisitor)      { v.atStep(c) }

// NewCutAfterCommit returns a TxStreamCut disconnecting delay after CommitTx.
func NewCutAfterCommit(delay time.Duration) TxStreamCut {
	return TxStreamCut{impl: AfterCommitCut{Delay: delay}}
}

// NewCutAtStep returns a TxStreamCut disconnecting at 1-based step.
func NewCutAtStep(step int, answered bool) TxStreamCut {
	return TxStreamCut{impl: AtStepCut{Step: step, Answered: answered}}
}

// Match runs the handler in cases for c.
func (c TxStreamCut) Match[R any](cases TxStreamCutCases[R]) R {
	m := &txStreamCutMatcher[R]{cases: cases}
	c.impl.accept(m)
	return m.out
}

// PageWalkFinish distinguishes read-only paginated batches/transactions from
// read-write ones that may append trailing statements after the walk.
type PageWalkFinish struct {
	impl pageWalkFinishImpl
}

type pageWalkFinishImpl interface {
	accept(pageWalkFinishVisitor)
}

// PageWalkFinishCases holds one handler for each PageWalkFinish variant.
//
//exhaustruct:enforce
type PageWalkFinishCases[R any] struct {
	ReadOnly  func() R
	ReadWrite func(trailing []history.Step) R
}

type pageWalkFinishVisitor interface {
	readOnly()
	readWrite([]history.Step)
}

type pageWalkFinishMatcher[R any] struct {
	cases PageWalkFinishCases[R]
	out   R
}

func (m *pageWalkFinishMatcher[R]) readOnly()                   { m.out = m.cases.ReadOnly() }
func (m *pageWalkFinishMatcher[R]) readWrite(ts []history.Step) { m.out = m.cases.ReadWrite(ts) }

type (
	pwFinishReadOnly  struct{}
	pwFinishReadWrite struct{ trailing []history.Step }
)

func (pwFinishReadOnly) accept(v pageWalkFinishVisitor)    { v.readOnly() }
func (f pwFinishReadWrite) accept(v pageWalkFinishVisitor) { v.readWrite(f.trailing) }

// PageWalkReadOnly returns the finish mode for a read_only page walk.
func PageWalkReadOnly() PageWalkFinish { return PageWalkFinish{impl: pwFinishReadOnly{}} }

// PageWalkReadWrite returns the finish mode for a read-write page walk with
// optional trailing statements executed after the paginated scan.
func PageWalkReadWrite(trailing []history.Step) PageWalkFinish {
	return PageWalkFinish{impl: pwFinishReadWrite{trailing: trailing}}
}

// Match runs the handler in cases for f.
func (f PageWalkFinish) Match[R any](cases PageWalkFinishCases[R]) R {
	m := &pageWalkFinishMatcher[R]{cases: cases}
	f.impl.accept(m)
	return m.out
}

// QueryPageFollowUp holds the single follow-up probe appended after a
// QueryPageWalkBody completes.
type QueryPageFollowUp struct {
	impl queryPageFollowUpImpl
}

type queryPageFollowUpImpl interface {
	accept(queryPageFollowUpVisitor)
}

// InvalidSQLProbe replays a page token against an alternate SQL statement.
//
//exhaustruct:enforce
type InvalidSQLProbe struct {
	SQL string
}

// LabelProbe holds the parameters of the first statement with a label of
// ORDER BY SWITCH that no branch has, which a Query sends after the walk, and
// which the server refuses with INVALID_VALUE.
//
//exhaustruct:enforce
type LabelProbe struct {
	Params []history.Value
}

// QueryPageFollowUpCases holds one handler for each QueryPageFollowUp variant.
//
//exhaustruct:enforce
type QueryPageFollowUpCases[R any] struct {
	MarkerToken func() R
	InvalidSQL  func(InvalidSQLProbe) R
	Label       func(LabelProbe) R
}

type queryPageFollowUpVisitor interface {
	markerToken()
	invalidSQL(InvalidSQLProbe)
	label(LabelProbe)
}

type queryPageFollowUpMatcher[R any] struct {
	cases QueryPageFollowUpCases[R]
	out   R
}

func (m *queryPageFollowUpMatcher[R]) markerToken()                 { m.out = m.cases.MarkerToken() }
func (m *queryPageFollowUpMatcher[R]) invalidSQL(p InvalidSQLProbe) { m.out = m.cases.InvalidSQL(p) }
func (m *queryPageFollowUpMatcher[R]) label(p LabelProbe)           { m.out = m.cases.Label(p) }

type followUpMarkerToken struct{}

func (followUpMarkerToken) accept(v queryPageFollowUpVisitor) { v.markerToken() }
func (p InvalidSQLProbe) accept(v queryPageFollowUpVisitor)   { v.invalidSQL(p) }
func (p LabelProbe) accept(v queryPageFollowUpVisitor)        { v.label(p) }

// MarkerTokenFollowUp probes pagination with PageTokenMarker.
func MarkerTokenFollowUp() QueryPageFollowUp {
	return QueryPageFollowUp{impl: followUpMarkerToken{}}
}

// InvalidSQLFollowUp probes pagination by replaying a token against sql.
func InvalidSQLFollowUp(sql string) QueryPageFollowUp {
	return QueryPageFollowUp{impl: InvalidSQLProbe{SQL: sql}}
}

// LabelFollowUp probes pagination with params carrying an unknown SWITCH label.
func LabelFollowUp(params []history.Value) QueryPageFollowUp {
	return QueryPageFollowUp{impl: LabelProbe{Params: params}}
}

// Match runs the handler in cases for f.
func (f QueryPageFollowUp) Match[R any](cases QueryPageFollowUpCases[R]) R {
	m := &queryPageFollowUpMatcher[R]{cases: cases}
	f.impl.accept(m)
	return m.out
}

// TxBetween describes the non-empty sequence of requests executed between an
// interactive Transaction's initial statements and its decided continuation,
// together with the mutually exclusive scenario tag recorded in history.
type TxBetween struct {
	impl txBetweenImpl
}

type txBetweenImpl interface {
	accept(txBetweenVisitor)
}

// BetweenFenceRace carries the kind and requests of a Transaction whose
// between request changes the fence of its tenant (history.Request.FenceRace).
//
//exhaustruct:enforce
type BetweenFenceRace struct {
	Kind  string
	First TxOp
	More  []TxOp
}

// BetweenForced carries the kind and requests of a Transaction whose between
// batch commits while it runs (history.Request.Forced).
//
//exhaustruct:enforce
type BetweenForced struct {
	Kind  string
	First TxOp
	More  []TxOp
}

// BetweenStraddle carries the kind and requests of a Transaction across a
// change of a definition, where the between requests are sent after the first
// statements of the Transaction and before the statements that it decides:
// the change, or another such Transaction.
//
//exhaustruct:enforce
type BetweenStraddle struct {
	Kind  string
	First TxOp
	More  []TxOp
}

// BetweenPlain carries untagged requests that the client sends after the first
// statements of the Transaction and before the statements that it decides.
//
//exhaustruct:enforce
type BetweenPlain struct {
	First TxOp
	More  []TxOp
}

// TxBetweenCases holds one handler for each TxBetween variant.
//
//exhaustruct:enforce
type TxBetweenCases[R any] struct {
	FenceRace func(BetweenFenceRace) R
	Forced    func(BetweenForced) R
	Straddle  func(BetweenStraddle) R
	Plain     func(BetweenPlain) R
}

type txBetweenVisitor interface {
	fenceRace(BetweenFenceRace)
	forced(BetweenForced)
	straddle(BetweenStraddle)
	plain(BetweenPlain)
}

type txBetweenMatcher[R any] struct {
	cases TxBetweenCases[R]
	out   R
}

func (m *txBetweenMatcher[R]) fenceRace(b BetweenFenceRace) { m.out = m.cases.FenceRace(b) }
func (m *txBetweenMatcher[R]) forced(b BetweenForced)       { m.out = m.cases.Forced(b) }
func (m *txBetweenMatcher[R]) straddle(b BetweenStraddle)   { m.out = m.cases.Straddle(b) }
func (m *txBetweenMatcher[R]) plain(b BetweenPlain)         { m.out = m.cases.Plain(b) }

func (b BetweenFenceRace) accept(v txBetweenVisitor) { v.fenceRace(b) }
func (b BetweenForced) accept(v txBetweenVisitor)    { v.forced(b) }
func (b BetweenStraddle) accept(v txBetweenVisitor)  { v.straddle(b) }
func (b BetweenPlain) accept(v txBetweenVisitor)     { v.plain(b) }

// NewBetweenFenceRace constructs a fence-race between-sequence.
func NewBetweenFenceRace(kind string, first TxOp, more ...TxOp) TxBetween {
	return TxBetween{impl: BetweenFenceRace{Kind: kind, First: first, More: more}}
}

// NewBetweenForced constructs a forced-conflict between-sequence.
func NewBetweenForced(kind string, first TxOp, more ...TxOp) TxBetween {
	return TxBetween{impl: BetweenForced{Kind: kind, First: first, More: more}}
}

// NewBetweenStraddle constructs a straddle between-sequence.
func NewBetweenStraddle(kind string, first TxOp, more ...TxOp) TxBetween {
	return TxBetween{impl: BetweenStraddle{Kind: kind, First: first, More: more}}
}

// NewBetweenPlain constructs an untagged between-sequence.
func NewBetweenPlain(first TxOp, more ...TxOp) TxBetween {
	return TxBetween{impl: BetweenPlain{First: first, More: more}}
}

// Match runs the handler in cases for b.
func (b TxBetween) Match[R any](cases TxBetweenCases[R]) R {
	m := &txBetweenMatcher[R]{cases: cases}
	b.impl.accept(m)
	return m.out
}

// Ops returns the non-empty slice of requests executed mid-transaction.
func (b TxBetween) Ops() []TxOp {
	return b.Match(TxBetweenCases[[]TxOp]{
		FenceRace: func(v BetweenFenceRace) []TxOp { return append([]TxOp{v.First}, v.More...) },
		Forced:    func(v BetweenForced) []TxOp { return append([]TxOp{v.First}, v.More...) },
		Straddle:  func(v BetweenStraddle) []TxOp { return append([]TxOp{v.First}, v.More...) },
		Plain:     func(v BetweenPlain) []TxOp { return append([]TxOp{v.First}, v.More...) },
	})
}

// TxContinuation bundles the continuation callback of an interactive
// Transaction with the optional requests sent before it runs. Decide must be
// non-nil so Between cannot be configured without a continuation.
//
//exhaustruct:enforce
type TxContinuation struct {
	// Decide gives the statements of a Transaction after its first statements,
	// from their results, and says whether the client then ends the
	// transaction with RollbackTx. A Transaction whose statement fails does
	// not decide.
	Decide func(results []history.StepResult) (steps []history.Step, rollback bool)
	// Between, when present, is the request (and optional follow-up requests)
	// that its client sends after the first statements of the Transaction and
	// before the statements that it decides: the change, or another such
	// Transaction.
	Between opt.Val[TxBetween]
}

// ExecuteTxBody is the payload of a non-paginated ExecuteTx batch.
//
//exhaustruct:enforce
type ExecuteTxBody struct {
	// Mode is the mutually exclusive mode/probe classification of the batch.
	Mode ExecuteTxMode
	// Steps are the statements of a batch.
	Steps []history.Step
	// Emits are the structured EmitMutations of a batch.
	Emits []history.Emit
	// Settlements are the structured Settlements of a batch.
	Settlements []history.Settlement
	// Idempotency, when present, holds the idempotency key and optional TTL
	// seconds of the batch.
	Idempotency opt.Val[BatchIdempotency]
	// Limit, when it is not 0, is the time after which the client gives up on
	// a batch, so that its outcome is unknown.
	Limit time.Duration
	// Cut, when present, is where the client cuts its connection.
	Cut opt.Val[BatchCut]
	// Sched, when present, is what the client sets in the request at its send,
	// and keeps of its answer (schedload.go).
	Sched opt.Val[SchedFill]
}

func (b ExecuteTxBody) accept(v txOpBodyVisitor) { v.executeTx(b) }

// ExecuteTxPageWalkBody is the payload of a multi-step paginated ExecuteTx.
//
//exhaustruct:enforce
type ExecuteTxPageWalkBody struct {
	// Step is the seed paginated query statement fetched via Query before
	// replaying its pages inside one ExecuteTx snapshot.
	Step history.Step
	// Backward requests a backward page step after the forward page.
	Backward bool
	// Finish selects read_only mode or read-write mode with optional trailing
	// statements appended after the paginated scan.
	Finish PageWalkFinish
	// Cut, when present, is where the client cuts its connection.
	Cut opt.Val[BatchCut]
}

func (b ExecuteTxPageWalkBody) accept(v txOpBodyVisitor) { v.executeTxPageWalk(b) }

// QueryBody is the payload of a single Query request.
//
//exhaustruct:enforce
type QueryBody struct {
	// Step is the one statement of a Query.
	Step history.Step
	// PageChain identifies a multi-request Query pagination walk, or None.
	PageChain opt.Val[int]
	// Limit, when it is not 0, is the time after which the client gives up on
	// a Query, so that its outcome is unknown.
	Limit time.Duration
	// Probe, when present, marks the Query as an intentional page,
	// bitmap-memory, boundary, static refusal, or SIZE_LIMIT_EXCEEDED probe
	// (the limit probe names the limit with which a Query fails by its plan,
	// columnar_load.go).
	Probe opt.Val[history.QueryProbe]
}

func (b QueryBody) accept(v txOpBodyVisitor) { v.query(b) }

// QueryPageWalkBody is the payload of a multi-page Query pagination walk.
//
//exhaustruct:enforce
type QueryPageWalkBody struct {
	// Step is the initial paginated query statement of the walk.
	Step history.Step
	// ChainID identifies the multi-request Query pagination walk, or None.
	ChainID opt.Val[int]
	// Backward requests a backward pagination walk after forward pagination.
	Backward bool
	// MaxPages bounds the number of forward and backward pages fetched.
	MaxPages int
	// Yield yields the goroutine between pages.
	Yield bool
	// Between, when present, is executed once after page 0 succeeds and
	// before page 1 resumes with NextPageToken (or right after the forward
	// loop if page 0 returned no NextPageToken).
	Between opt.Val[TxOp]
	// FollowUp, when present, appends one invalid-token, invalid-SQL, or
	// unknown-label probe after the walk completes.
	FollowUp opt.Val[QueryPageFollowUp]
}

func (b QueryPageWalkBody) accept(v txOpBodyVisitor) { v.queryPageWalk(b) }

// TransactionBody is the payload of a non-paginated interactive Transaction.
//
//exhaustruct:enforce
type TransactionBody struct {
	// Mode is the mutually exclusive mode/probe classification of the
	// Transaction (commit/rollback, read_only, step refusal, or key reuse).
	Mode TransactionMode
	// Steps are the first statements of a Transaction.
	Steps []history.Step
	// Continuation, when present, runs optional between-requests after Steps
	// and calls non-nil Decide to produce the remaining statements and whether
	// the client then ends the transaction with RollbackTx.
	Continuation opt.Val[TxContinuation]
	// Idempotency, when present, holds the idempotency key, optional TTL
	// seconds, and optional BeginTx fingerprint of the Transaction.
	Idempotency opt.Val[TxIdempotency]
	// Pipeline, when present, specifies the number of trailing statements
	// pipelined before CommitTx{}. None means lock-step execution.
	Pipeline opt.Val[TxPipeline]
	// Cut, when present, is where the client cuts its connection.
	Cut opt.Val[TxStreamCut]
	// Sched, when present, is what the client sets in the request at its send,
	// and keeps of its answer (schedload.go).
	Sched opt.Val[SchedFill]
}

func (b TransactionBody) accept(v txOpBodyVisitor) { v.transaction(b) }

// TransactionPageWalkBody is the payload of a paginated interactive Transaction.
//
//exhaustruct:enforce
type TransactionPageWalkBody struct {
	// Step is the initial paginated query statement of the walk.
	Step history.Step
	// Backward requests a backward pagination walk after forward pagination.
	Backward bool
	// MaxPages bounds the number of forward and backward pages fetched.
	MaxPages int
	// Yield yields the goroutine between pages.
	Yield bool
	// Finish selects read_only mode or read-write mode with optional trailing
	// statements appended after the paginated scan.
	Finish PageWalkFinish
	// Rollback says that the Transaction ends with RollbackTx after its
	// statements, and not with CommitTx.
	Rollback bool
	// Cut, when present, is where the client cuts its connection.
	Cut opt.Val[TxStreamCut]
}

func (b TransactionPageWalkBody) accept(v txOpBodyVisitor) { v.transactionPageWalk(b) }

// ExecuteTxOp returns a normal read-write ExecuteTx TxOp carrying steps.
func ExecuteTxOp(tenant string, steps ...history.Step) TxOp {
	return TxOp{
		Tenant: tenant,
		Body: ExecuteTxBody{
			Mode:        BatchReadWrite(),
			Steps:       steps,
			Emits:       nil,
			Settlements: nil,
			Idempotency: opt.None[BatchIdempotency](),
			Limit:       0,
			Cut:         opt.None[BatchCut](),
			Sched:       opt.None[SchedFill](),
		},
	}
}

// ReadOnlyExecuteTxOp returns a read_only ExecuteTx TxOp carrying steps.
func ReadOnlyExecuteTxOp(tenant string, steps ...history.Step) TxOp {
	return TxOp{
		Tenant: tenant,
		Body: ExecuteTxBody{
			Mode:        BatchReadOnly(),
			Steps:       steps,
			Emits:       nil,
			Settlements: nil,
			Idempotency: opt.None[BatchIdempotency](),
			Limit:       0,
			Cut:         opt.None[BatchCut](),
			Sched:       opt.None[SchedFill](),
		},
	}
}

// DryRunExecuteTxOp returns a dry_run ExecuteTx TxOp carrying steps.
func DryRunExecuteTxOp(tenant string, steps ...history.Step) TxOp {
	return TxOp{
		Tenant: tenant,
		Body: ExecuteTxBody{
			Mode:        BatchDryRun(),
			Steps:       steps,
			Emits:       nil,
			Settlements: nil,
			Idempotency: opt.None[BatchIdempotency](),
			Limit:       0,
			Cut:         opt.None[BatchCut](),
			Sched:       opt.None[SchedFill](),
		},
	}
}

// FoldPairOp returns a read_only two-step ExecuteTx comparing a tenant-folded
// predicate with its equivalent subquery form, recorded via
// history.FoldPairExecuteTxProbe rather than a SQL comment tag.
func FoldPairOp(tenant string, folded, other history.Step) TxOp {
	return TxOp{
		Tenant: tenant,
		Body: ExecuteTxBody{
			Mode:        BatchFoldPair(),
			Steps:       []history.Step{folded, other},
			Emits:       nil,
			Settlements: nil,
			Idempotency: opt.None[BatchIdempotency](),
			Limit:       0,
			Cut:         opt.None[BatchCut](),
			Sched:       opt.None[SchedFill](),
		},
	}
}

// ModeExecuteTxOp returns an ExecuteTx TxOp with explicit mode and steps.
func ModeExecuteTxOp(tenant string, mode ExecuteTxMode, steps ...history.Step) TxOp {
	return TxOp{
		Tenant: tenant,
		Body: ExecuteTxBody{
			Mode:        mode,
			Steps:       steps,
			Emits:       nil,
			Settlements: nil,
			Idempotency: opt.None[BatchIdempotency](),
			Limit:       0,
			Cut:         opt.None[BatchCut](),
			Sched:       opt.None[SchedFill](),
		},
	}
}

// QueryStepOp returns a normal single-step Query TxOp.
func QueryStepOp(tenant string, step history.Step) TxOp {
	return TxOp{
		Tenant: tenant,
		Body: QueryBody{
			Step:      step,
			PageChain: opt.None[int](),
			Limit:     0,
			Probe:     opt.None[history.QueryProbe](),
		},
	}
}

// QueryProbeOp returns a single-step Query TxOp tagged with probe.
func QueryProbeOp(tenant string, step history.Step, probe history.QueryProbe) TxOp {
	return TxOp{
		Tenant: tenant,
		Body: QueryBody{
			Step:      step,
			PageChain: opt.None[int](),
			Limit:     0,
			Probe:     opt.Some(probe),
		},
	}
}

// InteractiveTxOp returns a plain interactive Transaction TxOp carrying steps.
func InteractiveTxOp(tenant string, steps ...history.Step) TxOp {
	return TxOp{
		Tenant: tenant,
		Body: TransactionBody{
			Mode:         TxCommit(),
			Steps:        steps,
			Continuation: opt.None[TxContinuation](),
			Idempotency:  opt.None[TxIdempotency](),
			Pipeline:     opt.None[TxPipeline](),
			Cut:          opt.None[TxStreamCut](),
			Sched:        opt.None[SchedFill](),
		},
	}
}

// BetweenTxOp returns an interactive Transaction TxOp that runs between after
// steps and then continues with decide.
func BetweenTxOp(tenant string, steps []history.Step, between TxBetween, decide func([]history.StepResult) ([]history.Step, bool)) TxOp {
	return TxOp{
		Tenant: tenant,
		Body: TransactionBody{
			Mode:  TxCommit(),
			Steps: steps,
			Continuation: opt.Some(TxContinuation{
				Decide:  decide,
				Between: opt.Some(between),
			}),
			Idempotency: opt.None[TxIdempotency](),
			Pipeline:    opt.None[TxPipeline](),
			Cut:         opt.None[TxStreamCut](),
			Sched:       opt.None[SchedFill](),
		},
	}
}
