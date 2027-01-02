package workload

import (
	"math/rand/v2"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// The interactive transactions of the load. The client sends BeginTx with
// the tenant ID of the transaction, then each statement in a SqlStep, and
// reads the result of each statement before it sends the next. A transaction
// can decide its later statements from the rows that it read. It ends with
// CommitTx or RollbackTx. The history has the start of the transaction, each
// statement before the client sends it, and the end, with the results that
// the client got.
//
// The outcome of a transaction follows from what the client sent:
//
//   - OK: the server answered CommitTx with committed.
//   - Fail: the client never sent CommitTx, so the transaction did not
//     commit: it sent RollbackTx, an error ended the transaction before
//     CommitTx, or the client cut its connection before CommitTx. Or the
//     server answered CommitTx with an error that says that the
//     transaction did not commit.
//   - Unknown: the client sent CommitTx, and has no answer that says
//     whether the transaction committed.

// The shares of the batches of the load that go as an interactive
// transaction, in percent: as a Transaction with the same statements, and as
// a Transaction that decides its writes from its reads. A Transaction of the
// first kind ends with RollbackTx in about one in rollbackOneIn.
// A Transaction of the first kind that commits pipelines its last statements
// before CommitTx{} in about one in pipelineOneIn.
const (
	SameStatementsPercent = 25
	decidesPercent        = 10
	rollbackOneIn         = 6
	pipelineOneIn         = 2
)

// IsDDLOp reports whether op contains any DDL step.
func IsDDLOp(op TxOp) bool {
	if _, ok := ParseDDLMarker(op.IdempotencyKey()); ok {
		return true
	}
	for _, s := range op.Steps() {
		p, err := syntax.Parse(s.SQL)
		if err != nil {
			continue
		}
		switch p.Statement.(type) {
		case *syntax.CreateTable, *syntax.DropTable, *syntax.CreateType, *syntax.DropType,
			*syntax.CreateSchema, *syntax.DropSchema, *syntax.CreateStream, *syntax.DropStream,
			*syntax.CreateEvent, *syntax.DropEvent,
			*syntax.CreateQueue, *syntax.DropQueue, *syntax.CreateConsumer, *syntax.DropConsumer,
			*syntax.CreateSchedule, *syntax.DropSchedule, *syntax.DropOutbox:
			return true
		}
	}
	return false
}

// HasStepParams reports whether any step in steps binds parameters from an
// earlier step.
func HasStepParams(steps []history.Step) bool {
	return slices.ContainsFunc(steps, func(st history.Step) bool { return len(st.StepParams) > 0 })
}

// sendMode returns the request that the load sends for op, with the random
// numbers of rng. A Query, DDL batch, probe, or batch using step_params stays
// as it is. Another batch stays as it is, goes as a Transaction with its
// statements, or gives its place to a Transaction that decides its writes from
// its reads (readThenWrite).
func (p *Planner) SendMode(rng *rand.Rand, op TxOp) TxOp {
	ex, ok := op.ExecuteTx()
	if !ok {
		return op
	}
	isConvertible := ex.Mode.Match(ExecuteTxModeCases[bool]{
		ReadWrite:     func() bool { return true },
		ReadOnly:      func() bool { return true },
		DryRun:        func() bool { return false },
		FoldPair:      func() bool { return false },
		RedriveProbe:  func() bool { return false },
		BoundaryProbe: func() bool { return false },
		RefusalProbe:  func() bool { return false },
		StepRefusal:   func() bool { return false },
		KeyReuse:      func() bool { return false },
	})
	if !isConvertible || len(ex.Emits) > 0 || len(ex.Settlements) > 0 || IsDDLOp(op) || HasStepParams(ex.Steps) {
		return op
	}
	readOnly := ex.Mode.Match(ExecuteTxModeCases[bool]{
		ReadWrite:     func() bool { return false },
		ReadOnly:      func() bool { return true },
		DryRun:        func() bool { return false },
		FoldPair:      func() bool { return true },
		RedriveProbe:  func() bool { return false },
		BoundaryProbe: func() bool { return false },
		RefusalProbe:  func() bool { return false },
		StepRefusal:   func() bool { return false },
		KeyReuse:      func() bool { return false },
	})
	switch k := rng.IntN(100); {
	case k < SameStatementsPercent:
		mode := TxReadOnly()
		rollback := false
		if !readOnly {
			rollback = rng.IntN(rollbackOneIn) == 0
			mode = TxReadWrite(rollback)
		}
		pipeline := opt.None[TxPipeline]()
		if !rollback && rng.IntN(pipelineOneIn) == 0 {
			pipeline = opt.Some(NewTxPipeline(1 + rng.IntN(len(ex.Steps))))
		}
		idemp := opt.None[TxIdempotency]()
		if bid, ok := ex.Idempotency.Get(); ok {
			idemp = opt.Some(TxIdempotency{Key: bid.Key, TTLSeconds: bid.TTLSeconds, Fingerprint: ""})
		}
		op.Body = TransactionBody{
			Mode:         mode,
			Steps:        ex.Steps,
			Continuation: opt.None[TxContinuation](),
			Idempotency:  idemp,
			Pipeline:     pipeline,
			Cut:          opt.None[TxStreamCut](),
			Sched:        ex.Sched,
		}
	case k < SameStatementsPercent+decidesPercent:
		tx := p.ReadThenWrite(rng, op.Tenant)
		if rng.IntN(pipelineOneIn) == 0 {
			if tb, ok := tx.Transaction(); ok {
				tb.Pipeline = opt.Some(NewTxPipeline(1))
				tx.Body = tb
			}
		}
		return tx
	}
	return op
}

// sameStatementsMode returns steps as an ExecuteTx for tn, or, in
// SameStatementsPercent percent of draws, as an interactive Transaction with
// the same statements that ends with RollbackTx in about one in rollbackOneIn.
func sameStatementsMode(rng *rand.Rand, tn string, steps []history.Step) TxOp {
	if rng.IntN(100) < SameStatementsPercent {
		return TxOp{
			Tenant: tn,
			Body: TransactionBody{
				Mode:         TxReadWrite(rng.IntN(rollbackOneIn) == 0),
				Steps:        steps,
				Continuation: opt.None[TxContinuation](),
				Idempotency:  opt.None[TxIdempotency](),
				Pipeline:     opt.None[TxPipeline](),
				Cut:          opt.None[TxStreamCut](),
				Sched:        opt.None[SchedFill](),
			},
		}
	}
	return ExecuteTxOp(tn, steps...)
}

// ownTable returns a table of the data that no batch drops, scoped to tn:
// a tenant table when tn is non-empty, or a shared table when tn is "".
// In a contended load, it is the first table of that scope.
func (p *Planner) OwnTable(rng *rand.Rand, tn string) string {
	return p.TableFor(rng, tn)
}

// pointRead returns the statement that reads the row at the key k of the
// table name.
func PointRead(name string, k int64) history.Step {
	return history.Step{SQL: "SELECT * FROM " + name + " WHERE k >= $p1 AND k < $p2", Params: []history.Value{history.Int64Value(k), history.Int64Value(k + 1)}}
}

// readThenWrite returns a Transaction with the tenant ID tn, or with none
// when tn is "", that reads the rows at one or two hot keys of a table, and
// then writes amounts that the client computes from the rows that it read.
// With one key, it adds an amount, which can be negative, to n of the row;
// it inserts the row when the read found none, sets n to the start amount
// when it is NULL, and ends with RollbackTx when n would go below 0. With two
// keys, it moves an amount from the first row to the second, and ends with
// RollbackTx when a row is missing, when a row has a NULL n, or when the
// first row has less than the amount. A transaction that writes then inserts
// its marker, and commits.
func (p *Planner) ReadThenWrite(rng *rand.Rand, tn string) TxOp {
	name := p.OwnTable(rng, tn)
	p.Markers++
	m := p.Markers
	keys := []int64{int64(rng.IntN(p.Hot))}
	if p.Hot > 1 && rng.IntN(2) == 0 {
		keys = append(keys, (keys[0]+1+int64(rng.IntN(p.Hot-1)))%int64(p.Hot))
	}
	amount := int64(rng.IntN(21) - 10)
	if len(keys) == 2 {
		amount = int64(1 + rng.IntN(10))
	}
	var reads []history.Step
	for _, k := range keys {
		reads = append(reads, PointRead(name, k))
	}
	set := func(k, n int64) history.Step {
		return history.Step{SQL: "UPDATE " + name + " SET n = $p1, w = $p2 WHERE k = $p3", Params: []history.Value{history.Int64Value(n), WriterValue(m), history.Int64Value(k)}}
	}
	decide := func(results []history.StepResult) ([]history.Step, bool) {
		var writes []history.Step
		if len(keys) == 1 {
			n, state := AmountOf(results[0])
			switch {
			case state == rowMissing:
				writes = []history.Step{{SQL: "INSERT INTO " + name + " " + InsertColumns + " VALUES ($p1, $p2, $p3, $p4)", Params: []history.Value{history.Int64Value(keys[0]), WriterValue(m), history.NullValue(), history.Int64Value(StartAmount)}}}
			case state == rowNullAmount:
				writes = []history.Step{set(keys[0], StartAmount)}
			case state == RowAmount && n+amount >= 0:
				writes = []history.Step{set(keys[0], n+amount)}
			default:
				return nil, true
			}
		} else {
			from, fromState := AmountOf(results[0])
			to, toState := AmountOf(results[1])
			if fromState != RowAmount || toState != RowAmount || from < amount {
				return nil, true
			}
			writes = []history.Step{set(keys[0], from-amount), set(keys[1], to+amount)}
		}
		return append(writes, MarkerStepIn(tn, m)), false
	}
	return TxOp{
		Tenant: tn,
		Body: TransactionBody{
			Mode:  TxCommit(),
			Steps: reads,
			Continuation: opt.Some(TxContinuation{
				Decide:  decide,
				Between: opt.None[TxBetween](),
			}),
			Idempotency: opt.None[TxIdempotency](),
			Pipeline:    opt.None[TxPipeline](),
			Cut:         opt.None[TxStreamCut](),
			Sched:       opt.None[SchedFill](),
		},
	}
}

// What a read of one key found.
const (
	rowMissing = iota
	rowNullAmount
	RowAmount
	// rowOther is a result with more than one row, or without the column n.
	rowOther
)

// amountOf returns what the result res of a read of one key found, and the
// amount n of the row.
func AmountOf(res history.StepResult) (int64, int) {
	if len(res.Rows) == 0 {
		return 0, rowMissing
	}
	pos := slices.IndexFunc(res.Columns, func(c history.Column) bool { return c.Name == "n" })
	if len(res.Rows) > 1 || pos < 0 {
		return 0, rowOther
	}
	v := res.Rows[0][pos]
	switch {
	case v.Null:
		return 0, rowNullAmount
	case v.Int64 != nil:
		return *v.Int64, RowAmount
	}
	return 0, rowOther
}

// The cuts of a run on a server.
const (
	CutNone = iota
	// cutInRequest cuts batches in the middle of their requests, and
	// Transactions after a statement.
	CutInRequest
	// cutAfterCommit cuts Transactions after they sent CommitTx.
	CutAfterCommit
)

// About one request in cutOneIn of a life with cuts, which the seed
// chooses, cuts its connection. The delay of a cut is 0 in about half of
// them, and otherwise a time under cutWindow, in which a commit can end.
const (
	cutOneIn  = 4
	cutWindow = 2 * time.Millisecond
)

// cutDelay returns the delay of a cut.
func CutDelay(rng *rand.Rand) time.Duration {
	if rng.IntN(2) == 0 {
		return 0
	}
	return time.Duration(rng.Int64N(int64(cutWindow)))
}

// withCuts returns the workers of the load l with the cuts of the kind kind
// in their requests, which the seed s chooses: with cutInRequest, of batches
// and of Transactions, and with cutAfterCommit, of Transactions.
func (l TxLoad) WithCuts(s uint64, kind int) []TxWorker {
	rng := seedRand(s, StreamCuts)
	workers := make([]TxWorker, len(l.Workers))
	for w, tw := range l.Workers {
		ops := slices.Clone(tw.Ops)
		for i := range ops {
			if rng.IntN(cutOneIn) != 0 || ops[i].Planned {
				continue
			}
			ops[i].Body = ops[i].Match(TxOpBodyCases[TxOpBody]{
				ExecuteTx: func(b ExecuteTxBody) TxOpBody {
					if kind == CutInRequest {
						b.Cut = opt.Some(BatchCut{Delay: CutDelay(rng)})
					}
					return b
				},
				ExecuteTxPageWalk: func(b ExecuteTxPageWalkBody) TxOpBody {
					if kind == CutInRequest {
						b.Cut = opt.Some(BatchCut{Delay: CutDelay(rng)})
					}
					return b
				},
				Query:         func(b QueryBody) TxOpBody { return b },
				QueryPageWalk: func(b QueryPageWalkBody) TxOpBody { return b },
				Transaction: func(b TransactionBody) TxOpBody {
					if kind == CutAfterCommit {
						b.Cut = opt.Some(NewCutAfterCommit(CutDelay(rng)))
						return b
					}
					if kind != CutInRequest {
						return b
					}
					// A Transaction that decides can cut at its first decided
					// statement too.
					n := len(b.Steps)
					if b.Continuation.IsSome() {
						n++
					}
					if n <= 0 {
						return b
					}
					b.Cut = opt.Some(NewCutAtStep(1+rng.IntN(n), rng.IntN(2) == 0))
					return b
				},
				TransactionPageWalk: func(b TransactionPageWalkBody) TxOpBody {
					if kind == CutAfterCommit {
						b.Cut = opt.Some(NewCutAfterCommit(CutDelay(rng)))
						return b
					}
					if kind == CutInRequest {
						// Consume one draw to match single-step Transaction cut selection (rng.IntN(1)).
						_ = rng.Uint64()
						b.Cut = opt.Some(NewCutAtStep(1, rng.IntN(2) == 0))
					}
					return b
				},
			})
		}
		workers[w] = TxWorker{Entry: tw.Entry, Ops: ops}
	}
	return workers
}

// addPipelinedFailureProbe appends one deterministic interactive Transaction
// whose first step fails its assertion on TenantTables[0] and whose second
// step writes a tenant marker, both pipelined ahead of CommitTx{}. It runs
// after AddKeys so random key/twin/late-resend decoration never wraps it.
func addPipelinedFailureProbe(p *Planner, l *TxLoad) {
	if len(l.Workers) == 0 || len(p.Tenants) == 0 || len(p.TenantTables) == 0 {
		return
	}
	tn := p.Tenants[0]
	tbl := p.TenantTables[0]
	steps := p.MarkedIn(tn, []history.Step{{
		SQL:    "SELECT * FROM " + tbl + " WHERE k = $p1 AND k = $p2",
		Params: []history.Value{history.Int64Value(0), history.Int64Value(1)},
		Assert: history.MatchedBound(history.AssertEq, 1),
	}})
	probe := TxOp{
		Tenant:    tn,
		FailsWith: reasons.AssertionFailed.Reason(),
		Body: TransactionBody{
			Mode:         TxCommit(),
			Steps:        steps,
			Continuation: opt.None[TxContinuation](),
			Idempotency:  opt.None[TxIdempotency](),
			Pipeline:     opt.Some(NewTxPipeline(2)),
			Cut:          opt.None[TxStreamCut](),
			Sched:        opt.None[SchedFill](),
		},
	}
	w := 0
	if targets := unplannedWorkerIndices(l.Workers); len(targets) > 0 {
		w = targets[0]
	}
	l.Workers[w].Ops = append(l.Workers[w].Ops, probe)
}
