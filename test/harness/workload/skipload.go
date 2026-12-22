package workload

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"
)

// SkipMixOps is the number of the combined requests of ON ROW ERROR SKIP
// (skipMixOp) that each load has.
const SkipMixOps = 6

// The ways in which the load sends a combined request of ON ROW ERROR SKIP.
const (
	// skipMixKeyed is a batch with an idempotency key, which its worker
	// sends twice, so that the second send gets the answer of the first.
	SkipMixKeyed = iota
	// SkipMixPipelined sends a batch when step_params binds child rows, or a
	// Transaction whose trailing statements pipeline before CommitTx{}.
	SkipMixPipelined
	// skipMixDryRun is a batch with dry_run and without a marker.
	SkipMixDryRun
	// skipMixAborted is a batch whose assert on the INSERT into apTable
	// fails it with ASSERTION_FAILED, or a Transaction that ends with
	// RollbackTx.
	SkipMixAborted
	SkipMixModes
)

// AddSkipMixOps adds SkipMixOps combined requests of ON ROW ERROR SKIP to
// the workers of l, with the random numbers of rng: in the ways of
// skipMixModes in turn, at a random place among the requests of a worker.
func (p *Planner) AddSkipMixOps(rng *rand.Rand, l *TxLoad) {
	for k := range SkipMixOps {
		w := k % len(l.Workers)
		ops := l.Workers[w].Ops
		l.Workers[w].Ops = slices.Insert(ops, rng.IntN(len(ops)+1), p.SkipMixOp(rng, k%SkipMixModes)...)
	}
}

// skipMixOp returns the requests of one combined transaction of ON ROW ERROR
// SKIP with a tenant of the load, sent in the way mode, with the random
// numbers of rng. The transaction inserts rows into apTable, emits events
// to a Stream of loadStreams or to the Queue ev_q, and puts events in the
// DLQ of c_fan or of ev_q, each with ON ROW ERROR SKIP and RETURNING, and
// each with an input row that it writes and one that it skips. Outside
// SkipMixDryRun and the rollback branch of SkipMixAborted, it inserts into
// acTable one child per accepted apTable row through RETURNING id and
// step_params at times. At times, it ends with an EMIT with ON ROW ERROR
// SKIP to altEvTenant, whose definition the worker of the changes changes,
// of an event and of one whose k is a CAST of the marker of the names of
// the events, which fails with INVALID_VALUE.
func (p *Planner) SkipMixOp(rng *rand.Rand, mode int) []TxOp {
	tn := p.Tenants[rng.IntN(len(p.Tenants))]
	m := p.Markers + 1
	w := p.Writer()
	steps := []history.Step{p.skipMixTable(rng, w, mode)}
	wantChild := rng.IntN(2) == 0
	isRollback := mode == SkipMixAborted && rng.IntN(2) == 0
	if wantChild && mode != SkipMixDryRun && !isRollback {
		steps = append(steps, history.Step{
			SQL:        "INSERT INTO " + AcTable + " (p, k, w) SELECT u.id, $p1, $p2 FROM unnest($p3) AS u(id INT64)",
			Params:     []history.Value{p.NewKey(0), w, history.OmittedValue()},
			StepParams: map[string]history.StepRef{"p3": history.RowSetColumnsRef(0, "id")},
		})
	}
	steps = append(steps, SkipMixEmit(rng, m, mode == SkipMixKeyed || mode == SkipMixPipelined), SkipMixDLQ(rng, m))
	if rng.IntN(2) == 0 {
		steps = append(steps, history.Step{
			SQL:    "EMIT INTO " + altEvTenant + " (k, w) VALUES ($p1, $p2), (CAST(lower($p3) AS INT64), $p4) ON ROW ERROR SKIP",
			Params: []history.Value{history.Int64Value(int64(rng.IntN(1000))), w, history.StringValue(MarkerEventName + "-k"), w},
		})
	}
	switch mode {
	case SkipMixDryRun:
		return []TxOp{DryRunExecuteTxOp(tn, steps...)}
	case SkipMixPipelined:
		hasChild := HasStepParams(steps)
		steps = p.MarkedIn(tn, steps)
		if hasChild {
			return []TxOp{ExecuteTxOp(tn, steps...)}
		}
		pipeline := NewTxPipeline(len(steps) - rng.IntN(2))
		return []TxOp{{
			Tenant: tn,
			Body: TransactionBody{
				Mode:         TxCommit(),
				Steps:        steps,
				Continuation: opt.None[TxContinuation](),
				Idempotency:  opt.None[TxIdempotency](),
				Pipeline:     opt.Some(pipeline),
				Cut:          opt.None[TxStreamCut](),
				Sched:        opt.None[SchedFill](),
			},
		}}
	case SkipMixAborted:
		if isRollback {
			steps[0].Assert = opt.None[history.Assert]()
			return []TxOp{{
				Tenant: tn,
				Body: TransactionBody{
					Mode:         TxRollback(),
					Steps:        p.MarkedIn(tn, steps),
					Continuation: opt.None[TxContinuation](),
					Idempotency:  opt.None[TxIdempotency](),
					Pipeline:     opt.None[TxPipeline](),
					Cut:          opt.None[TxStreamCut](),
					Sched:        opt.None[SchedFill](),
				},
			}}
		}
		return []TxOp{ExecuteTxOp(tn, p.MarkedIn(tn, steps)...)}
	}
	steps = p.MarkedIn(tn, steps)
	op := TxOp{
		Tenant: tn,
		Body: ExecuteTxBody{
			Mode:        BatchReadWrite(),
			Steps:       steps,
			Emits:       nil,
			Settlements: nil,
			Idempotency: opt.Some(BatchIdempotency{Key: fmt.Sprintf("key-skip-%d", p.Markers), TTLSeconds: LongTTLSeconds}),
			Limit:       0,
			Cut:         opt.None[BatchCut](),
			Sched:       opt.None[SchedFill](),
		},
	}
	return []TxOp{op, op}
}

// skipMixTable returns an INSERT into apTable with ON ROW ERROR SKIP and
// RETURNING of two or three rows with the writer w, for a request sent in
// the way mode: the first with the amount startAmount, the second with an
// amount that breaks a CHECK constraint after the row took its number, and
// the third with either. For skipMixAborted, it has an assert that its count
// is the number of its rows, which the skipped row fails. For skipMixDryRun,
// it does not return the key, whose number the checks read from the
// committed entries.
func (p *Planner) skipMixTable(rng *rand.Rand, w history.Value, mode int) history.Step {
	amounts := []int64{StartAmount, -1}
	if rng.IntN(2) == 0 {
		amounts[1] = apMaxAmount + 1
	}
	if rng.IntN(2) == 0 {
		amounts = append(amounts, []int64{StartAmount, -1}[rng.IntN(2)])
	}
	var ts tuples
	for _, a := range amounts {
		ts.add(history.Int64Value(a), w)
	}
	st := ts.step("INSERT INTO " + ApTable + " (n, w)")
	switch mode {
	case SkipMixDryRun:
		st.SQL += " ON ROW ERROR SKIP RETURNING n, d"
	case SkipMixAborted:
		st.SQL += " ON ROW ERROR SKIP RETURNING id, n, d"
		st.Assert = history.ChangedBound(history.AssertEq, uint64(len(amounts)))
	default:
		st.SQL += " ON ROW ERROR SKIP RETURNING id, n, d"
	}
	return st
}

// skipMixEmit returns an EMIT with ON ROW ERROR SKIP and RETURNING of two
// or three events with the tags of the marker m, to a Stream of loadStreams
// or to the Queue ev_q, with the random numbers of rng. With room, the
// Stream is one that makes room for its events, so that the EMIT does not
// fail for want of room, and the load does not drop it. The first event has
// a value of n that the CHECK constraint of the Stream allows, the second
// one that it does not allow, or a CAST of the marker of the names of the
// events, which fails with INVALID_VALUE, and the third either.
func SkipMixEmit(rng *rand.Rand, m int64, room bool) history.Step {
	target, typ := QueueName, QueueTypes[rng.IntN(len(QueueTypes))]
	if rng.IntN(2) == 0 {
		streams := LoadStreams
		if room {
			streams = slices.DeleteFunc(slices.Clone(LoadStreams), func(s StreamSpec) bool { return !s.DropOldest })
		}
		target, typ = streams[rng.IntN(len(streams))].Name, EventTypes[rng.IntN(len(EventTypes))]
	}
	amounts := []string{fmt.Sprint(rng.IntN(10)), "-1"}
	if rng.IntN(2) == 0 {
		amounts[1] = MarkerEventName + "-n"
	}
	if rng.IntN(2) == 0 {
		amounts = append(amounts, []string{"1", "-1"}[rng.IntN(2)])
	}
	var params []history.Value
	add := func(v history.Value) string {
		params = append(params, v)
		return Mark(len(params) - 1)
	}
	tuples := make([]string, len(amounts))
	for k, a := range amounts {
		tuples[k] = "(" + add(history.StringValue(typ)) + ", " + add(history.BytesValue([]byte(EventTag(m, k)+"mix"))) + ", CAST(lower(" + add(history.StringValue(a)) + ") AS INT64))"
	}
	return history.Step{SQL: "EMIT INTO " + target + " (type, payload, n) VALUES " + strings.Join(tuples, ", ") + " ON ROW ERROR SKIP RETURNING _receipt", Params: params}
}

// skipMixDLQ returns an INSERT INTO dead_letters() with ON ROW ERROR SKIP
// and RETURNING of two or three events of the type cw.job with the tags of
// the marker m, into the DLQ of c_fan or of ev_q, with the random numbers of
// rng: from VALUES, or from unnest of a parameter. The first event has a
// _deliver_count of 1 or more, the second one of 0, which fails its row with
// INVALID_VALUE, and the third either.
func SkipMixDLQ(rng *rand.Rand, m int64) history.Step {
	target := CwFanName
	if rng.IntN(2) == 0 {
		target = QueueName
	}
	counts := []uint64{uint64(1 + rng.IntN(2)), 0}
	if rng.IntN(2) == 0 {
		counts = append(counts, uint64(rng.IntN(2)))
	}
	head := "INSERT INTO dead_letters(" + target + ") (type, payload, _deliver_count)"
	var st history.Step
	if rng.IntN(2) == 0 {
		elems := make([]history.Value, len(counts))
		for k, c := range counts {
			elems[k] = history.StructValue(history.StringValue(CwJobType), history.BytesValue([]byte(EventTag(m, len(counts)+k)+"dlq")), history.Uint64Value(c))
		}
		st = history.Step{SQL: head + " SELECT u.t, u.p, u.c FROM unnest($p1) AS u(t STRING, p BYTES, c UINT64)", Params: []history.Value{history.ArrayValue(elems...)}}
	} else {
		var ts tuples
		for k, c := range counts {
			ts.add(history.StringValue(CwJobType), history.BytesValue([]byte(EventTag(m, len(counts)+k)+"dlq")), history.Uint64Value(c))
		}
		st = ts.step(head)
	}
	st.SQL += " ON ROW ERROR SKIP RETURNING type"
	return st
}

// FillerMarkers is the marker of the first filler batch. No batch of the load
// has a marker that large.
const FillerMarkers = 1 << 40

// FillerOp returns filler batch i, which writes only its marker.
func FillerOp(i int) TxOp {
	return ExecuteTxOp("", history.Step{SQL: "INSERT INTO " + MarkerTable + " (id) VALUES ($p1)", Params: []history.Value{history.Int64Value(FillerMarkers + int64(i))}})
}
