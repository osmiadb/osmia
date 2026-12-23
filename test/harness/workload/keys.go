package workload

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// The idempotency keys of the load. About one transaction in keyedOneIn that
// ends with the insert of its marker (or is a non-planned Meta DDL) has an
// idempotency key: a batch, a non-planned DDL, or a Transaction with the
// statements of a batch. A Transaction that decides its writes from its reads
// has none, except committing online-ALTER straddles which get a key and a
// post-commit duplicate replay. Half of the keys have an explicit TTL of
// LongTTLSeconds, and the others the default TTL of an hour.
//
// The client sends a request with a key again, with the same key, the same
// TTL, and the same statements, as these clients do:
//
//   - a client whose request has an unknown outcome sends it again, up to
//     maxResends times, until it knows the outcome (sendAll);
//   - a client sends it once more after its answer (a duplicate);
//   - two clients send it at about the same time: two workers have it at
//     the same place among their requests (a twin);
//   - in about one load in lateOneIn, a client sends a request with the short
//     TTL of ShortTTLSeconds, waits lateWait, sends a clock-advance probe to
//     the same target shard (tenanted Data Shard, Meta DDL, or shard_0), and
//     then either resends the same request or reuses the expired key with a
//     fresh marker, the long TTL, and a duplicate resend (M == 2). The two
//     requests of the key have other TTLs, so that the checks put a send of
//     a Transaction that ends before the insert of its marker in the request
//     of its TTL (groupKeys);
//   - each load includes intentional KeyReuseProbe pairs covering different
//     SQL, different TTLSeconds, ExecuteTx against an interactive-recorded
//     key, and Meta DDL reuse, expecting IDEMPOTENCY_KEY_REUSED and zero
//     marker commit.
const (
	keyedOneIn       = 4
	duplicateOneIn   = 4
	twinOneIn        = 4
	otherTenantOneIn = 4
	MaxResends       = 3
	lateOneIn        = 8
	LateWait         = ShortTTLSeconds*time.Second + 200*time.Millisecond
)

// opMarker returns the marker of op, from a DDL marker idempotency key or from
// the insert of a marker at the end of op.
func OpMarker(op TxOp) (m int64, ok bool) {
	if m, ok := ParseReclaimMarker(op.IdempotencyKey()); ok {
		return m, true
	}
	if op.Tenant == "" {
		if m, ok := ParseDDLMarker(op.IdempotencyKey()); ok {
			return m, true
		}
	}
	steps := op.Steps()
	if len(steps) == 0 {
		return 0, false
	}
	last := steps[len(steps)-1]
	if !IsMarkerInsert(last.SQL) || len(last.Params) != 1 || last.Params[0].Int64 == nil {
		return 0, false
	}
	return *last.Params[0].Int64, true
}

// ttlProbeFor returns a clock-advance probe routed to the same shard as op,
// waiting lateWait before committing so the target shard's LeaderClock moves
// past ShortTTLSeconds.
func (p *Planner) ttlProbeFor(op TxOp) TxOp {
	if op.Tenant == "" {
		if _, isDDL := ParseDDLMarker(op.IdempotencyKey()); isDDL {
			probe := p.DDLOp([]history.Step{{SQL: "CREATE TABLE IF NOT EXISTS " + MarkerTable + " (id INT64, PRIMARY KEY (id))"}})
			probe.Wait = LateWait
			return probe
		}
		probe := ExecuteTxOp("", p.Marked(nil)...)
		probe.Wait = LateWait
		return probe
	}
	probe := ExecuteTxOp(op.Tenant, p.MarkedIn(op.Tenant, nil)...)
	probe.Wait = LateWait
	return probe
}

// committingStraddle reports whether straddle is a planned interactive
// Transaction across ALTER TABLE that is expected to commit cleanly.
func CommittingStraddle(straddle string) bool {
	switch straddle {
	case StraddleDisjointWrite, StraddleIndexDisjointWrite, StraddleUnusedPartWrite:
		return true
	}
	return false
}

// unplannedWorkerIndices returns the indices of workers that contain no
// Planned operations.
func unplannedWorkerIndices(workers []TxWorker) []int {
	var indices []int
	for w := range workers {
		if !slices.ContainsFunc(workers[w].Ops, func(op TxOp) bool { return op.Planned }) {
			indices = append(indices, w)
		}
	}
	return indices
}

// isNamedRenameBatch reports whether b is the named renameOn batch
// (EMIT ... NAMED, CANCEL ON <target> NAMED, EMIT ... NAMED, marker),
// which AddKeys excludes from random idempotency-key decoration.
func isNamedRenameBatch(b ExecuteTxBody) bool {
	if len(b.Steps) != 4 || len(b.Emits) != 0 || len(b.Settlements) != 0 {
		return false
	}
	p, err := syntax.Parse(b.Steps[1].SQL)
	if err != nil {
		return false
	}
	c, ok := p.Statement.(*syntax.Cancel)
	return ok && c.Name != nil
}

// addKeys gives idempotency keys to transactions of the workers of l, adds
// duplicates, twins, target-shard post-TTL resends (same-request and fresh-
// marker Epoch-2 reuse), online-ALTER straddle replays, and KeyReuseProbe
// pairs, with the random numbers of the stream StreamKeys of seed.
func (p *Planner) AddKeys(seed uint64, l *TxLoad) {
	rng := seedRand(seed, StreamKeys)
	late := rng.IntN(lateOneIn) == 0
	// tenants holds the tenants that use each key.
	tenants := map[string][]string{}
	type twin struct {
		w, at int
		op    TxOp
	}
	var twins []twin
	// nonPlannedWorkers are the indices of workers eligible to host twin
	// sends and reuse probes (excluding the planned online-DDL worker).
	nonPlannedWorkers := unplannedWorkerIndices(l.Workers)
	for w := range l.Workers {
		var ops []TxOp
		for _, op := range l.Workers[w].Ops {
			if op.Planned {
				replayed := op.Match(TxOpBodyCases[[]TxOp]{
					ExecuteTx:         func(ExecuteTxBody) []TxOp { return nil },
					ExecuteTxPageWalk: func(ExecuteTxPageWalkBody) []TxOp { return nil },
					Query:             func(QueryBody) []TxOp { return nil },
					QueryPageWalk:     func(QueryPageWalkBody) []TxOp { return nil },
					Transaction: func(b TransactionBody) []TxOp {
						cont, hasCont := b.Continuation.Get()
						if !hasCont || b.Idempotency.IsSome() {
							return nil
						}
						bt, hasBetween := cont.Between.Get()
						if !hasBetween {
							return nil
						}
						isCommitting := bt.Match(TxBetweenCases[bool]{
							FenceRace: func(BetweenFenceRace) bool { return false },
							Forced:    func(BetweenForced) bool { return false },
							Straddle:  func(s BetweenStraddle) bool { return CommittingStraddle(s.Kind) },
							Plain:     func(BetweenPlain) bool { return false },
						})
						if !isCommitting {
							return nil
						}
						b.Idempotency = opt.Some(TxIdempotency{
							Key:         fmt.Sprintf("key-straddle-%d-%d", w, len(ops)),
							TTLSeconds:  LongTTLSeconds,
							Fingerprint: "",
						})
						first := op
						first.Body = b
						replay := op
						rb := b
						cont.Between = opt.None[TxBetween]()
						rb.Continuation = opt.Some(cont)
						rb.Cut = opt.None[TxStreamCut]()
						replay.Body = rb
						return []TxOp{first, replay}
					},
					TransactionPageWalk: func(TransactionPageWalkBody) []TxOp { return nil },
				})
				if len(replayed) > 0 {
					ops = append(ops, replayed...)
					continue
				}
				ops = append(ops, op)
				continue
			}
			if op.FailsWith != "" {
				ops = append(ops, op)
				continue
			}
			m, marked := OpMarker(op)
			if !marked {
				ops = append(ops, op)
				continue
			}
			type elig struct {
				ok    bool
				isDDL bool
			}
			// A request whose client sets values at its send would send
			// other content with its key again.
			el := op.Match(TxOpBodyCases[elig]{
				ExecuteTx: func(b ExecuteTxBody) elig {
					bid, hasKey := b.Idempotency.Get()
					_, isDDL := ParseDDLMarker(bid.Key)
					if isDDL && op.Tenant != "" {
						isDDL = false
					}
					if b.Sched.IsSome() || isNamedRenameBatch(b) || (hasKey && bid.Key != "" && !isDDL) {
						return elig{}
					}
					return elig{ok: true, isDDL: isDDL}
				},
				ExecuteTxPageWalk: func(ExecuteTxPageWalkBody) elig { return elig{} },
				Query:             func(QueryBody) elig { return elig{} },
				QueryPageWalk:     func(QueryPageWalkBody) elig { return elig{} },
				Transaction: func(b TransactionBody) elig {
					if b.Continuation.IsSome() || b.Sched.IsSome() || b.Idempotency.IsSome() {
						return elig{}
					}
					return elig{ok: true}
				},
				TransactionPageWalk: func(TransactionPageWalkBody) elig { return elig{} },
			})
			if !el.ok || rng.IntN(keyedOneIn) != 0 {
				ops = append(ops, op)
				continue
			}
			emitTwin := false
			var twinOp TxOp
			seq := op.Match(TxOpBodyCases[[]TxOp]{
				ExecuteTx: func(b ExecuteTxBody) []TxOp {
					bid, _ := b.Idempotency.Get()
					key := bid.Key
					if !el.isDDL {
						key = keyFor(rng, m, op.Tenant, tenants)
					}
					tenants[key] = append(tenants[key], op.Tenant)
					ttl := bid.TTLSeconds
					if rng.IntN(2) == 0 {
						ttl = LongTTLSeconds
					}
					if late {
						late = false
						b.Idempotency = opt.Some(BatchIdempotency{Key: key, TTLSeconds: ShortTTLSeconds})
						first := op
						first.Body = b
						probe := p.ttlProbeFor(first)
						if !el.isDDL && rng.IntN(2) == 0 {
							var steps2 []history.Step
							if op.Tenant != "" {
								steps2 = p.MarkedIn(op.Tenant, nil)
							} else {
								steps2 = p.Marked(nil)
							}
							op2 := ExecuteTxOp(op.Tenant, steps2...)
							if b2, ok := op2.ExecuteTx(); ok {
								b2.Idempotency = opt.Some(BatchIdempotency{Key: key, TTLSeconds: LongTTLSeconds})
								op2.Body = b2
							}
							return []TxOp{first, probe, op2, op2}
						}
						return []TxOp{first, probe, first}
					}
					b.Idempotency = opt.Some(BatchIdempotency{Key: key, TTLSeconds: ttl})
					first := op
					first.Body = b
					switch rng.IntN(duplicateOneIn + twinOneIn) {
					case 0:
						return []TxOp{first, first}
					case 1:
						emitTwin, twinOp = true, first
					}
					return []TxOp{first}
				},
				ExecuteTxPageWalk: func(ExecuteTxPageWalkBody) []TxOp { return []TxOp{op} },
				Query:             func(QueryBody) []TxOp { return []TxOp{op} },
				QueryPageWalk:     func(QueryPageWalkBody) []TxOp { return []TxOp{op} },
				Transaction: func(b TransactionBody) []TxOp {
					key := keyFor(rng, m, op.Tenant, tenants)
					var fp string
					if rng.IntN(2) == 0 {
						fp = FingerprintFor(key, 0)
					}
					tenants[key] = append(tenants[key], op.Tenant)
					var ttl int64
					if rng.IntN(2) == 0 {
						ttl = LongTTLSeconds
					}
					if late && !b.Mode.IsRollback() {
						late = false
						b.Idempotency = opt.Some(TxIdempotency{Key: key, TTLSeconds: ShortTTLSeconds, Fingerprint: fp})
						first := op
						first.Body = b
						probe := p.ttlProbeFor(first)
						if rng.IntN(2) == 0 {
							var steps2 []history.Step
							if op.Tenant != "" {
								steps2 = p.MarkedIn(op.Tenant, nil)
							} else {
								steps2 = p.Marked(nil)
							}
							op2 := InteractiveTxOp(op.Tenant, steps2...)
							if b2, ok := op2.Transaction(); ok {
								b2.Idempotency = opt.Some(TxIdempotency{Key: key, TTLSeconds: LongTTLSeconds, Fingerprint: ""})
								op2.Body = b2
							}
							return []TxOp{first, probe, op2, op2}
						}
						return []TxOp{first, probe, first}
					}
					b.Idempotency = opt.Some(TxIdempotency{Key: key, TTLSeconds: ttl, Fingerprint: fp})
					first := op
					first.Body = b
					switch rng.IntN(duplicateOneIn + twinOneIn) {
					case 0:
						return []TxOp{first, first}
					case 1:
						emitTwin, twinOp = true, first
					}
					return []TxOp{first}
				},
				TransactionPageWalk: func(TransactionPageWalkBody) []TxOp { return []TxOp{op} },
			})
			ops = append(ops, seq...)
			if emitTwin && len(nonPlannedWorkers) > 0 {
				target := nonPlannedWorkers[(w+1)%len(nonPlannedWorkers)]
				twins = append(twins, twin{w: target, at: len(ops) - 1, op: twinOp})
			}
		}
		l.Workers[w].Ops = ops
	}
	for _, t := range twins {
		ops := l.Workers[t.w].Ops
		l.Workers[t.w].Ops = slices.Insert(ops, min(t.at, len(ops)), t.op)
	}
	if len(nonPlannedWorkers) > 0 {
		p.addReuseProbes(rng, l, nonPlannedWorkers)
	}
}

// addReuseProbes appends intentional KeyReuseProbe pairs across regular
// workers covering different SQL, different TTLSeconds, ExecuteTx against an
// interactive-recorded key, and Meta-shard DDL key reuse.
func (p *Planner) addReuseProbes(rng *rand.Rand, l *TxLoad, workers []int) {
	reused := reasons.IdempotencyKeyReused.Reason()
	var pairs [][]TxOp

	batchWithKey := func(tenant, key string, ttl int64, mode ExecuteTxMode, steps []history.Step, failsWith string) TxOp {
		return TxOp{
			Tenant:    tenant,
			FailsWith: failsWith,
			Body: ExecuteTxBody{
				Mode:        mode,
				Steps:       steps,
				Emits:       nil,
				Settlements: nil,
				Idempotency: opt.Some(BatchIdempotency{Key: key, TTLSeconds: ttl}),
				Limit:       0,
				Cut:         opt.None[BatchCut](),
				Sched:       opt.None[SchedFill](),
			},
		}
	}
	txWithKey := func(tenant, key string, ttl int64, fp string, mode TransactionMode, steps []history.Step, failsWith string) TxOp {
		return TxOp{
			Tenant:    tenant,
			FailsWith: failsWith,
			Body: TransactionBody{
				Mode:         mode,
				Steps:        steps,
				Continuation: opt.None[TxContinuation](),
				Idempotency:  opt.Some(TxIdempotency{Key: key, TTLSeconds: ttl, Fingerprint: fp}),
				Pipeline:     opt.None[TxPipeline](),
				Cut:          opt.None[TxStreamCut](),
				Sched:        opt.None[SchedFill](),
			},
		}
	}
	// 1. Different SQL on ExecuteTx (shared shard_0 or tenanted Data Shard).
	sqlTenant := ""
	if len(p.Tenants) > 0 && rng.IntN(2) == 0 {
		sqlTenant = p.Tenants[rng.IntN(len(p.Tenants))]
	}
	var sqlBaseSteps, sqlReuseSteps []history.Step
	if sqlTenant != "" {
		sqlBaseSteps = p.MarkedIn(sqlTenant, nil)
		sqlReuseSteps = p.MarkedIn(sqlTenant, []history.Step{{SQL: "SELECT 1"}})
	} else {
		sqlBaseSteps = p.Marked(nil)
		sqlReuseSteps = p.Marked([]history.Step{{SQL: "SELECT 1"}})
	}
	sqlKey := fmt.Sprintf("key-reuse-sql-%d", p.Markers)
	pairs = append(pairs, []TxOp{
		batchWithKey(sqlTenant, sqlKey, LongTTLSeconds, BatchReadWrite(), sqlBaseSteps, ""),
		batchWithKey(sqlTenant, sqlKey, LongTTLSeconds, BatchKeyReuse(), sqlReuseSteps, reused),
	})

	// 2. Different TTLSeconds on ExecuteTx (shard_0 marker-only batch).
	ttlSteps := p.Marked(nil)
	ttlKey := fmt.Sprintf("key-reuse-ttl-%d", p.Markers)
	pairs = append(pairs, []TxOp{
		batchWithKey("", ttlKey, LongTTLSeconds, BatchReadWrite(), ttlSteps, ""),
		batchWithKey("", ttlKey, LongTTLSeconds+60, BatchKeyReuse(), ttlSteps, reused),
	})

	// 3. ExecuteTx against an interactive-recorded (MethodTransaction) key.
	txTenant := ""
	if len(p.Tenants) > 0 && rng.IntN(2) == 0 {
		txTenant = p.Tenants[rng.IntN(len(p.Tenants))]
	}
	var txBaseSteps, txReuseSteps []history.Step
	if txTenant != "" {
		txBaseSteps = p.MarkedIn(txTenant, nil)
		txReuseSteps = p.MarkedIn(txTenant, nil)
	} else {
		txBaseSteps = p.Marked(nil)
		txReuseSteps = p.Marked(nil)
	}
	txKey := fmt.Sprintf("key-reuse-tx-%d", p.Markers)
	pairs = append(pairs, []TxOp{
		txWithKey(txTenant, txKey, LongTTLSeconds, "", TxCommit(), txBaseSteps, ""),
		batchWithKey(txTenant, txKey, LongTTLSeconds, BatchKeyReuse(), txReuseSteps, reused),
	})

	// 4. Meta-shard DDL key reuse (different TTL or different conditional DDL SQL).
	ddlBase := p.DDLOp([]history.Step{{SQL: "CREATE TABLE IF NOT EXISTS " + MarkerTable + " (id INT64, PRIMARY KEY (id))"}})
	ddlBody, _ := ddlBase.ExecuteTx()
	ddlID, _ := ddlBody.Idempotency.Get()
	ddlBase = batchWithKey("", ddlID.Key, LongTTLSeconds, BatchReadWrite(), ddlBody.Steps, "")
	ddlReuseTTL := int64(LongTTLSeconds)
	ddlReuseSteps := ddlBody.Steps
	if rng.IntN(2) == 0 {
		ddlReuseTTL = LongTTLSeconds + 60
	} else {
		ddlReuseSteps = []history.Step{{SQL: "CREATE TABLE IF NOT EXISTS t0 (k INT64, PRIMARY KEY (k))"}}
	}
	pairs = append(pairs, []TxOp{ddlBase, batchWithKey("", ddlID.Key, ddlReuseTTL, BatchKeyReuse(), ddlReuseSteps, reused)})

	// 5. A Transaction with another idempotency_fingerprint than the
	// Transaction that recorded the key.
	fpTenant := ""
	if len(p.Tenants) > 0 && rng.IntN(2) == 0 {
		fpTenant = p.Tenants[rng.IntN(len(p.Tenants))]
	}
	fpKey := fmt.Sprintf("key-reuse-fp-%d", p.Markers)
	fpBase := txWithKey(fpTenant, fpKey, LongTTLSeconds, FingerprintFor(fpKey, 0), TxCommit(), p.MarkedIn(fpTenant, nil), "")
	fpReuse := txWithKey(fpTenant, fpKey, LongTTLSeconds, FingerprintFor(fpKey, 1), TxKeyReuseProbe(), p.MarkedIn(fpTenant, nil), reused)
	pairs = append(pairs, []TxOp{fpBase, fpReuse})

	for idx, pair := range pairs {
		w := workers[idx%len(workers)]
		l.Workers[w].Ops = append(l.Workers[w].Ops, pair...)
	}
}

// keyFor returns the key of the transaction with the marker m and the tenant
// ID tn: in about one in otherTenantOneIn, a key that only other tenants
// use, which tenants holds, and otherwise a key that names m.
func keyFor(rng *rand.Rand, m int64, tn string, tenants map[string][]string) string {
	if rng.IntN(otherTenantOneIn) == 0 {
		var others []string
		for _, key := range slices.Sorted(maps.Keys(tenants)) {
			if !slices.Contains(tenants[key], tn) {
				others = append(others, key)
			}
		}
		if len(others) > 0 {
			slices.Sort(others)
			return others[rng.IntN(len(others))]
		}
	}
	return fmt.Sprintf("key-%d", m)
}
