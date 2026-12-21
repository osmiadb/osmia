package workload

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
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
	var nonPlannedWorkers []int
	for w := range l.Workers {
		if !slices.ContainsFunc(l.Workers[w].Ops, func(op TxOp) bool { return op.Planned }) {
			nonPlannedWorkers = append(nonPlannedWorkers, w)
		}
	}
	for w := range l.Workers {
		var ops []TxOp
		for _, op := range l.Workers[w].Ops {
			if op.Planned {
				replayed, isStraddle := op.Match(TxOpBodyCases[struct {
					ops []TxOp
					ok  bool
				}]{
					ExecuteTx: func(ExecuteTxBody) struct {
						ops []TxOp
						ok  bool
					} {
						return struct {
							ops []TxOp
							ok  bool
						}{}
					},
					ExecuteTxPageWalk: func(ExecuteTxPageWalkBody) struct {
						ops []TxOp
						ok  bool
					} {
						return struct {
							ops []TxOp
							ok  bool
						}{}
					},
					Query: func(QueryBody) struct {
						ops []TxOp
						ok  bool
					} {
						return struct {
							ops []TxOp
							ok  bool
						}{}
					},
					QueryPageWalk: func(QueryPageWalkBody) struct {
						ops []TxOp
						ok  bool
					} {
						return struct {
							ops []TxOp
							ok  bool
						}{}
					},
					Transaction: func(b TransactionBody) struct {
						ops []TxOp
						ok  bool
					} {
						bt, hasBetween := b.Between.Get()
						if !hasBetween || b.Idempotency.IsSome() {
							return struct {
								ops []TxOp
								ok  bool
							}{}
						}
						isCommitting := bt.Match(TxBetweenCases[bool]{
							FenceRace: func(BetweenFenceRace) bool { return false },
							Forced:    func(BetweenForced) bool { return false },
							Straddle:  func(s BetweenStraddle) bool { return CommittingStraddle(s.Kind) },
							Plain:     func(BetweenPlain) bool { return false },
						})
						if !isCommitting {
							return struct {
								ops []TxOp
								ok  bool
							}{}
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
						rb.Between = opt.None[TxBetween]()
						rb.Cut = opt.None[TxStreamCut]()
						replay.Body = rb
						return struct {
							ops []TxOp
							ok  bool
						}{ops: []TxOp{first, replay}, ok: true}
					},
					TransactionPageWalk: func(TransactionPageWalkBody) struct {
						ops []TxOp
						ok  bool
					} {
						return struct {
							ops []TxOp
							ok  bool
						}{}
					},
				}).ops, false
				if len(replayed) > 0 {
					isStraddle = true
				}
				if isStraddle {
					ops = append(ops, replayed...)
					continue
				}
				ops = append(ops, op)
				continue
			}
			m, marked := OpMarker(op)
			if !marked || rng.IntN(keyedOneIn) != 0 {
				ops = append(ops, op)
				continue
			}
			type keyOut struct {
				seq []TxOp
			}
			emitTwin := false
			var twinOp TxOp
			res := op.Match(TxOpBodyCases[keyOut]{
				ExecuteTx: func(b ExecuteTxBody) keyOut {
					bid, hasKey := b.Idempotency.Get()
					_, isDDL := ParseDDLMarker(bid.Key)
					if isDDL && op.Tenant != "" {
						isDDL = false
					}
					// A request whose client sets values at its send would send
					// other content with its key again.
					if b.Sched.IsSome() || (hasKey && bid.Key != "" && !isDDL) {
						return keyOut{seq: []TxOp{op}}
					}
					key := bid.Key
					if !isDDL {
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
						if !isDDL && rng.IntN(2) == 0 {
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
							return keyOut{seq: []TxOp{first, probe, op2, op2}}
						}
						return keyOut{seq: []TxOp{first, probe, first}}
					}
					b.Idempotency = opt.Some(BatchIdempotency{Key: key, TTLSeconds: ttl})
					first := op
					first.Body = b
					switch rng.IntN(duplicateOneIn + twinOneIn) {
					case 0:
						return keyOut{seq: []TxOp{first, first}}
					case 1:
						emitTwin, twinOp = true, first
					}
					return keyOut{seq: []TxOp{first}}
				},
				ExecuteTxPageWalk: func(ExecuteTxPageWalkBody) keyOut { return keyOut{seq: []TxOp{op}} },
				Query:             func(QueryBody) keyOut { return keyOut{seq: []TxOp{op}} },
				QueryPageWalk:     func(QueryPageWalkBody) keyOut { return keyOut{seq: []TxOp{op}} },
				Transaction: func(b TransactionBody) keyOut {
					if b.Decide != nil || b.Sched.IsSome() || b.Idempotency.IsSome() {
						return keyOut{seq: []TxOp{op}}
					}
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
					if late && !b.Rollback {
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
							return keyOut{seq: []TxOp{first, probe, op2, op2}}
						}
						return keyOut{seq: []TxOp{first, probe, first}}
					}
					b.Idempotency = opt.Some(TxIdempotency{Key: key, TTLSeconds: ttl, Fingerprint: fp})
					first := op
					first.Body = b
					switch rng.IntN(duplicateOneIn + twinOneIn) {
					case 0:
						return keyOut{seq: []TxOp{first, first}}
					case 1:
						emitTwin, twinOp = true, first
					}
					return keyOut{seq: []TxOp{first}}
				},
				TransactionPageWalk: func(TransactionPageWalkBody) keyOut { return keyOut{seq: []TxOp{op}} },
			})
			ops = append(ops, res.seq...)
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

	batchWithKey := func(tenant, key string, ttl int64, steps []history.Step, failsWith string) TxOp {
		return TxOp{
			Tenant:    tenant,
			FailsWith: failsWith,
			Body: ExecuteTxBody{
				Mode:        BatchReadWrite(),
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
	txWithKey := func(tenant, key string, ttl int64, fp string, steps []history.Step, failsWith string) TxOp {
		return TxOp{
			Tenant:    tenant,
			FailsWith: failsWith,
			Body: TransactionBody{
				Steps:       steps,
				Decide:      nil,
				Rollback:    false,
				ReadOnly:    false,
				StepRefusal: false,
				Idempotency: opt.Some(TxIdempotency{Key: key, TTLSeconds: ttl, Fingerprint: fp}),
				Commit:      opt.None[TxCommitSteps](),
				Cut:         opt.None[TxStreamCut](),
				Sched:       opt.None[SchedFill](),
				Settlements: nil,
				Between:     opt.None[TxBetween](),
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
		batchWithKey(sqlTenant, sqlKey, LongTTLSeconds, sqlBaseSteps, ""),
		batchWithKey(sqlTenant, sqlKey, LongTTLSeconds, sqlReuseSteps, reused),
	})

	// 2. Different TTLSeconds on ExecuteTx (shard_0 marker-only batch).
	ttlSteps := p.Marked(nil)
	ttlKey := fmt.Sprintf("key-reuse-ttl-%d", p.Markers)
	pairs = append(pairs, []TxOp{
		batchWithKey("", ttlKey, LongTTLSeconds, ttlSteps, ""),
		batchWithKey("", ttlKey, LongTTLSeconds+60, ttlSteps, reused),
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
		txWithKey(txTenant, txKey, LongTTLSeconds, "", txBaseSteps, ""),
		batchWithKey(txTenant, txKey, LongTTLSeconds, txReuseSteps, reused),
	})

	// 4. Meta-shard DDL key reuse (different TTL or different conditional DDL SQL).
	ddlBase := p.DDLOp([]history.Step{{SQL: "CREATE TABLE IF NOT EXISTS " + MarkerTable + " (id INT64, PRIMARY KEY (id))"}})
	ddlBody, _ := ddlBase.ExecuteTx()
	ddlID, _ := ddlBody.Idempotency.Get()
	ddlBase = batchWithKey("", ddlID.Key, LongTTLSeconds, ddlBody.Steps, "")
	ddlReuseTTL := int64(LongTTLSeconds)
	ddlReuseSteps := ddlBody.Steps
	if rng.IntN(2) == 0 {
		ddlReuseTTL = LongTTLSeconds + 60
	} else {
		ddlReuseSteps = []history.Step{{SQL: "CREATE TABLE IF NOT EXISTS t0 (k INT64, PRIMARY KEY (k))"}}
	}
	pairs = append(pairs, []TxOp{ddlBase, batchWithKey("", ddlID.Key, ddlReuseTTL, ddlReuseSteps, reused)})

	// 5. A Transaction with another idempotency_fingerprint than the
	// Transaction that recorded the key.
	fpTenant := ""
	if len(p.Tenants) > 0 && rng.IntN(2) == 0 {
		fpTenant = p.Tenants[rng.IntN(len(p.Tenants))]
	}
	fpKey := fmt.Sprintf("key-reuse-fp-%d", p.Markers)
	fpBase := txWithKey(fpTenant, fpKey, LongTTLSeconds, FingerprintFor(fpKey, 0), p.MarkedIn(fpTenant, nil), "")
	fpReuse := txWithKey(fpTenant, fpKey, LongTTLSeconds, FingerprintFor(fpKey, 1), p.MarkedIn(fpTenant, nil), reused)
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
		for key, used := range tenants {
			if !slices.Contains(used, tn) {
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
