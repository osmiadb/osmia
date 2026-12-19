package workload

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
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
		if m, ok := ParseDDLMarker(op.Key); ok {
			return m, true
		}
	}
	if len(op.Steps) == 0 {
		return 0, false
	}
	last := op.Steps[len(op.Steps)-1]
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
		if _, isDDL := ParseDDLMarker(op.Key); isDDL {
			probe := p.DDLOp([]history.Step{{SQL: "CREATE TABLE IF NOT EXISTS " + MarkerTable + " (id INT64, PRIMARY KEY (id))"}})
			probe.Wait = LateWait
			return probe
		}
		return TxOp{Method: history.MethodExecuteTx, Steps: p.Marked(nil), Wait: LateWait}
	}
	return TxOp{Method: history.MethodExecuteTx, Tenant: op.Tenant, Steps: p.MarkedIn(op.Tenant, nil), Wait: LateWait}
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
				if CommittingStraddle(op.Straddle) && op.Method == history.MethodTransaction && op.Key == "" {
					op.Key = fmt.Sprintf("key-straddle-%d-%d", w, len(ops))
					op.TTLSeconds = LongTTLSeconds
					replay := op
					replay.Between = nil
					replay.Straddle = ""
					replay.Cut = nil
					ops = append(ops, op, replay)
					continue
				}
				ops = append(ops, op)
				continue
			}
			m, marked := OpMarker(op)
			_, isDDL := ParseDDLMarker(op.Key)
			if isDDL && op.Tenant != "" {
				isDDL = false
			}
			// A request whose client sets values at its send would send
			// other content with its key again.
			if !marked || op.Decide != nil || op.PageWalk != nil || op.Sched != nil || (op.Key != "" && !isDDL) || rng.IntN(keyedOneIn) != 0 {
				ops = append(ops, op)
				continue
			}
			if !isDDL {
				op.Key = keyFor(rng, m, op.Tenant, tenants)
			}
			if op.Method == history.MethodTransaction && rng.IntN(2) == 0 {
				op.Fingerprint = FingerprintFor(op.Key, 0)
			}
			tenants[op.Key] = append(tenants[op.Key], op.Tenant)
			if rng.IntN(2) == 0 {
				op.TTLSeconds = LongTTLSeconds
			}
			if late && !op.Rollback {
				late = false
				op.TTLSeconds = ShortTTLSeconds
				probe := p.ttlProbeFor(op)
				if !isDDL && rng.IntN(2) == 0 {
					// Fresh-marker Epoch-2 reuse + duplicate resend (M == 2).
					var steps2 []history.Step
					if op.Tenant != "" {
						steps2 = p.MarkedIn(op.Tenant, nil)
					} else {
						steps2 = p.Marked(nil)
					}
					op2 := TxOp{
						Method:     op.Method,
						Tenant:     op.Tenant,
						Key:        op.Key,
						TTLSeconds: LongTTLSeconds,
						Steps:      steps2,
					}
					ops = append(ops, op, probe, op2, op2)
				} else {
					ops = append(ops, op, probe, op)
				}
				continue
			}
			ops = append(ops, op)
			switch rng.IntN(duplicateOneIn + twinOneIn) {
			case 0:
				ops = append(ops, op)
			case 1:
				if len(nonPlannedWorkers) > 0 {
					target := nonPlannedWorkers[(w+1)%len(nonPlannedWorkers)]
					twins = append(twins, twin{w: target, at: len(ops) - 1, op: op})
				}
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
		{Method: history.MethodExecuteTx, Tenant: sqlTenant, Key: sqlKey, TTLSeconds: LongTTLSeconds, Steps: sqlBaseSteps},
		{Method: history.MethodExecuteTx, Tenant: sqlTenant, Key: sqlKey, TTLSeconds: LongTTLSeconds, Steps: sqlReuseSteps, FailsWith: reused},
	})

	// 2. Different TTLSeconds on ExecuteTx (shard_0 marker-only batch).
	ttlBase := TxOp{Method: history.MethodExecuteTx, TTLSeconds: LongTTLSeconds, Steps: p.Marked(nil)}
	ttlBase.Key = fmt.Sprintf("key-reuse-ttl-%d", p.Markers)
	ttlReuse := ttlBase
	ttlReuse.TTLSeconds = LongTTLSeconds + 60
	ttlReuse.FailsWith = reused
	pairs = append(pairs, []TxOp{ttlBase, ttlReuse})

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
		{Method: history.MethodTransaction, Tenant: txTenant, Key: txKey, TTLSeconds: LongTTLSeconds, Steps: txBaseSteps},
		{Method: history.MethodExecuteTx, Tenant: txTenant, Key: txKey, TTLSeconds: LongTTLSeconds, Steps: txReuseSteps, FailsWith: reused},
	})

	// 4. Meta-shard DDL key reuse (different TTL or different conditional DDL SQL).
	ddlBase := p.DDLOp([]history.Step{{SQL: "CREATE TABLE IF NOT EXISTS " + MarkerTable + " (id INT64, PRIMARY KEY (id))"}})
	ddlBase.TTLSeconds = LongTTLSeconds
	ddlReuse := ddlBase
	ddlReuse.FailsWith = reused
	if rng.IntN(2) == 0 {
		ddlReuse.TTLSeconds = LongTTLSeconds + 60
	} else {
		ddlReuse.Steps = []history.Step{{SQL: "CREATE TABLE IF NOT EXISTS t0 (k INT64, PRIMARY KEY (k))"}}
	}
	pairs = append(pairs, []TxOp{ddlBase, ddlReuse})

	// 5. A Transaction with another idempotency_fingerprint than the
	// Transaction that recorded the key.
	fpTenant := ""
	if len(p.Tenants) > 0 && rng.IntN(2) == 0 {
		fpTenant = p.Tenants[rng.IntN(len(p.Tenants))]
	}
	fpKey := fmt.Sprintf("key-reuse-fp-%d", p.Markers)
	fpBase := TxOp{Method: history.MethodTransaction, Tenant: fpTenant, Key: fpKey, TTLSeconds: LongTTLSeconds, Fingerprint: FingerprintFor(fpKey, 0), Steps: p.MarkedIn(fpTenant, nil)}
	fpReuse := TxOp{Method: history.MethodTransaction, Tenant: fpTenant, Key: fpKey, TTLSeconds: LongTTLSeconds, Fingerprint: FingerprintFor(fpKey, 1), Steps: p.MarkedIn(fpTenant, nil), FailsWith: reused}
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
