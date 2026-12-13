package harness

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// The idempotency keys of the load. About one transaction in keyedOneIn that
// ends with the insert of its marker (or is a non-planned Meta DDL) has an
// idempotency key: a batch, a non-planned DDL, or a Transaction with the
// statements of a batch. A Transaction that decides its writes from its reads
// has none, except committing online-ALTER straddles which get a key and a
// post-commit duplicate replay. Half of the keys have an explicit TTL of
// longTTLSeconds, and the others the default TTL of an hour.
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
//     TTL of shortTTLSeconds, waits lateWait, sends a clock-advance probe to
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
	maxResends       = 3
	longTTLSeconds   = 2 * 60 * 60
	shortTTLSeconds  = 1
	lateOneIn        = 8
	lateWait         = shortTTLSeconds*time.Second + 200*time.Millisecond
)

// longTTL is the shortest TTL that outlasts every run: a run lasts seconds
// of leader time, and a jump of the clock of a server goes forward by at
// most maxForwardJump. The checks take the record of such a key for valid
// in the whole run.
const longTTL = time.Hour

// opMarker returns the marker of op, from a DDL marker idempotency key or from
// the insert of a marker at the end of op.
func opMarker(op txOp) (m int64, ok bool) {
	if op.tenant == "" {
		if m, ok := parseDDLMarker(op.key); ok {
			return m, true
		}
	}
	if len(op.steps) == 0 {
		return 0, false
	}
	last := op.steps[len(op.steps)-1]
	if (!strings.HasPrefix(last.SQL, "INSERT INTO "+markerTable+" ") && !strings.HasPrefix(last.SQL, "INSERT INTO "+tenantMarkerTable+" ")) || len(last.Params) != 1 || last.Params[0].Int64 == nil {
		return 0, false
	}
	return *last.Params[0].Int64, true
}

// ttlProbeFor returns a clock-advance probe routed to the same shard as op,
// waiting lateWait before committing so the target shard's LeaderClock moves
// past shortTTLSeconds.
func (p *planner) ttlProbeFor(op txOp) txOp {
	if op.tenant == "" {
		if _, isDDL := parseDDLMarker(op.key); isDDL {
			probe := p.ddlOp([]Step{{SQL: "CREATE TABLE IF NOT EXISTS " + markerTable + " (id INT64, PRIMARY KEY (id))"}})
			probe.wait = lateWait
			return probe
		}
		return txOp{method: MethodExecuteTx, steps: p.marked(nil), wait: lateWait}
	}
	return txOp{method: MethodExecuteTx, tenant: op.tenant, steps: p.markedIn(op.tenant, nil), wait: lateWait}
}

// committingStraddle reports whether straddle is a planned interactive
// Transaction across ALTER TABLE that is expected to commit cleanly.
func committingStraddle(straddle string) bool {
	switch straddle {
	case StraddleDisjointWrite, StraddleIndexDisjointWrite, StraddleUnusedPartWrite:
		return true
	}
	return false
}

// addKeys gives idempotency keys to transactions of the workers of l, adds
// duplicates, twins, target-shard post-TTL resends (same-request and fresh-
// marker Epoch-2 reuse), online-ALTER straddle replays, and KeyReuseProbe
// pairs, with the random numbers of the stream streamKeys of seed.
func (p *planner) addKeys(seed Seed, l *txLoad) {
	rng := seed.Rand(streamKeys)
	late := rng.IntN(lateOneIn) == 0
	// tenants holds the tenants that use each key.
	tenants := map[string][]string{}
	type twin struct {
		w, at int
		op    txOp
	}
	var twins []twin
	// nonPlannedWorkers are the indices of workers eligible to host twin
	// sends and reuse probes (excluding the planned online-DDL worker).
	var nonPlannedWorkers []int
	for w := range l.workers {
		if !slices.ContainsFunc(l.workers[w].ops, func(op txOp) bool { return op.planned }) {
			nonPlannedWorkers = append(nonPlannedWorkers, w)
		}
	}
	for w := range l.workers {
		var ops []txOp
		for _, op := range l.workers[w].ops {
			if op.planned {
				if committingStraddle(op.straddle) && op.method == MethodTransaction && op.key == "" {
					op.key = fmt.Sprintf("key-straddle-%d-%d", w, len(ops))
					op.ttlSeconds = longTTLSeconds
					replay := op
					replay.between = nil
					replay.straddle = ""
					replay.cut = nil
					ops = append(ops, op, replay)
					continue
				}
				ops = append(ops, op)
				continue
			}
			m, marked := opMarker(op)
			_, isDDL := parseDDLMarker(op.key)
			if isDDL && op.tenant != "" {
				isDDL = false
			}
			// A request whose client sets values at its send would send
			// other content with its key again.
			if !marked || op.decide != nil || op.pageWalk != nil || op.sched != nil || (op.key != "" && !isDDL) || rng.IntN(keyedOneIn) != 0 {
				ops = append(ops, op)
				continue
			}
			if !isDDL {
				op.key = keyFor(rng, m, op.tenant, tenants)
			}
			if op.method == MethodTransaction && rng.IntN(2) == 0 {
				op.fingerprint = fingerprintFor(op.key, 0)
			}
			tenants[op.key] = append(tenants[op.key], op.tenant)
			if rng.IntN(2) == 0 {
				op.ttlSeconds = longTTLSeconds
			}
			if late && !op.rollback {
				late = false
				op.ttlSeconds = shortTTLSeconds
				probe := p.ttlProbeFor(op)
				if !isDDL && rng.IntN(2) == 0 {
					// Fresh-marker Epoch-2 reuse + duplicate resend (M == 2).
					var steps2 []Step
					if op.tenant != "" {
						steps2 = p.markedIn(op.tenant, nil)
					} else {
						steps2 = p.marked(nil)
					}
					op2 := txOp{
						method:     op.method,
						tenant:     op.tenant,
						key:        op.key,
						ttlSeconds: longTTLSeconds,
						steps:      steps2,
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
		l.workers[w].ops = ops
	}
	for _, t := range twins {
		ops := l.workers[t.w].ops
		l.workers[t.w].ops = slices.Insert(ops, min(t.at, len(ops)), t.op)
	}
	if len(nonPlannedWorkers) > 0 {
		p.addReuseProbes(rng, l, nonPlannedWorkers)
	}
}

// addReuseProbes appends intentional KeyReuseProbe pairs across regular
// workers covering different SQL, different TTLSeconds, ExecuteTx against an
// interactive-recorded key, and Meta-shard DDL key reuse.
func (p *planner) addReuseProbes(rng *rand.Rand, l *txLoad, workers []int) {
	reused := reasons.IdempotencyKeyReused.Reason()
	var pairs [][]txOp

	// 1. Different SQL on ExecuteTx (shared shard_0 or tenanted Data Shard).
	sqlTenant := ""
	if len(p.tenants) > 0 && rng.IntN(2) == 0 {
		sqlTenant = p.tenants[rng.IntN(len(p.tenants))]
	}
	var sqlBaseSteps, sqlReuseSteps []Step
	if sqlTenant != "" {
		sqlBaseSteps = p.markedIn(sqlTenant, nil)
		sqlReuseSteps = p.markedIn(sqlTenant, []Step{{SQL: "SELECT 1"}})
	} else {
		sqlBaseSteps = p.marked(nil)
		sqlReuseSteps = p.marked([]Step{{SQL: "SELECT 1"}})
	}
	sqlKey := fmt.Sprintf("key-reuse-sql-%d", p.markers)
	pairs = append(pairs, []txOp{
		{method: MethodExecuteTx, tenant: sqlTenant, key: sqlKey, ttlSeconds: longTTLSeconds, steps: sqlBaseSteps},
		{method: MethodExecuteTx, tenant: sqlTenant, key: sqlKey, ttlSeconds: longTTLSeconds, steps: sqlReuseSteps, failsWith: reused},
	})

	// 2. Different TTLSeconds on ExecuteTx (shard_0 marker-only batch).
	ttlBase := txOp{method: MethodExecuteTx, ttlSeconds: longTTLSeconds, steps: p.marked(nil)}
	ttlBase.key = fmt.Sprintf("key-reuse-ttl-%d", p.markers)
	ttlReuse := ttlBase
	ttlReuse.ttlSeconds = longTTLSeconds + 60
	ttlReuse.failsWith = reused
	pairs = append(pairs, []txOp{ttlBase, ttlReuse})

	// 3. ExecuteTx against an interactive-recorded (MethodTransaction) key.
	txTenant := ""
	if len(p.tenants) > 0 && rng.IntN(2) == 0 {
		txTenant = p.tenants[rng.IntN(len(p.tenants))]
	}
	var txBaseSteps, txReuseSteps []Step
	if txTenant != "" {
		txBaseSteps = p.markedIn(txTenant, nil)
		txReuseSteps = p.markedIn(txTenant, nil)
	} else {
		txBaseSteps = p.marked(nil)
		txReuseSteps = p.marked(nil)
	}
	txKey := fmt.Sprintf("key-reuse-tx-%d", p.markers)
	pairs = append(pairs, []txOp{
		{method: MethodTransaction, tenant: txTenant, key: txKey, ttlSeconds: longTTLSeconds, steps: txBaseSteps},
		{method: MethodExecuteTx, tenant: txTenant, key: txKey, ttlSeconds: longTTLSeconds, steps: txReuseSteps, failsWith: reused},
	})

	// 4. Meta-shard DDL key reuse (different TTL or different conditional DDL SQL).
	ddlBase := p.ddlOp([]Step{{SQL: "CREATE TABLE IF NOT EXISTS " + markerTable + " (id INT64, PRIMARY KEY (id))"}})
	ddlBase.ttlSeconds = longTTLSeconds
	ddlReuse := ddlBase
	ddlReuse.failsWith = reused
	if rng.IntN(2) == 0 {
		ddlReuse.ttlSeconds = longTTLSeconds + 60
	} else {
		ddlReuse.steps = []Step{{SQL: "CREATE TABLE IF NOT EXISTS t0 (k INT64, PRIMARY KEY (k))"}}
	}
	pairs = append(pairs, []txOp{ddlBase, ddlReuse})

	// 5. A Transaction with another idempotency_fingerprint than the
	// Transaction that recorded the key.
	fpTenant := ""
	if len(p.tenants) > 0 && rng.IntN(2) == 0 {
		fpTenant = p.tenants[rng.IntN(len(p.tenants))]
	}
	fpKey := fmt.Sprintf("key-reuse-fp-%d", p.markers)
	fpBase := txOp{method: MethodTransaction, tenant: fpTenant, key: fpKey, ttlSeconds: longTTLSeconds, fingerprint: fingerprintFor(fpKey, 0), steps: p.markedIn(fpTenant, nil)}
	fpReuse := txOp{method: MethodTransaction, tenant: fpTenant, key: fpKey, ttlSeconds: longTTLSeconds, fingerprint: fingerprintFor(fpKey, 1), steps: p.markedIn(fpTenant, nil), failsWith: reused}
	pairs = append(pairs, []txOp{fpBase, fpReuse})

	for idx, pair := range pairs {
		w := workers[idx%len(workers)]
		l.workers[w].ops = append(l.workers[w].ops, pair...)
	}
}

// fingerprintMarker begins each idempotency_fingerprint of the load, which
// EL-1 checks: no error and no log line holds it.
const fingerprintMarker = "osmia_harness_secret_fp_el1_"

// fingerprintFor returns the idempotency_fingerprint number n of the key.
func fingerprintFor(key string, n int) string {
	return fmt.Sprintf("%s%d_%s", fingerprintMarker, n, key)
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
