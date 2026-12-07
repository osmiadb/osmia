package harness

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"time"
)

// The idempotency keys of the load. About one transaction in keyedOneIn that
// ends with the insert of its marker has an idempotency key: a batch, or a
// Transaction with the statements of a batch. A Transaction that decides its
// writes from its reads has none, so that each request of a key has the
// same statements. The key names the marker of the transaction, and about
// one key in otherTenantOneIn is the key of a request of another tenant, or
// of no tenant. Half of the keys have an explicit TTL of longTTLSeconds,
// and the others the default TTL of an hour.
//
// The client sends a request with a key again, with the same key, the same
// TTL, and the same statements, as these clients do:
//
//   - a client whose request has an unknown outcome sends it again, up to
//     maxResends times, until it knows the outcome (sendAll);
//   - a client sends it once more after its answer (a duplicate);
//   - two clients send it at about the same time: two workers have it at
//     the same place among their requests (a twin);
//   - in about one load in lateOneIn, a client sends a batch with the short
//     TTL of shortTTLSeconds again after the TTL passed: it waits lateWait,
//     sends a batch that inserts only its marker (a probe), whose commit
//     shows that the leader time went past the TTL, and then sends the
//     batch again.
//
// All the requests of one key of one tenant have the same statements, and
// so the same marker: the marker of a committed entry names the key, and the
// requests of the key have one effect at most.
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

// addKeys gives idempotency keys to transactions of the workers of l, adds
// the requests that send them again, and the twins, with the random numbers
// of the stream streamKeys of seed.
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
	for w := range l.workers {
		var ops []txOp
		for _, op := range l.workers[w].ops {
			m, marked := opMarker(op)
			// A request whose client sets values at its send would send
			// other content with its key again.
			if !marked || op.decide != nil || op.pageWalk != nil || op.sched != nil || op.key != "" || op.planned || rng.IntN(keyedOneIn) != 0 {
				ops = append(ops, op)
				continue
			}
			op.key = keyFor(rng, m, op.tenant, tenants)
			tenants[op.key] = append(tenants[op.key], op.tenant)
			if rng.IntN(2) == 0 {
				op.ttlSeconds = longTTLSeconds
			}
			if late && op.method == MethodExecuteTx {
				late = false
				op.ttlSeconds = shortTTLSeconds
				probe := txOp{method: MethodExecuteTx, steps: p.marked(nil), wait: lateWait}
				ops = append(ops, op, probe, op)
				continue
			}
			ops = append(ops, op)
			switch rng.IntN(duplicateOneIn + twinOneIn) {
			case 0:
				ops = append(ops, op)
			case 1:
				twins = append(twins, twin{w: (w + 1) % len(l.workers), at: len(ops) - 1, op: op})
			}
		}
		l.workers[w].ops = ops
	}
	for _, t := range twins {
		ops := l.workers[t.w].ops
		l.workers[t.w].ops = slices.Insert(ops, min(t.at, len(ops)), t.op)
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
