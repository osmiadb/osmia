package node

import (
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// stateReadClock is a clock that counts the reads of the clock by
// ConsumerState of an Adjudicator, each of which holds the token of serial.
type stateReadClock struct {
	clock.Clock
	reads atomic.Int64
}

func (c *stateReadClock) WallNow() clock.Wall {
	if calledFrom("(*Adjudicator).ConsumerState") {
		c.reads.Add(1)
	}
	return c.Clock.WallNow()
}

// settleOn commits the settlement action of the delivery with the receipt,
// of the Consumer id of the stream on sh, with the delay.
func settleOn(t *testing.T, n *Node, sh *shardUnit, stream catalog.ObjectID, id uint64, receipt string, action commitrequest.SettleAction, delay time.Duration) {
	t.Helper()
	r, err := streamkey.DecodeReceipt(receipt)
	if err != nil {
		t.Fatal(err)
	}
	op := commitrequest.ConsumerSettle{
		Stream: stream, Consumer: ids.ObjectID(id), Tenant: r.Tenant, EventID: r.EventID, SeekEpoch: uint64(r.SeekEpoch), Token: r.Token.Raw(),
		Action: action, Delay: delayOf(delay), LatestMicros: testLatestTimestampMicros,
	}
	if _, err := n.consumerUpkeep.CommitOf(t.Context(), sh.id, op, keyspace.NoTenant(), commitrequest.DiskFullAdmitClient); err != nil {
		t.Fatal(err)
	}
	waitTestShardApplied(t, sh, sh.log.CommittedLSN())
}

// An idle node runs one pass of the transitions a minute, and its pass takes the token of serial of no Adjudicator for a Consumer with
// no delivery: the Consumer settled its only delivery.
func TestAnIdleNodeSweepsOnceAMinute(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(fixedClock{t0})
		reads := &stateReadClock{Clock: clk}
		n, ex := steppedNode(t, reads)
		stream, id := deliveryConsumer(t, n, 30_000_000, 5, 1)
		d := deliverOn(t, n, n.global, stream, id, 1)
		settleOn(t, n, n.global, stream, id, d[0].Receipt, commitrequest.SettleAck, 0)
		for range 3 {
			advance(t, clk, time.Minute)
			boundedQuiet(t, ex)
		}
		reads.reads.Store(0)
		const minutes = 3
		steps := 0
		for range minutes * 60 {
			advance(t, clk, time.Second)
			steps += boundedQuiet(t, ex)
		}
		if want := minutes * len(n.dataShards); steps > want {
			t.Errorf("in %d minutes, the idle node ran %d steps of the pass of the transitions, want at most %d: one pass a minute", minutes, steps, want)
		}
		if got := reads.reads.Load(); got != 0 {
			t.Errorf("the passes read the state of a Consumer with no delivery %d times, want none", got)
		}
	})
}

// testLatestTimestampMicros is the last instant of TIMESTAMP in microseconds
// since the Unix epoch: 9999-12-31 23:59:59.999999 UTC.
const testLatestTimestampMicros ids.EpochMicros = 253402300799999999

// The end of a term of a Data Shard detaches only the workers that read
// the shard: the workers of its tenants and of every tenant. A worker of a
// tenant of another shard stays, and a worker of such a tenant can still
// subscribe, while a worker of a tenant of the shard cannot. The end of a
// term of Meta detaches every worker.
func TestTheEndOfATermDetachesOnlyTheWorkersOfItsShard(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := streamNode(t, clock.NewVirtual(clock.Real{}), nil)
		def := tenantStream()
		def.ID = createStream(t, n, "jobs", *def)
		createConsumer(t, n, "w", def, "jobs", consumerDef())
		a, b := otherShardTenants(t)
		subscribe := func(tn tenant.Key) *delivery.Worker {
			t.Helper()
			w, err := n.Delivery().Subscribe(t.Context(), "w", tn, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(w.Close)
			return w
		}
		onA, onB, all := subscribe(testTenant(t, a)), subscribe(testTenant(t, b)), subscribe(tenant.Key{})
		n.endTerm(shardOf(n, a))
		for _, c := range []struct {
			name   string
			w      *delivery.Worker
			closed bool
		}{{"the tenant of the shard", onA, true}, {"the tenant of another shard", onB, false}, {"every tenant", all, true}} {
			if _, closed := queued(n, c.w); closed != c.closed {
				t.Errorf("after the end of the term of the shard of %s, the worker of %s is closed: %t, want %t", a, c.name, closed, c.closed)
			}
		}
		if _, err := n.Delivery().Subscribe(t.Context(), "w", testTenant(t, a), 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {})); !hasReasonOf(err, reasons.LeaderUnavailable) {
			t.Errorf("a Subscribe of the tenant of the shard without a term = %v, want LEADER_UNAVAILABLE", err)
		}
		subscribe(testTenant(t, b))
		n.endTerm(n.meta)
		if _, closed := queued(n, onB); !closed {
			t.Error("after the end of the term of Meta, the worker of the tenant of another shard is open")
		}
	})
}
