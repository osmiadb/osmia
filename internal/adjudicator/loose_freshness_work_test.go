package adjudicator

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

// snapshotStateRead is an immutable copy of a chunkStore state view taken
// before releasing chunkStore.mu so an interleaved commit can run without
// deadlocking.
type snapshotStateRead struct {
	at     logentry.LSN
	chunks map[string][]byte
	keys   []string
}

func (r *snapshotStateRead) LSN() logentry.LSN { return r.at }

func (r *snapshotStateRead) Get(key []byte) (opt.Val[[]byte], error) {
	return valueAt(r.chunks, key), nil
}

func (r *snapshotStateRead) Scan(lower, upper []byte, limit int) ([]commitrequest.KeyValue, error) {
	out := []commitrequest.KeyValue{}
	i, _ := slices.BinarySearch(r.keys, string(lower))
	for ; i < len(r.keys) && r.keys[i] < string(upper) && len(out) < limit; i++ {
		out = append(out, commitrequest.KeyValue{Key: []byte(r.keys[i]), Value: bytes.Clone(r.chunks[r.keys[i]])})
	}
	return out, nil
}

func (r *snapshotStateRead) Close() error { return nil }

type interleaveReads struct {
	cs        *chunkStore
	remaining int
	inCommit  bool
	outer     int
	commits   int
	commitFn  func() error
}

func (ir *interleaveReads) readState(ctx context.Context, from logentry.LSN) (commitrequest.StateRead, error) {
	if ir.inCommit {
		return ir.cs.readState(ctx, from)
	}
	ir.outer++
	view, err := ir.cs.readState(ctx, from)
	if err != nil {
		return nil, err
	}
	at := view.LSN()
	chunks := maps.Clone(ir.cs.chunks)
	keys := slices.Clone(ir.cs.keys)
	if err := view.Close(); err != nil {
		return nil, err
	}
	if ir.remaining > 0 {
		ir.remaining--
		ir.inCommit = true
		err = ir.commitFn()
		ir.inCommit = false
		if err != nil {
			return nil, err
		}
		ir.commits++
	}
	return &snapshotStateRead{at: at, chunks: chunks, keys: keys}, nil
}

func setupActiveConsumerWork(t *testing.T, fillPool func(*consumerEnv)) (*consumerEnv, Consumer) {
	t.Helper()
	c := testConsumer(1, 1)
	e := newConsumerEnv(newTestSet().add(c))
	// Emit two keyed events on t1 (same ordering key) plus one on t2, then
	// initialize the consumer.
	e.mustCommit(t, e.event(1, "t1", "k1"), e.event(1, "t1", "k1"), e.event(1, "t2", ""))
	ans, err := e.commitOps(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: 10})
	if err != nil || ans.Kind != Committed || len(ans.Deliveries) != 0 || !ans.More {
		t.Fatalf("init ConsumerDeliver = (%+v, %v), want Committed with 0 deliveries and More=true", ans, err)
	}
	if fillPool != nil {
		fillPool(e)
	}
	// Deliver two events (one from t1, one from t2) with Max=2 to warm
	// ConsumerShardMeta, StreamShardSchedSpan, and waitDue, and leave t1 with
	// a non-empty skip cursor (so the measured deliver reads t1's Pending
	// sub-span via WantLoose).
	ans, err = e.commitOps(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: 2})
	if err != nil || ans.Kind != Committed || len(ans.Deliveries) != 2 {
		t.Fatalf("warm ConsumerDeliver = (%+v, %v), want Committed with 2 deliveries", ans, err)
	}
	// Emit an unkeyed event on t1 and an event on t2 for the measured deliver.
	e.mustCommit(t, e.event(1, "t1", ""), e.event(1, "t2", ""))
	return e, c
}

func runActiveConsumerInterleaved(t *testing.T, e *consumerEnv, c Consumer, n int) uint64 {
	t.Helper()
	ir := &interleaveReads{
		cs:        e.cs,
		remaining: n,
		commitFn: func() error {
			_, err := e.commitOps(t, e.emit(99, "other", 10, commitrequest.StreamLimits{}))
			return err
		},
	}
	orig := e.a.readState
	e.a.readState = ir.readState
	defer func() { e.a.readState = orig }()
	ans, err := e.commitOps(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: 10})
	if err != nil || ans.Kind != Committed || len(ans.Deliveries) != 2 || ans.More {
		t.Fatalf("n=%d active ConsumerDeliver = (%+v, %v), want Committed with 2 deliveries and More=false", n, ans, err)
	}
	if ir.outer != 1 || ir.commits != 1 {
		t.Fatalf("n=%d active ConsumerDeliver: outer=%d commits=%d, want 1 and 1", n, ir.outer, ir.commits)
	}
	return uint64(ir.outer)
}

func TestWorkLooseFreshnessOutboxAck(t *testing.T) {
	sizes := workmeter.Sizes{Small: 30, Large: 300}
	workmeter.Check(t, "OutboxAck outer reads", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
		snd, rcv := newOutboxEnv("shard_1", 0), newOutboxEnv("shard_2", 0)
		em := snd.must(t, acme, time.Time{}, snd.emitTo(shopT, outboxTarget, 100))
		g := outboxkey.OutboxGroup{Src: acme, Dst: shopT, Target: outboxTarget}
		d := deliverOf(t, snd, g, 10, commitrequest.StreamLimits{})
		got := rcv.must(t, global, em.CommitStamp.Time().Add(time.Microsecond), d)
		ack := ackOf(d, got)
		ir := &interleaveReads{
			cs:        snd.cs,
			remaining: n,
			commitFn: func() error {
				_, err := snd.commitOps(t, snd.emit(99, "other", 10, commitrequest.StreamLimits{}))
				return err
			},
		}
		orig := snd.a.readState
		snd.a.readState = ir.readState
		defer func() { snd.a.readState = orig }()
		ans, err := snd.do(t, acme, got.CommitStamp.Time().Add(time.Microsecond), ack)
		if err != nil || ans.Kind != Committed {
			t.Fatalf("n=%d OutboxAck = (%+v, %v), want Committed", n, ans, err)
		}
		if held := checkOutbox(t, snd.state()); len(held) != 0 {
			t.Fatalf("n=%d OutboxAck left %+v in outbox, want empty", n, held)
		}
		if ir.outer != 1 || ir.commits != 1 {
			t.Fatalf("n=%d OutboxAck: outer=%d commits=%d, want 1 and 1", n, ir.outer, ir.commits)
		}
		return uint64(ir.outer)
	})
}

func TestWorkLooseFreshnessNewConsumerDeliver(t *testing.T) {
	sizes := workmeter.Sizes{Small: 200, Large: 2000}
	workmeter.Check(t, "new ConsumerDeliver outer reads", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
		c := testConsumer(1, 1)
		e := newConsumerEnv(newTestSet().add(c))
		e.mustCommit(t, e.event(1, "t1", ""))
		ir := &interleaveReads{
			cs:        e.cs,
			remaining: n,
			commitFn: func() error {
				_, err := e.commitOps(t, e.emit(99, "other", 10, commitrequest.StreamLimits{}))
				return err
			},
		}
		orig := e.a.readState
		e.a.readState = ir.readState
		defer func() { e.a.readState = orig }()
		ans, err := e.commitOps(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: 10})
		if err != nil || ans.Kind != Committed || len(ans.Deliveries) != 0 || !ans.More {
			t.Fatalf("n=%d new ConsumerDeliver = (%+v, %v), want Committed with 0 deliveries and More=true", n, ans, err)
		}
		if ir.outer != 1 || ir.commits != 1 {
			t.Fatalf("n=%d new ConsumerDeliver: outer=%d commits=%d, want 1 and 1", n, ir.outer, ir.commits)
		}
		return uint64(ir.outer)
	})
}

func TestWorkLooseFreshnessActiveConsumerDeliver(t *testing.T) {
	sizes := workmeter.Sizes{Small: 50, Large: 500}
	workmeter.Check(t, "active ConsumerDeliver outer reads", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
		e, c := setupActiveConsumerWork(t, nil)
		return runActiveConsumerInterleaved(t, e, c, n)
	})
}

func TestWorkLooseFreshnessUnderPoolPressure(t *testing.T) {
	sizes := workmeter.Sizes{Small: 50, Large: 500}
	workmeter.Check(t, "pool-pressure ConsumerDeliver outer reads", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
		var accts []*memlimit.Account
		defer func() {
			for _, acct := range accts {
				acct.Close()
			}
		}()
		e, c := setupActiveConsumerWork(t, func(e *consumerEnv) {
			b := memlimit.NewBudget(64 << 20)
			pool := b.Caches()
			acct := b.Account(memlimit.AdjudicatorCaches)
			accts = append(accts, acct)
			for range 30 {
				accts = append(accts, b.Account(memlimit.AdjudicatorCaches))
			}
			filler := b.Account(memlimit.AdjudicatorCaches)
			accts = append(accts, filler)
			filler.Add(pool.Limit())
			e.a.streams.cache.Share(pool, acct, func(logentry.LSN) bool { return true })
			for i := range 40 {
				ops := make([]commitrequest.StreamOp, 50)
				for j := range ops {
					ops[j] = e.emit(logentry.StreamID(100+i), fmt.Sprintf("fill-%02d-%02d", i, j), 200, commitrequest.StreamLimits{})
				}
				e.mustCommit(t, ops...)
			}
		})
		return runActiveConsumerInterleaved(t, e, c, n)
	})
}
