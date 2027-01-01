package adjudicator

import (
	"context"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

type kvReadCountState struct {
	commitrequest.StateRead
	reads *uint64
}

func (r kvReadCountState) Get(key []byte) (opt.Val[[]byte], error) {
	*r.reads++
	return r.StateRead.Get(key)
}

func (r kvReadCountState) Scan(lower, upper []byte, limit int) ([]commitrequest.KeyValue, error) {
	kvs, err := r.StateRead.Scan(lower, upper, limit)
	*r.reads += uint64(len(kvs))
	return kvs, err
}

func countKVReads(e *consumerEnv, fn func()) uint64 {
	prev := e.a.readState
	var reads uint64
	e.a.readState = func(ctx context.Context, from logentry.LSN) (commitrequest.StateRead, error) {
		r, err := prev(ctx, from)
		if err != nil {
			return nil, err
		}
		return kvReadCountState{StateRead: r, reads: &reads}, nil
	}
	defer func() { e.a.readState = prev }()
	fn()
	return reads
}

func seedStreamEventsForBackfill(t *testing.T, e *consumerEnv, sid logentry.StreamID, tenant string, n int) {
	t.Helper()
	tn := keyspace.ForTenant(testTenantType, tenant)
	e.cs.mu.Lock()
	e.cs.applyLocked()
	var totalBytes uint64
	at := ids.EpochMicrosOf(t0)
	for i := range n {
		seq := ids.StreamSeq(i + 1)
		pos := ids.StreamPos(i)
		size := uint32(16)
		totalBytes += uint64(size)
		var id [16]byte
		id[12] = byte(seq >> 24)
		id[13] = byte(seq >> 16)
		id[14] = byte(seq >> 8)
		id[15] = byte(seq)
		vk, err := streamkey.StreamByVisibleAtKey(sid, tn, ids.Stamp(int64(at)+int64(i)), at+ids.EpochMicros(i), seq)
		if err != nil {
			e.cs.mu.Unlock()
			t.Fatal(err)
		}
		vv := streamkey.EncodeStreamByVisibleAtValue(streamkey.StreamByVisibleAtValue{
			StreamEventRef: streamkey.StreamEventRef{Pos: pos, Size: size},
			EmittedAt:      at,
			EventID:        id,
		})
		e.cs.put(string(vk), vv)
	}
	tstatsKey, err := streamkey.StreamTenantStatsKey(sid, tn)
	if err != nil {
		e.cs.mu.Unlock()
		t.Fatal(err)
	}
	e.cs.put(string(tstatsKey), streamkey.EncodeStreamTenantStats(streamkey.StreamTenantStats{
		VisibleCount: uint64(n),
		VisibleBytes: totalBytes,
	}))
	e.cs.put(string(streamkey.StreamShardStatsKey(sid)), streamkey.EncodeStreamShardStats(streamkey.StreamShardStats{
		NextSeq:      ids.StreamSeq(n + 1),
		VisibleCount: uint64(n),
		VisibleBytes: totalBytes,
	}))
	e.cs.mu.Unlock()
	e.a.streams.cache.Reset(e.j.last)
}

func TestBackfillStepFlatInVisibleEvents(t *testing.T) {
	sizes := workmeter.Sizes{Small: 2000, Large: 20000}
	workmeter.Check(t, "single backfill step KV reads", sizes, workmeter.Flat{Slack: 4}, func(n int) uint64 {
		c := testConsumer(10, 1)
		c.Start = ConsumerStartEarliest
		e := newConsumerEnv(newTestSet().add(c))
		seedStreamEventsForBackfill(t, e, 1, "t1", n)

		var ans Answer
		reads := countKVReads(e, func() {
			ans = e.mustCommit(t, commitrequest.ConsumerBackfill{Stream: 1, Consumer: c.ID})
		})
		if !ans.More {
			t.Fatalf("single backfill step on %d visible events finished without More=true", n)
		}
		st := e.checkConsumer(t, c)
		if st.meta.BackfillDone {
			t.Fatalf("single backfill step on %d visible events set BackfillDone=true", n)
		}
		if got := len(st.tenantOf(t, "t1").pending); got != commitrequest.MaxBackfilledEvents() {
			t.Fatalf("single backfill step on %d events added %d pending, want %d", n, got, commitrequest.MaxBackfilledEvents())
		}
		return reads
	})
}

func TestBackfillDrainsAllSeededEvents(t *testing.T) {
	for _, n := range []int{2000, 20000} {
		t.Run("n="+keyCountLabel(n), func(t *testing.T) {
			c := testConsumer(10, 1)
			c.Start = ConsumerStartEarliest
			e := newConsumerEnv(newTestSet().add(c))
			seedStreamEventsForBackfill(t, e, 1, "t1", n)
			e.backfillAll(t, c)
			st := e.checkConsumer(t, c)
			if !st.meta.BackfillDone {
				t.Fatalf("after backfillAll on %d events, BackfillDone=false", n)
			}
			if got := len(st.tenantOf(t, "t1").pending); got != n {
				t.Fatalf("after backfillAll on %d events, pending=%d, want %d", n, got, n)
			}
		})
	}
}

func keyCountLabel(n int) string {
	switch n {
	case 2000:
		return "2000"
	case 20000:
		return "20000"
	default:
		return "other"
	}
}
