package node

import (
	"context"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

func TestNodeCommitHistoryPoolCapAt128MiB(t *testing.T) {
	const (
		memBudget = int64(128 << 20)
		wantCap   = int64(16 << 20)
	)
	h, _, codes := testHalter()
	ex := backgroundtest.New(t, clock.Real{})
	n, err := Open(Options{
		FS:           vfs.NewMem(),
		Dir:          "mem",
		Clock:        clock.Real{},
		Executor:     ex,
		Stop:         h.Stop,
		MemoryBudget: memBudget,
	})
	if err != nil {
		t.Fatal(err)
	}
	gotCap, ok := n.histPool.Limit().Get()
	if !ok || gotCap != wantCap {
		_ = n.Close(context.Background(), false)
		t.Fatalf("histPool.Limit() = (%d, %t), want (%d, true)", gotCap, ok, wantCap)
	}

	makeRange := func(tag byte, size int) []commitrequest.Range {
		lo := make([]byte, 8)
		lo[0] = tag
		hi := make([]byte, size)
		hi[0] = tag
		hi[len(hi)-1] = 1
		return []commitrequest.Range{{Lower: lo, Upper: hi}}
	}

	// Add small entries to quiet shards and ref, then exceed the 16 MiB node
	// history cap with one heavy shard.
	for i := 1; i < len(n.shards); i++ {
		n.shards[i].history.Add(1, makeRange('\x01', 16<<10))
	}
	before := n.histPool.Used()
	n.ref.History().Add(1, makeRange('\x01', 16<<10))
	if got := n.histPool.Used(); got <= before || n.memory.Reserved() != got {
		_ = n.Close(context.Background(), false)
		t.Fatalf("after a RefKV write: histPool.Used() = %d (before %d), memory.Reserved() = %d, want a charged increase", got, before, n.memory.Reserved())
	}

	heavy := n.shards[0].history
	heavy.RecordPending(logentry.NewTicket(1, 1), makeRange('\x02', int(wantCap)+(2<<20)))

	if got := n.histPool.Used(); got > wantCap {
		_ = n.Close(context.Background(), false)
		t.Fatalf("histPool.Used() = %d > cap %d", got, wantCap)
	}
	if got := n.memory.Reserved(); got != n.histPool.Used() {
		_ = n.Close(context.Background(), false)
		t.Fatalf("memory.Reserved() = %d != histPool.Used() = %d", got, n.histPool.Used())
	}
	if err := n.histPool.CheckInvariants(); err != nil {
		_ = n.Close(context.Background(), false)
		t.Fatal(err)
	}
	if r, _, abort := heavy.CheckConflict(0, 0, []commitrequest.Range{commitrequest.Point([]byte("\x01z"))}); !abort || r != commitrequest.HistoryLimit {
		_ = n.Close(context.Background(), false)
		t.Fatalf("heavy shard CheckConflict(0) = (%v, %t), want HistoryLimit", r, abort)
	}
	for i := 1; i < len(n.shards); i++ {
		if _, _, abort := n.shards[i].history.CheckConflict(0, 0, []commitrequest.Range{commitrequest.Point([]byte("\x01z"))}); abort {
			_ = n.Close(context.Background(), false)
			t.Fatalf("quiet shard %s was evicted", n.shards[i].id)
		}
	}
	if _, _, abort := n.ref.History().CheckConflict(0, 0, []commitrequest.Range{commitrequest.Point([]byte("\x01z"))}); abort {
		_ = n.Close(context.Background(), false)
		t.Fatal("quiet RefKV history was evicted")
	}

	// The node cap, not only the shard cap of 128 MiB, evicts RefKV.
	n.ref.History().RecordPending(logentry.NewTicket(1, 2), makeRange('\x03', int(wantCap)+(2<<20)))
	if got := n.histPool.Used(); got > wantCap || n.memory.Reserved() != got {
		_ = n.Close(context.Background(), false)
		t.Fatalf("after a large RefKV write: histPool.Used() = %d, memory.Reserved() = %d, want equal and <= %d", got, n.memory.Reserved(), wantCap)
	}
	if r, _, abort := n.ref.History().CheckConflict(0, 0, []commitrequest.Range{commitrequest.Point([]byte("\x01z"))}); !abort || r != commitrequest.HistoryLimit {
		_ = n.Close(context.Background(), false)
		t.Fatalf("large RefKV CheckConflict(0) = (%v, %t), want HistoryLimit", r, abort)
	}
	for i := 1; i < len(n.shards); i++ {
		if _, _, abort := n.shards[i].history.CheckConflict(0, 0, []commitrequest.Range{commitrequest.Point([]byte("\x01z"))}); abort {
			_ = n.Close(context.Background(), false)
			t.Fatalf("quiet shard %s was evicted by RefKV", n.shards[i].id)
		}
	}
	if err := n.histPool.CheckInvariants(); err != nil {
		_ = n.Close(context.Background(), false)
		t.Fatal(err)
	}

	if err := n.Close(context.Background(), false); err != nil {
		t.Fatal(err)
	}
	if got := n.memory.Reserved(); got != 0 {
		t.Fatalf("memory.Reserved() after Close = %d, want 0", got)
	}
	if len(*codes) != 0 {
		t.Fatalf("unexpected halt codes: %v", *codes)
	}
}
