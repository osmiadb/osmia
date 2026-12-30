//go:build osmiatest

package node

import (
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// The drop of a Stream deletes the keys of its events and of its counts,
// and its positions, on every Data Shard, through the diff of the catalogs.
func TestTheDropOfAStreamDeletesItsStateOnEveryDataShardViaDiff(t *testing.T) {
	checkDropOfAStreamDeletesItsState(t, func(n *Node) {
		// The deltas are gone, so the sync reads the diff of the catalogs.
		n.syncer.DropDeltas(1 << 40)
	})
}

// A pass of the transitions makes the scheduled events whose visible_at came
// visible on every Data Shard, and writes no entry before their time or once
// they are visible. The time of the next transition of a shard is the time
// of its next scheduled event, and a snapshot after it wakes the pass. The
// clock of the node jumps and makes no timers, as in
// TestASnapshotAfterTheNextExpiryWakesThePass, so the node runs on the
// executor in the free mode that Open makes, as there.
func TestThePassMakesTheDueScheduledEventsVisible(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		n := leadNode(t, Options{InMemory: true, Clock: struct{ clock.Clock }{clk}})
		def := catalog.Stream{OnFull: catalog.OnFullReject}
		id := createStream(t, n, "s", def)
		due := clk.WallNow().Time().Add(5 * time.Second)
		emitScheduled(t, n, id, def, "", 3, due)
		emitScheduled(t, n, id, def, "tenant-a", 2, due.Add(time.Second))
		if err := n.AdvanceTransitions(t.Context(), clk.WallNow().Time()); err != nil {
			t.Fatal(err)
		}
		if got, want := n.streamUpkeep.NextTransition(n.global.id), opt.Some(ids.EpochMicros(due.UnixMicro())); got != want {
			t.Fatalf("the next transition of the Global Shard is at %v, want the visible_at %v", got, want)
		}
		before := committed(n)
		// As in TestASnapshotAfterTheNextExpiryWakesThePass, the goroutine
		// of the timers waits before the clock jumps.
		synctest.Wait()
		if _, err := clk.Advance(5 * time.Second); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if visibleOn(t, n, id, "", 1) {
			t.Fatal("the event is visible before a pass ran")
		}
		v, err := expiringViews{stateViews: stateViews{n.global.machine.Views()}, wake: func() { n.streamUpkeep.WakeIfDue(n.global.id) }}.View()
		if err != nil {
			t.Fatal(err)
		}
		if err := v.Close(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		for seq := uint64(1); seq <= 3; seq++ {
			if !visibleOn(t, n, id, "", seq) {
				t.Errorf("after the snapshot woke the pass, the event %d of no tenant is not visible", seq)
			}
		}
		if visibleOn(t, n, id, "tenant-a", 1) {
			t.Error("the event of tenant-a is visible before its visible_at")
		}
		if _, err := clk.Advance(time.Second); err != nil {
			t.Fatal(err)
		}
		if err := n.AdvanceTransitions(t.Context(), clk.WallNow().Time()); err != nil {
			t.Fatal(err)
		}
		if !visibleOn(t, n, id, "tenant-a", 1) || !visibleOn(t, n, id, "tenant-a", 2) {
			t.Error("after AdvanceTransitions, the events of tenant-a are not visible")
		}
		if got := readStream(t, shardOf(n, "tenant-a"), id).stats; got.ScheduledCount != 0 || got.VisibleCount != 2 {
			t.Errorf("the shard of tenant-a has the counts %+v, want 2 visible events", got)
		}
		after := committed(n)
		if fmt.Sprint(after) == fmt.Sprint(before) {
			t.Fatal("the promotions wrote no entry")
		}
		if err := n.AdvanceTransitions(t.Context(), clk.WallNow().Time()); err != nil {
			t.Fatal(err)
		}
		if got := committed(n); fmt.Sprint(got) != fmt.Sprint(after) {
			t.Errorf("a pass with no due event wrote entries: the shards are at %v, and were at %v", got, after)
		}
		if got := n.streamUpkeep.NextTransition(n.global.id); got.IsSome() {
			t.Errorf("the next transition of the Global Shard is at %v, want none", got)
		}
	})
}
