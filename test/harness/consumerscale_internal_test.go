//go:build osmiatest

package harness

import (
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/storage/kv"
)

// TestAScaleNodeRunsNoBackgroundWorkWhileTimePasses checks what the scale
// measures rely on when they read a node: the node runs its background work
// only when the measure asks for it. Two flushes leave the storage engine of
// a shard a merge of level 0 that waits for its pace. After the pass, the
// node is quiet, and an hour passes on the clock of the operating system in
// the bubble. No step of the storage engine runs then, and the data
// directory keeps its bytes. A step that ran there could run while a
// measure reads the live heap or the data directory.
func TestAScaleNodeRunsNoBackgroundWorkWhileTimePasses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		s, closeNode, err := openScaleNode(t.Context(), dir, "CREATE STREAM st (retention = 'WORKQUEUE')", "CREATE CONSUMER c ON st")
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := closeNode(); err != nil {
				t.Error(err)
			}
		}()
		for range 2 {
			if err := s.emit(scaleTenant("disk", 0), "st", diskEvents, diskPayload, ""); err != nil {
				t.Fatal(err)
			}
			if err := s.flush(); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.pass(); err != nil {
			t.Fatal(err)
		}
		if runs := level0Runs(t, s); runs < 2 {
			t.Fatalf("after two flushes, the storage engines of the node have at most %d runs in level 0, want a shard with 2 that waits for the merge", runs)
		}
		var steps atomic.Int64
		kv.SetStepHook(func(kind string) {
			if kind != "" {
				steps.Add(1)
			}
		})
		defer kv.SetStepHook(nil)
		before, err := dirBytes(dir)
		if err != nil {
			t.Fatal(err)
		}
		<-clock.NewElapsedTimer(time.Hour).C()
		synctest.Wait()
		after, err := dirBytes(dir)
		if err != nil {
			t.Fatal(err)
		}
		if n := steps.Load(); n != 0 {
			t.Errorf("%d steps of the storage engine ran while an hour passed on the clock of the operating system after the node was quiet", n)
		}
		if after != before {
			t.Errorf("the data directory changed from %d to %d bytes while an hour passed on the clock of the operating system after the node was quiet", before, after)
		}
	})
}

// level0Runs returns the most runs in level 0 of the storage engine of a
// shard of s.
func level0Runs(t *testing.T, s *scaleNode) int {
	t.Helper()
	most := 0
	for _, m := range s.n.Machines() {
		tables, _ := m.Layers()
		st, err := tables.Stats()
		if err != nil {
			t.Fatal(err)
		}
		most = max(most, st.Level0Runs)
	}
	return most
}

// TestAScaleNodeAppliesTheRequestsOfAMeasureOneAtATime checks that the
// requests of a measure reach the State Machines of the node one at a time:
// each request returns after the node applied its entries. So the order of
// the requests, and not the order of the applies of the shards, decides
// where a checkpoint by the amount of the log cuts each shard, and what runs
// of level 0 the shards hold when a measure reads the data directory. An
// apply that ends alone waits until
// a second passes in the bubble, which happens only when the request that
// waits for the apply blocks. An apply that ends while another waits is the
// apply of a request that the measure sent before the node applied the
// request before it, and the apply that waits goes on.
func TestAScaleNodeAppliesTheRequestsOfAMeasureOneAtATime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, closeNode, err := openScaleNode(t.Context(), t.TempDir(), "CREATE STREAM st (retention = 'WORKQUEUE')", "CREATE CONSUMER c ON st (max_inflight_per_tenant = 1000)")
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := closeNode(); err != nil {
				t.Error(err)
			}
		}()
		tenants := []string{"", scaleTenant("disk", 0)}
		emit := func() {
			t.Helper()
			for _, tn := range tenants {
				if err := s.emit(tn, "st", 3, diskPayload, ""); err != nil {
					t.Fatal(err)
				}
			}
		}
		emit()
		ds, err := s.take("c", 3*len(tenants))
		if err != nil {
			t.Fatal(err)
		}
		if err := s.pass(); err != nil {
			t.Fatal(err)
		}
		var (
			mu       sync.Mutex
			waiting  chan struct{}
			overlaps int
		)
		s.n.SetAfterApply(func(logentry.LSN) {
			mu.Lock()
			if waiting != nil {
				overlaps++
				close(waiting)
				waiting = nil
				mu.Unlock()
				return
			}
			ch := make(chan struct{})
			waiting = ch
			mu.Unlock()
			//testcheck:allow the two cases are never ready at once: the clock of the bubble moves only when every goroutine of the bubble is durably blocked, and the goroutine that closes ch is not
			select {
			case <-ch:
			case <-clock.NewElapsedTimer(time.Second).C():
				mu.Lock()
				if waiting == ch {
					waiting = nil
				}
				mu.Unlock()
			}
		})
		defer s.n.SetAfterApply(nil)
		emit()
		if err := s.settle(ds, func(node.Delivered) node.SettleKind { return node.SettleAck }); err != nil {
			t.Fatal(err)
		}
		// The pass waits until the node applied every entry, so that no
		// apply waits when the node closes.
		if err := s.pass(); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		defer mu.Unlock()
		if overlaps != 0 {
			t.Errorf("the node applied the entries of a request of the measure %d times before it applied the request before", overlaps)
		}
	})
}
