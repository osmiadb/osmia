//go:build osmiatest

package harness

import (
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/environment/clock"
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
		s, closeNode, err := openScaleNode(t.Context(), dir, 0, workload.CreateTenantType, "CREATE STREAM st "+workload.LoadEventColumns, "CREATE CONSUMER c ON st")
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
		before, _, _, err := dirDiskBytes(dir)
		if err != nil {
			t.Fatal(err)
		}
		<-clock.NewElapsedTimer(time.Hour).C()
		synctest.Wait()
		after, _, _, err := dirDiskBytes(dir)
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
