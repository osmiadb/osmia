//go:build osmiatest

package node

import (
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/node/internal/colbuild"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// TestASnapshotInstallsWhileAStepBuilds holds a seal of a shard after it
// built its files, with its View open, and installs a snapshot of another
// node into the shard meanwhile: the install waits for the turn of the
// Columnar Store of the shard, the seal installs nothing, as the snapshot
// came after its View, and then the install ends.
func TestASnapshotInstallsWhileAStepBuilds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src, dst := openColNode(t), openColNode(t)
		tns, shards := dst.tenants(1, true)
		tn, id := tns[0], shards[0].id
		src.insert(tn, 0, 30)
		src.insert(tn, 30, 60)
		src.insert(tn, 60, 90)
		dst.insert(tn, 0, 100)
		snap, err := shardApplier{n: src.n, sh: src.n.byID[id]}.TakeSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := snap.Close(); err != nil {
				t.Error(err)
			}
		}()
		sh := dst.n.byID[id]
		if snap.LSN() <= sh.machine.AppliedLSN() {
			t.Fatalf("the snapshot is at LSN %d, and the shard applied up to LSN %d", snap.LSN(), sh.machine.AppliedLSN())
		}
		built, proceed := make(chan struct{}), make(chan struct{})
		hook := func(ids.ShardID) {
			close(built)
			<-proceed
		}
		dst.n.columnar.SetAfterBuildHook(hook)
		workers := testworkers.Start(2, func(i int) error {
			if i == 0 {
				if _, err := dst.vc.Advance(colbuild.PassInterval); err != nil {
					return err
				}
				dst.n.columnar.Wake()
				dst.n.o.Executor.RunUntilQuiet()
				return nil
			}
			<-built
			return shardApplier{n: dst.n, sh: sh}.InstallSnapshot(snap)
		})
		// The seal waits with its View open, and the install waits for the
		// turn.
		synctest.Wait()
		close(proceed)
		if err := workers.Wait(); err != nil {
			t.Fatal(err)
		}
		dst.n.columnar.SetAfterBuildHook(nil)
		if got := sh.machine.AppliedLSN(); got != snap.LSN() {
			t.Fatalf("after the install the shard is at LSN %d, want %d", got, snap.LSN())
		}
		if ps := parts(sh); len(ps) != 0 {
			t.Fatalf("after the install the shard has the files %v of a seal of the state before it", ps)
		}
	})
}

// beforeViewOnce makes the first step of the Columnar Store on the shard sh
// that chose its work run fn before it opens the View of its build. The
// channel that it returns gets the error of fn once fn ran.
func (c *colNode) beforeViewOnce(sh *shardUnit, fn func() error) chan error {
	done := make(chan error, 1)
	var ran atomic.Bool
	hook := func(at ids.ShardID) {
		if at == sh.id && ran.CompareAndSwap(false, true) {
			done <- fn()
		}
	}
	c.n.columnar.SetBeforeViewHook(hook)
	c.t.Cleanup(func() { c.n.columnar.SetBeforeViewHook(nil) })
	return done
}

// ranHook fails the test when the hook of done did not run, or failed.
func (c *colNode) ranHook(done chan error) {
	c.t.Helper()
	if len(done) == 0 {
		c.t.Fatal("no step of the Columnar Store ran the hook")
	}
	if err := <-done; err != nil {
		c.t.Fatal(err)
	}
}

// TestARewriteAfterADropTableIsStale drops a table after a step chose to
// rewrite a file of it, before the step opens its View: the rewrite is
// stale and does nothing, and the node does not stop.
func TestARewriteAfterADropTableIsStale(t *testing.T) {
	c := openColNode(t)
	tns, shards := c.tenants(1, true)
	tn, sh := tns[0], shards[0]
	c.insert(tn, 0, 100)
	c.run()
	if ps := parts(sh); len(ps) != 1 {
		t.Fatalf("the shard has the files %v, want one", ps)
	}
	done := c.beforeViewOnce(sh, func() error {
		if err := ddlOn(c.t.Context(), c.p, "DROP TABLE facts"); err != nil {
			return err
		}
		return c.syncCatalog()
	})
	c.exec(tn, "UPDATE facts SET v = v + 1 WHERE id < 30")
	c.run()
	c.ranHook(done)
	if ps := parts(sh); len(ps) != 0 {
		t.Fatalf("after the drop the shard has the files %v, want none", ps)
	}
}

// TestASealReadsTheTableFromItsOwnView adds a column to a table, and
// inserts a row with a value of it, after a step chose to seal the table
// and before the step opens its View: the seal reads the definition of the
// table from its View, copies the new row too, and the node does not stop.
func TestASealReadsTheTableFromItsOwnView(t *testing.T) {
	c := openColNode(t)
	tns, shards := c.tenants(1, true)
	tn, sh := tns[0], shards[0]
	done := c.beforeViewOnce(sh, func() error {
		if err := ddlOn(c.t.Context(), c.p, "ALTER TABLE facts ADD COLUMN w Nullable(INT64)"); err != nil {
			return err
		}
		if err := c.syncCatalog(); err != nil {
			return err
		}
		return execOn(c.t.Context(), c.p, tn, "INSERT INTO facts (id, v, s, d, ts, w) VALUES (1000, 1, 'w', 1.25, TIMESTAMP '2026-01-01T00:00:00Z', 7)")
	})
	c.insert(tn, 0, 100)
	c.run()
	c.ranHook(done)
	ps := parts(sh)
	if len(ps) != 1 || ps[0].Meta.GetRowCount() != 101 {
		t.Fatalf("the shard has the files %v, want one file of the 101 rows", ps)
	}
	c.checkSummary("after the seal", sh)
}
