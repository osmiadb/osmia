//go:build !osmiatest && !race

package node

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// TestWALGateFull192MiBEnforcesCapWithInserts verifies the release 64 MiB
// checkpoint start threshold and 192 MiB WAL cap using inline INSERT rows
// (below the 16 KiB large-value threshold) while the checkpoint turn is held.
func TestWALGateFull192MiBEnforcesCapWithInserts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			startAmount = 64 << 20
			walCap      = 3 * startAmount // 192 MiB
			bodySize    = 10 << 10        // < 16 KiB so values remain inline
			rowsPerTx   = 100             // ~1 MiB per batch
		)
		h, _, codes := testHalter()
		n, err := Open(withExecutor(t, Options{
			FS:               vfs.NewMem(),
			Dir:              "data",
			Clock:            clock.NewVirtual(clock.Real{}),
			Stop:             h.Stop,
			CheckpointAmount: startAmount,
			SegmentSize:      64 << 20,
		}))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		lead, err := n.Lead(t.Context())
		if err != nil {
			t.Fatalf("Lead: %v", err)
		}
		releaseTurn := n.checkpointer.Acquire()
		released := false
		endHold := func() {
			if !released {
				released = true
				releaseTurn()
			}
		}
		defer func() {
			endHold()
			if err := n.Close(context.Background(), false); err != nil {
				t.Errorf("Close: %v", err)
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected halt codes: %v", *codes)
			}
		}()

		if _, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{{
			SQL: "CREATE TABLE big_gate (id INT64, body STRING, PRIMARY KEY (id))",
		}}, nil, nil); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}

		body := strings.Repeat("b", bodySize)
		var nextID int64
		insertBatch := func() error {
			steps := make([]queryprocessor.Step, rowsPerTx)
			for i := range steps {
				nextID++
				steps[i] = queryprocessor.Step{
					SQL:    "INSERT INTO big_gate (id, body) VALUES ($p1, $p2)",
					Params: paramsOf(types.Int64Value(nextID), types.StringValue(body)),
				}
			}
			_, err := executeTx(lead, t.Context(), tenant.Key{}, steps, nil, nil)
			return err
		}

		var reachedCap atomic.Bool
		var maxPending int64
		for range 250 {
			p := n.checkpointer.Pending()
			if p > maxPending {
				maxPending = p
			}
			if p >= walCap {
				reachedCap.Store(true)
				break
			}
			if err := insertBatch(); err != nil {
				t.Fatalf("insert batch at pending=%d: %v", p, err)
			}
		}
		if !reachedCap.Load() {
			t.Fatalf("failed to reach 192 MiB cap; maxPending = %d", maxPending)
		}
		// One accepted batch past < 192 MiB may overshoot by at most 1 entry
		// (~1 MiB plus encoding overhead).
		oneEntryBound := int64(rowsPerTx)*(bodySize+256) + gate.EntryBytes(nil)
		if got := n.checkpointer.Pending(); got > walCap+oneEntryBound {
			t.Fatalf("pending WAL %d exceeded 192 MiB + 1 entry bound (%d)", got, walCap+oneEntryBound)
		}

		blockedDone := make(chan error, 1)
		w := testworkers.Start(1, func(int) error {
			blockedDone <- insertBatch()
			return nil
		})
		synctest.Wait()
		if len(blockedDone) != 0 {
			t.Fatalf("INSERT batch did not block at 192 MiB cap: %v", <-blockedDone)
		}

		endHold()
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		if err := <-blockedDone; err != nil {
			t.Fatalf("blocked INSERT after checkpoint release: %v", err)
		}
		if got := n.checkpointer.Pending(); got >= walCap {
			t.Fatalf("pending WAL after checkpoint release = %d, want < %d", got, walCap)
		}
	})
}
