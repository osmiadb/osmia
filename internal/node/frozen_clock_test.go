package node

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func TestFrozenVirtualRunsCompactionAndCheckpoint(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vc := clock.NewVirtual(clock.Real{})
		vc.Freeze()
		ex := background.New(background.Options{Clock: vc})
		h, _, codes := testHalter()
		n, err := Open(Options{
			FS:               vfs.NewMem(),
			Dir:              filepath.Join(t.TempDir(), "data"),
			Clock:            vc,
			Executor:         ex,
			Stop:             h.Stop,
			CheckpointAmount: 1 << 30,
			SegmentSize:      1 << 20,
			MemoryBudget:     8 << 20,
		})
		if err != nil {
			_ = ex.Close()
			t.Fatalf("Open: %v", err)
		}
		defer func() {
			if cerr := n.Close(context.Background(), true); cerr != nil {
				t.Errorf("Close: %v", cerr)
			}
			if cerr := ex.Close(); cerr != nil {
				t.Errorf("ex.Close: %v", cerr)
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected halt codes: %v", *codes)
			}
		}()
		p, err := n.Lead(t.Context())
		if err != nil {
			t.Fatalf("Lead: %v", err)
		}

		if _, err := executeTx(p, t.Context(), tenant.Key{}, []queryprocessor.Step{
			{SQL: "CREATE TABLE items (id INT64, body STRING, PRIMARY KEY (id)) SHARED"},
		}, nil, nil); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		pad := strings.Repeat("x", 4096)
		for i := range 64 {
			sql := fmt.Sprintf("INSERT INTO items (id, body) VALUES (%d, '%s')", i, pad)
			if _, err := executeTx(p, t.Context(), tenant.Key{}, []queryprocessor.Step{{SQL: sql}}, nil, nil); err != nil {
				t.Fatalf("INSERT %d: %v", i, err)
			}
		}

		// Keep vc frozen while real/synctest monotonic time passes checkpointTime.
		frozenAt := vc.WallNow().Time()
		<-clock.NewElapsedTimer(checkpointTime + time.Minute).C()
		ex.RunUntilQuiet()
		if !vc.WallNow().Time().Equal(frozenAt) {
			t.Fatalf("virtual clock moved while frozen: got %v, want %v", vc.WallNow().Time(), frozenAt)
		}
		cp, err := n.global.machine.CheckpointLSN()
		if err != nil {
			t.Fatalf("CheckpointLSN: %v", err)
		}
		if cp == 0 {
			t.Fatal("checkpoint did not finish while virtual clock stayed frozen")
		}
		stats, err := n.global.machine.TableStats()
		if err != nil {
			t.Fatalf("TableStats: %v", err)
		}
		var wrote uint64
		for _, b := range stats.StepBytes {
			wrote += b
		}
		if wrote == 0 {
			t.Fatalf("no KV flush or compaction step wrote bytes while virtual clock stayed frozen: %+v", stats)
		}
	})
}
