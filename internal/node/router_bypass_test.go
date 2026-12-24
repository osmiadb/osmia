package node

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor"
)

// TestNodeShardBypassForwardsToRealProcessor verifies that nodeShard forwards
// queryprocessor.SlotBypass to the real shard Processor so bypass succeeds at
// MaxInProgress while SlotCounted fails with SERVER_BUSY and Drain waits until
// every bypass slot is released.
func TestNodeShardBypassForwardsToRealProcessor(t *testing.T) {
	h, _, codes := testHalter()
	n, err := Open(withExecutor(t, Options{
		FS:       vfs.OS{},
		Dir:      filepath.Join(t.TempDir(), "data"),
		InMemory: true,
		Clock:    clock.Real{},
		Stop:     h.Stop,
	}))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := n.Close(context.Background(), true); err != nil {
			t.Errorf("Close: %v", err)
		}
		if len(*codes) != 0 {
			t.Errorf("unexpected exit codes: %v", *codes)
		}
	})
	if _, err := n.Lead(t.Context()); err != nil {
		t.Fatalf("Lead: %v", err)
	}

	shards := []nodeShard{n.router.meta, n.router.global, n.router.data[0]}
	bypassReleases := make([]func(), 0, len(shards))
	for _, sh := range shards {
		const safetyCap = 10_000
		var counted []func()
		var busyErr error
		for range safetyCap {
			rel, err := sh.BeginInFlight(queryprocessor.SlotCounted)
			if err != nil {
				busyErr = err
				break
			}
			counted = append(counted, rel)
		}
		if len(counted) == 0 {
			t.Fatalf("shard %s acquired 0 counted slots before error %v", sh.ID(), busyErr)
		}
		dbe, ok := errors.AsType[*dberr.Error](busyErr)
		if !ok || dbe.Reason() != reasons.ServerBusy {
			for _, rel := range counted {
				rel()
			}
			t.Fatalf("shard %s saturated SlotCounted = %v, want SERVER_BUSY", sh.ID(), busyErr)
		}

		// SlotBypass must succeed while the real shard Processor is saturated.
		relBypass, err := sh.BeginInFlight(queryprocessor.SlotBypass)
		if err != nil {
			for _, rel := range counted {
				rel()
			}
			t.Fatalf("shard %s saturated SlotBypass = %v, want nil", sh.ID(), err)
		}

		// Holding the bypass slot must not occupy a counted slot.
		counted[0]()
		relRefill, err := sh.BeginInFlight(queryprocessor.SlotCounted)
		if err != nil {
			relBypass()
			for _, rel := range counted[1:] {
				rel()
			}
			t.Fatalf("shard %s refill SlotCounted while bypass active = %v, want nil", sh.ID(), err)
		}
		if _, err := sh.BeginInFlight(queryprocessor.SlotCounted); err == nil {
			relRefill()
			relBypass()
			for _, rel := range counted[1:] {
				rel()
			}
			t.Fatalf("shard %s second SlotCounted at MaxInProgress succeeded", sh.ID())
		}

		relRefill()
		for _, rel := range counted[1:] {
			rel()
		}
		bypassReleases = append(bypassReleases, relBypass)
	}

	synctest.Test(t, func(t *testing.T) {
		done := make(chan error, 1)
		go func() {
			done <- n.router.meta.unit.proc.Drain(t.Context())
		}()
		synctest.Wait()
		if len(done) != 0 {
			t.Fatal("Drain returned while real nodeShard bypass slots were active")
		}
		for _, sh := range shards {
			for _, mode := range []queryprocessor.SlotAdmission{queryprocessor.SlotCounted, queryprocessor.SlotBypass} {
				_, err := sh.BeginInFlight(mode)
				dbe, ok := errors.AsType[*dberr.Error](err)
				if !ok || dbe.Reason() != reasons.LeaderUnavailable {
					t.Errorf("shard %s BeginInFlight(%d) during Drain = %v, want LEADER_UNAVAILABLE", sh.ID(), mode, err)
				}
			}
		}
		for _, rel := range bypassReleases[:len(bypassReleases)-1] {
			rel()
			synctest.Wait()
			if len(done) != 0 {
				t.Fatal("Drain returned before the last shard bypass slot was released")
			}
		}
		bypassReleases[len(bypassReleases)-1]()
		if err := <-done; err != nil {
			t.Fatalf("Drain after releasing bypass slots = %v, want nil", err)
		}
	})
}
