//go:build osmiatest

package eventupkeep

import (
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/opt"
)

func TestScatteredBeforeCommitEventDiffPendingOCCRace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const evID ids.ObjectID = 109
		h := newUpkeepHarness(t, 16<<20)
		h.putEventDesc(t, evID, opt.None[ids.DurationMicros]())
		tnA := keyspace.ForTenant(testTenantType, "a")
		tnB := keyspace.ForTenant(testTenantType, "b")
		tnC := keyspace.ForTenant(testTenantType, "c")

		// Seed A (pos 0), B (pos 1), C (pos 2).
		// In TestScatteredBeforeCommitEventDiffPendingOCCRace, putEventDesc bumps CatalogVersion.
		// RefreshBase happens via mustDomainCommit using h.m.CatalogVersion().
		h.mustDomainCommit(t, emitOp(evID, tnA, 1, commitrequest.EventLimits{}))
		h.mustDomainCommit(t, emitOp(evID, tnB, 2, commitrequest.EventLimits{}))
		h.mustDomainCommit(t, emitOp(evID, tnC, 3, commitrequest.EventLimits{}))

		// Truncate A -> creates EventDiffPending{Cursor: 0, NeedsPass: false}.
		h.mustDomainCommit(t, commitrequest.EventTruncate{Event: evID, Tenant: tnA})

		// Force Tenant B TRUNCATE right before retireScattered sends its commit
		// so retireScattered's Reads:[Point(dpKey)] aborts with OCC Conflict
		// instead of overwriting NeedsPass=true.
		fired := false
		SetScatteredCommitHook(func(shardID ids.ShardID, _ *commitrequest.Request) {
			if fired || shardID != "shard_1" {
				return
			}
			fired = true
			h.mustDomainCommit(t, commitrequest.EventTruncate{Event: evID, Tenant: tnB})
		})
		t.Cleanup(func() { SetScatteredCommitHook(nil) })

		st := h.runner.shards[0]
		h.runner.retirement.begin()
		ran, err := h.runner.shardRetire(t.Context(), st)
		if err != nil || !ran {
			t.Fatalf("raced shardRetire = (%v, %v), want (true, nil)", ran, err)
		}
		if !fired {
			t.Fatal("scatteredBeforeCommit hook did not fire")
		}
		if !h.runner.retirement.retry {
			t.Fatal("expected retirement.retry=true after EventDiffPending OCC abort")
		}
		if st.held.Load() != nil {
			t.Fatal("expected heldCache cleared after OCC abort")
		}

		// Verify EventDiffPending preserved NeedsPass=true (not overwritten by aborted commit).
		vDP, err := h.m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		rawDP, found, err := vDP.Get(eventkey.EventDiffPendingKey(evID))
		_ = vDP.Close()
		if err != nil || !found {
			t.Fatalf("missing EventDiffPending after OCC abort: found=%v err=%v", found, err)
		}
		dp, err := eventkey.DecodeEventDiffPending(rawDP)
		if err != nil || dp != (eventkey.EventDiffPending{Cursor: 0, NeedsPass: true}) {
			t.Fatalf("EventDiffPending after OCC abort = (%+v, %v), want {Cursor:0 NeedsPass:true}", dp, err)
		}

		// Clear hook and finish retirement; both pos 0 and pos 1 must be deleted and pos 2 kept live.
		SetScatteredCommitHook(nil)
		h.runner.retirement.begin()
		for range 8 {
			ran, err := h.runner.shardRetire(t.Context(), st)
			if err != nil {
				t.Fatalf("retry shardRetire: %v", err)
			}
			h.runner.retirement.begin()
			if !ran {
				break
			}
		}
		vf, err := h.m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = vf.Close() }()
		if _, exists, err := vf.Get(eventkey.EventDiffPendingKey(evID)); err != nil || exists {
			t.Fatalf("EventDiffPending still exists: %v %v", exists, err)
		}
		root, ok, err := vf.StreamRoot(evID)
		if err != nil || !ok {
			t.Fatalf("StreamRoot = (%+v, %v, %v)", root, ok, err)
		}
		if !root.Deleted.Contains(0) || !root.Deleted.Contains(1) || root.Deleted.Contains(2) {
			t.Fatalf("final deleted state wrong: pos0=%v pos1=%v pos2=%v", root.Deleted.Contains(0), root.Deleted.Contains(1), root.Deleted.Contains(2))
		}
	})
}
