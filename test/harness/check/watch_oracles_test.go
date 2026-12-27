package check_test

import (
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/fencecheck"
	"github.com/osmiadb/osmia/test/harness/check/watchcheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func TestWatchSceneNamesAreUniqueDisjointAndCopied(t *testing.T) {
	srv := check.WatchServerSceneNames()
	wantSrv := []string{
		testport.WatchShardApplied,
		testport.WatchRefApplied,
		testport.WatchGapTriggered,
		testport.WatchHistoryTrimmed,
		testport.WatchFenceEvicted,
		testport.KillWatchDiskFullAdmitted,
		testport.CommitHistoryPoolDropped,
		testport.CommitHistoryAgeEmptied,
	}
	if !slices.Equal(srv, wantSrv) {
		t.Fatalf("WatchServerSceneNames() = %v, want %v", srv, wantSrv)
	}
	origSrv := srv[0]
	srv[0] = "mutated"
	if got := check.WatchServerSceneNames()[0]; got != origSrv {
		t.Fatalf("WatchServerSceneNames() returned shared slice: got %q, want %q", got, origSrv)
	}

	comp := check.WatchCompletionSceneNames()
	wantComp := slices.Concat(watchcheck.SceneNames(), []string{fencecheck.SceneFenceEvictedWatch})
	if !slices.Equal(comp, wantComp) {
		t.Fatalf("WatchCompletionSceneNames() = %v, want %v", comp, wantComp)
	}
	seen := map[string]string{}
	for _, n := range srv {
		if n == "" {
			t.Fatal("WatchServerSceneNames() contains an empty name")
		}
		if prev, dup := seen[n]; dup {
			t.Fatalf("duplicate server scene %q (%s)", n, prev)
		}
		seen[n] = "server"
	}
	for _, n := range comp {
		if n == "" {
			t.Fatal("WatchCompletionSceneNames() contains an empty name")
		}
		if prev, dup := seen[n]; dup {
			t.Fatalf("scene %q appears in both %s and completion", n, prev)
		}
		seen[n] = "completion"
	}
	origComp := comp[0]
	comp[0] = "mutated"
	if got := check.WatchCompletionSceneNames()[0]; got != origComp {
		t.Fatalf("WatchCompletionSceneNames() returned shared slice: got %q, want %q", got, origComp)
	}
}

func TestCheckWatchComposesWatchAndFenceChecks(t *testing.T) {
	sm := shardmap.Default()
	f := checkcore.NewFindings(nil, nil)
	vs, scenes, err := check.CheckWatch(watchcheck.Input{
		ShardMap: sm,
		SnapshotEvidence: []watchcheck.SnapshotObservation{{
			WatchID:                    1,
			OLTPCommittedAfterWatching: true,
			ObservedOldestAge:          time.Second,
			MaxAllowedIdleAge:          5 * time.Second,
		}},
		Findings: f,
	}, opt.None[fencecheck.WatchInput]())
	if err != nil {
		t.Fatalf("CheckWatch: %v", err)
	}
	if len(vs) != 0 {
		t.Fatalf("CheckWatch violations = %+v, want none", vs)
	}
	if scenes[watchcheck.SceneSnapshotReleased] != 1 {
		t.Fatalf("CheckWatch scenes = %v, want %s=1", scenes, watchcheck.SceneSnapshotReleased)
	}
	if f.Scenes()[watchcheck.SceneSnapshotReleased] != 1 {
		t.Fatalf("Findings scenes = %v, want %s=1", f.Scenes(), watchcheck.SceneSnapshotReleased)
	}
	// Passing nil Findings allocates a fresh collector and reports WT-5 violations cleanly.
	vsNil, _, err := check.CheckWatch(watchcheck.Input{
		ShardMap: sm,
		SnapshotEvidence: []watchcheck.SnapshotObservation{{
			WatchID:                    2,
			OLTPCommittedAfterWatching: true,
			ObservedOldestAge:          10 * time.Second,
			MaxAllowedIdleAge:          5 * time.Second,
		}},
		WatchRecords: []history.WatchRecord{{
			Seq:  0,
			Kind: history.WatchEndRecord{WatchID: 2, Outcome: history.OK, EndedAt: opt.Some(time.Unix(1, 0))},
		}},
	}, opt.None[fencecheck.WatchInput]())
	if err != nil {
		t.Fatalf("CheckWatch nil Findings: %v", err)
	}
	if len(vsNil) != 1 || vsNil[0].Invariant != "WT-5" {
		t.Fatalf("CheckWatch nil Findings violations = %+v, want single WT-5 violation", vsNil)
	}
	if _, _, err := check.CheckWatch(watchcheck.Input{ShardMap: sm}, opt.Some(fencecheck.WatchInput{})); err == nil {
		t.Fatal("CheckWatch accepted WatchInput with nil Checker and History, want error")
	}
	fc := fencecheck.NewChecker(sqlmodel.DefaultTenantLayout())
	if _, _, err := check.CheckWatch(watchcheck.Input{ShardMap: sm}, opt.Some(fencecheck.WatchInput{Checker: &fc})); err == nil {
		t.Fatal("CheckWatch accepted WatchInput with nil History, want error")
	}
	if _, _, err := check.CheckWatch(watchcheck.Input{ShardMap: sm}, opt.Some(fencecheck.WatchInput{History: &checkcore.HistoryIndex{}})); err == nil {
		t.Fatal("CheckWatch accepted WatchInput with nil Checker, want error")
	}
}
