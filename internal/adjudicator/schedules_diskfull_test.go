package adjudicator

import (
	"sync/atomic"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func TestScheduleBlockedDiskFullAndRecovery(t *testing.T) {
	s := testSchedule(t, 91, "* * * * *", 64<<10)
	e, _ := scheduleEnv(t, s)
	var full atomic.Bool
	full.Store(true)
	e.a.streams.diskFull = full.Load

	beforeScene := testport.SceneCount(testport.ScheduleBlockedDiskFull)
	e.at(3 * 60_000_000_000) // 3 due minutes
	ans1 := e.fire(t, s)
	st1 := e.firingOf(t, s)
	if st1.BlockedReason != streamkey.BlockedDiskFull {
		t.Fatalf("BlockedReason = %v, want BlockedDiskFull", st1.BlockedReason)
	}
	if len(e.ticksOf(t, s)) != 0 || st1.SkippedMissedCount != 0 || st1.SkippedStillRunningCount != 0 {
		t.Fatalf("while disk full: ticks=%d state=%+v, want 0 ticks and 0 skips", len(e.ticksOf(t, s)), st1)
	}
	if got := testport.SceneCount(testport.ScheduleBlockedDiskFull) - beforeScene; testport.Enabled && got != 1 {
		t.Fatalf("schedule_blocked_disk_full scene delta = %d, want 1", got)
	}

	// Repeated firing while already blocked performs no repeat write.
	ans2 := e.fire(t, s)
	if ans2.LSN != 0 {
		t.Fatalf("repeat ScheduleFire while BlockedDiskFull committed LSN %d, want 0", ans2.LSN)
	}
	if ans1.LSN == 0 {
		t.Fatal("first ScheduleFire transitioning to BlockedDiskFull did not commit")
	}

	// Recovery fires 1 latest tick, counts older due times MISSED, and clears BlockedReason.
	full.Store(false)
	e.fire(t, s)
	st2 := e.firingOf(t, s)
	if st2.BlockedReason != streamkey.BlockedNone {
		t.Fatalf("after recovery BlockedReason = %v, want BlockedNone", st2.BlockedReason)
	}
	if ticks := e.ticksOf(t, s); len(ticks) != 1 {
		t.Fatalf("after recovery ticks = %d, want 1", len(ticks))
	}
	if st2.SkippedMissedCount != 2 {
		t.Fatalf("after recovery SkippedMissedCount = %d, want 2", st2.SkippedMissedCount)
	}
}

func TestScheduleSkipsWhenDiskFullDefect(t *testing.T) {
	if !testport.Enabled {
		t.Skip("defect switch requires osmiatest build")
	}
	s := testSchedule(t, 92, "* * * * *", 64<<10)
	e, _ := scheduleEnv(t, s)
	var full atomic.Bool
	full.Store(true)
	e.a.streams.diskFull = full.Load

	testport.SetDefect(testport.ScheduleSkipsWhenDiskFull, true)
	t.Cleanup(func() { testport.SetDefect(testport.ScheduleSkipsWhenDiskFull, false) })

	e.at(3 * 60_000_000_000)
	e.fire(t, s)
	st := e.firingOf(t, s)
	if st.BlockedReason == streamkey.BlockedDiskFull || st.SkippedMissedCount != 3 {
		t.Fatalf("with defect %s: state = %+v, want BlockedReason!=DISK_FULL and SkippedMissedCount=3", testport.ScheduleSkipsWhenDiskFull, st)
	}
}
