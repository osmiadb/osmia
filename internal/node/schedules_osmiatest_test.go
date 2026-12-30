//go:build osmiatest

package node

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// With the defect schedule_fires_before_scheduled_at, the pass fires a
// Schedule whose next scheduled time did not come, on a frozen clock: the
// Schedule has one tick, emitted before its scheduled time.
func TestTheDefectFiresAScheduleBeforeItsTime(t *testing.T) {
	testport.SetDefect("schedule_fires_before_scheduled_at", true)
	t.Cleanup(func() { testport.SetDefect("schedule_fires_before_scheduled_at", false) })
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		n := streamNode(t, v, nil)
		v.Freeze()
		mustSQL(t, n, "CREATE SCHEDULE tick SET cron = '* * * * *'")
		next := v.WallNow().Time().Truncate(time.Minute).Add(time.Minute)
		advanceTo(t, n, v, next.Add(-time.Second))
		var rows collectRows
		if err := n.leader.Query(t.Context(), tenant.Key{}, "SELECT _scheduled_at, _emitted_at FROM unsettled_events(tick) ORDER BY _seq", nil, &rows); err != nil {
			t.Fatal(err)
		}
		if len(rows.rows) != 1 {
			t.Fatalf("with the defect, the schedule has %d ticks before %v, want 1", len(rows.rows), next)
		}
		scheduled, emitted := rows.rows[0][0].AsTimestamp().Micros(), rows.rows[0][1].AsTimestamp().Micros()
		if scheduled != next.UnixMicro() || emitted >= scheduled {
			t.Fatalf("with the defect, the tick has _scheduled_at %d and _emitted_at %d, want _scheduled_at %d after _emitted_at", scheduled, emitted, next.UnixMicro())
		}
	})
}

// With the defect schedule_fires_while_paused, the pass fires a paused
// Schedule when its next scheduled time comes: the Schedule has one cron
// tick of that time.
func TestTheDefectFiresAPausedSchedule(t *testing.T) {
	testport.SetDefect("schedule_fires_while_paused", true)
	t.Cleanup(func() { testport.SetDefect("schedule_fires_while_paused", false) })
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		n := streamNode(t, v, nil)
		v.Freeze()
		mustSQL(t, n, "CREATE SCHEDULE tick SET cron = '* * * * *'")
		if _, err := n.leader.Control(t.Context(), "PAUSE SCHEDULE tick", nil, internalcap.MintLoopbackControl()); err != nil {
			t.Fatal(err)
		}
		next := v.WallNow().Time().Truncate(time.Minute).Add(time.Minute)
		advanceTo(t, n, v, next)
		if got := mustTicks(t, n.leader, "tick"); len(got) != 1 || !got[0].scheduledAt.Equal(next) || got[0].trigger != "cron" {
			t.Fatalf("with the defect, the paused schedule has the ticks %v at %v, want one cron tick of that time", got, next)
		}
	})
}
