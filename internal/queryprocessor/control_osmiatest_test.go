//go:build osmiatest

package queryprocessor

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// The defect schedule_fires_past_ticks_on_resume makes RESUME SCHEDULE keep
// the anchor from before the pause, and the check of the anchor finds it:
// the next scheduled time after the RESUME is one of the pause.
func TestDefectScheduleFiresPastTicksOnResume(t *testing.T) {
	testport.SetDefect("schedule_fires_past_ticks_on_resume", true)
	t.Cleanup(func() { testport.SetDefect("schedule_fires_past_ticks_on_resume", false) })
	c := &fixedClock{t0}
	l := newEnv(t, true).start(t, c)
	batch(t, l, step("CREATE SCHEDULE tick WITH (cron = '0 * * * *')"))
	c.now = t0.Add(90 * time.Minute)
	control(t, l, "PAUSE SCHEDULE tick")
	c.now = t0.Add(5*time.Hour + 30*time.Minute)
	control(t, l, "RESUME SCHEDULE tick")
	if got, past := nextAtOf(t, l, "tick"), timestampAt(t, t0.Add(time.Hour)); !types.Equal(got, past) {
		t.Fatalf("with the defect, next_at after RESUME SCHEDULE is %v, want %v, a time of the pause", got, past)
	}
}
