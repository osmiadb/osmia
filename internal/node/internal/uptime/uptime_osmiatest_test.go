//go:build osmiatest

package uptime_test

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/node/internal/uptime"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func TestUptimeIgnoresOSClockSetAndTracksAdvance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := vfs.NewMem()
		if err := fsys.Mkdir("data"); err != nil {
			t.Fatal(err)
		}
		tr, err := uptime.Open(fsys, "data", clock.Real{}, false)
		if err != nil {
			t.Fatal(err)
		}

		// Pinning wall clock +20 days forward does not advance uptime or trigger SaveIfDue.
		restoreSet := testport.SetOSClock(clock.Real{}.WallNow().Time().Add(20 * 24 * time.Hour))
		defer restoreSet()
		if got := tr.Now(); got != 0 {
			t.Fatalf("uptime after os_clock set +20d = %s, want 0", got)
		}
		if wrote, err := tr.SaveIfDue(); err != nil || wrote {
			t.Fatalf("SaveIfDue after os_clock set +20d = (%v, %v), want (false, nil)", wrote, err)
		}

		// Advancing os_clock by 30 minutes advances uptime by 30 minutes (not 20 days).
		restoreAdv, err := testport.AdvanceOSClock(30 * time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		defer restoreAdv()
		if got := tr.Now(); got != 30*time.Minute {
			t.Fatalf("uptime after os_clock advance 30m = %s, want 30m0s", got)
		}
		if wrote, err := tr.SaveIfDue(); err != nil || !wrote {
			t.Fatalf("SaveIfDue after os_clock advance 30m = (%v, %v), want (true, nil)", wrote, err)
		}
	})
}
