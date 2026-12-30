//go:build osmiatest

package uptime_test

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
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

func TestDeletionIgnoresDDefect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := vfs.NewMem()
		if err := fsys.Mkdir("data"); err != nil {
			t.Fatal(err)
		}
		tr, err := uptime.Open(fsys, "data", clock.Real{}, false)
		if err != nil {
			t.Fatal(err)
		}
		base := clock.Real{}.WallNow().Time()
		future := base.Add(48 * time.Hour)
		restoreSet := testport.SetOSClock(future)
		defer restoreSet()

		wantW := future.UTC().Round(0)
		wantD := base.UTC().Round(0)
		dl := ids.EpochMicrosOf(wantW)

		testport.SetDefect(testport.DeletionIgnoresD, false)
		if got := tr.DeletableUpTo().Time(); !got.Equal(wantD) {
			t.Fatalf("DeletableUpTo with defect off = %s, want D %s", got, wantD)
		}
		if wait := tr.WaitFor(dl); wait <= 0 {
			t.Fatalf("WaitFor with defect off = %s, want > 0", wait)
		}

		testport.SetDefect(testport.DeletionIgnoresD, true)
		defer testport.SetDefect(testport.DeletionIgnoresD, false)
		if got := tr.DeletableUpTo().Time(); !got.Equal(wantW) {
			t.Fatalf("DeletableUpTo with defect on = %s, want W %s", got, wantW)
		}
		if wait := tr.WaitFor(dl); wait != 0 {
			t.Fatalf("WaitFor with defect on = %s, want 0", wait)
		}
	})
}
