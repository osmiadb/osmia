//go:build osmiatest

package clock_test

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func TestRealMonoIgnoresOSClockSet(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w0 := (clock.Real{}).Now()
		m0 := (clock.Real{}).MonoNow()

		plus20d := w0.Add(20 * 24 * time.Hour).UTC()
		defer testport.SetOSClock(plus20d)()

		sleep(t, 5*time.Second)
		w1 := (clock.Real{}).Now()
		m1 := (clock.Real{}).MonoNow()
		if !w1.Equal(plus20d) {
			t.Fatalf("Now() after set +20d = %s, want %s", w1, plus20d)
		}
		if got := m1.Sub(m0); got != 5*time.Second {
			t.Fatalf("MonoNow() moved by %s after set +20d and 5s sleep, want 5s", got)
		}

		minus20d := w0.Add(-20 * 24 * time.Hour).UTC()
		defer testport.SetOSClock(minus20d)()

		sleep(t, 3*time.Second)
		w2 := (clock.Real{}).Now()
		m2 := (clock.Real{}).MonoNow()
		if !w2.Equal(minus20d) {
			t.Fatalf("Now() after set -20d = %s, want %s", w2, minus20d)
		}
		if got := m2.Sub(m1); got != 3*time.Second {
			t.Fatalf("MonoNow() moved by %s after set -20d and 3s sleep, want 3s", got)
		}
		if got := m2.Sub(m0); got != 8*time.Second {
			t.Fatalf("MonoNow() total = %s, want 8s", got)
		}
	})
}

func TestRealMonoFollowsOSClockAdvance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := (clock.Real{}).Now().UTC()
		defer testport.SetOSClock(start)()

		w0 := (clock.Real{}).Now()
		m0 := (clock.Real{}).MonoNow()
		sleep(t, 2*time.Second)

		restoreAdv, err := testport.AdvanceOSClock(time.Hour)
		if err != nil {
			t.Fatalf("advance 1h: %v", err)
		}
		defer restoreAdv()

		w1 := (clock.Real{}).Now()
		m1 := (clock.Real{}).MonoNow()
		if got := w1.Sub(w0); got != time.Hour {
			t.Fatalf("Now() moved by %s after advance 1h, want 1h", got)
		}
		if got := m1.Sub(m0); got < time.Hour {
			t.Fatalf("MonoNow() moved by %s after advance 1h, want at least 1h", got)
		}
		if got := m1.Sub(m0); got != time.Hour+2*time.Second {
			t.Fatalf("MonoNow() moved by %s after 2s sleep and advance 1h, want 1h0m2s", got)
		}

		restoreHold := testport.HoldOSClock(start.Add(24 * time.Hour))
		defer restoreHold()
		if got := (clock.Real{}).MonoNow().Sub(m1); got != 0 {
			t.Fatalf("HoldOSClock moved MonoNow() by %s, want 0", got)
		}
	})
}
