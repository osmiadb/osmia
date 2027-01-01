package adjudicator

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

func TestAMovedWaitLeavesItsFutureDeadlineUnlessFenced(t *testing.T) {
	setupTwoWaiting := func(t *testing.T) (*dualConsumerEnv, Consumer, []commitrequest.Delivery, ids.EpochMicros) {
		t.Helper()
		c := testConsumer(10, 1)
		c.AckWaitMicros = ids.DurationMicrosOf(time.Hour)
		e := newDualConsumerEnv(newTestSet().add(c), t0, 0)
		e.mustCommitDual(t, e.event(1, "a", ""), e.event(1, "a", ""))
		ds := e.deliverDual(t, c, 2)
		if len(ds) != 2 {
			t.Fatalf("delivered %d events, want 2", len(ds))
		}
		if err := e.settle(t, c, ds[0], commitrequest.SettleNak, 7*time.Second, true); err != nil {
			t.Fatal(err)
		}
		if err := e.settle(t, c, ds[1], commitrequest.SettleNak, 14*time.Second, true); err != nil {
			t.Fatal(err)
		}
		f14, _ := e.checkConsumer(t, c).stateOf(t, ds[1].EventID)
		return e, c, ds, f14.DueAt
	}

	cases := []struct {
		name string
		run  func(t *testing.T) (Answer, opt.Val[ids.EpochMicros])
	}{
		{
			name: "a redelivery of the head",
			run: func(t *testing.T) (Answer, opt.Val[ids.EpochMicros]) {
				e, c, ds, due14 := setupTwoWaiting(t)
				e.dclk.advanceBoth(10 * time.Second)
				ans := e.mustCommitDual(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: 1})
				if len(ans.Deliveries) != 1 || ans.Deliveries[0].EventID != ds[0].EventID {
					t.Fatalf("deliveries = %+v, want head %x", ans.Deliveries, ds[0].EventID)
				}
				return ans, opt.Some(due14)
			},
		},
		{
			name: "the next wait is due now",
			run: func(t *testing.T) (Answer, opt.Val[ids.EpochMicros]) {
				e, c, ds, due14 := setupTwoWaiting(t)
				e.dclk.advanceBoth(time.Duration(due14-e.peekDate()) * time.Microsecond)
				if got := e.peekDate(); got != due14 {
					t.Fatalf("wall time = %d, want exact due14 %d", got, due14)
				}
				ans := e.mustCommitDual(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: 1})
				if len(ans.Deliveries) != 1 || ans.Deliveries[0].EventID != ds[0].EventID {
					t.Fatalf("deliveries = %+v, want head %x", ans.Deliveries, ds[0].EventID)
				}
				return ans, opt.None[ids.EpochMicros]()
			},
		},
		{
			name: "the next wait is past",
			run: func(t *testing.T) (Answer, opt.Val[ids.EpochMicros]) {
				e, c, ds, _ := setupTwoWaiting(t)
				e.dclk.advanceBoth(20 * time.Second)
				ans := e.mustCommitDual(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: 1})
				if len(ans.Deliveries) != 1 || ans.Deliveries[0].EventID != ds[0].EventID {
					t.Fatalf("deliveries = %+v, want head %x", ans.Deliveries, ds[0].EventID)
				}
				return ans, opt.None[ids.EpochMicros]()
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ans, want := tc.run(t)
			if ans.NextDue.Date != want {
				t.Fatalf("NextDue.Date = %v, want %v", ans.NextDue.Date, want)
			}
		})
	}
}
