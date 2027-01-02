//go:build osmiatest

package adjudicator

import (
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

func TestUnadvancedAfterStampGuards(t *testing.T) {
	t.Parallel()
	const (
		prevStamp  = ids.Stamp(100)
		floorStamp = ids.Stamp(200)
		highStamp  = ids.Stamp(250)
		highDate   = ids.EpochMicros(250)
		lowDate    = ids.EpochMicros(150)
	)
	baseET := entryTime{stamp: highStamp, date: highDate}

	// Non-catalog, non-outbox, floor > prev: sets stamp = floor and clamps date.
	got := unadvancedAfterStamp(opt.Some(floorStamp), false, nil, opt.Some(prevStamp), baseET)
	if got.stamp != floorStamp || got.date != floorStamp.EpochMicros() {
		t.Fatalf("floor > prev: got (stamp=%d date=%d), want (%d %d)", got.stamp, got.date, floorStamp, floorStamp.EpochMicros())
	}

	// Date already below floor stays unchanged.
	lowET := entryTime{stamp: highStamp, date: lowDate}
	got = unadvancedAfterStamp(opt.Some(floorStamp), false, nil, opt.Some(prevStamp), lowET)
	if got.stamp != floorStamp || got.date != lowDate {
		t.Fatalf("low date: got (stamp=%d date=%d), want (%d %d)", got.stamp, got.date, floorStamp, lowDate)
	}

	// No previous entry stamp: floor still applies.
	got = unadvancedAfterStamp(opt.Some(floorStamp), false, nil, opt.None[ids.Stamp](), baseET)
	if got.stamp != floorStamp || got.date != floorStamp.EpochMicros() {
		t.Fatalf("no prev: got (stamp=%d date=%d), want (%d %d)", got.stamp, got.date, floorStamp, floorStamp.EpochMicros())
	}

	// Guards that must leave et unchanged.
	cases := []struct {
		name    string
		floor   opt.Val[ids.Stamp]
		catalog bool
		ops     []commitrequest.StreamOp
		last    opt.Val[ids.Stamp]
	}{
		{name: "catalog_change", floor: opt.Some(floorStamp), catalog: true, last: opt.Some(prevStamp)},
		{name: "no_min_commit", floor: opt.None[ids.Stamp](), catalog: false, last: opt.Some(prevStamp)},
		{name: "outbox_deliver", floor: opt.Some(floorStamp), catalog: false, ops: []commitrequest.StreamOp{commitrequest.OutboxDeliver{}}, last: opt.Some(prevStamp)},
		{name: "floor_eq_prev", floor: opt.Some(prevStamp), catalog: false, last: opt.Some(prevStamp)},
		{name: "floor_lt_prev", floor: opt.Some(prevStamp - 1), catalog: false, last: opt.Some(prevStamp)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := unadvancedAfterStamp(tc.floor, tc.catalog, tc.ops, tc.last, baseET)
			if got != baseET {
				t.Fatalf("got %+v, want unchanged %+v", got, baseET)
			}
		})
	}
}
