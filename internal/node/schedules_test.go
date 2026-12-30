package node

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/sim"
)

// tickRow is a tick of a Schedule that is not settled: its scheduled time
// and what added it.
type tickRow struct {
	scheduledAt time.Time
	trigger     string
}

// ticksOn returns the ticks of the Schedule name that are not settled, as
// the query of p reads them, in the order of their sequence numbers.
func ticksOn(ctx context.Context, p *queryprocessor.Processor, name string) ([]tickRow, error) {
	var rows collectRows
	if err := p.Query(ctx, tenant.Key{}, "SELECT _scheduled_at, _trigger FROM unsettled_events("+name+") ORDER BY _seq", nil, &rows); err != nil {
		return nil, err
	}
	out := make([]tickRow, len(rows.rows))
	for i, r := range rows.rows {
		out[i] = tickRow{scheduledAt: time.UnixMicro(r[0].AsTimestamp().Micros()).UTC(), trigger: r[1].AsString()}
	}
	return out, nil
}

// mustTicks is ticksOn that fails the test on an error.
func mustTicks(t *testing.T, p *queryprocessor.Processor, name string) []tickRow {
	t.Helper()
	got, err := ticksOn(t.Context(), p, name)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// scheduleStat returns the value of the column col of the row of the
// Schedule name in system.schedule_stats.
func scheduleStat(t *testing.T, p *queryprocessor.Processor, name, col string) types.Value {
	t.Helper()
	var rows collectRows
	if err := p.Query(t.Context(), tenant.Key{}, "SELECT "+col+" FROM system.schedule_stats WHERE schedule_name = '"+name+"'", nil, &rows); err != nil {
		t.Fatal(err)
	}
	if len(rows.rows) != 1 {
		t.Fatalf("system.schedule_stats has %d rows of %s, want 1", len(rows.rows), name)
	}
	return rows.rows[0][0]
}

// mustSQL runs the statements on the leader of n, and fails the test on an
// error.
func mustSQL(t *testing.T, n *Node, sql ...string) {
	t.Helper()
	if err := runSQL(t, n.leader, sql...); err != nil {
		t.Fatalf("%s: %v", sql[0], err)
	}
}

// advanceTo moves the frozen virtual clock v to at, and runs the
// transitions of n.
func advanceTo(t *testing.T, n *Node, v *clock.Virtual, at time.Time) {
	t.Helper()
	if d := at.Sub(v.WallNow().Time()); d > 0 {
		if _, err := v.Advance(d); err != nil {
			t.Fatal(err)
		}
	}
	if err := n.AdvanceTransitions(t.Context(), v.WallNow().Time()); err != nil {
		t.Fatal(err)
	}
}

// On a frozen clock, a Schedule fires at no time until the clock reaches its
// next scheduled time: one microsecond before it, no tick; at it, one tick
// of the cron, with that scheduled time.
func TestAScheduleFiresWhenTheFrozenClockReachesItsTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		n := streamNode(t, v, nil)
		v.Freeze()
		mustSQL(t, n, "CREATE SCHEDULE tick SET cron = '* * * * *'")
		next := v.WallNow().Time().Truncate(time.Minute).Add(time.Minute)
		advanceTo(t, n, v, next.Add(-time.Microsecond))
		if got := mustTicks(t, n.leader, "tick"); len(got) != 0 {
			t.Fatalf("before the scheduled time %v, the schedule has the ticks %v, want none", next, got)
		}
		advanceTo(t, n, v, next)
		if got := mustTicks(t, n.leader, "tick"); len(got) != 1 || !got[0].scheduledAt.Equal(next) || got[0].trigger != "cron" {
			t.Fatalf("at the scheduled time %v, the schedule has the ticks %v, want one cron tick of that time", next, got)
		}
	})
}

// fillTicks adds ticks of TRIGGER SCHEDULE to the Schedule name until its
// ticks that are not settled fill its max_bytes of 1 MiB.
func fillTicks(t *testing.T, n *Node, name string) {
	t.Helper()
	const batch, total = 1024, 1 << 20 / 64
	for range total / batch {
		mustSQL(t, n, slices.Repeat([]string{"TRIGGER SCHEDULE " + name}, batch)...)
	}
}

// While the ticks of a Schedule fill its max_bytes, its firing waits with
// 'BUFFER_FULL' and the next scheduled time in the past, and adds no tick. A
// PAUSE while the firing waits counts the times that passed as 'MISSED',
// and ends the wait. After a RESUME, the firing waits again, and the ACK of
// a tick wakes it on a frozen clock: it adds one tick for the latest time,
// and counts the others as 'MISSED'.
func TestTheSettlementOfATickWakesTheFiringThatWaitsForRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		n := streamNode(t, v, nil)
		v.Freeze()
		mustSQL(t, n, "CREATE SCHEDULE full SET cron = '* * * * *', max_bytes = 1MiB, max_delivering = 1")
		first := v.WallNow().Time().Truncate(time.Minute).Add(time.Minute)
		fillTicks(t, n, "full")
		advanceTo(t, n, v, first.Add(2*time.Minute+time.Second))
		if got := scheduleStat(t, n.leader, "full", "blocked_reason"); got.IsNull() || got.AsString() != "BUFFER_FULL" {
			t.Fatalf("with no room, blocked_reason is %v, want 'BUFFER_FULL'", got)
		}
		if got := scheduleStat(t, n.leader, "full", "next_at"); got.AsTimestamp().Micros() != first.UnixMicro() {
			t.Fatalf("with no room, next_at is %v, want %v", got, first)
		}
		if got := scheduleStat(t, n.leader, "full", "skipped_count").AsUint64(); got != 0 {
			t.Fatalf("with no room, skipped_count is %d, want 0", got)
		}
		if _, err := n.leader.Control(t.Context(), "PAUSE SCHEDULE full", nil, internalcap.MintLoopbackControl()); err != nil {
			t.Fatal(err)
		}
		if got := scheduleStat(t, n.leader, "full", "skipped_count").AsUint64(); got != 3 {
			t.Fatalf("after PAUSE SCHEDULE, skipped_count is %d, want the 3 times of the wait", got)
		}
		if got := scheduleStat(t, n.leader, "full", "last_skip_reason"); got.AsString() != "MISSED" {
			t.Fatalf("after PAUSE SCHEDULE, last_skip_reason is %v, want 'MISSED'", got)
		}
		for _, col := range []string{"blocked_reason", "next_at"} {
			if got := scheduleStat(t, n.leader, "full", col); !got.IsNull() {
				t.Fatalf("after PAUSE SCHEDULE, %s is %v, want NULL", col, got)
			}
		}
		if _, err := n.leader.Control(t.Context(), "RESUME SCHEDULE full", nil, internalcap.MintLoopbackControl()); err != nil {
			t.Fatal(err)
		}
		advanceTo(t, n, v, first.Add(5*time.Minute+time.Second))
		if got := scheduleStat(t, n.leader, "full", "blocked_reason"); got.IsNull() {
			t.Fatal("with no room after RESUME, blocked_reason is NULL, want 'BUFFER_FULL'")
		}
		w, err := n.Delivery().Subscribe(t.Context(), "full", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		if err := w.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		d, err := w.Next(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if err := settleSQL(t, n, "ACK ON full $p1", d.Receipt, tenant.Key{}); err != nil {
			t.Fatal(err)
		}
		assertScheduleReceiptInvalid := func(what string, err error) {
			t.Helper()
			de, ok := errors.AsType[*dberr.Error](err)
			if !ok || de.Reason() != reasons.ReceiptInvalid {
				t.Fatalf("%s = %v, want RECEIPT_INVALID", what, err)
			}
			if got, has := de.Value(reasons.MetadataObjectType); !has || got != "SCHEDULE" {
				t.Errorf("%s objectType = (%q, %v), want (\"SCHEDULE\", true)", what, got, has)
			}
			if got, has := de.Value(reasons.MetadataObjectName); !has || got != "public.full" {
				t.Errorf("%s objectName = (%q, %v), want (\"public.full\", true)", what, got, has)
			}
		}
		assertScheduleReceiptInvalid("second ACK ON full", settleSQL(t, n, "ACK ON full $p1", d.Receipt, tenant.Key{}))
		assertScheduleReceiptInvalid("stale Extend on full", n.Delivery().Extend(t.Context(), delivery.Extension{Kind: delivery.DeliveryExtension, Target: "full", Receipt: d.Receipt}, 0, internalcap.MintLoopbackExtend()))
		n.o.Executor.RunUntilQuiet()
		ticks := mustTicks(t, n.leader, "full")
		if last := ticks[len(ticks)-1]; last.trigger != "cron" || !last.scheduledAt.Equal(first.Add(5*time.Minute)) {
			t.Fatalf("after the ACK, the last tick is %v, want the cron tick of %v", last, first.Add(5*time.Minute))
		}
		if got := scheduleStat(t, n.leader, "full", "skipped_count").AsUint64(); got != 5 {
			t.Fatalf("after the ACK, skipped_count is %d, want 5", got)
		}
		if got := scheduleStat(t, n.leader, "full", "blocked_reason"); !got.IsNull() {
			t.Fatalf("after the ACK, blocked_reason is %v, want NULL", got)
		}
	})
}

// A leader that a partition cuts off while it appends the entry of a firing
// does not commit it. The new leader fires the same scheduled time once,
// and after the old leader comes back, every node has one tick for that
// time.
func TestANewLeaderFiresATimeThatTheOldLeaderLostOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newSimCluster(t, 11, 3, 3)
		defer c.close()
		p1 := c.lead(1)
		c.mustDDL(p1, "CREATE SCHEDULE tick SET cron = '* * * * *'")
		next := clock.Real{}.WallNow().Time().Truncate(time.Minute).Add(time.Minute)
		c.sim.Advance(next.Add(-time.Second).Sub(clock.Real{}.WallNow().Time()))
		g := c.groupOf("global")
		committed := g.Info(1).CommittedLSN
		isolate := func() { c.sim.Isolate(1) }
		c.nodes[1].hooks["global"].beforeAppend.Store(&isolate)
		ctx, cancel := c.within(time.Minute)
		defer cancel()
		if err := c.sim.WaitUntil(ctx, func() bool { return g.Info(1).LastLSN > committed }); err != nil {
			t.Fatalf("wait for the append of the firing on node 1: %v", err)
		}
		p2 := c.lead(2)
		c.sim.Advance(5 * time.Second)
		want := []tickRow{{scheduledAt: next.UTC(), trigger: "cron"}}
		got, err := ticksOn(ctx, p2, "tick")
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("the new leader has the ticks %v, %v, want %v", got, err, want)
		}
		c.sim.Heal(1)
		c.caughtUp(1, 2)
		for _, other := range []sim.NodeID{1, 3} {
			c.caughtUp(other, 2)
			if err := c.agree(2, other); err != nil {
				t.Fatal(err)
			}
		}
		p1 = c.lead(1)
		got, err = ticksOn(ctx, p1, "tick")
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("after node 1 leads again, the ticks are %v, %v, want %v", got, err, want)
		}
	})
}

// An ALTER SCHEDULE that changes the cron expression of a firing that waits
// counts the times of the old rule that passed as 'MISSED', ends the wait,
// and moves the anchor to its commit: the next scheduled time is the first
// one of the new rule after it. An ALTER SCHEDULE that raises max_bytes
// wakes the firing that waits on a frozen clock, which adds one tick for
// the latest time.
func TestAlterScheduleCountsTheOldRuleAndMakesRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		n := streamNode(t, v, nil)
		v.Freeze()
		mustSQL(t, n, "CREATE SCHEDULE alt SET cron = '* * * * *', max_bytes = 1MiB")
		first := v.WallNow().Time().Truncate(time.Minute).Add(time.Minute)
		fillTicks(t, n, "alt")
		advanceTo(t, n, v, first.Add(time.Minute+30*time.Second))
		mustSQL(t, n, "ALTER SCHEDULE alt SET cron = '*/10 * * * *'")
		if got := scheduleStat(t, n.leader, "alt", "skipped_count").AsUint64(); got != 2 {
			t.Fatalf("after the change of the cron expression, skipped_count is %d, want the 2 times of the old rule", got)
		}
		if got := scheduleStat(t, n.leader, "alt", "blocked_reason"); !got.IsNull() {
			t.Fatalf("after the change of the cron expression, blocked_reason is %v, want NULL", got)
		}
		alteredAt := v.WallNow().Time()
		next := alteredAt.Truncate(10 * time.Minute).Add(10 * time.Minute)
		if got := scheduleStat(t, n.leader, "alt", "next_at"); got.AsTimestamp().Micros() != next.UnixMicro() {
			t.Fatalf("after the change of the cron expression at %v, next_at is %v, want %v", alteredAt, got, next)
		}
		advanceTo(t, n, v, next.Add(20*time.Minute+time.Second))
		if got := scheduleStat(t, n.leader, "alt", "blocked_reason"); got.IsNull() {
			t.Fatal("with no room, blocked_reason is NULL, want 'BUFFER_FULL'")
		}
		mustSQL(t, n, "ALTER SCHEDULE alt SET max_bytes = 2MiB")
		n.o.Executor.RunUntilQuiet()
		ticks := mustTicks(t, n.leader, "alt")
		if last := ticks[len(ticks)-1]; last.trigger != "cron" || !last.scheduledAt.Equal(next.Add(20*time.Minute)) {
			t.Fatalf("after the ALTER that made room, the last tick is %v, want the cron tick of %v", last, next.Add(20*time.Minute))
		}
		if got := scheduleStat(t, n.leader, "alt", "skipped_count").AsUint64(); got != 4 {
			t.Fatalf("after the ALTER that made room, skipped_count is %d, want 4", got)
		}
	})
}
