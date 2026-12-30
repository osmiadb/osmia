package conformance

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"

	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

// The tests in this file check the automatic firing of the Schedules: the
// ticks that the cron expression of a Schedule adds when the clock of the
// server passes its scheduled times, the times that it skips, its wait for
// room, PAUSE and RESUME SCHEDULE, and system.schedule_stats and /metrics.
// They stop the clock of the server, and move it with AdvanceClock on
// --in-memory and with the clock of the operating system on a disk.

// scheduleStatColumns are the columns of system.schedule_stats, in order.
var scheduleStatColumns = []string{
	"schema_name", "schedule_name", "state", "paused_at", "next_at", "blocked_reason", "last_scheduled_at", "skipped_count", "last_skip_reason",
	"worker_count", "pending_count", "inflight_count", "delivering_count", "retry_waiting_count", "deferred_count", "size_bytes", "utilization_pct",
	"oldest_pending_age", "dead_letter_count", "dead_letter_size_bytes", "dead_letter_dropped_count", "completed_count", "completed_size_bytes",
}

// scheduleStat returns the values of the columns cols of the row of the
// Schedule name in system.schedule_stats.
func (c *client) scheduleStat(t *testing.T, name string, cols ...string) []*osmiav1.Value {
	t.Helper()
	rows := c.queryNotRecorded(t, "", "SELECT "+strings.Join(cols, ", ")+" FROM system.schedule_stats WHERE schedule_name = $p1", stringValue(name))
	if len(rows) != 1 {
		t.Fatalf("system.schedule_stats has %d rows of %s, want 1", len(rows), name)
	}
	return rows[0].GetValues()
}

// waitSchedule reads the columns cols of the Schedule name until ok takes
// them, and returns them. The firing on a disk runs after the move of the
// clock, so the test waits for it; it fails after consumePatience.
func (c *client) waitSchedule(t *testing.T, name string, cols []string, ok func(v []*osmiav1.Value) bool) []*osmiav1.Value {
	t.Helper()
	var v []*osmiav1.Value
	if !procrunner.Until(consumePatience, func() bool {
		v = c.scheduleStat(t, name, cols...)
		return ok(v)
	}) {
		t.Fatalf("the columns %v of the schedule %s are %v after %s", cols, name, v, consumePatience)
	}
	return v
}

// waitSkipped waits until the Schedule name has skipped want times.
func (c *client) waitSkipped(t *testing.T, name string, want uint64) {
	t.Helper()
	c.waitSchedule(t, name, []string{"skipped_count"}, func(v []*osmiav1.Value) bool { return v[0].GetUint64Value() == want })
}

// atOf returns the time of the TIMESTAMP v, or the zero time for NULL.
func atOf(v *osmiav1.Value) time.Time {
	if v.GetTimestampValue() == nil {
		return time.Time{}
	}
	return v.GetTimestampValue().AsTime()
}

// tickTimes returns the scheduled times of the ticks of the Schedule name
// that are not settled and that trigger added, in the order of their
// sequence numbers.
func (c *client) tickTimes(t *testing.T, name, trigger string) []time.Time {
	t.Helper()
	rows := c.queryNotRecorded(t, "", "SELECT _scheduled_at FROM unsettled_events("+name+") WHERE _trigger = $p1 ORDER BY _seq", stringValue(trigger))
	out := make([]time.Time, len(rows))
	for i, r := range rows {
		out[i] = atOf(r.GetValues()[0])
	}
	return out
}

// fillTicks adds ticks of TRIGGER SCHEDULE to the Schedule name, whose
// max_bytes is 1 MiB, until its ticks that are not settled fill it: a tick
// takes 64 bytes.
func (c *client) fillTicks(t *testing.T, name string) {
	t.Helper()
	const batch, total = 1024, 1 << 20 / 64
	steps := make([]*osmiav1.SqlStep, batch)
	for i := range steps {
		steps[i] = sqlStep("TRIGGER SCHEDULE " + name)
	}
	for range total / batch {
		if _, err := c.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{Steps: steps}); err != nil {
			t.Fatalf("TRIGGER SCHEDULE %s %d times: %v", name, batch, err)
		}
	}
	if _, err := c.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{Steps: steps[:1]}); outcomeOf(t, "TRIGGER SCHEDULE "+name, nil, err).reason != "BUFFER_FULL" {
		t.Fatalf("a TRIGGER SCHEDULE %s after %d ticks = %v, want BUFFER_FULL", name, total, err)
	}
}

// scheduleSeries returns the values of the series of the metric name of
// the Schedule name, by their other labels.
func scheduleSeries(t *testing.T, s *osmiaServer, metric, name string) map[string]float64 {
	t.Helper()
	labels := map[string]string{"schema_name": "public", "schedule_name": name}
	if !strings.HasPrefix(metric, "osmia_schedule_") {
		labels = map[string]string{"schema_name": "public", "object_name": name, "object_type": "SCHEDULE"}
	}
	return consumerSeries(endpointsScrape(t, s), metric, labels)
}

// frozenScheduleStart is the fixed virtual-clock time at which
// TestScheduleAutofireFiresAtMinuteBoundaries creates its schedule, so every
// combination observes identical timestamps regardless of wall-clock rollovers.
var frozenScheduleStart = clockT0.Add(30 * time.Second)

// frozenScheduleStartDelta returns the forward duration from frozen to the
// fixed anchor frozenScheduleStart. It fails if frozen is not before
// frozenScheduleStart because TestService cannot move the virtual clock back.
func frozenScheduleStartDelta(frozen time.Time) (time.Duration, error) {
	if !frozen.Before(frozenScheduleStart) {
		return 0, fmt.Errorf("frozen clock %v is not before %v", frozen, frozenScheduleStart)
	}
	return frozenScheduleStart.Sub(frozen), nil
}

// TestScheduleAutofireFrozenStartIsIndependentOfWallClock verifies that
// freezing on opposite sides of a minute boundary still starts the schedule
// test at the exact same fixed timestamp, and rejects clocks already at or
// past that timestamp.
func TestScheduleAutofireFrozenStartIsIndependentOfWallClock(t *testing.T) {
	parallel(t)
	before := time.Date(2026, 12, 22, 1, 48, 59, 900_000_000, time.UTC)
	after := time.Date(2026, 12, 22, 1, 49, 0, 100_000_000, time.UTC)
	dBefore, err := frozenScheduleStartDelta(before)
	if err != nil {
		t.Fatalf("frozenScheduleStartDelta(%v): %v", before, err)
	}
	dAfter, err := frozenScheduleStartDelta(after)
	if err != nil {
		t.Fatalf("frozenScheduleStartDelta(%v): %v", after, err)
	}
	startBefore, startAfter := before.Add(dBefore), after.Add(dAfter)
	if !startBefore.Equal(startAfter) {
		t.Fatalf("frozen start differs across minute boundary: %v vs %v", startBefore, startAfter)
	}
	if !startBefore.Equal(frozenScheduleStart) {
		t.Fatalf("frozen start = %v, want %v", startBefore, frozenScheduleStart)
	}
	for _, at := range []time.Time{frozenScheduleStart, frozenScheduleStart.Add(time.Second)} {
		if _, err := frozenScheduleStartDelta(at); err == nil {
			t.Errorf("frozenScheduleStartDelta(%v) = nil, want error", at)
		}
	}
}

// A Schedule on a frozen clock adds no tick until the clock reaches its
// next scheduled time: one microsecond before it, no tick, and at it, one
// cron tick whose _scheduled_at, _emitted_at, and _visible_at are that time.
// system.schedule_stats shows each of its 21 columns, and /metrics counts
// the tick with the object_type SCHEDULE, with no series of
// osmia_delivery_paused. After UnfreezeClock, the clock runs again.
func TestScheduleAutofireFiresAtMinuteBoundaries(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: InMemoryOnly("FreezeClock and AdvanceClock of TestService are served only with --in-memory"),
		send:   BatchOnly("the test reads the ticks that the firing adds, which no transaction of the test writes"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			frozen := freezeClock(t, cl)
			delta, err := frozenScheduleStartDelta(frozen)
			if err != nil {
				t.Fatal(err)
			}
			start := advance(t, cl, delta)
			if !start.Equal(frozenScheduleStart) {
				t.Fatalf("AdvanceClock to %v stopped at %v", frozenScheduleStart, start)
			}
			cl.execDDL(t, sqlStep("CREATE SCHEDULE s SET cron = '* * * * *'"))
			due := start.Add(30 * time.Second)
			if got := cl.scheduleStat(t, "s", "next_at"); !atOf(got[0]).Equal(due) {
				t.Fatalf("next_at after CREATE SCHEDULE at %v is %v, want %v", start, got[0], due)
			}
			advance(t, cl, due.Add(-time.Microsecond).Sub(start))
			if got := cl.tickTimes(t, "s", "cron"); len(got) != 0 {
				t.Fatalf("one microsecond before %v, the schedule has the cron ticks %v, want none", due, got)
			}
			advance(t, cl, time.Microsecond)
			rows := cl.queryNotRecorded(t, "", "SELECT _scheduled_at, _emitted_at, _visible_at, _trigger FROM unsettled_events(s)")
			if len(rows) != 1 {
				t.Fatalf("at %v the schedule has %d ticks, want 1", due, len(rows))
			}
			for i, v := range rows[0].GetValues()[:3] {
				if !atOf(v).Equal(due) {
					t.Errorf("the column %d of the tick is %v, want %v", i, v, due)
				}
			}
			if got := rows[0].GetValues()[3].GetStringValue(); got != "cron" {
				t.Errorf("the _trigger of the tick is %q, want 'cron'", got)
			}
			if got := cl.queryColumns(t, "SELECT * FROM system.schedule_stats"); !slices.Equal(got, scheduleStatColumns) {
				t.Errorf("the columns of system.schedule_stats are %v, want %v", got, scheduleStatColumns)
			}
			want := values(
				stringValue("public"), stringValue("s"), stringValue("ACTIVE"), nullValue(), timestampValue(due.Add(time.Minute).Unix(), 0), nullValue(),
				timestampValue(due.Unix(), 0), uint64Value(0), nullValue(), uint64Value(0), uint64Value(1), uint64Value(0), uint64Value(0), uint64Value(0), uint64Value(0),
				uint64Value(64), float64Value(64.0/(64<<20)*100), intervalValue(0, 0), uint64Value(0), uint64Value(0), uint64Value(0), uint64Value(0), uint64Value(0),
			)
			if got := cl.queryNotRecorded(t, "", "SELECT * FROM system.schedule_stats"); len(got) != 1 || !proto.Equal(got[0], want) {
				t.Errorf("system.schedule_stats = %v, want %v", got, want)
			}
			for metric, want := range map[string]map[string]float64{
				"osmia_emitted_events_total":     {"": 1},
				"osmia_buffer_events":            {"": 1},
				"osmia_buffer_size_bytes":        {"": 64},
				"osmia_buffer_max_size_bytes":    {"": 64 << 20},
				"osmia_delivery_pending_events":  {"": 1},
				"osmia_delivery_paused":          {},
				"osmia_schedule_overdue_seconds": {"": 0},
				"osmia_schedule_skipped_total":   {"reason=missed;": 0, "reason=still_running;": 0},
			} {
				if got := scheduleSeries(t, s, metric, "s"); !mapsEqual(got, want) {
					t.Errorf("%s of the schedule = %v, want %v", metric, got, want)
				}
			}
			un, err := cl.test.UnfreezeClock(t.Context(), &osmiav1.UnfreezeClockRequest{})
			if now, frozen := clockOf(t, "UnfreezeClock", un, err); frozen || !now.Equal(due) {
				t.Fatalf("UnfreezeClock = %v, frozen %v, want %v and running", now, frozen, due)
			}
		},
	})
}

// cronRule is a cron expression of the tests, parsed: the allowed values of
// each field as bits, and whether the day of the month and the day of the
// week are restricted.
type cronRule struct {
	minute, hour, dom, month, dow uint64
}

// parseCronRule parses the 5 fields of expr: *, a number, a range a-b, a
// list, and a step */n or a-b/n.
func parseCronRule(t *testing.T, expr string) cronRule {
	t.Helper()
	fields := strings.Fields(expr)
	if len(fields) != 5 {
		t.Fatalf("the cron expression %q has %d fields", expr, len(fields))
	}
	bounds := [5][2]int{{0, 59}, {0, 23}, {1, 31}, {1, 12}, {0, 6}}
	var out [5]uint64
	for i, f := range fields {
		for item := range strings.SplitSeq(f, ",") {
			rng, stepText, hasStep := strings.Cut(item, "/")
			lo, hi := bounds[i][0], bounds[i][1]
			if rng != "*" {
				a, b, isRange := strings.Cut(rng, "-")
				lo = mustAtoi(t, a)
				hi = lo
				if isRange {
					hi = mustAtoi(t, b)
				}
			}
			step := 1
			if hasStep {
				step = mustAtoi(t, stepText)
			}
			for v := lo; v <= hi; v += step {
				out[i] |= 1 << v
			}
		}
	}
	return cronRule{minute: out[0], hour: out[1], dom: out[2], month: out[3], dow: out[4]}
}

func mustAtoi(t *testing.T, s string) int {
	t.Helper()
	n, err := strconv.Atoi(s)
	if err != nil {
		t.Fatalf("%q is not a number of a cron expression", s)
	}
	return n
}

// matches reports whether the wall time w, in seconds of the local clock
// read as UTC, is a time of r.
func (r cronRule) matches(w int64) bool {
	c := time.Unix(w, 0).UTC()
	return r.minute&(1<<c.Minute()) != 0 && r.hour&(1<<c.Hour()) != 0 && r.dom&(1<<c.Day()) != 0 &&
		r.month&(1<<int(c.Month())) != 0 && r.dow&(1<<int(c.Weekday())) != 0
}

// next returns the first scheduled instant of r in the zone z after the
// instant after, both in seconds since the Unix epoch, by a walk over the
// minutes of the wall clock: a wall time that the clock reads twice is the
// first instant at which it reads it, and one that the clock skips is the
// instant of the jump. Two wall times of one instant are one instant.
func (r cronRule) next(z tzRefZone, after int64) int64 {
	const reach = 30 * 60 * 60
	best := int64(0)
	for w := (after-reach)/60*60 - 60; best == 0 || w-reach <= best; w += 60 {
		if !r.matches(w) {
			continue
		}
		var at int64
		if us := z.Instants(w); len(us) > 0 {
			at = slices.Min(us)
		} else if j, ok := z.Jump(w); ok {
			at = j
		} else {
			continue
		}
		if at > after && (best == 0 || at < best) {
			best = at
		}
	}
	return best
}

// cronCase is a cron expression in a time zone.
type cronCase struct{ expr, zone string }

// generatedCronCases returns the cron expressions of the oracle test: some
// with each form of a field, and more that the generator of the test makes.
func generatedCronCases(t *testing.T) []cronCase {
	t.Helper()
	zones := []string{"UTC", "Asia/Tokyo", "America/New_York", "Europe/London", "Australia/Lord_Howe", "Asia/Kolkata", "America/St_Johns"}
	out := []cronCase{
		{"* * * * *", "UTC"}, {"*/7 * * * *", "Asia/Kolkata"}, {"5-50/15 3,9,21 * * *", "America/New_York"},
		{"0 0 * * 0", "Europe/London"}, {"30 12 1 * *", "Australia/Lord_Howe"}, {"0 9 * 1-3 1-5", "Asia/Tokyo"},
		{"59 23 31 * *", "UTC"}, {"0 */6 * * 6", "America/St_Johns"},
	}
	g := newGenerator(t)
	field := func(lo, hi int) string {
		a := lo + g.r.IntN(hi-lo+1)
		b := a + g.r.IntN(hi-a+1)
		switch g.r.IntN(6) {
		case 0:
			return "*"
		case 1:
			return strconv.Itoa(a)
		case 2:
			return fmt.Sprintf("%d-%d", a, b)
		case 3:
			return fmt.Sprintf("%d,%d", a, b)
		case 4:
			return fmt.Sprintf("*/%d", 1+g.r.IntN(hi-lo+1))
		}
		return fmt.Sprintf("%d-%d/%d", a, b, 1+g.r.IntN(hi-lo+1))
	}
	for range 16 {
		dom, dow := "*", "*"
		if g.r.IntN(2) == 0 {
			dom = field(1, 28)
		} else {
			dow = field(0, 6)
		}
		expr := strings.Join([]string{field(0, 59), field(0, 23), dom, field(1, 12), dow}, " ")
		out = append(out, cronCase{expr, zones[g.r.IntN(len(zones))]})
	}
	return out
}

// startOracleClock starts a server on --in-memory with its clock stopped at
// clockStart, and returns the client, the control function, and the function
// that moves the clock to a time.
func startOracleClock(t *testing.T, c combination) (*client, func(string), func(time.Time)) {
	t.Helper()
	s, control := startControlledIn(t, c.configuration)
	cl := newClient(t, s, c.entryPoint)
	adv := stopClock(t, c.configuration, cl, control)
	now, err := time.Parse(time.RFC3339, clockStart)
	if err != nil {
		t.Fatal(err)
	}
	return cl, control, func(at time.Time) {
		t.Helper()
		if d := at.Sub(now); d > 0 {
			adv(d)
			now = at
		}
	}
}

// For each cron expression, generated and fixed, in a time zone, next_at
// of system.schedule_stats is the first scheduled time after the CREATE
// SCHEDULE that a walk over the minutes of the wall clock finds, with the
// rules of the time zone database. When the clock reaches it, the firing
// counts it as last_scheduled_at, and next_at moves to the next one.
func TestScheduleAutofireNextAtFollowsTheReferenceOracle(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("the scheduled times do not depend on the entry point, and the test checks hundreds of them"),
		config: InMemoryOnly("the test moves the clock by years, which AdvanceClock does at once"),
		send:   BatchOnly("the test sends DDL alone, and reads the views"),
		run: func(t *testing.T, c combination) {
			cl, _, moveTo := startOracleClock(t, c)
			src, err := loadTZRef()
			if err != nil {
				t.Fatal(err)
			}
			now, err := time.Parse(time.RFC3339, clockStart)
			if err != nil {
				t.Fatal(err)
			}
			for i, k := range generatedCronCases(t) {
				z, err := src.Zone(k.zone, 2120)
				if err != nil {
					t.Fatal(err)
				}
				rule := parseCronRule(t, k.expr)
				now = now.Add(37 * time.Second)
				moveTo(now)
				name := fmt.Sprintf("o%d", i)
				cl.execDDL(t, sqlStep(fmt.Sprintf("CREATE SCHEDULE %s SET cron = '%s', time_zone = '%s'", name, k.expr, k.zone)))
				at := now.Unix()
				for step := range 3 {
					want := rule.next(z, at)
					got := cl.scheduleStat(t, name, "next_at", "last_scheduled_at")
					if atOf(got[0]).Unix() != want {
						t.Fatalf("%q in %s, step %d: next_at is %v, want %v", k.expr, k.zone, step, got[0], time.Unix(want, 0).UTC())
					}
					now = time.Unix(want, 0).UTC()
					moveTo(now)
					if got := cl.scheduleStat(t, name, "last_scheduled_at"); atOf(got[0]).Unix() != want {
						t.Fatalf("%q in %s, step %d: at %v, last_scheduled_at is %v", k.expr, k.zone, step, now, got[0])
					}
					at = want
				}
				cl.execDDL(t, sqlStep("DROP SCHEDULE "+name))
			}
		},
	})
}

// Around the changes of the offsets of a time zone, a Schedule fires at
// each scheduled time that the walk over the wall clock finds: a wall time
// that the clock skips fires at the instant of the jump, a wall time that
// the clock reads twice fires once, and two wall times of one instant fire
// once. The test steps through the times of daily, half-hourly, and
// quarter-hourly expressions in zones with daylight saving time, across
// each of their changes in a year.
func TestScheduleAutofireFollowsDaylightSavingTime(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("the scheduled times do not depend on the entry point, and the test checks hundreds of them"),
		config: InMemoryOnly("the test moves the clock by months, which AdvanceClock does at once"),
		send:   BatchOnly("the test sends DDL alone, and reads the views"),
		run: func(t *testing.T, c combination) {
			cl, _, moveTo := startOracleClock(t, c)
			src, err := loadTZRef()
			if err != nil {
				t.Fatal(err)
			}
			now, err := time.Parse(time.RFC3339, clockStart)
			if err != nil {
				t.Fatal(err)
			}
			exprs := []string{"30 2 * * *", "30 1 * * *", "*/30 * * * *", "0,15,45 1-3 * * *"}
			type change struct {
				zone      string
				z         tzRefZone
				at        int64
				springing bool
			}
			var changes []change
			for _, zone := range []string{"America/New_York", "Europe/Berlin", "Australia/Lord_Howe"} {
				z, err := src.Zone(zone, 2120)
				if err != nil {
					t.Fatal(err)
				}
				n := 0
				for _, ch := range z.Changes {
					if ch.At > now.Unix() && ch.At < now.AddDate(1, 0, 0).Unix() {
						changes = append(changes, change{zone, z, ch.At, ch.Offset > z.OffsetAt(ch.At-1)})
						n++
					}
				}
				if n < 2 {
					t.Fatalf("%s has %d changes of its offset in the year after %v, want 2", zone, n, now)
				}
			}
			slices.SortFunc(changes, func(a, b change) int { return int(a.at - b.at) })
			n := 0
			for _, ch := range changes {
				// The rules that the walk applies: in New York, 02:30 of the
				// spring change does not exist, and fires at the jump, and
				// 01:30 of the autumn change fires once.
				if ch.zone == "America/New_York" {
					if ch.springing {
						if got := parseCronRule(t, "30 2 * * *").next(ch.z, ch.at-3600); got != ch.at {
							t.Errorf("the oracle fires 02:30 of the spring change of New York at %v, want the jump at %v", time.Unix(got, 0).UTC(), time.Unix(ch.at, 0).UTC())
						}
					} else {
						r := parseCronRule(t, "30 1 * * *")
						if first := r.next(ch.z, ch.at-3*3600); r.next(ch.z, first)-first < 23*3600 {
							t.Errorf("the oracle fires 01:30 of the autumn change of New York twice, at %v and %v", time.Unix(first, 0).UTC(), time.Unix(r.next(ch.z, first), 0).UTC())
						}
					}
				}
				now = time.Unix(ch.at-6*3600, 0).UTC()
				moveTo(now)
				type running struct {
					name string
					rule cronRule
					at   int64
				}
				var rs []*running
				for _, expr := range exprs {
					r := &running{name: fmt.Sprintf("d%d", n), rule: parseCronRule(t, expr), at: now.Unix()}
					n++
					cl.execDDL(t, sqlStep(fmt.Sprintf("CREATE SCHEDULE %s SET cron = '%s', time_zone = '%s'", r.name, expr, ch.zone)))
					rs = append(rs, r)
				}
				for {
					next := int64(0)
					for _, r := range rs {
						want := r.rule.next(ch.z, r.at)
						if got := cl.scheduleStat(t, r.name, "next_at"); atOf(got[0]).Unix() != want {
							t.Fatalf("%s in %s around %v: next_at after %v is %v, want %v", r.name, ch.zone, time.Unix(ch.at, 0).UTC(), time.Unix(r.at, 0).UTC(), got[0], time.Unix(want, 0).UTC())
						}
						if next == 0 || want < next {
							next = want
						}
					}
					if next >= ch.at+6*3600 {
						break
					}
					moveTo(time.Unix(next, 0).UTC())
					for _, r := range rs {
						if r.rule.next(ch.z, r.at) != next {
							continue
						}
						if got := cl.scheduleStat(t, r.name, "last_scheduled_at"); atOf(got[0]).Unix() != next {
							t.Fatalf("%s in %s: at %v, last_scheduled_at is %v", r.name, ch.zone, time.Unix(next, 0).UTC(), got[0])
						}
						r.at = next
					}
				}
				for _, r := range rs {
					cl.execDDL(t, sqlStep("DROP SCHEDULE "+r.name))
				}
			}
		},
	})
}

// When the clock of the operating system steps back over a planned time, the
// firing resets its baseline to the new date and continues at each planned
// time after it. A small step back that crosses no planned time neither resets
// the baseline nor fires the same planned time twice.
func TestScheduleAutofireWaitsWhenTheClockGoesBack(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("the firing does not depend on the entry point"),
		config: InMemoryOnly("AdvanceClock of TestService moves the clock and runs the firing at once only with --in-memory"),
		send:   BatchOnly("the test sends DDL alone, and reads the views"),
		run: func(t *testing.T, c combination) {
			cl, control, moveTo := startOracleClock(t, c)
			start, err := time.Parse(time.RFC3339, clockStart)
			if err != nil {
				t.Fatal(err)
			}
			cl.execDDL(t, sqlStep("CREATE SCHEDULE s SET cron = '* * * * *'"))
			moveTo(start.Add(90 * time.Second))
			if got := cl.tickTimes(t, "s", "cron"); !slices.Equal(got, []time.Time{start.Add(time.Minute)}) {
				t.Fatalf("at %v, the cron ticks are %v, want the one of %v", start.Add(90*time.Second), got, start.Add(time.Minute))
			}
			// On --in-memory, AdvanceClock adds to a virtual offset on top of
			// the OS clock; subtract that offset when setting the OS clock.
			// Step back 10s (to start+80s) without crossing a planned time.
			setClock(control, start.Add(80*time.Second-90*time.Second))
			advance(t, cl, 15*time.Second)
			if got := cl.scheduleStat(t, "s", "last_scheduled_at", "skipped_count"); !atOf(got[0]).Equal(start.Add(time.Minute)) || got[1].GetUint64Value() != 0 {
				t.Fatalf("after a 10s step back, last_scheduled_at and skipped_count are %v, want %v and 0", got, start.Add(time.Minute))
			}
			// Step back over the planned time at start (to start-2m): baseline
			// resets on the next firing check, and start is counted.
			setClock(control, start.Add(-2*time.Minute-105*time.Second))
			advance(t, cl, time.Minute)
			if got := cl.tickTimes(t, "s", "cron"); len(got) != 1 {
				t.Fatalf("after stepping back to %v, the cron ticks are %v, want the one of %v", start.Add(-time.Minute), got, start.Add(time.Minute))
			}
			if got := cl.scheduleStat(t, "s", "last_scheduled_at", "skipped_count"); !atOf(got[0]).Equal(start.Add(time.Minute)) || got[1].GetUint64Value() != 0 {
				t.Fatalf("after stepping back to %v, last_scheduled_at and skipped_count are %v, want %v and 0", start.Add(-time.Minute), got, start.Add(time.Minute))
			}
			advance(t, cl, time.Minute)
			if got := cl.scheduleStat(t, "s", "last_scheduled_at", "skipped_count", "last_skip_reason"); !atOf(got[0]).Equal(start) ||
				got[1].GetUint64Value() != 1 || got[2].GetStringValue() != "STILL_RUNNING" {
				t.Fatalf("at %v after clock step back, the state is %v, want %v counted as STILL_RUNNING", start, got, start)
			}
			advance(t, cl, time.Minute)
			if got := cl.scheduleStat(t, "s", "last_scheduled_at", "skipped_count", "last_skip_reason"); !atOf(got[0]).Equal(start.Add(time.Minute)) ||
				got[1].GetUint64Value() != 2 || got[2].GetStringValue() != "STILL_RUNNING" {
				t.Fatalf("at %v after clock step back, the state is %v, want %v counted as STILL_RUNNING", start.Add(time.Minute), got, start.Add(time.Minute))
			}
			if got := cl.tickTimes(t, "s", "cron"); len(got) != 1 {
				t.Fatalf("the cron ticks are %v, want the one of %v alone", got, start.Add(time.Minute))
			}
		},
	})
}

// While the cron tick of the last firing is not settled, in delivery or
// waiting, the firing adds no tick: it counts the time as 'STILL_RUNNING',
// which system.schedule_stats and osmia_schedule_skipped_total show. A tick
// that moved to the DLQ is settled: the next time adds its tick. A REDRIVE
// of that tick and a tick of TRIGGER SCHEDULE never hold the firing back.
func TestScheduleAutofireSkipsWhileTheTickRuns(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("Consume requires bidirectional streaming over gRPC"),
		config: AllConfigs(),
		send:   BatchOnly("the settlements and the REDRIVE do not depend on the send mode"),
		run: func(t *testing.T, c combination) {
			s, start, adv := startClockControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE SCHEDULE s SET cron = '* * * * *'"))
			at := func(m int) time.Time { return start.Add(time.Duration(m) * time.Minute) }
			adv(time.Minute)
			cl.waitSchedule(t, "s", []string{"last_scheduled_at"}, func(v []*osmiav1.Value) bool { return atOf(v[0]).Equal(at(1)) })
			adv(time.Minute)
			cl.waitSkipped(t, "s", 1)
			if got := cl.scheduleStat(t, "s", "last_scheduled_at", "last_skip_reason"); !atOf(got[0]).Equal(at(2)) || got[1].GetStringValue() != "STILL_RUNNING" {
				t.Fatalf("with the tick of %v pending, the state is %v, want %v skipped as STILL_RUNNING", at(1), got, at(2))
			}
			if got := cl.tickTimes(t, "s", "cron"); !slices.Equal(got, []time.Time{at(1)}) {
				t.Fatalf("the cron ticks are %v, want the one of %v", got, at(1))
			}
			if got := scheduleSeries(t, s, "osmia_schedule_skipped_total", "s"); !mapsEqual(got, map[string]float64{"reason=missed;": 0, "reason=still_running;": 1}) {
				t.Errorf("osmia_schedule_skipped_total = %v, want 1 still running", got)
			}
			cs := cl.consume(t, "s")
			cs.credit(t, 1)
			first := cs.next(t)
			adv(time.Minute)
			cl.waitSkipped(t, "s", 2)
			cl.settleOK(t, termAction(first.GetReceipt(), "poison"))
			adv(time.Minute)
			cl.waitSchedule(t, "s", []string{"last_scheduled_at"}, func(v []*osmiav1.Value) bool { return atOf(v[0]).Equal(at(4)) })
			if got := cl.tickTimes(t, "s", "cron"); !slices.Equal(got, []time.Time{at(4)}) {
				t.Fatalf("after the TERM of the tick of %v, the cron ticks are %v, want the one of %v", at(1), got, at(4))
			}
			counted(t, "the REDRIVE", cl.emitIn(t, "", sqlStep("REDRIVE FROM dead_letters(s)")), 1)
			counted(t, "the TRIGGER SCHEDULE", cl.emitIn(t, "", sqlStep("TRIGGER SCHEDULE s")), 1)
			cs.credit(t, 1)
			fourth := cs.next(t)
			if !fourth.GetScheduledAt().AsTime().Equal(at(4)) {
				t.Fatalf("the delivery is the tick of %v, want the cron tick of %v", fourth.GetScheduledAt().AsTime(), at(4))
			}
			cl.settleOK(t, ackAction(fourth.GetReceipt()))
			adv(time.Minute)
			cl.waitSchedule(t, "s", []string{"last_scheduled_at"}, func(v []*osmiav1.Value) bool { return atOf(v[0]).Equal(at(5)) })
			if got := cl.scheduleStat(t, "s", "skipped_count"); got[0].GetUint64Value() != 2 {
				t.Fatalf("with a redriven tick and a manual tick that wait, skipped_count is %v, want 2", got[0])
			}
			if got := cl.tickTimes(t, "s", "cron"); !slices.Equal(got, []time.Time{at(1), at(5)}) {
				t.Fatalf("the cron ticks are %v, want the redriven one of %v and the one of %v", got, at(1), at(5))
			}
		},
	})
}

// While the ticks that are not settled fill max_bytes, the firing waits with
// blocked_reason 'BUFFER_FULL' and next_at in the past, which
// osmia_schedule_overdue_seconds shows, and counts nothing. The ACK of a
// tick makes room: the firing adds one tick for the latest time, counts the
// others as 'MISSED', and ends the wait. An ALTER SCHEDULE that raises
// max_bytes makes room too. A PAUSE SCHEDULE while the firing waits counts
// the times that passed as 'MISSED', and ends the wait.
func TestScheduleAutofireWaitsForRoom(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("Consume requires bidirectional streaming over gRPC"),
		config: AllConfigs(),
		send:   BatchOnly("the settlements do not depend on the send mode"),
		run: func(t *testing.T, c combination) {
			s, start, adv := startClockControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE SCHEDULE acked SET cron = '* * * * *', max_bytes = 1MiB"),
				sqlStep("CREATE SCHEDULE altered SET cron = '* * * * *', max_bytes = 1MiB"),
				sqlStep("CREATE SCHEDULE paused SET cron = '* * * * *', max_bytes = 1MiB"),
			)
			names := []string{"acked", "altered", "paused"}
			for _, name := range names {
				cl.fillTicks(t, name)
			}
			at := func(m int) time.Time { return start.Add(time.Duration(m) * time.Minute) }
			adv(3 * time.Minute)
			for _, name := range names {
				got := cl.waitSchedule(t, name, []string{"blocked_reason", "next_at", "skipped_count", "last_scheduled_at"}, func(v []*osmiav1.Value) bool {
					return v[0].GetStringValue() == "BUFFER_FULL"
				})
				if !atOf(got[1]).Equal(at(1)) || got[2].GetUint64Value() != 0 || got[3].GetTimestampValue() != nil {
					t.Fatalf("the waiting schedule %s has next_at, skipped_count, and last_scheduled_at %v, want %v, 0, and NULL", name, got[1:], at(1))
				}
				if got := scheduleSeries(t, s, "osmia_schedule_overdue_seconds", name); !mapsEqual(got, map[string]float64{"": 120}) {
					t.Errorf("osmia_schedule_overdue_seconds of %s = %v, want 120", name, got)
				}
			}
			cs := cl.consume(t, "acked")
			cs.credit(t, 1)
			cl.settleOK(t, ackAction(cs.next(t).GetReceipt()))
			got := cl.waitSchedule(t, "acked", []string{"blocked_reason", "skipped_count", "last_skip_reason", "last_scheduled_at"}, func(v []*osmiav1.Value) bool {
				return v[1].GetUint64Value() == 2
			})
			if got[0].GetStringValue() != "" || got[2].GetStringValue() != "MISSED" || !atOf(got[3]).Equal(at(3)) {
				t.Fatalf("after the ACK, the state of acked is %v, want no wait, 2 MISSED, and %v", got, at(3))
			}
			if times := cl.tickTimes(t, "acked", "cron"); !slices.Equal(times, []time.Time{at(3)}) {
				t.Fatalf("after the ACK, the cron ticks of acked are %v, want the one of %v", times, at(3))
			}
			if got := scheduleSeries(t, s, "osmia_schedule_skipped_total", "acked"); !mapsEqual(got, map[string]float64{"reason=missed;": 2, "reason=still_running;": 0}) {
				t.Errorf("osmia_schedule_skipped_total of acked = %v, want 2 missed", got)
			}
			if got := scheduleSeries(t, s, "osmia_schedule_overdue_seconds", "acked"); !mapsEqual(got, map[string]float64{"": 0}) {
				t.Errorf("osmia_schedule_overdue_seconds of acked after the ACK = %v, want 0", got)
			}
			cl.execDDL(t, sqlStep("ALTER SCHEDULE altered SET max_bytes = 2MiB"))
			cl.waitSkipped(t, "altered", 2)
			if times := cl.tickTimes(t, "altered", "cron"); !slices.Equal(times, []time.Time{at(3)}) {
				t.Fatalf("after the ALTER that raised max_bytes, the cron ticks of altered are %v, want the one of %v", times, at(3))
			}
			controlled(t, cl, "PAUSE SCHEDULE paused", true)
			got = cl.scheduleStat(t, "paused", "state", "blocked_reason", "next_at", "skipped_count", "last_skip_reason", "last_scheduled_at")
			if got[0].GetStringValue() != "PAUSED" || got[1].GetTimestampValue() != nil || got[1].GetStringValue() != "" || got[2].GetTimestampValue() != nil ||
				got[3].GetUint64Value() != 3 || got[4].GetStringValue() != "MISSED" || !atOf(got[5]).Equal(at(3)) {
				t.Fatalf("after PAUSE SCHEDULE of the waiting schedule, its state is %v, want PAUSED, no wait, no next_at, and 3 MISSED up to %v", got, at(3))
			}
			if got := scheduleSeries(t, s, "osmia_schedule_overdue_seconds", "paused"); !mapsEqual(got, map[string]float64{"": 0}) {
				t.Errorf("osmia_schedule_overdue_seconds of the paused schedule = %v, want 0", got)
			}
		},
	})
}

// PAUSE SCHEDULE stops the firing at its commit, and a second PAUSE changes
// nothing. While the Schedule is paused, no time fires and none counts, and
// TRIGGER SCHEDULE and Consume work. RESUME SCHEDULE fires from the first
// time after its commit, and a RESUME of a Schedule that runs changes
// nothing and keeps that anchor. An ALTER SCHEDULE that changes cron and
// time_zone fires the new rule from the first time after its commit.
func TestScheduleAutofirePausesAndResumes(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("Consume requires bidirectional streaming over gRPC"),
		config: InMemoryOnly("the test checks that no time fires while the Schedule is paused, which AdvanceClock runs at once"),
		send:   BatchOnly("PAUSE and RESUME go through Control, which no send mode changes"),
		run: func(t *testing.T, c combination) {
			s, start, adv := startClockControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			at := func(d time.Duration) time.Time { return start.Add(d) }
			cl.execDDL(t, sqlStep("CREATE SCHEDULE s SET cron = '* * * * *'"))
			adv(time.Minute)
			adv(150 * time.Second)
			if got := cl.scheduleStat(t, "s", "skipped_count", "last_scheduled_at"); got[0].GetUint64Value() != 2 || !atOf(got[1]).Equal(at(3*time.Minute)) {
				t.Fatalf("before the PAUSE, skipped_count and last_scheduled_at are %v, want 2 and %v", got, at(3*time.Minute))
			}
			controlled(t, cl, "PAUSE SCHEDULE s", true)
			controlled(t, cl, "PAUSE SCHEDULE s", false)
			got := cl.scheduleStat(t, "s", "state", "paused_at", "next_at")
			if got[0].GetStringValue() != "PAUSED" || !atOf(got[1]).Equal(at(210*time.Second)) || got[2].GetTimestampValue() != nil {
				t.Fatalf("after PAUSE SCHEDULE, the state is %v, want PAUSED at %v with no next_at", got, at(210*time.Second))
			}
			adv(10 * time.Minute)
			if got := cl.scheduleStat(t, "s", "skipped_count", "last_scheduled_at"); got[0].GetUint64Value() != 2 || !atOf(got[1]).Equal(at(3*time.Minute)) {
				t.Fatalf("while paused, skipped_count and last_scheduled_at are %v, want them as before the PAUSE", got)
			}
			counted(t, "the TRIGGER SCHEDULE while paused", cl.emitIn(t, "", sqlStep("TRIGGER SCHEDULE s")), 1)
			cs := cl.consume(t, "s")
			for range 2 {
				cs.credit(t, 1)
				cl.settleOK(t, ackAction(cs.next(t).GetReceipt()))
			}
			if got := cl.tickTimes(t, "s", "cron"); len(got) != 0 {
				t.Fatalf("while paused, the cron ticks are %v, want none", got)
			}
			controlled(t, cl, "RESUME SCHEDULE s", true)
			resumed := at(13*time.Minute + 30*time.Second)
			if got := cl.scheduleStat(t, "s", "state", "next_at"); got[0].GetStringValue() != "ACTIVE" || !atOf(got[1]).Equal(at(14*time.Minute)) {
				t.Fatalf("after RESUME SCHEDULE at %v, the state is %v, want ACTIVE with next_at %v", resumed, got, at(14*time.Minute))
			}
			adv(20 * time.Second)
			controlled(t, cl, "RESUME SCHEDULE s", false)
			adv(20 * time.Second)
			if got := cl.tickTimes(t, "s", "cron"); !slices.Equal(got, []time.Time{at(14 * time.Minute)}) {
				t.Fatalf("after the RESUME, the cron ticks are %v, want the one of %v", got, at(14*time.Minute))
			}
			if got := cl.scheduleStat(t, "s", "skipped_count"); got[0].GetUint64Value() != 2 {
				t.Fatalf("after the RESUME, skipped_count is %v, want 2: no time of the pause counts", got[0])
			}
			adv(2 * time.Minute)
			got = cl.scheduleStat(t, "s", "skipped_count", "last_skip_reason", "last_scheduled_at")
			if got[0].GetUint64Value() != 4 || got[1].GetStringValue() != "STILL_RUNNING" || !atOf(got[2]).Equal(at(16*time.Minute)) {
				t.Fatalf("with the cron tick of %v pending, the state is %v, want 4 skipped, STILL_RUNNING, up to %v", at(14*time.Minute), got, at(16*time.Minute))
			}
			cl.execDDL(t, sqlStep("ALTER SCHEDULE s SET cron = '0 * * * *', time_zone = 'Asia/Kolkata'"))
			if got := cl.scheduleStat(t, "s", "next_at"); !atOf(got[0]).Equal(at(30 * time.Minute)) {
				t.Fatalf("after the ALTER to the hours of Asia/Kolkata, next_at is %v, want %v", got[0], at(30*time.Minute))
			}
		},
	})
}

// skipCounts returns system.schedule_stats.skipped_count and the series of
// osmia_schedule_skipped_total of the Schedule name.
func skipCounts(t *testing.T, s *osmiaServer, cl *client, name string) (uint64, map[string]float64) {
	t.Helper()
	return cl.scheduleStat(t, name, "skipped_count")[0].GetUint64Value(), scheduleSeries(t, s, "osmia_schedule_skipped_total", name)
}

// A restart keeps skipped_count of system.schedule_stats, the state of the
// firing, and its anchor: the firing goes on from the last counted time,
// and fires no time twice. osmia_schedule_skipped_total counts from 0 on
// the node that starts.
func TestScheduleAutofireCountsSurviveARestart(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("the counts do not depend on the entry point"),
		config: DiskOnly("a restart keeps the state only on a disk"),
		send:   BatchOnly("the test sends DDL alone, and reads the views"),
		run: func(t *testing.T, c combination) {
			dir := t.TempDir()
			args := []string{"--listen", listenAnyPort, "--data-dir", dir}
			start, err := time.Parse(time.RFC3339, clockStart)
			if err != nil {
				t.Fatal(err)
			}
			at := func(m int) time.Time { return start.Add(time.Duration(m) * time.Minute) }
			open := func(now time.Time) (*osmiaServer, *client, func(string) map[string]any) {
				t.Helper()
				p, ask := startAsked(t, args)
				ask(`{"op":"resume"}`)
				ask(`{"op":"clock","name":"` + faultOSClock + `","set":"` + now.Format(time.RFC3339) + `"}`)
				s := awaitServer(t, p)
				return s, newClient(t, s, c.entryPoint), ask
			}
			s, cl, ask := open(start)
			cl.execDDL(t, sqlStep("CREATE SCHEDULE s SET cron = '* * * * *'"))
			ask(`{"op":"clock","name":"` + faultOSClock + `","advance":"1m"}`)
			cl.waitSchedule(t, "s", []string{"last_scheduled_at"}, func(v []*osmiav1.Value) bool { return atOf(v[0]).Equal(at(1)) })
			ask(`{"op":"clock","name":"` + faultOSClock + `","advance":"2m"}`)
			cl.waitSkipped(t, "s", 2)
			if n, series := skipCounts(t, s, cl, "s"); n != 2 || !mapsEqual(series, map[string]float64{"reason=missed;": 1, "reason=still_running;": 1}) {
				t.Fatalf("before the restart, skipped_count and osmia_schedule_skipped_total are %d and %v, want 2 and 1 of each reason", n, series)
			}
			stopDiskServer(t, s)
			s, cl, ask = open(at(3))
			if n, series := skipCounts(t, s, cl, "s"); n != 2 || !mapsEqual(series, map[string]float64{"reason=missed;": 0, "reason=still_running;": 0}) {
				t.Fatalf("after the restart, skipped_count and osmia_schedule_skipped_total are %d and %v, want 2 and 0", n, series)
			}
			if got := cl.scheduleStat(t, "s", "last_scheduled_at", "next_at"); !atOf(got[0]).Equal(at(3)) || !atOf(got[1]).Equal(at(4)) {
				t.Fatalf("after the restart, last_scheduled_at and next_at are %v, want %v and %v", got, at(3), at(4))
			}
			ask(`{"op":"clock","name":"` + faultOSClock + `","advance":"1m"}`)
			cl.waitSkipped(t, "s", 3)
			if n, series := skipCounts(t, s, cl, "s"); n != 3 || !mapsEqual(series, map[string]float64{"reason=missed;": 0, "reason=still_running;": 1}) {
				t.Fatalf("after a time skipped since the restart, the counts are %d and %v, want 3 and 1 still running", n, series)
			}
			if got := cl.tickTimes(t, "s", "cron"); !slices.Equal(got, []time.Time{at(1)}) {
				t.Fatalf("the cron ticks are %v, want the one of %v", got, at(1))
			}
		},
	})
}
