package check

import (
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// schedHist builds the committed entries of one Schedule of the id
// cronSchedID, whose cron expression fires each minute, for the checks of the
// Schedules, and runs the checks on each entry: an entry of Meta that
// writes a definition, and the entries of the Global Shard that catch up
// with it, fire, and settle ticks.
type schedHist struct {
	t   *testing.T
	c   *TxChecker
	lsn logentry.LSN
	// base is the time of minute 0, def the definition that Meta committed
	// last, state the state of the firing, and ticks the ticks so far.
	base  time.Time
	def   catalog.Schedule
	state streamkey.ScheduleState
	ticks int
	// events is the number of the events of the history, and commits the
	// operation of each entry of an operation.
	events  int
	commits map[logentry.LSN]int
}

const cronSchedID catalog.ObjectID = 900

func newSchedHist(t *testing.T) *schedHist {
	c := &TxChecker{
		streams: newStreamChecker(), consumers: newConsumerChecker(), schedules: newScheduleChecker(),
		leaderTime: map[logentry.LSN]time.Time{}, shardOf: map[logentry.LSN]ids.ShardID{}, scenes: Scenes{},
		multiAssigned: map[logentry.LSN]bool{}, sendsOf: map[logentry.LSN][]int{},
	}
	h := &schedHist{t: t, c: c, base: time.Date(2026, 3, 1, 9, 0, 0, 0, time.UTC), commits: map[logentry.LSN]int{}}
	h.def = *defaultSchedule(cronSchedID)
	h.def.Cron = "* * * * *"
	return h
}

// at returns the time of minute m and second s.
func (h *schedHist) at(m, s int) time.Time {
	return h.base.Add(time.Duration(m)*time.Minute + time.Duration(s)*time.Second)
}

// entry runs the checks of the Schedules on an entry of the shard at the
// leader time at, with the changes ch and the events appended.
func (h *schedHist) entry(shard string, at time.Time, i int, ch *entryChanges, appended ...*committedEvent) {
	h.t.Helper()
	h.lsn++
	h.c.lsns = append(h.c.lsns, h.lsn)
	h.c.leaderTime[h.lsn], h.c.shardOf[h.lsn] = at, ids.ShardID(shard)
	h.c.streams.appended[h.lsn] = appended
	for _, ce := range appended {
		ce.lsn = h.lsn
		h.c.streams.byID[ce.event.EventID] = ce
	}
	if ch.schedules == nil {
		ch.schedules = map[catalog.ObjectID]*catalog.Schedule{}
	}
	if err := h.c.applySchedules(h.lsn, i, ch); err != nil {
		h.t.Fatal(err)
	}
}

// commitDef commits the definition d at the time at on Meta, and catches
// the Global Shard up with it at the same time, with the state st of a
// change that ends a rule, or with no state.
func (h *schedHist) commitDef(at time.Time, d catalog.Schedule, st *streamkey.ScheduleState) {
	h.t.Helper()
	h.def = d
	meta := &entryChanges{schedules: map[catalog.ObjectID]*catalog.Schedule{cronSchedID: &d}, scheduleNames: map[string]catalog.ObjectID{}}
	if h.lsn == 0 {
		meta.scheduleNames["s"] = cronSchedID
	}
	h.entry(string(shardmap.MetaID), at, -1, meta)
	global := &entryChanges{schedules: map[catalog.ObjectID]*catalog.Schedule{cronSchedID: &d}}
	if st != nil {
		h.state = *st
		global.schedState = []logentry.Mutation{logentry.TablePut{Key: streamkey.ScheduleStateKey(ids.ObjectID(uint64(cronSchedID))), Value: streamkey.EncodeScheduleState(*st)}}
	}
	h.entry(string(shardmap.GlobalID), at, -1, global)
}

// create creates the Schedule at the time at.
func (h *schedHist) create(at time.Time) {
	d := h.def
	d.Anchor = catalog.StampAt(ids.EpochMicrosOf(at))
	h.commitDef(at, d, nil)
}

// tick returns a tick of the trigger with the scheduled time sched,
// emitted at emitted, and makes it wait for a delivery.
func (h *schedHist) tick(trigger logentry.TickTrigger, sched, emitted time.Time) *committedEvent {
	h.ticks++
	id := [16]byte{0xee, byte(h.ticks)}
	ce := &committedEvent{stream: logentry.StreamID(cronSchedID), event: logentry.StreamEvent{
		EventID: id, HasTick: true, Trigger: trigger, ScheduledAt: sched.UnixMicro(), EmittedAt: emitted.UnixMicro(), VisibleAt: emitted.UnixMicro(),
	}}
	h.group().pending[id] = &cval{id: id}
	return ce
}

// group returns the ticks of the Schedule that are not settled.
func (h *schedHist) group() *cgroupState {
	return h.c.consumers.shard(string(shardmap.GlobalID)).group(cgroup{consumer: ids.ObjectID(uint64(cronSchedID)), tenant: keyspace.NoTenant()})
}

// settle settles the tick ce: it moves to the DLQ with dlq, and leaves
// otherwise.
func (h *schedHist) settle(ce *committedEvent, dlq bool) {
	g := h.group()
	delete(g.pending, ce.event.EventID)
	if dlq {
		g.dlq[ce.event.EventID] = &cval{id: ce.event.EventID}
	}
	h.entry(string(shardmap.GlobalID), h.c.leaderTime[h.lsn], -1, &entryChanges{})
}

// fire commits an entry of the firing at the time at that counts up to the
// minute last, with missed and still more skipped times, and appends the
// cron ticks of the scheduled times ticks. last < 0 counts nothing.
func (h *schedHist) fire(at time.Time, last int, missed, still uint64, ticks ...time.Time) []*committedEvent {
	h.t.Helper()
	st := h.state
	if last >= 0 {
		st.HasLastScheduled, st.LastScheduledMicros = true, ids.EpochMicros(h.at(last, 0).UnixMicro())
	}
	st.SkippedMissedCount += missed
	st.SkippedStillRunningCount += still
	switch {
	case still > 0:
		st.LastSkipReason = streamkey.SkipStillRunning
	case missed > 0:
		st.LastSkipReason = streamkey.SkipMissed
	}
	h.state = st
	var appended []*committedEvent
	for _, s := range ticks {
		appended = append(appended, h.tick(logentry.TickCron, s, at))
	}
	h.entry(string(shardmap.GlobalID), at, -1, &entryChanges{schedState: []logentry.Mutation{logentry.TablePut{Key: streamkey.ScheduleStateKey(ids.ObjectID(uint64(cronSchedID))), Value: streamkey.EncodeScheduleState(st)}}}, appended...)
	return appended
}

// pause pauses the Schedule at the time at, whose change counts up to the
// minute last with missed more missed times; last < 0 counts nothing.
func (h *schedHist) pause(at time.Time, last int, missed uint64) {
	d := h.def
	d.Paused, d.PausedAtMicros = true, at.UnixMicro()
	st := h.state
	if last >= 0 {
		st.HasLastScheduled, st.LastScheduledMicros = true, ids.EpochMicros(h.at(last, 0).UnixMicro())
	}
	st.SkippedMissedCount += missed
	if missed > 0 {
		st.LastSkipReason = streamkey.SkipMissed
	}
	h.commitDef(at, d, &st)
}

// pauseMeta pauses the Schedule at the time at on Meta, and the Global
// Shard does not catch up with it.
func (h *schedHist) pauseMeta(at time.Time) {
	h.t.Helper()
	h.def.Paused, h.def.PausedAtMicros = true, at.UnixMicro()
	d := h.def
	h.entry(string(shardmap.MetaID), at, -1, &entryChanges{schedules: map[catalog.ObjectID]*catalog.Schedule{cronSchedID: &d}})
}

// op adds an operation that sent req from the next event to the event
// after it, and succeeded with res.
func (h *schedHist) op(req *history.Request, res *history.Response) int {
	i := len(h.c.ops)
	h.c.ops = append(h.c.ops, history.Op{ID: i, Request: req, Outcome: history.OK, Response: res, Invoked: h.events + 1, Ended: h.events + 2})
	h.events += 2
	return i
}

// marker adds a batch that inserts a marker, whose entry the Global Shard
// commits at the time at.
func (h *schedHist) marker(at time.Time) {
	h.t.Helper()
	i := h.op(&history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{workload.MarkerStep(int64(1 + len(h.c.ops)))}}}, &history.Response{Results: []history.StepResult{{}}})
	h.entry(string(shardmap.GlobalID), at, -1, &entryChanges{})
	h.commits[h.lsn] = i
}

// control records action of the Schedule, sent at the next event, which
// ended with o, count, and changed at the event after it.
func (h *schedHist) control(action string, o history.Outcome, count uint64, changed bool) {
	h.c.consumes = append(h.c.consumes, history.ConsumeRecord{Index: len(h.c.consumes), At: h.events + 2, Kind: history.ConsumeControl, Consumer: "s", Control: &history.ControlRecord{
		Action: action, Kind: workload.KindSchedule, Invoked: h.events + 1, Before: len(h.c.consumes), Outcome: o, Count: count, Changed: changed,
	}})
	h.events += 2
}

// statsRow returns a row of system.schedule_stats of the Schedule with
// state, paused_at, next_at, and no counted time.
func statsRow(state string, pausedAt, next history.Value) []history.Value {
	var n uint64
	return []history.Value{history.StringValue("s"), history.StringValue(state), pausedAt, next, history.NullValue(), history.NullValue(), {Uint64: &n}}
}

// read adds a read of system.schedule_stats that returned row.
func (h *schedHist) read(row []history.Value) {
	h.op(&history.Request{Body: history.QueryRequest{Step: history.Step{SQL: workload.ScheduleStatsSQL}}}, &history.Response{Results: []history.StepResult{{Rows: [][]history.Value{row}}}})
}

// ends runs the checks of the Schedules that need the whole run.
func (h *schedHist) ends() {
	h.t.Helper()
	h.c.byMarker, h.c.marker, h.c.groups = map[int64]int{}, make([]int64, len(h.c.ops)), nil
	if err := h.c.readRequests(); err != nil {
		h.t.Fatal(err)
	}
	maps.Copy(h.c.commitOp, h.commits)
	h.c.checkScheduleEnds()
}

// resume resumes the Schedule at the time at, with the anchor anchor.
func (h *schedHist) resume(at, anchor time.Time) {
	d := h.def
	d.Paused, d.PausedAtMicros, d.Anchor = false, 0, catalog.StampAt(ids.EpochMicrosOf(anchor))
	h.commitDef(at, d, nil)
}

// violations returns the violations of the checks, of the invariant inv
// when it is not "".
func (h *schedHist) violations(inv string) []history.Violation {
	return slices.DeleteFunc(slices.Clone(h.c.violations), func(v history.Violation) bool { return inv != "" && v.Invariant != inv })
}

// clean is a history of a Schedule by its rules: a firing, a time counted
// as 'STILL_RUNNING' while its tick waits, a tick that moves to the DLQ and
// the next time that fires, three times that pass at once, a PAUSE that
// counts the time that passed before it, and a RESUME, after which the
// next time fires.
func (h *schedHist) clean() {
	h.create(h.at(0, 10))
	first := h.fire(h.at(1, 5), 1, 0, 0, h.at(1, 0))
	h.fire(h.at(2, 5), 2, 0, 1)
	h.settle(first[0], true)
	third := h.fire(h.at(3, 5), 3, 0, 0, h.at(3, 0))
	h.settle(third[0], false)
	sixth := h.fire(h.at(6, 5), 6, 2, 0, h.at(6, 0))
	h.settle(sixth[0], false)
	h.pause(h.at(7, 30), 7, 1)
	h.resume(h.at(10, 30), h.at(10, 30))
	h.fire(h.at(11, 5), 11, 0, 0, h.at(11, 0))
}

func TestScheduleCheckAcceptsAFiringByItsRules(t *testing.T) {
	h := newSchedHist(t)
	h.clean()
	if vs := h.violations(""); len(vs) > 0 {
		t.Fatalf("the checks reported %v", vs)
	}
	if s := h.c.schedules.scenes; s[SceneScheduleStillRunning] != 1 || s[SceneScheduleMissedCollapsed] != 1 {
		t.Errorf("the scenes are %v, want one time still running and one firing of the latest of several times", s)
	}
}

// Each case changes one entry of the clean history, so that it breaks the
// invariant of the case, and the checks report it.
func TestScheduleCheckReportsEachInvariant(t *testing.T) {
	for _, tc := range []struct {
		name, inv, says string
		run             func(h *schedHist)
	}{
		{"a tick before its scheduled time", "CR-1", "after its _emitted_at", func(h *schedHist) {
			h.create(h.at(0, 10))
			h.fire(h.at(0, 30), 1, 0, 0, h.at(1, 0))
		}},
		{"a tick of no scheduled time", "CR-1", "is not a scheduled time", func(h *schedHist) {
			h.create(h.at(0, 10))
			h.fire(h.at(1, 50), 1, 0, 0, h.at(1, 30))
		}},
		{"a scheduled time that fires twice", "CR-2", "adds the cron tick", func(h *schedHist) {
			h.create(h.at(0, 10))
			first := h.fire(h.at(1, 5), -1, 0, 0, h.at(1, 0))
			h.settle(first[0], false)
			h.fire(h.at(1, 10), 1, 0, 0, h.at(1, 0))
		}},
		{"a tick for each time that passed", "CR-3", "for the latest time alone", func(h *schedHist) {
			h.create(h.at(0, 10))
			h.fire(h.at(3, 5), 3, 0, 0, h.at(1, 0), h.at(2, 0), h.at(3, 0))
		}},
		{"times missed while the firing has room", "CR-3", "with no tick and none still running", func(h *schedHist) {
			h.create(h.at(0, 10))
			h.fire(h.at(3, 5), 3, 3, 0)
		}},
		{"times of the pause counted after the RESUME", "CR-3", "as 1 cron ticks, 3 missed", func(h *schedHist) {
			h.create(h.at(0, 10))
			first := h.fire(h.at(1, 5), 1, 0, 0, h.at(1, 0))
			h.settle(first[0], false)
			h.pause(h.at(1, 30), -1, 0)
			h.resume(h.at(4, 30), h.at(1, 30))
			h.fire(h.at(5, 5), 5, 3, 0, h.at(5, 0))
		}},
		{"a PAUSE that leaves a time uncounted", "CR-3", "ends the rule", func(h *schedHist) {
			h.create(h.at(0, 10))
			h.pause(h.at(1, 30), -1, 0)
		}},
		{"a firing while paused", "CR-4", "holds the Schedule paused", func(h *schedHist) {
			h.create(h.at(0, 10))
			h.pause(h.at(0, 30), -1, 0)
			h.fire(h.at(1, 5), 1, 0, 0, h.at(1, 0))
		}},
		{"a firing while the tick before it waits", "CR-5", "is not settled and was never in the DLQ", func(h *schedHist) {
			h.create(h.at(0, 10))
			h.fire(h.at(1, 5), 1, 0, 0, h.at(1, 0))
			h.fire(h.at(2, 5), 2, 0, 0, h.at(2, 0))
		}},
		{"a manual tick that holds the firing back", "CR-5", "as still running", func(h *schedHist) {
			h.create(h.at(0, 10))
			first := h.fire(h.at(1, 5), 1, 0, 0, h.at(1, 0))
			h.settle(first[0], false)
			h.entry(string(shardmap.GlobalID), h.at(1, 20), -1, &entryChanges{}, h.tick(logentry.TickManual, h.at(1, 20), h.at(1, 20)))
			h.fire(h.at(2, 5), 2, 0, 1)
		}},
		{"a tick back from the DLQ that holds the firing back", "CR-5", "as still running", func(h *schedHist) {
			h.create(h.at(0, 10))
			first := h.fire(h.at(1, 5), 1, 0, 0, h.at(1, 0))
			h.settle(first[0], true)
			g := h.group()
			delete(g.dlq, first[0].event.EventID)
			g.pending[first[0].event.EventID] = &cval{}
			h.fire(h.at(2, 5), 2, 0, 1)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newSchedHist(t)
			tc.run(h)
			vs := h.violations(tc.inv)
			if !slices.ContainsFunc(vs, func(v history.Violation) bool { return strings.Contains(v.Message, tc.says) }) {
				t.Fatalf("the checks reported %v, want a violation of %s that says %q", h.violations(""), tc.inv, tc.says)
			}
		})
	}
}

// A read of system.schedule_stats returns a state that an entry committed.
func TestScheduleCheckReportsAReadOfAStateThatNoEntryWrote(t *testing.T) {
	h := newSchedHist(t)
	h.clean()
	row := func(last string, skipped uint64) []history.Value {
		next := h.at(12, 0).Format(time.RFC3339Nano)
		return []history.Value{history.StringValue("s"), history.StringValue(stateActive), history.NullValue(), {Timestamp: &next}, history.NullValue(), {Timestamp: &last}, {Uint64: &skipped}}
	}
	op := history.Op{ID: 7}
	h.c.checkStatsRow(op, row(h.at(6, 0).Format(time.RFC3339Nano), 3), nil)
	if vs := h.violations(""); len(vs) > 0 {
		t.Fatalf("a read of a committed state got %v", vs)
	}
	h.c.checkStatsRow(op, row(h.at(6, 0).Format(time.RFC3339Nano), 4), nil)
	if vs := h.violations("CR-3"); len(vs) != 1 {
		t.Fatalf("a read of a state that no entry wrote got %v, want one violation of CR-3", h.violations(""))
	}
}

// pausedWithoutGlobal is a history in which a PAUSE answers OK, and the
// Global Shard never catches up with it: its catalog holds the Schedule
// active. A batch after the answer, a firing at minute 2 when fire, a batch
// before the RESUME, and the RESUME follow.
func (h *schedHist) pausedWithoutGlobal(fire bool) {
	h.create(h.at(0, 10))
	first := h.fire(h.at(1, 5), 1, 0, 0, h.at(1, 0))
	h.settle(first[0], false)
	h.marker(h.at(1, 20))
	h.pauseMeta(h.at(1, 30))
	h.control(workload.ActionPause, history.OK, 0, true)
	h.marker(h.at(1, 40))
	if fire {
		h.fire(h.at(2, 5), 2, 0, 0, h.at(2, 0))
	}
	h.marker(h.at(2, 10))
	h.control(workload.ActionResume, history.OK, 0, true)
}

// A firing that the Global Shard commits after a PAUSE answered and before
// the RESUME was sent breaks CR-4, also when the catalog of the Global
// Shard holds the Schedule active.
func TestScheduleCheckReportsAFiringAfterAPauseAnswered(t *testing.T) {
	h := newSchedHist(t)
	h.pausedWithoutGlobal(true)
	if vs := h.violations(""); len(vs) > 0 {
		t.Fatalf("the checks of the entries reported %v", vs)
	}
	h.ends()
	vs := h.violations("CR-4")
	if len(vs) != 1 || !strings.Contains(vs[0].Message, "after the PAUSE SCHEDULE of record 0 of the Consumers answered") {
		t.Fatalf("the checks reported %v, want one violation of CR-4 of the firing after the PAUSE", h.violations(""))
	}
}

// A firing that the Global Shard may have committed before the PAUSE
// answered, or after the RESUME was sent, keeps CR-4.
func TestScheduleCheckAcceptsAFiringOutsideAPausedWindow(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  func(h *schedHist)
	}{
		{"before the answer", func(h *schedHist) {
			h.create(h.at(0, 10))
			h.marker(h.at(0, 20))
			h.pauseMeta(h.at(1, 30))
			h.fire(h.at(1, 35), 1, 0, 0, h.at(1, 0))
			h.control(workload.ActionPause, history.OK, 0, true)
			h.marker(h.at(1, 40))
			h.control(workload.ActionResume, history.OK, 0, true)
		}},
		{"after the RESUME was sent", func(h *schedHist) {
			h.create(h.at(0, 10))
			h.pauseMeta(h.at(0, 30))
			h.control(workload.ActionPause, history.OK, 0, true)
			h.marker(h.at(0, 40))
			h.control(workload.ActionResume, history.Unknown, 0, false)
			h.fire(h.at(1, 5), 1, 0, 0, h.at(1, 0))
			h.marker(h.at(1, 10))
		}},
		{"with no answer of the PAUSE", func(h *schedHist) {
			h.create(h.at(0, 10))
			h.pauseMeta(h.at(0, 30))
			h.control(workload.ActionPause, history.Unknown, 0, false)
			h.marker(h.at(0, 40))
			h.fire(h.at(1, 5), 1, 0, 0, h.at(1, 0))
			h.marker(h.at(1, 10))
		}},
		{"with no batch after the answer before it", func(h *schedHist) {
			h.create(h.at(0, 10))
			h.pauseMeta(h.at(0, 30))
			h.control(workload.ActionPause, history.OK, 0, true)
			h.fire(h.at(1, 5), 1, 0, 0, h.at(1, 0))
			h.marker(h.at(1, 10))
			h.control(workload.ActionResume, history.OK, 0, true)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newSchedHist(t)
			tc.run(h)
			h.ends()
			if vs := h.violations(""); len(vs) > 0 {
				t.Fatalf("the checks reported %v", vs)
			}
		})
	}
}

// The answers of PAUSE and RESUME SCHEDULE and the reads of
// system.schedule_stats between them keep CR-4.
func TestScheduleCheckReportsEachPauseAnswerAndRead(t *testing.T) {
	stamp := func(at time.Time) history.Value {
		s := at.Format(time.RFC3339Nano)
		return history.Value{Timestamp: &s}
	}
	for _, tc := range []struct {
		name, says string
		run        func(h *schedHist)
	}{
		{"a count that is not 0", "with the count 2", func(h *schedHist) {
			h.control(workload.ActionPause, history.OK, 2, true)
		}},
		{"a PAUSE of a paused Schedule that changed it", "succeeded with changed true", func(h *schedHist) {
			h.control(workload.ActionPause, history.OK, 0, true)
			h.control(workload.ActionPause, history.OK, 0, true)
		}},
		{"a RESUME of an active Schedule that changed it", "succeeded with changed true", func(h *schedHist) {
			h.control(workload.ActionResume, history.OK, 0, true)
		}},
		{"a PAUSE of an active Schedule that did not change it", "succeeded with changed false", func(h *schedHist) {
			h.control(workload.ActionPause, history.OK, 0, false)
		}},
		{"a read of ACTIVE while paused", "which was PAUSED", func(h *schedHist) {
			h.control(workload.ActionPause, history.OK, 0, true)
			h.read(statsRow(stateActive, history.NullValue(), stamp(h.at(1, 0))))
		}},
		{"a read of PAUSED with no paused_at", "which was PAUSED", func(h *schedHist) {
			h.control(workload.ActionPause, history.OK, 0, true)
			h.read(statsRow(StatePaused, history.NullValue(), history.NullValue()))
		}},
		{"a read of a next time while paused", "a paused Schedule has no next time", func(h *schedHist) {
			h.control(workload.ActionPause, history.OK, 0, true)
			h.read(statsRow(StatePaused, stamp(h.at(0, 30)), stamp(h.at(1, 0))))
		}},
		{"a read of no next time while active", "read no next_at", func(h *schedHist) {
			h.read(statsRow(stateActive, history.NullValue(), history.NullValue()))
		}},
		{"two paused times in one window", "in the same paused window", func(h *schedHist) {
			h.control(workload.ActionPause, history.OK, 0, true)
			h.read(statsRow(StatePaused, stamp(h.at(0, 30)), history.NullValue()))
			h.control(workload.ActionPause, history.OK, 0, false)
			h.read(statsRow(StatePaused, stamp(h.at(0, 40)), history.NullValue()))
		}},
		{"a read of PAUSED after the RESUME", "which was ACTIVE", func(h *schedHist) {
			h.control(workload.ActionPause, history.OK, 0, true)
			h.control(workload.ActionResume, history.OK, 0, true)
			h.read(statsRow(StatePaused, stamp(h.at(0, 30)), history.NullValue()))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newSchedHist(t)
			h.create(h.at(0, 10))
			tc.run(h)
			h.ends()
			vs := h.violations("CR-4")
			if !slices.ContainsFunc(vs, func(v history.Violation) bool { return strings.Contains(v.Message, tc.says) }) {
				t.Fatalf("the checks reported %v, want a violation of CR-4 that says %q", h.violations(""), tc.says)
			}
		})
	}
	h := newSchedHist(t)
	h.create(h.at(0, 10))
	h.read(statsRow(stateActive, history.NullValue(), stamp(h.at(1, 0))))
	h.control(workload.ActionPause, history.OK, 0, true)
	h.read(statsRow(StatePaused, stamp(h.at(0, 30)), history.NullValue()))
	h.control(workload.ActionPause, history.OK, 0, false)
	h.read(statsRow(StatePaused, stamp(h.at(0, 30)), history.NullValue()))
	h.control(workload.ActionResume, history.OK, 0, true)
	h.read(statsRow(stateActive, history.NullValue(), stamp(h.at(1, 0))))
	h.control(workload.ActionResume, history.OK, 0, false)
	h.ends()
	if vs := h.violations(""); len(vs) > 0 {
		t.Fatalf("answers and reads by the rules got %v", vs)
	}
}

// The oracle walks the minutes of the wall clock of the time zone.
func TestScheduleOracleWalksTheMinutesOfTheWallClock(t *testing.T) {
	at := func(s string) int64 {
		v, err := time.Parse(time.RFC3339, s)
		if err != nil {
			t.Fatal(err)
		}
		return v.UnixMicro()
	}
	for _, tc := range []struct {
		expr, tz, after, upTo string
		want                  []string
	}{
		{"* * * * *", "UTC", "2026-03-01T09:00:10Z", "2026-03-01T09:03:00Z", []string{"2026-03-01T09:01:00Z", "2026-03-01T09:02:00Z", "2026-03-01T09:03:00Z"}},
		{"*/2 * * * *", "Asia/Kolkata", "2026-03-01T09:00:00Z", "2026-03-01T09:05:00Z", []string{"2026-03-01T09:02:00Z", "2026-03-01T09:04:00Z"}},
		{"0 * * * *", "Asia/Kolkata", "2026-03-01T09:00:00Z", "2026-03-01T11:00:00Z", []string{"2026-03-01T09:30:00Z", "2026-03-01T10:30:00Z"}},
		{"1-59/2 9 * * 0", "Asia/Tokyo", "2026-03-01T00:00:00Z", "2026-03-01T00:04:00Z", []string{"2026-03-01T00:01:00Z", "2026-03-01T00:03:00Z"}},
		{"0 9 1 3 *", "UTC", "2026-03-01T09:00:00Z", "2026-03-01T10:00:00Z", nil},
	} {
		got, err := scheduleOracle(tc.expr, tc.tz, at(tc.after), at(tc.upTo))
		if err != nil {
			t.Fatalf("%q in %s: %v", tc.expr, tc.tz, err)
		}
		var want []int64
		for _, w := range tc.want {
			want = append(want, at(w))
		}
		if !slices.Equal(got, want) {
			t.Errorf("%q in %s after %s up to %s = %v, want %v", tc.expr, tc.tz, tc.after, tc.upTo, got, want)
		}
	}
	if _, err := scheduleOracle("* * * * *", "Europe/Paris", 0, 1); err == nil {
		t.Error("the oracle walked a time zone with daylight saving time")
	}
}
