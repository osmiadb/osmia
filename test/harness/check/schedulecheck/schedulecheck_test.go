package schedulecheck

import (
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"iter"

	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// schedHist builds the committed entries of one Schedule of the id
// cronSchedID, whose cron expression fires each minute, for the checks of the
// Schedules, and runs the checks on each entry: an entry of Meta that
// writes a definition, and the entries of the Global Shard that catch up
// with it, fire, and settle ticks.

type fakeStreamView struct {
	byID     map[[16]byte]checkcore.StreamEventView
	appended map[logentry.LSN][]checkcore.StreamEventView
	names    map[logentry.StreamID]string
}

func (f *fakeStreamView) EventByID(id [16]byte) (checkcore.StreamEventView, bool) {
	ev, ok := f.byID[id]
	return ev, ok
}
func (f *fakeStreamView) Events() iter.Seq[checkcore.StreamEventView] {
	return func(yield func(checkcore.StreamEventView) bool) {
		for _, ev := range f.byID {
			if !yield(ev) {
				return
			}
		}
	}
}
func (f *fakeStreamView) AppendedAt(lsn logentry.LSN) iter.Seq[checkcore.StreamEventView] {
	return func(yield func(checkcore.StreamEventView) bool) {
		for _, ev := range f.appended[lsn] {
			if !yield(ev) {
				return
			}
		}
	}
}
func (f *fakeStreamView) ScheduledOn(ids.ShardID) iter.Seq[checkcore.StreamEventView] {
	return func(func(checkcore.StreamEventView) bool) {}
}
func (f *fakeStreamView) HeldBytes(logentry.StreamID, ids.ShardID, checkcore.HeldScope) (uint64, bool) {
	return 0, false
}
func (f *fakeStreamView) EventTag(id [16]byte) (string, bool) {
	_, ok := f.byID[id]
	if !ok {
		return "", false
	}
	return checkcore.TickTag(checkcore.EventIDText(id)), true
}
func (f *fakeStreamView) EventType([16]byte) (string, bool)        { return "", false }
func (f *fakeStreamView) EventPayloadText([16]byte) (string, bool) { return "", false }

type fakeConsumerView struct {
	pending map[[16]byte]bool
}

func (*fakeConsumerView) ConsumerName(ids.ObjectID) (string, bool) { return "", false }
func (*fakeConsumerView) ConsumerDef(ids.ObjectID) (catalog.Consumer, bool) {
	return catalog.Consumer{}, false
}
func (*fakeConsumerView) QueueDef(catalog.ObjectID) (catalog.Queue, bool) {
	return catalog.Queue{}, false
}
func (*fakeConsumerView) HasOneTenant(string) bool                            { return false }
func (*fakeConsumerView) AckedAt(ids.ObjectID, [16]byte) (logentry.LSN, bool) { return 0, false }
func (*fakeConsumerView) DeadAt(ids.ObjectID, [16]byte) (logentry.LSN, bool)  { return 0, false }
func (f *fakeConsumerView) UnsettledTick(_ catalog.ObjectID, id [16]byte) bool {
	return f.pending[id]
}
func (f *fakeConsumerView) UnsettledTicks(catalog.ObjectID) int { return len(f.pending) }

func (f *fakeStreamView) EventsCatalog(*sqlmodel.Catalog, logentry.LSN) (*sqlmodel.Catalog, error) {
	return nil, nil
}
func (*fakeStreamView) StreamTable(string) (catalog.Table, bool) { return catalog.Table{}, false }
func (f *fakeStreamView) StreamID(name string) (logentry.StreamID, bool) {
	for id, n := range f.names {
		if n == name {
			return id, true
		}
	}
	return 0, false
}
func (f *fakeStreamView) StreamIDsOf(name string) iter.Seq[logentry.StreamID] {
	return func(yield func(logentry.StreamID) bool) {
		for id, n := range f.names {
			if n == name && !yield(id) {
				return
			}
		}
	}
}
func (f *fakeStreamView) StreamName(id logentry.StreamID) (string, bool) {
	n, ok := f.names[id]
	return n, ok
}
func (*fakeStreamView) QueueDef(catalog.ObjectID) (catalog.Queue, bool) {
	return catalog.Queue{}, false
}
func (*fakeStreamView) ConsumerDef(ids.ObjectID) (catalog.Consumer, bool) {
	return catalog.Consumer{}, false
}
func (*fakeStreamView) ScheduleDef(catalog.ObjectID) (catalog.Schedule, bool) {
	return catalog.Schedule{}, false
}
func (*fakeStreamView) EventDefAt(catalog.ObjectID, logentry.LSN) (sqlmodel.EventDef, bool) {
	return sqlmodel.EventDef{}, false
}

type schedHist struct {
	t         *testing.T
	sc        Checker
	hi        *checkcore.HistoryIndex
	idem      *checkcore.IdempotencyIndex
	f         checkcore.Findings
	streams   *fakeStreamView
	consumers *fakeConsumerView
	consumes  []history.ConsumeRecord
	lsn       logentry.LSN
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
	h := &schedHist{
		t:         t,
		sc:        NewChecker(),
		hi:        &checkcore.HistoryIndex{LeaderTime: map[logentry.LSN]time.Time{}, ShardOf: map[logentry.LSN]ids.ShardID{}, MultiAssigned: map[logentry.LSN]bool{}, SendsOf: map[logentry.LSN][]int{}, CommitOp: map[logentry.LSN]int{}, Committed: map[int][]logentry.LSN{}},
		idem:      &checkcore.IdempotencyIndex{},
		streams:   &fakeStreamView{byID: map[[16]byte]checkcore.StreamEventView{}, appended: map[logentry.LSN][]checkcore.StreamEventView{}, names: map[logentry.StreamID]string{logentry.StreamID(cronSchedID): "s"}},
		consumers: &fakeConsumerView{pending: map[[16]byte]bool{}},
		base:      time.Date(2026, 3, 1, 9, 0, 0, 0, time.UTC),
		commits:   map[logentry.LSN]int{},
	}
	h.def = *defaultSchedule(cronSchedID)
	h.def.Cron = "* * * * *"
	return h
}

func (h *schedHist) env() Env {
	return Env{History: h.hi, Idem: h.idem, EventSchema: h.streams, Streams: h.streams, Consumers: h.consumers, Findings: &h.f, Consumes: h.consumes}
}

// at returns the time of minute m and second s.
func (h *schedHist) at(m, s int) time.Time {
	return h.base.Add(time.Duration(m)*time.Minute + time.Duration(s)*time.Second)
}

// entry runs the checks of the Schedules on an entry of the shard at the
// leader time at, with the changes ch and the events appended.
func (h *schedHist) entry(shard string, at time.Time, i int, ch ApplyChanges, appended ...checkcore.StreamEventView) {
	h.t.Helper()
	h.lsn++
	h.hi.LSNs = append(h.hi.LSNs, h.lsn)
	h.hi.LeaderTime[h.lsn], h.hi.ShardOf[h.lsn] = at, ids.ShardID(shard)
	for k := range appended {
		appended[k].LSN = h.lsn
		h.streams.byID[appended[k].ID] = appended[k]
	}
	h.streams.appended[h.lsn] = appended
	if ch.Schedules == nil {
		ch.Schedules = map[catalog.ObjectID]*catalog.Schedule{}
	}
	if err := h.sc.Apply(h.env(), h.lsn, i, ch); err != nil {
		h.t.Fatal(err)
	}
}

// commitDef commits the definition d at the time at on Meta, and catches
// the Global Shard up with it at the same time, with the state st of a
// change that ends a rule, or with no state.
func (h *schedHist) commitDef(at time.Time, d catalog.Schedule, st *streamkey.ScheduleState) {
	h.t.Helper()
	h.def = d
	meta := ApplyChanges{Schedules: map[catalog.ObjectID]*catalog.Schedule{cronSchedID: &d}, ScheduleNames: map[string]catalog.ObjectID{}}
	if h.lsn == 0 {
		meta.ScheduleNames["s"] = cronSchedID
	}
	h.entry(string(shardmap.MetaID), at, -1, meta)
	global := ApplyChanges{Schedules: map[catalog.ObjectID]*catalog.Schedule{cronSchedID: &d}}
	if st != nil {
		h.state = *st
		global.SchedState = []logentry.Mutation{logentry.TablePut{Key: streamkey.ScheduleStateKey(ids.ObjectID(uint64(cronSchedID))), Value: streamkey.EncodeScheduleState(*st)}}
	}
	h.entry(string(shardmap.GlobalID), at, -1, global)
}

// create creates the Schedule at the time at.
func (h *schedHist) create(at time.Time) {
	d := h.def
	d.Anchor = catalog.CommitTimeAt(ids.EpochMicrosOf(at))
	h.commitDef(at, d, nil)
}

// tick returns a tick of the trigger with the scheduled time sched,
// emitted at emitted, and makes it wait for a delivery.
func (h *schedHist) tick(trigger logentry.TickTrigger, sched, emitted time.Time) checkcore.StreamEventView {
	h.ticks++
	id := [16]byte{0xee, byte(h.ticks)}
	ce := checkcore.StreamEventView{
		ID: id, Stream: logentry.StreamID(cronSchedID),
		ScheduledAt: sched.UnixMicro(), EmittedAt: emitted.UnixMicro(), VisibleAt: emitted.UnixMicro(),
		Tick: opt.Some(trigger),
	}
	h.consumers.pending[id] = true
	return ce
}

// settle settles the tick ce: it moves to the DLQ with dlq, and leaves
// otherwise.
func (h *schedHist) settle(ce checkcore.StreamEventView, _ bool) {
	delete(h.consumers.pending, ce.ID)
	h.entry(string(shardmap.GlobalID), h.hi.LeaderTime[h.lsn], -1, ApplyChanges{})
}

// fire commits an entry of the firing at the time at that counts up to the
// minute last, with missed and still more skipped times, and appends the
// cron ticks of the scheduled times ticks. last < 0 counts nothing.
func (h *schedHist) fire(at time.Time, last int, missed, still uint64, ticks ...time.Time) []checkcore.StreamEventView {
	h.t.Helper()
	st := h.state
	if last >= 0 {
		st.HasLastScheduled, st.LastScheduledMicros = true, ids.EpochMicros(h.at(last, 0).UnixMicro())
		if st.HasResetBase {
			st.ResetBaseMicros = st.LastScheduledMicros
		}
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
	var appended []checkcore.StreamEventView
	for _, s := range ticks {
		appended = append(appended, h.tick(logentry.TickCron, s, at))
	}
	h.entry(string(shardmap.GlobalID), at, -1, ApplyChanges{SchedState: []logentry.Mutation{logentry.TablePut{Key: streamkey.ScheduleStateKey(ids.ObjectID(uint64(cronSchedID))), Value: streamkey.EncodeScheduleState(st)}}}, appended...)
	return appended
}

// pause pauses the Schedule at the time at, whose change counts up to the
// minute last with missed more missed times; last < 0 counts nothing.
func (h *schedHist) pause(at time.Time, last int, missed uint64) {
	d := h.def
	d.PausedAt = opt.Some(ids.EpochMicrosOf(at))
	st := h.state
	if last >= 0 {
		st.HasLastScheduled, st.LastScheduledMicros = true, ids.EpochMicros(h.at(last, 0).UnixMicro())
		if st.HasResetBase {
			st.ResetBaseMicros = st.LastScheduledMicros
		}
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
	h.def.PausedAt = opt.Some(ids.EpochMicrosOf(at))
	d := h.def
	h.entry(string(shardmap.MetaID), at, -1, ApplyChanges{Schedules: map[catalog.ObjectID]*catalog.Schedule{cronSchedID: &d}})
}

// op adds an operation that sent req from the next event to the event
// after it, and succeeded with res.
func (h *schedHist) op(req *history.Request, res *history.Response) int {
	i := len(h.hi.Ops)
	h.hi.Ops = append(h.hi.Ops, history.Op{ID: i, Request: req, Outcome: history.OK, Response: res, Invoked: h.events + 1, Ended: h.events + 2})
	h.events += 2
	return i
}

// marker adds a batch that inserts a marker, whose entry the Global Shard
// commits at the time at.
func (h *schedHist) marker(at time.Time) {
	h.t.Helper()
	i := h.op(&history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{workload.MarkerStep(int64(1 + len(h.hi.Ops)))}}}, &history.Response{Results: []history.StepResult{{}}})
	h.entry(string(shardmap.GlobalID), at, -1, ApplyChanges{})
	h.commits[h.lsn] = i
}

// control records action of the Schedule, sent at the next event, which
// ended with o, count, and changed at the event after it.
func (h *schedHist) control(action string, o history.Outcome, count uint64, changed bool) {
	h.consumes = append(h.consumes, history.ConsumeRecord{Index: len(h.consumes), At: h.events + 2, Kind: history.ConsumeControl, Consumer: "s", Control: &history.ControlRecord{
		Action: action, Kind: workload.KindSchedule, Invoked: h.events + 1, Before: len(h.consumes), Outcome: o, Count: count, Changed: changed,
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
	h.idem.ByMarker, h.idem.Marker, h.idem.Groups = map[int64]int{}, make([]int64, len(h.hi.Ops)), nil
	h.hi.Statements = make([][]syntax.Statement, len(h.hi.Ops))
	for i, op := range h.hi.Ops {
		if op.Request == nil {
			continue
		}
		for _, st := range op.Request.Steps() {
			p, err := syntax.Parse(st.SQL)
			if err != nil {
				h.t.Fatal(err)
			}
			h.hi.Statements[i] = append(h.hi.Statements[i], p.Statement)
		}
	}
	maps.Copy(h.hi.CommitOp, h.commits)
	h.sc.CheckEnds(h.env())
}

// resume resumes the Schedule at the time at, with the anchor anchor.
func (h *schedHist) resume(at, anchor time.Time) {
	d := h.def
	d.PausedAt, d.Anchor = opt.None[ids.EpochMicros](), catalog.CommitTimeAt(ids.EpochMicrosOf(anchor))
	h.commitDef(at, d, nil)
}

// violations returns the violations of the checks, of the invariant inv
// when it is not "".
func (h *schedHist) violations(inv string) []history.Violation {
	return slices.DeleteFunc(slices.Clone(h.f.Violations()), func(v history.Violation) bool { return inv != "" && v.Invariant != inv })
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
	if s := h.sc.scenes; s[SceneScheduleStillRunning] != 1 || s[SceneScheduleMissedCollapsed] != 1 {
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
			h.entry(string(shardmap.GlobalID), h.at(1, 20), -1, ApplyChanges{}, h.tick(logentry.TickManual, h.at(1, 20), h.at(1, 20)))
			h.fire(h.at(2, 5), 2, 0, 1)
		}},
		{"a tick back from the DLQ that holds the firing back", "CR-5", "as still running", func(h *schedHist) {
			h.create(h.at(0, 10))
			first := h.fire(h.at(1, 5), 1, 0, 0, h.at(1, 0))
			h.settle(first[0], true)
			h.consumers.pending[first[0].ID] = true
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
		return []history.Value{history.StringValue("s"), history.StringValue(checkcore.StateActive), history.NullValue(), {Timestamp: &next}, history.NullValue(), {Timestamp: &last}, {Uint64: &skipped}}
	}
	op := history.Op{ID: 7}
	h.sc.checkStatsRow(h.env(), op, row(h.at(6, 0).Format(time.RFC3339Nano), 3), nil)
	if vs := h.violations(""); len(vs) > 0 {
		t.Fatalf("a read of a committed state got %v", vs)
	}
	h.sc.checkStatsRow(h.env(), op, row(h.at(6, 0).Format(time.RFC3339Nano), 4), nil)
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
			h.read(statsRow(checkcore.StateActive, history.NullValue(), stamp(h.at(1, 0))))
		}},
		{"a read of PAUSED with no paused_at", "which was PAUSED", func(h *schedHist) {
			h.control(workload.ActionPause, history.OK, 0, true)
			h.read(statsRow(checkcore.StatePaused, history.NullValue(), history.NullValue()))
		}},
		{"a read of a next time while paused", "a paused Schedule has no next time", func(h *schedHist) {
			h.control(workload.ActionPause, history.OK, 0, true)
			h.read(statsRow(checkcore.StatePaused, stamp(h.at(0, 30)), stamp(h.at(1, 0))))
		}},
		{"a read of no next time while active", "read no next_at", func(h *schedHist) {
			h.read(statsRow(checkcore.StateActive, history.NullValue(), history.NullValue()))
		}},
		{"two paused times in one window", "in the same paused window", func(h *schedHist) {
			h.control(workload.ActionPause, history.OK, 0, true)
			h.read(statsRow(checkcore.StatePaused, stamp(h.at(0, 30)), history.NullValue()))
			h.control(workload.ActionPause, history.OK, 0, false)
			h.read(statsRow(checkcore.StatePaused, stamp(h.at(0, 40)), history.NullValue()))
		}},
		{"a read of PAUSED after the RESUME", "which was ACTIVE", func(h *schedHist) {
			h.control(workload.ActionPause, history.OK, 0, true)
			h.control(workload.ActionResume, history.OK, 0, true)
			h.read(statsRow(checkcore.StatePaused, stamp(h.at(0, 30)), history.NullValue()))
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
	h.read(statsRow(checkcore.StateActive, history.NullValue(), stamp(h.at(1, 0))))
	h.control(workload.ActionPause, history.OK, 0, true)
	h.read(statsRow(checkcore.StatePaused, stamp(h.at(0, 30)), history.NullValue()))
	h.control(workload.ActionPause, history.OK, 0, false)
	h.read(statsRow(checkcore.StatePaused, stamp(h.at(0, 30)), history.NullValue()))
	h.control(workload.ActionResume, history.OK, 0, true)
	h.read(statsRow(checkcore.StateActive, history.NullValue(), stamp(h.at(1, 0))))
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

func TestCheckTickReadsAcceptsLowercaseTriggers(t *testing.T) {
	cronID := [16]byte{1}
	manualID := [16]byte{2}
	atCron := time.Date(2026, 3, 1, 9, 1, 0, 0, time.UTC)
	atManual := time.Date(2026, 3, 1, 9, 2, 0, 0, time.UTC)
	sql := workload.UnsettledTicksSQL("s")
	streams := &fakeStreamView{
		byID: map[[16]byte]checkcore.StreamEventView{
			cronID: {
				ID:          cronID,
				Stream:      logentry.StreamID(cronSchedID),
				ScheduledAt: atCron.UnixMicro(),
				Tick:        opt.Some(logentry.TickCron),
			},
			manualID: {
				ID:          manualID,
				Stream:      logentry.StreamID(cronSchedID),
				ScheduledAt: atManual.UnixMicro(),
				Tick:        opt.Some(logentry.TickManual),
			},
		},
		names: map[logentry.StreamID]string{logentry.StreamID(cronSchedID): "s"},
	}
	sc := NewChecker()
	sc.byName["s"] = []*scheduleTrack{{id: cronSchedID, name: "s"}}
	var f checkcore.Findings
	env := Env{
		History: &checkcore.HistoryIndex{
			Ops: []history.Op{{
				ID:      1,
				Outcome: history.OK,
				Request: &history.Request{Body: history.QueryRequest{Step: history.Step{SQL: sql}}},
				Response: &history.Response{Results: []history.StepResult{{Rows: [][]history.Value{
					{history.UUIDValue(checkcore.EventIDText(cronID)), history.Uint64Value(1), history.TimestampValue(atCron.Unix(), int32(atCron.Nanosecond())), history.StringValue("cron"), history.StringValue("pending")},
					{history.UUIDValue(checkcore.EventIDText(manualID)), history.Uint64Value(2), history.TimestampValue(atManual.Unix(), int32(atManual.Nanosecond())), history.StringValue("manual"), history.StringValue("pending")},
				}}}},
			}},
		},
		EventSchema: streams,
		Streams:     streams,
		Findings:    &f,
	}
	sc.checkTickReads(env)
	if vs := f.Violations(); len(vs) != 0 {
		t.Fatalf("checkTickReads reported %v for lowercase cron/manual triggers, want none", vs)
	}
}

func TestScheduleCheckBackgroundPauseLiquidationAndResumeBaseline(t *testing.T) {
	putState := func(st streamkey.ScheduleState) []logentry.Mutation {
		return []logentry.Mutation{logentry.TablePut{
			Key:   streamkey.ScheduleStateKey(ids.ObjectID(uint64(cronSchedID))),
			Value: streamkey.EncodeScheduleState(st),
		}}
	}
	pausedCtrl := func(at time.Time, resume opt.Val[ids.EpochMicros]) opt.Val[catalog.ControlState] {
		return opt.Some(catalog.ControlState{
			BackgroundPaused:         true,
			BackgroundPausedAtMicros: opt.Some(ids.EpochMicrosOf(at)),
			ScheduleResumeMicros:     resume,
		})
	}
	resumedCtrl := func(at time.Time) opt.Val[catalog.ControlState] {
		return opt.Some(catalog.ControlState{
			ScheduleResumeMicros: opt.Some(ids.EpochMicrosOf(at)),
		})
	}

	t.Run("bg pause with valid liquidation and resume baseline floor", func(t *testing.T) {
		h := newSchedHist(t)
		h.create(h.at(0, 10))
		// BG pause at 2m30s liquidates minutes 1 and 2.
		st := streamkey.ScheduleState{
			HasLastScheduled:    true,
			LastScheduledMicros: ids.EpochMicros(h.at(2, 0).UnixMicro()),
			SkippedMissedCount:  2,
			LastSkipReason:      streamkey.SkipMissed,
		}
		h.state = st
		h.entry(string(shardmap.GlobalID), h.at(2, 30), -1, ApplyChanges{
			SchedState:   putState(st),
			ControlState: pausedCtrl(h.at(2, 30), opt.None[ids.EpochMicros]()),
		})
		// Resume at 5m30s floors the baseline so minute 6 fires cleanly without
		// counting minutes 3, 4, or 5.
		h.entry(string(shardmap.GlobalID), h.at(5, 30), -1, ApplyChanges{
			ControlState: resumedCtrl(h.at(5, 30)),
		})
		h.fire(h.at(6, 5), 6, 0, 0, h.at(6, 0))
		if vs := h.violations(""); len(vs) != 0 {
			t.Fatalf("unexpected violations: %v", vs)
		}
	})

	t.Run("missing liquidation on active schedule with no state put reports CR-3", func(t *testing.T) {
		h := newSchedHist(t)
		h.create(h.at(0, 10))
		// Entry transitions background_paused false -> true at 2m30s with no
		// descriptor put and no ScheduleState put; minutes 1 and 2 are lost.
		h.entry(string(shardmap.GlobalID), h.at(2, 30), -1, ApplyChanges{
			ControlState: pausedCtrl(h.at(2, 30), opt.None[ids.EpochMicros]()),
		})
		vs := h.violations("CR-3")
		if len(vs) != 1 {
			t.Fatalf("violations = %v, want 1 CR-3 for missing liquidation", h.violations(""))
		}
	})

	t.Run("pause schedule while background is paused emits no liquidation", func(t *testing.T) {
		h := newSchedHist(t)
		h.create(h.at(0, 10))
		st := streamkey.ScheduleState{
			HasLastScheduled:    true,
			LastScheduledMicros: ids.EpochMicros(h.at(2, 0).UnixMicro()),
			SkippedMissedCount:  2,
			LastSkipReason:      streamkey.SkipMissed,
		}
		h.state = st
		h.entry(string(shardmap.GlobalID), h.at(2, 30), -1, ApplyChanges{
			SchedState:   putState(st),
			ControlState: pausedCtrl(h.at(2, 30), opt.None[ids.EpochMicros]()),
		})
		// PAUSE SCHEDULE at 4m30s while background is already paused emits no
		// liquidation and writes no ScheduleState put.
		paused := h.def
		paused.PausedAt = opt.Some(ids.EpochMicrosOf(h.at(4, 30)))
		h.commitDef(h.at(4, 30), paused, nil)
		if vs := h.violations(""); len(vs) != 0 {
			t.Fatalf("unexpected violations on PAUSE SCHEDULE while background paused: %v", vs)
		}
	})

	t.Run("alter schedule while background is paused emits no liquidation", func(t *testing.T) {
		h := newSchedHist(t)
		h.create(h.at(0, 10))
		st := streamkey.ScheduleState{
			HasLastScheduled:    true,
			LastScheduledMicros: ids.EpochMicros(h.at(2, 0).UnixMicro()),
			SkippedMissedCount:  2,
			LastSkipReason:      streamkey.SkipMissed,
		}
		h.state = st
		h.entry(string(shardmap.GlobalID), h.at(2, 30), -1, ApplyChanges{
			SchedState:   putState(st),
			ControlState: pausedCtrl(h.at(2, 30), opt.None[ids.EpochMicros]()),
		})
		alt := h.def
		alt.Cron = "*/2 * * * *"
		alt.Anchor = catalog.CommitTimeAt(ids.EpochMicrosOf(h.at(4, 30)))
		h.commitDef(h.at(4, 30), alt, nil)
		if vs := h.violations(""); len(vs) != 0 {
			t.Fatalf("unexpected violations on ALTER SCHEDULE while background paused: %v", vs)
		}
	})

	t.Run("counting times on alter schedule while background is paused reports CR-4", func(t *testing.T) {
		h := newSchedHist(t)
		h.create(h.at(0, 10))
		st := streamkey.ScheduleState{
			HasLastScheduled:    true,
			LastScheduledMicros: ids.EpochMicros(h.at(2, 0).UnixMicro()),
			SkippedMissedCount:  2,
			LastSkipReason:      streamkey.SkipMissed,
		}
		h.state = st
		h.entry(string(shardmap.GlobalID), h.at(2, 30), -1, ApplyChanges{
			SchedState:   putState(st),
			ControlState: pausedCtrl(h.at(2, 30), opt.None[ids.EpochMicros]()),
		})
		alt := h.def
		alt.Cron = "*/2 * * * *"
		alt.Anchor = catalog.CommitTimeAt(ids.EpochMicrosOf(h.at(4, 30)))
		bad := st
		bad.LastScheduledMicros = ids.EpochMicros(h.at(4, 0).UnixMicro())
		bad.SkippedMissedCount = 4
		h.commitDef(h.at(4, 30), alt, &bad)
		if vs := h.violations("CR-4"); len(vs) != 1 {
			t.Fatalf("violations = %v, want 1 CR-4", h.violations(""))
		}
	})

	t.Run("coalesced create and bg pause", func(t *testing.T) {
		for _, liquidate := range []bool{true, false} {
			name := "valid"
			if !liquidate {
				name = "missing liquidation"
			}
			t.Run(name, func(t *testing.T) {
				h := newSchedHist(t)
				d := h.def
				d.Anchor = catalog.CommitTimeAt(ids.EpochMicrosOf(h.at(0, 10)))
				h.def = d
				h.entry(string(shardmap.MetaID), h.at(0, 10), -1, ApplyChanges{
					ScheduleNames: map[string]catalog.ObjectID{"s": cronSchedID},
					Schedules:     map[catalog.ObjectID]*catalog.Schedule{cronSchedID: &d},
				})
				ch := ApplyChanges{
					Schedules:    map[catalog.ObjectID]*catalog.Schedule{cronSchedID: &d},
					ControlState: pausedCtrl(h.at(2, 30), opt.None[ids.EpochMicros]()),
				}
				if liquidate {
					st := streamkey.ScheduleState{
						HasLastScheduled:    true,
						LastScheduledMicros: ids.EpochMicros(h.at(2, 0).UnixMicro()),
						SkippedMissedCount:  2,
						LastSkipReason:      streamkey.SkipMissed,
					}
					ch.SchedState = putState(st)
				}
				h.entry(string(shardmap.GlobalID), h.at(2, 30), -1, ch)
				if liquidate {
					if vs := h.violations(""); len(vs) != 0 {
						t.Fatalf("unexpected violations on coalesced create+bg pause: %v", vs)
					}
					return
				}
				if vs := h.violations("CR-3"); len(vs) != 1 {
					t.Fatalf("violations = %v, want 1 CR-3", h.violations(""))
				}
			})
		}
	})

	t.Run("coalesced alter and bg pause", func(t *testing.T) {
		for _, liquidate := range []bool{true, false} {
			name := "valid"
			if !liquidate {
				name = "missing liquidation"
			}
			t.Run(name, func(t *testing.T) {
				h := newSchedHist(t)
				h.create(h.at(0, 10))
				first := h.fire(h.at(1, 5), 1, 0, 0, h.at(1, 0))
				h.settle(first[0], false)
				alt := h.def
				alt.Cron = "*/2 * * * *"
				alt.Anchor = catalog.CommitTimeAt(ids.EpochMicrosOf(h.at(2, 30)))
				h.entry(string(shardmap.MetaID), h.at(2, 30), -1, ApplyChanges{
					Schedules: map[catalog.ObjectID]*catalog.Schedule{cronSchedID: &alt},
				})
				ch := ApplyChanges{
					Schedules:    map[catalog.ObjectID]*catalog.Schedule{cronSchedID: &alt},
					ControlState: pausedCtrl(h.at(4, 30), opt.None[ids.EpochMicros]()),
				}
				// (1m..2m30s] on "* * * * *" => [2m], plus (2m30s..4m30s] on "*/2 * * * *" => [4m].
				if liquidate {
					st := h.state
					st.HasLastScheduled = true
					st.LastScheduledMicros = ids.EpochMicros(h.at(4, 0).UnixMicro())
					st.SkippedMissedCount += 2
					st.LastSkipReason = streamkey.SkipMissed
					ch.SchedState = putState(st)
				}
				h.entry(string(shardmap.GlobalID), h.at(4, 30), -1, ch)
				if liquidate {
					if vs := h.violations(""); len(vs) != 0 {
						t.Fatalf("unexpected violations on coalesced alter+bg pause: %v", vs)
					}
					return
				}
				if vs := h.violations("CR-3"); len(vs) != 1 {
					t.Fatalf("violations = %v, want 1 CR-3", h.violations(""))
				}
			})
		}
	})

	t.Run("coalesced resume and bg pause", func(t *testing.T) {
		for _, liquidate := range []bool{true, false} {
			name := "valid"
			if !liquidate {
				name = "missing liquidation"
			}
			t.Run(name, func(t *testing.T) {
				h := newSchedHist(t)
				h.create(h.at(0, 10))
				h.pause(h.at(0, 30), -1, 0)
				res := h.def
				res.PausedAt = opt.None[ids.EpochMicros]()
				res.Anchor = catalog.CommitTimeAt(ids.EpochMicrosOf(h.at(2, 10)))
				h.entry(string(shardmap.MetaID), h.at(2, 10), -1, ApplyChanges{
					Schedules: map[catalog.ObjectID]*catalog.Schedule{cronSchedID: &res},
				})
				ch := ApplyChanges{
					Schedules:    map[catalog.ObjectID]*catalog.Schedule{cronSchedID: &res},
					ControlState: pausedCtrl(h.at(4, 30), opt.None[ids.EpochMicros]()),
				}
				// (2m10s..4m30s] on "* * * * *" => [3m, 4m].
				if liquidate {
					st := h.state
					st.HasLastScheduled = true
					st.LastScheduledMicros = ids.EpochMicros(h.at(4, 0).UnixMicro())
					st.SkippedMissedCount += 2
					st.LastSkipReason = streamkey.SkipMissed
					ch.SchedState = putState(st)
				}
				h.entry(string(shardmap.GlobalID), h.at(4, 30), -1, ch)
				if liquidate {
					if vs := h.violations(""); len(vs) != 0 {
						t.Fatalf("unexpected violations on coalesced resume+bg pause: %v", vs)
					}
					return
				}
				if vs := h.violations("CR-3"); len(vs) != 1 {
					t.Fatalf("violations = %v, want 1 CR-3", h.violations(""))
				}
			})
		}
	})

	t.Run("create sync moving last_scheduled with 0 due times reports CR-3", func(t *testing.T) {
		h := newSchedHist(t)
		d := h.def
		d.Anchor = catalog.CommitTimeAt(ids.EpochMicrosOf(h.at(0, 10)))
		h.def = d
		h.entry(string(shardmap.MetaID), h.at(0, 10), -1, ApplyChanges{
			ScheduleNames: map[string]catalog.ObjectID{"s": cronSchedID},
			Schedules:     map[catalog.ObjectID]*catalog.Schedule{cronSchedID: &d},
		})
		bad := streamkey.ScheduleState{
			HasLastScheduled:    true,
			LastScheduledMicros: ids.EpochMicros(h.at(0, 20).UnixMicro()),
		}
		h.entry(string(shardmap.GlobalID), h.at(0, 20), -1, ApplyChanges{
			Schedules:  map[catalog.ObjectID]*catalog.Schedule{cronSchedID: &d},
			SchedState: putState(bad),
		})
		if vs := h.violations("CR-3"); len(vs) != 1 {
			t.Fatalf("violations = %v, want 1 CR-3", h.violations(""))
		}
	})

	t.Run("background pause moving last_scheduled with 0 due times reports CR-3", func(t *testing.T) {
		h := newSchedHist(t)
		h.create(h.at(0, 10))
		bad := streamkey.ScheduleState{
			HasLastScheduled:    true,
			LastScheduledMicros: ids.EpochMicros(h.at(0, 20).UnixMicro()),
		}
		h.entry(string(shardmap.GlobalID), h.at(0, 30), -1, ApplyChanges{
			SchedState:   putState(bad),
			ControlState: pausedCtrl(h.at(0, 30), opt.None[ids.EpochMicros]()),
		})
		if vs := h.violations("CR-3"); len(vs) != 1 {
			t.Fatalf("violations = %v, want 1 CR-3", h.violations(""))
		}
	})

	t.Run("pause then resume then pause floors liquidation at resume time", func(t *testing.T) {
		h := newSchedHist(t)
		h.create(h.at(0, 10))
		// First pause at 0:30 has 0 due times.
		h.entry(string(shardmap.GlobalID), h.at(0, 30), -1, ApplyChanges{
			ControlState: pausedCtrl(h.at(0, 30), opt.None[ids.EpochMicros]()),
		})
		// Resume at 3:30 establishes ScheduleResumeMicros = 3:30.
		h.entry(string(shardmap.GlobalID), h.at(3, 30), -1, ApplyChanges{
			ControlState: resumedCtrl(h.at(3, 30)),
		})
		// Second pause at 5:30 must liquidate only minutes 4 and 5 (not 1, 2, 3).
		st := streamkey.ScheduleState{
			HasLastScheduled:    true,
			LastScheduledMicros: ids.EpochMicros(h.at(5, 0).UnixMicro()),
			SkippedMissedCount:  2,
			LastSkipReason:      streamkey.SkipMissed,
		}
		h.entry(string(shardmap.GlobalID), h.at(5, 30), -1, ApplyChanges{
			SchedState:   putState(st),
			ControlState: pausedCtrl(h.at(5, 30), opt.Some(ids.EpochMicrosOf(h.at(3, 30)))),
		})
		if vs := h.violations(""); len(vs) != 0 {
			t.Fatalf("unexpected violations on pause->resume->pause: %v", vs)
		}
	})
}

func TestScheduleCheckResetValidationAndPostResetLifecycle(t *testing.T) {
	putState := func(st streamkey.ScheduleState) []logentry.Mutation {
		return []logentry.Mutation{logentry.TablePut{
			Key:   streamkey.ScheduleStateKey(ids.ObjectID(uint64(cronSchedID))),
			Value: streamkey.EncodeScheduleState(st),
		}}
	}
	resumedCtrl := func(at time.Time) opt.Val[catalog.ControlState] {
		return opt.Some(catalog.ControlState{
			ScheduleResumeMicros: opt.Some(ids.EpochMicrosOf(at)),
		})
	}
	resetEntry := func(h *schedHist, at, replacedAnchor time.Time, replacedResume opt.Val[ids.EpochMicros]) {
		t.Helper()
		st := h.state
		st.SetReset(ids.EpochMicrosOf(at), ids.EpochMicrosOf(replacedAnchor), replacedResume)
		h.state = st
		h.entry(string(shardmap.GlobalID), at, -1, ApplyChanges{
			SchedState: putState(st),
		})
	}

	t.Run("valid reset and second tick accepted", func(t *testing.T) {
		h := newSchedHist(t)
		h.create(h.at(20, 10))
		first := h.fire(h.at(21, 5), 21, 0, 0, h.at(21, 0))
		h.settle(first[0], false)
		resetEntry(h, h.at(0, 40), h.at(20, 10), opt.None[ids.EpochMicros]())
		if vs := h.violations(""); len(vs) != 0 {
			t.Fatalf("valid reset reported violations: %v", vs)
		}
		h.fire(h.at(1, 5), 1, 0, 0, h.at(1, 0))
		if vs := h.violations(""); len(vs) != 0 {
			t.Fatalf("second tick after reset reported violations: %v", vs)
		}
	})

	// badFiring resets the baseline of a Schedule whose anchor is ahead, and
	// then commits a firing of minute 1 whose state break changes.
	badFiring := func(h *schedHist, breakState func(st *streamkey.ScheduleState)) {
		h.create(h.at(20, 10))
		resetEntry(h, h.at(0, 40), h.at(20, 10), opt.None[ids.EpochMicros]())
		st := h.state
		st.HasLastScheduled, st.LastScheduledMicros = true, ids.EpochMicros(h.at(1, 0).UnixMicro())
		st.ResetBaseMicros = st.LastScheduledMicros
		breakState(&st)
		h.state = st
		tick := h.tick(logentry.TickCron, h.at(1, 0), h.at(1, 5))
		h.entry(string(shardmap.GlobalID), h.at(1, 5), -1, ApplyChanges{SchedState: putState(st)}, tick)
		h.settle(tick, false)
	}
	wantCR3 := func(h *schedHist, says string) {
		if !slices.ContainsFunc(h.violations("CR-3"), func(v history.Violation) bool { return strings.Contains(v.Message, says) }) {
			h.t.Fatalf("the checks reported %v, want CR-3 that says %q", h.violations(""), says)
		}
	}

	t.Run("firing that leaves the reset baseline and counts a time twice reported", func(t *testing.T) {
		h := newSchedHist(t)
		stale := ids.EpochMicrosOf(h.at(0, 40))
		badFiring(h, func(st *streamkey.ScheduleState) { st.ResetBaseMicros = stale })
		h.fire(h.at(1, 10), -1, 0, 0, h.at(1, 0))
		wantCR3(h, "leaves its reset baseline at")
	})

	t.Run("firing that drops the reset while the anchor is ahead reported", func(t *testing.T) {
		h := newSchedHist(t)
		badFiring(h, func(st *streamkey.ScheduleState) {
			st.HasResetBase, st.ResetBaseMicros, st.ReplacedAnchorMicros = false, 0, 0
		})
		wantCR3(h, "drops its reset baseline")
	})

	t.Run("second tick without reset reported", func(t *testing.T) {
		h := newSchedHist(t)
		h.create(h.at(0, 10))
		first := h.fire(h.at(21, 5), 21, 20, 0, h.at(21, 0))
		h.settle(first[0], false)
		h.fire(h.at(1, 5), 1, 0, 0, h.at(1, 0))
		vs := h.violations("CR-2")
		if len(vs) == 0 {
			t.Fatalf("second tick without reset reported %v, want CR-2", h.violations(""))
		}
	})

	t.Run("reset with no planned time between reported", func(t *testing.T) {
		h := newSchedHist(t)
		h.create(h.at(0, 10))
		first := h.fire(h.at(1, 5), 1, 0, 0, h.at(1, 0))
		h.settle(first[0], false)
		resetEntry(h, h.at(0, 40), h.at(0, 10), opt.None[ids.EpochMicros]())
		vs := h.violations("CR-3")
		if !slices.ContainsFunc(vs, func(v history.Violation) bool { return strings.Contains(v.Message, "no planned time strictly between") }) {
			t.Fatalf("reset with no planned time between reported %v, want CR-3", h.violations(""))
		}
	})

	t.Run("reset with wrong date reported", func(t *testing.T) {
		h := newSchedHist(t)
		h.create(h.at(20, 10))
		st := h.state
		st.SetReset(ids.EpochMicrosOf(h.at(0, 39)), ids.EpochMicrosOf(h.at(20, 10)), opt.None[ids.EpochMicros]())
		h.state = st
		h.entry(string(shardmap.GlobalID), h.at(0, 40), -1, ApplyChanges{SchedState: putState(st)})
		vs := h.violations("CR-3")
		if !slices.ContainsFunc(vs, func(v history.Violation) bool { return strings.Contains(v.Message, "not the entry date") }) {
			t.Fatalf("reset with wrong date reported %v, want CR-3", h.violations(""))
		}
	})

	t.Run("reset with wrong anchor reported", func(t *testing.T) {
		h := newSchedHist(t)
		h.create(h.at(20, 10))
		resetEntry(h, h.at(0, 40), h.at(19, 10), opt.None[ids.EpochMicros]())
		vs := h.violations("CR-3")
		if !slices.ContainsFunc(vs, func(v history.Violation) bool { return strings.Contains(v.Message, "does not match the catalog") }) {
			t.Fatalf("reset with wrong anchor reported %v, want CR-3", h.violations(""))
		}
	})

	t.Run("post-reset resume background fire accepted", func(t *testing.T) {
		h := newSchedHist(t)
		h.create(h.at(20, 10))
		first := h.fire(h.at(21, 5), 21, 0, 0, h.at(21, 0))
		h.settle(first[0], false)
		resetEntry(h, h.at(0, 40), h.at(20, 10), opt.None[ids.EpochMicros]())
		h.entry(string(shardmap.GlobalID), h.at(0, 50), -1, ApplyChanges{
			ControlState: resumedCtrl(h.at(0, 50)),
		})
		h.fire(h.at(1, 5), 1, 0, 0, h.at(1, 0))
		if vs := h.violations(""); len(vs) != 0 {
			t.Fatalf("post-reset resume background fire reported violations: %v", vs)
		}
	})

	t.Run("post-reset pause liquidation with raw anchor and older resume accepted", func(t *testing.T) {
		h := newSchedHist(t)
		h.create(h.at(0, 10))
		h.entry(string(shardmap.GlobalID), h.at(0, 30), -1, ApplyChanges{
			ControlState: resumedCtrl(h.at(0, 30)),
		})
		first := h.fire(h.at(21, 5), 21, 20, 0, h.at(21, 0))
		h.settle(first[0], false)
		resetEntry(h, h.at(0, 40), h.at(0, 10), opt.Some(ids.EpochMicrosOf(h.at(0, 30))))
		h.pause(h.at(2, 30), 2, 2)
		if vs := h.violations(""); len(vs) != 0 {
			t.Fatalf("post-reset pause liquidation reported violations: %v", vs)
		}
	})

	t.Run("post-reset pause missing liquidation reported", func(t *testing.T) {
		h := newSchedHist(t)
		h.create(h.at(20, 10))
		resetEntry(h, h.at(0, 40), h.at(20, 10), opt.None[ids.EpochMicros]())
		h.pause(h.at(2, 30), -1, 0)
		vs := h.violations("CR-3")
		if len(vs) == 0 {
			t.Fatalf("post-reset pause missing liquidation reported %v, want CR-3", h.violations(""))
		}
	})
}
