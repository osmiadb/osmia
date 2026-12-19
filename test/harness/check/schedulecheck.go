package check

import (
	"bytes"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
)

// The checks of the Schedules run on the committed entries of a run on a
// server, in their commit order, after the checks of the Streams and of the
// Consumers of each entry. The Meta Shard commits the definitions of the
// Schedules, and the Global Shard fires them from its own copy of the
// catalog, which it catches up with the versions of Meta, and keeps the
// state of the firing of each Schedule (keyspace.ScheduleState). The checks
// follow each Schedule through the entries of both:
//
//   - The rule of a Schedule is its cron expression in its time zone, from
//     its anchor: the leader time of the entry of Meta of its CREATE
//     SCHEDULE, of the last ALTER SCHEDULE that changed cron or time_zone,
//     or of its last RESUME SCHEDULE. A PAUSE SCHEDULE stops the rule at
//     the leader time of its entry. The checks take these times from the
//     entries of Meta, and not from the definition that they write.
//   - The scheduled times of a rule are those that a walk over the minutes
//     of the wall clock in its time zone finds (scheduleOracle), and not
//     those of the code of the DB.
//   - Each entry of the Global Shard that counts scheduled times (that
//     moves the last counted time or the counts of the skipped times) or
//     that adds cron ticks counts the times of its rule after its baseline,
//     the anchor or the last counted time when that is later: up to the
//     time that it counts last. The count of these times is the number of
//     the cron ticks of the entry plus the skipped times that it adds.
//
// From these, the checks report:
//
//   - CR-1: a cron tick whose _scheduled_at is not a scheduled time of the
//     rule in force after the baseline, or is after its _emitted_at, or
//     whose _visible_at is not its _emitted_at.
//   - CR-2: a cron tick whose _scheduled_at is not after that of each cron
//     tick of its Schedule before it, and a cron tick whose entry does not
//     count its scheduled time in the state of the firing, which then can
//     fire again: the tick and the move of the last counted time commit
//     together.
//   - CR-3: an entry whose count of the scheduled times is not its ticks
//     plus its skipped times, that adds more than one cron tick, a cron
//     tick that is not of the latest time that it counts, an entry that
//     fires and counts times as skipped with no tick and no
//     'STILL_RUNNING', a time that the entry counts and that has not passed,
//     a change of the rule or a pause that leaves a time of the old rule
//     that passed uncounted, a firing that waits with 'BUFFER_FULL' while
//     a tick has room, and a batch that counts times.
//   - CR-4: a cron tick, or a count of times, of a Schedule that the
//     catalog of the Global Shard holds paused. Also an entry of the firing
//     that adds a cron tick or counts times, and that the Global Shard
//     committed in a paused window of its Schedule, whatever its catalog
//     holds (checkSchedulePauses).
//   - CR-5: a cron tick while the cron tick before it of its Schedule is
//     not settled and was never in the DLQ, and a time counted as
//     'STILL_RUNNING' while that tick is settled, is in the DLQ, or came
//     back from it: a manual tick and a tick that REDRIVE moved back do not
//     hold the firing back.
//
// The checks also report CR-1 for a manual tick whose _scheduled_at is not
// the time of the AT of its TRIGGER SCHEDULE, or its _emitted_at without AT
// (checkManualTicks), and for a read of unsettled_events(<schedule>) that
// returns a tick that no entry appended, or with another _scheduled_at or
// _trigger (checkTickReads). They report CR-3 for a read of
// system.schedule_stats that returns, for a Schedule of the checks, no
// state of its firing that an entry committed: its last_scheduled_at, the
// sum of its skipped times as skipped_count, and its blocked_reason.
//
// The PAUSEs and the RESUMEs of the Schedules go through Control, and the
// checks place them in the history as the checks of the pauses of the
// Consumers do (checkControls): a PAUSE that succeeded opens a paused
// window of its Schedule at its answer, up to the next RESUME that was sent
// and did not fail without running. The checks place an entry of the
// firing in the history by the order of the Global Shard, which commits its
// entries one after the other: the entry committed after each operation
// whose entry is before it started, and before each operation that
// succeeded and whose entry is after it ended. They report CR-4:
//
//   - for a PAUSE or a RESUME that succeeded with a count that is not 0, or
//     with changed that does not say whether it changed the state that the
//     Schedule had,
//   - for an entry of the firing that adds a cron tick or counts times, and
//     that committed after the answer of the PAUSE of a window and before
//     its RESUME was sent,
//   - for a read of system.schedule_stats that started after a PAUSE or a
//     RESUME answered and ended before the next one was sent, while the
//     Schedule has a known state, and that returns another state: PAUSED
//     with paused_at, no next_at, and no blocked_reason, or ACTIVE with no
//     paused_at and a next_at. The reads of one window return one paused_at.

// The values of _trigger of the ticks of a Schedule.
const (
	triggerCron   = "cron"
	triggerManual = "manual"
)

// tickTrigger returns the value of _trigger of a tick with the trigger t.
func tickTrigger(t logentry.TickTrigger) string {
	switch t {
	case logentry.TickCron:
		return triggerCron
	case logentry.TickManual:
		return triggerManual
	}
	return fmt.Sprintf("<the trigger %d>", t)
}

// TickTag returns the tag of the tick with the event ID id, as the checks
// name a tick, which has no payload.
func TickTag(id string) string { return checkcore.TickTag(id) }

// scheduleQueue returns the definition of a Queue without TENANT KEY and
// without columns that delivers the ticks of the Schedule d as d does.
func scheduleQueue(d *catalog.Schedule) *catalog.Queue {
	return &catalog.Queue{ID: d.ID, HasMaxSize: true, MaxSizeBytes: d.MaxSizeBytes, DeliveryPolicy: d.DeliveryPolicy}
}

func isCronTick(ce *committedEvent) bool {
	var tick opt.Val[logentry.TickTrigger]
	if ce.event.HasTick {
		tick = opt.Some(ce.event.Trigger)
	}
	return checkcore.IsCronTick(tick)
}

// schedule runs the statement s of a Schedule in the batch: CREATE, ALTER,
// or DROP SCHEDULE, or TRIGGER SCHEDULE. It fails when the statement names
// a Schedule that does not exist, or creates one whose name a Schedule has.
// The checks of the Schedules compare the definitions that the entry writes
// with the statements (checkScheduleDefs), and the checks of the Streams its
// ticks (batchEvents).
func (b *batchRun) schedule(s syntax.Statement) error {
	exists := func(name string) bool {
		_, ok := b.m.schedules[name]
		return ok
	}
	switch s := s.(type) {
	case *syntax.CreateSchedule:
		name := s.Name.Name.Name
		if exists(name) {
			if s.IfNotExists {
				return nil
			}
			return fmt.Errorf("a Schedule has the name %s", name)
		}
		delete(b.keyDeletes, string(catalog.NameKey(catalog.PublicID, name)))
	case *syntax.DropSchedule:
		name := s.Name.Name.Name
		id, ok := b.m.schedules[name]
		if !ok {
			if s.IfExists {
				return nil
			}
			return fmt.Errorf("no Schedule has the name %s", name)
		}
		b.keyDeletes[string(catalog.NameKey(catalog.PublicID, name))] = true
		b.keyDeletes[string(catalog.DescriptorKey(id))] = true
	case *syntax.AlterSchedule:
		if !exists(s.Name.Name.Name) {
			return fmt.Errorf("no Schedule has the name %s", s.Name.Name.Name)
		}
	case *syntax.TriggerSchedule:
		if !exists(s.Name.Name.Name) {
			return fmt.Errorf("no Schedule has the name %s", s.Name.Name.Name)
		}
	}
	return nil
}

// scheduleSettings applies the settings of WITH (...) or SET (...) to d, as
// the statements of the load write them: cron and time_zone as strings,
// max_size as a size in KiB or MiB, ack_wait, retry_delay_min, and
// retry_delay_max as an INTERVAL text, and max_inflight, max_deliver, and
// max_defer as integers. It returns an error that sqlmodel.NotRun reports for
// another setting or another form.
func scheduleSettings(d *catalog.Schedule, settings []*syntax.Setting) error {
	for _, st := range settings {
		lit, ok := st.Value.(*syntax.Literal)
		if !ok {
			return sqlmodel.NotRunForm("the value of the setting %s that is not a literal", st.Name.Name)
		}
		text := lit.Text
		var err error
		switch name := st.Name.Name; name {
		case "cron":
			d.Cron = text
		case "time_zone":
			d.TimeZone = text
		case "max_size":
			d.MaxSizeBytes, err = sizeOfText(text)
		case "ack_wait", "retry_delay_min", "retry_delay_max":
			var iv timeval.Interval
			iv, err = timeval.ParseInterval(text)
			switch name {
			case "ack_wait":
				d.AckWait = ids.DurationMicros(iv.Micros())
			case "retry_delay_min":
				d.RetryDelayMin = ids.DurationMicros(iv.Micros())
			default:
				d.RetryDelayMax = ids.DurationMicros(iv.Micros())
			}
		case "max_inflight", "max_deliver", "max_defer":
			var n uint64
			n, err = strconv.ParseUint(text, 10, 64)
			switch name {
			case "max_inflight":
				d.MaxInflight = opt.Some(n)
			case "max_deliver":
				d.MaxDeliver = n
			default:
				d.MaxDefer = n
			}
		default:
			return sqlmodel.NotRunForm("the setting %s of a Schedule", name)
		}
		if err != nil {
			return sqlmodel.NotRunForm("the value %q of the setting %s: %v", text, st.Name.Name, err)
		}
	}
	return nil
}

// sizeOfText returns the bytes of the size text: a whole number of KiB or
// MiB.
func sizeOfText(text string) (uint64, error) {
	num, unit, _ := strings.Cut(text, " ")
	n, err := strconv.ParseUint(num, 10, 64)
	if err != nil {
		return 0, err
	}
	switch unit {
	case "KiB":
		return n << 10, nil
	case "MiB":
		return n << 20, nil
	}
	return 0, fmt.Errorf("the unit %q", unit)
}

// defaultSchedule returns the definition that CREATE SCHEDULE without
// settings other than cron gives the Schedule id.
func defaultSchedule(id catalog.ObjectID) *catalog.Schedule {
	return &catalog.Schedule{
		ID: id, TimeZone: "UTC", MaxSizeBytes: 64 << 20,
		DeliveryPolicy: catalog.DeliveryPolicy{
			MaxInflight: opt.Some[uint64](1), AckWait: workload.Micros(5 * time.Minute), MaxDeliver: 5, MaxDefer: 100,
			RetryDelayMin: workload.Micros(5 * time.Second), RetryDelayMax: workload.Micros(5 * time.Minute),
		},
	}
}

// checkScheduleDefs checks TX-2 on the definitions and the names of the
// Schedules that the entry at lsn of the batch b writes, against the
// statements stmts of the batch: a CREATE SCHEDULE of a new name writes the
// name and the definition of its statement, whose anchor is the commit
// time, an ALTER SCHEDULE writes the definition before it with its
// settings, and moves the anchor to the commit time when it changes cron
// or time_zone, and a DROP SCHEDULE deletes the definition. It returns
// whether the batch creates a Schedule, which writes the id_counter.
func (c *TxChecker) checkScheduleDefs(lsn logentry.LSN, b *batchRun, ch *entryChanges, stmts []syntax.Statement, add func(invariant, format string, args ...any)) (created bool, err error) {
	at := ids.EpochMicrosOf(c.leaderTime[lsn])
	explained := map[catalog.ObjectID]bool{}
	names := map[string]bool{}
	for _, s := range stmts {
		switch s := s.(type) {
		case *syntax.CreateSchedule:
			name := s.Name.Name.Name
			if _, ok := b.m.schedules[name]; ok {
				continue
			}
			created, names[name] = true, true
			id, ok := ch.scheduleNames[name]
			if !ok {
				add("TX-2", "does not give the name %s to the Schedule of its CREATE SCHEDULE", name)
				continue
			}
			explained[id] = true
			want := defaultSchedule(id)
			want.Anchor = catalog.StampAt(at)
			if err := scheduleSettings(want, s.Settings); err != nil {
				return false, err
			}
			if got := ch.schedules[id]; got == nil || *got != *want {
				add("TX-2", "writes the definition %+v of the Schedule %s, and its CREATE SCHEDULE gives %+v", got, name, *want)
			}
		case *syntax.AlterSchedule:
			name := s.Name.Name.Name
			id := b.m.schedules[name]
			old := c.schedules.defs[id]
			if old == nil {
				continue
			}
			explained[id] = true
			want := *old
			if err := scheduleSettings(&want, s.Settings); err != nil {
				return false, err
			}
			if want.Cron != old.Cron || want.TimeZone != old.TimeZone {
				want.Anchor = catalog.StampAt(at)
			}
			if got := ch.schedules[id]; got == nil || *got != want {
				add("TX-2", "writes the definition %+v of the Schedule %s, and its ALTER SCHEDULE gives %+v", got, name, want)
			}
		case *syntax.DropSchedule:
			id, ok := b.m.schedules[s.Name.Name.Name]
			if !ok {
				continue
			}
			explained[id] = true
			if !slices.Contains(ch.droppedObjects, id) {
				add("TX-2", "does not delete the definition of the Schedule %s of its DROP SCHEDULE", s.Name.Name.Name)
			}
		}
	}
	for _, id := range slices.Sorted(maps.Keys(ch.schedules)) {
		if !explained[id] {
			add("TX-2", "writes the definition of the Schedule %d, which no statement of the batch creates or changes", id)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(ch.scheduleNames)) {
		if !names[name] {
			add("TX-2", "gives the name %s to the Schedule %d, which no statement of the batch creates", name, ch.scheduleNames[name])
		}
	}
	return created, nil
}

// scheduleChecker is what the checks of the Schedules read.
type scheduleChecker struct {
	// defs holds the definition of each Schedule that Meta committed last,
	// which an ALTER SCHEDULE changes (checkScheduleDefs).
	defs   map[catalog.ObjectID]*catalog.Schedule
	tracks map[catalog.ObjectID]*scheduleTrack
	// byName holds the Schedules of each name, in the order of their
	// creation.
	byName map[string][]*scheduleTrack
	scenes Scenes
}

func newScheduleChecker() *scheduleChecker {
	s := &scheduleChecker{defs: map[catalog.ObjectID]*catalog.Schedule{}, tracks: map[catalog.ObjectID]*scheduleTrack{}, byName: map[string][]*scheduleTrack{}, scenes: Scenes{}}
	for _, name := range slices.Concat(ScheduleSceneNames, ScheduleBufferSceneNames) {
		s.scenes[name] = 0
	}
	return s
}

// scheduleVersion is a version of the definition of a Schedule that an
// entry of Meta committed, with the anchor and the paused time that the
// checks take from the leader times of the entries of Meta.
type scheduleVersion struct {
	def            catalog.Schedule
	anchor, paused int64
}

// scheduleTrack is one Schedule, as the checks follow it.
type scheduleTrack struct {
	id   catalog.ObjectID
	name string
	// versions are the versions that Meta committed, in their order, and
	// global the version that the catalog of the Global Shard holds, or
	// nil before the Global Shard has the Schedule, or after it dropped it.
	versions []*scheduleVersion
	global   *scheduleVersion
	// state is the state of the firing that the Global Shard holds, and
	// states each state that an entry wrote, in their order.
	state  streamkey.ScheduleState
	states []streamkey.ScheduleState
	// lastCron is the last cron tick, and lastCronLeft says that it was
	// settled, or moved to the DLQ, after its entry: from then on it does
	// not hold the firing back, also when a REDRIVE moves it back.
	lastCron     *committedEvent
	lastCronLeft bool
	// manualWhilePaused holds the manual ticks that an entry committed
	// while the catalog of the Global Shard held the Schedule paused.
	manualWhilePaused map[[16]byte]bool
	// fires are the entries of the firing that counted scheduled times, in
	// their order, and autoFires the entries of the firing that added cron
	// ticks or counted times while the catalog of the Global Shard held the
	// Schedule active.
	fires     []scheduleFiring
	autoFires []autoFire
}

// autoFire is an entry of the firing at lsn that added cron cron ticks.
type autoFire struct {
	lsn  logentry.LSN
	cron int
}

// scheduleFiring is an entry of the firing at the leader time at that
// counted counted scheduled times.
type scheduleFiring struct {
	at      ids.EpochMicros
	counted int
}

// track returns the Schedule id, which the checks follow from now on.
func (sc *scheduleChecker) track(id catalog.ObjectID) *scheduleTrack {
	t := sc.tracks[id]
	if t == nil {
		t = &scheduleTrack{id: id, manualWhilePaused: map[[16]byte]bool{}}
		sc.tracks[id] = t
	}
	return t
}

// baseline returns the time after which the firing of the version v, whose
// state is st, counts the scheduled times.
func baseline(v *scheduleVersion, st streamkey.ScheduleState) int64 {
	if st.HasLastScheduled {
		return max(v.anchor, int64(st.LastScheduledMicros))
	}
	return v.anchor
}

// skipped returns the number of the skipped times of st.
func skipped(st streamkey.ScheduleState) uint64 {
	return st.SkippedMissedCount + st.SkippedStillRunningCount
}

// applySchedules applies the entry at lsn of operation i, or of no batch
// when i is -1, whose changes are ch, to the Schedules of the checks, and
// checks the firing of each Schedule that it changes, as the comment of the
// checks of the Schedules says.
func (c *TxChecker) applySchedules(lsn logentry.LSN, i int, ch *entryChanges) error {
	sc := c.schedules
	at := ids.EpochMicrosOf(c.leaderTime[lsn])
	switch c.shardOf[lsn] {
	case shardmap.MetaID:
		for name, id := range ch.scheduleNames {
			t := sc.track(id)
			t.name = name
			sc.byName[name] = append(sc.byName[name], t)
		}
		for _, id := range slices.Sorted(maps.Keys(ch.schedules)) {
			d := ch.schedules[id]
			sc.defs[id] = d
			sc.track(id).addVersion(ids.EpochMicros(at), d)
		}
		for _, id := range ch.droppedObjects {
			delete(sc.defs, id)
		}
		return nil
	case shardmap.GlobalID:
		if i >= 0 {
			c.checkManualTicks(lsn, i)
		}
	default:
		return nil
	}
	puts := map[catalog.ObjectID]*streamkey.ScheduleState{}
	for _, m := range ch.schedState {
		put, ok := m.(logentry.TablePut)
		if !ok {
			continue
		}
		id, err := streamkey.DecodeScheduleStateKey(put.Key)
		if err != nil {
			return fmt.Errorf("the committed entry at LSN %d writes a key of the state of a Schedule that does not decode: %w", lsn, err)
		}
		st, err := streamkey.DecodeScheduleState(put.Value)
		if err != nil {
			return fmt.Errorf("the committed entry at LSN %d writes a state of the Schedule %d that does not decode: %w", lsn, id, err)
		}
		puts[catalog.ObjectID(id)] = &st
	}
	ticks := map[catalog.ObjectID][]*committedEvent{}
	for _, ce := range c.streams.appended[lsn] {
		if ce.event.HasTick {
			ticks[catalog.ObjectID(ce.stream)] = append(ticks[catalog.ObjectID(ce.stream)], ce)
		}
	}
	touched := map[catalog.ObjectID]bool{}
	for id := range puts {
		touched[id] = true
	}
	for id := range ticks {
		touched[id] = true
	}
	for id := range ch.schedules {
		touched[id] = true
	}
	for _, id := range slices.Sorted(maps.Keys(touched)) {
		t := sc.tracks[id]
		if t == nil {
			c.add("TX-2", "the committed entry at LSN %d of the Global Shard changes the Schedule %d, which no entry of Meta created", lsn, id)
			continue
		}
		c.checkFiring(lsn, i, ids.EpochMicros(at), t, ch.schedules[id], puts[id], ticks[id])
	}
	for _, id := range ch.droppedObjects {
		if t := sc.tracks[id]; t != nil {
			t.global = nil
		}
	}
	for _, t := range sc.tracks {
		c.followLastCron(t)
	}
	return nil
}

// addVersion adds the version d of the Schedule, which an entry of Meta
// committed at the leader time at.
func (t *scheduleTrack) addVersion(at ids.EpochMicros, d *catalog.Schedule) {
	v := &scheduleVersion{def: *d, anchor: int64(at)}
	if n := len(t.versions); n > 0 {
		prev := t.versions[n-1]
		resumed := prev.def.Paused && !d.Paused
		if d.Cron == prev.def.Cron && d.TimeZone == prev.def.TimeZone && !resumed {
			v.anchor = prev.anchor
		}
		if d.Paused {
			v.paused = prev.paused
			if !prev.def.Paused {
				v.paused = int64(at)
			}
		}
	} else if d.Paused {
		v.paused = int64(at)
	}
	t.versions = append(t.versions, v)
}

// versionOf returns the version of Meta whose definition is d, the latest
// one when several are.
func (t *scheduleTrack) versionOf(d *catalog.Schedule) *scheduleVersion {
	for k := len(t.versions) - 1; k >= 0; k-- {
		if t.versions[k].def == *d {
			return t.versions[k]
		}
	}
	return nil
}

// followLastCron marks the last cron tick of t as left when the Consumers
// no longer hold it as not settled, or hold it in the DLQ.
func (c *TxChecker) followLastCron(t *scheduleTrack) {
	if t.lastCron == nil || t.lastCronLeft {
		return
	}
	if !c.unsettledTick(t.id, t.lastCron.event.EventID) {
		t.lastCronLeft = true
	}
}

// unsettledTick reports whether the tick id of the Schedule sched waits
// for a delivery or is in process on the Global Shard, and is not in the
// DLQ.
func (c *TxChecker) unsettledTick(sched catalog.ObjectID, id [16]byte) bool {
	s := c.consumers.shards[shardmap.GlobalID]
	if s == nil {
		return false
	}
	g := s.groups[cgroup{consumer: sched, tenant: keyspace.NoTenant()}]
	if g == nil {
		return false
	}
	return g.pending[id] != nil || g.inflight[id] != nil
}

// unsettledTicks returns the number of the ticks of the Schedule sched that
// wait for a delivery or are in process.
func (c *TxChecker) unsettledTicks(sched catalog.ObjectID) int {
	s := c.consumers.shards[shardmap.GlobalID]
	if s == nil {
		return 0
	}
	g := s.groups[cgroup{consumer: sched, tenant: keyspace.NoTenant()}]
	if g == nil {
		return 0
	}
	return len(g.pending) + len(g.inflight)
}

// tickSize is the size of a tick in the limits of a Schedule.
var tickSize = logentry.StreamEvent{HasTick: true, Trigger: logentry.TickCron}.Size()

// checkFiring checks the entry at lsn of operation i, or of no batch when i
// is -1, of the Global Shard, at the leader time at, on the Schedule t: d is
// the definition of t that the entry writes into the catalog of the Global
// Shard, or nil, put the state of the firing that the entry writes, or nil,
// and ticks the ticks of t that it appends.
func (c *TxChecker) checkFiring(lsn logentry.LSN, i int, at ids.EpochMicros, t *scheduleTrack, d *catalog.Schedule, put *streamkey.ScheduleState, ticks []*committedEvent) {
	sc := c.schedules
	add := func(invariant, format string, args ...any) {
		c.add(invariant, "the committed entry at LSN %d of the Global Shard %s, of the Schedule %s", lsn, fmt.Sprintf(format, args...), t.name)
	}
	view := t.global
	var next *scheduleVersion
	if d != nil {
		if next = t.versionOf(d); next == nil {
			add("TX-2", "writes the definition %+v, which no entry of Meta committed", *d)
			return
		}
	}
	old, st := t.state, t.state
	if put != nil {
		st = *put
	}
	var cron []*committedEvent
	for _, ce := range ticks {
		switch ce.event.Trigger {
		case logentry.TickCron:
			cron = append(cron, ce)
		case logentry.TickManual:
			if view != nil && view.def.Paused {
				t.manualWhilePaused[ce.event.EventID] = true
			}
		}
	}
	counts := st.HasLastScheduled != old.HasLastScheduled || st.LastScheduledMicros != old.LastScheduledMicros || skipped(st) != skipped(old)
	if counts && st.HasLastScheduled && old.HasLastScheduled && st.LastScheduledMicros < old.LastScheduledMicros {
		add("CR-2", "moves the last counted time back from %s to %s", microsText(int64(old.LastScheduledMicros)), microsText(int64(st.LastScheduledMicros)))
	}
	if skipped(st) < skipped(old) || st.SkippedStillRunningCount < old.SkippedStillRunningCount {
		add("CR-3", "lowers the counts of the skipped times from %d missed and %d still running to %d and %d", old.SkippedMissedCount, old.SkippedStillRunningCount, st.SkippedMissedCount, st.SkippedStillRunningCount)
	}
	switch {
	case next != nil && view != nil && view != next && i < 0:
		c.checkLiquidation(add, t, view, next, old, st, cron)
	case !counts && len(cron) == 0:
	case i >= 0:
		add("CR-3", "is of the transaction of operation %d, and counts scheduled times or adds cron ticks, which only the firing does", c.ops[i].ID)
	case view == nil:
		add("CR-3", "counts scheduled times or adds cron ticks, and the catalog of the Global Shard has no Schedule")
	default:
		if !view.def.Paused {
			t.autoFires = append(t.autoFires, autoFire{lsn: lsn, cron: len(cron)})
		}
		c.checkFire(add, at, t, view, old, st, cron)
	}
	if st.BlockedReason == streamkey.BlockedBufferFull && old.BlockedReason != streamkey.BlockedBufferFull && view != nil {
		def := view.def
		if next != nil {
			def = next.def
		}
		if room := uint64(c.unsettledTicks(t.id)+1) * tickSize; room <= def.MaxSizeBytes {
			add("CR-3", "makes the firing wait with 'BUFFER_FULL', and the %d ticks that are not settled leave room for a tick in max_size %d", c.unsettledTicks(t.id), def.MaxSizeBytes)
		}
		sc.scenes[SceneScheduleBufferFull]++
	}
	for _, ce := range cron {
		if t.lastCron != nil && !t.lastCronLeft && c.unsettledTick(t.id, t.lastCron.event.EventID) {
			add("CR-5", "adds the cron tick %s of %s while the cron tick %s of %s before it is not settled and was never in the DLQ", ce.tag(), microsText(ce.event.ScheduledAt), t.lastCron.tag(), microsText(t.lastCron.event.ScheduledAt))
		}
		if t.lastCron != nil && ce.event.ScheduledAt <= t.lastCron.event.ScheduledAt {
			add("CR-2", "adds the cron tick %s of %s, and the cron tick %s before it has the scheduled time %s", ce.tag(), microsText(ce.event.ScheduledAt), t.lastCron.tag(), microsText(t.lastCron.event.ScheduledAt))
		}
		if t.lastCron != nil && t.lastCronLeft && c.unsettledTicks(t.id) > 0 {
			sc.scenes[SceneScheduleFiresPastUnsettled]++
		}
		t.lastCron, t.lastCronLeft = ce, false
	}
	if put != nil {
		t.state = st
		t.states = append(t.states, st)
	}
	if next != nil {
		t.global = next
	}
}

// checkFire checks an entry of the firing of the version view of t, at the
// leader time at, that moves the state of the firing from old to st and
// adds the cron ticks cron.
func (c *TxChecker) checkFire(add func(invariant, format string, args ...any), at ids.EpochMicros, t *scheduleTrack, view *scheduleVersion, old, st streamkey.ScheduleState, cron []*committedEvent) {
	sc := c.schedules
	if view.def.Paused {
		add("CR-4", "counts scheduled times or adds %d cron ticks, and the catalog of the Global Shard holds the Schedule paused since %s", len(cron), microsText(view.paused))
		return
	}
	base := baseline(view, old)
	upTo := st.LastScheduledMicros
	if !st.HasLastScheduled {
		upTo = ids.EpochMicros(base)
	}
	walk := upTo
	for _, ce := range cron {
		walk = max(walk, ids.EpochMicros(ce.event.ScheduledAt))
	}
	all, err := scheduleOracle(view.def.Cron, view.def.TimeZone, base, int64(walk))
	if err != nil {
		add("CR-1", "has a rule that the checks cannot read: %v", err)
		return
	}
	times := slices.DeleteFunc(slices.Clone(all), func(at int64) bool { return ids.EpochMicros(at) > upTo })
	missed := st.SkippedMissedCount - old.SkippedMissedCount
	still := st.SkippedStillRunningCount - old.SkippedStillRunningCount
	for _, ce := range cron {
		e := ce.event
		switch {
		case e.ScheduledAt > e.EmittedAt:
			add("CR-1", "adds the cron tick %s of %s, which is after its _emitted_at %s", ce.tag(), microsText(e.ScheduledAt), microsText(e.EmittedAt))
		case e.VisibleAt != e.EmittedAt:
			add("CR-1", "adds the cron tick %s with _visible_at %s, which is not its _emitted_at %s", ce.tag(), microsText(e.VisibleAt), microsText(e.EmittedAt))
		case !slices.Contains(all, e.ScheduledAt):
			add("CR-1", "adds the cron tick %s of %s, which is not a scheduled time of the rule %q in %s after %s", ce.tag(), microsText(e.ScheduledAt), view.def.Cron, view.def.TimeZone, microsText(base))
		case !st.HasLastScheduled || ids.EpochMicros(e.ScheduledAt) > st.LastScheduledMicros:
			add("CR-2", "adds the cron tick %s of %s, and its state of the firing does not count that time: the next firing can add a tick of the same time again", ce.tag(), microsText(e.ScheduledAt))
		}
	}
	if upTo > at {
		add("CR-3", "counts the scheduled time %s, which has not passed at the leader time %s", microsText(int64(upTo)), microsText(int64(at)))
	}
	switch n := uint64(len(times)); {
	case len(cron) > 1:
		add("CR-3", "adds %d cron ticks for the %d scheduled times after %s: one firing adds a tick for the latest time alone", len(cron), n, microsText(base))
	case n != uint64(len(cron))+missed+still:
		add("CR-3", "counts the %d scheduled times of the rule %q in %s after %s up to %s as %d cron ticks, %d missed, and %d still running", n, view.def.Cron, view.def.TimeZone, microsText(base), microsText(int64(upTo)), len(cron), missed, still)
	case len(cron) == 1 && (ids.EpochMicros(cron[0].event.ScheduledAt) != upTo || still > 0):
		add("CR-3", "adds the cron tick of %s and counts up to %s with %d still running: the tick is of the latest time", microsText(cron[0].event.ScheduledAt), microsText(int64(upTo)), still)
	case len(cron) == 0 && n > 0 && still == 0:
		add("CR-3", "counts the %d scheduled times after %s up to %s as missed, with no tick and none still running", n, microsText(base), microsText(int64(upTo)))
	case len(cron) == 0 && still > 1:
		add("CR-5", "counts %d scheduled times as still running in one firing: only the latest is", still)
	case len(cron) == 0 && still == 1 && (t.lastCron == nil || t.lastCronLeft):
		add("CR-5", "counts the scheduled time %s as still running, and the last cron tick of the Schedule was settled or moved to the DLQ: a manual tick and a tick that REDRIVE moved back do not hold the firing back", microsText(int64(upTo)))
	}
	t.fires = append(t.fires, scheduleFiring{at: at, counted: len(times)})
	if missed > 0 && len(cron) == 1 {
		sc.scenes[SceneScheduleMissedCollapsed]++
	}
	if still > 0 {
		sc.scenes[SceneScheduleStillRunning]++
	}
	if len(cron) == 1 && old.BlockedReason == streamkey.BlockedBufferFull {
		sc.scenes[SceneScheduleFiredAfterRoom]++
	}
}

// checkLiquidation checks an entry of the Global Shard that ends the
// version view of t with the version next, and moves the state of the
// firing from old to st. When next gives a new rule, the entry counts the
// scheduled times of the rule of view that passed up to the new anchor and
// that no tick took. When next pauses the Schedule, it counts those of the
// rule of next up to the paused time.
func (c *TxChecker) checkLiquidation(add func(invariant, format string, args ...any), t *scheduleTrack, view, next *scheduleVersion, old, st streamkey.ScheduleState, cron []*committedEvent) {
	sc := c.schedules
	if len(cron) > 0 {
		add("CR-3", "changes the catalog of the Schedule, and adds %d cron ticks", len(cron))
	}
	if view.def.Paused {
		if skipped(st) != skipped(old) || st.LastScheduledMicros != old.LastScheduledMicros {
			add("CR-4", "counts scheduled times, and the catalog of the Global Shard holds the Schedule paused since %s", microsText(view.paused))
		}
		return
	}
	var times []int64
	last := old
	count := func(v *scheduleVersion, rule *scheduleVersion, end int64) bool {
		base := baseline(v, last)
		ts, err := scheduleOracle(rule.def.Cron, rule.def.TimeZone, base, end)
		if err != nil {
			add("CR-1", "has a rule that the checks cannot read: %v", err)
			return false
		}
		if n := len(ts); n > 0 {
			times = append(times, ts...)
			last.HasLastScheduled, last.LastScheduledMicros = true, ids.EpochMicros(ts[n-1])
		}
		return true
	}
	if next.anchor != view.anchor && !count(view, view, next.anchor) {
		return
	}
	if next.def.Paused && !count(next, next, next.paused) {
		return
	}
	missed := st.SkippedMissedCount - old.SkippedMissedCount
	still := st.SkippedStillRunningCount - old.SkippedStillRunningCount
	if n := uint64(len(times)); n != missed+still || n > 0 && st.LastScheduledMicros != last.LastScheduledMicros {
		add("CR-3", "ends the rule %q in %s, and counts its scheduled times after %s as %d missed and %d still running up to %s, and the rule has %d such times up to %s", view.def.Cron, view.def.TimeZone, microsText(baseline(view, old)), missed, still, microsText(int64(st.LastScheduledMicros)), n, microsText(int64(last.LastScheduledMicros)))
	}
	if still > 1 {
		add("CR-5", "counts %d scheduled times as still running when the rule ends: only the latest is", still)
	}
	if next.def.Paused && len(times) > 0 {
		sc.scenes[SceneSchedulePauseLiquidated]++
	}
}

// microsText returns the text of a time in microseconds since the Unix
// epoch.
func microsText(us int64) string { return time.UnixMicro(us).UTC().Format(time.RFC3339Nano) }

// oracleZones are the time zones of the rules of the load. None of them has
// daylight saving time, so each minute of the wall clock is one minute of
// the clock, once.
var oracleZones = []string{"UTC", "Asia/Kolkata", "Asia/Tokyo"}

// oracleLimit is the most minutes that one walk of scheduleOracle looks at.
const oracleLimit = 1 << 20

// scheduleOracle returns the scheduled times of the cron expression expr in
// the time zone tz after the time after and up to the time upTo, in
// microseconds since the Unix epoch, in their order. It walks over the
// minutes of the wall clock and takes each minute whose fields expr
// accepts: the simple calculation that the code of the DB must agree with.
func scheduleOracle(expr, tz string, after, upTo int64) ([]int64, error) {
	if !slices.Contains(oracleZones, tz) {
		return nil, fmt.Errorf("the time zone %q, which the load does not use", tz)
	}
	loc, err := time.LoadLocation(tz)
	if err != nil {
		return nil, err
	}
	fields := strings.Fields(expr)
	bounds := [5][2]int{{0, 59}, {0, 23}, {1, 31}, {1, 12}, {0, 6}}
	if len(fields) != len(bounds) {
		return nil, fmt.Errorf("the cron expression %q has %d fields", expr, len(fields))
	}
	var sets [5]uint64
	for k, f := range fields {
		if sets[k], err = cronField(f, bounds[k][0], bounds[k][1]); err != nil {
			return nil, fmt.Errorf("the cron expression %q: %w", expr, err)
		}
	}
	var out []int64
	m := time.UnixMicro(after).Truncate(time.Minute).Add(time.Minute)
	for n := 0; m.UnixMicro() <= upTo; n, m = n+1, m.Add(time.Minute) {
		if n == oracleLimit {
			return nil, fmt.Errorf("more than %d minutes from %s to %s", oracleLimit, microsText(after), microsText(upTo))
		}
		w := m.In(loc)
		vals := [5]int{w.Minute(), w.Hour(), w.Day(), int(w.Month()), int(w.Weekday())}
		ok := true
		for k, v := range vals {
			ok = ok && sets[k]&(1<<v) != 0
		}
		if ok {
			out = append(out, m.UnixMicro())
		}
	}
	return out, nil
}

// cronField returns the set of the values from lo to hi that the field f of
// a cron expression accepts: a list of *, a number, or a range a-b, each
// with an optional step /n.
func cronField(f string, lo, hi int) (uint64, error) {
	var set uint64
	for item := range strings.SplitSeq(f, ",") {
		span, stepText, stepped := strings.Cut(item, "/")
		step := 1
		if stepped {
			n, err := strconv.Atoi(stepText)
			if err != nil || n < 1 {
				return 0, fmt.Errorf("the step of %q", item)
			}
			step = n
		}
		a, b := lo, hi
		if span != "*" {
			from, to, isRange := strings.Cut(span, "-")
			var err error
			if a, err = strconv.Atoi(from); err != nil {
				return 0, fmt.Errorf("the value %q", item)
			}
			b = a
			if isRange {
				if b, err = strconv.Atoi(to); err != nil {
					return 0, fmt.Errorf("the range %q", item)
				}
			}
		}
		if a < lo || b > hi || a > b {
			return 0, fmt.Errorf("the item %q out of %d-%d", item, lo, hi)
		}
		for v := a; v <= b; v += step {
			set |= 1 << v
		}
	}
	return set, nil
}

// changesSchedules reports whether the entry e writes the definition of a
// Schedule, or the state of the firing of a Schedule.
func changesSchedules(e logentry.Entry) bool {
	for _, m := range e.Mutations {
		var key []byte
		switch m := m.(type) {
		case logentry.TablePut:
			if bytes.HasPrefix(m.Key, keys.Descriptor.Tag()) {
				id, err := catalog.DecodeDescriptorKey(m.Key)
				if err != nil {
					continue
				}
				if d, err := catalog.DecodeDescriptor(id, m.Value); err == nil {
					if _, ok := d.(*catalog.Schedule); ok {
						return true
					}
				}
				continue
			}
			key = m.Key
		case logentry.TableDelete:
			key = m.Key
		}
		if bytes.HasPrefix(key, keys.ScheduleState.Tag()) {
			return true
		}
	}
	return false
}

// checkManualTicks checks CR-1 on the manual ticks that the entry at lsn of
// operation i appends: in the order of its TRIGGER SCHEDULE statements on
// each Schedule, the _scheduled_at of each tick is the time of the AT of its
// statement, or the _emitted_at of the tick without AT, and its _visible_at
// is its _emitted_at.
func (c *TxChecker) checkManualTicks(lsn logentry.LSN, i int) {
	manual := map[logentry.StreamID][]*committedEvent{}
	for _, ce := range c.streams.appended[lsn] {
		if ce.event.HasTick && ce.event.Trigger == logentry.TickManual {
			manual[ce.stream] = append(manual[ce.stream], ce)
		}
	}
	if len(manual) == 0 {
		return
	}
	op := c.ops[i]
	for j, s := range c.statements[i] {
		tr, ok := s.(*syntax.TriggerSchedule)
		if !ok {
			continue
		}
		id, ok := c.streams.ids[tr.Name.Name.Name]
		if !ok || len(manual[id]) == 0 {
			continue
		}
		ce := manual[id][0]
		manual[id] = manual[id][1:]
		e := ce.event
		want := e.EmittedAt
		if tr.Time != nil {
			p, isParam := tr.Time.(*syntax.Param)
			v, given := history.Value{}, false
			if isParam {
				v, given = sqlmodel.ParamOf(op.Request.Steps()[j].Params, p)
			}
			at, isTime := workload.ValueTime(v)
			if !given || !isTime {
				continue
			}
			want = at.Truncate(time.Microsecond).UnixMicro()
		}
		if e.ScheduledAt != want || e.VisibleAt != e.EmittedAt {
			c.add("CR-1", "the committed entry at LSN %d of the transaction of operation %d appends the manual tick %s of its statement %d with _scheduled_at %s and _visible_at %s, and the statement gives %s and _emitted_at %s", lsn, op.ID, ce.tag(), j, microsText(e.ScheduledAt), microsText(e.VisibleAt), microsText(want), microsText(e.EmittedAt))
		}
	}
}

// checkScheduleEnds runs the checks of the Schedules that need the whole
// run: the reads of system.schedule_stats, and the scenes of the manual
// ticks that a worker got. It adds the scenes of the Schedules to the
// scenes of the checks.
func (c *TxChecker) checkScheduleEnds() {
	sc := c.schedules
	for _, rc := range c.consumes {
		if rc.Kind != history.ConsumeDelivery || rc.Delivery == nil || rc.Delivery.Trigger != triggerManual {
			continue
		}
		for _, ts := range sc.byName[rc.Consumer] {
			if slices.ContainsFunc(slices.Collect(maps.Keys(ts.manualWhilePaused)), func(id [16]byte) bool { return EventIDText(id) == rc.Delivery.EventID }) {
				sc.scenes[SceneScheduleTriggerWhilePaused]++
			}
		}
	}
	c.checkTickReads()
	spans := c.checkSchedulePauses()
	for _, op := range c.ops {
		if op.Request == nil || op.Outcome != history.OK || len(op.Request.Steps()) != 1 || op.Request.Steps()[0].SQL != workload.ScheduleStatsSQL || op.Response == nil || len(op.Response.Results) != 1 {
			continue
		}
		for _, row := range op.Response.Results[0].Rows {
			if len(row) == workload.ScheduleStatsColumns && row[0].String != nil {
				c.checkStatsRow(op, row, spans[*row[0].String])
			}
		}
	}
	c.findings.AddScenes(sc.scenes)
}

// checkSchedulePauses checks CR-4 on the PAUSEs and the RESUMEs of the
// Schedules and on the entries of the firing in their paused windows, as
// the comment of the checks of the Schedules says. It returns the spans in
// which each Schedule has a known state, by its name.
func (c *TxChecker) checkSchedulePauses() map[string][]settledSpan {
	controls := map[string][]history.ConsumeRecord{}
	for _, rc := range c.consumes {
		if rc.Kind == history.ConsumeControl && rc.Control != nil && rc.Control.Kind == workload.KindSchedule {
			controls[rc.Consumer] = append(controls[rc.Consumer], rc)
		}
	}
	spans := map[string][]settledSpan{}
	var after, before map[logentry.LSN]int
	for _, name := range slices.Sorted(maps.Keys(controls)) {
		windows, ss, _ := c.checkControls("CR-4", name, controls[name])
		spans[name] = ss
		tracks := c.schedules.byName[name]
		if len(tracks) != 1 || len(windows) == 0 {
			// A DROP and a CREATE of one name can give the windows to
			// another Schedule.
			continue
		}
		if after == nil {
			after, before = c.globalBounds()
		}
		for _, f := range tracks[0].autoFires {
			from, okFrom := after[f.lsn]
			to, okTo := before[f.lsn]
			for _, w := range windows {
				if okFrom && okTo && from >= w.fromAt && to < w.toAt {
					c.add("CR-4", "the committed entry at LSN %d of the Global Shard adds %d cron ticks or counts scheduled times of the Schedule %s, and an operation that started at event %d of the history, after the PAUSE SCHEDULE of record %d of the Consumers answered, committed before it, and an operation that ended at event %d, before the RESUME SCHEDULE after it was sent, committed after it", f.lsn, f.cron, name, from, w.from, to)
				}
			}
		}
	}
	return spans
}

// globalBounds returns, for each entry of the Global Shard, the latest
// start of an operation whose entry is at it or before it in the order of
// the Global Shard, or -1, and the earliest end of an operation that
// succeeded and whose entry is at it or after it, or math.MaxInt: the entry
// committed after the first, and before the second.
func (c *TxChecker) globalBounds() (after, before map[logentry.LSN]int) {
	var global []logentry.LSN
	for _, lsn := range c.lsns {
		if c.shardOf[lsn] == shardmap.GlobalID {
			global = append(global, lsn)
		}
	}
	after, before = map[logentry.LSN]int{}, map[logentry.LSN]int{}
	last := -1
	for _, lsn := range global {
		if start, ok := c.historyIndex().CommitStart(&c.idem, lsn); ok {
			last = max(last, start)
		}
		after[lsn] = last
	}
	first := math.MaxInt
	for k := len(global) - 1; k >= 0; k-- {
		if j, ok := c.commitOp[global[k]]; ok && c.ops[j].Outcome == history.OK && c.ops[j].Ended >= 0 {
			first = min(first, c.ops[j].Ended)
		}
		before[global[k]] = first
	}
	return after, before
}

// checkStatsRow checks the row row of system.schedule_stats that the
// operation op read, of the Schedule whose known states are in the spans
// spans. It checks CR-3: its last_scheduled_at, skipped_count, and
// blocked_reason are those of a state of the firing that an entry wrote,
// or of no state when no entry wrote one. And it checks CR-4 on its state,
// paused_at, next_at, and blocked_reason, as the comment of the checks of
// the Schedules says.
func (c *TxChecker) checkStatsRow(op history.Op, row []history.Value, spans []settledSpan) {
	if len(row) != workload.ScheduleStatsColumns || row[0].String == nil {
		return
	}
	tracks := c.schedules.byName[*row[0].String]
	if len(tracks) != 1 {
		// The read can be of a Schedule that a DROP and a CREATE of one name
		// gave another ID.
		return
	}
	t := tracks[0]
	state, pausedAt, next, blockedReason, lastAt, count := row[1], row[2], row[3], row[4], row[5], row[6]
	c.checkStatsPause(op, t.name, state, pausedAt, next, blockedReason, spans)
	last, hasLast := workload.ValueTime(lastAt)
	blocked := blockedReason.String != nil && *blockedReason.String == "BUFFER_FULL"
	var n uint64
	if count.Uint64 != nil {
		n = *count.Uint64
	}
	matches := func(st streamkey.ScheduleState) bool {
		return st.HasLastScheduled == hasLast && (!hasLast || st.LastScheduledMicros == ids.EpochMicros(last.UnixMicro())) && skipped(st) == n && (st.BlockedReason == streamkey.BlockedBufferFull) == blocked
	}
	if slices.ContainsFunc(append([]streamkey.ScheduleState{{}}, t.states...), matches) {
		return
	}
	c.add("CR-3", "operation %d read last_scheduled_at %s, skipped_count %d, and blocked_reason %s of the Schedule %s, which no state of its firing that an entry committed has", op.ID, describeValue(lastAt), n, describeValue(blockedReason), t.name)
}

// checkStatsPause checks CR-4 on the state, paused_at, next_at, and
// blocked_reason of the Schedule name that the operation op read, against
// the spans spans in which the Schedule has a known state: ACTIVE before
// its first PAUSE when spans is nil.
func (c *TxChecker) checkStatsPause(op history.Op, name string, state, pausedAt, next, blockedReason history.Value, spans []settledSpan) {
	if spans == nil {
		spans = []settledSpan{{from: 0, to: math.MaxInt}}
	}
	k := slices.IndexFunc(spans, func(s settledSpan) bool { return op.Invoked >= s.from && op.Ended >= 0 && op.Ended < s.to })
	if k < 0 {
		return
	}
	s := spans[k]
	switch {
	case state.String == nil || *state.String != describePause(s.paused) || s.paused == pausedAt.Null:
		c.add("CR-4", "operation %d read the state %s with paused_at %s of the Schedule %s, which was %s from event %d of the history up to the next PAUSE or RESUME", op.ID, describeValue(state), describeValue(pausedAt), name, describePause(s.paused), s.from)
	case s.paused && (!next.Null || !blockedReason.Null):
		c.add("CR-4", "operation %d read next_at %s and blocked_reason %s of the Schedule %s, which was PAUSED from event %d of the history up to the next PAUSE or RESUME: a paused Schedule has no next time and does not wait", op.ID, describeValue(next), describeValue(blockedReason), name, s.from)
	case !s.paused && next.Null:
		c.add("CR-4", "operation %d read no next_at of the Schedule %s, which was ACTIVE from event %d of the history up to the next PAUSE or RESUME", op.ID, name, s.from)
	case s.window != nil && s.window.pausedAt == nil:
		s.window.pausedAt, s.window.pausedAtReadFrom = &pausedAt, op.ID
	case s.window != nil && !sameTimestamp(*s.window.pausedAt, pausedAt):
		c.add("CR-4", "operation %d read paused_at %s of the Schedule %s, and operation %d read %s in the same paused window, which a PAUSE of a paused Schedule keeps", op.ID, describeValue(pausedAt), name, s.window.pausedAtReadFrom, describeValue(*s.window.pausedAt))
	}
}

// CountLifeScheduleScenes counts SceneScheduleMissedWhileStopped: the first
// firing of a Schedule in a life whose clock started after the life before
// it, which counts several scheduled times.
func CountLifeScheduleScenes(c *TxChecker, ends workload.LifeEnds) Scenes {
	s := Scenes{SceneScheduleMissedWhileStopped: 0}
	for k := 1; k < len(ends.Starts); k++ {
		start := ends.Starts[k]
		if start.IsZero() || ends.Starts[k-1].IsZero() {
			continue
		}
		for _, t := range c.schedules.tracks {
			if k := slices.IndexFunc(t.fires, func(f scheduleFiring) bool { return f.at >= ids.EpochMicros(start.UnixMicro()) }); k >= 0 && t.fires[k].counted > 1 {
				s[SceneScheduleMissedWhileStopped]++
			}
		}
	}
	return s
}

// checkTickReads checks CR-1 on each read of unsettled_events(<schedule>)
// of the load that succeeded (UnsettledTicksSQL): each row is a tick that a
// committed entry appended to the Schedule, with its _scheduled_at and its
// _trigger.
func (c *TxChecker) checkTickReads() {
	for _, op := range c.ops {
		if op.Request == nil || op.Outcome != history.OK || len(op.Request.Steps()) != 1 || op.Response == nil || len(op.Response.Results) != 1 {
			continue
		}
		var name string
		for n := range c.schedules.byName {
			if op.Request.Steps()[0].SQL == workload.UnsettledTicksSQL(n) {
				name = n
			}
		}
		if name == "" {
			continue
		}
		for _, row := range op.Response.Results[0].Rows {
			if len(row) != 5 || row[0].UUID == nil {
				c.add("", "operation %d reads the ticks of %s, and its row %v is not a tick", op.ID, name, row)
				continue
			}
			var ce *committedEvent
			if id, err := uuidvalue.Parse(*row[0].UUID); err == nil {
				ce = c.streams.byID[id]
			}
			at, _ := workload.ValueTime(row[2])
			switch {
			case ce == nil || !ce.event.HasTick || c.streams.names[ce.stream] != name:
				c.add("CR-1", "operation %d reads the tick %s of the Schedule %s, which no committed entry appended to it", op.ID, *row[0].UUID, name)
			case at.UnixMicro() != ce.event.ScheduledAt || row[3].String == nil || *row[3].String != tickTrigger(ce.event.Trigger):
				c.add("CR-1", "operation %d reads the tick %s of the Schedule %s with _scheduled_at %s and _trigger %s, and its entry has %s and %s", op.ID, ce.tag(), name, describeValue(row[2]), describeValue(row[3]), microsText(ce.event.ScheduledAt), tickTrigger(ce.event.Trigger))
			}
		}
	}
}
