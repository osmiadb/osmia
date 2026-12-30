package schedulecheck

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
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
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

// The value of _trigger of a manual tick of a Schedule.
const triggerManual = "manual"

// scheduleChecker is what the checks of the Schedules read.
type Checker struct {
	// defs holds the definition of each Schedule that Meta committed last,
	// which an ALTER SCHEDULE changes (checkScheduleDefs).
	defs   map[catalog.ObjectID]*catalog.Schedule
	tracks map[catalog.ObjectID]*scheduleTrack
	// byName holds the Schedules of each name, in the order of their
	// creation.
	byName    map[string][]*scheduleTrack
	bgControl catalog.ControlState
	scenes    checkcore.Scenes
}

func NewChecker() Checker {
	s := Checker{defs: map[catalog.ObjectID]*catalog.Schedule{}, tracks: map[catalog.ObjectID]*scheduleTrack{}, byName: map[string][]*scheduleTrack{}, scenes: checkcore.Scenes{}}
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
	lastCron     opt.Val[checkcore.StreamEventView]
	lastCronLeft bool
	// manualWhilePaused holds the manual ticks that an entry committed
	// while the catalog of the Global Shard held the Schedule paused.
	manualWhilePaused map[[16]byte]bool
	// fires are the entries of the firing that counted scheduled times, in
	// their order, and autoFires the entries of the firing that added cron
	// ticks or counted times while the catalog of the Global Shard held the
	// Schedule active.
	fires      []scheduleFiring
	autoFires  []autoFire
	resetFloor opt.Val[ids.EpochMicros]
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
func (sc *Checker) track(id catalog.ObjectID) *scheduleTrack {
	t := sc.tracks[id]
	if t == nil {
		t = &scheduleTrack{id: id, manualWhilePaused: map[[16]byte]bool{}}
		sc.tracks[id] = t
	}
	return t
}

// oracleBaseline computes the effective baseline independently from anchor,
// bgResume, and st so the oracle does not share product reset matching.
func oracleBaseline(anchor int64, bgResume opt.Val[ids.EpochMicros], st streamkey.ScheduleState) int64 {
	if !st.HasResetBase {
		base := anchor
		if r, ok := bgResume.Get(); ok {
			base = max(base, int64(r))
		}
		if st.HasLastScheduled {
			base = max(base, int64(st.LastScheduledMicros))
		}
		return base
	}
	base := int64(st.ResetBaseMicros)
	if anchor != int64(st.ReplacedAnchorMicros) {
		base = max(base, anchor)
	}
	if r, ok := bgResume.Get(); ok && (!st.HasReplacedResume || r != st.ReplacedResumeMicros) {
		base = max(base, int64(r))
	}
	return base
}

// oracleMatchesReset reports whether st records a reset baseline whose
// replaced anchor and instance resume time equal anchor and bgResume.
func oracleMatchesReset(st streamkey.ScheduleState, anchor int64, bgResume opt.Val[ids.EpochMicros]) bool {
	if !st.HasResetBase || int64(st.ReplacedAnchorMicros) != anchor {
		return false
	}
	r, hasR := bgResume.Get()
	return st.HasReplacedResume == hasR && (!hasR || st.ReplacedResumeMicros == r)
}

// baseline returns the time after which the firing of the version v, whose
// state is st, counts the scheduled times, floored by the latest RESUME
// BACKGROUND commit time when present.
func baseline(v *scheduleVersion, bgResume opt.Val[ids.EpochMicros], st streamkey.ScheduleState) int64 {
	return oracleBaseline(v.anchor, bgResume, st)
}

// skipped returns the number of the skipped times of st.
func skipped(st streamkey.ScheduleState) uint64 {
	return st.SkippedMissedCount + st.SkippedStillRunningCount
}

// applySchedules applies the entry at lsn of operation i, or of no batch
// when i is -1, whose changes are ch, to the Schedules of the checks, and
// checks the firing of each Schedule that it changes, as the comment of the
// checks of the Schedules says.
func (sc *Checker) Apply(env Env, lsn logentry.LSN, i int, ch ApplyChanges) error {
	at := ids.EpochMicrosOf(env.History.LeaderTime[lsn])
	switch env.History.ShardOf[lsn] {
	case shardmap.MetaID:
		for _, name := range slices.Sorted(maps.Keys(ch.ScheduleNames)) {
			t := sc.track(ch.ScheduleNames[name])
			t.name = name
			sc.byName[name] = append(sc.byName[name], t)
		}
		for _, id := range slices.Sorted(maps.Keys(ch.Schedules)) {
			d := ch.Schedules[id]
			sc.defs[id] = d
			sc.track(id).addVersion(at, d)
		}
		for _, id := range ch.DroppedObjects {
			delete(sc.defs, id)
		}
		return nil
	case shardmap.GlobalID:
		if i >= 0 {
			sc.checkManualTicks(env, lsn, i)
		}
	default:
		return nil
	}
	puts := map[catalog.ObjectID]*streamkey.ScheduleState{}
	for _, m := range ch.SchedState {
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
	ticks := map[catalog.ObjectID][]checkcore.StreamEventView{}
	for ce := range env.Streams.AppendedAt(lsn) {
		if ce.Tick.IsSome() {
			ticks[catalog.ObjectID(ce.Stream)] = append(ticks[catalog.ObjectID(ce.Stream)], ce)
		}
	}
	touched := map[catalog.ObjectID]bool{}
	for _, id := range slices.Sorted(maps.Keys(puts)) {
		touched[id] = true
	}
	for _, id := range slices.Sorted(maps.Keys(ticks)) {
		touched[id] = true
	}
	for _, id := range slices.Sorted(maps.Keys(ch.Schedules)) {
		touched[id] = true
	}
	oldControl := sc.bgControl
	nextControl := oldControl
	if ctrl, ok := ch.ControlState.Get(); ok {
		nextControl = ctrl
		sc.bgControl = ctrl
	}
	dropped := make(map[catalog.ObjectID]bool, len(ch.DroppedObjects))
	for _, id := range ch.DroppedObjects {
		dropped[id] = true
	}
	// On a false -> true background_paused transition, check every active
	// Schedule held by the Global Shard even if this entry omits its state.
	isBGPauseTransition := !oldControl.BackgroundPaused && nextControl.BackgroundPaused && nextControl.BackgroundPausedAtMicros.IsSome()
	if isBGPauseTransition {
		for _, id := range slices.Sorted(maps.Keys(sc.tracks)) {
			t := sc.tracks[id]
			if t.global != nil && !t.global.def.PausedAt.IsSome() && !dropped[id] {
				touched[id] = true
			}
		}
	}
	for _, id := range slices.Sorted(maps.Keys(touched)) {
		t := sc.tracks[id]
		if t == nil {
			env.Findings.AddViolation("TX-2", "the committed entry at LSN %d of the Global Shard changes the Schedule %d, which no entry of Meta created", lsn, id)
			continue
		}
		sc.checkFiring(env, lsn, i, at, t, ch.Schedules[id], puts[id], ticks[id], oldControl, nextControl)
	}
	for _, id := range ch.DroppedObjects {
		if t := sc.tracks[id]; t != nil {
			t.global = nil
		}
	}
	for _, id := range slices.Sorted(maps.Keys(sc.tracks)) {
		sc.followLastCron(env, sc.tracks[id])
	}
	return nil
}

// addVersion adds the version d of the Schedule, which an entry of Meta
// committed at the leader time at.
func (t *scheduleTrack) addVersion(at ids.EpochMicros, d *catalog.Schedule) {
	v := &scheduleVersion{def: *d, anchor: int64(at)}
	if n := len(t.versions); n > 0 {
		prev := t.versions[n-1]
		resumed := prev.def.PausedAt.IsSome() && !d.PausedAt.IsSome()
		if d.Cron == prev.def.Cron && d.TimeZone == prev.def.TimeZone && !resumed {
			v.anchor = prev.anchor
		}
		if d.PausedAt.IsSome() {
			v.paused = prev.paused
			if !prev.def.PausedAt.IsSome() {
				v.paused = int64(at)
			}
		}
	} else if d.PausedAt.IsSome() {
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
func (sc *Checker) followLastCron(env Env, t *scheduleTrack) {
	lastCron, has := t.lastCron.Get()
	if !has || t.lastCronLeft {
		return
	}
	if !sc.unsettledTick(env, t.id, lastCron.ID) {
		t.lastCronLeft = true
	}
}

// unsettledTick reports whether the tick id of the Schedule sched waits
// for a delivery or is in process on the Global Shard, and is not in the
// DLQ.
func (sc *Checker) unsettledTick(env Env, sched catalog.ObjectID, id [16]byte) bool {
	return env.Consumers.UnsettledTick(sched, id)
}

// unsettledTicks returns the number of the ticks of the Schedule sched that
// wait for a delivery or are in process.
func (sc *Checker) unsettledTicks(env Env, sched catalog.ObjectID) int {
	return env.Consumers.UnsettledTicks(sched)
}

// tickSize is the size of a tick in the limits of a Schedule.
var tickSize = logentry.StreamEvent{HasTick: true, Trigger: logentry.TickCron}.Size()

// checkFiring checks the entry at lsn of operation i, or of no batch when i
// is -1, of the Global Shard, at the leader time at, on the Schedule t: d is
// the definition of t that the entry writes into the catalog of the Global
// Shard, or nil, put the state of the firing that the entry writes, or nil,
// and ticks the ticks of t that it appends.
func (sc *Checker) checkFiring(env Env, lsn logentry.LSN, i int, at ids.EpochMicros, t *scheduleTrack, d *catalog.Schedule, put *streamkey.ScheduleState, ticks []checkcore.StreamEventView, oldControl, nextControl catalog.ControlState) {
	add := func(invariant, format string, args ...any) {
		env.Findings.AddViolation(invariant, "the committed entry at LSN %d of the Global Shard %s, of the Schedule %s", lsn, fmt.Sprintf(format, args...), t.name)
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
	var cron []checkcore.StreamEventView
	for _, ce := range ticks {
		switch tickOf(ce) {
		case logentry.TickCron:
			cron = append(cron, ce)
		case logentry.TickManual:
			if view != nil && view.def.PausedAt.IsSome() {
				t.manualWhilePaused[ce.ID] = true
			}
		}
	}
	counts := st.HasLastScheduled != old.HasLastScheduled || st.LastScheduledMicros != old.LastScheduledMicros || skipped(st) != skipped(old)
	resetWritten := put != nil && put.HasResetBase && (!old.HasResetBase || put.ResetBaseMicros != old.ResetBaseMicros || put.ReplacedAnchorMicros != old.ReplacedAnchorMicros || put.HasReplacedResume != old.HasReplacedResume || put.ReplacedResumeMicros != old.ReplacedResumeMicros)
	if counts && st.HasLastScheduled && old.HasLastScheduled && st.LastScheduledMicros < old.LastScheduledMicros {
		if !old.HasResetBase || view == nil || int64(st.LastScheduledMicros) <= oracleBaseline(view.anchor, oldControl.ScheduleResumeMicros, old) {
			add("CR-2", "moves the last counted time back from %s to %s", checkcore.MicrosText(int64(old.LastScheduledMicros)), checkcore.MicrosText(int64(st.LastScheduledMicros)))
		}
	}
	if skipped(st) < skipped(old) || st.SkippedStillRunningCount < old.SkippedStillRunningCount {
		add("CR-3", "lowers the counts of the skipped times from %d missed and %d still running to %d and %d", old.SkippedMissedCount, old.SkippedStillRunningCount, st.SkippedMissedCount, st.SkippedStillRunningCount)
	}
	isBGPauseTransition := !oldControl.BackgroundPaused && nextControl.BackgroundPaused && nextControl.BackgroundPausedAtMicros.IsSome()
	if put != nil {
		checkKeptReset(add, view, old, st, counts, oldControl.ScheduleResumeMicros)
	}
	switch {
	case i < 0 && ((next != nil && view != next) || (isBGPauseTransition && view != nil)):
		sc.checkLiquidation(add, view, next, old, st, cron, oldControl, nextControl)
	case !counts && len(cron) == 0:
		if resetWritten {
			sc.checkReset(add, at, t, view, old, st, oldControl.ScheduleResumeMicros)
		}
	case i >= 0:
		add("CR-3", "is of the transaction of operation %d, and counts scheduled times or adds cron ticks, which only the firing does", env.History.Ops[i].ID)
	case view == nil:
		add("CR-3", "counts scheduled times or adds cron ticks, and the catalog of the Global Shard has no Schedule")
	default:
		if !view.def.PausedAt.IsSome() {
			t.autoFires = append(t.autoFires, autoFire{lsn: lsn, cron: len(cron)})
		}
		sc.checkFire(env, add, at, t, view, old, st, cron, oldControl.ScheduleResumeMicros)
	}
	if st.BlockedReason == streamkey.BlockedDiskFull {
		if len(cron) > 0 || skipped(st) != skipped(old) {
			add("CR-3", "sets blocked_reason 'DISK_FULL' while adding %d cron ticks and %d skipped times", len(cron), skipped(st)-skipped(old))
		}
		if old.BlockedReason == streamkey.BlockedDiskFull && put != nil {
			add("CR-3", "writes blocked_reason 'DISK_FULL' again while already blocked")
		} else if old.BlockedReason != streamkey.BlockedDiskFull {
			sc.scenes[SceneScheduleBlockedDiskFull]++
		}
	}
	if st.BlockedReason == streamkey.BlockedBufferFull && old.BlockedReason != streamkey.BlockedBufferFull && view != nil {
		def := view.def
		if next != nil {
			def = next.def
		}
		if room := uint64(sc.unsettledTicks(env, t.id)+1) * tickSize; room <= def.MaxSizeBytes {
			add("CR-3", "makes the firing wait with 'BUFFER_FULL', and the %d ticks that are not settled leave room for a tick in max_bytes %d", sc.unsettledTicks(env, t.id), def.MaxSizeBytes)
		}
		sc.scenes[SceneScheduleBufferFull]++
	}
	for _, ce := range cron {
		if lastCron, hasLast := t.lastCron.Get(); hasLast {
			if !t.lastCronLeft && sc.unsettledTick(env, t.id, lastCron.ID) {
				add("CR-5", "adds the cron tick %s of %s while the cron tick %s of %s before it is not settled and was never in the DLQ", eventTagOf(env.Streams, ce.ID), checkcore.MicrosText(ce.ScheduledAt), eventTagOf(env.Streams, lastCron.ID), checkcore.MicrosText(lastCron.ScheduledAt))
			}
			if ce.ScheduledAt <= lastCron.ScheduledAt {
				floor, hasFloor := t.resetFloor.Get()
				if !hasFloor || ids.EpochMicros(ce.ScheduledAt) <= floor || floor >= ids.EpochMicros(lastCron.ScheduledAt) {
					add("CR-2", "adds the cron tick %s of %s, and the cron tick %s before it has the scheduled time %s", eventTagOf(env.Streams, ce.ID), checkcore.MicrosText(ce.ScheduledAt), eventTagOf(env.Streams, lastCron.ID), checkcore.MicrosText(lastCron.ScheduledAt))
				} else {
					t.resetFloor = opt.None[ids.EpochMicros]()
				}
			} else if t.resetFloor.IsSome() {
				t.resetFloor = opt.None[ids.EpochMicros]()
			}
			if t.lastCronLeft && sc.unsettledTicks(env, t.id) > 0 {
				sc.scenes[SceneScheduleFiresPastUnsettled]++
			}
		}
		t.lastCron, t.lastCronLeft = opt.Some(ce), false
	}
	if put != nil {
		t.state = st
		t.states = append(t.states, st)
	}
	if next != nil {
		t.global = next
	}
}

// checkKeptReset checks the reset baseline that an entry leaves in the state
// of the firing, which the checks of the later entries count from: an entry
// that counts moves a kept reset to its last counted time and keeps what it
// replaced, and an entry drops a reset only when the anchor and the instance
// resume time are not after the time from which the firing goes on.
func checkKeptReset(add func(invariant, format string, args ...any), view *scheduleVersion, old, st streamkey.ScheduleState, counts bool, bgResume opt.Val[ids.EpochMicros]) {
	switch {
	case counts && st.HasResetBase:
		if st.ResetBaseMicros != st.LastScheduledMicros {
			add("CR-3", "counts up to %s and leaves its reset baseline at %s", checkcore.MicrosText(int64(st.LastScheduledMicros)), checkcore.MicrosText(int64(st.ResetBaseMicros)))
		}
		if old.HasResetBase && (st.ReplacedAnchorMicros != old.ReplacedAnchorMicros || st.HasReplacedResume != old.HasReplacedResume || st.ReplacedResumeMicros != old.ReplacedResumeMicros) {
			add("CR-3", "counts scheduled times and changes the anchor or resume time that its reset replaced")
		}
	case old.HasResetBase && !st.HasResetBase:
		if view == nil {
			add("CR-3", "drops its reset baseline, and the catalog of the Global Shard has no Schedule")
			return
		}
		from := int64(st.LastScheduledMicros)
		if !counts {
			from = oracleBaseline(view.anchor, bgResume, old)
		}
		if raw := oracleBaseline(view.anchor, bgResume, st); raw != from {
			add("CR-3", "drops its reset baseline and goes on from %s, not from %s", checkcore.MicrosText(raw), checkcore.MicrosText(from))
		}
	}
}

// checkReset checks a reset-only state write committed after the clock
// stepped strictly behind a planned time before the stored baseline.
func (sc *Checker) checkReset(add func(invariant, format string, args ...any), at ids.EpochMicros, t *scheduleTrack, view *scheduleVersion, old, st streamkey.ScheduleState, bgResume opt.Val[ids.EpochMicros]) {
	if view == nil {
		add("CR-3", "resets its baseline, and the catalog of the Global Shard has no Schedule")
		return
	}
	if view.def.PausedAt.IsSome() {
		add("CR-4", "resets its baseline, and the catalog of the Global Shard holds the Schedule paused since %s", checkcore.MicrosText(view.paused))
		return
	}
	if !oracleMatchesReset(st, view.anchor, bgResume) {
		add("CR-3", "resets its baseline with replaced anchor or resume time that does not match the catalog")
		return
	}
	if st.ResetBaseMicros != at {
		add("CR-3", "resets its baseline to %s, which is not the entry date %s", checkcore.MicrosText(int64(st.ResetBaseMicros)), checkcore.MicrosText(int64(at)))
		return
	}
	storedBase := baseline(view, bgResume, old)
	if int64(at) >= storedBase {
		add("CR-3", "resets its baseline to %s, which is not before the stored baseline %s", checkcore.MicrosText(int64(at)), checkcore.MicrosText(storedBase))
		return
	}
	crossed, err := scheduleOracle(view.def.Cron, view.def.TimeZone, int64(at), storedBase-1)
	if err != nil {
		add("CR-1", "has a rule that the checks cannot read: %v", err)
		return
	}
	if len(crossed) == 0 {
		add("CR-3", "resets its baseline to %s with no planned time strictly between %s and %s", checkcore.MicrosText(int64(at)), checkcore.MicrosText(int64(at)), checkcore.MicrosText(storedBase))
		return
	}
	t.resetFloor = opt.Some(at)
}

// checkFire checks an entry of the firing of the version view of t, at the
// leader time at, that moves the state of the firing from old to st and
// adds the cron ticks cron.
func (sc *Checker) checkFire(env Env, add func(invariant, format string, args ...any), at ids.EpochMicros, t *scheduleTrack, view *scheduleVersion, old, st streamkey.ScheduleState, cron []checkcore.StreamEventView, bgResume opt.Val[ids.EpochMicros]) {
	if view.def.PausedAt.IsSome() {
		add("CR-4", "counts scheduled times or adds %d cron ticks, and the catalog of the Global Shard holds the Schedule paused since %s", len(cron), checkcore.MicrosText(view.paused))
		return
	}
	base := baseline(view, bgResume, old)
	upTo := st.LastScheduledMicros
	if !st.HasLastScheduled {
		upTo = ids.EpochMicros(base)
	}
	walk := upTo
	for _, ce := range cron {
		walk = max(walk, ids.EpochMicros(ce.ScheduledAt))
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
		switch {
		case ce.ScheduledAt > ce.EmittedAt:
			add("CR-1", "adds the cron tick %s of %s, which is after its _emitted_at %s", eventTagOf(env.Streams, ce.ID), checkcore.MicrosText(ce.ScheduledAt), checkcore.MicrosText(ce.EmittedAt))
		case ce.VisibleAt != ce.EmittedAt:
			add("CR-1", "adds the cron tick %s with _visible_at %s, which is not its _emitted_at %s", eventTagOf(env.Streams, ce.ID), checkcore.MicrosText(ce.VisibleAt), checkcore.MicrosText(ce.EmittedAt))
		case !slices.Contains(all, ce.ScheduledAt):
			add("CR-1", "adds the cron tick %s of %s, which is not a scheduled time of the rule %q in %s after %s", eventTagOf(env.Streams, ce.ID), checkcore.MicrosText(ce.ScheduledAt), view.def.Cron, view.def.TimeZone, checkcore.MicrosText(base))
		case !st.HasLastScheduled || ids.EpochMicros(ce.ScheduledAt) > st.LastScheduledMicros:
			add("CR-2", "adds the cron tick %s of %s, and its state of the firing does not count that time: the next firing can add a tick of the same time again", eventTagOf(env.Streams, ce.ID), checkcore.MicrosText(ce.ScheduledAt))
		}
	}
	if upTo > at {
		add("CR-3", "counts the scheduled time %s, which has not passed at the leader time %s", checkcore.MicrosText(int64(upTo)), checkcore.MicrosText(int64(at)))
	}
	switch n := uint64(len(times)); {
	case len(cron) > 1:
		add("CR-3", "adds %d cron ticks for the %d scheduled times after %s: one firing adds a tick for the latest time alone", len(cron), n, checkcore.MicrosText(base))
	case n != uint64(len(cron))+missed+still:
		add("CR-3", "counts the %d scheduled times of the rule %q in %s after %s up to %s as %d cron ticks, %d missed, and %d still running", n, view.def.Cron, view.def.TimeZone, checkcore.MicrosText(base), checkcore.MicrosText(int64(upTo)), len(cron), missed, still)
	case len(cron) == 1 && (ids.EpochMicros(cron[0].ScheduledAt) != upTo || still > 0):
		add("CR-3", "adds the cron tick of %s and counts up to %s with %d still running: the tick is of the latest time", checkcore.MicrosText(cron[0].ScheduledAt), checkcore.MicrosText(int64(upTo)), still)
	case len(cron) == 0 && n > 0 && still == 0:
		add("CR-3", "counts the %d scheduled times after %s up to %s as missed, with no tick and none still running", n, checkcore.MicrosText(base), checkcore.MicrosText(int64(upTo)))
	case len(cron) == 0 && still > 1:
		add("CR-5", "counts %d scheduled times as still running in one firing: only the latest is", still)
	case len(cron) == 0 && still == 1 && (!t.lastCron.IsSome() || t.lastCronLeft):
		add("CR-5", "counts the scheduled time %s as still running, and the last cron tick of the Schedule was settled or moved to the DLQ: a manual tick and a tick that REDRIVE moved back do not hold the firing back", checkcore.MicrosText(int64(upTo)))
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

type liquidationInterval struct {
	rule   *scheduleVersion
	anchor int64
	upTo   int64
}

// expectedLiquidations computes the liquidation intervals that a Global Shard
// catalog-sync entry must count when control state moves from oldControl to
// nextControl and a Schedule descriptor moves from view to next. It mirrors
// catalog.ScheduleLiquidations: no interval is emitted when oldControl
// already pauses background work, raw anchors are preserved so stored reset
// baselines match, and intervals for rules already active in view are emitted
// even when upTo <= anchor.
func expectedLiquidations(oldControl, nextControl catalog.ControlState, view, next *scheduleVersion) []liquidationInterval {
	if oldControl.BackgroundPaused {
		return nil
	}
	var bgPausedAt opt.Val[ids.EpochMicros]
	if nextControl.BackgroundPaused {
		bgPausedAt = nextControl.BackgroundPausedAtMicros
	}
	capAt := func(upTo int64) int64 {
		if at, ok := bgPausedAt.Get(); ok {
			return min(upTo, int64(at))
		}
		return upTo
	}
	var out []liquidationInterval
	if next == nil {
		if at, ok := bgPausedAt.Get(); ok && view != nil && !view.def.PausedAt.IsSome() {
			out = append(out, liquidationInterval{rule: view, anchor: view.anchor, upTo: int64(at)})
		}
		return out
	}
	if view == nil || view.def.PausedAt.IsSome() {
		if at, ok := bgPausedAt.Get(); ok && !next.def.PausedAt.IsSome() && next.anchor < int64(at) {
			out = append(out, liquidationInterval{rule: next, anchor: next.anchor, upTo: int64(at)})
		}
		return out
	}
	if next.anchor != view.anchor {
		out = append(out, liquidationInterval{rule: view, anchor: view.anchor, upTo: capAt(next.anchor)})
	}
	switch {
	case next.def.PausedAt.IsSome():
		if upTo := capAt(next.paused); next.anchor == view.anchor || upTo > next.anchor {
			out = append(out, liquidationInterval{rule: next, anchor: next.anchor, upTo: upTo})
		}
	case bgPausedAt.IsSome():
		if at, _ := bgPausedAt.Get(); next.anchor == view.anchor || int64(at) > next.anchor {
			out = append(out, liquidationInterval{rule: next, anchor: next.anchor, upTo: int64(at)})
		}
	}
	return out
}

// checkLiquidation checks a Global Shard catalog-sync entry that changes a
// Schedule version from view to next or pauses background work, moving the
// firing state from old to st.
func (sc *Checker) checkLiquidation(add func(invariant, format string, args ...any), view, next *scheduleVersion, old, st streamkey.ScheduleState, cron []checkcore.StreamEventView, oldControl, nextControl catalog.ControlState) {
	if len(cron) > 0 {
		add("CR-3", "changes the catalog of the Schedule, and adds %d cron ticks", len(cron))
	}
	intervals := expectedLiquidations(oldControl, nextControl, view, next)
	if len(intervals) == 0 && (oldControl.BackgroundPaused || (view != nil && view.def.PausedAt.IsSome() && (next == nil || next.def.PausedAt.IsSome() || !nextControl.BackgroundPaused))) {
		if skipped(st) != skipped(old) || st.LastScheduledMicros != old.LastScheduledMicros || st.HasLastScheduled != old.HasLastScheduled {
			if oldControl.BackgroundPaused {
				add("CR-4", "counts scheduled times while background work is paused")
			} else {
				add("CR-4", "counts scheduled times, and the catalog of the Global Shard holds the Schedule paused since %s", checkcore.MicrosText(view.paused))
			}
		}
		return
	}
	var times []int64
	last := old
	for _, iv := range intervals {
		base := oracleBaseline(iv.anchor, oldControl.ScheduleResumeMicros, last)
		ts, err := scheduleOracle(iv.rule.def.Cron, iv.rule.def.TimeZone, base, iv.upTo)
		if err != nil {
			add("CR-1", "has a rule that the checks cannot read: %v", err)
			return
		}
		if n := len(ts); n > 0 {
			times = append(times, ts...)
			last.HasLastScheduled, last.LastScheduledMicros = true, ids.EpochMicros(ts[n-1])
			if last.HasResetBase {
				last.ResetBaseMicros = ids.EpochMicros(ts[n-1])
			}
		}
	}
	missed := st.SkippedMissedCount - old.SkippedMissedCount
	still := st.SkippedStillRunningCount - old.SkippedStillRunningCount
	active := view
	if active == nil {
		active = next
	}
	if n := uint64(len(times)); n != missed+still || st.HasLastScheduled != last.HasLastScheduled || st.LastScheduledMicros != last.LastScheduledMicros {
		add("CR-3", "ends the rule %q in %s, and counts its scheduled times after %s as %d missed and %d still running up to %s, and the rule has %d such times up to %s", active.def.Cron, active.def.TimeZone, checkcore.MicrosText(baseline(active, oldControl.ScheduleResumeMicros, old)), missed, still, checkcore.MicrosText(int64(st.LastScheduledMicros)), n, checkcore.MicrosText(int64(last.LastScheduledMicros)))
	}
	if still > 1 {
		add("CR-5", "counts %d scheduled times as still running when the rule ends: only the latest is", still)
	}
	if next != nil && next.def.PausedAt.IsSome() && len(times) > 0 {
		sc.scenes[SceneSchedulePauseLiquidated]++
	}
}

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
			return nil, fmt.Errorf("more than %d minutes from %s to %s", oracleLimit, checkcore.MicrosText(after), checkcore.MicrosText(upTo))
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
// ChangesSchedules reports whether e mutates any Schedule descriptor or state.
func ChangesSchedules(e logentry.Entry) bool {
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
func (sc *Checker) checkManualTicks(env Env, lsn logentry.LSN, i int) {
	manual := map[logentry.StreamID][]checkcore.StreamEventView{}
	for ce := range env.Streams.AppendedAt(lsn) {
		if ce.Tick.IsSome() && tickOf(ce) == logentry.TickManual {
			manual[ce.Stream] = append(manual[ce.Stream], ce)
		}
	}
	if len(manual) == 0 {
		return
	}
	op := env.History.Ops[i]
	for j, s := range env.History.Statements[i] {
		tr, ok := s.(*syntax.TriggerSchedule)
		if !ok {
			continue
		}
		id, ok := env.EventSchema.StreamID(tr.Name.Name.Name)
		if !ok || len(manual[id]) == 0 {
			continue
		}
		ce := manual[id][0]
		manual[id] = manual[id][1:]
		want := ce.EmittedAt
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
		if ce.ScheduledAt != want || ce.VisibleAt != ce.EmittedAt {
			env.Findings.AddViolation("CR-1", "the committed entry at LSN %d of the transaction of operation %d appends the manual tick %s of its statement %d with _scheduled_at %s and _visible_at %s, and the statement gives %s and _emitted_at %s", lsn, op.ID, eventTagOf(env.Streams, ce.ID), j, checkcore.MicrosText(ce.ScheduledAt), checkcore.MicrosText(ce.VisibleAt), checkcore.MicrosText(want), checkcore.MicrosText(ce.EmittedAt))
		}
	}
}

// checkScheduleEnds runs the checks of the Schedules that need the whole
// run: the reads of system.schedule_stats, and the scenes of the manual
// ticks that a worker got. It adds the scenes of the Schedules to the
// scenes of the checks.
func (sc *Checker) CheckEnds(env Env) {
	for _, rc := range env.Consumes {
		if rc.Kind != history.ConsumeDelivery || rc.Delivery == nil || rc.Delivery.Trigger != triggerManual {
			continue
		}
		for _, ts := range sc.byName[rc.Consumer] {
			if slices.ContainsFunc(slices.SortedFunc(maps.Keys(ts.manualWhilePaused), checkcore.CompareEventID), func(id [16]byte) bool { return checkcore.EventIDText(id) == rc.Delivery.EventID }) {
				sc.scenes[SceneScheduleTriggerWhilePaused]++
			}
		}
	}
	sc.checkTickReads(env)
	spans := sc.checkSchedulePauses(env)
	for _, op := range env.History.Ops {
		if op.Request == nil || op.Outcome != history.OK || len(op.Request.Steps()) != 1 || op.Request.Steps()[0].SQL != workload.ScheduleStatsSQL || op.Response == nil || len(op.Response.Results) != 1 {
			continue
		}
		for _, row := range op.Response.Results[0].Rows {
			if len(row) == workload.ScheduleStatsColumns && row[0].String != nil {
				sc.checkStatsRow(env, op, row, spans[*row[0].String])
			}
		}
	}
	env.Findings.AddScenes(sc.scenes)
}

// checkSchedulePauses checks CR-4 on the PAUSEs and the RESUMEs of the
// Schedules and on the entries of the firing in their paused windows, as
// the comment of the checks of the Schedules says. It returns the spans in
// which each Schedule has a known state, by its name.
func (sc *Checker) checkSchedulePauses(env Env) map[string][]checkcore.SettledSpan {
	controls := map[string][]history.ConsumeRecord{}
	for _, rc := range env.Consumes {
		if rc.Kind == history.ConsumeControl && rc.Control != nil && rc.Control.Kind == workload.KindSchedule {
			controls[rc.Consumer] = append(controls[rc.Consumer], rc)
		}
	}
	spans := map[string][]checkcore.SettledSpan{}
	var after, before map[logentry.LSN]int
	for _, name := range slices.Sorted(maps.Keys(controls)) {
		windows, ss, _ := checkcore.CheckControls(env.Findings, "CR-4", name, controls[name])
		spans[name] = ss
		tracks := sc.byName[name]
		if len(tracks) != 1 || len(windows) == 0 {
			// A DROP and a CREATE of one name can give the windows to
			// another Schedule.
			continue
		}
		if after == nil {
			after, before = sc.globalBounds(env)
		}
		for _, f := range tracks[0].autoFires {
			from, okFrom := after[f.lsn]
			to, okTo := before[f.lsn]
			for _, w := range windows {
				if okFrom && okTo && from >= w.FromAt && to < w.ToAt {
					env.Findings.AddViolation("CR-4", "the committed entry at LSN %d of the Global Shard adds %d cron ticks or counts scheduled times of the Schedule %s, and an operation that started at event %d of the history, after the PAUSE SCHEDULE of record %d of the Consumers answered, committed before it, and an operation that ended at event %d, before the RESUME SCHEDULE after it was sent, committed after it", f.lsn, f.cron, name, from, w.From, to)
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
func (sc *Checker) globalBounds(env Env) (after, before map[logentry.LSN]int) {
	var global []logentry.LSN
	for _, lsn := range env.History.LSNs {
		if env.History.ShardOf[lsn] == shardmap.GlobalID {
			global = append(global, lsn)
		}
	}
	after, before = map[logentry.LSN]int{}, map[logentry.LSN]int{}
	last := -1
	for _, lsn := range global {
		if start, ok := env.History.CommitStart(env.Idem, lsn); ok {
			last = max(last, start)
		}
		after[lsn] = last
	}
	first := math.MaxInt
	for k := len(global) - 1; k >= 0; k-- {
		if j, ok := env.History.CommitOp[global[k]]; ok && env.History.Ops[j].Outcome == history.OK && env.History.Ops[j].Ended >= 0 {
			first = min(first, env.History.Ops[j].Ended)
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
func (sc *Checker) checkStatsRow(env Env, op history.Op, row []history.Value, spans []checkcore.SettledSpan) {
	if len(row) != workload.ScheduleStatsColumns || row[0].String == nil {
		return
	}
	tracks := sc.byName[*row[0].String]
	if len(tracks) != 1 {
		// The read can be of a Schedule that a DROP and a CREATE of one name
		// gave another ID.
		return
	}
	t := tracks[0]
	state, pausedAt, next, blockedReason, lastAt, count := row[1], row[2], row[3], row[4], row[5], row[6]
	sc.checkStatsPause(env, op, t.name, state, pausedAt, next, blockedReason, spans)
	last, hasLast := workload.ValueTime(lastAt)
	wantBlocked := streamkey.BlockedNone
	if blockedReason.String != nil {
		switch *blockedReason.String {
		case "BUFFER_FULL":
			wantBlocked = streamkey.BlockedBufferFull
		case "DISK_FULL":
			wantBlocked = streamkey.BlockedDiskFull
		default:
			env.Findings.AddViolation("CR-3", "operation %d read unknown blocked_reason %q of the Schedule %s", op.ID, *blockedReason.String, t.name)
			return
		}
	}
	var n uint64
	if count.Uint64 != nil {
		n = *count.Uint64
	}
	matches := func(st streamkey.ScheduleState) bool {
		return st.HasLastScheduled == hasLast && (!hasLast || st.LastScheduledMicros == ids.EpochMicros(last.UnixMicro())) && skipped(st) == n && st.BlockedReason == wantBlocked
	}
	if slices.ContainsFunc(append([]streamkey.ScheduleState{{}}, t.states...), matches) {
		return
	}
	env.Findings.AddViolation("CR-3", "operation %d read last_scheduled_at %s, skipped_count %d, and blocked_reason %s of the Schedule %s, which no state of its firing that an entry committed has", op.ID, checkcore.DescribeValue(lastAt), n, checkcore.DescribeValue(blockedReason), t.name)
}

// checkStatsPause checks CR-4 on the state, paused_at, next_at, and
// blocked_reason of the Schedule name that the operation op read, against
// the spans spans in which the Schedule has a known state: ACTIVE before
// its first PAUSE when spans is nil.
func (sc *Checker) checkStatsPause(env Env, op history.Op, name string, state, pausedAt, next, blockedReason history.Value, spans []checkcore.SettledSpan) {
	if spans == nil {
		spans = []checkcore.SettledSpan{{From: 0, To: math.MaxInt}}
	}
	k := slices.IndexFunc(spans, func(s checkcore.SettledSpan) bool { return op.Invoked >= s.From && op.Ended >= 0 && op.Ended < s.To })
	if k < 0 {
		return
	}
	s := spans[k]
	switch {
	case state.String == nil || *state.String != checkcore.DescribePause(s.Paused) || s.Paused == pausedAt.Null:
		env.Findings.AddViolation("CR-4", "operation %d read the state %s with paused_at %s of the Schedule %s, which was %s from event %d of the history up to the next PAUSE or RESUME", op.ID, checkcore.DescribeValue(state), checkcore.DescribeValue(pausedAt), name, checkcore.DescribePause(s.Paused), s.From)
	case s.Paused && (!next.Null || !blockedReason.Null):
		env.Findings.AddViolation("CR-4", "operation %d read next_at %s and blocked_reason %s of the Schedule %s, which was PAUSED from event %d of the history up to the next PAUSE or RESUME: a paused Schedule has no next time and does not wait", op.ID, checkcore.DescribeValue(next), checkcore.DescribeValue(blockedReason), name, s.From)
	case !s.Paused && next.Null:
		env.Findings.AddViolation("CR-4", "operation %d read no next_at of the Schedule %s, which was ACTIVE from event %d of the history up to the next PAUSE or RESUME", op.ID, name, s.From)
	case s.Window != nil && s.Window.PausedAt == nil:
		s.Window.PausedAt, s.Window.PausedAtReadFrom = &pausedAt, op.ID
	case s.Window != nil && !checkcore.SameTimestamp(*s.Window.PausedAt, pausedAt):
		env.Findings.AddViolation("CR-4", "operation %d read paused_at %s of the Schedule %s, and operation %d read %s in the same paused window, which a PAUSE of a paused Schedule keeps", op.ID, checkcore.DescribeValue(pausedAt), name, s.Window.PausedAtReadFrom, checkcore.DescribeValue(*s.Window.PausedAt))
	}
}

// CountLifeScheduleScenes counts SceneScheduleMissedWhileStopped: the first
// firing of a Schedule in a life whose clock started after the life before
// it, which counts several scheduled times.
func (sc *Checker) CountLifeScheduleScenes(ends workload.LifeEnds) checkcore.Scenes {
	s := checkcore.Scenes{SceneScheduleMissedWhileStopped: 0}
	for k := 1; k < len(ends.Starts); k++ {
		start := ends.Starts[k]
		if start.IsZero() || ends.Starts[k-1].IsZero() {
			continue
		}
		for _, id := range slices.Sorted(maps.Keys(sc.tracks)) {
			t := sc.tracks[id]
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
func (sc *Checker) checkTickReads(env Env) {
	for _, op := range env.History.Ops {
		if op.Request == nil || op.Outcome != history.OK || len(op.Request.Steps()) != 1 || op.Response == nil || len(op.Response.Results) != 1 {
			continue
		}
		var name string
		for _, n := range slices.Sorted(maps.Keys(sc.byName)) {
			if op.Request.Steps()[0].SQL == workload.UnsettledTicksSQL(n) {
				name = n
			}
		}
		if name == "" {
			continue
		}
		for _, row := range op.Response.Results[0].Rows {
			if len(row) != 5 || row[0].UUID == nil {
				env.Findings.AddViolation("", "operation %d reads the ticks of %s, and its row %v is not a tick", op.ID, name, row)
				continue
			}
			var ce checkcore.StreamEventView
			var hasEv bool
			if id, err := uuidvalue.Parse(*row[0].UUID); err == nil {
				ce, hasEv = env.Streams.EventByID(id)
			}
			at, _ := workload.ValueTime(row[2])
			switch {
			case !hasEv || !ce.Tick.IsSome() || streamName(env.EventSchema, ce.Stream) != name:
				env.Findings.AddViolation("CR-1", "operation %d reads the tick %s of the Schedule %s, which no committed entry appended to it", op.ID, *row[0].UUID, name)
			case at.UnixMicro() != ce.ScheduledAt || row[3].String == nil || *row[3].String != checkcore.TickTrigger(tickOf(ce)):
				env.Findings.AddViolation("CR-1", "operation %d reads the tick %s of the Schedule %s with _scheduled_at %s and _trigger %s, and its entry has %s and %s", op.ID, eventTagOf(env.Streams, ce.ID), name, checkcore.DescribeValue(row[2]), checkcore.DescribeValue(row[3]), checkcore.MicrosText(ce.ScheduledAt), checkcore.TickTrigger(tickOf(ce)))
			}
		}
	}
}

// Env supplies the read-only indexes, live views, and findings collector used
// by schedulecheck.
type Env struct {
	History     *checkcore.HistoryIndex
	Idem        *checkcore.IdempotencyIndex
	EventSchema checkcore.EventSchemaView
	Streams     checkcore.StreamView
	Consumers   checkcore.ConsumerView
	Findings    *checkcore.Findings
	Consumes    []history.ConsumeRecord
}

// ApplyChanges carries the borrowed slices and maps from one decoded entry
// that Checker.Apply inspects.
type ApplyChanges struct {
	SchedState     []logentry.Mutation
	ScheduleNames  map[string]catalog.ObjectID
	Schedules      map[catalog.ObjectID]*catalog.Schedule
	DroppedObjects []catalog.ObjectID
	ControlState   opt.Val[catalog.ControlState]
}

// ScheduleDef returns a cloned definition of Schedule id.
func (sc *Checker) ScheduleDef(id catalog.ObjectID) (catalog.Schedule, bool) {
	d := sc.defs[id]
	if d == nil {
		return catalog.Schedule{}, false
	}
	return *d.Clone(), true
}

func eventTagOf(streams checkcore.StreamView, id [16]byte) string {
	if tag, ok := streams.EventTag(id); ok {
		return tag
	}
	return "with the event ID " + checkcore.EventIDText(id)
}

func streamName(schema checkcore.EventSchemaView, id logentry.StreamID) string {
	name, _ := schema.StreamName(id)
	return name
}

func tickOf(ce checkcore.StreamEventView) logentry.TickTrigger {
	tr, _ := ce.Tick.Get()
	return tr
}
