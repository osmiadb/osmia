package outboxstage

import (
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvcache"
	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvstage"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

const (
	// MaxSweepRanges is the most ranges that one OutboxSweep deletes.
	MaxSweepRanges = 256
	// MaxDropScanGroups is the number of the keys of groups that
	// OutboxDrop reads at a time.
	MaxDropScanGroups = 256
	// outboxLimitName is the value of the limit metadata of an error of
	// the limits of the outbox.
	outboxLimitName = "outbox"
	// manualDropCause is the cause of the events that OutboxDrop discards,
	// as the metrics record it.
	manualDropCause = "manual_drop"
)

// The outbox defect switches of the test-only build. Each breaks one delivery
// rule so tests can verify that checks catch the break.
const (
	// defectSkipsInboxDedup makes a delivery skip inbox_dedup lookup so a
	// previously stored unretired event is stored again.
	defectSkipsInboxDedup = "outbox_skips_inbox_dedup"
	// defectSkipsHLCAdvance makes a delivery accept events whose commit time
	// is not strictly before the delivery commit time.
	defectSkipsHLCAdvance = "outbox_skips_hlc_advance"
	// defectOutboxDeliversWhilePaused makes a delivery proceed while PAUSE
	// OUTBOX is active.
	defectOutboxDeliversWhilePaused = "outbox_delivers_while_paused"
	// defectDeliversToFenced makes a delivery proceed to a fenced receiver.
	defectDeliversToFenced = "outbox_delivers_to_fenced_tenant"
	// defectBackgroundPausedIgnored makes a delivery proceed while
	// background_paused is true.
	defectBackgroundPausedIgnored = testport.BackgroundPausedIgnored
)

// defectOn reports whether the defect switch name is on. It is false in the
// release build.
func defectOn(name string) bool { return testport.Enabled && testport.Defect(name) }

// fits reports whether size more bytes fit with used bytes in limit.
func fits(used, size, limit uint64) bool { return size <= limit && used <= limit-size }

// Config holds shard-level settings for EMIT ASYNC INTO operations.
type Config struct {
	shardID ids.ShardID
	epoch   func() ids.ShardMapEpoch
	limits  commitrequest.OutboxLimits
}

// NewConfig returns a Config for shardID with epoch source and quotas.
func NewConfig(shardID ids.ShardID, epoch func() ids.ShardMapEpoch, limits commitrequest.OutboxLimits) Config {
	return Config{shardID: shardID, epoch: epoch, limits: limits}
}

// Limits returns the configured outbox byte quotas.
func (c *Config) Limits() commitrequest.OutboxLimits { return c.limits }

// SetLimitsForTest overrides the configured outbox byte quotas in tests.
func (c *Config) SetLimitsForTest(limits commitrequest.OutboxLimits) { c.limits = limits }

// TargetCheck describes a capacity check against a target Stream or Queue.
// When Sizes is empty, CheckCapacity preloads target state and validates the
// target kind against the catalog. When Sizes is non-empty, CheckCapacity
// returns how many leading events fit and rejects with a quota or buffer error
// when RejectWhenZero is true and none fit.
type TargetCheck struct {
	Limits         commitrequest.StreamLimits
	Name           opt.Val[dberr.Ident]
	Sizes          []uint64
	RejectWhenZero bool
}

// TargetRoom reports how many events fit in the target under its limits.
type TargetRoom struct {
	Fit int
}

// DeliveredEvent holds a single event to append to a target Stream or Queue.
type DeliveredEvent struct {
	Event  logentry.StreamEvent
	Limits commitrequest.StreamLimits
}

// HoldTarget reports the pause and receiver-fence policy checked by
// HeldDelivery before promoting or expiring target events.
type HoldTarget interface {
	OutboxPaused() bool
	BackgroundPaused() bool
	ReceiverFenced(dst keyspace.Tenant) bool
}

// DeliverTarget is the unidirectional boundary from outbox decisions to the
// Stream/Queue target owner.
type DeliverTarget interface {
	HoldTarget
	WantTarget(loads *kvstage.Loads, id logentry.StreamID, tn keyspace.Tenant)
	CheckCapacity(id logentry.StreamID, queue bool, tn keyspace.Tenant, check TargetCheck) kvstage.Step[TargetRoom]
	AppendDelivered(id logentry.StreamID, queue bool, tn keyspace.Tenant, item DeliveredEvent) kvstage.Step[struct{}]
}

// Decider holds per-run state for EMIT ASYNC INTO operations.
type Decider struct {
	cfg    *Config
	stage  *kvstage.Stage
	target DeliverTarget
	now    ids.Stamp
	at     time.Time

	// next is the LSN that the entry of the run gets, and usedLSN is true
	// when a key that the run writes holds it.
	next    logentry.LSN
	usedLSN bool
	// epoch is the epoch of the ShardMap of the positions of the events
	// that the run emits, read at the first emit, and ordinal the order of
	// the next emit.
	epoch   opt.Val[ids.ShardMapEpoch]
	ordinal uint32
	// deliver is what the OutboxDeliver of the run did with each event.
	deliver []commitrequest.OutboxDeliverOutcome
	// delivered counts the events that the receiver stored and that the
	// run removed, and discarded the events that it discarded, for cause.
	delivered, discarded uint64
	cause                string
	more                 bool
	sweepNext            opt.Val[[]byte]
	// retire holds, by the tenant part of each receiver, the IDs of the
	// events of the run whose records the receiver retires, in the order
	// of the receivers in retireOrder.
	retire      map[string]*outboxRetire
	retireOrder []string
}

// NewDecider returns a Decider for one run at leader time (now, at).
func NewDecider(cfg *Config, stage *kvstage.Stage, target DeliverTarget, next logentry.LSN, now ids.Stamp, at time.Time) *Decider {
	return &Decider{cfg: cfg, stage: stage, target: target, next: next, now: now, at: at}
}

// Next returns the LSN stamped into keys that record the entry LSN.
func (d *Decider) Next() logentry.LSN { return d.next }

// UsedLSN reports whether any staged key embeds Next.
func (d *Decider) UsedLSN() bool { return d.usedLSN }

// DeliverOutcomes returns the per-event outcomes of OutboxDeliver.
func (d *Decider) DeliverOutcomes() []commitrequest.OutboxDeliverOutcome { return d.deliver }

// Delivered returns the number of delivered events removed by OutboxAck.
func (d *Decider) Delivered() uint64 { return d.delivered }

// Discarded returns the number of events discarded by OutboxDiscard or OutboxDrop.
func (d *Decider) Discarded() uint64 { return d.discarded }

// DiscardCause returns the metric cause for Discarded.
func (d *Decider) DiscardCause() string { return d.cause }

// More reports whether the run left follow-up work for the same operation.
func (d *Decider) More() bool { return d.more }

// SweepNext returns the continuation key for the next partial-hour OutboxSweep.
func (d *Decider) SweepNext() opt.Val[[]byte] { return d.sweepNext }

// UsesOutbox reports whether op reads or writes outbox state: an outbox
// operation or a TenantPurge.
func UsesOutbox(op commitrequest.StreamOp) bool {
	_, purge := op.(commitrequest.TenantPurge)
	return purge || op.IsOutbox()
}

// CheckTenant fails when a key of the outbox cannot hold tenant t.
func CheckTenant(t keyspace.Tenant) error {
	if id, ok := t.ID(); ok && id == "" {
		return errors.New("has an empty tenant ID")
	}
	if _, err := outboxkey.OutboxMetaPrefix(t); err != nil {
		return err
	}
	return nil
}

// checkGroup fails when g names target 0 or a tenant that a key cannot hold.
func checkGroup(g outboxkey.OutboxGroup) error {
	if g.Target == 0 {
		return errors.New("names the target 0, which is no Stream or Queue")
	}
	if err := CheckTenant(g.Src); err != nil {
		return err
	}
	return CheckTenant(g.Dst)
}

// CheckCount fails when n is outside [1, most].
func CheckCount(n, most int) error {
	if n <= 0 || n > most {
		return fmt.Errorf("has %d events, and takes 1 to %d", n, most)
	}
	return nil
}

// CheckEmit fails when op cannot be decided.
func CheckEmit(op commitrequest.OutboxEmit) error {
	p := op.Payload
	switch {
	case op.Target == 0:
		return errors.New("names the target 0, which is no Stream or Queue")
	case op.TargetKind != outboxkey.OutboxTargetStream && op.TargetKind != outboxkey.OutboxTargetQueue:
		return fmt.Errorf("has the kind of target %d, which has no meaning", op.TargetKind)
	case p.EmittedAtMicros != 0 || p.EmittedDate.IsSome() || p.OriginShardID != "":
		return errors.New("has an event with a commit time or a shard, which the commit gives")
	case outboxEventSize(p) > commitrequest.MaxOutboxGroupBytes:
		return fmt.Errorf("has an event of %d bytes, more than the limit of the outbox", outboxEventSize(p))
	}
	return CheckTenant(op.Dst)
}

// CheckDeliver fails when op has an invalid group, event count, schedule
// target, event tenant, event metadata, or oversized event. The caller checks
// op.Limits with StreamEmit rules.
func CheckDeliver(op commitrequest.OutboxDeliver) error {
	if err := checkGroup(op.Group); err != nil {
		return err
	}
	if err := CheckCount(len(op.Events), commitrequest.MaxOutboxEvents); err != nil {
		return err
	}
	if op.Limits.IsSchedule {
		return errors.New("delivers to a Schedule")
	}
	for i, e := range op.Events {
		ev := e.Event
		tn := keyspace.NoTenant()
		if ev.HasTenant {
			tn = keyspace.ForTenant(ids.TenantTypeID(ev.TenantTypeID), ev.Tenant)
		}
		switch {
		case tn != op.Group.Dst:
			return fmt.Errorf("has the event %d with a tenant that is not the receiver of the group", i)
		case ev.HasName || ev.HasTick || e.OriginShardID == "":
			return fmt.Errorf("has the event %d with a name, a tick, or no shard", i)
		case ev.Size() > math.MaxUint32:
			return fmt.Errorf("has the event %d of %d bytes, more than %d", i, ev.Size(), uint64(math.MaxUint32))
		}
	}
	return nil
}

// CheckAck fails when op has an invalid group, count, or duplicate position.
func CheckAck(op commitrequest.OutboxAck) error {
	if err := checkGroup(op.Group); err != nil {
		return err
	}
	if err := CheckCount(len(op.Events), commitrequest.MaxOutboxEvents); err != nil {
		return err
	}
	// An event removed twice would leave the counts of its group short
	// of the events that the group still holds.
	seen := make(map[outboxkey.OutboxPos]bool, len(op.Events))
	for i, e := range op.Events {
		if seen[e.Pos] {
			return fmt.Errorf("has the event %d at the position of an event before it", i)
		}
		seen[e.Pos] = true
	}
	return nil
}

// CheckDiscard fails when op has no cause, an invalid group, or invalid count.
func CheckDiscard(op commitrequest.OutboxDiscard) error {
	if op.Cause == "" {
		return errors.New("discards for no cause")
	}
	if err := checkGroup(op.Group); err != nil {
		return err
	}
	return CheckCount(op.Max, commitrequest.MaxOutboxDiscardEvents)
}

// CheckDrop fails when op names target 0, an invalid tenant, or invalid count.
func CheckDrop(op commitrequest.OutboxDrop) error {
	if op.Target == opt.Some[ids.ObjectID](0) {
		return errors.New("names the target 0, which is no Stream or Queue")
	}
	if err := CheckTenant(op.Tenant); err != nil {
		return err
	}
	return CheckCount(op.Max, commitrequest.MaxOutboxDiscardEvents)
}

// outboxEventSize returns the size of the event p counted by outbox limits.
func outboxEventSize(p outboxkey.OutboxPayload) uint64 { return commitrequest.OutboxEventSize(p) }

// obLookup returns the staged value of key, or Fault when err is non-nil.
func (d *Decider) obLookup(key []byte, err error) kvstage.Step[opt.Val[[]byte]] {
	if err != nil {
		return kvstage.Fault[opt.Val[[]byte]](err)
	}
	return d.stage.Lookup(key)
}

// obStats returns the counts at key, which are zero when key does not exist.
func (d *Decider) obStats(key []byte) kvstage.Step[outboxkey.OutboxStats] {
	val, ab, ok := d.stage.Lookup(key).Unwrap()
	if !ok {
		return ab.Into[outboxkey.OutboxStats]()
	}
	v, found := val.Get()
	if !found {
		return kvstage.Ready(outboxkey.OutboxStats{})
	}
	s, err := outboxkey.DecodeOutboxStats(v)
	if err != nil {
		return kvstage.Fault[outboxkey.OutboxStats](err)
	}
	return kvstage.Ready(s)
}

// obAddStats adds n events of size bytes to the counts at key, or subtracts
// them when remove is true. It deletes key when no event remains.
func (d *Decider) obAddStats(key []byte, n, size uint64, remove bool) kvstage.Step[struct{}] {
	s, ab, ok := d.obStats(key).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	if remove {
		if s.Count < n || s.Bytes < size {
			return kvstage.Fault[struct{}](fmt.Errorf("the counts of the outbox of %d events and %d bytes do not hold the %d events of %d bytes that leave it", s.Count, s.Bytes, n, size))
		}
		s.Count -= n
		s.Bytes -= size
	} else {
		s.Count += n
		s.Bytes += size
	}
	switch {
	case s.Count == 0 && s.Bytes != 0:
		return kvstage.Fault[struct{}](fmt.Errorf("the counts of the outbox have no event and %d bytes", s.Bytes))
	case s.Count == 0:
		d.stage.Del(key)
	default:
		d.stage.Put(key, outboxkey.EncodeOutboxStats(s), false)
	}
	return kvstage.Ready(struct{}{})
}

// obAddCount adds or removes 1 from the live-event hour count at key.
func (d *Decider) obAddCount(key []byte, err error, remove, keepZero bool) kvstage.Step[struct{}] {
	val, ab, ok := d.obLookup(key, err).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	var n uint64
	if v, found := val.Get(); found {
		if n, err = outboxkey.DecodeOutboxCount(v); err != nil {
			return kvstage.Fault[struct{}](err)
		}
	}
	switch {
	case !remove:
		n++
	case n == 0:
		return kvstage.Fault[struct{}](fmt.Errorf("a count of the live events of an hour of the outbox is 0, and an event of the hour leaves"))
	default:
		n--
	}
	if n == 0 && !keepZero {
		d.stage.Del(key)
	} else {
		d.stage.Put(key, outboxkey.EncodeOutboxCount(n), false)
	}
	return kvstage.Ready(struct{}{})
}

// obGroupState is a group of the outbox as a run changes it.
type obGroupState struct {
	g    outboxkey.OutboxGroup
	key  []byte
	meta outboxkey.OutboxGroupMeta
	// has is true while the group has events, and had when it had events
	// before the run. oldest is the commit time of the oldest event before
	// the run, and removed is true when the run removed an event.
	has, had bool
	oldest   ids.Stamp
	removed  bool
}

// obGroup returns the group g as the staged state has it.
func (d *Decider) obGroup(g outboxkey.OutboxGroup) kvstage.Step[*obGroupState] {
	key, err := outboxkey.OutboxGroupKey(g)
	val, ab, ok := d.obLookup(key, err).Unwrap()
	if !ok {
		return ab.Into[*obGroupState]()
	}
	st := &obGroupState{g: g, key: key}
	if v, found := val.Get(); found {
		if st.meta, err = outboxkey.DecodeOutboxGroupMeta(v); err != nil {
			return kvstage.Fault[*obGroupState](err)
		}
		st.has, st.had, st.oldest = true, true, st.meta.OldestEmittedAtMicros
	}
	return kvstage.Ready(st)
}

// obScan returns the first n keys of span after staged changes, and whether
// the range can have more keys after them.
func (d *Decider) obScan(span keyspace.Span, n int) (entries []commitrequest.KeyValue, more bool, step kvstage.Step[struct{}]) {
	for {
		w := kvcache.NewWindow(span)
		d.stage.WantLoose(span, n)
		if _, ab, ok := d.stage.Load(w).Unwrap(); !ok {
			return nil, false, ab.Into[struct{}]()
		}
		more = !w.Complete()
		entries = d.stage.Overlay(span, w.Base(), more)
		if len(entries) >= n || !more {
			return entries, more, kvstage.Ready(struct{}{})
		}
		n = max(2*n, 2*len(w.Base()))
	}
}

// obScanAll returns every key of span after staged changes.
func (d *Decider) obScanAll(span keyspace.Span) kvstage.Step[[]commitrequest.KeyValue] {
	n := kvstage.DefaultWindow
	for {
		entries, more, step := d.obScan(span, n)
		if _, ab, ok := step.Unwrap(); !ok {
			return ab.Into[[]commitrequest.KeyValue]()
		}
		if !more {
			return kvstage.Ready(entries)
		}
		n = 2 * len(entries)
	}
}

// emitEpoch returns the ShardMap epoch for emitted outbox positions.
func (d *Decider) emitEpoch() (ids.ShardMapEpoch, error) {
	if epoch, ok := d.epoch.Get(); ok {
		return epoch, nil
	}
	if d.cfg.epoch == nil || d.cfg.shardID == "" {
		return 0, errors.New("the shard has no ID or no ShardMap, so it emits no event of EMIT ASYNC INTO")
	}
	epoch := d.cfg.epoch()
	d.epoch = opt.Some(epoch)
	return epoch, nil
}

// outboxQuotaError returns the error for an outbox quota violation.
func outboxQuotaError(reason reasons.Error, msg dberr.Msg) error {
	return dberr.NewMsg(reason, msg, dberr.Field(reasons.MetadataLimit, outboxLimitName))
}

// Emit stages e in the outbox of sender src at the commit time of the run and
// returns its AssignedEmit in submission order.
func (d *Decider) Emit(e commitrequest.OutboxEmit, src keyspace.Tenant) kvstage.Step[commitrequest.AssignedEmit] {
	hour, ok := outboxkey.OutboxHour(d.now)
	if !ok {
		return kvstage.Fault[commitrequest.AssignedEmit](fmt.Errorf("the commit time %d is before the Unix epoch, and an event of EMIT ASYNC INTO takes a later one", d.now))
	}
	epoch, err := d.emitEpoch()
	if err != nil {
		return kvstage.Fault[commitrequest.AssignedEmit](err)
	}
	g := outboxkey.OutboxGroup{Src: src, Dst: e.Dst, Target: e.Target}
	size := outboxEventSize(e.Payload)
	senderKey, err := outboxkey.OutboxSenderStatsKey(src)
	if err != nil {
		return kvstage.Fault[commitrequest.AssignedEmit](err)
	}
	var initG kvstage.PreloadGather
	sender, ab, ok := kvstage.Gather(&initG, d.obStats(senderKey))
	if !ok && ab.IsFault() {
		return ab.Into[commitrequest.AssignedEmit]()
	}
	grp, ab, ok := kvstage.Gather(&initG, d.obGroup(g))
	if !ok && ab.IsFault() {
		return ab.Into[commitrequest.AssignedEmit]()
	}
	if _, ab, ok := initG.Done().Unwrap(); !ok {
		return ab.Into[commitrequest.AssignedEmit]()
	}
	lim := d.cfg.limits
	switch {
	case !fits(grp.meta.PendingBytes, size, lim.Group):
		kind := dberr.Sprintf("stream")
		if e.TargetKind == outboxkey.OutboxTargetQueue {
			kind = dberr.Sprintf("queue")
		}
		return kvstage.Fault[commitrequest.AssignedEmit](outboxQuotaError(reasons.TenantQuotaExceeded, dberr.Sprintf("the sender holds %d bytes of events of EMIT ASYNC INTO for the receiver of the %s %s.%s that are not delivered, and an event of %d bytes would pass the limit of %d bytes of one receiver and target", grp.meta.PendingBytes, kind, e.TargetSchema, e.TargetName, size, lim.Group)))
	case src.HasTenant() && !fits(sender.Bytes, size, lim.Sender):
		return kvstage.Fault[commitrequest.AssignedEmit](outboxQuotaError(reasons.TenantQuotaExceeded, dberr.Sprintf("the sender tenant holds %d bytes of events of EMIT ASYNC INTO that are not delivered, and an event of %d bytes would pass the limit of %d bytes", sender.Bytes, size, lim.Sender)))
	case !src.HasTenant() && !fits(sender.Bytes, size, lim.Global):
		return kvstage.Fault[commitrequest.AssignedEmit](outboxQuotaError(reasons.BufferFull, dberr.Sprintf("the Global Shard holds %d bytes of events of EMIT ASYNC INTO that are not delivered, and an event of %d bytes would pass the limit of %d bytes", sender.Bytes, size, lim.Global)))
	}
	pos := outboxkey.OutboxPos{OriginShardMapEpoch: epoch, SourceLSN: d.next, EmitOrdinal: d.ordinal}
	if d.ordinal == ^uint32(0) {
		return kvstage.Fault[commitrequest.AssignedEmit](errors.New("the entry has more events of EMIT ASYNC INTO than an order of an emit holds"))
	}
	d.ordinal++
	d.usedLSN = true
	p := e.Payload
	p.EmittedAtMicros, p.OriginShardID = d.now, d.cfg.shardID
	if date := ids.EpochMicrosOf(d.at); date != d.now.EpochMicros() {
		p.EmittedDate = opt.Some(date)
	} else {
		p.EmittedDate = opt.None[ids.EpochMicros]()
	}
	payload, err := outboxkey.EncodeOutboxPayload(p)
	if err != nil {
		return kvstage.Fault[commitrequest.AssignedEmit](err)
	}
	payloadKey, err := outboxkey.OutboxPayloadKey(hour, g, pos)
	if err != nil {
		return kvstage.Fault[commitrequest.AssignedEmit](err)
	}
	entryKey, err := outboxkey.OutboxEntryKey(g, pos)
	if err != nil {
		return kvstage.Fault[commitrequest.AssignedEmit](err)
	}
	if size > uint64(^uint32(0)) {
		return kvstage.Fault[commitrequest.AssignedEmit](fmt.Errorf("an event of EMIT ASYNC INTO of %d bytes, more than its entry holds", size))
	}
	d.stage.Put(payloadKey, payload, true)
	d.stage.Put(entryKey, outboxkey.EncodeOutboxEntry(outboxkey.OutboxEntry{EmitHour: hour, EmittedAtMicros: d.now, EventID: p.EventID, RetainedSize: uint32(size)}), true)
	var statG kvstage.PreloadGather
	if _, ab, ok := kvstage.Gather(&statG, d.obAddStats(senderKey, 1, size, false)); !ok && ab.IsFault() {
		return ab.Into[commitrequest.AssignedEmit]()
	}
	if _, ab, ok := kvstage.Gather(&statG, d.obAddStats(outboxkey.OutboxShardStatsKey(), 1, size, false)); !ok && ab.IsFault() {
		return ab.Into[commitrequest.AssignedEmit]()
	}
	hourKey, err := outboxkey.OutboxSenderHourKey(src, hour)
	if _, ab, ok := kvstage.Gather(&statG, d.obAddCount(hourKey, err, false, false)); !ok && ab.IsFault() {
		return ab.Into[commitrequest.AssignedEmit]()
	}
	if _, ab, ok := kvstage.Gather(&statG, d.obAddCount(outboxkey.OutboxHourRefKey(hour), nil, false, true)); !ok && ab.IsFault() {
		return ab.Into[commitrequest.AssignedEmit]()
	}
	if _, ab, ok := statG.Done().Unwrap(); !ok {
		return ab.Into[commitrequest.AssignedEmit]()
	}
	if grp.has {
		grp.meta.PendingCount++
		grp.meta.PendingBytes += size
	} else {
		grp.meta = outboxkey.OutboxGroupMeta{PendingCount: 1, PendingBytes: size, OldestEmittedAtMicros: d.now, TargetKind: e.TargetKind, TargetSchema: e.TargetSchema.String(), TargetName: e.TargetName.String()}
		grp.has = true
		if err := d.obIndexGroup(grp, false); err != nil {
			return kvstage.Fault[commitrequest.AssignedEmit](err)
		}
	}
	if err := d.obPutGroup(grp); err != nil {
		return kvstage.Fault[commitrequest.AssignedEmit](err)
	}
	return kvstage.Ready(commitrequest.AssignedEmit{EventID: p.EventID, EmittedAt: d.at})
}

// obIndexGroup writes or deletes the age and destination index keys of grp.
func (d *Decider) obIndexGroup(grp *obGroupState, remove bool) error {
	oldest := grp.meta.OldestEmittedAtMicros
	if remove {
		oldest = grp.oldest
	}
	age, err := outboxkey.OutboxGroupAgeKey(oldest, grp.g)
	if err != nil {
		return err
	}
	dest, err := outboxkey.OutboxDestIndexKey(grp.g)
	if err != nil {
		return err
	}
	if remove {
		d.stage.Del(age)
		d.stage.Del(dest)
		return nil
	}
	d.stage.Put(age, []byte{}, !grp.had)
	d.stage.Put(dest, []byte{}, !grp.had)
	return nil
}

// obPutGroup writes the metadata key of grp.
func (d *Decider) obPutGroup(grp *obGroupState) error {
	v, err := outboxkey.EncodeOutboxGroupMeta(grp.meta)
	if err != nil {
		return err
	}
	d.stage.Put(grp.key, v, !grp.had)
	return nil
}

// obEntry returns the entry of group g at pos as the staged state has it.
func (d *Decider) obEntry(g outboxkey.OutboxGroup, pos outboxkey.OutboxPos) kvstage.Step[opt.Val[outboxkey.OutboxEntry]] {
	key, err := outboxkey.OutboxEntryKey(g, pos)
	val, ab, ok := d.obLookup(key, err).Unwrap()
	if !ok {
		return ab.Into[opt.Val[outboxkey.OutboxEntry]]()
	}
	v, found := val.Get()
	if !found {
		return kvstage.Ready(opt.None[outboxkey.OutboxEntry]())
	}
	e, err := outboxkey.DecodeOutboxEntry(v)
	if err != nil {
		return kvstage.Fault[opt.Val[outboxkey.OutboxEntry]](err)
	}
	return kvstage.Ready(opt.Some(e))
}

// obRemove deletes event e of grp at pos and decrements its counters.
func (d *Decider) obRemove(grp *obGroupState, pos outboxkey.OutboxPos, e outboxkey.OutboxEntry) kvstage.Step[struct{}] {
	g, size := grp.g, uint64(e.RetainedSize)
	if grp.meta.PendingCount == 0 || grp.meta.PendingBytes < size {
		return kvstage.Fault[struct{}](fmt.Errorf("a group of the outbox with %d events of %d bytes does not hold an event of %d bytes that leaves it", grp.meta.PendingCount, grp.meta.PendingBytes, size))
	}
	entryKey, err := outboxkey.OutboxEntryKey(g, pos)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	payloadKey, err := outboxkey.OutboxPayloadKey(e.EmitHour, g, pos)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	senderKey, err := outboxkey.OutboxSenderStatsKey(g.Src)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	hourKey, err := outboxkey.OutboxSenderHourKey(g.Src, e.EmitHour)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	var statG kvstage.PreloadGather
	if _, ab, ok := kvstage.Gather(&statG, d.obAddStats(senderKey, 1, size, true)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := kvstage.Gather(&statG, d.obAddStats(outboxkey.OutboxShardStatsKey(), 1, size, true)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := kvstage.Gather(&statG, d.obAddCount(hourKey, nil, true, false)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := kvstage.Gather(&statG, d.obAddCount(outboxkey.OutboxHourRefKey(e.EmitHour), nil, true, true)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := statG.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	d.stage.Del(entryKey)
	d.stage.Del(payloadKey)
	grp.meta.PendingCount--
	grp.meta.PendingBytes -= size
	grp.removed = true
	return kvstage.Ready(struct{}{})
}

// obSettle updates or deletes grp's metadata and age index after removals.
func (d *Decider) obSettle(grp *obGroupState) kvstage.Step[struct{}] {
	if !grp.removed {
		return kvstage.Ready(struct{}{})
	}
	if grp.meta.PendingCount == 0 {
		if grp.meta.PendingBytes != 0 {
			return kvstage.Fault[struct{}](fmt.Errorf("a group of the outbox has no event and %d bytes", grp.meta.PendingBytes))
		}
		grp.has = false
		d.stage.Del(grp.key)
		if err := d.obIndexGroup(grp, true); err != nil {
			return kvstage.Fault[struct{}](err)
		}
		return kvstage.Ready(struct{}{})
	}
	span, err := outboxkey.OutboxEntrySpan(grp.g)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	head, _, step := d.obScan(span, 1)
	if _, ab, ok := step.Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	if len(head) == 0 {
		return kvstage.Fault[struct{}](fmt.Errorf("a group of the outbox has %d events and no key of an event", grp.meta.PendingCount))
	}
	e, err := outboxkey.DecodeOutboxEntry(head[0].Value)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	if e.EmittedAtMicros != grp.oldest {
		grp.meta.OldestEmittedAtMicros = e.EmittedAtMicros
		before, err := outboxkey.OutboxGroupAgeKey(grp.oldest, grp.g)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		after, err := outboxkey.OutboxGroupAgeKey(e.EmittedAtMicros, grp.g)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		d.stage.Del(before)
		d.stage.Put(after, []byte{}, false)
	}
	if err := d.obPutGroup(grp); err != nil {
		return kvstage.Fault[struct{}](err)
	}
	return kvstage.Ready(struct{}{})
}
