package outbox

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvcache"
	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvstage"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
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

// DeliverTarget is the unidirectional boundary from outbox decisions to the
// Stream/Queue target owner.
type DeliverTarget interface {
	OutboxPaused() bool
	ReceiverFenced(dst keyspace.Tenant) bool
	WantTarget(loads *kvstage.Loads, id logentry.StreamID, tn keyspace.Tenant)
	CheckCapacity(id logentry.StreamID, queue bool, tn keyspace.Tenant, check TargetCheck) kvstage.Step[TargetRoom]
	AppendDelivered(id logentry.StreamID, queue bool, tn keyspace.Tenant, item DeliveredEvent) kvstage.Step[uint64]
}

// Decider holds per-run state for EMIT ASYNC INTO operations.
type Decider struct {
	cfg    *Config
	stage  *kvstage.Stage
	target DeliverTarget
	now    ids.EpochMicros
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
	// retire holds, by the tenant part of each receiver, the IDs of the
	// events of the run whose records the receiver retires, in the order
	// of the receivers in retireOrder.
	retire      map[string]*outboxRetire
	retireOrder []string
}

// outboxRetire is the events of one receiver whose records it retires.
type outboxRetire struct {
	dst keyspace.Tenant
	ids [][16]byte
}

// NewDecider returns a Decider for one run at leader time (now, at).
func NewDecider(cfg *Config, stage *kvstage.Stage, target DeliverTarget, next logentry.LSN, now ids.EpochMicros, at time.Time) *Decider {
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
	case p.EmittedAtMicros != 0 || p.OriginShardID != "":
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

// WantDeliver records the initial preload keys for op.
func WantDeliver(l *kvstage.Loads, op commitrequest.OutboxDeliver, target DeliverTarget) {
	target.WantTarget(l, logentry.StreamID(op.Group.Target), op.Group.Dst)
	for _, e := range op.Events {
		if key, err := outboxkey.InboxDedupEventKey(op.Group.Dst, e.Event.EventID); err == nil {
			l.WantPoint(key)
		}
	}
}

// WantAck records the initial preload keys for op.
func WantAck(l *kvstage.Loads, op commitrequest.OutboxAck) {
	g := op.Group
	if key, err := outboxkey.OutboxGroupKey(g); err == nil {
		l.WantPoint(key)
	}
	for _, e := range op.Events {
		if key, err := outboxkey.OutboxEntryKey(g, e.Pos); err == nil {
			l.WantPoint(key)
		}
	}
	if span, err := outboxkey.OutboxEntrySpan(g); err == nil {
		l.WantLoose(span, len(op.Events)+1)
	}
}

// WantRetireDedup records the initial preload keys for op.
func WantRetireDedup(l *kvstage.Loads, op commitrequest.OutboxRetireDedup) {
	for _, id := range op.EventIDs {
		if key, err := outboxkey.InboxDedupEventKey(op.Dst, id); err == nil {
			l.WantPoint(key)
		}
	}
}

// HeldDelivery returns the outcomes of an OutboxDeliver held back by PAUSE
// OUTBOX or a receiver fence so it commits no entry.
func HeldDelivery(ops []commitrequest.StreamOp, target DeliverTarget) (outcomes []commitrequest.OutboxDeliverOutcome, held bool, err error) {
	if len(ops) != 1 {
		return nil, false, nil
	}
	op, ok := ops[0].(commitrequest.OutboxDeliver)
	if !ok {
		return nil, false, nil
	}
	if target.OutboxPaused() && !defectOn(defectOutboxDeliversWhilePaused) {
		outcomes = make([]commitrequest.OutboxDeliverOutcome, len(op.Events))
		for i := range outcomes {
			outcomes[i].Kind = commitrequest.OutboxDeferredAfterPrefix
		}
		return outcomes, true, nil
	}
	if target.ReceiverFenced(op.Group.Dst) && !defectOn(defectDeliversToFenced) {
		return nil, true, dberr.New(reasons.TenantFenced, "the receiver tenant of the events of EMIT ASYNC INTO is fenced, so they wait in the outbox of the sender")
	}
	return nil, false, nil
}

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
	oldest   ids.EpochMicros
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

// obRetire records event IDs whose inbox_dedup rows receiver dst retires.
func (d *Decider) obRetire(dst keyspace.Tenant, ids [][16]byte) error {
	if len(ids) == 0 {
		return nil
	}
	part, err := outboxkey.OutboxMetaPrefix(dst)
	if err != nil {
		return err
	}
	if d.retire == nil {
		d.retire = map[string]*outboxRetire{}
	}
	rt, ok := d.retire[string(part)]
	if !ok {
		rt = &outboxRetire{dst: dst}
		d.retire[string(part)] = rt
		d.retireOrder = append(d.retireOrder, string(part))
	}
	rt.ids = append(rt.ids, ids...)
	return nil
}

// obFlushRetire writes the pending-retire key of each noted receiver under Next.
func (d *Decider) obFlushRetire() error {
	for _, part := range d.retireOrder {
		rt := d.retire[part]
		key, err := outboxkey.OutboxPendingRetireKey(rt.dst, d.next)
		if err != nil {
			return err
		}
		v, err := outboxkey.EncodeOutboxRetire(outboxkey.OutboxRetire{AckTimeMicros: d.now, EventIDs: rt.ids})
		if err != nil {
			return err
		}
		d.stage.Put(key, v, true)
		d.usedLSN = true
	}
	return nil
}

// Deliver stores the non-duplicate, uncovered events of op in its target
// through DeliverTarget up to the first event that does not fit.
func (d *Decider) Deliver(op commitrequest.OutboxDeliver) kvstage.Step[struct{}] {
	d.deliver = make([]commitrequest.OutboxDeliverOutcome, len(op.Events))
	dst := op.Group.Dst
	targetID := logentry.StreamID(op.Group.Target)
	var initG kvstage.PreloadGather
	if _, ab, ok := kvstage.Gather(&initG, d.target.CheckCapacity(targetID, op.Limits.IsQueue, dst, TargetCheck{Limits: op.Limits, Name: op.Name})); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := initG.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	hour, ok := outboxkey.OutboxHour(d.now)
	if !ok {
		return kvstage.Fault[struct{}](fmt.Errorf("the commit time %d is before the Unix epoch, and a delivery of EMIT ASYNC INTO takes a later one", d.now))
	}
	// Gather every dedup, retired, and cutoff read first so a miss requests
	// them in one preload round.
	type cutoffKey struct {
		target ids.ObjectID
		shard  ids.ShardID
	}
	cutoffs := map[cutoffKey]opt.Val[outboxkey.OutboxCutoff]{}
	committed := make([]ids.EpochMicros, len(op.Events))
	dup := make([]bool, len(op.Events))
	var g kvstage.PreloadGather
	for i, e := range op.Events {
		if ids.EpochMicros(e.Event.EmittedAt) >= d.now && !defectOn(defectSkipsHLCAdvance) {
			return kvstage.Fault[struct{}](fmt.Errorf("an event of EMIT ASYNC INTO committed at %d is delivered at %d, which is not after it", e.Event.EmittedAt, d.now))
		}
		key, err := outboxkey.InboxDedupEventKey(dst, e.Event.EventID)
		val, ab, ok := kvstage.Gather(&g, d.obLookup(key, err))
		if !ok && ab.IsFault() {
			return ab.Into[struct{}]()
		}
		v, found := val.Get()
		if ok && found && !defectOn(defectSkipsInboxDedup) {
			if committed[i], err = outboxkey.DecodeDedupCommittedAt(v); err != nil {
				return kvstage.Fault[struct{}](err)
			}
			dup[i] = true
		}
		if !ok || !found {
			for back := outboxkey.HourBucket(0); back <= commitrequest.OutboxRetiredHours && back <= hour; back++ {
				rkey, rerr := outboxkey.RetiredDedupKey(hour-back, dst, e.Event.EventID)
				rval, rab, rok := kvstage.Gather(&g, d.obLookup(rkey, rerr))
				if !rok && rab.IsFault() {
					return rab.Into[struct{}]()
				}
				if rv, rfound := rval.Get(); rok && rfound {
					if committed[i], err = outboxkey.DecodeDedupCommittedAt(rv); err != nil {
						return kvstage.Fault[struct{}](err)
					}
					dup[i] = true
					break
				}
			}
		}
		for _, target := range []ids.ObjectID{0, op.Group.Target} {
			ck := cutoffKey{target, e.OriginShardID}
			if _, seen := cutoffs[ck]; seen {
				continue
			}
			ckey, cerr := outboxkey.InboxDedupCutoffKey(dst, target, e.OriginShardID)
			cval, cab, cok := kvstage.Gather(&g, d.obLookup(ckey, cerr))
			if !cok {
				if cab.IsFault() {
					return cab.Into[struct{}]()
				}
				continue
			}
			cutoffs[ck] = opt.None[outboxkey.OutboxCutoff]()
			if cv, cfound := cval.Get(); cfound {
				c, err := outboxkey.DecodeOutboxCutoff(cv)
				if err != nil {
					return kvstage.Fault[struct{}](err)
				}
				cutoffs[ck] = opt.Some(c)
			}
		}
	}
	if _, ab, ok := kvstage.Gather(&g, d.oldRetired(dst, uint64(hour), op.Events, dup, committed)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	kinds := make([]commitrequest.OutboxDeliverKind, len(op.Events))
	stored := map[[16]byte]bool{}
	var sizes []uint64
	var store []int
	for i, e := range op.Events {
		covered := false
		for _, target := range []ids.ObjectID{0, op.Group.Target} {
			if c, ok := cutoffs[cutoffKey{target, e.OriginShardID}].Get(); ok && c.Covers(e.Pos) {
				covered = true
			}
		}
		switch {
		case dup[i]:
			kinds[i] = commitrequest.OutboxDuplicate
		case stored[e.Event.EventID]:
			kinds[i], dup[i], committed[i] = commitrequest.OutboxDuplicate, true, d.now
		case covered:
			kinds[i] = commitrequest.OutboxCutoffDropped
		default:
			kinds[i] = commitrequest.OutboxStored
			stored[e.Event.EventID] = true
			store = append(store, i)
			sizes = append(sizes, e.Event.Size())
		}
	}
	if len(store) > 0 {
		room, ab, ok := d.target.CheckCapacity(targetID, op.Limits.IsQueue, dst, TargetCheck{
			Limits:         op.Limits,
			Name:           op.Name,
			Sizes:          sizes,
			RejectWhenZero: store[0] == 0,
		}).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		if room.Fit < len(store) {
			first := store[room.Fit]
			for i := first; i < len(kinds); i++ {
				kinds[i] = commitrequest.OutboxDeferredAfterPrefix
			}
			store = store[:room.Fit]
		}
	}
	for i := range kinds {
		d.deliver[i].Kind = kinds[i]
		if kinds[i] == commitrequest.OutboxDuplicate {
			d.deliver[i].CommittedAt = committed[i].Time().In(d.at.Location())
		}
	}
	for _, i := range store {
		ev := op.Events[i].Event
		if _, ab, ok := d.target.AppendDelivered(targetID, op.Limits.IsQueue, dst, DeliveredEvent{Event: ev, Limits: op.Limits}).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		key, err := outboxkey.InboxDedupEventKey(dst, ev.EventID)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		d.stage.Put(key, outboxkey.EncodeDedupCommittedAt(d.now), false)
	}
	return kvstage.Ready(struct{}{})
}

// oldRetired scans un-swept retired_dedup hours older than the direct lookup
// window and marks matching events as duplicates.
func (d *Decider) oldRetired(dst keyspace.Tenant, hour uint64, events []commitrequest.OutboxDeliverEvent, dup []bool, committed []ids.EpochMicros) kvstage.Step[struct{}] {
	if hour < commitrequest.OutboxRetiredHours {
		return kvstage.Ready(struct{}{})
	}
	end := outboxkey.RetiredDedupGroupSpan(hour - commitrequest.OutboxRetiredHours).Start
	old, ab, ok := d.obScanAll(keyspace.Span{Start: keys.RetiredDedup.Tag(), End: end}).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	if len(old) == 0 {
		return kvstage.Ready(struct{}{})
	}
	byID := map[[16]byte][]int{}
	for i, e := range events {
		if !dup[i] {
			byID[e.Event.EventID] = append(byID[e.Event.EventID], i)
		}
	}
	for _, kv := range old {
		_, rdst, id, err := outboxkey.DecodeRetiredDedupKey(kv.Key)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		if rdst != dst {
			continue
		}
		for _, i := range byID[id] {
			if dup[i] {
				continue
			}
			if committed[i], err = outboxkey.DecodeDedupCommittedAt(kv.Value); err != nil {
				return kvstage.Fault[struct{}](err)
			}
			dup[i] = true
		}
	}
	return kvstage.Ready(struct{}{})
}

// Ack removes the events of a that remain in the outbox and notes stored event
// IDs for retirement.
func (d *Decider) Ack(a commitrequest.OutboxAck) kvstage.Step[struct{}] {
	var g kvstage.PreloadGather
	grp, ab, ok := kvstage.Gather(&g, d.obGroup(a.Group))
	if !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	entries := make([]outboxkey.OutboxEntry, len(a.Events))
	held := make([]bool, len(a.Events))
	for i, e := range a.Events {
		ev, ab, ok := kvstage.Gather(&g, d.obEntry(a.Group, e.Pos))
		if !ok {
			if ab.IsFault() {
				return ab.Into[struct{}]()
			}
			continue
		}
		entries[i], held[i] = ev.Get()
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	var stored [][16]byte
	for i, e := range a.Events {
		if e.Stored {
			stored = append(stored, e.EventID)
		}
		if !held[i] {
			continue
		}
		if entries[i].EventID != e.EventID {
			return kvstage.Fault[struct{}](fmt.Errorf("the outbox holds another event at the position of an event that its receiver decided"))
		}
		if _, ab, ok := d.obRemove(grp, e.Pos, entries[i]).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		if e.Stored {
			d.delivered++
		}
	}
	if _, ab, ok := d.obSettle(grp).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	if err := d.obRetire(a.Group.Dst, stored); err != nil {
		return kvstage.Fault[struct{}](err)
	}
	if err := d.obFlushRetire(); err != nil {
		return kvstage.Fault[struct{}](err)
	}
	return kvstage.Ready(struct{}{})
}

// RetireDedup moves inbox_dedup records of op to the retired_dedup bucket of
// the run's commit hour.
func (d *Decider) RetireDedup(op commitrequest.OutboxRetireDedup) kvstage.Step[struct{}] {
	hour, ok := outboxkey.OutboxHour(d.now)
	if !ok {
		return kvstage.Fault[struct{}](fmt.Errorf("the commit time %d is before the Unix epoch, and a retirement of EMIT ASYNC INTO takes a later one", d.now))
	}
	values := make([][]byte, len(op.EventIDs))
	found := make([]bool, len(op.EventIDs))
	var g kvstage.PreloadGather
	for i, id := range op.EventIDs {
		key, err := outboxkey.InboxDedupEventKey(op.Dst, id)
		val, ab, ok := kvstage.Gather(&g, d.obLookup(key, err))
		if !ok {
			if ab.IsFault() {
				return ab.Into[struct{}]()
			}
			continue
		}
		values[i], found[i] = val.Get()
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	for i, id := range op.EventIDs {
		key, err := outboxkey.InboxDedupEventKey(op.Dst, id)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		if !found[i] {
			continue
		}
		still, ab, ok := d.stage.Lookup(key).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		if !still.IsSome() {
			continue
		}
		retired, err := outboxkey.RetiredDedupKey(hour, op.Dst, id)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		d.stage.Del(key)
		d.stage.Put(retired, values[i], false)
	}
	return kvstage.Ready(struct{}{})
}

// ClearPendingRetire deletes the pending-retire key named by c if present.
func (d *Decider) ClearPendingRetire(c commitrequest.OutboxClearPendingRetire) kvstage.Step[struct{}] {
	key, err := outboxkey.OutboxPendingRetireKey(c.Dst, logentry.LSN(c.AckLSN))
	val, ab, ok := d.obLookup(key, err).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	if val.IsSome() {
		d.stage.Del(key)
	}
	return kvstage.Ready(struct{}{})
}

// RecordCutoff keeps the later of c.Cutoff and the stored cutoff, removing
// per-target cutoffs subsumed by a new wildcard cutoff.
func (d *Decider) RecordCutoff(c commitrequest.OutboxRecordCutoff) kvstage.Step[struct{}] {
	key, err := outboxkey.InboxDedupCutoffKey(c.Dst, c.Target, c.OriginShardID)
	val, ab, ok := d.obLookup(key, err).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	next := c.Cutoff
	if v, found := val.Get(); found {
		had, err := outboxkey.DecodeOutboxCutoff(v)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		if next = had.Later(c.Cutoff); next == had {
			return kvstage.Ready(struct{}{})
		}
	}
	if c.Target != 0 {
		all, err := outboxkey.InboxDedupCutoffKey(c.Dst, 0, c.OriginShardID)
		aval, ab, ok := d.obLookup(all, err).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		if av, found := aval.Get(); found {
			every, err := outboxkey.DecodeOutboxCutoff(av)
			if err != nil {
				return kvstage.Fault[struct{}](err)
			}
			if every.Later(next) == every {
				return kvstage.Ready(struct{}{})
			}
		}
		d.stage.Put(key, outboxkey.EncodeOutboxCutoff(next), false)
		return kvstage.Ready(struct{}{})
	}
	span, err := outboxkey.InboxDedupCutoffSpan(c.Dst)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	cutoffs, ab, ok := d.obScanAll(span).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	for _, kv := range cutoffs {
		k, err := outboxkey.DecodeInboxDedupKey(kv.Key)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		if !k.Cutoff || k.Target == 0 || k.OriginShardID != c.OriginShardID {
			continue
		}
		one, err := outboxkey.DecodeOutboxCutoff(kv.Value)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		if next.Later(one) == next {
			d.stage.Del(kv.Key)
		}
	}
	d.stage.Put(key, outboxkey.EncodeOutboxCutoff(next), false)
	return kvstage.Ready(struct{}{})
}

// obDropHead discards up to most events from the head of g matching cutoff
// when set.
func (d *Decider) obDropHead(g outboxkey.OutboxGroup, cutoff opt.Val[outboxkey.OutboxCutoff], most int) (n int, rest bool, step kvstage.Step[struct{}]) {
	grp, ab, ok := d.obGroup(g).Unwrap()
	if !ok {
		return 0, false, ab.Into[struct{}]()
	}
	if !grp.has {
		return 0, false, kvstage.Ready(struct{}{})
	}
	span, err := outboxkey.OutboxEntrySpan(g)
	if err != nil {
		return 0, false, kvstage.Fault[struct{}](err)
	}
	want := int(min(uint64(most), grp.meta.PendingCount)) + 1
	entries, _, st := d.obScan(span, want)
	if _, ab, ok := st.Unwrap(); !ok {
		return 0, false, ab.Into[struct{}]()
	}
	var ids [][16]byte
	for _, kv := range entries {
		k, err := outboxkey.DecodeOutboxMetaKey(kv.Key)
		if err != nil {
			return 0, false, kvstage.Fault[struct{}](err)
		}
		if c, ok := cutoff.Get(); ok && !c.Covers(k.Pos) {
			break
		}
		if n == most {
			rest = true
			break
		}
		e, err := outboxkey.DecodeOutboxEntry(kv.Value)
		if err != nil {
			return 0, false, kvstage.Fault[struct{}](err)
		}
		if _, ab, ok := d.obRemove(grp, k.Pos, e).Unwrap(); !ok {
			return 0, false, ab.Into[struct{}]()
		}
		if n < commitrequest.MaxOutboxEvents {
			ids = append(ids, e.EventID)
		}
		n++
	}
	if _, ab, ok := d.obSettle(grp).Unwrap(); !ok {
		return 0, false, ab.Into[struct{}]()
	}
	if err := d.obRetire(g.Dst, ids); err != nil {
		return 0, false, kvstage.Fault[struct{}](err)
	}
	return n, rest, kvstage.Ready(struct{}{})
}

// Discard drops events from the head of op.Group.
func (d *Decider) Discard(op commitrequest.OutboxDiscard) kvstage.Step[struct{}] {
	n, rest, step := d.obDropHead(op.Group, opt.None[outboxkey.OutboxCutoff](), op.Max)
	if _, ab, ok := step.Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	d.discarded, d.cause = uint64(n), op.Cause
	d.more = rest
	if err := d.obFlushRetire(); err != nil {
		return kvstage.Fault[struct{}](err)
	}
	return kvstage.Ready(struct{}{})
}

// Drop drops up to op.Max events across the groups selected by op.
func (d *Decider) Drop(op commitrequest.OutboxDrop) kvstage.Step[struct{}] {
	var span keyspace.Span
	var err error
	if op.To {
		span, err = outboxkey.OutboxDestIndexSpan(op.Tenant)
	} else {
		span, err = outboxkey.OutboxGroupSpan(op.Tenant)
	}
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	left := op.Max
	from := span.Start
chunks:
	for {
		index, more, step := d.obScan(keyspace.Span{Start: from, End: span.End}, MaxDropScanGroups)
		if _, ab, ok := step.Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		var groups []outboxkey.OutboxGroup
		for _, kv := range index {
			var k outboxkey.OutboxMetaKey
			if op.To {
				k, err = outboxkey.DecodeOutboxShardMetaKey(kv.Key)
			} else {
				k, err = outboxkey.DecodeOutboxMetaKey(kv.Key)
			}
			if err != nil {
				return kvstage.Fault[struct{}](err)
			}
			if target, ok := op.Target.Get(); !ok || k.Group.Target == target {
				groups = append(groups, k.Group)
			}
		}
		for _, g := range groups {
			if key, err := outboxkey.OutboxGroupKey(g); err == nil {
				d.stage.WantPoint(key)
			}
			if entries, err := outboxkey.OutboxEntrySpan(g); err == nil {
				d.stage.WantLoose(entries, min(left, kvstage.DefaultWindow)+1)
			}
		}
		for i, g := range groups {
			n, rest, st := d.obDropHead(g, op.Cutoff, left)
			if _, ab, ok := st.Unwrap(); !ok {
				return ab.Into[struct{}]()
			}
			left -= n
			d.discarded += uint64(n)
			if rest || (left == 0 && (i < len(groups)-1 || more)) {
				d.more = true
				break chunks
			}
		}
		if !more || len(index) == 0 {
			break
		}
		from = append(bytes.Clone(index[len(index)-1].Key), 0)
	}
	d.cause = manualDropCause
	if err := d.obFlushRetire(); err != nil {
		return kvstage.Fault[struct{}](err)
	}
	return kvstage.Ready(struct{}{})
}

// Sweep deletes expired retired_dedup records, payloads of empty past hours,
// and dead payload runs of sufficiently old hours with live events.
func (d *Decider) Sweep() kvstage.Step[struct{}] {
	now, ok := outboxkey.OutboxHour(d.now)
	if !ok {
		return kvstage.Fault[struct{}](fmt.Errorf("the commit time %d is before the Unix epoch, and a sweep of EMIT ASYNC INTO takes a later one", d.now))
	}
	left := MaxSweepRanges
	if now >= commitrequest.OutboxRetiredHours {
		end := outboxkey.RetiredDedupGroupSpan(uint64(now - commitrequest.OutboxRetiredHours + 1)).Start
		old := keyspace.Span{Start: keys.RetiredDedup.Tag(), End: end}
		first, _, step := d.obScan(old, 1)
		if _, ab, ok := step.Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		if len(first) > 0 {
			d.stage.TruncateRange(keyspace.Span{Start: first[0].Key, End: end})
			left--
		}
	}
	refs, ab, ok := d.obScanAll(outboxkey.OutboxHourRefSpan()).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	var partial []outboxkey.HourBucket
	for _, kv := range refs {
		k, err := outboxkey.DecodeOutboxShardMetaKey(kv.Key)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		n, err := outboxkey.DecodeOutboxCount(kv.Value)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		if k.Hour >= now {
			break
		}
		switch {
		case n == 0 && left == 0:
			d.more = true
			return kvstage.Ready(struct{}{})
		case n == 0:
			d.stage.TruncateRange(outboxkey.OutboxPayloadGroupSpan(uint64(k.Hour)))
			d.stage.Del(kv.Key)
			left--
		case k.Hour+commitrequest.OutboxPartialSweepHours <= now:
			partial = append(partial, k.Hour)
		}
	}
	for _, hour := range partial {
		if left == 0 {
			return kvstage.Ready(struct{}{})
		}
		var ab kvstage.Abort
		left, ab, ok = d.sweepPartial(hour, left).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
	}
	return kvstage.Ready(struct{}{})
}

// sweepPartial deletes up to left dead payload ranges inside hour.
func (d *Decider) sweepPartial(hour outboxkey.HourBucket, left int) kvstage.Step[int] {
	if hour >= math.MaxInt64/outboxkey.MicrosPerHour {
		return kvstage.Ready(left)
	}
	end := ids.EpochMicros(int64(hour+1) * outboxkey.MicrosPerHour)
	ages, ab, ok := d.obScanAll(keyspace.Span{Start: outboxkey.OutboxGroupAgeSpan().Start, End: outboxkey.OutboxGroupAgeFrom(end)}).Unwrap()
	if !ok {
		return ab.Into[int]()
	}
	var live []keyspace.Span
	var g kvstage.PreloadGather
	for _, kv := range ages {
		k, err := outboxkey.DecodeOutboxShardMetaKey(kv.Key)
		if err != nil {
			return kvstage.Fault[int](err)
		}
		span, err := outboxkey.OutboxPayloadGroupHourSpan(hour, k.Group)
		if err != nil {
			return kvstage.Fault[int](err)
		}
		if h, _ := outboxkey.OutboxHour(k.OldestMicros); h == hour {
			entries, err := outboxkey.OutboxEntrySpan(k.Group)
			if err != nil {
				return kvstage.Fault[int](err)
			}
			head, _, step := d.obScan(entries, 1)
			if _, ab, ok := kvstage.Gather(&g, step); !ok {
				if ab.IsFault() {
					return ab.Into[int]()
				}
				continue
			}
			if len(head) == 0 {
				return kvstage.Fault[int](errors.New("a group of the outbox by the commit time of its oldest event has no event"))
			}
			hk, err := outboxkey.DecodeOutboxMetaKey(head[0].Key)
			if err != nil {
				return kvstage.Fault[int](err)
			}
			if span.Start, err = outboxkey.OutboxPayloadKey(hour, k.Group, hk.Pos); err != nil {
				return kvstage.Fault[int](err)
			}
		}
		live = append(live, span)
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return ab.Into[int]()
	}
	slices.SortFunc(live, func(a, b keyspace.Span) int { return bytes.Compare(a.Start, b.Start) })
	bucket := outboxkey.OutboxPayloadGroupSpan(uint64(hour))
	from := bucket.Start
	for _, l := range append(live, keyspace.Span{Start: bucket.End, End: bucket.End}) {
		if left == 0 {
			break
		}
		if bytes.Compare(from, l.Start) < 0 {
			d.stage.TruncateRange(keyspace.Span{Start: from, End: l.Start})
			left--
		}
		if bytes.Compare(l.End, from) > 0 {
			from = l.End
		}
	}
	return kvstage.Ready(left)
}
