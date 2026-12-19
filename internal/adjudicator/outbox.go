package adjudicator

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvcache"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

const (
	// maxOutboxSweepRanges is the most ranges that one OutboxSweep
	// deletes.
	maxOutboxSweepRanges = 256
	// maxOutboxDropScanGroups is the number of the keys of groups that
	// OutboxDrop reads at a time.
	maxOutboxDropScanGroups = 256
	// outboxLimitName is the value of the limit metadata of an error of
	// the limits of the outbox.
	outboxLimitName = "outbox"
	// manualDropCause is the cause of the events that OutboxDrop discards,
	// as the metrics record it.
	manualDropCause = "manual_drop"
)

// outboxConfig is what the operations of EMIT ASYNC INTO need of the
// shard: its ID, the epoch of the current ShardMap, and the limits of the
// outbox.
type outboxConfig struct {
	shardID ids.ShardID
	epoch   func() ids.ShardMapEpoch
	limits  commitrequest.OutboxLimits
}

// runOutbox is the state of EMIT ASYNC INTO in a run.
type runOutbox struct {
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

// usesOutbox reports whether op reads or writes the state of EMIT ASYNC
// INTO: an operation of EMIT ASYNC INTO, or a TenantPurge.
func usesOutbox(op commitrequest.StreamOp) bool {
	_, purge := op.(commitrequest.TenantPurge)
	return purge || op.IsOutbox()
}

// checkOutboxTenant fails when a key of the outbox cannot hold the tenant t.
func checkOutboxTenant(t keyspace.Tenant) error {
	if id, ok := t.ID(); ok && id == "" {
		return errors.New("has an empty tenant ID")
	}
	if _, err := outboxkey.OutboxMetaPrefix(t); err != nil {
		return err
	}
	return nil
}

// checkOutboxGroup fails when the group g names the target 0, or a key of
// the outbox cannot hold one of its tenants.
func checkOutboxGroup(g outboxkey.OutboxGroup) error {
	if g.Target == 0 {
		return errors.New("names the target 0, which is no Stream or Queue")
	}
	if err := checkOutboxTenant(g.Src); err != nil {
		return err
	}
	return checkOutboxTenant(g.Dst)
}

// checkOutboxCount fails when n events are not 1 to most.
func checkOutboxCount(n, most int) error {
	if n <= 0 || n > most {
		return fmt.Errorf("has %d events, and takes 1 to %d", n, most)
	}
	return nil
}

// checkOutboxEmit fails when the OutboxEmit op cannot be decided: a target
// 0 or of a kind with no meaning, an event that the commit does not give its
// times and its shard, an event over the limit of the outbox, or a receiver
// that a key cannot hold.
func checkOutboxEmit(op commitrequest.OutboxEmit) error {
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
	return checkOutboxTenant(op.Dst)
}

// checkOutboxDeliver fails when the OutboxDeliver op cannot be decided: a
// group that checkOutboxGroup rejects, a number of events outside its
// bounds, limits of a target that a StreamEmit cannot have, a Schedule as
// the target, or an event of another tenant, with a name, a tick, or no
// shard, or too large to count.
func checkOutboxDeliver(op commitrequest.OutboxDeliver) error {
	if err := checkOutboxGroup(op.Group); err != nil {
		return err
	}
	if err := checkOutboxCount(len(op.Events), commitrequest.MaxOutboxEvents); err != nil {
		return err
	}
	if err := checkEmit(commitrequest.StreamEmit{Limits: op.Limits}); err != nil {
		return fmt.Errorf("delivers to a target %w", err)
	}
	if op.Limits.IsSchedule {
		return errors.New("delivers to a Schedule")
	}
	for i, e := range op.Events {
		ev := e.Event
		switch {
		case tenantOf(ev.HasTenant, ev.TenantTypeID, ev.Tenant) != op.Group.Dst:
			return fmt.Errorf("has the event %d with a tenant that is not the receiver of the group", i)
		case ev.HasName || ev.HasTick || e.OriginShardID == "":
			return fmt.Errorf("has the event %d with a name, a tick, or no shard", i)
		case ev.Size() > math.MaxUint32:
			return fmt.Errorf("has the event %d of %d bytes, more than %d", i, ev.Size(), uint64(math.MaxUint32))
		}
	}
	return nil
}

// checkOutboxAck fails when the OutboxAck op cannot be decided: a group that
// checkOutboxGroup rejects, a number of events outside its bounds, or an
// event at the position of an event before it.
func checkOutboxAck(op commitrequest.OutboxAck) error {
	if err := checkOutboxGroup(op.Group); err != nil {
		return err
	}
	if err := checkOutboxCount(len(op.Events), commitrequest.MaxOutboxEvents); err != nil {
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

// checkOutboxDiscard fails when the OutboxDiscard op has no cause, a group
// that checkOutboxGroup rejects, or a number of events outside its bounds.
func checkOutboxDiscard(op commitrequest.OutboxDiscard) error {
	if op.Cause == "" {
		return errors.New("discards for no cause")
	}
	if err := checkOutboxGroup(op.Group); err != nil {
		return err
	}
	return checkOutboxCount(op.Max, commitrequest.MaxOutboxDiscardEvents)
}

// checkOutboxDrop fails when the OutboxDrop op names the target 0, a tenant
// that a key cannot hold, or a number of events outside its bounds.
func checkOutboxDrop(op commitrequest.OutboxDrop) error {
	if op.Target == opt.Some[ids.ObjectID](0) {
		return errors.New("names the target 0, which is no Stream or Queue")
	}
	if err := checkOutboxTenant(op.Tenant); err != nil {
		return err
	}
	return checkOutboxCount(op.Max, commitrequest.MaxOutboxDiscardEvents)
}

// outboxEventSize returns the size of the event p that the limits of the
// outbox count.
func outboxEventSize(p outboxkey.OutboxPayload) uint64 { return commitrequest.OutboxEventSize(p) }

// wantOutboxDeliver adds to l what the OutboxDeliver op reads first.
func wantOutboxDeliver(l *streamLoads, op commitrequest.OutboxDeliver) {
	s, lim := op.Group.Target, op.Limits
	l.wantPoint(streamkey.StreamShardStatsKey(s))
	l.wantPoint(streamkey.StreamEndKey(s))
	if key, err := streamkey.StreamTenantStatsKey(s, op.Group.Dst); err == nil {
		l.wantPoint(key)
	}
	if lim.MaxAge.IsSome() || (lim.DropOldest && lim.MaxSize.IsSome()) {
		l.wantWindow(streamkey.StreamShardAgeSpan(s), streamWindow)
	}
	for _, e := range op.Events {
		if key, err := outboxkey.InboxDedupEventKey(op.Group.Dst, e.Event.EventID); err == nil {
			l.wantPoint(key)
		}
	}
}

// wantOutboxAck adds to l what the OutboxAck op reads first.
func wantOutboxAck(l *streamLoads, op commitrequest.OutboxAck) {
	g := op.Group
	if key, err := outboxkey.OutboxGroupKey(g); err == nil {
		l.wantPoint(key)
	}
	for _, e := range op.Events {
		if key, err := outboxkey.OutboxEntryKey(g, e.Pos); err == nil {
			l.wantPoint(key)
		}
	}
	if span, err := outboxkey.OutboxEntrySpan(g); err == nil {
		l.wantLoose(span, len(op.Events)+1)
	}
}

// wantOutboxRetireDedup adds to l what the OutboxRetireDedup op reads first.
func wantOutboxRetireDedup(l *streamLoads, op commitrequest.OutboxRetireDedup) {
	for _, id := range op.EventIDs {
		if key, err := outboxkey.InboxDedupEventKey(op.Dst, id); err == nil {
			l.wantPoint(key)
		}
	}
}

// wantTenantPurge adds to l what the TenantPurge op reads first.
func wantTenantPurge(l *streamLoads, op commitrequest.TenantPurge) {
	tn := keyspace.ForTenant(op.TenantTypeID, op.Tenant)
	if key, err := outboxkey.OutboxSenderStatsKey(tn); err == nil {
		l.wantPoint(key)
	}
	l.wantPoint(outboxkey.OutboxShardStatsKey())
}

// obLookup returns the value of key after the changes of the run, as
// lookup does, or Fault when err is non-nil.
func (r *streamRun) obLookup(key []byte, err error) Step[opt.Val[[]byte]] {
	if err != nil {
		return Fault[opt.Val[[]byte]](err)
	}
	return r.kv.lookup(key)
}

// obStats returns the counts of the key key, which are zero when the key
// does not exist.
func (r *streamRun) obStats(key []byte) Step[outboxkey.OutboxStats] {
	val, ab, ok := r.kv.lookup(key).Unwrap()
	if !ok {
		return ab.Into[outboxkey.OutboxStats]()
	}
	v, found := val.Get()
	if !found {
		return Ready(outboxkey.OutboxStats{})
	}
	s, err := outboxkey.DecodeOutboxStats(v)
	if err != nil {
		return Fault[outboxkey.OutboxStats](err)
	}
	return Ready(s)
}

// obAddStats adds n events of size bytes to the counts of key, or takes
// them away when remove is true. It deletes the key when no event is left.
func (r *streamRun) obAddStats(key []byte, n, size uint64, remove bool) Step[struct{}] {
	s, ab, ok := r.obStats(key).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	if remove {
		if s.Count < n || s.Bytes < size {
			return Fault[struct{}](fmt.Errorf("the counts of the outbox of %d events and %d bytes do not hold the %d events of %d bytes that leave it", s.Count, s.Bytes, n, size))
		}
		s.Count -= n
		s.Bytes -= size
	} else {
		s.Count += n
		s.Bytes += size
	}
	switch {
	case s.Count == 0 && s.Bytes != 0:
		return Fault[struct{}](fmt.Errorf("the counts of the outbox have no event and %d bytes", s.Bytes))
	case s.Count == 0:
		r.kv.del(key)
	default:
		r.kv.put(key, outboxkey.EncodeOutboxStats(s), false)
	}
	return Ready(struct{}{})
}

// obAddCount adds 1 to the count of the live events of an hour at key, or
// takes 1 away when remove is true. A count that comes to 0 is deleted,
// unless keepZero is true.
func (r *streamRun) obAddCount(key []byte, err error, remove, keepZero bool) Step[struct{}] {
	val, ab, ok := r.obLookup(key, err).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	var n uint64
	if v, found := val.Get(); found {
		if n, err = outboxkey.DecodeOutboxCount(v); err != nil {
			return Fault[struct{}](err)
		}
	}
	switch {
	case !remove:
		n++
	case n == 0:
		return Fault[struct{}](fmt.Errorf("a count of the live events of an hour of the outbox is 0, and an event of the hour leaves"))
	default:
		n--
	}
	if n == 0 && !keepZero {
		r.kv.del(key)
	} else {
		r.kv.put(key, outboxkey.EncodeOutboxCount(n), false)
	}
	return Ready(struct{}{})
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

// obGroup returns the group g as the state has it.
func (r *streamRun) obGroup(g outboxkey.OutboxGroup) Step[*obGroupState] {
	key, err := outboxkey.OutboxGroupKey(g)
	val, ab, ok := r.obLookup(key, err).Unwrap()
	if !ok {
		return ab.Into[*obGroupState]()
	}
	st := &obGroupState{g: g, key: key}
	if v, found := val.Get(); found {
		if st.meta, err = outboxkey.DecodeOutboxGroupMeta(v); err != nil {
			return Fault[*obGroupState](err)
		}
		st.has, st.had, st.oldest = true, true, st.meta.OldestEmittedAtMicros
	}
	return Ready(st)
}

// obScan returns the first n keys of the range span after the changes of
// the run, at least n of them when the range has them, and whether the
// range can have keys after them.
func (r *streamRun) obScan(span keyspace.Span, n int) (entries []commitrequest.KeyValue, more bool, step Step[struct{}]) {
	for {
		w := kvcache.NewWindow(span)
		r.kv.loads.wantLoose(span, n)
		if _, ab, ok := r.kv.load(w).Unwrap(); !ok {
			return nil, false, ab.Into[struct{}]()
		}
		more = !w.Complete()
		entries = r.kv.overlay(span, w.Base(), more)
		if len(entries) >= n || !more {
			return entries, more, Ready(struct{}{})
		}
		n = max(2*n, 2*len(w.Base()))
	}
}

// obScanAll returns every key of the range span after the changes of the
// run.
func (r *streamRun) obScanAll(span keyspace.Span) Step[[]commitrequest.KeyValue] {
	n := streamWindow
	for {
		entries, more, step := r.obScan(span, n)
		if _, ab, ok := step.Unwrap(); !ok {
			return ab.Into[[]commitrequest.KeyValue]()
		}
		if !more {
			return Ready(entries)
		}
		n = 2 * len(entries)
	}
}

// emitEpoch returns the epoch of the ShardMap of the positions of the
// events that the run emits.
func (r *streamRun) emitEpoch() (ids.ShardMapEpoch, error) {
	o := &r.ob
	if epoch, ok := o.epoch.Get(); ok {
		return epoch, nil
	}
	if r.c.outbox.epoch == nil || r.c.outbox.shardID == "" {
		return 0, errors.New("the shard has no ID or no ShardMap, so it emits no event of EMIT ASYNC INTO")
	}
	epoch := r.c.outbox.epoch()
	o.epoch = opt.Some(epoch)
	return epoch, nil
}

// outboxQuotaError returns the error of an EMIT ASYNC INTO that a limit of
// the outbox has no room for.
func outboxQuotaError(reason reasons.Error, msg string) error {
	return dberr.New(reason, msg, dberr.Field(reasons.MetadataLimit, outboxLimitName))
}

// outboxEmit adds the event of e to the outbox of the sender src, at the
// commit time of the run. It fails with TENANT_QUOTA_EXCEEDED when the
// group of the event, or the sender tenant, holds too many bytes of events
// with it, and with BUFFER_FULL when the Global Shard does.
func (r *streamRun) outboxEmit(e commitrequest.OutboxEmit, src keyspace.Tenant) Step[struct{}] {
	o := &r.ob
	hour, ok := outboxkey.OutboxHour(r.now)
	if !ok {
		return Fault[struct{}](fmt.Errorf("the commit time %d is before the Unix epoch, and an event of EMIT ASYNC INTO takes a later one", r.now))
	}
	epoch, err := r.emitEpoch()
	if err != nil {
		return Fault[struct{}](err)
	}
	g := outboxkey.OutboxGroup{Src: src, Dst: e.Dst, Target: e.Target}
	size := outboxEventSize(e.Payload)
	senderKey, err := outboxkey.OutboxSenderStatsKey(src)
	if err != nil {
		return Fault[struct{}](err)
	}
	var initG PreloadGather
	sender, ab, ok := Gather(&initG, r.obStats(senderKey))
	if !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	grp, ab, ok := Gather(&initG, r.obGroup(g))
	if !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := initG.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	lim := r.c.outbox.limits
	switch {
	case !fits(grp.meta.PendingBytes, size, lim.Group):
		kind := "stream"
		if e.TargetKind == outboxkey.OutboxTargetQueue {
			kind = "queue"
		}
		//msgcheck:allow the kind, the namespace, and the name of the target name an object, which an error can hold
		return Fault[struct{}](outboxQuotaError(reasons.TenantQuotaExceeded, fmt.Sprintf("the sender holds %d bytes of events of EMIT ASYNC INTO for the receiver of the %s %s.%s that are not delivered, and an event of %d bytes would pass the limit of %d bytes of one receiver and target", grp.meta.PendingBytes, kind, e.TargetSchema, e.TargetName, size, lim.Group)))
	case src.HasTenant() && !fits(sender.Bytes, size, lim.Sender):
		return Fault[struct{}](outboxQuotaError(reasons.TenantQuotaExceeded, fmt.Sprintf("the sender tenant holds %d bytes of events of EMIT ASYNC INTO that are not delivered, and an event of %d bytes would pass the limit of %d bytes", sender.Bytes, size, lim.Sender)))
	case !src.HasTenant() && !fits(sender.Bytes, size, lim.Global):
		return Fault[struct{}](outboxQuotaError(reasons.BufferFull, fmt.Sprintf("the Global Shard holds %d bytes of events of EMIT ASYNC INTO that are not delivered, and an event of %d bytes would pass the limit of %d bytes", sender.Bytes, size, lim.Global)))
	}
	pos := outboxkey.OutboxPos{OriginShardMapEpoch: epoch, SourceLSN: uint64(o.next), EmitOrdinal: o.ordinal}
	if o.ordinal == ^uint32(0) {
		return Fault[struct{}](errors.New("the entry has more events of EMIT ASYNC INTO than an order of an emit holds"))
	}
	o.ordinal++
	o.usedLSN = true
	p := e.Payload
	p.EmittedAtMicros, p.OriginShardID = r.now, r.c.outbox.shardID
	payload, err := outboxkey.EncodeOutboxPayload(p)
	if err != nil {
		return Fault[struct{}](err)
	}
	payloadKey, err := outboxkey.OutboxPayloadKey(hour, g, pos)
	if err != nil {
		return Fault[struct{}](err)
	}
	entryKey, err := outboxkey.OutboxEntryKey(g, pos)
	if err != nil {
		return Fault[struct{}](err)
	}
	if size > uint64(^uint32(0)) {
		return Fault[struct{}](fmt.Errorf("an event of EMIT ASYNC INTO of %d bytes, more than its entry holds", size))
	}
	r.kv.put(payloadKey, payload, true)
	r.kv.put(entryKey, outboxkey.EncodeOutboxEntry(outboxkey.OutboxEntry{EmitHour: hour, EmittedAtMicros: r.now, EventID: p.EventID, RetainedSize: uint32(size)}), true)
	var statG PreloadGather
	if _, ab, ok := Gather(&statG, r.obAddStats(senderKey, 1, size, false)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := Gather(&statG, r.obAddStats(outboxkey.OutboxShardStatsKey(), 1, size, false)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	hourKey, err := outboxkey.OutboxSenderHourKey(src, hour)
	if _, ab, ok := Gather(&statG, r.obAddCount(hourKey, err, false, false)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := Gather(&statG, r.obAddCount(outboxkey.OutboxHourRefKey(hour), nil, false, true)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := statG.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	if grp.has {
		grp.meta.PendingCount++
		grp.meta.PendingBytes += size
	} else {
		grp.meta = outboxkey.OutboxGroupMeta{PendingCount: 1, PendingBytes: size, OldestEmittedAtMicros: r.now, TargetKind: e.TargetKind, TargetSchema: e.TargetSchema, TargetName: e.TargetName}
		grp.has = true
		if err := r.obIndexGroup(grp, false); err != nil {
			return Fault[struct{}](err)
		}
	}
	if err := r.obPutGroup(grp); err != nil {
		return Fault[struct{}](err)
	}
	r.str.emits = append(r.str.emits, commitrequest.AssignedEmit{EventID: p.EventID, EmittedAt: r.at})
	return Ready(struct{}{})
}

// obIndexGroup writes the keys of the group grp by the commit time of its
// oldest event and by its receiver, or deletes them when remove is true.
func (r *streamRun) obIndexGroup(grp *obGroupState, remove bool) error {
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
		r.kv.del(age)
		r.kv.del(dest)
		return nil
	}
	r.kv.put(age, []byte{}, !grp.had)
	r.kv.put(dest, []byte{}, !grp.had)
	return nil
}

// obPutGroup writes the key of the group grp.
func (r *streamRun) obPutGroup(grp *obGroupState) error {
	v, err := outboxkey.EncodeOutboxGroupMeta(grp.meta)
	if err != nil {
		return err
	}
	r.kv.put(grp.key, v, !grp.had)
	return nil
}

// obEntry returns the event of the group g at pos, as the state has it.
func (r *streamRun) obEntry(g outboxkey.OutboxGroup, pos outboxkey.OutboxPos) Step[opt.Val[outboxkey.OutboxEntry]] {
	key, err := outboxkey.OutboxEntryKey(g, pos)
	val, ab, ok := r.obLookup(key, err).Unwrap()
	if !ok {
		return ab.Into[opt.Val[outboxkey.OutboxEntry]]()
	}
	v, found := val.Get()
	if !found {
		return Ready(opt.None[outboxkey.OutboxEntry]())
	}
	e, err := outboxkey.DecodeOutboxEntry(v)
	if err != nil {
		return Fault[opt.Val[outboxkey.OutboxEntry]](err)
	}
	return Ready(opt.Some(e))
}

// obRemove removes from the outbox the event e of the group grp at pos:
// its keys, and its place in the counts.
func (r *streamRun) obRemove(grp *obGroupState, pos outboxkey.OutboxPos, e outboxkey.OutboxEntry) Step[struct{}] {
	g, size := grp.g, uint64(e.RetainedSize)
	if grp.meta.PendingCount == 0 || grp.meta.PendingBytes < size {
		return Fault[struct{}](fmt.Errorf("a group of the outbox with %d events of %d bytes does not hold an event of %d bytes that leaves it", grp.meta.PendingCount, grp.meta.PendingBytes, size))
	}
	entryKey, err := outboxkey.OutboxEntryKey(g, pos)
	if err != nil {
		return Fault[struct{}](err)
	}
	payloadKey, err := outboxkey.OutboxPayloadKey(e.EmitHour, g, pos)
	if err != nil {
		return Fault[struct{}](err)
	}
	senderKey, err := outboxkey.OutboxSenderStatsKey(g.Src)
	if err != nil {
		return Fault[struct{}](err)
	}
	hourKey, err := outboxkey.OutboxSenderHourKey(g.Src, e.EmitHour)
	if err != nil {
		return Fault[struct{}](err)
	}
	var statG PreloadGather
	if _, ab, ok := Gather(&statG, r.obAddStats(senderKey, 1, size, true)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := Gather(&statG, r.obAddStats(outboxkey.OutboxShardStatsKey(), 1, size, true)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := Gather(&statG, r.obAddCount(hourKey, nil, true, false)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := Gather(&statG, r.obAddCount(outboxkey.OutboxHourRefKey(e.EmitHour), nil, true, true)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := statG.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	r.kv.del(entryKey)
	r.kv.del(payloadKey)
	grp.meta.PendingCount--
	grp.meta.PendingBytes -= size
	grp.removed = true
	return Ready(struct{}{})
}

// obSettle writes the group grp after the run removed events of it: it
// deletes the keys of the group when it has no event left, and otherwise
// moves its key by age to the commit time of its new oldest event.
func (r *streamRun) obSettle(grp *obGroupState) Step[struct{}] {
	if !grp.removed {
		return Ready(struct{}{})
	}
	if grp.meta.PendingCount == 0 {
		if grp.meta.PendingBytes != 0 {
			return Fault[struct{}](fmt.Errorf("a group of the outbox has no event and %d bytes", grp.meta.PendingBytes))
		}
		grp.has = false
		r.kv.del(grp.key)
		if err := r.obIndexGroup(grp, true); err != nil {
			return Fault[struct{}](err)
		}
		return Ready(struct{}{})
	}
	span, err := outboxkey.OutboxEntrySpan(grp.g)
	if err != nil {
		return Fault[struct{}](err)
	}
	head, _, step := r.obScan(span, 1)
	if _, ab, ok := step.Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	if len(head) == 0 {
		return Fault[struct{}](fmt.Errorf("a group of the outbox has %d events and no key of an event", grp.meta.PendingCount))
	}
	e, err := outboxkey.DecodeOutboxEntry(head[0].Value)
	if err != nil {
		return Fault[struct{}](err)
	}
	if e.EmittedAtMicros != grp.oldest {
		grp.meta.OldestEmittedAtMicros = e.EmittedAtMicros
		before, err := outboxkey.OutboxGroupAgeKey(grp.oldest, grp.g)
		if err != nil {
			return Fault[struct{}](err)
		}
		after, err := outboxkey.OutboxGroupAgeKey(e.EmittedAtMicros, grp.g)
		if err != nil {
			return Fault[struct{}](err)
		}
		r.kv.del(before)
		r.kv.put(after, []byte{}, false)
	}
	if err := r.obPutGroup(grp); err != nil {
		return Fault[struct{}](err)
	}
	return Ready(struct{}{})
}

// obRetire notes the events ids of the receiver dst as events whose
// records the receiver retires.
func (r *streamRun) obRetire(dst keyspace.Tenant, ids [][16]byte) error {
	if len(ids) == 0 {
		return nil
	}
	part, err := outboxkey.OutboxMetaPrefix(dst)
	if err != nil {
		return err
	}
	o := &r.ob
	if o.retire == nil {
		o.retire = map[string]*outboxRetire{}
	}
	rt, ok := o.retire[string(part)]
	if !ok {
		rt = &outboxRetire{dst: dst}
		o.retire[string(part)] = rt
		o.retireOrder = append(o.retireOrder, string(part))
	}
	rt.ids = append(rt.ids, ids...)
	return nil
}

// obFlushRetire writes the key of the events to retire of each receiver
// that the run noted, under the LSN of the entry. The key holds every event
// that the run noted for the receiver: two TenantPurge of one request write
// the same key, and the second keeps the events of the first.
func (r *streamRun) obFlushRetire() error {
	o := &r.ob
	for _, part := range o.retireOrder {
		rt := o.retire[part]
		key, err := outboxkey.OutboxPendingRetireKey(rt.dst, uint64(o.next))
		if err != nil {
			return err
		}
		v, err := outboxkey.EncodeOutboxRetire(outboxkey.OutboxRetire{AckTimeMicros: r.now, EventIDs: rt.ids})
		if err != nil {
			return err
		}
		r.kv.put(key, v, true)
		o.usedLSN = true
	}
	return nil
}

// heldDelivery returns the outcomes of the OutboxDeliver of ops, when ops
// is one, that PAUSE OUTBOX or a fence of its receiver holds back: each
// event waits while PAUSE OUTBOX pauses the delivery, and the delivery fails
// with TENANT_FENCED while the receiver is fenced. held is false for other
// operations, and retry true when the cache does not hold the ConsumerSet
// of loads. decide answers a held delivery before anything else, so that
// it commits no entry: neither the promotion of the scheduled events of its
// target nor the expiry of its old events.
func (c *streamCache) heldDelivery(ops []commitrequest.StreamOp, loads *streamLoads, now time.Time) (outcomes []commitrequest.OutboxDeliverOutcome, held, retry bool, err error) {
	if len(ops) != 1 {
		return nil, false, false, nil
	}
	d, ok := ops[0].(commitrequest.OutboxDeliver)
	if !ok {
		return nil, false, false, nil
	}
	r, ok := c.newRun(loads, now)
	if !ok {
		return nil, false, true, nil
	}
	if r.con.set.OutboxPaused() && !defectOn(defectOutboxDeliversWhilePaused) {
		outcomes = make([]commitrequest.OutboxDeliverOutcome, len(d.Events))
		for i := range outcomes {
			outcomes[i].Kind = commitrequest.OutboxDeferredAfterPrefix
		}
		return outcomes, true, false, nil
	}
	if c.cons.fences != nil && !defectOn(defectDeliversToFenced) {
		if _, fenced := c.cons.fences.lookup(d.Group.Dst); fenced {
			return nil, true, false, dberr.New(reasons.TenantFenced, "the receiver tenant of the events of EMIT ASYNC INTO is fenced, so they wait in the outbox of the sender")
		}
	}
	return nil, false, false, nil
}

// outboxDeliver stores the events of d in their target, at the commit time
// of the run: each event that the receiver has no record of and that no
// cutoff of DROP OUTBOX TO covers, up to the first one that the limits of
// the target have no room for. It fails with TENANT_QUOTA_EXCEEDED or
// BUFFER_FULL when the limits of the target have no room for the first
// event. A delivery that PAUSE OUTBOX or a fence holds back does not come
// here: heldDelivery answers it.
func (r *streamRun) outboxDeliver(d commitrequest.OutboxDeliver) Step[struct{}] {
	o := &r.ob
	o.deliver = make([]commitrequest.OutboxDeliverOutcome, len(d.Events))
	dst := d.Group.Dst
	s := r.stream(logentry.StreamID(d.Group.Target))
	var initG PreloadGather
	if _, ab, ok := Gather(&initG, r.shardStats(s)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := Gather(&initG, r.streamEnd(s)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	t, ab, ok := Gather(&initG, r.tenant(s, dst))
	if !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := initG.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	if c, queue := queueOf(r.con.set, s.id); queue != d.Limits.IsQueue || c.Limits.IsSchedule {
		return Fault[struct{}](fmt.Errorf("an OutboxDeliver to the stream %d says that it is a queue: %v, and the catalog of the request says %v", s.id, d.Limits.IsQueue, queue))
	}
	hour, ok := outboxkey.OutboxHour(r.now)
	if !ok {
		return Fault[struct{}](fmt.Errorf("the commit time %d is before the Unix epoch, and a delivery of EMIT ASYNC INTO takes a later one", r.now))
	}
	// The reads come first, so that a run that misses keys asks for all of
	// them at once.
	type cutoffKey struct {
		target ids.ObjectID
		shard  ids.ShardID
	}
	// cutoffs holds the cutoff of each sender shard and target that the
	// receiver has, and no entry for one that it does not have.
	cutoffs := map[cutoffKey]*outboxkey.OutboxCutoff{}
	committed := make([]ids.EpochMicros, len(d.Events))
	dup := make([]bool, len(d.Events))
	var g PreloadGather
	for i, e := range d.Events {
		if ids.EpochMicros(e.Event.EmittedAt) >= r.now && !defectOn(defectSkipsHLCAdvance) {
			return Fault[struct{}](fmt.Errorf("an event of EMIT ASYNC INTO committed at %d is delivered at %d, which is not after it", e.Event.EmittedAt, r.now))
		}
		key, err := outboxkey.InboxDedupEventKey(dst, e.Event.EventID)
		val, ab, ok := Gather(&g, r.obLookup(key, err))
		if !ok && ab.IsFault() {
			return ab.Into[struct{}]()
		}
		v, found := val.Get()
		if ok && found && !defectOn(defectSkipsInboxDedup) {
			if committed[i], err = outboxkey.DecodeDedupCommittedAt(v); err != nil {
				return Fault[struct{}](err)
			}
			dup[i] = true
		}
		if !ok || !found {
			for back := uint64(0); back <= commitrequest.OutboxRetiredHours && back <= hour; back++ {
				rkey, rerr := outboxkey.RetiredDedupKey(hour-back, dst, e.Event.EventID)
				rval, rab, rok := Gather(&g, r.obLookup(rkey, rerr))
				if !rok && rab.IsFault() {
					return rab.Into[struct{}]()
				}
				if rv, rfound := rval.Get(); rok && rfound {
					if committed[i], err = outboxkey.DecodeDedupCommittedAt(rv); err != nil {
						return Fault[struct{}](err)
					}
					dup[i] = true
					break
				}
			}
		}
		for _, target := range []ids.ObjectID{0, d.Group.Target} {
			ck := cutoffKey{target, e.OriginShardID}
			if _, seen := cutoffs[ck]; seen {
				continue
			}
			ckey, cerr := outboxkey.InboxDedupCutoffKey(dst, target, e.OriginShardID)
			cval, cab, cok := Gather(&g, r.obLookup(ckey, cerr))
			if !cok {
				if cab.IsFault() {
					return cab.Into[struct{}]()
				}
				continue
			}
			cutoffs[ck] = nil
			if cv, cfound := cval.Get(); cfound {
				c, err := outboxkey.DecodeOutboxCutoff(cv)
				if err != nil {
					return Fault[struct{}](err)
				}
				cutoffs[ck] = &c
			}
		}
	}
	if _, ab, ok := Gather(&g, r.oldRetired(dst, hour, d.Events, dup, committed)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	kinds := make([]commitrequest.OutboxDeliverKind, len(d.Events))
	stored := map[[16]byte]bool{}
	var sizes []uint64
	var store []int
	for i, e := range d.Events {
		covered := false
		for _, target := range []ids.ObjectID{0, d.Group.Target} {
			if c := cutoffs[cutoffKey{target, e.OriginShardID}]; c != nil && c.Covers(e.Pos) {
				covered = true
			}
		}
		switch {
		case dup[i]:
			kinds[i] = commitrequest.OutboxDuplicate
		case stored[e.Event.EventID]:
			kinds[i], dup[i], committed[i] = commitrequest.OutboxDuplicate, true, r.now
		case covered:
			kinds[i] = commitrequest.OutboxCutoffDropped
		default:
			kinds[i] = commitrequest.OutboxStored
			stored[e.Event.EventID] = true
			store = append(store, i)
			sizes = append(sizes, e.Event.Size())
		}
	}
	fit := r.deliveryFits(s, t, d.Limits, sizes)
	if fit < len(store) {
		first := store[fit]
		if first == 0 {
			return Fault[struct{}](r.deliveryFull(s, t, d, sizes[fit]))
		}
		for i := first; i < len(kinds); i++ {
			kinds[i] = commitrequest.OutboxDeferredAfterPrefix
		}
		store = store[:fit]
	}
	for i := range kinds {
		o.deliver[i].Kind = kinds[i]
		if kinds[i] == commitrequest.OutboxDuplicate {
			o.deliver[i].CommittedAt = committed[i].Time().In(r.at.Location())
		}
	}
	for _, i := range store {
		if _, ab, ok := r.storeDelivered(s, t, d, d.Events[i].Event).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
	}
	return Ready(struct{}{})
}

// oldRetired finds the records that the receiver dst has of the events of
// a delivery in the hour hour among the records of the hours retired before
// the hours that a delivery reads by their keys: each such hour that
// OutboxSweep has not removed yet. It sets dup and committed of each event
// that it finds, as the reads of the delivery do. It reads those records in
// one forward scan, which is empty once an OutboxSweep ran in the hour
// before hour.
func (r *streamRun) oldRetired(dst keyspace.Tenant, hour uint64, events []commitrequest.OutboxDeliverEvent, dup []bool, committed []ids.EpochMicros) Step[struct{}] {
	if hour < commitrequest.OutboxRetiredHours {
		return Ready(struct{}{})
	}
	end := outboxkey.RetiredDedupGroupSpan(hour - commitrequest.OutboxRetiredHours).Start
	old, ab, ok := r.obScanAll(keyspace.Span{Start: keys.RetiredDedup.Tag(), End: end}).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	if len(old) == 0 {
		return Ready(struct{}{})
	}
	byID := map[[16]byte][]int{}
	for i, e := range events {
		if !dup[i] {
			byID[e.Event.EventID] = append(byID[e.Event.EventID], i)
		}
	}
	for _, kv := range old {
		_, d, id, err := outboxkey.DecodeRetiredDedupKey(kv.Key)
		if err != nil {
			return Fault[struct{}](err)
		}
		if d != dst {
			continue
		}
		for _, i := range byID[id] {
			if dup[i] {
				continue
			}
			if committed[i], err = outboxkey.DecodeDedupCommittedAt(kv.Value); err != nil {
				return Fault[struct{}](err)
			}
			dup[i] = true
		}
	}
	return Ready(struct{}{})
}

// deliveryFits returns how many of the events of the sizes sizes, which a
// delivery stores in this order in s for t, a tenant of s, the limits lim
// have room for: up to the first event that the limits reject. A target
// with DROP_OLDEST makes room by deleting its oldest visible events, so it
// rejects an event alone that does not fit with its scheduled events.
func (r *streamRun) deliveryFits(s *runStream, t *runTenant, lim commitrequest.StreamLimits, sizes []uint64) int {
	if defectOn(defectIgnoresMaxSize) {
		return len(sizes)
	}
	_, tenantUsed := t.stats.Events()
	_, shardUsed := s.shard.Events()
	if lim.DropOldest {
		tenantUsed, shardUsed = t.stats.ScheduledBytes, s.shard.ScheduledBytes
	}
	perTenant := t.tenant.HasTenant()
	for i, size := range sizes {
		if perTenant && !fitsLimit(tenantUsed, size, lim.MaxSizePerTenant) || !fitsLimit(shardUsed, size, lim.MaxSize) {
			return i
		}
		if !lim.DropOldest {
			tenantUsed += size
			shardUsed += size
		}
	}
	return len(sizes)
}

// deliveryFull returns the error of a delivery to s for t, a tenant of s,
// whose first event, of size bytes, the limits of s have no room for.
func (r *streamRun) deliveryFull(s *runStream, t *runTenant, d commitrequest.OutboxDeliver, size uint64) error {
	kind, objectType := limitsKind(d.Limits)
	//msgcheck:allow the type and the name of an object are allowed in an error
	meta := []dberr.FieldValue{dberr.Field(reasons.MetadataObjectType, objectType), dberr.Field(reasons.MetadataObjectName, d.Name)}
	lim := d.Limits
	_, used := t.stats.Events()
	if lim.DropOldest {
		used = t.stats.ScheduledBytes
	}
	if most, ok := lim.MaxSizePerTenant.Get(); ok && t.tenant.HasTenant() && !fits(used, size, most) {
		testport.Scene(sceneTenantQuotaRejected)
		//msgcheck:allow the message holds the kind and the name of an object, which the rule allows
		return dberr.New(reasons.TenantQuotaExceeded, fmt.Sprintf("the receiver tenant has %d bytes of events in the %s %s that it cannot delete, and an event of EMIT ASYNC INTO of %d bytes would pass the max_size_per_tenant of %d bytes", used, kind, d.Name, size, most), meta...)
	}
	_, used = s.shard.Events()
	if lim.DropOldest {
		used = s.shard.ScheduledBytes
	}
	most, _ := lim.MaxSize.Get()
	testport.Scene(sceneStreamFullRejected)
	//msgcheck:allow the message holds the kind and the name of an object, which the rule allows
	return dberr.New(reasons.BufferFull, fmt.Sprintf("the %s %s has %d bytes of events on the shard that it cannot delete, and an event of EMIT ASYNC INTO of %d bytes would pass its max_size of %d bytes", kind, d.Name, used, size, most), meta...)
}

// storeDelivered stores ev, an event of a delivery d, in s for t, a tenant
// of s, as visible at the commit time of the run, after it makes room for
// it within the limits of s, and records it for the receiver.
func (r *streamRun) storeDelivered(s *runStream, t *runTenant, d commitrequest.OutboxDeliver, ev logentry.StreamEvent) Step[struct{}] {
	size, lim := ev.Size(), d.Limits
	if !defectOn(defectIgnoresMaxSize) {
		tenantBytes := func() uint64 { _, b := t.stats.Events(); return b }
		for lim.DropOldest && lim.MaxSizePerTenant.IsSome() && t.tenant.HasTenant() && t.stats.VisibleCount > 0 && !fitsLimit(tenantBytes(), size, lim.MaxSizePerTenant) {
			if _, ab, ok := r.removeOldest(s, t).Unwrap(); !ok {
				return ab.Into[struct{}]()
			}
			r.str.dropped = true
		}
		shardBytes := func() uint64 { _, b := s.shard.Events(); return b }
		for lim.DropOldest && lim.MaxSize.IsSome() && s.shard.VisibleCount > 0 && !fitsLimit(shardBytes(), size, lim.MaxSize) {
			u, _, step := r.oldestTenant(s)
			found, ab, ok := step.Unwrap()
			if !ok {
				return ab.Into[struct{}]()
			}
			if !found {
				return Fault[struct{}](fmt.Errorf("stream %d has %d visible events on the shard, and no oldest visible event of a tenant", s.id, s.shard.VisibleCount))
			}
			if _, ab, ok := r.removeOldest(s, u).Unwrap(); !ok {
				return ab.Into[struct{}]()
			}
			r.str.dropped = true
		}
	}
	emittedAt := ids.EpochMicros(ev.EmittedAt)
	wasLive := t.live()
	ref, err := r.place(s, &ev, emittedAt, r.now)
	if err != nil {
		return Fault[struct{}](err)
	}
	visible := streamkey.StreamByVisibleAtValue{
		StreamEventRef: ref, EmittedAt: emittedAt, EventID: ev.EventID,
		OrderingKey: optionalOf(ev.HasOrderingKey, ev.OrderingKey),
	}
	if _, ab, ok := r.becomeVisible(s, t, ev.Seq, r.now, visible).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	r.leaveExpiry(lim, r.now)
	r.added(s, t, wasLive, ref.Pos)
	key, err := outboxkey.InboxDedupEventKey(d.Group.Dst, ev.EventID)
	if err != nil {
		return Fault[struct{}](err)
	}
	r.kv.put(key, outboxkey.EncodeDedupCommittedAt(r.now), false)
	return Ready(struct{}{})
}

// outboxAck removes from the outbox the events of a that the outbox still
// holds, and notes the IDs of the events that the receiver stored, whose
// records it then retires.
func (r *streamRun) outboxAck(a commitrequest.OutboxAck) Step[struct{}] {
	var g PreloadGather
	grp, ab, ok := Gather(&g, r.obGroup(a.Group))
	if !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	entries := make([]outboxkey.OutboxEntry, len(a.Events))
	held := make([]bool, len(a.Events))
	for i, e := range a.Events {
		ev, ab, ok := Gather(&g, r.obEntry(a.Group, e.Pos))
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
			return Fault[struct{}](fmt.Errorf("the outbox holds another event at the position of an event that its receiver decided"))
		}
		if _, ab, ok := r.obRemove(grp, e.Pos, entries[i]).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		if e.Stored {
			r.ob.delivered++
		}
	}
	if _, ab, ok := r.obSettle(grp).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	if err := r.obRetire(a.Group.Dst, stored); err != nil {
		return Fault[struct{}](err)
	}
	if err := r.obFlushRetire(); err != nil {
		return Fault[struct{}](err)
	}
	return Ready(struct{}{})
}

// outboxRetireDedup moves the record of each event of d that the receiver
// still has to the records of the hour of the commit time of the run.
func (r *streamRun) outboxRetireDedup(d commitrequest.OutboxRetireDedup) Step[struct{}] {
	hour, ok := outboxkey.OutboxHour(r.now)
	if !ok {
		return Fault[struct{}](fmt.Errorf("the commit time %d is before the Unix epoch, and a retirement of EMIT ASYNC INTO takes a later one", r.now))
	}
	values := make([][]byte, len(d.EventIDs))
	found := make([]bool, len(d.EventIDs))
	var g PreloadGather
	for i, id := range d.EventIDs {
		key, err := outboxkey.InboxDedupEventKey(d.Dst, id)
		val, ab, ok := Gather(&g, r.obLookup(key, err))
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
	for i, id := range d.EventIDs {
		key, err := outboxkey.InboxDedupEventKey(d.Dst, id)
		if err != nil {
			return Fault[struct{}](err)
		}
		if !found[i] {
			continue
		}
		still, ab, ok := r.kv.lookup(key).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		if !still.IsSome() {
			continue
		}
		retired, err := outboxkey.RetiredDedupKey(hour, d.Dst, id)
		if err != nil {
			return Fault[struct{}](err)
		}
		r.kv.del(key)
		r.kv.put(retired, values[i], false)
	}
	return Ready(struct{}{})
}

// outboxClearPendingRetire deletes the key of the events to retire that c
// names, when the shard still has it.
func (r *streamRun) outboxClearPendingRetire(c commitrequest.OutboxClearPendingRetire) Step[struct{}] {
	key, err := outboxkey.OutboxPendingRetireKey(c.Dst, c.AckLSN)
	val, ab, ok := r.obLookup(key, err).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	if val.IsSome() {
		r.kv.del(key)
	}
	return Ready(struct{}{})
}

// outboxRecordCutoff keeps the later of the cutoff of c and the cutoff
// that the receiver has. A cutoff of every target (the target 0) covers what
// a cutoff of one target of the same sender shard at or before it covers:
// a cutoff of one target that the cutoff of every target covers is not
// kept, and one that a new cutoff of every target covers is deleted.
func (r *streamRun) outboxRecordCutoff(c commitrequest.OutboxRecordCutoff) Step[struct{}] {
	key, err := outboxkey.InboxDedupCutoffKey(c.Dst, c.Target, c.OriginShardID)
	val, ab, ok := r.obLookup(key, err).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	next := c.Cutoff
	if v, found := val.Get(); found {
		had, err := outboxkey.DecodeOutboxCutoff(v)
		if err != nil {
			return Fault[struct{}](err)
		}
		if next = had.Later(c.Cutoff); next == had {
			return Ready(struct{}{})
		}
	}
	if c.Target != 0 {
		all, err := outboxkey.InboxDedupCutoffKey(c.Dst, 0, c.OriginShardID)
		aval, ab, ok := r.obLookup(all, err).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		if av, found := aval.Get(); found {
			every, err := outboxkey.DecodeOutboxCutoff(av)
			if err != nil {
				return Fault[struct{}](err)
			}
			if every.Later(next) == every {
				return Ready(struct{}{})
			}
		}
		r.kv.put(key, outboxkey.EncodeOutboxCutoff(next), false)
		return Ready(struct{}{})
	}
	span, err := outboxkey.InboxDedupCutoffSpan(c.Dst)
	if err != nil {
		return Fault[struct{}](err)
	}
	cutoffs, ab, ok := r.obScanAll(span).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	for _, kv := range cutoffs {
		k, err := outboxkey.DecodeInboxDedupKey(kv.Key)
		if err != nil {
			return Fault[struct{}](err)
		}
		if !k.Cutoff || k.Target == 0 || k.OriginShardID != c.OriginShardID {
			continue
		}
		one, err := outboxkey.DecodeOutboxCutoff(kv.Value)
		if err != nil {
			return Fault[struct{}](err)
		}
		if next.Later(one) == next {
			r.kv.del(kv.Key)
		}
	}
	r.kv.put(key, outboxkey.EncodeOutboxCutoff(next), false)
	return Ready(struct{}{})
}

// obDropHead discards from the head of the group g up to most events: the
// events that cutoff covers, when it holds one, or every event. It
// returns the number of the events that it discarded, and rest true when
// the group has more such events after them.
func (r *streamRun) obDropHead(g outboxkey.OutboxGroup, cutoff opt.Val[outboxkey.OutboxCutoff], most int) (n int, rest bool, step Step[struct{}]) {
	grp, ab, ok := r.obGroup(g).Unwrap()
	if !ok {
		return 0, false, ab.Into[struct{}]()
	}
	if !grp.has {
		return 0, false, Ready(struct{}{})
	}
	span, err := outboxkey.OutboxEntrySpan(g)
	if err != nil {
		return 0, false, Fault[struct{}](err)
	}
	want := int(min(uint64(most), grp.meta.PendingCount)) + 1
	entries, _, st := r.obScan(span, want)
	if _, ab, ok := st.Unwrap(); !ok {
		return 0, false, ab.Into[struct{}]()
	}
	var ids [][16]byte
	for _, kv := range entries {
		k, err := outboxkey.DecodeOutboxMetaKey(kv.Key)
		if err != nil {
			return 0, false, Fault[struct{}](err)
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
			return 0, false, Fault[struct{}](err)
		}
		if _, ab, ok := r.obRemove(grp, k.Pos, e).Unwrap(); !ok {
			return 0, false, ab.Into[struct{}]()
		}
		if n < commitrequest.MaxOutboxEvents {
			ids = append(ids, e.EventID)
		}
		n++
	}
	if _, ab, ok := r.obSettle(grp).Unwrap(); !ok {
		return 0, false, ab.Into[struct{}]()
	}
	if err := r.obRetire(g.Dst, ids); err != nil {
		return 0, false, Fault[struct{}](err)
	}
	return n, rest, Ready(struct{}{})
}

// outboxDiscard discards the events at the head of the group of d.
func (r *streamRun) outboxDiscard(d commitrequest.OutboxDiscard) Step[struct{}] {
	n, rest, step := r.obDropHead(d.Group, opt.None[outboxkey.OutboxCutoff](), d.Max)
	if _, ab, ok := step.Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	r.ob.discarded, r.ob.cause = uint64(n), d.Cause
	r.sched.More = rest
	if err := r.obFlushRetire(); err != nil {
		return Fault[struct{}](err)
	}
	return Ready(struct{}{})
}

// outboxDrop discards the events of the groups that d names, up to d.Max
// of them, in the order of the keys of the groups. It reads the keys of the
// groups in chunks of maxOutboxDropScanGroups keys, and asks for the first
// keys of each group of a chunk before it discards any, so that a run that
// misses them reads them in one round. It reads no chunk after the one in
// which it discarded d.Max events.
func (r *streamRun) outboxDrop(d commitrequest.OutboxDrop) Step[struct{}] {
	var span keyspace.Span
	var err error
	if d.To {
		span, err = outboxkey.OutboxDestIndexSpan(d.Tenant)
	} else {
		span, err = outboxkey.OutboxGroupSpan(d.Tenant)
	}
	if err != nil {
		return Fault[struct{}](err)
	}
	left := d.Max
	from := span.Start
chunks:
	for {
		index, more, step := r.obScan(keyspace.Span{Start: from, End: span.End}, maxOutboxDropScanGroups)
		if _, ab, ok := step.Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		var groups []outboxkey.OutboxGroup
		for _, kv := range index {
			var k outboxkey.OutboxMetaKey
			if d.To {
				k, err = outboxkey.DecodeOutboxShardMetaKey(kv.Key)
			} else {
				k, err = outboxkey.DecodeOutboxMetaKey(kv.Key)
			}
			if err != nil {
				return Fault[struct{}](err)
			}
			if target, ok := d.Target.Get(); !ok || k.Group.Target == target {
				groups = append(groups, k.Group)
			}
		}
		for _, g := range groups {
			if key, err := outboxkey.OutboxGroupKey(g); err == nil {
				r.kv.loads.wantPoint(key)
			}
			if entries, err := outboxkey.OutboxEntrySpan(g); err == nil {
				r.kv.loads.wantLoose(entries, min(left, streamWindow)+1)
			}
		}
		for i, g := range groups {
			n, rest, st := r.obDropHead(g, d.Cutoff, left)
			if _, ab, ok := st.Unwrap(); !ok {
				return ab.Into[struct{}]()
			}
			left -= n
			r.ob.discarded += uint64(n)
			if rest || (left == 0 && (i < len(groups)-1 || more)) {
				r.sched.More = true
				break chunks
			}
		}
		if !more || len(index) == 0 {
			break
		}
		from = append(bytes.Clone(index[len(index)-1].Key), 0)
	}
	r.ob.cause = manualDropCause
	if err := r.obFlushRetire(); err != nil {
		return Fault[struct{}](err)
	}
	return Ready(struct{}{})
}

// outboxSweep removes, with deletions of ranges, the records of the
// retired events that are old enough, the payloads of each past hour that
// has no live event, and the payloads of the removed events of the hours
// at least commitrequest.OutboxPartialSweepHours old.
//
// The past hours with no live event come first, so that the hours with
// live events do not hold them back. When it has no deletion left for such
// an hour, it sets More: each request then removes the key of the count of
// at least one hour, so the requests that follow end. The hours with live
// events take the deletions that are left, and never set More: a later
// request deletes their runs again.
func (r *streamRun) outboxSweep() Step[struct{}] {
	now, ok := outboxkey.OutboxHour(r.now)
	if !ok {
		return Fault[struct{}](fmt.Errorf("the commit time %d is before the Unix epoch, and a sweep of EMIT ASYNC INTO takes a later one", r.now))
	}
	left := maxOutboxSweepRanges
	if now >= commitrequest.OutboxRetiredHours {
		end := outboxkey.RetiredDedupGroupSpan(now - commitrequest.OutboxRetiredHours + 1).Start
		old := keyspace.Span{Start: keys.RetiredDedup.Tag(), End: end}
		first, _, step := r.obScan(old, 1)
		if _, ab, ok := step.Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		if len(first) > 0 {
			r.kv.truncateRange(keyspace.Span{Start: first[0].Key, End: end})
			left--
		}
	}
	refs, ab, ok := r.obScanAll(outboxkey.OutboxHourRefSpan()).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	var partial []uint64
	for _, kv := range refs {
		k, err := outboxkey.DecodeOutboxShardMetaKey(kv.Key)
		if err != nil {
			return Fault[struct{}](err)
		}
		n, err := outboxkey.DecodeOutboxCount(kv.Value)
		if err != nil {
			return Fault[struct{}](err)
		}
		if k.Hour >= now {
			break
		}
		switch {
		case n == 0 && left == 0:
			r.sched.More = true
			return Ready(struct{}{})
		case n == 0:
			r.kv.truncateRange(outboxkey.OutboxPayloadGroupSpan(k.Hour))
			r.kv.del(kv.Key)
			left--
		case k.Hour+commitrequest.OutboxPartialSweepHours <= now:
			partial = append(partial, k.Hour)
		}
	}
	for _, hour := range partial {
		if left == 0 {
			return Ready(struct{}{})
		}
		var ab Abort
		left, ab, ok = r.sweepPartial(hour, left).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
	}
	return Ready(struct{}{})
}

// sweepPartial deletes, with at most left deletions of ranges, the runs of
// the keys of the payloads of the hour hour between the events of the hour
// that wait, the first ones in the order of the keys. It returns the
// deletions that it has left.
func (r *streamRun) sweepPartial(hour uint64, left int) Step[int] {
	// A group whose oldest event is in an earlier hour holds each event that
	// it has in the hour, because a group loses its events from its head.
	// A group whose oldest event is in the hour holds its events of the
	// hour from that event on.
	if hour >= math.MaxInt64/outboxkey.MicrosPerHour {
		return Ready(left)
	}
	end := ids.EpochMicros(int64(hour+1) * outboxkey.MicrosPerHour)
	ages, ab, ok := r.obScanAll(keyspace.Span{Start: outboxkey.OutboxGroupAgeSpan().Start, End: outboxkey.OutboxGroupAgeFrom(end)}).Unwrap()
	if !ok {
		return ab.Into[int]()
	}
	var live []keyspace.Span
	var g PreloadGather
	for _, kv := range ages {
		k, err := outboxkey.DecodeOutboxShardMetaKey(kv.Key)
		if err != nil {
			return Fault[int](err)
		}
		span, err := outboxkey.OutboxPayloadGroupHourSpan(hour, k.Group)
		if err != nil {
			return Fault[int](err)
		}
		if h, _ := outboxkey.OutboxHour(k.OldestMicros); h == hour {
			entries, err := outboxkey.OutboxEntrySpan(k.Group)
			if err != nil {
				return Fault[int](err)
			}
			head, _, step := r.obScan(entries, 1)
			if _, ab, ok := Gather(&g, step); !ok {
				if ab.IsFault() {
					return ab.Into[int]()
				}
				continue
			}
			if len(head) == 0 {
				return Fault[int](errors.New("a group of the outbox by the commit time of its oldest event has no event"))
			}
			hk, err := outboxkey.DecodeOutboxMetaKey(head[0].Key)
			if err != nil {
				return Fault[int](err)
			}
			if span.Start, err = outboxkey.OutboxPayloadKey(hour, k.Group, hk.Pos); err != nil {
				return Fault[int](err)
			}
		}
		live = append(live, span)
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return ab.Into[int]()
	}
	slices.SortFunc(live, func(a, b keyspace.Span) int { return bytes.Compare(a.Start, b.Start) })
	bucket := outboxkey.OutboxPayloadGroupSpan(hour)
	from := bucket.Start
	for _, l := range append(live, keyspace.Span{Start: bucket.End, End: bucket.End}) {
		if left == 0 {
			break
		}
		if bytes.Compare(from, l.Start) < 0 {
			r.kv.truncateRange(keyspace.Span{Start: from, End: l.Start})
			left--
		}
		if bytes.Compare(l.End, from) > 0 {
			from = l.End
		}
	}
	return Ready(left)
}
