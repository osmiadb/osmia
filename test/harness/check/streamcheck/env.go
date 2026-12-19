package streamcheck

import (
	"bytes"
	"iter"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

// Env supplies the read-only indexes, findings collector, and root callbacks
// that streamcheck uses while applying commits and checking Stream invariants.
type Env struct {
	History              *checkcore.HistoryIndex
	Idem                 *checkcore.IdempotencyIndex
	Purges               *checkcore.PurgeIndex
	Model                checkcore.ModelView
	Findings             *checkcore.Findings
	CommitStatements     func(i int) ([]history.Step, []syntax.Statement, error)
	AlterEmits           func(i, j int, w checkcore.WantEvent, s *syntax.Emit, params []history.Value) ([]checkcore.WantEvent, error)
	AlterEventContent    func(lsn logentry.LSN, ev checkcore.StreamEventView, payload []byte, w checkcore.WantEvent) checkcore.WantEvent
	CheckEventLimits     func(lsn logentry.LSN, appended []checkcore.StreamEventView)
	DLQInserts           func(i int) ([]checkcore.WantEvent, error)
	EmitCommitCandidates func(i int, done []int) []logentry.LSN
}

// ApplyChanges carries the borrowed slices and maps from one decoded entry
// that Checker.Apply inspects.
type ApplyChanges struct {
	Events         []logentry.Mutation
	Outbox         []logentry.Mutation
	StreamNames    map[string]catalog.ObjectID
	Streams        map[catalog.ObjectID]*catalog.Stream
	Queues         map[catalog.ObjectID]*catalog.Queue
	ScheduleNames  map[string]catalog.ObjectID
	DroppedObjects []catalog.ObjectID
}

var _ checkcore.StreamView = (*Checker)(nil)

func (sc *Checker) ensureInit() {
	if sc.names == nil {
		*sc = NewChecker()
	}
}

func streamEventView(ce *committedEvent) checkcore.StreamEventView {
	var tn, okKey opt.Val[string]
	if ce.event.HasTenant {
		tn = opt.Some(ce.event.Tenant)
	}
	if ce.event.HasOrderingKey {
		okKey = opt.Some(ce.event.OrderingKey)
	}
	var removed, held, sched, unsched, canceled opt.Val[logentry.LSN]
	if ce.removedAt != 0 {
		removed = opt.Some(ce.removedAt)
	}
	if ce.heldAt != 0 {
		held = opt.Some(ce.heldAt)
	}
	if ce.schedAt != 0 {
		sched = opt.Some(ce.schedAt)
	}
	if ce.unschedAt != 0 {
		unsched = opt.Some(ce.unschedAt)
	}
	if ce.canceledAt != 0 {
		canceled = opt.Some(ce.canceledAt)
	}
	var dlqOf opt.Val[string]
	if ce.dlqOf != "" {
		dlqOf = opt.Some(ce.dlqOf)
	}
	var tick opt.Val[logentry.TickTrigger]
	if ce.event.HasTick {
		tick = opt.Some(ce.event.Trigger)
	}
	return checkcore.StreamEventView{
		ID:          ce.event.EventID,
		Stream:      ce.stream,
		Shard:       ce.shard,
		LSN:         ce.lsn,
		Seq:         ce.event.Seq,
		EmittedAt:   ce.event.EmittedAt,
		VisibleAt:   ce.event.VisibleAt,
		ScheduledAt: ce.event.ScheduledAt,
		Size:        checkcore.EventSize(ce.event),
		Tenant:      tn,
		OrderingKey: okKey,
		RemovedAt:   removed,
		HeldAt:      held,
		SchedAt:     sched,
		UnschedAt:   unsched,
		CanceledAt:  canceled,
		DLQOf:       dlqOf,
		Tick:        tick,
	}
}

func streamEventViews(evs []*committedEvent) []checkcore.StreamEventView {
	if len(evs) == 0 {
		return nil
	}
	out := make([]checkcore.StreamEventView, len(evs))
	for i, ce := range evs {
		out[i] = streamEventView(ce)
	}
	return out
}

// EventByID returns a read-only snapshot of the committed event id.
func (sc *Checker) EventByID(id [16]byte) (checkcore.StreamEventView, bool) {
	if sc == nil {
		return checkcore.StreamEventView{}, false
	}
	ce := sc.byID[id]
	if ce == nil {
		return checkcore.StreamEventView{}, false
	}
	return streamEventView(ce), true
}

// Events yields a read-only snapshot of every committed event.
func (sc *Checker) Events() iter.Seq[checkcore.StreamEventView] {
	return func(yield func(checkcore.StreamEventView) bool) {
		if sc == nil {
			return
		}
		for _, ce := range sc.byID {
			if !yield(streamEventView(ce)) {
				return
			}
		}
	}
}

// AppendedAt yields read-only snapshots of the events appended by lsn.
func (sc *Checker) AppendedAt(lsn logentry.LSN) iter.Seq[checkcore.StreamEventView] {
	return func(yield func(checkcore.StreamEventView) bool) {
		if sc == nil {
			return
		}
		for _, ce := range sc.appended[lsn] {
			if !yield(streamEventView(ce)) {
				return
			}
		}
	}
}

// ScheduledOn yields read-only snapshots of the currently scheduled events on shard.
func (sc *Checker) ScheduledOn(shard ids.ShardID) iter.Seq[checkcore.StreamEventView] {
	return func(yield func(checkcore.StreamEventView) bool) {
		if sc == nil {
			return
		}
		for _, ce := range sc.sched[shard] {
			if !yield(streamEventView(ce)) {
				return
			}
		}
	}
}

// HeldBytes returns the accounted bytes for (stream, shard, scope).
func (sc *Checker) HeldBytes(stream logentry.StreamID, shard ids.ShardID, scope checkcore.HeldScope) (uint64, bool) {
	if sc == nil {
		return 0, false
	}
	hs := heldScope{shard: shard, stream: stream}
	switch s := scope.(type) {
	case checkcore.AllHeld:
	case checkcore.NoTenantHeld:
		hs.tenant = true
	case checkcore.TenantHeld:
		hs.tenant, hs.hasTenant, hs.id = true, true, s.Tenant
	default:
		return 0, false
	}
	n, ok := sc.bytes[hs]
	return n, ok
}

// EventTag returns the diagnostic tag of committed event id.
func (sc *Checker) EventTag(id [16]byte) (string, bool) {
	if sc == nil {
		return "", false
	}
	ce := sc.byID[id]
	if ce == nil {
		return "", false
	}
	return ce.tag(), true
}

// EventType returns the decoded event type of committed event id.
func (sc *Checker) EventType(id [16]byte) (string, bool) {
	if sc == nil {
		return "", false
	}
	ce := sc.byID[id]
	if ce == nil {
		return "", false
	}
	typ, _ := checkcore.EventText(ce.event)
	return typ, true
}

// EventPayloadText returns the payload text of committed event id.
func (sc *Checker) EventPayloadText(id [16]byte) (string, bool) {
	if sc == nil {
		return "", false
	}
	ce := sc.byID[id]
	if ce == nil {
		return "", false
	}
	return ce.payload(), true
}

// EventPayload returns a cloned copy of the encoded column payload of event id.
func (sc *Checker) EventPayload(id [16]byte) ([]byte, bool) {
	if sc == nil {
		return nil, false
	}
	ce := sc.byID[id]
	if ce == nil {
		return nil, false
	}
	return bytes.Clone(ce.event.Payload), true
}

func (sc *Checker) eventTagOf(id [16]byte) string {
	if tag, ok := sc.EventTag(id); ok {
		return tag
	}
	return "with the event ID " + checkcore.EventIDText(id)
}

// StreamID returns the Stream ID currently bound to name.
func (sc *Checker) StreamID(name string) (logentry.StreamID, bool) {
	if sc == nil {
		return 0, false
	}
	id, ok := sc.ids[name]
	return id, ok
}

// StreamName returns the name of Stream id.
func (sc *Checker) StreamName(id logentry.StreamID) (string, bool) {
	if sc == nil {
		return "", false
	}
	name, ok := sc.names[id]
	return name, ok
}

// StreamTable returns a cloned event-table shape for name, if present.
func (sc *Checker) StreamTable(name string) (catalog.Table, bool) {
	if sc == nil {
		return catalog.Table{}, false
	}
	t := sc.tables[name]
	if t == nil {
		return catalog.Table{}, false
	}
	return *t.Clone(), true
}

// StreamTableNames yields all Stream and Queue names with known event-table shapes.
func (sc *Checker) StreamTableNames() iter.Seq[string] {
	return func(yield func(string) bool) {
		if sc == nil {
			return
		}
		for name := range sc.tables {
			if !yield(name) {
				return
			}
		}
	}
}
