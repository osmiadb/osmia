package streamcheck

import (
	"bytes"
	"iter"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

// describeTxTenant returns the tenant ID tn of a transaction, or "" for
// none, for a message.
func describeTxTenant(tn string) string {
	if tn == "" {
		return "no tenant ID"
	}
	return "the tenant ID " + tn
}

// describeReadTenant returns the tenant of a read for a message.
func describeReadTenant(tnOpt opt.Val[string]) string {
	if tn, ok := tnOpt.Get(); ok && tn != "" {
		return "of the tenant " + tn
	}
	return "of every tenant"
}

// Hooks supplies root TxChecker callbacks that streamcheck calls while
// applying commits and checking Stream invariants.
type Hooks interface {
	CommitStatements(i int) ([]history.Step, []syntax.Statement, error)
	AlterEmits(i, j int, w checkcore.WantEvent, s *syntax.Emit, params []history.Value) ([]checkcore.WantEvent, error)
	AlterEventContent(lsn logentry.LSN, ev checkcore.StreamEventView, payload []byte, w checkcore.WantEvent) checkcore.WantEvent
	CheckEventLimits(lsn logentry.LSN, appended iter.Seq[checkcore.StreamEventView])
	DLQInserts(i int) ([]checkcore.WantEvent, error)
	EmitCommitCandidates(i int, done []int) []logentry.LSN
}

// Env supplies the read-only indexes, findings collector, and root hooks
// that streamcheck uses while applying commits and checking Stream invariants.
type Env struct {
	History  *checkcore.HistoryIndex
	Idem     *checkcore.IdempotencyIndex
	Purges   *checkcore.PurgeIndex
	Model    checkcore.ModelView
	Findings *checkcore.Findings
	Hooks    Hooks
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

func streamEventView(ce *committedEvent) checkcore.StreamEventView {
	var tn, okKey opt.Val[string]
	if ce.event.HasTenant {
		tn = opt.Some(ce.event.Tenant)
	}
	if ce.event.HasOrderingKey {
		okKey = opt.Some(ce.event.OrderingKey.Raw())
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
		Seq:         uint64(ce.event.Seq),
		EmittedAt:   int64(ce.event.EmittedAt),
		VisibleAt:   int64(ce.event.VisibleAt),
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

// EventByID returns a read-only snapshot of the committed event id.
func (sc *Checker) EventByID(id [16]byte) (checkcore.StreamEventView, bool) {
	ce := sc.byID[id]
	if ce == nil {
		return checkcore.StreamEventView{}, false
	}
	return streamEventView(ce), true
}

// Events yields a read-only snapshot of every committed event.
func (sc *Checker) Events() iter.Seq[checkcore.StreamEventView] {
	return func(yield func(checkcore.StreamEventView) bool) {
		for _, id := range slices.SortedFunc(maps.Keys(sc.byID), func(a, b [16]byte) int { return bytes.Compare(a[:], b[:]) }) {
			if !yield(streamEventView(sc.byID[id])) {
				return
			}
		}
	}
}

// AppendedAt yields read-only snapshots of the events appended by lsn.
func (sc *Checker) AppendedAt(lsn logentry.LSN) iter.Seq[checkcore.StreamEventView] {
	return func(yield func(checkcore.StreamEventView) bool) {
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
		for _, key := range slices.Sorted(maps.Keys(sc.sched[shard])) {
			if !yield(streamEventView(sc.sched[shard][key])) {
				return
			}
		}
	}
}

// HeldBytes returns the accounted bytes for (stream, shard, scope).
func (sc *Checker) HeldBytes(stream logentry.StreamID, shard ids.ShardID, scope checkcore.HeldScope) (uint64, bool) {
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
	ce := sc.byID[id]
	if ce == nil {
		return "", false
	}
	return ce.tag(), true
}

// EventType returns the decoded event type of committed event id.
func (sc *Checker) EventType(id [16]byte) (string, bool) {
	ce := sc.byID[id]
	if ce == nil {
		return "", false
	}
	typ, _ := checkcore.EventText(ce.event)
	return typ, true
}

// EventPayloadText returns the payload text of committed event id.
func (sc *Checker) EventPayloadText(id [16]byte) (string, bool) {
	ce := sc.byID[id]
	if ce == nil {
		return "", false
	}
	return ce.payload(), true
}

func (sc *Checker) eventTagOf(id [16]byte) string {
	if tag, ok := sc.EventTag(id); ok {
		return tag
	}
	return "with the event ID " + checkcore.EventIDText(id)
}

// StreamID returns the Stream ID currently bound to name.
func (sc *Checker) StreamID(name string) (logentry.StreamID, bool) {
	id, ok := sc.ids[name]
	return id, ok
}

// StreamIDsOf yields every historical and current Stream ID named name.
func (sc *Checker) StreamIDsOf(name string) iter.Seq[logentry.StreamID] {
	return func(yield func(logentry.StreamID) bool) {
		for _, id := range slices.Sorted(maps.Keys(sc.names)) {
			if sc.names[id] == name && !yield(id) {
				return
			}
		}
	}
}

// StreamName returns the name of Stream id.
func (sc *Checker) StreamName(id logentry.StreamID) (string, bool) {
	name, ok := sc.names[id]
	return name, ok
}

// StreamTable returns a cloned event-table shape for name, if present.
func (sc *Checker) StreamTable(name string) (catalog.Table, bool) {
	t := sc.tables[name]
	if t == nil {
		return catalog.Table{}, false
	}
	return *t.Clone(), true
}

// StreamTableNames yields all Stream and Queue names with known event-table shapes.
func (sc *Checker) StreamTableNames() iter.Seq[string] {
	return func(yield func(string) bool) {
		for _, name := range slices.Sorted(maps.Keys(sc.tables)) {
			if !yield(name) {
				return
			}
		}
	}
}
