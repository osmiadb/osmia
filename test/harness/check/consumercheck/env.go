package consumercheck

import (
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// Hooks supplies root TxChecker callbacks that consumercheck calls while
// checking Consumer and Queue state.
type Hooks interface {
	LoadEmits(i, j int, w checkcore.WantEvent, s *syntax.Emit, params []history.Value) ([]checkcore.WantEvent, error)
	QuietWindows() func(i int) (lo, hi logentry.LSN, ok bool)
	CommitResults(lsn logentry.LSN, op int) (int, []history.StepResult, bool)
}

// Env supplies the read-only indexes, live views, findings collector, and root
// hooks that consumercheck reads while checking Consumer and Queue state.
type Env struct {
	History                *checkcore.HistoryIndex
	Idem                   *checkcore.IdempotencyIndex
	Model                  checkcore.ModelView
	EventSchema            checkcore.EventSchemaView
	Streams                checkcore.StreamView
	Fences                 checkcore.FenceView
	Findings               *checkcore.Findings
	Consumes               []history.ConsumeRecord
	Hooks                  Hooks
	WallClockMovedFromLife opt.Val[int]
	// CanSnapshotExpire reports whether a snapshot can have expired during
	// a request of the life life that was sent when the history had sent
	// events and whose answer was recorded when it had recorded events. A
	// nil func reports false.
	CanSnapshotExpire func(life, sent, recorded int) bool
}

// wallClockMovedAt reports whether life is at or after WallClockMovedFromLife.
func (e Env) wallClockMovedAt(life int) bool {
	from, ok := e.WallClockMovedFromLife.Get()
	return ok && life >= from
}

// ApplyChanges carries the borrowed slices and maps from one decoded entry
// that Checker.Apply inspects.
type ApplyChanges struct {
	CState        []logentry.Mutation
	ConsumerNames map[string]catalog.ObjectID
	Consumers     map[catalog.ObjectID]*catalog.Consumer
	StreamNames   map[string]catalog.ObjectID
	Queues        map[catalog.ObjectID]*catalog.Queue
	ScheduleNames map[string]catalog.ObjectID
	Schedules     map[catalog.ObjectID]*catalog.Schedule
}

var _ checkcore.ConsumerView = (*Checker)(nil)

// ConsumerName returns the name of Consumer or Queue id.
func (cc *Checker) ConsumerName(id ids.ObjectID) (string, bool) {
	name, ok := cc.names[id]
	return name, ok
}

// ConsumerDef returns a cloned definition of Consumer id.
func (cc *Checker) ConsumerDef(id ids.ObjectID) (catalog.Consumer, bool) {
	d := cc.defs[id]
	if d == nil {
		return catalog.Consumer{}, false
	}
	return *d.Clone(), true
}

// QueueDef returns a cloned definition of Queue id.
func (cc *Checker) QueueDef(id catalog.ObjectID) (catalog.Queue, bool) {
	q := cc.queues[ids.ObjectID(id)]
	if q == nil {
		return catalog.Queue{}, false
	}
	return *q.Clone(), true
}

// HasOneTenant reports whether name had a single-tenant Consume stream.
func (cc *Checker) HasOneTenant(name string) bool {
	return cc.oneTenant[name]
}

// AckedAt returns the commit LSN of the ACK for (consumer, id).
func (cc *Checker) AckedAt(consumer ids.ObjectID, id [16]byte) (logentry.LSN, bool) {
	lsn, ok := cc.acked[cevent{consumer: consumer, id: id}]
	return lsn, ok
}

// DeadAt returns the commit LSN at which (consumer, id) entered the DLQ.
func (cc *Checker) DeadAt(consumer ids.ObjectID, id [16]byte) (logentry.LSN, bool) {
	lsn, ok := cc.dead[cevent{consumer: consumer, id: id}]
	return lsn, ok
}

// UnsettledTick reports whether tick id of Schedule sched is pending or
// inflight on the Global Shard.
func (cc *Checker) UnsettledTick(sched catalog.ObjectID, id [16]byte) bool {
	s := cc.shards[shardmap.GlobalID]
	if s == nil {
		return false
	}
	g := s.groups[cgroup{consumer: ids.ObjectID(sched)}]
	if g == nil {
		return false
	}
	return g.pending[id] != nil || g.inflight[id] != nil
}

// UnsettledTicks returns the count of pending and inflight ticks of Schedule
// sched on the Global Shard.
func (cc *Checker) UnsettledTicks(sched catalog.ObjectID) int {
	s := cc.shards[shardmap.GlobalID]
	if s == nil {
		return 0
	}
	g := s.groups[cgroup{consumer: ids.ObjectID(sched)}]
	if g == nil {
		return 0
	}
	return len(g.pending) + len(g.inflight)
}

func eventTagOf(streams checkcore.StreamView, id [16]byte) string {
	if tag, ok := streams.EventTag(id); ok {
		return tag
	}
	return "with the event ID " + checkcore.EventIDText(id)
}

func eventTypeOf(streams checkcore.StreamView, id [16]byte) string {
	if typ, ok := streams.EventType(id); ok {
		return typ
	}
	return ""
}

// tenantOfGroup returns the tenant ref of the tenant of g under layout, and
// false for the events of no tenant.
func tenantOfGroup(layout sqlmodel.TenantLayout, g cgroup) (string, bool) {
	id, has := g.tenant.ID()
	if !has {
		return "", false
	}
	return layout.Ref(g.tenant.TypeID(), id), true
}

func fenceBlocks(layout sqlmodel.TenantLayout, fences checkcore.FenceView, tn keyspace.Tenant) bool {
	ref := checkcore.GroupRef(layout, tn)
	if ref == "" {
		return false
	}
	_, has := fences.CurrentFence(ref)
	return has || fences.IsSetting(ref)
}

// DLQInserts returns the DLQ insertions of operation i for cross-oracle event
// matching in streamcheck.
func (cc *Checker) DLQInserts(env Env, i int) ([]checkcore.WantEvent, error) {
	var out []checkcore.WantEvent
	if err := cc.eachDLQInsert(env, i, func(d dlqInsert) {
		out = append(out, d.w)
	}); err != nil {
		return nil, err
	}
	return out, nil
}
