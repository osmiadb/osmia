package consumercheck

import (
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

// Env supplies the read-only indexes, live views, findings collector, and root
// callbacks that consumercheck reads while checking Consumer and Queue state.
type Env struct {
	History       *checkcore.HistoryIndex
	Idem          *checkcore.IdempotencyIndex
	Model         checkcore.ModelView
	EventSchema   checkcore.EventSchemaView
	Streams       checkcore.StreamView
	Fences        checkcore.FenceView
	Findings      *checkcore.Findings
	Consumes      []history.ConsumeRecord
	LoadEmits     func(i, j int, w checkcore.WantEvent, s *syntax.Emit, params []history.Value) ([]checkcore.WantEvent, error)
	QuietWindows  func() func(i int) (lo, hi logentry.LSN, ok bool)
	CommitResults func(lsn logentry.LSN, op int) (int, []history.StepResult, bool)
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
	Records       map[string][]byte
	Purges        map[string]bool
	Dropped       []catalog.ObjectID
}

// DLQInsert is an event inserted into a Consumer or Queue DLQ by an
// INSERT INTO dead_letters() statement.
type DLQInsert struct {
	Target string
	Want   checkcore.WantEvent
}

var _ checkcore.ConsumerView = (*Checker)(nil)

func (cc *Checker) ensureInit() {
	if cc.names == nil {
		*cc = NewChecker()
	}
}

// ConsumerName returns the name of Consumer or Queue id.
func (cc *Checker) ConsumerName(id ids.ObjectID) (string, bool) {
	if cc == nil {
		return "", false
	}
	name, ok := cc.names[id]
	return name, ok
}

// ConsumerDef returns a cloned definition of Consumer id.
func (cc *Checker) ConsumerDef(id ids.ObjectID) (catalog.Consumer, bool) {
	if cc == nil {
		return catalog.Consumer{}, false
	}
	d := cc.defs[id]
	if d == nil {
		return catalog.Consumer{}, false
	}
	return *d.Clone(), true
}

// QueueDef returns a cloned definition of Queue id.
func (cc *Checker) QueueDef(id catalog.ObjectID) (catalog.Queue, bool) {
	if cc == nil {
		return catalog.Queue{}, false
	}
	q := cc.queues[ids.ObjectID(id)]
	if q == nil {
		return catalog.Queue{}, false
	}
	return *q.Clone(), true
}

// HasOneTenant reports whether name had a single-tenant Consume stream.
func (cc *Checker) HasOneTenant(name string) bool {
	return cc != nil && cc.oneTenant[name]
}

// AckedAt returns the commit LSN of the ACK for (consumer, id).
func (cc *Checker) AckedAt(consumer ids.ObjectID, id [16]byte) (logentry.LSN, bool) {
	if cc == nil {
		return 0, false
	}
	lsn, ok := cc.acked[cevent{consumer: consumer, id: id}]
	return lsn, ok
}

// DeadAt returns the commit LSN at which (consumer, id) entered the DLQ.
func (cc *Checker) DeadAt(consumer ids.ObjectID, id [16]byte) (logentry.LSN, bool) {
	if cc == nil {
		return 0, false
	}
	lsn, ok := cc.dead[cevent{consumer: consumer, id: id}]
	return lsn, ok
}

// UnsettledTick reports whether tick id of Schedule sched is pending or
// inflight on the Global Shard.
func (cc *Checker) UnsettledTick(sched catalog.ObjectID, id [16]byte) bool {
	if cc == nil {
		return false
	}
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
	if cc == nil {
		return 0
	}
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

func fenceBlocks(fences checkcore.FenceView, tn keyspace.Tenant) bool {
	if fences == nil {
		return false
	}
	ref := checkcore.GroupRef(tn)
	if ref == "" {
		return false
	}
	_, has := fences.CurrentFence(ref)
	return has || fences.IsSetting(ref)
}

// DLQInserts returns the DLQ insertions of operation i for cross-oracle event
// matching in streamcheck.
func (cc *Checker) DLQInserts(env Env, i int) ([]checkcore.WantEvent, error) {
	inserts, err := cc.dlqInserts(env, i)
	if err != nil {
		return nil, err
	}
	out := make([]checkcore.WantEvent, len(inserts))
	for k, d := range inserts {
		out[k] = d.w
	}
	return out, nil
}
