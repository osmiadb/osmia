package adjudicator

import (
	"bytes"
	"fmt"
	"maps"
	"slices"
	"unsafe"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/dropfence"
	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvcache"
	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvstage"
	"github.com/osmiadb/osmia/internal/adjudicator/internal/ring"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/heapx"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// The bounds of the deliveries of the Consumers of one Adjudicator.
const (
	// maxSchedBytes is the memory budget of the tenants that the schedulers
	// of the deliveries of all the Consumers of the shard hold, and
	// smallSchedBytes the budget with the small thresholds of the test-only
	// build.
	maxSchedBytes   = 16 << 20
	smallSchedBytes = 64 << 10
	// MaxShardInflight is the most events of one Consumer on one shard in
	// delivery ('INFLIGHT'). Every delivery counts against it: a first
	// delivery, and the delivery of an event that waited for a redelivery
	// or was deferred. The events that wait for a redelivery or are
	// deferred do not count.
	MaxShardInflight = 10_000
	// walkWindow is the number of the keys of one read of the walk over the
	// tenants of a Consumer or of a Stream, and walkReads the most such reads
	// of one decision.
	walkWindow = 256
	walkReads  = 8
	// maxVisits is the most tenants that one decision of the deliveries
	// visits, and maxScan the most keys of the events that one decision of
	// the deliveries or of a backfill reads before it stops. A decision of
	// the deliveries reads all the due waiting events of a tenant that it
	// visits, and one key of the scan of the tenant at least, past
	// maxScan.
	maxVisits = 4096
	maxScan   = 4096
	// maxConsumerChanges is the most events that one ConsumerExpire or one
	// step of the drop of a Consumer changes.
	maxConsumerChanges = 1000
)

// consumerSched is what the Adjudicator holds in memory to decide the
// deliveries of one Consumer: its turn cursor, its active tenants while they
// fit in the shard memory budget, and the deadlines of the events in
// delivery.
//
// While !overflow, members holds each tenant with events that wait for a
// delivery, and ring holds the unparked members in the order of their
// tenant parts. A decision parks a member that has nothing to deliver now,
// and an entry puts it back in the ring.
//
// The events that wait for a redelivery or are deferred have no state in
// memory: the key of each tenant among the earliest waiting events
// (keyspace.ConsumerWaitDueKey) says which tenants have such events that
// are due, and a decision visits those tenants with the members of the
// ring, in the order of their tenant parts. So the memory of the scheduler
// does not grow with them, though max_delivering_per_tenant alone bounds them.
//
// When the scheduler memory budget cannot hold the members, overflow becomes
// true, all members and ring nodes are dropped, and decisions walk the
// tenants in KV from cursor in the same key order. Every member, scan cursor,
// and walk cursor is accounted in bytes within consumers.maxBytes. The timers
// are the deadlines of the deliveries, which MaxShardInflight bounds for each
// Consumer, so the scheduler always holds them once loaded.
type consumerSched struct {
	id ids.ObjectID
	// loaded is true when the loader walk ended. walk is the next key of
	// that walk while !loaded.
	loaded bool
	walk   []byte
	// overflow is true when members are dropped and decisions walk KV.
	// cursor is the next position on the key circle in both modes, and
	// after a decision that walks the tenants also holds a cursor of the
	// scan of a tenant (a 0x02 pending key) when the scan stopped at maxScan
	// inside the tenant.
	overflow bool
	cursor   []byte
	// idle is where an unbroken run of zero-delivery walks began and whether
	// those walks wrapped past the end of the keys. woken is whether a
	// catalog change made the Consumer able to deliver more.
	idle    opt.Val[idleOrigin]
	woken   bool
	members map[string]*schedTenant
	ring    ring.Tree[*schedTenant]
	// timers holds each event in delivery. pending holds the timers whose
	// deadline is after the last classified time, and expired the
	// deliveries whose ack_wait passed.
	timers  map[[16]byte]*timer
	pending heapx.Heap[*timer]
	expired []*timer
	bytes   int64
	// backfill is the next key of the walk of the backfill over the
	// tenants of the Stream, or nil before it began.
	backfill []byte
	// dropFence guards the Consumer while one or more chunked drops detach
	// its state.
	dropFence dropfence.DropFence
	// dlqWalk is the next key of the walk over the tenants with events in
	// the DLQ that brings each within dead_letter_max_bytes_per_tenant, or
	// nil before it began or after it ended, and dlqWalkLimit the limit of
	// that walk.
	dlqWalk      []byte
	dlqWalkLimit uint64
}

// schedTenant is an active tenant held in memory while !consumerSched.overflow.
type schedTenant struct {
	part string
	// skip is the cursor of the scan for the oldest event that a delivery
	// can take, a key of the band in the Stream, or nil: every pending event
	// of the tenant in either band whose place is below skip has an
	// ordering key that an event in process holds.
	skip   []byte
	lag    bool
	parked bool
	inRing bool
}

// Key returns the tenant part of st, the key of st in the ring.
func (st *schedTenant) Key() string { return st.part }

// timer is the deadline of an event in delivery on clock.Mono.
type timer struct {
	id    [16]byte
	part  string
	band  consumerkey.ConsumerBand
	due   clock.Mono
	seq   ids.StreamSeq
	index int
}

// setTimerIndex records the place i of t in the pending timers.
func setTimerIndex(t *timer, i int) { t.index = i }

// timerBefore orders the timers by their deadlines, then by seq and event ID.
func timerBefore(a, b *timer) bool {
	if a.due != b.due {
		return a.due.Before(b.due)
	}
	if a.seq != b.seq {
		return a.seq < b.seq
	}
	return bytes.Compare(a.id[:], b.id[:]) < 0
}

var (
	sizeOfSchedTenant = int64(uintptr(unsafe.Sizeof(*new(schedTenant))) + 2*uintptr(unsafe.Sizeof(*new(string))))
)

const noTenantPart = "\xff\xfe"

// tenantStartCursor returns the key at the start of the state of the tenant
// part of the Consumer id (its 0x01 stats key).
func tenantStartCursor(id ids.ObjectID, part string) []byte {
	start := consumerkey.ConsumerStateGroupSpan(id).Start
	out := make([]byte, 0, len(start)+len(part)+1)
	return append(append(append(out, start...), part...), 0x01)
}

// tenantAfterCursor returns the first key after every key of the tenant part
// of the Consumer id, still within ConsumerStateGroupSpan(id).
func tenantAfterCursor(id ids.ObjectID, part string) []byte {
	if part == noTenantPart {
		return consumerkey.ConsumerShardTailSpan(id).End
	}
	start := consumerkey.ConsumerStateGroupSpan(id).Start
	out := make([]byte, 0, len(start)+len(part)+1)
	return append(append(append(out, start...), part...), consumerkey.ConsumerTenantEndMark)
}

// ringTurn returns the lower bound on schedTenant.part for the next turn of
// ring mode given cursor.
func ringTurn(id ids.ObjectID, cursor []byte) string {
	if len(cursor) == 0 {
		return ""
	}
	cid, tenant, rest, err := consumerkey.DecodeConsumerStatePrefix(cursor)
	if err != nil || cid != id {
		return ""
	}
	part, err := streamkey.EncodeStreamTenantPart(tenant)
	if err != nil {
		return ""
	}
	if len(rest) > 0 && rest[0] >= consumerkey.ConsumerTenantEndMark {
		return string(part) + "\x00"
	}
	return string(part)
}

// pendingCursor reports whether cursor is a 0x02 pending-scan cursor of a
// tenant of the Consumer id, and returns that tenant and its encoded part.
func pendingCursor(id ids.ObjectID, cursor []byte) (tenant keyspace.Tenant, part string, ok bool) {
	if len(cursor) == 0 {
		return keyspace.Tenant{}, "", false
	}
	cid, tn, rest, err := consumerkey.DecodeConsumerStatePrefix(cursor)
	if err != nil || cid != id || len(rest) == 0 || rest[0] != 0x02 {
		return keyspace.Tenant{}, "", false
	}
	p, err := streamkey.EncodeStreamTenantPart(tn)
	if err != nil {
		return keyspace.Tenant{}, "", false
	}
	return tn, string(p), true
}

// consumers holds the Consumers of the shard: their set, its source, and the
// schedulers of their deliveries. Only the holder of the token of serial
// uses it, except the set, which preload reads under the lock of the cache.
type consumers struct {
	source ConsumerSource
	ready  func([]ids.ObjectID)
	set    ConsumerSet
	scheds map[ids.ObjectID]*consumerSched
	// bytes is the memory of all the schedulers (their members, ring
	// nodes, and cursors), and maxBytes its hard bound. mem holds bytes in
	// the pool of the caches of the node, which fit keeps too.
	bytes            int64
	maxBytes         int64
	mem              *memlimit.Account
	pool             *memlimit.Class
	maxShardInflight uint64
	maxVisits        int
	maxScan          int
	// fences are the fences of the tenants of the shard, as of the last
	// entry. A decision delivers no event of a fenced tenant, and the ring
	// holds no fenced tenant.
	fences *fences
	// metrics counts what the entries did to the events of the Consumers.
	metrics Metrics
}

func newConsumers(source ConsumerSource, ready func([]ids.ObjectID), catalog logentry.LSN) consumers {
	c := consumers{
		source:           source,
		ready:            ready,
		scheds:           map[ids.ObjectID]*consumerSched{},
		maxBytes:         testport.Threshold(int64(maxSchedBytes), int64(smallSchedBytes)),
		maxShardInflight: MaxShardInflight,
		maxVisits:        maxVisits,
		maxScan:          maxScan,
	}
	if source == nil {
		c.set = noConsumers{catalog: catalog}
	}
	return c
}

// fenced reports whether the tenant is fenced as of the last entry.
func (cs *consumers) fenced(tenant keyspace.Tenant) bool {
	if cs.fences == nil || !tenant.HasTenant() {
		return false
	}
	_, ok := cs.fences.lookup(tenant)
	return ok
}

// fencedPart reports whether the tenant of the tenant part part is fenced
// as of the last entry.
func (cs *consumers) fencedPart(part string) bool {
	if cs.fences == nil || cs.fences.count() == 0 {
		return false
	}
	tenant, err := streamkey.DecodeStreamTenantPart([]byte(part))
	return err == nil && cs.fenced(tenant)
}

// sched returns the scheduler of the Consumer id.
func (cs *consumers) sched(id ids.ObjectID) *consumerSched {
	s, ok := cs.scheds[id]
	if !ok {
		s = &consumerSched{id: id, members: map[string]*schedTenant{}, timers: map[[16]byte]*timer{}, pending: heapx.NewIndexed(timerBefore, setTimerIndex)}
		cs.scheds[id] = s
	}
	return s
}

// adopt takes set, and lets go of the schedulers of the Consumers that it
// does not have. A Consumer whose max_delivering_per_tenant or max_delivering
// changed puts its parked tenants back in the ring and wakes any idle walk.
// A Consumer whose dead_letter_max_bytes_per_tenant changed starts the walk
// over the tenants with events in the DLQ again from the first tenant: the
// tenants before its cursor fit only the limit of that walk, and an event
// that entered the DLQ under another limit can leave one of them above a
// later limit of the same value.
func (cs *consumers) adopt(set ConsumerSet) {
	old := cs.set
	cs.set = set
	for _, id := range slices.Sorted(maps.Keys(cs.scheds)) {
		c, ok := set.Consumer(id)
		if !ok {
			cs.forget(id)
			continue
		}
		if old == nil {
			continue
		}
		prev, ok := old.Consumer(id)
		if !ok {
			continue
		}
		s := cs.scheds[id]
		if prev.DeadLetterMaxSizePerTenant != c.DeadLetterMaxSizePerTenant {
			cs.setBytes(s, &s.dlqWalk, nil)
			s.dlqWalkLimit = 0
		}
		if prev.MaxInflightPerTenant != c.MaxInflightPerTenant || prev.MaxInflight != c.MaxInflight {
			cs.unparkAll(s)
			cs.wakeWalk(s)
			if c.MaxInflightPerTenant > prev.MaxInflightPerTenant || c.MaxInflight > prev.MaxInflight {
				s.woken = true
			}
		}
	}
}

// forget lets go of the scheduler of the Consumer id.
func (cs *consumers) forget(id ids.ObjectID) {
	if s, ok := cs.scheds[id]; ok {
		cs.bytes -= s.bytes
		cs.mem.Set(cs.bytes)
		delete(cs.scheds, id)
	}
}

// setBytes stores a copy of val (or nil when empty) at *dst and accounts the
// byte difference in s and cs.
func (cs *consumers) setBytes(s *consumerSched, dst *[]byte, val []byte) {
	if len(val) == 0 {
		val = nil
	} else {
		val = bytes.Clone(val)
	}
	n := int64(len(val) - len(*dst))
	*dst = val
	cs.grow(s, n)
}

// grow adds n bytes to the memory of s, and of cs, and to the Account of cs
// in the budget of the node.
func (cs *consumers) grow(s *consumerSched, n int64) {
	s.bytes += n
	cs.bytes += n
	cs.mem.Set(cs.bytes)
}

func (cs *consumers) setIdle(s *consumerSched, idle opt.Val[idleOrigin]) {
	var oldLen int
	if prev, ok := s.idle.Get(); ok {
		oldLen = len(prev.key)
	}
	next := opt.None[idleOrigin]()
	var newLen int
	if orig, ok := idle.Get(); ok && len(orig.key) > 0 {
		next = opt.Some(idleOrigin{key: bytes.Clone(orig.key), wrapped: orig.wrapped})
		newLen = len(orig.key)
	}
	s.idle = next
	cs.grow(s, int64(newLen-oldLen))
}

func (cs *consumers) wakeWalk(s *consumerSched) {
	cs.setIdle(s, opt.None[idleOrigin]())
}

// ringInsert puts the member st of s in the ring, and ringRemove takes it
// out. Each counts the change of the memory of the nodes of the ring.
func (cs *consumers) ringInsert(s *consumerSched, st *schedTenant) {
	before := s.ring.Bytes()
	st.inRing = s.ring.Insert(st)
	cs.addRingBytes(s, before)
}

func (cs *consumers) ringRemove(s *consumerSched, st *schedTenant) {
	before := s.ring.Bytes()
	s.ring.Remove(st.part)
	st.inRing = false
	cs.addRingBytes(s, before)
}

func (cs *consumers) addRingBytes(s *consumerSched, before int64) {
	cs.grow(s, s.ring.Bytes()-before)
}

// member returns the member part of s, adding it when add is true and s holds
// its members. It returns nil when s is in walking mode, or part is no member
// and add is false.
func (cs *consumers) member(s *consumerSched, part string, add bool) *schedTenant {
	if st, ok := s.members[part]; ok {
		return st
	}
	if !add || s.overflow {
		return nil
	}
	st := &schedTenant{part: part}
	s.members[part] = st
	cs.grow(s, sizeOfSchedTenant+int64(len(part)))
	return st
}

// leave removes the member st of s when it has no pending events.
func (cs *consumers) leave(s *consumerSched, st *schedTenant) {
	if st.lag {
		return
	}
	cs.setSkip(s, st, nil)
	if st.inRing {
		cs.ringRemove(s, st)
	}
	delete(s.members, st.part)
	cs.grow(s, -(sizeOfSchedTenant + int64(len(st.part))))
}

// enter puts the member st of s in the key-ordered ring, unless it is there
// already.
func (cs *consumers) enter(s *consumerSched, st *schedTenant) {
	st.parked = false
	if !st.inRing {
		cs.ringInsert(s, st)
	}
}

// park takes the member st of s out of the ring.
func (cs *consumers) park(s *consumerSched, st *schedTenant) {
	if st.inRing {
		cs.ringRemove(s, st)
	}
	st.parked = true
}

// unparkAll puts each parked member of s back in the ring, but a member of
// a fenced tenant.
func (cs *consumers) unparkAll(s *consumerSched) {
	for _, part := range slices.Sorted(maps.Keys(s.members)) {
		if st := s.members[part]; st.parked && !cs.fencedPart(part) {
			cs.enter(s, st)
		}
	}
}

// overflowed drops all members and ring nodes of s so decisions walk KV from
// cursor. If cursor sat at the start of a member that had a pending-scan
// cursor, cursor advances to that pending-scan cursor before dropping the
// member.
func (cs *consumers) overflowed(s *consumerSched) {
	if len(s.cursor) > 0 {
		if cid, tn, rest, err := consumerkey.DecodeConsumerStatePrefix(s.cursor); err == nil && cid == s.id && len(rest) > 0 && rest[0] == 0x01 {
			if p, err := streamkey.EncodeStreamTenantPart(tn); err == nil {
				if st := s.members[string(p)]; st != nil && len(st.skip) > 0 {
					cs.setBytes(s, &s.cursor, st.skip)
				}
			}
		}
	}
	s.overflow = true
	for _, part := range slices.Sorted(maps.Keys(s.members)) {
		st := s.members[part]
		st.lag = false
		cs.leave(s, st)
	}
}

// setSkip sets the pending-scan cursor of the member st of s.
func (cs *consumers) setSkip(s *consumerSched, st *schedTenant, skip []byte) {
	cs.setBytes(s, &st.skip, skip)
}

// fit enforces the hard memory bound cs.bytes <= cs.maxBytes, and the part of
// the schedulers in the pool of the caches of the node while the pool is over
// its limit, by dropping cached members (first on active, then on other
// Consumers in ID order) and, if needed, idle walk cursors on other Consumers.
func (cs *consumers) fit(active *consumerSched) {
	if cs.fits() {
		return
	}
	if active != nil && !active.overflow && len(active.members) > 0 {
		cs.overflowed(active)
		if cs.fits() {
			return
		}
	}
	for _, id := range slices.Sorted(maps.Keys(cs.scheds)) {
		other := cs.scheds[id]
		if !other.overflow && len(other.members) > 0 {
			cs.overflowed(other)
			if cs.fits() {
				return
			}
		}
	}
	for _, id := range slices.Sorted(maps.Keys(cs.scheds)) {
		other := cs.scheds[id]
		if other == active {
			continue
		}
		cs.wakeWalk(other)
		cs.setBytes(other, &other.cursor, nil)
		if cs.fits() {
			return
		}
	}
}

// fits reports whether the schedulers are within their bound, and either
// within their part of the pool of the caches of the node or the pool is
// within its limit. Schedulers within their part keep their members.
// Schedulers over their part while the pool is over its limit drop the
// members of whole Consumers for the rest of the term, which can take their
// bytes to zero.
func (cs *consumers) fits() bool {
	return cs.bytes <= cs.maxBytes && !cs.pool.OverPart(cs.bytes)
}

// resetSkip clears the pending-scan cursor of the tenant part of s when an
// event below the cursor (or any event when below is nil) may now be
// delivered: an entry released an ordering key of the tenant, or added an
// event below the cursor.
func (cs *consumers) resetSkip(s *consumerSched, part string, below []byte) {
	reset := func(skip []byte) bool {
		return len(skip) > 0 && (below == nil || bytes.Compare(below, skip) < 0)
	}
	if st := s.members[part]; st != nil && reset(st.skip) {
		cs.setSkip(s, st, nil)
	}
	if _, curPart, ok := pendingCursor(s.id, s.cursor); ok && curPart == part && reset(s.cursor) {
		cs.setBytes(s, &s.cursor, tenantStartCursor(s.id, part))
		cs.wakeWalk(s)
		cs.fit(s)
	}
}

// truncateCursor advances cursor past part when cursor was mid-scan inside
// part and part was deleted.
func (cs *consumers) truncateCursor(s *consumerSched, part string) {
	if _, curPart, ok := pendingCursor(s.id, s.cursor); ok && curPart == part {
		cs.setBytes(s, &s.cursor, tenantAfterCursor(s.id, part))
		cs.wakeWalk(s)
		cs.fit(s)
	}
}

// setLag records whether the tenant part of s has events that wait for a
// delivery, after a change of its state.
func (cs *consumers) setLag(s *consumerSched, part string, lag bool) {
	if s.overflow {
		if !lag {
			cs.resetSkip(s, part, nil)
		}
		return
	}
	st := cs.member(s, part, lag)
	if st == nil {
		return
	}
	st.lag = lag
	if !lag {
		cs.leave(s, st)
		return
	}
	if cs.fencedPart(part) {
		cs.park(s, st)
		return
	}
	cs.enter(s, st)
	cs.fit(s)
}

// applyFence takes the tenant of f out of the ring of s when the entry left
// it fenced, and puts it back when the entry removed its fence. An entry
// that set a new fence gave back the deliveries of the tenant, so the scan
// of the tenant starts again from its first event.
func (cs *consumers) applyFence(s *consumerSched, f *runFence) {
	st := s.members[f.part]
	if st == nil {
		return
	}
	if f.fenced {
		cs.setSkip(s, st, nil)
	}
	if !f.unfenced {
		cs.park(s, st)
		return
	}
	if st.lag {
		cs.enter(s, st)
		cs.fit(s)
	}
}

// addTimer holds the timer t of s, in place of a timer of the same event.
func (cs *consumers) addTimer(s *consumerSched, t *timer) {
	cs.removeTimer(s, t.id)
	s.timers[t.id] = t
	s.pending.Push(t)
}

// removeTimer lets go of the timer of the event id of s.
func (cs *consumers) removeTimer(s *consumerSched, id [16]byte) {
	t, ok := s.timers[id]
	if !ok {
		return
	}
	delete(s.timers, id)
	if t.index >= 0 {
		s.pending.Remove(t.index)
		return
	}
	s.expired = slices.DeleteFunc(s.expired, func(x *timer) bool { return x == t })
}

// removeTenantTimers lets go of the timers of the tenant part of s, limited
// to band when it holds a value.
func (cs *consumers) removeTenantTimers(s *consumerSched, part string, band opt.Val[consumerkey.ConsumerBand]) {
	wantBand, filterBand := band.Get()
	for _, id := range slices.SortedFunc(maps.Keys(s.timers), func(a, b [16]byte) int { return bytes.Compare(a[:], b[:]) }) {
		if t := s.timers[id]; t.part == part && (!filterBand || t.band == wantBand) {
			cs.removeTimer(s, id)
		}
	}
}

// classify moves the deliveries of s whose ack_wait passed at now out of
// pending to expired, and wakes the walk when it moved one.
func (cs *consumers) classify(s *consumerSched, now clock.Mono) {
	for {
		t, ok := s.pending.Peek()
		if !ok || now.Before(t.due) {
			return
		}
		s.pending.Pop()
		cs.wakeWalk(s)
		s.expired = append(s.expired, t)
	}
}

// nextDue returns the earliest deadline of the deliveries of s that did not
// expire, or false when it has none.
func (s *consumerSched) nextDue() (clock.Mono, bool) {
	t, ok := s.pending.Peek()
	if !ok {
		return clock.Mono{}, false
	}
	return t.due, true
}

// walkConsumer takes a step of the walk over the tenants of c, which loads
// its scheduler: it reads the counts of the tenants and the deadlines of
// their deliveries, by state in each band. The run applies the step after
// it ends, so More is true: the next run of the operation goes on with the
// walk, or with the operation on the loaded scheduler.
func (r *consumerDecider) walkConsumer(c *runConsumer) kvstage.Step[struct{}] {
	r.setMore(true)
	s := c.sched
	group := consumerkey.ConsumerStateGroupSpan(c.id)
	pos := s.walk
	if pos == nil {
		pos = group.Start
	}
	res := &walkResult{}
	for reads := 0; ; reads++ {
		if reads == walkReads {
			res.next = pos
			r.setMore(true)
			break
		}
		w := kvcache.NewWindow(keyspace.Span{Start: pos, End: group.End})
		r.kv.WantLoose(w.Span(), walkWindow)
		if _, ab, ok := r.kv.Load(w).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		entries := w.Peek(walkWindow)
		next, tenants, err := walkStep(c.id, entries, pos, !w.Complete() || len(entries) == walkWindow)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		var g kvstage.PreloadGather
		for _, wt := range tenants {
			obs := walkTenant{part: wt.part, lag: wt.stats.PendingCount() > 0}
			for _, b := range bands {
				delivering := wt.stats.Band(b).DeliveringCount
				if delivering == 0 {
					continue
				}
				span, err := consumerkey.ConsumerStateDueStateSpan(c.id, wt.tenant, b, consumerkey.StateDelivering)
				if err != nil {
					return kvstage.Fault[struct{}](err)
				}
				iw := kvcache.NewWindow(span)
				n := int(min(delivering, MaxShardInflight)) + 1
				r.kv.WantWindow(span, n)
				if _, ab, ok := kvstage.Gather(&g, r.kv.Load(iw)); !ok {
					if ab.IsFault() {
						return ab.Into[struct{}]()
					}
					continue
				}
				for _, e := range iw.Peek(n) {
					_, _, _, _, _, seq, err := consumerkey.DecodeConsumerStateDueKey(e.Key)
					if err != nil {
						return kvstage.Fault[struct{}](err)
					}
					u, err := consumerkey.DecodeConsumerUnsettled(e.Value)
					if err != nil {
						return kvstage.Fault[struct{}](fmt.Errorf("consumer %d: %w", c.id, err))
					}
					ackWait, hasAckWait := u.AckWaitMicros.Get()
					if !hasAckWait {
						return kvstage.Fault[struct{}](fmt.Errorf("consumer %d has a delivery with no ack_wait", c.id))
					}
					d, ok := ackWait.Duration()
					if !ok || d <= 0 {
						return kvstage.Fault[struct{}](fmt.Errorf("consumer %d has a delivery with invalid ack_wait %d", c.id, ackWait))
					}
					due := r.monoStart.Add(d)
					r.leaveMono(due)
					obs.timers = append(obs.timers, &timer{id: u.EventID, part: wt.part, band: b, due: due, seq: seq, index: -1})
				}
			}
			res.tenants = append(res.tenants, obs)
		}
		if _, ab, ok := g.Done().Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		if next == nil {
			res.done = true
			break
		}
		pos = next
	}
	c.delivery.walk = res
	return kvstage.Ready(struct{}{})
}

// applyConsumers applies what the run r did to the schedulers of the
// Consumers, after its entry or when it made none: the steps of the walks,
// the changes of the state of the tenants and of the deadlines, and the
// changes of the rings and cursors. Then it tells the source which Consumers
// can deliver more.
func (c *streamCache) applyConsumers(r *runCoord) {
	if r.con == nil {
		return
	}
	cs := &c.cons
	readySet := map[ids.ObjectID]bool{}
	for _, id := range slices.Sorted(maps.Keys(cs.scheds)) {
		if s := cs.scheds[id]; s.woken {
			s.woken = false
			readySet[id] = true
		}
	}
	for _, rc := range r.con.decider.consList {
		if rc.counts != (ConsumerCounts{}) {
			cs.metrics.ConsumerCounted(rc.id, rc.counts)
		}
		if testport.Enabled {
			for range rc.completedRecorded {
				testport.Scene(testport.CompletedEventRecorded)
			}
			for range rc.completedEvictedSize {
				testport.Scene(testport.CompletedEventEvictedSize)
			}
			for range rc.completedEvictedAge {
				testport.Scene(testport.CompletedEventEvictedAge)
			}
		}
		s, ok := cs.scheds[rc.id]
		if !ok {
			continue
		}
		if w := rc.delivery.walk; w != nil {
			for _, obs := range w.tenants {
				cs.removeTenantTimers(s, obs.part, opt.None[consumerkey.ConsumerBand]())
				for _, t := range obs.timers {
					cs.addTimer(s, t)
				}
				cs.setLag(s, obs.part, obs.lag)
			}
			cs.setBytes(s, &s.walk, w.next)
			if w.done {
				s.loaded = true
				cs.setBytes(s, &s.walk, nil)
				rc.delivery.notify = true
			}
			cs.fit(s)
		}
		for _, part := range slices.Sorted(maps.Keys(rc.changes.truncated)) {
			if st := cs.member(s, part, false); st != nil {
				st.lag = false
				cs.leave(s, st)
			}
			cs.truncateCursor(s, part)
		}
		for _, part := range slices.Sorted(maps.Keys(rc.changes.forgotten)) {
			cs.truncateCursor(s, part)
			cs.resetSkip(s, part, nil)
		}
		for _, part := range slices.Sorted(maps.Keys(rc.delivery.released)) {
			cs.resetSkip(s, part, nil)
		}
		for _, part := range slices.Sorted(maps.Keys(rc.delivery.inserted)) {
			cs.resetSkip(s, part, rc.delivery.inserted[part])
		}
		for _, op := range rc.changes.timers {
			op.apply(cs, s)
		}
		for _, part := range slices.Sorted(maps.Keys(rc.changes.touched)) {
			lag := false
			if t, ok := rc.byPart[part]; ok {
				lag = t.has && t.stats.PendingCount() > 0
			}
			cs.setLag(s, part, lag)
		}
		if p := rc.delivery.plan; p != nil {
			if cur, ok := p.cursor.Get(); ok {
				cs.setBytes(s, &s.cursor, cur)
			}
			if s.overflow {
				cs.setIdle(s, p.idle)
			} else {
				for _, part := range slices.Sorted(maps.Keys(rc.delivery.skips)) {
					if rc.delivery.released[part] || rc.changes.truncated[part] || rc.changes.forgotten[part] {
						continue
					}
					st := s.members[part]
					if st == nil || !st.lag {
						continue
					}
					skip := rc.delivery.skips[part]
					if ins, ok := rc.delivery.inserted[part]; ok && len(skip) > 0 && bytes.Compare(ins, skip) < 0 {
						skip = nil
					}
					cs.setSkip(s, st, skip)
				}
				for _, st := range p.parked {
					if s.members[st.part] == st && !p.unparked[st.part] {
						cs.park(s, st)
					}
				}
			}
			cs.fit(s)
		}
		if bf, ok := rc.backfill.Get(); ok {
			cs.setBytes(s, &s.backfill, bf.next)
			cs.fit(s)
		}
		if dw, ok := rc.dlq.walk.Get(); ok {
			cs.setBytes(s, &s.dlqWalk, dw.next)
			s.dlqWalkLimit = dw.limit
		}
		if rc.dlq.rewind != nil && s.dlqWalk != nil && bytes.Compare(rc.dlq.rewind, s.dlqWalk) < 0 {
			cs.setBytes(s, &s.dlqWalk, rc.dlq.rewind)
		}
		if rc.dlq.walk.IsSome() || rc.dlq.rewind != nil {
			cs.fit(s)
		}
		if f, ok := r.con.fenceState.change.Get(); ok && rc.def.TenantType == f.tenant.TypeID() {
			cs.applyFence(s, &f)
			if t, ok := rc.byPart[f.part]; ok && t.has && f.unfenced {
				rc.delivery.notify = true
			}
		}
		if rc.delivery.notify {
			cs.wakeWalk(s)
			readySet[rc.id] = true
		}
	}
	if len(readySet) > 0 && cs.ready != nil {
		cs.ready(slices.Sorted(maps.Keys(readySet)))
	}
}
