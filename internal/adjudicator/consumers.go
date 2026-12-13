package adjudicator

import (
	"bytes"
	"container/heap"
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"maps"
	"math"
	"reflect"
	"slices"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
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
	// delivery or waiting for a redelivery. Only a delivery of an event that
	// waits for its first delivery counts against it: a redelivery already
	// holds its place.
	MaxShardInflight = 10_000
	// walkWindow is the number of the keys of one read of the walk over the
	// tenants of a Consumer or of a Stream, and walkReads the most such reads
	// of one decision.
	walkWindow = 256
	walkReads  = 8
	// maxVisits is the most tenants that one decision of the deliveries
	// visits, and maxScan the most keys of the events that one decision of
	// the deliveries or of a backfill reads.
	maxVisits = 4096
	maxScan   = 4096
	// maxConsumerChanges is the most events that one ConsumerExpire or one
	// step of the drop of a Consumer changes.
	maxConsumerChanges = 1000
)

// faultExpiryHold is the clock fault of the test-only build that holds the
// end of the deliveries whose ack_wait passed: while it is on, no
// ConsumerExpire ends them, and a ConsumerDeliver of their Consumer neither
// ends them nor delivers. So a request that comes after a move of the clock
// past the deadline of a delivery comes before the end of the delivery.
const faultExpiryHold = "delivery_expiry_hold"

// expiryHeld reports whether faultExpiryHold is on.
func expiryHeld() bool { return testport.Enabled && testport.Fault(testport.Clock, faultExpiryHold) }

// The defects of the test-only build in the decisions of the Consumers:
//   - defectAckAfterExpiry: a settlement of a delivery whose ack_wait passed
//     still takes effect.
//   - defectCapBlocksRedelivery: a redelivery counts against
//     MaxShardInflight and max_inflight_per_tenant, as a first delivery
//     does.
//   - defectDropsExpired: a delivery whose ack_wait passed ends as an ACK
//     ends it.
//   - defectRedeliversAcked: an ACK makes its event wait for a redelivery
//     that is due at once.
//   - defectOutOfOrder: a first delivery of a tenant takes the newest event
//     that it can take among the events that one read of the scan holds.
//   - defectIgnoresOrderingKey: a first delivery takes an event whose
//     ordering key an event in process holds.
//   - defectIgnoresMaxInflight: a first delivery of an event of a tenant
//     does not check max_inflight_per_tenant.
//   - defectStarvesTenants: a decision of the deliveries goes on with the
//     tenant that it delivered to while the tenant can take a delivery, and
//     the next decision starts at the same tenant.
//   - defectIgnoresDLQMaxSize: the DLQ deletes no event for its
//     dead_letter_max_size.
//   - defectSeekKeepsReceipts: a SEEK forgets only the events of its tenant
//     that wait for a delivery: the events in process keep their state, and
//     the tenant keeps the epoch that their receipts name.
//   - defectSeekRequeuesDLQ: a SEEK gives the events in the DLQ again.
//   - defectRedriveKeepsCount: a REDRIVE moves an event back with the
//     redrive_count that it had in the DLQ.
const (
	defectAckAfterExpiry      = "ack_after_expiry"
	defectCapBlocksRedelivery = "cap_blocks_redelivery"
	defectDropsExpired        = "consumer_drops_expired_delivery"
	defectRedeliversAcked     = "consumer_redelivers_acked_event"
	defectOutOfOrder          = "consumer_delivers_out_of_order"
	defectIgnoresOrderingKey  = "consumer_ignores_ordering_key"
	defectIgnoresMaxInflight  = "consumer_ignores_max_inflight"
	defectStarvesTenants      = "consumer_starves_other_tenants"
	defectIgnoresDLQMaxSize   = "consumer_ignores_dlq_max_size"
	defectSeekKeepsReceipts   = "seek_accepts_stale_receipt"
	defectSeekRequeuesDLQ     = "seek_requeues_dlq_events"
	defectRedriveKeepsCount   = "redrive_keeps_redrive_count"
)

// consumerDefect reports whether the defect name of the test-only build is
// on.
func consumerDefect(name string) bool { return testport.Enabled && testport.Defect(name) }

// ConsumerStart is where a Consumer of a 'LIMITS' Stream starts to take the
// events.
type ConsumerStart uint8

// The places where a Consumer starts.
const (
	// ConsumerStartLatest takes the events that become visible after the
	// Consumer is on the shard.
	ConsumerStartLatest ConsumerStart = iota + 1
	// ConsumerStartEarliest takes every event that the Stream keeps. A
	// Consumer of a 'WORKQUEUE' Stream starts there.
	ConsumerStartEarliest
	// ConsumerStartTime takes the events whose visible_at is at
	// Consumer.StartAtMicros or after it.
	ConsumerStartTime
)

// Consumer is a Consumer as the Adjudicator decides its deliveries: its
// Stream, where it starts, and its settings. A setting that the Consumer
// does not have has its Has field false.
type Consumer struct {
	ID     uint64
	Stream logentry.StreamID
	Start  ConsumerStart
	// StartAtMicros is the time of ConsumerStartTime, in microseconds since
	// the Unix epoch.
	StartAtMicros        int64
	MaxInflightPerTenant uint64
	AckWaitMicros        int64
	MaxDeliver           uint64
	RetryDelayMinMicros  int64
	RetryDelayMaxMicros  int64
	HasDeadLetterMaxAge  bool
	DeadLetterMaxAge     int64
	HasDeadLetterMaxSize bool
	DeadLetterMaxSize    uint64
}

// ConsumerSet is the Consumers of the Streams of the shard, as one catalog
// version has them. Its methods are safe for concurrent use, and give the
// same answers for the whole life of the set.
type ConsumerSet interface {
	// Catalog returns the catalog version of the set.
	Catalog() logentry.LSN
	// Stream returns whether the Stream id has the retention 'WORKQUEUE',
	// and its Consumers in increasing order of their IDs. found is false
	// when the catalog has no such Stream.
	Stream(id logentry.StreamID) (workQueue bool, consumers []uint64, found bool)
	// Consumer returns the Consumer id. found is false when the catalog has
	// no such Consumer.
	Consumer(id uint64) (c Consumer, found bool)
	// Match returns the Consumers of the Stream stream whose filter matches
	// the TYPE typ, in increasing order of their IDs.
	Match(stream logentry.StreamID, typ string) []uint64
}

// noConsumers is the set of a shard with no source of Consumers.
type noConsumers struct{ catalog logentry.LSN }

func (n noConsumers) Catalog() logentry.LSN { return n.catalog }
func (noConsumers) Stream(logentry.StreamID) (bool, []uint64, bool) {
	return false, nil, false
}
func (noConsumers) Consumer(uint64) (Consumer, bool)         { return Consumer{}, false }
func (noConsumers) Match(logentry.StreamID, string) []uint64 { return nil }

// ConsumerSource returns the ConsumerSet of the catalog version catalog. It
// waits until the state of the shard has that catalog version.
type ConsumerSource func(ctx context.Context, catalog logentry.LSN) (ConsumerSet, error)

// consumerSched is what the Adjudicator holds in memory to decide the
// deliveries of one Consumer: its turn cursor, its active tenants while they
// fit in the shard memory budget, and the deadlines of the events in delivery
// or waiting for a redelivery.
//
// While !overflow, members holds each tenant with events that wait for a
// delivery or with a due redelivery, and ring holds the unparked members in
// the order of their tenant parts. A decision parks a member that has nothing
// to deliver now, and an entry or a due retry timer puts it back in the ring.
//
// When the scheduler memory budget cannot hold the members, overflow becomes
// true, all members and ring nodes are dropped, and decisions walk the
// tenants in KV from cursor in the same key order. Every member, scan cursor,
// and walk cursor is accounted in bytes within consumers.maxBytes. The timers
// are bounded by MaxShardInflight per Consumer, so the scheduler always holds
// them once loaded.
type consumerSched struct {
	id uint64
	// loaded is true when the loader walk ended. walk is the next key of
	// that walk while !loaded.
	loaded bool
	walk   []byte
	// overflow is true when members are dropped and decisions walk KV.
	// cursor is the next position on the key circle in both modes, and in
	// walking mode also holds a 0x02 pending key when a scan stopped at
	// maxScan inside a tenant.
	overflow bool
	cursor   []byte
	// idle is where an unbroken run of zero-delivery walks began,
	// idleWrapped whether those walks wrapped past the end of the keys, and
	// woken whether a catalog change made the Consumer able to deliver more.
	idle        []byte
	idleWrapped bool
	woken       bool
	members     map[string]*schedTenant
	ring        ringTree
	// timers holds each event in delivery or waiting for a redelivery.
	// pending holds the timers whose deadline is after the last classified
	// time, expired holds the deliveries whose ack_wait passed, and due
	// holds the retry timers whose deadline passed, ordered by tenant part,
	// visible_at, seq, and event ID.
	timers  map[[16]byte]*timer
	pending timerHeap
	expired []*timer
	due     []*timer
	bytes   int64
	// backfill is the next key of the walk of the backfill over the
	// tenants of the Stream, or nil before it began.
	backfill []byte
	// dropping is true while the drop of the Consumer returns its events.
	dropping bool
}

// schedTenant is an active tenant held in memory while !consumerSched.overflow.
type schedTenant struct {
	part string
	// skip is the cursor of the scan for the oldest event that a delivery
	// can take, or nil: every pending event of the tenant whose key is
	// below skip has an ordering key that an event in process holds.
	skip   []byte
	due    int
	lag    bool
	parked bool
	inRing bool
}

const (
	ringOrder    = 32
	ringMaxItems = ringOrder - 1
	ringMinItems = ringOrder/2 - 1
)

// ringNode is one B-Tree node of a ringTree, ordered by schedTenant.part.
type ringNode struct {
	items    [ringMaxItems]*schedTenant
	children [ringOrder]*ringNode
	n        int
	leaf     bool
}

// ringTree is a deterministic B-Tree of unparked active tenants ordered by
// their encoded tenant part, matching KV key order.
type ringTree struct {
	root  *ringNode
	count int
	nodes int
}

func cmpRingItem(st *schedTenant, part string) int {
	switch {
	case st.part < part:
		return -1
	case st.part > part:
		return 1
	default:
		return 0
	}
}

func (t *ringTree) insert(st *schedTenant) {
	if st.inRing {
		return
	}
	st.inRing = true
	if t.root == nil {
		n := &ringNode{leaf: true, n: 1}
		n.items[0] = st
		t.root = n
		t.nodes = 1
		t.count = 1
		return
	}
	if t.root.n == ringMaxItems {
		old := t.root
		root := &ringNode{leaf: false}
		root.children[0] = old
		t.nodes++
		t.splitChild(root, 0)
		t.root = root
	}
	t.insertNonFull(t.root, st)
	t.count++
}

func (t *ringTree) splitChild(parent *ringNode, i int) {
	full := parent.children[i]
	right := &ringNode{leaf: full.leaf, n: ringMinItems}
	t.nodes++
	mid := full.items[ringMinItems]
	copy(right.items[:ringMinItems], full.items[ringMinItems+1:ringMaxItems])
	clear(full.items[ringMinItems:ringMaxItems])
	if !full.leaf {
		copy(right.children[:ringMinItems+1], full.children[ringMinItems+1:ringOrder])
		clear(full.children[ringMinItems+1 : ringOrder])
	}
	full.n = ringMinItems
	copy(parent.items[i+1:parent.n+1], parent.items[i:parent.n])
	parent.items[i] = mid
	copy(parent.children[i+2:parent.n+2], parent.children[i+1:parent.n+1])
	parent.children[i+1] = right
	parent.n++
}

func (t *ringTree) insertNonFull(x *ringNode, st *schedTenant) {
	i, _ := slices.BinarySearchFunc(x.items[:x.n], st.part, cmpRingItem)
	if x.leaf {
		copy(x.items[i+1:x.n+1], x.items[i:x.n])
		x.items[i] = st
		x.n++
		return
	}
	if x.children[i].n == ringMaxItems {
		t.splitChild(x, i)
		if st.part > x.items[i].part {
			i++
		}
	}
	t.insertNonFull(x.children[i], st)
}

func (t *ringTree) remove(st *schedTenant) {
	if !st.inRing || t.root == nil {
		return
	}
	st.inRing = false
	t.deleteFrom(t.root, st.part)
	t.count--
	if t.root.n == 0 {
		t.nodes--
		if t.root.leaf {
			t.root = nil
		} else {
			t.root = t.root.children[0]
		}
	}
}

func (t *ringTree) deleteFrom(x *ringNode, part string) {
	i, found := slices.BinarySearchFunc(x.items[:x.n], part, cmpRingItem)
	if found {
		if x.leaf {
			copy(x.items[i:x.n-1], x.items[i+1:x.n])
			x.items[x.n-1] = nil
			x.n--
			return
		}
		if x.children[i].n > ringMinItems {
			pred := ringRightmost(x.children[i])
			x.items[i] = pred
			t.deleteFrom(x.children[i], pred.part)
			return
		}
		if x.children[i+1].n > ringMinItems {
			succ := ringLeftmost(x.children[i+1])
			x.items[i] = succ
			t.deleteFrom(x.children[i+1], succ.part)
			return
		}
		t.mergeChildren(x, i)
		t.deleteFrom(x.children[i], part)
		return
	}
	if x.leaf {
		return
	}
	if x.children[i].n == ringMinItems {
		switch {
		case i > 0 && x.children[i-1].n > ringMinItems:
			ringBorrowPrev(x, i)
		case i < x.n && x.children[i+1].n > ringMinItems:
			ringBorrowNext(x, i)
		default:
			if i == x.n {
				i--
			}
			t.mergeChildren(x, i)
		}
	}
	t.deleteFrom(x.children[i], part)
}

func ringLeftmost(x *ringNode) *schedTenant {
	for !x.leaf {
		x = x.children[0]
	}
	return x.items[0]
}

func ringRightmost(x *ringNode) *schedTenant {
	for !x.leaf {
		x = x.children[x.n]
	}
	return x.items[x.n-1]
}

func ringBorrowPrev(x *ringNode, i int) {
	child, left := x.children[i], x.children[i-1]
	copy(child.items[1:child.n+1], child.items[:child.n])
	child.items[0] = x.items[i-1]
	if !child.leaf {
		copy(child.children[1:child.n+2], child.children[:child.n+1])
		child.children[0] = left.children[left.n]
		left.children[left.n] = nil
	}
	x.items[i-1] = left.items[left.n-1]
	left.items[left.n-1] = nil
	left.n--
	child.n++
}

func ringBorrowNext(x *ringNode, i int) {
	child, right := x.children[i], x.children[i+1]
	child.items[child.n] = x.items[i]
	if !child.leaf {
		child.children[child.n+1] = right.children[0]
		copy(right.children[:right.n], right.children[1:right.n+1])
		right.children[right.n] = nil
	}
	x.items[i] = right.items[0]
	copy(right.items[:right.n-1], right.items[1:right.n])
	right.items[right.n-1] = nil
	right.n--
	child.n++
}

func (t *ringTree) mergeChildren(x *ringNode, i int) {
	left, right := x.children[i], x.children[i+1]
	left.items[ringMinItems] = x.items[i]
	copy(left.items[ringMinItems+1:ringMaxItems], right.items[:ringMinItems])
	if !left.leaf {
		copy(left.children[ringMinItems+1:ringOrder], right.children[:ringMinItems+1])
	}
	left.n = ringMaxItems
	copy(x.items[i:x.n-1], x.items[i+1:x.n])
	x.items[x.n-1] = nil
	copy(x.children[i+1:x.n], x.children[i+2:x.n+1])
	x.children[x.n] = nil
	x.n--
	t.nodes--
}

// collectFrom returns up to limit members of t in cyclic order starting at
// the first member with part >= turn, wrapping around to members < turn.
func (t *ringTree) collectFrom(turn string, limit int) []*schedTenant {
	if t.root == nil || limit <= 0 {
		return nil
	}
	out := make([]*schedTenant, 0, min(t.count, limit))
	ringAscendGe(t.root, turn, limit, &out)
	if len(out) < limit && turn != "" {
		ringAscendLt(t.root, turn, limit, &out)
	}
	return out
}

func ringAscendGe(x *ringNode, turn string, limit int, out *[]*schedTenant) {
	i, found := slices.BinarySearchFunc(x.items[:x.n], turn, cmpRingItem)
	if !found && !x.leaf {
		ringAscendGe(x.children[i], turn, limit, out)
	}
	for j := i; j < x.n && len(*out) < limit; j++ {
		*out = append(*out, x.items[j])
		if !x.leaf && len(*out) < limit {
			ringAscendAll(x.children[j+1], limit, out)
		}
	}
}

func ringAscendAll(x *ringNode, limit int, out *[]*schedTenant) {
	for j := 0; j < x.n && len(*out) < limit; j++ {
		if !x.leaf {
			ringAscendAll(x.children[j], limit, out)
			if len(*out) >= limit {
				return
			}
		}
		*out = append(*out, x.items[j])
	}
	if !x.leaf && len(*out) < limit {
		ringAscendAll(x.children[x.n], limit, out)
	}
}

func ringAscendLt(x *ringNode, turn string, limit int, out *[]*schedTenant) {
	for j := 0; j < x.n && len(*out) < limit; j++ {
		if !x.leaf {
			ringAscendLt(x.children[j], turn, limit, out)
			if len(*out) >= limit {
				return
			}
		}
		if x.items[j].part >= turn {
			return
		}
		*out = append(*out, x.items[j])
	}
	if !x.leaf && len(*out) < limit {
		ringAscendLt(x.children[x.n], turn, limit, out)
	}
}

// timer is the deadline of an event in delivery or waiting for a
// redelivery.
type timer struct {
	id        [16]byte
	part      string
	due       int64
	visibleAt int64
	seq       uint64
	retry     bool
	index     int
}

// timerHeap orders the timers by their deadlines, then by seq and event ID.
type timerHeap []*timer

func (h timerHeap) Len() int { return len(h) }
func (h timerHeap) Less(i, j int) bool {
	return timerBefore(h[i], h[j])
}
func (h timerHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index, h[j].index = i, j
}
func (h *timerHeap) Push(x any) {
	t := x.(*timer)
	t.index = len(*h)
	*h = append(*h, t)
}
func (h *timerHeap) Pop() any {
	old := *h
	t := old[len(old)-1]
	old[len(old)-1] = nil
	*h = old[:len(old)-1]
	t.index = -1
	return t
}

func timerBefore(a, b *timer) bool {
	if a.due != b.due {
		return a.due < b.due
	}
	if a.seq != b.seq {
		return a.seq < b.seq
	}
	return bytes.Compare(a.id[:], b.id[:]) < 0
}

// dueTimerOrder orders due retry timers by tenant part, then by visible_at,
// seq, and event ID.
func dueTimerOrder(a, b *timer) int {
	if a.part != b.part {
		if a.part < b.part {
			return -1
		}
		return 1
	}
	if a.visibleAt != b.visibleAt {
		if a.visibleAt < b.visibleAt {
			return -1
		}
		return 1
	}
	if a.seq != b.seq {
		if a.seq < b.seq {
			return -1
		}
		return 1
	}
	return bytes.Compare(a.id[:], b.id[:])
}

var (
	sizeOfSchedTenant = int64(reflect.TypeFor[schedTenant]().Size() + 2*reflect.TypeFor[string]().Size())
	sizeOfRingNode    = int64(reflect.TypeFor[ringNode]().Size())
)

const noTenantPart = "\xff\xfe"

// tenantStartCursor returns the key at the start of the state of the tenant
// part of the Consumer id (its 0x01 stats key).
func tenantStartCursor(id uint64, part string) []byte {
	start := keyspace.ConsumerStateGroupSpan(id).Start
	out := make([]byte, 0, len(start)+len(part)+1)
	return append(append(append(out, start...), part...), 0x01)
}

// tenantAfterCursor returns the first key after every key of the tenant part
// of the Consumer id, still within ConsumerStateGroupSpan(id).
func tenantAfterCursor(id uint64, part string) []byte {
	if part == noTenantPart {
		return keyspace.ConsumerShardTailSpan(id).End
	}
	start := keyspace.ConsumerStateGroupSpan(id).Start
	out := make([]byte, 0, len(start)+len(part)+1)
	return append(append(append(out, start...), part...), keyspace.ConsumerTenantEndMark)
}

// ringTurn returns the lower bound on schedTenant.part for the next turn of
// ring mode given cursor.
func ringTurn(id uint64, cursor []byte) string {
	if len(cursor) == 0 {
		return ""
	}
	cid, tenant, rest, err := keyspace.DecodeConsumerStatePrefix(cursor)
	if err != nil || cid != id {
		return ""
	}
	part, err := keyspace.EncodeStreamTenantPart(tenant)
	if err != nil {
		return ""
	}
	if len(rest) > 0 && rest[0] >= keyspace.ConsumerTenantEndMark {
		return string(part) + "\x00"
	}
	return string(part)
}

// pendingCursor reports whether cursor is a 0x02 pending-scan cursor of a
// tenant of the Consumer id, and returns that tenant and its encoded part.
func pendingCursor(id uint64, cursor []byte) (tenant keyspace.Tenant, part string, ok bool) {
	if len(cursor) == 0 {
		return keyspace.Tenant{}, "", false
	}
	cid, tn, rest, err := keyspace.DecodeConsumerStatePrefix(cursor)
	if err != nil || cid != id || len(rest) == 0 || rest[0] != 0x02 {
		return keyspace.Tenant{}, "", false
	}
	p, err := keyspace.EncodeStreamTenantPart(tn)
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
	ready  func([]uint64)
	set    ConsumerSet
	scheds map[uint64]*consumerSched
	// bytes is the memory of all the schedulers (their members, ring
	// nodes, and cursors), and maxBytes its hard bound.
	bytes            int64
	maxBytes         int64
	maxShardInflight uint64
	maxVisits        int
	// metrics counts what the entries did to the events of the Consumers.
	metrics Metrics
}

func newConsumers(source ConsumerSource, ready func([]uint64), catalog logentry.LSN) consumers {
	c := consumers{
		source:           source,
		ready:            ready,
		scheds:           map[uint64]*consumerSched{},
		maxBytes:         testport.Threshold(int64(maxSchedBytes), int64(smallSchedBytes)),
		maxShardInflight: MaxShardInflight,
		maxVisits:        maxVisits,
	}
	if source == nil {
		c.set = noConsumers{catalog: catalog}
	}
	return c
}

// sched returns the scheduler of the Consumer id.
func (cs *consumers) sched(id uint64) *consumerSched {
	s, ok := cs.scheds[id]
	if !ok {
		s = &consumerSched{id: id, members: map[string]*schedTenant{}, timers: map[[16]byte]*timer{}}
		cs.scheds[id] = s
	}
	return s
}

// adopt takes set, and lets go of the schedulers of the Consumers that it
// does not have. A Consumer whose max_inflight_per_tenant changed puts its
// parked tenants back in the ring and wakes any idle walk.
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
		if prev, ok := old.Consumer(id); ok && prev.MaxInflightPerTenant != c.MaxInflightPerTenant {
			s := cs.scheds[id]
			cs.unparkAll(s)
			cs.wakeWalk(s)
			if c.MaxInflightPerTenant > prev.MaxInflightPerTenant {
				s.woken = true
			}
		}
	}
}

// forget lets go of the scheduler of the Consumer id.
func (cs *consumers) forget(id uint64) {
	if s, ok := cs.scheds[id]; ok {
		cs.bytes -= s.bytes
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
	s.bytes += n
	cs.bytes += n
}

func (cs *consumers) setIdle(s *consumerSched, idle []byte, wrapped bool) {
	cs.setBytes(s, &s.idle, idle)
	s.idleWrapped = wrapped && len(idle) > 0
}

func (cs *consumers) wakeWalk(s *consumerSched) {
	cs.setIdle(s, nil, false)
}

func (cs *consumers) syncRingBytes(s *consumerSched, beforeNodes int) {
	delta := int64(s.ring.nodes-beforeNodes) * sizeOfRingNode
	s.bytes += delta
	cs.bytes += delta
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
	n := sizeOfSchedTenant + int64(len(part))
	s.bytes += n
	cs.bytes += n
	return st
}

// leave removes the member st of s when it has no pending events and no due
// redelivery.
func (cs *consumers) leave(s *consumerSched, st *schedTenant) {
	if st.lag || st.due > 0 {
		return
	}
	cs.setSkip(s, st, nil)
	if st.inRing {
		before := s.ring.nodes
		s.ring.remove(st)
		cs.syncRingBytes(s, before)
	}
	delete(s.members, st.part)
	n := sizeOfSchedTenant + int64(len(st.part))
	s.bytes -= n
	cs.bytes -= n
}

// enter puts the member st of s in the key-ordered ring, unless it is there
// already.
func (cs *consumers) enter(s *consumerSched, st *schedTenant) {
	st.parked = false
	if !st.inRing {
		before := s.ring.nodes
		s.ring.insert(st)
		cs.syncRingBytes(s, before)
	}
}

// park takes the member st of s out of the ring.
func (cs *consumers) park(s *consumerSched, st *schedTenant) {
	if st.inRing {
		before := s.ring.nodes
		s.ring.remove(st)
		cs.syncRingBytes(s, before)
	}
	st.parked = true
}

func (cs *consumers) unparkAll(s *consumerSched) {
	for _, part := range slices.Sorted(maps.Keys(s.members)) {
		if st := s.members[part]; st.parked {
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
		if cid, tn, rest, err := keyspace.DecodeConsumerStatePrefix(s.cursor); err == nil && cid == s.id && len(rest) > 0 && rest[0] == 0x01 {
			if p, err := keyspace.EncodeStreamTenantPart(tn); err == nil {
				if st := s.members[string(p)]; st != nil && len(st.skip) > 0 {
					cs.setBytes(s, &s.cursor, st.skip)
				}
			}
		}
	}
	s.overflow = true
	for _, part := range slices.Sorted(maps.Keys(s.members)) {
		st := s.members[part]
		st.lag, st.due = false, 0
		cs.leave(s, st)
	}
}

// setSkip sets the pending-scan cursor of the member st of s.
func (cs *consumers) setSkip(s *consumerSched, st *schedTenant, skip []byte) {
	cs.setBytes(s, &st.skip, skip)
}

// fit enforces the hard memory bound cs.bytes <= cs.maxBytes by dropping
// cached members (first on active, then on other Consumers in ID order) and,
// if needed, idle walk cursors on other Consumers.
func (cs *consumers) fit(active *consumerSched) {
	if cs.bytes <= cs.maxBytes {
		return
	}
	if active != nil && !active.overflow && len(active.members) > 0 {
		cs.overflowed(active)
		if cs.bytes <= cs.maxBytes {
			return
		}
	}
	for _, id := range slices.Sorted(maps.Keys(cs.scheds)) {
		other := cs.scheds[id]
		if !other.overflow && len(other.members) > 0 {
			cs.overflowed(other)
			if cs.bytes <= cs.maxBytes {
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
		if cs.bytes <= cs.maxBytes {
			return
		}
	}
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
		cs.setSkip(s, st, nil)
		if st.due == 0 {
			cs.leave(s, st)
			return
		}
	}
	cs.enter(s, st)
	cs.fit(s)
}

// addTimer holds the timer t of s, in place of a timer of the same event.
func (cs *consumers) addTimer(s *consumerSched, t *timer) {
	cs.removeTimer(s, t.id)
	s.timers[t.id] = t
	heap.Push(&s.pending, t)
}

// removeTimer lets go of the timer of the event id of s.
func (cs *consumers) removeTimer(s *consumerSched, id [16]byte) {
	t, ok := s.timers[id]
	if !ok {
		return
	}
	delete(s.timers, id)
	switch {
	case t.index >= 0:
		heap.Remove(&s.pending, t.index)
	case t.retry:
		if i, found := slices.BinarySearchFunc(s.due, t, dueTimerOrder); found {
			s.due = slices.Delete(s.due, i, i+1)
		}
		if st := s.members[t.part]; st != nil && st.due > 0 {
			st.due--
			cs.leave(s, st)
		}
	default:
		s.expired = slices.DeleteFunc(s.expired, func(x *timer) bool { return x == t })
	}
}

// removeTenantTimers lets go of the timers of the tenant part of s.
func (cs *consumers) removeTenantTimers(s *consumerSched, part string) {
	for _, id := range slices.SortedFunc(maps.Keys(s.timers), func(a, b [16]byte) int { return bytes.Compare(a[:], b[:]) }) {
		if s.timers[id].part == part {
			cs.removeTimer(s, id)
		}
	}
}

// classify moves the timers of s that are due at now out of pending: a due
// redelivery wakes the walk (and enters the ring while !overflow), and an
// expired delivery moves to expired and wakes the walk. dueRetry is true when
// at least one retry timer became due.
func (cs *consumers) classify(s *consumerSched, now int64) (dueRetry bool) {
	for s.pending.Len() > 0 && s.pending[0].due <= now {
		t := heap.Pop(&s.pending).(*timer)
		cs.wakeWalk(s)
		if !t.retry {
			s.expired = append(s.expired, t)
			continue
		}
		dueRetry = true
		i, _ := slices.BinarySearchFunc(s.due, t, dueTimerOrder)
		s.due = slices.Insert(s.due, i, t)
		if !s.overflow {
			st := cs.member(s, t.part, true)
			st.due++
			cs.enter(s, st)
			cs.fit(s)
		}
	}
	return dueRetry
}

// nextDue returns the earliest deadline of the timers of s that are not due,
// or false when it has none.
func (s *consumerSched) nextDue() (int64, bool) {
	if s.pending.Len() == 0 {
		return 0, false
	}
	return s.pending[0].due, true
}

// ConsumerState is what the Adjudicator knows in memory of the deliveries
// of a Consumer on the shard.
type ConsumerState struct {
	// Loaded is true when the Adjudicator holds the deadlines of all the
	// events of the Consumer in delivery or waiting for a redelivery.
	Loaded bool
	// Due is true when a redelivery is due or a delivery expired, and
	// NextDue is the earliest deadline after the current leader time, when
	// HasNextDue is true, in microseconds since the Unix epoch.
	Due        bool
	HasNextDue bool
	NextDue    int64
}

// ConsumerState returns what the Adjudicator knows of the deliveries of the
// Consumer id at the leader time now.
func (a *Adjudicator) ConsumerState(ctx context.Context, id uint64) (ConsumerState, error) {
	if err := a.lock(ctx); err != nil {
		return ConsumerState{}, err
	}
	defer a.unlock()
	cs := &a.streams.cons
	s, ok := cs.scheds[id]
	if !ok {
		return ConsumerState{}, nil
	}
	now := a.clock.Now().UnixMicro()
	cs.classify(s, now)
	st := ConsumerState{Loaded: s.loaded, Due: len(s.expired) > 0 || len(s.due) > 0}
	st.NextDue, st.HasNextDue = s.nextDue()
	return st, nil
}

// runConsumer is the state of a Consumer as a run changes it.
type runConsumer struct {
	id        uint64
	def       Consumer
	s         *runStream
	workQueue bool
	sched     *consumerSched
	meta      keyspace.ConsumerShardMeta
	metaHas   bool
	tenants   []*runCTenant
	byPart    map[string]*runCTenant
	dlqAge    *runWindow
	// touched holds the tenants whose state the run changed, truncated the
	// tenants whose state it deleted, and timers the changes of the
	// deadlines of the events, in order.
	touched   map[string]bool
	truncated map[string]bool
	timers    []timerOp
	// notify is true when the Consumer can deliver more after the run, and
	// usedDue holds the due retry timers that a delivery decision already
	// consumed in the current run.
	notify  bool
	usedDue map[[16]byte]bool
	// skips holds the cursors of the scans that a ring-mode decision moved,
	// released the tenants whose ordering keys the run released, and
	// inserted the lowest key of an event that the run made wait for a
	// delivery, for each tenant.
	skips    map[string][]byte
	released map[string]bool
	inserted map[string][]byte
	// plan is the change of the scheduler of a decision of the deliveries,
	// walk what a step of the loader walk over the tenants read, and
	// backfill the next key of the walk of the backfill.
	plan       *ringPlan
	walk       *walkResult
	backfill   []byte
	backfilled bool
	// counts is what the run did to the events of the Consumer, which the
	// metrics count once the entry of the run is appended.
	counts ConsumerCounts
}

// runCTenant is the state of a Consumer for one tenant as a run changes it.
type runCTenant struct {
	tenant   keyspace.Tenant
	part     []byte
	keys     keyspace.ConsumerTenantKeys
	statsKey []byte
	stats    keyspace.ConsumerTenantStats
	has      bool
	// windows are the ranges of the state of the tenant, by windowKind. A
	// decision reads few of them for most tenants that it touches, so each
	// is made when the run first uses it (window), and nil before.
	windows [numWindowKinds]*runWindow
	// scan is the window of the events that wait for a delivery from the
	// cursor of the scan of the tenant, when the window of the oldest does
	// not hold it.
	scan *runWindow
}

// timerOp is a change of the deadline of an event: its new timer, or its
// removal when t is nil.
type timerOp struct {
	id [16]byte
	t  *timer
}

// ringPlan is what a decision of the deliveries did to the scheduler: the
// new turn cursor, the members to park in ring mode, and the idle-round
// origin in walking mode.
type ringPlan struct {
	parked      []*schedTenant
	unparked    map[string]bool
	cursor      []byte
	hasCursor   bool
	idle        []byte
	idleWrapped bool
}

// walkResult is what a step of the walk over the tenants of a Consumer
// read: the members and the timers of the tenants that it passed, the next
// key of the walk, and whether it ended.
type walkResult struct {
	tenants []walkTenant
	next    []byte
	done    bool
}

type walkTenant struct {
	part   string
	lag    bool
	timers []*timer
}

// consumerOf returns the Consumer id of the Stream stream in the run, with
// its state on the shard. It returns nil when the set has no such Consumer.
// ok is false when the run does not have what it needs.
func (r *streamRun) consumerOf(id uint64, stream logentry.StreamID) (c *runConsumer, ok bool) {
	if c, found := r.cons[id]; found {
		return c, true
	}
	def, found := r.set.Consumer(id)
	if !found || def.Stream != stream {
		return nil, true
	}
	workQueue, _, found := r.set.Stream(stream)
	if !found {
		return nil, true
	}
	v, found, ok := r.lookup(keyspace.ConsumerShardMetaKey(id))
	if !ok {
		return nil, false
	}
	c = &runConsumer{
		id: id, def: def, s: r.stream(stream), workQueue: workQueue, sched: r.c.cons.sched(id),
		byPart: map[string]*runCTenant{}, dlqAge: newRunWindow(keyspace.ConsumerDLQAgeSpan(id)),
		touched: map[string]bool{}, truncated: map[string]bool{},
		skips: map[string][]byte{}, released: map[string]bool{}, inserted: map[string][]byte{},
	}
	if found {
		m, err := keyspace.DecodeConsumerShardMeta(v)
		if err != nil {
			r.err = fmt.Errorf("consumer %d: %w", id, err)
			return nil, false
		}
		c.meta, c.metaHas = m, true
	}
	r.cons[id] = c
	r.consList = append(r.consList, c)
	return c, true
}

// ctenant returns the state of c for the tenant, with its counts. ok is
// false when the run does not have them.
func (r *streamRun) ctenant(c *runConsumer, tenant keyspace.Tenant) (*runCTenant, bool) {
	part, err := keyspace.EncodeStreamTenantPart(tenant)
	if err != nil {
		r.err = err
		return nil, false
	}
	if t, found := c.byPart[string(part)]; found {
		return t, true
	}
	keys, err := keyspace.NewConsumerTenantKeys(c.id, tenant)
	if err != nil {
		r.err = err
		return nil, false
	}
	t := &runCTenant{tenant: tenant, part: part, keys: keys, statsKey: keys.StatsKey()}
	v, found, ok := r.lookup(t.statsKey)
	if !ok {
		return nil, false
	}
	if found {
		st, err := keyspace.DecodeConsumerTenantStats(v)
		if err != nil {
			r.err = fmt.Errorf("consumer %d: %w", c.id, err)
			return nil, false
		}
		t.stats, t.has = st, true
	}
	c.byPart[string(part)] = t
	c.tenants = append(c.tenants, t)
	return t, true
}

// windowKind names a range of the state of a Consumer for a tenant.
type windowKind uint8

const (
	pendingWindow windowKind = iota
	inflightWindow
	timersWindow
	dlqWindow
	// dlqHeldWindow and redriveHeldWindow are the positions that the events
	// in the DLQ and the events that came back from it hold.
	dlqHeldWindow
	redriveHeldWindow
)

// numWindowKinds is the number of the kinds of windowKind.
const numWindowKinds = int(redriveHeldWindow) + 1

// window returns the range k of t, and makes it when the run did not use
// it before.
func (t *runCTenant) window(k windowKind) *runWindow {
	if w := t.windows[k]; w != nil {
		return w
	}
	var span keyspace.Span
	switch k {
	case pendingWindow:
		span = t.keys.PendingSpan()
	case inflightWindow:
		span = t.keys.InflightSpan()
	case timersWindow:
		span = t.keys.TimerSpan()
	case dlqWindow:
		span = t.keys.DLQSpan()
	case dlqHeldWindow:
		span = t.keys.DLQPosSpan()
	case redriveHeldWindow:
		span = t.keys.RedrivePosSpan()
	}
	w := newRunWindow(span)
	t.windows[k] = w
	return w
}

func (t *runCTenant) pending() *runWindow     { return t.window(pendingWindow) }
func (t *runCTenant) inflight() *runWindow    { return t.window(inflightWindow) }
func (t *runCTenant) timers() *runWindow      { return t.window(timersWindow) }
func (t *runCTenant) dlq() *runWindow         { return t.window(dlqWindow) }
func (t *runCTenant) dlqHeld() *runWindow     { return t.window(dlqHeldWindow) }
func (t *runCTenant) redriveHeld() *runWindow { return t.window(redriveHeldWindow) }

// cput and cdel write and delete a key of the state of a Consumer. Each is a
// write of the entry that conflicts with a reader of the key.
func (r *streamRun) cput(key, value []byte) {
	r.put(nil, key, value, false)
	r.writes = append(r.writes, commitrequest.Point(key))
}

func (r *streamRun) cdel(key []byte) {
	r.del(nil, key)
	r.writes = append(r.writes, commitrequest.Point(key))
}

// putMeta writes the state of c on the shard.
func (r *streamRun) putMeta(c *runConsumer) {
	c.metaHas = true
	r.cput(keyspace.ConsumerShardMetaKey(c.id), keyspace.EncodeConsumerShardMeta(c.meta))
}

// putCStats writes the counts of t, a tenant of c, or deletes them when t
// has no state left. The counts of a tenant that had a SEEK stay: they
// keep the number of its SEEKs, which the receipts name, and its place.
func (r *streamRun) putCStats(c *runConsumer, t *runCTenant) {
	c.touched[string(t.part)] = true
	st := t.stats
	if st.LagCount == 0 && st.InflightCount == 0 && st.DLQCount == 0 && st.HeldCount == 0 && st.SeekEpoch == 0 {
		t.has, t.stats = false, keyspace.ConsumerTenantStats{}
		r.cdel(t.statsKey)
		return
	}
	t.has = true
	r.cput(t.statsKey, keyspace.EncodeConsumerTenantStats(st))
}

// ensureMeta writes the state of c on the shard when it has none: the place
// where it starts, and whether it still takes the events from before.
func (r *streamRun) ensureMeta(c *runConsumer) {
	if c.metaHas {
		return
	}
	m := keyspace.ConsumerShardMeta{}
	switch {
	case c.workQueue:
		m.StartVisibleAt = math.MinInt64
	case c.def.Start == ConsumerStartLatest:
		m.StartVisibleAt, m.LatestMode, m.BackfillDone = r.now, true, true
	case c.def.Start == ConsumerStartTime:
		m.StartVisibleAt = c.def.StartAtMicros
	default:
		m.StartVisibleAt = math.MinInt64
	}
	c.meta = m
	r.putMeta(c)
}

// takes reports whether c takes an event that becomes visible at visibleAt.
func (c *runConsumer) takes(visibleAt int64) bool {
	return c.meta.LatestMode || c.workQueue || visibleAt >= c.meta.StartVisibleAt
}

// consumerEvent returns what the state of a Consumer keeps of the visible
// event of the key by visible_at key with the value v.
func consumerEvent(key []byte, v keyspace.StreamByVisibleAtValue) (keyspace.ConsumerEvent, error) {
	_, _, visibleAt, seq, err := keyspace.DecodeStreamByVisibleAtKey(key)
	if err != nil {
		return keyspace.ConsumerEvent{}, err
	}
	return keyspace.ConsumerEvent{
		StreamEventRef: v.StreamEventRef, Seq: seq, EmittedAt: v.EmittedAt, VisibleAt: visibleAt,
		Type: v.Type, HasOrderingKey: v.HasOrderingKey, OrderingKey: v.OrderingKey,
	}, nil
}

// addPending makes the event ev of t, a tenant of c, that became visible
// wait for a delivery, at its place by visible_at and seq.
func (r *streamRun) addPending(c *runConsumer, t *runCTenant, id [16]byte, ev keyspace.ConsumerEvent) bool {
	pos := keyspace.VisibleQueuePos(ev)
	if pos.QueuedAt > t.stats.LastQueuedAt {
		t.stats.LastQueuedAt, t.stats.LastQueueGen = pos.QueuedAt, 0
	}
	return r.queue(c, t, id, pos, keyspace.ConsumerPending{Event: ev})
}

// queue makes the event id of t, a tenant of c, with the record p wait for
// a delivery at the place pos.
func (r *streamRun) queue(c *runConsumer, t *runCTenant, id [16]byte, pos keyspace.ConsumerQueuePos, p keyspace.ConsumerPending) bool {
	key, err := keyspace.ConsumerPendingKey(c.id, t.tenant, pos, id)
	if err != nil {
		r.err = err
		return false
	}
	value := keyspace.EncodeConsumerPending(p)
	r.cput(key, value)
	t.pending().insert(key, value)
	part := string(t.part)
	if low, ok := c.inserted[part]; !ok || bytes.Compare(key, low) < 0 {
		c.inserted[part] = key
	}
	if skip, ok := c.skips[part]; ok && len(skip) > 0 && bytes.Compare(key, skip) < 0 {
		c.skips[part] = nil
	}
	c.unparkInPlan(part)
	if t.stats.LagCount == 0 || pos.QueuedAt < t.stats.OldestPendingAt {
		t.stats.OldestPendingAt = pos.QueuedAt
	}
	t.stats.LagCount++
	r.putCStats(c, t)
	c.notify = true
	return true
}

// removePending deletes the key key of an event of t, a tenant of c, that
// waits for a delivery and joined the queue at queuedAt.
func (r *streamRun) removePending(c *runConsumer, t *runCTenant, key []byte, queuedAt int64) bool {
	if t.stats.LagCount == 0 {
		r.err = fmt.Errorf("consumer %d deletes an event that waits for a delivery of a tenant with none", c.id)
		return false
	}
	r.cdel(key)
	t.pending().remove(key)
	t.stats.LagCount--
	if t.stats.LagCount == 0 {
		t.stats.OldestPendingAt = 0
	} else if queuedAt == t.stats.OldestPendingAt {
		kv, found, ok := r.first(t.pending())
		if !ok {
			return false
		}
		if !found {
			r.err = fmt.Errorf("consumer %d has a tenant with %d events that wait for a delivery and no such key", c.id, t.stats.LagCount)
			return false
		}
		_, _, pos, _, err := keyspace.DecodeConsumerPendingKey(kv.Key)
		if err != nil {
			r.err = err
			return false
		}
		t.stats.OldestPendingAt = pos.QueuedAt
	}
	r.putCStats(c, t)
	return true
}

// inflightOf returns the record of the event id of t, a tenant of c, in
// delivery or waiting for a redelivery. found is false when it has none, and
// ok is false when the run does not have it.
func (r *streamRun) inflightOf(c *runConsumer, t *runCTenant, id [16]byte) (f keyspace.ConsumerInflight, found, ok bool) {
	key, err := keyspace.ConsumerInflightKey(c.id, t.tenant, id)
	if err != nil {
		r.err = err
		return f, false, false
	}
	v, found, ok := r.lookup(key)
	if !ok || !found {
		return f, false, ok
	}
	if f, err = keyspace.DecodeConsumerInflight(v); err != nil {
		r.err = fmt.Errorf("consumer %d: %w", c.id, err)
		return f, false, false
	}
	return f, true, true
}

// putInflight writes the record f of the event id of t, a tenant of c, and
// the key of its deadline, after the deletion of the key of its old deadline
// old, when hasOld is true.
func (r *streamRun) putInflight(c *runConsumer, t *runCTenant, id [16]byte, f keyspace.ConsumerInflight, old int64, hasOld bool) bool {
	key, err := keyspace.ConsumerInflightKey(c.id, t.tenant, id)
	if err != nil {
		r.err = err
		return false
	}
	if hasOld && old != f.DueAt {
		oldKey, err := keyspace.ConsumerTimerKey(c.id, t.tenant, old, f.Event.Seq, id)
		if err != nil {
			r.err = err
			return false
		}
		r.cdel(oldKey)
		t.timers().remove(oldKey)
	}
	timerKey, err := keyspace.ConsumerTimerKey(c.id, t.tenant, f.DueAt, f.Event.Seq, id)
	if err != nil {
		r.err = err
		return false
	}
	value := keyspace.EncodeConsumerInflight(f)
	r.cput(key, value)
	if hasOld {
		t.inflight().remove(key)
	}
	t.inflight().insert(key, value)
	r.cput(timerKey, []byte{})
	if !hasOld || old != f.DueAt {
		t.timers().insert(timerKey, []byte{})
	}
	c.timers = append(c.timers, timerOp{id: id, t: &timer{
		id: id, part: string(t.part), due: f.DueAt, visibleAt: f.Event.VisibleAt, seq: f.Event.Seq, retry: f.RetryWaiting, index: -1,
	}})
	if f.RetryWaiting && f.DueAt <= r.now {
		c.unparkInPlan(string(t.part))
	}
	c.touched[string(t.part)] = true
	return true
}

// removeInflight deletes the record f of the event id of t, a tenant of c,
// its deadline, and the ordering key that it holds.
func (r *streamRun) removeInflight(c *runConsumer, t *runCTenant, id [16]byte, f keyspace.ConsumerInflight) bool {
	if t.stats.InflightCount == 0 || c.meta.ShardInflightCount == 0 {
		r.err = fmt.Errorf("consumer %d deletes an event in delivery, and its counts hold none", c.id)
		return false
	}
	key, err := keyspace.ConsumerInflightKey(c.id, t.tenant, id)
	if err != nil {
		r.err = err
		return false
	}
	timerKey, err := keyspace.ConsumerTimerKey(c.id, t.tenant, f.DueAt, f.Event.Seq, id)
	if err != nil {
		r.err = err
		return false
	}
	if f.Event.HasOrderingKey {
		lock, err := keyspace.ConsumerOrderingKey(c.id, t.tenant, f.Event.OrderingKey)
		if err != nil {
			r.err = err
			return false
		}
		v, found, ok := r.lookup(lock)
		if !ok {
			return false
		}
		if found && bytes.Equal(v, id[:]) {
			if t.stats.BlockedKeyCount == 0 {
				r.err = fmt.Errorf("consumer %d releases an ordering key, and its counts hold none", c.id)
				return false
			}
			r.cdel(lock)
			t.stats.BlockedKeyCount--
			c.released[string(t.part)] = true
			c.skips[string(t.part)] = nil
		}
	}
	r.cdel(key)
	r.cdel(timerKey)
	t.inflight().remove(key)
	t.timers().remove(timerKey)
	t.stats.InflightCount--
	c.meta.ShardInflightCount--
	r.putMeta(c)
	r.putCStats(c, t)
	c.timers = append(c.timers, timerOp{id: id})
	c.unparkInPlan(string(t.part))
	c.notify = true
	return true
}

// addUnmatched records that no Consumer took the visible event of t, a
// tenant of the 'WORKQUEUE' Stream s, with the visible_at visibleAt and the
// sequence number seq.
func (r *streamRun) addUnmatched(s *runStream, t *runTenant, visibleAt int64, seq uint64) bool {
	if !r.shardStats(s) {
		return false
	}
	st := uint64(s.id)
	key, err := keyspace.StreamUnmatchedKey(st, t.tenant, visibleAt, seq)
	if err != nil {
		r.err = err
		return false
	}
	first := t.stats.UnmatchedCount == 0
	if !first {
		at, sq, ok := r.firstUnmatched(s, t)
		if !ok {
			return false
		}
		if visibleAt < at || (visibleAt == at && seq < sq) {
			r.del(nil, keyspace.StreamShardUnmatchedKey(st, at, sq))
			first = true
		}
	}
	r.putEvent(t, key, []byte{})
	t.unmatched().insert(key, []byte{})
	if first {
		r.put(nil, keyspace.StreamShardUnmatchedKey(st, visibleAt, seq), t.part, false)
	}
	t.stats.UnmatchedCount++
	s.shard.UnmatchedCount++
	s.shardDirty = true
	r.putStats(t)
	return true
}

// firstUnmatched returns the visible_at and the sequence number of the
// oldest event of t, a tenant of s, that no Consumer took.
func (r *streamRun) firstUnmatched(s *runStream, t *runTenant) (int64, uint64, bool) {
	kv, found, ok := r.first(t.unmatched())
	if !ok {
		return 0, 0, false
	}
	if !found {
		r.err = fmt.Errorf("stream %d has a tenant with %d events that no Consumer took and no such key", s.id, t.stats.UnmatchedCount)
		return 0, 0, false
	}
	_, _, at, sq, err := keyspace.DecodeStreamUnmatchedKey(kv.Key)
	if err != nil {
		r.err = err
		return 0, 0, false
	}
	return at, sq, true
}

// removeUnmatched records that a Consumer took the event of t, a tenant of
// s, with the visible_at visibleAt and the sequence number seq, or that the
// event left the Stream. The event is among the events that no Consumer took.
func (r *streamRun) removeUnmatched(s *runStream, t *runTenant, visibleAt int64, seq uint64) bool {
	if !r.shardStats(s) {
		return false
	}
	if t.stats.UnmatchedCount == 0 || s.shard.UnmatchedCount == 0 {
		r.err = fmt.Errorf("stream %d deletes an event that no Consumer took, and its counts hold none", s.id)
		return false
	}
	st := uint64(s.id)
	at, sq, ok := r.firstUnmatched(s, t)
	if !ok {
		return false
	}
	key, err := keyspace.StreamUnmatchedKey(st, t.tenant, visibleAt, seq)
	if err != nil {
		r.err = err
		return false
	}
	r.delEvent(t, key)
	t.unmatched().remove(key)
	t.stats.UnmatchedCount--
	s.shard.UnmatchedCount--
	s.shardDirty = true
	if at == visibleAt && sq == seq {
		r.del(nil, keyspace.StreamShardUnmatchedKey(st, at, sq))
		if t.stats.UnmatchedCount > 0 {
			nat, nsq, ok := r.firstUnmatched(s, t)
			if !ok {
				return false
			}
			r.put(nil, keyspace.StreamShardUnmatchedKey(st, nat, nsq), t.part, false)
		}
	}
	r.putStats(t)
	return true
}

// routeVisible gives the event that became visible, of t, a tenant of s, to
// each Consumer of s that takes it (takesVisible): it waits for a delivery
// by each. An event of a 'WORKQUEUE' Stream that no Consumer takes is
// recorded as such. The event has the key key by visible_at and the value v.
func (r *streamRun) routeVisible(s *runStream, t *runTenant, key []byte, v keyspace.StreamByVisibleAtValue) bool {
	workQueue, _, found := r.set.Stream(s.id)
	if !found {
		return true
	}
	ev, err := consumerEvent(key, v)
	if err != nil {
		r.err = err
		return false
	}
	took := false
	for _, id := range r.set.Match(s.id, v.Type) {
		c, ok := r.consumerOf(id, s.id)
		if !ok {
			return false
		}
		if c == nil || c.sched.dropping {
			continue
		}
		took = true
		r.ensureMeta(c)
		ct, ok := r.ctenant(c, t.tenant)
		if !ok {
			return false
		}
		if c.takesVisible(ct, ev) && !r.addPending(c, ct, v.EventID, ev) {
			return false
		}
	}
	if workQueue && !took {
		return r.addUnmatched(s, t, ev.VisibleAt, ev.Seq)
	}
	return true
}

// purgeConsumers deletes the state of each Consumer of s that is not in the
// DLQ of the event that the limits of s delete: the event of t with the key
// key by visible_at and the value v. Its receipt is no longer valid, and its
// ordering key no longer stops the events after it. held is true when the
// DLQ of a Consumer still holds the position of the event.
func (r *streamRun) purgeConsumers(s *runStream, t *runTenant, key []byte, v keyspace.StreamByVisibleAtValue) (held, ok bool) {
	workQueue, _, found := r.set.Stream(s.id)
	if !found {
		return false, true
	}
	ev, err := consumerEvent(key, v)
	if err != nil {
		r.err = err
		return false, false
	}
	for _, id := range r.set.Match(s.id, v.Type) {
		c, ok := r.consumerOf(id, s.id)
		if !ok {
			return false, false
		}
		if c == nil || !c.metaHas {
			continue
		}
		ct, ok := r.ctenant(c, t.tenant)
		if !ok {
			return false, false
		}
		if !ct.has {
			continue
		}
		dropped, h, ok := r.dropEventState(c, ct, v.EventID, ev)
		if !ok {
			return false, false
		}
		held = held || h
		if dropped {
			c.meta.DroppedUnconsumedCount++
			r.putMeta(c)
		}
	}
	if workQueue && t.stats.UnmatchedCount > 0 {
		// The event is the oldest visible event of t, so it is the oldest
		// event of t that no Consumer took when no Consumer took it.
		at, seq, ok := r.firstUnmatched(s, t)
		if !ok {
			return false, false
		}
		if at == ev.VisibleAt && seq == ev.Seq && !r.removeUnmatched(s, t, ev.VisibleAt, ev.Seq) {
			return false, false
		}
	}
	return held, true
}

// dropEventState deletes the state of the event ev with the ID id of t, a
// tenant of c, that is not in the DLQ and did not come back from it: the
// event waits for a delivery, or is in delivery or waiting for a
// redelivery. dropped is true when it had such state, and held is true when
// an event of c in the DLQ, or that came back from it, holds the position of
// the event. An event that came back from the DLQ keeps its state.
//
// The key of an event that became visible and waits for a delivery is the
// key of its place by visible_at and seq, so the event alone gives it. An
// event that came back from the DLQ has a place whose queue_gen is not 0, so
// its key is not that key.
func (r *streamRun) dropEventState(c *runConsumer, t *runCTenant, id [16]byte, ev keyspace.ConsumerEvent) (dropped, held, ok bool) {
	pkey, err := keyspace.ConsumerPendingKey(c.id, t.tenant, keyspace.VisibleQueuePos(ev), id)
	if err != nil {
		r.err = err
		return false, false, false
	}
	_, found, ok := r.lookup(pkey)
	if !ok {
		return false, false, false
	}
	if found {
		if !r.removePending(c, t, pkey, ev.VisibleAt) {
			return false, false, false
		}
		dropped = true
	} else {
		f, found, ok := r.inflightOf(c, t, id)
		if !ok {
			return false, false, false
		}
		if found && !f.FromRedrive {
			if !r.removeInflight(c, t, id, f) {
				return false, false, false
			}
			dropped = true
		}
	}
	if t.stats.HeldCount > 0 {
		h, ok := r.holds(c.id, t.tenant, ev.Pos)
		if !ok {
			return false, false, false
		}
		held = h
	}
	return dropped, held, true
}

// holds reports whether an event of the Consumer id of the tenant, in the
// DLQ or that came back from it, holds the position pos. ok is false when
// the run does not have the keys.
func (r *streamRun) holds(id uint64, tenant keyspace.Tenant, pos uint64) (held, ok bool) {
	ok = true
	for _, h := range []keyspace.ConsumerHolder{keyspace.HeldByDLQ, keyspace.HeldByRedrive} {
		key, err := keyspace.ConsumerHeldPosKey(id, tenant, h, pos)
		if err != nil {
			r.err = err
			return false, false
		}
		_, found, got := r.lookup(key)
		held, ok = held || found, ok && got
	}
	return held, ok
}

// truncateConsumers deletes the state of each Consumer of s for the tenant
// t, whose events the run deletes: one range for each Consumer, the key of
// the oldest event in its DLQ, and the key of the lowest position that its
// DLQ holds. The receipts of its deliveries are no longer valid.
func (r *streamRun) truncateConsumers(s *runStream, t *runTenant) bool {
	_, ids, found := r.set.Stream(s.id)
	if !found {
		return true
	}
	for _, id := range ids {
		c, ok := r.consumerOf(id, s.id)
		if !ok {
			return false
		}
		if c == nil || !c.metaHas {
			continue
		}
		ct, ok := r.ctenant(c, t.tenant)
		if !ok {
			return false
		}
		if !r.deleteCTenant(c, ct) {
			return false
		}
	}
	return true
}

// deleteCTenant deletes the state of c for the tenant t with one range, and
// the keys under the keys of the shard and of the Stream that name t.
func (r *streamRun) deleteCTenant(c *runConsumer, t *runCTenant) bool {
	st := t.stats
	if t.has {
		if c.meta.ShardInflightCount < st.InflightCount || c.meta.ShardDLQCount < st.DLQCount || c.meta.ShardDLQBytes < st.DLQBytes {
			r.err = fmt.Errorf("consumer %d has fewer events on the shard than a tenant has", c.id)
			return false
		}
		c.meta.ShardInflightCount -= st.InflightCount
		c.meta.ShardDLQCount -= st.DLQCount
		c.meta.ShardDLQBytes -= st.DLQBytes
		r.putMeta(c)
		if st.DLQCount > 0 {
			age, err := keyspace.ConsumerDLQAgeKey(c.id, st.OldestDLQAt, t.tenant)
			if err != nil {
				r.err = err
				return false
			}
			r.cdel(age)
			c.dlqAge.remove(age)
		}
		if st.HeldCount > 0 {
			r.cdel(keyspace.StreamShardMinPosKey(uint64(c.s.id), st.MinHeldPos, keyspace.StreamOwnerConsumer(c.id)))
		}
		if st.HasSeekBackfill && !r.delSeekKey(c, t) {
			return false
		}
	}
	span := t.keys.StateSpan()
	for _, k := range slices.Sorted(maps.Keys(r.diff)) {
		if span.Contains([]byte(k)) {
			delete(r.diff, k)
		}
	}
	for _, w := range []*runWindow{t.pending(), t.inflight(), t.timers(), t.dlq(), t.dlqHeld(), t.redriveHeld()} {
		w.truncate()
	}
	t.scan = nil
	t.has, t.stats = false, keyspace.ConsumerTenantStats{}
	r.truncated = append(r.truncated, span)
	r.writes = append(r.writes, commitrequest.Range{Lower: span.Start, Upper: span.End})
	c.truncated[string(t.part)] = true
	c.skips[string(t.part)] = nil
	c.touched[string(t.part)] = true
	c.notify = true
	return true
}

// heldWindow returns the window of the positions that h holds for t.
func (t *runCTenant) heldWindow(h keyspace.ConsumerHolder) *runWindow {
	if h == keyspace.HeldByDLQ {
		return t.dlqHeld()
	}
	return t.redriveHeld()
}

// heldCount returns the key of the position pos that h holds for t, a
// tenant of c, with the number of its events that hold it there, 0 when
// none does. ok is false when the run does not have it.
func (r *streamRun) heldCount(c *runConsumer, t *runCTenant, h keyspace.ConsumerHolder, pos uint64) (key []byte, n uint64, ok bool) {
	key, err := keyspace.ConsumerHeldPosKey(c.id, t.tenant, h, pos)
	if err != nil {
		r.err = err
		return nil, 0, false
	}
	v, found, ok := r.lookup(key)
	if !ok || !found {
		return key, 0, ok
	}
	if n, err = keyspace.DecodeConsumerHeldCount(v); err != nil {
		r.err = fmt.Errorf("consumer %d: %w", c.id, err)
		return nil, 0, false
	}
	return key, n, true
}

// setHeld writes n, the number of the events that hold the position of key
// for h, or deletes the key for 0, and changes the window of h.
func (r *streamRun) setHeld(t *runCTenant, h keyspace.ConsumerHolder, key []byte, old, n uint64) {
	w := t.heldWindow(h)
	if old > 0 {
		w.remove(key)
	}
	if n == 0 {
		r.cdel(key)
		return
	}
	value := keyspace.EncodeConsumerHeldCount(n)
	r.cput(key, value)
	w.insert(key, value)
}

// hold records that one more event of c, which h names, holds the position
// pos for the tenant t.
func (r *streamRun) hold(c *runConsumer, t *runCTenant, h keyspace.ConsumerHolder, pos uint64) bool {
	key, n, ok := r.heldCount(c, t, h, pos)
	if !ok {
		return false
	}
	r.setHeld(t, h, key, n, n+1)
	first := t.stats.HeldCount == 0
	t.stats.HeldCount++
	owner := keyspace.StreamOwnerConsumer(c.id)
	switch {
	case first:
	case pos < t.stats.MinHeldPos:
		r.del(nil, keyspace.StreamShardMinPosKey(uint64(c.s.id), t.stats.MinHeldPos, owner))
	default:
		return true
	}
	t.stats.MinHeldPos = pos
	r.put(nil, keyspace.StreamShardMinPosKey(uint64(c.s.id), pos, owner), t.part, false)
	return true
}

// moveHold records that the event of c that holds the position pos for the
// tenant t now holds it as to names, and no longer as from names: the
// position stays held, so the lowest held position does not move.
func (r *streamRun) moveHold(c *runConsumer, t *runCTenant, from, to keyspace.ConsumerHolder, pos uint64) bool {
	fromKey, n, ok := r.heldCount(c, t, from, pos)
	if !ok {
		return false
	}
	toKey, m, ok := r.heldCount(c, t, to, pos)
	if !ok {
		return false
	}
	if n == 0 || t.stats.HeldCount == 0 {
		r.err = fmt.Errorf("consumer %d moves the hold of a position that no event of it holds", c.id)
		return false
	}
	r.setHeld(t, from, fromKey, n, n-1)
	r.setHeld(t, to, toKey, m, m+1)
	return true
}

// release records that one event less of c, which h names, holds the
// position pos for the tenant t. free is true when no event of c holds pos
// any longer.
func (r *streamRun) release(c *runConsumer, t *runCTenant, h keyspace.ConsumerHolder, pos uint64) (free, ok bool) {
	key, n, ok := r.heldCount(c, t, h, pos)
	if !ok {
		return false, false
	}
	if n == 0 || t.stats.HeldCount == 0 {
		r.err = fmt.Errorf("consumer %d releases a position that no event of it holds", c.id)
		return false, false
	}
	t.stats.HeldCount--
	r.setHeld(t, h, key, n, n-1)
	if n > 1 {
		return false, true
	}
	if pos != t.stats.MinHeldPos {
		return true, true
	}
	r.del(nil, keyspace.StreamShardMinPosKey(uint64(c.s.id), pos, keyspace.StreamOwnerConsumer(c.id)))
	return true, r.moveMinHeld(c, t)
}

// moveMinHeld gives t, a tenant of c whose key of the lowest held position
// the run deleted, the lowest position that its events hold now, and its
// key, when they hold any.
func (r *streamRun) moveMinHeld(c *runConsumer, t *runCTenant) bool {
	t.stats.MinHeldPos = 0
	if t.stats.HeldCount == 0 {
		return true
	}
	next, found := uint64(math.MaxUint64), false
	for _, h := range []keyspace.ConsumerHolder{keyspace.HeldByDLQ, keyspace.HeldByRedrive} {
		kv, got, ok := r.first(t.heldWindow(h))
		if !ok {
			return false
		}
		if !got {
			continue
		}
		_, _, _, pos, err := keyspace.DecodeConsumerHeldPosKey(kv.Key)
		if err != nil {
			r.err = err
			return false
		}
		next, found = min(next, pos), true
	}
	if !found {
		r.err = fmt.Errorf("consumer %d has a tenant with %d events that hold positions and no held position", c.id, t.stats.HeldCount)
		return false
	}
	t.stats.MinHeldPos = next
	r.put(nil, keyspace.StreamShardMinPosKey(uint64(c.s.id), next, keyspace.StreamOwnerConsumer(c.id)), t.part, false)
	return true
}

// freePos deletes the position of the event ev of t, a tenant of c, from the
// Stream layer when no event of c holds it any longer, and nothing else
// does: no visible event of the Stream, and no event of another Consumer
// that holds positions.
func (r *streamRun) freePos(c *runConsumer, t *runCTenant, ev keyspace.ConsumerEvent) bool {
	s := c.s
	if !c.workQueue {
		bySeq, err := keyspace.StreamBySeqKey(uint64(s.id), t.tenant, ev.Seq)
		if err != nil {
			r.err = err
			return false
		}
		_, found, ok := r.lookup(bySeq)
		if !ok {
			return false
		}
		if found {
			return true
		}
		for _, id := range r.set.Match(s.id, ev.Type) {
			if id == c.id {
				continue
			}
			o, ok := r.consumerOf(id, s.id)
			if !ok {
				return false
			}
			if o == nil || !o.metaHas {
				continue
			}
			held, ok := r.holds(o.id, t.tenant, ev.Pos)
			if !ok {
				return false
			}
			if held {
				return true
			}
		}
	}
	s.deleted = append(s.deleted, ev.Pos)
	return true
}

// toDLQ moves the event id of t, a tenant of c, in delivery or waiting for a
// redelivery with the record f, to the DLQ of c. The DLQ holds its position:
// an event that came back from the DLQ holds it already. An event of a
// 'WORKQUEUE' Stream leaves the Stream, which an event that came back from
// the DLQ left before.
func (r *streamRun) toDLQ(c *runConsumer, t *runCTenant, id [16]byte, f keyspace.ConsumerInflight, reason keyspace.DeadLetterReason) bool {
	if !r.removeInflight(c, t, id, f) {
		return false
	}
	at := r.now
	key, err := keyspace.ConsumerDLQKey(c.id, t.tenant, at, id)
	if err != nil {
		r.err = err
		return false
	}
	byID, err := keyspace.ConsumerDLQByIDKey(c.id, t.tenant, id)
	if err != nil {
		r.err = err
		return false
	}
	value := keyspace.EncodeConsumerDeadLetter(keyspace.ConsumerDeadLetter{
		Event: f.Event, Reason: reason, HasLastError: f.HasLastError, LastError: f.LastError,
		DeliverCount: f.DeliverCount, RedriveCount: f.RedriveCount,
	})
	r.cput(key, value)
	t.dlq().insert(key, value)
	r.cput(byID, keyspace.EncodeConsumerTimeValue(at))
	if f.FromRedrive {
		if !r.moveHold(c, t, keyspace.HeldByRedrive, keyspace.HeldByDLQ, f.Event.Pos) {
			return false
		}
	} else if !r.hold(c, t, keyspace.HeldByDLQ, f.Event.Pos) {
		return false
	}
	if t.stats.DLQCount == 0 {
		t.stats.OldestDLQAt = at
		age, err := keyspace.ConsumerDLQAgeKey(c.id, at, t.tenant)
		if err != nil {
			r.err = err
			return false
		}
		r.cput(age, []byte{})
		c.dlqAge.insert(age, []byte{})
	}
	size := uint64(f.Event.Size)
	t.stats.DLQCount++
	t.stats.DLQBytes += size
	c.meta.ShardDLQCount++
	c.meta.ShardDLQBytes += size
	r.putMeta(c)
	r.putCStats(c, t)
	if c.workQueue && !f.FromRedrive {
		st, ok := r.tenant(c.s, t.tenant)
		if !ok || !r.removeVisible(c.s, st, f.Event, false) {
			return false
		}
	}
	if reason == keyspace.DeadLetterTerm {
		c.counts.DeadLetteredTerm++
	} else {
		c.counts.DeadLetteredMaxDeliver++
	}
	return r.enforceDLQSize(c, maxConsumerChanges)
}

// evictDLQ deletes the oldest event of the DLQ of c, of all its tenants on
// the shard, for a limit of the DLQ. found is false when the DLQ is empty.
func (r *streamRun) evictDLQ(c *runConsumer) (deadAt int64, found, ok bool) {
	kv, found, ok := r.first(c.dlqAge)
	if !ok || !found {
		return 0, false, ok
	}
	_, at, tenant, err := keyspace.DecodeConsumerDLQAgeKey(kv.Key)
	if err != nil {
		r.err = err
		return 0, false, false
	}
	t, ok := r.ctenant(c, tenant)
	if !ok {
		return 0, false, false
	}
	first, found, ok := r.first(t.dlq())
	if !ok {
		return 0, false, false
	}
	if !found || t.stats.DLQCount == 0 || t.stats.OldestDLQAt != at {
		r.err = fmt.Errorf("consumer %d has an oldest event in the DLQ of a tenant that the counts of the tenant do not name", c.id)
		return 0, false, false
	}
	if !r.dropDLQ(c, t, first) {
		return 0, false, false
	}
	c.meta.DLQDroppedCount++
	r.putMeta(c)
	r.putCStats(c, t)
	return at, true, true
}

// leaveDLQ deletes the event of the DLQ of t, a tenant of c, with the key and
// the value of kv, and returns its record. It moves the key of the oldest
// event of the DLQ of t when the event was the oldest. The last SEEK of t
// left the event in the DLQ, so when that SEEK gives the event in a later
// entry, it records that the event is not to be given. The caller writes
// the counts of c and of t.
func (r *streamRun) leaveDLQ(c *runConsumer, t *runCTenant, kv commitrequest.KeyValue) (d keyspace.ConsumerDeadLetter, ok bool) {
	_, _, at, id, err := keyspace.DecodeConsumerDLQKey(kv.Key)
	if err != nil {
		r.err = err
		return d, false
	}
	d, err = keyspace.DecodeConsumerDeadLetter(kv.Value)
	if err != nil {
		r.err = fmt.Errorf("consumer %d: %w", c.id, err)
		return d, false
	}
	byID, err := keyspace.ConsumerDLQByIDKey(c.id, t.tenant, id)
	if err != nil {
		r.err = err
		return d, false
	}
	size := uint64(d.Event.Size)
	if t.stats.DLQCount == 0 || t.stats.DLQBytes < size || c.meta.ShardDLQCount == 0 || c.meta.ShardDLQBytes < size {
		r.err = fmt.Errorf("consumer %d deletes an event of %d bytes from its DLQ, and its counts do not hold it", c.id, size)
		return d, false
	}
	r.cdel(kv.Key)
	t.dlq().remove(kv.Key)
	r.cdel(byID)
	if seekAhead(t.stats, d.Event.VisibleAt, d.Event.Seq) {
		skip, err := keyspace.ConsumerSeekSkipKey(c.id, t.tenant, d.Event.VisibleAt, d.Event.Seq)
		if err != nil {
			r.err = err
			return d, false
		}
		r.cput(skip, []byte{})
	}
	t.stats.DLQCount--
	t.stats.DLQBytes -= size
	c.meta.ShardDLQCount--
	c.meta.ShardDLQBytes -= size
	if at != t.stats.OldestDLQAt {
		return d, true
	}
	age, err := keyspace.ConsumerDLQAgeKey(c.id, at, t.tenant)
	if err != nil {
		r.err = err
		return d, false
	}
	r.cdel(age)
	c.dlqAge.remove(age)
	t.stats.OldestDLQAt = 0
	if t.stats.DLQCount == 0 {
		return d, true
	}
	next, found, ok := r.first(t.dlq())
	if !ok {
		return d, false
	}
	if !found {
		r.err = fmt.Errorf("consumer %d has a tenant with %d events in its DLQ and no such key", c.id, t.stats.DLQCount)
		return d, false
	}
	_, _, nat, _, err := keyspace.DecodeConsumerDLQKey(next.Key)
	if err != nil {
		r.err = err
		return d, false
	}
	t.stats.OldestDLQAt = nat
	nage, err := keyspace.ConsumerDLQAgeKey(c.id, nat, t.tenant)
	if err != nil {
		r.err = err
		return d, false
	}
	r.cput(nage, []byte{})
	c.dlqAge.insert(nage, []byte{})
	return d, true
}

// dropDLQ deletes the event of the DLQ of t, a tenant of c, with the key and
// the value of kv, as leaveDLQ does, and the position of the event in the
// Stream layer when nothing holds it any longer. The caller writes the
// counts of c and of t.
func (r *streamRun) dropDLQ(c *runConsumer, t *runCTenant, kv commitrequest.KeyValue) bool {
	d, ok := r.leaveDLQ(c, t, kv)
	if !ok {
		return false
	}
	free, ok := r.release(c, t, keyspace.HeldByDLQ, d.Event.Pos)
	if !ok {
		return false
	}
	return !free || r.freePos(c, t, d.Event)
}

// enforceDLQSize deletes the oldest events of the DLQ of c until it fits its
// dead_letter_max_size, at most limit of them.
func (r *streamRun) enforceDLQSize(c *runConsumer, limit int) bool {
	if consumerDefect(defectIgnoresDLQMaxSize) {
		return true
	}
	for n := 0; c.def.HasDeadLetterMaxSize && c.meta.ShardDLQBytes > c.def.DeadLetterMaxSize; n++ {
		if n == limit {
			r.more = true
			return true
		}
		_, found, ok := r.evictDLQ(c)
		if !ok {
			return false
		}
		if !found {
			r.err = fmt.Errorf("consumer %d has %d bytes in its DLQ on the shard and no oldest event", c.id, c.meta.ShardDLQBytes)
			return false
		}
	}
	return true
}

// enforceDLQAge deletes the events of the DLQ of c that are older than its
// dead_letter_max_age, at most limit of them. It leaves the time at which
// the oldest event that stays becomes that old. Before the run, a reader of
// the first key of the ages sees only the oldest age of all the tenants.
// The DLQ keeps the age of the oldest event of each tenant only, so the age
// of the next event of a tenant whose oldest event the run deletes enters
// the state only with the run.
func (r *streamRun) enforceDLQAge(c *runConsumer, limit int) bool {
	if !c.def.HasDeadLetterMaxAge || r.now < math.MinInt64+c.def.DeadLetterMaxAge {
		return true
	}
	cutoff := r.now - c.def.DeadLetterMaxAge
	for n := 0; ; n++ {
		kv, found, ok := r.first(c.dlqAge)
		if !ok || !found {
			return ok
		}
		_, at, _, err := keyspace.DecodeConsumerDLQAgeKey(kv.Key)
		if err != nil {
			r.err = err
			return false
		}
		if at > cutoff {
			if at <= math.MaxInt64-c.def.DeadLetterMaxAge {
				r.leave(at + c.def.DeadLetterMaxAge)
			}
			return true
		}
		if n == limit {
			r.more = true
			return true
		}
		if _, _, ok := r.evictDLQ(c); !ok {
			return false
		}
	}
}

// backoff returns the wait before the redelivery of an event after its
// deliverCount-th delivery ends with a NAK with no delay: a base that doubles
// from retry_delay_min up to retry_delay_max, with a uniform jitter of a
// quarter of the base around it, within the two.
func backoff(c Consumer, deliverCount uint64, jitter func(n int64) int64) int64 {
	lo, hi := c.RetryDelayMinMicros, c.RetryDelayMaxMicros
	base := lo
	for i := uint64(1); i < deliverCount && base < hi; i++ {
		if base > hi/2 {
			base = hi
			break
		}
		base *= 2
	}
	base = min(base, hi)
	from, to := max(lo, base-base/4), min(hi, base+base/4)
	if to <= from {
		return from
	}
	return from + jitter(to-from+1)
}

// jitter returns a random number from 0 up to n, n not included, for n
// above 0. The remainder of a random uint64 makes some numbers more likely
// than others by at most n/2^64 of their chance, nothing for a backoff.
func jitter(n int64) int64 { return int64(randomUint64() % uint64(n)) }

// randomUint64 returns a random number from the operating system.
func randomUint64() uint64 {
	// rand.Read never fails: it stops the process when the operating
	// system gives no random bytes.
	var b [8]byte
	//detcheck:allow leader draws cryptographic randomness for delivery receipt tokens and retry backoff jitter
	_, _ = rand.Read(b[:])
	return binary.BigEndian.Uint64(b[:])
}

// receiptInvalid is the failure of a settlement whose receipt names no
// delivery in progress.
func receiptInvalid() error {
	return dberr.New(reasons.ReceiptInvalid, "the receipt names no delivery in progress: the delivery was settled, its ack_wait passed, a SEEK of its tenant came after it, its event or its Consumer was deleted, or the receipt is not a receipt of a delivery")
}

// settle settles the delivery that op names. It fails with RECEIPT_INVALID
// when the delivery is not in progress.
func (r *streamRun) settle(op commitrequest.ConsumerSettle) error {
	c, ok := r.consumerOf(op.Consumer, op.Stream)
	if !ok {
		return nil
	}
	if c == nil || c.sched.dropping || !c.metaHas {
		return receiptInvalid()
	}
	t, ok := r.ctenant(c, tenantOf(op.HasTenant, op.TenantTypeID, op.Tenant))
	if !ok {
		return nil
	}
	if !t.has || t.stats.SeekEpoch != op.SeekEpoch {
		return receiptInvalid()
	}
	f, found, ok := r.inflightOf(c, t, op.EventID)
	switch {
	case !ok:
		return nil
	case !found || f.RetryWaiting || f.Token != op.Token:
		return receiptInvalid()
	case f.DueAt <= r.now && (!testport.Enabled || !testport.Defect(defectAckAfterExpiry)):
		return receiptInvalid()
	}
	if op.HasReason && (op.Action == commitrequest.SettleNak || op.Action == commitrequest.SettleTerm) {
		f.HasLastError, f.LastError = true, op.Reason
	}
	switch op.Action {
	case commitrequest.SettleAck:
		if consumerDefect(defectRedeliversAcked) {
			old := f.DueAt
			f.RetryWaiting, f.DueAt = true, r.now
			r.putInflight(c, t, op.EventID, f, old, true)
			c.notify = true
			c.counts.Acked++
			return nil
		}
		if !r.removeInflight(c, t, op.EventID, f) {
			return nil
		}
		switch {
		case f.FromRedrive:
			free, ok := r.release(c, t, keyspace.HeldByRedrive, f.Event.Pos)
			if !ok {
				return nil
			}
			r.putCStats(c, t)
			if free && !r.freePos(c, t, f.Event) {
				return nil
			}
		case c.workQueue:
			st, ok := r.tenant(c.s, t.tenant)
			if !ok {
				return nil
			}
			r.removeVisible(c.s, st, f.Event, true)
		}
		c.counts.Acked++
	case commitrequest.SettleTerm:
		c.counts.Termed++
		r.toDLQ(c, t, op.EventID, f, keyspace.DeadLetterTerm)
	case commitrequest.SettleNak:
		c.counts.Naked++
		if f.DeliverCount >= c.def.MaxDeliver {
			r.toDLQ(c, t, op.EventID, f, keyspace.DeadLetterMaxDeliver)
			return nil
		}
		delay := op.DelayMicros
		if !op.HasDelay {
			delay = backoff(c.def, f.DeliverCount, jitter)
		}
		old := f.DueAt
		f.RetryWaiting, f.DueAt = true, r.now+delay
		r.putInflight(c, t, op.EventID, f, old, true)
		c.notify = true
	case commitrequest.SettleExtend:
		old := f.DueAt
		f.DueAt = r.now + f.AckWaitMicros
		r.putInflight(c, t, op.EventID, f, old, true)
	default:
		return fmt.Errorf("a settlement has the action %d, which has no meaning", op.Action)
	}
	return nil
}

// opTenant returns the Consumer id of the Stream stream, with its state for
// the tenant of has, typeID, and tenant, for an operation of a transaction on its
// DLQ or its place. The request was built in the catalog of the run, where
// the Consumer is. ok is false when the run does not have what it needs, or
// the Consumer is not there.
func (r *streamRun) opTenant(id uint64, stream logentry.StreamID, has bool, typeID uint64, tenant string) (*runConsumer, *runCTenant, bool) {
	c, ok := r.consumerOf(id, stream)
	if !ok {
		return nil, nil, false
	}
	if c == nil || c.sched.dropping {
		r.err = fmt.Errorf("an operation on the consumer %d of the stream %d, which the catalog of the request does not have", id, stream)
		return nil, nil, false
	}
	t, ok := r.ctenant(c, tenantOf(has, typeID, tenant))
	return c, t, ok
}

// deadLetters returns the key and the value of each event items names in
// the DLQ of t, a tenant of c, in the order of items, or an empty KeyValue
// for an event that is not there. It reads every key before it returns, so
// that a run that misses keys reads them all at once. ok is false when the
// run does not have them.
func (r *streamRun) deadLetters(c *runConsumer, t *runCTenant, items []commitrequest.DeadLetter) (kvs []commitrequest.KeyValue, ok bool) {
	kvs = make([]commitrequest.KeyValue, len(items))
	missing := false
	for i, it := range items {
		key, err := keyspace.ConsumerDLQKey(c.id, t.tenant, it.DeadLetteredAt, it.EventID)
		if err != nil {
			r.err = err
			return nil, false
		}
		v, found, ok := r.lookup(key)
		switch {
		case !ok:
			missing = true
		case found:
			kvs[i] = commitrequest.KeyValue{Key: key, Value: v}
		}
	}
	return kvs, !missing
}

// redrive moves the events of op from the DLQ back to the events that wait
// for a delivery, as one REDRIVE does. The events of op take one place after
// every event of the tenant that waits for a delivery, in the order of seq
// within it: the commit time at the queue_gen 1 when it is after the last
// place of the tenant, and else the last place at the next queue_gen. So a
// redriven event never has a queue_gen of 0, the queue_gen of the place of
// an event that became visible. An event keeps holding its position, now as
// an event that came back from the DLQ, and the last reason of a NAK or a
// TERM, and its deliveries start again from 0.
func (r *streamRun) redrive(op commitrequest.ConsumerRedrive) {
	c, t, ok := r.opTenant(op.Consumer, op.Stream, op.HasTenant, op.TenantTypeID, op.Tenant)
	if !ok {
		return
	}
	kvs, ok := r.deadLetters(c, t, op.Items)
	if !ok || !r.prefetchHolds(c, t, kvs, false) {
		return
	}
	pos := keyspace.ConsumerQueuePos{QueuedAt: r.now, Gen: 1}
	if r.now <= t.stats.LastQueuedAt {
		pos = keyspace.ConsumerQueuePos{QueuedAt: t.stats.LastQueuedAt, Gen: t.stats.LastQueueGen + 1}
	}
	t.stats.LastQueuedAt, t.stats.LastQueueGen = pos.QueuedAt, pos.Gen
	for i, kv := range kvs {
		if kv.Key == nil {
			continue
		}
		d, ok := r.leaveDLQ(c, t, kv)
		if !ok || !r.moveHold(c, t, keyspace.HeldByDLQ, keyspace.HeldByRedrive, d.Event.Pos) {
			return
		}
		pos.Seq = d.Event.Seq
		p := keyspace.ConsumerPending{
			Event: d.Event, RedriveCount: d.RedriveCount + 1, FromRedrive: true, HasLastError: d.HasLastError, LastError: d.LastError,
		}
		if consumerDefect(defectRedriveKeepsCount) {
			p.RedriveCount = d.RedriveCount
		}
		if !r.queue(c, t, op.Items[i].EventID, pos, p) {
			return
		}
		c.meta.RedrivenCount++
	}
	r.putMeta(c)
	r.putCStats(c, t)
}

// deleteDLQ deletes the events of op from the DLQ, as one DELETE FROM
// dead_letters() does, with the position of each event in the Stream layer
// that nothing holds any longer.
func (r *streamRun) deleteDLQ(op commitrequest.ConsumerDeleteDLQ) {
	c, t, ok := r.opTenant(op.Consumer, op.Stream, op.HasTenant, op.TenantTypeID, op.Tenant)
	if !ok {
		return
	}
	kvs, ok := r.deadLetters(c, t, op.Items)
	if !ok || !r.prefetchHolds(c, t, kvs, true) {
		return
	}
	for _, kv := range kvs {
		if kv.Key != nil && !r.dropDLQ(c, t, kv) {
			return
		}
	}
	r.putMeta(c)
	r.putCStats(c, t)
}

// prefetchHolds reads the keys that moveHold or release read for the
// events of the DLQ of t, a tenant of c, with the keys and the values of
// kvs: the counts of each position, and, when free is true, the keys that
// freePos reads, whether the Stream or another Consumer holds it. It reads
// every key before it returns, as deadLetters does.
func (r *streamRun) prefetchHolds(c *runConsumer, t *runCTenant, kvs []commitrequest.KeyValue, free bool) bool {
	missing := false
	look := func(key []byte, err error) {
		if err != nil {
			r.err = err
			return
		}
		if _, _, ok := r.lookup(key); !ok {
			missing = true
		}
	}
	for _, kv := range kvs {
		if kv.Key == nil {
			continue
		}
		d, err := keyspace.DecodeConsumerDeadLetter(kv.Value)
		if err != nil {
			r.err = fmt.Errorf("consumer %d: %w", c.id, err)
			return false
		}
		look(keyspace.ConsumerHeldPosKey(c.id, t.tenant, keyspace.HeldByDLQ, d.Event.Pos))
		look(keyspace.ConsumerHeldPosKey(c.id, t.tenant, keyspace.HeldByRedrive, d.Event.Pos))
		if !free || c.workQueue {
			continue
		}
		look(keyspace.StreamBySeqKey(uint64(c.s.id), t.tenant, d.Event.Seq))
		for _, id := range r.set.Match(c.s.id, d.Event.Type) {
			if id != c.id {
				look(keyspace.ConsumerShardMetaKey(id), nil)
				look(keyspace.ConsumerHeldPosKey(id, t.tenant, keyspace.HeldByDLQ, d.Event.Pos))
				look(keyspace.ConsumerHeldPosKey(id, t.tenant, keyspace.HeldByRedrive, d.Event.Pos))
			}
		}
	}
	return r.err == nil && !missing
}

// seekAhead reports whether the last SEEK of a tenant with the counts st
// gives in a later entry the visible event with the visible_at at and the
// sequence number seq: an event after the cursor of its backfill, and with
// a visible_at at or before the commit time of the SEEK.
func seekAhead(st keyspace.ConsumerTenantStats, at int64, seq uint64) bool {
	if !st.HasSeekBackfill || at > st.SeekBackfillUntil {
		return false
	}
	return at > st.SeekBackfillAt || (at == st.SeekBackfillAt && seq > st.SeekBackfillSeq)
}

// seekTakes reports whether the last SEEK of a tenant with the counts st
// takes the event with the visible_at at and the sequence number seq: an
// event at the place of the SEEK or after it.
func seekTakes(st keyspace.ConsumerTenantStats, at int64, seq uint64) bool {
	switch st.SeekFloor {
	case keyspace.SeekFloorTime:
		return at >= st.SeekFloorAt
	case keyspace.SeekFloorSeq:
		return seq >= st.SeekFloorSeq
	case keyspace.SeekFloorNone:
	}
	return true
}

// takesVisible reports whether c takes for t, one of its tenants, the event
// ev that becomes visible: from the place of the last SEEK of t when t had
// one, and else from the start_at of c. An event that the SEEK gives in a
// later entry waits for that entry instead.
func (c *runConsumer) takesVisible(t *runCTenant, ev keyspace.ConsumerEvent) bool {
	if t.stats.SeekEpoch == 0 {
		return c.takes(ev.VisibleAt)
	}
	return seekTakes(t.stats, ev.VisibleAt, ev.Seq) && !seekAhead(t.stats, ev.VisibleAt, ev.Seq)
}

// seek moves the Consumer of op for its tenant to the place of op, as one
// SEEK CONSUMER does. It fails with INVALID_REQUEST on a Consumer of a
// 'WORKQUEUE' Stream.
//
// The SEEK forgets the state of the tenant that it replaces (forget), and
// counts one more SEEK in the counts of the tenant, which the receipts name.
// It keeps its place in the counts: the visible_at or the sequence number
// below which no event that becomes visible later waits for a delivery, and
// the cursor of its backfill, which gives the visible events of the tenant
// from the place up to the events of the commit time, in the order of
// visible_at and seq, at most commitrequest.MaxSeekEvents of them in the
// entry of the SEEK. A ConsumerBackfill gives the rest, and an event that
// becomes visible before the cursor passes it waits for the backfill (see
// takesVisible). The key of the tenant among the tenants whose SEEK goes on
// stays while the backfill does.
func (r *streamRun) seek(op commitrequest.ConsumerSeek) error {
	c, t, ok := r.opTenant(op.Consumer, op.Stream, op.HasTenant, op.TenantTypeID, op.Tenant)
	if !ok {
		return nil
	}
	if c.workQueue {
		return dberr.New(reasons.InvalidRequest, "SEEK CONSUMER takes a consumer of a 'LIMITS' stream, and the stream of the consumer has the retention 'WORKQUEUE'")
	}
	r.ensureMeta(c)
	was := t.stats.HasSeekBackfill
	if !r.forget(c, t) {
		return nil
	}
	st := &t.stats
	if !consumerDefect(defectSeekKeepsReceipts) {
		st.SeekEpoch++
	}
	st.SeekFloor, st.SeekFloorAt, st.SeekFloorSeq = keyspace.SeekFloorNone, 0, 0
	st.HasSeekBackfill, st.SeekBackfillAt, st.SeekBackfillSeq, st.SeekBackfillUntil = true, math.MinInt64, 0, r.now
	switch op.To {
	case commitrequest.SeekEarliest:
	case commitrequest.SeekLatest:
		st.HasSeekBackfill, st.SeekBackfillAt, st.SeekBackfillUntil = false, 0, 0
	case commitrequest.SeekTime:
		st.SeekFloor, st.SeekFloorAt, st.SeekBackfillAt = keyspace.SeekFloorTime, op.TimeMicros, op.TimeMicros
	case commitrequest.SeekSeq:
		st.SeekFloor, st.SeekFloorSeq = keyspace.SeekFloorSeq, op.Seq
	}
	if st.HasSeekBackfill {
		done, ok := r.seekFill(c, t, commitrequest.MaxSeekEvents)
		if !ok {
			return nil
		}
		if done {
			endSeekBackfill(st)
		}
	}
	switch {
	case st.HasSeekBackfill && !was:
		key, err := keyspace.ConsumerSeekKey(c.id, t.tenant)
		if err != nil {
			return err
		}
		r.cput(key, []byte{})
	case !st.HasSeekBackfill && was && !r.delSeekKey(c, t):
		return nil
	}
	r.putMeta(c)
	r.putCStats(c, t)
	return nil
}

// endSeekBackfill clears the cursor of the backfill of a SEEK in st.
func endSeekBackfill(st *keyspace.ConsumerTenantStats) {
	st.HasSeekBackfill, st.SeekBackfillAt, st.SeekBackfillSeq, st.SeekBackfillUntil = false, 0, 0, 0
}

// delSeekKey deletes the key of t, a tenant of c, among the tenants whose
// SEEK goes on.
func (r *streamRun) delSeekKey(c *runConsumer, t *runCTenant) bool {
	key, err := keyspace.ConsumerSeekKey(c.id, t.tenant)
	if err != nil {
		r.err = err
		return false
	}
	r.cdel(key)
	return true
}

// forget deletes the state of c for t, one of its tenants, that a SEEK
// replaces, with one range (keyspace.ConsumerTransientSpan): the events that
// wait for a delivery, the events in process with their deadlines and the
// ordering keys that they hold, the positions that the events that came
// back from the DLQ hold, and the events that the last SEEK does not give.
// The receipts of the deliveries are no longer valid, and the events in
// process leave the count of the shard. The DLQ stays, with the positions
// that it holds, and the lowest held position moves to the lowest of them.
// A position that only an event that came back from the DLQ held, and that
// the Stream no longer holds, is not deleted here: it is below the lowest
// positions that hold it, and leaves with the other dead positions.
func (r *streamRun) forget(c *runConsumer, t *runCTenant) bool {
	if consumerDefect(defectSeekKeepsReceipts) {
		return r.forgetQueue(c, t)
	}
	span, err := keyspace.ConsumerTransientSpan(c.id, t.tenant)
	if err != nil {
		r.err = err
		return false
	}
	st := t.stats
	if c.meta.ShardInflightCount < st.InflightCount || st.HeldCount < st.DLQCount {
		r.err = fmt.Errorf("consumer %d has counts of a tenant that the counts of the shard or of its DLQ do not hold", c.id)
		return false
	}
	c.meta.ShardInflightCount -= st.InflightCount
	for _, k := range slices.Sorted(maps.Keys(r.diff)) {
		if span.Contains([]byte(k)) {
			delete(r.diff, k)
		}
	}
	for _, w := range []*runWindow{t.pending(), t.inflight(), t.timers(), t.redriveHeld()} {
		w.truncate()
	}
	t.scan = nil
	r.truncated = append(r.truncated, span)
	r.writes = append(r.writes, commitrequest.Range{Lower: span.Start, Upper: span.End})
	t.stats.LagCount, t.stats.InflightCount, t.stats.BlockedKeyCount, t.stats.OldestPendingAt = 0, 0, 0, 0
	if st.HeldCount > st.DLQCount {
		r.del(nil, keyspace.StreamShardMinPosKey(uint64(c.s.id), st.MinHeldPos, keyspace.StreamOwnerConsumer(c.id)))
		t.stats.HeldCount = st.DLQCount
		if !r.moveMinHeld(c, t) {
			return false
		}
	}
	part := string(t.part)
	c.truncated[part], c.skips[part], c.touched[part], c.notify = true, nil, true, true
	c.timers = slices.DeleteFunc(c.timers, func(op timerOp) bool { return op.t != nil && op.t.part == part })
	return true
}

// forgetQueue deletes only the events of t, a tenant of c, that wait for a
// delivery, as a SEEK with defectSeekKeepsReceipts does: the events in
// process keep their state and their deadlines.
func (r *streamRun) forgetQueue(c *runConsumer, t *runCTenant) bool {
	span, err := keyspace.ConsumerPendingSpan(c.id, t.tenant)
	if err != nil {
		r.err = err
		return false
	}
	for _, k := range slices.Sorted(maps.Keys(r.diff)) {
		if span.Contains([]byte(k)) {
			delete(r.diff, k)
		}
	}
	t.pending().truncate()
	t.scan = nil
	r.truncated = append(r.truncated, span)
	r.writes = append(r.writes, commitrequest.Range{Lower: span.Start, Upper: span.End})
	t.stats.LagCount, t.stats.OldestPendingAt = 0, 0
	part := string(t.part)
	c.skips[part], c.touched[part], c.notify = nil, true, true
	return true
}

// seekFill gives t, a tenant of c, the next events of the backfill of its
// last SEEK, at most limit of them: the visible events of the tenant after
// the cursor of the backfill, up to the events whose visible_at is the
// commit time of the SEEK, that match the filter of c, are at the place of
// the SEEK or after it, are not in its DLQ, and did not leave its DLQ after
// the SEEK. It moves the cursor past the events that it read, and stops
// when it read maxScan keys in the run. done is true when the backfill
// reached its end. The caller writes the counts of t.
func (r *streamRun) seekFill(c *runConsumer, t *runCTenant, limit int) (done, ok bool) {
	s := c.s
	st, ok := r.tenant(s, t.tenant)
	if !ok {
		return false, false
	}
	if !st.has || st.stats.VisibleCount == 0 {
		return true, true
	}
	added := 0
	for {
		cursor, err := keyspace.StreamByVisibleAtKey(uint64(s.id), t.tenant, t.stats.SeekBackfillAt, t.stats.SeekBackfillSeq)
		if err != nil {
			r.err = err
			return false, false
		}
		entries, next, ok := r.visibleFrom(st, append(cursor, 0))
		if !ok {
			return false, false
		}
		type candidate struct {
			at   int64
			seq  uint64
			take bool
			ev   keyspace.ConsumerEvent
			id   [16]byte
		}
		var cands []candidate
		end, missing := next == nil, false
		for _, e := range entries {
			if next != nil && bytes.Compare(e.Key, next) >= 0 {
				break
			}
			_, _, at, seq, err := keyspace.DecodeStreamByVisibleAtKey(e.Key)
			if err != nil {
				r.err = err
				return false, false
			}
			if at > t.stats.SeekBackfillUntil {
				end = true
				break
			}
			x := candidate{at: at, seq: seq}
			v, err := keyspace.DecodeStreamByVisibleAtValue(e.Value)
			if err != nil {
				r.err = fmt.Errorf("stream %d: %w", s.id, err)
				return false, false
			}
			if seekTakes(t.stats, at, seq) && slices.Contains(r.set.Match(s.id, v.Type), c.id) {
				if x.ev, err = consumerEvent(e.Key, v); err != nil {
					r.err = err
					return false, false
				}
				x.id = v.EventID
				dlq, err := keyspace.ConsumerDLQByIDKey(c.id, t.tenant, v.EventID)
				if err != nil {
					r.err = err
					return false, false
				}
				skip, err := keyspace.ConsumerSeekSkipKey(c.id, t.tenant, at, seq)
				if err != nil {
					r.err = err
					return false, false
				}
				_, inDLQ, ok1 := r.lookup(dlq)
				_, skipped, ok2 := r.lookup(skip)
				missing = missing || !ok1 || !ok2
				x.take = (!inDLQ || consumerDefect(defectSeekRequeuesDLQ)) && !skipped
				if consumerDefect(defectSeekKeepsReceipts) {
					// The events in process kept their state.
					inflight, err := keyspace.ConsumerInflightKey(c.id, t.tenant, v.EventID)
					if err != nil {
						r.err = err
						return false, false
					}
					_, held, ok3 := r.lookup(inflight)
					missing = missing || !ok3
					x.take = x.take && !held
				}
			}
			cands = append(cands, x)
		}
		if missing {
			r.missing = true
			return false, false
		}
		for _, x := range cands {
			if r.scanned >= maxScan || (x.take && added == limit) {
				return false, true
			}
			r.scanned++
			if x.take {
				if !r.addPending(c, t, x.id, x.ev) {
					return false, false
				}
				added++
			}
			t.stats.SeekBackfillAt, t.stats.SeekBackfillSeq = x.at, x.seq
		}
		if end {
			return true, true
		}
		// The keys up to the last key that the window read are done, also
		// when the run deleted them.
		_, _, at, seq, err := keyspace.DecodeStreamByVisibleAtKey(next[:len(next)-1])
		if err != nil {
			r.err = err
			return false, false
		}
		t.stats.SeekBackfillAt, t.stats.SeekBackfillSeq = at, seq
	}
}

// visibleFrom returns the visible events of t, a tenant of a Stream, from
// the key pos of the index by visible_at, as the run changed them, and the
// key from which the events go on after them, or nil when they end there.
func (r *streamRun) visibleFrom(t *runTenant, pos []byte) (entries []commitrequest.KeyValue, next []byte, ok bool) {
	if !r.load(t.byVisible()) {
		return nil, nil, false
	}
	if from, next, holds := windowFrom(t.byVisible(), pos, len(t.byVisible().base)+len(t.byVisible().ins)); holds {
		return from, next, true
	}
	w := newRunWindow(keyspace.Span{Start: pos, End: t.byVisible().span.End})
	r.loads.wantLoose(w.span, walkWindow)
	if !r.load(w) {
		return nil, nil, false
	}
	from, next, holds := windowFrom(w, pos, walkWindow)
	if !holds {
		r.err = fmt.Errorf("a window of the visible events from a key holds no key from it")
		return nil, nil, false
	}
	for _, e := range from {
		if d, in := r.diff[string(e.Key)]; !in || !d.del {
			entries = append(entries, e)
		}
	}
	for _, ins := range t.byVisible().ins {
		if bytes.Compare(ins.Key, pos) >= 0 && (next == nil || bytes.Compare(ins.Key, next) < 0) {
			i, found := slices.BinarySearchFunc(entries, ins.Key, compareEntry)
			if found {
				entries[i] = ins
			} else {
				entries = slices.Insert(entries, i, ins)
			}
		}
	}
	return entries, next, true
}

// seekBackfill takes a step of the backfills of the SEEKs of c: it gives the
// first tenant among the tenants whose SEEK goes on its next events, at
// most commitrequest.MaxBackfilledEvents of them, and ends the backfill of
// the tenant when it reaches its end: it deletes the key of the tenant
// among them, and the keys of the events that left the DLQ, which the
// backfill no longer reads. The run has More while a tenant had a backfill.
func (r *streamRun) seekBackfill(c *runConsumer) {
	w := newRunWindow(keyspace.ConsumerSeekSpan(c.id))
	r.loads.wantLoose(w.span, 1)
	kv, found, ok := r.first(w)
	if !ok || !found {
		return
	}
	_, tenant, err := keyspace.DecodeConsumerSeekKey(kv.Key)
	if err != nil {
		r.err = err
		return
	}
	t, ok := r.ctenant(c, tenant)
	if !ok {
		return
	}
	if !t.stats.HasSeekBackfill {
		r.err = fmt.Errorf("consumer %d has a tenant among the tenants whose SEEK goes on, and its counts have no backfill", c.id)
		return
	}
	r.more = true
	done, ok := r.seekFill(c, t, commitrequest.MaxBackfilledEvents)
	if !ok {
		return
	}
	// The cursor moved, or the backfill ended: events that waited after the
	// cursor can be delivered now.
	c.notify = true
	if done {
		skip, err := keyspace.ConsumerSeekSkipSpan(c.id, t.tenant)
		if err != nil {
			r.err = err
			return
		}
		r.truncated = append(r.truncated, skip)
		r.writes = append(r.writes, commitrequest.Range{Lower: skip.Start, Upper: skip.End})
		endSeekBackfill(&t.stats)
		r.cdel(kv.Key)
	}
	r.putCStats(c, t)
}

// unparkInPlan prevents an earlier decision in the same run from parking
// part after a subsequent operation in the run unblocked it.
func (c *runConsumer) unparkInPlan(part string) {
	if c.plan == nil {
		return
	}
	if c.plan.unparked == nil {
		c.plan.unparked = map[string]bool{}
	}
	c.plan.unparked[part] = true
}

// redeliverRecord delivers again the event id of t, a tenant of c, whose
// redelivery record f is due.
func (r *streamRun) redeliverRecord(c *runConsumer, t *runCTenant, id [16]byte, f keyspace.ConsumerInflight) bool {
	if c.usedDue == nil {
		c.usedDue = map[[16]byte]bool{}
	}
	c.usedDue[id] = true
	old := f.DueAt
	f.RetryWaiting, f.DueAt, f.AckWaitMicros, f.DeliveredAt = false, r.now+c.def.AckWaitMicros, c.def.AckWaitMicros, r.now
	f.Token, f.DeliverCount = randomUint64(), f.DeliverCount+1
	if !r.putInflight(c, t, id, f, old, true) {
		return false
	}
	return r.delivered(c, t, id, f)
}

func (c *runConsumer) firstDue(part string) *timer {
	due := c.sched.due
	i, _ := slices.BinarySearchFunc(due, part, func(t *timer, p string) int {
		if t.part < p {
			return -1
		}
		return 1
	})
	for ; i < len(due) && due[i].part == part; i++ {
		if !c.usedDue[due[i].id] {
			return due[i]
		}
	}
	return nil
}

func (c *runConsumer) hasUnusedDue() bool {
	return len(c.usedDue) < len(c.sched.due)
}

// deliverPending delivers the event of t, a tenant of c, that waits for a
// delivery with the key and the value of kv.
func (r *streamRun) deliverPending(c *runConsumer, t *runCTenant, kv commitrequest.KeyValue) bool {
	_, _, pos, id, err := keyspace.DecodeConsumerPendingKey(kv.Key)
	if err != nil {
		r.err = err
		return false
	}
	p, err := keyspace.DecodeConsumerPending(kv.Value)
	if err != nil {
		r.err = fmt.Errorf("consumer %d: %w", c.id, err)
		return false
	}
	if !r.removePending(c, t, kv.Key, pos.QueuedAt) {
		return false
	}
	f := keyspace.ConsumerInflight{
		Event: p.Event, DueAt: r.now + c.def.AckWaitMicros, AckWaitMicros: c.def.AckWaitMicros, DeliveredAt: r.now,
		Token: randomUint64(), DeliverCount: 1, RedriveCount: p.RedriveCount, FromRedrive: p.FromRedrive,
		HasLastError: p.HasLastError, LastError: p.LastError,
	}
	if f.Event.HasOrderingKey {
		lock, err := keyspace.ConsumerOrderingKey(c.id, t.tenant, f.Event.OrderingKey)
		if err != nil {
			r.err = err
			return false
		}
		r.cput(lock, keyspace.EncodeStreamEventIDValue(id))
		t.stats.BlockedKeyCount++
	}
	t.stats.InflightCount++
	c.meta.ShardInflightCount++
	r.putMeta(c)
	r.putCStats(c, t)
	if !r.putInflight(c, t, id, f, 0, false) {
		return false
	}
	return r.delivered(c, t, id, f)
}

// delivered records the delivery of the event id of t, a tenant of c, with
// the record f, for the answer.
func (r *streamRun) delivered(c *runConsumer, t *runCTenant, id [16]byte, f keyspace.ConsumerInflight) bool {
	receipt, err := keyspace.EncodeReceipt(keyspace.Receipt{
		Kind: keyspace.ReceiptDelivery, ObjectID: c.id, EventID: id, SeekEpoch: t.stats.SeekEpoch, Token: f.Token, Tenant: t.tenant,
	})
	if err != nil {
		r.err = err
		return false
	}
	tn, has := t.tenant.ID()
	ev := f.Event
	r.deliveries = append(r.deliveries, commitrequest.Delivery{
		Stream: c.s.id, Pos: ev.Pos, EventID: id, HasTenant: has, TenantTypeID: t.tenant.TypeID(), Tenant: tn, Seq: ev.Seq, EmittedAt: ev.EmittedAt,
		Type: ev.Type, HasOrderingKey: ev.HasOrderingKey, OrderingKey: ev.OrderingKey,
		DeliverCount: f.DeliverCount, RedriveCount: f.RedriveCount, AckWaitMicros: f.AckWaitMicros, Receipt: receipt,
	})
	c.counts.Delivered++
	return true
}

// scanResult is what the scan of a tenant for the oldest event that a
// delivery can take found.
type scanResult uint8

const (
	// scanFound found the event.
	scanFound scanResult = iota + 1
	// scanNone found that every event that waits has an ordering key that
	// an event in process holds.
	scanNone
	// scanPaused reached maxScan before finding either, and resumes from
	// its cursor in the next decision.
	scanPaused
)

// skipOf returns the pending-scan cursor of the ring-mode member part of c.
func (c *runConsumer) skipOf(part string) []byte {
	if skip, ok := c.skips[part]; ok {
		return skip
	}
	if st := c.sched.members[part]; st != nil {
		return st.skip
	}
	return nil
}

// pendingAfterTimer reports whether the event that waits for a delivery
// with the key key comes after the event of the retry timer tm, whose place
// is its place by visible_at and seq.
func pendingAfterTimer(key []byte, tm *timer) (bool, error) {
	_, _, pos, id, err := keyspace.DecodeConsumerPendingKey(key)
	if err != nil {
		return false, err
	}
	switch {
	case pos.QueuedAt != tm.visibleAt:
		return pos.QueuedAt > tm.visibleAt, nil
	case pos.Gen != 0:
		return true, nil
	case pos.Seq != tm.seq:
		return pos.Seq > tm.seq, nil
	}
	return bytes.Compare(id[:], tm.id[:]) > 0, nil
}

// unlockedHead returns the oldest event of t, a tenant of c, that waits for a
// delivery and whose ordering key no event in process holds, scanning from
// start and stopping early if before is non-nil and every remaining pending
// event is newer than before. While the SEEK of t gives events in later
// entries, an event after the cursor of its backfill waits for them: the
// scan stops there too (seekGate). nextSkip is the cursor past the held
// events scanned so far.
func (r *streamRun) unlockedHead(c *runConsumer, t *runCTenant, start []byte, before *timer) (kv commitrequest.KeyValue, nextSkip []byte, res scanResult, ok bool) {
	pos := start
	newest := consumerDefect(defectOutOfOrder)
	gate, err := seekGate(c, t)
	if err != nil {
		r.err = err
		return kv, nil, 0, false
	}
	for {
		entries, next, ok := r.pendingFrom(t, pos)
		if !ok {
			return kv, nil, 0, false
		}
		var found *commitrequest.KeyValue
		for _, e := range entries {
			if gate != nil && bytes.Compare(e.Key, gate) > 0 {
				if found != nil {
					return *found, append(bytes.Clone(found.Key), 0), scanFound, true
				}
				return kv, pos, scanNone, true
			}
			if before != nil {
				after, err := pendingAfterTimer(e.Key, before)
				if err != nil {
					r.err = fmt.Errorf("consumer %d: %w", c.id, err)
					return kv, nil, 0, false
				}
				if after {
					return kv, pos, scanNone, true
				}
			}
			if r.scanned >= maxScan {
				r.more = true
				return kv, e.Key, scanPaused, true
			}
			r.scanned++
			p, err := keyspace.DecodeConsumerPending(e.Value)
			if err != nil {
				r.err = fmt.Errorf("consumer %d: %w", c.id, err)
				return kv, nil, 0, false
			}
			free := !p.Event.HasOrderingKey || t.stats.BlockedKeyCount == 0 || consumerDefect(defectIgnoresOrderingKey)
			if !free {
				lock, err := keyspace.ConsumerOrderingKey(c.id, t.tenant, p.Event.OrderingKey)
				if err != nil {
					r.err = err
					return kv, nil, 0, false
				}
				_, locked, ok := r.lookup(lock)
				if !ok {
					return kv, nil, 0, false
				}
				free = !locked
			}
			if free && newest {
				found = &e
				continue
			}
			if free {
				return e, append(bytes.Clone(e.Key), 0), scanFound, true
			}
			pos = append(bytes.Clone(e.Key), 0)
		}
		if found != nil {
			return *found, append(bytes.Clone(found.Key), 0), scanFound, true
		}
		if next == nil {
			return kv, pos, scanNone, true
		}
		pos = next
	}
}

// seekGate returns the last key of the events of t, a tenant of c, that wait
// for a delivery and that a delivery can take while the SEEK of t gives
// events in later entries: the events at the place of the cursor of its
// backfill or before it. The events after it, which became visible or came
// back from the DLQ after the SEEK, have later places, and wait until the
// backfill ends, so that the tenant and each ordering key deliver in the
// order of the places. It returns nil when t has no such backfill.
func seekGate(c *runConsumer, t *runCTenant) ([]byte, error) {
	if !t.stats.HasSeekBackfill {
		return nil, nil
	}
	pos := keyspace.ConsumerQueuePos{QueuedAt: t.stats.SeekBackfillAt, Seq: t.stats.SeekBackfillSeq}
	return keyspace.ConsumerPendingKey(c.id, t.tenant, pos, [16]byte(bytes.Repeat([]byte{0xff}, 16)))
}

// pendingFrom returns the events of t that wait for a delivery from the key
// pos, or from the oldest for nil, as the run changed them, and the key from
// which the events go on after them, or nil when they end there.
func (r *streamRun) pendingFrom(t *runCTenant, pos []byte) (entries []commitrequest.KeyValue, next []byte, ok bool) {
	if !r.load(t.pending()) {
		return nil, nil, false
	}
	if from, next, holds := windowFrom(t.pending(), pos, len(t.pending().base)+len(t.pending().ins)); holds {
		return from, next, true
	}
	if w := t.scan; w == nil || bytes.Compare(pos, w.span.Start) < 0 {
		t.scan = newRunWindow(keyspace.Span{Start: pos, End: t.pending().span.End})
		r.loads.wantLoose(t.scan.span, walkWindow)
	}
	if !r.load(t.scan) {
		return nil, nil, false
	}
	from, next, holds := windowFrom(t.scan, pos, walkWindow)
	if !holds {
		t.scan = nil
		return r.pendingFrom(t, pos)
	}
	for _, e := range from {
		if d, in := r.diff[string(e.Key)]; !in || !d.del {
			entries = append(entries, e)
		}
	}
	for _, ins := range t.pending().ins {
		if bytes.Compare(ins.Key, pos) >= 0 && (next == nil || bytes.Compare(ins.Key, next) < 0) {
			i, found := slices.BinarySearchFunc(entries, ins.Key, compareEntry)
			if found {
				entries[i] = ins
			} else {
				entries = slices.Insert(entries, i, ins)
			}
		}
	}
	return entries, next, true
}

// windowFrom returns the keys of the loaded window w from pos, or from its
// start for nil, at most n of them, and the key after the keys that it
// loaded, or nil when they end the range. holds is false when w loaded no
// key at pos or after it and the range goes on.
func windowFrom(w *runWindow, pos []byte, n int) (entries []commitrequest.KeyValue, next []byte, holds bool) {
	all := w.peek(n)
	done := w.complete || w.truncated
	var last []byte
	if len(w.base) > 0 {
		last = w.base[len(w.base)-1].Key
	}
	if !done && pos != nil && (last == nil || bytes.Compare(pos, last) > 0) {
		return nil, nil, false
	}
	for _, e := range all {
		if pos == nil || bytes.Compare(e.Key, pos) >= 0 {
			entries = append(entries, e)
		}
	}
	if done {
		return entries, nil, true
	}
	return entries, append(bytes.Clone(last), 0), true
}

// pickResult is what a visit of a tenant in a decision of the deliveries did.
type pickResult uint8

const (
	// picked delivered an event of the tenant.
	picked pickResult = iota + 1
	// blocked found events that wait, none of which can be delivered now.
	blocked
	// idle found nothing that waits.
	idle
	// paused reached maxScan before knowing whether an event after the held
	// prefix can be delivered.
	paused
)

// pick delivers at most one event of tenant of c: the candidate with the
// smallest place among its due redeliveries and, when both in-process caps
// have room for a first delivery, its first pending event whose ordering key
// is free. A redelivery has the place of its event by visible_at and seq.
func (r *streamRun) pick(c *runConsumer, tenant keyspace.Tenant, startSkip []byte) (res pickResult, nextSkip []byte, ok bool) {
	t, ok := r.ctenant(c, tenant)
	if !ok {
		return 0, nil, false
	}
	if !t.has {
		return idle, nil, true
	}
	shardCap := r.c.cons.maxShardInflight
	capBlocks := testport.Enabled && testport.Defect(defectCapBlocksRedelivery)
	free := c.meta.ShardInflightCount < shardCap && (!t.tenant.HasTenant() || t.stats.InflightCount < c.def.MaxInflightPerTenant || consumerDefect(defectIgnoresMaxInflight))
	var dueTm *timer
	var dueRec keyspace.ConsumerInflight
	if t.stats.InflightCount > 0 && (!capBlocks || free) {
		if tm := c.firstDue(string(t.part)); tm != nil {
			rec, exists, ok := r.inflightOf(c, t, tm.id)
			if !ok {
				return 0, nil, false
			}
			if exists && rec.RetryWaiting {
				dueTm, dueRec = tm, rec
			}
		}
	}
	if free && t.stats.LagCount > 0 {
		head, skip, sres, ok := r.unlockedHead(c, t, startSkip, dueTm)
		if !ok {
			return 0, nil, false
		}
		switch sres {
		case scanPaused:
			return paused, skip, true
		case scanFound:
			if !r.deliverPending(c, t, head) {
				return 0, nil, false
			}
			if t.stats.LagCount == 0 {
				skip = nil
			}
			return picked, skip, true
		case scanNone:
			if dueTm != nil {
				if !r.redeliverRecord(c, t, dueTm.id, dueRec) {
					return 0, nil, false
				}
				return picked, skip, true
			}
			return blocked, skip, true
		}
	}
	if dueTm != nil {
		if !r.redeliverRecord(c, t, dueTm.id, dueRec) {
			return 0, nil, false
		}
		return picked, startSkip, true
	}
	if t.stats.LagCount > 0 {
		return blocked, startSkip, true
	}
	return idle, nil, true
}

// deliverDueFrom redelivers due retry timers of c in cyclic tenant-part order
// starting from turn while ShardInflightCount is at the shard limit, up to
// limit total deliveries in the run.
func (r *streamRun) deliverDueFrom(c *runConsumer, turn string, limit int) (nextCursor []byte, hasCursor bool, ok bool) {
	capBlocks := testport.Enabled && testport.Defect(defectCapBlocksRedelivery)
	if !c.hasUnusedDue() || capBlocks {
		return nil, false, true
	}
	due := c.sched.due
	idx, _ := slices.BinarySearchFunc(due, turn, func(t *timer, p string) int {
		if t.part < p {
			return -1
		}
		return 1
	})
	var parts []string
	collect := func(lo, hi int) {
		for i := lo; i < hi; i++ {
			if c.usedDue[due[i].id] {
				continue
			}
			if len(parts) == 0 || parts[len(parts)-1] != due[i].part {
				parts = append(parts, due[i].part)
			}
		}
	}
	collect(idx, len(due))
	collect(0, idx)
	for _, part := range parts[:min(len(parts), max(limit-len(r.deliveries), 1))] {
		tenant, err := keyspace.DecodeStreamTenantPart([]byte(part))
		if err != nil {
			r.err = err
			return nil, false, false
		}
		if _, in := c.byPart[part]; !in {
			skey, err := keyspace.ConsumerTenantStatsKey(c.id, tenant)
			if err != nil {
				r.err = err
				return nil, false, false
			}
			r.lookup(skey)
		}
		if tm := c.firstDue(part); tm != nil {
			ikey, err := keyspace.ConsumerInflightKey(c.id, tenant, tm.id)
			if err != nil {
				r.err = err
				return nil, false, false
			}
			r.lookup(ikey)
		}
	}
	if r.missing {
		return nil, false, false
	}
	for i := 0; i < len(parts) && len(r.deliveries) < limit; i++ {
		part := parts[i]
		tm := c.firstDue(part)
		if tm == nil {
			continue
		}
		tenant, err := keyspace.DecodeStreamTenantPart([]byte(part))
		if err != nil {
			r.err = err
			return nil, false, false
		}
		t, ok := r.ctenant(c, tenant)
		if !ok {
			return nil, false, false
		}
		rec, exists, ok := r.inflightOf(c, t, tm.id)
		if !ok {
			return nil, false, false
		}
		if exists && rec.RetryWaiting {
			if !r.redeliverRecord(c, t, tm.id, rec) {
				return nil, false, false
			}
		} else {
			if c.usedDue == nil {
				c.usedDue = map[[16]byte]bool{}
			}
			c.usedDue[tm.id] = true
		}
		nextCursor, hasCursor = tenantAfterCursor(c.id, part), true
		if c.firstDue(part) != nil {
			parts = append(parts, part)
		}
	}
	if c.hasUnusedDue() {
		r.more = true
	}
	return nextCursor, hasCursor, true
}

// deliver makes the deliveries of op.
func (r *streamRun) deliver(op commitrequest.ConsumerDeliver) {
	c, ok := r.consumerOf(op.Consumer, op.Stream)
	if !ok || c == nil || c.sched.dropping || !c.metaHas || !c.meta.BackfillDone {
		return
	}
	s := c.sched
	if !s.loaded {
		r.walkConsumer(c)
		return
	}
	r.c.cons.classify(s, r.now)
	if len(s.expired) > 0 {
		if expiryHeld() {
			return
		}
		r.more = true
		r.expireDeliveries(c, maxConsumerChanges)
		return
	}
	limit := min(max(op.Max, 1), commitrequest.MaxDeliveredEvents)
	if c.meta.ShardInflightCount >= r.c.cons.maxShardInflight {
		cur, has, ok := r.deliverDueFrom(c, ringTurn(c.id, s.cursor), limit)
		if !ok {
			return
		}
		c.plan = &ringPlan{cursor: cur, hasCursor: has}
		return
	}
	if s.overflow {
		r.deliverWalking(c, limit)
		return
	}
	r.deliverRing(c, limit)
}

// deliverRing makes the deliveries of c, at most limit, from its key-ordered
// ring of active tenants: one event of each member in cyclic key order from
// cursor. A member with events that wait and none that a delivery can take
// parks. When the decision holds the whole ring, a member that delivered
// takes another turn after the rest of the ring.
func (r *streamRun) deliverRing(c *runConsumer, limit int) {
	s := c.sched
	shardCap := r.c.cons.maxShardInflight
	visitCap := r.c.cons.maxVisits
	turn := ringTurn(c.id, s.cursor)
	q := s.ring.collectFrom(turn, limit+visitCap)
	whole := len(q) == s.ring.count
	if len(q) == 0 {
		return
	}
	if !r.prefetchMembers(c, q[:min(len(q), limit)]) {
		return
	}
	plan := &ringPlan{}
	nextCursor := s.cursor
	hasCursor := false
	visits := 0
	for i := 0; i < len(q) && len(r.deliveries) < limit; i++ {
		if c.meta.ShardInflightCount >= shardCap {
			dueTurn := turn
			if hasCursor {
				dueTurn = ringTurn(c.id, nextCursor)
			}
			cur, has, ok := r.deliverDueFrom(c, dueTurn, limit)
			if !ok {
				return
			}
			if has {
				nextCursor, hasCursor = cur, true
			}
			break
		}
		st := q[i]
		if visits++; visits > visitCap || r.scanned >= maxScan {
			nextCursor, hasCursor = tenantStartCursor(c.id, st.part), true
			r.more = true
			break
		}
		tenant, err := keyspace.DecodeStreamTenantPart([]byte(st.part))
		if err != nil {
			r.err = err
			return
		}
		res, nextSkip, ok := r.pick(c, tenant, c.skipOf(st.part))
		if !ok {
			return
		}
		c.skips[st.part] = nextSkip
		if res == paused {
			nextCursor, hasCursor = nextSkip, true
			r.more = true
			break
		}
		if res == picked && consumerDefect(defectStarvesTenants) {
			i--
			continue
		}
		nextCursor, hasCursor = tenantAfterCursor(c.id, st.part), true
		switch {
		case res == blocked && c.meta.ShardInflightCount < shardCap:
			plan.parked = append(plan.parked, st)
		case res == picked && whole:
			q = append(q, st)
		}
	}
	capBlocks := testport.Enabled && testport.Defect(defectCapBlocksRedelivery)
	if len(r.deliveries) == limit && (c.meta.ShardInflightCount < shardCap || (c.hasUnusedDue() && !capBlocks)) {
		r.more = true
	}
	plan.cursor, plan.hasCursor = nextCursor, hasCursor
	c.plan = plan
}

// deliverWalking makes the deliveries of c, at most limit, when its scheduler
// is over the member budget: it walks the tenants of c in KV in key order
// from cursor, at most once round, and delivers one event of each. When a
// tenant's held-run scan reaches maxScan, cursor stays at that 0x02 pending
// key so the next decision resumes there. Zero-delivery walks answer
// More=false once an unbroken sweep with no state change and no newly due
// timer covers the whole key range of c.
func (r *streamRun) deliverWalking(c *runConsumer, limit int) {
	s := c.sched
	group := keyspace.ConsumerStateGroupSpan(c.id)
	from := s.cursor
	if len(from) == 0 {
		from = group.Start
	}
	roundStart := from
	midTenant, midPart, isMid := pendingCursor(c.id, from)
	if isMid {
		roundStart = tenantStartCursor(c.id, midPart)
	}
	idle, idleWrapped := s.idle, s.idleWrapped
	if len(idle) == 0 {
		idle, idleWrapped = from, false
	}
	shardCap := r.c.cons.maxShardInflight
	pos, wrapped, busy, round := from, false, false, false
	if isMid {
		if !r.prefetchTenantAt(c, midPart, midTenant, pos) {
			return
		}
		res, nextSkip, ok := r.pick(c, midTenant, pos)
		if !ok {
			return
		}
		if res == paused {
			pos, busy = nextSkip, true
			r.more = true
		} else {
			pos = tenantAfterCursor(c.id, midPart)
		}
		if idleWrapped && bytes.Compare(pos, idle) >= 0 {
			round = true
		}
	}
	for reads := 0; len(r.deliveries) < limit && !busy && !round; reads++ {
		if c.meta.ShardInflightCount >= shardCap {
			cur, has, ok := r.deliverDueFrom(c, ringTurn(c.id, pos), limit)
			if !ok {
				return
			}
			if has {
				pos = cur
			}
			break
		}
		end := group.End
		if wrapped {
			end = roundStart
		}
		if bytes.Compare(pos, end) >= 0 {
			if wrapped {
				pos = roundStart
				if idleWrapped && bytes.Compare(pos, idle) >= 0 {
					round = true
				}
				break
			}
			if idleWrapped {
				pos, round = group.Start, true
				break
			}
			wrapped, idleWrapped, pos = true, true, group.Start
			if bytes.Compare(pos, idle) >= 0 {
				round = true
				break
			}
			continue
		}
		if reads == walkReads || r.scanned >= maxScan {
			r.more = true
			break
		}
		w := newRunWindow(keyspace.Span{Start: pos, End: end})
		r.loads.wantLoose(w.span, walkWindow)
		if !r.load(w) {
			return
		}
		entries, moreEntries := r.walkEntries(w)
		next, tenants, err := walkStep(c.id, entries, pos, moreEntries)
		if err != nil {
			r.err = err
			return
		}
		if !r.prefetchTenants(c, tenants) {
			return
		}
		hitShardCap := false
		for _, wt := range tenants {
			if c.meta.ShardInflightCount >= shardCap {
				cur, has, ok := r.deliverDueFrom(c, wt.part, limit)
				if !ok {
					return
				}
				if has {
					next = cur
				} else {
					next = wt.start
				}
				hitShardCap = true
				break
			}
			if len(r.deliveries) == limit || r.scanned >= maxScan {
				next = wt.start
				r.more = true
				break
			}
			r.scanned++
			res, nextSkip, ok := r.pick(c, wt.tenant, nil)
			if !ok {
				return
			}
			if res == paused {
				next, busy = nextSkip, true
				r.more = true
				break
			}
		}
		if hitShardCap {
			pos = next
			break
		}
		if next == nil {
			if wrapped {
				pos = roundStart
				if idleWrapped && bytes.Compare(pos, idle) >= 0 {
					round = true
				}
				break
			}
			if idleWrapped {
				pos, round = group.Start, true
				break
			}
			wrapped, idleWrapped, next = true, true, group.Start
		}
		pos = next
		if idleWrapped && bytes.Compare(pos, idle) >= 0 {
			round = true
			break
		}
	}
	plan := &ringPlan{cursor: pos, hasCursor: true}
	switch {
	case c.meta.ShardInflightCount >= shardCap:
		capBlocks := testport.Enabled && testport.Defect(defectCapBlocksRedelivery)
		r.more = c.hasUnusedDue() && !capBlocks
	case len(r.deliveries) > 0:
		r.more = true
	case round:
		r.more = false
	default:
		r.more = true
		plan.idle, plan.idleWrapped = idle, idleWrapped
	}
	c.plan = plan
}

// walkEntries returns up to walkWindow live entries of w after applying any
// writes and range truncations that the current run already recorded, and
// whether the span can hold further keys after them.
func (r *streamRun) walkEntries(w *runWindow) (entries []commitrequest.KeyValue, more bool) {
	raw := w.peek(walkWindow)
	more = !w.complete || len(raw) == walkWindow
	if len(r.diff) == 0 && len(r.truncated) == 0 {
		return raw, more
	}
	var upper []byte
	if more && len(raw) > 0 {
		upper = append(bytes.Clone(raw[len(raw)-1].Key), 0)
	} else {
		upper = w.span.End
	}
	isTrunc := func(key []byte) bool {
		for _, sp := range r.truncated {
			if sp.Contains(key) {
				return true
			}
		}
		return false
	}
	for _, e := range raw {
		if d, in := r.diff[string(e.Key)]; in {
			if !d.del {
				entries = append(entries, commitrequest.KeyValue{Key: e.Key, Value: d.value})
			}
			continue
		}
		if !isTrunc(e.Key) {
			entries = append(entries, e)
		}
	}
	for _, k := range slices.Sorted(maps.Keys(r.diff)) {
		d := r.diff[k]
		if d.del {
			continue
		}
		kb := []byte(k)
		if bytes.Compare(kb, w.span.Start) < 0 || bytes.Compare(kb, upper) >= 0 {
			continue
		}
		i, found := slices.BinarySearchFunc(entries, kb, compareEntry)
		if !found {
			entries = slices.Insert(entries, i, commitrequest.KeyValue{Key: kb, Value: d.value})
		}
	}
	return entries, more
}

// prefetchTenants asks for the counts, first due redelivery record, and first
// pending events of each walked tenant of c all at once.
func (r *streamRun) prefetchTenants(c *runConsumer, tenants []stepTenant) bool {
	for _, wt := range tenants {
		if _, ok := c.byPart[wt.part]; ok {
			continue
		}
		key, err := keyspace.ConsumerTenantStatsKey(c.id, wt.tenant)
		if err != nil {
			r.err = err
			return false
		}
		r.lookup(key)
		if tm := c.firstDue(wt.part); tm != nil {
			if ikey, err := keyspace.ConsumerInflightKey(c.id, wt.tenant, tm.id); err == nil {
				r.lookup(ikey)
			}
		}
		if wt.stats.LagCount > 0 && !r.prefetchPending(c, wt.tenant, nil) {
			return false
		}
	}
	return !r.missing
}

func (r *streamRun) prefetchTenantAt(c *runConsumer, part string, tenant keyspace.Tenant, skip []byte) bool {
	if _, ok := c.byPart[part]; !ok {
		key, err := keyspace.ConsumerTenantStatsKey(c.id, tenant)
		if err != nil {
			r.err = err
			return false
		}
		r.lookup(key)
	}
	if tm := c.firstDue(part); tm != nil {
		if ikey, err := keyspace.ConsumerInflightKey(c.id, tenant, tm.id); err == nil {
			r.lookup(ikey)
		}
	}
	if !r.prefetchPending(c, tenant, skip) {
		return false
	}
	return !r.missing
}

// prefetchMembers asks for the counts, first due redelivery record, and first
// pending events of each member of q all at once.
func (r *streamRun) prefetchMembers(c *runConsumer, q []*schedTenant) bool {
	for _, st := range q {
		if _, ok := c.byPart[st.part]; ok {
			continue
		}
		tenant, err := keyspace.DecodeStreamTenantPart([]byte(st.part))
		if err != nil {
			r.err = err
			return false
		}
		key, err := keyspace.ConsumerTenantStatsKey(c.id, tenant)
		if err != nil {
			r.err = err
			return false
		}
		r.lookup(key)
		if tm := c.firstDue(st.part); tm != nil {
			if ikey, err := keyspace.ConsumerInflightKey(c.id, tenant, tm.id); err == nil {
				r.lookup(ikey)
			}
		}
		if st.lag && !r.prefetchPending(c, tenant, c.skipOf(st.part)) {
			return false
		}
	}
	return !r.missing
}

// prefetchPending asks for the first events that wait for a delivery of
// tenant of c, starting from skip when non-nil.
func (r *streamRun) prefetchPending(c *runConsumer, tenant keyspace.Tenant, skip []byte) bool {
	span, err := keyspace.ConsumerPendingSpan(c.id, tenant)
	if err != nil {
		r.err = err
		return false
	}
	if len(skip) > 0 {
		span.Start = skip
		r.loads.wantLoose(span, walkWindow)
	}
	r.load(newRunWindow(span))
	return true
}

// stepTenant is a tenant that a step of a walk over the state of a Consumer
// passed: its tenant part, its counts, and the first key of its keys and the
// key after them.
type stepTenant struct {
	part       string
	tenant     keyspace.Tenant
	stats      keyspace.ConsumerTenantStats
	start, end []byte
}

// walkStep reads entries, the keys of the state of the Consumer id from pos
// on: it returns each tenant whose counts they hold, and the key of the walk
// after them, or nil when the keys end there. more is true when the keys of
// the state go on after entries. The first key of the state of a tenant is
// its counts, and the keys of the state of the shard are among the keys of
// no tenant, which come after the keys of every tenant.
func walkStep(id uint64, entries []commitrequest.KeyValue, pos []byte, more bool) (next []byte, tenants []stepTenant, err error) {
	next = pos
	for _, e := range entries {
		if bytes.Compare(e.Key, next) < 0 {
			continue
		}
		_, tenant, rest, err := keyspace.DecodeConsumerStatePrefix(e.Key)
		if err != nil {
			return nil, nil, fmt.Errorf("consumer %d: %w", id, err)
		}
		if len(rest) == 0 {
			return nil, nil, fmt.Errorf("consumer %d has a key of its state with no mark", id)
		}
		if tail := keyspace.ConsumerShardTailSpan(id); tail.Contains(e.Key) {
			next = tail.End
			continue
		}
		if !tenant.HasTenant() && rest[0] == 0x00 {
			next = append(bytes.Clone(e.Key), 0)
			continue
		}
		if rest[0] != 0x01 {
			return nil, nil, fmt.Errorf("consumer %d has a tenant whose first key of its state is not its counts", id)
		}
		st, err := keyspace.DecodeConsumerTenantStats(e.Value)
		if err != nil {
			return nil, nil, fmt.Errorf("consumer %d: %w", id, err)
		}
		part, err := keyspace.EncodeStreamTenantPart(tenant)
		if err != nil {
			return nil, nil, err
		}
		partStr := string(part)
		start, end := tenantStartCursor(id, partStr), tenantAfterCursor(id, partStr)
		tenants = append(tenants, stepTenant{part: partStr, tenant: tenant, stats: st, start: start, end: end})
		next = end
	}
	if !more {
		return nil, tenants, nil
	}
	return next, tenants, nil
}

// walkConsumer takes a step of the walk over the tenants of c, which loads
// its scheduler: it reads the counts of the tenants and the deadlines of
// their events in delivery or waiting for a redelivery. The run applies the
// step after it ends, so More is true: the next run of the operation goes on
// with the walk, or with the operation on the loaded scheduler.
func (r *streamRun) walkConsumer(c *runConsumer) {
	r.more = true
	s := c.sched
	group := keyspace.ConsumerStateGroupSpan(c.id)
	pos := s.walk
	if pos == nil {
		pos = group.Start
	}
	res := &walkResult{}
	for reads := 0; ; reads++ {
		if reads == walkReads {
			res.next = pos
			r.more = true
			break
		}
		w := newRunWindow(keyspace.Span{Start: pos, End: group.End})
		r.loads.wantLoose(w.span, walkWindow)
		if !r.load(w) {
			return
		}
		entries := w.peek(walkWindow)
		next, tenants, err := walkStep(c.id, entries, pos, !w.complete || len(entries) == walkWindow)
		if err != nil {
			r.err = err
			return
		}
		missing := false
		for _, wt := range tenants {
			obs := walkTenant{part: wt.part, lag: wt.stats.LagCount > 0}
			if wt.stats.InflightCount > 0 {
				span, err := keyspace.ConsumerInflightSpan(c.id, wt.tenant)
				if err != nil {
					r.err = err
					return
				}
				iw := newRunWindow(span)
				n := int(min(wt.stats.InflightCount, MaxShardInflight)) + 1
				r.loads.wantWindow(span, n)
				if !r.load(iw) {
					missing = true
					continue
				}
				for _, e := range iw.peek(n) {
					_, _, id, err := keyspace.DecodeConsumerInflightKey(e.Key)
					if err != nil {
						r.err = err
						return
					}
					f, err := keyspace.DecodeConsumerInflight(e.Value)
					if err != nil {
						r.err = fmt.Errorf("consumer %d: %w", c.id, err)
						return
					}
					obs.timers = append(obs.timers, &timer{
						id: id, part: wt.part, due: f.DueAt, visibleAt: f.Event.VisibleAt, seq: f.Event.Seq, retry: f.RetryWaiting, index: -1,
					})
				}
			}
			res.tenants = append(res.tenants, obs)
		}
		if missing {
			r.missing = true
			return
		}
		if next == nil {
			res.done = true
			break
		}
		pos = next
	}
	c.walk = res
}

// expireDeliveries ends the deliveries of c whose ack_wait passed, at most
// limit of them: each waits for a redelivery that is due at once, or moves
// to the DLQ when its deliveries reached max_deliver.
func (r *streamRun) expireDeliveries(c *runConsumer, limit int) bool {
	for i, x := range c.sched.expired {
		if i == limit {
			r.more = true
			return true
		}
		tenant, err := keyspace.DecodeStreamTenantPart([]byte(x.part))
		if err != nil {
			r.err = err
			return false
		}
		t, ok := r.ctenant(c, tenant)
		if !ok {
			return false
		}
		f, found, ok := r.inflightOf(c, t, x.id)
		if !ok {
			return false
		}
		if !found || f.RetryWaiting || f.DueAt > r.now {
			r.err = fmt.Errorf("consumer %d has an expired delivery that its state does not hold", c.id)
			return false
		}
		c.counts.Expired++
		if consumerDefect(defectDropsExpired) {
			if !r.removeInflight(c, t, x.id, f) {
				return false
			}
			if c.workQueue {
				st, ok := r.tenant(c.s, t.tenant)
				if !ok || !r.removeVisible(c.s, st, f.Event, true) {
					return false
				}
			}
			continue
		}
		if f.DeliverCount >= c.def.MaxDeliver {
			if !r.toDLQ(c, t, x.id, f, keyspace.DeadLetterMaxDeliver) {
				return false
			}
			continue
		}
		f.RetryWaiting = true
		if !r.putInflight(c, t, x.id, f, f.DueAt, true) {
			return false
		}
		c.notify = true
	}
	return true
}

// expireConsumer runs the changes over time of the Consumer of op.
func (r *streamRun) expireConsumer(op commitrequest.ConsumerExpire) {
	c, ok := r.consumerOf(op.Consumer, op.Stream)
	if !ok || c == nil || c.sched.dropping || !c.metaHas {
		return
	}
	s := c.sched
	if !s.loaded {
		r.walkConsumer(c)
		return
	}
	if r.c.cons.classify(s, r.now) {
		c.notify = true
	}
	if !expiryHeld() && !r.expireDeliveries(c, maxConsumerChanges) {
		return
	}
	if !r.enforceDLQAge(c, maxConsumerChanges) {
		return
	}
	r.enforceDLQSize(c, maxConsumerChanges)
}

// backfill takes a step of the backfill of the Consumer of op: it walks the
// tenants of the Stream in the order of their keys, and gives the Consumer
// each visible event that it takes and does not have yet. On a 'LIMITS'
// Stream, those are the events from its start_at: the Consumer delivers
// nothing before its backfill ends, so each event that it took still waits
// for a delivery, and a backfill that a new leader runs again from the start
// adds no event twice. A tenant that had a SEEK takes its events from the
// SEEK instead, so the backfill skips it. On a 'WORKQUEUE' Stream, those are
// the events that no Consumer took, which leave that index when the
// Consumer takes them. After that backfill ends, a step goes on with the
// backfills of the SEEKs (seekBackfill).
func (r *streamRun) backfill(op commitrequest.ConsumerBackfill) {
	c, ok := r.consumerOf(op.Consumer, op.Stream)
	if !ok || c == nil || c.sched.dropping {
		return
	}
	r.ensureMeta(c)
	if c.meta.BackfillDone {
		r.seekBackfill(c)
		return
	}
	s := c.s
	group := keyspace.StreamEventGroupSpan(uint64(s.id))
	pos := c.sched.backfill
	if pos == nil {
		pos = group.Start
	}
	added := 0
	for {
		if added >= commitrequest.MaxBackfilledEvents || r.scanned > maxScan {
			c.backfill, c.backfilled = pos, true
			r.more = true
			return
		}
		w := newRunWindow(keyspace.Span{Start: pos, End: group.End})
		r.loads.wantLoose(w.span, 1)
		kv, found, ok := r.first(w)
		if !ok {
			return
		}
		if !found {
			break
		}
		_, tenant, _, err := keyspace.DecodeStreamEventPrefix(kv.Key)
		if err != nil {
			r.err = err
			return
		}
		scope, err := keyspace.StreamEventSpan(uint64(s.id), tenant.Scope())
		if err != nil {
			r.err = err
			return
		}
		t, ok := r.tenant(s, tenant)
		if !ok {
			return
		}
		ct, ok := r.ctenant(c, tenant)
		if !ok {
			return
		}
		index := t.byVisible().span
		if c.workQueue {
			index = t.unmatched().span
		}
		if bytes.Compare(pos, index.End) >= 0 || (c.workQueue && t.stats.UnmatchedCount == 0) || (!c.workQueue && t.stats.VisibleCount == 0) || ct.stats.SeekEpoch > 0 {
			pos = scope.End
			continue
		}
		from := pos
		if bytes.Compare(from, index.Start) < 0 {
			from = index.Start
		}
		iw := newRunWindow(keyspace.Span{Start: from, End: index.End})
		r.loads.wantLoose(iw.span, streamWindow)
		if !r.load(iw) {
			return
		}
		entries := iw.peek(streamWindow)
		n, next, ok := r.backfillEntries(c, s, t, entries, commitrequest.MaxBackfilledEvents-added)
		if !ok {
			return
		}
		added += n
		switch {
		case next != nil:
			pos = next
		case !iw.complete || len(entries) == streamWindow:
			pos = append(bytes.Clone(entries[len(entries)-1].Key), 0)
		default:
			pos = scope.End
		}
	}
	c.meta.BackfillDone = true
	r.putMeta(c)
	c.backfill, c.backfilled = nil, true
	c.notify = true
	w := newRunWindow(keyspace.ConsumerSeekSpan(c.id))
	r.loads.wantLoose(w.span, 1)
	_, found, ok := r.first(w)
	r.more = r.more || (ok && found)
}

// backfillEntries gives c the events of entries, keys of t, a tenant of s,
// in the index that the backfill of c reads, at most limit of them. It reads
// every key that it needs before it changes anything, so that a run that
// misses keys reads them all at once. next is the key at which the backfill
// stops within entries, or nil when it took them all.
func (r *streamRun) backfillEntries(c *runConsumer, s *runStream, t *runTenant, entries []commitrequest.KeyValue, limit int) (n int, next []byte, ok bool) {
	type candidate struct {
		ev keyspace.ConsumerEvent
		id [16]byte
	}
	var cands []candidate
	missing := false
	for _, e := range entries {
		r.scanned++
		var visibleAt int64
		var seq uint64
		var err error
		if c.workQueue {
			_, _, visibleAt, seq, err = keyspace.DecodeStreamUnmatchedKey(e.Key)
		} else {
			_, _, visibleAt, seq, err = keyspace.DecodeStreamByVisibleAtKey(e.Key)
		}
		if err != nil {
			r.err = err
			return 0, nil, false
		}
		key, value := e.Key, e.Value
		if c.workQueue {
			if key, err = keyspace.StreamByVisibleAtKey(uint64(s.id), t.tenant, visibleAt, seq); err != nil {
				r.err = err
				return 0, nil, false
			}
			var found bool
			if value, found, ok = r.lookup(key); !ok {
				missing = true
				continue
			}
			if !found {
				r.err = fmt.Errorf("stream %d has an event that no Consumer took and that is not visible", s.id)
				return 0, nil, false
			}
		}
		v, err := keyspace.DecodeStreamByVisibleAtValue(value)
		if err != nil {
			r.err = err
			return 0, nil, false
		}
		if !slices.Contains(r.set.Match(s.id, v.Type), c.id) || !c.takes(visibleAt) {
			continue
		}
		ev, err := consumerEvent(key, v)
		if err != nil {
			r.err = err
			return 0, nil, false
		}
		ct, ok := r.ctenant(c, t.tenant)
		if !ok {
			missing = true
			continue
		}
		pkey, err := keyspace.ConsumerPendingKey(c.id, ct.tenant, keyspace.VisibleQueuePos(ev), v.EventID)
		if err != nil {
			r.err = err
			return 0, nil, false
		}
		_, found, ok := r.lookup(pkey)
		if !ok {
			missing = true
			continue
		}
		if !found {
			cands = append(cands, candidate{ev: ev, id: v.EventID})
		}
	}
	if missing || r.err != nil {
		r.missing = r.err == nil
		return 0, nil, false
	}
	ct, ok := r.ctenant(c, t.tenant)
	if !ok {
		return 0, nil, false
	}
	for i, x := range cands {
		if i == limit {
			key, err := keyspace.StreamByVisibleAtKey(uint64(s.id), t.tenant, x.ev.VisibleAt, x.ev.Seq)
			if c.workQueue {
				key, err = keyspace.StreamUnmatchedKey(uint64(s.id), t.tenant, x.ev.VisibleAt, x.ev.Seq)
			}
			if err != nil {
				r.err = err
				return 0, nil, false
			}
			return i, key, true
		}
		if c.workQueue && !r.removeUnmatched(s, t, x.ev.VisibleAt, x.ev.Seq) {
			return 0, nil, false
		}
		if !r.addPending(c, ct, x.id, x.ev) {
			return 0, nil, false
		}
	}
	return len(cands), nil, true
}

// detach takes a step of the drop of the Consumer id from the shard: it
// deletes the state of its tenants, one range for each, with the keys
// under the keys of the shard and of the Stream that name them. On a
// 'WORKQUEUE' Stream, it first gives the events that wait for a delivery by
// the Consumer, or are in delivery or waiting for a redelivery, back to the
// events that no Consumer took. done is true when no tenant has state left.
func (r *streamRun) detach(id uint64) (done bool) {
	def, found := r.set.Consumer(id)
	if !found {
		return true
	}
	c, ok := r.consumerOf(id, def.Stream)
	if !ok || c == nil {
		return c == nil && ok
	}
	group := keyspace.ConsumerStateGroupSpan(id)
	pos := group.Start
	changes := 0
	for {
		w := newRunWindow(keyspace.Span{Start: pos, End: group.End})
		r.loads.wantLoose(w.span, walkWindow)
		if !r.load(w) {
			return false
		}
		entries := w.peek(walkWindow)
		next, tenants, err := walkStep(id, entries, pos, !w.complete || len(entries) == walkWindow)
		if err != nil {
			r.err = err
			return false
		}
		for _, wt := range tenants {
			t, ok := r.ctenant(c, wt.tenant)
			if !ok {
				return false
			}
			if c.workQueue {
				n, ok := r.unclaim(c, t, maxConsumerChanges-changes)
				if !ok {
					return false
				}
				changes += n
				if t.stats.LagCount > 0 || t.stats.InflightCount > 0 {
					return false
				}
			}
			if !r.deleteCTenant(c, t) {
				return false
			}
			if changes++; changes >= maxConsumerChanges {
				return false
			}
		}
		if next == nil {
			return true
		}
		pos = next
	}
}

// unclaim gives the events of t, a tenant of c, that wait for a delivery or
// are in delivery or waiting for a redelivery back to the events of the
// 'WORKQUEUE' Stream that no Consumer took, at most limit of them. An event
// that came back from the DLQ left the Stream before: it releases its
// position instead.
func (r *streamRun) unclaim(c *runConsumer, t *runCTenant, limit int) (n int, ok bool) {
	st, ok := r.tenant(c.s, t.tenant)
	if !ok {
		return 0, false
	}
	for _, w := range []*runWindow{t.pending(), t.inflight()} {
		for n < limit {
			kv, found, ok := r.first(w)
			if !ok {
				return 0, false
			}
			if !found {
				break
			}
			var ev keyspace.ConsumerEvent
			var redriven bool
			if w == t.pending() {
				_, _, pos, _, err := keyspace.DecodeConsumerPendingKey(kv.Key)
				if err != nil {
					r.err = err
					return 0, false
				}
				p, err := keyspace.DecodeConsumerPending(kv.Value)
				if err != nil {
					r.err = err
					return 0, false
				}
				ev, redriven = p.Event, p.FromRedrive
				if !r.removePending(c, t, kv.Key, pos.QueuedAt) {
					return 0, false
				}
			} else {
				_, _, id, err := keyspace.DecodeConsumerInflightKey(kv.Key)
				if err != nil {
					r.err = err
					return 0, false
				}
				f, err := keyspace.DecodeConsumerInflight(kv.Value)
				if err != nil {
					r.err = err
					return 0, false
				}
				ev, redriven = f.Event, f.FromRedrive
				if !r.removeInflight(c, t, id, f) {
					return 0, false
				}
			}
			if redriven {
				free, ok := r.release(c, t, keyspace.HeldByRedrive, ev.Pos)
				if !ok {
					return 0, false
				}
				r.putCStats(c, t)
				if free && !r.freePos(c, t, ev) {
					return 0, false
				}
			} else if !r.addUnmatched(c.s, st, ev.VisibleAt, ev.Seq) {
				return 0, false
			}
			n++
		}
	}
	return n, true
}

// applyConsumers applies what the run r did to the schedulers of the
// Consumers, after its entry or when it made none: the steps of the walks,
// the changes of the state of the tenants and of the deadlines, and the
// changes of the rings and cursors. Then it tells the source which Consumers
// can deliver more.
func (c *streamCache) applyConsumers(r *streamRun) {
	cs := &c.cons
	readySet := map[uint64]bool{}
	for _, id := range slices.Sorted(maps.Keys(cs.scheds)) {
		if s := cs.scheds[id]; s.woken {
			s.woken = false
			readySet[id] = true
		}
	}
	for _, rc := range r.consList {
		if rc.counts != (ConsumerCounts{}) {
			cs.metrics.ConsumerCounted(rc.id, rc.counts)
		}
		s, ok := cs.scheds[rc.id]
		if !ok {
			continue
		}
		if w := rc.walk; w != nil {
			for _, obs := range w.tenants {
				cs.removeTenantTimers(s, obs.part)
				for _, t := range obs.timers {
					cs.addTimer(s, t)
				}
				cs.setLag(s, obs.part, obs.lag)
			}
			cs.setBytes(s, &s.walk, w.next)
			if w.done {
				s.loaded = true
				cs.setBytes(s, &s.walk, nil)
				rc.notify = true
			}
			cs.fit(s)
		}
		for _, part := range slices.Sorted(maps.Keys(rc.truncated)) {
			cs.removeTenantTimers(s, part)
			if st := cs.member(s, part, false); st != nil {
				st.lag, st.due = false, 0
				cs.leave(s, st)
			}
			cs.truncateCursor(s, part)
		}
		for _, part := range slices.Sorted(maps.Keys(rc.released)) {
			cs.resetSkip(s, part, nil)
		}
		for _, part := range slices.Sorted(maps.Keys(rc.inserted)) {
			cs.resetSkip(s, part, rc.inserted[part])
		}
		for _, op := range rc.timers {
			if op.t == nil {
				cs.removeTimer(s, op.id)
			} else {
				cs.addTimer(s, op.t)
			}
		}
		for _, part := range slices.Sorted(maps.Keys(rc.touched)) {
			lag := false
			if t, ok := rc.byPart[part]; ok {
				lag = t.has && t.stats.LagCount > 0
			}
			cs.setLag(s, part, lag)
		}
		if p := rc.plan; p != nil {
			if p.hasCursor {
				cs.setBytes(s, &s.cursor, p.cursor)
			}
			if s.overflow {
				cs.setIdle(s, p.idle, p.idleWrapped)
			} else {
				for _, part := range slices.Sorted(maps.Keys(rc.skips)) {
					if rc.released[part] || rc.truncated[part] {
						continue
					}
					st := s.members[part]
					if st == nil || !st.lag {
						continue
					}
					skip := rc.skips[part]
					if ins, ok := rc.inserted[part]; ok && len(skip) > 0 && bytes.Compare(ins, skip) < 0 {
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
		if rc.backfilled {
			cs.setBytes(s, &s.backfill, rc.backfill)
			cs.fit(s)
		}
		if rc.notify {
			cs.wakeWalk(s)
			readySet[rc.id] = true
		}
	}
	if len(readySet) > 0 && cs.ready != nil {
		cs.ready(slices.Sorted(maps.Keys(readySet)))
	}
}
