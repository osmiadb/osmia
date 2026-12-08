package harness

import (
	"bytes"
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
)

// The checks of the Consumers run on the history, the record of the
// Consumers, and the committed entries of a run on a server, as a part of
// CheckTransactions. They follow the state of each Consumer on each shard
// through the keys of the kind consumer_state that the entries write, in the
// commit order: an event waits for a delivery while its Consumer has its key
// among the events that wait, is in process while it has its key among the
// events in process, which says whether it waits for a redelivery, and is in
// the DLQ while it has its key there. An entry moves an event from one of
// these states to another, or out of them. The checks find the cause of each
// move in the entry: the settlements of the batch of the entry, the actions
// of Settle that succeeded, which name the delivery by its receipt, the
// times of the entry, and the deletions of the events.
//
//   - EV-1: each delivery that a worker got has the receipt of a delivery
//     that a committed entry started, and the sequence number, the type, the
//     tenant, the ordering key, and the tag of the payload of the committed
//     event. With EV-4, it also has the deliver_count and the ack_wait of
//     that delivery. So a delivery comes from its entry, and the checks of
//     the entries below order it against the ACK, the TERM, and the PURGE
//     TENANT of its event.
//   - EV-2: an event leaves the state of a Consumer only with an ACK of its
//     delivery, a move to the DLQ, or a deletion: of the event, by a limit of
//     its Stream, by TRUNCATE STREAM, or by PURGE TENANT. A delivery that
//     ends without a settlement ends because its ack_wait passed, and waits
//     for a redelivery.
//   - EV-3: an event whose ACK committed does not wait for a delivery or come
//     into process again, a transaction that ACKs an event commits at most
//     once for the event, and an event that went to the DLQ is not delivered,
//     also after the DLQ deleted it.
//   - EV-4: each settlement that committed names a delivery in process at
//     the leader time of its entry: with the token of its receipt, not
//     waiting for a redelivery, and before its deadline. An action of Settle
//     that succeeded settled its delivery in a committed entry.
//   - EV-5: an event comes into the state of a Consumer only while its
//     Stream holds it as visible, not canceled, and at or after its
//     visible_at, and is delivered at or after its visible_at. A first
//     delivery of an event of a tenant leaves no older event of the tenant,
//     by visible_at and seq, waiting for a delivery, unless an event in
//     process holds the ordering key of the older event.
//   - EV-6: at most one event of an ordering key of a tenant is in process.
//   - EV-7: a first delivery of an event of a tenant leaves at most
//     max_inflight_per_tenant events of the tenant in process.
//   - EV-8: while two tenants of a Consumer on a shard can take a delivery,
//     the numbers of their deliveries differ by at most 1. An entry writes
//     its keys in the order of the keys, not in the order of its deliveries,
//     so the check reports an entry only when no order of its deliveries
//     keeps the difference at most 1 while both tenants can take one, from
//     what each could take at the start of the entry.
//   - EV-9: after each entry, the DLQ of a Consumer on a shard has at most
//     its dead_letter_max_size bytes of events.
//   - TN-2: after the entry of a PURGE TENANT, no Consumer of the shard has
//     state of the tenant, no later entry gives an event of the tenant from
//     before the PURGE TENANT to a Consumer again, and the entry deletes that
//     state with at most purgeConsumerWrites writes for each Consumer,
//     whatever the number of the events.
//
// A read of dead_letters() returns the events that the DLQ holds through
// its window, and only events that it holds at some point of the window,
// as a read of a Stream does.
//
// The messages name the events by their tags (eventTag), and hold no
// receipt.

// isConsumerKey reports whether key is a key of the state of the Consumers.
func isConsumerKey(key []byte) bool {
	k, ok := keys.KindOf(key)
	return ok && k == keys.ConsumerState
}

// isConsumerRange reports whether the range r deletes keys of the state of
// the Consumers.
func isConsumerRange(r logentry.TableDeleteRange) bool {
	k := keys.ConsumerState
	return bytes.Compare(r.Lower, k.End()) < 0 && bytes.Compare(k.Tag(), r.Upper) < 0
}

// purgeConsumerWrites is the most writes of the state of one Consumer that
// the entry of a PURGE TENANT makes: the range of the tenant, the key of the
// oldest event of its DLQ, the state of the Consumer on the shard, and the
// keys of the positions of the Stream layer that the tenant held.
const purgeConsumerWrites = 6

// cevent is an event of a Consumer.
type cevent struct {
	consumer uint64
	id       [16]byte
}

// cgroup is a tenant of a Consumer, or the events of no tenant of it.
type cgroup struct {
	consumer uint64
	tenant   keyspace.Tenant
}

// ckind is what a key of the state of a Consumer holds.
type ckind uint8

const (
	ckOther ckind = iota
	ckMeta
	ckPending
	ckInflight
	ckDLQ
	ckLock
)

// cval is a key of the state of a Consumer, decoded.
type cval struct {
	kind  ckind
	group cgroup
	id    [16]byte
	// visibleAt and seq are those of the key of an event that waits, and
	// event its event.
	visibleAt int64
	seq       uint64
	event     keyspace.ConsumerEvent
	inflight  keyspace.ConsumerInflight
	dlq       keyspace.ConsumerDeadLetter
	deadAt    int64
	// orderingKey is the ordering key of a key of an ordering key in
	// process.
	orderingKey string
}

// cstate is the state of an event of a Consumer: none, waiting, in process,
// or in the DLQ, with the value of its key.
type cstate struct {
	kind ckind
	val  cval
}

// cgroupState is the state of a tenant of a Consumer on a shard: its events
// that wait, in process, and in the DLQ, and its ordering keys in process.
type cgroupState struct {
	pending  map[[16]byte]*cval
	inflight map[[16]byte]*cval
	dlq      map[[16]byte]*cval
	locks    map[string][16]byte
}

func newCGroupState() *cgroupState {
	return &cgroupState{pending: map[[16]byte]*cval{}, inflight: map[[16]byte]*cval{}, dlq: map[[16]byte]*cval{}, locks: map[string][16]byte{}}
}

// cshard is the state of the Consumers on one shard.
type cshard struct {
	kv     map[string]*cval
	groups map[cgroup]*cgroupState
	// fair holds the difference of the deliveries of each pair of tenants of
	// a Consumer that can both take a delivery (EV-8).
	fair map[fairPair]int
}

// fairPair is a pair of tenants of a Consumer on a shard, in the order of
// their tenant IDs.
type fairPair struct {
	consumer uint64
	a, b     keyspace.Tenant
}

// settleAct is a settlement of a delivery: of an ACK, a NAK, or a TERM of a
// batch, or of an action of Settle that succeeded, or whose outcome is
// unknown, with the delivery that its receipt names. rec is the index of the
// record of the Settle, or -1 for a settlement of a batch. unknown says that
// the Settle may not have run.
type settleAct struct {
	action  string
	ev      cevent
	token   uint64
	rec     int
	unknown bool
	used    bool
}

// consumerChecker holds what the checks of the Consumers read.
type consumerChecker struct {
	// names holds the name of each Consumer.
	names map[uint64]string
	// defs holds the definition of each Consumer, as the last entry that
	// wrote it gives it. Meta writes the definitions, and the entries of a
	// Data Shard come after the entry of Meta of the catalog version that
	// they have, and before the next one, in the commit order of a run on a
	// server.
	defs   map[uint64]*catalog.Consumer
	shards map[string]*cshard
	// batchActs holds the settlements of the batch of each operation, and
	// settles the actions of Settle that succeeded, by their deliveries.
	batchActs map[int][]settleAct
	settles   map[deliveryKey][]*settleAct
	// acked holds the LSN of the commit of the ACK of each event of each
	// Consumer, and batchAcks the number of the committed transactions that
	// ACKed it.
	acked     map[cevent]logentry.LSN
	batchAcks map[cevent]int
	// expired holds the LSN of the entry that ended each delivery because its
	// ack_wait passed, and dlqHeld the LSNs from which and up to which each
	// event was in the DLQ of its Consumer.
	expired map[deliveryKey]logentry.LSN
	dlqHeld map[cevent][]lsnSpan
	// inflightHeld holds the LSNs from which and up to which each event was
	// in process for its Consumer, and settled the deliveries that a
	// settlement of a committed entry settled.
	inflightHeld map[cevent][]lsnSpan
	settled      map[deliveryKey]bool
	// lastExpired holds the events whose last delivery ended because its
	// ack_wait passed, and resume the ordering keys whose event in process
	// moved to the DLQ while another event of the key waited
	// (consumerscenes.go).
	lastExpired map[cevent]bool
	resume      map[orderingScope]bool
	scenes      Scenes
	// deliveries holds each delivery that a committed entry started, by its
	// receipt, dead the LSN at which each event went to the DLQ of its
	// Consumer, and purged the LSNs of the commits of PURGE TENANT of each
	// tenant.
	deliveries map[deliveryKey]*deliveryStart
	dead       map[cevent]logentry.LSN
	purged     map[string][]logentry.LSN
}

// deliveryStart is a delivery that the committed entry at lsn started, with
// its record f, whose deadline an EXTEND moves, and end the LSN of the entry
// that ended it, or 0.
type deliveryStart struct {
	lsn, end logentry.LSN
	f        keyspace.ConsumerInflight
}

// deliveryKey is a delivery: an event of a Consumer and the token of the
// receipt of the delivery.
type deliveryKey struct {
	ev    cevent
	token uint64
}

// lsnSpan is the LSNs from from up to to, or up to the end when to is 0.
type lsnSpan struct{ from, to logentry.LSN }

func newConsumerChecker() *consumerChecker {
	return &consumerChecker{
		names: map[uint64]string{}, defs: map[uint64]*catalog.Consumer{}, shards: map[string]*cshard{},
		batchActs: map[int][]settleAct{}, settles: map[deliveryKey][]*settleAct{}, acked: map[cevent]logentry.LSN{}, batchAcks: map[cevent]int{},
		expired: map[deliveryKey]logentry.LSN{}, dlqHeld: map[cevent][]lsnSpan{}, inflightHeld: map[cevent][]lsnSpan{}, settled: map[deliveryKey]bool{},
		lastExpired: map[cevent]bool{}, resume: map[orderingScope]bool{},
		deliveries: map[deliveryKey]*deliveryStart{}, dead: map[cevent]logentry.LSN{}, purged: map[string][]logentry.LSN{},
		scenes: Scenes{
			SceneRedeliveredAfterExpiry: 0, SceneDLQMaxDeliver: 0, SceneDLQLimitDeleted: 0, SceneAlterWhileDelivering: 0, SceneTenantFlood: 0,
			SceneTenantAtMaxInflight: 0, SceneOrderingKeyBlockedByNak: 0, SceneOrderingKeyResumedAfterDLQ: 0,
		},
	}
}

// shard returns the state of the Consumers on the shard id.
func (cc *consumerChecker) shard(id string) *cshard {
	s := cc.shards[id]
	if s == nil {
		s = &cshard{kv: map[string]*cval{}, groups: map[cgroup]*cgroupState{}, fair: map[fairPair]int{}}
		cc.shards[id] = s
	}
	return s
}

// group returns the state of the tenant g on the shard.
func (s *cshard) group(g cgroup) *cgroupState {
	st := s.groups[g]
	if st == nil {
		st = newCGroupState()
		s.groups[g] = st
	}
	return st
}

// stateOf returns the state of the event ev of the tenant g on the shard.
func (s *cshard) stateOf(g cgroup, id [16]byte) cstate {
	st := s.groups[g]
	switch {
	case st == nil:
		return cstate{}
	case st.dlq[id] != nil:
		return cstate{kind: ckDLQ, val: *st.dlq[id]}
	case st.inflight[id] != nil:
		return cstate{kind: ckInflight, val: *st.inflight[id]}
	case st.pending[id] != nil:
		return cstate{kind: ckPending, val: *st.pending[id]}
	}
	return cstate{}
}

// decodeConsumerKey decodes the key and the value of the state of a
// Consumer.
func decodeConsumerKey(key, value []byte) (cval, error) {
	if id, err := keyspace.DecodeConsumerShardMetaKey(key); err == nil {
		return cval{kind: ckMeta, group: cgroup{consumer: id}}, nil
	}
	if c, tn, pos, id, err := keyspace.DecodeConsumerPendingKey(key); err == nil {
		v := cval{kind: ckPending, group: cgroup{consumer: c, tenant: tn}, id: id, visibleAt: pos.QueuedAt, seq: pos.Seq}
		if value != nil {
			p, err := keyspace.DecodeConsumerPending(value)
			if err != nil {
				return cval{}, err
			}
			v.event = p.Event
		}
		return v, nil
	}
	if c, tn, id, err := keyspace.DecodeConsumerInflightKey(key); err == nil {
		v := cval{kind: ckInflight, group: cgroup{consumer: c, tenant: tn}, id: id}
		if value != nil {
			f, err := keyspace.DecodeConsumerInflight(value)
			if err != nil {
				return cval{}, err
			}
			v.inflight, v.event = f, f.Event
		}
		return v, nil
	}
	if c, tn, at, id, err := keyspace.DecodeConsumerDLQKey(key); err == nil {
		v := cval{kind: ckDLQ, group: cgroup{consumer: c, tenant: tn}, id: id, deadAt: at}
		if value != nil {
			d, err := keyspace.DecodeConsumerDeadLetter(value)
			if err != nil {
				return cval{}, err
			}
			v.dlq, v.event = d, d.Event
		}
		return v, nil
	}
	if c, tn, ok, err := keyspace.DecodeConsumerOrderingKey(key); err == nil {
		v := cval{kind: ckLock, group: cgroup{consumer: c, tenant: tn}, orderingKey: ok}
		if len(value) == 16 {
			copy(v.id[:], value)
		}
		return v, nil
	}
	return cval{kind: ckOther}, nil
}

// receiptEventID returns the event ID of a receipt of a delivery.
func receiptEventID(receipt string) ([16]byte, bool) {
	r, err := keyspace.DecodeReceipt(receipt)
	if err != nil || r.Kind != keyspace.ReceiptDelivery {
		return [16]byte{}, false
	}
	return r.EventID, true
}

// deliveryOf returns the delivery that a receipt names.
func deliveryOf(receipt string) (deliveryKey, bool) {
	r, err := keyspace.DecodeReceipt(receipt)
	if err != nil || r.Kind != keyspace.ReceiptDelivery {
		return deliveryKey{}, false
	}
	return deliveryKey{ev: cevent{consumer: r.ObjectID, id: r.EventID}, token: r.Token}, true
}

// settleActionOf returns the action of a settlement statement.
func settleActionOf(s *syntax.Settle) string {
	switch s.Action {
	case statements.Ack:
		return SettleAck
	case statements.Nak:
		return SettleNak
	}
	return SettleTerm
}

// readSettlements reads the settlements of each batch of the history, and
// the actions of Settle of the record of the Consumers that succeeded or
// whose outcome is unknown.
func (c *txChecker) readSettlements(consumes []ConsumeRecord) {
	cc := c.consumers
	for i, op := range c.ops {
		var acts []settleAct
		for j, s := range c.statements[i] {
			st, ok := s.(*syntax.Settle)
			if !ok {
				continue
			}
			p, ok := st.Receipt.(*syntax.Param)
			params := op.Request.Steps[j].Params
			if !ok || p.Index >= len(params) || params[p.Index].String == nil {
				continue
			}
			if d, ok := deliveryOf(*params[p.Index].String); ok {
				acts = append(acts, settleAct{action: settleActionOf(st), ev: d.ev, token: d.token, rec: -1})
			}
		}
		for _, s := range op.Request.Settlements {
			if d, ok := deliveryOf(s.Receipt); ok {
				acts = append(acts, settleAct{action: s.Action, ev: d.ev, token: d.token, rec: -1})
			}
		}
		if len(acts) > 0 {
			cc.batchActs[i] = acts
		}
	}
	for k, rc := range consumes {
		if rc.Kind != ConsumeSettle || rc.Settle.Outcome == Fail {
			continue
		}
		unknown := rc.Settle.Outcome == Unknown
		for j, a := range rc.Settle.Actions {
			if !unknown && (j >= len(rc.Settle.Reasons) || rc.Settle.Reasons[j] != "") {
				continue
			}
			if d, ok := deliveryOf(a.Receipt); ok {
				cc.settles[d] = append(cc.settles[d], &settleAct{action: a.Action, ev: d.ev, token: d.token, rec: k, unknown: unknown})
			}
		}
	}
}

// eventTagOf returns the tag of the event id for a message.
func (c *txChecker) eventTagOf(id [16]byte) string {
	if ce := c.streams.byID[id]; ce != nil {
		return ce.tag()
	}
	return "with the event ID " + eventIDText(id)
}

// consumerName returns the name of the Consumer id for a message.
func (cc *consumerChecker) consumerName(id uint64) string {
	if n, ok := cc.names[id]; ok {
		return n
	}
	return fmt.Sprintf("%d", id)
}

// def returns the definition of the Consumer id, or nil.
func (cc *consumerChecker) def(id uint64) *catalog.Consumer { return cc.defs[id] }

// applyConsumers applies the changes ch of the entry at lsn of operation
// i, or of no batch when i is -1, to the state of the Consumers, and checks
// each move of an event that the entry makes.
func (c *txChecker) applyConsumers(lsn logentry.LSN, i int, ch *entryChanges) error {
	cc := c.consumers
	shard := c.shardOf[lsn]
	for name, id := range ch.consumerNames {
		cc.names[uint64(id)] = name
	}
	for id, d := range ch.consumers {
		cc.defs[uint64(id)] = d
	}
	if i >= 0 {
		c.countAlterScene(i)
	}
	acts := cc.batchActs[i]
	if len(ch.cstate) == 0 {
		if len(acts) > 0 {
			c.add("EV-4", "the committed entry at LSN %d of the transaction of operation %d settles %d deliveries, and changes no state of a Consumer", lsn, c.ops[i].ID, len(acts))
		}
		if cc.shards[shard] != nil {
			c.checkPurge(lsn, i, shard, nil)
		}
		return nil
	}
	s := cc.shard(shard)
	capBefore := map[cgroup]int{}
	for g := range s.groups {
		capBefore[g] = c.capacity(shard, g, c.leaderTime[lsn].UnixMicro())
	}
	before := map[cevent]cstate{}
	groupOf := map[cevent]cgroup{}
	ranged := map[cevent]bool{}
	dlqBefore := map[uint64]uint64{}
	for g, st := range s.groups {
		for _, v := range st.dlq {
			dlqBefore[g.consumer] += uint64(v.dlq.Event.Size)
		}
	}
	touched := map[cgroup]bool{}
	note := func(v *cval) {
		if v.kind != ckPending && v.kind != ckInflight && v.kind != ckDLQ {
			return
		}
		ev := cevent{consumer: v.group.consumer, id: v.id}
		if _, ok := before[ev]; !ok {
			before[ev] = s.stateOf(v.group, v.id)
			groupOf[ev] = v.group
		}
	}
	remove := func(key string) {
		v := s.kv[key]
		if v == nil {
			return
		}
		note(v)
		touched[v.group] = true
		delete(s.kv, key)
		st := s.groups[v.group]
		if st == nil {
			return
		}
		switch v.kind {
		case ckPending:
			delete(st.pending, v.id)
		case ckInflight:
			delete(st.inflight, v.id)
		case ckDLQ:
			delete(st.dlq, v.id)
		case ckLock:
			delete(st.locks, v.orderingKey)
		case ckOther, ckMeta:
		}
	}
	writes := map[uint64]int{}
	for _, m := range ch.cstate {
		switch m := m.(type) {
		case logentry.TablePut:
			v, err := decodeConsumerKey(m.Key, m.Value)
			if err != nil {
				c.add("TX-2", "the committed entry at LSN %d writes the key %x of the state of a Consumer with a value that does not decode: %v", lsn, m.Key, err)
				continue
			}
			writes[v.group.consumer]++
			remove(string(m.Key))
			note(&v)
			nv := v
			s.kv[string(m.Key)] = &nv
			touched[v.group] = true
			st := s.group(v.group)
			switch v.kind {
			case ckPending:
				st.pending[v.id] = &nv
			case ckInflight:
				st.inflight[v.id] = &nv
			case ckDLQ:
				st.dlq[v.id] = &nv
			case ckLock:
				st.locks[v.orderingKey] = v.id
			case ckOther, ckMeta:
			}
		case logentry.TableDelete:
			if v, err := decodeConsumerKey(m.Key, nil); err == nil {
				writes[v.group.consumer]++
			}
			remove(string(m.Key))
		case logentry.TableDeleteRange:
			span := keyspace.Span{Start: m.Lower, End: m.Upper}
			counted := map[uint64]bool{}
			for _, key := range slices.Sorted(maps.Keys(s.kv)) {
				if !span.Contains([]byte(key)) {
					continue
				}
				v := s.kv[key]
				if !counted[v.group.consumer] {
					writes[v.group.consumer]++
					counted[v.group.consumer] = true
				}
				if v.kind == ckPending || v.kind == ckInflight || v.kind == ckDLQ {
					ranged[cevent{consumer: v.group.consumer, id: v.id}] = true
				}
				remove(key)
			}
		}
	}
	now := c.leaderTime[lsn].UnixMicro()
	// The events that leave delivery for the DLQ, or out of the state, in the
	// entry go to the DLQ before it deletes its oldest events for its limit.
	for ev, b := range before {
		if a := s.stateOf(groupOf[ev], ev.id); b.kind == ckInflight && (a.kind == ckDLQ || a.kind == ckOther) {
			dlqBefore[ev.consumer] += uint64(b.val.inflight.Event.Size)
		}
	}
	firsts := map[cgroup][]cval{}
	delivered := map[cgroup]int{}
	// shrunk holds the tenants that lost an event that waited, other than by
	// its delivery, in the entry.
	shrunk := map[cgroup]bool{}
	for _, ev := range slices.SortedFunc(maps.Keys(before), compareCEvents) {
		g := groupOf[ev]
		b, a := before[ev], s.stateOf(g, ev.id)
		c.consumerMove(lsn, i, shard, g, ev, b, a, ranged[ev], dlqBefore[ev.consumer], acts, now)
		switch {
		case b.kind == ckPending && a.kind == ckInflight, b.kind == ckOther && a.kind == ckInflight:
			firsts[g] = append(firsts[g], a.val)
			delivered[g]++
		case b.kind == ckInflight && a.kind == ckInflight && !a.val.inflight.RetryWaiting &&
			(b.val.inflight.RetryWaiting || b.val.inflight.Token != a.val.inflight.Token):
			delivered[g]++
		case b.kind == ckPending && a.kind != ckPending:
			shrunk[g] = true
		}
	}
	for k := range acts {
		if !acts[k].used {
			c.add("EV-4", "the committed entry at LSN %d of the transaction of operation %d does not settle the delivery of the event %s to the Consumer %s that a statement of the transaction settles with %s", lsn, c.ops[i].ID, c.eventTagOf(acts[k].ev.id), cc.consumerName(acts[k].ev.consumer), strings.ToUpper(acts[k].action))
		}
	}
	for _, g := range slices.SortedFunc(maps.Keys(firsts), compareCGroups) {
		c.checkFirstDeliveries(lsn, shard, g, firsts[g])
	}
	c.countGroupScenes(shard, delivered, firsts)
	for _, g := range slices.SortedFunc(maps.Keys(touched), compareCGroups) {
		c.checkGroup(lsn, shard, g)
	}
	c.checkDLQSizes(lsn, shard, touched)
	c.checkFairness(lsn, shard, capBefore, delivered, shrunk)
	c.checkPurge(lsn, i, shard, writes)
	return nil
}

// compareCEvents orders events of Consumers by their Consumers and IDs.
func compareCEvents(a, b cevent) int {
	return cmp.Or(cmp.Compare(a.consumer, b.consumer), bytes.Compare(a.id[:], b.id[:]))
}

// compareCGroups orders tenants of Consumers by their Consumers and tenant
// IDs, with no tenant first.
func compareCGroups(a, b cgroup) int {
	return cmp.Or(cmp.Compare(a.consumer, b.consumer), compareTenants(a.tenant, b.tenant))
}

func compareTenants(a, b keyspace.Tenant) int {
	ia, ha := a.ID()
	ib, hb := b.ID()
	if ha != hb {
		if !ha {
			return -1
		}
		return 1
	}
	return strings.Compare(ia, ib)
}

// takeAct returns the settlement of the delivery of ev with the token token
// that the entry has, of one of the actions actions: of its batch, or of an
// action of Settle, and marks it used. ok is false when the entry has none.
// An action of a Settle whose outcome is unknown counts only with unknown.
func (cc *consumerChecker) takeAct(acts []settleAct, ev cevent, token uint64, unknown bool, actions ...string) (action string, fromSettle bool, ok bool) {
	d := deliveryKey{ev: ev, token: token}
	for k := range acts {
		if !acts[k].used && acts[k].ev == ev && acts[k].token == token && slices.Contains(actions, acts[k].action) {
			acts[k].used = true
			cc.settled[d] = true
			return acts[k].action, false, true
		}
	}
	for _, a := range cc.settles[d] {
		if !a.used && slices.Contains(actions, a.action) && (!a.unknown || unknown) {
			a.used = true
			cc.settled[d] = true
			return a.action, true, true
		}
	}
	return "", false, false
}

// leftLegally reports whether the event of ev left the state of its
// Consumer at the entry at lsn by a deletion: a range of the state of its
// tenant, which TRUNCATE STREAM, PURGE TENANT, and the drop of the Consumer
// delete, or a deletion of the event by a limit of its Stream.
func (c *txChecker) leftLegally(lsn logentry.LSN, ev cevent, ranged bool) bool {
	if ranged {
		return true
	}
	ce := c.streams.byID[ev.id]
	if ce == nil || ce.removedAt != lsn {
		return false
	}
	spec, ok := streamSpecOf(c.streams.names[ce.stream])
	return !ok || spec.maxAge > 0 || spec.dropOldest
}

// consumerMove checks the move of the event ev of a Consumer on the shard
// from the state b to the state a at the entry at lsn of operation i, whose
// batch has the settlements acts, at the leader time now. dlqBytes is the
// bytes of the DLQ of the Consumer before the entry, with the events that
// left delivery for the DLQ or out of the state in the entry.
func (c *txChecker) consumerMove(lsn logentry.LSN, i int, shard string, g cgroup, ev cevent, b, a cstate, ranged bool, dlqBytes uint64, acts []settleAct, now int64) {
	cc := c.consumers
	name, tag := cc.consumerName(ev.consumer), c.eventTagOf(ev.id)
	if b.kind == a.kind && (b.kind != ckInflight || b.val.inflight == a.val.inflight) {
		return
	}
	c.holdSpans(lsn, ev, b, a)
	c.trackDelivery(lsn, ev, b, a)
	action := ""
	defer func() { c.countMoveScenes(shard, g, ev, b, a, action) }()
	if at, ok := cc.acked[ev]; ok && (a.kind == ckPending || a.kind == ckInflight) {
		c.add("EV-3", "the ACK of the event %s to the Consumer %s committed at LSN %d, and the committed entry at LSN %d makes the event %s for the Consumer again", tag, name, at, lsn, describeCState(a))
	}
	if at, ok := cc.dead[ev]; ok && b.kind != ckDLQ && (a.kind == ckPending || a.kind == ckInflight) {
		c.add("EV-3", "the event %s went to the DLQ of the Consumer %s at LSN %d, and the committed entry at LSN %d makes it %s again with no REDRIVE", tag, name, at, lsn, describeCState(a))
	}
	if a.kind == ckDLQ {
		cc.dead[ev] = lsn
	}
	c.checkEntering(lsn, g, ev, b, a, now)
	if b.kind == ckDLQ && (a.kind == ckPending || a.kind == ckInflight) {
		c.add("EV-3", "the committed entry at LSN %d makes the event %s, in the DLQ of the Consumer %s, %s with no REDRIVE", lsn, tag, name, describeCState(a))
	}
	switch b.kind {
	case ckInflight:
		f := b.val.inflight
		var wanted []string
		switch {
		case f.RetryWaiting, a.kind == ckOther && c.leftLegally(lsn, ev, ranged):
			// A deletion of the event or of its tenant ends the delivery.
		case a.kind == ckDLQ:
			wanted = []string{SettleTerm, SettleNak}
		case a.kind == ckOther:
			wanted = []string{SettleAck, SettleTerm, SettleNak}
		case a.val.inflight.RetryWaiting:
			wanted = []string{SettleNak, SettleAck}
		case a.val.inflight.Token == f.Token:
			wanted = []string{SettleExtend}
		}
		// The end of a delivery whose deadline passed, by its move to wait
		// for a redelivery, or at max_deliver to the DLQ, needs no
		// settlement: a Settle whose outcome is unknown does not explain it.
		maxed := cc.def(ev.consumer) != nil && f.DeliverCount >= cc.def(ev.consumer).MaxDeliver
		expiry := f.DueAt <= now && !f.RetryWaiting &&
			(a.kind == ckInflight && a.val.inflight.RetryWaiting || maxed && (a.kind == ckDLQ || a.kind == ckOther && c.dlqOver(ev.consumer, dlqBytes)))
		fromSettle, settled := false, false
		if len(wanted) > 0 {
			action, fromSettle, settled = cc.takeAct(acts, ev, f.Token, !expiry, wanted...)
		}
		if settled {
			c.checkSettleValid(lsn, i, ev, f, now, fromSettle)
		}
		toDLQ := settled && (action == SettleTerm || action == SettleNak) || !settled && f.DueAt <= now
		switch {
		case a.kind == ckOther && toDLQ && c.dlqOver(ev.consumer, dlqBytes):
			// The event moved to the DLQ, which deleted it for its
			// dead_letter_max_size in the same entry.
			cc.scenes[SceneDLQLimitDeleted]++
			cc.dead[ev] = lsn
		case a.kind == ckOther && settled && action == SettleAck:
			cc.acked[ev] = lsn
			if !fromSettle {
				cc.batchAcks[ev]++
				if cc.batchAcks[ev] > 1 {
					c.add("EV-3", "the transaction of operation %d ACKs the event %s for the Consumer %s at LSN %d, and %d transactions that ACK it committed, so its effect appears more than once", c.ops[i].ID, tag, name, lsn, cc.batchAcks[ev])
				}
			}
		case a.kind == ckOther:
			if !c.leftLegally(lsn, ev, ranged) {
				c.add("EV-2", "the committed entry at LSN %d deletes the event %s, %s, from the state of the Consumer %s with no ACK and no move to the DLQ, and the event does not leave its Stream", lsn, tag, describeCState(b), name)
			}
		case a.kind == ckDLQ:
			if a.val.dlq.Reason == keyspace.DeadLetterMaxDeliver {
				cc.scenes[SceneDLQMaxDeliver]++
			}
			if !settled && f.DueAt > now && !f.RetryWaiting {
				c.add("EV-4", "the committed entry at LSN %d moves the event %s to the DLQ of the Consumer %s with no settlement, before the deadline of its delivery", lsn, tag, name)
			}
		case a.kind == ckInflight && a.val.inflight.RetryWaiting && !f.RetryWaiting:
			switch {
			case settled && action == SettleAck:
				c.add("EV-3", "the ACK of the event %s to the Consumer %s commits at LSN %d, and the Consumer keeps the event waiting for a redelivery", tag, name, lsn)
			case !settled && f.DueAt > now:
				c.add("EV-4", "the committed entry at LSN %d ends the delivery of the event %s to the Consumer %s with no settlement, at %d microseconds, before its deadline at %d", lsn, tag, name, now, f.DueAt)
			case !settled:
				cc.expired[deliveryKey{ev: ev, token: f.Token}] = lsn
			}
		case a.kind == ckInflight && a.val.inflight.Token != f.Token && !f.RetryWaiting:
			// An expiry and a redelivery in one entry.
			if !settled && f.DueAt > now {
				c.add("EV-4", "the committed entry at LSN %d delivers the event %s to the Consumer %s again before the deadline of its delivery", lsn, tag, name)
			}
			if !settled {
				cc.expired[deliveryKey{ev: ev, token: f.Token}] = lsn
			}
		}
	case ckPending:
		if a.kind == ckOther && !c.leftLegally(lsn, ev, ranged) {
			c.add("EV-2", "the committed entry at LSN %d deletes the event %s, which waits for a delivery, from the state of the Consumer %s, and the event does not leave its Stream", lsn, tag, name)
		}
	case ckDLQ:
		if a.kind == ckOther && !ranged {
			cc.scenes[SceneDLQLimitDeleted]++
		}
	case ckOther, ckMeta, ckLock:
	}
}

// holdSpans records the move of the event ev from b to a at lsn in the
// spans of the DLQ and of the events in process.
func (c *txChecker) holdSpans(lsn logentry.LSN, ev cevent, b, a cstate) {
	cc := c.consumers
	for _, h := range []struct {
		kind  ckind
		spans map[cevent][]lsnSpan
	}{{ckDLQ, cc.dlqHeld}, {ckInflight, cc.inflightHeld}} {
		if b.kind == h.kind && a.kind != h.kind {
			if n := len(h.spans[ev]); n > 0 && h.spans[ev][n-1].to == 0 {
				h.spans[ev][n-1].to = lsn
			}
		}
		if a.kind == h.kind && b.kind != h.kind {
			h.spans[ev] = append(h.spans[ev], lsnSpan{from: lsn})
		}
	}
}

// trackDelivery records the deliveries that the move of the event ev from b
// to a at lsn starts and ends: a delivery starts when the event comes into
// process with a token that it was not in process with before, and ends when
// the event leaves process with that token. An EXTEND moves its deadline.
func (c *txChecker) trackDelivery(lsn logentry.LSN, ev cevent, b, a cstate) {
	cc := c.consumers
	active := func(st cstate) bool { return st.kind == ckInflight && !st.val.inflight.RetryWaiting }
	same := active(b) && active(a) && b.val.inflight.Token == a.val.inflight.Token
	if active(b) && !same {
		if d := cc.deliveries[deliveryKey{ev: ev, token: b.val.inflight.Token}]; d != nil && d.end == 0 {
			d.end = lsn
		}
	}
	switch {
	case same:
		if d := cc.deliveries[deliveryKey{ev: ev, token: a.val.inflight.Token}]; d != nil {
			d.f.DueAt = a.val.inflight.DueAt
		}
	case active(a):
		cc.deliveries[deliveryKey{ev: ev, token: a.val.inflight.Token}] = &deliveryStart{lsn: lsn, f: a.val.inflight}
	}
}

// checkEntering checks EV-5 and TN-2 on the event ev of the tenant g that
// the entry at lsn, at the leader time now, moves from b into waiting or
// into process: it comes into the state of its Consumer only while its
// Stream holds it as visible and not canceled, it is not in process before
// its visible_at, and no PURGE TENANT of its tenant committed after its
// entry.
func (c *txChecker) checkEntering(lsn logentry.LSN, g cgroup, ev cevent, b, a cstate, now int64) {
	if a.kind != ckPending && a.kind != ckInflight || b.kind == ckInflight {
		return
	}
	cc := c.consumers
	name, tag := cc.consumerName(ev.consumer), c.eventTagOf(ev.id)
	if vis := a.val.event.VisibleAt; vis > now {
		c.add("EV-5", "the committed entry at LSN %d makes the event %s %s for the Consumer %s at %d microseconds, before its visible_at at %d", lsn, tag, describeCState(a), name, now, vis)
	}
	ce := c.streams.byID[ev.id]
	if b.kind == ckOther {
		switch {
		case ce == nil:
			c.add("EV-5", "the committed entry at LSN %d makes the event %s %s for the Consumer %s, and no committed entry appended it to a Stream", lsn, tag, describeCState(a), name)
		case ce.canceledAt != 0 && ce.canceledAt <= lsn:
			c.add("EV-5", "the committed entry at LSN %d makes the event %s %s for the Consumer %s, and its CANCEL committed at LSN %d", lsn, tag, describeCState(a), name, ce.canceledAt)
		case !ce.heldIn(lsn, lsn):
			c.add("EV-5", "the committed entry at LSN %d makes the event %s %s for the Consumer %s, and its Stream does not hold it as visible at that LSN", lsn, tag, describeCState(a), name)
		}
	}
	tn, has := g.tenant.ID()
	if !has || ce == nil {
		return
	}
	for _, p := range cc.purged[tn] {
		if ce.lsn < p && p < lsn {
			c.add("TN-2", "the PURGE TENANT of the tenant %s committed at LSN %d, and the committed entry at LSN %d makes its event %s, from before it, %s for the Consumer %s", tn, p, lsn, tag, describeCState(a), name)
			return
		}
	}
}

// describeCState describes the state st of an event of a Consumer.
func describeCState(st cstate) string {
	switch st.kind {
	case ckPending:
		return "waiting for a delivery"
	case ckInflight:
		if st.val.inflight.RetryWaiting {
			return "waiting for a redelivery"
		}
		return fmt.Sprintf("in delivery %d", st.val.inflight.DeliverCount)
	case ckDLQ:
		return "in the DLQ"
	case ckOther, ckMeta, ckLock:
	}
	return "in no state"
}

// checkSettleValid checks EV-4 on the settlement of the delivery f of ev
// that the entry at lsn of operation i committed: the delivery is not
// waiting for a redelivery, and its deadline is after the leader time now
// of the entry.
func (c *txChecker) checkSettleValid(lsn logentry.LSN, i int, ev cevent, f keyspace.ConsumerInflight, now int64, fromSettle bool) {
	if f.DueAt > now {
		return
	}
	by := "an action of Settle"
	if !fromSettle && i >= 0 {
		by = fmt.Sprintf("the transaction of operation %d", c.ops[i].ID)
	}
	c.add("EV-4", "%s settles the delivery %d of the event %s to the Consumer %s at LSN %d, at %d microseconds, and the ack_wait of the delivery passed at %d", by, f.DeliverCount, c.eventTagOf(ev.id), c.consumers.consumerName(ev.consumer), lsn, now, f.DueAt)
}

// checkFirstDeliveries checks EV-5 and EV-7 on the first deliveries firsts
// of the tenant g of a Consumer on the shard at the entry at lsn.
func (c *txChecker) checkFirstDeliveries(lsn logentry.LSN, shard string, g cgroup, firsts []cval) {
	cc := c.consumers
	st := cc.shards[shard].groups[g]
	name := cc.consumerName(g.consumer)
	for _, f := range firsts {
		for _, p := range st.pending {
			if cmp.Or(cmp.Compare(p.visibleAt, f.inflight.Event.VisibleAt), cmp.Compare(p.seq, f.inflight.Event.Seq)) >= 0 {
				continue
			}
			if p.event.HasOrderingKey {
				if _, held := st.locks[p.event.OrderingKey]; held {
					continue
				}
			}
			c.add("EV-5", "the committed entry at LSN %d delivers the event %s %s to the Consumer %s first, and the older event %s waits for a delivery, with no event in process of its ordering key", lsn, c.eventTagOf(f.id), describeGroupTenant(g), name, c.eventTagOf(p.id))
		}
	}
	if !g.tenant.HasTenant() {
		return
	}
	if d := cc.def(g.consumer); d != nil && uint64(len(st.inflight)) > d.MaxInflightPerTenant {
		c.add("EV-7", "after the committed entry at LSN %d, which delivers an event %s first, the Consumer %s has %d events of the tenant in process, more than its max_inflight_per_tenant of %d", lsn, describeGroupTenant(g), name, len(st.inflight), d.MaxInflightPerTenant)
	}
}

// dlqOver reports whether n bytes of events pass the dead_letter_max_size
// of the Consumer id.
func (c *txChecker) dlqOver(id uint64, n uint64) bool {
	d := c.consumers.def(id)
	return d != nil && d.HasDeadLetterMaxSize && n > d.DeadLetterMaxSize
}

// describeGroupTenant describes the tenant of g for a message.
func describeGroupTenant(g cgroup) string {
	id, has := g.tenant.ID()
	return describeTenant(has, id)
}

// checkGroup checks EV-6 on the tenant g of a Consumer on the shard after
// the entry at lsn: at most one event of each ordering key is in process.
func (c *txChecker) checkGroup(lsn logentry.LSN, shard string, g cgroup) {
	st := c.consumers.shards[shard].groups[g]
	if st == nil {
		return
	}
	held := map[string][][16]byte{}
	for id, v := range st.inflight {
		if v.inflight.Event.HasOrderingKey {
			held[v.inflight.Event.OrderingKey] = append(held[v.inflight.Event.OrderingKey], id)
		}
	}
	for _, key := range slices.Sorted(maps.Keys(held)) {
		if ids := held[key]; len(ids) > 1 {
			slices.SortFunc(ids, func(a, b [16]byte) int { return bytes.Compare(a[:], b[:]) })
			c.add("EV-6", "after the committed entry at LSN %d, the Consumer %s has %d events of one ordering key %s in process, such as %s and %s", lsn, c.consumers.consumerName(g.consumer), len(ids), describeGroupTenant(g), c.eventTagOf(ids[0]), c.eventTagOf(ids[1]))
		}
	}
}

// checkDLQSizes checks EV-9 on the DLQs of the Consumers of the tenants
// touched on the shard after the entry at lsn.
func (c *txChecker) checkDLQSizes(lsn logentry.LSN, shard string, touched map[cgroup]bool) {
	cc := c.consumers
	s := cc.shards[shard]
	seen := map[uint64]bool{}
	for g := range touched {
		seen[g.consumer] = true
	}
	for _, id := range slices.Sorted(maps.Keys(seen)) {
		d := cc.def(id)
		if d == nil || !d.HasDeadLetterMaxSize {
			continue
		}
		var n uint64
		for g, st := range s.groups {
			if g.consumer != id {
				continue
			}
			for _, v := range st.dlq {
				n += uint64(v.dlq.Event.Size)
			}
		}
		if n > d.DeadLetterMaxSize {
			c.add("EV-9", "after the committed entry at LSN %d, the DLQ of the Consumer %s holds %d bytes of events on the shard %q, more than its dead_letter_max_size of %d bytes", lsn, cc.consumerName(id), n, shard, d.DeadLetterMaxSize)
		}
	}
}

// capacity returns the number of the deliveries that the tenant g of a
// Consumer on the shard can take at the leader time now, with no change but
// its deliveries: each redelivery that is due, and the first deliveries of
// the events that wait, one for each ordering key that no event in process
// holds, up to the max_inflight_per_tenant of the Consumer.
func (c *txChecker) capacity(shard string, g cgroup, now int64) int {
	st := c.consumers.shards[shard].groups[g]
	if st == nil {
		return 0
	}
	due := 0
	for _, v := range st.inflight {
		if v.inflight.RetryWaiting && v.inflight.DueAt <= now {
			due++
		}
	}
	firsts := 0
	keys := map[string]bool{}
	for id, v := range st.pending {
		switch _, held := st.locks[v.event.OrderingKey]; {
		case st.inflight[id] != nil:
		case !v.event.HasOrderingKey:
			firsts++
		case !held && !keys[v.event.OrderingKey]:
			keys[v.event.OrderingKey] = true
			firsts++
		}
	}
	if g.tenant.HasTenant() {
		d := c.consumers.def(g.consumer)
		room := 0
		if d != nil && uint64(len(st.inflight)) < d.MaxInflightPerTenant {
			room = int(d.MaxInflightPerTenant) - len(st.inflight)
		}
		firsts = min(firsts, room)
	}
	return due + firsts
}

// deliverable reports whether the tenant g of a Consumer on the shard can
// take a delivery at the leader time now.
func (c *txChecker) deliverable(shard string, g cgroup, now int64) bool {
	return c.capacity(shard, g, now) > 0
}

// checkFairness checks EV-8 on the deliveries delivered of the entry at lsn
// on the shard. For each pair of tenants of a Consumer that both could take
// a delivery at the start of the entry, by capBefore, it looks for an order
// of the deliveries of the entry to the two that keeps the difference of
// their deliveries at most 1 while both can take one: a tenant can take one
// until it took as many as it could at the start of the entry. When no
// order does, the entry is a violation. The difference goes on to the next
// entry while both can still take a delivery, and starts again from 0
// otherwise. A tenant of shrunk lost an event that waited in the entry, so
// the check does not know when it stopped being able to take a delivery,
// and starts its pairs again.
func (c *txChecker) checkFairness(lsn logentry.LSN, shard string, capBefore map[cgroup]int, delivered map[cgroup]int, shrunk map[cgroup]bool) {
	cc := c.consumers
	s := cc.shards[shard]
	now := c.leaderTime[lsn].UnixMicro()
	consumers := map[uint64]bool{}
	for g := range delivered {
		consumers[g.consumer] = true
	}
	for _, id := range slices.Sorted(maps.Keys(consumers)) {
		var groups []cgroup
		for g := range s.groups {
			if g.consumer == id {
				groups = append(groups, g)
			}
		}
		slices.SortFunc(groups, compareCGroups)
		for x, a := range groups {
			for _, b := range groups[x+1:] {
				p := fairPair{consumer: id, a: a.tenant, b: b.tenant}
				ca, cb, da, db := capBefore[a], capBefore[b], delivered[a], delivered[b]
				if ca == 0 || cb == 0 || shrunk[a] || shrunk[b] {
					delete(s.fair, p)
					continue
				}
				d0 := s.fair[p]
				if !fairOrderExists(d0, ca, cb, da, db) {
					c.add("EV-8", "the committed entry at LSN %d delivers %d events %s and %d events %s of the Consumer %s on the shard %q, after a difference of %d, and no order of these deliveries keeps the difference at most 1 while both could take a delivery: %d and %d at the start of the entry", lsn, da, describeGroupTenant(a), db, describeGroupTenant(b), cc.consumerName(id), shard, d0, ca, cb)
					delete(s.fair, p)
					continue
				}
				if da >= ca || db >= cb || !c.deliverable(shard, a, now) || !c.deliverable(shard, b, now) {
					delete(s.fair, p)
					continue
				}
				s.fair[p] = d0 + da - db
			}
		}
	}
}

// fairOrderExists reports whether some order of da deliveries to a tenant a
// and db to a tenant b keeps the difference d0 plus the deliveries to a less
// the deliveries to b at most 1 while both can take a delivery: a can take
// one until it took ca, and b until it took cb, and the delivery that takes
// the last of them is the last that counts.
func fairOrderExists(d0, ca, cb, da, db int) bool {
	seen := map[[2]int]bool{}
	var walk func(i, j int) bool
	walk = func(i, j int) bool {
		if i == da && j == db {
			return true
		}
		if seen[[2]int{i, j}] {
			return false
		}
		seen[[2]int{i, j}] = true
		if i < da {
			if d := d0 + i + 1 - j; d >= -1 && d <= 1 && (i+1 == ca || walk(i+1, j)) {
				return true
			}
		}
		if j < db {
			if d := d0 + i - j - 1; d >= -1 && d <= 1 && (j+1 == cb || walk(i, j+1)) {
				return true
			}
		}
		return false
	}
	return walk(0, 0)
}

// checkPurge checks TN-2 after the entry at lsn of operation i on the
// shard, when the batch purges a tenant: no Consumer of the shard has state
// of the tenant, and the entry writes at most purgeConsumerWrites keys of
// the state of each Consumer.
func (c *txChecker) checkPurge(lsn logentry.LSN, i int, shard string, writes map[uint64]int) {
	if i < 0 {
		return
	}
	cc := c.consumers
	op := c.ops[i]
	for j, st := range c.statements[i] {
		if _, ok := st.(*syntax.PurgeTenant); !ok {
			continue
		}
		tn, err := statementTenant(st.(*syntax.PurgeTenant).Tenant, op.Request.Steps[j].Params, op.Request.Tenant)
		if err != nil {
			continue
		}
		purged := keyspace.ForTenant(tn)
		cc.purged[tn] = append(cc.purged[tn], lsn)
		for _, g := range slices.SortedFunc(maps.Keys(cc.shards[shard].groups), compareCGroups) {
			st := cc.shards[shard].groups[g]
			if g.tenant != purged || len(st.pending)+len(st.inflight)+len(st.dlq) == 0 {
				continue
			}
			c.add("TN-2", "after the committed entry at LSN %d of the PURGE TENANT of operation %d, the Consumer %s still has events of the tenant %s: %d waiting, %d in process, and %d in its DLQ", lsn, op.ID, cc.consumerName(g.consumer), tn, len(st.pending), len(st.inflight), len(st.dlq))
		}
		for _, id := range slices.Sorted(maps.Keys(writes)) {
			if writes[id] > purgeConsumerWrites {
				c.add("TN-2", "the committed entry at LSN %d of the PURGE TENANT of operation %d writes %d keys of the state of the Consumer %s, more than the %d that the deletion of the state of one tenant takes", lsn, op.ID, writes[id], cc.consumerName(id), purgeConsumerWrites)
			}
		}
	}
}

// checkConsumerEnds runs the checks of the Consumers that need every
// commit: each delivery that a worker got is a delivery that a committed
// entry started, each action of Settle that succeeded settled its delivery,
// and the tables of the effects hold at most one row of each event of each
// Consumer.
func (c *txChecker) checkConsumerEnds() {
	cc := c.consumers
	c.checkDeliveries()
	effects := map[[2]string]int{}
	for _, name := range []string{cwTable, cwTenantTable} {
		id, ok := c.model.names[name]
		if !ok {
			continue
		}
		for _, r := range c.model.rows[id] {
			if v := r.values[len(r.values)-1]; v.String != nil {
				if consumer, event, ok := parseEffectKey(*v.String); ok {
					effects[[2]string{consumer, event}]++
				}
			}
		}
	}
	for _, k := range slices.SortedFunc(maps.Keys(effects), func(a, b [2]string) int { return cmp.Or(strings.Compare(a[0], b[0]), strings.Compare(a[1], b[1])) }) {
		if n := effects[k]; n > 1 {
			c.add("EV-3", "the tables of the effects hold %d rows of the event with the event ID %s of the Consumer %s, which its workers processed more than once", n, k[1], k[0])
		}
	}
	for _, d := range slices.SortedFunc(maps.Keys(cc.settles), func(a, b deliveryKey) int {
		return cmp.Or(compareCEvents(a.ev, b.ev), cmp.Compare(a.token, b.token))
	}) {
		for _, a := range cc.settles[d] {
			if !a.used && !a.unknown && a.action != SettleExtend {
				c.add("EV-4", "an action of Settle succeeded with %s of a delivery of the event %s to the Consumer %s, and no committed entry settles that delivery", strings.ToUpper(a.action), c.eventTagOf(d.ev.id), cc.consumerName(d.ev.consumer))
			}
		}
	}
}

// checkDeliveries checks EV-1 and EV-4 on each delivery of the record of
// the Consumers: its receipt names a delivery of its event to its Consumer
// that a committed entry started, with its deliver_count and its ack_wait,
// and it has the sequence number, the type, the tenant, the ordering key,
// and the tag of the payload of the committed event.
func (c *txChecker) checkDeliveries() {
	cc := c.consumers
	ids := map[string]uint64{}
	for id, name := range cc.names {
		ids[name] = id
	}
	for _, rc := range c.consumes {
		if rc.Kind != ConsumeDelivery || rc.Delivery == nil {
			continue
		}
		d := rc.Delivery
		r, err := keyspace.DecodeReceipt(d.Receipt)
		id, known := ids[rc.Consumer]
		rtn, rhas := r.Tenant.ID()
		if err != nil || r.Kind != keyspace.ReceiptDelivery || !known || r.ObjectID != id || eventIDText(r.EventID) != d.EventID || rhas != (d.Tenant != "") || rtn != d.Tenant {
			c.add("EV-4", "record %d of the Consumers is a delivery of the event %s to the Consumer %s, %s, and its receipt does not name a delivery of that event of that tenant to that Consumer", rc.Index, d.Tag, rc.Consumer, describeTenant(d.Tenant != "", d.Tenant))
			continue
		}
		ev := cevent{consumer: id, id: r.EventID}
		start := cc.deliveries[deliveryKey{ev: ev, token: r.Token}]
		tag := c.eventTagOf(r.EventID)
		switch {
		case start == nil:
			c.add("EV-4", "record %d of the Consumers is a delivery of the event %s to the Consumer %s, and no committed entry started the delivery that its receipt names", rc.Index, tag, rc.Consumer)
		case start.f.DeliverCount != d.DeliverCount || start.f.AckWaitMicros != d.AckWaitMicros:
			c.add("EV-4", "record %d of the Consumers is a delivery of the event %s to the Consumer %s with the deliver_count %d and the ack_wait of %d microseconds, and the committed entry at LSN %d started that delivery with %d and %d", rc.Index, tag, rc.Consumer, d.DeliverCount, d.AckWaitMicros, start.lsn, start.f.DeliverCount, start.f.AckWaitMicros)
		}
		ce := c.streams.byID[r.EventID]
		if ce == nil {
			c.add("EV-1", "record %d of the Consumers is a delivery of the event %s to the Consumer %s, which no committed entry appended to a Stream", rc.Index, tag, rc.Consumer)
			continue
		}
		e := ce.event
		var diffs []string
		differs := func(field string, got, want any) {
			if got != want {
				diffs = append(diffs, fmt.Sprintf("the %s %v in place of %v", field, got, want))
			}
		}
		differs("sequence number", d.Seq, e.Seq)
		differs("type", d.Type, e.Type)
		differs("tenant", d.Tenant, e.Tenant)
		differs("ordering key", d.OrderingKey, e.OrderingKey)
		differs("tag of the payload", d.Tag, ce.tag())
		if len(diffs) > 0 {
			c.add("EV-1", "record %d of the Consumers is a delivery of the event %s to the Consumer %s with %s", rc.Index, tag, rc.Consumer, strings.Join(diffs, ", "))
		}
	}
}

// consumerRead returns the Consumer whose DLQ the statement s reads with
// dead_letters(), or "" with ok for a read of system.inflight.
func consumerRead(s syntax.Statement) (consumer string, ok bool) {
	q, isQuery := s.(*syntax.Query)
	if !isQuery || len(q.Selects) != 1 || q.Selects[0].From == nil {
		return "", false
	}
	if f, isFunc := q.Selects[0].From.First.(*syntax.TableFunc); isFunc {
		if f.Name.Name != "dead_letters" || len(f.Args) != 1 {
			return "", false
		}
		col, isCol := f.Args[0].(*syntax.ColumnRef)
		if !isCol || len(col.Parts) != 1 {
			return "", false
		}
		return col.Parts[0].Name, true
	}
	t, isTable := q.Selects[0].From.First.(*syntax.TableName)
	if !isTable || t.Name.Schema == nil || t.Name.Schema.Name != "system" {
		return "", false
	}
	return "", true
}

// isReceiptInvalid reports whether reason is RECEIPT_INVALID.
func isReceiptInvalid(reason string) bool { return reason == reasons.ReceiptInvalid.Reason() }

// checkConsumerReads checks each read of a DLQ with dead_letters() and of
// system.inflight in a life without load, whose commits are from lo to hi
// (quietWindows): the read returns each event that the DLQ holds, or that is
// in process, from lo to hi, and only events that it holds at some LSN from
// lo to hi.
func (c *txChecker) checkConsumerReads() {
	cc := c.consumers
	ids := map[string]uint64{}
	for id, name := range cc.names {
		ids[name] = id
	}
	quiet := c.quietWindows()
	for i, op := range c.ops {
		res := results(op)
		for j, s := range c.statements[i] {
			name, ok := consumerRead(s)
			if !ok || j >= len(res) || op.Outcome != OK || op.Request.Tenant != "" {
				continue
			}
			lo, hi, ok := quiet(i)
			if !ok {
				continue
			}
			spans, what := cc.dlqHeld, "the DLQ of the Consumer "+name+" holds"
			if name == "" {
				spans, what = cc.inflightHeld, "are in process"
			}
			seen, err := readConsumerEvents(res[j], name, ids)
			if err != nil {
				c.add("", "statement %d of operation %d reads the events of the Consumers, and its result is not events: %v", j, op.ID, err)
				continue
			}
			for _, ev := range slices.SortedFunc(maps.Keys(seen), compareCEvents) {
				if n := seen[ev]; n > 1 {
					c.add("TX-2", "statement %d of operation %d reads the events that %s after the load, and returns the event %s of the Consumer %s in %d rows", j, op.ID, what, c.eventTagOf(ev.id), cc.consumerName(ev.consumer), n)
				}
			}
			for _, ev := range slices.SortedFunc(maps.Keys(spans), compareCEvents) {
				if name != "" && ev.consumer != ids[name] {
					continue
				}
				in, through := false, false
				for _, sp := range spans[ev] {
					in = in || sp.from <= hi && (sp.to == 0 || lo < sp.to)
					through = through || sp.from <= lo && (sp.to == 0 || hi < sp.to)
				}
				switch {
				case through && seen[ev] == 0:
					c.add("TX-2", "statement %d of operation %d reads the events that %s after the load, and does not return the event %s of the Consumer %s, which it holds from LSN %d to LSN %d", j, op.ID, what, c.eventTagOf(ev.id), cc.consumerName(ev.consumer), lo, hi)
				case seen[ev] > 0 && !in:
					c.add("TX-2", "statement %d of operation %d reads the events that %s after the load, and returns the event %s of the Consumer %s, which it does not hold from LSN %d to LSN %d", j, op.ID, what, c.eventTagOf(ev.id), cc.consumerName(ev.consumer), lo, hi)
				}
				delete(seen, ev)
			}
			for _, ev := range slices.SortedFunc(maps.Keys(seen), compareCEvents) {
				c.add("TX-2", "statement %d of operation %d reads the events that %s after the load, and returns the event %s of the Consumer %s, which no committed entry put there", j, op.ID, what, c.eventTagOf(ev.id), cc.consumerName(ev.consumer))
			}
		}
	}
}

// readConsumerEvents returns the number of the rows of each event of the
// Consumers that the result res of a read of the DLQ of the Consumer name,
// or of system.inflight when name is "", holds. ids holds the ID of each
// Consumer by its name.
func readConsumerEvents(res StepResult, name string, ids map[string]uint64) (map[cevent]int, error) {
	col := func(n string) int { return slices.IndexFunc(res.Columns, func(c Column) bool { return c.Name == n }) }
	idCol, nameCol := col("event_id"), col("consumer_name")
	if idCol < 0 || name == "" && nameCol < 0 {
		return nil, fmt.Errorf("the result has no column event_id or consumer_name")
	}
	out := map[cevent]int{}
	for _, row := range res.Rows {
		v := row[idCol]
		if v.UUID == nil {
			return nil, fmt.Errorf("a value of the kind %s in place of the UUID of an event", v.kind())
		}
		id, err := uuidvalue.Parse(*v.UUID)
		if err != nil {
			return nil, err
		}
		consumer := name
		if name == "" {
			if row[nameCol].String == nil {
				return nil, fmt.Errorf("a value of the kind %s in place of the name of a Consumer", row[nameCol].kind())
			}
			consumer = *row[nameCol].String
		}
		cid, ok := ids[consumer]
		if !ok {
			return nil, fmt.Errorf("the Consumer %s has no committed definition", consumer)
		}
		out[cevent{consumer: cid, id: id}]++
	}
	return out, nil
}

// checkConsumerDefs checks the definitions of the Consumers that the entry
// at lsn with the changes ch of the batch b writes, against the statements
// of the batch: each name of a Consumer is the name of a CREATE CONSUMER of
// the batch, with the definition that the load gives it, and each other
// definition is the one before the entry with the change of an ALTER
// CONSUMER of the batch.
func (c *txChecker) checkConsumerDefs(b *batchRun, ch *entryChanges, add func(invariant, format string, args ...any)) {
	cc := c.consumers
	for _, name := range slices.Sorted(maps.Keys(ch.consumerNames)) {
		id := ch.consumerNames[name]
		if _, ok := b.createdConsumers[name]; !ok {
			add("TX-2", "changes the name of the Consumer %s, which no statement of the batch creates", name)
			continue
		}
		spec, ok := consumerSpecOf(name)
		d := ch.consumers[id]
		if !ok || d == nil {
			add("TX-2", "creates the Consumer %s, which the load does not have, or with no definition", name)
			continue
		}
		want := spec.def
		want.ID, want.Stream, want.StreamSchema, want.StreamName = id, d.Stream, d.StreamSchema, spec.stream
		if sid, ok := ch.streamNames[spec.stream]; ok && sid != d.Stream {
			add("TX-2", "creates the Consumer %s on the Stream %d, and its Stream %s is the Stream %d", name, d.Stream, spec.stream, sid)
		}
		if *d != want {
			add("TX-2", "creates the Consumer %s with the definition %+v, and its statement gives %+v", name, *d, want)
		}
	}
	for _, id := range slices.Sorted(maps.Keys(ch.consumers)) {
		if slices.Contains(slices.Collect(maps.Values(ch.consumerNames)), id) {
			continue
		}
		name := cc.consumerName(uint64(id))
		i := slices.IndexFunc(b.alteredConsumers, func(a *syntax.AlterConsumer) bool { return a.Name.Name.Name == name })
		alter, ok := consumerAlterOf("ALTER CONSUMER " + name)
		if i < 0 {
			add("TX-2", "writes the definition of the Consumer %s, which no statement of the batch changes", name)
			continue
		}
		old := cc.def(uint64(id))
		if !ok || old == nil {
			add("TX-2", "changes the Consumer %s, which the load does not change, or which has no definition before", name)
			continue
		}
		want := *old
		alter.apply(&want)
		if *ch.consumers[id] != want {
			add("TX-2", "changes the Consumer %s to the definition %+v, and its statement gives %+v", name, *ch.consumers[id], want)
		}
	}
}

// attachesConsumer reports whether the batch b creates a Consumer of the
// Stream d, whose definition then names it.
func attachesConsumer(b *batchRun, d *catalog.Stream) bool {
	return slices.ContainsFunc(d.Consumers, func(a catalog.AttachedConsumer) bool {
		_, ok := b.createdConsumers[a.Name]
		return ok
	})
}
