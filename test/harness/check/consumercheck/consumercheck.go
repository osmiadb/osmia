package consumercheck

import (
	"cmp"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
)

// The checks of the Consumers run on the history, the record of the
// Consumers, and the committed entries of a run on a server, as a part of
// CheckTransactions. A Queue is a Consumer of itself: the state of its one
// competing delivery has the object ID of the Queue (queueAsConsumer), and
// an event of a Queue waits for a delivery from the entry that makes it
// visible, as no index of the visible events holds it. They follow the state of each Consumer on each shard
// through the keys of the kind consumer_state that the entries write, in the
// commit order: an event waits for a delivery while its Consumer has its key
// among the events that wait, at its place in the queue of its tenant, is in
// process while it has its key among the events in process, which says
// whether it waits for a redelivery, and is in the DLQ while it has its key
// there. An entry moves an event from one of these states to another, or out
// of them. The checks find the cause of each move in the entry: the
// settlements of the batch of the entry, the lone settlements that
// succeeded, which name the delivery by its receipt, the REDRIVEs, the
// deletes from a DLQ, and the SEEKs of the batch, the times of the entry,
// and the deletions of the events.
//
//   - EV-1: each delivery that a worker got has the receipt of a delivery
//     that a committed entry started, and the sequence number, the type, the
//     tenant, the ordering key, and the tag of the payload of the committed
//     event, also after a REDRIVE. With EV-4, it also has the deliver_count,
//     the ack_wait, and the redrive_count of that delivery. So a delivery
//     comes from its entry, and the checks of the entries below order it
//     against the ACK, the TERM, and the PURGE TENANT of its event. A first
//     delivery, also after a REDRIVE or a SEEK, has the deliver_count 1, and
//     a redelivery one more than the delivery before it, but a delivery
//     after a DEFER, which keeps it. The redrive_count
//     counts the committed REDRIVEs of the event: a REDRIVE counts one more,
//     and a delivery and a move to the DLQ keep it. An event that its Stream
//     or a SEEK gives has the redrive_count 0, and counts the REDRIVEs after
//     it.
//   - EV-2: an event leaves the state of a Consumer only with an ACK of its
//     delivery, a move to the DLQ, or a deletion: of the event, by a limit of
//     its Stream, by TRUNCATE STREAM, by PURGE TENANT, or by a SEEK of its
//     tenant. A delivery that ends without a settlement ends because its
//     ack_wait passed, and waits for a redelivery.
//   - EV-3: an event whose ACK committed does not wait for a delivery or come
//     into process again until a SEEK of its tenant commits, a transaction
//     that ACKs an event commits at most once for the event, and an event
//     that went to the DLQ is not delivered again but after a REDRIVE of
//     its tenant moved it back, or after it left the DLQ, by a delete or a
//     limit of the DLQ, and a SEEK of its tenant gave it again. No event is
//     in the DLQ and waits or is in process too. Once its tenant has a SEEK,
//     an event comes into the state of the Consumer from its Stream only
//     when the last SEEK takes it: TO LATEST takes the events that became
//     visible after it, TO TIMESTAMP those whose visible_at is at its time
//     or after it, and TO SEQ those whose sequence number is its number or
//     more.
//   - EV-4: each settlement that committed names a delivery in process at
//     the leader time of its entry: with the token of its receipt, not
//     waiting for a redelivery, before its deadline, and with no SEEK of its
//     tenant after the delivery started. A lone settlement that succeeded
//     settled its delivery in a committed entry. The receipt of a delivery
//     names the epoch of the SEEKs of its tenant after the entry that
//     started it. Each Consume stream receives at most one SubscribeResult
//     handshake before any delivery, with a canonical <namespace>.<name>
//     target matching the subscribed target and max_deliver in [1, 1000]
//     matching a committed catalog policy reachable during [Invoked, At]
//     (checkSubscriptions); each delivery carries a max_deliver in [1, 1000]
//     matching the policy of its starting entry (checkDeliveries).
//   - EV-5: an event comes into the state of a Consumer only while its
//     Stream holds it as visible, not canceled, and at or after its
//     visible_at, and is delivered at or after its visible_at. A first
//     delivery of an event of a tenant leaves no event of the tenant that
//     waits before it in the queue waiting for a delivery, unless an event in
//     process holds the ordering key of that event. The queue holds an event
//     that became visible at its visible_at and seq, and an event that a
//     REDRIVE moved back at the place that the REDRIVE gave it.
//   - EV-6: at most one event of an ordering key of a tenant is in process,
//     and a REDRIVE puts its events after each event of the tenant that
//     waited before it.
//   - EV-7: a first delivery of an event of a tenant leaves at most
//     max_delivering_per_tenant events of the tenant in process, and of an
//     event of no tenant at most max_delivering events of no tenant: deferred
//     events count, and hold their ordering keys (EV-6).
//   - EV-8: while two tenants of a Consumer on a shard can take a delivery,
//     the numbers of their deliveries differ by at most 1. An entry writes
//     its keys in the order of the keys, not in the order of its deliveries,
//     so the check reports an entry only when no order of its deliveries
//     keeps the difference at most 1 while both tenants can take one, from
//     what each could take at the start of the entry.
//   - EV-9: after each entry, the DLQ of a Consumer on a shard has at most
//     its dead_letter_max_bytes bytes of events, and the DLQ of each tenant
//     with events in it at most its dead_letter_max_bytes_per_tenant bytes,
//     with the events that a REDRIVE moved back and that are not settled:
//     out of its Stream, which no SEEK deletes (EV-2), and, for a Consumer
//     that is not a Queue, in its Stream. The limit of a tenant holds once
//     the bound of the bytes of each tenant that the shard records is at
//     most the limit, which an ALTER that lowers the limit leaves above it
//     for a few entries. The events of a Queue that are not settled at most its max_bytes bytes,
//     and those of a tenant its max_bytes_per_tenant: an ACK and a move to the
//     DLQ take an event out of them at once. The steps of the probes of the
//     limits (limitProbe) fail with BUFFER_FULL and TENANT_QUOTA_EXCEEDED
//     and the objectType and the objectName of their object, or succeed.
//   - EV-3, TX-2: an event enters a DLQ from no state only with INSERT INTO
//     dead_letters() of the Consumer or the Queue in its own entry, with the
//     reason and the counts of the statement, and no other Consumer of its
//     Stream gets it.
//   - EV-2: an event whose ack_wait passed waits from retry_delay_min up to
//     retry_delay_max for its redelivery, and a DEFER at max_defer moves it
//     to the DLQ with its deliver_count and its DEFERs. A stream of Consume of
//     one tenant gets the events of that tenant alone (TN-1).
//   - TN-2: after the entry of a PURGE TENANT, no Consumer of the shard has
//     state of the tenant, no later entry gives an event of the tenant from
//     before the PURGE TENANT to a Consumer again, and the entry deletes that
//     state with at most purgeConsumerWrites writes for each Consumer,
//     whatever the number of the events.
//   - EV-10: the checks of the pauses (consumerpausecheck.go).
//   - TX-3: a REDRIVE or a delete from a DLQ takes as many events as its
//     result counts, and, for the conditions on the type or the reason of
//     the events that the load sends, takes the events that it selects: none
//     that it does not select, and the oldest that it selects, by
//     dead_lettered_at and event ID, up to its LIMIT.
//
// A read of dead_letters() returns the events that the DLQ holds through
// its window, and only events that it holds at some point of the window,
// as a read of a Stream does.
//
// The messages name the events by their tags (EventTag), and hold no
// receipt.

// isConsumerKey reports whether key is a key of the state of the Consumers.
func IsConsumerKey(key []byte) bool { return checkcore.IsConsumerKey(key) }

// isConsumerRange reports whether the range r deletes keys of the state of
// the Consumers.
func IsConsumerRange(r logentry.TableDeleteRange) bool { return checkcore.IsConsumerRange(r) }

// purgeConsumerWrites bounds the writes of the state of one Consumer that
// the entry of a PURGE TENANT makes: the range of the tenant, the state of
// the Consumer on the shard, and the keys of the tenant among the oldest
// events of the DLQs, the earliest waiting events, and the tenants whose
// SEEK goes on.
const purgeConsumerWrites = 6

// cevent is an event of a Consumer.
type cevent struct {
	consumer ids.ObjectID
	id       [16]byte
}

// cgroup is a tenant of a Consumer, or the events of no tenant of it.
type cgroup struct {
	consumer ids.ObjectID
	tenant   keyspace.Tenant
}

// ckind is what a key of the state of a Consumer holds.
type ckind uint8

const (
	ckOther ckind = iota
	ckMeta
	ckStats
	ckPending
	ckInflight
	ckDLQ
	ckLock
	ckSeek
)

// cval is a key of the state of a Consumer, decoded.
type cval struct {
	kind  ckind
	group cgroup
	id    [16]byte
	// place is the place of the key of an event that waits, pending its
	// value, and event its event.
	place    consumerkey.ConsumerQueuePos
	pending  consumerkey.ConsumerPending
	event    consumerkey.ConsumerEvent
	inflight consumerkey.ConsumerInflight
	dlq      consumerkey.ConsumerDeadLetter
	deadAt   ids.EpochMicros
	// stats is the value of the key of the counts of a tenant, and meta the
	// value of the key of the state of a Consumer on the shard.
	stats consumerkey.ConsumerTenantStats
	meta  consumerkey.ConsumerShardMeta
	// band is the band of the key of an event that waits or is in process.
	band consumerkey.ConsumerBand
	// orderingKey is the ordering key of a key of an ordering key in
	// process.
	orderingKey string
}

// queuePlace is the place of an event in the queue of its tenant: by the
// place of its key, and then by its event ID.
type queuePlace struct {
	pos consumerkey.ConsumerQueuePos
	id  [16]byte
}

// compareQueuePlaces orders the places of the events of a queue.
func compareQueuePlaces(a, b queuePlace) int {
	return cmp.Or(a.pos.Compare(b.pos), checkcore.CompareEventID(a.id, b.id))
}

// placeOf returns the place of v, a key of an event that waits.
func (v *cval) placeOf() queuePlace { return queuePlace{pos: v.place, id: v.id} }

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
	consumer ids.ObjectID
	a, b     keyspace.Tenant
}

// settleAct is a settlement of a delivery: of an ACK, a NAK, a DEFER, or a
// TERM of a batch, or of a lone settlement that succeeded, or whose outcome
// is unknown, with the delivery that its receipt names. rec is the index of
// the record of the lone settlement, or -1 for a settlement of a batch.
// unknown says that the lone settlement may not have run.
type settleAct struct {
	action  string
	ev      cevent
	token   uint64
	rec     int
	unknown bool
	used    bool
}

// consumerChecker holds what the checks of the Consumers read.
type Checker struct {
	// names holds the name of each Consumer.
	names map[ids.ObjectID]string
	// policies holds the committed (object ID, max_deliver) bindings of each
	// canonical target name (<namespace>.<name>) in commit order.
	policies map[string][]policyEntry
	// defs holds the definition of each Consumer, as the last entry that
	// wrote it gives it. Meta writes the definitions, and the entries of a
	// Data Shard come after the entry of Meta of the catalog version that
	// they have, and before the next one, in the commit order of a run on a
	// server.
	defs   map[ids.ObjectID]*catalog.Consumer
	shards map[ids.ShardID]*cshard
	// queues holds the definition of each Queue, whose ID is the ID of its
	// one competing delivery state, as a Consumer of itself (queueAsConsumer).
	queues map[ids.ObjectID]*catalog.Queue
	// batchActs holds the settlements of the batch of each operation, and
	// settles the lone settlements that succeeded, by their deliveries.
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
	// settled holds the deliveries that a settlement of a committed entry
	// settled.
	settled map[deliveryKey]bool
	// lastExpired holds the events whose last delivery ended because its
	// ack_wait passed, and resume the ordering keys whose event in process
	// moved to the DLQ while another event of the key waited
	// (consumerscenes.go).
	lastExpired map[cevent]bool
	resume      map[orderingScope]bool
	scenes      checkcore.Scenes
	// deliveries holds each delivery that a committed entry started, by its
	// receipt, dead the LSN at which each event went to the DLQ of its
	// Consumer, and purged the LSNs of the commits of PURGE TENANT of each
	// tenant.
	deliveries map[deliveryKey]*deliveryStart
	dead       map[cevent]logentry.LSN
	purged     map[string][]logentry.LSN
	// seeks holds the committed SEEKs of each tenant of each Consumer, in
	// the commit order, and seekEnded the deliveries that the entry of a
	// SEEK of their tenant ended, by the LSN of that entry.
	seeks     map[cgroup][]seekAt
	seekEnded map[deliveryKey]logentry.LSN
	// deadLeft holds the LSN at which each event of dead left the DLQ with
	// no REDRIVE: by a delete from the DLQ, by the limits of the DLQ, or by
	// a deletion of its tenant.
	deadLeft map[cevent]logentry.LSN
	// redriven holds the number of the committed REDRIVEs of each event of
	// each Consumer since its Stream or the last SEEK gave it.
	redriven map[cevent]uint64
	// gaveBack holds the events in delivery that the entry of a FENCE
	// TENANT gave back, until their next delivery.
	gaveBack map[cevent]bool
	// waitedFenced holds the events that waited for a redelivery when the
	// entry of a FENCE TENANT committed, until their next delivery.
	waitedFenced map[cevent]bool
	// owed holds, for each tenant of each Consumer, the events that its last
	// SEEK gives and that did not wait for a delivery or come into process
	// since.
	owed map[cgroup]*seekOwed
	// dlqCounts holds the REDRIVEs and the deletes from a DLQ of the
	// committed entries, with the number of the events that each took, for
	// checkDLQCounts.
	dlqCounts []dlqCount
	// oneTenant holds the names of the Consumers and the Queues that a stream
	// of Consume of one tenant (SubscribeInit.tenant) took a delivery of.
	oneTenant map[string]bool
	// life tracks the highest server life observed across committed entries
	// with an associated operation, so autonomous entries reuse it when
	// gating per-life WallClockMovedFromLife checks.
	life int
}

// dlqCount is the REDRIVE or the delete from a DLQ what, statement step of
// the batch of operation op, whose committed entry at lsn took moved events
// from the DLQ of the tenant of group.
type dlqCount struct {
	lsn   logentry.LSN
	op    int
	step  int
	what  string
	group cgroup
	moved int
}

// seekOwed is the events that the SEEK seek gives, by their event IDs: the
// events of its tenant that its Stream held as visible at its entry, that the
// filter of the Consumer and the place of the SEEK take, and that were not in
// the DLQ then. later counts those that waited for a delivery or came into
// process in an entry after the entry of the SEEK: its backfill gave them.
type seekOwed struct {
	seek  seekAt
	ids   map[[16]byte]bool
	later int
}

// policyBinding is the object ID and max_deliver bound to a canonical target
// name at a committed catalog entry.
type policyBinding struct {
	id         ids.ObjectID
	maxDeliver uint64
}

// policyEntry records one committed binding (or opt.None when a rename
// unbinds the previous target name without rebinding it in the same entry)
// for a canonical target name at commit lsn of operation op (or -1 for none).
type policyEntry struct {
	lsn     logentry.LSN
	op      int
	binding opt.Val[policyBinding]
}

// deliveryStart is a delivery that the committed entry at lsn started, with
// its record f, whose deadline an EXTEND moves, the epoch of the SEEKs of its
// tenant after that entry, the max_deliver of its Consumer, Queue, or
// Schedule at that entry, and end the LSN of the entry that ended it, or 0.
type deliveryStart struct {
	lsn, end   logentry.LSN
	f          consumerkey.ConsumerInflight
	epoch      uint64
	maxDeliver uint64
}

// seekAt is a committed SEEK of a tenant of a Consumer: the LSN of its
// entry, its place, and for TO TIMESTAMP and TO SEQ, the visible_at and the
// sequence number from which it takes the events. The visible_at comes from
// the counts of the tenant that the entry writes, as the statement computes
// it from NOW().
type seekAt struct {
	lsn  logentry.LSN
	to   syntax.SeekTo
	at   ids.EpochMicros
	seq  uint64
	past bool
}

// takes reports whether the SEEK k takes the event e, whose Stream held it
// as visible from the LSN heldAt: TO LATEST takes only the events that
// became visible after its entry. A SeekTimestamp committed at or before the
// commit time (past == true) takes every event that becomes visible after it.
func (k seekAt) takes(e consumerkey.ConsumerEvent, heldAt logentry.LSN) bool {
	switch k.to {
	case syntax.SeekLatest:
		return heldAt > k.lsn
	case syntax.SeekTimestamp:
		return (k.past && heldAt > k.lsn) || e.VisibleAt >= k.at
	case syntax.SeekSeq:
		return e.Seq >= ids.StreamSeq(k.seq)
	case syntax.SeekEarliest:
	}
	return true
}

// describe describes the place of the SEEK k for a message.
func (k seekAt) describe() string {
	switch k.to {
	case syntax.SeekLatest:
		return "TO LATEST"
	case syntax.SeekTimestamp:
		return fmt.Sprintf("TO TIMESTAMP at %d microseconds", k.at)
	case syntax.SeekSeq:
		return fmt.Sprintf("TO SEQ %d", k.seq)
	case syntax.SeekEarliest:
	}
	return "TO EARLIEST"
}

// dlqStmt is a REDRIVE, a delete from a DLQ, or a SEEK of the batch of an
// entry, with the tenant of the batch: its step, the Consumer that it names,
// and for a REDRIVE and a delete, its selection.
type dlqStmt struct {
	step  int
	group cgroup
	sel   dlqSel
	seek  *syntax.SeekConsumer
}

// entryDLQStmts holds the REDRIVEs, the deletes from a DLQ, and the SEEKs of
// the batch of an entry.
type entryDLQStmts struct {
	redrives, deletes, seeks []dlqStmt
}

// has reports whether stmts holds a statement of the tenant g.
func has(stmts []dlqStmt, g cgroup) bool {
	return slices.ContainsFunc(stmts, func(d dlqStmt) bool { return d.group == g })
}

// dlqSel is the selection of a REDRIVE or of a delete from a DLQ, in the
// forms that the load sends (dlqSelection): a condition that the column
// field, type or dead_letter_reason, equals value, or no condition when field
// is "", and a LIMIT, or none when limit is 0. known is false for another
// form, whose events the checks do not follow.
type dlqSel struct {
	field, value string
	limit        uint64
	known        bool
}

// dlqSelectionOf reads the selection of a REDRIVE or of a delete from a DLQ
// with the condition where and the LIMIT limit, either of which can be nil.
func dlqSelectionOf(where, limit syntax.Expr) dlqSel {
	sel := dlqSel{known: true}
	if where != nil {
		b, ok := where.(*syntax.Binary)
		if !ok || b.Op != syntax.OpEq {
			return dlqSel{}
		}
		col, isCol := b.L.(*syntax.ColumnRef)
		lit, isLit := b.R.(*syntax.Literal)
		if !isCol || !isLit || len(col.Parts) != 1 || lit.Kind != syntax.LiteralString {
			return dlqSel{}
		}
		sel.field, sel.value = col.Parts[0].Name, lit.Text.Raw()
		if sel.field != "type" && sel.field != "_dead_letter_reason" {
			return dlqSel{}
		}
	}
	if limit != nil {
		lit, ok := limit.(*syntax.Literal)
		if !ok || lit.Kind != syntax.LiteralInt {
			return dlqSel{}
		}
		n, err := strconv.ParseUint(lit.Text.Raw(), 10, 64)
		if err != nil || n == 0 {
			return dlqSel{}
		}
		sel.limit = n
	}
	return sel
}

// matches reports whether the event d of a DLQ, of the type typ, matches the
// condition of the selection.
func (sel dlqSel) matches(d consumerkey.ConsumerDeadLetter, typ string) bool {
	switch sel.field {
	case "type":
		return typ == sel.value
	case "_dead_letter_reason":
		return deadLetterReasonName(d.Reason) == sel.value
	}
	return true
}

// deadLetterReasonName returns the dead_letter_reason of the reason r.
func deadLetterReasonName(r consumerkey.DeadLetterReason) string {
	switch r {
	case consumerkey.DeadLetterTerm:
		return "TERM"
	case consumerkey.DeadLetterMaxDefer:
		return "MAX_DEFER"
	case consumerkey.DeadLetterMaxDeliver:
	}
	return "MAX_DELIVER"
}

// dlqStatements returns the REDRIVEs, the deletes from a DLQ, and the SEEKs
// of the batch of operation i, or none when i is -1.
func (cc *Checker) dlqStatements(env Env, i int) entryDLQStmts {
	var out entryDLQStmts
	if i < 0 {
		return out
	}
	tenant := keyspace.NoTenant()
	if tn, ok := env.History.Ops[i].Request.Tenant.Get(); ok {
		tenant = env.History.TenantLayout.Keyspace(tn)
	}
	group := func(name string) (cgroup, bool) {
		for _, id := range slices.Sorted(maps.Keys(cc.names)) {
			if cc.names[id] == name {
				return cgroup{consumer: id, tenant: tenant}, true
			}
		}
		return cgroup{}, false
	}
	for j, st := range env.History.Statements[i] {
		switch st := st.(type) {
		case *syntax.Redrive:
			col, ok := st.DeadLetters.(*syntax.ColumnRef)
			if !ok || len(col.Parts) != 1 {
				continue
			}
			if g, ok := group(col.Parts[0].Name); ok {
				out.redrives = append(out.redrives, dlqStmt{step: j, group: g, sel: dlqSelectionOf(st.Where, st.Limit)})
			}
		case *syntax.Delete:
			col, ok := st.DeadLetters.(*syntax.ColumnRef)
			if !ok || len(col.Parts) != 1 {
				continue
			}
			if g, ok := group(col.Parts[0].Name); ok {
				out.deletes = append(out.deletes, dlqStmt{step: j, group: g, sel: dlqSelectionOf(st.Where, st.Limit)})
			}
		case *syntax.SeekConsumer:
			if g, ok := group(st.Consumer.Name.Name); ok {
				out.seeks = append(out.seeks, dlqStmt{step: j, group: g, seek: st})
			}
		}
	}
	return out
}

// dlqInsert is an event that INSERT INTO dead_letters() of a batch puts in
// the DLQ of the Consumer or the Queue target: the event w of the Stream of
// the target, and the values of the DLQ that the statement gives it.
type dlqInsert struct {
	target string
	w      checkcore.WantEvent
	dlq    consumerkey.ConsumerDeadLetter
}

// dlqSystemColumns are the writable system columns of INSERT INTO
// dead_letters() that the load writes, each with a parameter.
var dlqSystemColumns = []string{"_ordering_key", "_name", "_headers", "_dead_letter_reason", "_last_error", "_deliver_count", "_redrive_count", "_defer_count"}

// eachDLQInsert calls fn with each event that the INSERT INTO dead_letters()
// statements of operation i put in DLQs, in their order: for each row of
// VALUES, or of the elements of the array of a standalone unnest of its
// query, the event of the Stream of the Consumer, or of the Queue, with the
// values of its columns of the definition (emitRows), and the values of the
// DLQ that its system columns give, or their defaults. A row that fails on
// the definition gives an event that says so, which no committed event has,
// and a statement with ON ROW ERROR SKIP gives no event of such a row. It
// returns an error that sqlmodel.NotRun reports for another form.
func (cc *Checker) eachDLQInsert(env Env, i int, fn func(dlqInsert)) error {
	op := env.History.Ops[i]
	for j, st := range env.History.Statements[i] {
		s, ok := st.(*syntax.Insert)
		if !ok || s.DeadLetters == nil {
			continue
		}
		tn, _ := op.Request.Tenant.Get()
		rows, err := cc.dlqRows(env, i, j, s, op.Request.Steps()[j].Params, tn)
		if err != nil {
			return fmt.Errorf("statement %d of operation %d: %w", j, op.ID, err)
		}
		for _, r := range rows {
			if !r.failed {
				fn(r.d)
			}
		}
	}
	return nil
}

// dlqRow is an input row of an INSERT INTO dead_letters(): the event that it
// puts in a DLQ, or the reasons of its error when failed, with the column
// whose NOT NULL it breaks, or "".
type dlqRow struct {
	d      dlqInsert
	fails  sqlmodel.Failures
	failed bool
	column string
}

// dlqRows returns the input rows of the INSERT INTO dead_letters() s, the
// statement j of operation i, or of no operation for i < 0, with the
// parameters params in a batch of the tenant ref tn, as eachDLQInsert says. A
// _deliver_count of 0 fails its row with INVALID_VALUE. Without ON ROW ERROR
// SKIP, a row that fails on the definition gives the event that says so,
// which is not failed.
func (cc *Checker) dlqRows(env Env, i, j int, s *syntax.Insert, params []history.Value, tn string) ([]dlqRow, error) {
	col, ok := s.DeadLetters.(*syntax.ColumnRef)
	if !ok || len(col.Parts) != 1 {
		return nil, sqlmodel.NotRunForm("an INSERT INTO dead_letters() of another target than a name")
	}
	target := col.Parts[0].Name
	stream := target
	if spec, ok := workload.ConsumerSpecOf(target); ok {
		stream = spec.Stream
	}
	tuples, params, err := dlqTuples(s, params)
	if err != nil {
		return nil, err
	}
	var cols []*syntax.Ident
	var sys []int
	for k, id := range s.Columns {
		if slices.Contains(dlqSystemColumns, id.Name) {
			sys = append(sys, k)
			continue
		}
		cols = append(cols, id)
	}
	var out []dlqRow
	for row, tuple := range tuples {
		d := dlqInsert{target: target, dlq: consumerkey.ConsumerDeadLetter{Reason: consumerkey.DeadLetterTerm, DeliverCount: 1}}
		w := checkcore.WantEvent{Stream: stream, Step: j, Headers: checkcore.HeadersText(nil), DLQTarget: target}
		var values []syntax.Expr
		var sysFails sqlmodel.Failures
		for k, e := range tuple {
			if !slices.Contains(sys, k) {
				values = append(values, e)
				continue
			}
			p, ok := e.(*syntax.Param)
			var v history.Value
			if ok {
				v, ok = sqlmodel.ParamOf(params, p)
			}
			if !ok {
				return nil, sqlmodel.NotRunForm("the column %s of INSERT INTO dead_letters() that is not a parameter", s.Columns[k].Name)
			}
			if s.Columns[k].Name == "_deliver_count" && v.Uint64 != nil && *v.Uint64 == 0 {
				sysFails |= sqlmodel.FailInvalid
			}
			if err := d.set(&w, s.Columns[k].Name, v); err != nil {
				return nil, err
			}
		}
		streamName, perr := syntax.ParseObjectName(stream)
		if perr != nil {
			return nil, fmt.Errorf("parse stream name %q: %w", stream, perr)
		}
		emit := &syntax.Emit{Stream: streamName, Columns: cols, Values: [][]syntax.Expr{values}}
		tv, hasTbl := env.EventSchema.StreamTable(stream)
		var t *catalog.Table
		if hasTbl {
			t = &tv
		}
		if !s.OnRowErrorSkip || t == nil {
			if i < 0 {
				// The checks of the Streams judge the rows alone.
				return nil, nil
			}
			ws, err := env.Hooks.LoadEmits(i, j, w, emit, params)
			if err != nil {
				return nil, err
			}
			for _, e := range ws {
				d.w = e
				out = append(out, dlqRow{d: d})
			}
			continue
		}
		if sysFails != 0 {
			out = append(out, dlqRow{fails: sysFails, failed: true})
			continue
		}
		rows, err := checkcore.EmitRowOutcomes(env.Model, t, emit, params, tn)
		if err != nil {
			return nil, err
		}
		if r := rows[0]; r.Failed {
			out = append(out, dlqRow{fails: r.Fails, failed: true, column: r.Column})
			continue
		}
		d.w = checkcore.RowEvent(t, w, rows[0].Values)
		d.w.Vis.Row, d.w.Vis.Skips = row, true
		out = append(out, dlqRow{d: d})
	}
	return out, nil
}

// dlqTuples returns the values of each input row of the INSERT INTO
// dead_letters() s with the parameters params, as the expressions of a
// tuple of VALUES with the parameters that they read: the tuples of its
// VALUES, or for its query that reads a standalone unnest of a parameter
// AS u(...), whose items are columns of u, a tuple of new parameters with
// the fields of each element of the array.
func dlqTuples(s *syntax.Insert, params []history.Value) ([][]syntax.Expr, []history.Value, error) {
	if s.Query == nil {
		return s.Values, params, nil
	}
	if _, indexed := sqlmodel.RowInputs(s, params); !indexed {
		return nil, nil, sqlmodel.NotRunForm("an INSERT INTO dead_letters() of a query whose rows have no positions")
	}
	sel := s.Query.Selects[0]
	tf := sel.From.First.(*syntax.TableFunc)
	p := tf.Args[0].(*syntax.Param)
	k, _ := sqlmodel.ParamIndex(p.Name, len(params))
	fields := make([]int, len(sel.Items))
	for n, item := range sel.Items {
		ref, ok := item.Expr.(*syntax.ColumnRef)
		if !ok || len(ref.Parts) != 2 || tf.Alias == nil || ref.Parts[0].Name != tf.Alias.Name {
			return nil, nil, sqlmodel.NotRunForm("an INSERT INTO dead_letters() whose query gives another item than a column of unnest")
		}
		at := slices.IndexFunc(tf.Columns, func(c *syntax.TableFuncColumn) bool { return c.Name.Name == ref.Parts[1].Name })
		if at < 0 {
			return nil, nil, fmt.Errorf("%w %s", sqlmodel.ErrNoColumn, ref.Parts[1].Name)
		}
		fields[n] = at
	}
	out := slices.Clone(params)
	var tuples [][]syntax.Expr
	for _, elem := range *params[k].Array {
		if elem.Struct == nil {
			return nil, nil, sqlmodel.NotRunForm("an element of unnest that is no Struct")
		}
		tuple := make([]syntax.Expr, len(fields))
		for n, at := range fields {
			out = append(out, (*elem.Struct)[at])
			pe, perr := syntax.ParseExpression(fmt.Sprintf("$p%d", len(out)))
			if perr != nil {
				return nil, nil, fmt.Errorf("parse parameter name: %w", perr)
			}
			tuple[n] = pe
		}
		tuples = append(tuples, tuple)
	}
	return tuples, out, nil
}

// dlqFails returns what the INSERT INTO dead_letters() s with the
// parameters params in a batch of the tenant ref tn gives for its input
// rows, which have positions (rowOutcomes). Without ON ROW ERROR SKIP, the
// statement writes each input row: the checks of the Streams judge a row
// that fails. With it, a row that fails is skipped. It returns nil for a
// statement whose input rows have no positions, and for one whose rows the
// checks of the Streams judge alone.
func (cc *Checker) DLQFails(env Env, s *syntax.Insert, params []history.Value, tn string) (*sqlmodel.RowOutcomes, error) {
	n, indexed := sqlmodel.RowInputs(s, params)
	if !indexed || !s.OnRowErrorSkip {
		if indexed {
			out := sqlmodel.NewRowOutcomes(n, s.Returning != nil)
			for k := range n {
				out.Wrote(k)
			}
			return out, nil
		}
		return nil, nil
	}
	rows, err := cc.dlqRows(env, -1, 0, s, params, tn)
	if err != nil || rows == nil {
		return nil, err
	}
	out := sqlmodel.NewRowOutcomes(n, s.Returning != nil)
	for k, r := range rows {
		if r.failed {
			out.Skipped(k, r.fails, "", r.column)
			continue
		}
		out.Wrote(k)
	}
	return out, nil
}

// set gives the event w and the values of the DLQ of d the value v of the
// system column name of INSERT INTO dead_letters().
func (d *dlqInsert) set(w *checkcore.WantEvent, name string, v history.Value) error {
	str := func() (string, bool) {
		if v.String == nil {
			return "", false
		}
		return *v.String, true
	}
	count := func(n *uint64) {
		if v.Uint64 != nil {
			*n = *v.Uint64
		}
	}
	switch name {
	case "_ordering_key":
		w.OrderingKey, w.HasKey = str()
	case "_name":
		w.Name, w.HasName = str()
	case "_headers":
		if v.Map == nil {
			return sqlmodel.NotRunForm("the headers of INSERT INTO dead_letters() that are not a Map")
		}
		h, err := checkcore.MapHeaders(*v.Map)
		if err != nil {
			return err
		}
		w.Headers = h
	case "_dead_letter_reason":
		r, _ := str()
		switch r {
		case "TERM":
			d.dlq.Reason = consumerkey.DeadLetterTerm
		case "MAX_DELIVER":
			d.dlq.Reason = consumerkey.DeadLetterMaxDeliver
		case "MAX_DEFER":
			d.dlq.Reason = consumerkey.DeadLetterMaxDefer
		default:
			return sqlmodel.NotRunForm("the reason %q of INSERT INTO dead_letters()", r)
		}
	case "_last_error":
		if v, ok := str(); ok {
			d.dlq.LastError = opt.Some(v)
		}
	case "_deliver_count":
		count(&d.dlq.DeliverCount)
	case "_redrive_count":
		count(&d.dlq.RedriveCount)
	case "_defer_count":
		count(&d.dlq.DeferCount)
	}
	return nil
}

// deliveryKey is a delivery: an event of a Consumer and the token of the
// receipt of the delivery.
type deliveryKey struct {
	ev    cevent
	token uint64
}

// lsnSpan is the LSNs from from up to to, or up to the end when to is 0.
type lsnSpan struct{ from, to logentry.LSN }

func NewChecker() Checker {
	return Checker{
		names: map[ids.ObjectID]string{}, policies: map[string][]policyEntry{}, defs: map[ids.ObjectID]*catalog.Consumer{}, shards: map[ids.ShardID]*cshard{}, queues: map[ids.ObjectID]*catalog.Queue{},
		batchActs: map[int][]settleAct{}, settles: map[deliveryKey][]*settleAct{}, acked: map[cevent]logentry.LSN{}, batchAcks: map[cevent]int{},
		expired: map[deliveryKey]logentry.LSN{}, dlqHeld: map[cevent][]lsnSpan{}, settled: map[deliveryKey]bool{},
		lastExpired: map[cevent]bool{}, resume: map[orderingScope]bool{},
		deliveries: map[deliveryKey]*deliveryStart{}, dead: map[cevent]logentry.LSN{}, purged: map[string][]logentry.LSN{},
		seeks: map[cgroup][]seekAt{}, seekEnded: map[deliveryKey]logentry.LSN{}, deadLeft: map[cevent]logentry.LSN{},
		redriven: map[cevent]uint64{}, gaveBack: map[cevent]bool{}, waitedFenced: map[cevent]bool{}, owed: map[cgroup]*seekOwed{}, oneTenant: map[string]bool{},
		scenes: checkcore.Scenes{
			SceneRedeliveredAfterExpiry: 0, SceneDLQMaxDeliver: 0, SceneDLQLimitDeleted: 0, SceneAlterWhileDelivering: 0, SceneTenantFlood: 0,
			SceneTenantAtMaxInflight: 0, SceneOrderingKeyBlockedByNak: 0, SceneOrderingKeyResumedAfterDLQ: 0, SceneRedriveWhileDelivering: 0,
			SceneSeekKeptOutOfStream: 0, SceneDLQInserted: 0, SceneDLQMaxDefer: 0, SceneQueueDelivered: 0, SceneTenantSubscription: 0,
			SceneDeferredHoldsKey: 0, SceneBackoffAfterExpiry: 0,
		},
	}
}

// queueAsConsumer returns the definition of the deliveries of the Queue q,
// as the definition of a Consumer of the Queue with its ID.
func queueAsConsumer(q *catalog.Queue) *catalog.Consumer {
	return &catalog.Consumer{ID: q.ID, Stream: q.ID, DeliveryPolicy: q.DeliveryPolicy, TenantDeliveryLimits: q.TenantDeliveryLimits}
}

// shard returns the state of the Consumers on the shard id.
func (cc *Checker) shard(id string) *cshard {
	s := cc.shards[ids.ShardID(id)]
	if s == nil {
		s = &cshard{kv: map[string]*cval{}, groups: map[cgroup]*cgroupState{}, fair: map[fairPair]int{}}
		cc.shards[ids.ShardID(id)] = s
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

// StateOf returns the state of the event ev of the tenant g on the shard.
func (s *cshard) StateOf(g cgroup, id [16]byte) cstate {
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
	if id, err := consumerkey.DecodeConsumerShardMetaKey(key); err == nil {
		v := cval{kind: ckMeta, group: cgroup{consumer: id}}
		if len(value) > 0 {
			m, err := consumerkey.DecodeConsumerShardMeta(value)
			if err != nil {
				return cval{}, err
			}
			v.meta = m
		}
		return v, nil
	}
	if c, tn, err := consumerkey.DecodeConsumerTenantStatsKey(key); err == nil {
		v := cval{kind: ckStats, group: cgroup{consumer: c, tenant: tn}}
		if value != nil {
			st, err := consumerkey.DecodeConsumerTenantStats(value)
			if err != nil {
				return cval{}, err
			}
			v.stats = st
		}
		return v, nil
	}
	if c, tn, band, pos, id, err := consumerkey.DecodeConsumerPendingKey(key); err == nil {
		v := cval{kind: ckPending, group: cgroup{consumer: c, tenant: tn}, id: id, place: pos, band: band}
		if value != nil {
			p, err := consumerkey.DecodeConsumerPending(value)
			if err != nil {
				return cval{}, err
			}
			v.pending, v.event = p, p.Event
		}
		return v, nil
	}
	if c, tn, band, id, err := consumerkey.DecodeConsumerInflightKey(key); err == nil {
		v := cval{kind: ckInflight, group: cgroup{consumer: c, tenant: tn}, id: id, band: band}
		if value != nil {
			f, err := consumerkey.DecodeConsumerInflight(value)
			if err != nil {
				return cval{}, err
			}
			v.inflight, v.event = f, f.Event
		}
		return v, nil
	}
	if c, tn, at, id, err := consumerkey.DecodeConsumerDLQKey(key); err == nil {
		v := cval{kind: ckDLQ, group: cgroup{consumer: c, tenant: tn}, id: id, deadAt: at}
		if value != nil {
			d, err := consumerkey.DecodeConsumerDeadLetter(value)
			if err != nil {
				return cval{}, err
			}
			v.dlq, v.event = d, d.Event
		}
		return v, nil
	}
	if c, tn, err := consumerkey.DecodeConsumerSeekKey(key); err == nil {
		return cval{kind: ckSeek, group: cgroup{consumer: c, tenant: tn}}, nil
	}
	if c, tn, _, ok, err := consumerkey.DecodeConsumerOrderingKey(key); err == nil {
		v := cval{kind: ckLock, group: cgroup{consumer: c, tenant: tn}, orderingKey: ok}
		if len(value) == 16 {
			copy(v.id[:], value)
		}
		return v, nil
	}
	c, tn, _, err := consumerkey.DecodeConsumerStatePrefix(key)
	if err != nil {
		return cval{}, err
	}
	return cval{kind: ckOther, group: cgroup{consumer: c, tenant: tn}}, nil
}

// deliveryOf returns the delivery that a receipt names.
func deliveryOf(receipt string) (deliveryKey, bool) {
	r, err := streamkey.DecodeReceipt(receipt)
	if err != nil || r.Kind != streamkey.ReceiptDelivery {
		return deliveryKey{}, false
	}
	return deliveryKey{ev: cevent{consumer: r.ObjectID, id: r.EventID}, token: r.Token.Raw()}, true
}

// settleActionOf returns the action of a settlement statement.
func settleActionOf(s *syntax.Settle) string {
	return settleActionNames.Get(s.Action)
}

// readSettlements reads the settlements of each batch of the history, and
// the lone settlements of the record of the Consumers that succeeded or
// whose outcome is unknown.
func (cc *Checker) ReadSettlements(h *checkcore.HistoryIndex, consumes []history.ConsumeRecord) {
	for i, op := range h.Ops {
		var acts []settleAct
		for j, s := range h.Statements[i] {
			st, ok := s.(*syntax.Settle)
			if !ok {
				continue
			}
			p, ok := st.Receipt.(*syntax.Param)
			if !ok {
				continue
			}
			receipt, ok := sqlmodel.ParamOf(op.Request.Steps()[j].Params, p)
			if !ok || receipt.String == nil {
				continue
			}
			if d, ok := deliveryOf(*receipt.String); ok {
				acts = append(acts, settleAct{action: settleActionOf(st), ev: d.ev, token: d.token, rec: -1})
			}
		}
		if ex, ok := op.Request.ExecuteTx(); ok {
			for _, s := range ex.Settlements {
				if d, ok := deliveryOf(s.Receipt); ok {
					acts = append(acts, settleAct{action: s.Action, ev: d.ev, token: d.token, rec: -1})
				}
			}
		}
		if len(acts) > 0 {
			cc.batchActs[i] = acts
		}
	}
	for k, rc := range consumes {
		if rc.Kind == history.ConsumeDelivery && rc.OneTenant != "" {
			cc.oneTenant[rc.Consumer] = true
		}
		if rc.Kind != history.ConsumeSettle || rc.Settle.Outcome == history.Fail {
			continue
		}
		unknown := rc.Settle.Outcome == history.Unknown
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

// consumerName returns the name of the Consumer id for a message.
func (cc *Checker) consumerName(id ids.ObjectID) string {
	if n, ok := cc.names[id]; ok {
		return n
	}
	return fmt.Sprintf("%d", id)
}

// def returns the definition of the Consumer id, or nil.
func (cc *Checker) def(id ids.ObjectID) *catalog.Consumer { return cc.defs[id] }

// applyConsumers applies the changes ch of the entry at lsn of operation
// i, or of no batch when i is -1, to the state of the Consumers, and checks
// each move of an event that the entry makes.
func (cc *Checker) Apply(env Env, lsn logentry.LSN, i int, ch ApplyChanges) error {
	shard := env.History.ShardOf[lsn]
	for _, id := range slices.Sorted(maps.Keys(ch.Consumers)) {
		cc.defs[id] = ch.Consumers[id]
	}
	for _, id := range slices.Sorted(maps.Keys(ch.Queues)) {
		cc.queues[id], cc.defs[id] = ch.Queues[id], queueAsConsumer(ch.Queues[id])
	}
	for _, id := range slices.Sorted(maps.Keys(ch.Schedules)) {
		// The ticks of a Schedule wait for their deliveries as the events of
		// a Queue without TENANT KEY do.
		q := checkcore.ScheduleQueue(ch.Schedules[id])
		cc.queues[id], cc.defs[id] = q, queueAsConsumer(q)
	}
	namedIDs := map[ids.ObjectID]bool{}
	reboundTargets := map[string]bool{}
	renamedAway := map[string]bool{}
	recordNamed := func(name string, id ids.ObjectID) {
		target := canonicalTargetName(name)
		if oldName, hadOld := cc.names[id]; hadOld {
			if oldTarget := canonicalTargetName(oldName); oldTarget != target {
				renamedAway[oldTarget] = true
			}
		}
		cc.names[id] = name
		namedIDs[id] = true
		reboundTargets[target] = true
		if d := cc.defs[id]; d != nil {
			cc.recordPolicy(lsn, i, name, id, d.MaxDeliver)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(ch.ConsumerNames)) {
		recordNamed(name, ch.ConsumerNames[name])
	}
	for _, name := range slices.Sorted(maps.Keys(ch.StreamNames)) {
		if id := ch.StreamNames[name]; cc.queues[id] != nil {
			recordNamed(name, id)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(ch.ScheduleNames)) {
		recordNamed(name, ch.ScheduleNames[name])
	}
	for _, oldTarget := range slices.Sorted(maps.Keys(renamedAway)) {
		if !reboundTargets[oldTarget] {
			cc.recordUnboundPolicy(lsn, i, oldTarget)
		}
	}
	recordAltered := func(id ids.ObjectID) {
		if namedIDs[id] {
			return
		}
		name, ok := cc.names[id]
		if !ok {
			return
		}
		if d := cc.defs[id]; d != nil {
			cc.recordPolicy(lsn, i, name, id, d.MaxDeliver)
		}
	}
	for _, id := range slices.Sorted(maps.Keys(ch.Consumers)) {
		recordAltered(id)
	}
	for _, id := range slices.Sorted(maps.Keys(ch.Queues)) {
		recordAltered(id)
	}
	for _, id := range slices.Sorted(maps.Keys(ch.Schedules)) {
		recordAltered(id)
	}
	if i >= 0 {
		cc.countAlterScene(env, i)
	}
	acts := cc.batchActs[i]
	queues := cc.scheduledQueues(env, lsn)
	if len(ch.CState) == 0 {
		if len(acts) > 0 {
			env.Findings.AddViolation("EV-4", "the committed entry at LSN %d of the transaction of operation %d settles %d deliveries, and changes no state of a Consumer", lsn, env.History.Ops[i].ID, len(acts))
		}
		if cc.shards[shard] != nil {
			cc.checkPurge(env, lsn, i, shard, nil)
			cc.checkFencedDeliveries(env, lsn, cc.shards[shard])
		}
		cc.checkQueueSizes(env, lsn, shard, queues)
		return nil
	}
	stmts := cc.dlqStatements(env, i)
	s := cc.shard(string(shard))
	capBefore := map[cgroup]int{}
	for _, g := range slices.SortedFunc(maps.Keys(s.groups), compareCGroups) {
		capBefore[g] = cc.capacity(env, shard, g, ids.EpochMicros(env.History.LeaderTime[lsn].UnixMicro()))
	}
	before := map[cevent]cstate{}
	groupOf := map[cevent]cgroup{}
	ranged := map[cevent]bool{}
	// dlqBefore holds the bytes that the limits of the DLQ of each Consumer
	// count on the shard and for each tenant, as checkDLQSizes counts them,
	// before the entry.
	dlqBefore := dlqHeld{shard: map[ids.ObjectID]uint64{}, tenant: map[cgroup]uint64{}}
	for _, g := range slices.SortedFunc(maps.Keys(s.groups), compareCGroups) {
		dlqBefore.add(g, cc.heldBytes(g, s.groups[g]))
	}
	touched := map[cgroup]bool{}
	// counted holds the tenants whose counts the entry deletes or writes, and
	// seekLeft those whose key among the tenants whose SEEK goes on it
	// deletes or writes.
	counted := map[cgroup]bool{}
	seekLeft := map[cgroup]bool{}
	note := func(v *cval) {
		if v.kind != ckPending && v.kind != ckInflight && v.kind != ckDLQ {
			return
		}
		ev := cevent{consumer: v.group.consumer, id: v.id}
		if _, ok := before[ev]; !ok {
			before[ev] = s.StateOf(v.group, v.id)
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
		switch v.kind {
		case ckStats:
			counted[v.group] = true
		case ckSeek:
			seekLeft[v.group] = true
		case ckOther, ckMeta, ckPending, ckInflight, ckDLQ, ckLock:
		}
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
		case ckOther, ckMeta, ckStats, ckSeek:
		}
	}
	writes := map[ids.ObjectID]int{}
	for _, m := range ch.CState {
		switch m := m.(type) {
		case logentry.TablePut:
			v, err := decodeConsumerKey(m.Key, m.Value)
			if err != nil {
				env.Findings.AddViolation("TX-2", "the committed entry at LSN %d writes the key %x of the state of a Consumer with a value that does not decode: %v", lsn, m.Key, err)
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
			case ckOther, ckMeta, ckStats, ckSeek:
			}
		case logentry.TableDelete:
			if v, err := decodeConsumerKey(m.Key, nil); err == nil {
				writes[v.group.consumer]++
			}
			remove(string(m.Key))
		case logentry.TableDeleteRange:
			span := keyspace.Span{Start: m.Lower, End: m.Upper}
			counted := map[ids.ObjectID]bool{}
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
	now := env.History.LeaderTime[lsn].UnixMicro()
	entryLife := cc.life
	if i >= 0 && i < len(env.History.Ops) && env.History.Ops[i].Request != nil {
		entryLife = env.History.Ops[i].Request.Life
		if entryLife > cc.life {
			cc.life = entryLife
		}
	}
	cc.addSeeks(env, lsn, entryLife, s, stmts, counted, func(g cgroup, id [16]byte) bool {
		if b, ok := before[cevent{consumer: g.consumer, id: id}]; ok {
			return b.kind == ckDLQ
		}
		st := s.groups[g]
		return st != nil && st.dlq[id] != nil
	})
	// The events that leave delivery for the DLQ, or out of the state, and
	// those that INSERT INTO dead_letters() puts in the DLQ, in the entry go
	// to the DLQ before it deletes its oldest events for its limit. An event
	// that a REDRIVE moved back out of the Stream counts in the DLQ already.
	for _, ev := range slices.SortedFunc(maps.Keys(before), compareCEvents) {
		g := groupOf[ev]
		a := s.StateOf(g, ev.id)
		b := before[ev]
		switch {
		case b.kind == ckInflight && !cc.heldOutOfDLQ(ev.consumer, b.val) && (a.kind == ckDLQ || a.kind == ckOther):
			dlqBefore.add(g, uint64(b.val.inflight.Event.Size))
		case b.kind == ckOther && a.kind == ckDLQ:
			dlqBefore.add(g, uint64(a.val.dlq.Event.Size))
		}
	}
	firsts := map[cgroup][]firstDelivery{}
	delivered := map[cgroup]int{}
	// shrunk holds the tenants that lost an event that waited, other than by
	// its delivery, or whose state a range deleted, in the entry.
	shrunk := map[cgroup]bool{}
	// fromDLQ holds the events of each tenant that left the DLQ in the
	// entry: back to waiting, or out of the state, other than by a range.
	fromDLQ := map[cgroup][]cval{}
	for _, ev := range slices.SortedFunc(maps.Keys(before), compareCEvents) {
		g := groupOf[ev]
		b, a := before[ev], s.StateOf(g, ev.id)
		cc.checkSeekPlace(env, lsn, g, ev, b, a, ranged[ev])
		cc.consumerMove(env, lsn, i, entryLife, shard, g, ev, b, a, ranged[ev], dlqBefore, acts, stmts, ids.EpochMicros(now))
		switch {
		case b.kind == ckPending && a.kind == ckInflight, b.kind == ckOther && a.kind == ckInflight:
			place := queuePlace{pos: consumerkey.VisibleQueuePos(a.val.event), id: ev.id}
			if b.kind == ckPending {
				place = b.val.placeOf()
			}
			firsts[g] = append(firsts[g], firstDelivery{val: a.val, place: place})
			delivered[g]++
		case b.kind == ckInflight && a.kind == ckInflight && a.val.inflight.Delivering() &&
			(!b.val.inflight.Delivering() || b.val.inflight.Token != a.val.inflight.Token):
			delivered[g]++
		case b.kind == ckPending && a.kind != ckPending:
			shrunk[g] = true
		case b.kind == ckDLQ && (a.kind == ckPending || a.kind == ckOther && !ranged[ev]):
			fromDLQ[g] = append(fromDLQ[g], b.val)
		}
		if ranged[ev] {
			shrunk[g] = true
		}
		if owed := cc.owed[g]; owed != nil && (a.kind == ckPending || a.kind == ckInflight) {
			if owed.ids[ev.id] && lsn > owed.seek.lsn {
				owed.later++
			}
			delete(owed.ids, ev.id)
		}
	}
	cc.countSeekBackfillScene(env, s, stmts, seekLeft)
	cc.countSeekKeptScene(env, s, stmts)
	cc.checkDLQOverlap(env, lsn, s, before, groupOf)
	cc.checkDLQStatements(env, lsn, i, s, stmts, fromDLQ)
	for k := range acts {
		if !acts[k].used {
			env.Findings.AddViolation("EV-4", "the committed entry at LSN %d of the transaction of operation %d does not settle the delivery of the event %s to the Consumer %s that a statement of the transaction settles with %s", lsn, env.History.Ops[i].ID, eventTagOf(env.Streams, acts[k].ev.id), cc.consumerName(acts[k].ev.consumer), strings.ToUpper(acts[k].action))
		}
	}
	for _, g := range slices.SortedFunc(maps.Keys(firsts), compareCGroups) {
		cc.checkFirstDeliveries(env, lsn, shard, g, firsts[g])
	}
	cc.countGroupScenes(env, shard, delivered, firsts)
	for _, g := range slices.SortedFunc(maps.Keys(touched), compareCGroups) {
		cc.checkGroup(env, lsn, shard, g)
	}
	cc.checkDLQSizes(env, lsn, shard, touched)
	for _, g := range slices.SortedFunc(maps.Keys(touched), compareCGroups) {
		if cc.queues[g.consumer] != nil {
			queues[g.consumer] = true
		}
	}
	cc.checkQueueSizes(env, lsn, shard, queues)
	cc.checkFairness(env, lsn, shard, capBefore, delivered, shrunk)
	cc.checkPurge(env, lsn, i, shard, writes)
	cc.checkFencedDeliveries(env, lsn, s)
	return nil
}

// checkFencedDeliveries checks TN-4 on the state s of the Consumers after
// the committed entry at lsn: no event of a tenant whose fence the entry
// sets to another digest stays in process with a delivery, since the entry
// gives each such delivery back (checkGiveBack). It notes the events of
// such a tenant that wait for a redelivery.
func (cc *Checker) checkFencedDeliveries(env Env, lsn logentry.LSN, s *cshard) {
	if !env.Fences.HasAnySetting() {
		return
	}
	for _, g := range slices.SortedFunc(maps.Keys(s.groups), compareCGroups) {
		if ref := checkcore.GroupRef(env.History.TenantLayout, g.tenant); ref == "" || !env.Fences.IsSetting(ref) {
			continue
		}
		st := s.groups[g]
		for _, id := range slices.SortedFunc(maps.Keys(st.inflight), checkcore.CompareEventID) {
			if st.inflight[id].inflight.Delivering() {
				env.Findings.AddViolation("TN-4", "the FENCE TENANT at LSN %d leaves the event %s of the Consumer %s %s in process with a delivery", lsn, eventTagOf(env.Streams, id), cc.consumerName(g.consumer), describeGroupTenant(g))
				continue
			}
			cc.waitedFenced[cevent{consumer: g.consumer, id: id}] = true
			cc.scenes[checkcore.SceneFenceKeptWaiting]++
		}
	}
}

// clearsTenant reports whether the batch of operation i deletes the events
// of its tenant or of a Stream: TRUNCATE STREAM or PURGE TENANT, which
// delete every band of the state of the tenant.
func (cc *Checker) clearsTenant(env Env, i int) bool {
	if i < 0 {
		return false
	}
	return slices.ContainsFunc(env.History.Statements[i], func(s syntax.Statement) bool {
		switch s.(type) {
		case *syntax.TruncateStream, *syntax.PurgeTenant:
			return true
		}
		return false
	})
}

// countSeekKeptScene counts SceneSeekKeptOutOfStream for each SEEK of stmts
// after whose entry its tenant on the shard s still has an event that a
// REDRIVE moved back out of the Stream.
func (cc *Checker) countSeekKeptScene(env Env, s *cshard, stmts entryDLQStmts) {
	for _, d := range stmts.seeks {
		st := s.groups[d.group]
		if st == nil {
			continue
		}
		kept := false
		for _, m := range []map[[16]byte]*cval{st.pending, st.inflight} {
			for _, id := range slices.SortedFunc(maps.Keys(m), checkcore.CompareEventID) {
				kept = kept || m[id].band == consumerkey.BandOutOfStream
			}
		}
		if kept {
			cc.scenes[SceneSeekKeptOutOfStream]++
		}
	}
}

// compareCEvents orders events of Consumers by their Consumers and IDs.
func compareCEvents(a, b cevent) int {
	return cmp.Or(cmp.Compare(a.consumer, b.consumer), checkcore.CompareEventID(a.id, b.id))
}

// compareCGroups orders tenants of Consumers by their Consumers, with no
// tenant first, then by tenant type ID and tenant ID.
func compareCGroups(a, b cgroup) int {
	return cmp.Or(cmp.Compare(a.consumer, b.consumer), checkcore.CompareTenant(a.tenant, b.tenant))
}

// takeAct returns the settlement of the delivery of ev with the token token
// that the entry has, of one of the actions actions: of its batch, or of an
// lone settlement, and marks it used. ok is false when the entry has none.
// A lone settlement whose outcome is unknown counts only with unknown.
func (cc *Checker) takeAct(acts []settleAct, ev cevent, token uint64, unknown bool, actions ...string) (action string, fromSettle bool, ok bool) {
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
func (cc *Checker) leftLegally(env Env, lsn logentry.LSN, ev cevent, ranged bool) bool {
	if ranged {
		return true
	}
	ce, hasEv := env.Streams.EventByID(ev.id)
	if !hasEv {
		return false
	}
	rem, hasRem := ce.RemovedAt.Get()
	if !hasRem || rem != lsn {
		return false
	}
	sname, _ := env.EventSchema.StreamName(ce.Stream)
	spec, ok := workload.StreamSpecOf(sname)
	return !ok || spec.MaxAge > 0 || spec.DropOldest
}

// consumerMove checks the move of the event ev of a Consumer on the shard
// from the state b to the state a at the entry at lsn of operation i, whose
// batch has the settlements acts, at the leader time now. held is the bytes
// that the limits of the DLQs count before the entry, with the events that
// left delivery for the DLQ or out of the state in the entry.
func (cc *Checker) consumerMove(env Env, lsn logentry.LSN, i, life int, shard ids.ShardID, g cgroup, ev cevent, b, a cstate, ranged bool, held dlqHeld, acts []settleAct, stmts entryDLQStmts, now ids.EpochMicros) {
	name, tag := cc.consumerName(ev.consumer), eventTagOf(env.Streams, ev.id)
	redrive := b.kind == ckDLQ && a.kind == ckPending && has(stmts.redrives, g)
	giveBack := b.kind == ckInflight && b.val.inflight.Delivering() && a.kind == ckPending && !ranged
	if !giveBack {
		cc.checkCounts(env, lsn, ev, b, a, redrive)
	}
	if b.kind == a.kind && (b.kind != ckInflight || b.val.inflight == a.val.inflight) {
		return
	}
	cc.holdSpans(env, lsn, ev, b, a)
	cc.trackDelivery(env, lsn, cc.shards[shard], g, ev, b, a, has(stmts.seeks, g))
	if starts := a.kind == ckInflight && a.val.inflight.Delivering() && (b.kind != ckInflight || !b.val.inflight.Delivering() || b.val.inflight.Token != a.val.inflight.Token); starts {
		if fenceBlocks(env.History.TenantLayout, env.Fences, g.tenant) {
			env.Findings.AddViolation("TN-4", "the committed entry at LSN %d delivers the event %s to the Consumer %s %s, which has a fence", lsn, tag, name, describeGroupTenant(g))
		}
		if cc.gaveBack[ev] {
			delete(cc.gaveBack, ev)
			cc.scenes[checkcore.SceneFenceRedelivered]++
		}
		if cc.waitedFenced[ev] {
			delete(cc.waitedFenced, ev)
			cc.scenes[checkcore.SceneFenceWaitingRedelivered]++
		}
	}
	if giveBack {
		cc.checkGiveBack(env, lsn, g, ev, b.val.inflight, a.val.pending)
		return
	}
	if (b.kind == ckPending || b.kind == ckInflight) && b.val.band == consumerkey.BandOutOfStream && a.kind == ckOther && ranged && has(stmts.seeks, g) && !cc.clearsTenant(env, i) {
		env.Findings.AddViolation("EV-2", "the committed entry at LSN %d of a SEEK of the Consumer %s %s deletes the event %s, which a REDRIVE moved back out of its Stream, and a SEEK keeps such events until they are settled", lsn, name, describeGroupTenant(g), tag)
	}
	action := ""
	defer func() { cc.countMoveScenes(env, shard, g, ev, b, a, action) }()
	if at, ok := cc.acked[ev]; ok && (a.kind == ckPending || a.kind == ckInflight) {
		if cc.seekSince(env, g, at, lsn) {
			delete(cc.acked, ev)
			delete(cc.batchAcks, ev)
		} else {
			env.Findings.AddViolation("EV-3", "the ACK of the event %s to the Consumer %s committed at LSN %d, and the committed entry at LSN %d makes the event %s for the Consumer again with no SEEK of its tenant between them", tag, name, at, lsn, describeCState(a))
		}
	}
	if at, ok := cc.dead[ev]; ok && b.kind != ckDLQ && (a.kind == ckPending || a.kind == ckInflight) {
		if left, ok := cc.deadLeft[ev]; ok && cc.seekSince(env, g, left-1, lsn) {
			delete(cc.dead, ev)
			delete(cc.deadLeft, ev)
		} else {
			env.Findings.AddViolation("EV-3", "the event %s went to the DLQ of the Consumer %s at LSN %d, and the committed entry at LSN %d makes it %s again with no REDRIVE, and with no SEEK of its tenant after it left the DLQ", tag, name, at, lsn, describeCState(a))
		}
	}
	if b.kind == ckOther && a.kind == ckDLQ {
		cc.checkDLQInsert(env, lsn, i, ev, a)
	}
	if a.kind == ckDLQ {
		cc.dead[ev] = lsn
		delete(cc.deadLeft, ev)
	}
	cc.checkEntering(env, lsn, g, ev, b, a, now)
	switch {
	case redrive:
		delete(cc.dead, ev)
		delete(cc.deadLeft, ev)
	case b.kind == ckDLQ && (a.kind == ckPending || a.kind == ckInflight):
		env.Findings.AddViolation("EV-3", "the committed entry at LSN %d makes the event %s, in the DLQ of the Consumer %s, %s with no REDRIVE", lsn, tag, name, describeCState(a))
	}
	switch b.kind {
	case ckInflight:
		f := b.val.inflight
		duePassed := f.DueAt <= now
		deadlineUnknown := env.wallClockMovedAt(life) && f.Delivering()
		deadlinePassed := duePassed || deadlineUnknown
		var wanted []string
		switch {
		case a.kind == ckOther && cc.leftLegally(env, lsn, ev, ranged), a.kind == ckPending && ranged:
		case a.kind == ckDLQ:
			wanted = []string{history.SettleTerm, history.SettleNak, history.SettleDefer}
		case a.kind == ckOther:
			wanted = []string{history.SettleAck, history.SettleTerm, history.SettleNak, history.SettleDefer}
		case !f.Delivering() && a.kind == ckInflight && a.val.inflight.Token == f.Token:
			wanted = []string{history.SettleNak, history.SettleDefer, history.SettleExtend}
		case f.Delivering() && a.kind == ckInflight && !a.val.inflight.Delivering() && !duePassed:
			wanted = []string{history.SettleNak, history.SettleDefer, history.SettleAck}
		case f.Delivering() && a.kind == ckInflight && !a.val.inflight.Delivering():
			wanted = []string{history.SettleNak, history.SettleDefer}
		case f.Delivering() && a.kind == ckInflight && a.val.inflight.Token == f.Token:
			wanted = []string{history.SettleExtend}
		}
		// The end of a delivery whose deadline passed (or whose wall-clock
		// deadline is unknown because OsClock Set stopped W while M ran), by
		// its move to wait for a redelivery, or at max_deliver to the DLQ,
		// needs no settlement: a lone settlement whose outcome is unknown does
		// not explain it.
		maxed := cc.def(ev.consumer) != nil && f.DeliverCount >= cc.def(ev.consumer).MaxDeliver
		expiry := deadlinePassed && f.Delivering() &&
			(a.kind == ckInflight && !a.val.inflight.Delivering() || maxed && (a.kind == ckDLQ || a.kind == ckOther && cc.dlqOver(env, g, held)))
		fromSettle, settled := false, false
		if len(wanted) > 0 {
			action, fromSettle, settled = cc.takeAct(acts, ev, f.Token, !expiry, wanted...)
		}
		if settled {
			cc.checkSettleValid(env, lsn, i, g, ev, f, b.val.band, fromSettle)
			if ref := checkcore.GroupRef(env.History.TenantLayout, g.tenant); fromSettle && ref != "" {
				if _, fenced := env.Fences.CurrentFence(ref); fenced {
					env.Findings.AddViolation("TN-4", "the committed entry at LSN %d settles the delivery of the event %s of the Consumer %s %s with a lone %s, which has no fence_token, and the tenant has a fence", lsn, tag, name, describeGroupTenant(g), action)
				}
			}
		}
		toDLQ := settled && (action == history.SettleTerm || action == history.SettleNak || action == history.SettleDefer) || !settled && (duePassed || deadlineUnknown && maxed)
		switch {
		case a.kind == ckOther && toDLQ && cc.dlqOver(env, g, held):
			// The event moved to the DLQ, which deleted it for its
			// dead_letter_max_bytes in the same entry.
			cc.scenes[SceneDLQLimitDeleted]++
			cc.dead[ev], cc.deadLeft[ev] = lsn, lsn
		case a.kind == ckOther && settled && action == history.SettleAck:
			cc.acked[ev] = lsn
			if !fromSettle {
				cc.batchAcks[ev]++
				if cc.batchAcks[ev] > 1 {
					env.Findings.AddViolation("EV-3", "the transaction of operation %d ACKs the event %s for the Consumer %s at LSN %d, and %d transactions that ACK it committed, so its effect appears more than once", env.History.Ops[i].ID, tag, name, lsn, cc.batchAcks[ev])
				}
			}
		case a.kind == ckOther:
			if !cc.leftLegally(env, lsn, ev, ranged) {
				env.Findings.AddViolation("EV-2", "the committed entry at LSN %d deletes the event %s, %s, from the state of the Consumer %s with no ACK and no move to the DLQ, and the event does not leave its Stream", lsn, tag, describeCState(b), name)
			}
		case a.kind == ckDLQ:
			if a.val.dlq.Reason == consumerkey.DeadLetterMaxDeliver {
				cc.scenes[SceneDLQMaxDeliver]++
			}
			if settled && action == history.SettleDefer && a.val.dlq.Reason == consumerkey.DeadLetterMaxDefer {
				cc.scenes[SceneDLQMaxDefer]++
				if a.val.dlq.DeliverCount != f.DeliverCount || a.val.dlq.DeferCount != f.DeferCount {
					env.Findings.AddViolation("EV-1", "the DEFER of the event %s to the Consumer %s at LSN %d moves it to the DLQ with the deliver_count %d and %d DEFERs, after the delivery %d with %d DEFERs", tag, name, lsn, a.val.dlq.DeliverCount, a.val.dlq.DeferCount, f.DeliverCount, f.DeferCount)
				}
			}
			if d := cc.def(ev.consumer); settled && action == history.SettleDefer && d != nil && (a.val.dlq.Reason != consumerkey.DeadLetterMaxDefer || f.DeferCount < d.MaxDefer) {
				env.Findings.AddViolation("EV-4", "the DEFER of the event %s to the Consumer %s at LSN %d moves it to the DLQ with the reason %d after %d DEFERs, and max_defer is %d", tag, name, lsn, a.val.dlq.Reason, f.DeferCount, d.MaxDefer)
			}
			if !settled && !deadlinePassed && f.Delivering() {
				env.Findings.AddViolation("EV-4", "the committed entry at LSN %d moves the event %s to the DLQ of the Consumer %s with no settlement, before the deadline of its delivery", lsn, tag, name)
			}
		case a.kind == ckInflight && !a.val.inflight.Delivering() && f.Delivering():
			switch {
			case settled && action == history.SettleAck:
				env.Findings.AddViolation("EV-3", "the ACK of the event %s to the Consumer %s commits at LSN %d, and the Consumer keeps the event waiting for a redelivery", tag, name, lsn)
			case settled && action == history.SettleDefer && (a.val.inflight.State != consumerkey.StateDeferred || a.val.inflight.DeferCount != f.DeferCount+1):
				env.Findings.AddViolation("EV-4", "the DEFER of the event %s to the Consumer %s commits at LSN %d, and the event is in the state %d with %d DEFERs, after %d DEFERs, and not deferred with one more", tag, name, lsn, a.val.inflight.State, a.val.inflight.DeferCount, f.DeferCount)
			case settled && action == history.SettleNak && a.val.inflight.State != consumerkey.StateRetryWaiting:
				env.Findings.AddViolation("EV-4", "the NAK of the event %s to the Consumer %s commits at LSN %d, and the event is in the state %d, not waiting for a redelivery", tag, name, lsn, a.val.inflight.State)
			case !settled && !deadlinePassed:
				env.Findings.AddViolation("EV-4", "the committed entry at LSN %d ends the delivery of the event %s to the Consumer %s with no settlement, at %d microseconds, before its deadline at %d", lsn, tag, name, now, f.DueAt)
			case !settled:
				cc.expired[deliveryKey{ev: ev, token: f.Token}] = lsn
				cc.checkBackoff(env, lsn, ev, a.val.inflight, now)
			}
		case a.kind == ckInflight && a.val.inflight.Token != f.Token && f.Delivering():
			// An expiry and a redelivery in one entry.
			if !settled && !deadlinePassed {
				env.Findings.AddViolation("EV-4", "the committed entry at LSN %d delivers the event %s to the Consumer %s again before the deadline of its delivery", lsn, tag, name)
			}
			if !settled {
				cc.expired[deliveryKey{ev: ev, token: f.Token}] = lsn
			}
		}
	case ckPending:
		if a.kind == ckOther && !cc.leftLegally(env, lsn, ev, ranged) {
			env.Findings.AddViolation("EV-2", "the committed entry at LSN %d deletes the event %s, which waits for a delivery, from the state of the Consumer %s, and the event does not leave its Stream", lsn, tag, name)
		}
	case ckDLQ:
		if a.kind != ckOther {
			break
		}
		cc.deadLeft[ev] = lsn
		d := cc.def(ev.consumer)
		maxAge, hasAge := ids.DurationMicros(0), false
		if d != nil {
			maxAge, hasAge = d.DeadLetterMaxAge.Get()
		}
		aged := hasAge && ids.DurationMicros(now-b.val.deadAt) >= maxAge
		switch {
		case ranged && !cc.shards[shard].hasStats(g):
			// A deletion of the state of its tenant.
		case !ranged && has(stmts.deletes, g):
		case !ranged && (cc.dlqOver(env, g, held) || aged):
			cc.scenes[SceneDLQLimitDeleted]++
		default:
			env.Findings.AddViolation("EV-2", "the committed entry at LSN %d deletes the event %s from the DLQ of the Consumer %s with no delete from the DLQ of its tenant, no deletion of the state of its tenant, and no limit of the DLQ that it passes", lsn, tag, name)
		}
	case ckOther, ckMeta, ckStats, ckLock, ckSeek:
	}
}

// checkGiveBack checks the move of the event ev of the tenant g from the
// delivery f to wait for a delivery again as p, at the entry at lsn: only
// the entry that sets a new fence of the tenant gives a delivery back (EV-2,
// TN-4), with one delivery less, the same DEFERs and REDRIVEs, and no move
// to the DLQ (EV-1).
func (cc *Checker) checkGiveBack(env Env, lsn logentry.LSN, g cgroup, ev cevent, f consumerkey.ConsumerInflight, p consumerkey.ConsumerPending) {
	name, tag := cc.consumerName(ev.consumer), eventTagOf(env.Streams, ev.id)
	if ref := checkcore.GroupRef(env.History.TenantLayout, g.tenant); ref == "" || !env.Fences.IsSetting(ref) {
		env.Findings.AddViolation("EV-2", "the committed entry at LSN %d ends the delivery of the event %s to the Consumer %s %s, and makes it wait for a delivery again, with no settlement and no new fence of its tenant", lsn, tag, name, describeGroupTenant(g))
		return
	}
	if p.DeliverCount+1 != f.DeliverCount || p.DeferCount != f.DeferCount || p.RedriveCount != f.RedriveCount {
		env.Findings.AddViolation("EV-1", "the FENCE TENANT at LSN %d gives back the delivery %d of the event %s of the Consumer %s with %d DEFERs and the redrive_count %d, and the event waits with the deliver_count %d, %d DEFERs, and the redrive_count %d", lsn, f.DeliverCount, tag, name, f.DeferCount, f.RedriveCount, p.DeliverCount, p.DeferCount, p.RedriveCount)
	}
	cc.gaveBack[ev] = true
	cc.scenes[checkcore.SceneFenceGaveBack]++
}

// checkDLQInsert checks TX-2 on the event ev that the committed entry at lsn
// of operation i puts in the DLQ of its Consumer or Queue from no state of
// it, as a: an INSERT INTO dead_letters() of the Consumer or the Queue in the
// batch of the entry emitted the event in the entry, and the DLQ holds it
// with the reason and the counts that the statement gives it. Only that DLQ
// has the event: a delivery of it by another Consumer breaks EV-3
// (checkEntering).
func (cc *Checker) checkDLQInsert(env Env, lsn logentry.LSN, i int, ev cevent, a cstate) {
	name, tag := cc.consumerName(ev.consumer), eventTagOf(env.Streams, ev.id)
	ce, hasEv := env.Streams.EventByID(ev.id)
	payloadText, _ := env.Streams.EventPayloadText(ev.id)
	var matched dlqInsert
	var found bool
	if i >= 0 {
		if err := cc.eachDLQInsert(env, i, func(d dlqInsert) {
			if !found && d.target == name && hasEv && d.w.Payload == payloadText {
				matched, found = d, true
			}
		}); err != nil {
			env.Findings.AddViolation("", "the committed entry at LSN %d of operation %d puts the event %s in the DLQ of the Consumer %s, and the checks do not read its INSERT INTO dead_letters(): %v", lsn, env.History.Ops[i].ID, tag, name, err)
			return
		}
	}
	if !hasEv || ce.LSN != lsn || !found {
		env.Findings.AddViolation("TX-2", "the committed entry at LSN %d puts the event %s in the DLQ of the Consumer %s, and no INSERT INTO dead_letters() of its batch emits it in that entry", lsn, tag, name)
		return
	}
	cc.scenes[SceneDLQInserted]++
	got, want := a.val.dlq, matched.dlq
	if want.RedriveCount > 0 {
		cc.redriven[ev] = want.RedriveCount
	}
	if got.Reason != want.Reason || got.DeliverCount != want.DeliverCount || got.RedriveCount != want.RedriveCount || got.DeferCount != want.DeferCount ||
		got.LastError != want.LastError {
		env.Findings.AddViolation("TX-2", "the committed entry at LSN %d puts the event %s in the DLQ of the Consumer %s with the reason %s, the counts %d, %d, and %d, and the last error %t, and its INSERT INTO dead_letters() gives %s, %d, %d, %d, and %t", lsn, tag, name,
			deadLetterReasonName(got.Reason), got.DeliverCount, got.RedriveCount, got.DeferCount, got.LastError.IsSome(), deadLetterReasonName(want.Reason), want.DeliverCount, want.RedriveCount, want.DeferCount, want.LastError.IsSome())
	}
}

// checkBackoff checks EV-2 on the end of a delivery of the event ev whose
// ack_wait passed at the entry at lsn, at the leader time now, after which
// the event waits for its redelivery as f: from retry_delay_min up to
// retry_delay_max of its Consumer.
func (cc *Checker) checkBackoff(env Env, lsn logentry.LSN, ev cevent, f consumerkey.ConsumerInflight, now ids.EpochMicros) {
	d := cc.def(ev.consumer)
	if d == nil || f.State != consumerkey.StateRetryWaiting || hasUnknownSettle(cc.settles, ev, f.Token, history.SettleNak) {
		return
	}
	if wait := f.DueAt - now; wait < ids.EpochMicros(d.RetryDelayMin) || wait > ids.EpochMicros(d.RetryDelayMax) {
		env.Findings.AddViolation("EV-2", "the committed entry at LSN %d ends the delivery of the event %s to the Consumer %s, whose ack_wait passed, and the event waits %d microseconds for its redelivery, out of retry_delay_min %d and retry_delay_max %d", lsn, eventTagOf(env.Streams, ev.id), cc.consumerName(ev.consumer), wait, d.RetryDelayMin, d.RetryDelayMax)
		return
	}
	cc.scenes[SceneBackoffAfterExpiry]++
}

// holdSpans records the move of the event ev from b to a at lsn in the
// spans of the DLQ.
func (cc *Checker) holdSpans(env Env, lsn logentry.LSN, ev cevent, b, a cstate) {
	spans := cc.dlqHeld
	if b.kind == ckDLQ && a.kind != ckDLQ {
		if n := len(spans[ev]); n > 0 && spans[ev][n-1].to == 0 {
			spans[ev][n-1].to = lsn
		}
	}
	if a.kind == ckDLQ && b.kind != ckDLQ {
		spans[ev] = append(spans[ev], lsnSpan{from: lsn})
	}
}

// trackDelivery records the deliveries that the move of the event ev of the
// tenant g on the shard s from b to a at lsn starts and ends: a delivery
// starts when the event comes into process with a token that it was not in
// process with before, and ends when the event leaves process with that
// token. An EXTEND moves its deadline. seeking says that the entry SEEKs the
// tenant.
func (cc *Checker) trackDelivery(env Env, lsn logentry.LSN, s *cshard, g cgroup, ev cevent, b, a cstate, seeking bool) {
	active := func(st cstate) bool { return st.kind == ckInflight && st.val.inflight.Delivering() }
	same := active(b) && active(a) && b.val.inflight.Token == a.val.inflight.Token
	if active(b) && !same {
		key := deliveryKey{ev: ev, token: b.val.inflight.Token}
		if d := cc.deliveries[key]; d != nil && d.end == 0 {
			d.end = lsn
		}
		if seeking {
			cc.seekEnded[key] = lsn
		}
	}
	switch {
	case same:
		if d := cc.deliveries[deliveryKey{ev: ev, token: a.val.inflight.Token}]; d != nil {
			d.f.DueAt = a.val.inflight.DueAt
		}
	case active(a):
		var maxDeliver uint64
		if d := cc.def(ev.consumer); d != nil {
			maxDeliver = d.MaxDeliver
		}
		cc.deliveries[deliveryKey{ev: ev, token: a.val.inflight.Token}] = &deliveryStart{
			lsn: lsn, f: a.val.inflight, epoch: s.seekEpoch(g), maxDeliver: maxDeliver,
		}
	}
}

// seekEpoch returns the epoch of the SEEKs of the tenant g on the shard, as
// the counts of the tenant hold it, or 0 when the shard has no counts of the
// tenant.
func (s *cshard) seekEpoch(g cgroup) uint64 {
	key, err := consumerkey.ConsumerTenantStatsKey(g.consumer, g.tenant)
	if err != nil {
		return 0
	}
	if v := s.kv[string(key)]; v != nil {
		return uint64(v.stats.SeekEpoch)
	}
	return 0
}

// addSeeks records the SEEKs of stmts, whose entry at lsn committed on the
// shard s. A SEEK TO TIMESTAMP takes the events from the visible_at that the
// counts of its tenant hold after the entry, which the statement computes
// from NOW(): at most the leader time of the entry. A tenant of counted
// whose counts the entry deleted, as TRUNCATE STREAM and PURGE TENANT do,
// forgets its SEEKs: its events come back as with no SEEK. The counts of a
// tenant are on the shard of the tenant, so an entry of another shard, which
// writes the state of the Consumer on its own shard with the prefix of no
// tenant, keeps the SEEKs of the events with no tenant.
func (cc *Checker) addSeeks(env Env, lsn logentry.LSN, life int, s *cshard, stmts entryDLQStmts, counted map[cgroup]bool, inDLQ func(cgroup, [16]byte) bool) {
	for _, g := range slices.SortedFunc(maps.Keys(counted), compareCGroups) {
		if !s.hasStats(g) && !has(stmts.seeks, g) {
			delete(cc.seeks, g)
			delete(cc.owed, g)
		}
	}
	for _, d := range stmts.seeks {
		k := seekAt{lsn: lsn, to: d.seek.To, at: math.MinInt64}
		switch k.to {
		case syntax.SeekTimestamp:
			key, err := consumerkey.ConsumerTenantStatsKey(d.group.consumer, d.group.tenant)
			v := s.kv[string(key)]
			if err != nil || v == nil || (v.stats.SeekFloor != consumerkey.SeekFloorTime && v.stats.SeekFloor != consumerkey.SeekFloorTimePast) {
				break
			}
			k.at = v.stats.SeekFloorAt
			k.past = v.stats.SeekFloor == consumerkey.SeekFloorTimePast
			now := env.History.LeaderTime[lsn].UnixMicro()
			if wantPast := k.at <= ids.EpochMicros(now); k.past != wantPast {
				env.Findings.AddViolation("TX-3", "the committed entry at LSN %d of a SEEK TO TIMESTAMP of the Consumer %s %s saved SeekFloor %d for target %d microseconds at leader time %d, want past=%t", lsn, cc.consumerName(d.group.consumer), describeGroupTenant(d.group), v.stats.SeekFloor, k.at, now, wantPast)
			}
			// Under a backward wall-clock jump in the life, NOW() evaluated
			// during SQL execution can exceed the entry's commit wall time.
			if k.at > ids.EpochMicros(now) && !env.History.WallClockBackLives[life] {
				env.Findings.AddViolation("TX-3", "the committed entry at LSN %d of a SEEK TO TIMESTAMP of the Consumer %s %s takes the events from %d microseconds, after its leader time %d, and the place of the load is before NOW()", lsn, cc.consumerName(d.group.consumer), describeGroupTenant(d.group), k.at, now)
			}
		case syntax.SeekSeq:
			lit, ok := d.seek.Value.(*syntax.Literal)
			if !ok {
				k.to = syntax.SeekEarliest
				break
			}
			n, err := strconv.ParseUint(lit.Text.Raw(), 10, 64)
			if err != nil {
				k.to = syntax.SeekEarliest
				break
			}
			k.seq = n
		case syntax.SeekEarliest, syntax.SeekLatest:
		}
		cc.seeks[d.group] = append(cc.seeks[d.group], k)
		cc.owed[d.group] = cc.seekGives(env, lsn, d.group, k, inDLQ)
	}
}

// hasStats reports whether the shard s holds the counts of the tenant g: the
// deletion of the state of a tenant, by TRUNCATE STREAM, PURGE TENANT, or the
// drop of its Consumer, deletes them, and a SEEK writes them.
func (s *cshard) hasStats(g cgroup) bool {
	key, err := consumerkey.ConsumerTenantStatsKey(g.consumer, g.tenant)
	return err == nil && s.kv[string(key)] != nil
}

// seekGives returns the events that the SEEK k of the tenant g, whose entry
// committed at lsn, gives: the events of the tenant that the Stream of the
// Consumer held as visible at lsn, that its filter and k take, and that
// inDLQ does not hold in the DLQ of the tenant at the SEEK.
func (cc *Checker) seekGives(env Env, lsn logentry.LSN, g cgroup, k seekAt, inDLQ func(cgroup, [16]byte) bool) *seekOwed {
	owed := &seekOwed{seek: k, ids: map[[16]byte]bool{}}
	d := cc.def(g.consumer)
	if d == nil {
		return owed
	}
	tn, has := tenantOfGroup(env.History.TenantLayout, g)
	for ce := range env.Streams.Events() {
		evTn, evHasTn := ce.Tenant.Get()
		heldAt, hasHeld := ce.HeldAt.Get()
		if uint64(ce.Stream) != uint64(d.Stream) || evHasTn != has || evTn != tn || !hasHeld || !ce.HeldIn(lsn, lsn) {
			continue
		}
		if !k.takes(consumerkey.ConsumerEvent{VisibleAt: ids.EpochMicros(ce.VisibleAt), Seq: ids.StreamSeq(ce.Seq)}, heldAt) || inDLQ(g, ce.ID) {
			continue
		}
		owed.ids[ce.ID] = true
	}
	return owed
}

// checkSeeksGave checks EV-2 on the SEEKs after every commit: each event
// that the last SEEK of a tenant gives waited for a delivery or came into
// process after the SEEK, or left its Stream. A tenant whose SEEK still
// gives events in later entries, which its key among the tenants whose SEEK
// goes on says, is not checked.
func (cc *Checker) checkSeeksGave(env Env) {
	for _, g := range slices.SortedFunc(maps.Keys(cc.owed), compareCGroups) {
		owed := cc.owed[g]
		key, err := consumerkey.ConsumerSeekKey(g.consumer, g.tenant)
		if err != nil || slices.ContainsFunc(slices.Sorted(maps.Keys(cc.shards)), func(sh ids.ShardID) bool { return cc.shards[sh].kv[string(key)] != nil }) {
			continue
		}
		for _, id := range slices.SortedFunc(maps.Keys(owed.ids), checkcore.CompareEventID) {
			if ce, ok := env.Streams.EventByID(id); !ok || ce.RemovedAt.IsSome() {
				continue
			}
			env.Findings.AddViolation("EV-2", "the SEEK %s of the Consumer %s %s committed at LSN %d, and the event %s, which its Stream held as visible then and which the SEEK takes, did not wait for a delivery after it", owed.seek.describe(), cc.consumerName(g.consumer), describeGroupTenant(g), owed.seek.lsn, eventTagOf(env.Streams, id))
		}
	}
}

// seekSince reports whether a SEEK of the tenant g committed after the LSN
// after, up to the LSN upTo.
func (cc *Checker) seekSince(env Env, g cgroup, after, upTo logentry.LSN) bool {
	return slices.ContainsFunc(cc.seeks[g], func(k seekAt) bool { return after < k.lsn && k.lsn <= upTo })
}

// checkSeekPlace checks EV-3 on the event ev of the tenant g that the entry
// at lsn moves from b to a: once its tenant has a SEEK, an event comes into
// waiting or into process from its Stream only when the last SEEK takes it,
// also when the SEEK gives it again. An event before the place of the SEEK
// is done, and is not delivered. A REDRIVE moves the events of the DLQ
// whatever the place.
func (cc *Checker) checkSeekPlace(env Env, lsn logentry.LSN, g cgroup, ev cevent, b, a cstate, ranged bool) {
	entering := a.kind == ckPending && !a.val.pending.FromRedrive && (b.kind == ckOther || ranged) || a.kind == ckInflight && b.kind == ckOther
	seeks := cc.seeks[g]
	if !entering || len(seeks) == 0 {
		return
	}
	ce, ok := env.Streams.EventByID(ev.id)
	if !ok {
		return
	}
	heldAt, _ := ce.HeldAt.Get()
	tag, _ := env.Streams.EventTag(ev.id)
	k := seeks[len(seeks)-1]
	if !k.takes(a.val.event, heldAt) {
		env.Findings.AddViolation("EV-3", "the committed entry at LSN %d makes the event %s %s for the Consumer %s, and the SEEK %s of its tenant at LSN %d does not take it: its visible_at is %d, its sequence number %d, and its Stream holds it from LSN %d", lsn, tag, describeCState(a), cc.consumerName(ev.consumer), k.describe(), k.lsn, a.val.event.VisibleAt, a.val.event.Seq, heldAt)
	}
}

// checkCounts checks EV-1 on the deliver_count, the redrive_count, and the
// DEFERs, and EV-4 on max_defer, of the move of the event ev from b to a at
// lsn, whose entry REDRIVEs the event when redrive is true. A first delivery
// has the deliver_count 1, and a redelivery one more than the delivery
// before it, but after a DEFER, which keeps it and the number of the DEFERs.
// A DEFER keeps the deliver_count and the redrive_count, counts one more
// DEFER, and comes below max_defer. The redrive_count counts the committed
// REDRIVEs of the event: a REDRIVE counts one more, and a delivery and a
// move to the DLQ keep it. An event that its Stream or a SEEK gives, waiting
// for a delivery or in process, starts again from 0.
func (cc *Checker) checkCounts(env Env, lsn logentry.LSN, ev cevent, b, a cstate, redrive bool) {
	name, tag := cc.consumerName(ev.consumer), eventTagOf(env.Streams, ev.id)
	known := func(got uint64, what string) {
		if n := cc.redriven[ev]; got != n {
			env.Findings.AddViolation("EV-1", "the committed entry at LSN %d %s the event %s with the redrive_count %d for the Consumer %s, and %d committed REDRIVEs moved it back from its DLQ since its Stream or a SEEK gave it", lsn, what, tag, got, name, n)
		}
	}
	active := a.kind == ckInflight && a.val.inflight.Delivering()
	switch {
	case redrive:
		cc.redriven[ev]++
		if p := a.val.pending; !p.FromRedrive || p.RedriveCount != b.val.dlq.RedriveCount+1 {
			env.Findings.AddViolation("EV-1", "the committed entry at LSN %d of a REDRIVE moves the event %s back from the DLQ of the Consumer %s with the redrive_count %d, and the event had %d in the DLQ", lsn, tag, name, p.RedriveCount, b.val.dlq.RedriveCount)
		}
		known(a.val.pending.RedriveCount, "moves back from the DLQ")
	case a.kind == ckPending && b.kind != ckDLQ && !a.val.pending.FromRedrive:
		delete(cc.redriven, ev)
		known(a.val.pending.RedriveCount, "gives")
	case active && (b.kind == ckPending || b.kind == ckOther):
		if b.kind == ckOther {
			delete(cc.redriven, ev)
		}
		f := a.val.inflight
		// An event that a fence gave back keeps the counts of its
		// deliveries before it (checkGiveBack).
		var kept uint64
		if b.kind == ckPending {
			kept = b.val.pending.DeliverCount
		}
		if f.DeliverCount != kept+1 {
			env.Findings.AddViolation("EV-1", "the committed entry at LSN %d delivers the event %s to the Consumer %s with the deliver_count %d, and the event waited with the deliver_count %d of the deliveries before it", lsn, tag, name, f.DeliverCount, kept)
		}
		if b.kind == ckPending && f.RedriveCount != b.val.pending.RedriveCount {
			env.Findings.AddViolation("EV-1", "the committed entry at LSN %d delivers the event %s to the Consumer %s with the redrive_count %d, and the event had %d while it waited", lsn, tag, name, f.RedriveCount, b.val.pending.RedriveCount)
		}
		known(f.RedriveCount, "delivers")
	case active && b.kind == ckInflight && (!b.val.inflight.Delivering() || b.val.inflight.Token != a.val.inflight.Token):
		f, p := a.val.inflight, b.val.inflight
		want := p.DeliverCount + 1
		if p.State == consumerkey.StateDeferred {
			// A delivery after a DEFER does not count.
			want = p.DeliverCount
		}
		if f.DeliverCount != want || f.RedriveCount != p.RedriveCount || f.DeferCount != p.DeferCount {
			env.Findings.AddViolation("EV-1", "the committed entry at LSN %d delivers the event %s to the Consumer %s again with the deliver_count %d, the redrive_count %d, and %d DEFERs, after the delivery %d in the state %d with the redrive_count %d and %d DEFERs", lsn, tag, name, f.DeliverCount, f.RedriveCount, f.DeferCount, p.DeliverCount, p.State, p.RedriveCount, p.DeferCount)
		}
	case a.kind == ckInflight && a.val.inflight.State == consumerkey.StateDeferred && b.kind == ckInflight && b.val.inflight.Delivering():
		f, p := a.val.inflight, b.val.inflight
		if f.DeliverCount != p.DeliverCount || f.RedriveCount != p.RedriveCount || f.DeferCount != p.DeferCount+1 {
			env.Findings.AddViolation("EV-1", "the committed entry at LSN %d defers the event %s for the Consumer %s with the deliver_count %d, the redrive_count %d, and %d DEFERs, after the delivery %d with the redrive_count %d and %d DEFERs", lsn, tag, name, f.DeliverCount, f.RedriveCount, f.DeferCount, p.DeliverCount, p.RedriveCount, p.DeferCount)
		}
		if d := cc.def(ev.consumer); d != nil && p.DeferCount >= d.MaxDefer {
			env.Findings.AddViolation("EV-4", "the committed entry at LSN %d defers the event %s for the Consumer %s after %d DEFERs, and max_defer is %d, so the DEFER moves it to the DLQ", lsn, tag, name, p.DeferCount, d.MaxDefer)
		}
	case a.kind == ckDLQ && b.kind == ckInflight:
		if a.val.dlq.RedriveCount != b.val.inflight.RedriveCount {
			env.Findings.AddViolation("EV-1", "the committed entry at LSN %d moves the event %s to the DLQ of the Consumer %s with the redrive_count %d, and its delivery had %d", lsn, tag, name, a.val.dlq.RedriveCount, b.val.inflight.RedriveCount)
		}
	}
}

// checkDLQOverlap checks EV-3 on the events of before, whose tenants
// groupOf holds, after the entry at lsn on the shard s: an event in the DLQ
// does not also wait for a delivery or stay in process.
func (cc *Checker) checkDLQOverlap(env Env, lsn logentry.LSN, s *cshard, before map[cevent]cstate, groupOf map[cevent]cgroup) {
	for _, ev := range slices.SortedFunc(maps.Keys(before), compareCEvents) {
		st := s.groups[groupOf[ev]]
		if st == nil || st.dlq[ev.id] == nil {
			continue
		}
		var also *cval
		switch {
		case st.inflight[ev.id] != nil:
			also = st.inflight[ev.id]
		case st.pending[ev.id] != nil:
			also = st.pending[ev.id]
		default:
			continue
		}
		env.Findings.AddViolation("EV-3", "after the committed entry at LSN %d, the event %s is in the DLQ of the Consumer %s and %s too, with no REDRIVE", lsn, eventTagOf(env.Streams, ev.id), cc.consumerName(ev.consumer), describeCState(cstate{kind: also.kind, val: *also}))
	}
}

// checkDLQStatements checks the REDRIVEs and the deletes from a DLQ of
// stmts, whose entry at lsn of operation i committed on the shard s, and
// counts SceneRedriveWhileDelivering. fromDLQ holds the events of each
// tenant that left the DLQ in the entry: back to waiting for a REDRIVE, and
// out of the state for a delete. Each statement moves as many events as its
// result counts, which checkDLQCounts checks, and when the checks follow its
// selection (dlqSel), the events that it selects: no event that it does not
// select, and, up to its LIMIT, the oldest that it selects, by
// dead_lettered_at and event ID. A REDRIVE also puts its events after each
// event of the tenant that waited before it (EV-6).
func (cc *Checker) checkDLQStatements(env Env, lsn logentry.LSN, i int, s *cshard, stmts entryDLQStmts, fromDLQ map[cgroup][]cval) {
	for _, kind := range []struct {
		what  string
		list  []dlqStmt
		moved func(cval) bool
	}{
		{"REDRIVE", stmts.redrives, func(v cval) bool { return s.StateOf(v.group, v.id).kind == ckPending }},
		{"delete from the DLQ", stmts.deletes, func(v cval) bool { return s.StateOf(v.group, v.id).kind == ckOther }},
	} {
		for _, d := range kind.list {
			if slices.IndexFunc(kind.list, func(o dlqStmt) bool { return o.group == d.group && o.step != d.step }) >= 0 {
				continue
			}
			var moved []cval
			for _, v := range fromDLQ[d.group] {
				if kind.moved(v) {
					moved = append(moved, v)
				}
			}
			name := cc.consumerName(d.group.consumer)
			at := fmt.Sprintf("the committed entry at LSN %d of the %s of the Consumer %s of operation %d %s", lsn, kind.what, name, env.History.Ops[i].ID, describeGroupTenant(d.group))
			cc.dlqCounts = append(cc.dlqCounts, dlqCount{lsn: lsn, op: i, step: d.step, what: kind.what, group: d.group, moved: len(moved)})
			if kind.what == "REDRIVE" {
				cc.checkRedrivePlaces(env, s, d.group, moved, at)
				if len(moved) > 0 && cc.consumerDelivering(env, s, d.group.consumer) {
					cc.scenes[SceneRedriveWhileDelivering]++
				}
			}
			if d.sel.known {
				cc.checkDLQSelection(env, s, d, moved, at)
			}
		}
	}
}

// checkDLQCounts checks that each REDRIVE and each delete from a DLQ of
// dlqCounts returned the count of the events that its committed entry took
// from the DLQ, in the results of the send that made the commit
// (commitResults). The sends of an idempotency key that committed again
// after PURGE TENANT or the expiry of its record share the marker, so the
// check runs after idempotency.Tracker.AssignMultiCommitOps gave each
// commit its send. It leaves out a commit whose send the history does not
// tell, and a send without results of its own.
func (cc *Checker) checkDLQCounts(env Env) {
	for _, d := range cc.dlqCounts {
		i, got, ok := env.Hooks.CommitResults(d.lsn, d.op)
		if !ok || d.step >= len(got) {
			continue
		}
		if n := got[d.step].ChangedCount; n != uint64(d.moved) {
			env.Findings.AddViolation("TX-3", "the committed entry at LSN %d of the %s of the Consumer %s of operation %d %s takes %d events from the DLQ, and the statement returned changed_count %d", d.lsn, d.what, cc.consumerName(d.group.consumer), env.History.Ops[i].ID, describeGroupTenant(d.group), d.moved, n)
		}
	}
}

// consumerDelivering reports whether the Consumer id has an event in
// delivery on the shard s.
func (cc *Checker) consumerDelivering(env Env, s *cshard, id ids.ObjectID) bool {
	for _, g := range slices.SortedFunc(maps.Keys(s.groups), compareCGroups) {
		if g.consumer != id {
			continue
		}
		for _, eid := range slices.SortedFunc(maps.Keys(s.groups[g].inflight), checkcore.CompareEventID) {
			if s.groups[g].inflight[eid].inflight.Delivering() {
				return true
			}
		}
	}
	return false
}

// checkRedrivePlaces checks EV-6 on the events moved that a REDRIVE of the
// tenant g, whose entry at describes, moved back from the DLQ on the shard
// s: each waits after each event of the tenant that waited before the
// entry.
func (cc *Checker) checkRedrivePlaces(env Env, s *cshard, g cgroup, moved []cval, at string) {
	st := s.groups[g]
	if st == nil || len(moved) == 0 {
		return
	}
	first := queuePlace{}
	for k, v := range moved {
		if p := st.pending[v.id].placeOf(); k == 0 || compareQueuePlaces(p, first) < 0 {
			first = p
		}
	}
	isMoved := map[[16]byte]bool{}
	for _, v := range moved {
		isMoved[v.id] = true
	}
	for _, id := range slices.SortedFunc(maps.Keys(st.pending), checkcore.CompareEventID) {
		if p := st.pending[id]; !isMoved[id] && compareQueuePlaces(p.placeOf(), first) > 0 {
			env.Findings.AddViolation("EV-6", "%s puts the event %s before the event %s, which waited before it", at, eventTagOf(env.Streams, first.id), eventTagOf(env.Streams, id))
			return
		}
	}
}

// checkDLQSelection checks that the REDRIVE or the delete d, which at
// describes, took the events moved from the DLQ of its tenant on the shard
// s that its selection selects: each moved event matches its condition, no
// more than its LIMIT moved, and no event that stays in the DLQ matches and
// is older than a moved one, or matches at all when fewer than the LIMIT
// moved.
func (cc *Checker) checkDLQSelection(env Env, s *cshard, d dlqStmt, moved []cval, at string) {
	if d.sel.limit > 0 && uint64(len(moved)) > d.sel.limit {
		env.Findings.AddViolation("TX-3", "%s takes %d events from the DLQ, more than its LIMIT %d", at, len(moved), d.sel.limit)
	}
	var last *cval
	for k := range moved {
		v := &moved[k]
		if !d.sel.matches(v.dlq, eventTypeOf(env.Streams, v.id)) {
			env.Findings.AddViolation("TX-3", "%s takes the event %s, which its WHERE does not select", at, eventTagOf(env.Streams, v.id))
		}
		if last == nil || compareDeadLetters(v, last) > 0 {
			last = v
		}
	}
	st := s.groups[d.group]
	if st == nil {
		return
	}
	full := d.sel.limit > 0 && uint64(len(moved)) >= d.sel.limit
	for _, id := range slices.SortedFunc(maps.Keys(st.dlq), checkcore.CompareEventID) {
		v := st.dlq[id]
		if !d.sel.matches(v.dlq, eventTypeOf(env.Streams, v.id)) || full && compareDeadLetters(v, last) > 0 {
			continue
		}
		env.Findings.AddViolation("TX-3", "%s leaves the event %s in the DLQ, which it selects", at, eventTagOf(env.Streams, id))
		return
	}
}

// compareDeadLetters orders events of a DLQ by the time at which they moved
// there, and then by their event IDs.
func compareDeadLetters(a, b *cval) int {
	return cmp.Or(cmp.Compare(a.deadAt, b.deadAt), checkcore.CompareEventID(a.id, b.id))
}

// checkEntering checks EV-5 and TN-2 on the event ev of the tenant g that
// the entry at lsn, at the leader time now, moves from b into waiting or
// into process: it comes into the state of its Consumer only while its
// Stream holds it as visible and not canceled, it is not in process before
// its visible_at, and no PURGE TENANT of its tenant committed after its
// entry.
func (cc *Checker) checkEntering(env Env, lsn logentry.LSN, g cgroup, ev cevent, b, a cstate, now ids.EpochMicros) {
	if a.kind != ckPending && a.kind != ckInflight || b.kind == ckInflight {
		return
	}
	name, tag := cc.consumerName(ev.consumer), eventTagOf(env.Streams, ev.id)
	ce, hasEv := env.Streams.EventByID(ev.id)
	if vis := a.val.event.VisibleAt; vis > now && !alreadyVisibleBefore(env, opt.Some(lsn), ce, hasEv, vis) {
		env.Findings.AddViolation("EV-5", "the committed entry at LSN %d makes the event %s %s for the Consumer %s at %d microseconds, before its visible_at at %d", lsn, tag, describeCState(a), name, now, vis)
	}
	if b.kind == ckOther {
		canceledAt, hasCancel := ce.CanceledAt.Get()
		dlqOf, hasDLQ := ce.DLQOf.Get()
		unschedAt, hasUnsched := ce.UnschedAt.Get()
		switch {
		case !hasEv:
			env.Findings.AddViolation("EV-5", "the committed entry at LSN %d makes the event %s %s for the Consumer %s, and no committed entry appended it to a Stream", lsn, tag, describeCState(a), name)
		case hasCancel && canceledAt <= lsn:
			env.Findings.AddViolation("EV-5", "the committed entry at LSN %d makes the event %s %s for the Consumer %s, and its CANCEL committed at LSN %d", lsn, tag, describeCState(a), name, canceledAt)
		case hasDLQ:
			env.Findings.AddViolation("EV-3", "the committed entry at LSN %d makes the event %s %s for the Consumer %s, and INSERT INTO dead_letters() put the event in the DLQ of %s alone at LSN %d", lsn, tag, describeCState(a), name, dlqOf, ce.LSN)
		case cc.queues[ev.consumer] != nil:
			// An event of a Queue waits for a delivery from the entry that
			// makes it visible: its own entry, or the entry that deletes it
			// from the scheduled index.
			if visible := ce.LSN == lsn && !ce.SchedAt.IsSome() || hasUnsched && unschedAt == lsn; ids.ObjectID(uint64(ce.Stream)) != ev.consumer || !visible {
				env.Findings.AddViolation("EV-5", "the committed entry at LSN %d makes the event %s %s for the Queue %s, and does not make the event visible", lsn, tag, describeCState(a), name)
			}
		case !ce.HeldIn(lsn, lsn):
			env.Findings.AddViolation("EV-5", "the committed entry at LSN %d makes the event %s %s for the Consumer %s, and its Stream does not hold it as visible at that LSN", lsn, tag, describeCState(a), name)
		}
	}
	tn, has := tenantOfGroup(env.History.TenantLayout, g)
	if !has || !hasEv {
		return
	}
	for _, p := range cc.purged[tn] {
		if ce.LSN < p && p < lsn {
			env.Findings.AddViolation("TN-2", "the PURGE TENANT of the tenant %s committed at LSN %d, and the committed entry at LSN %d makes its event %s, from before it, %s for the Consumer %s", tn, p, lsn, tag, describeCState(a), name)
			return
		}
	}
}

// alreadyVisibleBefore reports whether ce was already made visible by a
// committed entry (strictly before beforeLSN when set) whose date was at or
// after vis: either an unscheduled emission or a promotion from the scheduled
// index. After a backward wall-clock jump, such an event remains visible even
// when a later entry or query reads a date before vis.
func alreadyVisibleBefore(env Env, beforeLSN opt.Val[logentry.LSN], ce checkcore.StreamEventView, hasEv bool, vis ids.EpochMicros) bool {
	if !hasEv {
		return false
	}
	limit, hasLimit := beforeLSN.Get()
	entryOK := func(atLSN logentry.LSN) bool {
		if hasLimit && atLSN >= limit {
			return false
		}
		at, ok := env.History.LeaderTime[atLSN]
		return ok && !at.IsZero() && vis <= ids.EpochMicros(at.UnixMicro())
	}
	if !ce.SchedAt.IsSome() && entryOK(ce.LSN) {
		return true
	}
	if unschedAt, ok := ce.UnschedAt.Get(); ok && entryOK(unschedAt) {
		return true
	}
	return false
}

// describeCState describes the state st of an event of a Consumer.
func describeCState(st cstate) string {
	switch st.kind {
	case ckPending:
		return "waiting for a delivery"
	case ckInflight:
		if !st.val.inflight.Delivering() {
			return "waiting for a redelivery"
		}
		return fmt.Sprintf("in delivery %d", st.val.inflight.DeliverCount)
	case ckDLQ:
		return "in the DLQ"
	case ckOther, ckMeta, ckStats, ckLock, ckSeek:
	}
	return "in no state"
}

// checkSettleValid checks EV-4 on the settlement of the delivery f of ev, of
// the tenant g, that the entry at lsn of operation i committed: the committed
// record is INFLIGHT, and no SEEK of the tenant committed after the delivery
// started, unless the event is in the band out of the Stream.
func (cc *Checker) checkSettleValid(env Env, lsn logentry.LSN, i int, g cgroup, ev cevent, f consumerkey.ConsumerInflight, band consumerkey.ConsumerBand, fromSettle bool) {
	by := "a lone settlement"
	if !fromSettle && i >= 0 {
		by = fmt.Sprintf("the transaction of operation %d", env.History.Ops[i].ID)
	}
	if !f.Delivering() {
		env.Findings.AddViolation("EV-4", "%s settles the event %s of the Consumer %s at LSN %d while its committed state is %s, not INFLIGHT", by, eventTagOf(env.Streams, ev.id), cc.consumerName(ev.consumer), lsn, describeCState(cstate{kind: ckInflight, val: cval{inflight: f}}))
	}
	d := cc.deliveries[deliveryKey{ev: ev, token: f.Token}]
	if d == nil || band == consumerkey.BandOutOfStream {
		// A SEEK leaves the events that a REDRIVE moved back out of the
		// Stream, with their deliveries.
		return
	}
	for _, k := range cc.seeks[g] {
		if d.lsn < k.lsn && k.lsn < lsn {
			env.Findings.AddViolation("EV-4", "%s settles the delivery %d of the event %s to the Consumer %s at LSN %d, and the delivery started at LSN %d, before the SEEK of its tenant at LSN %d made its receipt invalid", by, f.DeliverCount, eventTagOf(env.Streams, ev.id), cc.consumerName(ev.consumer), lsn, d.lsn, k.lsn)
			return
		}
	}
}

// firstDelivery is a first delivery of an event: its record in process, and
// the place in the queue of its tenant from which it came.
type firstDelivery struct {
	val   cval
	place queuePlace
}

// checkFirstDeliveries checks EV-5 and EV-7 on the first deliveries firsts
// of the tenant g of a Consumer on the shard at the entry at lsn. The queue
// of a tenant holds its events by their places: an event that became
// visible by its visible_at and seq, and an event that a REDRIVE moved back
// at the end of the queue.
func (cc *Checker) checkFirstDeliveries(env Env, lsn logentry.LSN, shard ids.ShardID, g cgroup, firsts []firstDelivery) {
	st := cc.shards[shard].groups[g]
	name := cc.consumerName(g.consumer)
	for _, fd := range firsts {
		f := fd.val
		for _, eid := range slices.SortedFunc(maps.Keys(st.pending), checkcore.CompareEventID) {
			p := st.pending[eid]
			if compareQueuePlaces(p.placeOf(), fd.place) >= 0 {
				continue
			}
			if key, ok := p.event.OrderingKey.Get(); ok {
				if _, held := st.locks[key]; held {
					continue
				}
			}
			env.Findings.AddViolation("EV-5", "the committed entry at LSN %d delivers the event %s %s to the Consumer %s first, and the older event %s waits for a delivery, with no event in process of its ordering key", lsn, eventTagOf(env.Streams, f.id), describeGroupTenant(g), name, eventTagOf(env.Streams, p.id))
		}
	}
	if !g.tenant.HasTenant() {
		if d := cc.def(g.consumer); d != nil {
			if limit, ok := d.MaxInflight.Get(); ok && uint64(len(st.inflight)) > limit {
				env.Findings.AddViolation("EV-7", "after the committed entry at LSN %d, which delivers an event %s first, the Consumer %s has %d events in process, more than its max_delivering of %d", lsn, describeGroupTenant(g), name, len(st.inflight), limit)
			}
		}
		return
	}
	if d := cc.def(g.consumer); d != nil {
		if limit, _ := d.MaxInflightPerTenant.Get(); uint64(len(st.inflight)) > limit {
			env.Findings.AddViolation("EV-7", "after the committed entry at LSN %d, which delivers an event %s first, the Consumer %s has %d events of the tenant in process, more than its max_delivering_per_tenant of %d", lsn, describeGroupTenant(g), name, len(st.inflight), limit)
		}
	}
}

// dlqHeld is the bytes that the limits of the DLQs count on a shard: of
// each Consumer, and of each tenant of a Consumer.
type dlqHeld struct {
	shard  map[ids.ObjectID]uint64
	tenant map[cgroup]uint64
}

// add counts n more bytes of the tenant g.
func (h dlqHeld) add(g cgroup, n uint64) {
	h.shard[g.consumer] += n
	h.tenant[g] += n
}

// dlqOver reports whether the bytes held pass the dead_letter_max_bytes of
// the Consumer of the tenant g, or the bytes of g its
// dead_letter_max_bytes_per_tenant, so that a limit deletes the oldest
// events of the DLQ.
func (cc *Checker) dlqOver(env Env, g cgroup, held dlqHeld) bool {
	d := cc.def(g.consumer)
	if d == nil {
		return false
	}
	size, hasSize := d.DeadLetterMaxSize.Get()
	perTenant, hasPerTenant := d.DeadLetterMaxSizePerTenant.Get()
	return hasSize && held.shard[g.consumer] > size || hasPerTenant && held.tenant[g] > perTenant
}

// heldOutOfDLQ reports whether the event of v, which waits or is in
// process for its Consumer id, counts in the limits of the DLQ: an event
// that a REDRIVE moved back, out of the Stream or, for a Consumer that is
// not a Queue, in the Stream.
func (cc *Checker) heldOutOfDLQ(id ids.ObjectID, v cval) bool {
	redriven := v.pending.FromRedrive
	if v.kind == ckInflight {
		redriven = v.inflight.FromRedrive
	}
	return v.band == consumerkey.BandOutOfStream || cc.queues[id] == nil && redriven
}

// heldBytes returns the bytes that the limits of the DLQ of the Consumer
// count for the tenant g with the state st: its events in the DLQ, and its
// events that a REDRIVE moved back and that are not settled
// (heldOutOfDLQ).
func (cc *Checker) heldBytes(g cgroup, st *cgroupState) uint64 {
	var n uint64
	for _, eid := range slices.SortedFunc(maps.Keys(st.dlq), checkcore.CompareEventID) {
		n += uint64(st.dlq[eid].dlq.Event.Size)
	}
	for _, m := range []map[[16]byte]*cval{st.pending, st.inflight} {
		for _, eid := range slices.SortedFunc(maps.Keys(m), checkcore.CompareEventID) {
			if cc.heldOutOfDLQ(g.consumer, *m[eid]) {
				n += uint64(m[eid].event.Size)
			}
		}
	}
	return n
}

// describeGroupTenant describes the tenant of g for a message.
func describeGroupTenant(g cgroup) string {
	id, has := g.tenant.ID()
	return checkcore.DescribeTenant(has, id)
}

// checkGroup checks EV-6 on the tenant g of a Consumer on the shard after
// the entry at lsn: at most one event of each ordering key is in process.
func (cc *Checker) checkGroup(env Env, lsn logentry.LSN, shard ids.ShardID, g cgroup) {
	st := cc.shards[shard].groups[g]
	if st == nil {
		return
	}
	held := map[string][][16]byte{}
	deferred := map[string]bool{}
	for _, id := range slices.SortedFunc(maps.Keys(st.inflight), checkcore.CompareEventID) {
		if key, ok := st.inflight[id].inflight.Event.OrderingKey.Get(); ok {
			held[key] = append(held[key], id)
			deferred[key] = deferred[key] || st.inflight[id].inflight.State == consumerkey.StateDeferred
		}
	}
	for _, id := range slices.SortedFunc(maps.Keys(st.pending), checkcore.CompareEventID) {
		if key, ok := st.pending[id].event.OrderingKey.Get(); ok && deferred[key] {
			cc.scenes[SceneDeferredHoldsKey]++
			break
		}
	}
	for _, key := range slices.Sorted(maps.Keys(held)) {
		if evs := held[key]; len(evs) > 1 {
			slices.SortFunc(evs, checkcore.CompareEventID)
			env.Findings.AddViolation("EV-6", "after the committed entry at LSN %d, the Consumer %s has %d events of one ordering key %s in process, such as %s and %s", lsn, cc.consumerName(g.consumer), len(evs), describeGroupTenant(g), eventTagOf(env.Streams, evs[0]), eventTagOf(env.Streams, evs[1]))
		}
	}
}

// checkDLQSizes checks EV-9 on the DLQs of the Consumers of the tenants
// touched on the shard after the entry at lsn.
func (cc *Checker) checkDLQSizes(env Env, lsn logentry.LSN, shard ids.ShardID, touched map[cgroup]bool) {
	s := cc.shards[shard]
	seen := map[ids.ObjectID]bool{}
	for _, g := range slices.SortedFunc(maps.Keys(touched), compareCGroups) {
		seen[g.consumer] = true
	}
	for _, id := range slices.Sorted(maps.Keys(seen)) {
		d := cc.def(id)
		if d == nil {
			continue
		}
		var meta consumerkey.ConsumerShardMeta
		if v := s.kv[string(consumerkey.ConsumerShardMetaKey(id))]; v != nil {
			meta = v.meta
		}
		var n uint64
		for _, g := range slices.SortedFunc(maps.Keys(s.groups), compareCGroups) {
			if g.consumer != id {
				continue
			}
			st := s.groups[g]
			held := cc.heldBytes(g, st)
			n += held
			// After an ALTER that lowers the limit, the bound of the bytes
			// of each tenant that the shard records stays above it until
			// the steps of the expiry of the Consumer bring each tenant
			// within the limit. A tenant with no event in the DLQ has
			// nothing that the limit deletes.
			if perTenant, ok := d.DeadLetterMaxSizePerTenant.Get(); ok && len(st.dlq) > 0 && held > perTenant && meta.ConvergedPerTenantBytes <= perTenant {
				env.Findings.AddViolation("EV-9", "after the committed entry at LSN %d, the DLQ of the Consumer %s holds %d bytes of events %s on the shard %q, more than its dead_letter_max_bytes_per_tenant of %d bytes", lsn, cc.consumerName(id), held, describeGroupTenant(g), shard, perTenant)
			}
		}
		if size, ok := d.DeadLetterMaxSize.Get(); ok && n > size {
			env.Findings.AddViolation("EV-9", "after the committed entry at LSN %d, the DLQ of the Consumer %s holds %d bytes of events on the shard %q, more than its dead_letter_max_bytes of %d bytes", lsn, cc.consumerName(id), n, shard, size)
		}
	}
}

// scheduledQueues returns the Queues whose events the entry at lsn
// appends and schedules: the entry changes the events of the Queue that are
// not settled, and may change no state of a Consumer.
func (cc *Checker) scheduledQueues(env Env, lsn logentry.LSN) map[ids.ObjectID]bool {
	out := map[ids.ObjectID]bool{}
	for ce := range env.Streams.AppendedAt(lsn) {
		schedAt, hasSched := ce.SchedAt.Get()
		if hasSched && schedAt == lsn && cc.queues[ce.Stream] != nil {
			out[ce.Stream] = true
		}
	}
	return out
}

// checkQueueSizes checks EV-9 on the Queues queues on the shard after the
// entry at lsn: the events of a Queue that are not settled, which wait for
// a delivery, are in process, or are scheduled, have at most its max_bytes
// bytes on the shard, and those of each tenant at most its
// max_bytes_per_tenant. An ACK and a move to the DLQ take an event out of
// them at once.
func (cc *Checker) checkQueueSizes(env Env, lsn logentry.LSN, shard ids.ShardID, queues map[ids.ObjectID]bool) {
	var groups map[cgroup]*cgroupState
	if s := cc.shards[shard]; s != nil {
		groups = s.groups
	}
	for _, id := range slices.Sorted(maps.Keys(queues)) {
		q := cc.queues[id]
		var all uint64
		perTenant := map[string]uint64{}
		add := func(tn string, n uint64) {
			all += n
			perTenant[tn] += n
		}
		for _, g := range slices.SortedFunc(maps.Keys(groups), compareCGroups) {
			if g.consumer != id {
				continue
			}
			tn, _ := tenantOfGroup(env.History.TenantLayout, g)
			for _, m := range []map[[16]byte]*cval{groups[g].pending, groups[g].inflight} {
				for _, eid := range slices.SortedFunc(maps.Keys(m), checkcore.CompareEventID) {
					add(tn, uint64(m[eid].event.Size))
				}
			}
		}
		for ce := range env.Streams.ScheduledOn(shard) {
			if ids.ObjectID(uint64(ce.Stream)) == id {
				evTn, _ := ce.Tenant.Get()
				add(evTn, ce.Size)
			}
		}
		if maxSize, ok := q.MaxSize.Get(); ok && all > maxSize {
			env.Findings.AddViolation("EV-9", "after the committed entry at LSN %d, the Queue %s holds %d bytes of events that are not settled on the shard %q, more than its max_bytes of %d bytes", lsn, cc.consumerName(id), all, shard, maxSize)
		}
		for _, tn := range slices.Sorted(maps.Keys(perTenant)) {
			if maxPerTenant, ok := q.MaxSizePerTenant.Get(); ok && tn != "" && perTenant[tn] > maxPerTenant {
				env.Findings.AddViolation("EV-9", "after the committed entry at LSN %d, the Queue %s holds %d bytes of events of the tenant %s that are not settled, more than its max_bytes_per_tenant of %d bytes", lsn, cc.consumerName(id), perTenant[tn], tn, maxPerTenant)
			}
		}
	}
}

// capacity returns the number of the deliveries that the tenant g of a
// Consumer on the shard can take at the leader time now, with no change but
// its deliveries: each redelivery that is due, and the first deliveries of
// the events that wait, before the gate of the backfill of a SEEK
// (seekGate), one for each ordering key that no event in process holds, up
// to the max_delivering_per_tenant of the Consumer.
func (cc *Checker) capacity(env Env, shard ids.ShardID, g cgroup, now ids.EpochMicros) int {
	st := cc.shards[shard].groups[g]
	if st == nil || fenceBlocks(env.History.TenantLayout, env.Fences, g.tenant) {
		return 0
	}
	due := 0
	for _, eid := range slices.SortedFunc(maps.Keys(st.inflight), checkcore.CompareEventID) {
		if !st.inflight[eid].inflight.Delivering() && st.inflight[eid].inflight.DueAt <= now {
			due++
		}
	}
	firsts := 0
	keys := map[string]bool{}
	gate, gated := cc.seekGate(env, shard, g)
	for _, id := range slices.SortedFunc(maps.Keys(st.pending), checkcore.CompareEventID) {
		key, hasKey := st.pending[id].event.OrderingKey.Get()
		switch _, held := st.locks[key]; {
		case gated && compareQueuePlaces(st.pending[id].placeOf(), gate) > 0:
		case st.inflight[id] != nil:
		case !hasKey:
			firsts++
		case !held && !keys[key]:
			keys[key] = true
			firsts++
		}
	}
	d := cc.def(g.consumer)
	limit := uint64(0)
	switch {
	case d == nil:
	case g.tenant.HasTenant():
		limit, _ = d.MaxInflightPerTenant.Get()
	default:
		limit, _ = d.MaxInflight.Get()
	}
	if d != nil && (g.tenant.HasTenant() || limit > 0) {
		room := 0
		if uint64(len(st.inflight)) < limit {
			room = int(limit) - len(st.inflight)
		}
		firsts = min(firsts, room)
	}
	return due + firsts
}

// seekGate returns the last place in the queue of the tenant g on the shard
// that a first delivery takes while the backfill of the last SEEK of the
// tenant goes on: the place of the cursor of the backfill. The backfill
// still gives events up to the commit time of the SEEK, whose places come
// before the places of the events that wait after the cursor, so a delivery
// of such an event would break the order of the places. gated is false when
// the tenant has no such backfill.
func (cc *Checker) seekGate(env Env, shard ids.ShardID, g cgroup) (gate queuePlace, gated bool) {
	key, err := consumerkey.ConsumerTenantStatsKey(g.consumer, g.tenant)
	if err != nil {
		return queuePlace{}, false
	}
	v := cc.shards[shard].kv[string(key)]
	if v == nil {
		return queuePlace{}, false
	}
	backfill, ok := v.stats.SeekBackfill.Get()
	if !ok {
		return queuePlace{}, false
	}
	gate.pos = consumerkey.ConsumerQueuePos{QueuedAt: backfill.At, EnqueueSeq: consumerkey.EnqueueSeq(backfill.Seq)}
	for i := range gate.id {
		gate.id[i] = 0xff
	}
	return gate, true
}

// deliverable reports whether the tenant g of a Consumer on the shard can
// take a delivery at the leader time now.
func (cc *Checker) deliverable(env Env, shard ids.ShardID, g cgroup, now ids.EpochMicros) bool {
	return cc.capacity(env, shard, g, now) > 0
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
// and starts its pairs again. EV-8 holds for the streams of Consume of
// every tenant, so the check leaves the Consumers and the Queues that a
// stream of one tenant took a delivery of.
func (cc *Checker) checkFairness(env Env, lsn logentry.LSN, shard ids.ShardID, capBefore map[cgroup]int, delivered map[cgroup]int, shrunk map[cgroup]bool) {
	s := cc.shards[shard]
	now := env.History.LeaderTime[lsn].UnixMicro()
	consumers := map[ids.ObjectID]bool{}
	for _, g := range slices.SortedFunc(maps.Keys(delivered), compareCGroups) {
		if !cc.oneTenant[cc.consumerName(g.consumer)] {
			consumers[g.consumer] = true
		}
	}
	for _, id := range slices.Sorted(maps.Keys(consumers)) {
		var groups []cgroup
		for _, g := range slices.SortedFunc(maps.Keys(s.groups), compareCGroups) {
			if g.consumer == id {
				groups = append(groups, g)
			}
		}
		slices.SortFunc(groups, compareCGroups)
		layout := env.History.TenantLayout
		if slices.ContainsFunc(groups, func(g cgroup) bool { return delivered[g] > 0 }) &&
			slices.ContainsFunc(groups, func(g cgroup) bool { return fenceBlocks(layout, env.Fences, g.tenant) && len(s.groups[g].pending) > 0 }) {
			cc.scenes[checkcore.SceneFenceFairSkipped]++
		}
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
					env.Findings.AddViolation("EV-8", "the committed entry at LSN %d delivers %d events %s and %d events %s of the Consumer %s on the shard %q, after a difference of %d, and no order of these deliveries keeps the difference at most 1 while both could take a delivery: %d and %d at the start of the entry", lsn, da, describeGroupTenant(a), db, describeGroupTenant(b), cc.consumerName(id), shard, d0, ca, cb)
					delete(s.fair, p)
					continue
				}
				if da >= ca || db >= cb || !cc.deliverable(env, shard, a, ids.EpochMicros(now)) || !cc.deliverable(env, shard, b, ids.EpochMicros(now)) {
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
func (cc *Checker) checkPurge(env Env, lsn logentry.LSN, i int, shard ids.ShardID, writes map[ids.ObjectID]int) {
	if i < 0 {
		return
	}
	op := env.History.Ops[i]
	for _, st := range env.History.Statements[i] {
		if _, ok := st.(*syntax.PurgeTenant); !ok {
			continue
		}
		opTn, _ := op.Request.Tenant.Get()
		tn, err := checkcore.BatchPurgedTenant(opTn)
		if err != nil {
			continue
		}
		purged := env.History.TenantLayout.Keyspace(tn)
		cc.purged[tn] = append(cc.purged[tn], lsn)
		for _, g := range slices.SortedFunc(maps.Keys(cc.shards[shard].groups), compareCGroups) {
			st := cc.shards[shard].groups[g]
			if g.tenant != purged || len(st.pending)+len(st.inflight)+len(st.dlq) == 0 {
				continue
			}
			env.Findings.AddViolation("TN-2", "after the committed entry at LSN %d of the PURGE TENANT of operation %d, the Consumer %s still has events of the tenant %s: %d waiting, %d in process, and %d in its DLQ", lsn, op.ID, cc.consumerName(g.consumer), tn, len(st.pending), len(st.inflight), len(st.dlq))
		}
		for _, id := range slices.Sorted(maps.Keys(writes)) {
			if writes[id] > purgeConsumerWrites {
				env.Findings.AddViolation("TN-2", "the committed entry at LSN %d of the PURGE TENANT of operation %d writes %d keys of the state of the Consumer %s, more than the %d that the deletion of the state of one tenant takes", lsn, op.ID, writes[id], cc.consumerName(id), purgeConsumerWrites)
			}
		}
	}
}

// checkConsumerEnds runs the checks of the Consumers that need every
// commit: each REDRIVE and each delete from a DLQ returned the count of the
// events that it took, each delivery that a worker got is a delivery that a
// committed entry started, each lone settlement that succeeded settled its
// delivery, and the tables of the effects hold at most one row of each event
// of each Consumer.
func (cc *Checker) CheckEnds(env Env) {
	cc.checkDLQCounts(env)
	cc.checkSubscriptions(env)
	cc.checkDeliveries(env)
	cc.checkProbes(env)
	cc.checkUnsettled(env)
	cc.checkSeeksGave(env)
	cc.checkPauses(env)
	effects := map[[2]string]int{}
	for _, name := range []string{workload.CwTable, workload.CwTenantTable} {
		if len(env.History.LSNs) == 0 {
			continue
		}
		vv, ok := env.Model.Version(name, env.History.LSNs[len(env.History.LSNs)-1])
		if !ok || !vv.HasTable() {
			continue
		}
		for _, vals := range vv.Rows() {
			if v := vals[len(vals)-1]; v.String != nil {
				if consumer, event, ok := workload.ParseEffectKey(*v.String); ok {
					effects[[2]string{consumer, event}]++
				}
			}
		}
	}
	for _, k := range slices.SortedFunc(maps.Keys(effects), func(a, b [2]string) int { return cmp.Or(strings.Compare(a[0], b[0]), strings.Compare(a[1], b[1])) }) {
		if n := effects[k]; n > 1 {
			env.Findings.AddViolation("EV-3", "the tables of the effects hold %d rows of the event with the event ID %s of the Consumer %s, which its workers processed more than once", n, k[1], k[0])
		}
	}
	for _, d := range slices.SortedFunc(maps.Keys(cc.settles), func(a, b deliveryKey) int {
		return cmp.Or(compareCEvents(a.ev, b.ev), cmp.Compare(a.token, b.token))
	}) {
		for _, a := range cc.settles[d] {
			if !a.used && !a.unknown && a.action != history.SettleExtend {
				env.Findings.AddViolation("EV-4", "a lone settlement succeeded with %s of a delivery of the event %s to the Consumer %s, and no committed entry settles that delivery", strings.ToUpper(a.action), eventTagOf(env.Streams, d.ev.id), cc.consumerName(d.ev.consumer))
			}
		}
	}
}

// checkProbes checks EV-9, EV-4, and EV-5 on the steps of the probes of the
// limits (limitProbe) that the server answered: each step that succeeds
// succeeded, and each step that fails failed with its reason and with the
// objectType and the objectName of its object in its metadata. A step that
// the server answered as it says is a scene. A SNAPSHOT_EXPIRED of a step
// during which a snapshot can have expired says nothing of the limits.
func (cc *Checker) checkProbes(env Env) {
	for _, rc := range env.Consumes {
		p := rc.Probe
		if rc.Kind != history.ConsumeProbe || p == nil || p.Outcome == history.Unknown {
			continue
		}
		if p.Reason == reasons.SnapshotExpired.Reason() && canProbeExpire(env, rc) {
			continue
		}
		invariant := "EV-9"
		if p.Step == workload.ProbeExtendScheduled || p.Step == workload.ProbeExtendVisibleAt {
			invariant = "EV-5"
		}
		switch {
		case p.Want == "" && (p.Outcome != history.OK || p.Reason != ""):
			env.Findings.AddViolation(invariant, "record %d of the Consumers is the step %s of the probes of the limits, which fails with %s, and the step succeeds", rc.Index, p.Step, p.Reason)
		case p.Want != "" && (p.Reason != p.Want || p.ObjectType != p.WantType || p.ObjectName != p.WantName):
			env.Findings.AddViolation(invariant, "record %d of the Consumers is the step %s of the probes of the limits, which fails with %s, the objectType %q, and the objectName %q, and the step fails with %s on the %s %s", rc.Index, p.Step, p.Reason, p.ObjectType, p.ObjectName, p.Want, p.WantType, p.WantName)
		default:
			cc.scenes[p.Step]++
		}
	}
}

// canProbeExpire reports whether a snapshot can have expired during the step
// of the probes of the record rc.
func canProbeExpire(env Env, rc history.ConsumeRecord) bool {
	sent, ok := rc.Probe.Invoked.Get()
	return ok && env.CanSnapshotExpire != nil && env.CanSnapshotExpire(rc.Life, sent, rc.At)
}

func canonicalTargetName(name string) string {
	if strings.Contains(name, ".") {
		return name
	}
	return catalog.PublicName + "." + name
}

func isCanonicalQualifiedName(s string) bool {
	ns, name, ok := strings.Cut(s, ".")
	return ok && ns != "" && name != "" && !strings.Contains(name, ".")
}

func (cc *Checker) recordPolicy(lsn logentry.LSN, op int, name string, id ids.ObjectID, maxDeliver uint64) {
	target := canonicalTargetName(name)
	list := cc.policies[target]
	b := policyBinding{id: id, maxDeliver: maxDeliver}
	if n := len(list); n > 0 {
		if prev, ok := list[n-1].binding.Get(); ok && prev == b {
			return
		}
	}
	cc.policies[target] = append(list, policyEntry{lsn: lsn, op: op, binding: opt.Some(b)})
}

func (cc *Checker) recordUnboundPolicy(lsn logentry.LSN, op int, target string) {
	list := cc.policies[target]
	if n := len(list); n == 0 || !list[n-1].binding.IsSome() {
		return
	}
	cc.policies[target] = append(list, policyEntry{lsn: lsn, op: op, binding: opt.None[policyBinding]()})
}

func (cc *Checker) reachablePolicies(env Env, target string, subStart, subEnd int) []uint64 {
	list := cc.policies[target]
	var out []uint64
	for j, e := range list {
		b, ok := e.binding.Get()
		if !ok {
			continue
		}
		if e.op >= 0 && e.op < len(env.History.Ops) && env.Idem.Started(env.History.Ops, e.op) >= subEnd {
			continue
		}
		superseded := false
		for _, next := range list[j+1:] {
			if next.op < 0 || next.op >= len(env.History.Ops) {
				continue
			}
			for _, s := range env.Idem.Sends(env.History.Ops, next.op) {
				if op := env.History.Ops[s]; op.Outcome == history.OK && op.Ended >= 0 && op.Ended < subStart {
					superseded = true
					break
				}
			}
			if superseded {
				break
			}
		}
		if !superseded && !slices.Contains(out, b.maxDeliver) {
			out = append(out, b.maxDeliver)
		}
	}
	return out
}

// checkSubscriptions checks EV-4 on every recorded SubscribeResult handshake:
// at most one handshake per (life, worker, conn), no delivery preceding the
// handshake, canonical <namespace>.<name> target matching the subscribed
// target, and max_deliver within [1, 1000] matching a committed catalog policy
// reachable during [Subscribed.Invoked, ConsumeRecord.At].
func (cc *Checker) checkSubscriptions(env Env) {
	type subConnKey struct{ life, worker, conn int }
	seen := map[subConnKey]int{}
	deliveredBefore := map[subConnKey]int{}
	for _, rc := range env.Consumes {
		key := subConnKey{life: rc.Life, worker: rc.Worker, conn: rc.Conn}
		switch rc.Kind {
		case history.ConsumeSubscribed:
			if prev, dup := seen[key]; dup {
				env.Findings.AddViolation("EV-4", "record %d of the Consumers is a duplicate SubscribeResult handshake for life %d, worker %d, conn %d (first at record %d)", rc.Index, rc.Life, rc.Worker, rc.Conn, prev)
				continue
			}
			seen[key] = rc.Index
			if delIdx, early := deliveredBefore[key]; early {
				env.Findings.AddViolation("EV-4", "record %d of the Consumers is a delivery for life %d, worker %d, conn %d before its SubscribeResult handshake at record %d", delIdx, rc.Life, rc.Worker, rc.Conn, rc.Index)
			}
			sub := rc.Subscribed
			if sub == nil {
				env.Findings.AddViolation("EV-4", "record %d of the Consumers is a SubscribeResult handshake with no details", rc.Index)
				continue
			}
			wantTarget := canonicalTargetName(rc.Consumer)
			if !isCanonicalQualifiedName(sub.SubscribedTarget) || sub.SubscribedTarget != wantTarget {
				env.Findings.AddViolation("EV-4", "record %d of the Consumers subscribed to %s, and SubscribeResult returned target %q instead of %q", rc.Index, rc.Consumer, sub.SubscribedTarget, wantTarget)
			}
			if sub.SubscribedMaxDeliver < catalog.ConsumerMaxDeliverMin || sub.SubscribedMaxDeliver > catalog.ConsumerMaxDeliverMax {
				env.Findings.AddViolation("EV-4", "record %d of the Consumers subscribed to %s with max_deliver %d, outside [%d, %d]", rc.Index, wantTarget, sub.SubscribedMaxDeliver, catalog.ConsumerMaxDeliverMin, catalog.ConsumerMaxDeliverMax)
				continue
			}
			reachable := cc.reachablePolicies(env, wantTarget, sub.Invoked, rc.At)
			if !slices.Contains(reachable, sub.SubscribedMaxDeliver) {
				env.Findings.AddViolation("EV-4", "record %d of the Consumers subscribed to %s during events [%d, %d] with max_deliver %d, which matches no reachable committed catalog policy %v", rc.Index, wantTarget, sub.Invoked, rc.At, sub.SubscribedMaxDeliver, reachable)
			}
		case history.ConsumeDelivery:
			if _, ok := seen[key]; !ok {
				if _, already := deliveredBefore[key]; !already {
					deliveredBefore[key] = rc.Index
				}
			}
		}
	}
	if len(cc.policies) > 0 {
		for _, key := range slices.SortedFunc(maps.Keys(deliveredBefore), func(a, b subConnKey) int {
			return cmp.Or(cmp.Compare(a.life, b.life), cmp.Compare(a.worker, b.worker), cmp.Compare(a.conn, b.conn))
		}) {
			if _, ok := seen[key]; !ok {
				env.Findings.AddViolation("EV-4", "record %d of the Consumers is a delivery for life %d, worker %d, conn %d with no preceding SubscribeResult handshake", deliveredBefore[key], key.life, key.worker, key.conn)
			}
		}
	}
}

// checkDeliveries checks EV-1 and EV-4 on each delivery of the record of
// the Consumers: its receipt names a delivery of its event to its Consumer
// that a committed entry started, with its deliver_count, its ack_wait, its
// max_deliver, its redrive_count, and the epoch of the SEEKs of its tenant
// after that entry, and it has the sequence number, the type, the tenant,
// the ordering key, and the tag of the payload of the committed event.
func (cc *Checker) checkDeliveries(env Env) {
	consumerIDs := map[string]ids.ObjectID{}
	for _, id := range slices.Sorted(maps.Keys(cc.names)) {
		consumerIDs[cc.names[id]] = id
	}
	resolveID := func(name string, lsn logentry.LSN) (ids.ObjectID, bool) {
		if list := cc.policies[canonicalTargetName(name)]; len(list) > 0 {
			for j := len(list) - 1; j >= 0; j-- {
				if lsn == 0 || list[j].lsn <= lsn {
					b, ok := list[j].binding.Get()
					if !ok {
						return 0, false
					}
					return b.id, true
				}
			}
			return 0, false
		}
		id, ok := consumerIDs[name]
		return id, ok
	}
	for _, rc := range env.Consumes {
		if rc.Kind != history.ConsumeDelivery || rc.Delivery == nil {
			continue
		}
		d := rc.Delivery
		r, err := streamkey.DecodeReceipt(d.Receipt)
		var start *deliveryStart
		var atLSN logentry.LSN
		if err == nil && r.Kind == streamkey.ReceiptDelivery {
			start = cc.deliveries[deliveryKey{ev: cevent{consumer: r.ObjectID, id: r.EventID}, token: r.Token.Raw()}]
			if start != nil {
				atLSN = start.lsn
			}
		}
		id, known := resolveID(rc.Consumer, atLSN)
		rtn, rhas := r.Tenant.ID()
		if rhas {
			rtn = env.History.TenantLayout.Ref(r.Tenant.TypeID(), rtn)
		}
		if err != nil || r.Kind != streamkey.ReceiptDelivery || !known || r.ObjectID != id || checkcore.EventIDText(r.EventID) != d.EventID || rhas != (d.Tenant != "") || rtn != d.Tenant {
			env.Findings.AddViolation("EV-4", "record %d of the Consumers is a delivery of the event %s to the Consumer %s, %s, and its receipt does not name a delivery of that event of that tenant to that Consumer", rc.Index, d.Tag, rc.Consumer, checkcore.DescribeTenant(d.Tenant != "", d.Tenant))
			continue
		}
		if cc.queues[id] != nil {
			cc.scenes[SceneQueueDelivered]++
		}
		if rc.OneTenant != "" {
			cc.scenes[SceneTenantSubscription]++
			if d.Tenant != rc.OneTenant {
				env.Findings.AddViolation("TN-1", "record %d of the Consumers is a delivery of the event %s to the Consumer %s %s, to a stream of Consume of the tenant %s alone", rc.Index, d.Tag, rc.Consumer, checkcore.DescribeTenant(d.Tenant != "", d.Tenant), rc.OneTenant)
			}
		}
		tag := eventTagOf(env.Streams, r.EventID)
		switch {
		case start == nil:
			env.Findings.AddViolation("EV-4", "record %d of the Consumers is a delivery of the event %s to the Consumer %s, and no committed entry started the delivery that its receipt names", rc.Index, tag, rc.Consumer)
		case start.f.DeliverCount != d.DeliverCount || start.f.AckWaitMicros != ids.DurationMicros(d.AckWaitMicros):
			env.Findings.AddViolation("EV-4", "record %d of the Consumers is a delivery of the event %s to the Consumer %s with the deliver_count %d and the ack_wait of %d microseconds, and the committed entry at LSN %d started that delivery with %d and %d", rc.Index, tag, rc.Consumer, d.DeliverCount, d.AckWaitMicros, start.lsn, start.f.DeliverCount, start.f.AckWaitMicros)
		case d.MaxDeliver < catalog.ConsumerMaxDeliverMin || d.MaxDeliver > catalog.ConsumerMaxDeliverMax:
			env.Findings.AddViolation("EV-4", "record %d of the Consumers is a delivery of the event %s to the Consumer %s with the max_deliver %d, outside [%d, %d]", rc.Index, tag, rc.Consumer, d.MaxDeliver, catalog.ConsumerMaxDeliverMin, catalog.ConsumerMaxDeliverMax)
		case start.maxDeliver != d.MaxDeliver:
			env.Findings.AddViolation("EV-4", "record %d of the Consumers is a delivery of the event %s to the Consumer %s with the max_deliver %d, and the committed entry at LSN %d started that delivery with %d", rc.Index, tag, rc.Consumer, d.MaxDeliver, start.lsn, start.maxDeliver)
		case uint64(r.SeekEpoch) != start.epoch:
			env.Findings.AddViolation("EV-4", "record %d of the Consumers is a delivery of the event %s to the Consumer %s whose receipt names the SEEK epoch %d of its tenant, and the tenant had the epoch %d after the committed entry at LSN %d that started the delivery", rc.Index, tag, rc.Consumer, r.SeekEpoch, start.epoch, start.lsn)
		case start.f.RedriveCount != d.RedriveCount:
			env.Findings.AddViolation("EV-1", "record %d of the Consumers is a delivery of the event %s to the Consumer %s with the redrive_count %d, and the committed entry at LSN %d started that delivery with %d", rc.Index, tag, rc.Consumer, d.RedriveCount, start.lsn, start.f.RedriveCount)
		}
		ce, ok := env.Streams.EventByID(r.EventID)
		if !ok {
			env.Findings.AddViolation("EV-1", "record %d of the Consumers is a delivery of the event %s to the Consumer %s, which no committed entry appended to a Stream", rc.Index, tag, rc.Consumer)
			continue
		}
		var diffs []string
		differs := func(field string, got, want any) {
			if got != want {
				diffs = append(diffs, fmt.Sprintf("the %s %v in place of %v", field, got, want))
			}
		}
		differs("sequence number", d.Seq, ce.Seq)
		typ, _ := env.Streams.EventType(r.EventID)
		differs("type", d.Type, typ)
		evTn, _ := ce.Tenant.Get()
		differs("tenant", d.Tenant, evTn)
		evOK, _ := ce.OrderingKey.Get()
		differs("ordering key", d.OrderingKey, evOK)
		evTag, _ := env.Streams.EventTag(r.EventID)
		differs("tag of the payload", d.Tag, evTag)
		if len(diffs) > 0 {
			env.Findings.AddViolation("EV-1", "record %d of the Consumers is a delivery of the event %s to the Consumer %s with %s", rc.Index, tag, rc.Consumer, strings.Join(diffs, ", "))
		}
	}
}

// isReceiptInvalid reports whether reason is RECEIPT_INVALID.
func isReceiptInvalid(reason string) bool { return reason == reasons.ReceiptInvalid.Reason() }

// checkConsumerReads checks each read of a DLQ with dead_letters() in a life
// without load, whose commits are from lo to hi (quietWindows): the read
// returns each event that the DLQ holds from lo to hi, and only events that
// it holds at some LSN from lo to hi.
func (cc *Checker) CheckReads(env Env) {
	consumerIDs := map[string]ids.ObjectID{}
	for _, id := range slices.Sorted(maps.Keys(cc.names)) {
		consumerIDs[cc.names[id]] = id
	}
	quiet := env.Hooks.QuietWindows()
	for i, op := range env.History.Ops {
		res := checkcore.Results(op)
		for j, s := range env.History.Statements[i] {
			name, ok := checkcore.ConsumerRead(s)
			if !ok || name == "" || j >= len(res) || op.Outcome != history.OK || op.Request.Tenant.IsSome() {
				continue
			}
			lo, hi, ok := quiet(i)
			if !ok {
				continue
			}
			spans, what := cc.dlqHeld, "the DLQ of the Consumer "+name+" holds"
			// A read of a DLQ without a tenant reads the events with no
			// tenant, and a CROSS TENANT read the events of every tenant.
			cross := checkcore.CrossTenantRead(s)
			inScope := func(ev cevent) bool {
				ce, ok := env.Streams.EventByID(ev.id)
				return ev.consumer == consumerIDs[name] && (!ok || ce.Tenant.IsSome() == cross)
			}
			seen, err := readConsumerEvents(res[j], name, consumerIDs)
			if err != nil {
				env.Findings.AddViolation("", "statement %d of operation %d reads the events of the Consumers, and its result is not events: %v", j, op.ID, err)
				continue
			}
			for _, ev := range slices.SortedFunc(maps.Keys(seen), compareCEvents) {
				if n := seen[ev]; n > 1 {
					env.Findings.AddViolation("TX-2", "statement %d of operation %d reads the events that %s after the load, and returns the event %s of the Consumer %s in %d rows", j, op.ID, what, eventTagOf(env.Streams, ev.id), cc.consumerName(ev.consumer), n)
				}
			}
			for _, ev := range slices.SortedFunc(maps.Keys(spans), compareCEvents) {
				if !inScope(ev) {
					continue
				}
				in, through := false, false
				for _, sp := range spans[ev] {
					in = in || sp.from <= hi && (sp.to == 0 || lo < sp.to)
					through = through || sp.from <= lo && (sp.to == 0 || hi < sp.to)
				}
				switch {
				case through && seen[ev] == 0:
					env.Findings.AddViolation("TX-2", "statement %d of operation %d reads the events that %s after the load, and does not return the event %s of the Consumer %s, which it holds from LSN %d to LSN %d", j, op.ID, what, eventTagOf(env.Streams, ev.id), cc.consumerName(ev.consumer), lo, hi)
				case seen[ev] > 0 && !in:
					env.Findings.AddViolation("TX-2", "statement %d of operation %d reads the events that %s after the load, and returns the event %s of the Consumer %s, which it does not hold from LSN %d to LSN %d", j, op.ID, what, eventTagOf(env.Streams, ev.id), cc.consumerName(ev.consumer), lo, hi)
				}
				delete(seen, ev)
			}
			for _, ev := range slices.SortedFunc(maps.Keys(seen), compareCEvents) {
				env.Findings.AddViolation("TX-2", "statement %d of operation %d reads the events that %s after the load, and returns the event %s of the Consumer %s, which no committed entry put there", j, op.ID, what, eventTagOf(env.Streams, ev.id), cc.consumerName(ev.consumer))
			}
		}
	}
}

// readConsumerEvents returns the number of the rows of each event of the
// Consumers that the result res of a read of the DLQ of the Consumer name
// holds. ids holds the ID of each Consumer by its name.
func readConsumerEvents(res history.StepResult, name string, consumerIDs map[string]ids.ObjectID) (map[cevent]int, error) {
	idCol := slices.IndexFunc(res.Columns, func(c history.Column) bool { return c.Name == "_event_id" })
	if idCol < 0 {
		return nil, fmt.Errorf("the result has no column of the event ID")
	}
	out := map[cevent]int{}
	for _, row := range res.Rows {
		v := row[idCol]
		if v.UUID == nil {
			return nil, fmt.Errorf("a value of the kind %s in place of the UUID of an event", sqlmodel.KindOf(v))
		}
		id, err := uuidvalue.Parse(*v.UUID)
		if err != nil {
			return nil, err
		}
		cid, ok := consumerIDs[name]
		if !ok {
			return nil, fmt.Errorf("the Consumer %s has no committed definition", name)
		}
		out[cevent{consumer: cid, id: id}]++
	}
	return out, nil
}
