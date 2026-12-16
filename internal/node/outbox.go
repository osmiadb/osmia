package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/testports"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// The leader of each Data Shard sends the events of EMIT ASYNC INTO that the
// outbox of the shard holds to their receivers, as the package
// documentation of commitrequest says of the operations: an OutboxDeliver
// on the shard of the receiver stores a group of events at a time T3 after
// their commit time T1, an OutboxAck on the sender removes them at a time T4
// after T3, an OutboxRetireDedup on the receiver retires their records at a
// time at or after T4, and an OutboxClearPendingRetire on the sender forgets
// them. Two tasks of the executor of the node do it:
//
//   - The delivery (Autonomous) goes over the groups of each Data Shard, in
//     the order of the keys of the groups by their receiver, one group in a
//     step: it reads the first events of the group, at most
//     maxOutboxBatchEvents events and maxOutboxBatchBytes bytes, stores them
//     on the shard of their receiver, and removes the decided ones from the
//     outbox. Then it goes on with the next group, so a group with many
//     events takes no more turns than the others. When a pass over the
//     shards moved events, another pass follows at once. A delivery whose
//     target the catalog of the receiver no longer has, at the catalog
//     version of the events or later, discards the events of the group
//     with OutboxDiscard, and logs outbox_event_discarded once for the
//     target on the shard.
//   - The upkeep (Maintenance) retires the records of the stored events that
//     each shard keeps after an OutboxAck, an OutboxDiscard, or an
//     OutboxDrop, one key of them in a step, in OutboxRetireDedups of at
//     most commitrequest.MaxOutboxEvents events each and then an
//     OutboxClearPendingRetire. It also sends an OutboxSweep to each shard
//     that holds the counts of the hours of the payloads or the records of
//     the retired events, once each hour of the leader time, until the
//     sweep leaves no more. A pass of the upkeep that leaves such a shard
//     runs again at the next hour on the clock of the node. The keys of
//     the events to retire survive a restart, so the upkeep of the next
//     leader finishes what the last one left.
//
// Neither task holds the events in memory between steps. The delivery
// keeps, for each shard, the key of the group after which its pass goes on,
// and the state of at most maxOutboxActiveGroupsPerShard groups whose last
// try waits: the time of the next try, with a backoff that doubles from
// outboxRetryMin up to outboxRetryMax on the clock of the node, the reason
// of the error of the last try, which system.outbox shows, and whether the
// group waits for a wake. A group without a state is due at once. The pass
// drops the state of a group that the shard no longer has, or whose sender
// is fenced.
//
// A group does not block the other groups. The delivery skips a group whose
// sender is fenced, and a group whose last try waits. A delivery that the
// Adjudicator of the receiver holds back, because PAUSE OUTBOX paused the
// delivery or because the receiver is fenced, makes the group wait for a
// wake; a full target, a quota, an unavailable leader, a full disk, or
// another error of the DB makes it wait for its backoff. The node wakes
// the delivery when a commit adds an event to an outbox, when an entry
// changes the catalog of a Data Shard (a RESUME OUTBOX, a change of the
// limits of a target, or its drop), when an unfence commits, when a term of
// a shard starts, and when a snapshot installs. A wake that can leave room
// in a target, such as a settlement of an event, a TRUNCATE, or a PURGE
// TENANT, also ends the backoffs, while some group waits.
//
// Each send of a group runs between begin and end of the outboxSendGate of
// the node, and reads the events of the group after begin: an operation
// that stops the sends of its sender or of its receiver then sees no send
// of an event that it removes. A group whose sender or receiver a stop
// holds waits for a wake, and the release of the last stop of a sender or
// a receiver wakes the delivery. When the generation of the gate changes,
// the delivery goes on over each shard from its first group.
//
// A try of a group reads the generations of the waits and of the backoffs
// before it starts, and the wait that it records ends at a wake after that
// read: a wake during the try, such as a RESUME OUTBOX or an unfence that
// commits while the receiver holds the events back, makes the group due at
// the next pass.

// The bounds of the delivery of the events of EMIT ASYNC INTO.
const (
	// maxOutboxActiveGroupsPerShard is the most groups of one shard whose
	// state the delivery keeps.
	maxOutboxActiveGroupsPerShard = 4096
	// maxOutboxBatchEvents and maxOutboxBatchBytes are the most events and
	// bytes of events of one OutboxDeliver. A first event of more bytes
	// goes alone.
	maxOutboxBatchEvents = commitrequest.MaxOutboxEvents
	maxOutboxBatchBytes  = 4 << 20
	// maxOutboxScanGroups is the most keys of groups that one step of the
	// delivery reads.
	maxOutboxScanGroups = 64
	// outboxRetryMin and outboxRetryMax bound the backoff of a group whose
	// last try waits.
	outboxRetryMin = 10 * time.Millisecond
	outboxRetryMax = time.Second
	// targetDroppedCause is the cause of the events whose target was
	// dropped, as the metrics and the logs record it.
	targetDroppedCause = "target_dropped"
)

// sceneOutboxUpkeepQuiet is the scene of a pass of the upkeep that leaves
// no work before a later time of the clock, which a test waits for after
// it moves the clock.
var sceneOutboxUpkeepQuiet = testports.OutboxUpkeepQuiet.Name()

// faultOutboxAckHold is the disk fault of the test-only build that holds a
// send after the receiver stored its events and before the sender removes
// them, so that a test ends the process between the two commits.
var faultOutboxAckHold = testports.OutboxAckHold.Name()

// outboxEngine runs the delivery and the upkeep of the outboxes of the Data
// Shards of a node, as the package documentation says.
type outboxEngine struct {
	n *Node
	t outboxTransport

	deliverTask, upkeepTask atomic.Pointer[background.Task]
	// wakes counts the wakes of the delivery, and upkeepWakes those of the
	// upkeep. held is the generation of the waits for a wake, and retries
	// the generation of the backoffs: a wake that ends them moves it. active
	// is true while a pass can find a group.
	wakes, upkeepWakes atomic.Uint64
	held, retries      atomic.Uint64
	active             atomic.Bool

	// mu guards senders, which the steps, the ends of the terms, and the
	// system view use.
	mu      sync.Mutex
	senders map[string]*outboxSender

	// The fields after it are the pass of the delivery, which only its
	// steps use: whether a pass is in progress, the index of its shard,
	// the wakes at its start, its number, whether it moved an event or
	// found a group, the generation of the gate of the pass, and whether a
	// shard failed.
	inPass          bool
	shard           int
	seen, pass      uint64
	progress, found bool
	gateGen         uint64
	retryAll        bool

	// The fields after it are the pass of the upkeep, which only its steps
	// use: whether a pass is in progress, the index of its shard, the wakes
	// at its start, whether a request failed, whether it retired records
	// onto a shard, and the earliest next hour of a shard that needs a
	// sweep.
	upInPass  bool
	upShard   int
	upSeen    uint64
	upRetry   bool
	upRetired bool
	upDue     time.Time
}

// outboxSender is what the delivery keeps of one shard: the key of the
// group after which its pass goes on, or nil at the first group; the state
// of the groups whose last try waits; the targets that it logged as
// dropped, with the pass that last saw them; and for the upkeep, the key of
// the events to retire after which its pass goes on, and the hour of the
// leader time of the last sweep.
type outboxSender struct {
	cursor       []byte
	groups       map[keyspace.OutboxGroup]*outboxGroupState
	logged       map[uint64]uint64
	retireCursor []byte
	swept        bool
	sweptHour    uint64
}

// outboxGroupState is the state of a group whose last try waits: until
// retryAt, with the backoff of its next wait, or, when heldGen is the
// generation of the waits for a wake, until such a wake; the reason of the
// error of the last try, or ""; and the pass that last saw it.
type outboxGroupState struct {
	retryAt  time.Time
	retryGen uint64
	backoff  time.Duration
	held     bool
	heldGen  uint64
	reason   string
	pass     uint64
}

func newOutboxEngine(n *Node) *outboxEngine {
	return &outboxEngine{n: n, t: localOutboxTransport{n: n}, senders: map[string]*outboxSender{}}
}

// register registers the delivery and the upkeep, and runs a pass of each.
func (e *outboxEngine) register() {
	ex := e.n.o.Executor
	e.deliverTask.Store(ex.Register("outbox delivery", background.Autonomous, e.deliverStep, e.n.stopOnFailure))
	e.upkeepTask.Store(ex.Register("outbox upkeep", background.Maintenance, e.upkeepStep, e.n.stopOnFailure))
	e.wakeRetry()
}

// close closes the tasks, when they registered.
func (e *outboxEngine) close() error {
	var err error
	if t := e.deliverTask.Load(); t != nil {
		err = closeTask("outbox delivery", t)
	}
	if t := e.upkeepTask.Load(); t != nil {
		err = errors.Join(err, closeTask("outbox upkeep", t))
	}
	return err
}

// wake makes the delivery run a pass, and another pass after a pass in
// progress, and ends the waits of the groups for a wake. It does not wait.
func (e *outboxEngine) wake() {
	e.held.Add(1)
	e.wakes.Add(1)
	if t := e.deliverTask.Load(); t != nil {
		t.Wake()
	}
}

// wakeRetry wakes the delivery, and ends the backoffs of the groups too.
func (e *outboxEngine) wakeRetry() {
	e.retries.Add(1)
	e.wake()
	e.wakeUpkeep()
}

// wakeRoom wakes the delivery and ends the backoffs, as wakeRetry does,
// while a pass can find a group: a commit that can leave room in a target
// calls it.
func (e *outboxEngine) wakeRoom() {
	if e.active.Load() {
		e.wakeRetry()
	}
}

// wakeEmit wakes the delivery after a commit added events to an outbox.
func (e *outboxEngine) wakeEmit() {
	e.active.Store(true)
	e.wake()
}

// wakeUpkeep makes the upkeep run a pass. It does not wait.
func (e *outboxEngine) wakeUpkeep() {
	e.upkeepWakes.Add(1)
	if t := e.upkeepTask.Load(); t != nil {
		t.Wake()
	}
}

// reset drops what the delivery keeps of the shard sh, whose state changed
// under it: a term of sh started or ended, or sh installed a snapshot.
func (e *outboxEngine) reset(sh *shardUnit) {
	e.mu.Lock()
	delete(e.senders, sh.id)
	e.mu.Unlock()
}

// sender returns what the delivery keeps of the shard sh. The caller holds
// mu.
func (e *outboxEngine) sender(sh *shardUnit) *outboxSender {
	s, ok := e.senders[sh.id]
	if !ok {
		s = &outboxSender{groups: map[keyspace.OutboxGroup]*outboxGroupState{}, logged: map[uint64]uint64{}}
		e.senders[sh.id] = s
	}
	return s
}

// lastError returns the reason of the error of the last try of the group g
// of the shard shardID, when its last try waits for an error.
func (e *outboxEngine) lastError(shardID string, g keyspace.OutboxGroup) (string, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	s, ok := e.senders[shardID]
	if !ok {
		return "", false
	}
	st, ok := s.groups[g]
	if !ok || st.reason == "" {
		return "", false
	}
	return st.reason, true
}

// deliverStep is the step of the delivery. It works on one shard of the
// pass: it sends one group, or reads the next keys of the groups of the
// shard. After the last shard, the task has work at once when the pass
// moved an event or a wake came during it, and otherwise at the earliest
// end of a backoff, a time on the clock of the node.
func (e *outboxEngine) deliverStep(ctx context.Context) (background.Next, error) {
	n := e.n
	if !e.inPass {
		e.inPass, e.shard, e.progress, e.found, e.retryAll = true, 0, false, false, false
		e.seen = e.wakes.Load()
		e.pass++
	}
	if g := n.outboxGate.generation(); g != e.gateGen {
		e.gateGen = g
		e.mu.Lock()
		for _, s := range e.senders {
			s.cursor = nil
		}
		e.mu.Unlock()
	}
	sh := n.dataShards[e.shard]
	done, err := e.deliverOn(ctx, sh)
	if err != nil {
		if ctx.Err() != nil {
			return background.Next{}, ctx.Err()
		}
		if _, ok := errors.AsType[*dberr.Error](err); !ok {
			return background.Next{}, fmt.Errorf("send the events of EMIT ASYNC INTO of shard %q: %w", sh.id, err)
		}
		e.retryAll = true
		e.mu.Lock()
		e.sender(sh).cursor = nil
		e.mu.Unlock()
		done = true
	} else if done {
		e.finishShard(sh)
	}
	if !done {
		return background.Next{More: true}, nil
	}
	if e.shard++; e.shard < len(n.dataShards) {
		return background.Next{More: true}, nil
	}
	e.inPass = false
	if !e.found {
		e.active.Store(false)
	}
	if e.progress || e.wakes.Load() != e.seen {
		return background.Next{More: true}, nil
	}
	return background.Next{At: e.nextTry()}, nil
}

// finishShard ends the pass on the shard sh: the next pass starts at its
// first group, and the groups and the dropped targets that the pass did
// not see are gone.
func (e *outboxEngine) finishShard(sh *shardUnit) {
	e.mu.Lock()
	defer e.mu.Unlock()
	s := e.sender(sh)
	s.cursor = nil
	for g, st := range s.groups {
		if st.pass != e.pass {
			delete(s.groups, g)
		}
	}
	for target, pass := range s.logged {
		if pass != e.pass {
			delete(s.logged, target)
		}
	}
}

// nextTry returns the earliest time at which a group waits for no wake and
// its backoff ends, or the zero time when no group waits for a time. The
// time is always after now. After a pass in which a shard failed, it is
// outboxRetryMax later at most, and a backoff that ended does not count: the
// pass did not reach its group. Without a failed shard, a backoff that ended
// during the pass makes the time outboxRetryMin later.
func (e *outboxEngine) nextTry() time.Time {
	now := e.n.o.Clock.Now()
	var next time.Time
	if e.retryAll {
		next = now.Add(outboxRetryMax)
	}
	held, retries := e.held.Load(), e.retries.Load()
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, s := range e.senders {
		for _, st := range s.groups {
			if (st.held && st.heldGen == held) || st.retryGen != retries || st.retryAt.IsZero() {
				continue
			}
			at := st.retryAt
			if !at.After(now) {
				if e.retryAll {
					continue
				}
				at = now.Add(outboxRetryMin)
			}
			if next.IsZero() || at.Before(next) {
				next = at
			}
		}
	}
	return next
}

// deliverOn reads the next keys of the groups of sh after the key at which
// the pass left it, and sends the first group that is due. done is true
// when the pass reached the end of the groups of sh, or the node does not
// lead sh.
func (e *outboxEngine) deliverOn(ctx context.Context, sh *shardUnit) (done bool, err error) {
	adj := sh.adj.Load()
	if adj == nil {
		return true, nil
	}
	if err := waitShardApplied(ctx, sh); err != nil {
		return false, err
	}
	e.mu.Lock()
	from := e.sender(sh).cursor
	e.mu.Unlock()
	span := keyspace.OutboxDestIndexAllSpan()
	if from != nil {
		span.Start = append(bytes.Clone(from), 0)
	}
	v, err := sh.machine.Views().View()
	if err != nil {
		return false, dberr.New(reasons.LeaderUnavailable, "the state machine stopped, so the server sends no event of EMIT ASYNC INTO")
	}
	var index [][]byte
	scanErr := v.Scan(span.Start, span.End, func(key, _ []byte) error {
		index = append(index, bytes.Clone(key))
		if len(index) == maxOutboxScanGroups {
			return errEnough
		}
		return nil
	})
	if errors.Is(scanErr, errEnough) {
		scanErr = nil
	}
	if err := errors.Join(scanErr, v.Close()); err != nil {
		return false, err
	}
	now := e.n.o.Clock.Now()
	for _, key := range index {
		k, err := keyspace.DecodeOutboxShardMetaKey(key)
		if err != nil {
			return false, err
		}
		e.found = true
		e.active.Store(true)
		due := e.due(sh, k.Group, now)
		e.mu.Lock()
		e.sender(sh).cursor = key
		e.mu.Unlock()
		if !due {
			continue
		}
		if src := k.Group.Src; src.HasTenant() {
			if _, fenced := adj.TenantFence(src); fenced {
				// The UNFENCE TENANT wakes the delivery, so the group needs
				// no wait, and the error of its last try is not why it waits.
				e.forget(sh, k.Group)
				continue
			}
		}
		return false, e.send(ctx, sh, k.Group)
	}
	return len(index) < maxOutboxScanGroups, nil
}

// outboxGens is the generation of the waits for a wake and the generation
// of the backoffs at the start of a try of a group.
type outboxGens struct{ held, retries uint64 }

// gens returns the current generations. A try reads them before it starts,
// so that a wake during the try ends the wait that the try records.
func (e *outboxEngine) gens() outboxGens {
	return outboxGens{held: e.held.Load(), retries: e.retries.Load()}
}

// due reports whether the group g of sh is due at now: it has no state, or
// its last try waits neither for a wake nor for a time after now. It marks
// the state as seen by the pass.
func (e *outboxEngine) due(sh *shardUnit, g keyspace.OutboxGroup, now time.Time) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	st, ok := e.sender(sh).groups[g]
	if !ok {
		return true
	}
	st.pass = e.pass
	if st.held && st.heldGen == e.held.Load() {
		return false
	}
	return st.retryGen != e.retries.Load() || !now.Before(st.retryAt)
}

// waited records that the last try of the group g of sh, which started at
// the generations gens, waits: for a wake after the start of the try when
// hold is true, and for its backoff otherwise, for the reason reason of its
// error, or for none with "". A shard that keeps the state of
// maxOutboxActiveGroupsPerShard groups keeps no other: its next pass then
// comes outboxRetryMax later at most.
func (e *outboxEngine) waited(sh *shardUnit, g keyspace.OutboxGroup, gens outboxGens, hold bool, reason string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	s := e.sender(sh)
	st, ok := s.groups[g]
	if !ok {
		if len(s.groups) >= maxOutboxActiveGroupsPerShard {
			e.retryAll = true
			return
		}
		st = &outboxGroupState{}
		s.groups[g] = st
	}
	st.pass = e.pass
	st.reason = reason
	if hold {
		st.held, st.heldGen = true, gens.held
		return
	}
	st.held = false
	if st.retryGen != gens.retries || st.backoff == 0 {
		st.backoff = outboxRetryMin
	} else {
		st.backoff = min(2*st.backoff, outboxRetryMax)
	}
	st.retryGen = gens.retries
	st.retryAt = e.n.o.Clock.Now().Add(st.backoff)
}

// forget drops the state of the group g of sh, which then is due at once and
// has no error of a last try.
func (e *outboxEngine) forget(sh *shardUnit, g keyspace.OutboxGroup) {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.sender(sh).groups, g)
}

// outboxBatch is the first events of a group, as a send reads them: the
// group, the entries and the events in the order of the group, the latest
// catalog version that built one of them, and the time after the latest
// commit time of one of them.
type outboxBatch struct {
	meta    keyspace.OutboxGroupMeta
	entries []keyspace.OutboxEntry
	events  []commitrequest.OutboxDeliverEvent
	catalog logentry.LSN
	after   time.Time
}

// readOutboxBatch reads the first events of the group g in the state v, at
// most maxOutboxBatchEvents events and maxOutboxBatchBytes bytes, and at
// least one. found is false when v has no such group.
func readOutboxBatch(v *statemachine.View, g keyspace.OutboxGroup) (b outboxBatch, found bool, err error) {
	key, err := keyspace.OutboxGroupKey(g)
	if err != nil {
		return b, false, err
	}
	raw, found, err := v.Get(key)
	if err != nil || !found {
		return b, false, err
	}
	if b.meta, err = keyspace.DecodeOutboxGroupMeta(raw); err != nil {
		return b, false, err
	}
	span, err := keyspace.OutboxEntrySpan(g)
	if err != nil {
		return b, false, err
	}
	var positions []keyspace.OutboxPos
	var size uint64
	err = v.Scan(span.Start, span.End, func(key, value []byte) error {
		k, err := keyspace.DecodeOutboxMetaKey(key)
		if err != nil {
			return err
		}
		ent, err := keyspace.DecodeOutboxEntry(value)
		if err != nil {
			return err
		}
		if len(b.entries) > 0 && size+uint64(ent.RetainedSize) > maxOutboxBatchBytes {
			return errEnough
		}
		size += uint64(ent.RetainedSize)
		positions = append(positions, k.Pos)
		b.entries = append(b.entries, ent)
		if len(b.entries) == maxOutboxBatchEvents {
			return errEnough
		}
		return nil
	})
	if err != nil && !errors.Is(err, errEnough) {
		return b, false, err
	}
	if len(b.entries) == 0 {
		return b, false, fmt.Errorf("a group of the outbox with %d events has no key of an event", b.meta.PendingCount)
	}
	var latest int64
	for i, ent := range b.entries {
		pkey, err := keyspace.OutboxPayloadKey(ent.EmitHour, g, positions[i])
		if err != nil {
			return b, false, err
		}
		raw, found, err := v.Get(pkey)
		if err != nil {
			return b, false, err
		}
		if !found {
			return b, false, fmt.Errorf("the outbox holds an event of EMIT ASYNC INTO without its payload")
		}
		p, err := keyspace.DecodeOutboxPayload(raw)
		if err != nil {
			return b, false, err
		}
		if p.EventID != ent.EventID || p.EmittedAtMicros != ent.EmittedAtMicros {
			return b, false, fmt.Errorf("the payload of an event of EMIT ASYNC INTO has another event ID or commit time than its key in the order of its group")
		}
		ev := logentry.StreamEvent{
			EventID: p.EventID, EmittedAt: p.EmittedAtMicros,
			HasOrderingKey: p.HasOrderingKey, OrderingKey: p.OrderingKey,
			Payload: p.Columns, CausedBy: p.CausedBy,
		}
		if id, ok := g.Dst.ID(); ok {
			ev.HasTenant, ev.TenantTypeID, ev.Tenant = true, g.Dst.TypeID(), id
		}
		for _, h := range p.Headers {
			ev.Headers = append(ev.Headers, logentry.StreamHeader{Name: h.Name, Value: h.Value})
		}
		b.events = append(b.events, commitrequest.OutboxDeliverEvent{Pos: positions[i], OriginShardID: p.OriginShardID, Event: ev})
		b.catalog = max(b.catalog, logentry.LSN(p.CatalogVersion))
		latest = max(latest, p.EmittedAtMicros)
	}
	b.after = time.UnixMicro(latest + 1)
	return b, true, nil
}

// send sends the first events of the group g of sh to its receiver, and
// removes the events that the receiver decided from the outbox. A send
// that waits records why; it fails only for an error that is not an error
// of the DB, or the end of ctx. A group whose sender or receiver the
// outboxSendGate stops waits for a wake, which the release of the stop
// gives.
func (e *outboxEngine) send(ctx context.Context, sh *shardUnit, g keyspace.OutboxGroup) error {
	gens := e.gens()
	end, ok := e.n.outboxGate.begin(g)
	if !ok {
		e.waited(sh, g, gens, true, "")
		return nil
	}
	defer end()
	if err := waitShardApplied(ctx, sh); err != nil {
		return e.failed(ctx, sh, g, gens, err)
	}
	v, err := sh.machine.Views().View()
	if err != nil {
		return e.failed(ctx, sh, g, gens, dberr.New(reasons.LeaderUnavailable, "the state machine stopped, so the server sends no event of EMIT ASYNC INTO"))
	}
	b, found, err := readOutboxBatch(v, g)
	if err = errors.Join(err, v.Close()); err != nil || !found {
		return err
	}
	if defectOn(defectReordersGroupEvents) {
		reverseBatch(&b)
	}
	if defectOn(defectSkipsHLCAdvance) {
		b.after = time.Time{}
	}
	name := b.meta.TargetSchema + "." + b.meta.TargetName
	rcpt, err := e.t.deliver(ctx, outboxSend{group: g, kind: b.meta.TargetKind, name: name, catalog: b.catalog, after: b.after, events: b.events})
	if err != nil {
		return e.failed(ctx, sh, g, gens, err)
	}
	if rcpt.dropped {
		return e.discard(ctx, sh, g, gens, b.meta)
	}
	acks := make([]commitrequest.OutboxAckEvent, 0, len(rcpt.outcomes))
	var t3 time.Time
outcomes:
	for i, o := range rcpt.outcomes {
		stored := true
		switch o.Kind {
		case commitrequest.OutboxStored:
			t3 = laterOf(t3, rcpt.commitTime)
		case commitrequest.OutboxDuplicate:
			t3 = laterOf(t3, o.CommittedAt)
		case commitrequest.OutboxCutoffDropped:
			stored = false
		case commitrequest.OutboxDeferredAfterPrefix:
			break outcomes
		}
		acks = append(acks, commitrequest.OutboxAckEvent{Pos: b.events[i].Pos, EmitHour: b.entries[i].EmitHour, EventID: b.entries[i].EventID, Stored: stored})
	}
	if len(acks) == 0 {
		// PAUSE OUTBOX holds the delivery back: the group waits for the
		// wake of a RESUME OUTBOX.
		e.waited(sh, g, gens, true, "")
		return nil
	}
	after := time.Time{}
	if !t3.IsZero() {
		after = t3.Add(time.Microsecond)
	}
	testport.Stall(testport.Disk, faultOutboxAckHold)
	_, err = commitOutbox(ctx, sh, after, func(*catalogView) (commitrequest.StreamOp, bool, error) {
		return commitrequest.OutboxAck{Group: g, Events: acks}, true, nil
	})
	if err != nil {
		return e.failed(ctx, sh, g, gens, err)
	}
	e.progress = true
	e.forget(sh, g)
	e.wakeUpkeep()
	return nil
}

// laterOf returns the later of a and b.
func laterOf(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

// failed records that the send of the group g of sh, which started at the
// generations gens, failed with err, when err is an error of the DB, and
// returns nil. A receiver that is fenced
// makes the group wait for a wake, and any other error for its backoff. It
// returns err when it is the end of ctx or no error of the DB.
func (e *outboxEngine) failed(ctx context.Context, sh *shardUnit, g keyspace.OutboxGroup, gens outboxGens, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		return err
	}
	reason := de.Reason()
	e.waited(sh, g, gens, reason == reasons.TenantFenced, reason.Reason())
	return nil
}

// discard discards the events at the head of the group g of sh, whose
// target meta names and the catalog no longer has, and logs
// outbox_event_discarded once for the target on sh. The send of the group
// started at the generations gens.
func (e *outboxEngine) discard(ctx context.Context, sh *shardUnit, g keyspace.OutboxGroup, gens outboxGens, meta keyspace.OutboxGroupMeta) error {
	ans, err := commitOutbox(ctx, sh, time.Time{}, func(*catalogView) (commitrequest.StreamOp, bool, error) {
		return commitrequest.OutboxDiscard{Group: g, Cause: targetDroppedCause, Max: commitrequest.MaxOutboxDiscardEvents}, true, nil
	})
	if err != nil {
		return e.failed(ctx, sh, g, gens, err)
	}
	e.progress = true
	e.forget(sh, g)
	e.wakeUpkeep()
	e.mu.Lock()
	s := e.sender(sh)
	_, logged := s.logged[g.Target]
	s.logged[g.Target] = e.pass
	e.mu.Unlock()
	if logged || ans.OutboxDiscarded == 0 || e.n.o.Logger == nil {
		return nil
	}
	kind := "STREAM"
	if meta.TargetKind == keyspace.OutboxTargetQueue {
		kind = "QUEUE"
	}
	//msgcheck:allow the namespace and the name of an object are allowed in a log
	e.n.o.Logger.Log(ctx, events.OutboxEventDiscarded(sh.id, kind, meta.TargetSchema, meta.TargetName, targetDroppedCause))
	return nil
}

// upkeepStep is the step of the upkeep. It works on one shard of the pass:
// it retires the records of one key of events to retire, or sends one
// OutboxSweep. After the last shard, the task has work at once when a wake
// came during the pass or the pass retired records, outboxRetryMax later
// when a request of the pass failed, and at the next hour on the clock of
// the node when a shard holds what a later sweep removes. The pass after a
// retirement sees the records that it moved onto a shard that the pass had
// left, and gives that shard its next hour.
func (e *outboxEngine) upkeepStep(ctx context.Context) (background.Next, error) {
	n := e.n
	if !e.upInPass {
		e.upInPass, e.upShard, e.upRetry, e.upRetired, e.upDue = true, 0, false, false, time.Time{}
		e.upSeen = e.upkeepWakes.Load()
	}
	sh := n.dataShards[e.upShard]
	done, err := e.upkeepOn(ctx, sh)
	if err != nil {
		if ctx.Err() != nil {
			return background.Next{}, ctx.Err()
		}
		if _, ok := errors.AsType[*dberr.Error](err); !ok {
			return background.Next{}, fmt.Errorf("retire the records of the events of EMIT ASYNC INTO of shard %q: %w", sh.id, err)
		}
		e.upRetry = true
		done = true
	}
	if !done {
		return background.Next{More: true}, nil
	}
	e.mu.Lock()
	e.sender(sh).retireCursor = nil
	e.mu.Unlock()
	if e.upShard++; e.upShard < len(n.dataShards) {
		return background.Next{More: true}, nil
	}
	e.upInPass = false
	if e.upRetired || e.upkeepWakes.Load() != e.upSeen {
		return background.Next{More: true}, nil
	}
	now := n.o.Clock.Now()
	next := e.upDue
	if e.upRetry {
		if retry := now.Add(outboxRetryMax); next.IsZero() || retry.Before(next) {
			next = retry
		}
	} else if next.IsZero() || next.After(now) {
		testport.Scene(sceneOutboxUpkeepQuiet)
	}
	return background.Next{At: next}, nil
}

// upkeepOn retires the records of the next key of events to retire of sh
// after the key at which the pass left it, or, when sh has none left, sends
// an OutboxSweep to sh when sh holds what one removes and the hour of the
// leader time came since the last sweep of sh. done is true when sh has
// no work left for the pass, or the node does not lead sh.
func (e *outboxEngine) upkeepOn(ctx context.Context, sh *shardUnit) (done bool, err error) {
	adj := sh.adj.Load()
	if adj == nil {
		return true, nil
	}
	if err := waitShardApplied(ctx, sh); err != nil {
		return false, err
	}
	e.mu.Lock()
	from := e.sender(sh).retireCursor
	e.mu.Unlock()
	span := keyspace.OutboxPendingRetireSpan()
	if from != nil {
		span.Start = append(bytes.Clone(from), 0)
	}
	v, err := sh.machine.Views().View()
	if err != nil {
		return false, dberr.New(reasons.LeaderUnavailable, "the state machine stopped, so the server retires no record of an event of EMIT ASYNC INTO")
	}
	key, value, found, err := firstKey(v, span)
	var sweep bool
	if err == nil && !found {
		sweep, err = needsSweep(v)
	}
	if err = errors.Join(err, v.Close()); err != nil {
		return false, err
	}
	if found {
		e.mu.Lock()
		e.sender(sh).retireCursor = key
		e.mu.Unlock()
		if err := e.retire(ctx, sh, key, value); err != nil {
			if _, ok := errors.AsType[*dberr.Error](err); !ok || ctx.Err() != nil {
				return false, err
			}
			e.upRetry = true
		} else {
			e.upRetired = true
		}
		return false, nil
	}
	if !sweep {
		return true, nil
	}
	hour, _ := keyspace.OutboxHour(adj.LeaderTime().UnixMicro())
	if hour < math.MaxInt64/keyspace.MicrosPerHour {
		if next := time.UnixMicro(int64(hour+1) * keyspace.MicrosPerHour); e.upDue.IsZero() || next.Before(e.upDue) {
			e.upDue = next
		}
	}
	e.mu.Lock()
	s := e.sender(sh)
	swept := s.swept && s.sweptHour >= hour
	e.mu.Unlock()
	if swept {
		return true, nil
	}
	ans, err := commitOutbox(ctx, sh, time.Time{}, func(*catalogView) (commitrequest.StreamOp, bool, error) {
		return commitrequest.OutboxSweep{}, true, nil
	})
	if err != nil {
		return false, err
	}
	if ans.More {
		return false, nil
	}
	e.mu.Lock()
	s = e.sender(sh)
	s.swept, s.sweptHour = true, hour
	e.mu.Unlock()
	return true, nil
}

// needsSweep reports whether the state v holds what an OutboxSweep removes
// at a later hour: the count of the live events of an hour, or a record of
// a retired event.
func needsSweep(v *statemachine.View) (bool, error) {
	_, _, found, err := firstKey(v, keyspace.OutboxHourRefSpan())
	if err != nil || found {
		return found, err
	}
	_, _, found, err = firstKey(v, keyspace.Span{Start: keys.RetiredDedup.Tag(), End: keys.RetiredDedup.End()})
	return found, err
}

// retire retires the records of the events of the key of events to retire
// key of sh, whose value is value, on the shard of their receiver, at a
// time at or after the removal of the events from the outbox, in requests
// of at most commitrequest.MaxOutboxEvents events each, and then deletes
// the key.
func (e *outboxEngine) retire(ctx context.Context, sh *shardUnit, key, value []byte) error {
	k, err := keyspace.DecodeOutboxShardMetaKey(key)
	if err != nil {
		return err
	}
	if k.Kind != keyspace.OutboxPendingRetire {
		return fmt.Errorf("a key of the events to retire of the outbox has the kind %#02x", byte(k.Kind))
	}
	r, err := keyspace.DecodeOutboxRetire(value)
	if err != nil {
		return err
	}
	after := time.UnixMicro(r.AckTimeMicros)
	for ids := range slices.Chunk(r.EventIDs, commitrequest.MaxOutboxEvents) {
		if err := e.t.retire(ctx, k.Group.Dst, ids, after); err != nil {
			return err
		}
	}
	_, err = commitOutbox(ctx, sh, time.Time{}, func(*catalogView) (commitrequest.StreamOp, bool, error) {
		return commitrequest.OutboxClearPendingRetire{Dst: k.Group.Dst, AckLSN: k.AckLSN}, true, nil
	})
	return err
}
