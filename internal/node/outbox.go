package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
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
// them. Tasks of the executor of the node do it:
//
//   - The delivery of each Data Shard (Autonomous, "outbox delivery " and
//     the ID of the shard) goes over the groups of the shard, in the order
//     of the keys of the groups by their receiver, one group in a step: it
//     reads the first events of the group, at most maxOutboxBatchEvents
//     events and maxOutboxBatchBytes bytes, stores them on the shard of
//     their receiver, and removes the decided ones from the outbox. Then it
//     goes on with the next group, so a group with many events takes no
//     more turns than the others. When a pass over the shard moved events,
//     another pass follows at once. The deliveries of the shards run at the
//     same time in the free mode of the executor. A group is in the outbox
//     of one shard, and the steps of one task never overlap; the
//     outboxSendGate also refuses a send of a group whose send is in
//     flight, so no two sends of one group overlap. A delivery whose target
//     the catalog of the receiver no longer has, at the catalog version of
//     the events or later, discards the events of the group with
//     OutboxDiscard, and logs outbox_event_discarded once for the target on
//     the shard.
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
// Neither task holds the events in memory between steps. The delivery of a
// shard keeps the key of the group after which its pass goes on, and the
// state of at most maxOutboxActiveGroupsPerShard groups whose last try
// waits: the time of the next try, with a backoff that doubles from
// outboxRetryMin up to outboxRetryMax on the clock of the node, the reason
// of the error of the last try, which system.outbox shows, and whether the
// group waits for a wake. A group without a state is due at once. The pass
// drops the state of a group that the shard no longer has, or whose sender
// is fenced.
//
// A group whose last try waits while the shard keeps the state of
// maxOutboxActiveGroupsPerShard others gets no state of its own. Its wait
// goes into a summary of bounded size, which only decides whether a group
// without a state is due: one wait for a wake of the groups that PAUSE
// OUTBOX holds, the waits for a wake of the fenced receivers, at most
// maxOutboxActiveGroupsPerShard of them, one backoff for each Data Shard of
// a receiver that is unavailable or whose disk is full, and
// outboxRoomBuckets backoffs by a hash of the receiver and the target for
// the other errors and for the stops of the outboxSendGate. The summary
// keeps no reason, so system.outbox shows no error for such a group, and
// never the error of another group. A group without a state can wait for
// the backoff of a summary that another group started, at most
// outboxRetryMax. A backoff of the summary that a try of the pass started
// holds back no other group of the pass, so each group that shares it is
// tried once in each of its backoffs, and none waits for ever behind the
// others. A backoff for a Data Shard of a receiver ends at a wake of that
// shard, not at a commit that leaves room. A pass forgets a backoff of the
// summary that ended before the pass started and that no try of the pass
// started again, because each group that it held back was due in the pass.
// The shard forgets the summary when it keeps the state of fewer groups,
// and then runs another pass at once, which tries each group that the
// summary held back or gives it a state of its own.
//
// A group does not block the other groups. The delivery skips a group whose
// sender is fenced, and a group whose last try waits. A delivery that the
// Adjudicator of the receiver holds back, because PAUSE OUTBOX paused the
// delivery or because the receiver is fenced, makes the group wait for a
// wake; a full target, a quota, an unavailable leader, a full disk, or
// another error of the DB makes it wait for its backoff. The node wakes
// the delivery of a shard when a commit adds an event to its outbox, and
// of each shard when an entry changes the catalog of a Data Shard (a
// RESUME OUTBOX, a change of the limits of a target, or its drop), when an
// unfence commits, and when a term of a shard starts or a shard installs a
// snapshot. A term that starts and an install end the backoffs of the
// groups of the shard and of the groups whose receiver the shard holds, as
// a disk that has room again does.
//
// A commit that can leave room in a target ends the backoffs of the groups
// that wait for that room alone, and wakes only the deliveries that have
// such a group: a settlement of an event of a Queue and a TRUNCATE or a
// PURGE TENANT of a Stream or a Queue, for the target and the receiver; an
// expiry of the events of a Stream, for the target and each receiver of
// the shard. A settlement of an event of a Stream leaves no room, because
// the events of a Stream stay after their Consumers settle them, so it
// wakes nothing. The backoffs and the deliveries go by outboxRoomBuckets
// buckets of a hash: a commit in one bucket can end the backoff of a group
// of another target that shares it, which only tries the group sooner.
//
// Each send of a group runs between begin and end of the outboxSendGate of
// the node, and reads the events of the group after begin: an operation
// that stops the sends of its sender or of its receiver then sees no send
// of an event that it removes. A group whose sender or receiver a stop
// holds waits for a wake, and the release of the last stop of a sender or
// a receiver wakes the delivery. When the generation of the gate changes,
// the delivery of each shard goes on from the first group of the shard.
//
// A try of a group reads the generations of the waits and of the backoffs
// before it starts, and the wait that it records ends at a wake after that
// read: a wake during the try, such as a RESUME OUTBOX or an unfence that
// commits while the receiver holds the events back, makes the group due at
// the next pass. A try marks the bucket of its group before it reads the
// generations, so a commit that leaves room during the try wakes the
// delivery of the shard.

// The bounds of the delivery of the events of EMIT ASYNC INTO.
const (
	// maxOutboxActiveGroupsPerShard is the most groups of one shard whose
	// state the delivery keeps, and the most fenced receivers whose waits
	// its summary keeps.
	maxOutboxActiveGroupsPerShard = 4096
	// outboxRoomBuckets is the number of the buckets of the backoffs by
	// the receiver and the target.
	outboxRoomBuckets = 1024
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
const sceneOutboxUpkeepQuiet = testport.OutboxUpkeepQuiet

// faultOutboxAckHold is the disk fault of the test-only build that holds a
// send after the receiver stored its events and before the sender removes
// them, so that a test ends the process between the two commits.
const faultOutboxAckHold = testport.OutboxAckHold

// outboxEngine runs the delivery and the upkeep of the outboxes of the Data
// Shards of a node, as the package documentation says.
type outboxEngine struct {
	n *Node
	t outboxTransport
	// activeMax is the most groups of one shard whose state the delivery
	// keeps, and the most fenced receivers whose waits its summary keeps:
	// maxOutboxActiveGroupsPerShard, which a test can lower before the
	// first delivery.
	activeMax int

	// senders holds the delivery of each Data Shard by the ID of the shard,
	// order holds them in the order of the Data Shards of the node, and
	// index the place of each shard in order. They do not change after
	// newOutboxEngine.
	senders map[ids.ShardID]*outboxSender
	order   []*outboxSender
	index   map[ids.ShardID]int

	// destGens holds, for each shard of order, the generation of the
	// backoffs of the groups whose receiver it holds: a wake that says the
	// shard can commit again moves it. roomGens holds the generation of
	// the backoffs of each bucket of roomBucket and roomAllBucket.
	destGens []atomic.Uint64
	roomGens [outboxRoomBuckets]atomic.Uint64

	upkeepTask  atomic.Pointer[background.Task]
	upkeepWakes atomic.Uint64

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

// outboxSender is the delivery of the outbox of one Data Shard, and what
// the upkeep keeps of the shard.
type outboxSender struct {
	sh   *shardUnit
	task atomic.Pointer[background.Task]
	// wakes counts the wakes of the task. held is the generation of the
	// waits for a wake of the groups of the shard, and retries the
	// generation of their backoffs: a wake that ends them moves it.
	wakes, held, retries atomic.Uint64
	// waiting has a bit for each bucket of the room of a group whose last
	// try waits, or that a try marked: a commit that leaves room in the
	// bucket wakes the task.
	waiting [outboxRoomBuckets / 64]atomic.Uint64

	// mu guards the fields up to the pass, which the steps, the ends of the
	// terms, and the system view use: the key of the group after which the
	// pass goes on, or nil at the first group; the state of the groups whose
	// last try waits; the summary of the waits of the other groups; the
	// targets that the delivery logged as dropped, with the pass that last
	// saw them; and for the upkeep, the key of the events to retire after
	// which its pass goes on, and the hour of the leader time of the last
	// sweep.
	mu           sync.Mutex
	cursor       []byte
	groups       map[outboxkey.OutboxGroup]*outboxGroupState
	over         outboxOverflow
	logged       map[ids.ObjectID]uint64
	retireCursor []byte
	swept        bool
	sweptHour    uint64

	// The fields after it are the pass of the delivery, which only its
	// steps use: whether a pass is in progress, the wakes and the time on
	// the clock of the node at its start, its number, whether it moved an
	// event, the generation of the gate of the pass, and whether the shard
	// failed.
	inPass   bool
	seen     uint64
	start    time.Time
	pass     uint64
	progress bool
	gateGen  uint64
	retryAll bool
}

// outboxGens is what a try of a group reads before it starts: the
// generations of the waits for a wake and of the backoffs of the sender,
// the place of the shard of the receiver in the order of the engine, or -1
// when the sender does not know it, with the generation of its backoffs,
// and the buckets of the room of the group, by the receiver and by the
// shard of the receiver (-1 when the sender does not know it), with their
// generations. A backoff of the summary for the shard of a receiver keeps
// no bucket: both are -1.
type outboxGens struct {
	held, retries       uint64
	dest                int
	destGen             uint64
	room, roomAll       int
	roomGen, roomAllGen uint64
}

// same reports whether a and b, which a group read at two tries, saw the
// same backoffs: no wake ended a backoff between them.
func (a outboxGens) same(b outboxGens) bool {
	return a.retries == b.retries && a.dest == b.dest && a.destGen == b.destGen && a.roomAll == b.roomAll && a.roomGen == b.roomGen && a.roomAllGen == b.roomAllGen
}

// outboxGroupState is the state of a group whose last try waits: until
// retryAt, with the backoff of its next wait, or, when held is true, until
// a wake of the waits; the generations at the start of the try; the reason
// of the error of the last try, or ""; and the pass that last saw it.
type outboxGroupState struct {
	retryAt time.Time
	backoff time.Duration
	held    bool
	gens    outboxGens
	reason  string
	pass    uint64
}

// outboxBackoff is a backoff of the summary of the waits of the groups
// without a state: until retryAt, with the backoff of its next wait, the
// generations at the start of the try that started it, and the pass of
// that try. set is false when no try started it.
type outboxBackoff struct {
	retryAt time.Time
	backoff time.Duration
	gens    outboxGens
	pass    uint64
	set     bool
}

// wait starts the backoff at now for a try of the pass pass that started at
// gens: from outboxRetryMin when a wake ended the last one, and twice the
// last one otherwise, up to outboxRetryMax. A backoff that a try of the
// same pass started stays as it is.
func (b *outboxBackoff) wait(now time.Time, gens outboxGens, pass uint64) {
	if b.set && b.pass == pass {
		return
	}
	if !b.set || !b.gens.same(gens) {
		b.backoff = outboxRetryMin
	} else {
		b.backoff = min(2*b.backoff, outboxRetryMax)
	}
	b.gens, b.retryAt, b.pass, b.set = gens, now.Add(b.backoff), pass, true
}

// outboxWait is why the last try of a group waits.
type outboxWait uint8

const (
	// waitBackoff waits for the backoff of an error.
	waitBackoff outboxWait = iota
	// waitPaused waits for the wake of a RESUME OUTBOX, because the
	// receiver held the delivery back.
	waitPaused
	// waitFenced waits for the wake of an unfence of the receiver.
	waitFenced
	// waitGate waits for the wake of the outboxSendGate, which stopped the
	// sends of the sender or of the receiver, or has a send of the group in
	// flight.
	waitGate
)

// outboxOverflow is the summary of the waits of the groups of a shard that
// have no state, as the package documentation says: the wait for a wake of
// the held groups when paused is true, the waits for a wake of the fenced
// receivers, the backoffs by the shard of the receiver in the order of the
// engine, and the backoffs by the bucket of the room. used is false while
// it is empty.
type outboxOverflow struct {
	used      bool
	paused    bool
	pausedGen uint64
	fenced    map[keyspace.Tenant]uint64
	dests     []outboxBackoff
	buckets   *[outboxRoomBuckets]outboxBackoff
}

func newOutboxEngine(n *Node) *outboxEngine {
	e := &outboxEngine{n: n, t: localOutboxTransport{n: n}, activeMax: maxOutboxActiveGroupsPerShard, senders: map[ids.ShardID]*outboxSender{}, index: map[ids.ShardID]int{}}
	e.destGens = make([]atomic.Uint64, len(n.dataShards))
	for i, sh := range n.dataShards {
		s := &outboxSender{sh: sh, groups: map[outboxkey.OutboxGroup]*outboxGroupState{}, logged: map[ids.ObjectID]uint64{}}
		e.senders[sh.id] = s
		e.order = append(e.order, s)
		e.index[sh.id] = i
	}
	return e
}

// register registers the delivery of each Data Shard and the upkeep, and
// runs a pass of each.
func (e *outboxEngine) register() {
	ex := e.n.o.Executor
	for _, s := range e.order {
		s.task.Store(ex.Register("outbox delivery "+string(s.sh.id), background.Autonomous, func(ctx context.Context) (background.Next, error) {
			return e.deliverStep(ctx, s)
		}, e.n.stopOnFailure))
	}
	e.upkeepTask.Store(ex.Register("outbox upkeep", background.Maintenance, e.upkeepStep, e.n.stopOnFailure))
	e.wakeRetry()
}

// close closes the tasks, when they registered.
func (e *outboxEngine) close() error {
	var err error
	for _, s := range e.order {
		if t := s.task.Load(); t != nil {
			err = errors.Join(err, closeTask("outbox delivery "+string(s.sh.id), t))
		}
	}
	if t := e.upkeepTask.Load(); t != nil {
		err = errors.Join(err, closeTask("outbox upkeep", t))
	}
	return err
}

// wake makes the delivery of s run a pass, and another pass after a pass
// in progress. It does not wait.
func (s *outboxSender) wake() {
	s.wakes.Add(1)
	if t := s.task.Load(); t != nil {
		t.Wake()
	}
}

// mark sets the bit of the bucket b in waiting.
func (s *outboxSender) mark(b int) {
	if b >= 0 {
		s.waiting[b/64].Or(1 << (b % 64))
	}
}

// waits reports whether the bit of the bucket b is set in waiting.
func (s *outboxSender) waits(b int) bool {
	return s.waiting[b/64].Load()&(1<<(b%64)) != 0
}

// wake makes the delivery of each shard run a pass, and ends the waits of
// the groups for a wake. It does not wait.
func (e *outboxEngine) wake() {
	for _, s := range e.order {
		s.held.Add(1)
		s.wake()
	}
}

// wakeRetry wakes the delivery of each shard, ends the waits of the groups
// for a wake and their backoffs, and wakes the upkeep.
func (e *outboxEngine) wakeRetry() {
	for _, s := range e.order {
		s.retries.Add(1)
		s.held.Add(1)
		s.wake()
	}
	e.wakeUpkeep()
}

// wakeEmit wakes the delivery of the shard sh after a commit added events
// to its outbox.
func (e *outboxEngine) wakeEmit(sh *shardUnit) {
	if s, ok := e.senders[sh.id]; ok {
		s.wake()
	}
}

// wakeShard ends the backoffs of the groups of the shard shardID and of
// the groups whose receiver it holds, after the shard can commit again,
// ends the waits of the groups for a wake, because the state of the shard
// can hold an unfence that no wake told, wakes the delivery of each shard,
// and wakes the upkeep. It does not wait.
func (e *outboxEngine) wakeShard(shardID ids.ShardID) {
	if i, ok := e.index[shardID]; ok {
		e.destGens[i].Add(1)
		e.order[i].retries.Add(1)
	}
	for _, s := range e.order {
		s.held.Add(1)
		s.wake()
	}
	e.wakeUpkeep()
}

// wakeDiskRecovered wakes the delivery after the disk of the shard
// shardID has room again, as wakeShard does.
func (e *outboxEngine) wakeDiskRecovered(shardID ids.ShardID) {
	e.wakeShard(shardID)
}

// wakeAllDiskRecovered wakes the delivery after the disk of each Data
// Shard has room again.
func (e *outboxEngine) wakeAllDiskRecovered() {
	for _, s := range e.order {
		e.wakeShard(s.sh.id)
	}
}

// outboxRoom is where a commit can leave room for the events of EMIT ASYNC
// INTO: in the target on the shard shard, for the receiver tenant, or for
// each receiver of the shard when anyTenant is true. The shard of a
// receiver follows from the receiver, so a room of one receiver goes by the
// receiver and the target alone.
type outboxRoom struct {
	shard     ids.ShardID
	target    ids.ObjectID
	tenant    keyspace.Tenant
	anyTenant bool
}

// bucket returns the bucket of the room.
func (r outboxRoom) bucket() int {
	if r.anyTenant {
		return roomAllBucket(r.shard, r.target)
	}
	return roomBucket(r.tenant, r.target)
}

// The constants of the FNV-1a hash of 64 bits, which gives the buckets of
// the room the same groups on every run.
const (
	fnvOffset uint64 = 14695981039346656037
	fnvPrime  uint64 = 1099511628211
)

func fnvUint(h, v uint64) uint64 {
	for range 8 {
		h = (h ^ (v & 0xff)) * fnvPrime
		v >>= 8
	}
	return h
}

func fnvString(h uint64, s string) uint64 {
	for i := range len(s) {
		h = (h ^ uint64(s[i])) * fnvPrime
	}
	return fnvUint(h, uint64(len(s)))
}

// roomBucket returns the bucket of the room of the target target for the
// receiver dst.
func roomBucket(dst keyspace.Tenant, target ids.ObjectID) int {
	h := fnvUint(fnvOffset, 1)
	if id, ok := dst.ID(); ok {
		h = fnvString(fnvUint(h, uint64(dst.TypeID())), id)
	} else {
		h = fnvUint(h, 0)
	}
	return int(fnvUint(h, uint64(target)) % outboxRoomBuckets)
}

// roomAllBucket returns the bucket of the room of the target target for
// each receiver of the shard shardID.
func roomAllBucket(shardID ids.ShardID, target ids.ObjectID) int {
	return int(fnvUint(fnvString(fnvUint(fnvOffset, 2), string(shardID)), uint64(target)) % outboxRoomBuckets)
}

// wakeRoom ends the backoffs of the bucket of the room r, after a commit
// that can leave room in a target, and wakes the delivery of each shard
// that has a group in that bucket. It does not wait.
func (e *outboxEngine) wakeRoom(r outboxRoom) {
	b := r.bucket()
	e.roomGens[b].Add(1)
	for _, s := range e.order {
		if s.waits(b) {
			s.wake()
		}
	}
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
	s, ok := e.senders[sh.id]
	if !ok {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cursor, s.retireCursor, s.swept, s.sweptHour = nil, nil, false, 0
	clear(s.groups)
	clear(s.logged)
	s.over = outboxOverflow{}
	for i := range s.waiting {
		s.waiting[i].Store(0)
	}
}

// lastError returns the reason of the error of the last try of the group g
// of the shard shardID, when its last try waits for an error and the
// delivery keeps the state of the group.
func (e *outboxEngine) lastError(shardID ids.ShardID, g outboxkey.OutboxGroup) (string, bool) {
	s, ok := e.senders[shardID]
	if !ok {
		return "", false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.groups[g]
	if !ok || st.reason == "" {
		return "", false
	}
	return st.reason, true
}

// deliverStep is the step of the delivery of s. It sends one group, or reads
// the next keys of the groups of the shard. At the end of the groups, the
// task has work at once when the pass moved an event, a wake came during
// it, or the pass dropped a summary that held groups back, and otherwise at
// the earliest end of a backoff, a time on the clock of the node.
func (e *outboxEngine) deliverStep(ctx context.Context, s *outboxSender) (background.Next, error) {
	if !s.inPass {
		s.inPass, s.progress, s.retryAll = true, false, false
		s.seen = s.wakes.Load()
		s.start = e.n.o.Clock.Now()
		s.pass++
	}
	if g := e.n.outboxGate.generation(); g != s.gateGen {
		s.gateGen = g
		s.mu.Lock()
		s.cursor = nil
		s.mu.Unlock()
	}
	done, err := e.deliverOn(ctx, s)
	dropped := false
	if err != nil {
		if ctx.Err() != nil {
			return background.Next{}, ctx.Err()
		}
		if _, ok := errors.AsType[*dberr.Error](err); !ok {
			return background.Next{}, fmt.Errorf("send the events of EMIT ASYNC INTO of shard %q: %w", s.sh.id, err)
		}
		s.retryAll = true
		s.mu.Lock()
		s.cursor = nil
		s.mu.Unlock()
		done = true
	} else if done {
		dropped = e.finishPass(s)
	}
	if !done {
		return background.Next{More: true}, nil
	}
	s.inPass = false
	if s.progress || dropped || s.wakes.Load() != s.seen {
		return background.Next{More: true}, nil
	}
	return background.Next{At: e.nextTry(s)}, nil
}

// finishPass ends the pass of s: the next pass starts at the first group,
// and the groups and the dropped targets that the pass did not see are
// gone. The summary is gone when s keeps the state of fewer than
// maxOutboxActiveGroupsPerShard groups, and otherwise loses the waits for
// a wake that a wake ended, and the backoffs that ended before the pass
// started and that no try of the pass started again. The bits of waiting
// are those of the buckets whose wakes end a wait that is left. dropped is
// true when the summary that is gone held a wait: no wake and no time ends
// the waits of the groups that it held back.
func (e *outboxEngine) finishPass(s *outboxSender) (dropped bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cursor = nil
	for g, st := range s.groups {
		if st.pass != s.pass {
			delete(s.groups, g)
		}
	}
	for target, pass := range s.logged {
		if pass != s.pass {
			delete(s.logged, target)
		}
	}
	o := &s.over
	if len(s.groups) < e.activeMax {
		dropped = o.used
		*o = outboxOverflow{}
	} else {
		held := s.held.Load()
		o.paused = o.paused && o.pausedGen == held
		maps.DeleteFunc(o.fenced, func(_ keyspace.Tenant, gen uint64) bool { return gen != held })
		ended := func(b *outboxBackoff) {
			if b.set && b.pass != s.pass && !b.retryAt.After(s.start) {
				*b = outboxBackoff{}
			}
		}
		for i := range o.dests {
			ended(&o.dests[i])
		}
		if o.buckets != nil {
			for i := range o.buckets {
				ended(&o.buckets[i])
			}
		}
	}
	var bits [outboxRoomBuckets / 64]uint64
	set := func(b int) {
		if b >= 0 {
			bits[b/64] |= 1 << (b % 64)
		}
	}
	for _, st := range s.groups {
		if !st.held {
			set(st.gens.room)
			set(st.gens.roomAll)
		}
	}
	if o.buckets != nil {
		for b := range o.buckets {
			if o.buckets[b].set {
				set(b)
				set(o.buckets[b].gens.roomAll)
			}
		}
	}
	for i := range bits {
		s.waiting[i].Store(bits[i])
	}
	return dropped
}

// woken reports whether a wake ended the backoff of a try of a group of s
// that started at gens.
func (e *outboxEngine) woken(s *outboxSender, gens outboxGens) bool {
	if s.retries.Load() != gens.retries || gens.room >= 0 && e.roomGens[gens.room].Load() != gens.roomGen {
		return true
	}
	if gens.dest >= 0 && e.destGens[gens.dest].Load() != gens.destGen {
		return true
	}
	return gens.roomAll >= 0 && e.roomGens[gens.roomAll].Load() != gens.roomAllGen
}

// nextTry returns the earliest time at which a group of s that waits for no
// wake, or a backoff of its summary, ends its backoff, or the zero time when
// none waits for a time. The time is always after now. After a pass in which
// the shard failed, it is outboxRetryMax later at most, and a backoff that
// ended does not count: the pass did not reach its group. Without a
// failure, a backoff that ended during the pass makes the time
// outboxRetryMin later.
func (e *outboxEngine) nextTry(s *outboxSender) time.Time {
	now := e.n.o.Clock.Now()
	var next time.Time
	if s.retryAll {
		next = now.Add(outboxRetryMax)
	}
	consider := func(at time.Time, gens outboxGens) {
		if at.IsZero() || e.woken(s, gens) {
			return
		}
		if !at.After(now) {
			if s.retryAll {
				return
			}
			at = now.Add(outboxRetryMin)
		}
		if next.IsZero() || at.Before(next) {
			next = at
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, st := range s.groups {
		if !st.held {
			consider(st.retryAt, st.gens)
		}
	}
	for _, b := range s.over.dests {
		if b.set {
			consider(b.retryAt, b.gens)
		}
	}
	if s.over.buckets != nil {
		for _, b := range s.over.buckets {
			if b.set {
				consider(b.retryAt, b.gens)
			}
		}
	}
	return next
}

// deliverOn reads the next keys of the groups of s after the key at which
// the pass left it, and sends the first group that is due. done is true
// when the pass reached the end of the groups of the shard, or the node
// does not lead the shard.
func (e *outboxEngine) deliverOn(ctx context.Context, s *outboxSender) (done bool, err error) {
	sh := s.sh
	adj := sh.adj.Load()
	if adj == nil {
		return true, nil
	}
	if err := waitShardApplied(ctx, sh); err != nil {
		return false, err
	}
	s.mu.Lock()
	from := s.cursor
	s.mu.Unlock()
	span := outboxkey.OutboxDestIndexAllSpan()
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
		k, err := outboxkey.DecodeOutboxShardMetaKey(key)
		if err != nil {
			return false, err
		}
		due := e.due(s, k.Group, now)
		s.mu.Lock()
		s.cursor = key
		s.mu.Unlock()
		if !due {
			continue
		}
		if src := k.Group.Src; src.HasTenant() {
			if _, fenced := adj.TenantFence(src); fenced {
				// The UNFENCE TENANT wakes the delivery, so the group needs
				// no wait, and the error of its last try is not why it waits.
				e.forget(s, k.Group)
				continue
			}
		}
		return false, e.send(ctx, s, k.Group)
	}
	return len(index) < maxOutboxScanGroups, nil
}

// destIndex returns the place of the shard of the receiver dst in the
// order of the engine, or -1 when the transport does not give a shard of
// the node.
func (e *outboxEngine) destIndex(dst keyspace.Tenant) int {
	id, err := e.t.receiverShard(dst)
	if err != nil {
		return -1
	}
	if i, ok := e.index[id]; ok {
		return i
	}
	return -1
}

// gens marks the buckets of the room of the group g of s, whose receiver
// is on the shard dest of the order of the engine or -1, and returns the
// current generations. A try reads them before it starts, so that a wake
// during the try ends the wait that the try records.
func (e *outboxEngine) gens(s *outboxSender, g outboxkey.OutboxGroup, dest int) outboxGens {
	gens := outboxGens{dest: dest, room: roomBucket(g.Dst, g.Target), roomAll: -1}
	if dest >= 0 {
		gens.roomAll = roomAllBucket(e.order[dest].sh.id, g.Target)
	}
	s.mark(gens.room)
	s.mark(gens.roomAll)
	gens.held, gens.retries = s.held.Load(), s.retries.Load()
	if dest >= 0 {
		gens.destGen = e.destGens[dest].Load()
	}
	gens.roomGen = e.roomGens[gens.room].Load()
	if gens.roomAll >= 0 {
		gens.roomAllGen = e.roomGens[gens.roomAll].Load()
	}
	return gens
}

// due reports whether the group g of s is due at now: its last try waits
// neither for a wake nor for a time after now, or it has no state and the
// summary does not hold it back. It marks the state, and the target when
// the delivery logged it as dropped, as seen by the pass: a group of the
// target that waits keeps the target logged until its events are
// discarded.
func (e *outboxEngine) due(s *outboxSender, g outboxkey.OutboxGroup, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.logged[g.Target]; ok {
		s.logged[g.Target] = s.pass
	}
	st, ok := s.groups[g]
	if ok {
		st.pass = s.pass
		if st.held {
			return st.gens.held != s.held.Load()
		}
		return e.woken(s, st.gens) || !now.Before(st.retryAt)
	}
	o := &s.over
	if !o.used {
		return true
	}
	held := s.held.Load()
	if o.paused && o.pausedGen == held {
		return false
	}
	if gen, ok := o.fenced[g.Dst]; ok && gen == held {
		return false
	}
	// A backoff that a try of this pass started holds back no other group
	// of the pass, so that each group that shares it is tried once in each
	// of its backoffs.
	waits := func(b *outboxBackoff) bool {
		return b.set && b.pass != s.pass && !e.woken(s, b.gens) && now.Before(b.retryAt)
	}
	if slices.ContainsFunc(o.dests, func(b outboxBackoff) bool { return b.set }) {
		if dest := e.destIndex(g.Dst); dest >= 0 && waits(&o.dests[dest]) {
			return false
		}
	}
	return o.buckets == nil || !waits(&o.buckets[roomBucket(g.Dst, g.Target)])
}

// waited records that the last try of the group g of s, which started at
// the generations gens, waits for w, for the reason reason of its error, or
// for none with "": a group with a state waits for a wake after the start
// of the try, or for its backoff for waitBackoff. A shard that keeps the
// state of maxOutboxActiveGroupsPerShard groups records the wait of another
// group in its summary.
func (e *outboxEngine) waited(s *outboxSender, g outboxkey.OutboxGroup, gens outboxGens, w outboxWait, reason string) {
	now := e.n.o.Clock.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.groups[g]
	if !ok {
		if len(s.groups) >= e.activeMax {
			e.overflowed(s, g, gens, w, reason, now)
			return
		}
		st = &outboxGroupState{}
		s.groups[g] = st
	}
	st.pass = s.pass
	st.reason = reason
	if w != waitBackoff {
		st.held, st.gens = true, gens
		return
	}
	b := outboxBackoff{retryAt: st.retryAt, backoff: st.backoff, gens: st.gens, set: !st.held && st.backoff > 0}
	b.wait(now, gens, s.pass)
	st.held, st.gens, st.retryAt, st.backoff = false, gens, b.retryAt, b.backoff
}

// overflowed records the wait w of the group g of s, which has no state, in
// the summary of s. A wait for the gate, which holds some senders and
// receivers alone, and a fenced receiver past the bound of the summary,
// wait for the backoff of the bucket of the group. The caller holds the
// lock of s.
func (e *outboxEngine) overflowed(s *outboxSender, g outboxkey.OutboxGroup, gens outboxGens, w outboxWait, reason string, now time.Time) {
	o := &s.over
	o.used = true
	switch {
	case w == waitFenced:
		if o.fenced == nil {
			o.fenced = map[keyspace.Tenant]uint64{}
		}
		if _, ok := o.fenced[g.Dst]; ok || len(o.fenced) < e.activeMax {
			o.fenced[g.Dst] = gens.held
			return
		}
	case w == waitPaused:
		o.paused, o.pausedGen = true, gens.held
		return
	case w == waitBackoff && gens.dest >= 0 && (reason == reasons.LeaderUnavailable.Reason() || reason == reasons.DiskFull.Reason()):
		if o.dests == nil {
			o.dests = make([]outboxBackoff, len(e.order))
		}
		gens.room, gens.roomAll, gens.roomGen, gens.roomAllGen = -1, -1, 0, 0
		o.dests[gens.dest].wait(now, gens, s.pass)
		return
	}
	if o.buckets == nil {
		o.buckets = new([outboxRoomBuckets]outboxBackoff)
	}
	o.buckets[gens.room].wait(now, gens, s.pass)
}

// forget drops the state of the group g of s, which then is due at once and
// has no error of a last try.
func (e *outboxEngine) forget(s *outboxSender, g outboxkey.OutboxGroup) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.groups, g)
}

// outboxBatch is the first events of a group, as a send reads them: the
// group, the entries and the events in the order of the group, the latest
// catalog version that built one of them, and the time after the latest
// commit time of one of them.
type outboxBatch struct {
	meta    outboxkey.OutboxGroupMeta
	entries []outboxkey.OutboxEntry
	events  []commitrequest.OutboxDeliverEvent
	catalog logentry.LSN
	after   time.Time
}

// readOutboxBatch reads the first events of the group g in the state v, at
// most maxOutboxBatchEvents events and maxOutboxBatchBytes bytes, and at
// least one. found is false when v has no such group.
func readOutboxBatch(v *statemachine.View, g outboxkey.OutboxGroup) (b outboxBatch, found bool, err error) {
	key, err := outboxkey.OutboxGroupKey(g)
	if err != nil {
		return b, false, err
	}
	raw, found, err := v.Get(key)
	if err != nil || !found {
		return b, false, err
	}
	if b.meta, err = outboxkey.DecodeOutboxGroupMeta(raw); err != nil {
		return b, false, err
	}
	span, err := outboxkey.OutboxEntrySpan(g)
	if err != nil {
		return b, false, err
	}
	var positions []outboxkey.OutboxPos
	var size uint64
	err = v.Scan(span.Start, span.End, func(key, value []byte) error {
		k, err := outboxkey.DecodeOutboxMetaKey(key)
		if err != nil {
			return err
		}
		ent, err := outboxkey.DecodeOutboxEntry(value)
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
	var latest ids.EpochMicros
	for i, ent := range b.entries {
		pkey, err := outboxkey.OutboxPayloadKey(ent.EmitHour, g, positions[i])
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
		p, err := outboxkey.DecodeOutboxPayload(raw)
		if err != nil {
			return b, false, err
		}
		if p.EventID != ent.EventID || p.EmittedAtMicros != ent.EmittedAtMicros {
			return b, false, fmt.Errorf("the payload of an event of EMIT ASYNC INTO has another event ID or commit time than its key in the order of its group")
		}
		ev := logentry.StreamEvent{
			EventID: p.EventID, EmittedAt: int64(p.EmittedAtMicros),
			Payload: p.Columns, CausedBy: p.CausedBy,
		}
		if key, ok := p.OrderingKey.Get(); ok {
			ev.HasOrderingKey, ev.OrderingKey = true, key
		}
		if id, ok := g.Dst.ID(); ok {
			ev.HasTenant, ev.TenantTypeID, ev.Tenant = true, uint64(g.Dst.TypeID()), id
		}
		for _, h := range p.Headers {
			ev.Headers = append(ev.Headers, logentry.StreamHeader{Name: h.Name, Value: h.Value})
		}
		b.events = append(b.events, commitrequest.OutboxDeliverEvent{Pos: positions[i], OriginShardID: p.OriginShardID, Event: ev})
		b.catalog = max(b.catalog, logentry.LSN(p.CatalogVersion))
		latest = max(latest, p.EmittedAtMicros)
	}
	b.after = (latest + 1).Time()
	return b, true, nil
}

// send sends the first events of the group g of s to its receiver, and
// removes the events that the receiver decided from the outbox. A send
// that waits records why; it fails only for an error that is not an error
// of the DB, or the end of ctx. A group whose sender or receiver the
// outboxSendGate stops, or whose send is in flight, waits for a wake,
// which the release of the stop or the end of that send gives.
func (e *outboxEngine) send(ctx context.Context, s *outboxSender, g outboxkey.OutboxGroup) error {
	sh := s.sh
	gens := e.gens(s, g, e.destIndex(g.Dst))
	end, ok := e.n.outboxGate.begin(g)
	if !ok {
		e.waited(s, g, gens, waitGate, "")
		return nil
	}
	defer end()
	if err := waitShardApplied(ctx, sh); err != nil {
		return e.failed(ctx, s, g, gens, err)
	}
	v, err := sh.machine.Views().View()
	if err != nil {
		return e.failed(ctx, s, g, gens, dberr.New(reasons.LeaderUnavailable, "the state machine stopped, so the server sends no event of EMIT ASYNC INTO"))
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
		return e.failed(ctx, s, g, gens, err)
	}
	if rcpt.dropped {
		return e.discard(ctx, s, g, gens, b.meta)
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
		e.waited(s, g, gens, waitPaused, "")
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
		return e.failed(ctx, s, g, gens, err)
	}
	s.progress = true
	e.forget(s, g)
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

// failed records that the send of the group g of s, which started at the
// generations gens, failed with err, when err is an error of the DB, and
// returns nil. A receiver that is fenced makes the group wait for a wake,
// and any other error for its backoff. It returns err when it is the end
// of ctx or no error of the DB.
func (e *outboxEngine) failed(ctx context.Context, s *outboxSender, g outboxkey.OutboxGroup, gens outboxGens, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		return err
	}
	w := waitBackoff
	if de.Reason() == reasons.TenantFenced {
		w = waitFenced
	}
	e.waited(s, g, gens, w, de.Reason().Reason())
	return nil
}

// discard discards the events at the head of the group g of s, whose
// target meta names and the catalog no longer has, and logs
// outbox_event_discarded once for the target on the shard. The send of the
// group started at the generations gens.
func (e *outboxEngine) discard(ctx context.Context, s *outboxSender, g outboxkey.OutboxGroup, gens outboxGens, meta outboxkey.OutboxGroupMeta) error {
	sh := s.sh
	ans, err := commitOutbox(ctx, sh, time.Time{}, func(*catalogView) (commitrequest.StreamOp, bool, error) {
		return commitrequest.OutboxDiscard{Group: g, Cause: targetDroppedCause, Max: commitrequest.MaxOutboxDiscardEvents}, true, nil
	})
	if err != nil {
		return e.failed(ctx, s, g, gens, err)
	}
	s.progress = true
	e.forget(s, g)
	e.wakeUpkeep()
	s.mu.Lock()
	_, logged := s.logged[g.Target]
	s.logged[g.Target] = s.pass
	s.mu.Unlock()
	if logged || ans.OutboxDiscarded == 0 || e.n.o.Logger == nil {
		return nil
	}
	kind := dberr.Sprintf("STREAM")
	if meta.TargetKind == outboxkey.OutboxTargetQueue {
		kind = dberr.Sprintf("QUEUE")
	}
	//msgcheck:allow the namespace and the name of an object are allowed in a log
	e.n.o.Logger.Log(ctx, events.OutboxEventDiscarded(dberr.Sprintf("%s", sh.id), kind, dberr.Sprintf("%s", meta.TargetSchema), dberr.Sprintf("%s", meta.TargetName), dberr.Sprintf(targetDroppedCause)))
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
	s := e.senders[sh.id]
	s.mu.Lock()
	s.retireCursor = nil
	s.mu.Unlock()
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
	s := e.senders[sh.id]
	s.mu.Lock()
	from := s.retireCursor
	s.mu.Unlock()
	span := outboxkey.OutboxPendingRetireSpan()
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
		s.mu.Lock()
		s.retireCursor = key
		s.mu.Unlock()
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
	hour, _ := outboxkey.OutboxHour(ids.EpochMicrosOf(adj.LeaderTime()))
	if hour < math.MaxInt64/outboxkey.MicrosPerHour {
		if next := time.UnixMicro(int64(hour+1) * outboxkey.MicrosPerHour); e.upDue.IsZero() || next.Before(e.upDue) {
			e.upDue = next
		}
	}
	s.mu.Lock()
	swept := s.swept && s.sweptHour >= hour
	s.mu.Unlock()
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
	s.mu.Lock()
	s.swept, s.sweptHour = true, hour
	s.mu.Unlock()
	return true, nil
}

// needsSweep reports whether the state v holds what an OutboxSweep removes
// at a later hour: the count of the live events of an hour, or a record of
// a retired event.
func needsSweep(v *statemachine.View) (bool, error) {
	_, _, found, err := firstKey(v, outboxkey.OutboxHourRefSpan())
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
	k, err := outboxkey.DecodeOutboxShardMetaKey(key)
	if err != nil {
		return err
	}
	if k.Kind != outboxkey.OutboxPendingRetire {
		return fmt.Errorf("a key of the events to retire of the outbox has the kind %#02x", byte(k.Kind))
	}
	r, err := outboxkey.DecodeOutboxRetire(value)
	if err != nil {
		return err
	}
	after := r.AckTimeMicros.Time()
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
