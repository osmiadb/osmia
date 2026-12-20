package outbox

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
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// The bounds and backoff constants of outbox delivery.
const (
	// maxActiveGroupsPerShard is the most groups of one shard whose state the
	// delivery keeps, and the most fenced receivers whose waits its summary
	// keeps.
	maxActiveGroupsPerShard = 4096
	// roomBuckets is the number of the buckets of the backoffs by the
	// receiver and the target.
	roomBuckets = 1024
	// maxBatchEvents and maxBatchBytes are the most events and bytes of
	// events of one OutboxDeliver. A first event of more bytes goes alone.
	maxBatchEvents = commitrequest.MaxOutboxEvents
	maxBatchBytes  = 4 << 20
	// maxScanGroups is the most keys of groups that one step of the delivery
	// reads.
	maxScanGroups = 64
	// RetryMin and RetryMax bound the backoff of a group whose last try waits.
	RetryMin = 10 * time.Millisecond
	RetryMax = time.Second
	// targetDroppedCause is the cause of the events whose target was dropped,
	// as the metrics and the logs record it.
	targetDroppedCause = "target_dropped"
)

// sceneOutboxUpkeepQuiet is the scene of a pass of the upkeep that leaves no
// work before a later time of the clock, which a test waits for after it moves
// the clock.
const sceneOutboxUpkeepQuiet = testport.OutboxUpkeepQuiet

// faultOutboxAckHold is the disk fault of the test-only build that holds a
// send after the receiver stored its events and before the sender removes
// them, so that a test ends the process between the two commits.
const faultOutboxAckHold = testport.OutboxAckHold

var errEnough = errors.New("the scan read enough keys")

// KVView is an immutable snapshot view of the KV keys of one shard.
type KVView interface {
	Get(key []byte) (value []byte, found bool, err error)
	Scan(start, end []byte, fn func(key, value []byte) error) error
	CatalogVersion() logentry.LSN
	Close() error
}

// Leader is the term leader of one Data Shard as delivery, upkeep, and
// DROP OUTBOX observe it.
type Leader interface {
	TenantFence(t keyspace.Tenant) bool
	LeaderTime() time.Time
	AppendedLSN() logentry.LSN
}

// Shard is the view of one Data Shard that Engine needs to deliver and retire
// outbox events and run DROP OUTBOX.
type Shard interface {
	ID() ids.ShardID
	// Leading returns the Leader of the term that the node leads on the shard,
	// or a *dberr.Error with reason LEADER_UNAVAILABLE when the node does not
	// lead it.
	Leading() (Leader, error)
	WaitApplied(ctx context.Context) error
	View() (KVView, error)
}

// Transport carries the requests of a sender of the events of EMIT ASYNC INTO
// to the shard of their receiver: the store of a group of events, and the
// retirement of the records of the stored events. The sender knows the
// receiver alone, and not its shard.
type Transport interface {
	// Deliver stores the events of s on the shard of their receiver. The
	// receipt is Dropped when the catalog of that shard, at the catalog
	// version of the events or later, has no target of s. An error of the DB
	// says why the events wait.
	Deliver(ctx context.Context, s Send) (Receipt, error)
	// Retire moves the records of the stored events ids of the receiver dst
	// to the records of their hour of retirement, at a commit time at or
	// after after.
	Retire(ctx context.Context, dst keyspace.Tenant, ids [][16]byte, after time.Time) error
	// ReceiverShard returns the ID of the shard that holds the receiver dst.
	ReceiverShard(dst keyspace.Tenant) (ids.ShardID, error)
}

// Send is a group of events that a sender sends: its group, the kind and the
// name of its target as the sender has them, the latest catalog version of
// its events, the earliest commit time of their store, and the events in the
// order of the group.
type Send struct {
	Group   outboxkey.OutboxGroup
	Kind    outboxkey.OutboxTargetKind
	Name    opt.Val[dberr.Ident]
	Catalog logentry.LSN
	After   time.Time
	Events  []commitrequest.OutboxDeliverEvent
}

// Receipt is what the receiver did with the events of a Send: what it did
// with each event, and the commit time of the events that it stored, or
// Dropped when the target was dropped.
type Receipt struct {
	Dropped    bool
	Outcomes   []commitrequest.OutboxDeliverOutcome
	CommitTime time.Time
}

// CommitPolicy controls how ShardCommitter handles the outcomes of one
// DROP OUTBOX commit attempt.
type CommitPolicy struct {
	// Aborted returns the error that ends the commit on Aborted, or nil to retry.
	Aborted func(commitrequest.Answer) error
	// Committed runs on Committed before the entry ticket is released.
	Committed func(context.Context, commitrequest.Answer) error
	// Unknown returns the error that ends the commit on Unknown.
	Unknown func(error) error
}

// ShardCommitter commits single-operation outbox requests on a shard.
type ShardCommitter interface {
	// CommitOutbox commits op on shardID at a commit time at or after after,
	// rebuilding on catalog changes up to the committer's retry limit.
	CommitOutbox(ctx context.Context, shardID ids.ShardID, op commitrequest.StreamOp, after time.Time) (commitrequest.Answer, error)
	// CommitDrop commits op for DROP OUTBOX on shardID with policy, invoking
	// any configured drop request hook before each attempt.
	CommitDrop(ctx context.Context, shardID ids.ShardID, op commitrequest.StreamOp, policy CommitPolicy) (commitrequest.Answer, error)
}

// ShardPlacement maps tenants to Data Shards under a ShardMap snapshot.
type ShardPlacement interface {
	// CurrentMap returns the current ShardMap snapshot.
	CurrentMap() shardmap.Map
	// ShardForTenant returns the Data Shard that m assigns to t, or the
	// Global Shard for keyspace.NoTenant.
	ShardForTenant(m shardmap.Map, t keyspace.Tenant) (ids.ShardID, error)
}

// Config configures an Engine.
type Config struct {
	Shards        []Shard
	Transport     Transport
	Committer     ShardCommitter
	Placement     ShardPlacement
	Executor      *background.Executor
	Clock         clock.Clock
	Logger        *logging.Logger
	StopOnFailure func(error)
}

// ShardSummary is a snapshot of one shard's delivery state and pass cursor,
// for inspection when the executor is stopped or between stepped calls.
type ShardSummary struct {
	Groups       int
	OverflowUsed bool
	Backoffs     []time.Time
	Pass         uint64
	InPass       bool
	Cursor       []byte
}

// Engine runs the delivery, upkeep, send gate, and DROP OUTBOX for the
// outboxes of a node's Data Shards.
type Engine struct {
	transport     Transport
	committer     ShardCommitter
	placement     ShardPlacement
	executor      *background.Executor
	clock         clock.Clock
	logger        *logging.Logger
	stopOnFailure func(error)
	gate          *SendGate

	// activeMax is the most groups of one shard whose state the delivery
	// keeps, and the most fenced receivers whose waits its summary keeps:
	// maxActiveGroupsPerShard, which a test can lower before the first
	// delivery.
	activeMax int

	// senders holds the delivery of each Data Shard by the ID of the shard,
	// order holds them in the order of the Data Shards of the node, and index
	// holds the place of each shard in order. They do not change after New.
	senders map[ids.ShardID]*sender
	order   []*sender
	index   map[ids.ShardID]int

	// destGens holds, for each shard of order, the generation of the backoffs
	// of the groups whose receiver it holds: a wake that says the shard can
	// commit again moves it. roomGens holds the generation of the backoffs of
	// each bucket of roomBucket and roomAllBucket.
	destGens []atomic.Uint64
	roomGens [roomBuckets]atomic.Uint64

	upkeepTask  atomic.Pointer[background.Task]
	upkeepWakes atomic.Uint64

	// upkeep is owned solely by the single upkeep task and is not guarded by
	// a mutex.
	upkeep upkeepPassCursor
}

// upkeepPassCursor holds pass-local state for the single upkeep task.
type upkeepPassCursor struct {
	inPass  bool
	shard   int
	seen    uint64
	retry   bool
	retired bool
	due     time.Time
}

// sender is the delivery of the outbox of one Data Shard, and what the upkeep
// keeps of the shard.
type sender struct {
	shard Shard
	task  atomic.Pointer[background.Task]
	// wakes counts the wakes of the task. held is the generation of the waits
	// for a wake of the groups of the shard, and retries is the generation of
	// their backoffs: a wake that ends them moves it.
	wakes, held, retries atomic.Uint64
	// waiting has a bit for each bucket of the room of a group whose last try
	// waits, or that a try marked: a commit that leaves room in the bucket
	// wakes the task.
	waiting [roomBuckets / 64]atomic.Uint64

	// mu guards shared, which delivery steps, upkeep steps, Reset, and
	// LastError access concurrently.
	mu     sync.Mutex
	shared senderShared

	// pass is owned solely by the single delivery task of this shard and is
	// not guarded by mu. Reset never touches it.
	pass deliveryPassCursor
}

// senderShared holds the mutex-guarded state of one Data Shard's sender.
type senderShared struct {
	cursor       []byte
	groups       map[outboxkey.OutboxGroup]*groupState
	over         overflow
	logged       map[ids.ObjectID]uint64
	retireCursor []byte
	swept        bool
	sweptHour    uint64
}

// deliveryPassCursor holds pass-local state for one Data Shard's single
// delivery task.
type deliveryPassCursor struct {
	inPass   bool
	seen     uint64
	start    time.Time
	pass     uint64
	progress bool
	gateGen  uint64
	retryAll bool
}

// gens is what a try of a group reads before it starts: the generations of
// the waits for a wake and of the backoffs of the sender, the place of the
// shard of the receiver in the order of the engine, or -1 when the sender
// does not know it, with the generation of its backoffs, and the buckets of
// the room of the group, by the receiver and by the shard of the receiver
// (-1 when the sender does not know it), with their generations. A backoff
// of the summary for the shard of a receiver keeps no bucket: both are -1.
type gens struct {
	held, retries       uint64
	dest                int
	destGen             uint64
	room, roomAll       int
	roomGen, roomAllGen uint64
}

// same reports whether a and b, which a group read at two tries, saw the same
// backoffs: no wake ended a backoff between them.
func (a gens) same(b gens) bool {
	return a.retries == b.retries && a.dest == b.dest && a.destGen == b.destGen && a.roomAll == b.roomAll && a.roomGen == b.roomGen && a.roomAllGen == b.roomAllGen
}

// groupState is the state of a group whose last try waits: until retryAt,
// with the backoff of its next wait, or, when held is true, until a wake of
// the waits; the generations at the start of the try; the reason of the error
// of the last try, or ""; and the pass that last saw it.
type groupState struct {
	retryAt time.Time
	backoff time.Duration
	held    bool
	gens    gens
	reason  string
	pass    uint64
}

// backoff is a backoff of the summary of the waits of the groups without a
// state: until retryAt, with the backoff of its next wait, the generations at
// the start of the try that started it, and the pass of that try. set is
// false when no try started it.
type backoff struct {
	retryAt time.Time
	backoff time.Duration
	gens    gens
	pass    uint64
	set     bool
}

// wait starts the backoff at now for a try of the pass pass that started at
// gs: from RetryMin when a wake ended the last one, and twice the last one
// otherwise, up to RetryMax. A backoff that a try of the same pass started
// stays as it is.
func (b *backoff) wait(now time.Time, gs gens, pass uint64) {
	if b.set && b.pass == pass {
		return
	}
	if !b.set || !b.gens.same(gs) {
		b.backoff = RetryMin
	} else {
		b.backoff = min(2*b.backoff, RetryMax)
	}
	b.gens, b.retryAt, b.pass, b.set = gs, now.Add(b.backoff), pass, true
}

// waitKind is why the last try of a group waits.
type waitKind uint8

const (
	// waitBackoff waits for the backoff of an error.
	waitBackoff waitKind = iota
	// waitPaused waits for the wake of a RESUME OUTBOX, because the receiver
	// held the delivery back.
	waitPaused
	// waitFenced waits for the wake of an unfence of the receiver.
	waitFenced
	// waitGate waits for the wake of the SendGate, which stopped the sends of
	// the sender or of the receiver, or has a send of the group in flight.
	waitGate
)

// overflow is the summary of the waits of the groups of a shard that have no
// state: the wait for a wake of the held groups when paused is true, the
// waits for a wake of the fenced receivers, the backoffs by the shard of the
// receiver in the order of the engine, and the backoffs by the bucket of the
// room. used is false while it is empty.
type overflow struct {
	used      bool
	paused    bool
	pausedGen uint64
	fenced    map[keyspace.Tenant]uint64
	dests     []backoff
	buckets   *[roomBuckets]backoff
}

// New constructs an Engine for cfg and creates its SendGate wired to Wake.
func New(cfg Config) *Engine {
	e := &Engine{
		transport:     cfg.Transport,
		committer:     cfg.Committer,
		placement:     cfg.Placement,
		executor:      cfg.Executor,
		clock:         cfg.Clock,
		logger:        cfg.Logger,
		stopOnFailure: cfg.StopOnFailure,
		activeMax:     maxActiveGroupsPerShard,
		senders:       make(map[ids.ShardID]*sender, len(cfg.Shards)),
		order:         make([]*sender, 0, len(cfg.Shards)),
		index:         make(map[ids.ShardID]int, len(cfg.Shards)),
		destGens:      make([]atomic.Uint64, len(cfg.Shards)),
	}
	e.gate = NewSendGate(e.Wake)
	for i, sh := range cfg.Shards {
		id := sh.ID()
		s := &sender{
			shard: sh,
			shared: senderShared{
				groups: map[outboxkey.OutboxGroup]*groupState{},
				logged: map[ids.ObjectID]uint64{},
			},
		}
		e.senders[id] = s
		e.order = append(e.order, s)
		e.index[id] = i
	}
	return e
}

// Gate returns the SendGate owned by e.
func (e *Engine) Gate() *SendGate { return e.gate }

// Transport returns the current Transport. Callers must only swap the
// transport when delivery and upkeep tasks are not running.
func (e *Engine) Transport() Transport { return e.transport }

// SetTransport replaces the Transport. Callers must call it before Register
// or while delivery and upkeep tasks are idle.
func (e *Engine) SetTransport(t Transport) { e.transport = t }

// SetActiveMax lowers or sets the per-shard active group state bound. Callers
// must call it before the first delivery.
func (e *Engine) SetActiveMax(n int) { e.activeMax = n }

// Register registers the delivery task of each Data Shard and the upkeep
// task, and runs a pass of each.
func (e *Engine) Register() {
	for _, s := range e.order {
		name := "outbox delivery " + string(s.shard.ID())
		s.task.Store(e.executor.Register(name, background.Autonomous, func(ctx context.Context) (background.Next, error) {
			return e.deliverStep(ctx, s)
		}, e.stopOnFailure))
	}
	e.upkeepTask.Store(e.executor.Register("outbox upkeep", background.Maintenance, e.upkeepStep, e.stopOnFailure))
	e.WakeRetry()
}

// Close closes the registered delivery and upkeep tasks.
func (e *Engine) Close() error {
	var err error
	for _, s := range e.order {
		if t := s.task.Load(); t != nil {
			err = errors.Join(err, closeTask("outbox delivery "+string(s.shard.ID()), t))
		}
	}
	if t := e.upkeepTask.Load(); t != nil {
		err = errors.Join(err, closeTask("outbox upkeep", t))
	}
	return err
}

func closeTask(name string, t *background.Task) error {
	if err := t.Close(); err != nil && !errors.Is(err, context.Canceled) {
		return fmt.Errorf("close the background task %s: %w", name, err)
	}
	return nil
}

// wake makes the delivery of s run a pass, and another pass after a pass in
// progress. It does not wait.
func (s *sender) wake() {
	s.wakes.Add(1)
	if t := s.task.Load(); t != nil {
		t.Wake()
	}
}

// mark sets the bit of the bucket b in waiting.
func (s *sender) mark(b int) {
	if b >= 0 {
		s.waiting[b/64].Or(1 << (b % 64))
	}
}

// waits reports whether the bit of the bucket b is set in waiting.
func (s *sender) waits(b int) bool {
	return s.waiting[b/64].Load()&(1<<(b%64)) != 0
}

// Wake makes the delivery of each shard run a pass, and ends the waits of the
// groups for a wake. It does not wait.
func (e *Engine) Wake() {
	for _, s := range e.order {
		s.held.Add(1)
		s.wake()
	}
}

// WakeRetry wakes the delivery of each shard, ends the waits of the groups
// for a wake and their backoffs, and wakes the upkeep.
func (e *Engine) WakeRetry() {
	for _, s := range e.order {
		s.retries.Add(1)
		s.held.Add(1)
		s.wake()
	}
	e.WakeUpkeep()
}

// WakeEmit wakes the delivery of shardID after a commit added events to its
// outbox.
func (e *Engine) WakeEmit(shardID ids.ShardID) {
	if s, ok := e.senders[shardID]; ok {
		s.wake()
	}
}

// WakeShard ends the backoffs of the groups of shardID and of the groups
// whose receiver it holds, after the shard can commit again, ends the waits
// of the groups for a wake, wakes the delivery of each shard, and wakes the
// upkeep. It does not wait.
func (e *Engine) WakeShard(shardID ids.ShardID) {
	if i, ok := e.index[shardID]; ok {
		e.destGens[i].Add(1)
		e.order[i].retries.Add(1)
	}
	for _, s := range e.order {
		s.held.Add(1)
		s.wake()
	}
	e.WakeUpkeep()
}

// WakeDiskRecovered wakes delivery after the disk of shardID has room again,
// as WakeShard does.
func (e *Engine) WakeDiskRecovered(shardID ids.ShardID) {
	e.WakeShard(shardID)
}

// WakeAllDiskRecovered wakes delivery after the disk of each Data Shard has
// room again.
func (e *Engine) WakeAllDiskRecovered() {
	for _, s := range e.order {
		e.WakeShard(s.shard.ID())
	}
}

// Room is where a commit can leave room for the events of EMIT ASYNC INTO: in
// Target on the shard Shard, for the receiver Tenant, or for each receiver of
// the shard when AnyTenant is true. The shard of a receiver follows from the
// receiver, so a room of one receiver goes by the receiver and the target
// alone.
type Room struct {
	Shard     ids.ShardID
	Target    ids.ObjectID
	Tenant    keyspace.Tenant
	AnyTenant bool
}

// RoomOf returns the Room that op, committed on shardID, can leave for the
// events of EMIT ASYNC INTO: a settlement of an event of a Queue and a
// TRUNCATE or a PURGE TENANT of a Stream or a Queue, in the target for the
// tenant of the operation, and an expiry of the events of a Stream, in the
// Stream for each receiver of shardID. ok is false for any other operation,
// such as a settlement of an event of a Stream, whose events stay after their
// Consumers settle them.
func RoomOf(shardID ids.ShardID, op commitrequest.StreamOp) (Room, bool) {
	switch op := op.(type) {
	case commitrequest.ConsumerSettle:
		if op.Consumer != op.Stream {
			return Room{}, false
		}
		return Room{Shard: shardID, Target: op.Stream, Tenant: op.Tenant}, true
	case commitrequest.StreamTruncate:
		return Room{Shard: shardID, Target: op.Stream, Tenant: op.Tenant}, true
	case commitrequest.StreamPurgeTenant:
		return Room{Shard: shardID, Target: op.Stream, Tenant: keyspace.ForTenant(op.TenantTypeID, op.Tenant)}, true
	case commitrequest.StreamExpire:
		return Room{Shard: shardID, Target: op.Stream, AnyTenant: true}, true
	}
	return Room{}, false
}

// bucket returns the bucket of the room.
func (r Room) bucket() int {
	if r.AnyTenant {
		return roomAllBucket(r.Shard, r.Target)
	}
	return roomBucket(r.Tenant, r.Target)
}

// The constants of the FNV-1a hash of 64 bits, which gives the buckets of the
// room the same groups on every run.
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
	return int(fnvUint(h, uint64(target)) % roomBuckets)
}

// roomAllBucket returns the bucket of the room of the target target for each
// receiver of shardID.
func roomAllBucket(shardID ids.ShardID, target ids.ObjectID) int {
	return int(fnvUint(fnvString(fnvUint(fnvOffset, 2), string(shardID)), uint64(target)) % roomBuckets)
}

// WakeRoom ends the backoffs of the bucket of r, after a commit that can
// leave room in a target, and wakes the delivery of each shard that has a
// group in that bucket. It does not wait.
func (e *Engine) WakeRoom(r Room) {
	b := r.bucket()
	e.roomGens[b].Add(1)
	for _, s := range e.order {
		if s.waits(b) {
			s.wake()
		}
	}
}

// WakeUpkeep makes the upkeep run a pass. It does not wait.
func (e *Engine) WakeUpkeep() {
	e.upkeepWakes.Add(1)
	if t := e.upkeepTask.Load(); t != nil {
		t.Wake()
	}
}

// Reset drops the shared state that e keeps of shardID, whose state changed
// under it: a term started or ended, or the shard installed a snapshot. It
// leaves deliveryPassCursor untouched.
func (e *Engine) Reset(shardID ids.ShardID) {
	s, ok := e.senders[shardID]
	if !ok {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.shared.cursor, s.shared.retireCursor, s.shared.swept, s.shared.sweptHour = nil, nil, false, 0
	clear(s.shared.groups)
	clear(s.shared.logged)
	s.shared.over = overflow{}
	for i := range s.waiting {
		s.waiting[i].Store(0)
	}
}

// LastError returns the reason of the error of the last try of the group g of
// shardID, when its last try waits for an error and the delivery keeps the
// state of the group.
func (e *Engine) LastError(shardID ids.ShardID, g outboxkey.OutboxGroup) (string, bool) {
	s, ok := e.senders[shardID]
	if !ok {
		return "", false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.shared.groups[g]
	if !ok || st.reason == "" {
		return "", false
	}
	return st.reason, true
}

// WakeCounts returns the wake counter of each shard's delivery task and the
// wake counter of the upkeep task.
func (e *Engine) WakeCounts() (shards map[ids.ShardID]uint64, upkeep uint64) {
	out := make(map[ids.ShardID]uint64, len(e.order))
	for _, s := range e.order {
		out[s.shard.ID()] = s.wakes.Load()
	}
	return out, e.upkeepWakes.Load()
}

// WaitsForRoom reports whether shardID's waiting bitset marks the bucket of r.
func (e *Engine) WaitsForRoom(shardID ids.ShardID, r Room) bool {
	s, ok := e.senders[shardID]
	if !ok {
		return false
	}
	return s.waits(r.bucket())
}

// ShardSummary returns a snapshot of shardID's delivery state and pass
// cursor. Callers must only invoke it when the executor is stopped or between
// stepped calls.
func (e *Engine) ShardSummary(shardID ids.ShardID) ShardSummary {
	s, ok := e.senders[shardID]
	if !ok {
		return ShardSummary{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var backoffs []time.Time
	for _, b := range s.shared.over.dests {
		if b.set {
			backoffs = append(backoffs, b.retryAt)
		}
	}
	if s.shared.over.buckets != nil {
		for _, b := range s.shared.over.buckets {
			if b.set {
				backoffs = append(backoffs, b.retryAt)
			}
		}
	}
	return ShardSummary{
		Groups:       len(s.shared.groups),
		OverflowUsed: s.shared.over.used,
		Backoffs:     backoffs,
		Pass:         s.pass.pass,
		InPass:       s.pass.inPass,
		Cursor:       bytes.Clone(s.shared.cursor),
	}
}

// UpkeepProgress returns the upkeep task's pass cursor. Callers must only
// invoke it when the executor is stopped or between stepped calls.
func (e *Engine) UpkeepProgress() (inPass bool, shard int) {
	return e.upkeep.inPass, e.upkeep.shard
}

// deliverStep is the step of the delivery of s. It sends one group, or reads
// the next keys of the groups of the shard. At the end of the groups, the
// task has work at once when the pass moved an event, a wake came during it,
// or the pass dropped a summary that held groups back, and otherwise at the
// earliest end of a backoff, a time on the clock of the node.
func (e *Engine) deliverStep(ctx context.Context, s *sender) (background.Next, error) {
	cur := &s.pass
	if !cur.inPass {
		cur.inPass, cur.progress, cur.retryAll = true, false, false
		cur.seen = s.wakes.Load()
		cur.start = e.clock.Now()
		cur.pass++
	}
	if g := e.gate.Generation(); g != cur.gateGen {
		cur.gateGen = g
		s.mu.Lock()
		s.shared.cursor = nil
		s.mu.Unlock()
	}
	done, err := e.deliverOn(ctx, s)
	dropped := false
	if err != nil {
		if ctx.Err() != nil {
			return background.Next{}, ctx.Err()
		}
		if _, ok := errors.AsType[*dberr.Error](err); !ok {
			return background.Next{}, fmt.Errorf("send the events of EMIT ASYNC INTO of shard %q: %w", s.shard.ID(), err)
		}
		cur.retryAll = true
		s.mu.Lock()
		s.shared.cursor = nil
		s.mu.Unlock()
		done = true
	} else if done {
		dropped = e.finishPass(s)
	}
	if !done {
		return background.Next{More: true}, nil
	}
	cur.inPass = false
	if cur.progress || dropped || s.wakes.Load() != cur.seen {
		return background.Next{More: true}, nil
	}
	return background.Next{At: e.nextTry(s)}, nil
}

// finishPass ends the pass of s: the next pass starts at the first group, and
// the groups and the dropped targets that the pass did not see are gone. The
// summary is gone when s keeps the state of fewer than activeMax groups, and
// otherwise loses the waits for a wake that a wake ended, and the backoffs
// that ended before the pass started and that no try of the pass started
// again. The bits of waiting are those of the buckets whose wakes end a wait
// that is left. dropped is true when the summary that is gone held a wait: no
// wake and no time ends the waits of the groups that it held back.
func (e *Engine) finishPass(s *sender) (dropped bool) {
	cur := &s.pass
	s.mu.Lock()
	defer s.mu.Unlock()
	sh := &s.shared
	sh.cursor = nil
	for g, st := range sh.groups {
		if st.pass != cur.pass {
			delete(sh.groups, g)
		}
	}
	for target, pass := range sh.logged {
		if pass != cur.pass {
			delete(sh.logged, target)
		}
	}
	o := &sh.over
	if len(sh.groups) < e.activeMax {
		dropped = o.used
		*o = overflow{}
	} else {
		held := s.held.Load()
		o.paused = o.paused && o.pausedGen == held
		maps.DeleteFunc(o.fenced, func(_ keyspace.Tenant, gen uint64) bool { return gen != held })
		ended := func(b *backoff) {
			if b.set && b.pass != cur.pass && !b.retryAt.After(cur.start) {
				*b = backoff{}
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
	var bits [roomBuckets / 64]uint64
	set := func(b int) {
		if b >= 0 {
			bits[b/64] |= 1 << (b % 64)
		}
	}
	for _, st := range sh.groups {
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
// that started at gs.
func (e *Engine) woken(s *sender, gs gens) bool {
	if s.retries.Load() != gs.retries || gs.room >= 0 && e.roomGens[gs.room].Load() != gs.roomGen {
		return true
	}
	if gs.dest >= 0 && e.destGens[gs.dest].Load() != gs.destGen {
		return true
	}
	return gs.roomAll >= 0 && e.roomGens[gs.roomAll].Load() != gs.roomAllGen
}

// nextTry returns the earliest time at which a group of s that waits for no
// wake, or a backoff of its summary, ends its backoff, or the zero time when
// none waits for a time. The time is always after now. After a pass in which
// the shard failed, it is RetryMax later at most, and a backoff that ended
// does not count: the pass did not reach its group. Without a failure, a
// backoff that ended during the pass makes the time RetryMin later.
func (e *Engine) nextTry(s *sender) time.Time {
	now := e.clock.Now()
	var next time.Time
	retryAll := s.pass.retryAll
	if retryAll {
		next = now.Add(RetryMax)
	}
	consider := func(at time.Time, gs gens) {
		if at.IsZero() || e.woken(s, gs) {
			return
		}
		if !at.After(now) {
			if retryAll {
				return
			}
			at = now.Add(RetryMin)
		}
		if next.IsZero() || at.Before(next) {
			next = at
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, st := range s.shared.groups {
		if !st.held {
			consider(st.retryAt, st.gens)
		}
	}
	for _, b := range s.shared.over.dests {
		if b.set {
			consider(b.retryAt, b.gens)
		}
	}
	if s.shared.over.buckets != nil {
		for _, b := range s.shared.over.buckets {
			if b.set {
				consider(b.retryAt, b.gens)
			}
		}
	}
	return next
}

// deliverOn reads the next keys of the groups of s after the key at which the
// pass left it, and sends the first group that is due. done is true when the
// pass reached the end of the groups of the shard, or the node does not lead
// the shard.
func (e *Engine) deliverOn(ctx context.Context, s *sender) (done bool, err error) {
	sh := s.shard
	leader, err := sh.Leading()
	if err != nil {
		if de, ok := errors.AsType[*dberr.Error](err); ok && de.Reason() == reasons.LeaderUnavailable {
			return true, nil
		}
		return false, err
	}
	if err := sh.WaitApplied(ctx); err != nil {
		return false, err
	}
	s.mu.Lock()
	from := s.shared.cursor
	s.mu.Unlock()
	span := outboxkey.OutboxDestIndexAllSpan()
	if from != nil {
		span.Start = append(bytes.Clone(from), 0)
	}
	v, err := sh.View()
	if err != nil {
		return false, dberr.New(reasons.LeaderUnavailable, "the state machine stopped, so the server sends no event of EMIT ASYNC INTO")
	}
	var index [][]byte
	scanErr := v.Scan(span.Start, span.End, func(key, _ []byte) error {
		index = append(index, bytes.Clone(key))
		if len(index) == maxScanGroups {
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
	now := e.clock.Now()
	for _, key := range index {
		k, err := outboxkey.DecodeOutboxShardMetaKey(key)
		if err != nil {
			return false, err
		}
		due := e.due(s, k.Group, now)
		s.mu.Lock()
		s.shared.cursor = key
		s.mu.Unlock()
		if !due {
			continue
		}
		if src := k.Group.Src; src.HasTenant() {
			if leader.TenantFence(src) {
				// The UNFENCE TENANT wakes the delivery, so the group needs no
				// wait, and the error of its last try is not why it waits.
				e.forget(s, k.Group)
				continue
			}
		}
		return false, e.send(ctx, s, k.Group)
	}
	return len(index) < maxScanGroups, nil
}

// destIndex returns the place of the shard of the receiver dst in the order
// of the engine, or -1 when the transport does not give a shard of the node.
func (e *Engine) destIndex(dst keyspace.Tenant) int {
	id, err := e.transport.ReceiverShard(dst)
	if err != nil {
		return -1
	}
	if i, ok := e.index[id]; ok {
		return i
	}
	return -1
}

// gens marks the buckets of the room of the group g of s, whose receiver is
// on the shard dest of the order of the engine or -1, and returns the current
// generations. A try reads them before it starts, so that a wake during the
// try ends the wait that the try records.
func (e *Engine) gens(s *sender, g outboxkey.OutboxGroup, dest int) gens {
	gs := gens{dest: dest, room: roomBucket(g.Dst, g.Target), roomAll: -1}
	if dest >= 0 {
		gs.roomAll = roomAllBucket(e.order[dest].shard.ID(), g.Target)
	}
	s.mark(gs.room)
	s.mark(gs.roomAll)
	gs.held, gs.retries = s.held.Load(), s.retries.Load()
	if dest >= 0 {
		gs.destGen = e.destGens[dest].Load()
	}
	gs.roomGen = e.roomGens[gs.room].Load()
	if gs.roomAll >= 0 {
		gs.roomAllGen = e.roomGens[gs.roomAll].Load()
	}
	return gs
}

// due reports whether the group g of s is due at now: its last try waits
// neither for a wake nor for a time after now, or it has no state and the
// summary does not hold it back. It marks the state, and the target when the
// delivery logged it as dropped, as seen by the pass: a group of the target
// that waits keeps the target logged until its events are discarded.
func (e *Engine) due(s *sender, g outboxkey.OutboxGroup, now time.Time) bool {
	pass := s.pass.pass
	s.mu.Lock()
	defer s.mu.Unlock()
	sh := &s.shared
	if _, ok := sh.logged[g.Target]; ok {
		sh.logged[g.Target] = pass
	}
	st, ok := sh.groups[g]
	if ok {
		st.pass = pass
		if st.held {
			return st.gens.held != s.held.Load()
		}
		return e.woken(s, st.gens) || !now.Before(st.retryAt)
	}
	o := &sh.over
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
	// A backoff that a try of this pass started holds back no other group of
	// the pass, so that each group that shares it is tried once in each of
	// its backoffs.
	waits := func(b *backoff) bool {
		return b.set && b.pass != pass && !e.woken(s, b.gens) && now.Before(b.retryAt)
	}
	if slices.ContainsFunc(o.dests, func(b backoff) bool { return b.set }) {
		if dest := e.destIndex(g.Dst); dest >= 0 && waits(&o.dests[dest]) {
			return false
		}
	}
	return o.buckets == nil || !waits(&o.buckets[roomBucket(g.Dst, g.Target)])
}

// waited records that the last try of the group g of s, which started at the
// generations gs, waits for w, for the reason reason of its error, or for
// none with "": a group with a state waits for a wake after the start of the
// try, or for its backoff for waitBackoff. A shard that keeps the state of
// activeMax groups records the wait of another group in its summary.
func (e *Engine) waited(s *sender, g outboxkey.OutboxGroup, gs gens, w waitKind, reason string) {
	now := e.clock.Now()
	pass := s.pass.pass
	s.mu.Lock()
	defer s.mu.Unlock()
	sh := &s.shared
	st, ok := sh.groups[g]
	if !ok {
		if len(sh.groups) >= e.activeMax {
			e.overflowed(s, g, gs, w, reason, now, pass)
			return
		}
		st = &groupState{}
		sh.groups[g] = st
	}
	st.pass = pass
	st.reason = reason
	if w != waitBackoff {
		st.held, st.gens = true, gs
		return
	}
	b := backoff{retryAt: st.retryAt, backoff: st.backoff, gens: st.gens, set: !st.held && st.backoff > 0}
	b.wait(now, gs, pass)
	st.held, st.gens, st.retryAt, st.backoff = false, gs, b.retryAt, b.backoff
}

// overflowed records the wait w of the group g of s, which has no state, in
// the summary of s. A wait for the gate, which holds some senders and
// receivers alone, and a fenced receiver past the bound of the summary, wait
// for the backoff of the bucket of the group. The caller holds s.mu.
func (e *Engine) overflowed(s *sender, g outboxkey.OutboxGroup, gs gens, w waitKind, reason string, now time.Time, pass uint64) {
	o := &s.shared.over
	o.used = true
	switch {
	case w == waitFenced:
		if o.fenced == nil {
			o.fenced = map[keyspace.Tenant]uint64{}
		}
		if _, ok := o.fenced[g.Dst]; ok || len(o.fenced) < e.activeMax {
			o.fenced[g.Dst] = gs.held
			return
		}
	case w == waitPaused:
		o.paused, o.pausedGen = true, gs.held
		return
	case w == waitBackoff && gs.dest >= 0 && (reason == reasons.LeaderUnavailable.Reason() || reason == reasons.DiskFull.Reason()):
		if o.dests == nil {
			o.dests = make([]backoff, len(e.order))
		}
		gs.room, gs.roomAll, gs.roomGen, gs.roomAllGen = -1, -1, 0, 0
		o.dests[gs.dest].wait(now, gs, pass)
		return
	}
	if o.buckets == nil {
		o.buckets = new([roomBuckets]backoff)
	}
	o.buckets[gs.room].wait(now, gs, pass)
}

// forget drops the state of the group g of s, which then is due at once and
// has no error of a last try.
func (e *Engine) forget(s *sender, g outboxkey.OutboxGroup) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.shared.groups, g)
}

// batch is the first events of a group, as a send reads them: the group
// metadata, the entries and the events in the order of the group, the latest
// catalog version that built one of them, and the time after the latest
// commit time of one of them.
type batch struct {
	meta    outboxkey.OutboxGroupMeta
	entries []outboxkey.OutboxEntry
	events  []commitrequest.OutboxDeliverEvent
	catalog logentry.LSN
	after   time.Time
}

// readBatch reads the first events of the group g in the state v, at most
// maxBatchEvents events and maxBatchBytes bytes, and at least one. found is
// false when v has no such group.
func readBatch(v KVView, g outboxkey.OutboxGroup) (b batch, found bool, err error) {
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
		if len(b.entries) > 0 && size+uint64(ent.RetainedSize) > maxBatchBytes {
			return errEnough
		}
		size += uint64(ent.RetainedSize)
		positions = append(positions, k.Pos)
		b.entries = append(b.entries, ent)
		if len(b.entries) == maxBatchEvents {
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
			Payload: logentry.NewEventBytes(p.Columns), CausedBy: p.CausedBy,
		}
		if key, ok := p.OrderingKey.Get(); ok {
			ev.HasOrderingKey, ev.OrderingKey = true, logentry.NewEventText(key)
		}
		if id, ok := g.Dst.ID(); ok {
			ev.HasTenant, ev.TenantTypeID, ev.Tenant = true, g.Dst.TypeID(), id
		}
		for _, h := range p.Headers {
			ev.Headers = append(ev.Headers, logentry.StreamHeader{Name: h.Name, Value: logentry.NewEventText(h.Value)})
		}
		b.events = append(b.events, commitrequest.OutboxDeliverEvent{Pos: positions[i], OriginShardID: p.OriginShardID, Event: ev})
		b.catalog = max(b.catalog, logentry.LSN(p.CatalogVersion))
		latest = max(latest, p.EmittedAtMicros)
	}
	b.after = (latest + 1).Time()
	return b, true, nil
}

// send sends the first events of the group g of s to its receiver, and
// removes the events that the receiver decided from the outbox. A send that
// waits records why; it fails only for an error that is not an error of the
// DB, or the end of ctx. A group whose sender or receiver the SendGate stops,
// or whose send is in flight, waits for a wake, which the release of the stop
// or the end of that send gives.
func (e *Engine) send(ctx context.Context, s *sender, g outboxkey.OutboxGroup) error {
	sh := s.shard
	gs := e.gens(s, g, e.destIndex(g.Dst))
	end, ok := e.gate.Begin(g)
	if !ok {
		e.waited(s, g, gs, waitGate, "")
		return nil
	}
	defer end()
	if err := sh.WaitApplied(ctx); err != nil {
		return e.failed(ctx, s, g, gs, err)
	}
	v, err := sh.View()
	if err != nil {
		return e.failed(ctx, s, g, gs, dberr.New(reasons.LeaderUnavailable, "the state machine stopped, so the server sends no event of EMIT ASYNC INTO"))
	}
	b, found, err := readBatch(v, g)
	if err = errors.Join(err, v.Close()); err != nil || !found {
		return err
	}
	if defectOn(defectReordersGroupEvents) {
		reverseBatch(&b)
	}
	if defectOn(defectSkipsHLCAdvance) {
		b.after = time.Time{}
	}
	rcpt, err := e.transport.Deliver(ctx, Send{Group: g, Kind: b.meta.TargetKind, Name: targetQualifiedIdent(b.meta.TargetSchema, b.meta.TargetName), Catalog: b.catalog, After: b.after, Events: b.events})
	if err != nil {
		return e.failed(ctx, s, g, gs, err)
	}
	if rcpt.Dropped {
		return e.discard(ctx, s, g, gs, b.meta)
	}
	acks := make([]commitrequest.OutboxAckEvent, 0, len(rcpt.Outcomes))
	var t3 time.Time
outcomes:
	for i, o := range rcpt.Outcomes {
		stored := true
		switch o.Kind {
		case commitrequest.OutboxStored:
			t3 = laterOf(t3, rcpt.CommitTime)
		case commitrequest.OutboxDuplicate:
			t3 = laterOf(t3, o.CommittedAt)
		case commitrequest.OutboxCutoffDropped:
			stored = false
		case commitrequest.OutboxDeferredAfterPrefix:
			break outcomes
		}
		acks = append(acks, commitrequest.OutboxAckEvent{Pos: b.events[i].Pos, EmitHour: uint64(b.entries[i].EmitHour), EventID: b.entries[i].EventID, Stored: stored})
	}
	if len(acks) == 0 {
		// PAUSE OUTBOX holds the delivery back: the group waits for the wake
		// of a RESUME OUTBOX.
		e.waited(s, g, gs, waitPaused, "")
		return nil
	}
	after := time.Time{}
	if !t3.IsZero() {
		after = t3.Add(time.Microsecond)
	}
	testport.Stall(testport.Disk, faultOutboxAckHold)
	_, err = e.committer.CommitOutbox(ctx, sh.ID(), commitrequest.OutboxAck{Group: g, Events: acks}, after)
	if err != nil {
		return e.failed(ctx, s, g, gs, err)
	}
	s.pass.progress = true
	e.forget(s, g)
	e.WakeUpkeep()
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
// generations gs, failed with err, when err is an error of the DB, and
// returns nil. A receiver that is fenced makes the group wait for a wake, and
// any other error for its backoff. It returns err when it is the end of ctx
// or no error of the DB.
func (e *Engine) failed(ctx context.Context, s *sender, g outboxkey.OutboxGroup, gs gens, err error) error {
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
	e.waited(s, g, gs, w, de.Reason().Reason())
	return nil
}

// discard discards the events at the head of the group g of s, whose target
// meta names and the catalog no longer has, and logs outbox_event_discarded
// once for the target on the shard. The send of the group started at the
// generations gs.
func (e *Engine) discard(ctx context.Context, s *sender, g outboxkey.OutboxGroup, gs gens, meta outboxkey.OutboxGroupMeta) error {
	sh := s.shard
	ans, err := e.committer.CommitOutbox(ctx, sh.ID(), commitrequest.OutboxDiscard{Group: g, Cause: targetDroppedCause, Max: commitrequest.MaxOutboxDiscardEvents}, time.Time{})
	if err != nil {
		return e.failed(ctx, s, g, gs, err)
	}
	s.pass.progress = true
	e.forget(s, g)
	e.WakeUpkeep()
	s.mu.Lock()
	_, logged := s.shared.logged[g.Target]
	s.shared.logged[g.Target] = s.pass.pass
	s.mu.Unlock()
	if logged || ans.OutboxDiscarded == 0 || e.logger == nil {
		return nil
	}
	kind := dberr.Sprintf("STREAM")
	if meta.TargetKind == outboxkey.OutboxTargetQueue {
		kind = dberr.Sprintf("QUEUE")
	}
	shardMsg := dberr.Sprintf("unknown")
	if sn, ok := shardmap.ShardNameOf(sh.ID()); ok {
		shardMsg = dberr.Sprintf("%s", dberr.IdentOf(sn))
	}
	schemaMsg := targetSegmentMsg(meta.TargetSchema)
	nameMsg := targetSegmentMsg(meta.TargetName)
	e.logger.Log(ctx, events.OutboxEventDiscarded(shardMsg, kind, schemaMsg, nameMsg, dberr.Sprintf(targetDroppedCause)))
	return nil
}

func targetSegmentMsg(s string) dberr.Msg {
	id, ok := outboxkey.ParseTargetIdent(s)
	if !ok {
		return dberr.Sprintf("invalid")
	}
	return dberr.Sprintf("%s", dberr.IdentOf(id))
}

func targetQualifiedIdent(schema, name string) opt.Val[dberr.Ident] {
	s, okS := outboxkey.ParseTargetIdent(schema)
	n, okN := outboxkey.ParseTargetIdent(name)
	if !okS || !okN {
		return opt.None[dberr.Ident]()
	}
	return opt.Some(dberr.Qualified(dberr.IdentOf(s), dberr.IdentOf(n)))
}

// upkeepStep is the step of the upkeep. It works on one shard of the pass: it
// retires the records of one key of events to retire, or sends one
// OutboxSweep. After the last shard, the task has work at once when a wake
// came during the pass or the pass retired records, RetryMax later when a
// request of the pass failed, and at the next hour on the clock of the node
// when a shard holds what a later sweep removes. The pass after a retirement
// sees the records that it moved onto a shard that the pass had left, and
// gives that shard its next hour.
func (e *Engine) upkeepStep(ctx context.Context) (background.Next, error) {
	up := &e.upkeep
	if !up.inPass {
		up.inPass, up.shard, up.retry, up.retired, up.due = true, 0, false, false, time.Time{}
		up.seen = e.upkeepWakes.Load()
	}
	s := e.order[up.shard]
	done, err := e.upkeepOn(ctx, s)
	if err != nil {
		if ctx.Err() != nil {
			return background.Next{}, ctx.Err()
		}
		if _, ok := errors.AsType[*dberr.Error](err); !ok {
			return background.Next{}, fmt.Errorf("retire the records of the events of EMIT ASYNC INTO of shard %q: %w", s.shard.ID(), err)
		}
		up.retry = true
		done = true
	}
	if !done {
		return background.Next{More: true}, nil
	}
	s.mu.Lock()
	s.shared.retireCursor = nil
	s.mu.Unlock()
	if up.shard++; up.shard < len(e.order) {
		return background.Next{More: true}, nil
	}
	up.inPass = false
	if up.retired || e.upkeepWakes.Load() != up.seen {
		return background.Next{More: true}, nil
	}
	now := e.clock.Now()
	next := up.due
	if up.retry {
		if retry := now.Add(RetryMax); next.IsZero() || retry.Before(next) {
			next = retry
		}
	} else if next.IsZero() || next.After(now) {
		testport.Scene(sceneOutboxUpkeepQuiet)
	}
	return background.Next{At: next}, nil
}

// upkeepOn retires the records of the next key of events to retire of s after
// the key at which the pass left it, or, when s has none left, sends an
// OutboxSweep to s when s holds what one removes and the hour of the leader
// time came since the last sweep of s. done is true when s has no work left
// for the pass, or the node does not lead s.
func (e *Engine) upkeepOn(ctx context.Context, s *sender) (done bool, err error) {
	sh := s.shard
	leader, err := sh.Leading()
	if err != nil {
		if de, ok := errors.AsType[*dberr.Error](err); ok && de.Reason() == reasons.LeaderUnavailable {
			return true, nil
		}
		return false, err
	}
	if err := sh.WaitApplied(ctx); err != nil {
		return false, err
	}
	s.mu.Lock()
	from := s.shared.retireCursor
	s.mu.Unlock()
	span := outboxkey.OutboxPendingRetireSpan()
	if from != nil {
		span.Start = append(bytes.Clone(from), 0)
	}
	v, err := sh.View()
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
		s.shared.retireCursor = key
		s.mu.Unlock()
		if err := e.retire(ctx, sh, key, value); err != nil {
			if _, ok := errors.AsType[*dberr.Error](err); !ok || ctx.Err() != nil {
				return false, err
			}
			e.upkeep.retry = true
		} else {
			e.upkeep.retired = true
		}
		return false, nil
	}
	if !sweep {
		return true, nil
	}
	hour, _ := outboxkey.OutboxHour(ids.EpochMicrosOf(leader.LeaderTime()))
	if hour < math.MaxInt64/outboxkey.MicrosPerHour {
		if next := time.UnixMicro(int64(hour+1) * outboxkey.MicrosPerHour); e.upkeep.due.IsZero() || next.Before(e.upkeep.due) {
			e.upkeep.due = next
		}
	}
	s.mu.Lock()
	swept := s.shared.swept && s.shared.sweptHour >= uint64(hour)
	s.mu.Unlock()
	if swept {
		return true, nil
	}
	ans, err := e.committer.CommitOutbox(ctx, sh.ID(), commitrequest.OutboxSweep{}, time.Time{})
	if err != nil {
		return false, err
	}
	if ans.More {
		return false, nil
	}
	s.mu.Lock()
	s.shared.swept, s.shared.sweptHour = true, uint64(hour)
	s.mu.Unlock()
	return true, nil
}

// firstKey returns the first key of span in v, and its value. found is false
// when span has no key.
func firstKey(v KVView, span keyspace.Span) (key, value []byte, found bool, err error) {
	err = v.Scan(span.Start, span.End, func(k, val []byte) error {
		key, value = bytes.Clone(k), bytes.Clone(val)
		return errEnough
	})
	if err != nil && !errors.Is(err, errEnough) {
		return nil, nil, false, err
	}
	return key, value, key != nil, nil
}

// needsSweep reports whether v holds what an OutboxSweep removes at a later
// hour: the count of the live events of an hour, or a record of a retired
// event.
func needsSweep(v KVView) (bool, error) {
	_, _, found, err := firstKey(v, outboxkey.OutboxHourRefSpan())
	if err != nil || found {
		return found, err
	}
	_, _, found, err = firstKey(v, keyspace.Span{Start: keys.RetiredDedup.Tag(), End: keys.RetiredDedup.End()})
	return found, err
}

// retire retires the records of the events of the key of events to retire key
// of sh, whose value is value, on the shard of their receiver, at a time at
// or after the removal of the events from the outbox, in requests of at most
// commitrequest.MaxOutboxEvents events each, and then deletes the key.
func (e *Engine) retire(ctx context.Context, sh Shard, key, value []byte) error {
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
		if err := e.transport.Retire(ctx, k.Group.Dst, ids, after); err != nil {
			return err
		}
	}
	_, err = e.committer.CommitOutbox(ctx, sh.ID(), commitrequest.OutboxClearPendingRetire{Dst: k.Group.Dst, AckLSN: uint64(k.AckLSN)}, time.Time{})
	return err
}
