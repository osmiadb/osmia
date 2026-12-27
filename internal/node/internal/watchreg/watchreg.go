// Package watchreg owns node-wide Watch admission, atomic position-ordered
// provisional registration, per-shard and RefKV maxEnd-augmented Interval B-Tree
// matching, one-shot Kill termination, and post-apply tenant fence eviction.
//
// # Invariants
//
//   - ReserveSlot bounds concurrent reserved and active Watches across the node
//     to MaxWatches (10,000), returning SERVER_BUSY with limit =
//     "watches_in_progress" once saturated. Each returned release function is
//     idempotent.
//   - Lock ordering: Registry.mu is a leaf mutex with respect to all other
//     node locks (memlimit.Account.mu is acquired only beneath Registry.mu).
//     It is never held while calling CommitHistory, storage Views, session
//     registries, connection registries, eviction callbacks, or slot release
//     callbacks. Wake channel sends (capacity 1, non-blocking) and eviction
//     callbacks always run after releasing Registry.mu.
//   - Post-apply protocol: callers publish the storage View and append the
//     entry to CommitHistory (or RefCommitHistory) before calling
//     OnFenceApplied, OnShardApplied, OnRefApplied, or OnSnapshotRestored.
//     RegisterProvisional waits until Registry's node-wide ShardMapEpoch,
//     published shard LSN (compared only while ShardMapEpoch equals
//     BasePos.ShardMapEpoch), CatalogVersion, and (when ReadsShared,
//     SharedReads is non-empty, or BasePos.RefLSN is set) RefKV LSN are all
//     >= BasePos, then captures W_reg >= BasePos and inserts the provisional
//     watch atomically under Registry.mu.
//   - Every watchEntry terminates at most once under Registry.mu via claimed.
//     Removal unlinks all intervalRefs in amortized O(1) per registered
//     interval, removes all reverse bitmap refs from their prefix/container
//     buckets, deletes now-empty buckets from their B-Trees, updates shard
//     gauges if promoted, and removes the entry from byID, sh.watches,
//     refWatches, and byTenant.
//   - Promote exposes a still-live provisional watch in Snapshot and increments
//     osmia_watches_active and osmia_watch_read_record_bytes. A watch already
//     claimed before Promote is never exposed or counted.
//   - osmia_watch_events_total is incremented solely via RecordEvent at the
//     authoritative emission site, never on dequeue.
//   - readRecordAcct (when a Budget is provided) tracks the sum of
//     ReadRecordBytes for every registered watch from RegisterProvisional
//     through removal in removeEntryLocked. Close releases the account.
package watchreg

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// MaxWatches is the node-wide limit on concurrent reserved and active Watches.
const MaxWatches = 10_000

// Pos captures the applied position of a shard (and optionally RefKV) along
// with its catalog version and ShardMap epoch.
type Pos struct {
	LSN            logentry.LSN
	RefLSN         opt.Val[logentry.LSN]
	CatalogVersion ids.CatalogVersion
	ShardMapEpoch  ids.ShardMapEpoch
}

// Outcome is the sealed reason a Watch entry was dequeued and woken.
type Outcome interface {
	watchOutcome()
}

// OutcomeChanged reports that an applied non-catalog write overlapped a
// watched read range.
type OutcomeChanged struct{}

func (OutcomeChanged) watchOutcome() {}

// OutcomeCatalogChanged reports that an applied catalog write (0x08/0x09)
// overlapped a watched catalog range.
type OutcomeCatalogChanged struct{}

func (OutcomeCatalogChanged) watchOutcome() {}

// OutcomeHistoryOverflow reports that history could not cover the gap since
// the watch base position.
type OutcomeHistoryOverflow struct{}

func (OutcomeHistoryOverflow) watchOutcome() {}

// OutcomeSnapshotRestored reports that a shard snapshot or RefKV snapshot
// replaced state underneath the watch.
type OutcomeSnapshotRestored struct{}

func (OutcomeSnapshotRestored) watchOutcome() {}

// FenceState carries the decoded public fence ID and token digest of a
// tenant fence on a shard.
type FenceState struct {
	FenceID     fencetoken.FenceID
	TokenDigest [32]byte
}

// OutcomeFenced reports that a post-apply tenant fence transition invalidated
// the watch's fence token.
type OutcomeFenced struct {
	Tenant  tenant.Key
	Fenced  bool
	FenceID opt.Val[fencetoken.FenceID]
}

func (OutcomeFenced) watchOutcome() {}

// OutcomeKilled reports that Kill terminated the watch.
type OutcomeKilled struct{}

func (OutcomeKilled) watchOutcome() {}

// OutcomeClosed reports that Registry.Close stopped the watch.
type OutcomeClosed struct{}

func (OutcomeClosed) watchOutcome() {}

// WakeEvent is delivered once on Handle.Wake when a watch is terminated.
type WakeEvent struct {
	Outcome Outcome
	Pos     Pos
}

type eventKind int

const (
	eventChanged eventKind = iota
	eventCatalogChanged
	eventHistoryOverflow
	eventSnapshotRestored
	eventKindCount
)

var eventOutcomes = [eventKindCount]metrics.WatchOutcome{
	eventChanged:          metrics.WatchOutcomeChanged,
	eventCatalogChanged:   metrics.WatchOutcomeCatalogChanged,
	eventHistoryOverflow:  metrics.WatchOutcomeHistoryOverflow,
	eventSnapshotRestored: metrics.WatchOutcomeSnapshotRestored,
}

func eventKindOf(o Outcome) (eventKind, bool) {
	switch o.(type) {
	case OutcomeChanged:
		return eventChanged, true
	case OutcomeCatalogChanged:
		return eventCatalogChanged, true
	case OutcomeHistoryOverflow:
		return eventHistoryOverflow, true
	case OutcomeSnapshotRestored:
		return eventSnapshotRestored, true
	default:
		return 0, false
	}
}

// TenantSpec carries the tenant identity and fence token digest of a
// single-tenant Watch.
type TenantSpec struct {
	Key        tenant.Key
	TypeName   dberr.Ident
	FenceKey   keyspace.Tenant
	FenceToken fencetoken.Digest
}

// Spec holds the immutable inputs to RegisterProvisional.
type Spec struct {
	ID                 ids.WatchID
	ShardID            ids.ShardID
	BasePos            Pos
	ReadsShared        bool
	LocalReads         []commitrequest.Range
	SharedReads        []commitrequest.Range
	ReadRecordBytes    int64
	Tenant             opt.Val[TenantSpec]
	Principal          authz.Principal
	Tag                opt.Val[ids.Tag]
	StartedAt          time.Time
	Fingerprint        string
	Statement          string
	StatementTruncated bool
	Evict              func(error)
	ReleaseSlot        func()
}

// SnapshotRow is an immutable point-in-time view of one promoted Watch.
type SnapshotRow struct {
	ID                 ids.WatchID
	NodeID             string
	ShardID            ids.ShardID
	TenantType         opt.Val[dberr.Ident]
	Tenant             opt.Val[tenant.Key]
	Tag                opt.Val[ids.Tag]
	RoleNames          []authz.RoleName
	TokenName          opt.Val[authz.TokenName]
	TokenIssuerName    opt.Val[authz.IssuerName]
	Subject            opt.Val[authz.Subject]
	StartedAt          time.Time
	Fingerprint        string
	Statement          string
	StatementTruncated bool
	ReadRecordBytes    int64
	ReadsShared        bool
}

// ShardPos captures the applied LSN and catalog version of one shard (or of
// RefKV when passed as a snapshot position).
type ShardPos struct {
	LSN            logentry.LSN
	CatalogVersion ids.CatalogVersion
}

// ShardInit seeds the initial published state of one shard in Config.
type ShardInit struct {
	ID  ids.ShardID
	Pos ShardPos
}

// Config configures a Registry.
type Config struct {
	Shards            []ShardInit
	ShardMapEpoch     ids.ShardMapEpoch
	RefLSN            logentry.LSN
	RefCatalogVersion ids.CatalogVersion
	Budget            *memlimit.Budget
}

type shardState struct {
	id              ids.ShardID
	published       logentry.LSN
	catalogVer      ids.CatalogVersion
	points          intervalTree
	spans           intervalTree
	reverse         reverseIndex
	watches         map[*watchEntry]struct{}
	active          int64
	readRecordBytes int64
	events          [eventKindCount]uint64
}

type posWaiter struct {
	shardID ids.ShardID
	base    Pos
	needRef bool
	done    chan struct{}
}

type watchEntry struct {
	id                 ids.WatchID
	shard              *shardState
	needsRef           bool
	readsShared        bool
	readRecordBytes    int64
	tenant             opt.Val[TenantSpec]
	principal          authz.Principal
	tag                opt.Val[ids.Tag]
	startedAt          time.Time
	fingerprint        string
	statement          string
	statementTruncated bool
	evict              func(error)
	wakeCh             chan WakeEvent
	refs               []*intervalRef
	reverseRefs        []*reverseRef
	queued             bool
	promoted           bool
	claimed            bool
}

// Handle represents one provisionally or actively registered Watch. Its
// methods are safe for concurrent use.
type Handle struct {
	reg         *Registry
	entry       *watchEntry
	releaseOnce sync.Once
	releaseSlot func()
}

// ID returns the WatchID of h.
func (h *Handle) ID() ids.WatchID { return h.entry.id }

// Wake returns the capacity-1 channel that receives the Watch's single
// terminal WakeEvent when invalidated, fenced, killed, or closed.
func (h *Handle) Wake() <-chan WakeEvent { return h.entry.wakeCh }

// Promote transitions a still-live provisional Watch into the active state so
// it appears in Snapshot and contributes to osmia_watches_active and
// osmia_watch_read_record_bytes. It returns false if the Watch was already
// promoted or terminated.
func (h *Handle) Promote() bool {
	r := h.reg
	r.mu.Lock()
	defer r.mu.Unlock()
	if h.entry.claimed || h.entry.promoted {
		return false
	}
	h.entry.promoted = true
	h.entry.shard.active++
	h.entry.shard.readRecordBytes += h.entry.readRecordBytes
	return true
}

// Close idempotently removes h if still live, decrements gauges if promoted,
// and releases its admission slot when Spec.ReleaseSlot was supplied.
func (h *Handle) Close() {
	r := h.reg
	r.mu.Lock()
	if !h.entry.claimed {
		h.entry.claimed = true
		r.removeEntryLocked(h.entry)
	}
	r.mu.Unlock()
	if h.releaseSlot != nil {
		h.releaseOnce.Do(h.releaseSlot)
	}
}

type wakeTarget struct {
	entry *watchEntry
	ev    WakeEvent
}

type fenceTarget struct {
	entry   *watchEntry
	ts      TenantSpec
	fenceID opt.Val[fencetoken.FenceID]
	ev      WakeEvent
}

// Registry owns all node-wide Watch registration, interval matching,
// admission, snapshots, Kill, and post-apply tenant fence eviction state.
type Registry struct {
	hooks faultHooks

	// mu is a leaf mutex; see package doc for the lock ordering invariant.
	mu             sync.Mutex
	readRecordAcct *memlimit.Account
	closed         bool
	reserved       int
	shardMapEpoch  ids.ShardMapEpoch
	shards         map[ids.ShardID]*shardState
	shardOrder     []*shardState
	refPublished   logentry.LSN
	refCatalogVer  ids.CatalogVersion
	refPoints      intervalTree
	refSpans       intervalTree
	refReverse     reverseIndex
	refWatches     map[*watchEntry]struct{}
	byID           map[ids.WatchID]*watchEntry
	byTenant       map[keyspace.Tenant]map[*watchEntry]struct{}
	waiters        []*posWaiter
}

// New constructs a Registry seeded with the initial shard positions, node-wide
// ShardMap epoch, and RefKV position in cfg.
func New(cfg Config) *Registry {
	r := &Registry{
		readRecordAcct: cfg.Budget.Account(memlimit.WatchReadRecords),
		shardMapEpoch:  cfg.ShardMapEpoch,
		shards:         make(map[ids.ShardID]*shardState, len(cfg.Shards)),
		shardOrder:     make([]*shardState, 0, len(cfg.Shards)),
		refPublished:   cfg.RefLSN,
		refCatalogVer:  cfg.RefCatalogVersion,
		refWatches:     make(map[*watchEntry]struct{}),
		byID:           make(map[ids.WatchID]*watchEntry),
		byTenant:       make(map[keyspace.Tenant]map[*watchEntry]struct{}),
	}
	for _, s := range cfg.Shards {
		if _, exists := r.shards[s.ID]; exists {
			continue
		}
		st := &shardState{
			id:         s.ID,
			published:  s.Pos.LSN,
			catalogVer: s.Pos.CatalogVersion,
			watches:    make(map[*watchEntry]struct{}),
		}
		r.shards[s.ID] = st
		r.shardOrder = append(r.shardOrder, st)
	}
	return r
}

// ReserveSlot reserves one admission slot against MaxWatches. Callers release
// the slot by calling release (which is idempotent) or by passing it in
// Spec.ReleaseSlot so Handle.Close releases it.
func (r *Registry) ReserveSlot() (release func(), err error) {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil, closedErr()
	}
	if r.reserved >= MaxWatches {
		n := r.reserved
		r.mu.Unlock()
		return nil, dberr.New(
			reasons.ServerBusy,
			fmt.Sprintf("the server did not open the watch because %d watches are active on the node, at the limit of %d; retry later or connect to another node", n, MaxWatches),
			dberr.Field(reasons.MetadataLimit, "watches_in_progress"),
		)
	}
	r.reserved++
	r.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			r.mu.Lock()
			r.reserved--
			r.mu.Unlock()
		})
	}, nil
}

// RegisterProvisional waits until the node's ShardMapEpoch, the shard's
// published LSN (when ShardMapEpoch equals spec.BasePos.ShardMapEpoch),
// CatalogVersion, and (when spec.ReadsShared, spec.SharedReads is non-empty,
// or spec.BasePos.RefLSN is set) RefKV LSN are all at least spec.BasePos, then
// atomically captures W_reg >= BasePos and inserts spec's provisional
// intervals under Registry.mu.
//
// Callers for tenanted Watches must re-read live tenant fence state after
// RegisterProvisional returns to close the window where OnFenceApplied(N) ran
// before OnShardApplied(N) published the fence's LSN.
func (r *Registry) RegisterProvisional(ctx context.Context, spec Spec) (*Handle, Pos, error) {
	if spec.ID == (ids.WatchID{}) {
		return nil, Pos{}, errors.New("register watch: watch ID is zero")
	}
	if spec.ReadRecordBytes < 0 {
		return nil, Pos{}, fmt.Errorf("register watch: negative read record bytes %d", spec.ReadRecordBytes)
	}
	readsShared := spec.ReadsShared || len(spec.SharedReads) > 0
	needRef := readsShared || spec.BasePos.RefLSN.IsSome()
	for {
		if err := ctx.Err(); err != nil {
			return nil, Pos{}, err
		}
		r.hooks.onBeforeRegisterLock(spec.ShardID, spec.BasePos)
		r.mu.Lock()
		if r.closed {
			r.mu.Unlock()
			return nil, Pos{}, closedErr()
		}
		sh := r.shards[spec.ShardID]
		if sh == nil {
			r.mu.Unlock()
			return nil, Pos{}, fmt.Errorf("register watch: unknown shard %q", spec.ShardID)
		}
		if r.posReadyLocked(sh, spec.BasePos, needRef) {
			if _, exists := r.byID[spec.ID]; exists {
				r.mu.Unlock()
				return nil, Pos{}, fmt.Errorf("register watch: watch ID %s is already active", spec.ID)
			}
			wReg := r.currentPosLocked(sh, needRef)
			entry := &watchEntry{
				id:                 spec.ID,
				shard:              sh,
				needsRef:           needRef,
				readsShared:        readsShared,
				readRecordBytes:    spec.ReadRecordBytes,
				tenant:             spec.Tenant,
				principal:          spec.Principal,
				tag:                spec.Tag,
				startedAt:          spec.StartedAt,
				fingerprint:        spec.Fingerprint,
				statement:          spec.Statement,
				statementTruncated: spec.StatementTruncated,
				evict:              spec.Evict,
				wakeCh:             make(chan WakeEvent, 1),
			}
			r.insertEntryLocked(entry, sh, spec.LocalReads, spec.SharedReads)
			r.mu.Unlock()
			return &Handle{reg: r, entry: entry, releaseSlot: spec.ReleaseSlot}, wReg, nil
		}
		w := &posWaiter{
			shardID: spec.ShardID,
			base:    spec.BasePos,
			needRef: needRef,
			done:    make(chan struct{}),
		}
		r.waiters = append(r.waiters, w)
		r.mu.Unlock()
		r.hooks.onWaiterRegistered(spec.ShardID, spec.BasePos)

		select {
		case <-w.done:
		case <-ctx.Done():
			r.mu.Lock()
			r.removeWaiterLocked(w)
			r.mu.Unlock()
			return nil, Pos{}, ctx.Err()
		}
	}
}

func (r *Registry) posReadyLocked(sh *shardState, base Pos, needRef bool) bool {
	if r.shardMapEpoch < base.ShardMapEpoch {
		return false
	}
	if sh.catalogVer < base.CatalogVersion {
		return false
	}
	if r.shardMapEpoch == base.ShardMapEpoch && sh.published < base.LSN {
		return false
	}
	if needRef {
		if baseRef, ok := base.RefLSN.Get(); ok && r.refPublished < baseRef {
			return false
		}
	}
	return true
}

func (r *Registry) currentPosLocked(sh *shardState, needRef bool) Pos {
	pos := Pos{
		LSN:            sh.published,
		CatalogVersion: sh.catalogVer,
		ShardMapEpoch:  r.shardMapEpoch,
	}
	if needRef {
		pos.RefLSN = opt.Some(r.refPublished)
	}
	return pos
}

// OnShardMapEpoch advances the node-wide ShardMap epoch and wakes any
// RegisterProvisional waiters whose base position is now satisfied.
func (r *Registry) OnShardMapEpoch(epoch ids.ShardMapEpoch) {
	r.mu.Lock()
	if r.closed || epoch <= r.shardMapEpoch {
		r.mu.Unlock()
		return
	}
	r.shardMapEpoch = epoch
	ready := r.drainReadyWaitersLocked()
	r.mu.Unlock()

	closeAll(ready)
}

func (r *Registry) removeWaiterLocked(target *posWaiter) {
	idx := slices.Index(r.waiters, target)
	if idx < 0 {
		return
	}
	last := len(r.waiters) - 1
	r.waiters[idx] = r.waiters[last]
	r.waiters[last] = nil
	r.waiters = r.waiters[:last]
}

func (r *Registry) drainReadyWaitersLocked() []chan struct{} {
	var ready []chan struct{}
	kept := r.waiters[:0]
	for _, w := range r.waiters {
		sh := r.shards[w.shardID]
		if sh == nil || r.posReadyLocked(sh, w.base, w.needRef) {
			ready = append(ready, w.done)
			continue
		}
		kept = append(kept, w)
	}
	clear(r.waiters[len(kept):])
	r.waiters = kept
	return ready
}

func closeAll(chs []chan struct{}) {
	for _, ch := range chs {
		close(ch)
	}
}

func (r *Registry) insertEntryLocked(entry *watchEntry, sh *shardState, local, shared []commitrequest.Range) {
	r.byID[entry.id] = entry
	sh.watches[entry] = struct{}{}
	if entry.readsShared {
		r.refWatches[entry] = struct{}{}
	}
	if ts, ok := entry.tenant.Get(); ok {
		set := r.byTenant[ts.FenceKey]
		if set == nil {
			set = make(map[*watchEntry]struct{})
			r.byTenant[ts.FenceKey] = set
		}
		set[entry] = struct{}{}
	}
	for _, rng := range local {
		r.insertRangeLocked(entry, &sh.points, &sh.spans, &sh.reverse, rng)
	}
	for _, rng := range shared {
		r.insertRangeLocked(entry, &r.refPoints, &r.refSpans, &r.refReverse, rng)
	}
	r.readRecordAcct.Add(entry.readRecordBytes)
}

func (r *Registry) insertRangeLocked(entry *watchEntry, points, spans *intervalTree, reverse *reverseIndex, rng commitrequest.Range) {
	if rng.ReverseRows != nil && rng.ReversePrefix != nil {
		if ref := reverse.insert(entry, rng.ReversePrefix, rng.ReverseRows); ref != nil {
			entry.reverseRefs = append(entry.reverseRefs, ref)
		}
		return
	}
	kr := keyRange{Lower: rng.Lower, Upper: rng.Upper}
	if isEmptyRange(kr) {
		return
	}
	owned := cloneRange(kr)
	tree := spans
	if isPointRange(owned) {
		tree = points
	}
	ref := &intervalRef{entry: entry, tree: tree}
	bucket := tree.upsertBucket(owned)
	bucket.appendRef(ref)
	entry.refs = append(entry.refs, ref)
}

func (r *Registry) removeEntryLocked(entry *watchEntry) {
	delete(r.byID, entry.id)
	delete(entry.shard.watches, entry)
	if entry.readsShared {
		delete(r.refWatches, entry)
	}
	if ts, ok := entry.tenant.Get(); ok {
		if set := r.byTenant[ts.FenceKey]; set != nil {
			delete(set, entry)
			if len(set) == 0 {
				delete(r.byTenant, ts.FenceKey)
			}
		}
	}
	for _, ref := range entry.refs {
		bucket := ref.bucket
		if bucket != nil && bucket.unlinkRef(ref) {
			ref.tree.deleteBucket(bucket)
		}
		ref.entry = nil
		ref.tree = nil
	}
	entry.refs = nil
	for _, rref := range entry.reverseRefs {
		if rref.idx != nil {
			rref.idx.remove(rref)
		}
	}
	entry.reverseRefs = nil
	if entry.promoted {
		entry.shard.active--
		entry.shard.readRecordBytes -= entry.readRecordBytes
		entry.promoted = false
	}
	r.readRecordAcct.Add(-entry.readRecordBytes)
}

func (r *Registry) claimWithOutcomeLocked(entry *watchEntry) bool {
	if entry.claimed {
		return false
	}
	entry.claimed = true
	r.removeEntryLocked(entry)
	return true
}

// OnShardApplied advances shardID's published position, matches writes against
// shardID's Interval B-Trees, wakes ready RegisterProvisional waiters, and
// sends non-blocking WakeEvents after releasing Registry.mu.
func (r *Registry) OnShardApplied(shardID ids.ShardID, pos ShardPos, writes []commitrequest.Range) {
	r.hooks.onBeforeApplyLock(shardID, pos.LSN)
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	sh := r.shards[shardID]
	if sh == nil {
		r.mu.Unlock()
		return
	}
	sh.published = max(sh.published, pos.LSN)
	sh.catalogVer = max(sh.catalogVer, pos.CatalogVersion)
	var visits int
	wakes := r.matchTreesLocked(&sh.points, &sh.spans, &sh.reverse, writes, &visits, func(e *watchEntry) Pos {
		return r.currentPosLocked(e.shard, e.needsRef)
	})
	ready := r.drainReadyWaitersLocked()
	r.mu.Unlock()

	r.hooks.recordMatchVisits(visits)
	closeAll(ready)
	sendWakes(wakes)
	sceneShardApplied()
}

// OnRefApplied advances RefKV's published position, matches writes against the
// shared Interval B-Trees, wakes ready RegisterProvisional waiters, and sends
// non-blocking WakeEvents after releasing Registry.mu.
func (r *Registry) OnRefApplied(lsn logentry.LSN, catalogVer ids.CatalogVersion, writes []commitrequest.Range) {
	r.hooks.onBeforeRefApplyLock(lsn)
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	r.refPublished = max(r.refPublished, lsn)
	r.refCatalogVer = max(r.refCatalogVer, catalogVer)
	var visits int
	wakes := r.matchTreesLocked(&r.refPoints, &r.refSpans, &r.refReverse, writes, &visits, func(e *watchEntry) Pos {
		pos := r.currentPosLocked(e.shard, true)
		if r.refCatalogVer > pos.CatalogVersion {
			pos.CatalogVersion = r.refCatalogVer
		}
		return pos
	})
	ready := r.drainReadyWaitersLocked()
	r.mu.Unlock()

	r.hooks.recordMatchVisits(visits)
	closeAll(ready)
	sendWakes(wakes)
	sceneRefApplied()
}

func (r *Registry) matchTreesLocked(points, spans *intervalTree, reverse *reverseIndex, writes []commitrequest.Range, visits *int, posOf func(*watchEntry) Pos) []wakeTarget {
	if len(writes) == 0 {
		return nil
	}
	var catWrites, dataWrites []commitrequest.Range
	for _, w := range writes {
		if isEmptyRange(keyRange{Lower: w.Lower, Upper: w.Upper}) {
			continue
		}
		if isCatalogRange(w) {
			catWrites = append(catWrites, w)
		} else {
			dataWrites = append(dataWrites, w)
		}
	}
	var wakes []wakeTarget
	collect := func(batch []commitrequest.Range, outcome Outcome) {
		if len(batch) == 0 {
			return
		}
		var hits []*watchEntry
		for _, w := range batch {
			kr := keyRange{Lower: w.Lower, Upper: w.Upper}
			pt := isPointRange(kr)
			points.collectPointsInRange(kr, visits, func(b *intervalBucket) {
				hits = appendBucketHits(hits, b)
			})
			spans.collectOverlapping(kr, visits, func(b *intervalBucket) {
				hits = appendBucketHits(hits, b)
			})
			reverse.match(kr, pt, visits, func(entry *watchEntry) {
				if entry.queued {
					return
				}
				entry.queued = true
				hits = append(hits, entry)
			})
		}
		for _, entry := range hits {
			entry.queued = false
			pos := posOf(entry)
			if r.claimWithOutcomeLocked(entry) {
				wakes = append(wakes, wakeTarget{entry: entry, ev: WakeEvent{Outcome: outcome, Pos: pos}})
			}
		}
	}
	collect(catWrites, OutcomeCatalogChanged{})
	collect(dataWrites, OutcomeChanged{})
	return wakes
}

func appendBucketHits(hits []*watchEntry, b *intervalBucket) []*watchEntry {
	for ref := b.head; ref != nil; ref = ref.next {
		if ref.entry.queued {
			continue
		}
		ref.entry.queued = true
		hits = append(hits, ref.entry)
	}
	return hits
}

func isCatalogRange(r commitrequest.Range) bool {
	return overlapsKind(r.Lower, r.Upper, keys.Descriptor) || overlapsKind(r.Lower, r.Upper, keys.Name)
}

func overlapsKind(lower, upper []byte, k keys.Kind) bool {
	return bytes.Compare(lower, k.End()) < 0 && (upper == nil || bytes.Compare(k.Tag(), upper) < 0)
}

// OnSnapshotRestored advances shardID's published position (and RefKV's when
// refPos is present) after a snapshot install, dequeues affected watches with
// OutcomeSnapshotRestored, wakes ready RegisterProvisional waiters, and sends
// WakeEvents after releasing Registry.mu.
func (r *Registry) OnSnapshotRestored(shardID ids.ShardID, pos ShardPos, refPos opt.Val[ShardPos]) {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	sh := r.shards[shardID]
	if sh == nil {
		r.mu.Unlock()
		return
	}
	sh.published = max(sh.published, pos.LSN)
	sh.catalogVer = max(sh.catalogVer, pos.CatalogVersion)
	rp, refRestored := refPos.Get()
	if refRestored {
		r.refPublished = max(r.refPublished, rp.LSN)
		r.refCatalogVer = max(r.refCatalogVer, rp.CatalogVersion)
	}
	var affected []*watchEntry
	for e := range sh.watches {
		affected = append(affected, e)
	}
	if refRestored {
		for e := range r.refWatches {
			if e.shard != sh {
				affected = append(affected, e)
			}
		}
	}
	wakes := make([]wakeTarget, 0, len(affected))
	for _, entry := range affected {
		evPos := r.currentPosLocked(entry.shard, entry.needsRef)
		if refRestored && r.refCatalogVer > evPos.CatalogVersion {
			evPos.CatalogVersion = r.refCatalogVer
		}
		if r.claimWithOutcomeLocked(entry) {
			wakes = append(wakes, wakeTarget{
				entry: entry,
				ev:    WakeEvent{Outcome: OutcomeSnapshotRestored{}, Pos: evPos},
			})
		}
	}
	ready := r.drainReadyWaitersLocked()
	r.mu.Unlock()

	closeAll(ready)
	sendWakes(wakes)
}

// OnFenceApplied evaluates a post-apply tenant fence mutation for kt on
// shardID against every registered watch for kt using commitrequest.DecideFence
// and invokes eviction callbacks after releasing Registry.mu.
func (r *Registry) OnFenceApplied(shardID ids.ShardID, kt keyspace.Tenant, fence opt.Val[FenceState]) {
	if defectIgnoresFenceApply() {
		return
	}
	cur, fenced := fence.Get()
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	set := r.byTenant[kt]
	if len(set) == 0 {
		r.mu.Unlock()
		return
	}
	evicts := r.collectFenceEvictionsLocked(shardID, set, cur, fenced)
	r.mu.Unlock()

	r.dispatchFenceEvictions(evicts)
}

// OnShardFencesReplaced evaluates the full replacement fence map of shardID
// (such as after snapshot install or range deletion over tenant_fence) against
// every tenanted watch on shardID using commitrequest.DecideFence and invokes
// eviction callbacks after releasing Registry.mu.
func (r *Registry) OnShardFencesReplaced(shardID ids.ShardID, fences map[keyspace.Tenant]FenceState) {
	if defectIgnoresFenceApply() {
		return
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	sh := r.shards[shardID]
	if sh == nil || len(sh.watches) == 0 {
		r.mu.Unlock()
		return
	}
	var evicts []fenceTarget
	for entry := range sh.watches {
		ts, ok := entry.tenant.Get()
		if !ok {
			continue
		}
		cur, fenced := fences[ts.FenceKey]
		if target, evicted := r.evalFenceLocked(entry, ts, cur, fenced); evicted {
			evicts = append(evicts, target)
		}
	}
	r.mu.Unlock()

	r.dispatchFenceEvictions(evicts)
}

func (r *Registry) collectFenceEvictionsLocked(shardID ids.ShardID, set map[*watchEntry]struct{}, cur FenceState, fenced bool) []fenceTarget {
	var evicts []fenceTarget
	for entry := range set {
		if entry.shard.id != shardID {
			continue
		}
		ts, ok := entry.tenant.Get()
		if !ok {
			continue
		}
		if target, evicted := r.evalFenceLocked(entry, ts, cur, fenced); evicted {
			evicts = append(evicts, target)
		}
	}
	return evicts
}

func (r *Registry) evalFenceLocked(entry *watchEntry, ts TenantSpec, cur FenceState, fenced bool) (fenceTarget, bool) {
	_, err := commitrequest.DecideFence(
		keyspace.TenantFence{TokenDigest: cur.TokenDigest},
		fenced,
		commitrequest.FencePrecondition{Token: ts.FenceToken},
		commitrequest.FenceTransition{},
	)
	if err == nil {
		return fenceTarget{}, false
	}
	rej, ok := errors.AsType[*commitrequest.FenceRejected](err)
	if !ok {
		return fenceTarget{}, false
	}
	var fenceID opt.Val[fencetoken.FenceID]
	if rej.Fenced {
		fenceID = opt.Some(cur.FenceID)
	}
	outcome := OutcomeFenced{Tenant: ts.Key, Fenced: rej.Fenced, FenceID: fenceID}
	evPos := r.currentPosLocked(entry.shard, entry.needsRef)
	if !r.claimWithOutcomeLocked(entry) {
		return fenceTarget{}, false
	}
	return fenceTarget{
		entry:   entry,
		ts:      ts,
		fenceID: fenceID,
		ev:      WakeEvent{Outcome: outcome, Pos: evPos},
	}, true
}

func (r *Registry) dispatchFenceEvictions(evicts []fenceTarget) {
	for _, t := range evicts {
		fenceErr := formatFenceErr(t.ts, t.fenceID)
		if t.entry.evict != nil {
			t.entry.evict(fenceErr)
		}
		select {
		case t.entry.wakeCh <- t.ev:
		default:
		}
		sceneFenceEvicted()
	}
}

func formatFenceErr(ts TenantSpec, fenceID opt.Val[fencetoken.FenceID]) error {
	fields := []dberr.FieldValue{
		dberr.FieldIdent(reasons.MetadataTenantType, ts.TypeName),
		dberr.FieldIdent(reasons.MetadataTenant, dberr.IdentOf(ts.Key)),
	}
	if fid, ok := fenceID.Get(); ok {
		fields = append(fields, dberr.FieldIdent(reasons.MetadataFenceId, dberr.IdentOf(fid)))
		return dberr.New(
			reasons.TenantFenced,
			"the tenant is fenced, and the fence_token of the watch does not match the fence; send it again with the matching fence_token, or after UNFENCE TENANT",
			fields...,
		)
	}
	return dberr.New(
		reasons.TenantFenced,
		"the tenant is not fenced with the fence_token of the watch; send it again without fence_token",
		fields...,
	)
}

func sendWakes(wakes []wakeTarget) {
	for _, w := range wakes {
		select {
		case w.entry.wakeCh <- w.ev:
		default:
		}
	}
}

// Kill atomically claims one-shot termination for a promoted watch against
// concurrent invalidations, fence evictions, snapshots, and Close. Provisional
// watches (not yet promoted) are left untouched and Kill returns false.
func (r *Registry) Kill(id ids.WatchID) bool {
	if id == (ids.WatchID{}) {
		return false
	}
	r.mu.Lock()
	entry := r.byID[id]
	if entry == nil || !entry.promoted {
		r.mu.Unlock()
		return false
	}
	evPos := r.currentPosLocked(entry.shard, entry.needsRef)
	if !r.claimWithOutcomeLocked(entry) {
		r.mu.Unlock()
		return false
	}
	r.mu.Unlock()

	if entry.evict != nil {
		entry.evict(dberr.New(reasons.QueryKilled, "the watch was stopped by KILL WATCH"))
	}
	select {
	case entry.wakeCh <- WakeEvent{Outcome: OutcomeKilled{}, Pos: evPos}:
	default:
	}
	return true
}

// Snapshot returns immutable rows for all promoted, live Watches sorted by
// (StartedAt truncated to microseconds, ID).
func (r *Registry) Snapshot(nodeID string) []SnapshotRow {
	r.mu.Lock()
	out := make([]SnapshotRow, 0, len(r.byID))
	for _, entry := range r.byID {
		if !entry.promoted || entry.claimed {
			continue
		}
		var tenantType opt.Val[dberr.Ident]
		var tenantKey opt.Val[tenant.Key]
		if ts, ok := entry.tenant.Get(); ok {
			tenantType = opt.Some(ts.TypeName)
			tenantKey = opt.Some(ts.Key)
		}
		out = append(out, SnapshotRow{
			ID:                 entry.id,
			NodeID:             nodeID,
			ShardID:            entry.shard.id,
			TenantType:         tenantType,
			Tenant:             tenantKey,
			Tag:                entry.tag,
			RoleNames:          entry.principal.Roles(),
			TokenName:          entry.principal.TokenName(),
			TokenIssuerName:    entry.principal.IssuerName(),
			Subject:            entry.principal.Subject(),
			StartedAt:          entry.startedAt,
			Fingerprint:        entry.fingerprint,
			Statement:          entry.statement,
			StatementTruncated: entry.statementTruncated,
			ReadRecordBytes:    entry.readRecordBytes,
			ReadsShared:        entry.readsShared,
		})
	}
	r.mu.Unlock()

	slices.SortFunc(out, func(a, b SnapshotRow) int {
		am := ids.EpochMicrosOf(a.StartedAt.Truncate(time.Microsecond))
		bm := ids.EpochMicrosOf(b.StartedAt.Truncate(time.Microsecond))
		if c := cmp.Compare(am, bm); c != 0 {
			return c
		}
		ab, bb := a.ID.Bytes(), b.ID.Bytes()
		return bytes.Compare(ab[:], bb[:])
	})
	return out
}

// RecordEvent increments osmia_watch_events_total for shardID and outcome when
// outcome is one of the four metric outcomes.
func (r *Registry) RecordEvent(shardID ids.ShardID, outcome Outcome) {
	ek, ok := eventKindOf(outcome)
	if !ok {
		return
	}
	r.mu.Lock()
	if sh := r.shards[shardID]; sh != nil {
		sh.events[ek]++
	}
	r.mu.Unlock()
}

// MetricsSnapshot returns per-shard Watch gauges and non-zero event counters.
func (r *Registry) MetricsSnapshot() metrics.Watches {
	r.mu.Lock()
	defer r.mu.Unlock()
	shards := make([]metrics.WatchShard, 0, len(r.shardOrder))
	var events []metrics.WatchEvent
	for _, sh := range r.shardOrder {
		shards = append(shards, metrics.WatchShard{
			ShardID:         sh.id,
			Active:          sh.active,
			ReadRecordBytes: sh.readRecordBytes,
		})
		for i, count := range sh.events {
			if count > 0 {
				events = append(events, metrics.WatchEvent{
					ShardID: sh.id,
					Outcome: eventOutcomes[i],
					Count:   count,
				})
			}
		}
	}
	return metrics.Watches{Shards: shards, Events: events}
}

// Close marks the registry closed, unblocks all RegisterProvisional waiters,
// claims all remaining live Watches, and sends OutcomeClosed after releasing
// Registry.mu. Subsequent Close calls are no-ops.
func (r *Registry) Close() {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	r.closed = true
	ready := make([]chan struct{}, len(r.waiters))
	for i, w := range r.waiters {
		ready[i] = w.done
	}
	clear(r.waiters)
	r.waiters = nil
	wakes := make([]wakeTarget, 0, len(r.byID))
	for _, entry := range r.byID {
		evPos := r.currentPosLocked(entry.shard, entry.needsRef)
		if r.claimWithOutcomeLocked(entry) {
			wakes = append(wakes, wakeTarget{
				entry: entry,
				ev:    WakeEvent{Outcome: OutcomeClosed{}, Pos: evPos},
			})
		}
	}
	r.readRecordAcct.Close()
	r.mu.Unlock()

	closeAll(ready)
	sendWakes(wakes)
}

func closedErr() error {
	return dberr.New(reasons.LeaderUnavailable, "the node stopped")
}
