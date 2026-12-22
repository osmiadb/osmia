// Package session tracks authenticated streaming RPCs (Transaction and Consume)
// against the latest notified auth catalog snapshot and credential expiry
// timestamps.
//
// # Invariants
//
//   - All fields of Registry are unexported so hub packages holding *Registry
//     expose no internal state, map, heap, or synchronization primitive.
//   - latestSnap and latestVer advance monotonically in OnCatalogApplied under
//     mu. SeedSnapshot fills latestSnap only while latestVer is 0 so a late
//     seed never overwrites a notified snapshot.
//   - RegisterStream holds mu across VerifyLiveCredential, the optional
//     recheck callback, and map/heap insertion so no revocation or rotation
//     delivered via OnCatalogApplied can slip between verification and
//     registration.
//   - Every eviction callback and task.Schedule call runs after mu is
//     released, preventing lock inversion with conns or background.Executor.
//   - Each registered entry is evicted at most once; calling unregister after
//     eviction (or multiple times) is a no-op.
package session

import (
	"context"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/heapx"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
)

const expiryTaskName = "session expiry"

var _ authz.CatalogObserver = (*Registry)(nil)

type entry struct {
	id        uint64
	principal authz.Principal
	tokenID   opt.Val[ids.ObjectID]
	expiresAt time.Time
	evict     func(error)
	recheck   func(auth.LivePrincipal) error
	heapIdx   int
	removed   bool
}

type eviction struct {
	fn  func(error)
	err error
}

// Registry tracks active authenticated streams and evicts them when their
// credentials are revoked, rotated, lose required privileges, or expire.
type Registry struct {
	mu         sync.Mutex
	clk        clock.Clock
	latestSnap authz.Snapshot
	latestVer  ids.CatalogVersion
	nextID     uint64
	entries    map[uint64]*entry
	byToken    map[ids.ObjectID]map[uint64]*entry
	expiries   heapx.Heap[*entry]
	task       *background.Task
}

// New returns an empty Registry using clk for its expiry task.
func New(clk clock.Clock) *Registry {
	return &Registry{
		clk:      clk,
		entries:  map[uint64]*entry{},
		byToken:  map[ids.ObjectID]map[uint64]*entry{},
		expiries: heapx.NewIndexed(entryBefore, setEntryIndex),
	}
}

func entryBefore(a, b *entry) bool {
	if !a.expiresAt.Equal(b.expiresAt) {
		return a.expiresAt.Before(b.expiresAt)
	}
	return a.id < b.id
}

func setEntryIndex(e *entry, i int) { e.heapIdx = i }

// SeedSnapshot installs snap if no catalog notification has arrived yet.
func (r *Registry) SeedSnapshot(snap authz.Snapshot) {
	if snap == nil {
		return
	}
	r.mu.Lock()
	if r.latestVer == 0 {
		r.latestSnap = snap
	}
	r.mu.Unlock()
}

// Start registers the expiry maintenance task on ex.
func (r *Registry) Start(ex *background.Executor, stopOnFailure func(error)) {
	r.mu.Lock()
	task := ex.Register(expiryTaskName, background.Maintenance, func(context.Context) (background.Next, error) {
		return background.Next{At: r.ExpireAt(r.clk.Now())}, nil
	}, stopOnFailure)
	r.task = task
	var (
		hasNext bool
		nextAt  time.Time
	)
	if top, ok := r.expiries.Peek(); ok {
		hasNext, nextAt = true, top.expiresAt
	}
	r.mu.Unlock()
	if hasNext {
		task.Schedule(nextAt)
	}
}

// Close stops the expiry maintenance task if it was started.
func (r *Registry) Close() error {
	r.mu.Lock()
	task := r.task
	r.task = nil
	r.mu.Unlock()
	if task == nil {
		return nil
	}
	return task.Close()
}

// RegisterStream re-verifies p against latestSnap at now under mu, executes
// recheck (if non-nil) against the verified LivePrincipal, and registers the
// stream before releasing mu. Call unregister when the stream exits.
func (r *Registry) RegisterStream(p authz.Principal, now time.Time, evict func(error), recheck func(auth.LivePrincipal) error) (unregister func(), err error) {
	r.mu.Lock()
	snap := r.latestSnap
	if snap == nil {
		r.mu.Unlock()
		return nil, dberr.New(reasons.Unauthenticated, "authentication failed")
	}
	lp, err := auth.VerifyLiveCredential(p, now, snap)
	if err != nil {
		r.mu.Unlock()
		return nil, err
	}
	if recheck != nil {
		if rerr := recheck(lp); rerr != nil {
			r.mu.Unlock()
			return nil, rerr
		}
	}
	if !snap.AuthEnabled() {
		r.mu.Unlock()
		return func() {}, nil
	}
	exp := p.ExpiresAt()
	tokID := p.TokenID()
	if id, ok := tokID.Get(); ok {
		if te, found := snap.TokenByID(id); found {
			exp = te.ExpiresAt
		}
	}
	r.nextID++
	e := &entry{
		id:        r.nextID,
		principal: p,
		tokenID:   tokID,
		evict:     evict,
		recheck:   recheck,
		heapIdx:   -1,
	}
	r.entries[e.id] = e
	if id, ok := tokID.Get(); ok {
		bucket := r.byToken[id]
		if bucket == nil {
			bucket = map[uint64]*entry{}
			r.byToken[id] = bucket
		}
		bucket[e.id] = e
	}
	var (
		scheduleTask *background.Task
		scheduleAt   time.Time
	)
	if t, ok := exp.Get(); ok {
		e.expiresAt = t
		r.expiries.Push(e)
		scheduleTask = r.task
		scheduleAt = t
	}
	r.mu.Unlock()
	if scheduleTask != nil {
		scheduleTask.Schedule(scheduleAt)
	}
	return func() { r.unregister(e) }, nil
}

// OnCatalogApplied updates latestSnap and evicts any registered stream whose
// credential is no longer valid or fails its recheck callback at now.
func (r *Registry) OnCatalogApplied(snap authz.Snapshot, ver ids.CatalogVersion, now time.Time) {
	var toEvict []eviction
	r.mu.Lock()
	if ver < r.latestVer {
		r.mu.Unlock()
		return
	}
	r.latestVer = ver
	r.latestSnap = snap
	for _, e := range r.entries {
		lp, err := auth.VerifyLiveCredential(e.principal, now, snap)
		if err != nil {
			r.removeLocked(e)
			toEvict = append(toEvict, eviction{fn: e.evict, err: err})
			continue
		}
		if e.recheck != nil {
			if rerr := e.recheck(lp); rerr != nil {
				r.removeLocked(e)
				toEvict = append(toEvict, eviction{fn: e.evict, err: rerr})
			}
		}
	}
	r.mu.Unlock()
	runEvictions(toEvict)
}

// ExpireAt evicts every registered stream whose expiration timestamp is at or
// before now and returns the next upcoming expiration timestamp (zero if none).
func (r *Registry) ExpireAt(now time.Time) time.Time {
	var toEvict []eviction
	expErr := dberr.New(reasons.Unauthenticated, "authentication failed")
	r.mu.Lock()
	for {
		top, ok := r.expiries.Peek()
		if !ok || now.Before(top.expiresAt) {
			break
		}
		r.removeLocked(top)
		toEvict = append(toEvict, eviction{fn: top.evict, err: expErr})
	}
	var nextAt time.Time
	if top, ok := r.expiries.Peek(); ok {
		nextAt = top.expiresAt
	}
	r.mu.Unlock()
	runEvictions(toEvict)
	return nextAt
}

// ActiveCount returns the number of currently registered streams.
func (r *Registry) ActiveCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.entries)
}

func (r *Registry) unregister(e *entry) {
	r.mu.Lock()
	if !e.removed {
		r.removeLocked(e)
	}
	r.mu.Unlock()
}

func (r *Registry) removeLocked(e *entry) {
	e.removed = true
	delete(r.entries, e.id)
	if id, ok := e.tokenID.Get(); ok {
		if bucket := r.byToken[id]; bucket != nil {
			delete(bucket, e.id)
			if len(bucket) == 0 {
				delete(r.byToken, id)
			}
		}
	}
	if e.heapIdx >= 0 {
		r.expiries.Remove(e.heapIdx)
	}
}

func runEvictions(list []eviction) {
	for _, ev := range list {
		if ev.fn != nil {
			ev.fn(ev.err)
		}
	}
}
