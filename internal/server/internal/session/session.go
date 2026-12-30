// Package session tracks authenticated streaming RPCs (Transaction, Consume,
// Clone, and Watch) against the latest notified auth catalog snapshot and
// credential expiry timestamps.
//
// # Lock order
//
// Locks across session, delivery, and connection tracking are acquired in the
// strict order session.Registry.mu -> delivery.Service.mu -> conns.Conns.mu.
// Locks are never inverted and never held across stream.Send or Receive.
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
//   - Every eviction callback and task.Wake/task.Schedule call runs after mu is
//     released, preventing lock inversion with conns or background.Executor.
//   - RegisterStream wakes the expiry task whenever a newly pushed entry
//     becomes the earliest expiry so registrations arriving while ExpireAt is
//     running cannot lose their schedule.
//   - Each registered entry is evicted at most once; calling unregister after
//     eviction (or multiple times) is a no-op.
package session

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/authfailures"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/heapx"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

const (
	expiryTaskName = "session expiry"
	// maxExpiryWait bounds how long the expiry task waits before re-checking
	// wall time, so a forward jump of W ends streams within a minute.
	maxExpiryWait = time.Minute
)

var _ authz.CatalogObserver = (*Registry)(nil)

// StreamKind identifies the authenticated streaming RPC tracked by Registry.
type StreamKind uint8

const (
	StreamTransaction StreamKind = iota + 1
	StreamConsume
	StreamClone
	StreamWatch
)

// streamID uniquely identifies one registered stream inside a Registry.
type streamID uint64

type entry struct {
	id        streamID
	kind      StreamKind
	principal authz.Principal
	expiresAt opt.Val[clock.Wall]
	evict     func(error)
	recheck   func(auth.LivePrincipal) error
	heapIdx   int
	removed   bool
}

type eviction struct {
	fn    func(error)
	err   error
	scene opt.Val[string]
}

// Registry tracks active authenticated streams and evicts them when their
// credentials are revoked, rotated, lose required privileges, or expire.
type Registry struct {
	mu                 sync.Mutex
	clk                clock.Clock
	latestSnap         authz.Snapshot
	latestVer          ids.CatalogVersion
	nextID             streamID
	entries            map[streamID]*entry
	expiries           heapx.Heap[*entry]
	task               *background.Task
	beforeRegisterLock func()
	beforeApplyLock    func(ver ids.CatalogVersion)
}

// New returns an empty Registry using clk for its expiry task.
func New(clk clock.Clock) *Registry {
	return &Registry{
		clk:      clk,
		entries:  map[streamID]*entry{},
		expiries: heapx.NewIndexed(entryBefore, setEntryIndex),
	}
}

func entryBefore(a, b *entry) bool {
	ta, _ := a.expiresAt.Get()
	tb, _ := b.expiresAt.Get()
	if !ta.Equal(tb) {
		return ta.Before(tb)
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

// expiryWait returns the next wait until nextAt relative to now on W, capped
// at maxExpiryWait so a forward jump of W re-checks within a minute.
func expiryWait(now, nextAt clock.Wall) background.Next {
	if !now.Before(nextAt) {
		return background.Next{More: true}
	}
	diffMicros := int64(nextAt.EpochMicros()) - int64(now.EpochMicros())
	if diffMicros <= 0 {
		return background.Next{After: time.Microsecond}
	}
	const maxWaitMicros = int64(maxExpiryWait / time.Microsecond)
	if diffMicros >= maxWaitMicros {
		return background.Next{After: maxExpiryWait}
	}
	return background.Next{After: time.Duration(diffMicros) * time.Microsecond}
}

// Start registers the expiry maintenance task on ex.
func (r *Registry) Start(ex *background.Executor, stopOnFailure func(error)) {
	r.mu.Lock()
	task := ex.Register(expiryTaskName, background.Maintenance, func(context.Context) (background.Next, error) {
		now := r.clk.WallNow()
		if nextAt, ok := r.ExpireAt(now).Get(); ok {
			return expiryWait(now, nextAt), nil
		}
		return background.Next{}, nil
	}, stopOnFailure)
	r.task = task
	_, hasNext := r.expiries.Peek()
	r.mu.Unlock()
	if hasNext {
		task.Wake()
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
func (r *Registry) RegisterStream(kind StreamKind, p authz.Principal, now clock.Wall, evict func(error), recheck func(auth.LivePrincipal) error) (unregister func(), err error) {
	if kind != StreamTransaction && kind != StreamConsume && kind != StreamClone && kind != StreamWatch {
		return nil, dberr.Internal(errors.New("registered stream has an unknown stream kind"))
	}
	if r.beforeRegisterLock != nil {
		r.beforeRegisterLock()
	}
	r.mu.Lock()
	snap := r.latestSnap
	if snap == nil {
		r.mu.Unlock()
		return nil, dberr.New(reasons.LeaderUnavailable, "the server is starting, and serves no request until it opened its data")
	}
	lp, af := auth.VerifyLiveCredential(p, now, snap)
	if af != nil {
		r.mu.Unlock()
		return nil, af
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
	if id, ok := p.TokenID().Get(); ok {
		if te, found := snap.TokenByID(id); found {
			exp = te.ExpiresAt
		}
	}
	r.nextID++
	e := &entry{
		id:        r.nextID,
		kind:      kind,
		principal: p,
		evict:     evict,
		recheck:   recheck,
		heapIdx:   -1,
	}
	r.entries[e.id] = e
	var wakeTask *background.Task
	if t, ok := exp.Get(); ok {
		prevTop, hadPrev := r.expiries.Peek()
		e.expiresAt = opt.Some(clock.WallOf(t))
		r.expiries.Push(e)
		if !hadPrev || entryBefore(e, prevTop) {
			wakeTask = r.task
		}
	}
	r.mu.Unlock()
	if wakeTask != nil {
		wakeTask.Wake()
	}
	return func() { r.unregister(e) }, nil
}

// OnCatalogApplied updates latestSnap and evicts any registered stream whose
// credential is no longer valid or fails its recheck callback at now.
func (r *Registry) OnCatalogApplied(snap authz.Snapshot, ver ids.CatalogVersion, now clock.Wall) {
	if r.beforeApplyLock != nil {
		r.beforeApplyLock(ver)
	}
	var toEvict []eviction
	r.mu.Lock()
	if ver < r.latestVer {
		r.mu.Unlock()
		return
	}
	r.latestVer = ver
	r.latestSnap = snap
	for _, e := range r.entries {
		lp, af := auth.VerifyLiveCredential(e.principal, now, snap)
		if af != nil {
			r.removeLocked(e)
			sc := testport.AuthStreamEvictedOnTokenChange
			switch af.Cause {
			case authfailures.TokenExpired, authfailures.JwtExpired:
				sc = testport.AuthStreamEvictedOnExpiry
			case authfailures.IssuerUnknown:
				sc = testport.JWTStreamEvictedOnIssuerChange
			}
			toEvict = append(toEvict, eviction{fn: e.evict, err: af, scene: opt.Some(sc)})
			continue
		}
		if e.recheck != nil {
			if rerr := e.recheck(lp); rerr != nil {
				r.removeLocked(e)
				sc := opt.None[string]()
				if e.kind == StreamConsume {
					sc = opt.Some(testport.AuthConsumeEvictedOnRevoke)
				}
				toEvict = append(toEvict, eviction{fn: e.evict, err: rerr, scene: sc})
			}
		}
	}
	r.mu.Unlock()
	runEvictions(toEvict)
}

// ExpireAt evicts every registered stream whose expiration timestamp is at or
// before now and returns the next upcoming expiration timestamp if any.
func (r *Registry) ExpireAt(now clock.Wall) opt.Val[clock.Wall] {
	var toEvict []eviction
	expErr := dberr.New(reasons.Unauthenticated, "authentication failed")
	r.mu.Lock()
	for {
		top, ok := r.expiries.Peek()
		if !ok {
			break
		}
		exp, hasExp := top.expiresAt.Get()
		if !hasExp || now.Before(exp) {
			break
		}
		r.removeLocked(top)
		var evictErr error = expErr
		if r.latestSnap != nil {
			if _, af := auth.VerifyLiveCredential(top.principal, now, r.latestSnap); af != nil {
				evictErr = af
			}
		}
		toEvict = append(toEvict, eviction{fn: top.evict, err: evictErr, scene: opt.Some(testport.AuthStreamEvictedOnExpiry)})
	}
	nextAt := opt.None[clock.Wall]()
	if top, ok := r.expiries.Peek(); ok {
		nextAt = top.expiresAt
	}
	r.mu.Unlock()
	runEvictions(toEvict)
	return nextAt
}

func (r *Registry) activeCount() int {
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
	if e.heapIdx >= 0 {
		r.expiries.Remove(e.heapIdx)
	}
}

func runEvictions(list []eviction) {
	for _, ev := range list {
		if sc, ok := ev.scene.Get(); ok {
			testport.Scene(sc)
		}
		if ev.fn != nil {
			ev.fn(ev.err)
		}
	}
}
