// Package catobserver owns auth catalog observer registration and monotonic
// CatalogVersion deduplication for Meta shard catalog changes.
//
// Invariants:
//   - All fields of Registry are unexported so hub packages holding *Registry
//     do not expose internal synchronization or slice state.
//   - Notify dispatches each strictly increasing ids.CatalogVersion at most
//     once, updates lastSnap before releasing its mutex, and invokes observer
//     callbacks without holding the mutex.
//   - Seed records an initial snapshot only while last is 0 and invokes no
//     observers.
package catobserver

import (
	"slices"
	"sync"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
)

// Registry holds registered authz.CatalogObserver callbacks and deduplicates
// notifications by monotonically increasing ids.CatalogVersion.
type Registry struct {
	mu        sync.Mutex
	last      ids.CatalogVersion
	lastSnap  authz.Snapshot
	observers []authz.CatalogObserver
}

// New returns an empty Registry starting at catalog version 0.
func New() *Registry {
	return &Registry{}
}

// Register appends obs to the registry. A nil observer is ignored.
func (r *Registry) Register(obs authz.CatalogObserver) {
	if obs == nil {
		return
	}
	r.mu.Lock()
	r.observers = append(r.observers, obs)
	r.mu.Unlock()
}

// Seed installs snap as the initial snapshot only while no strictly positive
// catalog version has been notified. It does not invoke observers.
func (r *Registry) Seed(snap authz.Snapshot) {
	if snap == nil {
		return
	}
	r.mu.Lock()
	if r.last == 0 {
		r.lastSnap = snap
	}
	r.mu.Unlock()
}

// LastSnapshot returns the most recent snapshot published through Notify or
// Seed and whether one has been published.
func (r *Registry) LastSnapshot() (authz.Snapshot, bool) {
	r.mu.Lock()
	snap := r.lastSnap
	r.mu.Unlock()
	if snap == nil {
		return nil, false
	}
	return snap, true
}

// Notify invokes every registered observer with snap, ver, and now if ver is
// strictly greater than the highest version previously notified.
func (r *Registry) Notify(snap authz.Snapshot, ver ids.CatalogVersion, now clock.Wall) {
	r.mu.Lock()
	if ver <= r.last {
		r.mu.Unlock()
		return
	}
	r.last = ver
	r.lastSnap = snap
	obs := slices.Clone(r.observers)
	r.mu.Unlock()
	for _, o := range obs {
		o.OnCatalogApplied(snap, ver, now)
	}
}
