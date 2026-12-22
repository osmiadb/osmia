// Package catobserver owns auth catalog observer registration and monotonic
// CatalogVersion deduplication for Meta shard catalog changes.
//
// Invariants:
//   - All fields of Registry are unexported so hub packages holding *Registry
//     do not expose internal synchronization or slice state.
//   - Notify dispatches each strictly increasing ids.CatalogVersion at most
//     once and releases its mutex before invoking observer callbacks.
package catobserver

import (
	"slices"
	"sync"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
)

// Registry holds registered authz.CatalogObserver callbacks and deduplicates
// notifications by monotonically increasing ids.CatalogVersion.
type Registry struct {
	mu        sync.Mutex
	last      ids.CatalogVersion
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

// Notify invokes every registered observer with version if version is strictly
// greater than the highest version previously notified. It returns whether
// observers were notified.
func (r *Registry) Notify(version ids.CatalogVersion) bool {
	r.mu.Lock()
	if version <= r.last {
		r.mu.Unlock()
		return false
	}
	r.last = version
	obs := slices.Clone(r.observers)
	r.mu.Unlock()
	for _, o := range obs {
		o.OnAuthCatalogChanged(version)
	}
	return true
}
