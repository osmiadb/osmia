//go:build osmiatest

package watchreg

import (
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

type faultHooks struct {
	beforeRegisterLock atomic.Pointer[func(ids.ShardID, Pos)]
	waiterRegistered   atomic.Pointer[func(ids.ShardID, Pos)]
	beforeApplyLock    atomic.Pointer[func(ids.ShardID, logentry.LSN)]
	beforeRefApplyLock atomic.Pointer[func(logentry.LSN)]
	lastMatchVisits    atomic.Int64
}

func (h *faultHooks) onBeforeRegisterLock(shardID ids.ShardID, base Pos) {
	if fn := h.beforeRegisterLock.Load(); fn != nil {
		(*fn)(shardID, base)
	}
}

func (h *faultHooks) onWaiterRegistered(shardID ids.ShardID, base Pos) {
	if fn := h.waiterRegistered.Load(); fn != nil {
		(*fn)(shardID, base)
	}
}

func (h *faultHooks) onBeforeApplyLock(shardID ids.ShardID, lsn logentry.LSN) {
	if fn := h.beforeApplyLock.Load(); fn != nil {
		(*fn)(shardID, lsn)
	}
}

func (h *faultHooks) onBeforeRefApplyLock(lsn logentry.LSN) {
	if fn := h.beforeRefApplyLock.Load(); fn != nil {
		(*fn)(lsn)
	}
}

func (h *faultHooks) recordMatchVisits(n int) {
	h.lastMatchVisits.Store(int64(n))
}

// SetBeforeRegisterLockHook installs or clears a hook invoked right before
// RegisterProvisional acquires Registry.mu.
func (r *Registry) SetBeforeRegisterLockHook(fn func(ids.ShardID, Pos)) {
	if fn == nil {
		r.hooks.beforeRegisterLock.Store(nil)
		return
	}
	r.hooks.beforeRegisterLock.Store(&fn)
}

// SetWaiterRegisteredHook installs or clears a hook invoked after
// RegisterProvisional appends a position waiter and releases Registry.mu.
func (r *Registry) SetWaiterRegisteredHook(fn func(ids.ShardID, Pos)) {
	if fn == nil {
		r.hooks.waiterRegistered.Store(nil)
		return
	}
	r.hooks.waiterRegistered.Store(&fn)
}

// SetBeforeApplyLockHook installs or clears a hook invoked right before
// OnShardApplied acquires Registry.mu.
func (r *Registry) SetBeforeApplyLockHook(fn func(ids.ShardID, logentry.LSN)) {
	if fn == nil {
		r.hooks.beforeApplyLock.Store(nil)
		return
	}
	r.hooks.beforeApplyLock.Store(&fn)
}

// SetBeforeRefApplyLockHook installs or clears a hook invoked right before
// OnRefApplied acquires Registry.mu.
func (r *Registry) SetBeforeRefApplyLockHook(fn func(logentry.LSN)) {
	if fn == nil {
		r.hooks.beforeRefApplyLock.Store(nil)
		return
	}
	r.hooks.beforeRefApplyLock.Store(&fn)
}

// LastMatchVisits returns the count of tree-node visits plus reverse-index
// candidate checks performed by the most recent OnShardApplied or OnRefApplied
// match pass.
func (r *Registry) LastMatchVisits() int {
	return int(r.hooks.lastMatchVisits.Load())
}

// WaiterCount returns the number of currently blocked position waiters.
func (r *Registry) WaiterCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.waiters)
}

// ReservedCount returns the number of currently reserved admission slots.
func (r *Registry) ReservedCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.reserved
}

// PublishedLSN returns the last LSN processed by OnShardApplied (or seeded in
// Config) for shardID.
func (r *Registry) PublishedLSN(shardID ids.ShardID) logentry.LSN {
	r.mu.Lock()
	defer r.mu.Unlock()
	sh := r.shards[shardID]
	if sh == nil {
		return 0
	}
	return sh.published
}

// RefPublishedLSN returns the last RefKV LSN processed by OnRefApplied (or
// seeded in Config).
func (r *Registry) RefPublishedLSN() logentry.LSN {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.refPublished
}

// TreeBucketCount returns the total number of live interval buckets across
// shardID's point, span, and reverse prefix trees.
func (r *Registry) TreeBucketCount(shardID ids.ShardID) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	sh := r.shards[shardID]
	if sh == nil {
		return 0
	}
	return sh.points.count + sh.spans.count + sh.reverse.prefixes.count
}

// RefTreeBucketCount returns the total number of live interval buckets across
// the shared RefKV point, span, and reverse prefix trees.
func (r *Registry) RefTreeBucketCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.refPoints.count + r.refSpans.count + r.refReverse.prefixes.count
}

// ReverseIndexStats summarizes the internal container and span map sizes of a
// shard's reverse index for white-box tests.
type ReverseIndexStats struct {
	Prefixes    int
	AllRefs     int
	ByContainer int
	FullSpans   int
	SpanRefs    int
}

// ReverseStats returns reverse-index counts summed across all prefixes on shardID.
func (r *Registry) ReverseStats(shardID ids.ShardID) ReverseIndexStats {
	r.mu.Lock()
	defer r.mu.Unlock()
	sh := r.shards[shardID]
	if sh == nil {
		return ReverseIndexStats{}
	}
	st := ReverseIndexStats{Prefixes: sh.reverse.prefixes.count}
	for _, ps := range sh.reverse.byPrefix {
		st.AllRefs += len(ps.allRefs)
		st.ByContainer += len(ps.byContainer)
		st.FullSpans += ps.fullSpans.count
		st.SpanRefs += len(ps.spanRefs)
	}
	return st
}
