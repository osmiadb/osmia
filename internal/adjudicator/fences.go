package adjudicator

import (
	"fmt"
	"maps"
	"sync"
	"time"
	"uuid"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

// The fences of the tenants of the shard (FENCE TENANT) are the keys of the
// kind tenant_fence, one for each fenced tenant, as package keyspace
// describes them. The Adjudicator holds them all in memory: the node reads
// them from the state of the start of the term with LoadFences, and each
// entry that changes a fence changes the map when the Adjudicator appends
// it. A fenced tenant is a tenant under maintenance, so the map holds few
// tenants: no request makes a fence without FENCE TENANT.
//
// A commit request of a transaction of a tenant has a FencePrecondition.
// The Adjudicator decides it with commitrequest.DecideFence on the fence of
// the last entry, before every other check of the request: a request whose
// fence moved after its snapshot fails with a FenceRejected, and not with a
// conflict. When the request commits, its entry puts the new fence, or
// deletes the fence of the tenant, and changes the state of the Consumers of
// the tenant in the same decision (fenceTenant, unfenceTenant). A new
// fence takes a fence ID of the leader clock, a UUID of version 7, and the
// leader time of the entry.

// fences holds the fences of the tenants of the shard, as of the last entry
// that the Adjudicator appended. The holder of the token of serial changes
// it, under mu, and other goroutines read it under mu.
type fences struct {
	mu sync.RWMutex
	m  map[keyspace.Tenant]keyspace.TenantFence
}

func newFences(initial map[keyspace.Tenant]keyspace.TenantFence) *fences {
	m := maps.Clone(initial)
	if m == nil {
		m = map[keyspace.Tenant]keyspace.TenantFence{}
	}
	return &fences{m: m}
}

// lookup returns the fence of the tenant t, and whether t is fenced.
func (f *fences) lookup(t keyspace.Tenant) (keyspace.TenantFence, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	fence, ok := f.m[t]
	return fence, ok
}

// count returns the number of the fenced tenants.
func (f *fences) count() int {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return len(f.m)
}

// decide decides the fence check of req on the fences of the last entry. It
// returns the zero FenceOutcome for a request without a FencePrecondition.
func (f *fences) decide(req commitrequest.Request) (commitrequest.FenceOutcome, error) {
	if req.FencePrecondition == nil {
		return commitrequest.FenceOutcome{}, nil
	}
	if !req.Tenant.HasTenant() {
		return commitrequest.FenceOutcome{}, fmt.Errorf("a commit request has a fence precondition and no tenant")
	}
	cur, fenced := f.lookup(req.Tenant)
	return commitrequest.DecideFence(cur, fenced, *req.FencePrecondition, req.FenceTransition)
}

// fenceChange is the change of the fence of one tenant that an entry
// makes: the new fence, or the deletion of the fence when unfence is true.
type fenceChange struct {
	tenant  keyspace.Tenant
	fence   keyspace.TenantFence
	unfence bool
	key     []byte
}

// prepare returns the change of the fence of the tenant t that the outcome
// out makes, at the leader time now, with a new fence ID from newID and the
// caller identity caller, and the mutation of the entry that writes it. ok is
// false when out changes nothing.
func (f *fences) prepare(t keyspace.Tenant, out commitrequest.FenceOutcome, token [32]byte, caller keyspace.FenceCaller, now time.Time, newID func() uuid.UUID) (c fenceChange, m logentry.Mutation, ok bool, err error) {
	if !out.Writes() {
		return fenceChange{}, nil, false, nil
	}
	key, err := keyspace.TenantFenceKey(t)
	if err != nil {
		return fenceChange{}, nil, false, err
	}
	if out.Unfenced {
		return fenceChange{tenant: t, unfence: true, key: key}, logentry.TableDelete{Key: key}, true, nil
	}
	fence := keyspace.TenantFence{FenceID: [16]byte(newID()), TokenDigest: token, FencedAtMicros: ids.EpochMicrosOf(now), Caller: caller}
	return fenceChange{tenant: t, fence: fence, key: key}, logentry.TablePut{Key: key, Value: keyspace.EncodeTenantFence(fence)}, true, nil
}

// commit applies the change c of an entry that the Adjudicator appended.
func (f *fences) commit(c fenceChange) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if c.unfence {
		delete(f.m, c.tenant)
		return
	}
	f.m[c.tenant] = c.fence
}

// TenantFence returns the fence of the tenant t as of the last entry that
// the Adjudicator appended, and whether t is fenced.
func (a *Adjudicator) TenantFence(t keyspace.Tenant) (keyspace.TenantFence, bool) {
	return a.fences.lookup(t)
}

// FencedTenants returns the number of the fenced tenants of the shard as
// of the last entry that the Adjudicator appended.
func (a *Adjudicator) FencedTenants() int { return a.fences.count() }

// LoadFences reads the fences of the tenants of a state with scan, which
// calls fn with each key from lower up to upper and its value: the Fences
// of the Config of the Adjudicator of a term that starts on that state.
func LoadFences(scan func(lower, upper []byte, fn func(key, value []byte) error) error) (map[keyspace.Tenant]keyspace.TenantFence, error) {
	span, err := keyspace.TenantFenceSpan(keyspace.AllTenants())
	if err != nil {
		return nil, err
	}
	out := map[keyspace.Tenant]keyspace.TenantFence{}
	err = scan(span.Start, span.End, func(key, value []byte) error {
		t, err := keyspace.DecodeTenantFenceKey(key)
		if err != nil {
			return err
		}
		f, err := keyspace.DecodeTenantFence(value)
		if err != nil {
			return fmt.Errorf("read the fence of a tenant of the tenant type %d: %w", t.TypeID(), err)
		}
		out[t] = f
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("read the keys of the kind %s: %w", keys.TenantFence.Name(), err)
	}
	return out, nil
}
