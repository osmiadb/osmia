package adjudicator

import (
	"bytes"
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

// fenceToken returns the digest of the fence token made of 32 bytes of b.
func fenceToken(t *testing.T, b byte) fencetoken.Digest {
	t.Helper()
	raw, err := fencetoken.GenerateFenceToken(bytes.NewReader(bytes.Repeat([]byte{b}, 32)))
	if err != nil {
		t.Fatal(err)
	}
	d, err := fencetoken.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// fenceRequest returns the request of a transaction of the tenant tn on the
// state at snapshot, with the token token, which makes the transition tr
// and writes keys.
func fenceRequest(tn keyspace.Tenant, snapshot logentry.LSN, token fencetoken.Digest, tr commitrequest.FenceTransition, keys ...string) Request {
	req := write(snapshot, keys...)
	req.Tenant = tn
	req.FencePrecondition = &commitrequest.FencePrecondition{Token: token}
	req.FenceTransition = tr
	return req
}

// wantFenceMutation fails the test unless the entry at lsn ends with the
// put of the fence of tn with the token token, or with its delete when
// token is the zero Digest, and returns the fence that it puts.
func wantFenceMutation(t *testing.T, j *journal, lsn logentry.LSN, tn keyspace.Tenant, token fencetoken.Digest) keyspace.TenantFence {
	t.Helper()
	key, err := keyspace.TenantFenceKey(tn)
	if err != nil {
		t.Fatal(err)
	}
	e := j.entry(t, lsn)
	last := e.Mutations[len(e.Mutations)-1]
	if !token.Has() {
		if d, ok := last.(logentry.TableDelete); !ok || !bytes.Equal(d.Key, key) {
			t.Fatalf("the entry at LSN %d ends with %#v, want the delete of the fence", lsn, last)
		}
		return keyspace.TenantFence{}
	}
	p, ok := last.(logentry.TablePut)
	if !ok || !bytes.Equal(p.Key, key) {
		t.Fatalf("the entry at LSN %d ends with %#v, want the put of the fence", lsn, last)
	}
	f, err := keyspace.DecodeTenantFence(p.Value)
	if err != nil {
		t.Fatal(err)
	}
	if f.TokenDigest != token.Sum() || f.FencedAtMicros != ids.EpochMicros(t0.UnixMicro()) {
		t.Fatalf("the entry puts the fence %+v, want the digest of the token and the leader time %d", f, t0.UnixMicro())
	}
	return f
}

// The Adjudicator decides the fence of a tenant at the commit, on the fence
// of the last entry: FENCE TENANT puts a new fence with a new fence ID, a
// FENCE TENANT with the token of the fence keeps it and writes nothing, a
// write whose fence moved after its snapshot fails with FenceRejected
// before its reads are checked, a take over gives a new fence ID, and
// UNFENCE TENANT deletes the fence. FenceChanged hears of each change.
func TestTheAdjudicatorDecidesTheFenceOfATenantAtTheCommit(t *testing.T) {
	j := newJournal(0)
	type change struct {
		tenant keyspace.Tenant
		fenced bool
	}
	var changes []change
	a := Start(Config{Journal: j, Clock: fixedClock{}, FenceChanged: func(tn keyspace.Tenant, fenced bool) {
		changes = append(changes, change{tn, fenced})
	}})
	tn, other := keyspace.ForTenant(7, "t1"), keyspace.ForTenant(7, "t2")
	ta, tb := fenceToken(t, 1), fenceToken(t, 2)
	var none fencetoken.Digest

	if ans := commit(t, a, fenceRequest(tn, 0, none, commitrequest.FenceTransition{}, "x")); ans.Kind != Committed {
		t.Fatalf("a write of a tenant that is not fenced got %+v, want Committed", ans)
	}
	ans := commit(t, a, fenceRequest(tn, j.last, ta, commitrequest.FenceTransition{Fence: commitrequest.FencePlain}))
	if ans.Kind != Committed || ans.LSN != 2 {
		t.Fatalf("FENCE TENANT got %+v, want Committed at LSN 2", ans)
	}
	first := wantFenceMutation(t, j, 2, tn, ta)
	if f, ok := a.TenantFence(tn); !ok || f != first {
		t.Fatalf("TenantFence = %+v, %t, want the fence of the entry", f, ok)
	}
	if ans := commit(t, a, fenceRequest(tn, j.last, ta, commitrequest.FenceTransition{Fence: commitrequest.FencePlain})); ans.Kind != Committed || ans.LSN != 0 {
		t.Fatalf("FENCE TENANT with the token of the fence got %+v, want Committed with no entry", ans)
	}

	// A write from the snapshot before the fence, which also read a key
	// that an entry after the snapshot wrote, fails with the fence.
	stale := fenceRequest(tn, 0, none, commitrequest.FenceTransition{}, "y")
	stale.Reads = points("x")
	_, err := a.Commit(t.Context(), stale)
	var r *commitrequest.FenceRejected
	if !errors.As(err, &r) || !r.Fenced || r.FenceID != first.FenceID {
		t.Fatalf("a write without a token after the fence got %v, want FenceRejected with the fence ID", err)
	}
	alone, err := a.Alone(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := alone.Commit(t.Context(), fenceRequest(tn, alone.LSN(), none, commitrequest.FenceTransition{}, "y")); !errors.As(err, &r) {
		t.Fatalf("a run alone without a token after the fence got %v, want FenceRejected", err)
	}
	if ans := commit(t, a, fenceRequest(other, j.last, none, commitrequest.FenceTransition{}, "z")); ans.Kind != Committed {
		t.Fatalf("a write of another tenant got %+v, want Committed", ans)
	}
	if ans := commit(t, a, fenceRequest(tn, j.last, ta, commitrequest.FenceTransition{}, "w")); ans.Kind != Committed {
		t.Fatalf("a write with the token of the fence got %+v, want Committed", ans)
	}

	ans = commit(t, a, fenceRequest(tn, j.last, tb, commitrequest.FenceTransition{Fence: commitrequest.FenceReplace, Replace: first.FenceID}))
	if ans.Kind != Committed {
		t.Fatalf("FENCE TENANT REPLACE of the fence ID got %+v, want Committed", ans)
	}
	second := wantFenceMutation(t, j, ans.LSN, tn, tb)
	if bytes.Compare(second.FenceID[:], first.FenceID[:]) <= 0 {
		t.Fatalf("the fence ID %x of the take over is not after the fence ID %x", second.FenceID, first.FenceID)
	}
	if _, err := a.Commit(t.Context(), fenceRequest(tn, j.last, ta, commitrequest.FenceTransition{}, "v")); !errors.As(err, &r) || r.FenceID != second.FenceID {
		t.Fatalf("a write with the token of the fence before the take over got %v, want FenceRejected with the new fence ID", err)
	}

	ans = commit(t, a, fenceRequest(tn, j.last, tb, commitrequest.FenceTransition{Unfence: commitrequest.UnfencePlain, UnfenceAlone: true}))
	if ans.Kind != Committed {
		t.Fatalf("UNFENCE TENANT got %+v, want Committed", ans)
	}
	wantFenceMutation(t, j, ans.LSN, tn, none)
	if _, ok := a.TenantFence(tn); ok || a.FencedTenants() != 0 {
		t.Fatalf("the tenant is fenced after UNFENCE TENANT, or %d tenants are", a.FencedTenants())
	}
	if _, err := a.Commit(t.Context(), fenceRequest(tn, j.last, none, commitrequest.FenceTransition{Unfence: commitrequest.UnfenceForce, UnfenceAlone: true})); !errors.As(err, &r) || !r.InvalidState {
		t.Fatalf("UNFENCE TENANT FORCE of a tenant that is not fenced got %v, want the invalid state", err)
	}
	want := []change{{tn, true}, {tn, true}, {tn, false}}
	if len(changes) != len(want) {
		t.Fatalf("FenceChanged heard %v, want %v", changes, want)
	}
	for i := range want {
		if changes[i] != want[i] {
			t.Fatalf("FenceChanged heard %v, want %v", changes, want)
		}
	}
}

// An Adjudicator starts with the fences that LoadFences read from the state
// of the start of its term.
func TestTheAdjudicatorStartsWithTheFencesOfTheState(t *testing.T) {
	tn := keyspace.ForTenant(3, "t1")
	key, err := keyspace.TenantFenceKey(tn)
	if err != nil {
		t.Fatal(err)
	}
	fence := keyspace.TenantFence{FenceID: [16]byte{1}, TokenDigest: fenceToken(t, 1).Sum(), FencedAtMicros: 5}
	state := map[string][]byte{string(key): keyspace.EncodeTenantFence(fence), "other": []byte("x")}
	loaded, err := LoadFences(func(lower, upper []byte, fn func(key, value []byte) error) error {
		for k, v := range state {
			if k >= string(lower) && k < string(upper) {
				if err := fn([]byte(k), v); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	a := Start(Config{Journal: newJournal(0), Clock: fixedClock{}, Fences: loaded})
	if f, ok := a.TenantFence(tn); !ok || f != fence {
		t.Fatalf("TenantFence = %+v, %t, want the fence of the state", f, ok)
	}
	var r *commitrequest.FenceRejected
	if _, err := a.Commit(t.Context(), fenceRequest(tn, 0, fencetoken.Digest{}, commitrequest.FenceTransition{}, "x")); !errors.As(err, &r) || r.FenceID != fence.FenceID {
		t.Fatalf("a write without a token got %v, want FenceRejected with the fence ID of the state", err)
	}
}
