package delivery

import (
	"crypto/rand"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

type fakeAuthSnap struct {
	enabled bool
	tokens  map[ids.ObjectID]authz.TokenEntry
	grants  []authz.RequiredPrivilege
}

func (s fakeAuthSnap) AuthEnabled() bool { return s.enabled }
func (s fakeAuthSnap) LookupTokenByDigest(d authz.TokenDigest) (authz.TokenEntry, bool) {
	for _, te := range s.tokens {
		if te.Digest == d {
			return te, true
		}
	}
	return authz.TokenEntry{}, false
}
func (s fakeAuthSnap) TokenByID(id ids.ObjectID) (authz.TokenEntry, bool) {
	te, ok := s.tokens[id]
	return te, ok
}
func (s fakeAuthSnap) ExpandRoles(direct []authz.RoleName) []authz.RoleName { return direct }
func (s fakeAuthSnap) HasPrivilege(roles []authz.RoleName, req authz.RequiredPrivilege) bool {
	if slices.Contains(roles, authz.RoleAdmin()) {
		return true
	}
	for _, g := range s.grants {
		if g.Privilege == req.Privilege && g.Target == req.Target {
			return true
		}
	}
	return false
}

func makeAuthPrincipal(t *testing.T, id ids.ObjectID, name string, role authz.RoleName, exp opt.Val[time.Time]) (authz.Principal, authz.TokenEntry) {
	t.Helper()
	raw, _, err := fencetoken.GenerateStaticToken(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	sum, err := fencetoken.ParseStaticToken(raw)
	if err != nil {
		t.Fatal(err)
	}
	tn, err := authz.ParseTokenName(name)
	if err != nil {
		t.Fatal(err)
	}
	entry := authz.TokenEntry{
		ID:         id,
		Name:       tn,
		Role:       role,
		Digest:     authz.NewTokenDigest(sum.Sum()),
		Generation: 1,
		ExpiresAt:  exp,
	}
	cred, err := authz.NewStaticTokenCredential(id, tn, 1)
	if err != nil {
		t.Fatal(err)
	}
	p, err := authz.NewPrincipal(authz.PrincipalSpec{
		Credential: opt.Some(cred),
		Scope:      authz.UnboundScope(),
		Roles:      []authz.RoleName{role},
		ExpiresAt:  exp,
	})
	if err != nil {
		t.Fatal(err)
	}
	return p, entry
}

func mustValidName(t *testing.T, kind dberr.ConstMsg, s string) types.ValidName {
	t.Helper()
	vn, err := types.ParseName(kind, s)
	if err != nil {
		t.Fatal(err)
	}
	return vn
}

func wantErrReason(t *testing.T, what string, err error, want reasons.Error) {
	t.Helper()
	if reasonOf(err) != want {
		t.Fatalf("%s = %v, want %s", what, err, want.Reason())
	}
}

func mintConsumeCap(t *testing.T, p authz.Principal, now time.Time, snap authz.Snapshot, tn tenant.Key) auth.ConsumeCap {
	t.Helper()
	lp, af := auth.VerifyLiveCredential(p, now, snap)
	if af != nil {
		t.Fatal(af)
	}
	cc, err := auth.AuthorizeConsume(lp, tn)
	if err != nil {
		t.Fatal(err)
	}
	return cc
}

func mintExtendCap(t *testing.T, p authz.Principal, now time.Time, snap authz.Snapshot, tn tenant.Key) auth.ExtendCap {
	t.Helper()
	lp, af := auth.VerifyLiveCredential(p, now, snap)
	if af != nil {
		t.Fatal(af)
	}
	ec, err := auth.AuthorizeExtend(lp, tn)
	if err != nil {
		t.Fatal(err)
	}
	return ec
}

func TestSubscribeAuthEvictionBetweenRegisterAndAttach(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
		workerRole, _ := authz.ParseRoleName("worker")
		p, entry := makeAuthPrincipal(t, 1, "tok", workerRole, opt.None[time.Time]())
		pub := mustValidName(t, "schema", "public")
		snap := fakeAuthSnap{
			enabled: true,
			tokens:  map[ids.ObjectID]authz.TokenEntry{1: entry},
			grants: []authz.RequiredPrivilege{{
				Privilege: authz.PrivConsume,
				Target:    authz.ConsumerTarget(pub, mustValidName(t, "consumer", "c")),
			}},
		}
		fs := newFakeShards(t)
		fs.authEnabled = true
		fs.authSnap = snap
		fs.now = now
		ex := backgroundtest.New(t, clock.NewVirtual(clock.Real{}))
		svc := New(Config{Shards: fs, Executor: ex, StopOnFailure: func(err error) { t.Errorf("stop: %v", err) }})
		defer func() {
			if err := svc.Stop(); err != nil {
				t.Errorf("Stop: %v", err)
			}
		}()

		cc := mintConsumeCap(t, p, now, snap, tenant.Key{})
		var unregCalls int
		var evictedErr error
		hooks := StreamHooks{
			Register: func(fail func(error), _ func(auth.LivePrincipal) error) (func(), error) {
				// Force concurrent eviction strictly after RegisterStream returns
				// and before s.attach acquires svc.mu.
				fail(dberr.New(reasons.Unauthenticated, "authentication failed"))
				return func() { unregCalls++ }, nil
			},
			Evict: func(err error) { evictedErr = err },
		}
		w, err := svc.SubscribeAuth(t.Context(), "c", tenant.Key{}, 0, cc, hooks)
		if w != nil || reasonOf(err) != reasons.Unauthenticated {
			t.Fatalf("SubscribeAuth = (%v, %v), want (nil, UNAUTHENTICATED)", w, err)
		}
		if reasonOf(evictedErr) != reasons.Unauthenticated {
			t.Fatalf("Evict callback got %v, want UNAUTHENTICATED", evictedErr)
		}
		if unregCalls != 1 {
			t.Fatalf("unregister called %d times, want 1", unregCalls)
		}
		if got := svc.Workers(fakeConsumerID); got != 0 {
			t.Fatalf("Workers = %d, want 0", got)
		}
		if got := svc.SubscriptionCount(); got != 0 {
			t.Fatalf("SubscriptionCount = %d, want 0", got)
		}
	})
}

func TestWorkerFailDiscardsQueuedDeliveriesAndPreservesFirstCause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fs := newFakeShards(t)
		ex := backgroundtest.New(t, clock.NewVirtual(clock.Real{}))
		svc := New(Config{Shards: fs, Executor: ex, StopOnFailure: func(err error) { t.Errorf("stop: %v", err) }})
		defer func() {
			if err := svc.Stop(); err != nil {
				t.Errorf("Stop: %v", err)
			}
		}()

		// Subtest 1: queued deliveries are discarded on w.Fail and Next checks closed before queue.
		var evict1 []error
		w1, err := svc.SubscribeAuth(t.Context(), "c", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), StreamHooks{
			Evict: func(err error) { evict1 = append(evict1, err) },
		})
		if err != nil {
			t.Fatal(err)
		}
		defer w1.Close()
		svc.mu.Lock()
		w1.queue = append(w1.queue, Delivered{Receipt: "queued-1"})
		svc.mu.Unlock()
		if got := w1.Queued(); got != 1 {
			t.Fatalf("Queued before Fail = %d, want 1", got)
		}
		w1.Fail(dberr.New(reasons.PermissionDenied, "revoked"))
		if got := w1.Queued(); got != 0 {
			t.Fatalf("Queued after Fail = %d, want 0", got)
		}
		if _, err := w1.Next(t.Context()); reasonOf(err) != reasons.PermissionDenied {
			t.Fatalf("Next after Fail = %v, want PERMISSION_DENIED", err)
		}
		if len(evict1) != 1 || reasonOf(evict1[0]) != reasons.PermissionDenied {
			t.Fatalf("evict1 = %v, want [PERMISSION_DENIED]", evict1)
		}

		// Subtest 2: DetachInvalid OBJECT_NOT_FOUND followed by ALTER TOKEN UNAUTHENTICATED keeps first cause.
		var evict2 []error
		w2, err := svc.SubscribeAuth(t.Context(), "c", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), StreamHooks{
			Evict: func(err error) { evict2 = append(evict2, err) },
		})
		if err != nil {
			t.Fatal(err)
		}
		defer w2.Close()
		svc.mu.Lock()
		w2.queue = append(w2.queue, Delivered{Receipt: "queued-2"})
		svc.mu.Unlock()
		gone, err := svc.DetachInvalid(func(ids.ObjectID, catalog.ObjectKind, string, string) (bool, error) { return false, nil })
		if err != nil {
			t.Fatal(err)
		}
		if err := CloseDispatchers(gone); err != nil {
			t.Fatal(err)
		}
		w2.Fail(dberr.New(reasons.Unauthenticated, "authentication failed"))
		if reasonOf(w2.Err()) != reasons.ObjectNotFound {
			t.Fatalf("w2.Err() = %v, want OBJECT_NOT_FOUND", w2.Err())
		}
		if got := w2.Queued(); got != 0 {
			t.Fatalf("w2.Queued() = %d, want 0", got)
		}
		_, err = w2.Next(t.Context())
		wantErrReason(t, "w2.Next()", err, reasons.ObjectNotFound)
		if len(evict2) != 1 || reasonOf(evict2[0]) != reasons.ObjectNotFound {
			t.Fatalf("evict2 = %v, want [OBJECT_NOT_FOUND]", evict2)
		}
	})
}

func TestSubscribeAuthChecksAuthBeforeDataShardCatchUpAndAttaching(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
		workerRole, _ := authz.ParseRoleName("worker")
		p, entry := makeAuthPrincipal(t, 1, "tok", workerRole, opt.None[time.Time]())
		pub := mustValidName(t, "schema", "public")
		// Grant CONSUME on tenanted tc, but omit ANY TENANT on fakeTenantType.
		snap := fakeAuthSnap{
			enabled: true,
			tokens:  map[ids.ObjectID]authz.TokenEntry{1: entry},
			grants: []authz.RequiredPrivilege{{
				Privilege: authz.PrivConsume,
				Target:    authz.ConsumerTarget(pub, mustValidName(t, "consumer", "tc")),
			}},
		}
		fs := newFakeShards(t)
		fs.authEnabled = true
		fs.authSnap = snap
		fs.now = now
		ex := backgroundtest.New(t, clock.NewVirtual(clock.Real{}))
		svc := New(Config{Shards: fs, Executor: ex, StopOnFailure: func(err error) { t.Errorf("stop: %v", err) }})
		defer func() {
			if err := svc.Stop(); err != nil {
				t.Errorf("Stop: %v", err)
			}
		}()

		cc := mintConsumeCap(t, p, now, snap, tenant.Key{})
		// Case 1: global consumer c without CONSUME -> PERMISSION_DENIED before Data Shard catch-up.
		if _, err := svc.SubscribeAuth(t.Context(), "c", tenant.Key{}, 0, cc, StreamHooks{}); reasonOf(err) != reasons.PermissionDenied {
			t.Fatalf("unauthorized SubscribeAuth(c) = %v, want PERMISSION_DENIED", err)
		}
		// Case 2: tenanted consumer tc with omitted tenant and no ANY TENANT -> PERMISSION_DENIED before Data Shard catch-up.
		if _, err := svc.SubscribeAuth(t.Context(), "tc", tenant.Key{}, 0, cc, StreamHooks{}); reasonOf(err) != reasons.PermissionDenied {
			t.Fatalf("unscoped SubscribeAuth(tc) without ANY TENANT = %v, want PERMISSION_DENIED", err)
		}
		if got := svc.Workers(fakeConsumerID); got != 0 {
			t.Fatalf("Workers(c) = %d, want 0", got)
		}
		if got := svc.Workers(fakeTenCons); got != 0 {
			t.Fatalf("Workers(tc) = %d, want 0", got)
		}
		for i, call := range fs.catchUps {
			if len(call) != 0 {
				t.Fatalf("catchUps[%d] caught up Data Shards %v despite failed auth", i, call)
			}
		}
	})
}

func TestSubscribeFailsClosedAndExtendChecksConsumeAndEmit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
		workerRole, _ := authz.ParseRoleName("worker")
		p, entry := makeAuthPrincipal(t, 1, "tok", workerRole, opt.None[time.Time]())
		pub := mustValidName(t, "schema", "public")
		snap := fakeAuthSnap{
			enabled: true,
			tokens:  map[ids.ObjectID]authz.TokenEntry{1: entry},
			grants: []authz.RequiredPrivilege{
				{Privilege: authz.PrivConsume, Target: authz.ConsumerTarget(pub, mustValidName(t, "consumer", "c"))},
				{Privilege: authz.PrivEmit, Target: authz.StreamTarget(pub, mustValidName(t, "stream", "s"))},
			},
		}
		fs := newFakeShards(t)
		fs.authEnabled = true
		fs.authSnap = snap
		fs.now = now
		ex := backgroundtest.New(t, clock.NewVirtual(clock.Real{}))
		svc := New(Config{Shards: fs, Executor: ex, StopOnFailure: func(err error) { t.Errorf("stop: %v", err) }})
		defer func() {
			if err := svc.Stop(); err != nil {
				t.Errorf("Stop: %v", err)
			}
		}()

		_, err := svc.Subscribe(t.Context(), "c", tenant.Key{}, 0)
		wantErrReason(t, "unauthenticated Subscribe with AuthEnabled=true", err, reasons.Internal)
		_, err = svc.SubscribeAuth(t.Context(), "c", tenant.Key{}, 0, auth.ConsumeCap{}, StreamHooks{})
		wantErrReason(t, "zero ConsumeCap", err, reasons.Internal)
		err = svc.Extend(t.Context(), Lease{Kind: LeaseDelivery, Target: "c", Receipt: "x"}, 0, auth.ExtendCap{})
		wantErrReason(t, "zero ExtendCap", err, reasons.Internal)

		ec := mintExtendCap(t, p, now, snap, tenant.Key{})
		delivRec, err := streamkey.EncodeReceipt(streamkey.Receipt{
			Kind: streamkey.ReceiptDelivery, ObjectID: fakeConsumerID, EventID: [16]byte{1}, Token: streamkey.NewReceiptToken(1),
		})
		if err != nil {
			t.Fatal(err)
		}
		schedRec, err := streamkey.EncodeReceipt(streamkey.Receipt{
			Kind: streamkey.ReceiptScheduled, ObjectID: fakeStreamID, Tenant: keyspace.NoTenant(), EventID: [16]byte{2}, Token: streamkey.NewReceiptToken(2),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := svc.Extend(t.Context(), Lease{Kind: LeaseDelivery, Target: "c", Receipt: delivRec}, 0, ec); err != nil {
			t.Fatalf("Extend delivery with CONSUME: %v", err)
		}
		if err := svc.Extend(t.Context(), Lease{Kind: LeaseScheduled, Target: "s", Receipt: schedRec}, 0, ec); err != nil {
			t.Fatalf("Extend scheduled with EMIT: %v", err)
		}
		// Schedule without CONSUME -> PERMISSION_DENIED before inspecting receipt.
		if err := svc.Extend(t.Context(), Lease{Kind: LeaseDelivery, Target: "sc", Receipt: "bad"}, 0, ec); reasonOf(err) != reasons.PermissionDenied {
			t.Fatalf("Extend schedule without CONSUME = %v, want PERMISSION_DENIED", err)
		}
		// Drop token from live snapshot -> UNAUTHENTICATED.
		fs.authSnap = fakeAuthSnap{enabled: true, tokens: map[ids.ObjectID]authz.TokenEntry{}}
		if err := svc.Extend(t.Context(), Lease{Kind: LeaseDelivery, Target: "c", Receipt: delivRec}, 0, ec); reasonOf(err) != reasons.Unauthenticated {
			t.Fatalf("Extend with dropped token = %v, want UNAUTHENTICATED", err)
		}
	})
}
