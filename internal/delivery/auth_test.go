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
	issuers map[ids.ObjectID]authz.IssuerEntry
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
func (s fakeAuthSnap) IssuerByID(id ids.ObjectID) (authz.IssuerEntry, bool) {
	e, ok := s.issuers[id]
	return e, ok
}
func (s fakeAuthSnap) IssuersByClaim(iss string) []authz.IssuerEntry {
	var out []authz.IssuerEntry
	for _, e := range s.issuers {
		if e.Issuer.String() == iss {
			out = append(out, e)
		}
	}
	return out
}
func (s fakeAuthSnap) Issuers() []authz.IssuerEntry {
	var out []authz.IssuerEntry
	for _, e := range s.issuers {
		out = append(out, e)
	}
	return out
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
func (fakeAuthSnap) SchemaTargetByID(ids.ObjectID) (authz.PrivilegeTarget, bool) {
	return authz.PrivilegeTarget{}, false
}
func (fakeAuthSnap) ObjectIdentityByID(ids.ObjectID) (authz.CatalogObjectIdentity, bool) {
	return authz.CatalogObjectIdentity{}, false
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
	lp, af := auth.VerifyLiveCredential(p, clock.WallOf(now), snap)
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
	lp, af := auth.VerifyLiveCredential(p, clock.WallOf(now), snap)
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
		hooks := RegisteredBinding(
			func(fail func(error), _ func(auth.LivePrincipal) error) (func(), error) {
				// Force concurrent eviction strictly after RegisterStream returns
				// and before s.attach acquires svc.mu.
				fail(dberr.New(reasons.Unauthenticated, "authentication failed"))
				return func() { unregCalls++ }, nil
			},
			func(err error) { evictedErr = err },
		)
		w, err := svc.Subscribe(t.Context(), "c", tenant.Key{}, 0, cc, hooks)
		if w != nil || reasonOf(err) != reasons.Unauthenticated {
			t.Fatalf("Subscribe = (%v, %v), want (nil, UNAUTHENTICATED)", w, err)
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

		// Subtest 1: queued deliveries are discarded on w.Fail, empty subscription
		// is removed before Close, and Next returns the terminal error.
		var evict1 []error
		w1, err := svc.Subscribe(t.Context(), "c", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), LoopbackBinding(func(err error) { evict1 = append(evict1, err) }))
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
		if got := svc.SubscriptionCount(); got != 0 {
			t.Fatalf("SubscriptionCount after Fail (before Close) = %d, want 0", got)
		}
		if got := svc.Workers(fakeConsumerID); got != 0 {
			t.Fatalf("Workers after Fail (before Close) = %d, want 0", got)
		}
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
		w2, err := svc.Subscribe(t.Context(), "c", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), LoopbackBinding(func(err error) { evict2 = append(evict2, err) }))
		if err != nil {
			t.Fatal(err)
		}
		defer w2.Close()
		svc.mu.Lock()
		w2.queue = append(w2.queue, Delivered{Receipt: "queued-2"})
		svc.mu.Unlock()
		if err := svc.DetachInvalid(func(ids.ObjectID, catalog.ObjectKind, string, string) (bool, error) { return false, nil }); err != nil {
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

		noopReg := func(func(error), func(auth.LivePrincipal) error) (func(), error) { return func() {}, nil }
		validBind := RegisteredBinding(noopReg, func(error) {})
		cc := mintConsumeCap(t, p, now, snap, tenant.Key{})
		// Case 1: global consumer c without CONSUME -> PERMISSION_DENIED before Data Shard catch-up.
		if _, err := svc.Subscribe(t.Context(), "c", tenant.Key{}, 0, cc, validBind); reasonOf(err) != reasons.PermissionDenied {
			t.Fatalf("unauthorized Subscribe(c) = %v, want PERMISSION_DENIED", err)
		}
		// Case 2: tenanted consumer tc with omitted tenant and no ANY TENANT -> PERMISSION_DENIED before Data Shard catch-up.
		if _, err := svc.Subscribe(t.Context(), "tc", tenant.Key{}, 0, cc, validBind); reasonOf(err) != reasons.PermissionDenied {
			t.Fatalf("unscoped Subscribe(tc) without ANY TENANT = %v, want PERMISSION_DENIED", err)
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

		noopReg := func(func(error), func(auth.LivePrincipal) error) (func(), error) { return func() {}, nil }
		validBind := RegisteredBinding(noopReg, func(error) {})
		cc := mintConsumeCap(t, p, now, snap, tenant.Key{})
		tnA := fakeTenantKey(t, "a")
		tnB := fakeTenantKey(t, "b")

		// Loopback caps fail closed when AuthEnabled == true in both Subscribe and Extend.
		_, err := svc.Subscribe(t.Context(), "c", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), LoopbackBinding(func(error) {}))
		wantErrReason(t, "loopback Subscribe with AuthEnabled=true and LoopbackBinding", err, reasons.Internal)
		_, err = svc.Subscribe(t.Context(), "c", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), validBind)
		wantErrReason(t, "loopback Subscribe with AuthEnabled=true and RegisteredBinding", err, reasons.Internal)
		err = svc.Extend(t.Context(), Extension{Kind: DeliveryExtension, Target: "c", Receipt: "x"}, 0, internalcap.MintLoopbackExtend())
		wantErrReason(t, "loopback Extend with AuthEnabled=true", err, reasons.Internal)

		// With AuthEnabled == false, LoopbackBinding rejects nil evict and a
		// loopback cap rejects RegisteredBinding.
		fsOff := newFakeShards(t)
		svcOff := New(Config{Shards: fsOff, Executor: ex, StopOnFailure: func(err error) { t.Errorf("stop: %v", err) }})
		defer func() {
			if err := svcOff.Stop(); err != nil {
				t.Errorf("Stop: %v", err)
			}
		}()
		_, err = svcOff.Subscribe(t.Context(), "c", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), LoopbackBinding(nil))
		wantErrReason(t, "LoopbackBinding with nil evict", err, reasons.Internal)
		_, err = svcOff.Subscribe(t.Context(), "c", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), validBind)
		wantErrReason(t, "loopback cap with RegisteredBinding when AuthEnabled=false", err, reasons.Internal)

		// Authenticated cap requires RegisteredBinding with non-nil callbacks.
		_, err = svc.Subscribe(t.Context(), "c", tenant.Key{}, 0, auth.ConsumeCap{}, validBind)
		wantErrReason(t, "zero ConsumeCap", err, reasons.Internal)
		_, err = svc.Subscribe(t.Context(), "c", tenant.Key{}, 0, cc, nil)
		wantErrReason(t, "nil StreamBinding", err, reasons.Internal)
		_, err = svc.Subscribe(t.Context(), "c", tenant.Key{}, 0, cc, LoopbackBinding(func(error) {}))
		wantErrReason(t, "authenticated cap with LoopbackBinding", err, reasons.Internal)
		_, err = svc.Subscribe(t.Context(), "c", tenant.Key{}, 0, cc, RegisteredBinding(nil, func(error) {}))
		wantErrReason(t, "RegisteredBinding with nil register", err, reasons.Internal)
		_, err = svc.Subscribe(t.Context(), "c", tenant.Key{}, 0, cc, RegisteredBinding(noopReg, nil))
		wantErrReason(t, "RegisteredBinding with nil evict", err, reasons.Internal)

		// Tenant-mismatched ConsumeCap and ExtendCap fail closed with INTERNAL.
		_, err = svc.Subscribe(t.Context(), "tc", tnA, 0, cc, validBind)
		wantErrReason(t, "mismatched ConsumeCap tenant", err, reasons.Internal)
		err = svc.Extend(t.Context(), Extension{Kind: DeliveryExtension, Target: "c", Receipt: "x"}, 0, auth.ExtendCap{})
		wantErrReason(t, "zero ExtendCap", err, reasons.Internal)

		ec := mintExtendCap(t, p, now, snap, tenant.Key{})
		err = svc.Extend(t.Context(), Extension{Kind: DeliveryExtension, Target: "tc", Tenant: tnB, Receipt: "x"}, 0, ec)
		wantErrReason(t, "mismatched ExtendCap tenant", err, reasons.Internal)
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
		if err := svc.Extend(t.Context(), Extension{Kind: DeliveryExtension, Target: "c", Receipt: delivRec}, 0, ec); err != nil {
			t.Fatalf("Extend delivery with CONSUME: %v", err)
		}
		if err := svc.Extend(t.Context(), Extension{Kind: ScheduledExtension, Target: "s", Receipt: schedRec}, 0, ec); err != nil {
			t.Fatalf("Extend scheduled with EMIT: %v", err)
		}
		// Schedule without CONSUME -> PERMISSION_DENIED before inspecting receipt.
		if err := svc.Extend(t.Context(), Extension{Kind: DeliveryExtension, Target: "sc", Receipt: "bad"}, 0, ec); reasonOf(err) != reasons.PermissionDenied {
			t.Fatalf("Extend schedule without CONSUME = %v, want PERMISSION_DENIED", err)
		}
		// Drop token from live snapshot -> UNAUTHENTICATED.
		fs.authSnap = fakeAuthSnap{enabled: true, tokens: map[ids.ObjectID]authz.TokenEntry{}}
		if err := svc.Extend(t.Context(), Extension{Kind: DeliveryExtension, Target: "c", Receipt: delivRec}, 0, ec); reasonOf(err) != reasons.Unauthenticated {
			t.Fatalf("Extend with dropped token = %v, want UNAUTHENTICATED", err)
		}
	})
}

func TestExtendChecksAuthBeforeDataShardCatchUpAndFenceLookup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
		anyRole, _ := authz.ParseRoleName("any_only")
		p, entry := makeAuthPrincipal(t, 1, "tok", anyRole, opt.None[time.Time]())
		// Grant ANY TENANT so AuthorizeExtend entry cap succeeds, without CONSUME on tc or EMIT on ts.
		snap := fakeAuthSnap{
			enabled: true,
			tokens:  map[ids.ObjectID]authz.TokenEntry{1: entry},
			grants: []authz.RequiredPrivilege{{
				Privilege: authz.PrivAnyTenant,
				Target:    authz.TenantTypeTarget(fakeTenantType),
			}},
		}
		fs := newFakeShards(t)
		fs.authEnabled = true
		fs.authSnap = snap
		fs.now = now
		fs.fenced["a"] = [16]byte{7}
		ex := backgroundtest.New(t, clock.NewVirtual(clock.Real{}))
		svc := New(Config{Shards: fs, Executor: ex, StopOnFailure: func(err error) { t.Errorf("stop: %v", err) }})
		defer func() {
			if err := svc.Stop(); err != nil {
				t.Errorf("Stop: %v", err)
			}
		}()

		tnA := fakeTenantKey(t, "a")
		ec := mintExtendCap(t, p, now, snap, tnA)
		err := svc.Extend(t.Context(), Extension{Kind: DeliveryExtension, Target: "tc", Tenant: tnA, Receipt: "bad"}, 0, ec)
		wantErrReason(t, "unauthorized delivery Extend on fenced tenant", err, reasons.PermissionDenied)
		err = svc.Extend(t.Context(), Extension{Kind: ScheduledExtension, Target: "ts", Tenant: tnA, Receipt: "bad"}, 0, ec)
		wantErrReason(t, "unauthorized scheduled Extend on fenced tenant", err, reasons.PermissionDenied)
		for i, call := range fs.catchUps {
			if len(call) != 0 {
				t.Fatalf("catchUps[%d] caught up Data Shards %v despite failed Extend auth", i, call)
			}
		}
	})
}

func TestWorkerNextChecksClosedBeforeQueuedDelivery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fs := newFakeShards(t)
		ex := backgroundtest.New(t, clock.NewVirtual(clock.Real{}))
		svc := New(Config{Shards: fs, Executor: ex, StopOnFailure: func(err error) { t.Errorf("stop: %v", err) }})
		w, err := svc.Subscribe(t.Context(), "c", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		svc.mu.Lock()
		w.queue = append(w.queue, Delivered{Receipt: "buffered-on-stop"})
		svc.mu.Unlock()
		if err := svc.Stop(); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		if !w.Closed() || w.Queued() != 1 {
			t.Fatalf("after Stop: closed=%t queued=%d, want (true, 1)", w.Closed(), w.Queued())
		}
		if _, err := w.Next(t.Context()); reasonOf(err) != reasons.LeaderUnavailable {
			t.Fatalf("Next on stopped worker with queued delivery = %v, want LEADER_UNAVAILABLE", err)
		}

		// Closed worker with an explicit closeErr and retained queue returns closeErr.
		svc2 := New(Config{Shards: fs, Executor: ex, StopOnFailure: func(err error) { t.Errorf("stop: %v", err) }})
		defer func() {
			if err := svc2.Stop(); err != nil {
				t.Errorf("Stop: %v", err)
			}
		}()
		w2, err := svc2.Subscribe(t.Context(), "c", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		defer w2.Close()
		svc2.mu.Lock()
		w2.queue = append(w2.queue, Delivered{Receipt: "buffered-on-err"})
		w2.closed = true
		w2.closeErr = dberr.New(reasons.Unauthenticated, "evicted")
		svc2.mu.Unlock()
		if _, err := w2.Next(t.Context()); reasonOf(err) != reasons.Unauthenticated {
			t.Fatalf("Next on closed-with-err worker with queued delivery = %v, want UNAUTHENTICATED", err)
		}
	})
}

type hookPostAttachShards struct {
	*fakeShards
	onLeading      func(ids.ShardID) error
	onOpenMetaView func(call int) error
	metaCalls      int
}

func (h *hookPostAttachShards) Leading(id ids.ShardID) error {
	if h.onLeading != nil {
		if err := h.onLeading(id); err != nil {
			return err
		}
	}
	return h.fakeShards.Leading(id)
}

func (h *hookPostAttachShards) OpenMetaView() (MetaView, error) {
	h.mu.Lock()
	h.metaCalls++
	call := h.metaCalls
	h.mu.Unlock()
	if h.onOpenMetaView != nil {
		if err := h.onOpenMetaView(call); err != nil {
			return nil, err
		}
	}
	return h.fakeShards.OpenMetaView()
}

func TestSubscribePostAttachFailurePreservesFirstCause(t *testing.T) {
	evictErr := dberr.New(reasons.Unauthenticated, "evicted")
	leaderErr := dberr.New(reasons.LeaderUnavailable, "lost lead")
	viewErr := dberr.New(reasons.LeaderUnavailable, "meta view failed")

	for _, tc := range []struct {
		name  string
		setup func(fs *fakeShards, hs *hookPostAttachShards, failRef *func(error))
	}{
		{
			name: "Leading meta",
			setup: func(_ *fakeShards, hs *hookPostAttachShards, failRef *func(error)) {
				hs.onLeading = func(id ids.ShardID) error {
					if id == fakeMetaShard {
						(*failRef)(evictErr)
						return leaderErr
					}
					return nil
				}
			},
		},
		{
			name: "Leading data shard",
			setup: func(_ *fakeShards, hs *hookPostAttachShards, failRef *func(error)) {
				hs.onLeading = func(id ids.ShardID) error {
					if id == fakeGlobalShard {
						(*failRef)(evictErr)
						return leaderErr
					}
					return nil
				}
			},
		},
		{
			name: "revalidate OpenMetaView error",
			setup: func(fs *fakeShards, hs *hookPostAttachShards, failRef *func(error)) {
				hs.onLeading = func(id ids.ShardID) error {
					if id == fakeMetaShard {
						fs.mu.Lock()
						fs.metaVer++
						fs.mu.Unlock()
					}
					return nil
				}
				hs.onOpenMetaView = func(call int) error {
					if call == 2 {
						(*failRef)(evictErr)
						return viewErr
					}
					return nil
				}
			},
		},
		{
			name: "revalidate invalid target",
			setup: func(fs *fakeShards, hs *hookPostAttachShards, failRef *func(error)) {
				hs.onLeading = func(id ids.ShardID) error {
					if id == fakeMetaShard {
						fs.mu.Lock()
						delete(fs.metaKV, string(catalog.NameKey(fakeNSID, "c")))
						fs.metaVer++
						fs.mu.Unlock()
						(*failRef)(evictErr)
					}
					return nil
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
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
				ex := backgroundtest.New(t, clock.NewVirtual(clock.Real{}))
				fs := newFakeShards(t)
				fs.authEnabled = true
				fs.authSnap = snap
				fs.now = now
				hs := &hookPostAttachShards{fakeShards: fs}
				var failFn func(error)
				tc.setup(fs, hs, &failFn)
				svc := New(Config{Shards: hs, Executor: ex, StopOnFailure: func(err error) { t.Errorf("stop: %v", err) }})
				defer func() {
					if err := svc.Stop(); err != nil {
						t.Errorf("Stop: %v", err)
					}
				}()
				cc := mintConsumeCap(t, p, now, snap, tenant.Key{})
				var unregCalls int
				binding := RegisteredBinding(
					func(fail func(error), _ func(auth.LivePrincipal) error) (func(), error) {
						failFn = fail
						return func() { unregCalls++ }, nil
					},
					func(error) {},
				)
				_, err := svc.Subscribe(t.Context(), "c", tenant.Key{}, 0, cc, binding)
				wantErrReason(t, tc.name, err, reasons.Unauthenticated)
				if unregCalls != 1 {
					t.Fatalf("unregister called %d times, want 1", unregCalls)
				}
			})
		})
	}
}

func makeBoundJWTPrincipal(t *testing.T, issuerID ids.ObjectID, gen authz.IssuerGeneration, role authz.RoleName, tn tenant.Key, exp time.Time) (authz.Principal, authz.IssuerEntry) {
	t.Helper()
	name, err := authz.ParseIssuerName("bound_idp")
	if err != nil {
		t.Fatal(err)
	}
	claim, err := authz.ParseIssuerClaim("https://bound.example")
	if err != nil {
		t.Fatal(err)
	}
	jwksURL, err := authz.ParseJWKSURL("https://bound.example/jwks")
	if err != nil {
		t.Fatal(err)
	}
	aud, err := authz.ParseAudience("osmia")
	if err != nil {
		t.Fatal(err)
	}
	sub, err := authz.ParseSubject("sub-1")
	if err != nil {
		t.Fatal(err)
	}
	entry := authz.IssuerEntry{
		ID:         issuerID,
		Name:       name,
		Issuer:     claim,
		JWKSURL:    jwksURL,
		Audience:   aud,
		Roles:      []authz.RoleName{role},
		Generation: gen,
	}
	cred, err := authz.NewJWTCredential(issuerID, name, gen, sub)
	if err != nil {
		t.Fatal(err)
	}
	p, err := authz.NewPrincipal(authz.PrincipalSpec{
		Credential: opt.Some(cred),
		Scope:      authz.TenantScope(tn),
		Roles:      []authz.RoleName{role},
		ExpiresAt:  opt.Some(exp),
	})
	if err != nil {
		t.Fatal(err)
	}
	return p, entry
}

func TestGlobalTargetUnboundScopePrecedenceAndVerifyLiveJWT(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
		tnA := fakeTenantKey(t, "a")
		pub := mustValidName(t, "schema", "public")
		workerRole, _ := authz.ParseRoleName("worker")
		// Even with CONSUME and EMIT on the global targets, a tenant-bound JWT must get PERMISSION_DENIED before checkPartition.
		p, iss := makeBoundJWTPrincipal(t, 9, 1, workerRole, tnA, now.Add(time.Hour))
		snap := fakeAuthSnap{
			enabled: true,
			issuers: map[ids.ObjectID]authz.IssuerEntry{9: iss},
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

		noopReg := func(func(error), func(auth.LivePrincipal) error) (func(), error) { return func() {}, nil }
		validBind := RegisteredBinding(noopReg, func(error) {})
		ccBound := mintConsumeCap(t, p, now, snap, tnA)
		ecBound := mintExtendCap(t, p, now, snap, tnA)

		// Missing target stays OBJECT_NOT_FOUND before scope/partition checks.
		_, err := svc.Subscribe(t.Context(), "missing_c", tnA, 0, ccBound, validBind)
		wantErrReason(t, "Subscribe missing target", err, reasons.ObjectNotFound)
		err = svc.Extend(t.Context(), Extension{Kind: DeliveryExtension, Target: "missing_c", Tenant: tnA, Receipt: "x"}, 0, ecBound)
		wantErrReason(t, "Extend missing target", err, reasons.ObjectNotFound)

		// Global target with tenant-bound JWT returns PERMISSION_DENIED (NOT INVALID_REQUEST).
		_, err = svc.Subscribe(t.Context(), "c", tnA, 0, ccBound, validBind)
		wantErrReason(t, "Subscribe global with bound JWT", err, reasons.PermissionDenied)
		err = svc.Extend(t.Context(), Extension{Kind: DeliveryExtension, Target: "c", Tenant: tnA, Receipt: "x"}, 0, ecBound)
		wantErrReason(t, "Extend delivery global with bound JWT", err, reasons.PermissionDenied)
		err = svc.Extend(t.Context(), Extension{Kind: ScheduledExtension, Target: "s", Tenant: tnA, Receipt: "x"}, 0, ecBound)
		wantErrReason(t, "Extend scheduled global with bound JWT", err, reasons.PermissionDenied)

		// Unbound principal passing a tenant to a global target still gets INVALID_REQUEST from checkPartition.
		pUnbound, tokUnbound := makeAuthPrincipal(t, 1, "unbound", authz.RoleAdmin(), opt.None[time.Time]())
		fs.authSnap = fakeAuthSnap{
			enabled: true,
			tokens:  map[ids.ObjectID]authz.TokenEntry{1: tokUnbound},
			issuers: map[ids.ObjectID]authz.IssuerEntry{9: iss},
		}
		ccUnbound := mintConsumeCap(t, pUnbound, now, fs.authSnap, tnA)
		ecUnbound := mintExtendCap(t, pUnbound, now, fs.authSnap, tnA)
		_, err = svc.Subscribe(t.Context(), "c", tnA, 0, ccUnbound, validBind)
		wantErrReason(t, "Subscribe global with unbound + tenant", err, reasons.InvalidRequest)
		err = svc.Extend(t.Context(), Extension{Kind: DeliveryExtension, Target: "c", Tenant: tnA, Receipt: "x"}, 0, ecUnbound)
		wantErrReason(t, "Extend global with unbound + tenant", err, reasons.InvalidRequest)

		// verifyLive reflects JWT issuer generation bump and expiry.
		if _, err := svc.verifyLive(p); err != nil {
			t.Fatalf("verifyLive(live JWT): %v", err)
		}
		issBumped := iss
		issBumped.Generation = 2
		fs.authSnap = fakeAuthSnap{enabled: true, issuers: map[ids.ObjectID]authz.IssuerEntry{9: issBumped}}
		wantErrReason(t, "verifyLive after issuer generation bump", func() error { _, e := svc.verifyLive(p); return e }(), reasons.Unauthenticated)
		fs.authSnap = snap
		fs.now = now.Add(time.Hour)
		wantErrReason(t, "verifyLive after JWT exp", func() error { _, e := svc.verifyLive(p); return e }(), reasons.Unauthenticated)
	})
}
