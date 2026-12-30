//go:build osmiatest

package node

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node/internal/watchreg"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func nodeTestWatchID(n uint64) ids.WatchID {
	var b [ids.WatchIDSize]byte
	binary.BigEndian.PutUint64(b[8:], n)
	id, err := ids.WatchIDFromBytes(b[:])
	if err != nil {
		panic(err)
	}
	return id
}

func nodeTestPrincipal(t *testing.T) authz.Principal {
	t.Helper()
	role, err := authz.ParseRoleName("reader")
	if err != nil {
		t.Fatal(err)
	}
	p, err := authz.NewPrincipal(authz.PrincipalSpec{
		Scope: authz.UnboundScope(),
		Roles: []authz.RoleName{role},
	})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func nodeTestFenceToken(t *testing.T, seed byte) fencetoken.Digest {
	t.Helper()
	raw, err := fencetoken.GenerateFenceToken(bytes.NewReader(bytes.Repeat([]byte{seed}, 32)))
	if err != nil {
		t.Fatal(err)
	}
	d, err := fencetoken.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func tableSpanOnShard(t *testing.T, sh *shardUnit, name string) (ids.ObjectID, keyspace.Span) {
	t.Helper()
	v, err := sh.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	target, found, err := catalog.Get(v.Get).Name(catalog.PublicID, name)
	if err != nil || !found {
		t.Fatalf("resolve table %s: found=%v err=%v", name, found, err)
	}
	return target.ID, tablekey.TableRowGroupSpan(target.ID)
}

func TestNodeWatchFourStepProtocolAndRefKV(t *testing.T) {
	n, p := openTestNode(t, clock.Real{})
	tnA, _, shardA, _ := distinctShardTenants(t, p)
	shA := n.byID[ids.ShardID(shardA)]

	mustRun(t, p, tenant.Key{},
		"CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
		"CREATE TABLE plans (id INT64, lim INT64, PRIMARY KEY (id)) SHARED",
		"CREATE TABLE items (tn tk_string, id INT64, qty INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
	)
	mustRun(t, p, tenant.Key{}, "INSERT INTO plans (id, lim) VALUES (1, 10)")
	mustRun(t, p, tnA, "INSERT INTO items (id, qty) VALUES (1, 5)")

	_, itemsSpan := tableSpanOnShard(t, shA, "items")
	_, plansSpan := tableSpanOnShard(t, n.global, "plans")
	itemsRange := commitrequest.Range{Lower: itemsSpan.Start, Upper: itemsSpan.End}
	plansRange := commitrequest.Range{Lower: plansSpan.Start, Upper: plansSpan.End}

	// Register a watch on shardA reading both local items and SHARED plans.
	baseLSN := shA.machine.AppliedLSN()
	baseRef := n.ref.PublishedLSN()
	h, wReg, err := n.watches.RegisterProvisional(t.Context(), watchreg.Spec{
		ID:          nodeTestWatchID(1),
		ShardID:     shA.id,
		BasePos:     watchreg.Pos{LSN: baseLSN, RefLSN: opt.Some(baseRef), CatalogVersion: ids.CatalogVersion(shA.catalogVersion()), ShardMapEpoch: n.router.currentMap().Epoch},
		ReadsShared: true,
		LocalReads:  []commitrequest.Range{itemsRange},
		SharedReads: []commitrequest.Range{plansRange},
		Principal:   nodeTestPrincipal(t),
	})
	if err != nil {
		t.Fatal(err)
	}
	h.Promote()
	defer h.Close()

	// Verify Step 1 (view published) and Step 2 (history updated) precede Step 3 (watch wake).
	var viewLSN logentry.LSN
	var histChanged bool
	var mu sync.Mutex
	n.watches.SetBeforeApplyLockHook(func(sid ids.ShardID, lsn logentry.LSN) {
		if sid != shA.id || lsn <= wReg.LSN {
			return
		}
		v, err := shA.machine.Views().View()
		if err != nil {
			t.Errorf("open view at beforeApplyLock: %v", err)
			return
		}
		gotLSN := v.LSN()
		_ = v.Close()
		ch := shA.history.CheckWatch(wReg.LSN, []commitrequest.Range{itemsRange})
		mu.Lock()
		viewLSN = gotLSN
		histChanged = ch != 0
		mu.Unlock()
	})
	t.Cleanup(func() { n.watches.SetBeforeApplyLockHook(nil) })

	mustRun(t, p, tnA, "INSERT INTO items (id, qty) VALUES (2, 7)")
	ev := <-h.Wake()
	if _, ok := ev.Outcome.(watchreg.OutcomeChanged); !ok {
		t.Fatalf("items write outcome = %T, want OutcomeChanged", ev.Outcome)
	}
	mu.Lock()
	gotViewLSN, gotHistChanged := viewLSN, histChanged
	mu.Unlock()
	if gotViewLSN < ev.Pos.LSN || !gotHistChanged {
		t.Fatalf("4-step violated: viewLSN=%d eventLSN=%d histChanged=%t", gotViewLSN, ev.Pos.LSN, gotHistChanged)
	}

	// Now watch SHARED plans from shardA and mutate plans on Global Shard.
	baseLSN = shA.machine.AppliedLSN()
	baseRef = n.ref.PublishedLSN()
	hRef, wRef, err := n.watches.RegisterProvisional(t.Context(), watchreg.Spec{
		ID:          nodeTestWatchID(2),
		ShardID:     shA.id,
		BasePos:     watchreg.Pos{LSN: baseLSN, RefLSN: opt.Some(baseRef), CatalogVersion: ids.CatalogVersion(shA.catalogVersion()), ShardMapEpoch: n.router.currentMap().Epoch},
		ReadsShared: true,
		SharedReads: []commitrequest.Range{plansRange},
		Principal:   nodeTestPrincipal(t),
	})
	if err != nil {
		t.Fatal(err)
	}
	hRef.Promote()
	defer hRef.Close()

	var refViewLSN logentry.LSN
	var refHistHit bool
	wRefLSN, ok := wRef.RefLSN.Get()
	if !ok {
		t.Fatalf("expected RefLSN on wRef, got %+v", wRef)
	}
	n.watches.SetBeforeRefApplyLockHook(func(lsn logentry.LSN) {
		if lsn <= wRefLSN {
			return
		}
		got := n.ref.PublishedLSN()
		_, _, hit := n.refSrc.Check(wRefLSN, []commitrequest.Range{plansRange})
		mu.Lock()
		refViewLSN = got
		refHistHit = hit
		mu.Unlock()
	})
	t.Cleanup(func() { n.watches.SetBeforeRefApplyLockHook(nil) })

	mustRun(t, p, tenant.Key{}, "INSERT INTO plans (id, lim) VALUES (2, 20)")
	evRef := <-hRef.Wake()
	if _, ok := evRef.Outcome.(watchreg.OutcomeChanged); !ok {
		t.Fatalf("SHARED plans write outcome = %T, want OutcomeChanged", evRef.Outcome)
	}
	evRefLSN, ok := evRef.Pos.RefLSN.Get()
	if !ok {
		t.Fatalf("expected RefLSN on evRef.Pos, got %+v", evRef.Pos)
	}
	mu.Lock()
	gotRefView, gotRefHit := refViewLSN, refHistHit
	mu.Unlock()
	if gotRefView < evRefLSN || !gotRefHit {
		t.Fatalf("RefKV 4-step violated: refView=%d eventRef=%d refHistHit=%t", gotRefView, evRefLSN, gotRefHit)
	}
}

func tenantTypeIdent(t *testing.T, n *Node, typeID ids.TenantTypeID) dberr.Ident {
	t.Helper()
	v, err := n.meta.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	names, err := catalog.Scan(v.Scan).TenantTypeNames()
	err = errors.Join(err, v.Close())
	if err != nil {
		t.Fatal(err)
	}
	id, ok := names[typeID]
	if !ok {
		t.Fatalf("tenant type ID %d missing from meta catalog", typeID)
	}
	return id
}

func TestNodeWatchFenceEvictionAndMetrics(t *testing.T) {
	reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatal(err)
	}
	h, _, codes := testHalter()
	n, err := Open(withExecutor(t, Options{InMemory: true, Clock: clock.Real{}, Metrics: reg, Stop: h.Stop}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cerr := n.Close(context.Background(), false); cerr != nil {
			t.Errorf("Close: %v", cerr)
		}
		if len(*codes) != 0 {
			t.Errorf("unexpected exit codes: %v", *codes)
		}
	})
	p, err := n.Lead(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	tn := tkTenant(t, p, "acme")
	tid, _ := tn.Get()
	typeName := tenantTypeIdent(t, n, tn.TypeID())
	shID := shardmap.Default().ShardForTenant(tn.TypeID(), tid)
	sh := n.byID[shID]

	// Meta shard must be excluded from watch metrics and rejected by RegisterProvisional.
	if _, _, err := n.watches.RegisterProvisional(t.Context(), watchreg.Spec{
		ID:        nodeTestWatchID(999),
		ShardID:   shardmap.MetaID,
		Principal: nodeTestPrincipal(t),
	}); err == nil {
		t.Fatal("RegisterProvisional accepted meta shard, want error")
	}

	tok1 := nodeTestFenceToken(t, 11)
	tok2 := nodeTestFenceToken(t, 22)
	var mu sync.Mutex
	evicted := map[ids.WatchID]error{}
	register := func(id uint64, tok fencetoken.Digest, reads []commitrequest.Range) *watchreg.Handle {
		wid := nodeTestWatchID(id)
		wh, _, err := n.watches.RegisterProvisional(t.Context(), watchreg.Spec{
			ID:              wid,
			ShardID:         sh.id,
			BasePos:         watchreg.Pos{LSN: sh.machine.AppliedLSN(), CatalogVersion: ids.CatalogVersion(sh.catalogVersion()), ShardMapEpoch: n.router.currentMap().Epoch},
			LocalReads:      reads,
			ReadRecordBytes: 100,
			Tenant: opt.Some(watchreg.TenantSpec{
				Key:        tn,
				TypeName:   typeName,
				FenceKey:   keyspace.ForTenant(tn.TypeID(), tid),
				FenceToken: tok,
			}),
			Principal: nodeTestPrincipal(t),
			Evict: func(e error) {
				mu.Lock()
				evicted[wid] = e
				mu.Unlock()
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		wh.Promote()
		return wh
	}

	whNone := register(1, fencetoken.Digest{}, nil)
	whTok1 := register(2, tok1, nil)
	lines := scrapeMetricLines(t, reg)
	if got, want := lines[fmt.Sprintf(`osmia_watches_active{shard_id=%q}`, sh.id)], fmt.Sprintf(`osmia_watches_active{shard_id=%q} 2`, sh.id); got != want {
		t.Fatalf("/metrics active = %q, want %q", got, want)
	}
	if got, want := lines[fmt.Sprintf(`osmia_watch_read_record_bytes{shard_id=%q}`, sh.id)], fmt.Sprintf(`osmia_watch_read_record_bytes{shard_id=%q} 200`, sh.id); got != want {
		t.Fatalf("/metrics bytes = %q, want %q", got, want)
	}
	if got, exists := lines[`osmia_watches_active{shard_id="meta"}`]; exists {
		t.Fatalf("/metrics leaked meta active series: %q", got)
	}
	if got, exists := lines[`osmia_watch_read_record_bytes{shard_id="meta"}`]; exists {
		t.Fatalf("/metrics leaked meta bytes series: %q", got)
	}

	// Real SQL FENCE TENANT evicts whNone (with fenceId, tenantType, tenant metadata and Watch message) and keeps whTok1.
	if _, _, err := p.ExecuteBatch(t.Context(), queryprocessor.Batch{
		Tenant: tn,
		Steps:  []queryprocessor.Step{{SQL: "FENCE TENANT"}},
		Fence:  tok1,
		Auth:   queryprocessor.DataBatch(internalcap.MintLoopbackDataTx()),
	}); err != nil {
		t.Fatalf("FENCE TENANT: %v", err)
	}
	evNone := <-whNone.Wake()
	if of, ok := evNone.Outcome.(watchreg.OutcomeFenced); !ok || !of.Fenced || !of.FenceID.IsSome() {
		t.Fatalf("FENCE wake outcome = %+v, want OutcomeFenced with FenceID", evNone.Outcome)
	}
	mu.Lock()
	eNone := evicted[whNone.ID()]
	_, tok1Gone := evicted[whTok1.ID()]
	mu.Unlock()
	if de, ok := errors.AsType[*dberr.Error](eNone); !ok || de.Reason() != reasons.TenantFenced {
		t.Fatalf("FENCE evict error = %v, want TENANT_FENCED", eNone)
	} else if tt, hasType := de.Value(reasons.MetadataTenantType); !hasType || tt != typeName.String() {
		t.Fatalf("FENCE evict error tenantType = (%q, %t), want %q", tt, hasType, typeName.String())
	} else if tnv, hasTN := de.Value(reasons.MetadataTenant); !hasTN || tnv != tid {
		t.Fatalf("FENCE evict error tenant = (%q, %t), want %q", tnv, hasTN, tid)
	} else if _, hasFID := de.Value(reasons.MetadataFenceId); !hasFID {
		t.Fatalf("FENCE evict error missing fenceId metadata: %v", eNone)
	} else if strings.Contains(de.Error(), "which it cannot carry") || !strings.Contains(de.Error(), "fence_token") {
		t.Fatalf("unexpected Watch fence message: %q", de.Error())
	}
	if tok1Gone {
		t.Fatal("matching-token watch was evicted by FENCE TENANT")
	}

	// FENCE TENANT FORCE replaces with tok2 and evicts whTok1.
	if _, _, err := p.ExecuteBatch(t.Context(), queryprocessor.Batch{
		Tenant: tn,
		Steps:  []queryprocessor.Step{{SQL: "FENCE TENANT FORCE"}},
		Fence:  tok2,
		Auth:   queryprocessor.DataBatch(internalcap.MintLoopbackDataTx()),
	}); err != nil {
		t.Fatalf("FENCE TENANT FORCE: %v", err)
	}
	evTok1 := <-whTok1.Wake()
	if of, ok := evTok1.Outcome.(watchreg.OutcomeFenced); !ok || !of.Fenced {
		t.Fatalf("FENCE FORCE wake outcome = %+v, want OutcomeFenced(Fenced=true)", evTok1.Outcome)
	}
	mu.Lock()
	eTok1 := evicted[whTok1.ID()]
	mu.Unlock()
	if de, ok := errors.AsType[*dberr.Error](eTok1); !ok || de.Reason() != reasons.TenantFenced {
		t.Fatalf("FENCE FORCE evict error = %v, want TENANT_FENCED", eTok1)
	} else if fid, hasFID := de.Value(reasons.MetadataFenceId); !hasFID {
		t.Fatalf("FENCE FORCE evict error missing fenceId metadata: %v", eTok1)
	} else if got, _ := evTok1.Outcome.(watchreg.OutcomeFenced).FenceID.Get(); fid != got.IdentName() {
		t.Fatalf("FENCE FORCE fenceId mismatch: meta=%q outcome=%q", fid, got.IdentName())
	} else if strings.Contains(de.Error(), "which it cannot carry") || !strings.Contains(de.Error(), "fence_token") {
		t.Fatalf("unexpected FENCE FORCE Watch message: %q", de.Error())
	}

	// UNFENCE TENANT FORCE evicts a tok2 watch without fenceId metadata.
	whTok2 := register(3, tok2, nil)
	if _, _, err := p.ExecuteBatch(t.Context(), queryprocessor.Batch{
		Tenant: tn,
		Steps:  []queryprocessor.Step{{SQL: "UNFENCE TENANT FORCE"}},
		Auth:   queryprocessor.DataBatch(internalcap.MintLoopbackDataTx()),
	}); err != nil {
		t.Fatalf("UNFENCE TENANT FORCE: %v", err)
	}
	evTok2 := <-whTok2.Wake()
	if of, ok := evTok2.Outcome.(watchreg.OutcomeFenced); !ok || of.Fenced || of.FenceID.IsSome() {
		t.Fatalf("UNFENCE wake outcome = %+v, want OutcomeFenced(Fenced=false, no FenceID)", evTok2.Outcome)
	}
	mu.Lock()
	eTok2 := evicted[whTok2.ID()]
	mu.Unlock()
	if de, ok := errors.AsType[*dberr.Error](eTok2); !ok || de.Reason() != reasons.TenantFenced {
		t.Fatalf("UNFENCE evict error = %v, want TENANT_FENCED", eTok2)
	} else if tt, hasType := de.Value(reasons.MetadataTenantType); !hasType || tt != typeName.String() {
		t.Fatalf("UNFENCE evict error tenantType = (%q, %t), want %q", tt, hasType, typeName.String())
	} else if _, hasFID := de.Value(reasons.MetadataFenceId); hasFID {
		t.Fatalf("UNFENCE evict error unexpectedly included fenceId: %v", eTok2)
	} else if !strings.Contains(de.Error(), "fence_token") {
		t.Fatalf("unexpected UNFENCE Watch message: %q", de.Error())
	}

	// Single-entry FENCE TENANT + overlapping data write: OutcomeFenced takes precedence over OutcomeChanged.
	mustRun(t, p, tenant.Key{}, "CREATE TABLE watch_items (tn tk_string, id INT64, qty INT64, PRIMARY KEY (id)) TENANT KEY (tn)")
	mustRun(t, p, tn, "INSERT INTO watch_items (id, qty) VALUES (0, 0)")
	_, itemsSpan := tableSpanOnShard(t, sh, "watch_items")
	itemsRange := commitrequest.Range{Lower: itemsSpan.Start, Upper: itemsSpan.End}
	whPrecedence := register(4, fencetoken.Digest{}, []commitrequest.Range{itemsRange})
	if _, _, err := p.ExecuteBatch(t.Context(), queryprocessor.Batch{
		Tenant: tn,
		Steps: []queryprocessor.Step{
			{SQL: "FENCE TENANT"},
			{SQL: "INSERT INTO watch_items (id, qty) VALUES (1, 10)"},
		},
		Fence: tok1,
		Auth:  queryprocessor.DataBatch(internalcap.MintLoopbackDataTx()),
	}); err != nil {
		t.Fatalf("FENCE + INSERT batch: %v", err)
	}
	evPrec := <-whPrecedence.Wake()
	if _, ok := evPrec.Outcome.(watchreg.OutcomeFenced); !ok {
		t.Fatalf("single-entry FENCE+data outcome = %T, want OutcomeFenced", evPrec.Outcome)
	}
	mu.Lock()
	ePrec := evicted[whPrecedence.ID()]
	mu.Unlock()
	if de, ok := errors.AsType[*dberr.Error](ePrec); !ok || de.Reason() != reasons.TenantFenced {
		t.Fatalf("single-entry FENCE+data evict error = %v, want TENANT_FENCED", ePrec)
	}

	// TableDeleteRange over tenant_fence triggers OnShardFencesReplaced and evicts a matching-token watch.
	whRangeDel := register(5, tok1, nil)
	delEntry, err := logentry.EncodeEntry(logentry.Entry{
		LeaderTime: func() ids.Stamp {
			lt, _ := sh.machine.Views().LeaderTime().Get()
			return lt.Add(ids.DurationMicrosOf(time.Millisecond))
		}(),
		Mutations: []logentry.Mutation{logentry.TableDeleteRange{Lower: keys.TenantFence.Tag(), Upper: keys.TenantFence.End()}},
	})
	if err != nil {
		t.Fatal(err)
	}
	ticket := journaltest.MustAppend(t, t.Context(), sh.log, delEntry)
	if err := sh.log.WaitCommitted(t.Context(), ticket); err != nil {
		t.Fatal(err)
	}
	if err := n.waitShardAppliedLSN(t.Context(), sh, ticket.LSN()); err != nil {
		t.Fatal(err)
	}
	evRangeDel := <-whRangeDel.Wake()
	if of, ok := evRangeDel.Outcome.(watchreg.OutcomeFenced); !ok || of.Fenced || of.FenceID.IsSome() {
		t.Fatalf("TableDeleteRange tenant_fence outcome = %+v, want OutcomeFenced(Fenced=false, no FenceID)", evRangeDel.Outcome)
	}
	mu.Lock()
	eRangeDel := evicted[whRangeDel.ID()]
	mu.Unlock()
	if de, ok := errors.AsType[*dberr.Error](eRangeDel); !ok || de.Reason() != reasons.TenantFenced {
		t.Fatalf("TableDeleteRange evict error = %v, want TENANT_FENCED", eRangeDel)
	}

	whNone.Close()
	whTok1.Close()
	whTok2.Close()
	whPrecedence.Close()
	whRangeDel.Close()
}

func TestNodeWatchInstallSnapshotRestoresAndLifecycle(t *testing.T) {
	n1, p1 := openTestNode(t, clock.Real{})
	tnA, _, shardA, _ := distinctShardTenants(t, p1)
	shA1 := n1.byID[ids.ShardID(shardA)]

	mustRun(t, p1, tenant.Key{},
		"CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
		"CREATE TABLE plans (id INT64, lim INT64, PRIMARY KEY (id)) SHARED",
	)
	mustRun(t, p1, tenant.Key{}, "INSERT INTO plans (id, lim) VALUES (1, 10)", "INSERT INTO plans (id, lim) VALUES (2, 20)")
	tid, _ := tnA.Get()

	// Open a second node directly so we verify real Node.Close closes n2.watches.
	h2, _, codes2 := testHalter()
	n2, err := Open(withExecutor(t, Options{InMemory: true, Clock: clock.Real{}, Stop: h2.Stop}))
	if err != nil {
		t.Fatal(err)
	}
	closed2 := false
	t.Cleanup(func() {
		if !closed2 {
			if cerr := n2.Close(context.Background(), false); cerr != nil {
				t.Errorf("n2.Close: %v", cerr)
			}
		}
		if len(*codes2) != 0 {
			t.Errorf("n2 unexpected exit codes: %v", *codes2)
		}
	})
	p2, err := n2.Lead(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	mustRun(t, p2, tenant.Key{}, "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING")
	typeName := tenantTypeIdent(t, n2, tnA.TypeID())
	shA2 := n2.byID[ids.ShardID(shardA)]

	// Advance n1's shA1 past shA2 by fencing tnA (and forcing a second fence entry
	// so shA1.LSN > shA2.LSN even after catalog sync).
	tok := nodeTestFenceToken(t, 33)
	for _, stmt := range []string{"FENCE TENANT", "FENCE TENANT FORCE"} {
		if _, _, err := p1.ExecuteBatch(t.Context(), queryprocessor.Batch{
			Tenant: tnA,
			Steps:  []queryprocessor.Step{{SQL: stmt}},
			Fence:  tok,
			Auth:   queryprocessor.DataBatch(internalcap.MintLoopbackDataTx()),
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := n1.waitShardApplied(t.Context(), shA1); err != nil {
		t.Fatal(err)
	}
	if err := n1.waitShardApplied(t.Context(), n1.global); err != nil {
		t.Fatal(err)
	}
	if err := n2.waitShardApplied(t.Context(), shA2); err != nil {
		t.Fatal(err)
	}
	snapA, err := (shardApplier{n: n1, sh: shA1}).TakeSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = snapA.Close() }()

	// Register one tokenless watch on n2 (evicted by fenced snapshot) and one
	// matching-token watch (woken by OutcomeSnapshotRestored).
	var mu sync.Mutex
	var fencedErr error
	hFenced, _, err := n2.watches.RegisterProvisional(t.Context(), watchreg.Spec{
		ID:      nodeTestWatchID(10),
		ShardID: shA2.id,
		BasePos: watchreg.Pos{LSN: shA2.machine.AppliedLSN(), CatalogVersion: ids.CatalogVersion(shA2.catalogVersion()), ShardMapEpoch: n2.router.currentMap().Epoch},
		Tenant: opt.Some(watchreg.TenantSpec{
			Key:      tnA,
			TypeName: typeName,
			FenceKey: keyspace.ForTenant(tnA.TypeID(), tid),
		}),
		Principal: nodeTestPrincipal(t),
		Evict: func(e error) {
			mu.Lock()
			fencedErr = e
			mu.Unlock()
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	hFenced.Promote()
	defer hFenced.Close()

	hRestored, _, err := n2.watches.RegisterProvisional(t.Context(), watchreg.Spec{
		ID:      nodeTestWatchID(11),
		ShardID: shA2.id,
		BasePos: watchreg.Pos{LSN: shA2.machine.AppliedLSN(), CatalogVersion: ids.CatalogVersion(shA2.catalogVersion()), ShardMapEpoch: n2.router.currentMap().Epoch},
		Tenant: opt.Some(watchreg.TenantSpec{
			Key:        tnA,
			TypeName:   typeName,
			FenceKey:   keyspace.ForTenant(tnA.TypeID(), tid),
			FenceToken: tok,
		}),
		Principal: nodeTestPrincipal(t),
	})
	if err != nil {
		t.Fatal(err)
	}
	hRestored.Promote()
	defer hRestored.Close()

	if err := (shardApplier{n: n2, sh: shA2}).InstallSnapshot(snapA); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	gotFencedErr := fencedErr
	mu.Unlock()
	if de, ok := errors.AsType[*dberr.Error](gotFencedErr); !ok || de.Reason() != reasons.TenantFenced {
		t.Fatalf("InstallSnapshot fenced watch error = %v, want TENANT_FENCED", gotFencedErr)
	}
	select {
	case evRestored := <-hRestored.Wake():
		if _, ok := evRestored.Outcome.(watchreg.OutcomeSnapshotRestored); !ok {
			t.Fatalf("InstallSnapshot matching-token watch outcome = %T, want OutcomeSnapshotRestored", evRestored.Outcome)
		}
	default:
		t.Fatal("InstallSnapshot matching-token watch did not wake")
	}

	// Global InstallSnapshot wakes a SHARED watch on another Data Shard (shA2) via refRestored.
	snapGlobal, err := (shardApplier{n: n1, sh: n1.global}).TakeSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = snapGlobal.Close() }()
	hSharedOther, _, err := n2.watches.RegisterProvisional(t.Context(), watchreg.Spec{
		ID:          nodeTestWatchID(13),
		ShardID:     shA2.id,
		BasePos:     watchreg.Pos{LSN: shA2.machine.AppliedLSN(), RefLSN: opt.Some(n2.ref.PublishedLSN()), CatalogVersion: ids.CatalogVersion(shA2.catalogVersion()), ShardMapEpoch: n2.router.currentMap().Epoch},
		ReadsShared: true,
		SharedReads: []commitrequest.Range{commitrequest.Point([]byte("shared/snap"))},
		Principal:   nodeTestPrincipal(t),
	})
	if err != nil {
		t.Fatal(err)
	}
	hSharedOther.Promote()
	defer hSharedOther.Close()
	if err := (shardApplier{n: n2, sh: n2.global}).InstallSnapshot(snapGlobal); err != nil {
		t.Fatal(err)
	}
	select {
	case evShared := <-hSharedOther.Wake():
		if _, ok := evShared.Outcome.(watchreg.OutcomeSnapshotRestored); !ok {
			t.Fatalf("Global InstallSnapshot shared watch outcome = %T, want OutcomeSnapshotRestored", evShared.Outcome)
		}
	default:
		t.Fatal("Global InstallSnapshot did not wake SHARED watch on another Data Shard")
	}

	// Leadership loss (endTerm) preserves follower watch tracking; real Node.Close closes it.
	hLife, _, err := n2.watches.RegisterProvisional(t.Context(), watchreg.Spec{
		ID:        nodeTestWatchID(12),
		ShardID:   shA2.id,
		BasePos:   watchreg.Pos{LSN: shA2.machine.AppliedLSN(), CatalogVersion: ids.CatalogVersion(shA2.catalogVersion()), ShardMapEpoch: n2.router.currentMap().Epoch},
		Principal: nodeTestPrincipal(t),
	})
	if err != nil {
		t.Fatal(err)
	}
	hLife.Promote()
	defer hLife.Close()
	n2.endTerm(shA2)
	select {
	case ev := <-hLife.Wake():
		t.Fatalf("endTerm prematurely woke watch: %+v", ev)
	default:
	}
	closed2 = true
	if err := n2.Close(context.Background(), false); err != nil {
		t.Fatalf("n2.Close: %v", err)
	}
	select {
	case evClosed := <-hLife.Wake():
		if _, ok := evClosed.Outcome.(watchreg.OutcomeClosed); !ok {
			t.Fatalf("Node.Close outcome = %T, want OutcomeClosed", evClosed.Outcome)
		}
	default:
		t.Fatal("real Node.Close did not close n2.watches")
	}
}

func TestNodeWatchBackgroundLifecycle(t *testing.T) {
	vc := clock.NewVirtual(clock.Real{})
	ex := backgroundtest.New(t, vc)
	reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatal(err)
	}
	h, _, codes := testHalter()
	n, err := Open(Options{InMemory: true, Clock: vc, Executor: ex, Metrics: reg, Stop: h.Stop})
	if err != nil {
		t.Fatal(err)
	}
	closed := false
	t.Cleanup(func() {
		if !closed {
			if cerr := n.Close(context.Background(), false); cerr != nil {
				t.Errorf("Close: %v", cerr)
			}
		}
		if len(*codes) != 0 {
			t.Errorf("unexpected exit codes: %v", *codes)
		}
	})
	p, err := n.Lead(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	tn := tkTenant(t, p, "bg-tenant")
	tid, _ := tn.Get()
	shID := shardmap.Default().ShardForTenant(tn.TypeID(), tid)
	sh := n.byID[shID]
	wh, _, err := n.watches.RegisterProvisional(t.Context(), watchreg.Spec{
		ID:              nodeTestWatchID(777),
		ShardID:         sh.id,
		BasePos:         watchreg.Pos{LSN: sh.machine.AppliedLSN(), CatalogVersion: ids.CatalogVersion(sh.catalogVersion()), ShardMapEpoch: n.router.currentMap().Epoch},
		ReadRecordBytes: 64,
		Principal:       nodeTestPrincipal(t),
	})
	if err != nil {
		t.Fatal(err)
	}
	wh.Promote()
	defer wh.Close()
	lines := scrapeMetricLines(t, reg)
	if got, want := lines[fmt.Sprintf(`osmia_watches_active{shard_id=%q}`, sh.id)], fmt.Sprintf(`osmia_watches_active{shard_id=%q} 1`, sh.id); got != want {
		t.Fatalf("/metrics active = %q, want %q", got, want)
	}
	closed = true
	if err := n.Close(context.Background(), false); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case ev := <-wh.Wake():
		if _, ok := ev.Outcome.(watchreg.OutcomeClosed); !ok {
			t.Fatalf("Node.Close outcome = %T, want OutcomeClosed", ev.Outcome)
		}
	default:
		t.Fatal("Node.Close did not wake watch under backgroundtest executor")
	}
}

func TestNodeWatchSetMapAdvancesShardMapEpoch(t *testing.T) {
	n, _ := openTestNode(t, clock.Real{})
	sh := n.dataShards[0]
	curMap := n.router.currentMap()
	nextEpoch := curMap.Epoch + 1

	waiterReady := make(chan struct{}, 1)
	n.watches.SetWaiterRegisteredHook(func(_ ids.ShardID, base watchreg.Pos) {
		if base.ShardMapEpoch == nextEpoch {
			select {
			case waiterReady <- struct{}{}:
			default:
			}
		}
	})
	t.Cleanup(func() { n.watches.SetWaiterRegisteredHook(nil) })

	var gotPos watchreg.Pos
	w := testworkers.Start(1, func(int) error {
		h, wReg, err := n.watches.RegisterProvisional(t.Context(), watchreg.Spec{
			ID:      nodeTestWatchID(201),
			ShardID: sh.id,
			BasePos: watchreg.Pos{
				LSN:            sh.machine.AppliedLSN(),
				CatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
				ShardMapEpoch:  nextEpoch,
			},
			Principal: nodeTestPrincipal(t),
		})
		if err != nil {
			return err
		}
		gotPos = wReg
		h.Close()
		return nil
	})
	<-waiterReady
	if got := n.watches.WaiterCount(); got != 1 {
		n.watches.Close()
		_ = w.Wait()
		t.Fatalf("WaiterCount before setMap = %d, want 1", got)
	}

	next := curMap
	next.Epoch = nextEpoch
	n.router.setMap(next)

	if got := n.watches.WaiterCount(); got != 0 {
		n.watches.Close()
		_ = w.Wait()
		t.Fatalf("WaiterCount after setMap(epoch=%d) = %d, want 0", nextEpoch, got)
	}
	if err := w.Wait(); err != nil {
		t.Fatal(err)
	}
	if gotPos.ShardMapEpoch != nextEpoch {
		t.Fatalf("blocked waiter W_reg.ShardMapEpoch = %d, want %d", gotPos.ShardMapEpoch, nextEpoch)
	}

	hIdle, wIdle, err := n.watches.RegisterProvisional(t.Context(), watchreg.Spec{
		ID:      nodeTestWatchID(202),
		ShardID: sh.id,
		BasePos: watchreg.Pos{
			LSN:            sh.machine.AppliedLSN(),
			CatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
			ShardMapEpoch:  curMap.Epoch,
		},
		Principal: nodeTestPrincipal(t),
	})
	if err != nil {
		t.Fatal(err)
	}
	hIdle.Close()
	if wIdle.ShardMapEpoch != nextEpoch {
		t.Fatalf("idle shard W_reg.ShardMapEpoch = %d, want %d", wIdle.ShardMapEpoch, nextEpoch)
	}
}

func TestNodeRunWatchForcedGapCommitAndSharedOverflow(t *testing.T) {
	n, p := openTestNode(t, clock.Real{})
	tnA, _, _, _ := distinctShardTenants(t, p)

	mustRun(t, p, tenant.Key{},
		"CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
		"CREATE TABLE plans (id INT64, lim INT64, PRIMARY KEY (id)) SHARED",
		"CREATE TABLE items (tn tk_string, id INT64, qty INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
	)
	mustRun(t, p, tenant.Key{}, "INSERT INTO plans (id, lim) VALUES (1, 10)")
	mustRun(t, p, tnA, "INSERT INTO items (id, qty) VALUES (1, 5)")

	// Capture a local-only watermark (no RefLSN) for tnA.
	var localOnlyWM string
	qCtx := queryprocessor.WithWatermarkReport(t.Context(), func(w string) { localOnlyWM = w })
	if err := p.Query(qCtx, tnA, "SELECT id, qty FROM items", nil, noopWatchRows{}); err != nil {
		t.Fatalf("Query localOnly: %v", err)
	}
	if localOnlyWM == "" {
		t.Fatal("expected non-empty local watermark")
	}

	noopAuth := func() (opt.Val[auth.LivePrincipal], error) {
		return opt.None[auth.LivePrincipal](), nil
	}

	// Reading a SHARED table with an after_watermark lacking RefLSN emits WATCH_STATE_CHANGED via HistoryOverflow.
	var overflowFrames []queryprocessor.WatchFrame
	if err := queryprocessor.RunWatch(t.Context(), p, nil, queryprocessor.WatchRequest{
		Tenant:         tnA,
		SQL:            "SELECT id, lim FROM plans",
		AfterWatermark: localOnlyWM,
		Cap:            internalcap.MintLoopbackQuery(),
		CheckLiveAuth:  noopAuth,
		Send: func(f queryprocessor.WatchFrame) error {
			overflowFrames = append(overflowFrames, f)
			return nil
		},
	}); err != nil {
		t.Fatalf("RunWatch shared missing RefLSN: %v", err)
	}
	if len(overflowFrames) != 1 || overflowFrames[0].State != queryprocessor.WatchStateChanged || overflowFrames[0].Watermark == "" {
		t.Fatalf("shared missing RefLSN frames = %+v, want single WATCH_STATE_CHANGED", overflowFrames)
	}

	// Force a gap commit between Phase 1 q.Close() and RegisterProvisional using testport.Stall.
	testport.SetFault(testport.Clock, testport.WatchBeforeRegister, true)
	t.Cleanup(func() { testport.SetFault(testport.Clock, testport.WatchBeforeRegister, false) })

	var (
		mu     sync.Mutex
		frames []queryprocessor.WatchFrame
	)
	w := testworkers.Start(1, func(int) error {
		return queryprocessor.RunWatch(t.Context(), p, nil, queryprocessor.WatchRequest{
			Tenant:        tnA,
			SQL:           "SELECT id, qty FROM items",
			Cap:           internalcap.MintLoopbackQuery(),
			CheckLiveAuth: noopAuth,
			Send: func(f queryprocessor.WatchFrame) error {
				mu.Lock()
				frames = append(frames, f)
				mu.Unlock()
				if f.State == queryprocessor.WatchStateWatching {
					return errors.New("unexpected WATCH_STATE_WATCHING across local gap commit")
				}
				return nil
			},
		})
	})
	for testport.Stalled(testport.Clock, testport.WatchBeforeRegister) < 1 {
		runtime.Gosched()
	}
	// Commit a mutation strictly inside the (q.Close(), RegisterProvisional) gap
	// and wait until n.watches observes the applied LSN before unblocking.
	_, _, shardA, _ := distinctShardTenants(t, p)
	shA := n.byID[ids.ShardID(shardA)]
	mustRun(t, p, tnA, "INSERT INTO items (id, qty) VALUES (2, 99)")
	wantLocalLSN := shA.machine.AppliedLSN()
	for n.watches.PublishedLSN(shA.id) < wantLocalLSN {
		runtime.Gosched()
	}
	testport.SetFault(testport.Clock, testport.WatchBeforeRegister, false)
	if err := w.Wait(); err != nil {
		t.Fatalf("RunWatch across forced gap: %v", err)
	}
	mu.Lock()
	localFrames := append([]queryprocessor.WatchFrame(nil), frames...)
	mu.Unlock()
	if len(localFrames) != 1 || localFrames[0].State != queryprocessor.WatchStateChanged || localFrames[0].Watermark == "" {
		t.Fatalf("forced gap commit frames = %+v, want single WATCH_STATE_CHANGED without WATCHING", localFrames)
	}
	if got := n.watches.MetricsSnapshot().Shards; len(got) == 0 {
		t.Fatal("expected watch metrics shards")
	}

	// Verify nodeWatchRegistry.RecordEvent increments osmia_watch_events_total{outcome="changed"}.
	var changedCount uint64
	for _, ev := range n.watches.MetricsSnapshot().Events {
		if ev.Outcome == metrics.WatchOutcomeChanged {
			changedCount += ev.Count
		}
	}
	if changedCount != 1 {
		t.Fatalf("osmia_watch_events_total{outcome=changed} = %d, want 1", changedCount)
	}

	// Force a gap commit on a SHARED table (Global Shard) between Phase 1 q.Close()
	// and RegisterProvisional so evaluateWatchGap relies on CheckRefHistory.
	testport.SetFault(testport.Clock, testport.WatchBeforeRegister, true)
	var sharedFrames []queryprocessor.WatchFrame
	wShared := testworkers.Start(1, func(int) error {
		return queryprocessor.RunWatch(t.Context(), p, nil, queryprocessor.WatchRequest{
			Tenant:        tnA,
			SQL:           "SELECT id, lim FROM plans",
			Cap:           internalcap.MintLoopbackQuery(),
			CheckLiveAuth: noopAuth,
			Send: func(f queryprocessor.WatchFrame) error {
				mu.Lock()
				sharedFrames = append(sharedFrames, f)
				mu.Unlock()
				if f.State == queryprocessor.WatchStateWatching {
					return errors.New("unexpected WATCH_STATE_WATCHING across SHARED gap commit")
				}
				return nil
			},
		})
	})
	for testport.Stalled(testport.Clock, testport.WatchBeforeRegister) < 1 {
		runtime.Gosched()
	}
	mustRun(t, p, tenant.Key{}, "INSERT INTO plans (id, lim) VALUES (2, 20)")
	wantRefLSN := n.global.machine.AppliedLSN()
	for n.watches.RefPublishedLSN() < wantRefLSN {
		runtime.Gosched()
	}
	testport.SetFault(testport.Clock, testport.WatchBeforeRegister, false)
	if err := wShared.Wait(); err != nil {
		t.Fatalf("RunWatch across forced SHARED gap: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(sharedFrames) != 1 || sharedFrames[0].State != queryprocessor.WatchStateChanged || sharedFrames[0].Watermark == "" {
		t.Fatalf("forced SHARED gap commit frames = %+v, want single WATCH_STATE_CHANGED without WATCHING", sharedFrames)
	}
}

func TestNodeRunWatchAuthRecheckAtLeastPosCatalogVersion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vc := clock.NewVirtual(clock.Real{})
		ex := backgroundtest.New(t, vc)
		h, _, codes := testHalter()
		n, err := Open(Options{
			FS:          vfs.NewMem(),
			Dir:         "mem",
			Clock:       vc,
			Executor:    ex,
			AuthEnabled: true,
			Stop:        h.Stop,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if cerr := n.Close(context.Background(), false); cerr != nil {
				t.Errorf("Close: %v", cerr)
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected halt codes: %v", *codes)
			}
		}()
		lead, err := n.Lead(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if err := n.BootstrapAdmin(t.Context(), opt.None[fencetoken.StaticDigest]()); err != nil {
			t.Fatal(err)
		}
		tnA, _, _, _ := distinctShardTenants(t, lead)
		_, hexTok := newTokenHex(t)
		if _, _, err := lead.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
			{SQL: "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"},
			{SQL: "CREATE TABLE t1 (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"},
			{SQL: "CREATE TABLE t2 (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"},
			{SQL: "CREATE ROLE watcher"},
			{SQL: "GRANT ANY TENANT ON TENANT TYPE tk_string TO watcher"},
			{SQL: "GRANT SELECT ON TABLE public.t1 TO watcher"},
			{SQL: "GRANT SELECT ON TABLE public.t2 TO watcher"},
			{SQL: "CREATE TOKEN w_tok SET role = 'watcher', sha256 = '" + hexTok + "'"},
		}, nil, nil); err != nil {
			t.Fatalf("setup ExecuteCatalogTx: %v", err)
		}
		tokID := findTokenIDByName(t, n, "w_tok")
		snapBefore, ok := n.AuthSnapshot()
		if !ok {
			t.Fatal("missing AuthSnapshot after setup")
		}
		ent, ok := snapBefore.TokenByID(tokID)
		if !ok {
			t.Fatal("missing w_tok in AuthSnapshot")
		}
		cred, err := authz.NewStaticTokenCredential(tokID, ent.Name, ent.Generation)
		if err != nil {
			t.Fatal(err)
		}
		principal, err := authz.NewPrincipal(authz.PrincipalSpec{
			Credential: opt.Some(cred),
			Scope:      authz.UnboundScope(),
			Roles:      []authz.RoleName{ent.Role},
		})
		if err != nil {
			t.Fatal(err)
		}
		lpBefore, af := auth.VerifyLiveCredential(principal, vc.WallNow(), snapBefore)
		if af != nil {
			t.Fatal(af)
		}
		qc, err := auth.AuthorizeQuery(lpBefore, tnA)
		if err != nil {
			t.Fatal(err)
		}

		// Start Watch reading t1 and t2; CheckLiveAuth reads n.AuthSnapshot()
		// (matching server/watch.go), which lags while Meta is paused inside
		// beforeDetachInvalid.
		watching := make(chan struct{})
		watchErrCh := make(chan error, 1)
		var (
			mu     sync.Mutex
			frames []queryprocessor.WatchFrame
		)
		wWatch := testworkers.Start(1, func(int) error {
			err := queryprocessor.RunWatch(t.Context(), lead, nil, queryprocessor.WatchRequest{
				Tenant: tnA,
				SQL:    "SELECT t1.id FROM t1 WHERE EXISTS (SELECT 1 FROM t2 WHERE t2.id = t1.id)",
				Cap:    qc,
				CheckLiveAuth: func() (opt.Val[auth.LivePrincipal], error) {
					snap, has := n.AuthSnapshot()
					if !has {
						return opt.None[auth.LivePrincipal](), dberr.New(reasons.LeaderUnavailable, "auth snapshot missing")
					}
					lp, af := auth.VerifyLiveCredential(principal, vc.WallNow(), snap)
					if af != nil {
						return opt.None[auth.LivePrincipal](), af
					}
					return opt.Some(lp), nil
				},
				Send: func(f queryprocessor.WatchFrame) error {
					mu.Lock()
					frames = append(frames, f)
					mu.Unlock()
					if f.State == queryprocessor.WatchStateWatching {
						close(watching)
					}
					return nil
				},
			})
			watchErrCh <- err
			return nil
		})
		<-watching

		// Hold Meta inside beforeDetachInvalid after committing REVOKE SELECT
		// on t2 + ALTER TABLE t1 ADD COLUMN extra INT64 in one catalog tx.
		entered := make(chan logentry.LSN, 1)
		release := make(chan struct{})
		once := false
		hook := func(sh *shardUnit, lsn logentry.LSN) {
			if sh == n.meta && !once {
				once = true
				entered <- lsn
				<-release
			}
		}
		n.hooks.beforeDetachInvalid.Store(&hook)
		defer n.hooks.beforeDetachInvalid.Store(nil)

		catDone := make(chan error, 1)
		wCat := testworkers.Start(1, func(int) error {
			_, _, err := lead.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
				{SQL: "REVOKE SELECT ON TABLE public.t2 FROM watcher"},
				{SQL: "ALTER TABLE public.t1 ADD COLUMN extra INT64 DEFAULT 0"},
			}, nil, nil)
			catDone <- err
			if err != nil {
				select {
				case entered <- 0:
				default:
				}
			}
			return nil
		})
		if lsn := <-entered; lsn == 0 {
			t.Fatalf("ExecuteCatalogTx exited before beforeDetachInvalid: %v", <-catDone)
		}

		// A tenant query syncs the tenant shard to catalog version V (reading
		// Meta's Views, not notifyMetaCatalog) and wakes the Watch at V while
		// n.AuthSnapshot() is still stuck at V-1.
		if err := lead.Query(t.Context(), tnA, "SELECT id FROM t1", nil, noopWatchRows{}); err != nil {
			close(release)
			t.Fatalf("tenant Query syncing catalog V: %v", err)
		}

		watchErr := <-watchErrCh
		close(release)
		if err := <-catDone; err != nil {
			t.Fatalf("ExecuteCatalogTx: %v", err)
		}
		if err := wCat.Wait(); err != nil {
			t.Fatal(err)
		}
		if err := wWatch.Wait(); err != nil {
			t.Fatal(err)
		}
		de, ok := errors.AsType[*dberr.Error](watchErr)
		if !ok || de.Reason() != reasons.PermissionDenied {
			t.Fatalf("RunWatch err = %v (frames=%+v), want PERMISSION_DENIED", watchErr, frames)
		}
		mu.Lock()
		defer mu.Unlock()
		for _, f := range frames {
			if f.State == queryprocessor.WatchStateChanged {
				t.Fatalf("emitted WATCH_STATE_CHANGED despite REVOKE in same catalog tx: %+v", frames)
			}
		}
	})
}

func decodeWatchTestWatermarkPos(t *testing.T, raw string) (lsn logentry.LSN, refLSN opt.Val[logentry.LSN]) {
	t.Helper()
	b, err := base64.RawURLEncoding.Strict().DecodeString(raw)
	if err != nil {
		t.Fatalf("decode watermark base64 %q: %v", raw, err)
	}
	// version, history, partition flag, [tenant type ID, ID length, ID],
	// LSN, RefLSN flag, RefLSN, catalog version, shard map epoch, CRC.
	const (
		partitionOff = 1 + ids.DatabaseHistorySize
		tailLen      = 8 + 1 + 8 + 8 + 8 + 4
		minLen       = partitionOff + 1 + tailLen
	)
	if len(b) < minLen || b[0] != 1 {
		t.Fatalf("unexpected watermark header: len=%d bytes=%x", len(b), b)
	}
	off := partitionOff + 1
	switch flag := b[partitionOff]; flag {
	case 0:
	case 1:
		tidLenOff := off + 8
		off = tidLenOff + 1 + int(b[tidLenOff])
	default:
		t.Fatalf("unexpected watermark partition flag %d", flag)
	}
	if len(b) != off+tailLen {
		t.Fatalf("watermark length = %d, want %d", len(b), off+tailLen)
	}
	lsn = logentry.LSN(binary.BigEndian.Uint64(b[off : off+8]))
	off += 8
	switch hasRef := b[off]; hasRef {
	case 0:
	case 1:
		refLSN = opt.Some(logentry.LSN(binary.BigEndian.Uint64(b[off+1 : off+9])))
	default:
		t.Fatalf("unexpected watermark RefLSN flag %d", hasRef)
	}
	return lsn, refLSN
}

func TestNodeRunWatchGapAdvancesStaleWRegToAppliedLSN(t *testing.T) {
	n, p := openTestNode(t, clock.Real{})
	tnA, _, shardA, _ := distinctShardTenants(t, p)
	shA := n.byID[ids.ShardID(shardA)]

	mustRun(t, p, tenant.Key{},
		"CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
		"CREATE TABLE plans (id INT64, lim INT64, PRIMARY KEY (id)) SHARED",
		"CREATE TABLE items (tn tk_string, id INT64, qty INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
	)
	mustRun(t, p, tenant.Key{}, "INSERT INTO plans (id, lim) VALUES (1, 10)")
	mustRun(t, p, tnA, "INSERT INTO items (id, qty) VALUES (1, 5)")

	noopAuth := func() (opt.Val[auth.LivePrincipal], error) {
		return opt.None[auth.LivePrincipal](), nil
	}

	// 1. Force Phase 1 snapshot(L) -> AddApplied(L+1) -> RegisterProvisional
	// (captures stale wReg = L) -> evaluateWatchGap -> emitWatchChanged ->
	// OnShardApplied(L+1).
	var baseLocalWM string
	qCtx := queryprocessor.WithWatermarkReport(t.Context(), func(w string) { baseLocalWM = w })
	if err := p.Query(qCtx, tnA, "SELECT id, qty FROM items ORDER BY id", nil, noopWatchRows{}); err != nil {
		t.Fatalf("Query baseLocal: %v", err)
	}
	baseLocalLSN, _ := decodeWatchTestWatermarkPos(t, baseLocalWM)
	wantLocalLSN := baseLocalLSN + 1
	testport.SetFault(testport.Clock, testport.WatchBeforeRegister, true)
	t.Cleanup(func() { testport.SetFault(testport.Clock, testport.WatchBeforeRegister, false) })

	var localFrames []queryprocessor.WatchFrame
	watchErrCh := make(chan error, 1)
	watchWorker := testworkers.Start(1, func(int) error {
		watchErrCh <- queryprocessor.RunWatch(t.Context(), p, nil, queryprocessor.WatchRequest{
			Tenant:         tnA,
			SQL:            "SELECT id, qty FROM items ORDER BY id",
			AfterWatermark: baseLocalWM,
			Cap:            internalcap.MintLoopbackQuery(),
			CheckLiveAuth:  noopAuth,
			Send: func(f queryprocessor.WatchFrame) error {
				localFrames = append(localFrames, f)
				return nil
			},
		})
		return nil
	})
	for testport.Stalled(testport.Clock, testport.WatchBeforeRegister) < 1 {
		runtime.Gosched()
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	var hooked atomic.Bool
	n.watches.SetBeforeApplyLockHook(func(sid ids.ShardID, lsn logentry.LSN) {
		if sid == shA.id && lsn == wantLocalLSN && hooked.CompareAndSwap(false, true) {
			close(entered)
			<-release
		}
	})
	t.Cleanup(func() { n.watches.SetBeforeApplyLockHook(nil) })

	writer := testworkers.Start(1, func(int) error {
		_, _, werr := p.ExecuteBatch(t.Context(), queryprocessor.Batch{
			Tenant: tnA,
			Steps:  []queryprocessor.Step{{SQL: "INSERT INTO items (id, qty) VALUES (2, 42)"}},
			Auth:   queryprocessor.DataBatch(internalcap.MintLoopbackDataTx()),
		})
		return werr
	})
	<-entered
	if got := n.watches.PublishedLSN(shA.id); got != baseLocalLSN {
		testport.SetFault(testport.Clock, testport.WatchBeforeRegister, false)
		close(release)
		_ = errors.Join(watchWorker.Wait(), writer.Wait())
		t.Fatalf("expected watchreg PublishedLSN to still be stale %d inside hook, got %d", baseLocalLSN, got)
	}
	testport.SetFault(testport.Clock, testport.WatchBeforeRegister, false)
	werr := <-watchErrCh
	close(release)
	if err := errors.Join(werr, watchWorker.Wait(), writer.Wait()); err != nil {
		t.Fatalf("local stale-wReg test failed: %v", err)
	}
	if len(localFrames) != 1 || localFrames[0].State != queryprocessor.WatchStateChanged {
		t.Fatalf("local gap frames = %+v, want single WATCH_STATE_CHANGED", localFrames)
	}
	gotLocalLSN, _ := decodeWatchTestWatermarkPos(t, localFrames[0].Watermark)
	if gotLocalLSN < wantLocalLSN {
		t.Fatalf("local gap CHANGED watermark LSN = %d, want >= %d (stale wReg leaked)", gotLocalLSN, wantLocalLSN)
	}

	// 2. Force Phase 1 snapshot(R) -> RefKV ApplyEntry(R+1) + Global
	// AddApplied(R+1) -> RegisterProvisional (captures stale wReg.RefLSN = R)
	// -> evaluateWatchGap -> emitWatchChanged -> OnRefApplied(R+1).
	var baseRefWM string
	rCtx := queryprocessor.WithWatermarkReport(t.Context(), func(w string) { baseRefWM = w })
	if err := p.Query(rCtx, tnA, "SELECT id, lim FROM plans ORDER BY id", nil, noopWatchRows{}); err != nil {
		t.Fatalf("Query baseRef: %v", err)
	}
	_, baseRefOpt := decodeWatchTestWatermarkPos(t, baseRefWM)
	baseRefLSN, ok := baseRefOpt.Get()
	if !ok {
		t.Fatalf("expected RefLSN on baseRefWM")
	}
	wantRefLSN := baseRefLSN + 1
	testport.SetFault(testport.Clock, testport.WatchBeforeRegister, true)
	var refFrames []queryprocessor.WatchFrame
	refWatchErrCh := make(chan error, 1)
	refWatchWorker := testworkers.Start(1, func(int) error {
		refWatchErrCh <- queryprocessor.RunWatch(t.Context(), p, nil, queryprocessor.WatchRequest{
			Tenant:         tnA,
			SQL:            "SELECT id, lim FROM plans ORDER BY id",
			AfterWatermark: baseRefWM,
			Cap:            internalcap.MintLoopbackQuery(),
			CheckLiveAuth:  noopAuth,
			Send: func(f queryprocessor.WatchFrame) error {
				refFrames = append(refFrames, f)
				return nil
			},
		})
		return nil
	})
	for testport.Stalled(testport.Clock, testport.WatchBeforeRegister) < 1 {
		runtime.Gosched()
	}

	refEntered := make(chan struct{})
	refRelease := make(chan struct{})
	var refHooked atomic.Bool
	n.watches.SetBeforeRefApplyLockHook(func(lsn logentry.LSN) {
		if lsn == wantRefLSN && refHooked.CompareAndSwap(false, true) {
			close(refEntered)
			<-refRelease
		}
	})
	t.Cleanup(func() { n.watches.SetBeforeRefApplyLockHook(nil) })

	refWriter := testworkers.Start(1, func(int) error {
		_, _, rerr := p.ExecuteBatch(t.Context(), queryprocessor.Batch{
			Steps: []queryprocessor.Step{{SQL: "INSERT INTO plans (id, lim) VALUES (2, 20)"}},
			Auth:  queryprocessor.DataBatch(internalcap.MintLoopbackDataTx()),
		})
		return rerr
	})
	<-refEntered
	if got := n.watches.RefPublishedLSN(); got != baseRefLSN {
		testport.SetFault(testport.Clock, testport.WatchBeforeRegister, false)
		close(refRelease)
		_ = errors.Join(refWatchWorker.Wait(), refWriter.Wait())
		t.Fatalf("expected watchreg RefPublishedLSN to still be stale %d inside hook, got %d", baseRefLSN, got)
	}
	testport.SetFault(testport.Clock, testport.WatchBeforeRegister, false)
	rwErr := <-refWatchErrCh
	close(refRelease)
	if err := errors.Join(rwErr, refWatchWorker.Wait(), refWriter.Wait()); err != nil {
		t.Fatalf("ref stale-wReg test failed: %v", err)
	}
	if len(refFrames) != 1 || refFrames[0].State != queryprocessor.WatchStateChanged {
		t.Fatalf("ref gap frames = %+v, want single WATCH_STATE_CHANGED", refFrames)
	}
	_, gotRefOpt := decodeWatchTestWatermarkPos(t, refFrames[0].Watermark)
	gotRefLSN, hasRef := gotRefOpt.Get()
	if !hasRef || gotRefLSN < wantRefLSN {
		t.Fatalf("ref gap CHANGED watermark RefLSN = (%d, present=%t), want >= %d (stale wReg.RefLSN leaked)", gotRefLSN, hasRef, wantRefLSN)
	}
}

type noopWatchRows struct{}

func (noopWatchRows) Columns([]queryprocessor.Column) error { return nil }
func (noopWatchRows) Row([]types.Value) error               { return nil }
