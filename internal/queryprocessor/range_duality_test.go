package queryprocessor

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/choice"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

const (
	rdShrinkBudget  = 400
	rdFeatureRounds = 4
	rdPartialLimit  = 256
)

func TestTenantClusterInvariants(t *testing.T) {
	for seed := range uint64(16) {
		const typeID ids.TenantTypeID = 7
		tc := rdSynthesizeTenantCluster(seed, typeID)
		b := keyspace.BucketOf(typeID, tc.target)
		if b != tc.bucket || b < 1 || b > keyspace.BucketCount-2 {
			t.Fatalf("seed %d: target %q bucket=%d (want %d in [1..1022])", seed, tc.target, b, tc.bucket)
		}
		if got := keyspace.BucketOf(typeID, tc.prevBucket); got != b-1 {
			t.Fatalf("seed %d: prevBucket %q bucket=%d, want %d", seed, tc.prevBucket, got, b-1)
		}
		if got := keyspace.BucketOf(typeID, tc.sameBucketPrev); got != b || tc.sameBucketPrev >= tc.target {
			t.Fatalf("seed %d: sameBucketPrev %q bucket=%d vs target %q", seed, tc.sameBucketPrev, got, tc.target)
		}
		if got := keyspace.BucketOf(typeID, tc.sameBucketPrefixExt); got != b || !strings.HasPrefix(tc.sameBucketPrefixExt, tc.target) || len(tc.sameBucketPrefixExt) <= len(tc.target) {
			t.Fatalf("seed %d: sameBucketPrefixExt %q invalid for target %q", seed, tc.sameBucketPrefixExt, tc.target)
		}
		if got := keyspace.BucketOf(typeID, tc.sameBucketNext); got != b || tc.sameBucketNext <= tc.sameBucketPrefixExt {
			t.Fatalf("seed %d: sameBucketNext %q not > prefixExt %q", seed, tc.sameBucketNext, tc.sameBucketPrefixExt)
		}
		if got := keyspace.BucketOf(typeID, tc.nextBucket); got != b+1 {
			t.Fatalf("seed %d: nextBucket %q bucket=%d, want %d", seed, tc.nextBucket, got, b+1)
		}
		ordered := []string{tc.prevBucket, tc.sameBucketPrev, tc.target, tc.sameBucketPrefixExt, tc.sameBucketNext, tc.nextBucket}
		var prev []byte
		for i, id := range ordered {
			pref, err := tablekey.TableRowPrefix(10, keyspace.ForTenant(typeID, id))
			if err != nil {
				t.Fatalf("TableRowPrefix(%q): %v", id, err)
			}
			if i > 0 && bytes.Compare(prev, pref) >= 0 {
				t.Fatalf("seed %d: KV prefix order violated between %q (%x) and %q (%x)", seed, ordered[i-1], prev, id, pref)
			}
			prev = pref
		}
	}
}

func TestRangeDualityNotInQueryWithNullAndEmptySubquery(t *testing.T) {
	p := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, p,
		step("CREATE TABLE ni_t (id INT64, c Nullable(INT64), PRIMARY KEY (id))"),
		step("CREATE TABLE ni_u (id INT64, x Nullable(INT64), PRIMARY KEY (id))"),
	)
	batch(t, p, step("INSERT INTO ni_t (id, c) VALUES (1, NULL), (2, 1)"))

	check := func(name, sql string, wantIDs []int64) {
		t.Helper()
		var sk rdSink
		if err := p.Query(t.Context(), tenant.Key{}, sql, nil, &sk); err != nil {
			t.Fatalf("%s: Query %q: %v", name, sql, err)
		}
		got := make([]int64, len(sk.rows))
		for i, r := range sk.rows {
			got[i] = r[0].AsInt64()
		}
		if !slices.Equal(got, wantIDs) {
			t.Fatalf("%s: got IDs %v, want %v", name, got, wantIDs)
		}
	}
	check("empty IN", "SELECT id FROM ni_t WHERE c IN (SELECT x FROM ni_u) ORDER BY id", []int64{})
	check("empty NOT IN includes NULL", "SELECT id FROM ni_t WHERE NOT (c IN (SELECT x FROM ni_u)) ORDER BY id", []int64{1, 2})

	batch(t, p, step("INSERT INTO ni_u (id, x) VALUES (1, 1)"))
	check("non-empty NOT IN excludes NULL and match", "SELECT id FROM ni_t WHERE NOT (c IN (SELECT x FROM ni_u)) ORDER BY id", []int64{})

	batch(t, p, step("DELETE FROM ni_u WHERE id = 1"), step("INSERT INTO ni_u (id, x) VALUES (1, NULL)"))
	check("NULL subquery NOT IN excludes all", "SELECT id FROM ni_t WHERE NOT (c IN (SELECT x FROM ni_u)) ORDER BY id", []int64{})
}

func TestRangeDualityShrinkerFindsSmallestCounterexample(t *testing.T) {
	h := newRDHarness(t, rdModeShared, 0)
	pTblDef, found, err := h.lookupTable("p")
	if err != nil || !found {
		t.Fatalf("lookup p: found=%v err=%v", found, err)
	}
	xColPos := slices.IndexFunc(pTblDef.Columns, func(c catalog.Column) bool { return c.Name == "x" })
	if xColPos < 0 {
		t.Fatal("table p missing column x")
	}
	xIdx, ok := pTblDef.IndexOf(pTblDef.Columns[xColPos].ID)
	if !ok {
		t.Fatal("table p missing index x")
	}
	nullSpan, err := tablekey.BitmapForwardValueSpan(pTblDef.ID, xIdx.ID, keyspace.NoTenant(), tablekey.BitmapNull())
	if err != nil {
		t.Fatal(err)
	}

	const variant = 1
	var failing rdBoundaryProbe
	fails := func(src *choice.Source) bool {
		sc := rdGenerateScenario(h.cluster, rdFeatureNotDistinct, variant, src, "injected")
		txA, _, err := h.main.runDirectTx(t, sc.tenant, sc.allSteps(), "", access.DefaultPageScanLimit(), false)
		if err != nil {
			t.Fatalf("%s: %v", sc.describe(), err)
		}
		defer func() { _ = txA.Close() }()
		reqA, _, err := txA.Request()
		if err != nil {
			t.Fatalf("%s: txA.Request: %v", sc.describe(), err)
		}
		faultyReads := slices.DeleteFunc(slices.Clone(reqA.Reads), func(r commitrequest.Range) bool {
			return bytes.Equal(r.Lower, nullSpan.Start) && bytes.Equal(r.Upper, nullSpan.End)
		})
		expRows, err := h.main.explain(t, sc.tenant, sc.target, sc.pageSize)
		if err != nil {
			t.Fatalf("%s: explain: %v", sc.describe(), err)
		}
		overlapFn := func(m rdMutation) (bool, error) {
			ov, _, _, err := h.main.checkDirectConflict(t, txA, reqA.Reads, m)
			return ov, err
		}
		probes, err := rdSynthesizeProbes(h.cluster, &sc, expRows, nil, overlapFn)
		if err != nil {
			t.Fatalf("%s: rdSynthesizeProbes: %v", sc.describe(), err)
		}
		for _, probe := range probes {
			writes, err := h.main.collectWrites(t, probe.mutation)
			if err != nil {
				t.Fatalf("%s [%s]: %v", sc.describe(), probe.role, err)
			}
			want := rdAnyOverlap(reqA.Reads, writes)
			got := rdAnyOverlap(faultyReads, writes)
			if got != want {
				failing = probe
				return true
			}
		}
		return false
	}

	var input []byte
	foundCount := 0
	for seed := range uint64(256) {
		src := choice.FromSeed(seed)
		if fails(src) {
			foundCount++
			if enc := src.Encode(); len(enc) > len(input) {
				input = enc
			}
		}
	}
	if foundCount < 2 {
		t.Fatalf("%d of the first 256 seeds show the injected defect, want at least 2", foundCount)
	}
	res := choice.Shrink(input, rdShrinkBudget*5, fails)
	if !res.Failed {
		t.Fatalf("the failing run %x does not fail again", input)
	}
	if len(res.Input) >= len(input) {
		t.Errorf("Shrink kept %d bytes of choices of %d", len(res.Input), len(input))
	}
	sc := rdGenerateScenario(h.cluster, rdFeatureNotDistinct, variant, choice.FromBytes(res.Input), "injected")
	if !fails(choice.FromBytes(res.Input)) {
		t.Fatalf("the smallest run %x does not fail", res.Input)
	}
	const wantSQL = "SELECT count(*) FROM p WHERE x IS NOT DISTINCT FROM NULL"
	if got := sc.target.sql; got != wantSQL || len(sc.target.params) != 0 {
		t.Errorf("smallest statement = %s, want %q", sc.describe(), wantSQL)
	}
	pTbl := h.cluster.tables["p"]
	m := failing.mutation
	if len(m.sqls) != 1 || m.table != "p" || len(m.oldPK) != 1 || m.kind != rdMutUpdateIndexedCol {
		t.Fatalf("smallest probe = %s %v, want an indexed update of p", failing.role, m.sqls)
	}
	xCol := pTbl.colPos("x")
	rowMatch := false
	for _, r := range h.cluster.seedRows[sc.tenant]["p"] {
		if r[pTbl.colPos("id")].equal(m.oldPK[0]) && r[xCol].null {
			rowMatch = true
			break
		}
	}
	if !rowMatch {
		t.Errorf("smallest probe %v does not update the row of p where x is NULL", m.sqls)
	}
	t.Logf("shrank %d bytes to %d in %d runs: %s, probe [%s] %v", len(input), len(res.Input), res.Runs, sc.describe(), failing.role, m.sqls)
}

func TestRangeDuality(t *testing.T) {
	cov := newRDCoverage()
	runRDDuality(t, []rdRun{
		{mode: rdModeShared, seed: 0, rand: 10},
		{mode: rdModeShared, seed: 1, rand: 6},
		{mode: rdModeShared, seed: 2, rand: 6},
		{mode: rdModeTenanted, seed: 0, rand: 8},
		{mode: rdModeTenanted, seed: 1, rand: 4},
	}, cov)
	cov.assert(t)
	if cov.totals["scenarios"] < 360 {
		t.Errorf("scenarios = %d, want >= 360", cov.totals["scenarios"])
	}
	if got := cov.totals["clean"] + cov.totals["conflicts"]; got < 1000 {
		t.Errorf("clean + conflicts = %d, want >= 1000", got)
	}
}

type rdSharedWrite struct {
	lsn   logentry.LSN
	spans []keyspace.Span
}

type rdTrackingSharedRef struct {
	testRef
	mu      sync.Mutex
	updates []rdSharedWrite
}

func (r *rdTrackingSharedRef) record(lsn logentry.LSN, spans []keyspace.Span) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.updates = append(r.updates, rdSharedWrite{lsn: lsn, spans: spans})
}

func (r *rdTrackingSharedRef) Check(snapshot logentry.LSN, reads []commitrequest.Range) (commitrequest.Reason, int, bool) {
	r.mu.Lock()
	updates := slices.Clone(r.updates)
	r.mu.Unlock()
	for _, u := range updates {
		if u.lsn <= snapshot {
			continue
		}
		for i, rr := range reads {
			for _, sp := range u.spans {
				if rdReadOverlaps(rr, commitrequest.Range{Lower: sp.Start, Upper: sp.End}) {
					return commitrequest.Conflict, i, true
				}
			}
		}
	}
	return 0, 0, false
}

// TestRangeDualityReadOnlyLazySharedConflict verifies that Begin{ReadOnly:true}
// never conflicts on non-lazy-SHARED reads, conflicts when a SHARED table is
// updated between Begin and its first lazy read, and does not conflict after
// the SHARED table is pinned or in ExecuteBatch{ReadOnly:true}.
func TestRangeDualityReadOnlyLazySharedConflict(t *testing.T) {
	gProc, tProc, router := startTwoShards(t, twoShards{})
	ta, ok := tProc.sharedRefs.TenantAccess()
	if !ok {
		t.Fatal("expected tenant shard access")
	}
	ref := &rdTrackingSharedRef{testRef: testRef{global: func() *Processor { return gProc }}}
	role, err := sharedrefs.TenantShard(sharedrefs.TenantAccess{
		ShardID: ta.ShardID,
		Barrier: ta.Barrier,
		Ref:     ref,
	})
	if err != nil {
		t.Fatal(err)
	}
	tProc.sharedRefs = sharedrefs.NewCoordinator(sharedrefs.Deps{
		Role:              role,
		Snapshots:         tProc.snapshots,
		Catalogs:          tProc.catalogs,
		Now:               tProc.now,
		MonoNow:           tProc.monoNow,
		ReadLSN:           tProc.readLSN,
		ConfirmedSnapshot: tProc.confirmedSnapshot,
		SnapshotAt:        tProc.snapshot,
		CatchUpCatalog:    router.CatchUpCatalog,
		MinCatalogVersion: minCatalogVersion,
	})
	gv, err := gProc.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	catR := catalog.Get(gv.Get)
	nt, found, err := catR.Name(catalog.PublicID, "plans")
	_ = gv.Close()
	if err != nil || !found {
		t.Fatalf("lookup plans: found=%v err=%v", found, err)
	}
	plansID := nt.ID
	tn, err := tkString(tProc, "ro_acme")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := executeTx(tProc, t.Context(), tn, []Step{{SQL: "INSERT INTO items (id, v) VALUES (1, 100)"}}, nil, nil); err != nil {
		t.Fatalf("seed items: %v", err)
	}
	bumpPlans := func(val int64) {
		t.Helper()
		if _, err := executeTx(gProc, t.Context(), tenant.Key{}, []Step{{SQL: fmt.Sprintf("UPDATE plans SET lim = %d WHERE id = 1", val)}}, nil, nil); err != nil {
			t.Fatalf("update plans: %v", err)
		}
		lsn, err := gProc.storage.Applied()
		if err != nil {
			t.Fatalf("gProc applied LSN: %v", err)
		}
		ref.record(lsn, catalog.SharedSpans(plansID))
	}

	// 1. Non-lazy-SHARED read never conflicts with concurrent tenant or SHARED writes.
	if err := tProc.Transaction(t.Context(), Begin{Tenant: tn, ReadOnly: true, Cap: internalcap.MintLoopbackDataTx()}, func(tx *Interactive) (End, error) {
		if _, err := tx.Execute(Step{SQL: "SELECT id, v FROM items WHERE id = 1"}); err != nil {
			return Rollback, err
		}
		if _, err := executeTx(tProc, t.Context(), tn, []Step{{SQL: "UPDATE items SET v = 101 WHERE id = 1"}}, nil, nil); err != nil {
			return Rollback, err
		}
		bumpPlans(11)
		return Commit, nil
	}); err != nil {
		t.Fatalf("non-SHARED Begin{ReadOnly:true} conflicted: %v", err)
	}

	// 2. Lazy SHARED read after a concurrent SHARED update fails with TX_CONFLICT.
	err = tProc.Transaction(t.Context(), Begin{Tenant: tn, ReadOnly: true, Cap: internalcap.MintLoopbackDataTx()}, func(tx *Interactive) (End, error) {
		if _, err := tx.Execute(Step{SQL: "SELECT id, v FROM items WHERE id = 1"}); err != nil {
			return Rollback, err
		}
		bumpPlans(12)
		if _, err := tx.Execute(Step{SQL: "SELECT lim FROM plans WHERE id = 1"}); err != nil {
			return Rollback, err
		}
		return Commit, nil
	})
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.TxConflict {
		t.Fatalf("lazy SHARED Begin{ReadOnly:true} err = %v, want *dberr.Error(TX_CONFLICT)", err)
	}

	// 3. ExecuteBatch{ReadOnly:true} reading plans never conflicts with concurrent SHARED update.
	interleaved := false
	if _, _, err := tProc.ExecuteBatch(t.Context(), Batch{
		Tenant:   tn,
		Steps:    []Step{{SQL: "SELECT lim FROM plans WHERE id = 1"}},
		ReadOnly: true,
		Auth:     DataBatch(internalcap.MintLoopbackDataTx()),
		SetWatermark: func(string) {
			if !interleaved {
				interleaved = true
				bumpPlans(13)
			}
		},
	}); err != nil {
		t.Fatalf("ExecuteBatch{ReadOnly:true} on SHARED table conflicted: %v", err)
	}
	if !interleaved {
		t.Fatal("ExecuteBatch{ReadOnly:true} SetWatermark hook did not fire")
	}

	// 4. Begin{ReadOnly:true} after pinning plans never conflicts on Commit.
	if err := tProc.Transaction(t.Context(), Begin{Tenant: tn, ReadOnly: true, Cap: internalcap.MintLoopbackDataTx()}, func(tx *Interactive) (End, error) {
		if _, err := tx.Execute(Step{SQL: "SELECT lim FROM plans WHERE id = 1"}); err != nil {
			return Rollback, err
		}
		bumpPlans(14)
		return Commit, nil
	}); err != nil {
		t.Fatalf("pinned SHARED Begin{ReadOnly:true} conflicted on Commit: %v", err)
	}
}

func TestRangeDualityAtSmallThresholds(t *testing.T) {
	if !testport.Enabled {
		t.Skip("small threshold scenes require the osmiatest build")
	}
	testport.SetSmallThresholds(true)
	testport.SetSmallPageScan(false)
	t.Cleanup(func() {
		testport.SetSmallThresholds(false)
		testport.SetSmallPageScan(false)
	})
	if testport.Threshold(2, 1) != 1 {
		t.Fatal("small thresholds did not activate under testport.Enabled")
	}
	scenes := []string{
		"bitmap_order_candidates_small",
		"bitmap_order_candidates_sparse",
		"bitmap_order_group_sort",
		"bitmap_order_group_pk_walk",
		"bitmap_order_group_topk",
	}
	before := make([]uint64, len(scenes))
	for i, name := range scenes {
		before[i] = testport.SceneCount(name)
	}
	cov := newRDCoverage()
	runRDDuality(t, []rdRun{
		{mode: rdModeShared, seed: 0, rand: 10},
		{mode: rdModeShared, seed: 3, rand: 6},
		{mode: rdModeTenanted, seed: 0, rand: 8},
	}, cov)
	for i, name := range scenes {
		if testport.SceneCount(name) == before[i] {
			t.Errorf("scene %s did not occur", name)
		}
	}
	if cov.pages[rdPageByteCutoff] == 0 {
		t.Errorf("no ByteCutoff scenario ran")
	}
}

// TestRangeDualitySmallPageScan exercises partial-fit cut scenes through the
// Processor itself when testport.Enabled is true.
func TestRangeDualitySmallPageScan(t *testing.T) {
	if !testport.Enabled {
		t.Skip("SetSmallPageScan requires the osmiatest build")
	}
	testport.SetSmallPageScan(true)
	t.Cleanup(func() { testport.SetSmallPageScan(false) })

	h := newRDHarness(t, rdModeShared, 0)
	var cutMultiRowClean, revCutMultiRowClean int
	for _, sc := range rdBuildSuite(h.cluster, 0) {
		isReverse := sc.pageMode == rdPageReversePrev
		switch sc.pageMode {
		case rdPageForwardFirst, rdPageByteCutoff, rdPageReversePrev:
		case rdPageNone, rdPageForwardFollow, rdPageNonKeyOrderHeap:
			continue
		}
		var inputTok string
		if isReverse {
			var err error
			inputTok, err = h.preparePageToken(t, &sc)
			if err != nil {
				t.Fatalf("%s: preparePageToken: %v", sc.name, err)
			}
		}
		// Keep pageSize strictly larger than matching row counts so limitBytes cuts mid-table.
		sc.pageSize = 20
		sc.target.pageSize = 20
		sc.primePages = 0
		expRows, err := h.main.explain(t, sc.tenant, sc.target, sc.pageSize)
		if err != nil {
			t.Fatalf("%s: explain: %v", sc.name, err)
		}
		txA, resA, err := h.main.runDirectTx(t, sc.tenant, sc.allSteps(), inputTok, access.DefaultPageScanLimit(), false)
		if err != nil {
			t.Fatalf("%s: direct exec: %v", sc.name, err)
		}
		reqA, _, err := txA.Request()
		if err != nil {
			_ = txA.Close()
			t.Fatalf("%s: txA.Request: %v", sc.name, err)
		}
		pw := h.buildPageWindow(t, &sc, resA)
		overlapFn := func(m rdMutation) (bool, error) {
			ov, _, _, err := h.main.checkDirectConflict(t, txA, reqA.Reads, m)
			return ov, err
		}
		probes, err := rdSynthesizeProbes(h.cluster, &sc, expRows, pw, overlapFn)
		if err != nil {
			_ = txA.Close()
			t.Fatalf("%s: rdSynthesizeProbes: %v", sc.name, err)
		}
		for _, probe := range probes {
			writes, err := h.main.collectWrites(t, probe.mutation)
			if err != nil {
				_ = txA.Close()
				t.Fatalf("%s [%s]: collectWrites: %v", sc.name, probe.role, err)
			}
			wantConflict, _, _, err := rdFirstOverlap(txA, reqA.Reads, writes)
			if err != nil {
				_ = txA.Close()
				t.Fatalf("%s [%s]: rdFirstOverlap: %v", sc.name, probe.role, err)
			}
			h.logSeq++
			tenID := h.main.tenant(t, sc.tenant)
			var gotRes exec.Result
			commitErr := h.main.p.Transaction(t.Context(), Begin{Tenant: tenID, Cap: internalcap.MintLoopbackDataTx()}, func(tx *Interactive) (End, error) {
				for _, ov := range sc.overlaySteps {
					if _, err := tx.Execute(Step{SQL: ov.sql, Params: rdToParamMap(t, ov)}); err != nil {
						return Rollback, err
					}
				}
				res, err := tx.Execute(Step{SQL: sc.target.sql, Params: rdToParamMap(t, sc.target), PageSize: sc.pageSize, PageToken: inputTok})
				if err != nil {
					return Rollback, err
				}
				gotRes = res
				if sc.isReadOnly {
					if _, err := tx.Execute(Step{SQL: "INSERT INTO log (id) VALUES ($p1)", Params: ParamMap{"p1": {State: bind.ParamValue, Value: types.Int64Value(h.logSeq)}}}); err != nil {
						return Rollback, err
					}
				}
				h.main.execBatch(t, probe.mutation.tenant, probe.mutation.sqls...)
				return Commit, nil
			})
			ce, isCE := errors.AsType[*dberr.Error](commitErr)
			gotConflict := isCE && ce.Reason() == reasons.TxConflict
			if commitErr != nil && !gotConflict {
				t.Errorf("%s [%s]: unexpected commit error: %v", sc.name, probe.role, commitErr)
			} else if gotConflict != wantConflict {
				t.Errorf("%s [%s]: conflict=%v, want %v", sc.name, probe.role, gotConflict, wantConflict)
			}
			if commitErr == nil {
				if err := h.verifyCutSoundness(t, &sc, inputTok, access.DefaultPageScanLimit(), probe.mutation, gotRes, isReverse); err != nil {
					t.Errorf("%s [%s]: %v", sc.name, probe.role, err)
				} else {
					full := h.drainAllRowsDirect(t, h.serial, sc.tenant, sc.allSteps(), inputTok, isReverse)
					if len(gotRes.Rows) >= 2 && len(gotRes.Rows) < len(full) && (gotRes.NextPageToken != "" || gotRes.PrevPageToken != "") {
						if isReverse {
							revCutMultiRowClean++
						} else {
							cutMultiRowClean++
						}
					}
				}
				h.serial.resetTenant(t, probe.mutation.tenant)
				if !sc.isReadOnly && probe.mutation.tenant != sc.tenant {
					h.serial.resetTenant(t, sc.tenant)
				}
			}
			h.main.resetTenant(t, probe.mutation.tenant)
			if commitErr == nil && !sc.isReadOnly && probe.mutation.tenant != sc.tenant {
				h.main.resetTenant(t, sc.tenant)
			}
		}
		_ = txA.Close()
	}
	if cutMultiRowClean == 0 {
		t.Errorf("SetSmallPageScan cut scenes performed 0 clean multi-row mid-table cut comparisons")
	}
	if revCutMultiRowClean == 0 {
		t.Errorf("SetSmallPageScan cut scenes performed 0 clean reverse multi-row mid-table cut comparisons")
	}
}

type rdRun struct {
	mode rdMode
	seed uint64
	rand int
}

func runRDDuality(t *testing.T, runs []rdRun, cov *rdCoverage) {
	t.Helper()
	for _, rc := range runs {
		t.Run(rc.mode.String()+"_seed"+strconv.FormatUint(rc.seed, 10), func(t *testing.T) {
			h := newRDHarness(t, rc.mode, rc.seed)
			for _, sc := range rdBuildSuite(h.cluster, rc.seed) {
				for _, m := range h.check(t, &sc, cov) {
					t.Errorf("%s: %s", sc.name, m)
				}
			}
			features := rdFeaturesOf(rc.mode)
			type job struct {
				f       rdFeature
				variant int
			}
			var jobs []job
			for i := range rdFeatureRounds * len(features) {
				jobs = append(jobs, job{f: features[i%len(features)], variant: i / len(features)})
			}
			for i := range rc.rand {
				jobs = append(jobs, job{f: rdFeatureRandom, variant: rdFeatureRounds + i})
			}
			for i, j := range jobs {
				seed := rc.seed<<32 | uint64(i)
				name := fmt.Sprintf("%s_%02d", j.f, i)
				src := choice.FromSeed(seed)
				sc := rdGenerateScenario(h.cluster, j.f, j.variant, src, name)
				ms := h.check(t, &sc, cov)
				if len(ms) == 0 {
					continue
				}
				for _, m := range ms {
					t.Errorf("%s: %s", sc.describe(), m)
				}
				h.shrink(t, j.f, j.variant, name, src.Encode(), ms[0])
			}
		})
	}
}

type rdCoverage struct {
	roles     map[rdBoundaryRole]int
	projs     map[rdProjMode]int
	pages     map[rdPageMode]int
	mutations map[rdMutationKind]int
	exprs     map[rdExprKind]int
	tags      map[string]int
	totals    map[string]int
}

func newRDCoverage() *rdCoverage {
	return &rdCoverage{
		roles:     map[rdBoundaryRole]int{},
		projs:     map[rdProjMode]int{},
		pages:     map[rdPageMode]int{},
		mutations: map[rdMutationKind]int{},
		exprs:     map[rdExprKind]int{},
		tags:      map[string]int{},
		totals:    map[string]int{},
	}
}

func (c *rdCoverage) recordExpr(e *rdExpr) {
	if e == nil {
		return
	}
	c.exprs[e.kind]++
	for _, ch := range e.children {
		c.recordExpr(ch)
	}
}

func (c *rdCoverage) assert(t *testing.T) {
	t.Helper()
	for _, role := range rdAllBoundaryRoles() {
		if c.roles[role] == 0 {
			t.Errorf("BoundaryRole %s was never exercised", role)
		}
	}
	for _, pm := range rdAllProjModes() {
		if c.projs[pm] == 0 {
			t.Errorf("ProjMode %s was never exercised", pm)
		}
	}
	for _, pg := range rdAllPageModes() {
		if c.pages[pg] == 0 {
			t.Errorf("PageMode %s was never exercised", pg)
		}
	}
	for _, mk := range rdAllMutationKinds() {
		if c.mutations[mk] == 0 {
			t.Errorf("MutationKind %s was never exercised", mk)
		}
	}
	for _, ek := range rdAllExprKinds() {
		if c.exprs[ek] == 0 {
			t.Errorf("ExprKind %s was never exercised", ek)
		}
	}
	for _, tag := range rdAllCoverageTags() {
		if c.tags[tag] == 0 {
			t.Errorf("coverage tag %s was never exercised", tag)
		}
	}
	for _, total := range []string{"scenarios", "explain", "explain_pinned", "attribution", "sqlmodel_parity", "conflicts", "clean", "conflict_checks", "soundness", "read_only", "batch_retry", "batch_conflict_step_index", "partial_cut_multi_row", "cross_tenant_probes", "omitted_column_clean"} {
		if c.totals[total] == 0 {
			t.Errorf("total %s is 0 in %v", total, c.totals)
		}
	}
	t.Logf("range duality summary: %v clean+conflicts=%d roles=%d/%d exprs=%d/%d tags=%v", c.totals, c.totals["clean"]+c.totals["conflicts"], len(c.roles), len(rdAllBoundaryRoles()), len(c.exprs), len(rdAllExprKinds()), c.tags)
}

type rdInterleaveSink struct {
	rdSink
	once   bool
	onCols func()
}

func (s *rdInterleaveSink) Columns(cols []bind.Column) error {
	if !s.once && s.onCols != nil {
		s.once = true
		s.onCols()
	}
	return s.rdSink.Columns(cols)
}

func (h *rdHarness) readTableRows(t *testing.T, ne *rdNodeEnv, ten, tblName string) [][]rdValue {
	t.Helper()
	tbl := h.cluster.tables[tblName]
	pkNames := make([]string, len(tbl.pk))
	for i, c := range tbl.pk {
		pkNames[i] = tbl.columns[c].name
	}
	sql := "SELECT * FROM " + tblName + " ORDER BY " + strings.Join(pkNames, ", ")
	var sk rdSink
	if err := ne.p.Query(t.Context(), ne.tenant(t, ten), sql, nil, &sk); err != nil {
		t.Fatalf("readTableRows(%s.%s): %v", ten, tblName, err)
	}
	return rdTypesToRDValues(t, rdColTypes(sk.cols), sk.rows)
}

func (h *rdHarness) verifyDMLSerialSoundness(t *testing.T, sc *rdScenario, inputTok string, mut rdMutation, gotRes exec.Result) string {
	t.Helper()
	stmt := sc.target
	steps := make([]Step, 0, len(sc.overlaySteps)+1)
	for _, ov := range sc.overlaySteps {
		steps = append(steps, Step{SQL: ov.sql, Params: rdToParamMap(t, ov)})
	}
	steps = append(steps, Step{
		SQL:       stmt.sql,
		Params:    rdToParamMap(t, stmt),
		PageSize:  sc.pageSize,
		PageToken: inputTok,
	})
	serialResults, err := h.serial.p.ExecuteTx(t.Context(), h.serial.tenant(t, sc.tenant), steps, nil, nil)
	if err != nil {
		return fmt.Sprintf("serial ExecuteTx failed: %v", err)
	}
	serialRes := serialResults[len(serialResults)-1]
	if stmt.isSelect() {
		gotRows := rdTypesToRDValues(t, rdColTypes(gotRes.Columns), gotRes.Rows)
		wantRows := rdTypesToRDValues(t, rdColTypes(serialRes.Columns), serialRes.Rows)
		ordered := len(stmt.orderBy) > 0 || sc.pageMode != rdPageNone || stmt.proj == rdProjCount
		if diff := rdCompareResultRows(gotRows, wantRows, ordered); diff != "" {
			return diff
		}
		if (gotRes.NextPageToken != "") != (serialRes.NextPageToken != "") {
			return fmt.Sprintf("next_page_token presence got=%t serial=%t", gotRes.NextPageToken != "", serialRes.NextPageToken != "")
		}
		if (gotRes.PrevPageToken != "") != (serialRes.PrevPageToken != "") {
			return fmt.Sprintf("prev_page_token presence got=%t serial=%t", gotRes.PrevPageToken != "", serialRes.PrevPageToken != "")
		}
	} else {
		if gotRes.MatchedCount != serialRes.MatchedCount {
			return fmt.Sprintf("MatchedCount got=%v serial=%v", gotRes.MatchedCount, serialRes.MatchedCount)
		}
		if gotRes.ChangedCount != serialRes.ChangedCount {
			return fmt.Sprintf("ChangedCount got=%v serial=%v", gotRes.ChangedCount, serialRes.ChangedCount)
		}
		if len(gotRes.Columns) > 0 || len(serialRes.Columns) > 0 {
			gotRows := rdTypesToRDValues(t, rdColTypes(gotRes.Columns), gotRes.Rows)
			wantRows := rdTypesToRDValues(t, rdColTypes(serialRes.Columns), serialRes.Rows)
			if diff := rdCompareResultRows(gotRows, wantRows, len(stmt.orderBy) > 0); diff != "" {
				return fmt.Sprintf("RETURNING mismatch: %s", diff)
			}
		}
	}
	touched := map[string]bool{}
	for _, st := range sc.allSteps() {
		if st.table != "" && st.table != "log" {
			touched[st.table] = true
		}
	}
	if mut.table != "" && mut.table != "log" {
		touched[mut.table] = true
	}
	tenants := []string{sc.tenant}
	if mut.tenant != sc.tenant {
		tenants = append(tenants, mut.tenant)
	}
	for _, ten := range tenants {
		for _, tblName := range slices.Sorted(maps.Keys(touched)) {
			gotRows := h.readTableRows(t, h.main, ten, tblName)
			wantRows := h.readTableRows(t, h.serial, ten, tblName)
			if diff := rdCompareResultRows(gotRows, wantRows, true); diff != "" {
				return fmt.Sprintf("final table %s (tenant=%q) mismatch: %s", tblName, ten, diff)
			}
		}
	}
	return ""
}

func (h *rdHarness) checkBatchConflictStepIndex(t *testing.T, sc *rdScenario, expRows []plan.Read, mut rdMutation) string {
	t.Helper()
	tbl, ok := h.cluster.tables[mut.table]
	if !ok || tbl.vCol < 0 {
		return fmt.Sprintf("table %q has no updatable v column", mut.table)
	}
	disjointSQL := "SELECT id, v FROM nb WHERE id = -10"
	if mut.table == "nb" {
		disjointSQL = "SELECT id, v FROM p WHERE id = -10"
	}
	repeatableMut := rdMutation{
		kind:   rdMutUpdateUnindexed,
		tenant: mut.tenant,
		table:  mut.table,
		sqls:   []string{fmt.Sprintf("UPDATE %s SET v = v + 1 WHERE %s", mut.table, tbl.pkWhereSQL(mut.oldPK))},
		oldPK:  mut.oldPK,
	}
	h.logSeq++
	writeSpec := &rdStmtSpec{
		kind:   rdStmtInsert,
		table:  "log",
		sql:    "INSERT INTO log (id) VALUES ($p1)",
		params: []rdValue{rdIntVal(h.logSeq)},
	}
	directSteps := []*rdStmtSpec{
		{kind: rdStmtSelect, table: "nb", sql: disjointSQL},
		sc.target,
		sc.target,
		writeSpec,
	}
	if mut.table == "nb" {
		directSteps[0].table = "p"
	}
	txProbe, _, err := h.main.runDirectTx(t, sc.tenant, directSteps, "", access.DefaultPageScanLimit(), false)
	if err != nil {
		return fmt.Sprintf("direct multi-step probe failed: %v", err)
	}
	reqP, _, err := txProbe.Request()
	if err != nil {
		_ = txProbe.Close()
		return fmt.Sprintf("txProbe.Request: %v", err)
	}
	writes, err := h.main.collectWrites(t, repeatableMut)
	if err != nil {
		_ = txProbe.Close()
		return fmt.Sprintf("collectWrites: %v", err)
	}
	wantMin := rdEarliestStep(txProbe, reqP.Reads, writes)
	hasStep2 := false
	for ri, rr := range reqP.Reads {
		if txProbe.Conflicted(ri).Step != 2 {
			continue
		}
		for _, wr := range writes {
			if rdReadOverlaps(rr, wr) {
				hasStep2 = true
				break
			}
		}
	}
	_ = txProbe.Close()
	if wantMin != 1 {
		return fmt.Sprintf("expected multi-step earliest overlapping stepIndex=1, got %d", wantMin)
	}
	if !hasStep2 {
		return "expected multi-step second overlapping read at stepIndex=2"
	}

	steps := []Step{
		{SQL: disjointSQL},
		{SQL: sc.target.sql, Params: rdToParamMap(t, sc.target)},
		{SQL: sc.target.sql, Params: rdToParamMap(t, sc.target)},
		{SQL: "INSERT INTO log (id) VALUES ($p1)", Params: ParamMap{"p1": {State: bind.ParamValue, Value: types.Int64Value(h.logSeq)}}},
	}
	attempts := 0
	_, err = h.main.p.ExecuteTx(t.Context(), h.main.tenant(t, sc.tenant), steps, func([]exec.Result) error {
		attempts++
		h.main.execBatch(t, repeatableMut.tenant, repeatableMut.sqls...)
		if attempts >= concurrentRuns {
			h.main.clk.step(0, shortBatch+time.Millisecond)
		}
		return nil
	}, nil)
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.TxConflict {
		return fmt.Sprintf("ExecuteTx got err=%v, want *dberr.Error(TX_CONFLICT)", err)
	}
	meta := rdErrorMetadata(t, de)
	if got := meta["stepIndex"]; got != strconv.Itoa(wantMin) {
		return fmt.Sprintf("ExecuteTx TX_CONFLICT metadata[stepIndex]=%q, want %q (meta=%v)", got, strconv.Itoa(wantMin), meta)
	}
	if !h.rdMetaMatchesExplain(meta, expRows, sc.target, writes) {
		return fmt.Sprintf("ExecuteTx TX_CONFLICT meta=%v does not match EXPLAIN=%+v", meta, expRows)
	}
	return ""
}

type rdMismatch struct {
	check  string
	role   rdBoundaryRole
	probe  *rdBoundaryProbe
	detail string
}

func (m rdMismatch) signature() string { return m.check + "/" + m.role.String() }

func (m rdMismatch) String() string {
	if m.probe == nil {
		return m.check + ": " + m.detail
	}
	return fmt.Sprintf("%s [%s] (%s, TxB=%v): %s", m.check, m.role, m.probe.desc, m.probe.mutation.sqls, m.detail)
}
