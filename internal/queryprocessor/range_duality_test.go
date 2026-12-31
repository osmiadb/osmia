package queryprocessor

import (
	"bytes"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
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
		for _, probe := range rdSynthesizeProbes(h.cluster, &sc, expRows, nil, overlapFn) {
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
	if cov.totals["conflict_checks"] < 1000 {
		t.Errorf("conflict_checks = %d, want >= 1000", cov.totals["conflict_checks"])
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
	var cutMultiRow int
	for _, sc := range rdBuildSuite(h.cluster, 0) {
		switch sc.pageMode {
		case rdPageForwardFirst, rdPageForwardFollow, rdPageReversePrev:
		case rdPageNone, rdPageByteCutoff, rdPageNonKeyOrderHeap:
			continue
		}
		tok, err := h.preparePageToken(t, &sc)
		if err != nil {
			t.Fatalf("%s: prepare token: %v", sc.name, err)
		}
		expRows, err := h.main.explain(t, sc.tenant, sc.target, sc.pageSize)
		if err != nil {
			t.Fatalf("%s: explain: %v", sc.name, err)
		}
		txA, resA, err := h.main.runDirectTx(t, sc.tenant, sc.allSteps(), tok, access.DefaultPageScanLimit(), false)
		if err != nil {
			t.Fatalf("%s: direct exec: %v", sc.name, err)
		}
		reqA, _, err := txA.Request()
		_ = txA.Close()
		if err != nil {
			t.Fatalf("%s: txA.Request: %v", sc.name, err)
		}
		pw := h.buildPageWindow(t, &sc, tok, resA)
		if len(resA.Rows) >= 2 && (resA.NextPageToken != "" || resA.PrevPageToken != "") {
			cutMultiRow++
		}
		probes := rdSynthesizeProbes(h.cluster, &sc, expRows, pw, func(m rdMutation) (bool, error) {
			txC, _, err := h.main.runDirectTx(t, sc.tenant, sc.allSteps(), tok, access.DefaultPageScanLimit(), false)
			if err != nil {
				return false, err
			}
			defer func() { _ = txC.Close() }()
			rC, _, err := txC.Request()
			if err != nil {
				return false, err
			}
			ov, _, _, err := h.main.checkDirectConflict(t, txC, rC.Reads, m)
			return ov, err
		})
		for _, probe := range probes {
			isReverse := sc.pageMode == rdPageReversePrev
			h.logSeq++
			tenID := h.main.tenant(t, sc.tenant)
			var gotRes exec.Result
			commitErr := h.main.p.Transaction(t.Context(), Begin{Tenant: tenID, Cap: internalcap.MintLoopbackDataTx()}, func(tx *Interactive) (End, error) {
				for _, ov := range sc.overlaySteps {
					if _, err := tx.Execute(Step{SQL: ov.sql, Params: rdToParamMap(t, ov)}); err != nil {
						return Rollback, err
					}
				}
				res, err := tx.Execute(Step{SQL: sc.target.sql, Params: rdToParamMap(t, sc.target), PageSize: sc.pageSize, PageToken: tok})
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
			if commitErr == nil {
				if err := h.verifyCutSoundness(t, &sc, tok, access.DefaultPageScanLimit(), probe.mutation, gotRes, isReverse); err != nil {
					t.Errorf("%s [%s]: %v", sc.name, probe.role, err)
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
		_ = reqA
	}
	if cutMultiRow == 0 {
		t.Errorf("SetSmallPageScan cut scenes never returned >= 2 rows with a continuation token")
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
	tags      map[string]int
	totals    map[string]int
}

func newRDCoverage() *rdCoverage {
	return &rdCoverage{
		roles:     map[rdBoundaryRole]int{},
		projs:     map[rdProjMode]int{},
		pages:     map[rdPageMode]int{},
		mutations: map[rdMutationKind]int{},
		tags:      map[string]int{},
		totals:    map[string]int{},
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
	for _, tag := range rdAllCoverageTags() {
		if c.tags[tag] == 0 {
			t.Errorf("coverage tag %s was never exercised", tag)
		}
	}
	for _, total := range []string{"scenarios", "explain", "explain_pinned", "attribution", "sqlmodel_parity", "conflicts", "clean", "conflict_checks", "soundness", "read_only", "batch_retry", "cross_tenant_probes", "omitted_column_clean"} {
		if c.totals[total] == 0 {
			t.Errorf("total %s is 0 in %v", total, c.totals)
		}
	}
	t.Logf("range duality summary: %v roles=%d/%d tags=%v", c.totals, len(c.roles), len(rdAllBoundaryRoles()), c.tags)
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
