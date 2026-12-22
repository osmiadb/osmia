package rangegen_test

import (
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/choice"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/rangegen"
)

type testAuthSnapshot struct {
	entry authz.TokenEntry
}

func (s testAuthSnapshot) AuthEnabled() bool { return true }
func (s testAuthSnapshot) LookupTokenByDigest(d authz.TokenDigest) (authz.TokenEntry, bool) {
	if d == s.entry.Digest {
		return s.entry, true
	}
	return authz.TokenEntry{}, false
}
func (s testAuthSnapshot) TokenByID(id ids.ObjectID) (authz.TokenEntry, bool) {
	if id == s.entry.ID {
		return s.entry, true
	}
	return authz.TokenEntry{}, false
}
func (s testAuthSnapshot) ExpandRoles(direct []authz.RoleName) []authz.RoleName { return direct }
func (s testAuthSnapshot) HasPrivilege(roles []authz.RoleName, _ authz.RequiredPrivilege) bool {
	return slices.Contains(roles, authz.RoleAdmin())
}

func testDataTxCap(t *testing.T, tn tenant.Key) auth.DataTxCap {
	t.Helper()
	var rawBytes [32]byte
	rawBytes[0] = 0x52
	raw := "osmia_tok_" + base64.RawURLEncoding.EncodeToString(rawBytes[:])
	sum := sha256.Sum256([]byte(raw))
	name, err := authz.ParseTokenName("test_tok")
	if err != nil {
		t.Fatal(err)
	}
	snap := testAuthSnapshot{entry: authz.TokenEntry{
		ID:         1,
		Name:       name,
		Role:       authz.RoleAdmin(),
		Digest:     authz.NewTokenDigest(sum),
		Generation: 1,
		CreatedAt:  time.Unix(1, 0),
	}}
	p, err := auth.AuthenticateBearer(fencetoken.NewBearerSecret(raw), time.Unix(2, 0), snap)
	if err != nil {
		t.Fatal(err)
	}
	lp, err := auth.VerifyLiveCredential(p, time.Unix(2, 0), snap)
	if err != nil {
		t.Fatal(err)
	}
	c, err := auth.AuthorizeDataTx(lp, tn)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// shrinkBudget is the number of runs of a scenario that the shrinker of a
// failing generated scenario takes at most.
const shrinkBudget = 400

// featureRounds is the number of scenarios of each feature of a run, one
// for each variant that GenerateScenario has to cover.
const featureRounds = 4

// TestExactPhysicalExplainReadSetOCCDuality executes the full EXPLAIN,
// physical read-set, and OCC conflict duality suite across ModeShared and
// ModeTenanted over multiple seeds, for the hand-written scenarios of
// BuildSuite and for scenarios that GenerateScenario draws from a choice
// Source (OPTIONAL, IS NOT DISTINCT FROM, ORDER BY SWITCH, a table without a
// bitmap index, CROSS TENANT, and random multi-index statements):
//   - Exact EXPLAIN agreement against ShadowExplain, optional, sort_branch,
//     and key_ordered included,
//   - Direct tx.Reads() keyspace & conflict isomorphism (including PageByteCutoff
//     via ScanLimit=1 and multi-step StepIndex attribution),
//   - Layer 1 SoundnessOracle (100% of non-conflicting commits verified serially
//     for both returned rows and final DB state — zero skips!),
//   - Layer 2 PrecisionOracle in ExactPhysical mode (zero MayConflict, 0% false
//     positives, 0% false negatives across all BoundaryRoles, ProjModes,
//     PageModes, and MutationKinds).
//
// A CROSS TENANT query reads every tenant that its condition on the tenant
// column selects through the Query RPC, so its probes check the reads of a
// direct run against the writes of each neighbor tenant, and its rows after
// each write. A generated scenario that fails shrinks to the smallest
// statement and probe that still fail the same check.
func TestExactPhysicalExplainReadSetOCCDuality(t *testing.T) {
	cov := newCoverage()
	runDuality(t, []dualityRun{
		{mode: rangegen.ModeShared, seed: 0, rand: 10},
		{mode: rangegen.ModeShared, seed: 1, rand: 6},
		{mode: rangegen.ModeShared, seed: 2, rand: 6},
		{mode: rangegen.ModeTenanted, seed: 0, rand: 8},
		{mode: rangegen.ModeTenanted, seed: 1, rand: 4},
	}, cov)
	cov.assert(t)
}

// With the small thresholds, the scans in the order of bitmap indexes of
// the scenarios take each of their ways on the few rows of the seed: few
// candidates and sparse candidates by CandidateTopK, and the values of the
// first ORDER BY column by row_id_map, by a walk of table_row, and by
// CandidateTopK. The shadow mirrors each, with the cutoff of PageByteCutoff
// in each.
func TestExactPhysicalDualityAtSmallThresholds(t *testing.T) {
	testport.SetSmallThresholds(true)
	defer testport.SetSmallThresholds(false)
	if testport.Threshold(2, 1) != 1 {
		t.Skip("the build has no small thresholds")
	}
	scenes := []string{"bitmap_order_candidates_small", "bitmap_order_candidates_sparse", "bitmap_order_group_sort", "bitmap_order_group_pk_walk", "bitmap_order_group_topk"}
	before := make([]uint64, len(scenes))
	for i, name := range scenes {
		before[i] = testport.SceneCount(name)
	}
	cov := newCoverage()
	runDuality(t, []dualityRun{
		{mode: rangegen.ModeShared, seed: 0, rand: 10},
		{mode: rangegen.ModeShared, seed: 3, rand: 6},
		{mode: rangegen.ModeTenanted, seed: 0, rand: 8},
	}, cov)
	for i, name := range scenes {
		if testport.SceneCount(name) == before[i] {
			t.Errorf("the scene %s did not happen", name)
		}
	}
	if cov.pages[rangegen.PageByteCutoff] == 0 {
		t.Errorf("no scenario cut a page off")
	}
}

// dualityRun is one cluster of a duality test: its mode, its seed, and the
// number of its random scenarios.
type dualityRun struct {
	mode rangegen.Mode
	seed uint64
	rand int
}

// runDuality checks the suite and the generated scenarios of each run
// against the shadow, and counts what they ran in cov.
func runDuality(t *testing.T, runs []dualityRun, cov *coverage) {
	t.Helper()
	for _, rc := range runs {
		t.Run(rc.mode.String()+"_seed"+strconv.FormatUint(rc.seed, 10), func(t *testing.T) {
			h := newHarness(t, rc.mode, rc.seed)
			for _, sc := range rangegen.BuildSuite(h.cluster, h.s0, rc.seed, 0) {
				for _, m := range h.check(&sc, cov) {
					t.Errorf("%s: %s", sc.Name, m)
				}
			}
			features := rangegen.FeaturesOf(rc.mode)
			type job struct {
				f       rangegen.Feature
				variant int
			}
			var jobs []job
			for i := range featureRounds * len(features) {
				jobs = append(jobs, job{f: features[i%len(features)], variant: i / len(features)})
			}
			for i := range rc.rand {
				jobs = append(jobs, job{f: rangegen.FeatureRandom, variant: featureRounds + i})
			}
			for i, j := range jobs {
				seed := rc.seed<<32 | uint64(i)
				name := fmt.Sprintf("%s_%02d", j.f, i)
				src := choice.FromSeed(seed)
				sc := rangegen.GenerateScenario(h.cluster, j.f, j.variant, src, name)
				ms := h.check(&sc, cov)
				if len(ms) == 0 {
					continue
				}
				for _, m := range ms {
					t.Errorf("%s: %s", sc.Describe(), m)
				}
				h.shrink(j.f, j.variant, name, src.Encode(), ms[0])
			}
		})
	}
}

// coverage counts what the scenarios of a test ran.
type coverage struct {
	roles     map[rangegen.BoundaryRole]int
	projs     map[rangegen.ProjMode]int
	pages     map[rangegen.PageMode]int
	mutations map[rangegen.MutationKind]int
	tags      map[string]int
	totals    map[string]int
}

func newCoverage() *coverage {
	return &coverage{
		roles:     map[rangegen.BoundaryRole]int{},
		projs:     map[rangegen.ProjMode]int{},
		pages:     map[rangegen.PageMode]int{},
		mutations: map[rangegen.MutationKind]int{},
		tags:      map[string]int{},
		totals:    map[string]int{},
	}
}

// assert fails t for each form, role, mode, and check that no scenario ran.
func (c *coverage) assert(t *testing.T) {
	t.Helper()
	for _, role := range rangegen.AllBoundaryRoles() {
		if c.roles[role] == 0 {
			t.Errorf("BoundaryRole %s was never exercised (count == 0)", role)
		}
	}
	for _, pm := range rangegen.AllProjModes() {
		if c.projs[pm] == 0 {
			t.Errorf("ProjMode %s was never exercised (count == 0)", pm)
		}
	}
	for _, pg := range rangegen.AllPageModes() {
		if c.pages[pg] == 0 {
			t.Errorf("PageMode %s was never exercised (count == 0)", pg)
		}
	}
	for _, mk := range rangegen.AllMutationKinds() {
		if c.mutations[mk] == 0 {
			t.Errorf("MutationKind %s was never exercised (count == 0)", mk)
		}
	}
	for _, tag := range rangegen.AllCoverageTags() {
		if c.tags[tag] == 0 {
			t.Errorf("the form %s was never exercised (count == 0)", tag)
		}
	}
	for _, total := range []string{"explain", "isomorphism", "conflicts", "clean", "soundness", "read_only", "cross_tenant_probes", "omitted_column_clean"} {
		if c.totals[total] == 0 {
			t.Errorf("insufficient totals: %s is 0 in %v", total, c.totals)
		}
	}
	t.Logf("ExactPhysical duality summary: %v roles=%d/%d tags=%v", c.totals, len(c.roles), len(rangegen.AllBoundaryRoles()), c.tags)
}

// mismatch is one disagreement between the node and the shadow: the check
// that found it, the role of its probe (or -1), and what differs.
type mismatch struct {
	check  string
	role   rangegen.BoundaryRole
	probe  *rangegen.BoundaryProbe
	detail string
}

// signature names the check and the role of m, which a smaller run must
// fail again to reproduce m.
func (m mismatch) signature() string {
	return m.check + "/" + m.role.String()
}

func (m mismatch) String() string {
	if m.probe == nil {
		return m.check + ": " + m.detail
	}
	return fmt.Sprintf("%s [%s] (%s, TxB=%v): %s", m.check, m.role, m.probe.Desc, m.probe.Mutation.SQLs, m.detail)
}

// harness runs scenarios on a node seeded with the rows of a Cluster.
type harness struct {
	t            *testing.T
	env          *testNodeEnv
	cluster      *rangegen.Cluster
	s0           *rangegen.ShadowDB
	seedByTenant map[string][]string
	logSeq       int64
}

func newHarness(t *testing.T, mode rangegen.Mode, seed uint64) *harness {
	t.Helper()
	env := openTestNode(t)
	env.execDDL(t, "CREATE TENANT TYPE IF NOT EXISTS "+rangegen.TenantType+" AS STRING")
	cluster := rangegen.NewCluster(seed, mode, uint64(env.tenant(t, "x").TypeID()))
	env.execDDL(t, cluster.CreateDDL()...)
	s0, seedBatches := cluster.SeedDB()
	h := &harness{t: t, env: env, cluster: cluster, s0: s0, seedByTenant: map[string][]string{}}
	for _, sb := range seedBatches {
		env.execBatch(t, sb.Tenant, sb.SQLs...)
		h.seedByTenant[sb.Tenant] = sb.SQLs
	}
	return h
}

// syncRowIDs sets the next row ID of each table of the tenant ten in s0 to
// that of the node, and reports whether one changed. The rows of s0 keep
// their row IDs: a reset of the tenant gives its rows new row IDs in the
// same order.
func (h *harness) syncRowIDs(ten string) bool {
	t := h.t
	t.Helper()
	tx := h.env.openDirectTx(t, ten, ten)
	defer func() { _ = tx.Close() }()
	changed := false
	for _, name := range h.cluster.TableOrder {
		if name == "log" {
			continue
		}
		def, found, err := tx.Catalog().Name(catalog.PublicID, name)
		if err != nil || !found {
			t.Fatalf("lookup table %s: found=%v err=%v", name, found, err)
		}
		kt := keyspace.NoTenant()
		if h.cluster.Tables[name].HasTenant {
			kt = keyspace.ForTenant(h.env.tenant(t, ten).TypeID(), ten)
		}
		key, err := tablekey.RowIdCounterKey(def.ID, kt)
		if err != nil {
			t.Fatal(err)
		}
		var used uint64
		if value, found, err := tx.Lookup(key); err != nil {
			t.Fatal(err)
		} else if found {
			if used, err = codec.DecodeRowIDCounter(value); err != nil {
				t.Fatal(err)
			}
		}
		ts := h.s0.Table(ten, name)
		if ts.NextRowID != used+1 {
			ts.NextRowID, changed = used+1, true
		}
	}
	return changed
}

// resetTenant returns the tenant ten to its seed rows.
func (h *harness) resetTenant(ten string) {
	h.t.Helper()
	h.env.execBatch(h.t, ten, "TRUNCATE TABLE c_ref", "TRUNCATE TABLE c_lead", "TRUNCATE TABLE p", "TRUNCATE TABLE nb")
	if sqls := h.seedByTenant[ten]; len(sqls) > 0 {
		h.env.execBatch(h.t, ten, sqls...)
	}
}

// shrink looks for the smallest choices of the feature f and the variant
// that fail the check of first again, from the choices input of a run that
// failed it, and reports the statement and the probe of the smallest.
func (h *harness) shrink(f rangegen.Feature, variant int, name string, input []byte, first mismatch) {
	t := h.t
	t.Helper()
	var last mismatch
	res := choice.Shrink(input, shrinkBudget, func(src *choice.Source) bool {
		sc := rangegen.GenerateScenario(h.cluster, f, variant, src, name)
		for _, m := range h.check(&sc, nil) {
			if m.signature() == first.signature() {
				last = m
				return true
			}
		}
		return false
	})
	if !res.Failed {
		t.Errorf("%s: the failure %s does not reproduce from its choices %x", name, first.signature(), input)
		return
	}
	sc := rangegen.GenerateScenario(h.cluster, f, variant, choice.FromBytes(res.Input), name)
	t.Errorf("%s: the smallest counterexample after %d runs, choices %x (variant %d):\n  %s\n  %s", name, res.Runs, res.Input, variant, sc.Describe(), last)
}

// check runs the scenario sc on the node and on the shadow, with its
// probes, and returns each mismatch between them. It counts what it ran in
// cov, unless cov is nil. It leaves the node with the seed rows.
func (h *harness) check(sc *rangegen.Scenario, cov *coverage) []mismatch {
	t := h.t
	t.Helper()
	stmt := sc.Target.Spec
	var out []mismatch
	fail := func(check string, probe *rangegen.BoundaryProbe, format string, args ...any) {
		m := mismatch{check: check, role: -1, probe: probe, detail: fmt.Sprintf(format, args...)}
		if probe != nil {
			m.role = probe.Role
		}
		out = append(out, m)
	}
	if cov != nil {
		if stmt.Kind == rangegen.StmtSelect || stmt.Kind == rangegen.StmtSelectCorrSub {
			cov.projs[stmt.Proj]++
		}
		if sc.PageMode != rangegen.PageNone {
			cov.pages[sc.PageMode]++
		}
		for _, tag := range rangegen.CoverageTags(sc) {
			cov.tags[tag]++
		}
	}

	// 1. Verify the exact EXPLAIN against ShadowExplain.
	explainTenant := sc.Tenant
	if stmt.CrossTenant {
		explainTenant = ""
	}
	gotExplain, err := h.env.explain(t, explainTenant, stmt, sc.PageSize)
	if err != nil {
		fail("explain_error", nil, "%v", err)
		return out
	}
	if len(gotExplain) != len(sc.Target.Explain) || !slices.EqualFunc(gotExplain, sc.Target.Explain, rangegen.ExplainRow.Equal) {
		fail("explain", nil, "EXPLAIN %q = %+v, want %+v", stmt.SQL, gotExplain, sc.Target.Explain)
	}
	if cov != nil {
		cov.totals["explain"]++
	}
	if stmt.CrossTenant {
		return append(out, h.checkCrossTenant(sc, cov)...)
	}

	// 2. Compute ShadowPageReq (advancing PrimePages on S0 for Follow/ReversePrev)
	// and run ShadowExecuteTx on S0, with the row IDs that the node used.
	h.syncRowIDs(sc.Tenant)
	pageReq, realPageToken, err := h.env.preparePage(t, h.s0, sc)
	if err != nil {
		fail("page_error", nil, "%v", err)
		return out
	}
	txARes, err := rangegen.ShadowExecuteTx(h.s0, sc.Tenant, sc.AllSteps(), pageReq)
	if err != nil {
		fail("shadow_error", nil, "ShadowExecuteTx: %v", err)
		return out
	}

	// 3. Direct tx.Reads() keyspace isomorphism check on owning shard!
	directTxA, directTargetRes, err := h.env.runDirectTx(t, sc.Tenant, sc.Tenant, sc.AllSteps(), pageReq, realPageToken, false)
	if err != nil {
		fail("direct_error", nil, "%v", err)
		return out
	}
	defer func() { _ = directTxA.Close() }()
	for _, d := range directKeyspaceMismatches(t, h.cluster, txARes, directTxA) {
		fail("keyspace", nil, "%s", d)
	}
	if cov != nil {
		cov.totals["isomorphism"]++
	}

	// Verify PageByteCutoff actually hit cutoff with ScanLimit=1.
	if sc.PageMode == rangegen.PageByteCutoff {
		if !txARes.Steps[len(txARes.Steps)-1].CutOff {
			fail("cutoff", nil, "shadow PageByteCutoff did not hit cutoff")
		}
		if directTargetRes.NextPageToken == "" {
			fail("cutoff", nil, "direct ExecutePage(ScanLimit=1) returned empty NextPageToken")
		}
	}

	// 4. Synthesize targeted BoundaryProbes for this scenario.
	for _, probe := range rangegen.SynthesizeProbes(h.cluster, h.s0, sc, txARes) {
		out = append(out, h.checkProbe(sc, txARes, pageReq, realPageToken, &probe, cov)...)
	}
	return out
}

// checkProbe runs the probe of sc concurrently with sc: directly, and as an
// interactive transaction A with a batch B.
func (h *harness) checkProbe(sc *rangegen.Scenario, txARes *rangegen.TxShadowResult, pageReq *rangegen.ShadowPageReq, realPageToken string, probe *rangegen.BoundaryProbe, cov *coverage) []mismatch {
	t := h.t
	t.Helper()
	stmt := sc.Target.Spec
	var out []mismatch
	fail := func(check, format string, args ...any) {
		out = append(out, mismatch{check: check, role: probe.Role, probe: probe, detail: fmt.Sprintf(format, args...)})
	}
	if cov != nil {
		cov.roles[probe.Role]++
		cov.mutations[probe.Mutation.Kind]++
	}

	// A reset of a tenant after an earlier probe used more row IDs on the
	// node, and the share of the row IDs that the candidates of WHERE hold
	// chooses the way of a scan in the order of indexes.
	if h.syncRowIDs(sc.Tenant) {
		res, err := rangegen.ShadowExecuteTx(h.s0, sc.Tenant, sc.AllSteps(), pageReq)
		if err != nil {
			fail("shadow_error", "ShadowExecuteTx: %v", err)
			return out
		}
		txARes = res
	}

	// Compute Tx B physical write footprint on S0.
	txBWrites, err := h.s0.Clone().ApplyMutation(probe.Mutation)
	if err != nil {
		fail("probe_error", "invalid probe mutation: %v", err)
		return out
	}

	// Layer 2 PrecisionOracle in ExactPhysical mode: ZERO MayConflict allowed!
	pred := rangegen.PredictConflict(txARes, txBWrites, probe.Role, rangegen.ExactPhysical, false)
	if pred.Verdict == rangegen.MayConflict {
		fail("may_conflict", "ExactPhysical oracle returned MayConflict (forbidden)")
		return out
	}
	wantConflict := pred.Verdict == rangegen.MustConflict
	if cov != nil && probe.Role == rangegen.RoleOptionalOmittedColumn && !wantConflict {
		cov.totals["omitted_column_clean"]++
	}

	// 4a. Direct tx.Reads() vs direct txB.Writes() isomorphism (including
	// PageByteCutoff and exact StepIndex attribution!). Open a fresh
	// directTxA on the current snapshot so RowIDs match after any prior
	// resetTenant.
	if probe.Mutation.Tenant == sc.Tenant {
		probeTxA, _, err := h.env.runDirectTx(t, sc.Tenant, sc.Tenant, sc.AllSteps(), pageReq, realPageToken, false)
		if err != nil {
			fail("direct_error", "%v", err)
			return out
		}
		directConflict, directStep, directMeta, err := h.env.checkDirectConflict(t, probeTxA, probe.Mutation)
		_ = probeTxA.Close()
		if err != nil {
			fail("direct_error", "%v", err)
			return out
		}
		if directConflict != wantConflict {
			fail("direct_conflict", "direct tx.Reads() conflict=%v, want %v (SQL=%q)", directConflict, wantConflict, stmt.SQL)
		}
		if directConflict && wantConflict {
			predWithStep := rangegen.PredictConflict(txARes, txBWrites, probe.Role, rangegen.ExactPhysical, true)
			if directStep != predWithStep.MinStep {
				fail("direct_step", "direct Conflicted step=%d, want MinStep=%d", directStep, predWithStep.MinStep)
			}
			if !predWithStep.MatchesMeta(directMeta) {
				fail("direct_meta", "direct Conflicted meta=%v not in allowed=%v", directMeta, predWithStep.AllowedMetas)
			}
		}
	}

	// For PageByteCutoff, ScanLimit=1 is tested via direct ExecutePage above
	// (QueryProcessor.Step does not expose ScanLimit); skip interactive Commit.
	if sc.PageMode == rangegen.PageByteCutoff {
		if cov != nil {
			if wantConflict {
				cov.totals["conflicts"]++
			} else {
				cov.totals["clean"]++
			}
		}
		return out
	}

	// 4b. Full end-to-end interactive Tx A + concurrent batch Tx B!
	h.logSeq++
	tenID := h.env.tenant(t, sc.Tenant)
	var gotTargetRows [][]rangegen.Value
	commitErr := h.env.p.Transaction(t.Context(), queryprocessor.Begin{Tenant: tenID, Cap: testDataTxCap(t, tenID)}, func(tx *queryprocessor.Interactive) (queryprocessor.End, error) {
		for _, ov := range sc.OverlaySteps {
			if _, err := tx.Execute(queryprocessor.Step{SQL: ov.Spec.SQL, Params: toParamMap(t, ov.Spec)}); err != nil {
				return queryprocessor.Rollback, err
			}
		}
		res, err := tx.Execute(queryprocessor.Step{
			SQL:       stmt.SQL,
			Params:    toParamMap(t, stmt),
			PageSize:  sc.PageSize,
			PageToken: realPageToken,
		})
		if err != nil {
			return queryprocessor.Rollback, err
		}
		if stmt.Kind == rangegen.StmtSelect || stmt.Kind == rangegen.StmtSelectCorrSub {
			gotTargetRows = fromResultRows(t, res)
		}
		if !txARes.WroteAny {
			if _, err := tx.Execute(queryprocessor.Step{
				SQL:    "INSERT INTO log (id) VALUES ($p1)",
				Params: queryprocessor.ParamMap{"p1": {State: bind.ParamValue, Value: types.Int64Value(h.logSeq)}},
			}); err != nil {
				return queryprocessor.Rollback, err
			}
		}
		// Execute concurrent Tx B and commit before Tx A commits.
		h.env.execBatch(t, probe.Mutation.Tenant, probe.Mutation.SQLs...)
		return queryprocessor.Commit, nil
	})

	var ce *dberr.Error
	gotConflict := commitErr != nil && errors.As(commitErr, &ce) && ce.Reason() == reasons.TxConflict
	switch {
	case commitErr != nil && !gotConflict:
		fail("commit_error", "unexpected Commit error: %v (SQL=%q)", commitErr, stmt.SQL)
	case gotConflict != wantConflict:
		fail("interactive_conflict", "interactive conflict=%v, want %v (SQL=%q)", gotConflict, wantConflict, stmt.SQL)
	case gotConflict:
		if cov != nil {
			cov.totals["conflicts"]++
		}
		meta := errorMetadata(t, ce)
		if _, hasStep := meta["stepIndex"]; hasStep {
			fail("interactive_step", "interactive TX_CONFLICT unexpectedly included stepIndex: %v", meta)
		}
		if !pred.MatchesMeta(meta) {
			fail("interactive_meta", "interactive TX_CONFLICT meta=%v not in allowed=%v (SQL=%q)", meta, pred.AllowedMetas, stmt.SQL)
		}
	}

	// Layer 1 SoundnessOracle: 100% of non-conflicting commits — ZERO skips!
	if commitErr == nil {
		actualFinalDB := h.env.loadShadowDB(t, h.cluster)
		if err := rangegen.VerifySerialSoundness(h.s0, sc.Tenant, sc.AllSteps(), pageReq, probe.Mutation, gotTargetRows, actualFinalDB); err != nil {
			fail("soundness", "%v", err)
		}
		if cov != nil {
			cov.totals["clean"]++
			cov.totals["soundness"]++
		}
	}

	// Read-only Query & read-only Transaction never conflict!
	if sc.IsReadOnly && wantConflict && sc.PageMode == rangegen.PageNone {
		var qSink sink
		if err := h.env.p.Query(t.Context(), tenID, stmt.SQL, toParamMap(t, stmt), &qSink); err != nil {
			fail("read_only", "read-only Query failed: %v", err)
		}
		if err := h.env.p.Transaction(t.Context(), queryprocessor.Begin{Tenant: tenID, Cap: testDataTxCap(t, tenID)}, func(tx *queryprocessor.Interactive) (queryprocessor.End, error) {
			if _, err := tx.Execute(queryprocessor.Step{SQL: stmt.SQL, Params: toParamMap(t, stmt)}); err != nil {
				return queryprocessor.Rollback, err
			}
			return queryprocessor.Commit, nil
		}); err != nil {
			fail("read_only", "read-only Transaction failed: %v", err)
		}
		if cov != nil {
			cov.totals["read_only"]++
		}
	}

	// Restore mutated tenant(s) back to clean S0 for the next probe.
	h.resetTenant(probe.Mutation.Tenant)
	if commitErr == nil && !sc.IsReadOnly && probe.Mutation.Tenant != sc.Tenant {
		h.resetTenant(sc.Tenant)
	}
	return out
}

// checkCrossTenant checks the CROSS TENANT query of sc, which the Query RPC
// runs with no tenant and no transaction: its rows against the shadow, the
// reads of a direct run of it on the shard of the target tenant against the
// writes of each probe, and its rows after each probe against the serial
// order of the probe and the query.
func (h *harness) checkCrossTenant(sc *rangegen.Scenario, cov *coverage) []mismatch {
	t := h.t
	t.Helper()
	stmt := sc.Target.Spec
	var out []mismatch
	fail := func(check string, probe *rangegen.BoundaryProbe, format string, args ...any) {
		m := mismatch{check: check, role: -1, probe: probe, detail: fmt.Sprintf(format, args...)}
		if probe != nil {
			m.role = probe.Role
		}
		out = append(out, m)
	}
	txARes, err := rangegen.ShadowExecuteTx(h.s0, sc.Tenant, sc.AllSteps(), nil)
	if err != nil {
		fail("shadow_error", nil, "ShadowExecuteTx: %v", err)
		return out
	}
	rows, err := h.queryRows(stmt)
	if err != nil {
		fail("cross_tenant_error", nil, "%v", err)
		return out
	}
	if err := rangegen.VerifyRows(h.s0, sc.Tenant, sc.AllSteps(), nil, rows); err != nil {
		fail("cross_tenant_rows", nil, "%v", err)
	}
	txA, _, err := h.env.runDirectTx(t, "", sc.Tenant, sc.AllSteps(), nil, "", true)
	if err != nil {
		fail("direct_error", nil, "%v", err)
		return out
	}
	defer func() { _ = txA.Close() }()
	for _, d := range directKeyspaceMismatches(t, h.cluster, txARes, txA) {
		fail("keyspace", nil, "%s", d)
	}
	for _, probe := range rangegen.SynthesizeProbes(h.cluster, h.s0, sc, txARes) {
		if cov != nil {
			cov.roles[probe.Role]++
			cov.mutations[probe.Mutation.Kind]++
			cov.totals["cross_tenant_probes"]++
		}
		txBWrites, err := h.s0.Clone().ApplyMutation(probe.Mutation)
		if err != nil {
			fail("probe_error", &probe, "invalid probe mutation: %v", err)
			continue
		}
		pred := rangegen.PredictConflict(txARes, txBWrites, probe.Role, rangegen.ExactPhysical, true)
		wantConflict := pred.Verdict == rangegen.MustConflict
		conflict, _, meta, err := h.env.checkDirectConflict(t, txA, probe.Mutation)
		switch {
		case err != nil:
			fail("direct_error", &probe, "%v", err)
			continue
		case conflict != wantConflict:
			fail("cross_tenant_conflict", &probe, "the reads of %q overlap the writes: %v, want %v", stmt.SQL, conflict, wantConflict)
		case conflict && !pred.MatchesMeta(meta):
			fail("cross_tenant_meta", &probe, "the read %v is not in allowed=%v", meta, pred.AllowedMetas)
		}
		h.env.execBatch(t, probe.Mutation.Tenant, probe.Mutation.SQLs...)
		got, err := h.queryRows(stmt)
		if err != nil {
			fail("cross_tenant_error", &probe, "%v", err)
		} else if err := rangegen.VerifySerialSoundness(h.s0, sc.Tenant, sc.AllSteps(), nil, probe.Mutation, got, nil); err != nil {
			fail("soundness", &probe, "%v", err)
		}
		h.resetTenant(probe.Mutation.Tenant)
	}
	return out
}

// queryRows runs the query stmt through the Query RPC with no tenant, and
// returns its rows.
func (h *harness) queryRows(stmt *rangegen.StmtSpec) ([][]rangegen.Value, error) {
	t := h.t
	t.Helper()
	var sk sink
	if err := h.env.p.Query(t.Context(), tenant.Key{}, stmt.SQL, toParamMap(t, stmt), &sk); err != nil {
		return nil, fmt.Errorf("Query %q: %w", stmt.SQL, err)
	}
	out := make([][]rangegen.Value, len(sk.rows))
	for i, r := range sk.rows {
		row := make([]rangegen.Value, len(r))
		for j, v := range r {
			row[j] = fromTypesValue(t, kindOfType(t, sk.cols[j].Type), v)
		}
		out[i] = row
	}
	return out, nil
}
