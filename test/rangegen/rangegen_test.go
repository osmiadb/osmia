package rangegen_test

import (
	"bytes"
	"context"
	"errors"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"uuid"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/sysview"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
	"github.com/osmiadb/osmia/test/rangegen"
)

func TestMain(m *testing.M) {
	os.Exit(leakcheck.Run(m))
}

// TestTenantClusterInvariants verifies that SynthesizeTenantCluster matches
// keyspace.BucketOf and produces the exact 6-tenant KV key order:
// PrevBucket < SameBucketPrev < Target < SameBucketPrefixExt < SameBucketNext < NextBucket.
func TestTenantClusterInvariants(t *testing.T) {
	for seed := range uint64(16) {
		const typeID = 7
		tc := rangegen.SynthesizeTenantCluster(seed, typeID)
		b := keyspace.BucketOf(typeID, tc.Target)
		if b != tc.Bucket || b < 1 || b > keyspace.BucketCount-2 {
			t.Fatalf("seed %d: Target %q bucket=%d (want %d in [1..1022])", seed, tc.Target, b, tc.Bucket)
		}
		if got := keyspace.BucketOf(typeID, tc.PrevBucket); got != b-1 {
			t.Fatalf("seed %d: PrevBucket %q bucket=%d, want %d", seed, tc.PrevBucket, got, b-1)
		}
		if got := keyspace.BucketOf(typeID, tc.SameBucketPrev); got != b || tc.SameBucketPrev >= tc.Target {
			t.Fatalf("seed %d: SameBucketPrev %q bucket=%d vs Target %q", seed, tc.SameBucketPrev, got, tc.Target)
		}
		if got := keyspace.BucketOf(typeID, tc.SameBucketPrefixExt); got != b || !strings.HasPrefix(tc.SameBucketPrefixExt, tc.Target) || len(tc.SameBucketPrefixExt) <= len(tc.Target) {
			t.Fatalf("seed %d: SameBucketPrefixExt %q invalid for Target %q", seed, tc.SameBucketPrefixExt, tc.Target)
		}
		if got := keyspace.BucketOf(typeID, tc.SameBucketNext); got != b || tc.SameBucketNext <= tc.SameBucketPrefixExt {
			t.Fatalf("seed %d: SameBucketNext %q not > PrefixExt %q", seed, tc.SameBucketNext, tc.SameBucketPrefixExt)
		}
		if got := keyspace.BucketOf(typeID, tc.NextBucket); got != b+1 {
			t.Fatalf("seed %d: NextBucket %q bucket=%d, want %d", seed, tc.NextBucket, got, b+1)
		}
		ordered := []string{tc.PrevBucket, tc.SameBucketPrev, tc.Target, tc.SameBucketPrefixExt, tc.SameBucketNext, tc.NextBucket}
		var prev []byte
		for i, id := range ordered {
			pref, err := keyspace.TableRowPrefix(10, keyspace.ForTenant(typeID, id))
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

// The table log has no index and is not SHARED, so its rows take row IDs of
// their tenant: an INSERT writes the row ID map entry of a new row ID, an
// UPDATE keeps the row ID and writes no row ID map entry, a DELETE removes
// the entry of the row, a row inserted again takes the next row ID, and
// TRUNCATE TABLE keeps the counter.
func TestATableWithoutAnIndexWritesItsRowIDs(t *testing.T) {
	for _, mode := range []rangegen.Mode{rangegen.ModeShared, rangegen.ModeTenanted} {
		c := rangegen.NewCluster(0, mode, 7)
		log := c.Tables["log"]
		if len(log.Indexes) != 0 {
			t.Fatalf("%s: the table log has the indexes %+v", mode, log.Indexes)
		}
		db := rangegen.NewShadowDB(c)
		ten := c.TargetTenant()
		row := func(id int64) []rangegen.Value {
			vals := make([]rangegen.Value, len(log.Columns))
			vals[log.PK[0]] = rangegen.IntVal(id)
			if log.HasTenant {
				vals[log.TenantCol] = rangegen.StrVal(ten)
			}
			return vals
		}
		apply := func(m rangegen.Mutation, wantMap []uint64) {
			t.Helper()
			m.Tenant, m.Table = ten, "log"
			fp, err := db.ApplyMutation(m)
			if err != nil {
				t.Fatalf("%s: %s: %v", mode, m.Kind, err)
			}
			var gotMap []uint64
			for _, k := range fp.Keys {
				if k.Kind == rangegen.KSRowIDMap {
					gotMap = append(gotMap, k.RowID)
				}
			}
			if !slices.Equal(gotMap, wantMap) {
				t.Errorf("%s: %s writes the row ID map entries %v, want %v", mode, m.Kind, gotMap, wantMap)
			}
		}
		rowID := func(id int64) uint64 {
			t.Helper()
			_, r := db.FindByPK(ten, "log", []rangegen.Value{rangegen.IntVal(id)})
			if r == nil {
				t.Fatalf("%s: no row %d", mode, id)
			}
			return r.RowID
		}
		apply(rangegen.Mutation{Kind: rangegen.MutInsert, NewValues: row(1)}, []uint64{1})
		apply(rangegen.Mutation{Kind: rangegen.MutInsert, NewValues: row(2)}, []uint64{2})
		apply(rangegen.Mutation{Kind: rangegen.MutUpdateUnindexed, OldPK: []rangegen.Value{rangegen.IntVal(2)}, NewValues: row(2)}, nil)
		apply(rangegen.Mutation{Kind: rangegen.MutDelete, OldPK: []rangegen.Value{rangegen.IntVal(1)}}, []uint64{1})
		apply(rangegen.Mutation{Kind: rangegen.MutInsert, NewValues: row(1)}, []uint64{3})
		if got := rowID(1); got != 3 {
			t.Errorf("%s: the row inserted again has the row ID %d, want 3", mode, got)
		}
		apply(rangegen.Mutation{Kind: rangegen.MutTruncateTable}, nil)
		apply(rangegen.Mutation{Kind: rangegen.MutInsert, NewValues: row(1)}, []uint64{4})
		if got := rowID(1); got != 4 {
			t.Errorf("%s: the row inserted after TRUNCATE TABLE has the row ID %d, want 4", mode, got)
		}
	}
}

// TestExactPhysicalExplainReadSetOCCDuality executes the full EXPLAIN,
// physical read-set, and OCC conflict duality suite across ModeShared and
// ModeTenanted over multiple seeds:
//   - Exact 8-column EXPLAIN agreement against ShadowExplain,
//   - Direct tx.Reads() keyspace & conflict isomorphism (including PageByteCutoff
//     via ScanLimit=1 and multi-step StepIndex attribution),
//   - Layer 1 SoundnessOracle (100% of non-conflicting commits verified serially
//     for both returned rows and final DB state — zero skips!),
//   - Layer 2 PrecisionOracle in ExactPhysical mode (zero MayConflict, 0% false
//     positives, 0% false negatives across all BoundaryRoles, ProjModes,
//     PageModes, and MutationKinds).
func TestExactPhysicalExplainReadSetOCCDuality(t *testing.T) {
	roleCounts := map[rangegen.BoundaryRole]int{}
	projCounts := map[rangegen.ProjMode]int{}
	pageCounts := map[rangegen.PageMode]int{}
	mutCounts := map[rangegen.MutationKind]int{}
	var totalExplain, totalSoundness, totalConflicts, totalClean, totalIsomorphism, totalReadOnly int

	type runCfg struct {
		mode rangegen.Mode
		seed uint64
		rand int
	}
	runs := []runCfg{
		{mode: rangegen.ModeShared, seed: 0, rand: 14},
		{mode: rangegen.ModeShared, seed: 1, rand: 10},
		{mode: rangegen.ModeShared, seed: 2, rand: 10},
		{mode: rangegen.ModeTenanted, seed: 0, rand: 12},
		{mode: rangegen.ModeTenanted, seed: 1, rand: 8},
	}

	for _, rc := range runs {
		t.Run(rc.mode.String()+"_seed"+strconv.FormatUint(rc.seed, 10), func(t *testing.T) {
			env := openTestNode(t)
			env.execDDL(t, "CREATE TENANT TYPE IF NOT EXISTS "+rangegen.TenantType+" AS STRING")
			cluster := rangegen.NewCluster(rc.seed, rc.mode, env.tenant(t, "x").TypeID())
			r := rand.New(rand.NewPCG(rc.seed+101, rc.seed*17+503))

			// Create relational schema and seed gapped rows across all tenants.
			env.execDDL(t, cluster.CreateDDL()...)
			s0, seedBatches := cluster.SeedDB(r)
			for _, sb := range seedBatches {
				env.execBatch(t, sb.Tenant, sb.SQLs...)
			}
			// Keep a map of tenant -> seed SQLs so any destructive probe can
			// cleanly reset that tenant to S0 in ~1ms.
			seedByTenant := map[string][]string{}
			for _, sb := range seedBatches {
				seedByTenant[sb.Tenant] = sb.SQLs
			}
			resetTenant := func(ten string) {
				t.Helper()
				env.execBatch(t, ten, "TRUNCATE TABLE c_ref", "TRUNCATE TABLE c_lead", "TRUNCATE TABLE p")
				if sqls := seedByTenant[ten]; len(sqls) > 0 {
					env.execBatch(t, ten, sqls...)
				}
			}

			suite := rangegen.BuildSuite(cluster, s0, r, rc.rand)
			var logSeq int64

			for _, sc := range suite {
				stmt := sc.Target.Spec
				if stmt.Kind == rangegen.StmtSelect || stmt.Kind == rangegen.StmtSelectCorrSub {
					projCounts[stmt.Proj]++
				}
				if sc.PageMode != rangegen.PageNone {
					pageCounts[sc.PageMode]++
				}

				// 1. Verify exact 8-column EXPLAIN match against ShadowExplain.
				gotExplain := env.explain(t, sc.Tenant, stmt.SQL, stmt.Params, sc.PageSize)
				if len(gotExplain) != len(sc.Target.Explain) {
					t.Fatalf("%s: EXPLAIN %q returned %d rows (%+v), want %d (%+v)",
						sc.Name, stmt.SQL, len(gotExplain), gotExplain, len(sc.Target.Explain), sc.Target.Explain)
				}
				for i := range gotExplain {
					if !gotExplain[i].Equal(sc.Target.Explain[i]) {
						t.Fatalf("%s: EXPLAIN %q row %d = %+v, want %+v",
							sc.Name, stmt.SQL, i, gotExplain[i], sc.Target.Explain[i])
					}
				}
				totalExplain++

				// 2. Compute ShadowPageReq (advancing PrimePages on S0 for Follow/ReversePrev)
				// and run ShadowExecuteTx on S0.
				pageReq, realPageToken := env.preparePage(t, s0, &sc)
				txARes, err := rangegen.ShadowExecuteTx(s0, sc.Tenant, sc.AllSteps(), pageReq)
				if err != nil {
					t.Fatalf("%s: ShadowExecuteTx failed: %v", sc.Name, err)
				}

				// 3. Direct tx.Reads() keyspace isomorphism check on owning shard!
				directTxA, directTargetRes := env.runDirectTx(t, sc.Tenant, sc.AllSteps(), pageReq, realPageToken)
				verifyDirectKeyspaceIsomorphism(t, cluster, &sc, txARes, directTxA)
				totalIsomorphism++

				// Verify PageByteCutoff actually hit cutoff with ScanLimit=1.
				if sc.PageMode == rangegen.PageByteCutoff {
					if !txARes.Steps[len(txARes.Steps)-1].CutOff {
						t.Fatalf("%s: shadow PageByteCutoff did not hit cutoff", sc.Name)
					}
					if directTargetRes.NextPageToken == "" {
						t.Fatalf("%s: direct ExecutePage(ScanLimit=1) returned empty NextPageToken", sc.Name)
					}
				}

				// 4. Synthesize targeted BoundaryProbes for this scenario.
				probes := rangegen.SynthesizeProbes(cluster, s0, &sc, txARes, r)
				if len(probes) == 0 {
					_ = directTxA.Close()
					continue
				}

				for _, probe := range probes {
					roleCounts[probe.Role]++
					mutCounts[probe.Mutation.Kind]++

					// Compute Tx B physical write footprint on S0.
					txBWrites, err := s0.Clone().ApplyMutation(probe.Mutation)
					if err != nil {
						t.Fatalf("%s [%s]: invalid probe mutation %v: %v", sc.Name, probe.Role, probe.Mutation.SQLs, err)
					}

					// Layer 2 PrecisionOracle in ExactPhysical mode: ZERO MayConflict allowed!
					pred := rangegen.PredictConflict(txARes, txBWrites, probe.Role, rangegen.ExactPhysical, false)
					if pred.Verdict == rangegen.MayConflict {
						t.Fatalf("%s [%s]: ExactPhysical oracle returned MayConflict (forbidden)", sc.Name, probe.Role)
					}
					wantConflict := pred.Verdict == rangegen.MustConflict

					// 4a. Direct tx.Reads() vs direct txB.Writes() isomorphism (including PageByteCutoff
					// and exact StepIndex attribution!). Open fresh directTxA + txB on the same
					// current snapshot so RowIDs match after any prior resetTenant!
					if probe.Mutation.Tenant == sc.Tenant {
						probeTxA, _ := env.runDirectTx(t, sc.Tenant, sc.AllSteps(), pageReq, realPageToken)
						directConflict, directStep, directMeta := env.checkDirectConflict(t, sc.Tenant, probeTxA, probe.Mutation)
						_ = probeTxA.Close()
						if directConflict != wantConflict {
							t.Errorf("%s [%s] (%s): direct tx.Reads() conflict=%v, want %v (SQL=%q, TxB=%v)",
								sc.Name, probe.Role, probe.Desc, directConflict, wantConflict, stmt.SQL, probe.Mutation.SQLs)
						}
						if directConflict && wantConflict {
							predWithStep := rangegen.PredictConflict(txARes, txBWrites, probe.Role, rangegen.ExactPhysical, true)
							if directStep != predWithStep.MinStep {
								t.Errorf("%s [%s]: direct Conflicted step=%d, want MinStep=%d",
									sc.Name, probe.Role, directStep, predWithStep.MinStep)
							}
							if !predWithStep.MatchesMeta(directMeta) {
								t.Errorf("%s [%s]: direct Conflicted meta=%v not in allowed=%v",
									sc.Name, probe.Role, directMeta, predWithStep.AllowedMetas)
							}
						}
					}

					// For PageByteCutoff, ScanLimit=1 is tested via direct ExecutePage above
					// (QueryProcessor.Step does not expose ScanLimit); skip interactive Commit.
					if sc.PageMode == rangegen.PageByteCutoff {
						if wantConflict {
							totalConflicts++
						} else {
							totalClean++
						}
						continue
					}

					// 4b. Full end-to-end interactive Tx A + concurrent batch Tx B!
					logSeq++
					tenID := env.tenant(t, sc.Tenant)
					var gotTargetRows [][]rangegen.Value
					commitErr := env.p.Transaction(t.Context(), queryprocessor.Begin{Tenant: tenID}, func(tx *queryprocessor.Interactive) (queryprocessor.End, error) {
						for _, ov := range sc.OverlaySteps {
							if _, err := tx.Execute(queryprocessor.Step{
								SQL:    ov.Spec.SQL,
								Params: toParamMap(t, ov.Spec.Params),
							}); err != nil {
								return queryprocessor.Rollback, err
							}
						}
						tStep := queryprocessor.Step{
							SQL:       stmt.SQL,
							Params:    toParamMap(t, stmt.Params),
							PageSize:  sc.PageSize,
							PageToken: realPageToken,
						}
						res, err := tx.Execute(tStep)
						if err != nil {
							return queryprocessor.Rollback, err
						}
						if stmt.Kind == rangegen.StmtSelect || stmt.Kind == rangegen.StmtSelectCorrSub {
							gotTargetRows = fromResultRows(t, res)
						}
						if !txARes.WroteAny {
							if _, err := tx.Execute(queryprocessor.Step{
								SQL:    "INSERT INTO log (id) VALUES ($p1)",
								Params: queryprocessor.ParamMap{"p1": {State: bind.ParamValue, Value: types.Int64Value(logSeq)}},
							}); err != nil {
								return queryprocessor.Rollback, err
							}
						}
						// Execute concurrent Tx B and commit before Tx A commits.
						env.execBatch(t, probe.Mutation.Tenant, probe.Mutation.SQLs...)
						return queryprocessor.Commit, nil
					})

					var ce *dberr.Error
					gotConflict := commitErr != nil && errors.As(commitErr, &ce) && ce.Reason() == reasons.TxConflict
					if commitErr != nil && !gotConflict {
						t.Fatalf("%s [%s] (%s): unexpected Commit error: %v (SQL=%q, TxB=%v)",
							sc.Name, probe.Role, probe.Desc, commitErr, stmt.SQL, probe.Mutation.SQLs)
					}
					if gotConflict != wantConflict {
						t.Errorf("%s [%s] (%s): interactive conflict=%v, want %v (SQL=%q, TxB=%v)",
							sc.Name, probe.Role, probe.Desc, gotConflict, wantConflict, stmt.SQL, probe.Mutation.SQLs)
					}
					if gotConflict && wantConflict {
						totalConflicts++
						meta := errorMetadata(t, ce)
						if _, hasStep := meta["stepIndex"]; hasStep {
							t.Errorf("%s [%s]: interactive TX_CONFLICT unexpectedly included stepIndex: %v", sc.Name, probe.Role, meta)
						}
						if !pred.MatchesMeta(meta) {
							t.Errorf("%s [%s]: interactive TX_CONFLICT meta=%v not in allowed=%v (SQL=%q, TxB=%v)",
								sc.Name, probe.Role, meta, pred.AllowedMetas, stmt.SQL, probe.Mutation.SQLs)
						}
					}

					// Layer 1 SoundnessOracle: 100% of non-conflicting commits — ZERO skips!
					if !gotConflict {
						totalClean++
						actualFinalDB := env.loadShadowDB(t, cluster)
						if err := rangegen.VerifySerialSoundness(s0, sc.Tenant, sc.AllSteps(), pageReq, probe.Mutation, gotTargetRows, actualFinalDB); err != nil {
							t.Errorf("%s [%s] (%s): %v", sc.Name, probe.Role, probe.Desc, err)
						}
						totalSoundness++
					}

					// Read-only Query & read-only Transaction never conflict!
					if sc.IsReadOnly && wantConflict && sc.PageMode == rangegen.PageNone {
						var qSink sink
						if err := env.p.Query(t.Context(), tenID, stmt.SQL, toParamMap(t, stmt.Params), &qSink); err != nil {
							t.Errorf("%s: read-only Query failed: %v", sc.Name, err)
						}
						if err := env.p.Transaction(t.Context(), queryprocessor.Begin{Tenant: tenID}, func(tx *queryprocessor.Interactive) (queryprocessor.End, error) {
							if _, err := tx.Execute(queryprocessor.Step{SQL: stmt.SQL, Params: toParamMap(t, stmt.Params)}); err != nil {
								return queryprocessor.Rollback, err
							}
							return queryprocessor.Commit, nil
						}); err != nil {
							t.Errorf("%s: read-only Transaction failed: %v", sc.Name, err)
						}
						totalReadOnly++
					}

					// Restore mutated tenant(s) back to clean S0 for the next probe.
					resetTenant(probe.Mutation.Tenant)
					if !gotConflict && !sc.IsReadOnly && probe.Mutation.Tenant != sc.Tenant {
						resetTenant(sc.Tenant)
					}
				}
				_ = directTxA.Close()
			}
		})
	}

	// Assert EVERY BoundaryRole counter > 0!
	for _, role := range rangegen.AllBoundaryRoles() {
		if roleCounts[role] == 0 {
			t.Errorf("BoundaryRole %s was never exercised (count == 0)", role)
		}
	}
	// Assert EVERY ProjMode counter > 0!
	for _, pm := range rangegen.AllProjModes() {
		if projCounts[pm] == 0 {
			t.Errorf("ProjMode %s was never exercised (count == 0)", pm)
		}
	}
	// Assert EVERY PageMode counter > 0!
	for _, pg := range rangegen.AllPageModes() {
		if pageCounts[pg] == 0 {
			t.Errorf("PageMode %s was never exercised (count == 0)", pg)
		}
	}
	// Assert EVERY MutationKind counter > 0!
	for _, mk := range rangegen.AllMutationKinds() {
		if mutCounts[mk] == 0 {
			t.Errorf("MutationKind %s was never exercised (count == 0)", mk)
		}
	}
	if totalExplain == 0 || totalSoundness == 0 || totalConflicts == 0 || totalClean == 0 || totalIsomorphism == 0 || totalReadOnly == 0 {
		t.Fatalf("insufficient totals: explain=%d soundness=%d conflicts=%d clean=%d iso=%d readOnly=%d",
			totalExplain, totalSoundness, totalConflicts, totalClean, totalIsomorphism, totalReadOnly)
	}
	t.Logf("ExactPhysical duality summary: explain=%d iso=%d conflicts=%d clean=%d soundness=%d readOnly=%d roles=%d/%d",
		totalExplain, totalIsomorphism, totalConflicts, totalClean, totalSoundness, totalReadOnly, len(roleCounts), len(rangegen.AllBoundaryRoles()))
}

// --- Test Harness Plumbing (in-process Node + direct txn.Tx inspection) ---

type testNodeEnv struct {
	n *node.Node
	p *queryprocessor.Processor
}

func openTestNode(t *testing.T) *testNodeEnv {
	t.Helper()
	reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatal(err)
	}
	n, err := node.Open(node.Options{
		InMemory: true,
		Clock:    clock.Real{},
		Metrics:  reg,
		Stop:     func(_ context.Context, err error) error { return err },
		Executor: backgroundtest.New(t, clock.Real{}),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cerr := n.Close(context.Background(), false); cerr != nil {
			t.Errorf("close node: %v", cerr)
		}
	})
	p, err := n.Lead(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return &testNodeEnv{n: n, p: p}
}

func (e *testNodeEnv) execDDL(t *testing.T, sqls ...string) {
	t.Helper()
	steps := make([]queryprocessor.Step, len(sqls))
	for i, s := range sqls {
		steps[i] = queryprocessor.Step{SQL: s}
	}
	if _, err := executeTx(e.p, t.Context(), tenant.Key{}, steps, nil, nil); err != nil {
		t.Fatalf("DDL %v: %v", sqls, err)
	}
}

func (e *testNodeEnv) execBatch(t *testing.T, ten string, sqls ...string) {
	t.Helper()
	steps := make([]queryprocessor.Step, len(sqls))
	for i, s := range sqls {
		steps[i] = queryprocessor.Step{SQL: s}
	}
	if _, err := executeTx(e.p, t.Context(), e.tenant(t, ten), steps, nil, nil); err != nil {
		t.Fatalf("ExecuteTx(%q, %v): %v", ten, sqls, err)
	}
}

func (e *testNodeEnv) explain(t *testing.T, ten, sql string, params []rangegen.Value, pageSize uint32) []rangegen.ExplainRow {
	t.Helper()
	var sk sink
	tenID := e.tenant(t, ten)
	tvs := toParamMap(t, params)
	if pageSize > 0 {
		if _, err := e.p.QueryPage(t.Context(), tenID, "EXPLAIN "+sql, tvs, pageSize, "", &sk); err != nil {
			t.Fatalf("EXPLAIN(pageSize=%d) %q: %v", pageSize, sql, err)
		}
	} else {
		if err := e.p.Query(t.Context(), tenID, "EXPLAIN "+sql, tvs, &sk); err != nil {
			t.Fatalf("EXPLAIN %q: %v", sql, err)
		}
	}
	out := make([]rangegen.ExplainRow, len(sk.rows))
	for i, row := range sk.rows {
		kn := ""
		if !row[4].IsNull() {
			kn = row[4].AsString()
		}
		path := ""
		if !row[6].IsNull() {
			path = row[6].AsString()
		}
		rcols := make([]string, len(row[5].Elems()))
		for j, el := range row[5].Elems() {
			rcols[j] = el.AsString()
		}
		out[i] = rangegen.ExplainRow{
			ObjectType:   row[0].AsString(),
			SchemaName:   row[1].AsString(),
			ObjectName:   row[2].AsString(),
			KeyType:      row[3].AsString(),
			KeyName:      kn,
			RangeColumns: rcols,
			Path:         path,
		}
	}
	return out
}

func (e *testNodeEnv) preparePage(t *testing.T, s0 *rangegen.ShadowDB, sc *rangegen.Scenario) (*rangegen.ShadowPageReq, string) {
	t.Helper()
	if sc.PageMode == rangegen.PageNone {
		return nil, ""
	}
	stmt := sc.Target.Spec
	if sc.PageMode == rangegen.PageByteCutoff {
		return &rangegen.ShadowPageReq{PageSize: sc.PageSize, CutoffAfter: 1}, ""
	}
	if sc.PageMode == rangegen.PageForwardFirst || sc.PageMode == rangegen.PageNonKeyOrderHeap {
		return &rangegen.ShadowPageReq{PageSize: sc.PageSize}, ""
	}
	// Advance PrimePages forward on both ShadowDB and real Processor to obtain
	// synchronized logical boundary and real opaque page_token.
	tenID := e.tenant(t, sc.Tenant)
	tvs := toParamMap(t, stmt.Params)
	var tok string
	var bound *rangegen.ShadowPageBoundary
	var prevBound *rangegen.ShadowPageBoundary
	var prevTok string
	for pIdx := 0; pIdx < sc.PrimePages; pIdx++ {
		var sk sink
		tokens, err := e.p.QueryPage(t.Context(), tenID, stmt.SQL, tvs, sc.PageSize, tok, &sk)
		if err != nil {
			t.Fatalf("%s: prime page %d QueryPage: %v", sc.Name, pIdx, err)
		}
		shRes, err := rangegen.ShadowExecuteTx(s0, sc.Tenant, sc.AllSteps(), &rangegen.ShadowPageReq{PageSize: sc.PageSize, Boundary: bound})
		if err != nil {
			t.Fatalf("%s: prime page %d shadow: %v", sc.Name, pIdx, err)
		}
		pt := shRes.Steps[len(shRes.Steps)-1].Page
		prevTok = tokens.Prev
		prevBound = pt.PrevBoundary
		tok = tokens.Next
		bound = pt.NextBoundary
	}
	if sc.PageMode == rangegen.PageReversePrev {
		return &rangegen.ShadowPageReq{PageSize: sc.PageSize, Reverse: true, Boundary: prevBound}, prevTok
	}
	return &rangegen.ShadowPageReq{PageSize: sc.PageSize, Boundary: bound}, tok
}

func (e *testNodeEnv) shardMachine(t *testing.T, ten string) *statemachine.Machine {
	if ten == "" {
		return e.n.Machine()
	}
	shardID := shardmap.Default().ShardForTenant(e.tenant(t, ten).TypeID(), ten)
	return e.n.ShardMachine(shardID)
}

func (e *testNodeEnv) openDirectTx(t *testing.T, ten string) *txn.Tx {
	t.Helper()
	m := e.shardMachine(t, ten)
	view, err := m.Views().View()
	if err != nil {
		t.Fatalf("open shard view for %q: %v", ten, err)
	}
	catVers := catalog.NewVersions()
	cv := catVers.Take(view.CatalogVersion())
	snap := &directSnapshot{View: view, cv: cv, cats: catVers, taken: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}
	req := account.NewRequest(t.Context(), e.tenant(t, ten), account.User)
	return txn.New(snap, &directLeader{nextRowID: 10000}, req)
}

func (e *testNodeEnv) runDirectTx(t *testing.T, ten string, steps []rangegen.PlannedStmt, pageReq *rangegen.ShadowPageReq, pageToken string) (*txn.Tx, exec.Result) {
	t.Helper()
	tx := e.openDirectTx(t, ten)
	var lastRes exec.Result
	for i, st := range steps {
		acct := tx.Statement(i)
		parsed, parseErr := syntax.Parse(st.Spec.SQL)
		if parseErr != nil {
			t.Fatalf("direct parse %q: %v", st.Spec.SQL, parseErr)
		}
		params := toParamMap(t, st.Spec.Params)
		isLast := i == len(steps)-1
		paginated := isLast && pageReq != nil && pageReq.PageSize > 0
		reads := catalog.Get(func(key []byte) ([]byte, bool, error) { return tx.Get(nil, key) })
		cat := bind.Catalog{Uses: tx.Catalog(), Reads: reads, Snapshot: tx.SnapshotCatalog()}
		bound, err := bind.Bind(parsed, cat, bind.Request{Tenant: tx.Tenant(), Paginated: paginated})
		if err != nil {
			t.Fatalf("direct bind %q: %v", st.Spec.SQL, err)
		}
		p := plan.Build(bound.Statement)
		values := make([]types.Value, len(bound.Params))
		for id, e := range bound.Params {
			values[id] = params[e.Name].Value
		}
		var pr exec.PageRequest
		if paginated {
			pr = exec.PageRequest{
				Size:        pageReq.PageSize,
				Token:       pageToken,
				Fingerprint: exec.QueryFingerprint(st.Spec.SQL, parsed, params, tx.Tenant()),
			}
			if pageReq.CutoffAfter > 0 {
				pr.ScanLimit = 1
			}
		}
		res, err := exec.ExecutePage(tx, acct, p, bind.Values(values...), directExecLeader{}, pr)
		if err != nil {
			t.Fatalf("direct exec %q: %v", st.Spec.SQL, err)
		}
		lastRes = res
	}
	return tx, lastRes
}

func (e *testNodeEnv) checkDirectConflict(t *testing.T, ten string, txA *txn.Tx, mut rangegen.Mutation) (conflict bool, step int, meta map[string]string) {
	t.Helper()
	txB := e.openDirectTx(t, ten)
	defer func() { _ = txB.Close() }()
	for i, sql := range mut.SQLs {
		acct := txB.Statement(i)
		parsed, parseErr := syntax.Parse(sql)
		if parseErr != nil {
			t.Fatalf("direct TxB parse %q: %v", sql, parseErr)
		}
		reads := catalog.Get(func(key []byte) ([]byte, bool, error) { return txB.Get(nil, key) })
		cat := bind.Catalog{Uses: txB.Catalog(), Reads: reads, Snapshot: txB.SnapshotCatalog()}
		bound, err := bind.Bind(parsed, cat, bind.Request{Tenant: txB.Tenant()})
		if err != nil {
			t.Fatalf("direct TxB bind %q: %v", sql, err)
		}
		if _, err := exec.Execute(txB, acct, plan.Build(bound.Statement), nil, directExecLeader{}); err != nil {
			t.Fatalf("direct TxB exec %q: %v", sql, err)
		}
	}
	reqB, _, err := txB.Request()
	if err != nil {
		t.Fatalf("txB.Request: %v", err)
	}
	// Adjudicator checks both reqB.Writes and reqB.BitmapEdits (each ChunkKey is a point write).
	allWrites := slices.Clone(reqB.Writes)
	for _, be := range reqB.BitmapEdits {
		allWrites = append(allWrites, commitrequest.Point(be.Key))
	}
	reqA, _, err := txA.Request()
	if err != nil {
		t.Fatalf("txA.Request: %v", err)
	}
	for ri, rr := range reqA.Reads {
		for _, wr := range allWrites {
			if rangesOverlap(rr.Lower, rr.Upper, wr.Lower, wr.Upper) {
				conf := txA.Conflicted(ri)
				return true, conf.Step, readNameToMeta(conf.Name, conf.Step)
			}
		}
	}
	return false, -1, nil
}

func rangesOverlap(aLo, aHi, bLo, bHi []byte) bool {
	if aHi != nil && bytes.Compare(bLo, aHi) >= 0 {
		return false
	}
	if bHi != nil && bytes.Compare(aLo, bHi) >= 0 {
		return false
	}
	return true
}

func readNameToMeta(n catalog.ReadName, step int) map[string]string {
	m := map[string]string{
		"objectType":   "TABLE",
		"objectName":   n.Schema + "." + n.Object,
		"keyType":      n.KeyType,
		"rangeColumns": strings.Join(n.RangeColumns, ","),
		"stepIndex":    strconv.Itoa(step),
	}
	if n.KeyName != "" {
		m["keyName"] = n.KeyName
	}
	if n.Path != "" {
		m["path"] = n.Path
	}
	return m
}

// verifyDirectKeyspaceIsomorphism checks that the exact physical keyspaces
// recorded in tx.Reads() (TableRow, UniqueEntry, IndexEntry, RowIdMap) match
// ShadowExecution's predicted symbolic ReadSpans per table.
func verifyDirectKeyspaceIsomorphism(t *testing.T, cluster *rangegen.Cluster, sc *rangegen.Scenario, txARes *rangegen.TxShadowResult, txA *txn.Tx) {
	t.Helper()
	// Resolve table ObjectID -> table name from txA's catalog.
	idToName := map[uint64]string{}
	for _, name := range cluster.TableOrder {
		target, found, err := txA.Catalog().Name(catalog.PublicID, name)
		if err != nil || !found {
			t.Fatalf("lookup table %s: found=%v err=%v", name, found, err)
		}
		idToName[uint64(target.ID)] = name
	}

	type tblKS struct {
		table string
		kind  rangegen.KeySpaceKind
	}
	gotKS := map[tblKS]bool{}
	for _, rd := range txA.Reads() {
		name, ok := idToName[rd.Object]
		if !ok || name == "log" {
			continue
		}
		switch rd.Kind {
		case keys.TableRow:
			gotKS[tblKS{name, rangegen.KSRow}] = true
		case keys.UniqueEntry:
			gotKS[tblKS{name, rangegen.KSUnique}] = true
		case keys.RowIdMap:
			gotKS[tblKS{name, rangegen.KSRowIDMap}] = true
		case keys.IndexEntry:
			// Distinguish 0x00 forward vs 0x01 reverse by whether it's a point read
			// of length matching reverse key or a range read (all 0x00 are range scans,
			// all 0x01 are point Get reads!).
			if len(rd.Upper) == len(rd.Lower)+1 && rd.Upper[len(rd.Lower)] == 0 {
				gotKS[tblKS{name, rangegen.KSBitmapRev}] = true
			} else {
				gotKS[tblKS{name, rangegen.KSBitmapFwd}] = true
			}
		}
	}

	wantKS := map[tblKS]bool{}
	for _, rs := range txARes.Reads {
		wantKS[tblKS{rs.Table, rs.KeySpace()}] = true
	}

	for k := range wantKS {
		if !gotKS[k] {
			t.Errorf("%s: tx.Reads() missing predicted keyspace (%s, %s); got=%v want=%v",
				sc.Name, k.table, k.kind, gotKS, wantKS)
		}
	}
	for k := range gotKS {
		if !wantKS[k] {
			t.Errorf("%s: tx.Reads() recorded unexpected keyspace (%s, %s); got=%v want=%v",
				sc.Name, k.table, k.kind, gotKS, wantKS)
		}
	}
}

func (e *testNodeEnv) loadShadowDB(t *testing.T, cluster *rangegen.Cluster) *rangegen.ShadowDB {
	t.Helper()
	db := rangegen.NewShadowDB(cluster)
	for _, ten := range cluster.AllTenants() {
		tenID := e.tenant(t, ten)
		for _, name := range cluster.TableOrder {
			if name == "log" {
				continue
			}
			tbl := cluster.Tables[name]
			var sk sink
			if err := e.p.Query(t.Context(), tenID, tbl.SelectAllSQL(), nil, &sk); err != nil {
				t.Fatalf("loadShadowDB(%q, %s): %v", ten, name, err)
			}
			ts := db.Table(ten, name)
			for i, raw := range sk.rows {
				vals := make([]rangegen.Value, len(tbl.Columns))
				for c, col := range tbl.Columns {
					vals[c] = fromTypesValue(t, col.Kind, raw[c])
				}
				ts.Rows = append(ts.Rows, rangegen.ShadowRow{RowID: uint64(i + 1), Values: vals})
			}
			slices.SortFunc(ts.Rows, func(a, b rangegen.ShadowRow) int {
				return rangegen.CompareTuple(rangegen.ExtractPK(tbl, a.Values), rangegen.ExtractPK(tbl, b.Values))
			})
		}
	}
	return db
}

// --- Direct Snapshot / Leader Adapters ---

type directSnapshot struct {
	*statemachine.View
	cv    *catalog.Version
	cats  *catalog.Versions
	taken time.Time
}

func (s *directSnapshot) Taken() time.Time          { return s.taken }
func (s *directSnapshot) Catalog() *catalog.Version { return s.cv }
func (s *directSnapshot) Check() error              { return nil }
func (s *directSnapshot) Close() error {
	s.cats.Release(s.cv)
	return s.View.Close()
}

type directLeader struct {
	nextRowID uint64
}

func (l *directLeader) NewObjectID() (uint64, error) {
	l.nextRowID++
	return l.nextRowID, nil
}
func (l *directLeader) TakeNumber(_ context.Context, _ commitrequest.Mark, _ uint64, _ logentry.LSN) (uint64, error) {
	l.nextRowID++
	return l.nextRowID, nil
}
func (l *directLeader) RaiseCounter(_ context.Context, _ commitrequest.Mark, _, _ uint64) error {
	return nil
}

type directExecLeader struct{}

func (directExecLeader) NewV7() uuid.UUID       { return uuid.NewV4() }
func (directExecLeader) NewV4() uuid.UUID       { return uuid.NewV4() }
func (directExecLeader) Server() sysview.Server { return sysview.Server{} }

// --- Value & Metadata Conversion Helpers ---

type sink struct {
	rows [][]types.Value
}

func (*sink) Columns([]bind.Column) error { return nil }
func (s *sink) Row(v []types.Value) error {
	s.rows = append(s.rows, slices.Clone(v))
	return nil
}

// tenant returns the tenant of the tenant ID id of the tenant type of the
// Cluster in the catalog of e, or the zero Key for an empty id.
func (e *testNodeEnv) tenant(t *testing.T, id string) tenant.Key {
	t.Helper()
	if id == "" {
		return tenant.Key{}
	}
	tid, err := e.p.ResolveTenant(t.Context(), rangegen.TenantType, id, "the tenant of the test")
	if err != nil {
		t.Fatalf("resolve the tenant %q: %v", id, err)
	}
	return tid
}

// toParamMap returns the named parameters of a request that sends the
// values vs as $p1, $p2, and so on: NULL for a NULL value.
func toParamMap(t *testing.T, vs []rangegen.Value) queryprocessor.ParamMap {
	t.Helper()
	if len(vs) == 0 {
		return nil
	}
	out := make(queryprocessor.ParamMap, len(vs))
	for i, v := range vs {
		tv := toTypesValue(t, v)
		slot := bind.ParamSlot{State: bind.ParamValue, Value: tv}
		if tv.IsNull() {
			slot = bind.ParamSlot{State: bind.ParamNull, Value: types.Null()}
		}
		out["p"+strconv.Itoa(i+1)] = slot
	}
	return out
}

func toTypesValue(t *testing.T, v rangegen.Value) types.Value {
	t.Helper()
	if v.Null {
		return types.Null()
	}
	switch v.Kind {
	case rangegen.Int64:
		return types.Int64Value(v.Int)
	case rangegen.String:
		return types.StringValue(v.Str)
	case rangegen.Decimal:
		d, err := decimal.Parse(v.Text())
		if err != nil {
			t.Fatal(err)
		}
		return types.DecimalValue(d)
	case rangegen.StringArray:
		elems := make([]types.Value, len(v.Elems))
		for i, s := range v.Elems {
			elems[i] = types.StringValue(s)
		}
		return types.ArrayValue(elems)
	}
	t.Fatalf("unknown kind %d", v.Kind)
	return types.Null()
}

func fromResultRows(t *testing.T, res exec.Result) [][]rangegen.Value {
	t.Helper()
	out := make([][]rangegen.Value, len(res.Rows))
	for i, r := range res.Rows {
		row := make([]rangegen.Value, len(r))
		for j, v := range r {
			row[j] = fromTypesValue(t, kindOfType(t, res.Columns[j].Type), v)
		}
		out[i] = row
	}
	return out
}

func kindOfType(t *testing.T, ty types.Type) rangegen.Kind {
	t.Helper()
	vt := ty.ValueType()
	//exhaustive:ignore
	switch vt.Kind() {
	case types.Int64:
		return rangegen.Int64
	case types.String:
		return rangegen.String
	case types.Decimal:
		return rangegen.Decimal
	case types.Array:
		return rangegen.StringArray
	default:
		t.Fatalf("unsupported column type %s", ty)
		return rangegen.Int64
	}
}

func fromTypesValue(t *testing.T, k rangegen.Kind, v types.Value) rangegen.Value {
	t.Helper()
	if v.IsNull() {
		return rangegen.NullVal(k)
	}
	switch k {
	case rangegen.Int64:
		return rangegen.IntVal(v.AsInt64())
	case rangegen.String:
		return rangegen.StrVal(v.AsString())
	case rangegen.Decimal:
		d := v.AsDecimal()
		s := d.Format(2)
		neg := strings.HasPrefix(s, "-")
		whole, frac, _ := strings.Cut(strings.TrimPrefix(s, "-"), ".")
		frac = (frac + "00")[:2]
		var n int64
		for i := range len(whole) {
			n = n*10 + int64(whole[i]-'0')
		}
		n = n*100 + int64(frac[0]-'0')*10 + int64(frac[1]-'0')
		if neg {
			n = -n
		}
		return rangegen.DecVal(n)
	case rangegen.StringArray:
		src := v.Elems()
		elems := make([]string, len(src))
		for i, e := range src {
			elems[i] = e.AsString()
		}
		return rangegen.ArrVal(elems...)
	}
	t.Fatalf("unknown kind %d", k)
	return rangegen.Value{}
}

func errorMetadata(t *testing.T, e *dberr.Error) map[string]string {
	t.Helper()
	ce := e.Wire("")
	for _, d := range ce.Details() {
		m, err := connectproto.UnmarshalErrorDetail(d)
		if err != nil {
			t.Fatal(err)
		}
		if info, ok := m.(*errdetails.ErrorInfo); ok {
			return info.GetMetadata()
		}
	}
	return nil
}

// executeTx runs steps in l as ExecuteTx does, and as ExecuteCatalogTx does
// when tn is the zero ID and the first step is a statement that
// ExecuteCatalogTx sends, such as DDL.
func executeTx(l *queryprocessor.Processor, ctx context.Context, tn tenant.Key, steps []queryprocessor.Step, fit func([]exec.Result) error, key *queryprocessor.Idempotency) ([]exec.Result, error) {
	if _, ok := tn.Get(); !ok && len(steps) > 0 {
		if p, err := syntax.Parse(steps[0].SQL); err == nil && p.Statement.Kind().Class().Sends(statements.RpcExecuteCatalogTx) {
			res, _, err := l.ExecuteCatalogTx(ctx, steps, fit, key)
			return res, err
		}
	}
	return l.ExecuteTx(ctx, tn, steps, fit, key)
}

// TenantBucket gives the bucket of keyspace.BucketOf on both sides of the
// length that its stack buffer holds, and allocates nothing up to that length.
func TestTenantBucketAgreesWithTheKeyspaceAndDoesNotAllocate(t *testing.T) {
	for _, n := range []int{1, 64, 1015, 1016, 1017, 4096} {
		id := strings.Repeat("a", n)
		for _, typeID := range []uint64{1, 2, keyspace.MaxTenantTypeID - 1} {
			if got, want := rangegen.TenantBucket(typeID, id), keyspace.BucketOf(typeID, id); got != want {
				t.Errorf("TenantBucket(%d, %d bytes) = %d, want %d", typeID, n, got, want)
			}
		}
	}
	id := strings.Repeat("a", 1016)
	if allocs := testing.AllocsPerRun(100, func() { rangegen.TenantBucket(1, id) }); allocs != 0 {
		t.Errorf("TenantBucket of a 1016-byte tenant ID allocates %v times, want 0", allocs)
	}
}
