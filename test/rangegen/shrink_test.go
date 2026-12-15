package rangegen_test

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/choice"
	"github.com/osmiadb/osmia/test/rangegen"
)

// A defect that leaves the reads of the NULL entries of an index out of the
// read set of a statement shows as a probe whose conflict the read set
// misses. From the largest of the runs of the first seeds that show it, the
// shrinker of the choices finds the smallest statement and probe: count(*)
// with one IS NOT DISTINCT FROM NULL on the first indexed column of p, and an
// update of that column of the row where it is NULL.
func TestShrinkingAnInjectedDualityFailureGivesTheSmallestCounterexample(t *testing.T) {
	cluster := rangegen.NewCluster(0, rangegen.ModeShared, 1)
	s0, _ := cluster.SeedDB()
	// The variant 1 of FeatureNotDistinct compares with NULL, and not under
	// NOT.
	const variant = 1
	var failing rangegen.BoundaryProbe
	fails := func(src *choice.Source) bool {
		sc := rangegen.GenerateScenario(cluster, rangegen.FeatureNotDistinct, variant, src, "injected")
		res, err := rangegen.ShadowExecuteTx(s0, sc.Tenant, sc.AllSteps(), nil)
		if err != nil {
			t.Fatalf("%s: %v", sc.Describe(), err)
		}
		faulty := *res
		faulty.Reads = slices.DeleteFunc(slices.Clone(res.Reads), func(r rangegen.ReadSpan) bool {
			return r.Kind == rangegen.SpanBitmapFwdValue && r.FwdVal.Null
		})
		for _, probe := range rangegen.SynthesizeProbes(cluster, s0, &sc, res) {
			writes, err := s0.Clone().ApplyMutation(probe.Mutation)
			if err != nil {
				t.Fatalf("%s [%s]: %v", sc.Describe(), probe.Role, err)
			}
			want := rangegen.PredictConflict(res, writes, probe.Role, rangegen.ExactPhysical, false)
			got := rangegen.PredictConflict(&faulty, writes, probe.Role, rangegen.ExactPhysical, false)
			if got.Verdict != want.Verdict {
				failing = probe
				return true
			}
		}
		return false
	}

	var input []byte
	found := 0
	for seed := range uint64(64) {
		src := choice.FromSeed(seed)
		if fails(src) {
			found++
			if enc := src.Encode(); len(enc) > len(input) {
				input = enc
			}
		}
	}
	if found < 2 {
		t.Fatalf("%d of the first 64 seeds show the injected defect, want at least 2", found)
	}
	res := choice.Shrink(input, 2000, fails)
	if !res.Failed {
		t.Fatalf("the failing run %x does not fail again", input)
	}
	if len(res.Input) >= len(input) {
		t.Errorf("Shrink kept %d bytes of choices of %d", len(res.Input), len(input))
	}
	sc := rangegen.GenerateScenario(cluster, rangegen.FeatureNotDistinct, variant, choice.FromBytes(res.Input), "injected")
	if !fails(choice.FromBytes(res.Input)) {
		t.Fatalf("the smallest run %x does not fail", res.Input)
	}
	const wantSQL = "SELECT count(*) FROM p WHERE x IS NOT DISTINCT FROM NULL"
	if got := sc.Target.Spec.SQL; got != wantSQL || len(sc.Target.Spec.Params) != 0 {
		t.Errorf("the smallest statement is %s, want %q", sc.Describe(), wantSQL)
	}
	p := cluster.Tables["p"]
	m := failing.Mutation
	x := p.ColPos("x")
	if len(m.SQLs) != 1 || m.Table != "p" || len(m.OldPK) != 1 || m.Kind != rangegen.MutUpdateIndexedCol {
		t.Fatalf("the smallest probe is %s %v, want an update of a row of p", failing.Role, m.SQLs)
	}
	_, row := s0.FindByPK(sc.Tenant, "p", m.OldPK)
	if row == nil || !row.Values[x].Null || m.NewValues[x].Null {
		t.Errorf("the smallest probe %v does not move the row where x is NULL out of NULL", m.SQLs)
	}
	t.Logf("shrank %d bytes of choices to %d in %d runs: %s, probe [%s] %v", len(input), len(res.Input), res.Runs, sc.Describe(), failing.Role, m.SQLs)
}
