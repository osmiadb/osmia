package querygen_test

import (
	"math/rand/v2"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/querygen"
)

func checkParseSQL(t *testing.T, label, sql string) {
	t.Helper()
	if sql == "" {
		return
	}
	if _, err := syntax.Parse(sql); err != nil {
		t.Fatalf("%s: parse %q failed: %v", label, sql, err)
	}
}

// Every DDL, seed DML, evolution ALTER TABLE, Tx overlay script, cross-store
// PlanAST query, and TLP quad emitted by World must parse cleanly.
func TestWorldPlanASTAndOverlayScriptsParse(t *testing.T) {
	for seed := range uint64(4) {
		r := rand.New(rand.NewPCG(seed+1, seed+97))
		w := querygen.NewWorld(r, querygen.WorldConfig{
			Tenants: []string{"t1", "t2", "t3", "t4"},
		})

		for i, tw := range w.CreateDDL() {
			checkParseSQL(t, "CreateDDL Indexed", tw.Indexed)
			checkParseSQL(t, "CreateDDL Plain", tw.Plain)
			if tw.Indexed == "" {
				t.Fatalf("CreateDDL[%d] has empty Indexed SQL", i)
			}
		}
		for _, tw := range w.SeedShared() {
			checkParseSQL(t, "SeedShared Indexed", tw.Indexed)
			checkParseSQL(t, "SeedShared Plain", tw.Plain)
		}
		for _, tn := range w.Tenants() {
			for _, tw := range w.SeedTenant(tn) {
				checkParseSQL(t, "SeedTenant Indexed", tw.Indexed)
				checkParseSQL(t, "SeedTenant Plain", tw.Plain)
			}
		}

		for {
			for _, q := range w.GenerateCrossStoreQueries() {
				checkParseSQL(t, q.Name+" Indexed", q.Render(querygen.RepIndexed))
				checkParseSQL(t, q.Name+" Plain", q.Render(querygen.RepPlain))
			}
			for _, quad := range w.GenerateTLPQuads() {
				checkParseSQL(t, quad.Name+" Orig Indexed", quad.Original.Indexed)
				checkParseSQL(t, quad.Name+" Orig Plain", quad.Original.Plain)
				checkParseSQL(t, quad.Name+" True Indexed", quad.TrueBranch.Indexed)
				checkParseSQL(t, quad.Name+" False Indexed", quad.FalseBranch.Indexed)
				checkParseSQL(t, quad.Name+" Null Indexed", quad.NullBranch.Indexed)
				checkParseSQL(t, quad.Name+" RowFallback", quad.RowFallback)
			}
			for _, tn := range []string{"", "t1"} {
				for _, sc := range w.TxOverlayScripts(tn) {
					for _, st := range sc.Steps {
						checkParseSQL(t, sc.Name+" Indexed", st.Indexed)
						checkParseSQL(t, sc.Name+" Plain", st.Plain)
					}
					if sc.PaginatedCheck != nil {
						checkParseSQL(t, sc.Name+" Paginated Indexed", sc.PaginatedCheck.IndexedSQL)
						checkParseSQL(t, sc.Name+" Paginated Plain", sc.PaginatedCheck.PlainSQL)
					}
				}
			}

			ev, ok := w.NextEvolution()
			if !ok {
				break
			}
			for _, tw := range ev.Statements {
				checkParseSQL(t, ev.Name+" Indexed", tw.Indexed)
				checkParseSQL(t, ev.Name+" Plain", tw.Plain)
			}
			for _, tw := range w.EpochInsert("") {
				checkParseSQL(t, ev.Name+" EpochInsert shared", tw.Indexed)
				checkParseSQL(t, ev.Name+" EpochInsert shared plain", tw.Plain)
			}
			for _, tw := range w.EpochInsert("t1") {
				checkParseSQL(t, ev.Name+" EpochInsert t1", tw.Indexed)
				checkParseSQL(t, ev.Name+" EpochInsert t1 plain", tw.Plain)
			}
		}
		if w.Epoch() != 8 {
			t.Fatalf("final World epoch = %d, want 8", w.Epoch())
		}
	}
}
