package querygen_test

import (
	"errors"
	"math/rand/v2"
	"os"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
	"github.com/osmiadb/osmia/test/querygen"
)

func TestMain(m *testing.M) {
	os.Exit(leakcheck.Run(m))
}

func recordGenDDLFeatures(stmts []string, features map[string]int) {
	for _, s := range stmts {
		if strings.HasPrefix(s, "CREATE TYPE ") {
			features["ddl_create_type"]++
		}
		if strings.Contains(s, "Nullable(qg_") {
			features["ddl_nominal_nullable"]++
		}
		if strings.Contains(s, "Array(qg_") {
			features["ddl_nominal_array"]++
		}
		if strings.Contains(s, "Struct(a qg_") {
			features["ddl_nominal_struct"]++
		}
		if strings.Contains(s, "Map(qg_") {
			features["ddl_nominal_map"]++
		}
		if strings.Contains(s, ", SHARED,") {
			features["ddl_shared_table"]++
		}
		if strings.Contains(s, "PRIMARY KEY (p_id, id), LINK p (p_id)") {
			features["ddl_pk_prefix_link"]++
		}
		if strings.Contains(s, "LINK ml (l_id, m_id)") {
			features["ddl_composite_shared_link"]++
		}
	}
}

func recordGenQueryFeatures(sql string, features map[string]int) {
	if strings.Contains(sql, "qg_") {
		features["query_nominal_type"]++
	}
	if strings.Contains(sql, ".l.(id)") || strings.Contains(sql, ".p.(id)") || strings.Contains(sql, ".ml.(p_id, id)") {
		features["link_proj_pk_only"]++
	}
	if strings.Contains(sql, " AS f1)") || strings.Contains(sql, " AS f1, ") {
		features["link_proj_alias"]++
	}
	if strings.Contains(sql, ".ml.(") && strings.Contains(sql, "p.(id") {
		features["link_proj_nested"]++
	}
	if strings.Contains(sql, ".(a, b AS bb)") {
		features["struct_proj"]++
	}
	if strings.Contains(sql, " AS a, ") && strings.Contains(sql, " AS b FROM ") && strings.Contains(sql, " LIMIT 1)") {
		features["multi_col_scalar_subquery"]++
	}
	if strings.Contains(sql, "non_null(") {
		features["guarded_non_null"]++
	}
	if strings.Contains(sql, ".id IN (SELECT ") || strings.Contains(sql, ".p_id IN (SELECT ") {
		features["pk_in_subquery"]++
	}
	if strings.Contains(sql, ".p_id = ") && strings.Contains(sql, ".id ") {
		features["composite_pk_prefix"]++
	}
	if idx := strings.Index(sql, " WHERE "); idx >= 0 {
		w := sql[idx:]
		if strings.Contains(w, ".ml.") {
			features["cross_link_where_composite"]++
		}
		if strings.Contains(w, ".ml.p.") {
			features["cross_link_where_multihop"]++
		}
		if strings.Contains(w, ".l.") || strings.Contains(w, ".p.") {
			features["cross_link_where_single"]++
		}
		if strings.Contains(w, "NOT (") && (strings.Contains(w, ".l.") || strings.Contains(w, ".ml.") || strings.Contains(w, ".p.")) {
			features["cross_link_where_not"]++
		}
		if strings.Contains(w, " IS NULL") && (strings.Contains(w, ".l.") || strings.Contains(w, ".ml.") || strings.Contains(w, ".p.")) {
			features["cross_link_where_is_null"]++
		}
	}
}

var requiredGenFeatures = []string{
	"ddl_create_type",
	"ddl_nominal_nullable",
	"ddl_nominal_array",
	"ddl_nominal_struct",
	"ddl_nominal_map",
	"ddl_shared_table",
	"ddl_pk_prefix_link",
	"ddl_composite_shared_link",
	"query_nominal_type",
	"link_proj_pk_only",
	"link_proj_alias",
	"link_proj_nested",
	"struct_proj",
	"multi_col_scalar_subquery",
	"guarded_non_null",
	"pk_in_subquery",
	"composite_pk_prefix",
	"cross_link_where_composite",
	"cross_link_where_multihop",
	"cross_link_where_single",
	"cross_link_where_not",
	"cross_link_where_is_null",
}

// Every generated DDL, DML, query, and transformed form parses with the SQL
// grammar, and every generator feature branch produces non-zero coverage.
func TestGeneratedQueriesParse(t *testing.T) {
	features := map[string]int{}
	for seed := range uint64(8) {
		g := querygen.New(rand.New(rand.NewPCG(seed+1, seed+101)))
		sc := g.Schema()
		creates := sc.Create()
		recordGenDDLFeatures(creates, features)
		for _, stmt := range creates {
			if _, err := syntax.Parse(stmt); err != nil {
				t.Fatalf("seed %d: parse DDL %q: %v", seed, stmt, err)
			}
		}
		for _, stmt := range sc.Insert() {
			if _, err := syntax.Parse(stmt); err != nil {
				t.Fatalf("seed %d: parse INSERT %q: %v", seed, stmt, err)
			}
		}
		for _, c := range g.Cases(15) {
			recordGenQueryFeatures(c.Query, features)
			if _, err := syntax.Parse(c.Query); err != nil {
				t.Fatalf("seed %d (%s): parse query %q: %v", seed, c.Transformation, c.Query, err)
			}
			for _, f := range c.Forms {
				for _, stmt := range f.Statements {
					if _, err := syntax.Parse(stmt); err != nil {
						t.Fatalf("seed %d (%s / %s): parse form %q: %v", seed, c.Transformation, f.Name, stmt, err)
					}
				}
			}
		}
	}
	for _, req := range requiredGenFeatures {
		if features[req] == 0 {
			t.Errorf("Gen did not exercise required feature %q (counts=%v)", req, features)
		}
	}
}

func isEvalReason(err error) (reasons.Error, bool) {
	var de *dberr.Error
	if !errors.As(err, &de) {
		return reasons.Error{}, false
	}
	r := de.Reason()
	switch r {
	case reasons.DivisionByZero, reasons.ValueOutOfRange, reasons.InvalidValue:
		return r, true
	}
	return r, false
}

func rowsEqualDistinct(a, b []types.Value) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !types.Equal(a[i], b[i]) {
			return false
		}
	}
	return true
}

func assertTransformRowsEqual(t *testing.T, label string, want [][]types.Value, rs querygen.Rows, gotParts [][][]types.Value) {
	t.Helper()
	var got [][]types.Value
	for i, part := range gotParts {
		for _, row := range part {
			if i < rs.Dedup {
				dup := false
				for _, prev := range got {
					if rowsEqualDistinct(prev, row) {
						dup = true
						break
					}
				}
				if dup {
					continue
				}
			}
			got = append(got, row)
		}
	}
	if rs.Ordered {
		got = got[:min(rs.Limit, len(got))]
		assertRowsEqual(t, label, got, want)
		return
	}
	if len(got) != len(want) {
		t.Fatalf("%s: got %d rows, want %d rows", label, len(got), len(want))
	}
	used := make([]bool, len(want))
	for _, gRow := range got {
		matched := false
		for j, wRow := range want {
			if !used[j] && rowsEqualDistinct(gRow, wRow) {
				used[j] = true
				matched = true
				break
			}
		}
		if !matched {
			t.Fatalf("%s: unmatched row %v (got %d rows, want %d rows)", label, gRow, len(got), len(want))
		}
	}
}

// TestGeneratedMetamorphicEquivalence runs Gen metamorphic query rewrites
// across nominal types, single/composite/shared-column LINKs, x.(...), 2+-col
// scalar subqueries, guarded non_null(...), pk IN (<query>), and cross-link
// WHERE against an in-memory processor, asserting exact TX-5 equivalence and
// non-zero executed coverage for every feature shape.
func TestGeneratedMetamorphicEquivalence(t *testing.T) {
	p := openInMemoryProcessor(t)
	features := map[string]int{}

	execStmts := func(sqls ...string) {
		t.Helper()
		steps := make([]queryprocessor.Step, 0, len(sqls))
		for _, s := range sqls {
			steps = append(steps, queryprocessor.Step{SQL: s})
		}
		if len(steps) == 0 {
			return
		}
		if _, err := p.ExecuteTx(t.Context(), tenant.ID{}, steps, nil, nil); err != nil {
			t.Fatalf("ExecuteTx %v: %v", sqls, err)
		}
	}

	runQ := func(sql string) ([][]types.Value, error) {
		sink := &querySink{}
		err := p.Query(t.Context(), tenant.ID{}, sql, nil, sink)
		return sink.rows, err
	}

	for seed := range uint64(2) {
		if seed > 0 {
			execStmts(
				"DROP TABLE IF EXISTS t3",
				"DROP TABLE IF EXISTS t2",
				"DROP TABLE IF EXISTS t1",
				"DROP TABLE IF EXISTS t0",
			)
		}
		g := querygen.New(rand.New(rand.NewPCG(seed+31, seed+9001)))
		sc := g.Schema()
		creates := sc.Create()
		recordGenDDLFeatures(creates, features)
		execStmts(creates...)
		execStmts(sc.Insert()...)

		skipped := map[string]int{}
		total := map[string]int{}

		for _, cs := range g.Cases(20) {
			wantRows, qErr := runQ(cs.Query)
			var qReason reasons.Error
			if qErr != nil {
				var ok bool
				qReason, ok = isEvalReason(qErr)
				if !ok {
					t.Fatalf("seed %d (%s): query %q unexpected error: %v", seed, cs.Transformation, cs.Query, qErr)
				}
			} else {
				recordGenQueryFeatures(cs.Query, features)
			}

			for _, f := range cs.Forms {
				total[cs.Transformation]++
				var gotParts [][][]types.Value
				var fErr error
				for _, stmt := range f.Statements {
					rows, err := runQ(stmt)
					if err != nil {
						fErr = err
						break
					}
					gotParts = append(gotParts, rows)
				}
				label := cs.Transformation + "/" + f.Name + ": " + cs.Query
				switch {
				case fErr != nil:
					fReason, ok := isEvalReason(fErr)
					if !ok {
						t.Fatalf("seed %d %s: form %q unexpected error: %v", seed, label, f.Statements, fErr)
					}
					switch {
					case qErr == nil && f.Wider:
						skipped[cs.Transformation]++
					case qErr == nil:
						t.Fatalf("seed %d %s: query succeeded but form failed: %v", seed, label, fErr)
					case qReason != fReason:
						skipped[cs.Transformation]++
					}
				case qErr != nil && f.Narrower:
					skipped[cs.Transformation]++
				case qErr != nil:
					t.Fatalf("seed %d %s: query failed (%v) but form succeeded", seed, label, qErr)
				default:
					assertTransformRowsEqual(t, label, wantRows, f.Rows, gotParts)
				}
			}
		}

		for _, tr := range querygen.Transformations() {
			if skipped[tr]*10 > total[tr] {
				t.Errorf("seed %d %s: skipped %d of %d forms, want <= 10%%", seed, tr, skipped[tr], total[tr])
			}
		}
	}

	for _, req := range requiredGenFeatures {
		if features[req] == 0 {
			t.Errorf("executed Gen queries did not exercise required feature %q (counts=%v)", req, features)
		}
	}
}
