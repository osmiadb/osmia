package querygen_test

import (
	"context"
	"errors"
	"math/rand/v2"
	"os"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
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
		if strings.HasSuffix(s, ") SHARED") {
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

func recordStructuredFeatures(feats []string, dst map[string]int) {
	for _, f := range feats {
		dst[f]++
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
	"not_has_nullable_link_array",
	"has_struct_elem",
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
	for seed := range uint64(12) {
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
			recordStructuredFeatures(c.Features, features)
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

var evalReasons = reasons.NewTable(reasons.Cases[bool]{
	DivisionByZero:        true,
	ValueOutOfRange:       true,
	InvalidValue:          true,
	TxConflict:            false,
	LeaderUnavailable:     false,
	IssuerKeysUnavailable: false,
	CommitResultUnknown:   false,
	QueryKilled:           false,
	AssertionFailed:       false,
	ReceiptInvalid:        false,
	WatermarkInvalid:      false,
	IdempotencyKeyReused:  false,
	CheckViolation:        false,
	NotNullViolation:      false,
	ReferenceViolation:    false,
	DependentsExist:       false,
	JobInProgress:         false,
	InvalidState:          false,
	TenantNotDrained:      false,
	TenantFenced:          false,
	UniqueViolation:       false,
	NamedEventExists:      false,
	ObjectAlreadyExists:   false,
	ObjectNotFound:        false,
	SqlSyntax:             false,
	TypeMismatch:          false,
	TenantMismatch:        false,
	InvalidRequest:        false,
	BufferFull:            false,
	TenantQuotaExceeded:   false,
	DiskFull:              false,
	TxTooLarge:            false,
	SnapshotExpired:       false,
	SizeLimitExceeded:     false,
	ServerBusy:            false,
	DeadlineExceeded:      false,
	Cancelled:             false,
	PermissionDenied:      false,
	Unauthenticated:       false,
	Unimplemented:         false,
	Internal:              false,
})

func isEvalReason(err error) (reasons.Error, bool) {
	var de *dberr.Error
	if !errors.As(err, &de) {
		return reasons.Error{}, false
	}
	r := de.Reason()
	return r, evalReasons.Get(r)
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

func assertTransformColumnsEqual(t *testing.T, label string, want []bind.Column, gotParts [][]bind.Column) {
	t.Helper()
	stripNullable := func(s string) string {
		if inner, ok := strings.CutPrefix(s, "Nullable("); ok && strings.HasSuffix(inner, ")") {
			return strings.TrimSuffix(inner, ")")
		}
		return s
	}
	for _, cols := range gotParts {
		if len(cols) != len(want) {
			t.Fatalf("%s: form columns %v, want %v", label, cols, want)
		}
		for i := range want {
			wt := want[i].Type.String()
			gt := cols[i].Type.String()
			same := cols[i].Name == want[i].Name && (gt == wt || (len(gotParts) > 1 && stripNullable(gt) == stripNullable(wt)))
			if !same {
				t.Fatalf("%s: col %d got (%q, %s), want (%q, %s)", label, i, cols[i].Name, gt, want[i].Name, wt)
			}
		}
	}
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
// WHERE against an in-memory processor, asserting exact column and row
// equivalence and non-zero verified coverage for every feature shape.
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
		if _, err := executeTx(p, t.Context(), tenant.Key{}, steps, nil, nil); err != nil {
			t.Fatalf("ExecuteTx %v: %v", sqls, err)
		}
	}

	runQ := func(sql string, params map[string]bool) ([]bind.Column, [][]types.Value, error) {
		var m queryprocessor.ParamMap
		for name, v := range params {
			if m == nil {
				m = queryprocessor.ParamMap{}
			}
			m[name] = bind.ParamSlot{State: bind.ParamValue, Value: types.BoolValue(v)}
		}
		sink := &querySink{}
		err := p.Query(t.Context(), tenant.Key{}, sql, m, sink)
		return sink.cols, sink.rows, err
	}

	for seed := range uint64(6) {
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
			wantCols, wantRows, qErr := runQ(cs.Query, cs.Params)
			var qReason reasons.Error
			if qErr != nil {
				var ok bool
				qReason, ok = isEvalReason(qErr)
				if !ok {
					t.Fatalf("seed %d (%s): query %q unexpected error: %v", seed, cs.Transformation, cs.Query, qErr)
				}
			}

			verifiedForms := 0
			for _, f := range cs.Forms {
				total[cs.Transformation]++
				var gotCols [][]bind.Column
				var gotParts [][][]types.Value
				var fErr error
				for _, stmt := range f.Statements {
					cols, rows, err := runQ(stmt, nil)
					if err != nil {
						fErr = err
						break
					}
					gotCols = append(gotCols, cols)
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
					assertTransformColumnsEqual(t, label, wantCols, gotCols)
					assertTransformRowsEqual(t, label, wantRows, f.Rows, gotParts)
					verifiedForms++
				}
			}
			if qErr == nil && verifiedForms > 0 {
				recordStructuredFeatures(cs.Features, features)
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
			t.Errorf("verified Gen queries did not exercise required feature %q (counts=%v)", req, features)
		}
	}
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
