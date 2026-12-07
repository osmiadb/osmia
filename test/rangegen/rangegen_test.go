package rangegen_test

import (
	"context"
	"errors"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
	"github.com/osmiadb/osmia/test/rangegen"
)

func TestMain(m *testing.M) {
	os.Exit(leakcheck.Run(m))
}

// Every generated table DDL, row DML, and multi-condition statement parses with
// the SQL grammar and covers AND, OR, NOT, and ORDER BY clauses.
func TestGeneratedRangeStatementsParse(t *testing.T) {
	var seenAnd, seenOr, seenNot, seenOrderBy, seenArray, seenInSub int
	for seed := range uint64(10) {
		g := rangegen.New(rand.New(rand.NewPCG(seed+1, seed+101)))
		tables := g.Tables()
		for _, tb := range tables {
			for _, ddl := range tb.Create() {
				if _, err := syntax.Parse(ddl); err != nil {
					t.Fatalf("seed %d: parse DDL %q: %v", seed, ddl, err)
				}
			}
			for _, row := range g.Rows(tb) {
				ins := tb.Insert(row)
				if _, err := syntax.Parse(ins); err != nil {
					t.Fatalf("seed %d: parse INSERT %q: %v", seed, ins, err)
				}
				upd := tb.Update(row[:len(tb.Key)], g.Extra(tb, row, 0))
				if _, err := syntax.Parse(upd); err != nil {
					t.Fatalf("seed %d: parse UPDATE %q: %v", seed, upd, err)
				}
			}
		}
		for range 40 {
			st := g.Statement(tables)
			if _, err := syntax.Parse(st.SQL); err != nil {
				t.Fatalf("seed %d: parse statement %q: %v", seed, st.SQL, err)
			}
			if strings.Contains(st.SQL, " AND ") {
				seenAnd++
			}
			if strings.Contains(st.SQL, " OR ") {
				seenOr++
			}
			if strings.Contains(st.SQL, "NOT (") {
				seenNot++
			}
			if strings.Contains(st.SQL, " ORDER BY ") {
				seenOrderBy++
			}
			if strings.Contains(st.SQL, "has(") || strings.Contains(st.SQL, "has_any(") || strings.Contains(st.SQL, "has_all(") {
				seenArray++
			}
			if strings.Contains(st.SQL, " IN (SELECT ") {
				seenInSub++
			}
		}
	}
	if seenAnd == 0 || seenOr == 0 || seenNot == 0 || seenOrderBy == 0 || seenArray == 0 || seenInSub == 0 {
		t.Fatalf("insufficient generated syntax coverage: and=%d or=%d not=%d orderBy=%d array=%d inSub=%d",
			seenAnd, seenOr, seenNot, seenOrderBy, seenArray, seenInSub)
	}
}

type sink struct {
	rows [][]types.Value
}

func (*sink) Columns([]bind.Column) error { return nil }
func (s *sink) Row(v []types.Value) error {
	s.rows = append(s.rows, slices.Clone(v))
	return nil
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

func fromTypesValue(t *testing.T, k rangegen.Kind, v types.Value) rangegen.Value {
	t.Helper()
	if v.IsNull() {
		return rangegen.Value{Kind: k, Null: true}
	}
	switch k {
	case rangegen.Int64:
		return rangegen.Value{Kind: k, Int: v.AsInt64()}
	case rangegen.String:
		return rangegen.Value{Kind: k, Str: v.AsString()}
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
		return rangegen.Value{Kind: k, Int: n}
	case rangegen.StringArray:
		src := v.Elems()
		elems := make([]string, len(src))
		for i, e := range src {
			elems[i] = e.AsString()
		}
		return rangegen.Value{Kind: k, Elems: elems}
	}
	t.Fatalf("unknown kind %d", k)
	return rangegen.Value{}
}

// TestMultiIndexExplainAgreesWithOCC runs multi-seed multi-index statements
// directly against an in-process Processor, verifying EXPLAIN rows, TX_CONFLICT
// metadata (keyType/keyName), non-conflicts outside scanned ranges, and zero
// conflict on read-only Query.
func TestMultiIndexExplainAgreesWithOCC(t *testing.T) {
	reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatal(err)
	}
	n, err := node.Open(node.Options{
		InMemory: true,
		Clock:    clock.Real{},
		Metrics:  reg,
		Stop:     func(_ context.Context, err error) error { return err },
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

	execBatch := func(sqls ...string) {
		t.Helper()
		steps := make([]queryprocessor.Step, len(sqls))
		for i, s := range sqls {
			steps[i] = queryprocessor.Step{SQL: s}
		}
		if _, err := p.ExecuteTx(t.Context(), tenant.ID{}, steps, nil, nil); err != nil {
			t.Fatalf("ExecuteTx %v: %v", sqls, err)
		}
	}

	var totalConflicts, totalClean, totalMultiIndex, totalOrderOnly, totalReadOnly, totalArray, totalInSub int
	logID := int64(0)
	// Besides the first seeds, seed 44 has an AND in parentheses whose terms
	// narrow the read, seed 253 has a subquery whose read can name the
	// conflict for an outer row that WHERE does not keep, and seed 946 has
	// an ORDER BY whose index also narrows the read.
	for _, seed := range []uint64{0, 1, 2, 3, 4, 44, 253, 946} {
		if seed > 0 {
			execBatch("DROP TABLE IF EXISTS g0", "DROP TABLE IF EXISTS g1", "DROP TABLE IF EXISTS g2", "DROP TABLE IF EXISTS log")
		}
		r := rand.New(rand.NewPCG(seed+7, seed+7001))
		g := rangegen.New(r)
		tables := g.Tables()
		ddl := []string{"CREATE TABLE log (id INT64, PRIMARY KEY (id))"}
		var dml []string
		for _, tb := range tables {
			ddl = append(ddl, tb.Create()...)
			for _, row := range g.Rows(tb) {
				dml = append(dml, tb.Insert(row))
			}
		}
		execBatch(ddl...)
		if len(dml) > 0 {
			execBatch(dml...)
		}

		loadRows := func(ts []rangegen.Table) map[string][][]rangegen.Value {
			out := map[string][][]rangegen.Value{}
			for _, tb := range ts {
				if _, ok := out[tb.Name]; ok {
					continue
				}
				var sk sink
				if err := p.Query(t.Context(), tenant.ID{}, tb.SelectRows(), nil, &sk); err != nil {
					t.Fatalf("Query %s: %v", tb.SelectRows(), err)
				}
				kinds := append(slices.Clone(tb.Key), tb.Extra[:]...)
				rows := make([][]rangegen.Value, 0, len(sk.rows))
				for _, r := range sk.rows {
					row := make([]rangegen.Value, len(kinds)+1)
					for i, k := range kinds {
						row[i] = fromTypesValue(t, k, r[i])
					}
					row[len(kinds)] = fromTypesValue(t, rangegen.Int64, r[len(kinds)])
					rows = append(rows, row)
				}
				out[tb.Name] = rows
			}
			return out
		}

		for range 40 {
			st := g.Statement(tables)
			if strings.Contains(st.SQL, "has(") || strings.Contains(st.SQL, "has_any(") || strings.Contains(st.SQL, "has_all(") {
				totalArray++
			}
			if strings.Contains(st.SQL, " IN (SELECT ") {
				totalInSub++
			}
			params := make([]types.Value, len(st.Params))
			for i, v := range st.Params {
				params[i] = toTypesValue(t, v)
			}
			var expSink sink
			if err := p.Query(t.Context(), tenant.ID{}, "EXPLAIN "+st.SQL, params, &expSink); err != nil {
				t.Fatalf("seed %d: EXPLAIN %q: %v", seed, st.SQL, err)
			}
			type group struct {
				table, path string
				reads       []rangegen.ExplainedRead
			}
			var groups []group
			for _, row := range expSink.rows {
				tbl := row[2].AsString()
				kt := row[3].AsString()
				kn := ""
				if !row[4].IsNull() {
					kn = row[4].AsString()
				}
				rcols := make([]string, len(row[5].Elems()))
				for i, e := range row[5].Elems() {
					rcols[i] = e.AsString()
				}
				path := row[7].AsString()
				rd := rangegen.ExplainedRead{KeyType: kt, KeyName: kn, RangeColumns: rcols}
				if len(groups) > 0 && groups[len(groups)-1].table == tbl && groups[len(groups)-1].path == path {
					groups[len(groups)-1].reads = append(groups[len(groups)-1].reads, rd)
				} else {
					groups = append(groups, group{table: tbl, path: path, reads: []rangegen.ExplainedRead{rd}})
				}
			}
			if len(groups) != len(st.Tables) {
				t.Fatalf("seed %d: EXPLAIN %q produced %d groups, want %d", seed, st.SQL, len(groups), len(st.Tables))
			}
			explained := make([][]rangegen.ExplainedRead, len(st.Tables))
			for i, gr := range groups {
				if len(gr.reads) >= 2 {
					totalMultiIndex++
					for j := 1; j < len(gr.reads); j++ {
						if gr.reads[j-1].KeyName >= gr.reads[j].KeyName {
							t.Fatalf("seed %d: EXPLAIN %q not sorted by key_name: %+v", seed, st.SQL, gr.reads)
						}
					}
				}
				for _, rd := range gr.reads {
					if rd.KeyType == "INDEX" && len(rd.RangeColumns) == 0 {
						totalOrderOnly++
					}
				}
				explained[i] = gr.reads
			}

			rows := loadRows(st.Tables)
			seenTbl := map[string]bool{}
			for _, tb := range st.Tables {
				if seenTbl[tb.Name] {
					continue
				}
				seenTbl[tb.Name] = true
				type cand struct {
					key, extra []rangegen.Value
				}
				var in, notIn []cand
				for _, key := range tb.Keys() {
					var old []rangegen.Value
					for _, row := range rows[tb.Name] {
						if slices.EqualFunc(row[:len(key)], key, rangegen.Value.Equal) {
							old = row[:len(key)+rangegen.ExtraCols]
							break
						}
					}
					changeIdx := -1
					if old != nil && r.IntN(2) == 0 {
						changeIdx = r.IntN(rangegen.ExtraCols)
					}
					extra := g.Extra(tb, old, changeIdx)
					next := append(slices.Clone(key), extra...)
					conflict, certain, _ := st.Conflicts(tb.Name, old, next, explained, rows)
					if !certain {
						continue
					}
					if conflict {
						in = append(in, cand{key, extra})
					} else {
						notIn = append(notIn, cand{key, extra})
					}
				}
				var picks []cand
				for _, list := range [][]cand{in, notIn} {
					if len(list) == 0 {
						continue
					}
					picks = append(picks, list[r.IntN(len(list))])
				}
				for _, w := range picks {
					curRows := loadRows(st.Tables)
					var old []rangegen.Value
					for _, row := range curRows[tb.Name] {
						if slices.EqualFunc(row[:len(w.key)], w.key, rangegen.Value.Equal) {
							old = row[:len(w.key)+rangegen.ExtraCols]
							break
						}
					}
					next := append(slices.Clone(w.key), w.extra...)
					want, certain, wantKeys := st.Conflicts(tb.Name, old, next, explained, curRows)
					if !certain {
						continue
					}
					logID++
					writeSQL := tb.Insert(next)
					if old != nil {
						writeSQL = tb.Update(w.key, w.extra)
					}
					commitErr := p.Transaction(t.Context(), queryprocessor.Begin{}, func(tx *queryprocessor.Interactive) (queryprocessor.End, error) {
						if _, err := tx.Execute(queryprocessor.Step{SQL: st.SQL, Params: params}); err != nil {
							return queryprocessor.Rollback, err
						}
						if _, err := tx.Execute(queryprocessor.Step{SQL: "INSERT INTO log (id) VALUES (?)", Params: []types.Value{types.Int64Value(logID)}}); err != nil {
							return queryprocessor.Rollback, err
						}
						execBatch(writeSQL)
						return queryprocessor.Commit, nil
					})
					var ce *dberr.Error
					isConflict := commitErr != nil && errors.As(commitErr, &ce) && ce.Reason() == reasons.TxConflict
					if commitErr != nil && !isConflict {
						t.Fatalf("seed %d: Commit %q after %q unexpected error: %v", seed, st.SQL, writeSQL, commitErr)
					}
					if isConflict != want {
						t.Errorf("seed %d: %q (params=%v) after %q: conflict=%v, want %v (EXPLAIN=%+v)", seed, st.SQL, st.Params, writeSQL, isConflict, want, explained)
					}
					if isConflict && want {
						totalConflicts++
						meta := errorMetadata(t, ce)
						gotKey := rangegen.ConflictKey{KeyType: meta["keyType"], KeyName: meta["keyName"]}
						if !slices.Contains(wantKeys, gotKey) {
							t.Errorf("seed %d: TX_CONFLICT metadata %+v not in wantKeys %+v for %q after %q", seed, gotKey, wantKeys, st.SQL, writeSQL)
						}
					}
					if !isConflict && !want {
						totalClean++
					}
					if st.IsSelect && want {
						var qSink sink
						if err := p.Query(t.Context(), tenant.ID{}, st.SQL, params, &qSink); err != nil {
							t.Errorf("seed %d: read-only Query %q failed: %v", seed, st.SQL, err)
						}
						totalReadOnly++
					}
				}
			}
		}
	}
	if totalConflicts == 0 || totalClean == 0 || totalMultiIndex == 0 || totalOrderOnly == 0 || totalReadOnly == 0 || totalArray == 0 || totalInSub == 0 {
		t.Fatalf("insufficient multi-seed coverage: conflicts=%d clean=%d multiIndex=%d orderOnly=%d readOnly=%d array=%d inSub=%d",
			totalConflicts, totalClean, totalMultiIndex, totalOrderOnly, totalReadOnly, totalArray, totalInSub)
	}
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
