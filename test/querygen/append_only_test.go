package querygen_test

import (
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/querygen"
)

// appendOnlyStatements returns every statement that a generator of the seed
// makes, in the order in which it makes them, with the facts of its queries.
func appendOnlyStatements(seed uint64) ([]string, []querygen.AppendQuery, []querygen.AppendConflict, []querygen.AppendWrite) {
	g := querygen.NewAppendOnlyGen(rand.New(rand.NewPCG(seed, seed+7)))
	var stmts []string
	add := func(tws ...querygen.Twin) {
		for _, tw := range tws {
			stmts = append(stmts, tw.Indexed, tw.Plain)
		}
	}
	add(g.Create()...)
	var writes []querygen.AppendWrite
	var queries []querygen.AppendQuery
	var conflicts []querygen.AppendConflict
	for range 40 {
		w := g.Write()
		writes = append(writes, w)
		add(w.Statements...)
		q := g.Query()
		queries = append(queries, q)
		stmts = append(stmts, q.Indexed, q.Plain)
		p := g.PaginatedAppendQuery()
		queries = append(queries, p)
		stmts = append(stmts, p.Indexed, p.Plain)
		c := g.Conflict()
		conflicts = append(conflicts, c)
		add(c.Read, c.Own, c.Append)
	}
	return stmts, queries, conflicts, writes
}

// Every statement of the generator parses, the two forms of each name the
// two sets, and a seed gives the same statements every time.
func TestAppendOnlyGenMakesStatementsThatParse(t *testing.T) {
	for seed := range uint64(8) {
		stmts, queries, _, writes := appendOnlyStatements(seed + 1)
		for _, s := range stmts {
			if _, err := syntax.Parse(s); err != nil {
				t.Fatalf("seed %d: parse %q: %v", seed, s, err)
			}
		}
		for i := 0; i+1 < len(stmts); i += 2 {
			if strings.Contains(stmts[i], "ap_") || strings.Contains(stmts[i+1], "ai_") {
				t.Fatalf("seed %d: the forms %q and %q do not name their own sets", seed, stmts[i], stmts[i+1])
			}
		}
		for _, q := range queries {
			if !slices.IsSorted(q.Filters) || len(slices.Compact(slices.Clone(q.Filters))) != len(q.Filters) {
				t.Errorf("seed %d: the filters %v of %q are not in byte order once each", seed, q.Filters, q.Indexed)
			}
			for _, f := range q.Filters {
				if !slices.Contains(q.Indexes, f) {
					t.Errorf("seed %d: the filter %s of %q is not an index %v", seed, f, q.Indexed, q.Indexes)
				}
			}
		}
		for _, w := range writes {
			for _, a := range w.Appends {
				for _, row := range a.Rows {
					if len(row) != len(a.Columns) {
						t.Errorf("seed %d: an append row %v has %d values for the columns %v", seed, row, len(row), a.Columns)
					}
				}
			}
		}
		again, _, _, _ := appendOnlyStatements(seed + 1)
		if !reflect.DeepEqual(stmts, again) {
			t.Fatalf("seed %d: two generators of the same seed made different statements", seed)
		}
	}
}

// The conflicts that the generator knows follow the bounds of at: a read
// with no bound of at conflicts with every append, and one with bounds
// conflicts exactly with an append inside them.
func TestAppendOnlyGenKnowsTheConflictsOfSomeReads(t *testing.T) {
	_, _, conflicts, _ := appendOnlyStatements(3)
	known, conflict := 0, 0
	for _, c := range conflicts {
		if c.Known {
			known++
		}
		if c.Known && c.Conflicts {
			conflict++
		}
		if c.Known && !strings.Contains(c.Read.Indexed, " at ") && !c.Conflicts {
			t.Errorf("the read %q bounds no time and does not conflict", c.Read.Indexed)
		}
	}
	if known == 0 || conflict == 0 || conflict == known {
		t.Errorf("of %d reads, %d have known conflicts and %d conflict, want some of each", len(conflicts), known, conflict)
	}
}

// AppendOnlyGen emits strings around and past the 64-byte zone-map truncation
// boundary (63, 64, 65, and 96 bytes sharing a 64-byte prefix).
func TestAppendOnlyGenCoversLongStringBoundary(t *testing.T) {
	stmts, _, _, writes := appendOnlyStatements(1)
	seen := map[int]bool{}
	p64 := strings.Repeat("p", 64)
	sharedPrefix := 0
	for _, w := range writes {
		for _, a := range w.Appends {
			for _, row := range a.Rows {
				for _, v := range row {
					if s, ok := v.(string); ok {
						seen[len(s)] = true
						if len(s) > 64 && strings.HasPrefix(s, p64) {
							sharedPrefix++
						}
					}
				}
			}
		}
	}
	for _, wantLen := range []int{63, 64, 65, 96} {
		if !seen[wantLen] {
			t.Errorf("AppendOnlyGen appends did not include a %d-byte string (seen lengths=%v)", wantLen, seen)
		}
	}
	if sharedPrefix == 0 {
		t.Errorf("AppendOnlyGen appends did not include strings >64 bytes sharing a 64-byte prefix")
	}
	longQueries := 0
	for _, s := range stmts {
		if strings.Contains(s, "SELECT ") && strings.Contains(s, p64) {
			longQueries++
		}
	}
	if longQueries == 0 {
		t.Errorf("AppendOnlyGen queries did not compare against 64+ byte strings")
	}
}
