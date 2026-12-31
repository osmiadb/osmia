package queryprocessor

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// TestCrossLinkUniqueTargetDoesNotForcePullBack verifies that a write
// transaction filtering on a UNIQUE range of a target table with no
// single-column index commits cleanly without TX_TOO_LARGE both from an
// indexed origin (100,000+ matching targets) and from an unindexed PK-prefix
// origin (130,000+ matching targets with gapped IDs).
func TestCrossLinkUniqueTargetDoesNotForcePullBack(t *testing.T) {
	p := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, p,
		step("CREATE TABLE uq_targets (id STRING, code INT64, PRIMARY KEY (id), UNIQUE (code))"),
		step("CREATE TABLE uq_orig_idx (id INT64, p_id STRING, y INT64, PRIMARY KEY (id), LINK p (p_id) TO uq_targets ENFORCED, INDEX (p_id), INDEX (y))"),
		step("CREATE TABLE uq_orig_pk (p_id STRING, seq INT64, v INT64, PRIMARY KEY (p_id, seq), LINK p (p_id) TO uq_targets ENFORCED)"),
	)

	// Seed 130,000 target rows with gapped padded string IDs so pulled-back
	// ranges cannot coalesce and exceed ReadRecordMax (4 MiB).
	const targetRows = 130000
	const chunk = 1000
	keyOf := func(i int) string { return fmt.Sprintf("k-%020d", i*2) }
	for start := 0; start < targetRows; start += chunk {
		end := min(start+chunk, targetRows)
		var b strings.Builder
		b.WriteString("INSERT INTO uq_targets (id, code) VALUES ")
		for i := start; i < end; i++ {
			if i > start {
				b.WriteString(", ")
			}
			fmt.Fprintf(&b, "('%s', %d)", keyOf(i), i)
		}
		batch(t, p, step(b.String()))
	}

	var idxRows, pkRows strings.Builder
	idxRows.WriteString("INSERT INTO uq_orig_idx (id, p_id, y) VALUES ")
	pkRows.WriteString("INSERT INTO uq_orig_pk (p_id, seq, v) VALUES ")
	for i := range 10 {
		if i > 0 {
			idxRows.WriteString(", ")
			pkRows.WriteString(", ")
		}
		fmt.Fprintf(&idxRows, "(%d, '%s', 1)", i+1, keyOf(i))
		fmt.Fprintf(&pkRows, "('%s', 1, 0)", keyOf(i))
	}
	batch(t, p, step(idxRows.String()), step(pkRows.String()))

	// 1. Indexed origin with 10 rows and 100,000+ matching target rows.
	resIdx, err := p.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		{SQL: "UPDATE uq_orig_idx SET y = 2 WHERE y = 1 AND p.code >= 0"},
	}, nil, nil)
	if err != nil {
		t.Fatalf("indexed origin UPDATE with UNIQUE target failed: %v", err)
	}
	if got, ok := resIdx[0].ChangedCount.Get(); !ok || got != 10 {
		t.Fatalf("indexed origin ChangedCount = %v, want 10", resIdx[0].ChangedCount)
	}

	// 2. Unindexed PK-prefix origin with 130,000+ matching target rows with gapped IDs.
	resPK, err := p.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		{SQL: "UPDATE uq_orig_pk SET v = 1 WHERE p.code >= 0"},
	}, nil, nil)
	if err != nil {
		t.Fatalf("unindexed PK-prefix origin UPDATE with UNIQUE target failed: %v", err)
	}
	if got, ok := resPK[0].ChangedCount.Get(); !ok || got != 10 {
		t.Fatalf("PK-prefix origin ChangedCount = %v, want 10", resPK[0].ChangedCount)
	}

	// DELETE matching zero rows must also commit cleanly without TX_TOO_LARGE.
	resDel, err := p.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		{SQL: "DELETE FROM uq_orig_pk WHERE v = 999 AND p.code >= 0"},
	}, nil, nil)
	if err != nil {
		t.Fatalf("unindexed PK-prefix origin DELETE(0) with UNIQUE target failed: %v", err)
	}
	if got, ok := resDel[0].ChangedCount.Get(); !ok || got != 0 {
		t.Fatalf("PK-prefix origin DELETE ChangedCount = %v, want 0", resDel[0].ChangedCount)
	}
}

// TestCrossLinkLazyUniqueProbePaths exercises newLazyLinkUniqueProbe from
// indexed origins across a multi-hop path, NOT on a non-ENFORCED link, an
// unset nullable link, and a link referencing a UNIQUE constraint.
func TestCrossLinkLazyUniqueProbePaths(t *testing.T) {
	p := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, p,
		step("CREATE TABLE lu_leaf (id INT64, ucode INT64, PRIMARY KEY (id), UNIQUE (ucode))"),
		step("CREATE TABLE lu_mid (id INT64, leaf_id INT64, ref_code INT64, PRIMARY KEY (id), UNIQUE (ref_code), INDEX (leaf_id), LINK leaf (leaf_id) TO lu_leaf ENFORCED)"),
		step("CREATE TABLE lu_orig (id INT64, mid_id Nullable(INT64), mid_code Nullable(INT64), flag INT64, PRIMARY KEY (id), INDEX (mid_id), INDEX (mid_code), INDEX (flag), LINK mid (mid_id) TO lu_mid, LINK mid_uq (mid_code) TO lu_mid (ref_code))"),
	)
	const n = 1100
	for start := 0; start < n; start += 200 {
		end := min(start+200, n)
		var lb, mb strings.Builder
		lb.WriteString("INSERT INTO lu_leaf (id, ucode) VALUES ")
		mb.WriteString("INSERT INTO lu_mid (id, leaf_id, ref_code) VALUES ")
		for i := start; i < end; i++ {
			if i > start {
				lb.WriteString(", ")
				mb.WriteString(", ")
			}
			fmt.Fprintf(&lb, "(%d, %d)", i+1, (i+1)*10)
			fmt.Fprintf(&mb, "(%d, %d, %d)", i+1, i+1, (i+1)*100)
		}
		batch(t, p, step(lb.String()), step(mb.String()))
	}
	batch(t, p, step("INSERT INTO lu_orig (id, mid_id, mid_code, flag) VALUES (1, 1, 100, 1), (2, 2, 200, 1), (3, NULL, NULL, 1), (4, 99999, 99999, 1)"))

	check := func(name, sql string, want []int64) {
		t.Helper()
		res := query(t, p, sql)
		got := make([]int64, len(res.Rows))
		for i, r := range res.Rows {
			got[i] = r[0].AsInt64()
		}
		if !slices.Equal(got, want) {
			t.Fatalf("%s: got %v, want %v", name, got, want)
		}
	}
	check("multi_hop_unique", "SELECT id FROM lu_orig WHERE flag = 1 AND mid.leaf.ucode >= 20 ORDER BY id", []int64{2})
	check("not_non_enforced_link", "SELECT id FROM lu_orig WHERE flag = 1 AND NOT (mid.leaf.ucode = 10) ORDER BY id", []int64{2})
	check("unset_nullable_link", "SELECT id FROM lu_orig WHERE flag = 1 AND mid.leaf.ucode >= 10 ORDER BY id", []int64{1, 2})
	check("link_to_unique_constraint", "SELECT id FROM lu_orig WHERE flag = 1 AND mid_uq.leaf.ucode >= 20 ORDER BY id", []int64{2})
}
