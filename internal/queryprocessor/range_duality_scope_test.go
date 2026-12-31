package queryprocessor

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

type explainEntry struct {
	objectType   string
	objectName   string
	keyType      string
	keyName      string
	rangeColumns []string
	path         string
	optional     bool
	readScope    string
	sortBranch   string
	keyOrdered   types.Value
}

func readExplainEntries(t *testing.T, p *Processor, tn tenant.Key, sql string, pageSize uint32) []explainEntry {
	t.Helper()
	var sk rdSink
	if pageSize > 0 {
		if _, err := p.QueryPage(t.Context(), tn, "EXPLAIN "+sql, nil, pageSize, "", &sk); err != nil {
			t.Fatalf("EXPLAIN(pageSize=%d) %q: %v", pageSize, sql, err)
		}
	} else if err := p.Query(t.Context(), tn, "EXPLAIN "+sql, nil, &sk); err != nil {
		t.Fatalf("EXPLAIN %q: %v", sql, err)
	}
	out := make([]explainEntry, len(sk.rows))
	strOrEmpty := func(v types.Value) string {
		if v.IsNull() {
			return ""
		}
		return v.AsString()
	}
	for i, r := range sk.rows {
		if len(r) != 11 {
			t.Fatalf("EXPLAIN %q row %d has %d columns, want 11", sql, i, len(r))
		}
		var cols []string
		for _, el := range r[5].Elems() {
			cols = append(cols, el.AsString())
		}
		out[i] = explainEntry{
			objectType:   r[0].AsString(),
			objectName:   r[1].AsString() + "." + r[2].AsString(),
			keyType:      strOrEmpty(r[3]),
			keyName:      strOrEmpty(r[4]),
			rangeColumns: cols,
			path:         strOrEmpty(r[6]),
			optional:     r[7].AsBool(),
			readScope:    r[8].AsString(),
			sortBranch:   strOrEmpty(r[9]),
			keyOrdered:   r[10],
		}
	}
	return out
}

func rdMetaMatchesEntry(meta map[string]string, es []explainEntry) bool {
	for _, e := range es {
		if meta["objectType"] == e.objectType &&
			meta["objectName"] == e.objectName &&
			meta["keyType"] == e.keyType &&
			meta["keyName"] == e.keyName &&
			meta["path"] == e.path &&
			meta["rangeColumns"] == strings.Join(e.rangeColumns, ",") {
			return true
		}
	}
	return false
}

// TestRangeDualityReadScopeAndLinksAndSemiJoins verifies FULL and CANDIDATES
// runtime rules, semi-joins (IN, EXISTS, two semi-joins), 1- and 2-hop links
// (including TENANT KEY to SHARED), unindexed UNIQUE range targets, and
// must-conflict / must-succeed boundary probes under both default and small
// thresholds.
func TestRangeDualityReadScopeAndLinksAndSemiJoins(t *testing.T) {
	modes := []bool{false}
	if testport.Enabled {
		modes = append(modes, true)
	}
	for _, small := range modes {
		name := "default_thresholds"
		if small {
			name = "small_thresholds"
		}
		t.Run(name, func(t *testing.T) {
			if small {
				testport.SetSmallThresholds(true)
				t.Cleanup(func() { testport.SetSmallThresholds(false) })
			}
			p := newEnv(t, true).start(t, &fixedClock{t0})
			batch(t, p,
				step("CREATE TENANT TYPE tk_string AS STRING"),
				step("CREATE TABLE rd_sh (id INT64, ucode INT64, PRIMARY KEY (id), UNIQUE (ucode)) SHARED"),
				step("CREATE TABLE rd_mid (ws tk_string, id INT64, sh_id INT64, tag INT64, PRIMARY KEY (id), INDEX (sh_id), INDEX (tag), LINK sh (sh_id) TO rd_sh) TENANT KEY (ws)"),
				step("CREATE TABLE rd_orig (ws tk_string, id INT64, mid_id INT64, x INT64, w INT64, flag INT64, PRIMARY KEY (id), INDEX (mid_id), INDEX (x), INDEX (w), INDEX (flag), LINK mid (mid_id) TO rd_mid ENFORCED) TENANT KEY (ws)"),
				step("CREATE TABLE rd_in1 (id INT64, k INT64, tag INT64, PRIMARY KEY (id), INDEX (k), INDEX (tag)) SHARED"),
				step("CREATE TABLE rd_in2 (id INT64, k INT64, tag INT64, PRIMARY KEY (id), INDEX (k), INDEX (tag)) SHARED"),
				step("CREATE TABLE rd_log (ws tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (ws)"),
			)
			tn, err := tkString(p, "acme")
			if err != nil {
				t.Fatal(err)
			}
			batch(t, p,
				step("INSERT INTO rd_sh (id, ucode) VALUES (1, 10), (2, 20), (3, 30)"),
				step("INSERT INTO rd_in1 (id, k, tag) VALUES (1, 10, 1), (2, 20, 1), (3, 30, 2)"),
				step("INSERT INTO rd_in2 (id, k, tag) VALUES (1, 10, 1), (2, 30, 1), (3, 40, 2)"),
			)
			batchIn := func(t *testing.T, p *Processor, tn tenant.Key, steps ...Step) {
				t.Helper()
				if _, err := p.ExecuteTx(t.Context(), tn, steps, nil, nil); err != nil {
					t.Fatalf("ExecuteTx: %v", err)
				}
			}
			var midRows, origRows []string
			for i := 1; i <= 30; i++ {
				midRows = append(midRows, fmt.Sprintf("('acme', %d, %d, %d)", i, (i%3)+1, i%3))
				origRows = append(origRows, fmt.Sprintf("('acme', %d, %d, %d, %d, %d)", i, i, i*10, (i%5)*10, i%2))
			}
			// Seed a tie on x = 10 so WHERE x = 10 ORDER BY x, w reads INDEX:w 0x01 reverse entries.
			origRows = append(origRows, "('acme', 31, 1, 10, 20, 0)")
			batchIn(t, p, tn,
				step("INSERT INTO rd_mid (ws, id, sh_id, tag) VALUES "+strings.Join(midRows, ", ")),
				step("INSERT INTO rd_orig (ws, id, mid_id, x, w, flag) VALUES "+strings.Join(origRows, ", ")),
			)

			logSeq := int64(0)
			tryConflictMeta := func(label string, txTenant tenant.Key, readSQL string, pageSize uint32, writeTenant tenant.Key, writeSQL string, wantConflict bool, entries []explainEntry) map[string]string {
				t.Helper()
				logSeq++
				err := p.Transaction(t.Context(), Begin{Tenant: txTenant, Cap: internalcap.MintLoopbackDataTx()}, func(tx *Interactive) (End, error) {
					if _, err := tx.Execute(Step{SQL: readSQL, PageSize: pageSize}); err != nil {
						return Rollback, err
					}
					if _, err := tx.Execute(Step{SQL: fmt.Sprintf("INSERT INTO rd_log (id) VALUES (%d)", logSeq)}); err != nil {
						return Rollback, err
					}
					if _, err := p.ExecuteTx(t.Context(), writeTenant, []Step{{SQL: writeSQL}}, nil, nil); err != nil {
						return Rollback, fmt.Errorf("write %q: %w", writeSQL, err)
					}
					return Commit, nil
				})
				de, isDE := errors.AsType[*dberr.Error](err)
				gotConflict := isDE && de.Reason() == reasons.TxConflict
				if err != nil && !gotConflict {
					t.Fatalf("%s: unexpected err %v", label, err)
				}
				if gotConflict != wantConflict {
					t.Fatalf("%s: conflict=%t, want %t (SQL=%q, write=%q)", label, gotConflict, wantConflict, readSQL, writeSQL)
				}
				if !gotConflict {
					return nil
				}
				meta := rdErrorMetadata(t, de)
				if len(entries) > 0 && !rdMetaMatchesEntry(meta, entries) {
					t.Fatalf("%s: TX_CONFLICT meta %v matches no EXPLAIN entry in %+v", label, meta, entries)
				}
				return meta
			}
			tryConflict := func(label string, txTenant tenant.Key, readSQL string, pageSize uint32, writeTenant tenant.Key, writeSQL string, wantConflict bool, entries []explainEntry) {
				t.Helper()
				_ = tryConflictMeta(label, txTenant, readSQL, pageSize, writeTenant, writeSQL, wantConflict, entries)
			}

			// 1. CANDIDATES runtime rule: new row outside candidates does not conflict; updating candidate w conflicts.
			const candSQL = "SELECT id FROM rd_orig WHERE (x > 0 OR w = 20) ORDER BY x, w"
			candEntries := readExplainEntries(t, p, tn, candSQL, 0)
			if len(candEntries) != 4 {
				t.Fatalf("candSQL EXPLAIN len=%d, want 4: %+v", len(candEntries), candEntries)
			}
			var foundCand bool
			for _, e := range candEntries {
				if e.keyName == "w" && len(e.rangeColumns) == 0 && e.readScope == "CANDIDATES" {
					foundCand = true
				}
			}
			if !foundCand {
				t.Fatalf("candSQL missing INDEX w () CANDIDATES: %+v", candEntries)
			}
			// Wait: because x > 0 OR w = 20 also has x > 0 (covers 10..300) and w = 20,
			// test a disjoint-value CANDIDATES statement: x = 10 ORDER BY x, w.
			const pureCandSQL = "SELECT id FROM rd_orig WHERE x = 10 ORDER BY x, w"
			pureCandEntries := readExplainEntries(t, p, tn, pureCandSQL, 0)
			if len(pureCandEntries) != 2 {
				t.Fatalf("pureCandSQL EXPLAIN len=%d, want 2: %+v", len(pureCandEntries), pureCandEntries)
			}
			if pureCandEntries[0].keyName != "w" || pureCandEntries[0].readScope != "CANDIDATES" {
				t.Fatalf("pureCandSQL[0] = %+v, want INDEX w () CANDIDATES", pureCandEntries[0])
			}
			// Inserting a new row with x = 9999, w = 9999 must commit (disjoint from x=10 and CANDIDATES read does not cover whole w).
			tryConflict("candidates_insert_disjoint", tn, pureCandSQL, 0, tn, "INSERT INTO rd_orig (ws, id, mid_id, x, w, flag) VALUES ('acme', 9001, 1, 9999, 9999, 0)", false, pureCandEntries)
			// Updating w on candidate row id=1 (tied on x=10 with id=31) must conflict via INDEX w ().
			wMeta := tryConflictMeta("candidates_update_candidate_w", tn, pureCandSQL, 0, tn, "UPDATE rd_orig SET w = 777 WHERE id = 1", true, pureCandEntries)
			if wMeta["keyType"] != "INDEX" || wMeta["keyName"] != "w" || wMeta["rangeColumns"] != "" {
				t.Fatalf("candidates_update_candidate_w meta = %v, want INDEX w ()", wMeta)
			}
			batchIn(t, p, tn, step("DELETE FROM rd_orig WHERE id = 9001"), step("UPDATE rd_orig SET w = 10 WHERE id = 1"))

			// 2. FULL runtime rule: unconditional ORDER BY x covers the entire index x so any inserted x conflicts.
			const fullSQL = "SELECT id FROM rd_orig ORDER BY x"
			fullEntries := readExplainEntries(t, p, tn, fullSQL, 0)
			if len(fullEntries) != 1 || fullEntries[0].keyName != "x" || fullEntries[0].readScope != "FULL" {
				t.Fatalf("fullSQL EXPLAIN = %+v, want single INDEX x () FULL", fullEntries)
			}
			tryConflict("full_insert_any", tn, fullSQL, 0, tn, "INSERT INTO rd_orig (ws, id, mid_id, x, w, flag) VALUES ('acme', 9002, 1, -999, 0, 0)", true, fullEntries)
			batchIn(t, p, tn, step("DELETE FROM rd_orig WHERE id = 9002"))

			// 3. Semi-joins: IN, EXISTS, and two semi-joins (with conflict check against EXPLAIN).
			for _, tc := range []struct {
				label string
				sql   string
				wantN int
			}{
				{"semi_in", "SELECT id FROM rd_orig WHERE x IN (SELECT k FROM rd_in1 WHERE tag = 1)", 4},
				{"semi_exists", "SELECT id FROM rd_orig WHERE EXISTS (SELECT 1 FROM rd_in1 WHERE k = rd_orig.x AND tag = 1)", 4},
				{"two_semis", "SELECT id FROM rd_orig WHERE x IN (SELECT k FROM rd_in1 WHERE tag = 1) AND x IN (SELECT k FROM rd_in2 WHERE tag = 1)", 6},
			} {
				es := readExplainEntries(t, p, tn, tc.sql, 0)
				if len(es) != tc.wantN {
					t.Fatalf("%s EXPLAIN len=%d, want %d: %+v", tc.label, len(es), tc.wantN, es)
				}
				tryConflict(tc.label+"_inner_write", tn, tc.sql, 0, tenant.Key{}, "INSERT INTO rd_in1 (id, k, tag) VALUES (9003, 999, 1)", true, es)
				batch(t, p, step("DELETE FROM rd_in1 WHERE id = 9003"))
			}

			// 4. 1-hop and 2-hop links (TENANT KEY -> SHARED) with unindexed UNIQUE target range.
			const linkSQL = "SELECT id FROM rd_orig WHERE flag = 1 AND mid.sh.ucode >= 20"
			linkEntries := readExplainEntries(t, p, tn, linkSQL, 0)
			if len(linkEntries) < 4 {
				t.Fatalf("linkSQL EXPLAIN len=%d, want >= 4: %+v", len(linkEntries), linkEntries)
			}
			// Gap check: target write with ucode=5 (outside ucode >= 20) does NOT conflict when pulled back,
			// or even on lazy probe since no seeded row links to ucode=5.
			tryConflict("link_unique_gap", tn, linkSQL, 0, tenant.Key{}, "INSERT INTO rd_sh (id, ucode) VALUES (9004, 5)", false, linkEntries)
			tryConflict("link_unique_match", tn, linkSQL, 0, tenant.Key{}, "INSERT INTO rd_sh (id, ucode) VALUES (9005, 25)", true, linkEntries)
			batch(t, p, step("DELETE FROM rd_sh WHERE id IN (9004, 9005)"))

			// 5. Lookahead key must-conflict & gap must-succeed on paginated IN ORDER BY.
			const pageSQL = "SELECT id, x FROM rd_orig WHERE x IN (10, 30) ORDER BY x, id"
			pageEntries := readExplainEntries(t, p, tn, pageSQL, 1)
			if len(pageEntries) != 1 || pageEntries[0].keyName != "x" || pageEntries[0].readScope != "RANGE" || !pageEntries[0].keyOrdered.AsBool() {
				t.Fatalf("pageSQL EXPLAIN = %+v, want single INDEX x (x) RANGE key_ordered=true", pageEntries)
			}
			// Gap x = 20 is strictly between 10 and 30 and must NOT conflict.
			tryConflict("page_in_gap", tn, pageSQL, 1, tn, "INSERT INTO rd_orig (ws, id, mid_id, x, w, flag) VALUES ('acme', 9006, 1, 20, 0, 0)", false, pageEntries)
			// Lookahead row (x=10, id=31) must conflict.
			tryConflict("page_in_lookahead", tn, pageSQL, 1, tn, "UPDATE rd_orig SET x = 35 WHERE id = 31", true, pageEntries)
			batchIn(t, p, tn, step("DELETE FROM rd_orig WHERE id = 9006"), step("UPDATE rd_orig SET x = 10 WHERE id = 31"))

			// Confirm rd_log received commits without leaving dangling state.
			var sk rdSink
			if err := p.Query(t.Context(), tn, "SELECT count(*) FROM rd_log", nil, &sk); err != nil {
				t.Fatalf("count rd_log: %v", err)
			}
			if sk.rows[0][0].AsInt64() == 0 {
				t.Fatal("expected at least one committed log row")
			}

			// Check table catalog lookup sanity for shared vs tenant keyspace separation.
			gv, err := p.storage.View()
			if err != nil {
				t.Fatal(err)
			}
			nt, found, err := catalog.Get(gv.Get).Name(catalog.PublicID, "rd_sh")
			_ = gv.Close()
			if err != nil || !found {
				t.Fatalf("lookup rd_sh: found=%t err=%v", found, err)
			}
			sp, err := tablekey.TableRowSpan(nt.ID, keyspace.NoTenant().Scope())
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.HasPrefix(sp.Start, keys.TableRow.Tag()) {
				t.Fatalf("unexpected rd_sh TableRowSpan prefix %x", sp.Start)
			}
		})
	}
}
