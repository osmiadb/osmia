package conformance

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// BitmapPK intersects primary-key IN (<query>), IN (<list>), range, and
// composite PK prefix predicates with single-column bitmap indexes across AND,
// OR, and NOT, and composite OrderByKey supports forward and backward key-order
// pagination when all PK columns share one direction.
func TestBitmapPKAndCompositeOrderByPK(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)

			cl.execDDL(t,
				sqlStep("CREATE TABLE allowed_k1 (k1 INT64, flag INT64, PRIMARY KEY (k1))"),
				sqlStep("CREATE TABLE items (k1 INT64, k2 INT64, s Nullable(STRING), n INT64, "+
					"PRIMARY KEY (k1, k2), INDEX (s), INDEX (n))"),
				sqlStep("CREATE TABLE items_plain (k1 INT64, k2 INT64, s Nullable(STRING), n INT64, "+
					"PRIMARY KEY (k1, k2))"),
			)
			const vals = " (k1, k2, s, n) VALUES " +
				"(1, 1, 'a', 10), (1, 2, 'b', 20), (1, 3, 'a', 30), " +
				"(2, 1, 'a', 10), (2, 2, NULL, 20), (2, 3, 'b', 10), " +
				"(3, 1, 'a', 30), (3, 2, 'c', 10), (3, 3, 'a', 20)"
			cl.batch(t,
				sqlStep("INSERT INTO allowed_k1 (k1, flag) VALUES (1, 1), (3, 1), (9, 0)"),
				sqlStep("INSERT INTO items"+vals),
				sqlStep("INSERT INTO items_plain"+vals),
			)
			rows := func(rs ...*osmiav1.Row) []*osmiav1.Row { return rs }

			// 1. EXPLAIN: PRIMARY_KEY precedes INDEX rows in key_name UTF-8 byte order.
			for _, tc := range []struct {
				sql  string
				want []*osmiav1.Row
			}{
				{
					sql:  "EXPLAIN SELECT k1, k2 FROM items WHERE k1 IN (SELECT k1 FROM allowed_k1 WHERE flag = 1) AND s = 'a'",
					// The IN is a semi-join: the rows of its query, or the
					// row of one key of allowed_k1.
					want: rows(readOf("items", "k1"), keyRead("items", "INDEX", "s", "s"), readOf("allowed_k1"), readOf("allowed_k1", "k1")),
				},
				{
					sql:  "EXPLAIN SELECT k1, k2 FROM items WHERE k1 = 1 AND k2 > 1 AND s = 'a'",
					want: rows(readOf("items", "k1", "k2"), keyRead("items", "INDEX", "s", "s")),
				},
				{
					sql:  "EXPLAIN SELECT k1, k2 FROM items WHERE k1 = 1 OR s = 'c'",
					want: rows(readOf("items", "k1"), keyRead("items", "INDEX", "s", "s")),
				},
				{
					sql:  "EXPLAIN SELECT k1, k2 FROM items WHERE NOT (k1 = 1) AND n = 10",
					want: rows(readOf("items", "k1"), keyRead("items", "INDEX", "n", "n")),
				},
			} {
				cl.checkBoth(t, tc.sql, nil, explainColumns, tc.want, true)
			}

			// 2. Result equivalence against plain mirror across BitmapPK forms and 3VL NOT.
			for _, suffix := range []string{
				"WHERE k1 IN (SELECT k1 FROM allowed_k1 WHERE flag = 1) AND s = 'a'",
				"WHERE k1 IN (1, 3) AND k2 >= 2 AND s = 'a'",
				"WHERE k1 = 1 AND k2 > 1 AND s = 'a'",
				"WHERE k1 = 1 OR s = 'c'",
				"WHERE NOT (k1 = 1) AND n = 10",
				"WHERE NOT (k1 BETWEEN 1 AND 2) AND s = 'a'",
				"WHERE NOT (k1 IN (1, NULL)) AND n = 10",
				"WHERE NOT (k1 IN (SELECT k1 FROM allowed_k1 WHERE flag = 99)) AND s = 'a'",
			} {
				rc, wantRes := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT k1 * 10 + k2 AS id FROM items_plain " + suffix})
				if rc.code != 0 {
					t.Fatalf("plain %q failed: %v", suffix, rc)
				}
				cl.checkBoth(t, "SELECT k1 * 10 + k2 AS id FROM items "+suffix, nil, cols("id", "INT64"), wantRes.GetRows(), false)
			}

			// 3. Composite OrderByKey pagination (ASC, DESC, leading prefix, and mixed fallback).
			for _, pq := range []struct {
				sql string
				ref string
			}{
				{
					sql: "SELECT k1 * 10 + k2 AS id FROM items WHERE s = 'a' ORDER BY k1 ASC, k2 ASC",
					ref: "SELECT k1 * 10 + k2 AS id FROM items_plain WHERE s = 'a' ORDER BY k1 ASC, k2 ASC",
				},
				{
					sql: "SELECT k1 * 10 + k2 AS id FROM items WHERE s = 'a' ORDER BY k1 DESC, k2 DESC",
					ref: "SELECT k1 * 10 + k2 AS id FROM items_plain WHERE s = 'a' ORDER BY k1 DESC, k2 DESC",
				},
				{
					sql: "SELECT k1 * 10 + k2 AS id FROM items WHERE k1 IN (1, 3) AND s = 'a' ORDER BY k1 DESC",
					ref: "SELECT k1 * 10 + k2 AS id FROM items_plain WHERE k1 IN (1, 3) AND s = 'a' ORDER BY k1 DESC, k2 DESC",
				},
				{
					sql: "SELECT k1 * 10 + k2 AS id FROM items WHERE s = 'a' ORDER BY k1 ASC, k2 DESC",
					ref: "SELECT k1 * 10 + k2 AS id FROM items_plain WHERE s = 'a' ORDER BY k1 ASC, k2 DESC",
				},
			} {
				verifyForwardBackwardPagination(t, cl, pq.sql, pq.ref, 2)
			}
		},
	})
}

// Bidirectional cross-link WHERE evaluates single-hop, multi-hop, composite
// links (with cross-product elimination), 0-bitmap-index UNIQUE targets,
// 3-valued NOT/IS NULL on nullable and partial-NULL composite links, and
// TENANT KEY -> SHARED links with exact SQL semantics.
func TestBidirectionalCrossLinkWhereAndMultiHop(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)

			cl.execDDL(t,
				// 0-bitmap-index target table with UNIQUE constraint.
				sqlStep("CREATE TABLE orgs (id INT64, code STRING, region STRING, PRIMARY KEY (id), UNIQUE (code))"),
				// Bitmap-indexed target tables.
				sqlStep("CREATE TABLE projects (id INT64, org_id Nullable(INT64), status Nullable(STRING), tags Array(STRING), "+
					"PRIMARY KEY (id), LINK org (org_id) TO orgs ENFORCED, INDEX (org_id), INDEX (status), INDEX (tags))"),
				sqlStep("CREATE TABLE milestones (p_id INT64, m_id INT64, status Nullable(STRING), "+
					"PRIMARY KEY (p_id, m_id), INDEX (status))"),
				// Child table with single-col nullable link, composite nullable link, and local bitmap index.
				sqlStep("CREATE TABLE tasks (id INT64, project_id Nullable(INT64), p_id Nullable(INT64), m_id Nullable(INT64), priority INT64, "+
					"PRIMARY KEY (id), LINK project (project_id) TO projects ENFORCED, LINK ms (p_id, m_id) TO milestones ENFORCED, INDEX (project_id), INDEX (p_id), INDEX (m_id), INDEX (priority))"),
				// 0-bitmap-index source table with PK-prefix link.
				sqlStep("CREATE TABLE proj_events (project_id INT64, seq INT64, note STRING, "+
					"PRIMARY KEY (project_id, seq), LINK project (project_id) TO projects ENFORCED)"),
				// Plain unindexed mirror tables for ground truth.
				sqlStep("CREATE TABLE orgs_p (id INT64, code STRING, region STRING, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE projects_p (id INT64, org_id Nullable(INT64), status Nullable(STRING), tags Array(STRING), PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE milestones_p (p_id INT64, m_id INT64, status Nullable(STRING), PRIMARY KEY (p_id, m_id))"),
				sqlStep("CREATE TABLE tasks_p (id INT64, project_id Nullable(INT64), p_id Nullable(INT64), m_id Nullable(INT64), priority INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE proj_events_p (project_id INT64, seq INT64, note STRING, PRIMARY KEY (project_id, seq))"),
				// TENANT KEY parent + child (tenant-scoped cross-link) and SHARED parent + child (Shard 0 cross-link).
				sqlStep("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
				sqlStep("CREATE TABLE t_plans (tenant_id tk_string, id INT64, tier STRING, PRIMARY KEY (id), INDEX (tier)) TENANT KEY (tenant_id)"),
				sqlStep("CREATE TABLE subs (tenant_id tk_string, id INT64, plan_id Nullable(INT64), active INT64, "+
					"PRIMARY KEY (id), LINK plan (plan_id) TO t_plans ENFORCED, INDEX (plan_id), INDEX (active)) TENANT KEY (tenant_id)"),
				sqlStep("CREATE TABLE sh_plans (id INT64, tier STRING, PRIMARY KEY (id), INDEX (tier)) SHARED"),
				sqlStep("CREATE TABLE sh_items (id INT64, plan_id Nullable(INT64), active INT64, "+
					"PRIMARY KEY (id), LINK plan (plan_id) TO sh_plans ENFORCED, INDEX (plan_id), INDEX (active)) SHARED"),
			)

			const (
				orgVals  = " (id, code, region) VALUES (1, 'acme', 'us'), (2, 'globex', 'eu'), (3, 'initech', 'ap')"
				projVals = " (id, org_id, status, tags) VALUES (1, 1, 'ACTIVE', ARRAY['x', 'y']), (2, 2, 'CLOSED', ARRAY['y']), (3, NULL, NULL, ARRAY[]), (4, 1, 'ACTIVE', ARRAY['z'])"
				msVals   = " (p_id, m_id, status) VALUES (1, 10, 'ACTIVE'), (2, 20, 'ACTIVE'), (1, 20, 'CLOSED'), (2, 10, NULL)"
				taskVals = " (id, project_id, p_id, m_id, priority) VALUES " +
					"(1, 1, 1, 10, 1), (2, 2, 2, 20, 2), (3, 3, 1, 20, 1), (4, NULL, 2, 10, 2), " +
					"(5, 4, 1, NULL, 1), (6, 1, NULL, 20, 3), (7, NULL, NULL, NULL, 1), (8, 2, 1, 10, 3)"
				evVals = " (project_id, seq, note) VALUES (1, 1, 'e1'), (1, 2, 'e2'), (2, 1, 'e3'), (3, 1, 'e4'), (4, 1, 'e5')"
			)
			cl.batch(t,
				sqlStep("INSERT INTO orgs"+orgVals),
				sqlStep("INSERT INTO orgs_p"+orgVals),
				sqlStep("INSERT INTO projects"+projVals),
				sqlStep("INSERT INTO projects_p"+projVals),
				sqlStep("INSERT INTO milestones"+msVals),
				sqlStep("INSERT INTO milestones_p"+msVals),
				sqlStep("INSERT INTO tasks"+taskVals),
				sqlStep("INSERT INTO tasks_p"+taskVals),
				sqlStep("INSERT INTO proj_events"+evVals),
				sqlStep("INSERT INTO proj_events_p"+evVals),
				sqlStep("INSERT INTO sh_plans (id, tier) VALUES (1, 'PRO'), (2, 'FREE')"),
				sqlStep("INSERT INTO sh_items (id, plan_id, active) VALUES (1, 1, 1), (2, 2, 1), (3, NULL, 1)"),
			)

			// Seed two distinct tenants with isolated rows.
			cl.batchIn(t, "tenant_a",
				sqlStep("INSERT INTO t_plans (id, tier) VALUES (1, 'PRO'), (2, 'FREE')"),
				sqlStep("INSERT INTO subs (id, plan_id, active) VALUES (1, 1, 1), (2, 2, 1), (3, NULL, 1)"),
			)
			cl.batchIn(t, "tenant_b",
				sqlStep("INSERT INTO t_plans (id, tier) VALUES (1, 'FREE'), (2, 'PRO')"),
				sqlStep("INSERT INTO subs (id, plan_id, active) VALUES (10, 1, 1), (11, 2, 1)"),
			)

			// 1. Single-hop, multi-hop, 0-bitmap UNIQUE target, composite cross-product,
			//    array has*, OR, NOT, and 3-valued IS NULL across nullable/partial-NULL links.
			queries := []struct {
				sql string
				ref string
			}{
				// Single-hop equality, IN, BETWEEN, has*.
				{
					sql: "SELECT t.id FROM tasks AS t WHERE t.project.status = 'ACTIVE'",
					ref: "SELECT t.id FROM tasks_p AS t WHERE EXISTS (SELECT 1 FROM projects_p AS p WHERE p.id = t.project_id AND p.status = 'ACTIVE')",
				},
				{
					sql: "SELECT t.id FROM tasks AS t WHERE t.project.status = 'ACTIVE' AND t.priority = 1",
					ref: "SELECT t.id FROM tasks_p AS t WHERE t.priority = 1 AND EXISTS (SELECT 1 FROM projects_p AS p WHERE p.id = t.project_id AND p.status = 'ACTIVE')",
				},
				{
					sql: "SELECT t.id FROM tasks AS t WHERE has(t.project.tags, 'y')",
					ref: "SELECT t.id FROM tasks_p AS t WHERE EXISTS (SELECT 1 FROM projects_p AS p WHERE p.id = t.project_id AND has(p.tags, 'y'))",
				},
				{
					sql: "SELECT t.id FROM tasks AS t WHERE has_any(t.project.tags, ARRAY['x', 'z'])",
					ref: "SELECT t.id FROM tasks_p AS t WHERE EXISTS (SELECT 1 FROM projects_p AS p WHERE p.id = t.project_id AND has_any(p.tags, ARRAY['x', 'z']))",
				},
				{
					sql: "SELECT t.id FROM tasks AS t WHERE has_all(t.project.tags, ARRAY['x', 'y'])",
					ref: "SELECT t.id FROM tasks_p AS t WHERE EXISTS (SELECT 1 FROM projects_p AS p WHERE p.id = t.project_id AND has_all(p.tags, ARRAY['x', 'y']))",
				},
				// Multi-hop (tasks -> projects -> orgs, where orgs has 0 bitmap indexes and UNIQUE(code)).
				{
					sql: "SELECT t.id FROM tasks AS t WHERE t.project.org.code = 'acme'",
					ref: "SELECT t.id FROM tasks_p AS t WHERE EXISTS (SELECT 1 FROM projects_p AS p WHERE p.id = t.project_id AND EXISTS (SELECT 1 FROM orgs_p AS o WHERE o.id = p.org_id AND o.code = 'acme'))",
				},
				{
					sql: "SELECT t.id FROM tasks AS t WHERE t.project.org.code IN ('acme', 'globex') AND t.priority >= 2",
					ref: "SELECT t.id FROM tasks_p AS t WHERE t.priority >= 2 AND EXISTS (SELECT 1 FROM projects_p AS p WHERE p.id = t.project_id AND EXISTS (SELECT 1 FROM orgs_p AS o WHERE o.id = p.org_id AND o.code IN ('acme', 'globex')))",
				},
				// Composite nullable link with |B_target|=2 ((1,10), (2,20)) and cross-product rows ((1,20), (2,10)).
				{
					sql: "SELECT t.id FROM tasks AS t WHERE t.ms.status = 'ACTIVE'",
					ref: "SELECT t.id FROM tasks_p AS t WHERE EXISTS (SELECT 1 FROM milestones_p AS m WHERE m.p_id = t.p_id AND m.m_id = t.m_id AND m.status = 'ACTIVE')",
				},
				// 3-valued NOT on nullable single-col and partial-NULL composite links:
				// excludes BOTH unset-link rows AND target NULL/UNKNOWN rows!
				{
					sql: "SELECT t.id FROM tasks AS t WHERE NOT (t.project.status = 'ACTIVE')",
					ref: "SELECT t.id FROM tasks_p AS t WHERE EXISTS (SELECT 1 FROM projects_p AS p WHERE p.id = t.project_id AND p.status IS NOT NULL AND NOT (p.status = 'ACTIVE'))",
				},
				{
					sql: "SELECT t.id FROM tasks AS t WHERE NOT (t.ms.status = 'ACTIVE')",
					ref: "SELECT t.id FROM tasks_p AS t WHERE EXISTS (SELECT 1 FROM milestones_p AS m WHERE m.p_id = t.p_id AND m.m_id = t.m_id AND m.status IS NOT NULL AND NOT (m.status = 'ACTIVE'))",
				},
				// 3-valued IS NULL on nullable single-col and partial-NULL composite links:
				// union of unset-link rows (full-NULL + partial-NULL) AND target col IS NULL rows!
				{
					sql: "SELECT t.id FROM tasks AS t WHERE t.project.status IS NULL",
					ref: "SELECT t.id FROM tasks_p AS t WHERE t.project_id IS NULL OR EXISTS (SELECT 1 FROM projects_p AS p WHERE p.id = t.project_id AND p.status IS NULL)",
				},
				{
					sql: "SELECT t.id FROM tasks AS t WHERE t.ms.status IS NULL",
					ref: "SELECT t.id FROM tasks_p AS t WHERE t.p_id IS NULL OR t.m_id IS NULL OR EXISTS (SELECT 1 FROM milestones_p AS m WHERE m.p_id = t.p_id AND m.m_id = t.m_id AND m.status IS NULL)",
				},
				{
					sql: "SELECT t.id FROM tasks AS t WHERE t.ms.p_id IS NULL",
					ref: "SELECT t.id FROM tasks_p AS t WHERE t.p_id IS NULL OR t.m_id IS NULL",
				},
				// OR combining cross-link and local bitmap predicates.
				{
					sql: "SELECT t.id FROM tasks AS t WHERE t.project.status = 'CLOSED' OR t.priority = 3",
					ref: "SELECT t.id FROM tasks_p AS t WHERE t.priority = 3 OR EXISTS (SELECT 1 FROM projects_p AS p WHERE p.id = t.project_id AND p.status = 'CLOSED')",
				},
				// 0-bitmap-index source table with PK-prefix link.
				{
					sql: "SELECT e.project_id * 10 + e.seq AS id FROM proj_events AS e WHERE e.project.status = 'ACTIVE'",
					ref: "SELECT e.project_id * 10 + e.seq AS id FROM proj_events_p AS e WHERE EXISTS (SELECT 1 FROM projects_p AS p WHERE p.id = e.project_id AND p.status = 'ACTIVE')",
				},
			}
			for _, q := range queries {
				rc, wantRes := cl.query(t, &osmiav1.QueryRequest{Sql: q.ref})
				if rc.code != 0 {
					t.Fatalf("ref %q failed: %v", q.ref, rc)
				}
				cl.checkBoth(t, q.sql, nil, cols("id", "INT64"), wantRes.GetRows(), false)
			}

			// 2. Tenant-scoped cross-link WHERE (tenant_a and tenant_b have inverted plan tiers)
			//    and SHARED cross-link WHERE read from a tenanted request.
			rcA, resA := cl.query(t, &osmiav1.QueryRequest{Tenant: tenantKey("tenant_a"), Sql: "SELECT s.id FROM subs AS s WHERE s.plan.tier = 'PRO' AND s.active = 1"})
			if rcA.code != 0 {
				t.Fatalf("tenant_a query failed: %v", rcA)
			}
			if got := rowInt64s(resA.GetRows(), 0); !slices.Equal(got, []int64{1}) {
				t.Errorf("tenant_a cross-link = %v, want [1]", got)
			}
			rcB, resB := cl.query(t, &osmiav1.QueryRequest{Tenant: tenantKey("tenant_b"), Sql: "SELECT s.id FROM subs AS s WHERE s.plan.tier = 'PRO' AND s.active = 1"})
			if rcB.code != 0 {
				t.Fatalf("tenant_b query failed: %v", rcB)
			}
			if got := rowInt64s(resB.GetRows(), 0); !slices.Equal(got, []int64{11}) {
				t.Errorf("tenant_b cross-link = %v, want [11]", got)
			}
			rcSh, resSh := cl.query(t, &osmiav1.QueryRequest{Tenant: tenantKey("tenant_a"), Sql: "SELECT i.id FROM sh_items AS i WHERE i.plan.tier = 'PRO' AND i.active = 1"})
			if rcSh.code != 0 {
				t.Fatalf("tenanted SHARED cross-link query failed: %v", rcSh)
			}
			if got := rowInt64s(resSh.GetRows(), 0); !slices.Equal(got, []int64{1}) {
				t.Errorf("tenanted SHARED cross-link = %v, want [1]", got)
			}
		},
	})
}

// When |B_target| has 50,000+ matching rows and a query stops early at LIMIT
// inside a write transaction, the lazy-probe branch avoids pulling back all
// 50,000+ target keys so OCC read_record stays well under 4 MiB and commits
// without TX_TOO_LARGE.
func TestCrossLinkLargeTargetLazyProbeLimitStaysUnderReadRecordLimit(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("loading 50k target rows exercises the lazy-probe OCC bound identically across transports"),
		config: InMemoryOnly("in-memory keeps 50k-row setup fast while exercising the full OCC read_record accounting"),
		send:   BatchOnly("batch ExecuteTx validates and commits the full read_record against the 4 MiB limit"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)

			cl.execDDL(t,
				sqlStep("CREATE TABLE big_targets (id STRING, flag INT64, PRIMARY KEY (id), INDEX (flag))"),
				sqlStep("CREATE TABLE children (id INT64, target_id STRING, bucket INT64, "+
					"PRIMARY KEY (id), LINK target (target_id) TO big_targets ENFORCED, INDEX (target_id), INDEX (bucket))"),
				sqlStep("CREATE TABLE audit (id INT64, PRIMARY KEY (id))"),
			)

			// Insert 50,000 matching target rows (flag = 1) with wide PKs so pulling back
			// all 50,000 target keys would exceed the 4 MiB read_record limit (TX_TOO_LARGE).
			const (
				totalTargets = 50000
				chunk        = 1000
			)
			keyOf := func(i int) string {
				return fmt.Sprintf("target-key-padding-000000000000000-%06d", i)
			}
			for base := 1; base <= totalTargets; base += chunk {
				var b strings.Builder
				b.WriteString("INSERT INTO big_targets (id, flag) VALUES ")
				for i := 0; i < chunk; i++ {
					if i > 0 {
						b.WriteByte(',')
					}
					fmt.Fprintf(&b, "('%s',1)", keyOf(base+i))
				}
				cl.batch(t, sqlStep(b.String()))
			}
			// Insert 20 child rows pointing to matching targets.
			var cb strings.Builder
			cb.WriteString("INSERT INTO children (id, target_id, bucket) VALUES ")
			for i := 1; i <= 20; i++ {
				if i > 1 {
					cb.WriteByte(',')
				}
				bucket := 1
				if i > 5 {
					bucket = 2
				}
				fmt.Fprintf(&cb, "(%d,'%s',%d)", i, keyOf(i*1000), bucket)
			}
			cl.batch(t, sqlStep(cb.String()))

			// Case 1: small B_local (bucket = 1, 5 rows) vs |B_target| = 50,000 + LIMIT 3 inside a write tx.
			res1 := cl.batch(t,
				sqlStep("SELECT c.id FROM children AS c WHERE c.bucket = 1 AND c.target.flag = 1 LIMIT 3"),
				sqlStep("INSERT INTO audit (id) VALUES (1)"),
			)
			if got := len(res1[0].GetRows().GetRows()); got != 3 {
				t.Fatalf("small B_local lazy probe returned %d rows, want 3", got)
			}

			// Case 2: NO other local filter (localBM == nil) vs |B_target| = 50,000 + LIMIT 5 inside a write tx.
			res2 := cl.batch(t,
				sqlStep("SELECT c.id FROM children AS c WHERE c.target.flag = 1 LIMIT 5"),
				sqlStep("INSERT INTO audit (id) VALUES (2)"),
			)
			if got := len(res2[0].GetRows().GetRows()); got != 5 {
				t.Fatalf("no-local-filter lazy probe returned %d rows, want 5", got)
			}
		},
	})
}

// 1-hop key-ordered cursor pagination on ORDER BY s.<link>.<col> merges
// unset-link rows and target NULL rows into one NULL group, tie-breaks equal
// parents and NULLs by S's PK in ORDER BY's direction, and traverses forward
// and backward consistently across all sort and NULL orderings.
func TestCrossLinkCursorPagination(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)

			cl.execDDL(t,
				sqlStep("CREATE TABLE projects (id INT64, name Nullable(STRING), PRIMARY KEY (id), INDEX (name))"),
				sqlStep("CREATE TABLE milestones (p_id INT64, m_id INT64, label Nullable(STRING), PRIMARY KEY (p_id, m_id), INDEX (label))"),
				sqlStep("CREATE TABLE tasks (id INT64, project_id Nullable(INT64), p_id Nullable(INT64), m_id Nullable(INT64), tag INT64, "+
					"PRIMARY KEY (id), LINK project (project_id) TO projects ENFORCED, LINK ms (p_id, m_id) TO milestones ENFORCED, INDEX (project_id), INDEX (p_id), INDEX (m_id), INDEX (tag))"),
				// Unindexed mirror tables so reference queries execute via full PK scan + Sort, never CrossLinkOrder.
				sqlStep("CREATE TABLE projects_p (id INT64, name Nullable(STRING), PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE milestones_p (p_id INT64, m_id INT64, label Nullable(STRING), PRIMARY KEY (p_id, m_id))"),
				sqlStep("CREATE TABLE tasks_p (id INT64, project_id Nullable(INT64), p_id Nullable(INT64), m_id Nullable(INT64), tag INT64, "+
					"PRIMARY KEY (id), LINK project (project_id) TO projects_p ENFORCED, LINK ms (p_id, m_id) TO milestones_p ENFORCED, INDEX (project_id), INDEX (p_id), INDEX (m_id))"),
			)
			const (
				pVals = " (id, name) VALUES (1, 'Beta'), (2, 'Alpha'), (3, NULL), (4, 'Beta'), (5, NULL), (6, 'Gamma')"
				mVals = " (p_id, m_id, label) VALUES (1, 10, 'M2'), (2, 20, 'M1'), (3, 30, NULL)"
				tVals = " (id, project_id, p_id, m_id, tag) VALUES " +
					"(1, 1, 1, 10, 1), (2, NULL, NULL, NULL, 1), (3, 3, 3, 30, 1), (4, 4, 2, 20, 1), " +
					"(5, 2, 1, NULL, 1), (6, NULL, NULL, 20, 2), (7, 5, 1, 10, 1), (8, 1, 2, 20, 2), " +
					"(9, 6, 3, 30, 1), (10, 2, 1, 10, 1)"
			)
			cl.batch(t,
				sqlStep("INSERT INTO projects"+pVals),
				sqlStep("INSERT INTO projects_p"+pVals),
				sqlStep("INSERT INTO milestones"+mVals),
				sqlStep("INSERT INTO milestones_p"+mVals),
				sqlStep("INSERT INTO tasks"+tVals),
				sqlStep("INSERT INTO tasks_p"+tVals),
			)

			// 1. Target bitmap-indexed column ORDER BY s.project.name across all 4 orderings,
			//    with and without WHERE bounds on the ordered column and local column.
			for _, pq := range []struct {
				sql string
				ref string
			}{
				{
					sql: "SELECT t.id FROM tasks AS t ORDER BY t.project.name ASC NULLS LAST",
					ref: "SELECT t.id FROM tasks_p AS t ORDER BY t.project.name ASC NULLS LAST, t.id ASC",
				},
				{
					sql: "SELECT t.id FROM tasks AS t ORDER BY t.project.name ASC NULLS FIRST",
					ref: "SELECT t.id FROM tasks_p AS t ORDER BY t.project.name ASC NULLS FIRST, t.id ASC",
				},
				{
					sql: "SELECT t.id FROM tasks AS t ORDER BY t.project.name DESC NULLS FIRST",
					ref: "SELECT t.id FROM tasks_p AS t ORDER BY t.project.name DESC NULLS FIRST, t.id DESC",
				},
				{
					sql: "SELECT t.id FROM tasks AS t ORDER BY t.project.name DESC NULLS LAST",
					ref: "SELECT t.id FROM tasks_p AS t ORDER BY t.project.name DESC NULLS LAST, t.id DESC",
				},
				{
					sql: "SELECT t.id FROM tasks AS t WHERE t.project.name >= 'Alpha' AND t.project.name <= 'Beta' AND t.tag = 1 ORDER BY t.project.name ASC",
					ref: "SELECT t.id FROM tasks_p AS t WHERE t.project.name >= 'Alpha' AND t.project.name <= 'Beta' AND t.tag = 1 ORDER BY t.project.name ASC NULLS LAST, t.id ASC",
				},
				{
					sql: "SELECT t.id FROM tasks AS t WHERE t.project.name IS NULL ORDER BY t.project.name ASC",
					ref: "SELECT t.id FROM tasks_p AS t WHERE t.project.name IS NULL ORDER BY t.project.name ASC NULLS LAST, t.id ASC",
				},
				// 2. Target leading-PK column on nullable composite link (PK shortcut dual-NULL merge).
				{
					sql: "SELECT t.id FROM tasks AS t ORDER BY t.ms.p_id ASC NULLS FIRST",
					ref: "SELECT t.id FROM tasks_p AS t ORDER BY t.ms.p_id ASC NULLS FIRST, t.id ASC",
				},
				{
					sql: "SELECT t.id FROM tasks AS t ORDER BY t.ms.p_id DESC NULLS LAST",
					ref: "SELECT t.id FROM tasks_p AS t ORDER BY t.ms.p_id DESC NULLS LAST, t.id DESC",
				},
				// 3. Target bitmap-indexed column across composite nullable link (partial-NULLs merge into NULL group).
				{
					sql: "SELECT t.id FROM tasks AS t ORDER BY t.ms.label ASC NULLS LAST",
					ref: "SELECT t.id FROM tasks_p AS t ORDER BY t.ms.label ASC NULLS LAST, t.id ASC",
				},
			} {
				verifyForwardBackwardPagination(t, cl, pq.sql, pq.ref, 2)
				verifyForwardBackwardPagination(t, cl, pq.sql, pq.ref, 3)
			}
		},
	})
}

// Static EXPLAIN orders PRIMARY_KEY before INDEX rows in key_name UTF-8 byte
// order per read and per link hop independently of row counts or parameter
// values, and TX_CONFLICT metadata matches EXPLAIN on every execution branch.
func TestCrossLinkExplainOrderingAndConflictParity(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   InteractiveOnly("interactive transactions inspect exact TX_CONFLICT metadata per concurrent mutation"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)

			cl.execDDL(t,
				sqlStep("CREATE TABLE projects (id INT64, status STRING, tier STRING, PRIMARY KEY (id), INDEX (status), INDEX (tier))"),
				sqlStep("CREATE TABLE tasks (id INT64, project_id INT64, bucket INT64, "+
					"PRIMARY KEY (id), LINK project (project_id) TO projects ENFORCED, INDEX (project_id), INDEX (bucket))"),
				sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))"),
			)

			const qSQL = "SELECT t.id, t.project.tier FROM tasks AS t WHERE t.bucket = $p1 AND t.project.status = $p2"
			wantExplain := []*osmiav1.Row{
				// Base table tasks: INDEX bucket (bucket), INDEX project_id (project_id) in UTF-8 byte order.
				keyReadAs("t", "tasks", "INDEX", "bucket", "bucket"),
				keyReadAs("t", "tasks", "INDEX", "project_id", "project_id"),
				// Link hop t.project: PRIMARY_KEY (id) first, then INDEX status (status).
				readAs("t.project", "projects", "id"),
				keyReadAs("t.project", "projects", "INDEX", "status", "status"),
			}

			// EXPLAIN on empty tables.
			cl.checkBoth(t, "EXPLAIN "+qSQL, []*osmiav1.Value{int64Value(1), stringValue("ACTIVE")}, explainColumns, wantExplain, true)

			// Seed data so |B_target| << |B_local| (pull-back branch: 1 ACTIVE project, 10 tasks in bucket 1)
			// AND |B_local| << |B_target| (lazy-probe branch: 20 BULK projects, 1 task in bucket 2).
			cl.batch(t, sqlStep("INSERT INTO projects (id, status, tier) VALUES (1, 'ACTIVE', 'PRO')"))
			for i := 2; i <= 21; i++ {
				cl.batch(t, sqlStep(fmt.Sprintf("INSERT INTO projects (id, status, tier) VALUES (%d, 'BULK', 'STD')", i)))
			}
			for i := 1; i <= 10; i++ {
				cl.batch(t, sqlStep(fmt.Sprintf("INSERT INTO tasks (id, project_id, bucket) VALUES (%d, 1, 1)", i)))
			}
			cl.batch(t, sqlStep("INSERT INTO tasks (id, project_id, bucket) VALUES (100, 2, 2)"))

			// EXPLAIN must remain strictly identical across both runtime parameter / cardinality regimes!
			cl.checkBoth(t, "EXPLAIN "+qSQL, []*osmiav1.Value{int64Value(1), stringValue("ACTIVE")}, explainColumns, wantExplain, true)
			cl.checkBoth(t, "EXPLAIN "+qSQL, []*osmiav1.Value{int64Value(2), stringValue("BULK")}, explainColumns, wantExplain, true)

			// Allowed (objectName, keyType, keyName, rangeColumns, path) tuples from EXPLAIN.
			explainMatches := func(meta map[string]string) bool {
				for _, er := range wantExplain {
					obj := er.Values[1].GetStringValue() + "." + er.Values[2].GetStringValue()
					kt := er.Values[3].GetStringValue()
					kn := er.Values[4].GetStringValue()
					var rcols []string
					for _, v := range er.Values[5].GetArrayValue().GetValues() {
						rcols = append(rcols, v.GetStringValue())
					}
					path := er.Values[6].GetStringValue()
					if meta["objectName"] == obj &&
						meta["keyType"] == kt &&
						meta["keyName"] == kn &&
						meta["rangeColumns"] == strings.Join(rcols, ",") &&
						meta["path"] == path {
						return true
					}
				}
				return false
			}

			// Verify TX_CONFLICT metadata matches EXPLAIN on BOTH branches:
			// Branch A: pull-back (bucket=1, status='ACTIVE'), concurrent write inserts a new ACTIVE project.
			txA1 := cl.begin(t, &osmiav1.BeginTx{})
			txA1.run(t, sqlStep(qSQL, int64Value(1), stringValue("ACTIVE")))
			txA1.run(t, sqlStep("INSERT INTO log (id) VALUES (1)"))
			cl.batch(t, sqlStep("INSERT INTO projects (id, status, tier) VALUES (50, 'ACTIVE', 'PRO')"))
			got1 := txA1.commit(t)
			if got1.reason != "TX_CONFLICT" {
				t.Fatalf("pull-back branch commit = %v, want TX_CONFLICT", got1)
			}
			if !explainMatches(got1.metadata) {
				t.Errorf("pull-back TX_CONFLICT metadata %v not in EXPLAIN rows", got1.metadata)
			}

			// Branch B: lazy-probe (bucket=2, status='BULK'), concurrent write inserts a new BULK project.
			txA2 := cl.begin(t, &osmiav1.BeginTx{})
			txA2.run(t, sqlStep(qSQL, int64Value(2), stringValue("BULK")))
			txA2.run(t, sqlStep("INSERT INTO log (id) VALUES (2)"))
			cl.batch(t, sqlStep("INSERT INTO projects (id, status, tier) VALUES (51, 'BULK', 'STD')"))
			got2 := txA2.commit(t)
			if got2.reason != "TX_CONFLICT" {
				t.Fatalf("lazy-probe branch commit = %v, want TX_CONFLICT", got2)
			}
			if !explainMatches(got2.metadata) {
				t.Errorf("lazy-probe TX_CONFLICT metadata %v not in EXPLAIN rows", got2.metadata)
			}
		},
	})
}

// Short-circuit evaluation order guarantees that rows excluded by WHERE, LIMIT,
// or pagination neither raise runtime errors in SELECT-list expressions nor
// record target OCC conflicts, and untaken CASE branches are never evaluated.
func TestFinalizedBatchingAndShortCircuitEvaluationOrder(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   InteractiveOnly("interactive transactions verify excluded-row OCC non-conflict alongside short-circuit errors"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)

			cl.execDDL(t,
				sqlStep("CREATE TABLE projects (id INT64, name STRING, denom INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE tasks (id INT64, project_id INT64, denom INT64, flag INT64, "+
					"PRIMARY KEY (id), LINK project (project_id) TO projects ENFORCED, INDEX (project_id))"),
				sqlStep("CREATE TABLE subtasks (task_id INT64, seq INT64, val INT64, PRIMARY KEY (task_id, seq))"),
				sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))"),
			)
			cl.batch(t,
				sqlStep("INSERT INTO projects (id, name, denom) VALUES (1, 'P1', 2), (2, 'P2', 1), (3, 'P3', 0)"),
				sqlStep("INSERT INTO tasks (id, project_id, denom, flag) VALUES (1, 1, 2, 1), (2, 2, 1, 0), (3, 3, 0, 1)"),
				sqlStep("INSERT INTO subtasks (task_id, seq, val) VALUES (1, 1, 10), (2, 1, 20), (3, 1, 0)"),
			)

			// 1. Row 3 has denom = 0 (and project 3 has denom = 0), but LIMIT 2 excludes row 3:
			//    must succeed with no DIVISION_BY_ZERO and return rows 1 and 2 with multi-field projection + correlated ARRAY.
			rc, res := cl.query(t, &osmiav1.QueryRequest{
				Sql: "SELECT t.id, 10 / t.denom AS q, 10 / t.project.denom AS pq, t.project.(id, name) AS p, " +
					"ARRAY(SELECT 10 / st.val FROM subtasks AS st WHERE st.task_id = t.id) AS subq " +
					"FROM tasks AS t ORDER BY t.id ASC LIMIT 2",
			})
			if rc.code != 0 {
				t.Fatalf("LIMIT 2 query failed: %v", rc)
			}
			if got := rowInt64s(res.GetRows(), 0); !slices.Equal(got, []int64{1, 2}) {
				t.Fatalf("LIMIT 2 ids = %v, want [1 2]", got)
			}

			// 2. Paginated page 1 (page_size = 2) excludes row 3: no DIVISION_BY_ZERO.
			out, pageRes := queryPage(t, cl, &osmiav1.QueryRequest{
				Sql:      "SELECT t.id, 10 / t.denom AS q, t.project.name FROM tasks AS t ORDER BY t.id ASC",
				PageSize: 2,
			})
			if out.code != 0 {
				t.Fatalf("page 1 failed: %v", out)
			}
			if got := rowInt64s(pageRes.GetRows(), 0); !slices.Equal(got, []int64{1, 2}) {
				t.Fatalf("page 1 ids = %v, want [1 2]", got)
			}

			// 3. CASE short-circuit: row 2 has flag = 0 so ELSE branch is untaken;
			//    modifying project 2 concurrently does NOT conflict when row 2 never follows t.project.
			tx := cl.begin(t, &osmiav1.BeginTx{})
			tx.run(t, sqlStep("SELECT t.id, CASE WHEN t.flag = 0 THEN 'skip' ELSE t.project.name END AS label FROM tasks AS t WHERE t.id <= 2 ORDER BY t.id ASC LIMIT 2"))
			tx.run(t, sqlStep("INSERT INTO log (id) VALUES (1)"))
			// Mutate project 2 (untaken CASE branch) AND project 3 (excluded by LIMIT/WHERE).
			cl.batch(t,
				sqlStep("UPDATE projects SET name = 'P2_updated' WHERE id = 2"),
				sqlStep("UPDATE projects SET name = 'P3_updated' WHERE id = 3"),
			)
			if got := tx.commit(t); got.code != 0 {
				t.Fatalf("commit after modifying untaken/excluded targets = %v, want success", got)
			}
		},
	})
}

func verifyForwardBackwardPagination(t *testing.T, cl *client, sql, ref string, pageSize uint32) {
	t.Helper()
	rc, wantRes := cl.query(t, &osmiav1.QueryRequest{Sql: ref})
	if rc.code != 0 {
		t.Fatalf("ref query %q failed: %v", ref, rc)
	}
	wantIDs := rowInt64s(wantRes.GetRows(), 0)

	var fwdIDs []int64
	var tok, lastPrev string
	var lastPage []int64
	for page := 0; ; page++ {
		out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: pageSize, PageToken: tok})
		if out.code != 0 {
			t.Fatalf("forward %q page %d failed: %v", sql, page, out)
		}
		ids := rowInt64s(res.GetRows(), 0)
		fwdIDs = append(fwdIDs, ids...)
		lastPrev = res.GetPrevPageToken()
		lastPage = ids
		if res.GetNextPageToken() == "" {
			break
		}
		tok = res.GetNextPageToken()
	}
	if !slices.Equal(fwdIDs, wantIDs) {
		t.Errorf("forward pagination (size=%d) of %q = %v, want %v", pageSize, sql, fwdIDs, wantIDs)
	}

	revPages := [][]int64{lastPage}
	for tok = lastPrev; tok != ""; {
		out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: pageSize, PageToken: tok})
		if out.code != 0 {
			t.Fatalf("backward %q failed: %v", sql, out)
		}
		revPages = append(revPages, rowInt64s(res.GetRows(), 0))
		tok = res.GetPrevPageToken()
	}
	var bwdIDs []int64
	for i := len(revPages) - 1; i >= 0; i-- {
		bwdIDs = append(bwdIDs, revPages[i]...)
	}
	if !slices.Equal(bwdIDs, wantIDs) {
		t.Errorf("backward pagination (size=%d) of %q = %v, want %v", pageSize, sql, bwdIDs, wantIDs)
	}
}
