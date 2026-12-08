package conformance

import (
	"fmt"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
)

func wantTableLinkRefViolation(table, link string) failure {
	return failure{
		code:     connect.CodeFailedPrecondition,
		reason:   "REFERENCE_VIOLATION",
		metadata: map[string]string{"table": table, "link": link},
	}
}

func wantTableLinkDependents(link string) failure {
	return failure{
		code:     connect.CodeFailedPrecondition,
		reason:   "DEPENDENTS_EXIST",
		metadata: map[string]string{"objectType": "link", "objectName": link},
	}
}

// TestCompositeLinksWriteIntegrityAndPartialNull verifies single and
// column-sharing composite LINK write-time RESTRICT integrity across INSERT,
// UPDATE, ON CONFLICT DO UPDATE, DELETE, PK-updating UPDATE, TRUNCATE TABLE,
// partial-NULL handling, tenanted links + PURGE TENANT, and restart durability.
func TestCompositeLinksWriteIntegrityAndPartialNull(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)

			cl.execDDL(t, linkSteps(
				"CREATE TABLE milestones (org INT64, seq INT64, title STRING, PRIMARY KEY (org, seq))",
				"CREATE TABLE tasks (id INT64, org Nullable(INT64), primary_seq Nullable(INT64), backup_seq Nullable(INT64), PRIMARY KEY (id), LINK primary_ms (org, primary_seq) TO milestones, LINK backup_ms (org, backup_seq) TO milestones)",
				"CREATE TABLE ms_items (org INT64, seq INT64, item_no INT64, PRIMARY KEY (org, seq, item_no), LINK ms (org, seq) TO milestones)",
			)...)

			cl.batch(t, linkSteps(
				"INSERT INTO milestones (org, seq, title) VALUES (1, 10, 'm1-10'), (1, 20, 'm1-20'), (2, 10, 'm2-10')",
				// Partial NULLs skip target verification completely.
				"INSERT INTO tasks (id, org, primary_seq, backup_seq) VALUES (1, NULL, 999, NULL), (2, 999, NULL, NULL), (3, 1, 10, NULL), (4, 1, 20, 10), (5, 2, 10, NULL)",
				"INSERT INTO ms_items (org, seq, item_no) VALUES (1, 10, 1)",
			)...)

			// Missing target on all-non-NULL INSERT, UPDATE, ON CONFLICT DO UPDATE -> REFERENCE_VIOLATION (table & link).
			cl.fails(t, wantTableLinkRefViolation("public.tasks", "primary_ms"),
				sqlStep("INSERT INTO tasks (id, org, primary_seq, backup_seq) VALUES (10, 1, 99, NULL)"))
			cl.fails(t, wantTableLinkRefViolation("public.tasks", "backup_ms"),
				sqlStep("INSERT INTO tasks (id, org, primary_seq, backup_seq) VALUES (10, 1, 10, 99)"))
			cl.fails(t, wantTableLinkRefViolation("public.tasks", "primary_ms"),
				sqlStep("UPDATE tasks SET primary_seq = 99 WHERE id = 3"))
			cl.fails(t, wantTableLinkRefViolation("public.tasks", "backup_ms"),
				sqlStep("INSERT INTO tasks (id, org, primary_seq, backup_seq) VALUES (3, 1, 10, 10) ON CONFLICT (id) DO UPDATE SET backup_seq = 99"))
			cl.fails(t, wantTableLinkRefViolation("public.ms_items", "ms"),
				sqlStep("INSERT INTO ms_items (org, seq, item_no) VALUES (2, 20, 1)"))

			// Partial NULL on UPDATE and ON CONFLICT DO UPDATE succeeds.
			cl.batch(t, linkSteps(
				"UPDATE tasks SET primary_seq = NULL WHERE id = 3",
				"INSERT INTO tasks (id, org, primary_seq, backup_seq) VALUES (3, 1, 10, NULL) ON CONFLICT (id) DO UPDATE SET backup_seq = NULL",
			)...)

			// Deleting milestone (2, 20) doesn't exist; insert (2, 20) and verify non-overlapping children
			// (org=2,seq=10) and (org=1,seq=20) do NOT block deleting (2, 20) -> proves exact bitmap intersection!
			cl.batch(t,
				sqlStep("INSERT INTO milestones (org, seq, title) VALUES (2, 20, 'unused')"),
				sqlStep("DELETE FROM milestones WHERE org = 2 AND seq = 20"),
			)

			// Deleting or PK-updating referenced milestone fails with DEPENDENTS_EXIST (objectType=link).
			cl.fails(t, wantTableLinkDependents("tasks.primary_ms"),
				sqlStep("DELETE FROM milestones WHERE org = 1 AND seq = 20"))
			cl.fails(t, wantTableLinkDependents("tasks.primary_ms"),
				sqlStep("UPDATE milestones SET seq = 21 WHERE org = 1 AND seq = 20"))
			cl.fails(t, wantTableLinkDependents("tasks.backup_ms"),
				sqlStep("DELETE FROM ms_items WHERE org = 1 AND seq = 10"),
				sqlStep("DELETE FROM milestones WHERE org = 1 AND seq = 10"))

			// TRUNCATE TABLE parent fails unless children are truncated first in the same tx.
			cl.fails(t, wantTableLinkDependents("tasks.primary_ms"), sqlStep("TRUNCATE TABLE milestones"))
			cl.batch(t, linkSteps("TRUNCATE TABLE ms_items", "TRUNCATE TABLE tasks", "TRUNCATE TABLE milestones")...)

			// Tenanted composite LINK: stays within tenant; PURGE TENANT bypasses links.
			cl.execDDL(t, linkSteps(
				"CREATE TABLE t_parents (tid STRING, a INT64, b INT64, TENANT KEY (tid), PRIMARY KEY (a, b))",
				"CREATE TABLE t_children (tid STRING, id INT64, pa INT64, pb INT64, TENANT KEY (tid), PRIMARY KEY (id), LINK p (pa, pb) TO t_parents)",
			)...)
			cl.batchIn(t, "t1", sqlStep("INSERT INTO t_parents (tid, a, b) VALUES ('t1', 1, 2)"))
			cl.batchIn(t, "t2", sqlStep("INSERT INTO t_parents (tid, a, b) VALUES ('t2', 3, 4)"))
			cl.failsIn(t, "t1", wantTableLinkRefViolation("public.t_children", "p"),
				sqlStep("INSERT INTO t_children (tid, id, pa, pb) VALUES ('t1', 1, 3, 4)"))
			cl.batchIn(t, "t1", sqlStep("INSERT INTO t_children (tid, id, pa, pb) VALUES ('t1', 1, 1, 2)"))
			cl.failsIn(t, "t1", wantTableLinkDependents("t_children.p"),
				sqlStep("DELETE FROM t_parents WHERE a = 1 AND b = 2"))
			cl.batchIn(t, "t1", sqlStep("PURGE TENANT 't1'"))

			if c.configuration == configSingleNode {
				s = s.restart(t)
				cl = newClient(t, s, c.entryPoint)
				cl.checkQueryIn(t, "t2", "SELECT a, b FROM t_parents",
					[]*osmiav1.Column{{Name: "a", Type: "INT64"}, {Name: "b", Type: "INT64"}},
					[]*osmiav1.Row{values(int64Value(3), int64Value(4))}, false)
			}
		},
	})
}

// TestCompositeLinksAutoIndexesSystemViewsAndExplain verifies PK-prefix 0-auto-index
// vs shared per-column bitmap auto-indexes, system.indexes.{is_explicit,is_link_auto},
// system.links, EXPLAIN check rows, ADD/DROP LINK and DROP INDEX sharing semantics,
// mandatory cycle rejection vs nullable cycle, cross-shard rejection, and 64-item limits.
func TestCompositeLinksAutoIndexesSystemViewsAndExplain(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("tests DDL, system views, and EXPLAIN"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)

			cl.execDDL(t, linkSteps(
				"CREATE TABLE parents (a INT64, b INT64, PRIMARY KEY (a, b))",
				"CREATE TABLE pk_child (a INT64, b INT64, seq INT64, PRIMARY KEY (a, b, seq), LINK p (a, b) TO parents)",
				"CREATE TABLE idx_child (id INT64, a INT64, b1 INT64, b2 INT64, PRIMARY KEY (id), INDEX (a), LINK l1 (a, b1) TO parents, LINK l2 (a, b2) TO parents)",
			)...)

			// PK-prefix child has 0 indexes; idx_child has 3 physical indexes with accurate is_explicit / is_link_auto.
			cl.checkBoth(t, "SELECT table_name, column_name, is_explicit, is_link_auto FROM system.indexes WHERE table_name IN ('pk_child', 'idx_child') ORDER BY table_name, column_name", nil,
				[]*osmiav1.Column{
					{Name: "table_name", Type: "STRING"},
					{Name: "column_name", Type: "STRING"},
					{Name: "is_explicit", Type: "BOOL"},
					{Name: "is_link_auto", Type: "BOOL"},
				},
				[]*osmiav1.Row{
					values(stringValue("idx_child"), stringValue("a"), boolValue(true), boolValue(true)),
					values(stringValue("idx_child"), stringValue("b1"), boolValue(false), boolValue(true)),
					values(stringValue("idx_child"), stringValue("b2"), boolValue(false), boolValue(true)),
				}, false)

			// system.links reports every declared link.
			cl.checkBoth(t, "SELECT table_name, link_name, column_names, target_schema, target_name FROM system.links ORDER BY table_name, link_name", nil,
				[]*osmiav1.Column{
					{Name: "table_name", Type: "STRING"},
					{Name: "link_name", Type: "STRING"},
					{Name: "column_names", Type: "Array(STRING)"},
					{Name: "target_schema", Type: "STRING"},
					{Name: "target_name", Type: "STRING"},
				},
				[]*osmiav1.Row{
					values(stringValue("idx_child"), stringValue("l1"), arrayValue(stringValue("a"), stringValue("b1")), stringValue("public"), stringValue("parents")),
					values(stringValue("idx_child"), stringValue("l2"), arrayValue(stringValue("a"), stringValue("b2")), stringValue("public"), stringValue("parents")),
					values(stringValue("pk_child"), stringValue("p"), arrayValue(stringValue("a"), stringValue("b")), stringValue("public"), stringValue("parents")),
				}, false)

			// EXPLAIN DELETE FROM parents shows PRIMARY_KEY check for pk_child and INDEX rows ordered by key_name for idx_child.
			cl.checkBoth(t, "EXPLAIN DELETE FROM parents WHERE a = 1 AND b = 2", nil,
				[]*osmiav1.Column{
					{Name: "object_type", Type: "STRING"},
					{Name: "schema_name", Type: "STRING"},
					{Name: "object_name", Type: "STRING"},
					{Name: "key_type", Type: "Nullable(STRING)"},
					{Name: "key_name", Type: "Nullable(STRING)"},
					{Name: "range_columns", Type: "Array(STRING)"},
					{Name: "filter_indexes", Type: "Array(STRING)"},
					{Name: "path", Type: "Nullable(STRING)"},
				},
				[]*osmiav1.Row{
					values(stringValue("TABLE"), stringValue("public"), stringValue("parents"), stringValue("PRIMARY_KEY"), nullValue(), arrayValue(stringValue("a"), stringValue("b")), arrayValue(), stringValue("parents")),
					values(stringValue("TABLE"), stringValue("public"), stringValue("pk_child"), stringValue("PRIMARY_KEY"), nullValue(), arrayValue(stringValue("a"), stringValue("b")), arrayValue(), nullValue()),
					values(stringValue("TABLE"), stringValue("public"), stringValue("idx_child"), stringValue("INDEX"), stringValue("a"), arrayValue(stringValue("a")), arrayValue(), nullValue()),
					values(stringValue("TABLE"), stringValue("public"), stringValue("idx_child"), stringValue("INDEX"), stringValue("b1"), arrayValue(stringValue("b1")), arrayValue(), nullValue()),
					values(stringValue("TABLE"), stringValue("public"), stringValue("idx_child"), stringValue("INDEX"), stringValue("a"), arrayValue(stringValue("a")), arrayValue(), nullValue()),
					values(stringValue("TABLE"), stringValue("public"), stringValue("idx_child"), stringValue("INDEX"), stringValue("b2"), arrayValue(stringValue("b2")), arrayValue(), nullValue()),
				}, false)

			// DROP INDEX on shared explicit+link-auto index flips is_explicit=false; second DROP INDEX -> OBJECT_NOT_FOUND.
			cl.execDDL(t, sqlStep("ALTER TABLE idx_child DROP INDEX (a)"))
			cl.execDDLFails(t, failure{
				code:     connect.CodeNotFound,
				reason:   "OBJECT_NOT_FOUND",
				metadata: map[string]string{"objectType": "index", "objectName": "idx_child.a"},
			}, sqlStep("ALTER TABLE idx_child DROP INDEX (a)"))

			// DROP LINK l2 drops b2 auto-index while keeping shared a and b1; DROP LINK l1 drops a and b1 too.
			cl.execDDL(t, sqlStep("ALTER TABLE idx_child DROP LINK l2"))
			cl.checkBoth(t, "SELECT column_name FROM system.indexes WHERE table_name = 'idx_child' ORDER BY column_name", nil,
				[]*osmiav1.Column{{Name: "column_name", Type: "STRING"}},
				[]*osmiav1.Row{values(stringValue("a")), values(stringValue("b1"))}, false)
			cl.execDDL(t, sqlStep("ALTER TABLE idx_child DROP LINK l1"))
			cl.checkBoth(t, "SELECT column_name FROM system.indexes WHERE table_name = 'idx_child'", nil,
				[]*osmiav1.Column{{Name: "column_name", Type: "STRING"}},
				[]*osmiav1.Row{}, false)

			// ADD LINK on existing table requires IN BACKGROUND (INVALID_REQUEST without, UNIMPLEMENTED with);
			// same-DDL-tx table allows immediate ADD LINK without IN BACKGROUND.
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			cl.execDDLFails(t, invalid, sqlStep("ALTER TABLE idx_child ADD LINK l1 (a, b1) TO parents"))
			if got := cl.executeTx(t, sqlBatch("ALTER TABLE idx_child ADD LINK l1 (a, b1) TO parents IN BACKGROUND")); got.code != connect.CodeUnimplemented {
				t.Errorf("ADD LINK IN BACKGROUND on existing table = %v, want UNIMPLEMENTED", got)
			}
			cl.execDDL(t,
				sqlStep("CREATE TABLE fresh (id INT64, a INT64, b INT64, PRIMARY KEY (id))"),
				sqlStep("ALTER TABLE fresh ADD LINK p (a, b) TO parents"),
			)

			// Validation: mandatory self-cycle, 2-table mandatory cycle, nullable-broken cycle, cross-shard, limits.
			cl.execDDLFails(t, invalid, sqlStep("CREATE TABLE self_bad (id INT64, p INT64, PRIMARY KEY (id), LINK self (p) TO self_bad)"))
			cl.execDDL(t, sqlStep("CREATE TABLE self_ok (id INT64, p Nullable(INT64), PRIMARY KEY (id), LINK self (p) TO self_ok)"))
			cl.execDDLFails(t, invalid,
				sqlStep("CREATE TABLE cyc_a (id INT64, b_id INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE cyc_b (id INT64, a_id INT64, PRIMARY KEY (id), LINK to_a (a_id) TO cyc_a)"),
				sqlStep("ALTER TABLE cyc_a ADD LINK to_b (b_id) TO cyc_b"),
			)
			cl.execDDL(t,
				sqlStep("CREATE TABLE cyc_ok_a (id INT64, b_id Nullable(INT64), PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE cyc_ok_b (id INT64, a_id INT64, PRIMARY KEY (id), LINK to_a (a_id) TO cyc_ok_a)"),
				sqlStep("ALTER TABLE cyc_ok_a ADD LINK to_b (b_id) TO cyc_ok_b"),
			)
			cl.execDDLFails(t, invalid, sqlStep("CREATE TABLE bad_shard (tid STRING, id INT64, a INT64, b INT64, TENANT KEY (tid), PRIMARY KEY (id), LINK p (a, b) TO parents)"))

			// 65 links per table -> INVALID_VALUE; 65 incoming links to target -> INVALID_VALUE.
			invalidValue := failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}
			var many strings.Builder
			many.WriteString("CREATE TABLE too_many_links (id INT64, a INT64, b INT64, PRIMARY KEY (id)")
			for i := range 65 {
				fmt.Fprintf(&many, ", LINK l%d (a, b) TO parents", i)
			}
			many.WriteString(")")
			cl.execDDLFails(t, invalidValue, sqlStep(many.String()))

			var exact64 strings.Builder
			exact64.WriteString("CREATE TABLE target64 (id INT64, PRIMARY KEY (id))")
			cl.execDDL(t, sqlStep(exact64.String()))
			var holder strings.Builder
			holder.WriteString("CREATE TABLE holder64 (id INT64, p INT64, PRIMARY KEY (id)")
			for i := range 64 {
				fmt.Fprintf(&holder, ", LINK l%d (p) TO target64", i)
			}
			holder.WriteString(")")
			cl.execDDL(t, sqlStep(holder.String()))
			cl.execDDLFails(t, invalidValue, sqlStep("CREATE TABLE overflow65 (id INT64, p INT64, PRIMARY KEY (id), LINK l0 (p) TO target64)"))
		},
	})
}

// TestCompositeLinksConcurrentBatchOCC verifies held-batch parent DELETE vs
// child INSERT OCC conflicts and concurrent CREATE TABLE adding a new LINK
// against an in-flight parent DELETE.
func TestCompositeLinksConcurrentBatchOCC(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("uses controlled batch hold points"),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)

			cl.execDDL(t, linkSteps(
				"CREATE TABLE parents (a INT64, b INT64, PRIMARY KEY (a, b))",
				"CREATE TABLE children (id INT64, pa INT64, pb INT64, PRIMARY KEY (id), LINK p (pa, pb) TO parents)",
			)...)
			cl.batch(t, sqlStep("INSERT INTO parents (a, b) VALUES (1, 10), (2, 20), (4, 40)"))

			// 1. Held batch parent DELETE conflicts with concurrent child INSERT -> retries and fails with DEPENDENTS_EXIST.
			before := batchTxCounts(t, s)
			got, _ := heldBatch(t, cl, control, sqlBatch("DELETE FROM parents WHERE a = 1 AND b = 10"), func() {
				cl.batch(t, sqlStep("INSERT INTO children (id, pa, pb) VALUES (1, 1, 10)"))
			})
			wantDep := wantTableLinkDependents("children.p")
			wantDep.metadata["stepIndex"] = "0"
			checkFailure(t, "held parent DELETE vs concurrent child INSERT", got, wantDep)
			if after := batchTxCounts(t, s); after.conflicts != before.conflicts+1 {
				t.Errorf("conflicts went from %v to %v, want +1", before.conflicts, after.conflicts)
			}

			// 2. Held batch child INSERT conflicts with concurrent parent DELETE -> retries and fails with REFERENCE_VIOLATION.
			before = batchTxCounts(t, s)
			got, _ = heldBatch(t, cl, control, sqlBatch("INSERT INTO children (id, pa, pb) VALUES (2, 2, 20)"), func() {
				cl.batch(t, sqlStep("DELETE FROM parents WHERE a = 2 AND b = 20"))
			})
			wantRef := wantTableLinkRefViolation("public.children", "p")
			wantRef.metadata["stepIndex"] = "0"
			checkFailure(t, "held child INSERT vs concurrent parent DELETE", got, wantRef)
			if after := batchTxCounts(t, s); after.conflicts != before.conflicts+1 {
				t.Errorf("conflicts went from %v to %v, want +1", before.conflicts, after.conflicts)
			}

			// 3. Held batch parent DELETE conflicts with concurrent CREATE TABLE adding a new LINK to parents.
			before = batchTxCounts(t, s)
			got, _ = heldBatch(t, cl, control, sqlBatch("DELETE FROM parents WHERE a = 4 AND b = 40"), func() {
				cl.execDDL(t, sqlStep("CREATE TABLE extra_children (id INT64, pa INT64, pb INT64, PRIMARY KEY (id), LINK ep (pa, pb) TO parents)"))
				cl.batch(t, sqlStep("INSERT INTO extra_children (id, pa, pb) VALUES (1, 4, 40)"))
			})
			wantExtra := wantTableLinkDependents("extra_children.ep")
			wantExtra.metadata["stepIndex"] = "0"
			checkFailure(t, "held parent DELETE vs concurrent new table LINK", got, wantExtra)
			if after := batchTxCounts(t, s); after.conflicts != before.conflicts+1 {
				t.Errorf("conflicts went from %v to %v, want +1", before.conflicts, after.conflicts)
			}
		},
	})
}

// TestCompositeLinksInteractiveOCCAndDropLinkConflict verifies interactive
// parent DELETE vs child INSERT TX_CONFLICT metadata and in-flight write
// TX_CONFLICT on DROP LINK (objectType="link", objectName="<table>.<link>").
func TestCompositeLinksInteractiveOCCAndDropLinkConflict(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)

		cl.execDDL(t, linkSteps(
			"CREATE TABLE parents (a INT64, b INT64, PRIMARY KEY (a, b))",
			"CREATE TABLE children (id INT64, pa INT64, pb INT64, PRIMARY KEY (id), LINK p (pa, pb) TO parents)",
		)...)
		cl.batch(t, sqlStep("INSERT INTO parents (a, b) VALUES (1, 10), (3, 30)"))

		// 1. Interactive parent DELETE vs concurrent child INSERT -> TX_CONFLICT naming the child INDEX read.
		txDel := cl.begin(t, &osmiav1.BeginTx{})
		txDel.run(t, sqlStep("DELETE FROM parents WHERE a = 3 AND b = 30"))
		cl.batch(t, sqlStep("INSERT INTO children (id, pa, pb) VALUES (3, 3, 30)"))
		wantError(t, "interactive parent DELETE vs concurrent child INSERT", txDel.commit(t), connect.CodeAborted, "TX_CONFLICT",
			readMetadata("public.children", "INDEX", "pa", "pa", ""))

		// 2. Interactive child INSERT checking link children.p while DDL drops children.p -> TX_CONFLICT naming link children.p.
		txIns := cl.begin(t, &osmiav1.BeginTx{})
		txIns.run(t, sqlStep("INSERT INTO children (id, pa, pb) VALUES (99, 1, 10)"))
		cl.execDDL(t, sqlStep("ALTER TABLE children DROP LINK p"))
		wantError(t, "interactive child INSERT across DROP LINK", txIns.commit(t), connect.CodeAborted, "TX_CONFLICT",
			map[string]string{"objectType": "link", "objectName": "children.p"})
	}))
}

// TestCompositeLinksDropLinkReclaimsAutoIndexSpace verifies that dropping an
// unshared LINK reclaims its auto-index KV spans via DroppedSpans.
func TestCompositeLinksDropLinkReclaimsAutoIndexSpace(t *testing.T) {
	parallel(t)
	r := startReclaimServer(t)
	r.cl.execDDL(t, linkSteps(
		"CREATE TABLE parents (k STRING, PRIMARY KEY (k))",
		"CREATE TABLE children (id INT64, pk STRING, PRIMARY KEY (id), LINK p (pk) TO parents)",
	)...)
	// Insert large distinct parent keys so the auto-index on children.pk holds substantial space.
	const n = 256
	for batchStart := 0; batchStart < n; batchStart += 32 {
		var pb, cb strings.Builder
		pb.WriteString("INSERT INTO parents (k) VALUES ")
		cb.WriteString("INSERT INTO children (id, pk) VALUES ")
		for i := batchStart; i < batchStart+32; i++ {
			if i > batchStart {
				pb.WriteString(", ")
				cb.WriteString(", ")
			}
			k := fmt.Sprintf("k%04d_%s", i, strings.Repeat("a", 500))
			fmt.Fprintf(&pb, "('%s')", k)
			fmt.Fprintf(&cb, "(%d, '%s')", i+1, k)
		}
		r.cl.batch(t, sqlStep(pb.String()), sqlStep(cb.String()))
	}
	// Verify auto-index exists, drop link, confirm auto-index is gone and server stops cleanly.
	r.cl.checkBoth(t, "SELECT column_name, is_explicit, is_link_auto FROM system.indexes WHERE table_name = 'children'", nil,
		[]*osmiav1.Column{{Name: "column_name", Type: "STRING"}, {Name: "is_explicit", Type: "BOOL"}, {Name: "is_link_auto", Type: "BOOL"}},
		[]*osmiav1.Row{values(stringValue("pk"), boolValue(false), boolValue(true))}, false)

	r.cl.execDDL(t, sqlStep("ALTER TABLE children DROP LINK p"))
	r.cl.checkBoth(t, "SELECT column_name FROM system.indexes WHERE table_name = 'children'", nil,
		[]*osmiav1.Column{{Name: "column_name", Type: "STRING"}},
		[]*osmiav1.Row{}, false)

	// After DROP LINK, parent rows can be deleted freely (confirming link & incoming link were removed).
	r.cl.batch(t, sqlStep("DELETE FROM parents"))
	r.cl.checkBoth(t, "SELECT count(*) FROM children", nil, []*osmiav1.Column{{Name: "", Type: "INT64"}}, int64Rows(n), false)
	if code := r.s.stop(t); code != 0 {
		t.Fatalf("osmia exited with %d, want 0", code)
	}
}
