package conformance

import (
	"fmt"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

func wantTableLinkRefViolation(table, link string) failure {
	return failure{
		code:     connect.CodeFailedPrecondition,
		reason:   "REFERENCE_VIOLATION",
		metadata: map[string]string{"objectType": "TABLE", "objectName": table, "link": link},
	}
}

func wantTableLinkDependents(link string) failure {
	return failure{
		code:     connect.CodeFailedPrecondition,
		reason:   "DEPENDENTS_EXIST",
		metadata: map[string]string{"objectType": "LINK", "objectName": link},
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
				"CREATE TABLE tasks (id INT64, org Nullable(INT64), primary_seq Nullable(INT64), backup_seq Nullable(INT64), PRIMARY KEY (id), LINK primary_ms (org, primary_seq) TO milestones ENFORCED, LINK backup_ms (org, backup_seq) TO milestones ENFORCED, INDEX (org), INDEX (primary_seq), INDEX (backup_seq))",
				"CREATE TABLE ms_items (org INT64, seq INT64, item_no INT64, PRIMARY KEY (org, seq, item_no), LINK ms (org, seq) TO milestones ENFORCED)",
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

			// Deleting referenced milestone fails with DEPENDENTS_EXIST (objectType=link),
			// and an UPDATE of its primary key fails with INVALID_REQUEST.
			cl.fails(t, wantTableLinkDependents("public.tasks.primary_ms"),
				sqlStep("DELETE FROM milestones WHERE org = 1 AND seq = 20"))
			cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"},
				sqlStep("UPDATE milestones SET seq = 21 WHERE org = 1 AND seq = 20"))
			cl.fails(t, wantTableLinkDependents("public.tasks.backup_ms"),
				sqlStep("DELETE FROM ms_items WHERE org = 1 AND seq = 10"),
				sqlStep("DELETE FROM milestones WHERE org = 1 AND seq = 10"))

			// TRUNCATE TABLE parent fails unless children are truncated first in the same tx.
			cl.fails(t, wantTableLinkDependents("public.tasks.primary_ms"), sqlStep("TRUNCATE TABLE milestones"))
			cl.batch(t, linkSteps("TRUNCATE TABLE ms_items", "TRUNCATE TABLE tasks", "TRUNCATE TABLE milestones")...)

			// Tenanted composite LINK: stays within tenant; PURGE TENANT bypasses links.
			cl.execDDL(t, linkSteps(
				"CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
				"CREATE TABLE t_parents (tid tk_string, a INT64, b INT64, PRIMARY KEY (a, b)) TENANT KEY (tid)",
				"CREATE TABLE t_children (tid tk_string, id INT64, pa INT64, pb INT64, PRIMARY KEY (id), LINK p (pa, pb) TO t_parents ENFORCED, INDEX (pa), INDEX (pb)) TENANT KEY (tid)",
			)...)
			cl.batchIn(t, "t1", sqlStep("INSERT INTO t_parents (tid, a, b) VALUES ('t1', 1, 2)"))
			cl.batchIn(t, "t2", sqlStep("INSERT INTO t_parents (tid, a, b) VALUES ('t2', 3, 4)"))
			cl.failsIn(t, "t1", wantTableLinkRefViolation("public.t_children", "p"),
				sqlStep("INSERT INTO t_children (tid, id, pa, pb) VALUES ('t1', 1, 3, 4)"))
			cl.batchIn(t, "t1", sqlStep("INSERT INTO t_children (tid, id, pa, pb) VALUES ('t1', 1, 1, 2)"))
			cl.failsIn(t, "t1", wantTableLinkDependents("public.t_children.p"),
				sqlStep("DELETE FROM t_parents WHERE a = 1 AND b = 2"))
			cl.batchIn(t, "t1", sqlStep("PURGE TENANT"))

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

// TestCompositeLinksIndexesSystemViewsAndExplain verifies that a link adds
// no index, that an ENFORCED link whose columns are no prefix of the primary
// key needs an INDEX on each, system.indexes, system.links, EXPLAIN check
// rows, DROP INDEX of an index that an ENFORCED link reads, ADD/DROP LINK,
// mandatory cycle rejection vs nullable cycle, cross-shard rejection, and
// 64-item limits.
func TestCompositeLinksIndexesSystemViewsAndExplain(t *testing.T) {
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
				"CREATE TABLE pk_child (a INT64, b INT64, seq INT64, PRIMARY KEY (a, b, seq), LINK p (a, b) TO parents ENFORCED)",
				"CREATE TABLE idx_child (id INT64, a INT64, b1 INT64, b2 INT64, PRIMARY KEY (id), INDEX (a), LINK l1 (a, b1) TO parents ENFORCED, LINK l2 (a, b2) TO parents ENFORCED, INDEX (b1), INDEX (b2))",
			)...)

			// The PK-prefix child has no index; idx_child has the 3 indexes that it declares.
			cl.checkView(t, "SELECT object_name, column_name FROM system.indexes WHERE object_name IN ('pk_child', 'idx_child') ORDER BY object_name, column_name", nil,
				[]*osmiav1.Column{
					{Name: "object_name", Type: "STRING"},
					{Name: "column_name", Type: "STRING"},
				},
				[]*osmiav1.Row{
					values(stringValue("idx_child"), stringValue("a")),
					values(stringValue("idx_child"), stringValue("b1")),
					values(stringValue("idx_child"), stringValue("b2")),
				}, false)
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			cl.execDDLFails(t, invalid, sqlStep("CREATE TABLE no_idx (id INT64, a INT64, b INT64, PRIMARY KEY (id), INDEX (a), LINK p (a, b) TO parents ENFORCED)"))

			// system.links reports every declared link.
			cl.checkView(t, "SELECT object_name, link_name, column_names, target_schema, target_name FROM system.links ORDER BY object_name, link_name", nil,
				[]*osmiav1.Column{
					{Name: "object_name", Type: "STRING"},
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
			cl.checkBoth(t, "EXPLAIN DELETE FROM parents WHERE a = 1 AND b = 2", nil, explainColumns,
				[]*osmiav1.Row{
					explainRow(stringValue("TABLE"), stringValue("public"), stringValue("parents"), stringValue("PRIMARY_KEY"), nullValue(), arrayValue(stringValue("a"), stringValue("b")), stringValue("parents")),
					explainRow(stringValue("TABLE"), stringValue("public"), stringValue("pk_child"), stringValue("PRIMARY_KEY"), nullValue(), arrayValue(stringValue("a"), stringValue("b")), nullValue()),
					explainRow(stringValue("TABLE"), stringValue("public"), stringValue("idx_child"), stringValue("INDEX"), stringValue("a"), arrayValue(stringValue("a")), nullValue()),
					explainRow(stringValue("TABLE"), stringValue("public"), stringValue("idx_child"), stringValue("INDEX"), stringValue("b1"), arrayValue(stringValue("b1")), nullValue()),
					explainRow(stringValue("TABLE"), stringValue("public"), stringValue("idx_child"), stringValue("INDEX"), stringValue("a"), arrayValue(stringValue("a")), nullValue()),
					explainRow(stringValue("TABLE"), stringValue("public"), stringValue("idx_child"), stringValue("INDEX"), stringValue("b2"), arrayValue(stringValue("b2")), nullValue()),
				}, false)

			// DROP INDEX of a column that an ENFORCED link reads fails with
			// DEPENDENTS_EXIST naming the link. DROP LINK keeps the indexes, and
			// a DROP INDEX after it, in the same transaction, drops one.
			cl.execDDLFails(t, failure{
				code:     connect.CodeFailedPrecondition,
				reason:   "DEPENDENTS_EXIST",
				metadata: map[string]string{"objectType": "LINK", "objectName": "public.idx_child.l2"},
			}, sqlStep("ALTER TABLE idx_child DROP INDEX (b2)"))
			cl.execDDL(t, sqlStep("ALTER TABLE idx_child DROP LINK l2"), sqlStep("ALTER TABLE idx_child DROP INDEX (b2)"))
			cl.checkView(t, "SELECT column_name FROM system.indexes WHERE object_name = 'idx_child' ORDER BY column_name", nil,
				[]*osmiav1.Column{{Name: "column_name", Type: "STRING"}},
				[]*osmiav1.Row{values(stringValue("a")), values(stringValue("b1"))}, false)
			cl.execDDL(t, sqlStep("ALTER TABLE idx_child DROP LINK l1"))
			cl.checkView(t, "SELECT column_name FROM system.indexes WHERE object_name = 'idx_child' ORDER BY column_name", nil,
				[]*osmiav1.Column{{Name: "column_name", Type: "STRING"}},
				[]*osmiav1.Row{values(stringValue("a")), values(stringValue("b1"))}, false)

			// ADD LINK ... ENFORCED on an existing table requires START JOB
			// (INVALID_REQUEST without, UNIMPLEMENTED with); a table of the same
			// DDL transaction takes it at once, with its indexes. A default
			// ADD LINK checks no row and applies at once on any table.
			cl.execDDLFails(t, invalid, sqlStep("ALTER TABLE idx_child ADD LINK l1 (a, b1) TO parents ENFORCED"))
			cl.startJobFails(t, failure{code: connect.CodeUnimplemented}, "START JOB ALTER TABLE idx_child ADD LINK l1 (a, b1) TO parents ENFORCED")
			cl.execDDL(t, sqlStep("ALTER TABLE idx_child ADD LINK l1 (a, b1) TO parents"))
			cl.execDDLFails(t, invalid,
				sqlStep("CREATE TABLE fresh (id INT64, a INT64, b INT64, PRIMARY KEY (id))"),
				sqlStep("ALTER TABLE fresh ADD LINK p (a, b) TO parents ENFORCED"),
			)
			cl.execDDL(t,
				sqlStep("CREATE TABLE fresh (id INT64, a INT64, b INT64, PRIMARY KEY (id))"),
				sqlStep("ALTER TABLE fresh ADD INDEX (a)"),
				sqlStep("ALTER TABLE fresh ADD INDEX (b)"),
				sqlStep("ALTER TABLE fresh ADD LINK p (a, b) TO parents ENFORCED"),
			)

			// Validation: mandatory self-cycle, 2-table mandatory cycle, nullable-broken cycle, cross-shard, limits.
			cl.execDDLFails(t, invalid, sqlStep("CREATE TABLE self_bad (id INT64, p INT64, PRIMARY KEY (id), LINK self (p) TO self_bad ENFORCED, INDEX (p))"))
			cl.execDDL(t, sqlStep("CREATE TABLE self_ok (id INT64, p Nullable(INT64), PRIMARY KEY (id), LINK self (p) TO self_ok ENFORCED, INDEX (p))"))
			cl.execDDLFails(t, invalid,
				sqlStep("CREATE TABLE cyc_a (id INT64, b_id INT64, PRIMARY KEY (id), INDEX (b_id))"),
				sqlStep("CREATE TABLE cyc_b (id INT64, a_id INT64, PRIMARY KEY (id), LINK to_a (a_id) TO cyc_a ENFORCED, INDEX (a_id))"),
				sqlStep("ALTER TABLE cyc_a ADD LINK to_b (b_id) TO cyc_b ENFORCED"),
			)
			cl.execDDL(t,
				sqlStep("CREATE TABLE cyc_ok_a (id INT64, b_id Nullable(INT64), PRIMARY KEY (id), INDEX (b_id))"),
				sqlStep("CREATE TABLE cyc_ok_b (id INT64, a_id INT64, PRIMARY KEY (id), LINK to_a (a_id) TO cyc_ok_a ENFORCED, INDEX (a_id))"),
				sqlStep("ALTER TABLE cyc_ok_a ADD LINK to_b (b_id) TO cyc_ok_b ENFORCED"),
			)
			cl.execDDL(t,
				sqlStep("CREATE TABLE cyc_soft_a (id INT64, b_id INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE cyc_soft_b (id INT64, a_id INT64, PRIMARY KEY (id), LINK to_a (a_id) TO cyc_soft_a ENFORCED, INDEX (a_id))"),
				sqlStep("ALTER TABLE cyc_soft_a ADD LINK to_b (b_id) TO cyc_soft_b"),
			)
			cl.execDDLFails(t, invalid, sqlStep("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"), sqlStep("CREATE TABLE bad_shard (tid tk_string, id INT64, a INT64, b INT64, PRIMARY KEY (id), LINK p (a, b) TO parents ENFORCED, INDEX (a), INDEX (b)) TENANT KEY (tid)"))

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
			cl.execDDLFails(t, invalidValue, sqlStep("CREATE TABLE overflow65 (id INT64, p INT64, PRIMARY KEY (id), LINK l0 (p) TO target64 ENFORCED, INDEX (p))"))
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
				"CREATE TABLE children (id INT64, pa INT64, pb INT64, PRIMARY KEY (id), LINK p (pa, pb) TO parents ENFORCED, INDEX (pa), INDEX (pb))",
			)...)
			cl.batch(t, sqlStep("INSERT INTO parents (a, b) VALUES (1, 10), (2, 20), (4, 40)"))

			// 1. Held batch parent DELETE conflicts with concurrent child INSERT -> retries and fails with DEPENDENTS_EXIST.
			before := batchTxCounts(t, s)
			got, _ := heldBatch(t, cl, control, sqlBatch("DELETE FROM parents WHERE a = 1 AND b = 10"), func() {
				cl.batch(t, sqlStep("INSERT INTO children (id, pa, pb) VALUES (1, 1, 10)"))
			})
			wantDep := wantTableLinkDependents("public.children.p")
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
				cl.execDDL(t, sqlStep("CREATE TABLE extra_children (id INT64, pa INT64, pb INT64, PRIMARY KEY (id), LINK ep (pa, pb) TO parents ENFORCED, INDEX (pa), INDEX (pb))"))
				cl.batch(t, sqlStep("INSERT INTO extra_children (id, pa, pb) VALUES (1, 4, 40)"))
			})
			wantExtra := wantTableLinkDependents("public.extra_children.ep")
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
// TX_CONFLICT on DROP LINK (objectType="LINK", objectName="<table>.<link>").
func TestCompositeLinksInteractiveOCCAndDropLinkConflict(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)

		cl.execDDL(t, linkSteps(
			"CREATE TABLE parents (a INT64, b INT64, PRIMARY KEY (a, b))",
			"CREATE TABLE children (id INT64, pa INT64, pb INT64, PRIMARY KEY (id), LINK p (pa, pb) TO parents ENFORCED, INDEX (pa), INDEX (pb))",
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
			map[string]string{"objectType": "LINK", "objectName": "public.children.p"})
	}))
}

// TestDropIndexAfterDropLinkReclaimsTheIndexSpace verifies that DROP LINK
// keeps the index of the column of the link, and that DROP INDEX after it
// reclaims the KV spans of the index.
func TestDropIndexAfterDropLinkReclaimsTheIndexSpace(t *testing.T) {
	parallel(t)
	r := startReclaimServer(t)
	r.cl.execDDL(t, linkSteps(
		"CREATE TABLE parents (k STRING, PRIMARY KEY (k))",
		"CREATE TABLE children (id INT64, pk STRING, PRIMARY KEY (id), LINK p (pk) TO parents ENFORCED, INDEX (pk))",
	)...)
	// Insert large distinct parent keys so the index on children.pk holds substantial space.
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
	// DROP LINK keeps the index; DROP INDEX removes it, and the server stops cleanly.
	r.cl.execDDL(t, sqlStep("ALTER TABLE children DROP LINK p"))
	r.cl.checkView(t, "SELECT column_name FROM system.indexes WHERE object_name = 'children'", nil,
		[]*osmiav1.Column{{Name: "column_name", Type: "STRING"}},
		[]*osmiav1.Row{values(stringValue("pk"))}, false)
	r.cl.execDDL(t, sqlStep("ALTER TABLE children DROP INDEX (pk)"))
	r.cl.checkView(t, "SELECT column_name FROM system.indexes WHERE object_name = 'children'", nil,
		[]*osmiav1.Column{{Name: "column_name", Type: "STRING"}},
		[]*osmiav1.Row{}, false)

	// After DROP LINK, parent rows can be deleted freely (confirming link & incoming link were removed).
	r.cl.batch(t, sqlStep("DELETE FROM parents"))
	r.cl.checkBoth(t, "SELECT count(*) FROM children", nil, []*osmiav1.Column{{Name: "", Type: "INT64"}}, int64Rows(n), false)
	if code := r.s.stop(t); code != 0 {
		t.Fatalf("osmia exited with %d, want 0", code)
	}
}
