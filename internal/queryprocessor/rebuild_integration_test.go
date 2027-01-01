package queryprocessor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

func qpMustKVRow(t *testing.T, tbl codec.Table, r codec.Row) codec.KVRow {
	t.Helper()
	val := r.Value()
	if r.RowID() != 0 {
		val = codec.PrependRowID(val, r.RowID())
	}
	st, err := tbl.DecodeStored(r.Key(), val)
	if err != nil {
		t.Fatal(err)
	}
	kv, err := st.Row(nil, codec.Every())
	if err != nil {
		t.Fatal(err)
	}
	return kv
}

func qpJobID(t *testing.T, tag byte) ids.JobID {
	t.Helper()
	b := make([]byte, ids.JobIDSize)
	b[0] = tag
	jid, err := ids.JobIDFromBytes(b)
	if err != nil {
		t.Fatal(err)
	}
	return jid
}

func qpIdent(schema, name string) dberr.Ident {
	sv, _ := types.ParseName("schema", schema)
	nv, _ := types.ParseName("object", name)
	return dberr.Qualified(dberr.IdentOf(sv), dberr.IdentOf(nv))
}

func qpMustEncodeDesc(t *testing.T, def *catalog.Table) []byte {
	t.Helper()
	b, err := catalog.EncodeDescriptor(def)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func qpMustRow(t *testing.T, tbl codec.Table, vals ...types.Value) codec.Row {
	t.Helper()
	r, err := codec.Encode(tbl, vals)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func qpCheckedRow(t *testing.T, tbl codec.Table, vals ...types.Value) opt.Val[rowwrite.CheckedRow] {
	t.Helper()
	r, err := rowwrite.NewCheckedRow(tbl, vals, nil, func([]types.Value) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	return opt.Some(r)
}

func qpCheckedOf(t *testing.T, tbl codec.Table, r codec.Row) opt.Val[rowwrite.CheckedRow] {
	t.Helper()
	return qpCheckedRow(t, tbl, r.Values...)
}

func qpOrigin(t *testing.T, c catalog.Column, v types.Value) []byte {
	t.Helper()
	b, err := codec.OriginDefaultIdent(catalog.KindTable, "public.items", qpIdent("public", "items"), c, v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func qpCommitRaw(t *testing.T, p *Processor, req commitrequest.Request) logentry.LSN {
	t.Helper()
	if req.BaseCatalogVersion == 0 {
		view, err := p.storage.View()
		if err != nil {
			t.Fatal(err)
		}
		req.BaseCatalogVersion = ids.CatalogVersion(view.CatalogVersion())
		_ = view.Close()
	}
	ans, err := p.adj.Commit(t.Context(), req)
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("raw commit = (%+v, %v), want Committed", ans, err)
	}
	if err := p.waitApplied(t.Context(), ans.LSN); err != nil {
		t.Fatal(err)
	}
	return ans.LSN
}

func qpOpenTx(t *testing.T, p *Processor) (*txn.Tx, func()) {
	t.Helper()
	view, err := p.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	h := snapshots.OpenHandle(view, p.snapshots, p.wall.WallNow().Time(), p.wall.MonoNow(), p.catalogs)
	req := account.NewRequest(t.Context(), tenant.Key{}, account.User)
	tx := txn.New(h, p.txLeader(nil), req)
	return tx, func() { _ = tx.Close() }
}

func TestComputeSharedDataDelta(t *testing.T) {
	sharedDef := catalog.NewTable(100)
	sharedDef.Shared = true
	_, _ = sharedDef.AddColumn("id", types.Of(types.Int64))
	_ = sharedDef.SetPrimaryKey("pk", []catalog.ColumnID{1})

	globalDef := catalog.NewTable(101)
	_, _ = globalDef.AddColumn("id", types.Of(types.Int64))
	_ = globalDef.SetPrimaryKey("pk", []catalog.ColumnID{1})

	sharedDesc := qpMustEncodeDesc(t, sharedDef)
	globalDesc := qpMustEncodeDesc(t, globalDef)
	cat := catalog.Get(func(key []byte) ([]byte, bool, error) {
		switch {
		case bytes.Equal(key, catalog.DescriptorKey(100)):
			return sharedDesc, true, nil
		case bytes.Equal(key, catalog.DescriptorKey(101)):
			return globalDesc, true, nil
		}
		return nil, false, nil
	})

	sharedTbl := codec.Prepare(catalog.TableRef{Def: sharedDef, Name: "public.sh", NameIdent: qpIdent("public", "sh")})
	globalTbl := codec.Prepare(catalog.TableRef{Def: globalDef, Name: "public.gl", NameIdent: qpIdent("public", "gl")})
	sk1 := qpMustRow(t, sharedTbl, types.Int64Value(1)).Key()
	sk2 := qpMustRow(t, sharedTbl, types.Int64Value(2)).Key()
	gk1 := qpMustRow(t, globalTbl, types.Int64Value(1)).Key()
	bmShared, _ := tablekey.BitmapForwardKey(100, 1, keyspace.NoTenant(), tablekey.BitmapOf(tablekey.Int64(1)), 0)
	bmGlobal, _ := tablekey.BitmapForwardKey(101, 1, keyspace.NoTenant(), tablekey.BitmapOf(tablekey.Int64(1)), 0)

	existing := map[string][]byte{
		string(sk1): []byte("old"),
		string(sk2): []byte("pre"),
	}
	get := func(k []byte) ([]byte, bool, error) {
		v, ok := existing[string(k)]
		return v, ok, nil
	}
	span := tablekey.TableRowGroupSpan(100)
	req := commitrequest.Request{
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: sk1, Value: []byte("longer")}, // replace: +3
			logentry.TableDeleteRange{Lower: span.Start, Upper: span.End},
			logentry.TablePut{Key: sk1, Value: []byte("xx")},  // already in sizes: -4 (net -1)
			logentry.TablePut{Key: sk2, Value: []byte("new")}, // after range delete: +(len(sk2)+3), ignoring "pre"
			logentry.TableDelete{Key: sk2},                    // deletes earlier put: -(len(sk2)+3)
			logentry.TablePut{Key: gk1, Value: []byte("ignored")},
		},
		BitmapEdits: []commitrequest.BitmapEdit{
			{Key: bmShared},
			{Key: bmGlobal},
		},
	}
	if err := ComputeSharedDataDelta(&req, get, cat); err != nil {
		t.Fatal(err)
	}
	want := int64(len("longer")-len("old")) + int64(len("xx")-len("longer")) + int64(len(sk2)+len("new")) - int64(len(sk2)+len("new"))
	if req.SharedDataDelta != want {
		t.Fatalf("SharedDataDelta = %d, want %d", req.SharedDataDelta, want)
	}
	if !req.BitmapEdits[0].Shared || req.BitmapEdits[1].Shared {
		t.Fatalf("BitmapEdits Shared flags = (%t, %t), want (true, false)", req.BitmapEdits[0].Shared, req.BitmapEdits[1].Shared)
	}
}

func TestBuildAgainTwoWritersSharedUniqueConflict(t *testing.T) {
	e := newEnv(t, true)
	p := e.start(t, &fixedClock{t0})
	defer func() { _ = p.Drain(t.Context()) }()

	// Seed SHARED table without UNIQUE(email).
	oldDef := catalog.NewTable(110)
	oldDef.Shared = true
	_, _ = oldDef.AddColumn("id", types.Of(types.Int64))
	_, _ = oldDef.AddColumn("email", types.Of(types.String))
	_ = oldDef.SetPrimaryKey("pk", []catalog.ColumnID{1})
	catLSN := qpCommitRaw(t, p, commitrequest.Request{
		Snapshot:      e.log.CommittedLSN(),
		Mutations:     []logentry.Mutation{logentry.TablePut{Key: catalog.DescriptorKey(oldDef.ID), Value: qpMustEncodeDesc(t, oldDef)}},
		CatalogChange: opt.Some(commitrequest.CatalogChange{}),
	})

	oldTbl := codec.Prepare(catalog.TableRef{Def: oldDef, Name: "public.users", NameIdent: qpIdent("public", "users")})
	r1 := qpMustRow(t, oldTbl, types.Int64Value(1), types.StringValue("dup@example.com"))
	r2 := qpMustRow(t, oldTbl, types.Int64Value(2), types.StringValue("dup@example.com"))

	// Both T1 and T2 start at S0=catLSN and write duplicate emails before UNIQUE exists.
	tx1, close1 := qpOpenTx(t, p)
	defer close1()
	tx2, close2 := qpOpenTx(t, p)
	defer close2()
	for i, tx := range []*txn.Tx{tx1, tx2} {
		row := r1
		if i == 1 {
			row = r2
		}
		stmt, _ := tx.BeginStatement(0)
		tx.UseTable(oldDef.ID, "public", "users", qpIdent("public", "users"))
		if err := rowwrite.Apply(tx, stmt, &oldTbl, "INSERT", rowwrite.Change{New: qpCheckedOf(t, oldTbl, row)}); err != nil {
			t.Fatal(err)
		}
	}

	// Stage UNIQUE(email) in WRITE_ONLY at L1=catLSN2.
	newDef := oldDef.Clone()
	uid, err := newDef.AddUnique("u_email", []catalog.ColumnID{2})
	if err != nil {
		t.Fatal(err)
	}
	newDef.Uniques[0].Stage = catalog.StageWriteOnly
	newDef.PendingDDL = []catalog.PendingDDL{catalog.PendingAddUnique{
		Header:       catalog.PendingDDLHeader{JobID: qpJobID(t, 1), Stage: catalog.StageWriteOnly, StopSeq: 1},
		ConstraintID: uid,
	}}
	catLSN2 := qpCommitRaw(t, p, commitrequest.Request{
		Snapshot:           catLSN,
		BaseCatalogVersion: ids.CatalogVersion(catLSN),
		Mutations:          []logentry.Mutation{logentry.TablePut{Key: catalog.DescriptorKey(newDef.ID), Value: qpMustEncodeDesc(t, newDef)}},
		CatalogChange:      opt.Some(commitrequest.CatalogChange{}),
	})

	// Build T1 and T2 requests at S0, then rebuild both at L1=catLSN2 so both
	// probe UNIQUE(email) at L1 before either commits.
	req1, _, err := tx1.Request()
	if err != nil {
		t.Fatal(err)
	}
	req2, _, err := tx2.Request()
	if err != nil {
		t.Fatal(err)
	}
	_ = tx1.Close()
	_ = tx2.Close()

	rebuilt1, err := p.buildAgain(t.Context(), tx1, req1, catLSN2)
	if err != nil {
		t.Fatalf("T1 buildAgain: %v", err)
	}
	rebuilt2, err := p.buildAgain(t.Context(), tx2, req2, catLSN2)
	if err != nil {
		t.Fatalf("T2 buildAgain: %v", err)
	}
	if len(rebuilt1.SharedReads) != 0 || len(rebuilt2.SharedReads) != 0 {
		t.Fatalf("same-shard BuildAgain leaked into SharedReads: T1=%d T2=%d", len(rebuilt1.SharedReads), len(rebuilt2.SharedReads))
	}
	if len(rebuilt1.RebuildReads.Ranges) == 0 || len(rebuilt2.RebuildReads.Ranges) == 0 {
		t.Fatalf("expected RebuildReads for UNIQUE probe: T1=%d T2=%d", len(rebuilt1.RebuildReads.Ranges), len(rebuilt2.RebuildReads.Ranges))
	}

	// T1 commits first, writing UniqueEntry for dup@example.com.
	ans1, err := p.adj.Commit(t.Context(), rebuilt1)
	if err != nil || ans1.Kind != commitrequest.Committed {
		t.Fatalf("T1 Commit = (%+v, %v), want Committed", ans1, err)
	}
	p.adj.Release(ans1.Ticket)

	// T2 must abort with Conflict in RebuildReads (index len(Reads)+0), resolved to u_email.
	ans2, err := p.adj.Commit(t.Context(), rebuilt2)
	if err != nil || ans2.Kind != commitrequest.Aborted || ans2.Reason != commitrequest.Conflict {
		t.Fatalf("T2 Commit = (%+v, %v), want Aborted Conflict", ans2, err)
	}
	conflicted := tx2.Conflicted(ans2.Read)
	if !conflicted.Named || conflicted.Name.KeyType != catalog.KeyTypeUnique || conflicted.Name.KeyName != "u_email" {
		t.Fatalf("T2 Conflicted(%d) = %+v, want UNIQUE u_email", ans2.Read, conflicted)
	}
}

func TestBuildAgainTwoWritersSharedEnforcedLinkConflict(t *testing.T) {
	for _, childFirst := range []bool{false, true} {
		name := "parent_commits_first"
		if childFirst {
			name = "child_commits_first"
		}
		t.Run(name, func(t *testing.T) {
			e := newEnv(t, true)
			p := e.start(t, &fixedClock{t0})
			defer func() { _ = p.Drain(t.Context()) }()

			parentOld := catalog.NewTable(120)
			parentOld.Shared = true
			_, _ = parentOld.AddColumn("id", types.Of(types.Int64))
			_ = parentOld.SetPrimaryKey("pk", []catalog.ColumnID{1})

			childOld := catalog.NewTable(121)
			childOld.Shared = true
			_, _ = childOld.AddColumn("id", types.Of(types.Int64))
			_, _ = childOld.AddColumn("parent_id", types.Of(types.Int64))
			_ = childOld.SetPrimaryKey("pk", []catalog.ColumnID{1})
			_, _ = childOld.AddIndex(2)

			pOldTbl := codec.Prepare(catalog.TableRef{Def: parentOld, Name: "public.parents", NameIdent: qpIdent("public", "parents")})
			cOldTbl := codec.Prepare(catalog.TableRef{Def: childOld, Name: "public.children", NameIdent: qpIdent("public", "children")})
			parentRow := qpMustRow(t, pOldTbl, types.Int64Value(1))
			childRow := qpMustRow(t, cOldTbl, types.Int64Value(10), types.Int64Value(1))

			catLSN := qpCommitRaw(t, p, commitrequest.Request{
				Snapshot: e.log.CommittedLSN(),
				Mutations: []logentry.Mutation{
					logentry.TablePut{Key: catalog.DescriptorKey(parentOld.ID), Value: qpMustEncodeDesc(t, parentOld)},
					logentry.TablePut{Key: catalog.DescriptorKey(childOld.ID), Value: qpMustEncodeDesc(t, childOld)},
					logentry.TablePut{Key: parentRow.Key(), Value: parentRow.Value()},
				},
				CatalogChange: opt.Some(commitrequest.CatalogChange{}),
			})

			// T1 deletes parent(1), T2 inserts child(10, parent_id=1) before ENFORCED link exists.
			tx1, close1 := qpOpenTx(t, p)
			defer close1()
			tx2, close2 := qpOpenTx(t, p)
			defer close2()
			s1, _ := tx1.BeginStatement(0)
			tx1.UseTable(parentOld.ID, "public", "parents", qpIdent("public", "parents"))
			if err := rowwrite.Apply(tx1, s1, &pOldTbl, "DELETE", rowwrite.Change{Old: opt.Some(qpMustKVRow(t, pOldTbl, parentRow))}); err != nil {
				t.Fatal(err)
			}
			s2, _ := tx2.BeginStatement(0)
			tx2.UseTable(childOld.ID, "public", "children", qpIdent("public", "children"))
			if err := rowwrite.Apply(tx2, s2, &cOldTbl, "INSERT", rowwrite.Change{New: qpCheckedOf(t, cOldTbl, childRow)}); err != nil {
				t.Fatal(err)
			}

			// Stage ENFORCED link from children.parent_id -> parents.id.
			childNew := childOld.Clone()
			linkID, err := childNew.AddLink(catalog.Link{
				Name: "p_link", Columns: []catalog.ColumnID{2}, TargetTable: parentOld.ID,
				TargetSchema: "public", TargetName: "parents", Enforced: true, Stage: catalog.StageWriteOnly,
			})
			if err != nil {
				t.Fatal(err)
			}
			childNew.PendingDDL = []catalog.PendingDDL{catalog.PendingAddLink{
				Header: catalog.PendingDDLHeader{JobID: qpJobID(t, 2), Stage: catalog.StageWriteOnly, StopSeq: 1},
				LinkID: linkID,
			}}
			parentNew := parentOld.Clone()
			parentNew.AddIncomingTableLink(catalog.IncomingTableLink{
				ChildKind: catalog.KindTable, Table: childOld.ID, Link: linkID,
				TableName: "public.children", LinkName: "p_link", Enforced: true, Stage: catalog.StageWriteOnly,
			})
			catLSN2 := qpCommitRaw(t, p, commitrequest.Request{
				Snapshot:           catLSN,
				BaseCatalogVersion: ids.CatalogVersion(catLSN),
				Mutations: []logentry.Mutation{
					logentry.TablePut{Key: catalog.DescriptorKey(parentNew.ID), Value: qpMustEncodeDesc(t, parentNew)},
					logentry.TablePut{Key: catalog.DescriptorKey(childNew.ID), Value: qpMustEncodeDesc(t, childNew)},
				},
				CatalogChange: opt.Some(commitrequest.CatalogChange{}),
			})

			req1, _, err := tx1.Request()
			if err != nil {
				t.Fatal(err)
			}
			req2, _, err := tx2.Request()
			if err != nil {
				t.Fatal(err)
			}
			_ = tx1.Close()
			_ = tx2.Close()

			// Both rebuild at L1=catLSN2 before either commits.
			rebuilt1, err := p.buildAgain(t.Context(), tx1, req1, catLSN2)
			if err != nil {
				t.Fatalf("T1 (parent delete) buildAgain: %v", err)
			}
			rebuilt2, err := p.buildAgain(t.Context(), tx2, req2, catLSN2)
			if err != nil {
				t.Fatalf("T2 (child insert) buildAgain: %v", err)
			}
			if len(rebuilt1.SharedReads) != 0 || len(rebuilt2.SharedReads) != 0 {
				t.Fatalf("same-shard ENFORCED link BuildAgain leaked into SharedReads")
			}

			if childFirst {
				ans2, err := p.adj.Commit(t.Context(), rebuilt2)
				if err != nil || ans2.Kind != commitrequest.Committed {
					t.Fatalf("T2 Commit = (%+v, %v), want Committed", ans2, err)
				}
				p.adj.Release(ans2.Ticket)
				ans1, err := p.adj.Commit(t.Context(), rebuilt1)
				if err != nil || ans1.Kind != commitrequest.Aborted || ans1.Reason != commitrequest.Conflict {
					t.Fatalf("T1 Commit = (%+v, %v), want Aborted Conflict", ans1, err)
				}
				c1 := tx1.Conflicted(ans1.Read)
				if !c1.Named || c1.Name.Object != "children" || c1.Name.KeyType != catalog.KeyTypeIndex {
					t.Fatalf("T1 Conflicted(%d) = %+v, want INDEX read on children", ans1.Read, c1)
				}
				return
			}

			// T1 commits first (deletes parent 1).
			ans1, err := p.adj.Commit(t.Context(), rebuilt1)
			if err != nil || ans1.Kind != commitrequest.Committed {
				t.Fatalf("T1 Commit = (%+v, %v), want Committed", ans1, err)
			}
			p.adj.Release(ans1.Ticket)

			// T2 must conflict on its outgoing RebuildRead against parents.
			ans2, err := p.adj.Commit(t.Context(), rebuilt2)
			if err != nil || ans2.Kind != commitrequest.Aborted || ans2.Reason != commitrequest.Conflict {
				t.Fatalf("T2 Commit = (%+v, %v), want Aborted Conflict", ans2, err)
			}
			c2 := tx2.Conflicted(ans2.Read)
			if !c2.Named || c2.Name.Object != "parents" {
				t.Fatalf("T2 Conflicted(%d) = %+v, want read on parents", ans2.Read, c2)
			}
		})
	}
}

func TestBuildAgainBackfillWritesNonConflictAndMergeAndSharedRowIDAlloc(t *testing.T) {
	e := newEnv(t, true)
	p := e.start(t, &fixedClock{t0})
	defer func() { _ = p.Drain(t.Context()) }()

	// SHARED table with PendingAddIndex (so HasRowIDs == true) and PendingBackfillColumn hidden_wo.
	def := catalog.NewTable(130)
	def.Shared = true
	_, _ = def.AddColumn("id", types.Of(types.Int64))
	_, _ = def.AddColumn("name", types.Of(types.String))
	_, _ = def.AddColumn("hidden_wo", typestest.Nullable(types.Of(types.Int64)))
	_ = def.SetPrimaryKey("pk", []catalog.ColumnID{1})
	def.Columns[2].Stage = catalog.StageWriteOnly
	def.Columns[2].Default = &catalog.Expression{SQL: "0"}
	def.Columns[2].HasOriginDefault = true
	def.Columns[2].OriginDefault = qpOrigin(t, def.Columns[2], types.Int64Value(0))
	idxID, _ := def.AddIndex(2)
	def.Indexes[0].Stage = catalog.StageWriteOnly
	def.PendingDDL = []catalog.PendingDDL{
		catalog.PendingBackfillColumn{Header: catalog.PendingDDLHeader{JobID: qpJobID(t, 3), Stage: catalog.StageWriteOnly, StopSeq: 1}, ColumnID: 3},
		catalog.PendingAddIndex{Header: catalog.PendingDDLHeader{JobID: qpJobID(t, 4), Stage: catalog.StageWriteOnly, StopSeq: 1}, IndexID: idxID},
	}

	tbl := codec.Prepare(catalog.TableRef{Def: def, Name: "public.items", NameIdent: qpIdent("public", "items")})
	baseRow := qpMustRow(t, tbl, types.Int64Value(1), types.StringValue("old"), types.Null())
	baseRow2 := qpMustRow(t, tbl, types.Int64Value(2), types.StringValue("r2"), types.Null())

	// Seed rows without RowID or hidden_wo field.
	oldDef := catalog.NewTable(130)
	oldDef.Shared = true
	_, _ = oldDef.AddColumn("id", types.Of(types.Int64))
	_, _ = oldDef.AddColumn("name", types.Of(types.String))
	_ = oldDef.SetPrimaryKey("pk", []catalog.ColumnID{1})
	oldTbl := codec.Prepare(catalog.TableRef{Def: oldDef, Name: "public.items", NameIdent: qpIdent("public", "items")})
	raw1 := qpMustRow(t, oldTbl, types.Int64Value(1), types.StringValue("old"))
	raw2 := qpMustRow(t, oldTbl, types.Int64Value(2), types.StringValue("r2"))
	_ = baseRow
	_ = baseRow2

	s0 := qpCommitRaw(t, p, commitrequest.Request{
		Snapshot: e.log.CommittedLSN(),
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: catalog.DescriptorKey(def.ID), Value: qpMustEncodeDesc(t, def)},
			logentry.TablePut{Key: raw1.Key(), Value: raw1.Value()},
			logentry.TablePut{Key: raw2.Key(), Value: raw2.Value()},
		},
		CatalogChange: opt.Some(commitrequest.CatalogChange{}),
	})

	// Open a reader and a writer at s0 BEFORE backfill writes row 1.
	readerTx, closeR := qpOpenTx(t, p)
	defer closeR()
	if _, _, err := readerTx.Get(nil, raw1.Key()); err != nil {
		t.Fatal(err)
	}
	readReq, _, err := readerTx.Request()
	if err != nil {
		t.Fatal(err)
	}

	writerTx, closeW := qpOpenTx(t, p)
	defer closeW()
	// Writer updates row 1 PUBLIC column name="user-new" using oldTbl (no RowID, no hidden_wo).
	stmtW, _ := writerTx.BeginStatement(0)
	writerTx.UseTable(oldDef.ID, "public", "items", qpIdent("public", "items"))
	upd := qpMustRow(t, oldTbl, types.Int64Value(1), types.StringValue("user-new"))
	if err := rowwrite.Apply(writerTx, stmtW, &oldTbl, "UPDATE", rowwrite.Change{Old: opt.Some(qpMustKVRow(t, oldTbl, raw1)), New: qpCheckedOf(t, oldTbl, upd)}); err != nil {
		t.Fatal(err)
	}

	// Commit a BackfillWrites entry for row 1 WITHOUT changing the catalog version.
	bfRow := qpMustRow(t, tbl, types.Int64Value(1), types.StringValue("old"), types.Int64Value(999))
	bfVal := codec.PrependRowID(bfRow.Value(), ids.RowID(42))
	bfLSN := qpCommitRaw(t, p, commitrequest.Request{
		Snapshot:           s0,
		BaseCatalogVersion: ids.CatalogVersion(s0),
		BackfillWrites:     []commitrequest.Range{commitrequest.Point(raw1.Key())},
		Mutations:          []logentry.Mutation{logentry.TablePut{Key: raw1.Key(), Value: bfVal}},
	})

	// 1. Ordinary reader does NOT conflict with BackfillWrites.
	ansR, err := p.adj.Commit(t.Context(), readReq)
	if err != nil || ansR.Kind != commitrequest.Committed {
		t.Fatalf("reader vs BackfillWrites = (%+v, %v), want Committed", ansR, err)
	}

	// 2. Writer commits via commitCatalog: gets BuildAgain (catalog unchanged!),
	//    waits for view.LSN() >= bfLSN, rebuilds at L1, merges RowID=42 and hidden_wo=999,
	//    preserves name="user-new", and commits without looping.
	sendCalls := 0
	cr, err := p.commitCatalog(t.Context(), writerTx, func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
		sendCalls++
		return p.adj.Commit(ctx, req)
	}, commitrequest.DiskFullAdmitClient, nil, commitEffects{})
	if err != nil || !cr.committed || sendCalls != 2 {
		t.Fatalf("writer commitCatalog = (cr=%+v, err=%v, calls=%d), want committed in 2 calls", cr, err, sendCalls)
	}
	if err := p.waitApplied(t.Context(), cr.ansLSN); err != nil {
		t.Fatal(err)
	}
	view, err := p.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	gotVal, found, err := view.Get(raw1.Key())
	_ = view.Close()
	if err != nil || !found {
		t.Fatalf("row 1 after writer commit: found=%v err=%v", found, err)
	}
	st, err := tbl.DecodeStored(raw1.Key(), gotVal)
	if err != nil {
		t.Fatal(err)
	}
	kv, err := st.Row(nil, codec.Every())
	if err != nil {
		t.Fatal(err)
	}
	vals, rid := kv.Values(), kv.RowID()
	if rid != 42 || !types.Equal(vals[1], types.StringValue("user-new")) || !types.Equal(vals[2], types.Int64Value(999)) {
		t.Fatalf("row 1 after merge = (rid=%d, name=%v, hidden_wo=%v), want (42, user-new, 999)", rid, vals[1], vals[2])
	}
	_ = bfLSN

	// 3. Writer updating row 2 (NOT yet backfilled, rowID=0) allocates a fresh RowID via
	//    keys.RowIdCounter (0x18) Mark + CounterRaise during BuildAgain and persists it.
	txAlloc, closeA := qpOpenTx(t, p)
	defer closeA()
	stmtA, _ := txAlloc.BeginStatement(0)
	txAlloc.UseTable(oldDef.ID, "public", "items", qpIdent("public", "items"))
	upd2 := qpMustRow(t, oldTbl, types.Int64Value(2), types.StringValue("r2-new"))
	if err := rowwrite.Apply(txAlloc, stmtA, &oldTbl, "UPDATE", rowwrite.Change{Old: opt.Some(qpMustKVRow(t, oldTbl, raw2)), New: qpCheckedOf(t, oldTbl, upd2)}); err != nil {
		t.Fatal(err)
	}
	req2, _, err := txAlloc.Request()
	if err != nil {
		t.Fatal(err)
	}
	_ = txAlloc.Close()
	rebuilt2, err := p.buildAgain(t.Context(), txAlloc, req2, cr.ansLSN)
	if err != nil {
		t.Fatalf("row 2 buildAgain (SHARED RowID alloc): %v", err)
	}
	ctrKey, err := tablekey.RowIdCounterKey(def.ID, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	hasMark := false
	for _, m := range rebuilt2.Marks {
		if k, ok := keys.KindOf(m.Key); ok && k == keys.RowIdCounter && bytes.Equal(m.Key, ctrKey) {
			hasMark = true
		}
	}
	hasRaise := len(rebuilt2.CounterRaises) == 1 && bytes.Equal(rebuilt2.CounterRaises[0].Key, ctrKey)
	if !hasMark || !hasRaise {
		t.Fatalf("rebuilt2 missing RowIdCounter Mark/Raise: hasMark=%t raises=%+v", hasMark, rebuilt2.CounterRaises)
	}
	ansAlloc, err := p.adj.Commit(t.Context(), rebuilt2)
	if err != nil || ansAlloc.Kind != commitrequest.Committed {
		t.Fatalf("row 2 Commit = (%+v, %v), want Committed", ansAlloc, err)
	}
	p.adj.Release(ansAlloc.Ticket)
	if err := p.waitApplied(t.Context(), ansAlloc.LSN); err != nil {
		t.Fatal(err)
	}
	view2, err := p.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	ctrBytes, found, err := view2.Get(ctrKey)
	_ = view2.Close()
	if err != nil || !found {
		t.Fatalf("RowIdCounter missing after commit: found=%v err=%v", found, err)
	}
	highest, err := codec.DecodeRowIDCounter(ctrBytes)
	if err != nil || highest < rebuilt2.CounterRaises[0].Floor {
		t.Fatalf("RowIdCounter = (%d, %v), want >= %d", highest, err, rebuilt2.CounterRaises[0].Floor)
	}
}

type rowWriteTestRows struct {
	def  *catalog.Table
	from []byte
}

func (r *rowWriteTestRows) Def() *catalog.Table { return r.def }
func (r *rowWriteTestRows) From() []byte        { return r.from }

func TestBuildAgainRealBuilderViaRowWriteRows(t *testing.T) {
	// Ensure errors package import is used and verify Builder.Rows rejects non-rowwrite Rows cleanly.
	b := rowwrite.Builder{}
	err := b.Rows(&rowWriteTestRows{def: catalog.NewTable(1)}, catalog.NewTable(1), nil, func([]byte) ([]byte, bool, error) { return nil, false, nil }, nil)
	if err == nil || errors.Is(err, txn.ErrNewRule) {
		t.Fatalf("unexpected error for foreign Rows: %v", err)
	}
}

func TestDoubleBuildAgainPreservesRebuildReadsAndRejectsDuplicateUnique(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode string // "unrelated", "finalized", "rollback"
	}{
		{name: "unrelated_ddl", mode: "unrelated"},
		{name: "finalized_pending_cleared", mode: "finalized"},
		{name: "rollback_clears_stale_unique", mode: "rollback"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t, true)
			p := e.start(t, &fixedClock{t0})
			defer func() { _ = p.Drain(t.Context()) }()

			oldDef := catalog.NewTable(210)
			oldDef.Shared = true
			_, _ = oldDef.AddColumn("id", types.Of(types.Int64))
			_, _ = oldDef.AddColumn("email", types.Of(types.String))
			_ = oldDef.SetPrimaryKey("pk", []catalog.ColumnID{1})
			t3Def := catalog.NewTable(211)
			_, _ = t3Def.AddColumn("id", types.Of(types.Int64))
			_ = t3Def.SetPrimaryKey("pk", []catalog.ColumnID{1})
			catLSN := qpCommitRaw(t, p, commitrequest.Request{
				Snapshot: e.log.CommittedLSN(),
				Mutations: []logentry.Mutation{
					logentry.TablePut{Key: catalog.DescriptorKey(oldDef.ID), Value: qpMustEncodeDesc(t, oldDef)},
					logentry.TablePut{Key: catalog.DescriptorKey(t3Def.ID), Value: qpMustEncodeDesc(t, t3Def)},
				},
				CatalogChange: opt.Some(commitrequest.CatalogChange{}),
			})

			oldTbl := codec.Prepare(catalog.TableRef{Def: oldDef, Name: "public.users", NameIdent: qpIdent("public", "users")})
			r1 := qpMustRow(t, oldTbl, types.Int64Value(1), types.StringValue("dup@example.com"))
			r2 := qpMustRow(t, oldTbl, types.Int64Value(2), types.StringValue("dup@example.com"))

			tx, closeTx := qpOpenTx(t, p)
			defer closeTx()
			stmt, _ := tx.BeginStatement(0)
			tx.UseTable(oldDef.ID, "public", "users", qpIdent("public", "users"))
			if err := rowwrite.Apply(tx, stmt, &oldTbl, "INSERT", rowwrite.Change{New: qpCheckedOf(t, oldTbl, r1)}); err != nil {
				t.Fatal(err)
			}
			req0, _, err := tx.Request()
			if err != nil {
				t.Fatal(err)
			}
			_ = tx.Close()

			// L1: stage UNIQUE(email) in WRITE_ONLY with PendingDDL.
			v1 := oldDef.Clone()
			uid, err := v1.AddUnique("u_email", []catalog.ColumnID{2})
			if err != nil {
				t.Fatal(err)
			}
			v1.Uniques[0].Stage = catalog.StageWriteOnly
			v1.PendingDDL = []catalog.PendingDDL{catalog.PendingAddUnique{
				Header:       catalog.PendingDDLHeader{JobID: qpJobID(t, 21), Stage: catalog.StageWriteOnly, StopSeq: 1},
				ConstraintID: uid,
			}}
			catLSN1 := qpCommitRaw(t, p, commitrequest.Request{
				Snapshot:           catLSN,
				BaseCatalogVersion: ids.CatalogVersion(catLSN),
				Mutations:          []logentry.Mutation{logentry.TablePut{Key: catalog.DescriptorKey(v1.ID), Value: qpMustEncodeDesc(t, v1)}},
				CatalogChange:      opt.Some(commitrequest.CatalogChange{}),
			})
			rebuilt1, err := p.buildAgain(t.Context(), tx, req0, catLSN1)
			if err != nil {
				t.Fatalf("1st buildAgain: %v", err)
			}
			if len(rebuilt1.RebuildReads.Ranges) == 0 {
				t.Fatalf("1st buildAgain produced empty RebuildReads")
			}

			// L2: trigger a 2nd BuildAgain.
			var muts []logentry.Mutation
			switch tc.mode {
			case "unrelated":
				t3Next := t3Def.Clone()
				_, _ = t3Next.AddColumn("note", typestest.Nullable(types.Of(types.String)))
				muts = []logentry.Mutation{logentry.TablePut{Key: catalog.DescriptorKey(t3Next.ID), Value: qpMustEncodeDesc(t, t3Next)}}
			case "finalized":
				v2 := v1.Clone()
				v2.Uniques[0].Stage = catalog.StagePublic
				v2.PendingDDL = nil
				muts = []logentry.Mutation{logentry.TablePut{Key: catalog.DescriptorKey(v2.ID), Value: qpMustEncodeDesc(t, v2)}}
			case "rollback":
				muts = []logentry.Mutation{logentry.TablePut{Key: catalog.DescriptorKey(oldDef.ID), Value: qpMustEncodeDesc(t, oldDef)}}
			}
			catLSN2 := qpCommitRaw(t, p, commitrequest.Request{
				Snapshot:           catLSN1,
				BaseCatalogVersion: ids.CatalogVersion(catLSN1),
				Mutations:          muts,
				CatalogChange:      opt.Some(commitrequest.CatalogChange{}),
			})
			rebuilt2, err := p.buildAgain(t.Context(), tx, rebuilt1, catLSN2)
			if err != nil {
				t.Fatalf("2nd buildAgain: %v", err)
			}

			if tc.mode == "rollback" {
				uSpan := tablekey.UniqueEntryGroupSpan(oldDef.ID)
				for _, m := range rebuilt2.Mutations {
					if put, ok := m.(logentry.TablePut); ok && uSpan.Contains(put.Key) {
						t.Fatalf("2nd buildAgain after rollback kept stale UniqueEntry %x", put.Key)
					}
				}
				return
			}

			if len(rebuilt2.RebuildReads.Ranges) == 0 {
				t.Fatalf("2nd buildAgain wiped RebuildReads.Ranges")
			}
			if rebuilt2.RebuildReads.Snapshot != catLSN2 {
				t.Fatalf("2nd buildAgain RebuildReads.Snapshot = %d, want %d", rebuilt2.RebuildReads.Snapshot, catLSN2)
			}

			// Concurrent writer commits duplicate email after L2.
			dupKey, err := tablekey.UniqueEntryKey(oldDef.ID, uid, keyspace.NoTenant(),
				[]tablekey.EntryValue{tablekey.EntryOf(tablekey.String("dup@example.com"), false)},
				[]tablekey.Value{tablekey.Int64(2)})
			if err != nil {
				t.Fatal(err)
			}
			qpCommitRaw(t, p, commitrequest.Request{
				Snapshot:           catLSN2,
				BaseCatalogVersion: ids.CatalogVersion(catLSN2),
				Writes:             []commitrequest.Range{commitrequest.Point(r2.Key()), commitrequest.Point(dupKey)},
				Mutations: []logentry.Mutation{
					logentry.TablePut{Key: r2.Key(), Value: r2.Value()},
					logentry.TablePut{Key: dupKey, Value: nil},
				},
			})

			ans, err := p.adj.Commit(t.Context(), rebuilt2)
			if err != nil || ans.Kind != commitrequest.Aborted || ans.Reason != commitrequest.Conflict {
				t.Fatalf("tx commit after 2nd buildAgain = (%+v, %v), want Aborted Conflict", ans, err)
			}
			conflicted := tx.Conflicted(ans.Read)
			if !conflicted.Named || conflicted.Name.KeyType != catalog.KeyTypeUnique || conflicted.Name.KeyName != "u_email" {
				t.Fatalf("Conflicted(%d) = %+v, want UNIQUE u_email", ans.Read, conflicted)
			}
		})
	}
}

func TestDoubleBuildAgainPreservesRebuildReadsAndRejectsEnforcedLink(t *testing.T) {
	e := newEnv(t, true)
	p := e.start(t, &fixedClock{t0})
	defer func() { _ = p.Drain(t.Context()) }()

	parentOld := catalog.NewTable(220)
	parentOld.Shared = true
	_, _ = parentOld.AddColumn("id", types.Of(types.Int64))
	_ = parentOld.SetPrimaryKey("pk", []catalog.ColumnID{1})

	childOld := catalog.NewTable(221)
	childOld.Shared = true
	_, _ = childOld.AddColumn("id", types.Of(types.Int64))
	_, _ = childOld.AddColumn("parent_id", types.Of(types.Int64))
	_ = childOld.SetPrimaryKey("pk", []catalog.ColumnID{1})
	childIx, _ := childOld.AddIndex(2)

	t3Def := catalog.NewTable(222)
	_, _ = t3Def.AddColumn("id", types.Of(types.Int64))
	_ = t3Def.SetPrimaryKey("pk", []catalog.ColumnID{1})

	pTbl := codec.Prepare(catalog.TableRef{Def: parentOld, Name: "public.parents", NameIdent: qpIdent("public", "parents")})
	pRow := qpMustRow(t, pTbl, types.Int64Value(1))
	catLSN := qpCommitRaw(t, p, commitrequest.Request{
		Snapshot: e.log.CommittedLSN(),
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: catalog.DescriptorKey(parentOld.ID), Value: qpMustEncodeDesc(t, parentOld)},
			logentry.TablePut{Key: catalog.DescriptorKey(childOld.ID), Value: qpMustEncodeDesc(t, childOld)},
			logentry.TablePut{Key: catalog.DescriptorKey(t3Def.ID), Value: qpMustEncodeDesc(t, t3Def)},
			logentry.TablePut{Key: pRow.Key(), Value: pRow.Value()},
		},
		CatalogChange: opt.Some(commitrequest.CatalogChange{}),
	})

	tx, closeTx := qpOpenTx(t, p)
	defer closeTx()
	stmt, _ := tx.BeginStatement(0)
	tx.UseTable(parentOld.ID, "public", "parents", qpIdent("public", "parents"))
	if err := rowwrite.Apply(tx, stmt, &pTbl, "DELETE", rowwrite.Change{Old: opt.Some(qpMustKVRow(t, pTbl, pRow))}); err != nil {
		t.Fatal(err)
	}
	req0, _, err := tx.Request()
	if err != nil {
		t.Fatal(err)
	}
	_ = tx.Close()

	// L1: stage ENFORCED link children.parent_id -> parents.id.
	childNew := childOld.Clone()
	linkID, _ := childNew.AddLink(catalog.Link{
		Name: "p_link", Columns: []catalog.ColumnID{2}, TargetTable: parentOld.ID,
		TargetSchema: "public", TargetName: "parents", Enforced: true, Stage: catalog.StageWriteOnly,
	})
	childNew.PendingDDL = []catalog.PendingDDL{catalog.PendingAddLink{
		Header: catalog.PendingDDLHeader{JobID: qpJobID(t, 22), Stage: catalog.StageWriteOnly, StopSeq: 1},
		LinkID: linkID,
	}}
	parentNew := parentOld.Clone()
	parentNew.AddIncomingTableLink(catalog.IncomingTableLink{
		ChildKind: catalog.KindTable, Table: childOld.ID, Link: linkID,
		TableName: "public.children", LinkName: "p_link", Enforced: true, Stage: catalog.StageWriteOnly,
	})
	catLSN1 := qpCommitRaw(t, p, commitrequest.Request{
		Snapshot:           catLSN,
		BaseCatalogVersion: ids.CatalogVersion(catLSN),
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: catalog.DescriptorKey(parentNew.ID), Value: qpMustEncodeDesc(t, parentNew)},
			logentry.TablePut{Key: catalog.DescriptorKey(childNew.ID), Value: qpMustEncodeDesc(t, childNew)},
		},
		CatalogChange: opt.Some(commitrequest.CatalogChange{}),
	})
	rebuilt1, err := p.buildAgain(t.Context(), tx, req0, catLSN1)
	if err != nil {
		t.Fatalf("1st buildAgain: %v", err)
	}
	if len(rebuilt1.RebuildReads.Ranges) == 0 {
		t.Fatalf("1st buildAgain produced empty RebuildReads")
	}

	// L2: unrelated DDL on t3 triggers 2nd BuildAgain.
	t3Next := t3Def.Clone()
	_, _ = t3Next.AddColumn("note", typestest.Nullable(types.Of(types.String)))
	catLSN2 := qpCommitRaw(t, p, commitrequest.Request{
		Snapshot:           catLSN1,
		BaseCatalogVersion: ids.CatalogVersion(catLSN1),
		Mutations:          []logentry.Mutation{logentry.TablePut{Key: catalog.DescriptorKey(t3Next.ID), Value: qpMustEncodeDesc(t, t3Next)}},
		CatalogChange:      opt.Some(commitrequest.CatalogChange{}),
	})
	rebuilt2, err := p.buildAgain(t.Context(), tx, rebuilt1, catLSN2)
	if err != nil {
		t.Fatalf("2nd buildAgain: %v", err)
	}
	if len(rebuilt2.RebuildReads.Ranges) == 0 {
		t.Fatalf("2nd buildAgain wiped RebuildReads.Ranges")
	}

	// Concurrent child insert after L2 writes forward bitmap chunk for parent_id=1.
	fwdKey, err := tablekey.BitmapForwardKey(childOld.ID, childIx, keyspace.NoTenant(), tablekey.BitmapOf(tablekey.Int64(1)), 0)
	if err != nil {
		t.Fatal(err)
	}
	qpCommitRaw(t, p, commitrequest.Request{
		Snapshot:           catLSN2,
		BaseCatalogVersion: ids.CatalogVersion(catLSN2),
		Writes:             []commitrequest.Range{commitrequest.Point(fwdKey)},
		Mutations:          []logentry.Mutation{logentry.TablePut{Key: fwdKey, Value: []byte{1}}},
	})
	ans, err := p.adj.Commit(t.Context(), rebuilt2)
	if err != nil || ans.Kind != commitrequest.Aborted || ans.Reason != commitrequest.Conflict {
		t.Fatalf("parent delete commit after 2nd buildAgain = (%+v, %v), want Aborted Conflict", ans, err)
	}
	c := tx.Conflicted(ans.Read)
	if !c.Named || c.Name.Object != "children" || c.Name.KeyType != catalog.KeyTypeIndex {
		t.Fatalf("Conflicted(%d) = %+v, want INDEX read on children", ans.Read, c)
	}
}

// Each BuildAgain replaces the RebuildReads of the one before, so the record
// of the reads counts the probes of the last one alone.
func TestRepeatedBuildAgainReleasesReplacedRebuildReads(t *testing.T) {
	const rows, rounds, emailLen = 1000, 6, 500
	e := newEnv(t, true)
	p := e.start(t, &fixedClock{t0})
	defer func() { _ = p.Drain(t.Context()) }()

	oldDef := catalog.NewTable(240)
	oldDef.Shared = true
	_, _ = oldDef.AddColumn("id", types.Of(types.Int64))
	_, _ = oldDef.AddColumn("email", types.Of(types.String))
	_ = oldDef.SetPrimaryKey("pk", []catalog.ColumnID{1})
	catLSN := qpCommitRaw(t, p, commitrequest.Request{
		Snapshot:      e.log.CommittedLSN(),
		Mutations:     []logentry.Mutation{logentry.TablePut{Key: catalog.DescriptorKey(oldDef.ID), Value: qpMustEncodeDesc(t, oldDef)}},
		CatalogChange: opt.Some(commitrequest.CatalogChange{}),
	})
	tbl := codec.Prepare(catalog.TableRef{Def: oldDef, Name: "public.users", NameIdent: qpIdent("public", "users")})

	tx, closeTx := qpOpenTx(t, p)
	defer closeTx()
	stmt, _ := tx.BeginStatement(0)
	tx.UseTable(oldDef.ID, "public", "users", qpIdent("public", "users"))
	for i := range rows {
		email := fmt.Sprintf("%0*d", emailLen, i)
		r := qpMustRow(t, tbl, types.Int64Value(int64(i)), types.StringValue(email))
		if err := rowwrite.Apply(tx, stmt, &tbl, "INSERT", rowwrite.Change{New: qpCheckedOf(t, tbl, r)}); err != nil {
			t.Fatal(err)
		}
	}
	req, _, err := tx.Request()
	if err != nil {
		t.Fatal(err)
	}
	_ = tx.Close()

	staged := oldDef.Clone()
	uid, err := staged.AddUnique("u_email", []catalog.ColumnID{2})
	if err != nil {
		t.Fatal(err)
	}
	staged.Uniques[0].Stage = catalog.StageWriteOnly
	staged.PendingDDL = []catalog.PendingDDL{catalog.PendingAddUnique{
		Header:       catalog.PendingDDLHeader{JobID: qpJobID(t, 24), Stage: catalog.StageWriteOnly, StopSeq: 1},
		ConstraintID: uid,
	}}
	stagedLSN := qpCommitRaw(t, p, commitrequest.Request{
		Snapshot:           catLSN,
		BaseCatalogVersion: ids.CatalogVersion(catLSN),
		Mutations:          []logentry.Mutation{logentry.TablePut{Key: catalog.DescriptorKey(staged.ID), Value: qpMustEncodeDesc(t, staged)}},
		CatalogChange:      opt.Some(commitrequest.CatalogChange{}),
	})

	for round := range rounds {
		req, err = p.buildAgain(t.Context(), tx, req, stagedLSN)
		if err != nil {
			t.Fatalf("buildAgain %d: %v", round, err)
		}
		var probed int64
		for _, r := range req.RebuildReads.Ranges {
			probed += account.RangeReadSize(r.Lower, r.Upper)
		}
		// The rounds together pass the limit, and each round alone does not.
		if probed >= account.ReadRecordMax/2 || probed*rounds <= account.ReadRecordMax {
			t.Fatalf("buildAgain %d probed %d bytes, which does not test the limit", round, probed)
		}
		if err := tx.Recount(); err != nil {
			t.Fatalf("Recount after buildAgain %d: %v", round, err)
		}
	}
}

func TestBuildAgainMultiTableAndTruncateVisibility(t *testing.T) {
	setupLinkedAtS0 := func(t *testing.T) (*Processor, *txn.Tx, func(), *catalog.Table, *catalog.Table, codec.Table, codec.Table, codec.Row, codec.Row, logentry.LSN, logentry.LSN) {
		t.Helper()
		e := newEnv(t, true)
		p := e.start(t, &fixedClock{t0})
		t.Cleanup(func() { _ = p.Drain(t.Context()) })

		parentOld := catalog.NewTable(230)
		parentOld.Shared = true
		_, _ = parentOld.AddColumn("id", types.Of(types.Int64))
		_ = parentOld.SetPrimaryKey("pk", []catalog.ColumnID{1})

		childOld := catalog.NewTable(231)
		childOld.Shared = true
		_, _ = childOld.AddColumn("id", types.Of(types.Int64))
		_, _ = childOld.AddColumn("parent_id", types.Of(types.Int64))
		_ = childOld.SetPrimaryKey("pk", []catalog.ColumnID{1})
		childIx, _ := childOld.AddIndex(2)

		pTbl := codec.Prepare(catalog.TableRef{Def: parentOld, Name: "public.parents", NameIdent: qpIdent("public", "parents")})
		cTbl := codec.Prepare(catalog.TableRef{Def: childOld, Name: "public.children", NameIdent: qpIdent("public", "children")})
		pRow := qpMustRow(t, pTbl, types.Int64Value(1))
		cRow := qpMustRow(t, cTbl, types.Int64Value(10), types.Int64Value(1))
		cVal := codec.PrependRowID(cRow.Value(), ids.RowID(1))
		fwdKey, err := tablekey.BitmapForwardKey(childOld.ID, childIx, keyspace.NoTenant(), tablekey.BitmapOf(tablekey.Int64(1)), 0)
		if err != nil {
			t.Fatal(err)
		}
		catLSN := qpCommitRaw(t, p, commitrequest.Request{
			Snapshot: e.log.CommittedLSN(),
			Mutations: []logentry.Mutation{
				logentry.TablePut{Key: catalog.DescriptorKey(parentOld.ID), Value: qpMustEncodeDesc(t, parentOld)},
				logentry.TablePut{Key: catalog.DescriptorKey(childOld.ID), Value: qpMustEncodeDesc(t, childOld)},
				logentry.TablePut{Key: pRow.Key(), Value: pRow.Value()},
				logentry.TablePut{Key: cRow.Key(), Value: cVal},
				logentry.TablePut{Key: fwdKey, Value: []byte{1}},
			},
			CatalogChange: opt.Some(commitrequest.CatalogChange{}),
		})
		// Open tx at S0 before committing the staged ENFORCED link at L1.
		tx, closeTx := qpOpenTx(t, p)

		childNew := childOld.Clone()
		linkID, _ := childNew.AddLink(catalog.Link{
			Name: "p_link", Columns: []catalog.ColumnID{2}, TargetTable: parentOld.ID,
			TargetSchema: "public", TargetName: "parents", Enforced: true, Stage: catalog.StageWriteOnly,
		})
		childNew.PendingDDL = []catalog.PendingDDL{catalog.PendingAddLink{
			Header: catalog.PendingDDLHeader{JobID: qpJobID(t, 23), Stage: catalog.StageWriteOnly, StopSeq: 1},
			LinkID: linkID,
		}}
		parentNew := parentOld.Clone()
		parentNew.AddIncomingTableLink(catalog.IncomingTableLink{
			ChildKind: catalog.KindTable, Table: childOld.ID, Link: linkID,
			TableName: "public.children", LinkName: "p_link", Enforced: true, Stage: catalog.StageWriteOnly,
		})
		catLSN2 := qpCommitRaw(t, p, commitrequest.Request{
			Snapshot:           catLSN,
			BaseCatalogVersion: ids.CatalogVersion(catLSN),
			Mutations: []logentry.Mutation{
				logentry.TablePut{Key: catalog.DescriptorKey(parentNew.ID), Value: qpMustEncodeDesc(t, parentNew)},
				logentry.TablePut{Key: catalog.DescriptorKey(childNew.ID), Value: qpMustEncodeDesc(t, childNew)},
			},
			CatalogChange: opt.Some(commitrequest.CatalogChange{}),
		})
		return p, tx, closeTx, parentOld, childOld, pTbl, cTbl, pRow, cRow.WithRowID(1), catLSN, catLSN2
	}

	wantConflict := func(t *testing.T, name string, err error) {
		t.Helper()
		ce, ok := errors.AsType[conflictError](err)
		if !ok || ce.reason != commitrequest.Conflict {
			t.Fatalf("%s: buildAgain err = %v, want conflictError", name, err)
		}
	}

	t.Run("delete_parent_insert_child", func(t *testing.T) {
		p, tx, closeTx, pDef, cDef, pTbl, cTbl, pRow, _, _, l1 := setupLinkedAtS0(t)
		defer closeTx()
		s1, _ := tx.BeginStatement(0)
		tx.UseTable(pDef.ID, "public", "parents", qpIdent("public", "parents"))
		tx.UseTable(cDef.ID, "public", "children", qpIdent("public", "children"))
		if err := rowwrite.Apply(tx, s1, &pTbl, "DELETE", rowwrite.Change{Old: opt.Some(qpMustKVRow(t, pTbl, pRow))}); err != nil {
			t.Fatal(err)
		}
		cNew := qpMustRow(t, cTbl, types.Int64Value(20), types.Int64Value(1))
		if err := rowwrite.Apply(tx, s1, &cTbl, "INSERT", rowwrite.Change{New: qpCheckedOf(t, cTbl, cNew)}); err != nil {
			t.Fatal(err)
		}
		req, _, err := tx.Request()
		if err != nil {
			t.Fatal(err)
		}
		_ = tx.Close()
		_, err = p.buildAgain(t.Context(), tx, req, l1)
		wantConflict(t, "delete_parent_insert_child", err)
	})

	t.Run("truncate_parent_insert_child", func(t *testing.T) {
		p, tx, closeTx, pDef, cDef, pTbl, cTbl, _, _, _, l1 := setupLinkedAtS0(t)
		defer closeTx()
		s1, _ := tx.BeginStatement(0)
		tx.UseTable(pDef.ID, "public", "parents", qpIdent("public", "parents"))
		tx.UseTable(cDef.ID, "public", "children", qpIdent("public", "children"))
		if err := rowwrite.TruncateTable(tx, pTbl); err != nil {
			t.Fatal(err)
		}
		cNew := qpMustRow(t, cTbl, types.Int64Value(20), types.Int64Value(1))
		if err := rowwrite.Apply(tx, s1, &cTbl, "INSERT", rowwrite.Change{New: qpCheckedOf(t, cTbl, cNew)}); err != nil {
			t.Fatal(err)
		}
		req, _, err := tx.Request()
		if err != nil {
			t.Fatal(err)
		}
		_ = tx.Close()
		_, err = p.buildAgain(t.Context(), tx, req, l1)
		wantConflict(t, "truncate_parent_insert_child", err)
	})

	t.Run("insert_parent_insert_child", func(t *testing.T) {
		p, tx, closeTx, pDef, cDef, pTbl, cTbl, _, _, _, l1 := setupLinkedAtS0(t)
		defer closeTx()
		s1, _ := tx.BeginStatement(0)
		tx.UseTable(pDef.ID, "public", "parents", qpIdent("public", "parents"))
		tx.UseTable(cDef.ID, "public", "children", qpIdent("public", "children"))
		pNew := qpMustRow(t, pTbl, types.Int64Value(2))
		cNew := qpMustRow(t, cTbl, types.Int64Value(20), types.Int64Value(2))
		if err := rowwrite.Apply(tx, s1, &pTbl, "INSERT", rowwrite.Change{New: qpCheckedOf(t, pTbl, pNew)}); err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(tx, s1, &cTbl, "INSERT", rowwrite.Change{New: qpCheckedOf(t, cTbl, cNew)}); err != nil {
			t.Fatal(err)
		}
		req, _, err := tx.Request()
		if err != nil {
			t.Fatal(err)
		}
		_ = tx.Close()
		_, err = p.buildAgain(t.Context(), tx, req, l1)
		wantConflict(t, "insert_parent_insert_child", err)
	})

	t.Run("delete_child_delete_parent", func(t *testing.T) {
		p, tx, closeTx, pDef, cDef, pTbl, cTbl, pRow, cRow, _, l1 := setupLinkedAtS0(t)
		defer closeTx()
		s1, _ := tx.BeginStatement(0)
		tx.UseTable(pDef.ID, "public", "parents", qpIdent("public", "parents"))
		tx.UseTable(cDef.ID, "public", "children", qpIdent("public", "children"))
		if err := rowwrite.Apply(tx, s1, &cTbl, "DELETE", rowwrite.Change{Old: opt.Some(qpMustKVRow(t, cTbl, cRow))}); err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(tx, s1, &pTbl, "DELETE", rowwrite.Change{Old: opt.Some(qpMustKVRow(t, pTbl, pRow))}); err != nil {
			t.Fatal(err)
		}
		req, _, err := tx.Request()
		if err != nil {
			t.Fatal(err)
		}
		_ = tx.Close()
		_, err = p.buildAgain(t.Context(), tx, req, l1)
		wantConflict(t, "delete_child_delete_parent", err)
	})

	t.Run("truncate_child_delete_parent", func(t *testing.T) {
		p, tx, closeTx, pDef, cDef, pTbl, cTbl, pRow, _, _, l1 := setupLinkedAtS0(t)
		defer closeTx()
		s1, _ := tx.BeginStatement(0)
		tx.UseTable(pDef.ID, "public", "parents", qpIdent("public", "parents"))
		tx.UseTable(cDef.ID, "public", "children", qpIdent("public", "children"))
		if err := rowwrite.TruncateTable(tx, cTbl); err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(tx, s1, &pTbl, "DELETE", rowwrite.Change{Old: opt.Some(qpMustKVRow(t, pTbl, pRow))}); err != nil {
			t.Fatal(err)
		}
		req, _, err := tx.Request()
		if err != nil {
			t.Fatal(err)
		}
		_ = tx.Close()
		rebuilt, err := p.buildAgain(t.Context(), tx, req, l1)
		if err != nil {
			t.Fatalf("truncate_child_delete_parent buildAgain failed: %v", err)
		}
		if len(rebuilt.RebuildReads.Ranges) == 0 {
			t.Fatalf("expected RebuildReads recorded for child index probe")
		}
	})

	t.Run("truncate_table_insert_unique", func(t *testing.T) {
		e := newEnv(t, true)
		p := e.start(t, &fixedClock{t0})
		defer func() { _ = p.Drain(t.Context()) }()

		oldDef := catalog.NewTable(232)
		oldDef.Shared = true
		_, _ = oldDef.AddColumn("id", types.Of(types.Int64))
		_, _ = oldDef.AddColumn("email", types.Of(types.String))
		_ = oldDef.SetPrimaryKey("pk", []catalog.ColumnID{1})
		oldTbl := codec.Prepare(catalog.TableRef{Def: oldDef, Name: "public.u", NameIdent: qpIdent("public", "u")})
		preRow := qpMustRow(t, oldTbl, types.Int64Value(99), types.StringValue("dup@example.com"))
		s0 := qpCommitRaw(t, p, commitrequest.Request{
			Snapshot: e.log.CommittedLSN(),
			Mutations: []logentry.Mutation{
				logentry.TablePut{Key: catalog.DescriptorKey(oldDef.ID), Value: qpMustEncodeDesc(t, oldDef)},
				logentry.TablePut{Key: preRow.Key(), Value: preRow.Value()},
			},
			CatalogChange: opt.Some(commitrequest.CatalogChange{}),
		})
		tx, closeTx := qpOpenTx(t, p)
		defer closeTx()

		newDef := oldDef.Clone()
		uid, _ := newDef.AddUnique("u_email", []catalog.ColumnID{2})
		newDef.Uniques[0].Stage = catalog.StageWriteOnly
		newDef.PendingDDL = []catalog.PendingDDL{catalog.PendingAddUnique{
			Header:       catalog.PendingDDLHeader{JobID: qpJobID(t, 24), Stage: catalog.StageWriteOnly, StopSeq: 1},
			ConstraintID: uid,
		}}
		preUnique, err := tablekey.UniqueEntryKey(oldDef.ID, uid, keyspace.NoTenant(),
			[]tablekey.EntryValue{tablekey.EntryOf(tablekey.String("dup@example.com"), false)},
			[]tablekey.Value{tablekey.Int64(99)})
		if err != nil {
			t.Fatal(err)
		}
		l1 := qpCommitRaw(t, p, commitrequest.Request{
			Snapshot:           s0,
			BaseCatalogVersion: ids.CatalogVersion(s0),
			Mutations: []logentry.Mutation{
				logentry.TablePut{Key: catalog.DescriptorKey(newDef.ID), Value: qpMustEncodeDesc(t, newDef)},
				logentry.TablePut{Key: preUnique, Value: nil},
			},
			CatalogChange: opt.Some(commitrequest.CatalogChange{}),
		})

		stmt, _ := tx.BeginStatement(0)
		tx.UseTable(oldDef.ID, "public", "u", qpIdent("public", "u"))
		if err := rowwrite.TruncateTable(tx, oldTbl); err != nil {
			t.Fatal(err)
		}
		ins := qpMustRow(t, oldTbl, types.Int64Value(1), types.StringValue("dup@example.com"))
		if err := rowwrite.Apply(tx, stmt, &oldTbl, "INSERT", rowwrite.Change{New: qpCheckedOf(t, oldTbl, ins)}); err != nil {
			t.Fatal(err)
		}
		req, _, err := tx.Request()
		if err != nil {
			t.Fatal(err)
		}
		_ = tx.Close()
		rebuilt, err := p.buildAgain(t.Context(), tx, req, l1)
		if err != nil {
			t.Fatalf("truncate_table_insert_unique buildAgain failed: %v", err)
		}
		if len(rebuilt.RebuildReads.Ranges) == 0 {
			t.Fatalf("expected RebuildReads recorded for UNIQUE probe after TRUNCATE")
		}
	})
}

func TestBuildAgainCheckRowWithNominalType(t *testing.T) {
	e := newEnv(t, true)
	p := e.start(t, &fixedClock{t0})
	defer func() { _ = p.Drain(t.Context()) }()

	nsBytes, err := catalog.EncodeDescriptor(&catalog.Namespace{ID: catalog.PublicID})
	if err != nil {
		t.Fatal(err)
	}
	nt := &catalog.NominalType{ID: 240, Base: types.Of(types.Int64)}
	ntBytes, err := catalog.EncodeDescriptor(nt)
	if err != nil {
		t.Fatal(err)
	}
	ntTarget, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindType, ID: nt.ID})
	if err != nil {
		t.Fatal(err)
	}
	oldDef := catalog.NewTable(241)
	oldDef.Shared = true
	_, _ = oldDef.AddColumn("id", types.Of(types.Int64))
	_, _ = oldDef.AddColumn("val", types.Of(types.Int64))
	_ = oldDef.SetPrimaryKey("pk", []catalog.ColumnID{1})
	s0 := qpCommitRaw(t, p, commitrequest.Request{
		Snapshot: e.log.CommittedLSN(),
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: catalog.DescriptorKey(catalog.PublicID), Value: nsBytes},
			logentry.TablePut{Key: catalog.DescriptorKey(nt.ID), Value: ntBytes},
			logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "my_nominal"), Value: ntTarget},
			logentry.TablePut{Key: catalog.DescriptorKey(oldDef.ID), Value: qpMustEncodeDesc(t, oldDef)},
		},
		CatalogChange: opt.Some(commitrequest.CatalogChange{}),
	})

	tbl := codec.Prepare(catalog.TableRef{Def: oldDef, Name: "public.ck_tbl", NameIdent: qpIdent("public", "ck_tbl")})
	txValid, closeValid := qpOpenTx(t, p)
	defer closeValid()
	txBad, closeBad := qpOpenTx(t, p)
	defer closeBad()
	for i, tx := range []*txn.Tx{txValid, txBad} {
		stmt, _ := tx.BeginStatement(0)
		tx.UseTable(oldDef.ID, "public", "ck_tbl", qpIdent("public", "ck_tbl"))
		val := int64(5)
		if i == 1 {
			val = -3
		}
		row := qpMustRow(t, tbl, types.Int64Value(int64(i+1)), types.Int64Value(val))
		if err := rowwrite.Apply(tx, stmt, &tbl, "INSERT", rowwrite.Change{New: qpCheckedOf(t, tbl, row)}); err != nil {
			t.Fatal(err)
		}
	}
	reqValid, _, err := txValid.Request()
	if err != nil {
		t.Fatal(err)
	}
	reqBad, _, err := txBad.Request()
	if err != nil {
		t.Fatal(err)
	}
	_ = txValid.Close()
	_ = txBad.Close()

	newDef := oldDef.Clone()
	ckID, err := newDef.AddCheck("ck_nom", catalog.Expression{SQL: "CAST(val AS public.my_nominal) > 0"})
	if err != nil {
		t.Fatal(err)
	}
	newDef.Checks[0].Stage = catalog.StageWriteOnly
	newDef.PendingDDL = []catalog.PendingDDL{catalog.PendingAddCheck{
		Header:       catalog.PendingDDLHeader{JobID: qpJobID(t, 25), Stage: catalog.StageWriteOnly, StopSeq: 1},
		ConstraintID: ckID,
	}}
	l1 := qpCommitRaw(t, p, commitrequest.Request{
		Snapshot:           s0,
		BaseCatalogVersion: ids.CatalogVersion(s0),
		Mutations:          []logentry.Mutation{logentry.TablePut{Key: catalog.DescriptorKey(newDef.ID), Value: qpMustEncodeDesc(t, newDef)}},
		CatalogChange:      opt.Some(commitrequest.CatalogChange{}),
	})

	if _, err := p.buildAgain(t.Context(), txValid, reqValid, l1); err != nil {
		t.Fatalf("valid nominal CHECK row failed: %v", err)
	}
	_, err = p.buildAgain(t.Context(), txBad, reqBad, l1)
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.CheckViolation {
		t.Fatalf("violating nominal CHECK row = %v, want CHECK_VIOLATION", err)
	}
}

func qpTableDef(t *testing.T, l *Processor, name string) *catalog.Table {
	t.Helper()
	view, err := l.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	v := l.catalogs.Take(view.CatalogVersion())
	defer func() {
		l.catalogs.Release(v)
		_ = view.Close()
	}()
	target, found, err := v.Reader(view.Get).Name(catalog.PublicID, name)
	if err != nil || !found {
		t.Fatalf("lookup table %s: found=%t err=%v", name, found, err)
	}
	desc, found, err := v.Reader(view.Get).Descriptor(target.ID)
	if err != nil || !found {
		t.Fatalf("descriptor %s (%d): found=%t err=%v", name, target.ID, found, err)
	}
	def, ok := desc.(*catalog.Table)
	if !ok {
		t.Fatalf("descriptor %s is %T, want *catalog.Table", name, desc)
	}
	return def.Clone()
}

func TestBuildAgainStepIndexForDirectConstraintErrors(t *testing.T) {
	wantStepMeta := func(t *testing.T, label string, err error, wantReason reasons.Error, wantStep opt.Val[string]) {
		t.Helper()
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != wantReason {
			t.Fatalf("%s: got %v, want %s", label, err, wantReason.Reason())
		}
		gotStep, hasStep := de.Value(reasons.MetadataStepIndex)
		if want, expect := wantStep.Get(); expect {
			if !hasStep || gotStep != want {
				t.Fatalf("%s: stepIndex = (%q, %t), want (%q, true)", label, gotStep, hasStep, want)
			}
		} else if hasStep {
			t.Fatalf("%s: stepIndex = %q, want absent", label, gotStep)
		}
	}

	t.Run("CHECK", func(t *testing.T) {
		setup := func(t *testing.T) (*Processor, func()) {
			t.Helper()
			e := newEnv(t, true)
			l := startLeader(t, e)
			batch(t, l, step("CREATE TABLE ck_t (id INT64, val INT64, PRIMARY KEY (id))"))
			stage := func() {
				def := qpTableDef(t, l, "ck_t")
				ckID, err := def.AddCheck("ck_pos", catalog.Expression{SQL: "val > 0"})
				if err != nil {
					t.Fatal(err)
				}
				def.Checks[0].Stage = catalog.StageWriteOnly
				def.PendingDDL = []catalog.PendingDDL{catalog.PendingAddCheck{
					Header:       catalog.PendingDDLHeader{JobID: qpJobID(t, 31), Stage: catalog.StageWriteOnly, StopSeq: 1},
					ConstraintID: ckID,
				}}
				qpCommitRaw(t, l, commitrequest.Request{
					Snapshot:      e.log.CommittedLSN(),
					Mutations:     []logentry.Mutation{logentry.TablePut{Key: catalog.DescriptorKey(def.ID), Value: qpMustEncodeDesc(t, def)}},
					CatalogChange: opt.Some(commitrequest.CatalogChange{}),
				})
			}
			return l, stage
		}
		lI, stageI := setup(t)
		iErr := lI.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
			if _, err := it.Execute(step("INSERT INTO ck_t (id, val) VALUES (1, 10)")); err != nil {
				return Rollback, err
			}
			if _, err := it.Execute(step("INSERT INTO ck_t (id, val) VALUES (2, -5)")); err != nil {
				return Rollback, err
			}
			stageI()
			return Commit, nil
		})
		wantStepMeta(t, "interactive CHECK", iErr, reasons.CheckViolation, opt.None[string]())

		lB, stageB := setup(t)
		_, bErr := lB.ExecuteTx(t.Context(), tenant.Key{}, []Step{
			step("INSERT INTO ck_t (id, val) VALUES (1, 10)"),
			step("INSERT INTO ck_t (id, val) VALUES (2, -5)"),
		}, func([]exec.Result) error {
			stageB()
			return nil
		}, nil)
		wantStepMeta(t, "batch CHECK", bErr, reasons.CheckViolation, opt.Some("1"))
	})

	t.Run("UNIQUE", func(t *testing.T) {
		setup := func(t *testing.T) (*env, *Processor, func()) {
			t.Helper()
			e := newEnv(t, true)
			l := startLeader(t, e)
			batch(t, l, step("CREATE TABLE uq_t (id INT64, email STRING, PRIMARY KEY (id))"))
			batch(t, l, step("INSERT INTO uq_t (id, email) VALUES (0, 'dup@x')"))
			stage := func() {
				def := qpTableDef(t, l, "uq_t")
				uid, err := def.AddUnique("u_email", []catalog.ColumnID{2})
				if err != nil {
					t.Fatal(err)
				}
				def.Uniques[0].Stage = catalog.StageWriteOnly
				def.PendingDDL = []catalog.PendingDDL{catalog.PendingAddUnique{
					Header:       catalog.PendingDDLHeader{JobID: qpJobID(t, 32), Stage: catalog.StageWriteOnly, StopSeq: 1},
					ConstraintID: uid,
				}}
				dupKey, err := tablekey.UniqueEntryKey(def.ID, uid, keyspace.NoTenant(),
					[]tablekey.EntryValue{tablekey.EntryOf(tablekey.String("dup@x"), false)},
					[]tablekey.Value{tablekey.Int64(0)})
				if err != nil {
					t.Fatal(err)
				}
				qpCommitRaw(t, l, commitrequest.Request{
					Snapshot: e.log.CommittedLSN(),
					Mutations: []logentry.Mutation{
						logentry.TablePut{Key: catalog.DescriptorKey(def.ID), Value: qpMustEncodeDesc(t, def)},
						logentry.TablePut{Key: dupKey, Value: nil},
					},
					CatalogChange: opt.Some(commitrequest.CatalogChange{}),
				})
			}
			return e, l, stage
		}
		_, lB, stageB := setup(t)
		_, bErr := lB.ExecuteTx(t.Context(), tenant.Key{}, []Step{
			step("INSERT INTO uq_t (id, email) VALUES (1, 'ok@x')"),
			step("INSERT INTO uq_t (id, email) VALUES (2, 'dup@x')"),
		}, func([]exec.Result) error {
			stageB()
			return nil
		}, nil)
		wantStepMeta(t, "batch UNIQUE", bErr, reasons.UniqueViolation, opt.Some("1"))

		_, lI, stageI := setup(t)
		iErr := lI.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
			if _, err := it.Execute(step("INSERT INTO uq_t (id, email) VALUES (1, 'ok@x')")); err != nil {
				return Rollback, err
			}
			if _, err := it.Execute(step("INSERT INTO uq_t (id, email) VALUES (2, 'dup@x')")); err != nil {
				return Rollback, err
			}
			stageI()
			return Commit, nil
		})
		wantStepMeta(t, "interactive UNIQUE", iErr, reasons.UniqueViolation, opt.None[string]())
	})

	t.Run("OUTGOING_LINK", func(t *testing.T) {
		setup := func(t *testing.T) (*Processor, func()) {
			t.Helper()
			e := newEnv(t, true)
			l := startLeader(t, e)
			batch(t, l,
				step("CREATE TABLE out_p (id INT64, PRIMARY KEY (id))"),
				step("CREATE TABLE out_c (id INT64, pid INT64, PRIMARY KEY (id), INDEX (pid))"),
			)
			batch(t, l, step("INSERT INTO out_p (id) VALUES (1)"))
			stage := func() {
				pDef := qpTableDef(t, l, "out_p")
				cDef := qpTableDef(t, l, "out_c")
				linkID, err := cDef.AddLink(catalog.Link{
					Name: "p_link", Columns: []catalog.ColumnID{2}, TargetTable: pDef.ID,
					TargetSchema: "public", TargetName: "out_p", Enforced: true, Stage: catalog.StageWriteOnly,
				})
				if err != nil {
					t.Fatal(err)
				}
				cDef.PendingDDL = []catalog.PendingDDL{catalog.PendingAddLink{
					Header: catalog.PendingDDLHeader{JobID: qpJobID(t, 33), Stage: catalog.StageWriteOnly, StopSeq: 1},
					LinkID: linkID,
				}}
				pDef.AddIncomingTableLink(catalog.IncomingTableLink{
					ChildKind: catalog.KindTable, Table: cDef.ID, Link: linkID,
					TableName: "public.out_c", LinkName: "p_link", Enforced: true, Stage: catalog.StageWriteOnly,
				})
				qpCommitRaw(t, l, commitrequest.Request{
					Snapshot: e.log.CommittedLSN(),
					Mutations: []logentry.Mutation{
						logentry.TablePut{Key: catalog.DescriptorKey(pDef.ID), Value: qpMustEncodeDesc(t, pDef)},
						logentry.TablePut{Key: catalog.DescriptorKey(cDef.ID), Value: qpMustEncodeDesc(t, cDef)},
					},
					CatalogChange: opt.Some(commitrequest.CatalogChange{}),
				})
			}
			return l, stage
		}
		lB, stageB := setup(t)
		_, bErr := lB.ExecuteTx(t.Context(), tenant.Key{}, []Step{
			step("INSERT INTO out_c (id, pid) VALUES (1, 1)"),
			step("INSERT INTO out_c (id, pid) VALUES (2, 999)"),
		}, func([]exec.Result) error {
			stageB()
			return nil
		}, nil)
		wantStepMeta(t, "batch outgoing ENFORCED link", bErr, reasons.ReferenceViolation, opt.Some("1"))

		lI, stageI := setup(t)
		iErr := lI.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
			if _, err := it.Execute(step("INSERT INTO out_c (id, pid) VALUES (1, 1)")); err != nil {
				return Rollback, err
			}
			if _, err := it.Execute(step("INSERT INTO out_c (id, pid) VALUES (2, 999)")); err != nil {
				return Rollback, err
			}
			stageI()
			return Commit, nil
		})
		wantStepMeta(t, "interactive outgoing ENFORCED link", iErr, reasons.ReferenceViolation, opt.None[string]())
	})

	t.Run("INCOMING_LINK", func(t *testing.T) {
		setup := func(t *testing.T) (*Processor, func()) {
			t.Helper()
			e := newEnv(t, true)
			l := startLeader(t, e)
			batch(t, l,
				step("CREATE TABLE in_p (id INT64, PRIMARY KEY (id))"),
				step("CREATE TABLE in_c (id INT64, pid INT64, PRIMARY KEY (id), INDEX (pid))"),
			)
			batch(t, l,
				step("INSERT INTO in_p (id) VALUES (1), (2)"),
				step("INSERT INTO in_c (id, pid) VALUES (10, 2)"),
			)
			stage := func() {
				pDef := qpTableDef(t, l, "in_p")
				cDef := qpTableDef(t, l, "in_c")
				linkID, err := cDef.AddLink(catalog.Link{
					Name: "p_link", Columns: []catalog.ColumnID{2}, TargetTable: pDef.ID,
					TargetSchema: "public", TargetName: "in_p", Enforced: true, Stage: catalog.StageWriteOnly,
				})
				if err != nil {
					t.Fatal(err)
				}
				cDef.PendingDDL = []catalog.PendingDDL{catalog.PendingAddLink{
					Header: catalog.PendingDDLHeader{JobID: qpJobID(t, 34), Stage: catalog.StageWriteOnly, StopSeq: 1},
					LinkID: linkID,
				}}
				pDef.AddIncomingTableLink(catalog.IncomingTableLink{
					ChildKind: catalog.KindTable, Table: cDef.ID, Link: linkID,
					TableName: "public.in_c", LinkName: "p_link", Enforced: true, Stage: catalog.StageWriteOnly,
				})
				qpCommitRaw(t, l, commitrequest.Request{
					Snapshot: e.log.CommittedLSN(),
					Mutations: []logentry.Mutation{
						logentry.TablePut{Key: catalog.DescriptorKey(pDef.ID), Value: qpMustEncodeDesc(t, pDef)},
						logentry.TablePut{Key: catalog.DescriptorKey(cDef.ID), Value: qpMustEncodeDesc(t, cDef)},
					},
					CatalogChange: opt.Some(commitrequest.CatalogChange{}),
				})
			}
			return l, stage
		}
		lB, stageB := setup(t)
		runs := 0
		_, bErr := lB.ExecuteTx(t.Context(), tenant.Key{}, []Step{
			step("INSERT INTO in_p (id) VALUES (3)"),
			step("DELETE FROM in_p WHERE id = 2"),
		}, func([]exec.Result) error {
			runs++
			if runs == 1 {
				stageB()
			}
			return nil
		}, nil)
		if runs != 1 {
			t.Fatalf("batch incoming link fit runs = %d, want 1 (conflict on run 1, fail in step 1 on retry before fit)", runs)
		}
		wantStepMeta(t, "batch incoming ENFORCED link", bErr, reasons.DependentsExist, opt.Some("1"))
		if de, ok := errors.AsType[*dberr.Error](bErr); !ok {
			t.Fatalf("batch incoming link error = %v, want *dberr.Error", bErr)
		} else if got, has := de.Value(reasons.MetadataObjectName); !has || got != "public.in_c.p_link" {
			t.Fatalf("batch incoming link objectName = (%q, %t), want (\"public.in_c.p_link\", true)", got, has)
		}

		lI, stageI := setup(t)
		iErr := lI.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
			if _, err := it.Execute(step("INSERT INTO in_p (id) VALUES (3)")); err != nil {
				return Rollback, err
			}
			if _, err := it.Execute(step("DELETE FROM in_p WHERE id = 2")); err != nil {
				return Rollback, err
			}
			stageI()
			return Commit, nil
		})
		wantStepMeta(t, "interactive incoming ENFORCED link", iErr, reasons.TxConflict, opt.None[string]())
	})
}

func TestBuildAgainDirectErrorsFollowStepOrderNotKeyOrder(t *testing.T) {
	stagedUnique := func(t *testing.T, def *catalog.Table) {
		uid, err := def.AddUnique("u_email", []catalog.ColumnID{2})
		if err != nil {
			t.Fatal(err)
		}
		def.Uniques[0].Stage = catalog.StageWriteOnly
		def.PendingDDL = []catalog.PendingDDL{catalog.PendingAddUnique{
			Header:       catalog.PendingDDLHeader{JobID: qpJobID(t, 41), Stage: catalog.StageWriteOnly, StopSeq: 1},
			ConstraintID: uid,
		}}
	}
	stagedCheck := func(t *testing.T, def *catalog.Table) {
		ckID, err := def.AddCheck("ck_pos", catalog.Expression{SQL: "val > 0"})
		if err != nil {
			t.Fatal(err)
		}
		def.Checks[0].Stage = catalog.StageWriteOnly
		def.PendingDDL = []catalog.PendingDDL{catalog.PendingAddCheck{
			Header:       catalog.PendingDDLHeader{JobID: qpJobID(t, 42), Stage: catalog.StageWriteOnly, StopSeq: 1},
			ConstraintID: ckID,
		}}
	}
	for _, tc := range []struct {
		name   string
		create string
		steps  []string
		stage  func(*testing.T, *catalog.Table)
		reason reasons.Error
		want   string
	}{
		{
			name:   "unique",
			create: "CREATE TABLE ord_t (id INT64, email STRING, PRIMARY KEY (id))",
			steps:  []string{"(id, email) VALUES (2, 'dup@x')", "(id, email) VALUES (1, 'dup@x')"},
			stage:  stagedUnique, reason: reasons.UniqueViolation, want: "1",
		},
		{
			name:   "check_second_step_invalid",
			create: "CREATE TABLE ord_t (id INT64, val INT64, PRIMARY KEY (id))",
			steps:  []string{"(id, val) VALUES (2, 10)", "(id, val) VALUES (1, -5)"},
			stage:  stagedCheck, reason: reasons.CheckViolation, want: "1",
		},
		{
			name:   "check_both_steps_invalid",
			create: "CREATE TABLE ord_t (id INT64, val INT64, PRIMARY KEY (id))",
			steps:  []string{"(id, val) VALUES (2, -10)", "(id, val) VALUES (1, -5)"},
			stage:  stagedCheck, reason: reasons.CheckViolation, want: "0",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t, true)
			l := startLeader(t, e)
			batch(t, l, step(tc.create))
			var steps []Step
			for _, s := range tc.steps {
				steps = append(steps, step("INSERT INTO ord_t "+s))
			}
			_, err := l.ExecuteTx(t.Context(), tenant.Key{}, steps, func([]exec.Result) error {
				def := qpTableDef(t, l, "ord_t")
				tc.stage(t, def)
				qpCommitRaw(t, l, commitrequest.Request{
					Snapshot:      e.log.CommittedLSN(),
					Mutations:     []logentry.Mutation{logentry.TablePut{Key: catalog.DescriptorKey(def.ID), Value: qpMustEncodeDesc(t, def)}},
					CatalogChange: opt.Some(commitrequest.CatalogChange{}),
				})
				return nil
			}, nil)
			de, ok := errors.AsType[*dberr.Error](err)
			if !ok || de.Reason() != tc.reason {
				t.Fatalf("got %v, want %s", err, tc.reason.Reason())
			}
			if got, _ := de.Value(reasons.MetadataStepIndex); got != tc.want {
				t.Fatalf("stepIndex = %q, want %q", got, tc.want)
			}
		})
	}
}

// Statement 0 writes the larger key, or the table of the larger ID, and
// statement 1 the smaller one. A later commit writes into the probes of both.
func TestBuildAgainConflictReportsEarliestStep(t *testing.T) {
	type insert struct {
		table int
		id    int64
		email string
	}
	for _, tc := range []struct {
		name    string
		inserts []insert
	}{
		{name: "descending_keys", inserts: []insert{{0, 2, "a@x"}, {0, 1, "b@x"}}},
		{name: "descending_tables", inserts: []insert{{1, 1, "a@x"}, {0, 1, "b@x"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t, true)
			p := e.start(t, &fixedClock{t0})
			defer func() { _ = p.Drain(t.Context()) }()

			var defs []*catalog.Table
			var muts []logentry.Mutation
			for _, id := range []catalog.ObjectID{250, 251} {
				def := catalog.NewTable(id)
				def.Shared = true
				_, _ = def.AddColumn("id", types.Of(types.Int64))
				_, _ = def.AddColumn("email", types.Of(types.String))
				_ = def.SetPrimaryKey("pk", []catalog.ColumnID{1})
				defs = append(defs, def)
				muts = append(muts, logentry.TablePut{Key: catalog.DescriptorKey(id), Value: qpMustEncodeDesc(t, def)})
			}
			s0 := qpCommitRaw(t, p, commitrequest.Request{
				Snapshot:      e.log.CommittedLSN(),
				Mutations:     muts,
				CatalogChange: opt.Some(commitrequest.CatalogChange{}),
			})

			tx, closeTx := qpOpenTx(t, p)
			defer closeTx()
			for i, in := range tc.inserts {
				def := defs[in.table]
				tbl := codec.Prepare(catalog.TableRef{Def: def, Name: "public.users", NameIdent: qpIdent("public", "users")})
				stmt, _ := tx.BeginStatement(i)
				tx.UseTable(def.ID, "public", "users", qpIdent("public", "users"))
				row := qpMustRow(t, tbl, types.Int64Value(in.id), types.StringValue(in.email))
				if err := rowwrite.Apply(tx, stmt, &tbl, "INSERT", rowwrite.Change{New: qpCheckedOf(t, tbl, row)}); err != nil {
					t.Fatal(err)
				}
			}
			req, _, err := tx.Request()
			if err != nil {
				t.Fatal(err)
			}
			_ = tx.Close()

			var uids []catalog.ConstraintID
			muts = nil
			for i, def := range defs {
				next := def.Clone()
				uid, err := next.AddUnique("u_email", []catalog.ColumnID{2})
				if err != nil {
					t.Fatal(err)
				}
				next.Uniques[0].Stage = catalog.StageWriteOnly
				next.PendingDDL = []catalog.PendingDDL{catalog.PendingAddUnique{
					Header:       catalog.PendingDDLHeader{JobID: qpJobID(t, byte(43+i)), Stage: catalog.StageWriteOnly, StopSeq: 1},
					ConstraintID: uid,
				}}
				uids = append(uids, uid)
				muts = append(muts, logentry.TablePut{Key: catalog.DescriptorKey(next.ID), Value: qpMustEncodeDesc(t, next)})
			}
			l1 := qpCommitRaw(t, p, commitrequest.Request{
				Snapshot:           s0,
				BaseCatalogVersion: ids.CatalogVersion(s0),
				Mutations:          muts,
				CatalogChange:      opt.Some(commitrequest.CatalogChange{}),
			})
			rebuilt, err := p.buildAgain(t.Context(), tx, req, l1)
			if err != nil {
				t.Fatalf("buildAgain: %v", err)
			}

			var writes []commitrequest.Range
			muts = nil
			for _, in := range tc.inserts {
				key, err := tablekey.UniqueEntryKey(defs[in.table].ID, uids[in.table], keyspace.NoTenant(),
					[]tablekey.EntryValue{tablekey.EntryOf(tablekey.String(in.email), false)},
					[]tablekey.Value{tablekey.Int64(99)})
				if err != nil {
					t.Fatal(err)
				}
				writes = append(writes, commitrequest.Point(key))
				muts = append(muts, logentry.TablePut{Key: key, Value: nil})
			}
			qpCommitRaw(t, p, commitrequest.Request{
				Snapshot:           l1,
				BaseCatalogVersion: ids.CatalogVersion(l1),
				Writes:             writes,
				Mutations:          muts,
			})

			ans, err := p.adj.Commit(t.Context(), rebuilt)
			if err != nil || ans.Kind != commitrequest.Aborted || ans.Reason != commitrequest.Conflict {
				t.Fatalf("Commit = (%+v, %v), want Aborted Conflict", ans, err)
			}
			if c := tx.Conflicted(ans.Read); !c.InStep || c.Step != 0 {
				t.Fatalf("Conflicted(%d) = %+v, want step 0", ans.Read, c)
			}
		})
	}
}
