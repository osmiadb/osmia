package queryprocessor

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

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
	h := snapshots.OpenHandle(view, p.snapshots, p.wall.Now(), p.catalogs)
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
		if err := rowwrite.Apply(tx, stmt, &oldTbl, "INSERT", rowwrite.Change{New: &row}); err != nil {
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
			if err := rowwrite.Apply(tx1, s1, &pOldTbl, "DELETE", rowwrite.Change{Old: &parentRow}); err != nil {
				t.Fatal(err)
			}
			s2, _ := tx2.BeginStatement(0)
			tx2.UseTable(childOld.ID, "public", "children", qpIdent("public", "children"))
			if err := rowwrite.Apply(tx2, s2, &cOldTbl, "INSERT", rowwrite.Change{New: &childRow}); err != nil {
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
	if err := rowwrite.Apply(writerTx, stmtW, &oldTbl, "UPDATE", rowwrite.Change{Old: &raw1, New: &upd}); err != nil {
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
	}, commitrequest.DiskFullAdmitClient, nil)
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
	vals, rid, err := tbl.DecodeRowWithID(raw1.Key(), gotVal)
	if err != nil {
		t.Fatal(err)
	}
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
	if err := rowwrite.Apply(txAlloc, stmtA, &oldTbl, "UPDATE", rowwrite.Change{Old: &raw2, New: &upd2}); err != nil {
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
