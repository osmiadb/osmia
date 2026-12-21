package txn

import (
	"bytes"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

type spTestPrecondition struct{ id string }

func (spTestPrecondition) Check(State) error { return nil }

type spTestSource struct{ name string }

func (s spTestSource) ReadName() catalog.ReadName {
	return catalog.ReadName{ObjectType: catalog.ObjectTable, Schema: "public", Object: s.name}
}

func testAutoMark(t *testing.T, tableID catalog.ObjectID, colID catalog.ColumnID) commitrequest.Mark {
	t.Helper()
	key, err := tablekey.AutoIncrementKey(tableID, colID, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	return commitrequest.Mark{Key: key, Prefix: []byte{8}, Value: commitrequest.Counter}
}

func testBitmapChunkKey(t *testing.T, tableID catalog.ObjectID, idxID catalog.IndexID, chunk uint32) []byte {
	t.Helper()
	key, err := tablekey.BitmapForwardKey(tableID, idxID, keyspace.NoTenant(), tablekey.BitmapOf(tablekey.Int64(int64(chunk))), ids.ChunkID(chunk))
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func TestSavepointBitmapEditImmutabilityAndRollback(t *testing.T) {
	tx := New(newSnapshot(1), &counter{}, request(t))
	chunkX := testBitmapChunkKey(t, 7, 1, 0)
	chunkY := testBitmapChunkKey(t, 7, 1, 1)

	if err := tx.SetBitmapBit(chunkX, 1); err != nil {
		t.Fatal(err)
	}
	if err := tx.SetBitmapBit(chunkX, 5); err != nil {
		t.Fatal(err)
	}
	if err := tx.ClearBitmapBit(chunkX, 9); err != nil {
		t.Fatal(err)
	}
	origX := tx.writes.bitmaps[string(chunkX)]
	origSet := slices.Clone(origX.set)
	origClear := slices.Clone(origX.clear)
	preWrites := tx.Account().Writes()

	sp, err := tx.Savepoint()
	if err != nil {
		t.Fatalf("Savepoint: %v", err)
	}
	if _, err := tx.Savepoint(); err == nil {
		t.Fatal("nested Savepoint succeeded, want error")
	}

	if err := tx.ClearBitmapBit(chunkX, 1); err != nil {
		t.Fatal(err)
	}
	if err := tx.SetBitmapBit(chunkX, 7); err != nil {
		t.Fatal(err)
	}
	if err := tx.SetBitmapBit(chunkX, 9); err != nil {
		t.Fatal(err)
	}
	if err := tx.SetBitmapBit(chunkY, 3); err != nil {
		t.Fatal(err)
	}

	if !slices.Equal(origX.set, origSet) || !slices.Equal(origX.clear, origClear) {
		t.Fatalf("prior *bitmapEdit mutated inside savepoint: set=%v (want %v) clear=%v (want %v)", origX.set, origSet, origX.clear, origClear)
	}

	sp.Rollback()
	if tx.writes.bitmaps[string(chunkX)] != origX {
		t.Fatalf("chunkX *bitmapEdit pointer changed after Rollback")
	}
	if !slices.Equal(origX.set, origSet) || !slices.Equal(origX.clear, origClear) {
		t.Fatalf("chunkX after Rollback: set=%v (want %v) clear=%v (want %v)", origX.set, origSet, origX.clear, origClear)
	}
	if _, ok := tx.writes.bitmaps[string(chunkY)]; ok {
		t.Fatal("chunkY still present in bitmaps after Rollback")
	}
	if keys := tx.writes.bitmapKeys(everyKey); len(keys) != 1 || keys[0] != string(chunkX) {
		t.Fatalf("bitmapKeys after Rollback = %q, want [%q]", keys, chunkX)
	}
	if tx.Account().Writes() != preWrites {
		t.Fatalf("Account().Writes() = %d, want %d", tx.Account().Writes(), preWrites)
	}
	recount(t, "bitmap rollback", tx)

	// Replacing a prior bitmap chunk with a direct Put and rolling back restores the bitmap edit.
	sp2, err := tx.Savepoint()
	if err != nil {
		t.Fatalf("Savepoint 2: %v", err)
	}
	if err := tx.Put(chunkX, []byte("direct")); err != nil {
		t.Fatal(err)
	}
	sp2.Rollback()
	if _, ok := tx.writes.writes[string(chunkX)]; ok {
		t.Fatal("direct write on chunkX survived Rollback")
	}
	if tx.writes.bitmaps[string(chunkX)] != origX {
		t.Fatal("origX not restored after direct Put Rollback")
	}
	if keys := tx.writes.bitmapKeys(everyKey); len(keys) != 1 || keys[0] != string(chunkX) {
		t.Fatalf("bitmapKeys after direct Put Rollback = %q, want [%q]", keys, chunkX)
	}
	recount(t, "bitmap direct put rollback", tx)
}

func TestSavepointRestoresWritesDeletesReadsSchemaEventsCountersAndAccounts(t *testing.T) {
	s := newSnapshot(1, "rk1", "rv1", "rk2", "rv2")
	tx := New(s, &counter{}, request(t))
	if _, err := tx.BeginStatement(0); err != nil {
		t.Fatal(err)
	}
	def1 := tableOf(t, 10, 1)
	def2 := tableOf(t, 20, 1)
	tn, err := tenant.Parse(typestest.TenantTypeID, "t1", "tenant")
	if err != nil {
		t.Fatal(err)
	}
	kt := keyspace.ForTenant(typestest.TenantTypeID, "t1")
	src1 := spTestSource{name: "t1"}
	src2 := spTestSource{name: "t2"}

	// Populate prior-step state across every mutable domain of Tx.
	if err := tx.Put([]byte("k1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Put([]byte("k2"), []byte("v2")); err != nil {
		t.Fatal(err)
	}
	if err := tx.PutOnCommit([]byte("k3"), []byte("1234"), func(time.Time) ([]byte, error) { return []byte("5678"), nil }); err != nil {
		t.Fatal(err)
	}
	deleteRange(t, tx, []byte("r0"), []byte("r9"))
	if _, _, err := tx.Get(src1, []byte("rk1")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Scan(src1, []byte("a"), []byte("c"), func(_, _ []byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	bm1 := bitmap.NewRoaring()
	bm1.Add(1)
	if err := tx.RecordReadReverseBitmap(src1, ids.ObjectID(10), ids.IndexID(1), keyspace.NoTenant(), bm1); err != nil {
		t.Fatal(err)
	}
	tx.Require(spTestPrecondition{id: "p1"})
	tx.UseTable(def1.ID, "public", "t1", dberr.Ident{})
	tx.UseColumns(def1, "public", "t1", dberr.Ident{}, ColumnUse{Written: []catalog.ColumnID{def1.Columns[0].ID}})
	tx.UseLink(def1.ID, 1, "public.t1", "l1", dberr.Ident{})
	tx.Truncated(def1, tn)
	tx.DeferDDLCheck(func(catalog.Reader) error { return nil })
	if _, err := tx.Emit(3, catalog.KindStream, "public.s", dberr.Ident{}, logentry.StreamEvent{EventID: [16]byte{1}}, commitrequest.Schedule{}, 5); err != nil {
		t.Fatal(err)
	}
	rc1 := streamkey.Receipt{Kind: streamkey.ReceiptScheduled, ObjectID: 3, EventID: [16]byte{10}, Token: streamkey.NewReceiptToken(1), Tenant: kt}
	if err := tx.NameReceipt(rc1); err != nil {
		t.Fatal(err)
	}
	if err := tx.Cancel(rc1); err != nil {
		t.Fatal(err)
	}
	mPre := testAutoMark(t, 10, 1)
	mNewIdle := testAutoMark(t, 10, 2)
	mNewTaken := testAutoMark(t, 10, 3)
	if _, err := tx.TakeNumber(mPre, 100); err != nil {
		t.Fatal(err)
	}
	if err := tx.RaiseOnCommit(mPre, 100, 10); err != nil {
		t.Fatal(err)
	}
	recount(t, "before savepoint", tx)

	preWrites := tx.Account().Writes()
	preReads := tx.Account().ReadRecord()
	preMuts := slices.Clone(tx.Writes())
	preReadsList := slices.Clone(tx.Reads())
	preRevEncoded := preReadsList[2].ReverseRows().EncodedLen()
	preDeletes := len(tx.writes.deletes)
	prePutsOnCommit := tx.writes.putsOnCommit
	preWroteCatalog := tx.WroteCatalog()
	preEmits := tx.Emits()
	preEventsBytes := tx.events.bytes
	preEventsOps := len(tx.events.ops)
	preReceipts := maps.Clone(tx.events.receipts)
	preCanceled := maps.Clone(tx.events.names.canceled)
	preDefs := len(tx.schema.definitions)
	preColUses := len(tx.schema.columnUses)
	preLinkUses := len(tx.schema.linkUses)
	preDDLChecks := len(tx.schema.ddlChecks)
	preWrittenCols := len(tx.schema.written[def1.ID].columns)

	sp, err := tx.Savepoint()
	if err != nil {
		t.Fatalf("Savepoint: %v", err)
	}

	// Mutate every domain inside the savepoint.
	if err := tx.Put([]byte("k1"), []byte("v1-longer-replacement")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Delete([]byte("k2")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Put([]byte("kNew"), []byte("new-value")); err != nil {
		t.Fatal(err)
	}
	if err := tx.PutOnCommit([]byte("k4"), []byte("abcd"), func(time.Time) ([]byte, error) { return []byte("efgh"), nil }); err != nil {
		t.Fatal(err)
	}
	deleteRange(t, tx, []byte("r0"), []byte("rz")) // subsumes prior [r0, r9)
	deleteRange(t, tx, mPre.Key, append(slices.Clone(mPre.Key), 0))
	if _, _, err := tx.Get(src2, []byte("rk2")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Scan(src2, []byte("d"), []byte("f"), func(_, _ []byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	// Union into the existing reverse bitmap read created before Savepoint.
	bm2 := bitmap.NewRoaring()
	bm2.Add(500)
	if err := tx.RecordReadReverseBitmap(src1, ids.ObjectID(10), ids.IndexID(1), keyspace.NoTenant(), bm2); err != nil {
		t.Fatal(err)
	}
	tx.Require(spTestPrecondition{id: "p2"})
	tx.UseTable(def2.ID, "public", "t2", dberr.Ident{})
	tx.UseColumns(def1, "public", "t1", dberr.Ident{}, ColumnUse{Read: []catalog.ColumnID{def1.Columns[0].ID}})
	tx.UseColumns(def2, "public", "t2", dberr.Ident{}, ColumnUse{Written: []catalog.ColumnID{def2.Columns[0].ID}})
	tx.UseLink(def2.ID, 2, "public.t2", "l2", dberr.Ident{})
	rowKey1, err := tablekey.TableRowKey(def1.ID, keyspace.NoTenant(), []tablekey.Value{tablekey.Int64(1)})
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.PutRow(rowKey1, []byte("row"), fromRows{def: def1}); err != nil {
		t.Fatal(err)
	}
	tx.Truncated(def2, tn)
	if err := tx.Put(catalog.DescriptorKey(99), []byte("desc")); err != nil {
		t.Fatal(err)
	}
	tx.DeferDDLCheck(func(catalog.Reader) error { return nil })
	if _, err := tx.Emit(3, catalog.KindStream, "public.s", dberr.Ident{}, logentry.StreamEvent{EventID: [16]byte{2}}, commitrequest.Schedule{}, 11); err != nil {
		t.Fatal(err)
	}
	rc2 := streamkey.Receipt{Kind: streamkey.ReceiptScheduled, ObjectID: 3, EventID: [16]byte{20}, Token: streamkey.NewReceiptToken(2), Tenant: kt}
	if err := tx.NameReceipt(rc2); err != nil {
		t.Fatal(err)
	}
	if err := tx.Cancel(rc2); err != nil {
		t.Fatal(err)
	}
	if err := tx.RaiseOnCommit(mPre, 100, 50); err != nil {
		t.Fatal(err)
	}
	if err := tx.RaiseOnCommit(mNewIdle, 100, 70); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.TakeNumber(mNewTaken, 100); err != nil {
		t.Fatal(err)
	}
	if err := tx.RaiseOnCommit(mNewTaken, 100, 90); err != nil {
		t.Fatal(err)
	}

	sp.Rollback()

	// Writes, deletes, stamps, putsOnCommit.
	if got := tx.Writes(); fmt.Sprint(got) != fmt.Sprint(preMuts) {
		t.Fatalf("Writes() after Rollback = %v, want %v", got, preMuts)
	}
	if len(tx.writes.deletes) != preDeletes {
		t.Fatalf("len(deletes) = %d, want %d", len(tx.writes.deletes), preDeletes)
	}
	if tx.writes.putsOnCommit != prePutsOnCommit {
		t.Fatalf("putsOnCommit = %v, want %v", tx.writes.putsOnCommit, prePutsOnCommit)
	}
	if tx.Wrote([]byte("kNew")) || tx.Wrote([]byte("k4")) {
		t.Fatal("new writes survived Rollback")
	}

	// Reads (including reverse bitmap union rollback) and preconditions.
	gotReads := tx.Reads()
	if len(gotReads) != len(preReadsList) {
		t.Fatalf("len(Reads()) = %d, want %d", len(gotReads), len(preReadsList))
	}
	if gotReads[2].ReverseRows().EncodedLen() != preRevEncoded {
		t.Fatalf("reverse bitmap read encoded len = %d, want %d", gotReads[2].ReverseRows().EncodedLen(), preRevEncoded)
	}
	if len(tx.Preconditions()) != 1 {
		t.Fatalf("len(Preconditions()) = %d, want 1", len(tx.Preconditions()))
	}

	// Schema uses.
	if tx.WroteCatalog() != preWroteCatalog {
		t.Fatalf("WroteCatalog() = %v, want %v", tx.WroteCatalog(), preWroteCatalog)
	}
	if !tx.HasTruncated(def1.ID, tn) || tx.HasTruncated(def2.ID, tn) {
		t.Fatalf("HasTruncated = (t1:%v, t2:%v), want (true, false)", tx.HasTruncated(def1.ID, tn), tx.HasTruncated(def2.ID, tn))
	}
	if len(tx.schema.definitions) != preDefs || len(tx.schema.columnUses) != preColUses || len(tx.schema.linkUses) != preLinkUses || len(tx.schema.ddlChecks) != preDDLChecks {
		t.Fatalf("schema slices not restored: defs=%d/%d cols=%d/%d links=%d/%d ddl=%d/%d",
			len(tx.schema.definitions), preDefs, len(tx.schema.columnUses), preColUses,
			len(tx.schema.linkUses), preLinkUses, len(tx.schema.ddlChecks), preDDLChecks)
	}
	if _, ok := tx.schema.written[def2.ID]; ok {
		t.Fatal("new written table def2 survived Rollback")
	}
	if got := len(tx.schema.written[def1.ID].columns); got != preWrittenCols {
		t.Fatalf("def1 written columns = %d, want %d", got, preWrittenCols)
	}

	// Events.
	if tx.Emits() != preEmits || tx.events.bytes != preEventsBytes || len(tx.events.ops) != preEventsOps {
		t.Fatalf("events not restored: emits=%d/%d bytes=%d/%d ops=%d/%d",
			tx.Emits(), preEmits, tx.events.bytes, preEventsBytes, len(tx.events.ops), preEventsOps)
	}
	if !maps.Equal(tx.events.receipts, preReceipts) || !maps.Equal(tx.events.names.canceled, preCanceled) {
		t.Fatalf("event maps not restored: receipts=%v/%v canceled=%v/%v",
			tx.events.receipts, preReceipts, tx.events.names.canceled, preCanceled)
	}

	// Counters: mPre floor restored, mNewIdle removed, mNewTaken kept with taken=1 and floor=0.
	uPre := tx.alloc.counters[string(mPre.Key)]
	if uPre == nil || uPre.floor != 10 {
		t.Fatalf("mPre after Rollback = %+v, want floor=10", uPre)
	}
	if _, ok := tx.alloc.counters[string(mNewIdle.Key)]; ok {
		t.Fatal("idle counter mNewIdle survived Rollback")
	}
	uNewTaken := tx.alloc.counters[string(mNewTaken.Key)]
	if uNewTaken == nil || uNewTaken.taken != 1 || uNewTaken.floor != 0 || uNewTaken.limit != 0 {
		t.Fatalf("mNewTaken after Rollback = %+v, want taken=1 floor=0 limit=0", uNewTaken)
	}
	wantWrites := preWrites + int64(len(mNewTaken.Key)+counterSize(mNewTaken))
	if tx.Account().Writes() != wantWrites || tx.Account().ReadRecord() != preReads {
		t.Fatalf("account = (writes:%d reads:%d), want (%d, %d)", tx.Account().Writes(), tx.Account().ReadRecord(), wantWrites, preReads)
	}
	recount(t, "after full rollback", tx)
}

func TestSavepointRollbackRestoresAccountAfterTxTooLarge(t *testing.T) {
	tx := New(newSnapshot(1), &counter{}, request(t))
	sp, err := tx.Savepoint()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := tx.Get(nil, []byte("small-read")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Put([]byte("big"), make([]byte, account.WritesMax+1)); err == nil {
		t.Fatal("expected TX_TOO_LARGE")
	}
	sp.Rollback()
	if tx.Account().Writes() != 0 || tx.Account().ReadRecord() != 0 {
		t.Fatalf("account after TX_TOO_LARGE rollback = (writes:%d reads:%d), want (0, 0)", tx.Account().Writes(), tx.Account().ReadRecord())
	}
	recount(t, "after TX_TOO_LARGE rollback", tx)
}

func TestSavepointIsOStatementSize(t *testing.T) {
	tx := New(newSnapshot(1), &counter{}, request(t))
	const priorWrites = 1000
	const priorBitmaps = 500
	for i := range priorWrites {
		if err := tx.Put(fmt.Appendf(nil, "k%04d", i), []byte("val")); err != nil {
			t.Fatal(err)
		}
	}
	bmKeys := make([][]byte, priorBitmaps)
	for i := range priorBitmaps {
		bmKeys[i] = testBitmapChunkKey(t, 7, 1, uint32(i))
		if err := tx.SetBitmapBit(bmKeys[i], 1); err != nil {
			t.Fatal(err)
		}
	}
	recount(t, "populated", tx)

	sp, err := tx.Savepoint()
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Put([]byte("k0005"), []byte("changed")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Put([]byte("kNew"), []byte("new")); err != nil {
		t.Fatal(err)
	}
	if err := tx.SetBitmapBit(bmKeys[10], 2); err != nil {
		t.Fatal(err)
	}
	newBM := testBitmapChunkKey(t, 7, 1, priorBitmaps+1)
	if err := tx.SetBitmapBit(newBM, 4); err != nil {
		t.Fatal(err)
	}
	if len(sp.writes) != 2 || len(sp.bitmaps) != 2 || sp.hasDeletes {
		t.Fatalf("undo log size = (writes:%d bitmaps:%d hasDeletes:%v), want (2, 2, false)", len(sp.writes), len(sp.bitmaps), sp.hasDeletes)
	}
	sp.Rollback()
	recount(t, "after O(|stmt|) rollback", tx)
	if got, ok, err := tx.Lookup([]byte("k0005")); err != nil || !ok || !bytes.Equal(got, []byte("val")) {
		t.Fatalf("k0005 after rollback = (%q, %v, %v), want (val, true, nil)", got, ok, err)
	}
	if tx.Wrote([]byte("kNew")) || tx.Wrote(newBM) {
		t.Fatal("new keys survived O(|stmt|) rollback")
	}

	// Verify repeated savepoint+mutate+rollback over the large prior transaction
	// uses bounded allocations independent of priorWrites and priorBitmaps.
	allocs := testing.AllocsPerRun(50, func() {
		s, err := tx.Savepoint()
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Put([]byte("k0005"), []byte("changed")); err != nil {
			t.Fatal(err)
		}
		if err := tx.Put([]byte("k0006"), []byte("changed")); err != nil {
			t.Fatal(err)
		}
		if err := tx.SetBitmapBit(bmKeys[10], 3); err != nil {
			t.Fatal(err)
		}
		if err := tx.SetBitmapBit(bmKeys[11], 3); err != nil {
			t.Fatal(err)
		}
		s.Rollback()
	})
	if allocs > 30 {
		t.Fatalf("Savepoint+mutate(4)+Rollback allocated %.1f objects per run, want <= 30 (O(|stmt|))", allocs)
	}
}

func TestSavepointCommitKeepsMutations(t *testing.T) {
	tx := New(newSnapshot(1), &counter{}, request(t))
	chunk := testBitmapChunkKey(t, 7, 1, 0)
	m := testAutoMark(t, 7, 1)
	if err := tx.Put([]byte("k1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	sp, err := tx.Savepoint()
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Put([]byte("k1"), []byte("v2")); err != nil {
		t.Fatal(err)
	}
	if err := tx.SetBitmapBit(chunk, 4); err != nil {
		t.Fatal(err)
	}
	if err := tx.RaiseOnCommit(m, 100, 42); err != nil {
		t.Fatal(err)
	}
	sp.Commit()
	// Rollback after Commit is a no-op.
	sp.Rollback()

	if got, ok, err := tx.Lookup([]byte("k1")); err != nil || !ok || !bytes.Equal(got, []byte("v2")) {
		t.Fatalf("k1 after Commit = (%q, %v, %v), want (v2, true, nil)", got, ok, err)
	}
	if !tx.Wrote(chunk) {
		t.Fatal("bitmap chunk missing after Commit")
	}
	if u := tx.alloc.counters[string(m.Key)]; u == nil || u.floor != 42 {
		t.Fatalf("counter floor after Commit = %+v, want 42", u)
	}
	sp2, err := tx.Savepoint()
	if err != nil {
		t.Fatalf("second Savepoint after Commit failed: %v", err)
	}
	sp2.Commit()
	recount(t, "after commit", tx)
}
