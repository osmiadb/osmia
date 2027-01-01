package txn

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"reflect"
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
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

type spTestPrecondition struct{ id string }

func (spTestPrecondition) precondition()     {}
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
	if err := tx.Put([]byte("kPlain"), []byte("plain")); err != nil {
		t.Fatal(err)
	}
	k3Tmpl := fixedTimeTemplate(t, []byte("12345678"), 0)
	if err := tx.PutOnCommit([]byte("k3"), k3Tmpl); err != nil {
		t.Fatal(err)
	}
	k3DelTmpl := fixedTimeTemplate(t, []byte("87654321"), 0)
	if err := tx.PutOnCommit([]byte("k3del"), k3DelTmpl); err != nil {
		t.Fatal(err)
	}
	k3RngTmpl := fixedTimeTemplate(t, []byte("11223344"), 0)
	if err := tx.PutOnCommit([]byte("k3rng"), k3RngTmpl); err != nil {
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
	rt1, err := commitrequest.NewReceiptTarget(commitrequest.ReceiptObjectStream, qualifiedIdent("public.s"))
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Cancel(rc1, rt1); err != nil {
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
	_, preFills, _ := tx.writes.mutations(tx.writes.keys(everyKey))
	preReadsList := slices.Clone(tx.Reads())
	preRevEncoded := preReadsList[2].ReverseRows().EncodedLen()
	preDeletes := len(tx.writes.deletes)
	preWroteCatalog := tx.WroteCatalog()
	preEmits := tx.Emits()
	preEventsBytes := tx.events.bytes
	preEventsOps := len(tx.events.ops)
	preReceipts := maps.Clone(tx.events.receipts)
	preCanceled := maps.Clone(tx.events.names.canceled)
	preSettledSeen := maps.Clone(tx.events.caused.settledSeen)
	if tx.events.complete.IsSome() {
		t.Fatal("events.complete already set before savepoint")
	}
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
	if err := tx.Put([]byte("k3"), []byte("plain-overwrite")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Delete([]byte("k3del")); err != nil {
		t.Fatal(err)
	}
	deleteRange(t, tx, []byte("k3rn"), []byte("k3ro"))
	if err := tx.PutOnCommit([]byte("kPlain"), fixedTimeTemplate(t, []byte("99887766"), 0)); err != nil {
		t.Fatal(err)
	}
	if err := tx.Put([]byte("kNew"), []byte("new-value")); err != nil {
		t.Fatal(err)
	}
	if err := tx.PutOnCommit([]byte("k4"), fixedTimeTemplate(t, []byte("abcdefgh"), 0)); err != nil {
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
	rt2, err := commitrequest.NewReceiptTarget(commitrequest.ReceiptObjectStream, qualifiedIdent("public.s"))
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Cancel(rc2, rt2); err != nil {
		t.Fatal(err)
	}
	tx.CompleteEmits(func(context.Context, commitrequest.AssignedEmits, [][16]byte) error {
		return nil
	}, func() ([]byte, error) {
		return []byte("sp"), nil
	})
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

	// Writes and deletes (including write.template restore).
	if got := tx.Writes(); fmt.Sprint(got) != fmt.Sprint(preMuts) {
		t.Fatalf("Writes() after Rollback = %v, want %v", got, preMuts)
	}
	if len(tx.writes.deletes) != preDeletes {
		t.Fatalf("len(deletes) = %d, want %d", len(tx.writes.deletes), preDeletes)
	}
	for _, tc := range []struct {
		key  string
		want commitrequest.ValueTemplate
	}{
		{"k3", k3Tmpl},
		{"k3del", k3DelTmpl},
		{"k3rng", k3RngTmpl},
	} {
		got, ok := tx.writes.writes[tc.key].template.Get()
		if !ok {
			t.Fatalf("%s write.template lost after Rollback", tc.key)
		}
		if !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("%s write.template = %+v, want %+v", tc.key, got, tc.want)
		}
	}
	if tx.writes.writes["kPlain"].template.IsSome() {
		t.Fatal("kPlain write.template survived Rollback")
	}
	if _, gotFills, _ := tx.writes.mutations(tx.writes.keys(everyKey)); !reflect.DeepEqual(gotFills, preFills) {
		t.Fatalf("CommitFills after Rollback = %+v, want %+v", gotFills, preFills)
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
	if !maps.Equal(tx.events.caused.settledSeen, preSettledSeen) {
		t.Fatalf("caused_by tracker not restored: seen=%v/%v",
			tx.events.caused.settledSeen, preSettledSeen)
	}
	if tx.events.complete.IsSome() {
		t.Fatal("new events.complete survived Rollback")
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

func TestSavepointRollbackAfterKeyOrderMerge(t *testing.T) {
	tx := New(newSnapshot(1), &counter{}, request(t))
	const priorCount = 2000
	const stmtCount = 200
	wantWrites := make([]string, priorCount)
	wantBitmaps := make([]string, priorCount)
	for i := range priorCount {
		k := fmt.Sprintf("p%04d", i)
		if err := tx.Put([]byte(k), []byte("prior")); err != nil {
			t.Fatal(err)
		}
		wantWrites[i] = k

		bk := testBitmapChunkKey(t, 7, 1, uint32(1000+i))
		if err := tx.SetBitmapBit(bk, 1); err != nil {
			t.Fatal(err)
		}
		wantBitmaps[i] = string(bk)
	}
	slices.Sort(wantBitmaps)

	sp, err := tx.Savepoint()
	if err != nil {
		t.Fatal(err)
	}
	for i := range stmtCount {
		// Sort before prior keys and add enough entries to trigger keyOrder.merge().
		k := fmt.Sprintf("a%04d", i)
		if err := tx.Put([]byte(k), []byte("stmt")); err != nil {
			t.Fatal(err)
		}
		bk := testBitmapChunkKey(t, 7, 1, uint32(i))
		if err := tx.SetBitmapBit(bk, 2); err != nil {
			t.Fatal(err)
		}
	}
	if len(tx.writes.order.base) <= priorCount {
		t.Fatalf("expected keyOrder.merge() into base: len(base)=%d, want > %d", len(tx.writes.order.base), priorCount)
	}
	if len(tx.writes.bitmapOrder.base) <= priorCount {
		t.Fatalf("expected bitmapOrder.merge() into base: len(base)=%d, want > %d", len(tx.writes.bitmapOrder.base), priorCount)
	}

	sp.Rollback()
	if got := tx.writes.keys(everyKey); !slices.Equal(got, wantWrites) {
		t.Fatalf("restored write key order mismatch: len=%d (want %d)", len(got), len(wantWrites))
	}
	if got := tx.writes.bitmapKeys(everyKey); !slices.Equal(got, wantBitmaps) {
		t.Fatalf("restored bitmap key order mismatch: len=%d (want %d)", len(got), len(wantBitmaps))
	}
	recount(t, "after merged keyOrder rollback", tx)
}

func TestSavepointDifferentialReplayMatchesDirectRun(t *testing.T) {
	streamVal, err := catalog.EncodeDescriptor(catalog.NewStream(3))
	if err != nil {
		t.Fatal(err)
	}
	schedVal, err := catalog.EncodeDescriptor(&catalog.Schedule{
		ID: 4, Cron: "0 9 * * *", TimeZone: "UTC", MaxSizeBytes: 64 << 20,
		DeliveryPolicy: catalog.DeliveryPolicy{
			MaxInflight: opt.Some[uint64](1), AckWait: 300_000_000, MaxDeliver: 5, MaxDefer: catalog.ConsumerMaxDeferDefault,
			RetryDelayMin: 5_000_000, RetryDelayMax: 300_000_000,
		},
		Anchor: catalog.CommitTimeAt(ids.EpochMicrosOf(time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC))),
	})
	if err != nil {
		t.Fatal(err)
	}
	consVal, err := catalog.EncodeDescriptor(&catalog.Consumer{
		ID: 9, Stream: 3, StreamSchema: "public", StreamName: "s", Start: catalog.StartLatest{},
		DeliveryPolicy: catalog.DeliveryPolicy{
			AckWait: 30_000_000, MaxDeliver: 20, MaxDefer: catalog.ConsumerMaxDeferDefault,
			RetryDelayMin: 1_000_000, RetryDelayMax: 300_000_000,
		},
		TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](16)},
	})
	if err != nil {
		t.Fatal(err)
	}
	run := func(t *testing.T, withRollback bool) (*Tx, string, string) {
		t.Helper()
		s := newSnapshot(1,
			"rk1", "rv1", "rk2", "rv2",
			string(catalog.DescriptorKey(3)), string(streamVal),
			string(catalog.DescriptorKey(4)), string(schedVal),
			string(catalog.DescriptorKey(9)), string(consVal),
		)
		tx := New(s, &counter{}, request(t))
		tx.events.outboxLimits = commitrequest.OutboxLimits{Group: 4096, Sender: 16384, Global: 65536}
		if _, err := tx.BeginStatement(0); err != nil {
			t.Fatal(err)
		}
		def1 := tableOf(t, 10, 2)
		def2 := tableOf(t, 20, 2)
		tn1, err := tenant.Parse(typestest.TenantTypeID, "t1", "tenant")
		if err != nil {
			t.Fatal(err)
		}
		tn2, err := tenant.Parse(typestest.TenantTypeID, "t2", "tenant")
		if err != nil {
			t.Fatal(err)
		}
		kt := keyspace.ForTenant(typestest.TenantTypeID, "t1")
		kt2 := keyspace.ForTenant(typestest.TenantTypeID, "t2")
		src1 := spTestSource{name: "t1"}
		src2 := spTestSource{name: "t2"}
		chunkPrior := testBitmapChunkKey(t, 7, 1, 0)
		chunkDel := testBitmapChunkKey(t, 7, 1, 1)
		chunkNew := testBitmapChunkKey(t, 7, 1, 2)
		rowKeyPrior, err := tablekey.TableRowKey(def1.ID, keyspace.NoTenant(), []tablekey.Value{tablekey.Int64(1)})
		if err != nil {
			t.Fatal(err)
		}
		rowKeyNew, err := tablekey.TableRowKey(def1.ID, keyspace.NoTenant(), []tablekey.Value{tablekey.Int64(2)})
		if err != nil {
			t.Fatal(err)
		}
		rowKeyDel, err := tablekey.TableRowKey(def1.ID, keyspace.NoTenant(), []tablekey.Value{tablekey.Int64(3)})
		if err != nil {
			t.Fatal(err)
		}
		mPre := testAutoMark(t, 10, 1)
		mNew := testAutoMark(t, 10, 2)
		rc1 := streamkey.Receipt{Kind: streamkey.ReceiptScheduled, ObjectID: 3, EventID: [16]byte{10}, Token: streamkey.NewReceiptToken(1), Tenant: kt}
		rc2 := streamkey.Receipt{Kind: streamkey.ReceiptScheduled, ObjectID: 3, EventID: [16]byte{20}, Token: streamkey.NewReceiptToken(2), Tenant: kt}
		owner := DeadLetterOwner{ID: 9, Stream: 3, Kind: catalog.KindConsumer, Name: "public.c"}
		finishTag := ""
		respTag := ""
		priorComplete := func(context.Context, commitrequest.AssignedEmits, [][16]byte) error {
			finishTag = "prior"
			return nil
		}
		priorResponse := func() ([]byte, error) {
			respTag = "prior"
			return []byte("prior"), nil
		}
		spComplete := func(context.Context, commitrequest.AssignedEmits, [][16]byte) error {
			finishTag = "sp"
			return nil
		}
		spResponse := func() ([]byte, error) {
			respTag = "sp"
			return []byte("sp"), nil
		}

		// Populate prior-step state across every domain.
		if err := tx.Put([]byte("k1"), []byte("v1")); err != nil {
			t.Fatal(err)
		}
		if err := tx.Put([]byte("kDel"), []byte("gone-in-x")); err != nil {
			t.Fatal(err)
		}
		if err := tx.Put([]byte("kPlain"), []byte("plain")); err != nil {
			t.Fatal(err)
		}
		kStampTmpl := fixedTimeTemplate(t, []byte("12345678"), 0)
		if err := tx.PutOnCommit([]byte("kStamp"), kStampTmpl); err != nil {
			t.Fatal(err)
		}
		if err := tx.PutRow(rowKeyPrior, []byte("r1"), fromRows{def: def1}); err != nil {
			t.Fatal(err)
		}
		if err := tx.SetBitmapBit(chunkPrior, 1); err != nil {
			t.Fatal(err)
		}
		if err := tx.SetBitmapBit(chunkDel, 2); err != nil {
			t.Fatal(err)
		}
		deleteRange(t, tx, []byte("r0"), []byte("r5"))
		if _, _, err := tx.Get(src1, []byte("rk1")); err != nil {
			t.Fatal(err)
		}
		if err := tx.Scan(src1, []byte("a"), []byte("c"), func(_, _ []byte) error { return nil }); err != nil {
			t.Fatal(err)
		}
		if err := tx.ScanReverse(src1, []byte("a"), []byte("c"), func(_, _ []byte) error { return nil }); err != nil {
			t.Fatal(err)
		}
		bm1 := bitmap.NewRoaring()
		bm1.Add(1)
		if err := tx.RecordReadReverseBitmap(src1, ids.ObjectID(10), ids.IndexID(1), keyspace.NoTenant(), bm1); err != nil {
			t.Fatal(err)
		}
		tx.Require(spTestPrecondition{id: "p1"})
		tx.UseTable(def1.ID, "public", "t1", dberr.Ident{})
		tx.UseColumns(def1, "public", "t1", dberr.Ident{}, ColumnUse{
			Read:    []catalog.ColumnID{def1.Columns[0].ID},
			Written: []catalog.ColumnID{def1.Columns[0].ID},
		})
		tx.UseLink(def1.ID, 1, "public.t1", "l1", dberr.Ident{})
		tx.Truncated(def1, tn1)
		if _, err := tx.Emit(3, catalog.KindStream, "public.s", dberr.Ident{}, logentry.StreamEvent{EventID: [16]byte{1}, HasName: true, Name: logentry.NewEventText("pre")}, commitrequest.Schedule{Kind: commitrequest.ScheduleAfter, AfterMicros: 100}, 5); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.EmitAsync(3, catalog.KindStream, "public.s", dberr.Ident{}, nameIdent("schema", "public"), nameIdent("object", "s"), kt, logentry.StreamEvent{EventID: [16]byte{2}, Payload: logentry.NewEventBytes([]byte("p1"))}); err != nil {
			t.Fatal(err)
		}
		if err := tx.NameReceipt(rc1); err != nil {
			t.Fatal(err)
		}
		rt1, err := commitrequest.NewReceiptTarget(commitrequest.ReceiptObjectStream, qualifiedIdent("public.s"))
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Cancel(rc1, rt1); err != nil {
			t.Fatal(err)
		}
		tx.CompleteEmits(priorComplete, priorResponse)
		if err := tx.RaiseOnCommit(mPre, 100, 10); err != nil {
			t.Fatal(err)
		}

		preOutbox := maps.Clone(tx.events.outbox)
		preSources := slices.Clone(tx.occ.reads.sources)
		preSourceStep := tx.occ.reads.sourceStep
		preSpans := maps.Clone(tx.occ.reads.spans)
		preSpansStep := tx.occ.reads.step
		preReverse := maps.Clone(tx.occ.reads.reverse)
		preReverseStep := tx.occ.reads.reverseStep
		preDLQTrunc := maps.Clone(tx.events.dlq.truncated)
		preDLQPurged := maps.Clone(tx.events.dlq.purged)
		preSettledSeen := maps.Clone(tx.events.caused.settledSeen)

		// Move to a later statement so stepX triggers savedSources, savedSpans,
		// and savedReverse resets inside the savepoint.
		if _, err := tx.BeginStatement(1); err != nil {
			t.Fatal(err)
		}

		stepX := func() {
			if err := tx.Put([]byte("k1"), []byte("v1-updated")); err != nil {
				t.Fatal(err)
			}
			if err := tx.Put([]byte("kNew"), []byte("new")); err != nil {
				t.Fatal(err)
			}
			if err := tx.Delete([]byte("k2")); err != nil {
				t.Fatal(err)
			}
			if err := tx.Put([]byte("kStamp"), []byte("overwritten-in-x")); err != nil {
				t.Fatal(err)
			}
			if err := tx.PutOnCommit([]byte("kPlain"), fixedTimeTemplate(t, []byte("wxyz1234"), 0)); err != nil {
				t.Fatal(err)
			}
			if err := tx.PutOnCommit([]byte("kStamp2"), fixedTimeTemplate(t, []byte("abcdefgh"), 0)); err != nil {
				t.Fatal(err)
			}
			if err := tx.PutRow(rowKeyNew, []byte("r2"), fromRows{def: def1}); err != nil {
				t.Fatal(err)
			}
			if err := tx.DeleteRow(rowKeyDel, fromRows{def: def1}); err != nil {
				t.Fatal(err)
			}
			if err := tx.SetBitmapBit(chunkPrior, 5); err != nil {
				t.Fatal(err)
			}
			if err := tx.ClearBitmapBit(chunkPrior, 1); err != nil {
				t.Fatal(err)
			}
			if err := tx.SetBitmapBit(chunkNew, 7); err != nil {
				t.Fatal(err)
			}
			// DeleteRange over prior Put ("kDel") and prior bitmap chunk (chunkDel).
			deleteRange(t, tx, []byte("kDel"), []byte("kDem"))
			deleteRange(t, tx, chunkDel, append(slices.Clone(chunkDel), 0))
			if err := tx.DeleteRanges(fixedRanges{{Start: []byte("r6"), End: []byte("r9")}}); err != nil {
				t.Fatal(err)
			}
			if _, _, err := tx.Get(src2, []byte("rk2")); err != nil {
				t.Fatal(err)
			}
			if err := tx.Scan(src2, []byte("d"), []byte("f"), func(_, _ []byte) error { return nil }); err != nil {
				t.Fatal(err)
			}
			if err := tx.ScanReverse(src2, []byte("g"), []byte("i"), func(_, _ []byte) error { return nil }); err != nil {
				t.Fatal(err)
			}
			if err := tx.LookupRange([]byte("a"), []byte("b"), func(_, _ []byte) error { return nil }); err != nil {
				t.Fatal(err)
			}
			if err := tx.LookupRangeReverse([]byte("a"), []byte("b"), func(_, _ []byte) error { return nil }); err != nil {
				t.Fatal(err)
			}
			bm2 := bitmap.NewRoaring()
			bm2.Add(42)
			if err := tx.RecordReadReverseBitmap(src2, ids.ObjectID(20), ids.IndexID(2), keyspace.NoTenant(), bm2); err != nil {
				t.Fatal(err)
			}
			tx.Require(spTestPrecondition{id: "p2"})
			tx.UseTable(def2.ID, "public", "t2", dberr.Ident{})
			tx.UseType(30, "public", "ty", dberr.Ident{})
			tx.UseColumns(def1, "public", "t1", dberr.Ident{}, ColumnUse{
				Read:    []catalog.ColumnID{def1.Columns[1].ID},
				Written: []catalog.ColumnID{def1.Columns[1].ID},
			})
			tx.UseLink(def1.ID, 2, "public.t1", "l2", dberr.Ident{})
			tx.Truncated(def1, tn2)
			tx.DeferDDLCheck(func(catalog.Reader) error { return nil })
			if _, err := tx.Emit(3, catalog.KindStream, "public.s", dberr.Ident{}, logentry.StreamEvent{EventID: [16]byte{3}, HasName: true, Name: logentry.NewEventText("new-name")}, commitrequest.Schedule{Kind: commitrequest.ScheduleAfter, AfterMicros: 100}, 9); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Trigger(4, "public.sch", qualifiedIdent("public.sch"), logentry.StreamEvent{EventID: [16]byte{4}, HasTick: true}, false, 3); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.EmitAsync(3, catalog.KindStream, "public.s", dberr.Ident{}, nameIdent("schema", "public"), nameIdent("object", "s"), kt, logentry.StreamEvent{EventID: [16]byte{5}, Payload: logentry.NewEventBytes([]byte("p2"))}); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.EmitAsync(3, catalog.KindStream, "public.s", dberr.Ident{}, nameIdent("schema", "public"), nameIdent("object", "s"), kt2, logentry.StreamEvent{EventID: [16]byte{9}, Payload: logentry.NewEventBytes([]byte("p3"))}); err != nil {
				t.Fatal(err)
			}
			if err := tx.NameReceipt(rc2); err != nil {
				t.Fatal(err)
			}
			rt2, err := commitrequest.NewReceiptTarget(commitrequest.ReceiptObjectStream, qualifiedIdent("public.s"))
			if err != nil {
				t.Fatal(err)
			}
			if err := tx.Cancel(rc2, rt2); err != nil {
				t.Fatal(err)
			}
			if err := tx.Settle(commitrequest.ConsumerSettle{Stream: 3, Consumer: 9, Tenant: kt, EventID: [16]byte{6}, Token: 1, Action: commitrequest.SettleAck}); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.InsertDeadLetter(owner, commitrequest.ConsumerInsertDLQ{Stream: 3, Consumer: 9, Event: logentry.StreamEvent{EventID: [16]byte{7}, HasTenant: true, TenantTypeID: typestest.TenantTypeID, Tenant: "t1"}}); err != nil {
				t.Fatal(err)
			}
			take, err := tx.TakeDeadLetters(owner, true)
			if err != nil {
				t.Fatal(err)
			}
			if err := take.Take(commitrequest.DeadLetter{EventID: [16]byte{8}}); err != nil {
				t.Fatal(err)
			}
			tx.TruncateStream(3, "public.s", qualifiedIdent("public.s"), tn2)
			tx.PurgeStreams(tn2, false)
			tx.CompleteEmits(spComplete, spResponse)
			if err := tx.RaiseOnCommit(mPre, 100, 50); err != nil {
				t.Fatal(err)
			}
			if err := tx.RaiseOnCommit(mNew, 100, 70); err != nil {
				t.Fatal(err)
			}
		}

		if withRollback {
			sp, err := tx.Savepoint()
			if err != nil {
				t.Fatal(err)
			}
			stepX()
			sp.Rollback()

			if tx.HasTruncated(def1.ID, tn2) || !tx.HasTruncated(def1.ID, tn1) {
				t.Fatalf("Truncated tenants after Rollback: tn1=%v tn2=%v, want true/false", tx.HasTruncated(def1.ID, tn1), tx.HasTruncated(def1.ID, tn2))
			}
			if got := len(tx.schema.written[def1.ID].columns); got != 1 {
				t.Fatalf("written columns len after Rollback = %d, want 1", got)
			}
			if !maps.Equal(tx.events.outbox, preOutbox) {
				t.Fatalf("outbox after Rollback = %v, want %v", tx.events.outbox, preOutbox)
			}
			if tx.occ.reads.sourceStep != preSourceStep || !slices.Equal(tx.occ.reads.sources, preSources) {
				t.Fatalf("sources after Rollback = (step=%d %+v), want (step=%d %+v)", tx.occ.reads.sourceStep, tx.occ.reads.sources, preSourceStep, preSources)
			}
			if tx.occ.reads.step != preSpansStep || !maps.Equal(tx.occ.reads.spans, preSpans) {
				t.Fatalf("spans after Rollback = (step=%d %+v), want (step=%d %+v)", tx.occ.reads.step, tx.occ.reads.spans, preSpansStep, preSpans)
			}
			if tx.occ.reads.reverseStep != preReverseStep || !maps.Equal(tx.occ.reads.reverse, preReverse) {
				t.Fatalf("reverse after Rollback = (step=%d %+v), want (step=%d %+v)", tx.occ.reads.reverseStep, tx.occ.reads.reverse, preReverseStep, preReverse)
			}
			if !maps.Equal(tx.events.dlq.truncated, preDLQTrunc) {
				t.Fatalf("dlq.truncated after Rollback = %+v, want %+v", tx.events.dlq.truncated, preDLQTrunc)
			}
			if !maps.Equal(tx.events.dlq.purged, preDLQPurged) {
				t.Fatalf("dlq.purged after Rollback = %+v, want %+v", tx.events.dlq.purged, preDLQPurged)
			}
			if !maps.Equal(tx.events.caused.settledSeen, preSettledSeen) {
				t.Fatalf("caused_by tracker after Rollback = %v, want %v",
					tx.events.caused.settledSeen, preSettledSeen)
			}
			hook, ok := tx.events.complete.Get()
			if !ok {
				t.Fatal("events.complete missing after Rollback, want prior")
			}
			if err := hook.complete(t.Context(), commitrequest.AssignedEmits{CommitPos: commitrequest.CommitPos{}, Emits: nil}, nil); err != nil {
				t.Fatal(err)
			}
			if finishTag != "prior" {
				t.Fatalf("events.complete after Rollback invoked %q, want prior", finishTag)
			}
			if hook.response == nil {
				t.Fatal("events.complete.response missing after Rollback, want prior")
			}
			gotResp, err := hook.response()
			if err != nil {
				t.Fatal(err)
			}
			if respTag != "prior" || string(gotResp) != "prior" {
				t.Fatalf("events.complete.response after Rollback = (%q, tag=%q), want prior", gotResp, respTag)
			}
			if got, ok, err := tx.Lookup([]byte("kDel")); err != nil || !ok || !bytes.Equal(got, []byte("gone-in-x")) {
				t.Fatalf("kDel after Rollback = (%q, %v, %v), want gone-in-x", got, ok, err)
			}
			if got, ok := tx.writes.writes["kStamp"].template.Get(); !ok || !reflect.DeepEqual(got, kStampTmpl) {
				t.Fatalf("kStamp write.template after Rollback = (%+v, %v), want (%+v, true)", got, ok, kStampTmpl)
			}
			if tx.writes.writes["kPlain"].template.IsSome() {
				t.Fatal("kPlain write.template survived Rollback")
			}
			if !slices.Contains(tx.writes.keys(everyKey), "kDel") {
				t.Fatal("kDel missing from write order after Rollback")
			}
			if !slices.Contains(tx.writes.bitmapKeys(everyKey), string(chunkDel)) {
				t.Fatal("chunkDel missing from bitmapOrder after Rollback")
			}
			checkTake, err := tx.TakeDeadLetters(owner, true)
			if err != nil {
				t.Fatal(err)
			}
			if taken, err := checkTake.Taken([16]byte{8}); err != nil || taken {
				t.Fatalf("DLQ event 8 still marked Taken after Rollback: taken=%v err=%v", taken, err)
			}
			finishTag = ""
			respTag = ""
		}

		stepX()
		hook, ok := tx.events.complete.Get()
		if !ok {
			t.Fatal("events.complete missing after stepX, want sp")
		}
		if err := hook.complete(t.Context(), commitrequest.AssignedEmits{CommitPos: commitrequest.CommitPos{}, Emits: nil}, nil); err != nil {
			t.Fatal(err)
		}
		if hook.response == nil {
			t.Fatal("events.complete.response missing after stepX, want sp")
		}
		gotResp, err := hook.response()
		if err != nil {
			t.Fatal(err)
		}
		if string(gotResp) != "sp" {
			t.Fatalf("events.complete.response after stepX = %q, want sp", gotResp)
		}
		recount(t, fmt.Sprintf("withRollback=%v", withRollback), tx)
		return tx, finishTag, respTag
	}

	txA, finishA, respA := run(t, false)
	txB, finishB, respB := run(t, true)

	if finishA != finishB || finishA != "sp" {
		t.Fatalf("final finish tags: A=%q B=%q, want sp", finishA, finishB)
	}
	if respA != respB || respA != "sp" {
		t.Fatalf("final response tags: A=%q B=%q, want sp", respA, respB)
	}
	reqA, failA, errA := txA.Request()
	reqB, failB, errB := txB.Request()
	if errA != nil || errB != nil || failA != nil || failB != nil {
		t.Fatalf("Request errors: A=(%v,%v) B=(%v,%v)", failA, errA, failB, errB)
	}
	if reqA.EmitCompletion.IsSome() != reqB.EmitCompletion.IsSome() {
		t.Fatalf("EmitCompletion presence mismatch: A=%v B=%v", reqA.EmitCompletion.IsSome(), reqB.EmitCompletion.IsSome())
	}
	reqA.EmitCompletion = opt.None[commitrequest.EmitCompletion]()
	reqB.EmitCompletion = opt.None[commitrequest.EmitCompletion]()
	if !reflect.DeepEqual(reqA, reqB) {
		t.Fatalf("Request() mismatch after savepoint rollback+replay:\nA: %+v\nB: %+v", reqA, reqB)
	}
	if !maps.Equal(txA.events.outbox, txB.events.outbox) {
		t.Fatalf("outbox mismatch: A=%v B=%v", txA.events.outbox, txB.events.outbox)
	}
	if !reflect.DeepEqual(txA.occ.reads.reads, txB.occ.reads.reads) {
		t.Fatalf("reads mismatch:\nA: %+v\nB: %+v", txA.occ.reads.reads, txB.occ.reads.reads)
	}
	if !reflect.DeepEqual(txA.occ.reads.names, txB.occ.reads.names) {
		t.Fatalf("read names mismatch: A=%+v B=%+v", txA.occ.reads.names, txB.occ.reads.names)
	}
	if !reflect.DeepEqual(txA.schema.definitions, txB.schema.definitions) {
		t.Fatalf("schema definitions mismatch: A=%+v B=%+v", txA.schema.definitions, txB.schema.definitions)
	}
	if !reflect.DeepEqual(txA.schema.columnUses, txB.schema.columnUses) {
		t.Fatalf("columnUses mismatch: A=%+v B=%+v", txA.schema.columnUses, txB.schema.columnUses)
	}
	if !reflect.DeepEqual(txA.schema.linkUses, txB.schema.linkUses) {
		t.Fatalf("linkUses mismatch: A=%+v B=%+v", txA.schema.linkUses, txB.schema.linkUses)
	}
	if !reflect.DeepEqual(txA.schema.written, txB.schema.written) {
		t.Fatalf("written mismatch: A=%+v B=%+v", txA.schema.written, txB.schema.written)
	}
	if !reflect.DeepEqual(txA.schema.truncated, txB.schema.truncated) {
		t.Fatalf("truncated mismatch: A=%+v B=%+v", txA.schema.truncated, txB.schema.truncated)
	}
	if len(txA.occ.preconditions) != len(txB.occ.preconditions) {
		t.Fatalf("preconditions len mismatch: A=%d B=%d", len(txA.occ.preconditions), len(txB.occ.preconditions))
	}
	if !maps.Equal(txA.events.names.named, txB.events.names.named) {
		t.Fatalf("named events mismatch: A=%+v B=%+v", txA.events.names.named, txB.events.names.named)
	}
	if !maps.Equal(txA.events.dlq.events, txB.events.dlq.events) {
		t.Fatalf("dlq events mismatch: A=%+v B=%+v", txA.events.dlq.events, txB.events.dlq.events)
	}
	if !maps.Equal(txA.events.dlq.truncated, txB.events.dlq.truncated) {
		t.Fatalf("dlq truncated mismatch: A=%+v B=%+v", txA.events.dlq.truncated, txB.events.dlq.truncated)
	}
	if !maps.Equal(txA.events.dlq.purged, txB.events.dlq.purged) {
		t.Fatalf("dlq purged mismatch: A=%+v B=%+v", txA.events.dlq.purged, txB.events.dlq.purged)
	}
	if !reflect.DeepEqual(txA.writes.keys(everyKey), txB.writes.keys(everyKey)) {
		t.Fatalf("write keys mismatch: A=%q B=%q", txA.writes.keys(everyKey), txB.writes.keys(everyKey))
	}
	if !reflect.DeepEqual(txA.writes.bitmapKeys(everyKey), txB.writes.bitmapKeys(everyKey)) {
		t.Fatalf("bitmap keys mismatch: A=%q B=%q", txA.writes.bitmapKeys(everyKey), txB.writes.bitmapKeys(everyKey))
	}
}

func TestSavepointRestoresRequestCommitFills(t *testing.T) {
	k3Tmpl := fixedTimeTemplate(t, []byte("12345678"), 0)
	k3DelTmpl := fixedTimeTemplate(t, []byte("87654321"), 0)
	k3RngTmpl := fixedTimeTemplate(t, []byte("11223344"), 0)
	setup := func(t *testing.T) *Tx {
		t.Helper()
		tx := New(newSnapshot(1), &counter{}, request(t))
		if err := tx.Put([]byte("kPlain"), []byte("plain")); err != nil {
			t.Fatal(err)
		}
		if err := tx.PutOnCommit([]byte("k3"), k3Tmpl); err != nil {
			t.Fatal(err)
		}
		if err := tx.PutOnCommit([]byte("k3del"), k3DelTmpl); err != nil {
			t.Fatal(err)
		}
		if err := tx.PutOnCommit([]byte("k3rng"), k3RngTmpl); err != nil {
			t.Fatal(err)
		}
		return tx
	}

	wantTx := setup(t)
	wantReq, wantFail, err := wantTx.Request()
	if err != nil || wantFail != nil {
		t.Fatalf("want Request = (%v, %v)", wantFail, err)
	}

	gotTx := setup(t)
	sp, err := gotTx.Savepoint()
	if err != nil {
		t.Fatal(err)
	}
	if err := gotTx.Put([]byte("k3"), []byte("plain-overwrite")); err != nil {
		t.Fatal(err)
	}
	if err := gotTx.Delete([]byte("k3del")); err != nil {
		t.Fatal(err)
	}
	deleteRange(t, gotTx, []byte("k3rn"), []byte("k3ro"))
	if err := gotTx.PutOnCommit([]byte("kPlain"), fixedTimeTemplate(t, []byte("99887766"), 0)); err != nil {
		t.Fatal(err)
	}
	sp.Rollback()

	gotReq, gotFail, err := gotTx.Request()
	if err != nil || gotFail != nil {
		t.Fatalf("got Request = (%v, %v)", gotFail, err)
	}
	if !reflect.DeepEqual(gotReq.CommitFills, wantReq.CommitFills) {
		t.Fatalf("Request().CommitFills after Rollback = %+v, want %+v", gotReq.CommitFills, wantReq.CommitFills)
	}
	if !reflect.DeepEqual(gotReq.Mutations, wantReq.Mutations) {
		t.Fatalf("Request().Mutations after Rollback = %+v, want %+v", gotReq.Mutations, wantReq.Mutations)
	}
	if !reflect.DeepEqual(gotReq.Writes, wantReq.Writes) {
		t.Fatalf("Request().Writes after Rollback = %+v, want %+v", gotReq.Writes, wantReq.Writes)
	}
}
