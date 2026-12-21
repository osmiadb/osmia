package queryprocessor

import (
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
)

// TestReadChunkAndRowIDCounterThroughProcessor verifies ReadChunk loads
// persisted bitmap chunks from Storage.View() and leader.read decodes persisted
// RowIdCounter values so TakeNumber/TakeRowID resume above committed row IDs.
func TestReadChunkAndRowIDCounterThroughProcessor(t *testing.T) {
	e := newEnv(t, true)
	p := e.start(t, &fixedClock{t0})
	defer func() { _ = p.Drain(t.Context()) }()

	chunkKey, err := tablekey.BitmapForwardKey(30, 1, keyspace.NoTenant(), tablekey.BitmapOf(tablekey.Int64(99)), 0)
	if err != nil {
		t.Fatal(err)
	}
	ctrKey, err := tablekey.RowIdCounterKey(30, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}

	// Seed a persisted chunk (bit 5) and RowIdCounter (highest_row_id = 41).
	var seedChunk bitmap.Chunk
	seedChunk.Set(5)
	ctrBytes, err := proto.Marshal(&internalv1.RowIdCounter{HighestRowId: 41})
	if err != nil {
		t.Fatal(err)
	}
	view, err := p.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	catVer := view.CatalogVersion()
	_ = view.Close()

	ans, err := p.committer.Commit(t.Context(), commitrequest.Request{
		Snapshot:           e.log.CommittedLSN(),
		BaseCatalogVersion: ids.CatalogVersion(catVer),
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: chunkKey, Value: seedChunk.Encode()},
			logentry.TablePut{Key: ctrKey, Value: ctrBytes},
		},
	})
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("seed Commit = %+v, %v", ans, err)
	}
	if err := p.waitApplied(t.Context(), ans.LSN); err != nil {
		t.Fatal(err)
	}

	// 1. ReadChunk returns the exact canonical bytes and LSN >= ans.LSN.
	rc := ReadChunk(p.storage)
	got, at, err := rc(t.Context(), chunkKey, ans.LSN)
	gotBytes, found := got.Get()
	if err != nil || at < ans.LSN || !found {
		t.Fatalf("ReadChunk = at=%d found=%v err=%v, want >= %d, a value, nil", at, found, err, ans.LSN)
	}
	ch, err := bitmap.DecodeChunk(gotBytes)
	if err != nil || !ch.Contains(5) || ch.Cardinality() != 1 {
		t.Fatalf("ReadChunk decoded bit5=%v card=%d err=%v", ch.Contains(5), ch.Cardinality(), err)
	}

	// 2. Commit a BitmapEdit setting bit 12 and clearing bit 5 through p.adj ->
	//    Adjudicator's ReadChunk loads bit 5 and produces a chunk with only bit 12.
	ans2, err := p.committer.Commit(t.Context(), commitrequest.Request{
		Snapshot:           ans.LSN,
		BaseCatalogVersion: ids.CatalogVersion(catVer),
		BitmapEdits:        []commitrequest.BitmapEdit{{Key: chunkKey, Set: []uint16{12}, Clear: []uint16{5}}},
	})
	if err != nil || ans2.Kind != commitrequest.Committed {
		t.Fatalf("BitmapEdit Commit = %+v, %v", ans2, err)
	}
	read2, _, err := rc(t.Context(), chunkKey, ans2.LSN)
	if err != nil {
		t.Fatal(err)
	}
	got2, _ := read2.Get()
	ch2, err := bitmap.DecodeChunk(got2)
	if err != nil || ch2.Contains(5) || !ch2.Contains(12) || ch2.Cardinality() != 1 {
		t.Fatalf("post-BitmapEdit chunk bit5=%v bit12=%v card=%d err=%v", ch2.Contains(5), ch2.Contains(12), ch2.Cardinality(), err)
	}

	// 3. leader.TakeNumber with RowIDCounterMark reads persisted 41 via
	//    DecodeRowIDCounter and allocates 42!
	l := p.txLeader(nil)
	nextID, err := l.TakeNumber(t.Context(), txn.RowIDCounterMark(ctrKey), ^uint64(0), 0, ans2.LSN)
	if err != nil || nextID != 42 {
		t.Fatalf("leader.TakeNumber(RowIDCounterMark) = %d, %v, want 42, nil", nextID, err)
	}
}
