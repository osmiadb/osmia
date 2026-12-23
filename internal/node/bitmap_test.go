package node

import (
	"path/filepath"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
)

// TestAdjudicatorReadChunkWiredToStorageView verifies that Node wires each
// shard Adjudicator's ReadChunk callback to Storage.View(): committing a
// BitmapEdit, reopening the node (cold bitmap cache), and committing a second
// BitmapEdit on the same chunk key merges onto the persisted chunk from
// Storage.View().
func TestAdjudicatorReadChunkWiredToStorageView(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	chunkKey, err := tablekey.BitmapForwardKey(42, 1, keyspace.NoTenant(), tablekey.BitmapOf(tablekey.Int64(7)), 0)
	if err != nil {
		t.Fatal(err)
	}

	h, _, _ := testHalter()
	n1, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("Open 1: %v", err)
	}
	if _, err := n1.Lead(t.Context()); err != nil {
		_ = n1.Close(t.Context(), false)
		t.Fatalf("Lead 1: %v", err)
	}

	// Commit bit 10 on global shard (cold cache -> ReadChunk returns nil).
	ans1, err := n1.global.currentAdj().Commit(t.Context(), commitrequest.Request{
		Snapshot:           n1.global.log.CommittedLSN(),
		BaseCatalogVersion: ids.CatalogVersion(n1.global.catalogVersion()),
		BitmapEdits:        []commitrequest.BitmapEdit{{Key: chunkKey, Set: []uint16{10}}},
		DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
	})
	if err != nil || ans1.Kind != commitrequest.Committed {
		_ = n1.Close(t.Context(), false)
		t.Fatalf("Commit 1 = %+v, %v", ans1, err)
	}
	<-n1.global.machine.Views().Wait(ans1.LSN)
	if err := n1.Close(t.Context(), true); err != nil {
		t.Fatalf("Close 1: %v", err)
	}

	// Reopen node so the Adjudicator's bitmapCache starts completely empty.
	n2, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("Open 2: %v", err)
	}
	defer func() { _ = n2.Close(t.Context(), false) }()
	if _, err := n2.Lead(t.Context()); err != nil {
		t.Fatalf("Lead 2: %v", err)
	}

	// Commit bit 25 on the same chunk key -> Adjudicator must load bit 10 via ReadChunk!
	ans2, err := n2.global.currentAdj().Commit(t.Context(), commitrequest.Request{
		Snapshot:           n2.global.log.CommittedLSN(),
		BaseCatalogVersion: ids.CatalogVersion(n2.global.catalogVersion()),
		BitmapEdits:        []commitrequest.BitmapEdit{{Key: chunkKey, Set: []uint16{25}}},
		DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
	})
	if err != nil || ans2.Kind != commitrequest.Committed {
		t.Fatalf("Commit 2 = %+v, %v", ans2, err)
	}
	<-n2.global.machine.Views().Wait(ans2.LSN)

	view, err := n2.global.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	raw, found, err := view.Get(chunkKey)
	_ = view.Close()
	if err != nil || !found {
		t.Fatalf("Get(chunkKey) after Commit 2 = found=%v err=%v", found, err)
	}
	ch, err := bitmap.DecodeChunk(raw)
	if err != nil {
		t.Fatalf("DecodeChunk: %v", err)
	}
	if !ch.Contains(10) || !ch.Contains(25) || ch.Cardinality() != 2 {
		t.Fatalf("merged chunk after restart has bit10=%v bit25=%v card=%d, want true true 2", ch.Contains(10), ch.Contains(25), ch.Cardinality())
	}
}
