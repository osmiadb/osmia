package columnar

import (
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/process/memlimit"
)

func TestColumnarPartMetaHeldUntilSnapshotCloses(t *testing.T) {
	for _, tc := range []struct {
		name   string
		budget int64
	}{
		{name: "limited", budget: 1 << 30},
		{name: "unlimited", budget: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := memlimit.NewBudget(tc.budget)
			fsys := vfs.NewMem()
			var h halts
			opts := h.options()
			opts.Budget = b
			opts.TargetFileBytes = 1024
			s, err := Open(fsys, testDir, nil, opts)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			const tableID = ids.ObjectID(7)
			cols := []colpart.Column{{ID: 1, Kind: colpart.KindInt64}}
			infos, err := s.BuildSeal(tableID, cols, int64Rows(0, 128))
			if err != nil {
				t.Fatalf("BuildSeal: %v", err)
			}
			if len(infos) == 0 {
				t.Fatal("BuildSeal returned no parts")
			}
			// Re-building the exact same rows must hit the duplicate path and
			// not double-count ColumnarPartMeta.
			afterFirst := b.Used(memlimit.ColumnarPartMeta)
			if afterFirst <= 0 {
				t.Fatalf("Used(ColumnarPartMeta) after BuildSeal = %d, want > 0", afterFirst)
			}
			dupInfos, err := s.BuildSeal(tableID, cols, int64Rows(0, 128))
			if err != nil {
				t.Fatalf("duplicate BuildSeal: %v", err)
			}
			if got := b.Used(memlimit.ColumnarPartMeta); got != afterFirst {
				t.Fatalf("duplicate BuildSeal changed ColumnarPartMeta from %d to %d", afterFirst, got)
			}
			dupHashes := make([][sha256.Size]byte, len(dupInfos))
			for i, info := range dupInfos {
				dupHashes[i] = info.Hash
			}
			if err := s.Discard(dupHashes); err != nil {
				t.Fatalf("Discard duplicate: %v", err)
			}
			if got := b.Used(memlimit.ColumnarPartMeta); got != afterFirst {
				t.Fatalf("Discard duplicate changed ColumnarPartMeta from %d to %d", afterFirst, got)
			}

			hashes := make([][sha256.Size]byte, len(infos))
			for i, info := range infos {
				hashes[i] = info.Hash
			}
			if err := s.Install(tableID, hashes, nil); err != nil {
				t.Fatalf("Install: %v", err)
			}
			sn := s.Snapshot()
			// Drop the table while sn holds the old fileSet.
			if err := s.Install(tableID, nil, hashes); err != nil {
				t.Fatalf("Install retire: %v", err)
			}
			if got := b.Used(memlimit.ColumnarPartMeta); got != afterFirst {
				t.Fatalf("ColumnarPartMeta while Snapshot held = %d, want %d", got, afterFirst)
			}
			sn.Close()
			if got := b.Used(memlimit.ColumnarPartMeta); got != 0 {
				t.Fatalf("ColumnarPartMeta after Snapshot.Close = %d, want 0", got)
			}

			// Re-open with a live part to cover the Open accounting path and
			// Store.Close release.
			infos2, err := s.BuildSeal(tableID, cols, int64Rows(0, 64))
			if err != nil {
				t.Fatalf("BuildSeal 2: %v", err)
			}
			live := make([]LivePart, len(infos2))
			hashes2 := make([][sha256.Size]byte, len(infos2))
			for i, info := range infos2 {
				live[i] = LivePart{TableID: tableID, Hash: info.Hash}
				hashes2[i] = info.Hash
			}
			if err := s.Install(tableID, hashes2, nil); err != nil {
				t.Fatalf("Install 2: %v", err)
			}
			if err := s.Close(); err != nil {
				t.Fatalf("Close 1: %v", err)
			}
			if got := b.Used(memlimit.ColumnarPartMeta); got != 0 {
				t.Fatalf("ColumnarPartMeta after Close 1 = %d, want 0", got)
			}
			s2, err := Open(fsys, testDir, live, opts)
			if err != nil {
				t.Fatalf("Open 2: %v", err)
			}
			if got := b.Used(memlimit.ColumnarPartMeta); got <= 0 {
				t.Fatalf("ColumnarPartMeta after Open 2 = %d, want > 0", got)
			}
			if err := s2.Close(); err != nil {
				t.Fatalf("Close 2: %v", err)
			}
			if got := b.Used(memlimit.ColumnarPartMeta); got != 0 {
				t.Fatalf("ColumnarPartMeta after Close 2 = %d, want 0", got)
			}
			if corrupt, fatal := h.counts(); corrupt != 0 || fatal != 0 {
				t.Fatalf("unexpected callbacks: corrupt=%d fatal=%d", corrupt, fatal)
			}
		})
	}
}

// int64Rows returns the source of count rows of one INT64 column from the row
// start.
func int64Rows(start, count int) func(*colpart.Row) (bool, error) {
	i := 0
	return func(r *colpart.Row) (bool, error) {
		if i >= count {
			return false, nil
		}
		id := ids.RowID(start + i + 1)
		r.EncTenant = []byte("t1")
		r.RowID = id
		r.PK = []byte{byte((start + i) >> 8), byte(start + i)}
		r.KVBytes = 32
		r.Values = append(r.Values, colpart.Value{Int64: int64(id)})
		i++
		return true, nil
	}
}

// TestColumnarPartMetaReleasedWhenOpenFails opens a Store that names a whole
// file and a file that does not exist: Open counts the whole file before it
// fails.
func TestColumnarPartMetaReleasedWhenOpenFails(t *testing.T) {
	b := memlimit.NewBudget(0)
	fsys := vfs.NewMem()
	var h halts
	opts := h.options()
	opts.Budget = b
	s, err := Open(fsys, testDir, nil, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	const tableID = ids.ObjectID(7)
	infos, err := s.BuildSeal(tableID, []colpart.Column{{ID: 1, Kind: colpart.KindInt64}}, int64Rows(0, 64))
	if err != nil {
		t.Fatalf("BuildSeal: %v", err)
	}
	if len(infos) != 1 {
		t.Fatalf("BuildSeal returned %d parts, want 1", len(infos))
	}
	if err := s.Install(tableID, [][sha256.Size]byte{infos[0].Hash}, nil); err != nil {
		t.Fatalf("Install: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	missing := infos[0].Hash
	missing[0] ^= 1
	live := []LivePart{{TableID: tableID, Hash: infos[0].Hash}, {TableID: tableID, Hash: missing}}
	if _, err := Open(fsys, testDir, live, opts); !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Fatalf("Open with a missing file = %v, want ErrDataCorrupted", err)
	}
	if got := b.Used(memlimit.ColumnarPartMeta); got != 0 {
		t.Fatalf("Used(ColumnarPartMeta) after the failed Open = %d, want 0", got)
	}
}
