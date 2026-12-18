package columnar

import (
	"errors"
	"math"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
)

// TestReadChecksItsRange reads with a start whose sum with n overflows an
// int.
func TestReadChecksItsRange(t *testing.T) {
	var h halts
	s := openStore(t, vfs.NewMem(), nil, h.options())
	seal(t, s, 10, allColumns, genRows(rand.New(rand.NewPCG(9, 13)), genOptions{tenants: 1, perTenant: 10}))
	snap := s.Snapshot()
	defer snap.Close()
	rr, err := snap.TableProjection(10).Parts()[0].RowGroup(0)
	if err != nil {
		t.Fatal(err)
	}
	var b colpart.ColBatch
	for _, bad := range [][2]int{{math.MaxInt, 1}, {math.MaxInt - 5, 10}, {11, 0}} {
		if err := rr.Read(&b, bad[0], bad[1], nil, colpart.SysAll); err == nil {
			t.Errorf("Read of %d rows from %d of a Row Group of 10 rows did not fail", bad[1], bad[0])
		}
	}
}

// TestAFailedReadLeavesAnEmptyBatch damages the chunk of a column, and
// checks that a Read that fails on it leaves no row in the batch.
func TestAFailedReadLeavesAnEmptyBatch(t *testing.T) {
	rows := genRows(rand.New(rand.NewPCG(9, 14)), genOptions{tenants: 1, perTenant: 10})
	disk := vfs.NewMem()
	var h halts
	s, err := Open(disk, testDir, nil, h.options())
	if err != nil {
		t.Fatal(err)
	}
	infos := seal(t, s, 10, allColumns, rows)
	ref := chunkOf(t, s, infos[0].Hash, 0, 7)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	corruptChunk(t, disk, filepath.Join(testDir, fileName(infos[0].Hash)), ref)
	s = openStore(t, disk, []LivePart{{TableID: 10, Hash: infos[0].Hash}}, h.options())
	snap := s.Snapshot()
	defer snap.Close()
	rr, err := snap.TableProjection(10).Parts()[0].RowGroup(0)
	if err != nil {
		t.Fatal(err)
	}
	var b colpart.ColBatch
	if err := rr.Read(&b, 0, 1, []ids.ColumnID{1, 7}, colpart.SysAll); !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Fatalf("a Read of a damaged chunk gives %v, want ErrDataCorrupted", err)
	}
	if b.Len != 0 || len(b.Sel) != 0 || len(b.RowIDs) != 0 || b.PKs.Len() != 0 || len(b.KVBytes) != 0 {
		t.Errorf("a failed Read left %d rows, %d selected, %d Row IDs, %d keys, and %d sizes", b.Len, len(b.Sel), len(b.RowIDs), b.PKs.Len(), len(b.KVBytes))
	}
	for _, v := range b.Cols {
		if v.Len() != 0 {
			t.Errorf("a failed Read left %d values of the column %d", v.Len(), v.ID)
		}
	}
}

// TestReadDropsTheColumnsItDoesNotRead reads a batch with two columns, and
// then with one other column, and checks that the batch has only that one.
func TestReadDropsTheColumnsItDoesNotRead(t *testing.T) {
	var h halts
	s := openStore(t, vfs.NewMem(), nil, h.options())
	seal(t, s, 10, allColumns, genRows(rand.New(rand.NewPCG(9, 15)), genOptions{tenants: 1, perTenant: 10}))
	snap := s.Snapshot()
	defer snap.Close()
	rr, err := snap.TableProjection(10).Parts()[0].RowGroup(0)
	if err != nil {
		t.Fatal(err)
	}
	var b colpart.ColBatch
	if err := rr.Read(&b, 0, 10, []ids.ColumnID{1, 2}, colpart.SysAll); err != nil {
		t.Fatal(err)
	}
	if err := rr.Read(&b, 0, 10, []ids.ColumnID{3}, colpart.SysAll); err != nil {
		t.Fatal(err)
	}
	if len(b.Cols) != 1 || b.Cols[0].ID != 3 || b.Cols[0].Len() != 10 {
		ids := make([]uint64, len(b.Cols))
		for i, v := range b.Cols {
			ids[i] = uint64(v.ID)
		}
		t.Errorf("a Read of the column 3 after the columns 1 and 2 leaves the columns %v", ids)
	}
}

// TestReadSkipsTheSystemChunksItDoesNotFill damages the chunks of the Row
// IDs, the primary keys, and the sizes of a file. A Read of the Row IDs of
// rows with consecutive Row IDs reads none of them, and gives the Row IDs
// that the file holds. A Read of the Row IDs of rows with gaps reads the
// chunk of the Row IDs, and a Read of the primary keys or the sizes reads
// their chunks.
func TestReadSkipsTheSystemChunksItDoesNotFill(t *testing.T) {
	for _, gaps := range []bool{false, true} {
		rows := genRows(rand.New(rand.NewPCG(9, 16)), genOptions{tenants: 3, perTenant: 40})
		if !gaps {
			for i := range rows {
				rows[i].RowID = ids.RowID(uint64(1000*(i/40) + i%40 + 1))
			}
		}
		disk := vfs.NewMem()
		var h halts
		s, err := Open(disk, testDir, nil, h.options())
		if err != nil {
			t.Fatal(err)
		}
		infos := seal(t, s, 10, allColumns, rows)
		var want []uint64
		for _, r := range rows {
			want = append(want, uint64(r.RowID))
		}
		got := readSys(t, s, colpart.SysRowIDs)
		if !slices.Equal(got.RowIDs, want) || got.PKs.Len() != 0 || len(got.KVBytes) != 0 {
			t.Fatalf("gaps %v: a Read of the Row IDs gives %v, %d keys, and %d sizes, want %v alone", gaps, got.RowIDs, got.PKs.Len(), len(got.KVBytes), want)
		}
		var refs []chunkRef
		for i := range sysChunks {
			refs = append(refs, sysChunkOf(t, s, infos[0].Hash, i))
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		for _, ref := range refs {
			corruptChunk(t, disk, filepath.Join(testDir, fileName(infos[0].Hash)), ref)
		}
		s = openStore(t, disk, []LivePart{{TableID: 10, Hash: infos[0].Hash}}, h.options())
		snap := s.Snapshot()
		rr, err := snap.TableProjection(10).Parts()[0].RowGroup(0)
		if err != nil {
			t.Fatal(err)
		}
		var b colpart.ColBatch
		err = rr.Read(&b, 0, len(rows), []ids.ColumnID{1}, colpart.SysRowIDs)
		switch {
		case !gaps && err != nil:
			t.Errorf("a Read of consecutive Row IDs fails with %v: it read a damaged system chunk", err)
		case !gaps && !slices.Equal(b.RowIDs, want):
			t.Errorf("a Read of consecutive Row IDs gives %v, want %v", b.RowIDs, want)
		case gaps && !errors.Is(err, diskerr.ErrDataCorrupted):
			t.Errorf("a Read of Row IDs with gaps from a damaged chunk gives %v, want ErrDataCorrupted", err)
		}
		for _, sys := range []colpart.Sys{colpart.SysPKs, colpart.SysKVBytes} {
			if err := rr.Read(&b, 0, len(rows), nil, sys); !errors.Is(err, diskerr.ErrDataCorrupted) {
				t.Errorf("gaps %v: a Read of the system values %b from a damaged chunk gives %v, want ErrDataCorrupted", gaps, sys, err)
			}
		}
		snap.Close()
	}
}

// readSys reads the rows of the first Row Group of the first file of the
// table 10 of s, with the system values sys.
func readSys(t *testing.T, s *Store, sys colpart.Sys) colpart.ColBatch {
	t.Helper()
	snap := s.Snapshot()
	defer snap.Close()
	rr, err := snap.TableProjection(10).Parts()[0].RowGroup(0)
	if err != nil {
		t.Fatal(err)
	}
	var b colpart.ColBatch
	if err := rr.Read(&b, 0, rr.Rows(), nil, sys); err != nil {
		t.Fatal(err)
	}
	return b
}

// sysChunkOf returns the chunk of the system value i of the Row Group 0 of
// the file hash of s.
func sysChunkOf(t *testing.T, s *Store, hash [32]byte, i int) chunkRef {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.parts[hash].rgs[0].chunks[i]
}
