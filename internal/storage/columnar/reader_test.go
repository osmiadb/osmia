package columnar

import (
	"errors"
	"math"
	"math/rand/v2"
	"path/filepath"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/colpart"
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
		if err := rr.Read(&b, bad[0], bad[1], nil); err == nil {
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
	if err := rr.Read(&b, 0, 1, []uint64{1, 7}); !errors.Is(err, diskerr.ErrDataCorrupted) {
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
	if err := rr.Read(&b, 0, 10, []uint64{1, 2}); err != nil {
		t.Fatal(err)
	}
	if err := rr.Read(&b, 0, 10, []uint64{3}); err != nil {
		t.Fatal(err)
	}
	if len(b.Cols) != 1 || b.Cols[0].ID != 3 || b.Cols[0].Len() != 10 {
		ids := make([]uint64, len(b.Cols))
		for i, v := range b.Cols {
			ids[i] = v.ID
		}
		t.Errorf("a Read of the column 3 after the columns 1 and 2 leaves the columns %v", ids)
	}
}
