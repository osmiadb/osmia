package columnar

import (
	"bytes"
	"errors"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/colpart"
)

// TestARewriteMergesExtraRows rewrites a file with extra rows between its
// rows: the new file holds the kept rows of the file and the extra rows in
// the order of their tenant parts and Row IDs. An extra row with the Row ID
// of a row of the file that the rewrite keeps fails the build.
func TestARewriteMergesExtraRows(t *testing.T) {
	rows := genRows(rand.New(rand.NewPCG(7, 7)), genOptions{tenants: 2, perTenant: 300})
	var h halts
	s := openStore(t, vfs.NewMem(), nil, h.options())
	old := seal(t, s, 10, allColumns, rows)
	// The extra rows take the Row IDs that the file skips, and the Row ID
	// of each tenth row, which the rewrite leaves out of the file.
	var extra []colpart.Row
	var want []colpart.Row
	for i, r := range rows {
		replace := i%10 == 0
		if i > 0 && bytes.Equal(rows[i-1].EncTenant, r.EncTenant) && rows[i-1].RowID+1 < r.RowID {
			x := r
			x.RowID, x.PK = r.RowID-1, []byte("extra")
			extra = append(extra, x)
			want = append(want, x)
		}
		if replace {
			x := r
			x.KVBytes = 7
			extra = append(extra, x)
			want = append(want, x)
			continue
		}
		want = append(want, r)
	}
	infos, err := s.BuildRewrite(10, allColumns, hashesOf(old), func(r *colpart.Row, _ []bool) (bool, error) {
		return !slices.ContainsFunc(extra, func(x colpart.Row) bool { return bytes.Equal(x.EncTenant, r.EncTenant) && x.RowID == r.RowID }), nil
	}, rowsOf(extra))
	if err != nil {
		t.Fatalf("BuildRewrite: %v", err)
	}
	if err := s.Install(10, hashesOf(infos), hashesOf(old)); err != nil {
		t.Fatal(err)
	}
	snap := s.Snapshot()
	checkRows(t, want, readTable(t, snap, 10, columnIDs(allColumns)))
	snap.Close()

	_, err = s.BuildRewrite(10, allColumns, hashesOf(infos), func(*colpart.Row, []bool) (bool, error) { return true, nil }, rowsOf(want[:1]))
	if !errors.Is(err, errWriterUse) {
		t.Fatalf("a rewrite with an extra row that the file keeps = %v, want errWriterUse", err)
	}
}

// TestAScrubReadsTheFileFromTheDisk scrubs a file: it gives back each row
// with the values of the columns that it names, and fails with
// ErrDataCorrupted, and calls OnCorrupt, for a flip of any byte of the file
// on the disk, also of a chunk that the cache holds.
func TestAScrubReadsTheFileFromTheDisk(t *testing.T) {
	rows := genRows(rand.New(rand.NewPCG(8, 8)), genOptions{tenants: 2, perTenant: 50, longEvery: 10})
	disk := vfs.NewMem()
	var h halts
	s := openStore(t, disk, nil, h.options())
	infos := seal(t, s, 10, allColumns, rows)
	snap := s.Snapshot()
	defer snap.Close()
	// The read puts the chunks in the cache.
	checkRows(t, rows, readTable(t, snap, 10, columnIDs(allColumns)))
	p := snap.TableProjection(10).Parts()[0]
	cols, err := FileColumns(p)
	if err != nil || !slices.Equal(columnIDs(cols), columnIDs(allColumns)) {
		t.Fatalf("FileColumns = %v, %v, want the columns %v", columnIDs(cols), err, columnIDs(allColumns))
	}
	var got []colpart.Row
	err = Scrub(p, allColumns[:2], func(r *colpart.Row, present []bool) error {
		if !slices.Equal(present, []bool{true, true}) {
			t.Errorf("the row %d has the values %v", r.RowID, present)
		}
		got = append(got, colpart.Row{EncTenant: bytes.Clone(r.EncTenant), RowID: r.RowID, PK: bytes.Clone(r.PK), KVBytes: r.KVBytes, Values: cloneValues(r.Values)})
		return nil
	})
	if err != nil {
		t.Fatalf("Scrub: %v", err)
	}
	if len(got) != len(rows) {
		t.Fatalf("Scrub gave %d rows, want %d", len(got), len(rows))
	}
	for i, r := range got {
		w := rows[i]
		if !bytes.Equal(r.EncTenant, w.EncTenant) || r.RowID != w.RowID || !bytes.Equal(r.PK, w.PK) || r.KVBytes != w.KVBytes || !sameValue(w.Values[0], r.Values[0], false) || !sameValue(w.Values[1], r.Values[1], false) {
			t.Fatalf("Scrub gave the row %d as %+v, want %+v", i, r, w)
		}
	}

	name := filepath.Join(testDir, fileName(infos[0].Hash))
	f, err := disk.OpenReadWrite(name)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := f.Close(); err != nil {
			t.Error(err)
		}
	}()
	b := make([]byte, 1)
	for _, at := range []int64{0, int64(infos[0].SizeBytes) / 2, int64(infos[0].SizeBytes) - 1} {
		if _, err := f.ReadAt(b, at); err != nil {
			t.Fatal(err)
		}
		b[0] ^= 0x20
		if _, err := f.WriteAt(b, at); err != nil {
			t.Fatal(err)
		}
		before, _ := h.counts()
		err := Scrub(p, allColumns, func(*colpart.Row, []bool) error { return nil })
		if after, _ := h.counts(); !errors.Is(err, diskerr.ErrDataCorrupted) || after != before+1 {
			t.Fatalf("Scrub of a file with a flip at the byte %d = %v with %d calls of OnCorrupt, want ErrDataCorrupted and one call", at, err, after-before)
		}
		b[0] ^= 0x20
		if _, err := f.WriteAt(b, at); err != nil {
			t.Fatal(err)
		}
	}
	if err := Scrub(p, allColumns, func(*colpart.Row, []bool) error { return nil }); err != nil {
		t.Fatalf("Scrub of the file after the flips went back: %v", err)
	}
}
