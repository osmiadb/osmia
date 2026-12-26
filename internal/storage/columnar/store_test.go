package columnar

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/filepool"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

const testDir = "shard/columnar"

// allColumns has one column of each kind.
var allColumns = []colpart.Column{
	{ID: 1, Kind: colpart.KindBool},
	{ID: 2, Kind: colpart.KindInt64},
	{ID: 3, Kind: colpart.KindUint64},
	{ID: 4, Kind: colpart.KindFloat64},
	{ID: 5, Kind: colpart.KindDecimal, Scale: 2},
	{ID: 6, Kind: colpart.KindBytes16},
	{ID: 7, Kind: colpart.KindString},
}

func columnIDs(cols []colpart.Column) []ids.ColumnID {
	idList := make([]ids.ColumnID, len(cols))
	for i, c := range cols {
		idList[i] = ids.ColumnID(c.ID)
	}
	return idList
}

// halts records the calls of OnCorrupt and OnFatalIO.
type halts struct {
	mu             sync.Mutex
	corrupt, fatal []error
}

func (h *halts) options() Options {
	return Options{
		OnCorrupt: func(err error) { h.mu.Lock(); h.corrupt = append(h.corrupt, err); h.mu.Unlock() },
		OnFatalIO: func(err error) { h.mu.Lock(); h.fatal = append(h.fatal, err); h.mu.Unlock() },
	}
}

func (h *halts) counts() (int, int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.corrupt), len(h.fatal)
}

// faultFS is an FS that fails the operations that fail names, by the kind of
// the operation and the path: create, write, sync, rename, remove, and
// syncdir.
type faultFS struct {
	vfstest.HookFS
	fail func(op, path string) error
}

func newFaultFS() *faultFS {
	f := &faultFS{}
	f.HookFS = vfstest.HookFS{
		Base: vfs.NewMem(),
		OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
			if err := f.check("create", name); err != nil {
				return nil, err
			}
			file, err := base.Create(name)
			if err != nil {
				return nil, err
			}
			return &vfstest.HookFile{
				Base: file,
				OnWrite: func(base vfs.File, p []byte) (int, error) {
					if err := f.check("write", name); err != nil {
						return 0, err
					}
					return base.Write(p)
				},
				OnSync: func(base vfs.File) error {
					if err := f.check("sync", name); err != nil {
						return err
					}
					return base.Sync()
				},
			}, nil
		},
		OnRename: func(base vfs.FS, oldname, newname string) error {
			if err := f.check("rename", newname); err != nil {
				return err
			}
			return base.Rename(oldname, newname)
		},
		OnRemove: func(base vfs.FS, name string) error {
			if err := f.check("remove", name); err != nil {
				return err
			}
			return base.Remove(name)
		},
		OnOpenDir: func(base vfs.FS, name string) (vfs.Dir, error) {
			d, err := base.OpenDir(name)
			if err != nil {
				return nil, err
			}
			return &vfstest.HookDir{Base: d, OnSync: func(base vfs.Dir) error {
				if err := f.check("syncdir", name); err != nil {
					return err
				}
				return base.Sync()
			}}, nil
		},
	}
	return f
}

func (f *faultFS) check(op, path string) error {
	if f.fail == nil {
		return nil
	}
	return f.fail(op, path)
}

// openStore opens a Store in testDir of fsys, and closes it at the end of
// the test.
func openStore(t *testing.T, fsys vfs.FS, live []LivePart, opts Options) *Store {
	t.Helper()
	s, err := Open(fsys, testDir, live, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	return s
}

// genOptions shape the rows of genRows.
type genOptions struct {
	tenants   int
	perTenant int
	// distinct is the number of distinct short STRING values.
	distinct int
	// longEvery puts a STRING value of more than colpart.MaxStringBytes bytes in
	// one row of this many, or none when 0.
	longEvery int
}

// genRows returns rows of allColumns in increasing order of their tenant part
// and Row ID, with random values, a NULL in about one value of ten.
func genRows(r *rand.Rand, o genOptions) []colpart.Row {
	var rows []colpart.Row
	for tn := range o.tenants {
		tenant := []byte(fmt.Sprintf("tenant-%03d", tn))
		if o.tenants == 1 {
			tenant = nil
		}
		id := uint64(r.IntN(100) + 1)
		for range o.perTenant {
			id += uint64(1 + r.IntN(3))
			row := colpart.Row{
				EncTenant: tenant,
				RowID:     ids.RowID(id),
				PK:        []byte(fmt.Sprintf("pk-%d-%d", tn, id)),
				KVBytes:   uint32(r.IntN(1 << 20)),
				Values:    make([]colpart.Value, len(allColumns)),
			}
			for j, c := range allColumns {
				v := &row.Values[j]
				if r.IntN(10) == 0 {
					v.Null = true
					continue
				}
				switch c.Kind {
				case colpart.KindBool:
					v.Bool = r.IntN(2) == 0
				case colpart.KindInt64:
					v.Int64 = int64(r.IntN(2_000_000)) - 1_000_000 + int64(id)*1000
				case colpart.KindUint64:
					v.Uint64 = r.Uint64() >> uint(r.IntN(64))
				case colpart.KindFloat64:
					v.Float64 = float64(r.IntN(1_000_000)-500_000) / 100
					if r.IntN(50) == 0 {
						v.Float64 = math.Float64frombits(r.Uint64() &^ (0x7ff << 52))
					}
				case colpart.KindDecimal:
					v.Decimal = colpart.Decimal128{Hi: int64(r.IntN(3)) - 1, Lo: r.Uint64()}
				case colpart.KindBytes16:
					v.Bytes16 = [16]byte{byte(r.IntN(4)), byte(r.Uint32())}
				case colpart.KindString:
					n := o.distinct
					if n == 0 {
						n = 1 << 30
					}
					v.String = []byte(fmt.Sprintf("s%d", r.IntN(n)))
					if o.longEvery > 0 && r.IntN(o.longEvery) == 0 {
						v.String = bytes.Repeat([]byte{byte('a' + r.IntN(26))}, colpart.MaxStringBytes+1+r.IntN(200))
					}
				case colpart.KindInvalid:
				}
			}
			rows = append(rows, row)
		}
	}
	return rows
}

// rowsOf returns a function for BuildSeal that gives rows.
func rowsOf(rows []colpart.Row) func(r *colpart.Row) (bool, error) {
	i := 0
	return func(r *colpart.Row) (bool, error) {
		if i == len(rows) {
			return false, nil
		}
		*r = rows[i]
		i++
		return true, nil
	}
}

// seal builds rows into the table and installs the files.
func seal(t *testing.T, s *Store, table ids.ObjectID, cols []colpart.Column, rows []colpart.Row) []PartInfo {
	t.Helper()
	infos, err := s.BuildSeal(table, cols, rowsOf(rows))
	if err != nil {
		t.Fatalf("BuildSeal: %v", err)
	}
	if err := s.Install(table, hashesOf(infos), nil); err != nil {
		t.Fatalf("Install: %v", err)
	}
	return infos
}

func hashesOf(infos []PartInfo) [][sha256.Size]byte {
	out := make([][sha256.Size]byte, len(infos))
	for i, p := range infos {
		out[i] = p.Hash
	}
	return out
}

// readRow is a row that a scan read: the values of the columns, and the
// columns whose value is oversized.
type readRow struct {
	colpart.Row
	kinds     []colpart.Kind
	oversized []bool
}

// readTable reads every row of the table from a Snapshot, by batches of
// colpart.MaxBatchRows rows, with the columns idList.
func readTable(t *testing.T, snap colpart.Snapshot, table uint64, idList []ids.ColumnID) []readRow {
	t.Helper()
	var out []readRow
	var b colpart.ColBatch
	for _, pv := range snap.TableProjection(ids.ObjectID(table)).Parts() {
		for rg := range pv.RowGroups() {
			rr, err := pv.RowGroup(rg)
			if err != nil {
				t.Fatalf("RowGroup: %v", err)
			}
			for start := 0; start < rr.Rows(); start += colpart.MaxBatchRows {
				n := min(colpart.MaxBatchRows, rr.Rows()-start)
				if err := rr.Read(&b, start, n, idList, colpart.SysAll); err != nil {
					t.Fatalf("Read: %v", err)
				}
				if b.Len != n || len(b.Sel) != n {
					t.Fatalf("Read gave %d rows and selected %d, want %d", b.Len, len(b.Sel), n)
				}
				spans := pv.Tenants(rg)
				for i := range n {
					row := readRow{Row: colpart.Row{RowID: b.RowIDs[i], PK: bytes.Clone(b.PKs.At(i)), KVBytes: b.KVBytes[i]}}
					for _, s := range spans {
						if uint32(start+i) >= s.StartRow && uint32(start+i) < s.StartRow+s.RowCount {
							row.EncTenant = s.EncTenant
						}
					}
					for _, id := range idList {
						v := vecOf(&b, id)
						row.kinds = append(row.kinds, v.Kind)
						row.oversized = append(row.oversized, v.Oversized.Test(i))
						row.Values = append(row.Values, valueAt(v, i))
					}
					out = append(out, row)
				}
			}
		}
	}
	return out
}

func vecOf(b *colpart.ColBatch, id ids.ColumnID) *colpart.Vec {
	for _, v := range b.Cols {
		if v.ID == id {
			return v
		}
	}
	return nil
}

func valueAt(v *colpart.Vec, i int) colpart.Value {
	if v.Nulls.Test(i) {
		return colpart.Value{Null: true}
	}
	var out colpart.Value
	switch v.Kind {
	case colpart.KindBool:
		out.Bool = v.Bools[i]
	case colpart.KindInt64:
		out.Int64 = v.Int64s[i]
	case colpart.KindUint64:
		out.Uint64 = v.Uint64s[i]
	case colpart.KindFloat64:
		out.Float64 = v.Float64s[i]
	case colpart.KindDecimal:
		out.Decimal = v.Decimals[i]
	case colpart.KindBytes16:
		out.Bytes16 = v.Bytes16[i]
	case colpart.KindString:
		out.String = bytes.Clone(v.Strings.At(i))
	case colpart.KindInvalid:
	}
	return out
}

// sameValue reports whether a read value is the value that was written: the
// same bits, and an empty value for an oversized STRING.
func sameValue(want, got colpart.Value, oversized bool) bool {
	if want.Null || got.Null {
		return want.Null == got.Null
	}
	if oversized {
		return len(want.String) > colpart.MaxStringBytes && len(got.String) == 0
	}
	if len(want.String) > colpart.MaxStringBytes {
		return false
	}
	return want.Bool == got.Bool && want.Int64 == got.Int64 && want.Uint64 == got.Uint64 &&
		math.Float64bits(want.Float64) == math.Float64bits(got.Float64) &&
		want.Decimal == got.Decimal && want.Bytes16 == got.Bytes16 && bytes.Equal(want.String, got.String)
}

// checkRows fails when got is not the rows want, column by column.
func checkRows(t *testing.T, want []colpart.Row, got []readRow) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("read %d rows, want %d", len(got), len(want))
	}
	for i, w := range want {
		g := got[i]
		if !bytes.Equal(g.EncTenant, w.EncTenant) || g.RowID != w.RowID || !bytes.Equal(g.PK, w.PK) || g.KVBytes != w.KVBytes {
			t.Fatalf("row %d is (%q, %d, %q, %d), want (%q, %d, %q, %d)", i, g.EncTenant, g.RowID, g.PK, g.KVBytes, w.EncTenant, w.RowID, w.PK, w.KVBytes)
		}
		for j := range w.Values {
			if !sameValue(w.Values[j], g.Values[j], g.oversized[j]) {
				t.Fatalf("row %d, column %d: read %+v (oversized %v), want %+v", i, j, g.Values[j], g.oversized[j], w.Values[j])
			}
		}
	}
}

// TestBuildAndReadGiveBackEachRow writes random rows of every kind across
// tenants and Row Groups, and reads them back by batches.
func TestBuildAndReadGiveBackEachRow(t *testing.T) {
	for seed := range uint64(3) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			r := rand.New(rand.NewPCG(seed, 7))
			o := genOptions{tenants: 1 + int(seed)*2, perTenant: 9000 + r.IntN(3000), distinct: []int{3, 1000, 0}[seed], longEvery: 40}
			rows := genRows(r, o)
			var h halts
			s := openStore(t, vfs.NewMem(), nil, h.options())
			seal(t, s, 10, allColumns, rows)
			snap := s.Snapshot()
			defer snap.Close()
			checkRows(t, rows, readTable(t, snap, 10, columnIDs(allColumns)))
			checkZoneMaps(t, snap.TableProjection(10), rows)
			if c, f := h.counts(); c != 0 || f != 0 {
				t.Errorf("OnCorrupt ran %d times and OnFatalIO %d times", c, f)
			}
		})
	}
}

// checkZoneMaps compares the tenants and the ZoneMap of each Row Group with
// those of the rows that were written.
func checkZoneMaps(t *testing.T, proj colpart.TableProjection, rows []colpart.Row) {
	t.Helper()
	at := 0
	for _, pv := range proj.Parts() {
		for rg := range pv.RowGroups() {
			rr, _ := pv.RowGroup(rg)
			group := rows[at : at+rr.Rows()]
			at += rr.Rows()
			for _, s := range pv.Tenants(rg) {
				span := group[s.StartRow : s.StartRow+s.RowCount]
				for _, row := range span {
					if !bytes.Equal(row.EncTenant, s.EncTenant) {
						t.Fatalf("the tenant %q of a Row Group holds a row of the tenant %q", s.EncTenant, row.EncTenant)
					}
				}
				if span[0].RowID != s.MinRowID || span[len(span)-1].RowID != s.MaxRowID {
					t.Fatalf("the tenant %q of a Row Group has the Row IDs %d to %d, want %d to %d", s.EncTenant, s.MinRowID, s.MaxRowID, span[0].RowID, span[len(span)-1].RowID)
				}
			}
			for j, c := range allColumns {
				want := expectedZone(group, j, c.Kind)
				got, ok := pv.ZoneMap(rg, ids.ColumnID(c.ID))
				if !ok || got.MinMax.IsSome() != want.MinMax.IsSome() || got.NullCount != want.NullCount || got.OversizedCount != want.OversizedCount || !bytes.Equal(zoneRange(got).Min, zoneRange(want).Min) || !bytes.Equal(zoneRange(got).Max, zoneRange(want).Max) {
					t.Fatalf("the ZoneMap of the column %d of a Row Group is %+v, want %+v", c.ID, got, want)
				}
				for _, row := range group {
					v := row.Values[j]
					if v.Null {
						continue
					}
					enc := boundOf(v, c.Kind)
					if c.Kind == colpart.KindString {
						lo, hi := colpart.StringLowerBound(v.String), enc
						if bytes.Compare(zoneRange(got).Min, lo) > 0 || bytes.Compare(hi, zoneRange(got).Max) > 0 {
							t.Fatalf("a STRING value of %d bytes is outside the ZoneMap", len(v.String))
						}
						continue
					}
					if bytes.Compare(enc, zoneRange(got).Min) < 0 || bytes.Compare(enc, zoneRange(got).Max) > 0 {
						t.Fatalf("the value %+v of the column %d is outside its ZoneMap", v, c.ID)
					}
				}
			}
		}
	}
	if _, ok := proj.Parts()[0].ZoneMap(0, 99); ok {
		t.Error("ZoneMap found a column that the file does not hold")
	}
}

// boundOf returns the encoding of v in a ZoneMap; for a STRING, its upper
// bound.
func boundOf(v colpart.Value, k colpart.Kind) []byte {
	switch k {
	case colpart.KindBool:
		return colpart.BoolBound(v.Bool)
	case colpart.KindInt64:
		return colpart.Int64Bound(v.Int64)
	case colpart.KindUint64:
		return colpart.Uint64Bound(v.Uint64)
	case colpart.KindFloat64:
		return colpart.Float64Bound(v.Float64)
	case colpart.KindDecimal:
		return colpart.DecimalBound(v.Decimal)
	case colpart.KindBytes16:
		return colpart.Bytes16Bound(v.Bytes16)
	case colpart.KindString, colpart.KindInvalid:
	}
	hi, _ := colpart.StringUpperBound(v.String)
	return hi
}

// expectedZone returns the ZoneMap of the column j of rows, from the encoded
// bounds of each value.
func expectedZone(rows []colpart.Row, j int, k colpart.Kind) colpart.ZoneMap {
	var z colpart.ZoneMap
	for _, row := range rows {
		v := row.Values[j]
		if v.Null {
			z.NullCount++
			continue
		}
		if k == colpart.KindString && len(v.String) > colpart.MaxStringBytes {
			z.OversizedCount++
		}
		lo, hi := boundOf(v, k), boundOf(v, k)
		if k == colpart.KindString {
			lo = colpart.StringLowerBound(v.String)
		}
		r, ok := z.MinMax.Get()
		if !ok || bytes.Compare(lo, r.Min) < 0 {
			r.Min = lo
		}
		if !ok || bytes.Compare(hi, r.Max) > 0 {
			r.Max = hi
		}
		z.MinMax = opt.Some(r)
	}
	return z
}

// TestTheSameRowsGiveTheSameFile builds the same rows in two Stores on two
// disks, and checks that the files have the same bytes and names, and that
// the name is the SHA-256 digest of the bytes.
func TestTheSameRowsGiveTheSameFile(t *testing.T) {
	rows := genRows(rand.New(rand.NewPCG(3, 3)), genOptions{tenants: 4, perTenant: 5000, distinct: 50, longEvery: 30})
	var infos [2][]PartInfo
	var disks [2]*vfs.Mem
	for i := range infos {
		disks[i] = vfs.NewMem()
		var h halts
		opts := h.options()
		opts.Cache = NewChunkCache(int64(1+i) << 20)
		s := openStore(t, disks[i], nil, opts)
		if i == 1 {
			// A build of other rows first changes the state of the codecs
			// that the second build reuses.
			seal(t, s, 11, allColumns, genRows(rand.New(rand.NewPCG(9, 9)), genOptions{tenants: 1, perTenant: 100}))
		}
		infos[i] = seal(t, s, 10, allColumns, rows)
	}
	if len(infos[0]) == 0 || !slices.EqualFunc(infos[0], infos[1], func(a, b PartInfo) bool { return a.Hash == b.Hash }) {
		t.Fatalf("two builds of the same rows give the files %x and %x", hashesOf(infos[0]), hashesOf(infos[1]))
	}
	for _, p := range infos[0] {
		var data [2][]byte
		for i := range disks {
			b, err := vfs.ReadFile(disks[i], filepath.Join(testDir, fileName(p.Hash)))
			if err != nil {
				t.Fatal(err)
			}
			data[i] = b
		}
		if !bytes.Equal(data[0], data[1]) {
			t.Fatal("two files of the same name have other bytes")
		}
		if sha256.Sum256(data[0]) != p.Hash || uint64(len(data[0])) != p.SizeBytes {
			t.Fatalf("the file %x of %d bytes has the hash %x and %d bytes", p.Hash, p.SizeBytes, sha256.Sum256(data[0]), len(data[0]))
		}
	}
}

// TestABuildStartsTheNextFileAtATenant builds many small tenants with a
// small target, and checks that each file but the last reaches the target,
// and that the files split only between tenants.
func TestABuildStartsTheNextFileAtATenant(t *testing.T) {
	const target = 48 << 10
	rows := genRows(rand.New(rand.NewPCG(5, 5)), genOptions{tenants: 40, perTenant: 700})
	var h halts
	opts := h.options()
	opts.TargetFileBytes = target
	s := openStore(t, vfs.NewMem(), nil, opts)
	infos := seal(t, s, 10, allColumns, rows)
	if len(infos) < 3 {
		t.Fatalf("the build wrote %d files, want at least 3", len(infos))
	}
	var total uint64
	for i, p := range infos {
		total += p.RowCount
		if i < len(infos)-1 && p.SizeBytes < target {
			t.Errorf("the file %d of %d has %d bytes, fewer than the target %d", i, len(infos), p.SizeBytes, target)
		}
		if i > 0 && bytes.Equal(infos[i-1].MaxTenant, p.MinTenant) {
			t.Errorf("the files %d and %d both hold the tenant %q", i-1, i, p.MinTenant)
		}
		if p.SingleTenant != bytes.Equal(p.MinTenant, p.MaxTenant) {
			t.Errorf("the file %d has the tenants %q to %q, and SingleTenant %v", i, p.MinTenant, p.MaxTenant, p.SingleTenant)
		}
	}
	if total != uint64(len(rows)) {
		t.Errorf("the files hold %d rows, want %d", total, len(rows))
	}
	snap := s.Snapshot()
	defer snap.Close()
	checkRows(t, rows, readTable(t, snap, 10, columnIDs(allColumns)))
}

// TestALargeTenantSplitsAt16MiB writes one tenant of more than
// DefaultTargetFileBytes of bytes that do not compress, then a small tenant.
// The large tenant splits at a Row Group once a file has 16 MiB, and the
// small tenant joins the second file, which is below 16 MiB.
func TestALargeTenantSplitsAt16MiB(t *testing.T) {
	cols := []colpart.Column{{ID: 1, Kind: colpart.KindUint64}, {ID: 2, Kind: colpart.KindBytes16}}
	r := rand.New(rand.NewPCG(6, 6))
	const large = 70 * colpart.RowGroupRows
	rows := make([]colpart.Row, 0, large+10)
	for i := range large + 10 {
		tenant := []byte("a")
		if i >= large {
			tenant = []byte("b")
		}
		var b16 [16]byte
		for j := range b16 {
			b16[j] = byte(r.Uint32())
		}
		rows = append(rows, colpart.Row{EncTenant: tenant, RowID: ids.RowID(i + 1), PK: b16[:8], KVBytes: 100, Values: []colpart.Value{{Uint64: r.Uint64()}, {Bytes16: b16}}})
	}
	var h halts
	s := openStore(t, vfs.NewMem(), nil, h.options())
	infos := seal(t, s, 10, cols, rows)
	if len(infos) != 2 {
		t.Fatalf("the build wrote %d files, want 2", len(infos))
	}
	first, second := infos[0], infos[1]
	if first.SizeBytes < DefaultTargetFileBytes || first.RowCount%colpart.RowGroupRows != 0 || !first.SingleTenant {
		t.Errorf("the first file has %d bytes and %d rows, single tenant %v; want at least %d bytes in whole Row Groups of one tenant", first.SizeBytes, first.RowCount, first.SingleTenant, DefaultTargetFileBytes)
	}
	if string(second.MinTenant) != "a" || string(second.MaxTenant) != "b" || second.SizeBytes >= DefaultTargetFileBytes {
		t.Errorf("the second file has the tenants %q to %q and %d bytes; want the rest of a with b below %d bytes", second.MinTenant, second.MaxTenant, second.SizeBytes, DefaultTargetFileBytes)
	}
}

// TestASnapshotKeepsARetiredFile retires a file while a Snapshot pins it,
// and checks that the file stays readable on the disk until Close of the
// Snapshot.
func TestASnapshotKeepsARetiredFile(t *testing.T) {
	rows := genRows(rand.New(rand.NewPCG(4, 4)), genOptions{tenants: 2, perTenant: 3000, longEvery: 20})
	disk := vfs.NewMem()
	var h halts
	s := openStore(t, disk, nil, h.options())
	old := seal(t, s, 10, allColumns, rows)
	name := filepath.Join(testDir, fileName(old[0].Hash))
	if st := s.Stats(); st.Parts != 1 || st.SizeBytes != int64(old[0].SizeBytes) || st.PinnedBytes != 0 {
		t.Fatalf("after one install the Stats are %+v", st)
	}

	pinned := s.Snapshot()
	// The rewrite drops the rows of the first tenant.
	infos, err := s.BuildRewrite(10, allColumns, hashesOf(old), func(r *colpart.Row, present []bool) (bool, error) {
		for j := range r.Values {
			if !present[j] {
				r.Values[j] = rows[0].Values[j]
				r.Values[j].String = []byte("refreshed")
			}
		}
		return string(r.EncTenant) != "tenant-000", nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if st := s.Stats(); st.Parts != 1 || st.PinnedBytes != int64(infos[0].SizeBytes) {
		t.Fatalf("after a build the Stats are %+v, want the new file pinned", st)
	}
	if err := s.Install(10, hashesOf(infos), hashesOf(old)); err != nil {
		t.Fatal(err)
	}
	if st := s.Stats(); st.Parts != 1 || st.PinnedBytes != int64(old[0].SizeBytes) || st.SizeBytes != int64(old[0].SizeBytes+infos[0].SizeBytes) {
		t.Fatalf("after the swap the Stats are %+v, want the old file pinned", st)
	}
	if _, err := disk.Stat(name); err != nil {
		t.Fatalf("a Snapshot pins the retired file, and it is gone: %v", err)
	}
	checkRows(t, rows, readTable(t, pinned, 10, columnIDs(allColumns)))

	fresh := s.Snapshot()
	got := readTable(t, fresh, 10, columnIDs(allColumns))
	if len(got) != 3000 || string(got[0].EncTenant) != "tenant-001" {
		t.Fatalf("a new Snapshot reads %d rows from the tenant %q, want the 3000 rows of tenant-001", len(got), got[0].EncTenant)
	}
	fresh.Close()

	pinned.Close()
	pinned.Close()
	if _, err := disk.Stat(name); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the retired file stays after the last Snapshot closed: %v", err)
	}
	if st := s.Stats(); st.Parts != 1 || st.PinnedBytes != 0 || st.SizeBytes != int64(infos[0].SizeBytes) {
		t.Fatalf("after the Snapshot closed the Stats are %+v", st)
	}
	if c, f := h.counts(); c != 0 || f != 0 {
		t.Errorf("OnCorrupt ran %d times and OnFatalIO %d times", c, f)
	}
}

// TestASnapshotClosedAfterTheStoreRemovesNoFile closes a Snapshot that pins
// a retired file after the Store closed: the file stays, and neither
// OnCorrupt nor OnFatalIO runs. The owner of the Store removes such a file
// only when its retire is durable, so a close must not remove it.
func TestASnapshotClosedAfterTheStoreRemovesNoFile(t *testing.T) {
	rows := genRows(rand.New(rand.NewPCG(5, 5)), genOptions{tenants: 1, perTenant: 100})
	disk := vfs.NewMem()
	var h halts
	s, err := Open(disk, testDir, nil, h.options())
	if err != nil {
		t.Fatal(err)
	}
	old := seal(t, s, 10, allColumns, rows)
	pinned := s.Snapshot()
	if err := s.Install(10, nil, hashesOf(old)); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	pinned.Close()
	if _, err := disk.Stat(filepath.Join(testDir, fileName(old[0].Hash))); err != nil {
		t.Errorf("the retired file is gone after a Snapshot closed after the Store: %v", err)
	}
	if c, f := h.counts(); c != 0 || f != 0 {
		t.Errorf("OnCorrupt ran %d times and OnFatalIO %d times", c, f)
	}
}

// TestRewriteFillsAndChangesRows rewrites a file with a column that the file
// does not hold and without a column that it holds, changes values, and
// leaves rows out.
func TestRewriteFillsAndChangesRows(t *testing.T) {
	rows := genRows(rand.New(rand.NewPCG(8, 8)), genOptions{tenants: 3, perTenant: 4000, distinct: 20, longEvery: 10})
	var h halts
	s := openStore(t, vfs.NewMem(), nil, h.options())
	old := seal(t, s, 10, allColumns, rows)
	// The new columns drop the column 3 and add the column 9.
	cols := []colpart.Column{allColumns[0], allColumns[1], allColumns[3], allColumns[4], allColumns[5], allColumns[6], {ID: 9, Kind: colpart.KindInt64}}
	var want []colpart.Row
	i := 0
	infos, err := s.BuildRewrite(10, cols, hashesOf(old), func(r *colpart.Row, present []bool) (bool, error) {
		src := rows[i]
		i++
		if r.RowID != src.RowID || !bytes.Equal(r.PK, src.PK) || !bytes.Equal(r.EncTenant, src.EncTenant) || r.KVBytes != src.KVBytes {
			return false, fmt.Errorf("the rewrite gives the row %d of %q, want the row %d of %q", r.RowID, r.EncTenant, src.RowID, src.EncTenant)
		}
		for j, c := range cols {
			srcIdx := slices.IndexFunc(allColumns, func(a colpart.Column) bool { return a.ID == c.ID })
			switch {
			case c.ID == 9:
				if present[j] {
					return false, errors.New("a column that the file does not hold is present")
				}
				r.Values[j] = colpart.Value{Int64: int64(r.RowID)}
			case !present[j]:
				if len(src.Values[srcIdx].String) <= colpart.MaxStringBytes {
					return false, fmt.Errorf("the column %d of a row is not present", c.ID)
				}
				r.Values[j] = src.Values[srcIdx]
			case !sameValue(src.Values[srcIdx], r.Values[j], false):
				return false, fmt.Errorf("the column %d of the row %d is %+v, want %+v", c.ID, r.RowID, r.Values[j], src.Values[srcIdx])
			}
		}
		if r.RowID%5 == 0 {
			return false, nil
		}
		if r.RowID%7 == 0 {
			r.Values[1] = colpart.Value{Int64: -7}
			r.KVBytes = 7
		}
		want = append(want, colpart.Row{EncTenant: bytes.Clone(r.EncTenant), RowID: r.RowID, PK: bytes.Clone(r.PK), KVBytes: r.KVBytes, Values: cloneValues(r.Values)})
		return true, nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Install(10, hashesOf(infos), hashesOf(old)); err != nil {
		t.Fatal(err)
	}
	snap := s.Snapshot()
	defer snap.Close()
	got := readTable(t, snap, 10, columnIDs(cols))
	checkRows(t, want, got)
	if _, ok := snap.TableProjection(10).Parts()[0].ZoneMap(0, 3); ok {
		t.Error("the rewritten file holds the dropped column 3")
	}

	// A rewrite that keeps no row writes no file.
	none, err := s.BuildRewrite(10, cols, hashesOf(infos), func(*colpart.Row, []bool) (bool, error) { return false, nil }, nil)
	if err != nil || len(none) != 0 {
		t.Fatalf("a rewrite that keeps no row gives %d files and %v", len(none), err)
	}
}

func cloneValues(vs []colpart.Value) []colpart.Value {
	out := slices.Clone(vs)
	for i := range out {
		out[i].String = bytes.Clone(out[i].String)
	}
	return out
}

// TestReadEvolvesTheSchema reads a file with the columns of a later schema: a
// column added after the file gets a Vec of KindInvalid, a dropped column is
// not read, and a DECIMAL column whose precision grew reads the same values
// at the scale of its chunk.
func TestReadEvolvesTheSchema(t *testing.T) {
	rows := genRows(rand.New(rand.NewPCG(2, 2)), genOptions{tenants: 1, perTenant: 100})
	var h halts
	s := openStore(t, vfs.NewMem(), nil, h.options())
	seal(t, s, 10, allColumns, rows)
	snap := s.Snapshot()
	defer snap.Close()
	pv := snap.TableProjection(10).Parts()[0]
	rr, err := pv.RowGroup(0)
	if err != nil {
		t.Fatal(err)
	}
	var b colpart.ColBatch
	if err := rr.Read(&b, 0, 100, []ids.ColumnID{5, 42}, colpart.SysAll); err != nil {
		t.Fatal(err)
	}
	if v := vecOf(&b, 42); v == nil || v.Kind != colpart.KindInvalid || v.Len() != 0 {
		t.Errorf("a column added after the file reads as %+v, want a Vec of KindInvalid", v)
	}
	dec := vecOf(&b, 5)
	if dec == nil || dec.Kind != colpart.KindDecimal || dec.Scale != 2 {
		t.Fatalf("the DECIMAL column reads as %+v, want the scale 2", dec)
	}
	for i := range 100 {
		if !sameValue(rows[i].Values[4], valueAt(dec, i), false) {
			t.Fatalf("the DECIMAL value of the row %d is %+v, want %+v", i, valueAt(dec, i), rows[i].Values[4])
		}
	}
	if vecOf(&b, 2) != nil {
		t.Error("a read of the columns 5 and 42 gave the column 2")
	}
	for _, bad := range [][2]int{{-1, 1}, {0, colpart.MaxBatchRows + 1}, {90, 11}} {
		if err := rr.Read(&b, bad[0], bad[1], nil, colpart.SysAll); err == nil {
			t.Errorf("Read of %d rows from %d of a Row Group of 100 rows did not fail", bad[1], bad[0])
		}
	}
	if _, err := pv.RowGroup(1); err == nil {
		t.Error("RowGroup(1) of a file of one Row Group did not fail")
	}
	if c, f := h.counts(); c != 0 || f != 0 {
		t.Errorf("OnCorrupt ran %d times and OnFatalIO %d times", c, f)
	}
}

// TestOpenRemovesTemporaryAndOrphanFiles leaves a temporary file and a file
// that the owner does not name, and checks that Open removes both and keeps
// the files that the owner names.
func TestOpenRemovesTemporaryAndOrphanFiles(t *testing.T) {
	disk := vfs.NewMem()
	var h halts
	s, err := Open(disk, testDir, nil, h.options())
	if err != nil {
		t.Fatal(err)
	}
	live := seal(t, s, 10, allColumns, genRows(rand.New(rand.NewPCG(1, 1)), genOptions{tenants: 1, perTenant: 50}))
	orphan := seal(t, s, 11, allColumns, genRows(rand.New(rand.NewPCG(1, 2)), genOptions{tenants: 1, perTenant: 50}))
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := disk.Create(filepath.Join(testDir, "tmp-7"+tmpSuffix))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("part of a file")); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	s = openStore(t, disk, []LivePart{{TableID: 10, Hash: live[0].Hash}}, h.options())
	names, err := disk.List(testDir)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{fileName(live[0].Hash)}; !slices.Equal(names, want) {
		t.Errorf("after Open the directory holds %v, want %v", names, want)
	}
	if st := s.Stats(); st.Parts != 1 || st.SizeBytes != int64(live[0].SizeBytes) {
		t.Errorf("after Open the Stats are %+v", st)
	}
	snap := s.Snapshot()
	defer snap.Close()
	if got := readTable(t, snap, 10, nil); len(got) != 50 {
		t.Errorf("the live file holds %d rows after Open, want 50", len(got))
	}
	if len(snap.TableProjection(11).Parts()) != 0 {
		t.Error("the table of the orphan file has a file after Open")
	}

	// A file that the owner names and that is gone is corrupted data.
	before, _ := h.counts()
	_, err = Open(disk, testDir, []LivePart{{TableID: 10, Hash: live[0].Hash}, {TableID: 11, Hash: orphan[0].Hash}}, h.options())
	if !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Errorf("Open with a missing file fails with %v, want ErrDataCorrupted", err)
	}
	if after, _ := h.counts(); after != before+1 {
		t.Errorf("Open with a missing file called OnCorrupt %d times, want 1", after-before)
	}
	// A file that holds another table is corrupted data.
	_, err = Open(disk, testDir, []LivePart{{TableID: 12, Hash: live[0].Hash}}, h.options())
	if !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Errorf("Open of a file named for another table fails with %v, want ErrDataCorrupted", err)
	}
	// A name that is no file of a Store is corrupted data.
	if err := disk.Mkdir(filepath.Join(testDir, "stray")); err != nil {
		t.Fatal(err)
	}
	_, err = Open(disk, testDir, nil, h.options())
	if !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Errorf("Open of a directory with a stray name fails with %v, want ErrDataCorrupted", err)
	}
}

// TestACorruptedFileStopsTheRead flips one bit at each byte of a file, and
// cuts it at many lengths. Each change must fail Open or the read of a
// chunk with ErrDataCorrupted and one call of OnCorrupt, and never give
// rows. A flip in the bytes that ChunkBytes names fails the read of a
// chunk, and a flip in any other byte fails Open.
func TestACorruptedFileStopsTheRead(t *testing.T) {
	rows := genRows(rand.New(rand.NewPCG(1, 3)), genOptions{tenants: 2, perTenant: 40, longEvery: 10})
	disk := vfs.NewMem()
	var h halts
	s, err := Open(disk, testDir, nil, h.options())
	if err != nil {
		t.Fatal(err)
	}
	infos := seal(t, s, 10, allColumns, rows)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	name := filepath.Join(testDir, fileName(infos[0].Hash))
	good, err := vfs.ReadFile(disk, name)
	if err != nil {
		t.Fatal(err)
	}
	live := []LivePart{{TableID: 10, Hash: infos[0].Hash}}
	try := func(data []byte) (opened bool, err error) {
		write(t, disk, name, data)
		var h halts
		s, err := Open(disk, testDir, live, h.options())
		if opened = err == nil; opened {
			snap := s.Snapshot()
			err = readAllErr(snap, 10, columnIDs(allColumns))
			snap.Close()
			if cerr := s.Close(); cerr != nil {
				t.Fatal(cerr)
			}
		}
		if c, f := h.counts(); err != nil && (c != 1 || f != 0) {
			t.Fatalf("a corrupted file called OnCorrupt %d times and OnFatalIO %d times, want 1 and 0", c, f)
		}
		return opened, err
	}
	if _, err := try(good); err != nil {
		t.Fatalf("the good file fails: %v", err)
	}
	start, end, err := ChunkBytes(good)
	if err != nil {
		t.Fatal(err)
	}
	if start <= 0 || end <= start || end >= int64(len(good)) {
		t.Fatalf("ChunkBytes of a file of %d bytes gives the chunks from %d to %d", len(good), start, end)
	}
	for i := range good {
		bad := bytes.Clone(good)
		bad[i] ^= 1 << (i % 8)
		opened, err := try(bad)
		if !errors.Is(err, diskerr.ErrDataCorrupted) {
			t.Fatalf("a flip of a bit of the byte %d of %d gives %v, want ErrDataCorrupted", i, len(good), err)
		}
		if inChunk := int64(i) >= start && int64(i) < end; opened != inChunk {
			t.Fatalf("a flip of a bit of the byte %d of %d, with the chunks from %d to %d, opens the file: %t, want %t", i, len(good), start, end, opened, inChunk)
		}
	}
	for cut := 0; cut < len(good); cut += 1 + cut/8 {
		if _, err := try(good[:cut]); !errors.Is(err, diskerr.ErrDataCorrupted) {
			t.Fatalf("the file cut to %d of %d bytes gives %v, want ErrDataCorrupted", cut, len(good), err)
		}
	}
}

// write replaces the file name of disk with data.
func write(t *testing.T, disk vfs.FS, name string, data []byte) {
	t.Helper()
	if err := disk.Remove(name); err != nil {
		t.Fatal(err)
	}
	f, err := disk.Create(name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

// readAllErr reads each row of the table, and returns the first error.
func readAllErr(snap colpart.Snapshot, table uint64, idList []ids.ColumnID) error {
	var b colpart.ColBatch
	for _, pv := range snap.TableProjection(ids.ObjectID(table)).Parts() {
		for rg := range pv.RowGroups() {
			rr, err := pv.RowGroup(rg)
			if err != nil {
				return err
			}
			if err := rr.Read(&b, 0, min(rr.Rows(), colpart.MaxBatchRows), idList, colpart.SysAll); err != nil {
				return err
			}
		}
	}
	return nil
}

// TestAFailedWriteStopsTheStore fails each kind of write of a build, and
// checks that the build fails with ErrWriteFailed, calls OnFatalIO once,
// tries no second time, and that later builds fail.
func TestAFailedWriteStopsTheStore(t *testing.T) {
	rows := genRows(rand.New(rand.NewPCG(1, 4)), genOptions{tenants: 1, perTenant: 100})
	boom := errors.New("injected")
	for _, op := range []string{"create", "write", "sync", "rename", "syncdir", "stall"} {
		t.Run(op, func(t *testing.T) {
			calls := 0
			disk := newFaultFS()
			var h halts
			s := openStore(t, disk, nil, h.options())
			disk.fail = func(o, path string) error {
				switch {
				case op == "stall" && o == "sync":
					calls++
					return fmt.Errorf("%w: %w", vfs.ErrStalled, boom)
				case o == op:
					calls++
					return boom
				}
				return nil
			}
			_, err := s.BuildSeal(10, allColumns, rowsOf(rows))
			if !errors.Is(err, diskerr.ErrWriteFailed) || !errors.Is(err, boom) {
				t.Fatalf("a build with a failed %s fails with %v, want ErrWriteFailed", op, err)
			}
			if c, f := h.counts(); c != 0 || f != 1 || calls != 1 {
				t.Fatalf("a failed %s called OnCorrupt %d times and OnFatalIO %d times, and ran %d times; want 0, 1, and 1", op, c, f, calls)
			}
			disk.fail = nil
			if _, err := s.BuildSeal(10, allColumns, rowsOf(rows)); !errors.Is(err, boom) {
				t.Fatalf("a build after a failed %s gives %v, want the first error", op, err)
			}
		})
	}
	t.Run("remove", func(t *testing.T) {
		disk := newFaultFS()
		var h halts
		s := openStore(t, disk, nil, h.options())
		old := seal(t, s, 10, allColumns, rows)
		disk.fail = func(o, _ string) error {
			if o == "remove" {
				return boom
			}
			return nil
		}
		if err := s.Install(10, nil, hashesOf(old)); !errors.Is(err, diskerr.ErrWriteFailed) {
			t.Fatalf("a retire with a failed removal gives %v, want ErrWriteFailed", err)
		}
		if _, f := h.counts(); f != 1 {
			t.Fatalf("a failed removal called OnFatalIO %d times, want 1", f)
		}
	})
}

// TestABadBuildLeavesNoFile gives rows out of order and an error of the
// source, and checks that the build fails without a file, and that the
// Store stays usable.
func TestABadBuildLeavesNoFile(t *testing.T) {
	rows := genRows(rand.New(rand.NewPCG(1, 5)), genOptions{tenants: 2, perTenant: 9000})
	disk := vfs.NewMem()
	var h halts
	opts := h.options()
	opts.TargetFileBytes = 1 << 10
	s := openStore(t, disk, nil, opts)
	swapped := slices.Clone(rows)
	swapped[len(swapped)-1], swapped[len(swapped)-2] = swapped[len(swapped)-2], swapped[len(swapped)-1]
	if _, err := s.BuildSeal(10, allColumns, rowsOf(swapped)); !errors.Is(err, errWriterUse) {
		t.Fatalf("a build of rows out of order gives %v", err)
	}
	boom := errors.New("source failed")
	n := 0
	if _, err := s.BuildSeal(10, allColumns, func(r *colpart.Row) (bool, error) {
		if n == 12000 {
			return false, boom
		}
		*r = rows[n]
		n++
		return true, nil
	}); !errors.Is(err, boom) {
		t.Fatalf("a build whose source fails gives %v", err)
	}
	if _, err := s.BuildSeal(10, []colpart.Column{{ID: 2, Kind: colpart.KindInt64}, {ID: 1, Kind: colpart.KindBool}}, rowsOf(nil)); !errors.Is(err, errWriterUse) {
		t.Fatalf("a build with columns out of order gives %v", err)
	}
	if names, _ := disk.List(testDir); len(names) != 0 {
		t.Fatalf("failed builds left %v", names)
	}
	if st := s.Stats(); st != (Stats{}) {
		t.Fatalf("failed builds left the Stats %+v", st)
	}
	if c, f := h.counts(); c != 0 || f != 0 {
		t.Errorf("OnCorrupt ran %d times and OnFatalIO %d times", c, f)
	}
	seal(t, s, 10, allColumns, rows)
}

// TestInstallAndDiscardCheckTheirFiles checks that Install takes only files
// of a build of the table, that Discard removes a file that nothing else
// pins, and that a build of the same bytes as a live file shares it.
func TestInstallAndDiscardCheckTheirFiles(t *testing.T) {
	rows := genRows(rand.New(rand.NewPCG(1, 6)), genOptions{tenants: 1, perTenant: 100})
	disk := vfs.NewMem()
	var h halts
	s := openStore(t, disk, nil, h.options())
	infos, err := s.BuildSeal(10, allColumns, rowsOf(rows))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Install(11, hashesOf(infos), nil); err == nil {
		t.Error("Install took a file of the table 10 into the table 11")
	}
	if err := s.Install(10, nil, hashesOf(infos)); err == nil {
		t.Error("Install retired a file that the table does not hold")
	}
	if err := s.Install(10, hashesOf(infos), nil); err != nil {
		t.Fatal(err)
	}
	if err := s.Install(10, hashesOf(infos), nil); err == nil {
		t.Error("Install took a live file a second time")
	}
	again, err := s.BuildSeal(10, allColumns, rowsOf(rows))
	if err != nil || again[0].Hash != infos[0].Hash {
		t.Fatalf("a second build of the same rows gives %x and %v", hashesOf(again), err)
	}
	if err := s.Discard(hashesOf(again)); err != nil {
		t.Fatal(err)
	}
	if _, err := disk.Stat(filepath.Join(testDir, fileName(infos[0].Hash))); err != nil {
		t.Fatalf("Discard of a build that shares a live file removed it: %v", err)
	}
	if err := s.Discard(hashesOf(again)); err == nil {
		t.Error("a second Discard of the same build did not fail")
	}
	other, err := s.BuildSeal(12, allColumns, rowsOf(rows))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Discard(hashesOf(other)); err != nil {
		t.Fatal(err)
	}
	if names, _ := disk.List(testDir); len(names) != 1 {
		t.Errorf("after Discard the directory holds %v", names)
	}
	if strings.Contains(fmt.Sprint(s.Stats()), "-") {
		t.Errorf("the Stats went below 0: %+v", s.Stats())
	}
}

func TestLargestLivePartBytesTracksOpenAndInstall(t *testing.T) {
	smallRows := genRows(rand.New(rand.NewPCG(9, 1)), genOptions{tenants: 1, perTenant: 50})
	bigRows := genRows(rand.New(rand.NewPCG(9, 2)), genOptions{tenants: 1, perTenant: 500})
	disk := vfs.NewMem()
	var h halts
	s := openStore(t, disk, nil, h.options())
	if got := s.Stats().LargestLivePartBytes; got != 0 {
		t.Fatalf("empty LargestLivePartBytes = %d, want 0", got)
	}
	small, err := s.BuildSeal(10, allColumns, rowsOf(smallRows))
	if err != nil {
		t.Fatal(err)
	}
	big, err := s.BuildSeal(11, allColumns, rowsOf(bigRows))
	if err != nil {
		t.Fatal(err)
	}
	if big[0].SizeBytes <= small[0].SizeBytes {
		t.Fatalf("expected big (%d) > small (%d)", big[0].SizeBytes, small[0].SizeBytes)
	}
	// Uninstalled builds do not affect LargestLivePartBytes.
	if got := s.Stats().LargestLivePartBytes; got != 0 {
		t.Fatalf("before Install LargestLivePartBytes = %d, want 0", got)
	}
	if err := s.Install(10, hashesOf(small), nil); err != nil {
		t.Fatal(err)
	}
	if got := s.Stats().LargestLivePartBytes; got != int64(small[0].SizeBytes) {
		t.Fatalf("after small Install = %d, want %d", got, small[0].SizeBytes)
	}
	if err := s.Install(11, hashesOf(big), nil); err != nil {
		t.Fatal(err)
	}
	if got := s.Stats().LargestLivePartBytes; got != int64(big[0].SizeBytes) {
		t.Fatalf("after big Install = %d, want %d", got, big[0].SizeBytes)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	// Reopen preserves LargestLivePartBytes from live parts.
	live := []LivePart{{TableID: 10, Hash: small[0].Hash}, {TableID: 11, Hash: big[0].Hash}}
	s2 := openStore(t, disk, live, h.options())
	if got := s2.Stats().LargestLivePartBytes; got != int64(big[0].SizeBytes) {
		t.Fatalf("after reopen LargestLivePartBytes = %d, want %d", got, big[0].SizeBytes)
	}
	// Retiring the largest live part drops LargestLivePartBytes back to small.
	if err := s2.Install(11, nil, hashesOf(big)); err != nil {
		t.Fatal(err)
	}
	if got := s2.Stats().LargestLivePartBytes; got != int64(small[0].SizeBytes) {
		t.Fatalf("after retiring big = %d, want %d", got, small[0].SizeBytes)
	}
}

// TestARewriteGivesBytesOfItsOwn changes the bytes of each row that a

// rewrite gives to keep, and checks that each later row still has its own
// value, and that a Snapshot that read the file before reads the same rows
// after. The STRING values come from a dictionary, so rows share the bytes

// of a chunk, and the Snapshot puts the chunks in the cache that the rewrite
// reads.
func TestARewriteGivesBytesOfItsOwn(t *testing.T) {
	rows := genRows(rand.New(rand.NewPCG(9, 9)), genOptions{tenants: 2, perTenant: 500, distinct: 3})
	var h halts
	s := openStore(t, vfs.NewMem(), nil, h.options())
	old := seal(t, s, 10, allColumns, rows)
	pinned := s.Snapshot()
	defer pinned.Close()
	checkRows(t, rows, readTable(t, pinned, 10, columnIDs(allColumns)))

	i := 0
	_, err := s.BuildRewrite(10, allColumns, hashesOf(old), func(r *colpart.Row, present []bool) (bool, error) {
		src := rows[i]
		i++
		if !bytes.Equal(r.EncTenant, src.EncTenant) || !bytes.Equal(r.PK, src.PK) {
			return false, fmt.Errorf("the row %d has the tenant %q and the key %q, want %q and %q", i-1, r.EncTenant, r.PK, src.EncTenant, src.PK)
		}
		for j := range r.Values {
			if present[j] && !sameValue(src.Values[j], r.Values[j], false) {
				return false, fmt.Errorf("the column %d of the row %d is %+v, want %+v", allColumns[j].ID, i-1, r.Values[j], src.Values[j])
			}
			if !present[j] {
				r.Values[j] = src.Values[j]
			}
			if v := r.Values[j].String; present[j] && len(v) > 0 {
				v[0] ^= 0xff
			}
		}
		for _, b := range [][]byte{r.EncTenant, r.PK} {
			if len(b) > 0 {
				b[0] ^= 0xff
			}
		}
		return false, nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	checkRows(t, rows, readTable(t, pinned, 10, columnIDs(allColumns)))
}

// TestARewriteDropsADecimalOfAnotherScale rewrites a DECIMAL column of the

// scale 2 at the scale 4, and checks that keep gets no value of the file for
// it, since the same digits are another number at another scale.
func TestARewriteDropsADecimalOfAnotherScale(t *testing.T) {
	rows := genRows(rand.New(rand.NewPCG(9, 10)), genOptions{tenants: 1, perTenant: 50})
	var h halts
	s := openStore(t, vfs.NewMem(), nil, h.options())
	old := seal(t, s, 10, allColumns, rows)
	cols := []colpart.Column{{ID: 5, Kind: colpart.KindDecimal, Scale: 4}}
	_, err := s.BuildRewrite(10, cols, hashesOf(old), func(r *colpart.Row, present []bool) (bool, error) {
		if present[0] {
			return false, fmt.Errorf("the DECIMAL value %+v of the scale 2 is present at the scale 4", r.Values[0])
		}
		return false, nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	cols[0].Scale = 2
	_, err = s.BuildRewrite(10, cols, hashesOf(old), func(r *colpart.Row, present []bool) (bool, error) {
		if !present[0] {
			return false, errors.New("a DECIMAL value of the same scale is not present")
		}
		return false, nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
}

// chunkOf returns the position and the size of the chunk of the column col

// in the Row Group rg of the file hash of s.
func chunkOf(t *testing.T, s *Store, hash [32]byte, rg int, col uint64) chunkRef {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.parts[hash]
	ci, ok := p.column(col)
	if !ok {
		t.Fatalf("the file has no column %d", col)
	}
	return p.rgs[rg].chunks[sysChunks+ci]
}

// corruptChunk flips a bit in the middle of the chunk ref of the file name.
func corruptChunk(t *testing.T, disk vfs.FS, name string, ref chunkRef) {
	t.Helper()
	data, err := vfs.ReadFile(disk, name)
	if err != nil {
		t.Fatal(err)
	}
	data[ref.off+uint64(ref.size)/2] ^= 1
	write(t, disk, name, data)
}

// TestARewriteReadsOnlyItsColumns damages the chunk of a column that a

// rewrite drops, and checks that the rewrite does not read it.
func TestARewriteReadsOnlyItsColumns(t *testing.T) {
	rows := genRows(rand.New(rand.NewPCG(9, 11)), genOptions{tenants: 1, perTenant: 50})
	disk := vfs.NewMem()
	var h halts
	s, err := Open(disk, testDir, nil, h.options())
	if err != nil {
		t.Fatal(err)
	}
	old := seal(t, s, 10, allColumns, rows)
	ref := chunkOf(t, s, old[0].Hash, 0, 3)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	corruptChunk(t, disk, filepath.Join(testDir, fileName(old[0].Hash)), ref)
	s = openStore(t, disk, []LivePart{{TableID: 10, Hash: old[0].Hash}}, h.options())
	cols := []colpart.Column{allColumns[0], allColumns[1], allColumns[3]}
	n := 0
	if _, err := s.BuildRewrite(10, cols, hashesOf(old), func(*colpart.Row, []bool) (bool, error) { n++; return false, nil }, nil); err != nil {
		t.Fatalf("a rewrite without the damaged column fails: %v", err)
	}
	if c, f := h.counts(); n != len(rows) || c != 0 || f != 0 {
		t.Errorf("the rewrite gave %d rows of %d, and called OnCorrupt %d times and OnFatalIO %d times", n, len(rows), c, f)
	}
	if _, err := s.BuildRewrite(10, allColumns, hashesOf(old), func(*colpart.Row, []bool) (bool, error) { return false, nil }, nil); !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Errorf("a rewrite with the damaged column gives %v, want ErrDataCorrupted", err)
	}
}

// TestDiscardEndsOnlyAPinOfABuild calls Discard on files that no build
// pins: a file that a Snapshot pins after Install retired it, a live file,

// and an unknown file. Each Discard must fail and leave the files and the

// Snapshot as they were.
func TestDiscardEndsOnlyAPinOfABuild(t *testing.T) {
	rows := genRows(rand.New(rand.NewPCG(9, 12)), genOptions{tenants: 1, perTenant: 50})
	disk := vfs.NewMem()
	var h halts
	s := openStore(t, disk, nil, h.options())
	retired := seal(t, s, 10, allColumns, rows)
	snap := s.Snapshot()
	live := seal(t, s, 11, allColumns, rows)
	if err := s.Install(10, nil, hashesOf(retired)); err != nil {
		t.Fatal(err)
	}
	for _, hashes := range [][][32]byte{hashesOf(retired), hashesOf(live), {{1}}} {
		if err := s.Discard(hashes); err == nil {
			t.Errorf("Discard of %x, which no build pins, did not fail", hashes[0][:4])
		}
	}
	for _, p := range append(retired, live...) {
		if _, err := disk.Stat(filepath.Join(testDir, fileName(p.Hash))); err != nil {
			t.Fatalf("a Discard that failed removed a file: %v", err)
		}
	}
	checkRows(t, rows, readTable(t, snap, 10, columnIDs(allColumns)))
	snap.Close()
	if _, err := disk.Stat(filepath.Join(testDir, fileName(retired[0].Hash))); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the retired file stays after the Snapshot closed: %v", err)
	}
	if st := s.Stats(); st.Parts != 1 || st.PinnedBytes != 0 || st.SizeBytes != int64(live[0].SizeBytes) {
		t.Errorf("after the Snapshot closed the Stats are %+v", st)
	}
}

// TestManySmallTenantsSplitNearTheTarget builds one row for each of many
// tenants with long tenant parts, so that the directory, which names each
// tenant, is most of a file. Each file must end near the target.
func TestManySmallTenantsSplitNearTheTarget(t *testing.T) {
	const target = 64 << 10
	cols := []colpart.Column{{ID: 1, Kind: colpart.KindUint64}}
	var rows []colpart.Row
	for i := range 2000 {
		tenant := fmt.Appendf(bytes.Repeat([]byte{'t'}, 1000), "%05d", i)
		rows = append(rows, colpart.Row{EncTenant: tenant, RowID: 1, PK: []byte{1}, KVBytes: 10, Values: []colpart.Value{{Uint64: uint64(i)}}})
	}
	var h halts
	opts := h.options()
	opts.TargetFileBytes = target
	s := openStore(t, vfs.NewMem(), nil, opts)
	infos := seal(t, s, 10, cols, rows)
	if len(infos) < 20 {
		t.Fatalf("the build wrote %d files, want at least 20", len(infos))
	}
	for i, p := range infos {
		if p.SizeBytes > target+4<<10 || (i < len(infos)-1 && p.SizeBytes < target) {
			t.Errorf("the file %d of %d has %d bytes, want %d to %d", i, len(infos), p.SizeBytes, target, target+4<<10)
		}
	}
	snap := s.Snapshot()
	defer snap.Close()
	checkRows(t, rows, readTable(t, snap, 10, []ids.ColumnID{1}))
}

// closeFailFS is a vfs.FS whose files that Open opened fail to close while
// fail is true.
type closeFailFS struct {
	vfstest.HookFS
	fail bool
}

func newCloseFailFS() *closeFailFS {
	c := &closeFailFS{}
	c.HookFS = vfstest.HookFS{Base: vfs.NewMem(), OnOpen: func(base vfs.FS, name string) (vfs.File, error) {
		f, err := base.Open(name)
		if err != nil {
			return nil, err
		}
		return &vfstest.HookFile{Base: f, OnClose: func(base vfs.File) error {
			err := base.Close()
			if c.fail {
				return fmt.Errorf("the test fails the close: %w", syscall.EIO)
			}
			return err
		}}, nil
	}}
	return c
}

// TestAFailedCloseForAnotherStoreReachesOnCorrupt puts two Stores on a pool
// of one open file. A read of the second Store closes the file of the
// first, and that close fails. The read of the second Store succeeds, and
// the first Store reports the error to OnCorrupt.
func TestAFailedCloseForAnotherStoreReachesOnCorrupt(t *testing.T) {
	pool := filepool.New(1)
	failing := newCloseFailFS()
	var corrupt []error
	a := openStore(t, failing, nil, Options{Files: pool, Cache: NewChunkCache(0), OnCorrupt: func(err error) { corrupt = append(corrupt, err) }})
	b := openStore(t, vfs.NewMem(), nil, Options{Files: pool, Cache: NewChunkCache(0)})
	cols := []colpart.Column{{ID: 1, Kind: colpart.KindInt64}}
	rows := []colpart.Row{{RowID: 1, PK: []byte("pk"), Values: []colpart.Value{{Int64: 7}}}}
	seal(t, a, 1, cols, rows)
	seal(t, b, 1, cols, rows)
	read := func(s *Store) error {
		snap := s.Snapshot()
		defer snap.Close()
		rg, err := snap.TableProjection(1).Parts()[0].RowGroup(0)
		if err != nil {
			return err
		}
		var batch colpart.ColBatch
		return rg.Read(&batch, 0, 1, []ids.ColumnID{1}, colpart.SysAll)
	}
	if err := read(a); err != nil {
		t.Fatal(err)
	}
	failing.fail = true
	if err := read(b); err != nil {
		t.Fatalf("a read of the second Store: %v", err)
	}
	failing.fail = false
	if len(corrupt) != 1 || !errors.Is(corrupt[0], diskerr.ErrDataCorrupted) || !errors.Is(corrupt[0], syscall.EIO) {
		t.Fatalf("OnCorrupt of the first Store = %v, want one call with the error of the close", corrupt)
	}
}

func TestBuildRewriteJoinsReleaseErrorOntoPrimaryError(t *testing.T) {
	errKeep := errors.New("keep failed")
	errRemove := errors.New("remove failed")
	failRemove := false
	fsys := &vfstest.HookFS{
		Base: vfs.NewMem(),
		OnRemove: func(base vfs.FS, name string) error {
			if failRemove {
				return errRemove
			}
			return base.Remove(name)
		},
	}
	var h halts
	s := openStore(t, fsys, nil, h.options())
	cols := []colpart.Column{{ID: 1, Kind: colpart.KindInt64}}
	rows := []colpart.Row{{RowID: 1, PK: []byte("pk"), Values: []colpart.Value{{Int64: 7}}}}
	old := seal(t, s, 10, cols, rows)

	_, err := s.BuildRewrite(10, cols, hashesOf(old), func(*colpart.Row, []bool) (bool, error) {
		if ierr := s.Install(10, nil, hashesOf(old)); ierr != nil {
			return false, ierr
		}
		failRemove = true
		return false, errKeep
	}, nil)
	if !errors.Is(err, errKeep) || !errors.Is(err, errRemove) || !errors.Is(err, diskerr.ErrWriteFailed) {
		t.Fatalf("BuildRewrite = %v, want both %v and %v (%v)", err, errKeep, errRemove, diskerr.ErrWriteFailed)
	}
	if len(h.fatal) != 1 || !errors.Is(h.fatal[0], errRemove) {
		t.Fatalf("OnFatalIO = %v, want one call with %v", h.fatal, errRemove)
	}
}

func TestBuildRewriteAbortsOutputWhenReleaseFails(t *testing.T) {
	errRemove := errors.New("remove old part failed")
	failPath := ""
	fsys := &vfstest.HookFS{
		Base: vfs.NewMem(),
		OnRemove: func(base vfs.FS, name string) error {
			if failPath != "" && name == failPath {
				return errRemove
			}
			return base.Remove(name)
		},
	}
	var h halts
	opts := h.options()
	// A 1-byte target commits the rewritten tenant "a" part before extra adds
	// tenant "b", so both a finalized .cpart file and a .cpart.tmp file exist
	// when releasing the retired old source fails.
	opts.TargetFileBytes = 1
	s := openStore(t, fsys, nil, opts)
	cols := []colpart.Column{{ID: 1, Kind: colpart.KindInt64}}
	rows := []colpart.Row{{EncTenant: []byte("a"), RowID: 1, PK: []byte("pk-a"), Values: []colpart.Value{{Int64: 7}}}}
	old := seal(t, s, 10, cols, rows)
	oldPath := filepath.Join(testDir, fileName(old[0].Hash))
	extraRows := []colpart.Row{{EncTenant: []byte("b"), RowID: 2, PK: []byte("pk-b"), Values: []colpart.Value{{Int64: 9}}}}

	infos, err := s.BuildRewrite(10, cols, hashesOf(old), func(r *colpart.Row, _ []bool) (bool, error) {
		if ierr := s.Install(10, nil, hashesOf(old)); ierr != nil {
			return false, ierr
		}
		failPath = oldPath
		// Change the row value so the new part has a different hash than old.
		r.Values[0].Int64++
		return true, nil
	}, rowsOf(extraRows))
	if infos != nil {
		t.Fatalf("BuildRewrite returned %d infos on release error, want nil", len(infos))
	}
	if !errors.Is(err, errRemove) || !errors.Is(err, diskerr.ErrWriteFailed) {
		t.Fatalf("BuildRewrite err = %v, want %v (%v)", err, errRemove, diskerr.ErrWriteFailed)
	}
	if st := s.Stats(); st.PinnedBytes != 0 {
		t.Fatalf("Stats.PinnedBytes = %d, want 0", st.PinnedBytes)
	}
	names, lerr := fsys.List(testDir)
	if lerr != nil {
		t.Fatalf("List: %v", lerr)
	}
	if want := []string{fileName(old[0].Hash)}; !slices.Equal(names, want) {
		t.Fatalf("directory entries = %v, want only %v", names, want)
	}
	if len(h.fatal) != 1 || !errors.Is(h.fatal[0], errRemove) {
		t.Fatalf("OnFatalIO = %v, want one call with %v", h.fatal, errRemove)
	}
}

func TestSnapshotCloseFatalRemoveBreaksStore(t *testing.T) {
	errRemove := errors.New("remove retired part failed")
	failRemove := false
	fsys := &vfstest.HookFS{
		Base: vfs.NewMem(),
		OnRemove: func(base vfs.FS, name string) error {
			if failRemove {
				return errRemove
			}
			return base.Remove(name)
		},
	}
	var h halts
	s := openStore(t, fsys, nil, h.options())
	cols := []colpart.Column{{ID: 1, Kind: colpart.KindInt64}}
	rows := []colpart.Row{{RowID: 1, PK: []byte("pk"), Values: []colpart.Value{{Int64: 7}}}}
	old := seal(t, s, 10, cols, rows)

	snap := s.Snapshot()
	if err := s.Install(10, nil, hashesOf(old)); err != nil {
		t.Fatalf("Install: %v", err)
	}
	failRemove = true
	snap.Close()
	if len(h.fatal) != 1 || !errors.Is(h.fatal[0], errRemove) || !errors.Is(h.fatal[0], diskerr.ErrWriteFailed) {
		t.Fatalf("OnFatalIO = %v, want one call with %v (%v)", h.fatal, errRemove, diskerr.ErrWriteFailed)
	}
	if st := s.Stats(); st.PinnedBytes != 0 {
		t.Fatalf("Stats.PinnedBytes = %d, want 0", st.PinnedBytes)
	}
	snap.Close()
	if len(h.fatal) != 1 {
		t.Fatalf("second Close called OnFatalIO %d times, want 1", len(h.fatal))
	}
	if _, err := s.BuildSeal(10, cols, rowsOf(nil)); !errors.Is(err, errRemove) || !errors.Is(err, diskerr.ErrWriteFailed) {
		t.Fatalf("BuildSeal after fatal unpin = %v, want %v (%v)", err, errRemove, diskerr.ErrWriteFailed)
	}
	if _, err := s.BuildRewrite(10, cols, nil, nil, nil); !errors.Is(err, errRemove) || !errors.Is(err, diskerr.ErrWriteFailed) {
		t.Fatalf("BuildRewrite after fatal unpin = %v, want %v (%v)", err, errRemove, diskerr.ErrWriteFailed)
	}
}

func TestSnapshotDoesNotAcquireStoreMu(t *testing.T) {
	rows := genRows(rand.New(rand.NewPCG(11, 1)), genOptions{tenants: 1, perTenant: 25})
	var h halts
	s := openStore(t, vfs.NewMem(), nil, h.options())
	infos := seal(t, s, 10, allColumns, rows)

	s.mu.Lock()
	snap := s.Snapshot()
	parts := snap.TableProjection(10).Parts()
	if len(parts) != 1 || parts[0].Hash() != infos[0].Hash {
		s.mu.Unlock()
		snap.Close()
		t.Fatalf("Snapshot under Store.mu returned %d parts, want hash %x", len(parts), infos[0].Hash)
	}
	// Closing a snapshot whose fileSet is still current also skips Store.mu.
	snap.Close()
	s.mu.Unlock()
	// A second Close keeps the reference that the Store holds. It runs without
	// Store.mu, so a lost reference fails here and does not block.
	snap.Close()
	if got := s.current.Load().refs.Load(); got != 1 {
		t.Fatalf("refs of the current fileSet after a second Close = %d, want 1", got)
	}
	s.Snapshot().Close()
	if c, f := h.counts(); c != 0 || f != 0 {
		t.Errorf("OnCorrupt ran %d times and OnFatalIO %d times", c, f)
	}
}

func TestSnapshotAfterCloseReturnsEmpty(t *testing.T) {
	rows := genRows(rand.New(rand.NewPCG(11, 2)), genOptions{tenants: 1, perTenant: 25})
	disk := vfs.NewMem()
	var h halts
	s, err := Open(disk, testDir, nil, h.options())
	if err != nil {
		t.Fatal(err)
	}
	infos := seal(t, s, 10, allColumns, rows)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	snap := s.Snapshot()
	if parts := snap.TableProjection(10).Parts(); len(parts) != 0 {
		s.mu.Unlock()
		snap.Close()
		t.Fatalf("Snapshot after Close returned %d parts, want 0", len(parts))
	}
	snap.Close()
	s.mu.Unlock()
	if _, err := disk.Stat(filepath.Join(testDir, fileName(infos[0].Hash))); err != nil {
		t.Fatalf("file removed after Close: %v", err)
	}
	if c, f := h.counts(); c != 0 || f != 0 {
		t.Errorf("OnCorrupt ran %d times and OnFatalIO %d times", c, f)
	}
}

func TestFileSetAcquireRejectsZero(t *testing.T) {
	var h halts
	s := openStore(t, vfs.NewMem(), nil, h.options())
	fsZero := &fileSet{s: s}
	if fsZero.acquire() {
		t.Fatal("acquire succeeded on a fileSet with reference count 0")
	}
	if got := fsZero.refs.Load(); got != 0 {
		t.Fatalf("refs after rejected acquire = %d, want 0", got)
	}
}

func projHashes(proj colpart.TableProjection) [][sha256.Size]byte {
	parts := proj.Parts()
	out := make([][sha256.Size]byte, len(parts))
	for i, p := range parts {
		out[i] = p.Hash()
	}
	return out
}

func TestFileSetOutOfOrderRelease(t *testing.T) {
	r := rand.New(rand.NewPCG(11, 3))
	rowsA := genRows(r, genOptions{tenants: 1, perTenant: 30})
	for i := range rowsA {
		rowsA[i].EncTenant = []byte("tenant-a")
	}
	rowsB := genRows(r, genOptions{tenants: 1, perTenant: 30})
	for i := range rowsB {
		rowsB[i].EncTenant = []byte("tenant-b")
	}
	disk := vfs.NewMem()
	var h halts
	s := openStore(t, disk, nil, h.options())
	infoA := seal(t, s, 10, allColumns, rowsA)
	infoB := seal(t, s, 10, allColumns, rowsB)
	pathA := filepath.Join(testDir, fileName(infoA[0].Hash))
	pathB := filepath.Join(testDir, fileName(infoB[0].Hash))

	// s1 pins {A, B}.
	s1 := s.Snapshot()
	// Compact B -> C so Store publishes {A, C} and drops its ref on {A, B}.
	infoC, err := s.BuildRewrite(10, allColumns, hashesOf(infoB), func(row *colpart.Row, _ []bool) (bool, error) {
		row.Values[1] = colpart.Value{Int64: 999}
		return true, nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Install(10, hashesOf(infoC), hashesOf(infoB)); err != nil {
		t.Fatal(err)
	}
	pathC := filepath.Join(testDir, fileName(infoC[0].Hash))

	s2 := s.Snapshot()
	if got, want := projHashes(s1.TableProjection(10)), [][sha256.Size]byte{infoA[0].Hash, infoB[0].Hash}; !slices.Equal(got, want) {
		t.Fatalf("s1 hashes = %x, want %x", got, want)
	}
	if got, want := projHashes(s2.TableProjection(10)), [][sha256.Size]byte{infoA[0].Hash, infoC[0].Hash}; !slices.Equal(got, want) {
		t.Fatalf("s2 hashes = %x, want %x", got, want)
	}

	// Close s2 before s1: B stays on disk until s1 closes, and A and C stay alive.
	s2.Close()
	for name, p := range map[string]string{"A": pathA, "B": pathB, "C": pathC} {
		if _, err := disk.Stat(p); err != nil {
			t.Fatalf("file %s missing before s1 closed: %v", name, err)
		}
	}
	if st := s.Stats(); st.Parts != 2 || st.PinnedBytes != int64(infoB[0].SizeBytes) {
		t.Fatalf("Stats before s1.Close = %+v, want 2 parts and B pinned (%d)", st, infoB[0].SizeBytes)
	}
	wantAB := append(slices.Clone(rowsA), rowsB...)
	checkRows(t, wantAB, readTable(t, s1, 10, columnIDs(allColumns)))

	// Closing s1 drops {A, B} to zero: B is unlinked, A and C remain.
	s1.Close()
	if _, err := disk.Stat(pathB); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("file B still exists after s1 closed: %v", err)
	}
	for name, p := range map[string]string{"A": pathA, "C": pathC} {
		if _, err := disk.Stat(p); err != nil {
			t.Fatalf("file %s missing after s1 closed: %v", name, err)
		}
	}
	if st := s.Stats(); st.Parts != 2 || st.PinnedBytes != 0 {
		t.Fatalf("Stats after s1.Close = %+v, want 2 parts and 0 pinned", st)
	}

	// Retire A while s3 holds {A, C} and s4 holds {C}; close s4 before s3.
	s3 := s.Snapshot()
	if err := s.Install(10, nil, hashesOf(infoA)); err != nil {
		t.Fatal(err)
	}
	s4 := s.Snapshot()
	s4.Close()
	if _, err := disk.Stat(pathA); err != nil {
		t.Fatalf("file A missing before s3 closed: %v", err)
	}
	s3.Close()
	if _, err := disk.Stat(pathA); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("file A still exists after s3 closed: %v", err)
	}
	if _, err := disk.Stat(pathC); err != nil {
		t.Fatalf("file C missing after s3 closed: %v", err)
	}
	if c, f := h.counts(); c != 0 || f != 0 {
		t.Errorf("OnCorrupt ran %d times and OnFatalIO %d times", c, f)
	}
}

func TestSnapshotConcurrentStress(t *testing.T) {
	disk := vfs.NewMem()
	var h halts
	s, err := Open(disk, testDir, nil, h.options())
	if err != nil {
		t.Fatal(err)
	}
	makeTenantRows := func(seed uint64, tenant string) []colpart.Row {
		rows := genRows(rand.New(rand.NewPCG(seed, 42)), genOptions{tenants: 1, perTenant: 20})
		for i := range rows {
			rows[i].EncTenant = []byte(tenant)
		}
		return rows
	}

	live := make([]PartInfo, 0, 4)
	nextTenant := 0
	for range 2 {
		infos := seal(t, s, 10, allColumns, makeTenantRows(uint64(nextTenant+1), fmt.Sprintf("tenant-%05d", nextTenant)))
		nextTenant++
		live = append(live, infos...)
	}

	const readers = 4
	var stop1 atomic.Bool
	phase1 := testworkers.Start(readers+1, func(id int) error {
		if id < readers {
			var held colpart.Snapshot
			defer func() {
				if held != nil {
					held.Close()
				}
			}()
			iter := 0
			for !stop1.Load() || iter < 8 {
				snap := s.Snapshot()
				if err := readAllErr(snap, 10, columnIDs(allColumns)); err != nil {
					snap.Close()
					return err
				}
				if iter%3 == 0 {
					if held != nil {
						// Close the newer snapshot before the older held one.
						snap.Close()
						snap.Close()
						held.Close()
						held = nil
					} else {
						held = snap
					}
				} else {
					snap.Close()
				}
				iter++
			}
			return nil
		}
		defer stop1.Store(true)
		for round := range 16 {
			switch round % 4 {
			case 0:
				// Seal a new file.
				infos, err := s.BuildSeal(10, allColumns, rowsOf(makeTenantRows(uint64(nextTenant+1), fmt.Sprintf("tenant-%05d", nextTenant))))
				if err != nil {
					return err
				}
				nextTenant++
				if err := s.Install(10, hashesOf(infos), nil); err != nil {
					return err
				}
				live = append(live, infos...)
			case 1:
				// Compact/rewrite the oldest live file into a new hash.
				if len(live) == 0 {
					continue
				}
				target := live[0]
				tag := int64(round + 1000)
				infos, err := s.BuildRewrite(10, allColumns, hashesOf([]PartInfo{target}), func(row *colpart.Row, _ []bool) (bool, error) {
					row.Values[1] = colpart.Value{Int64: tag}
					return true, nil
				}, nil)
				if err != nil {
					return err
				}
				if err := s.Install(10, hashesOf(infos), hashesOf([]PartInfo{target})); err != nil {
					return err
				}
				live = append(slices.Delete(live, 0, 1), infos...)
			case 2:
				// Drop/retire one live file.
				if len(live) == 0 {
					continue
				}
				target := live[0]
				if err := s.Install(10, nil, hashesOf([]PartInfo{target})); err != nil {
					return err
				}
				live = slices.Delete(live, 0, 1)
			case 3:
				// Build and discard without installing.
				infos, err := s.BuildSeal(10, allColumns, rowsOf(makeTenantRows(uint64(nextTenant+1), fmt.Sprintf("tenant-%05d", nextTenant))))
				if err != nil {
					return err
				}
				nextTenant++
				if err := s.Discard(hashesOf(infos)); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err := phase1.Wait(); err != nil {
		t.Fatal(err)
	}

	// After Phase 1 snapshots close, disk must match live with zero pinned bytes.
	wantNames := make([]string, len(live))
	for i, p := range live {
		wantNames[i] = fileName(p.Hash)
	}
	slices.Sort(wantNames)
	gotNames, err := disk.List(testDir)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(gotNames, wantNames) {
		t.Fatalf("after Phase 1 disk holds %v, want %v", gotNames, wantNames)
	}
	if st := s.Stats(); st.Parts != len(live) || st.PinnedBytes != 0 {
		t.Fatalf("Stats after Phase 1 = %+v, want %d parts and 0 pinned", st, len(live))
	}

	// Ensure at least two files exist so Phase 2 retires one while closing Store.
	for len(live) < 2 {
		infos := seal(t, s, 10, allColumns, makeTenantRows(uint64(nextTenant+1), fmt.Sprintf("tenant-%05d", nextTenant)))
		nextTenant++
		live = append(live, infos...)
	}
	retireOne := live[0]
	keepLive := live[1:]

	// Phase 2: open/hold/close snapshots concurrently with Install retire and Close.
	var stop2 atomic.Bool
	phase2 := testworkers.Start(readers+1, func(id int) error {
		if id < readers {
			var held colpart.Snapshot
			defer func() {
				if held != nil {
					held.Close()
				}
			}()
			for !stop2.Load() {
				snap := s.Snapshot()
				_ = snap.TableProjection(10).Parts()
				if held != nil {
					held.Close()
				}
				held = snap
			}
			return nil
		}
		defer stop2.Store(true)
		if err := s.Install(10, nil, hashesOf([]PartInfo{retireOne})); err != nil {
			return err
		}
		return s.Close()
	})
	if err := phase2.Wait(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	for _, p := range keepLive {
		if _, err := disk.Stat(filepath.Join(testDir, fileName(p.Hash))); err != nil {
			t.Fatalf("live file %s missing after Close: %v", fileName(p.Hash), err)
		}
	}
	snap := s.Snapshot()
	if got := len(snap.TableProjection(10).Parts()); got != 0 {
		snap.Close()
		t.Fatalf("Snapshot after Close returned %d parts, want 0", got)
	}
	snap.Close()
	if c, f := h.counts(); c != 0 || f != 0 {
		t.Errorf("OnCorrupt ran %d times and OnFatalIO %d times", c, f)
	}
}

// zoneRange returns the Min and the Max of z, or none when it has none.
func zoneRange(z colpart.ZoneMap) colpart.ZoneRange {
	r, _ := z.MinMax.Get()
	return r
}
