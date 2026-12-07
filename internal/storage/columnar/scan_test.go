package columnar

import (
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"path"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

// countingFS counts the opens of the parts and the reads of each file at
// each offset.
type countingFS struct {
	vfs.FS
	opened []string
	reads  map[string]map[int64]int
}

func newCountingFS() *countingFS {
	return &countingFS{FS: vfs.NewMem(), reads: map[string]map[int64]int{}}
}

func (c *countingFS) Open(name string) (vfs.File, error) {
	f, err := c.FS.Open(name)
	if err != nil {
		return nil, err
	}
	base := path.Base(name)
	if strings.HasSuffix(base, ".cpart") {
		c.opened = append(c.opened, base)
	}
	return &countingFile{File: f, fs: c, name: base}, nil
}

// reset forgets the counts.
func (c *countingFS) reset() {
	c.opened = nil
	c.reads = map[string]map[int64]int{}
}

type countingFile struct {
	vfs.File
	fs   *countingFS
	name string
}

func (f *countingFile) ReadAt(b []byte, off int64) (int, error) {
	m := f.fs.reads[f.name]
	if m == nil {
		m = map[int64]int{}
		f.fs.reads[f.name] = m
	}
	m[off]++
	return f.File.ReadAt(b, off)
}

// newCountingEnv returns an env with the small limits on a countingFS, whose
// Pool keeps no chunk in its cache, so that each decode of a chunk reads
// the file.
func newCountingEnv(t *testing.T) (*env, *countingFS) {
	fsys := newCountingFS()
	e := newEnv(t, fsys)
	e.s.lim = smallLimits()
	e.s.pool.cache = newCache(0)
	return e, fsys
}

// errStop stops a scan in the tests.
var errStop = errors.New("stop")

// scanBatches returns the batches of a scan of the table in sn, and fails
// the test on an error other than errStop. stopAfter stops the scan after
// that many rows, or never when it is 0.
func scanBatches(t *testing.T, sn *Snapshot, table uint64, o ScanOptions, stopAfter int) [][]Row {
	t.Helper()
	var out [][]Row
	n := 0
	err := sn.ScanBatches(table, o, func(rows []Row) error {
		if len(rows) == 0 || len(rows) > BatchRows {
			t.Fatalf("a batch has %d rows, want 1 to %d", len(rows), BatchRows)
		}
		out = append(out, rows)
		n += len(rows)
		if stopAfter > 0 && n >= stopAfter {
			return errStop
		}
		return nil
	})
	if err != nil && !errors.Is(err, errStop) {
		t.Fatalf("ScanBatches: %v", err)
	}
	return out
}

// TestScanBatchesGivesTheRowsOfTheModelInEachOrder appends the rows of two
// tenants over several days, some in parts, merged or not, and some in the
// MemParts, and checks the rows of scans with each combination of the
// options against the rows of the model: in the order of a part, or in the
// reverse order, in the range of the times and of the tenant, with the
// columns that the scan asks for, and with the rows that Select keeps.
func TestScanBatchesGivesTheRowsOfTheModelInEachOrder(t *testing.T) {
	e := newSmallEnv(t)
	defer e.close()
	md := newModel()
	seq := map[string]uint64{"a": 1, "b": 1}
	for i := range 40 {
		ten := []string{"a", "b"}[i%2]
		day := int32(20000 + i%5)
		var rows []testRow
		for k := range 3 {
			sec := int64((i*7 + k*3) % 50)
			rows = append(rows, testRow{time: micros(day, sec), n: int64(i*3 + k), s: fmt.Sprint(i % 4), null: (i+k)%7 == 0})
		}
		a := appendOf(1, ten, seq[ten], rows...)
		seq[ten] += uint64(len(rows))
		e.mustApply(a)
		md.apply(t, e.lsn, a)
		switch {
		case i%9 == 8:
			e.checkpoint()
		case i == 30:
			e.steps()
		}
	}
	sn := e.snapshot()
	defer sn.Close()
	all := md.sorted(1)
	mid := micros(20002, 10)
	var ofA []Row
	for _, r := range all {
		if r.Tenant == "a" {
			ofA = append(ofA, r)
		}
	}
	place := ofA[len(ofA)/2]
	keepEven := func(rows []Row) ([]int, error) {
		var out []int
		for i, r := range rows {
			if n, ok := fieldInt(r.Value, 2); ok && n%2 == 0 {
				out = append(out, i)
			}
		}
		return out, nil
	}
	for _, tc := range []struct {
		name string
		o    ScanOptions
	}{
		{"every row", ScanOptions{}},
		{"one tenant", ScanOptions{HasTenant: true, Tenant: "b"}},
		{"a range of times", ScanOptions{Times: true, TimeMin: micros(20001, 20), TimeMax: mid}},
		{"two columns", ScanOptions{Columns: []uint32{1, 3}}},
		{"a selection", ScanOptions{Columns: []uint32{1, 3}, Filter: []uint32{2}, Select: keepEven}},
		{"a selection of one tenant in a range", ScanOptions{HasTenant: true, Tenant: "a", Times: true, TimeMin: micros(20001, 0), TimeMax: mid, Filter: []uint32{2}, Select: keepEven}},
		{"one tenant after a place", ScanOptions{HasTenant: true, Tenant: "a", After: true, AfterTime: place.Time, AfterSeq: place.Seq}},
		{"every tenant after a place", ScanOptions{After: true, AfterTime: place.Time, AfterSeq: place.Seq, Filter: []uint32{2}, Select: keepEven}},
	} {
		for _, reverse := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s reverse=%v", tc.name, reverse), func(t *testing.T) {
				o := tc.o
				o.Reverse = reverse
				var want []Row
				for _, r := range all {
					lo, hi := o.timeRange()
					if r.Time < lo || r.Time > hi || (o.HasTenant && r.Tenant != o.Tenant) || !o.isAfter(&r) {
						continue
					}
					if o.Select != nil {
						if keep, _ := o.Select([]Row{{Value: project(r.Value, wantColumns(o.Filter, nil))}}); len(keep) == 0 {
							continue
						}
					}
					r.Value = project(r.Value, wantColumns(o.Columns, o.Filter))
					want = append(want, r)
				}
				if reverse {
					slices.SortStableFunc(want, func(a, b Row) int {
						return -cmp.Compare(DayOf(a.Time), DayOf(b.Time))
					})
					for lo := 0; lo < len(want); {
						hi := lo
						for hi < len(want) && DayOf(want[hi].Time) == DayOf(want[lo].Time) {
							hi++
						}
						slices.Reverse(want[lo:hi])
						lo = hi
					}
				}
				var got []Row
				for _, b := range scanBatches(t, sn, 1, o, 0) {
					got = append(got, b...)
				}
				if diff := sameRows(got, want); diff != "" {
					t.Error(diff)
				}
			})
		}
	}
}

// fieldInt returns the INT64 of the field of the column col of the
// canonical value v.
func fieldInt(v []byte, col uint32) (int64, bool) {
	for rest := v; len(rest) > 0; {
		f, next, _, err := nextField(rest)
		if err != nil {
			return 0, false
		}
		if f.column == col {
			n, k := binary.Varint(f.payload)
			return n, k > 0
		}
		rest = next
	}
	return 0, false
}

// TestAScanDecodesTheOtherColumnsOnlyForTheRowGroupsThatSelectKeeps writes
// one part of four row groups, and scans it with a Select on the INT64
// column that keeps the rows of one row group. The scan reads the chunks of
// the INT64 column of each row group, and the chunk of the STRING column of
// the kept row group alone.
func TestAScanDecodesTheOtherColumnsOnlyForTheRowGroupsThatSelectKeeps(t *testing.T) {
	e, fsys := newCountingEnv(t)
	defer e.close()
	var rows []testRow
	for i := range 16 {
		rows = append(rows, testRow{time: micros(20000, int64(i)), n: int64(i), s: fmt.Sprint("v", i)})
	}
	e.mustApply(appendOf(2, "", 1, rows...))
	e.checkpoint()
	sn := e.snapshot()
	defer sn.Close()
	p := e.s.head.parts[dayKey{2, 20000}][0]
	m := partMetaOf(t, e, p)
	if len(m.rgs) != 4 {
		t.Fatalf("the part has %d row groups, want 4", len(m.rgs))
	}
	fsys.reset()
	var selected int
	o := ScanOptions{Columns: []uint32{1, 3}, Filter: []uint32{2}, Select: func(rows []Row) ([]int, error) {
		selected += len(rows)
		var out []int
		for i, r := range rows {
			if n, _ := fieldInt(r.Value, 2); n >= 8 && n < 12 {
				out = append(out, i)
			}
		}
		return out, nil
	}}
	var got []Row
	for _, b := range scanBatches(t, sn, 2, o, 0) {
		got = append(got, b...)
	}
	if len(got) != 4 || selected != 16 {
		t.Fatalf("the scan gives %d rows and selects among %d, want 4 and 16", len(got), selected)
	}
	reads := fsys.reads[p.Name()]
	col := func(id uint32) int {
		j := slices.IndexFunc(m.h.cols, func(c Column) bool { return c.ID == id })
		if j < 0 {
			t.Fatalf("the part has no column %d", id)
		}
		return j
	}
	ints, strs := col(2), col(3)
	for i, g := range m.rgs {
		if n := reads[int64(g.cols[ints].values.off)]; n != 1 {
			t.Errorf("the scan reads the INT64 chunk of row group %d %d times, want 1", i, n)
		}
		want := 0
		if i == 2 {
			want = 1
		}
		if n := reads[int64(g.cols[strs].values.off)]; n != want {
			t.Errorf("the scan reads the STRING chunk of row group %d %d times, want %d", i, n, want)
		}
	}
}

// partMetaOf returns the metadata of the part p.
func partMetaOf(t *testing.T, e *env, p PartInfo) *partMeta {
	t.Helper()
	f, err := e.s.openFile(&p)
	if err != nil {
		t.Fatal(err)
	}
	m, err := readMeta(f, p.Size)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// TestAScanThatStopsOpensOnlyThePartsOfTheRowsItGave writes one part for
// each of several days, and scans the table forward and in reverse, from
// either end and from a time in the middle, the start of a page, and stops
// after the rows of one batch. The scan opens one part, of the first day in
// its order, whatever the number of days.
func TestAScanThatStopsOpensOnlyThePartsOfTheRowsItGave(t *testing.T) {
	for _, days := range []int32{4, 16} {
		e, fsys := newCountingEnv(t)
		seq := uint64(1)
		for d := range days {
			var rows []testRow
			for s := range 3 {
				rows = append(rows, testRow{time: micros(20000+d, int64(s)), n: int64(s)})
			}
			e.mustApply(appendOf(1, "t", seq, rows...))
			seq += 3
			e.checkpoint()
		}
		sn := e.snapshot()
		midDay := 20000 + days/2
		for _, tc := range []struct {
			name    string
			o       ScanOptions
			wantDay int32
		}{
			{"forward", ScanOptions{}, 20000},
			{"reverse", ScanOptions{Reverse: true}, 20000 + days - 1},
			{"forward from the middle", ScanOptions{Times: true, TimeMin: micros(midDay, 1), TimeMax: math.MaxInt64}, midDay},
			{"reverse from the middle", ScanOptions{Times: true, TimeMin: math.MinInt64, TimeMax: micros(midDay, 1), Reverse: true}, midDay},
			{"one tenant in reverse", ScanOptions{HasTenant: true, Tenant: "t", Reverse: true}, 20000 + days - 1},
		} {
			fsys.reset()
			batches := scanBatches(t, sn, 1, tc.o, 1)
			if len(batches) != 1 || DayOf(batches[0][0].Time) != tc.wantDay {
				t.Errorf("%d days, %s: the scan gave %d batches, want 1 batch of day %d", days, tc.name, len(batches), tc.wantDay)
			}
			if len(fsys.opened) != 1 {
				t.Errorf("%d days, %s: the scan opened %d parts, want 1", days, tc.name, len(fsys.opened))
			}
		}
		sn.Close()
		e.close()
	}
}

// TestAScanOpensAPartOfADayWhenTheMergeReachesIt writes two parts of one
// day: one with the early rows, and one with the late rows. A scan that
// stops at the first row opens the part of that row alone, in each order.
// The rows of a MemPart of the same day count as a part in memory.
func TestAScanOpensAPartOfADayWhenTheMergeReachesIt(t *testing.T) {
	e, fsys := newCountingEnv(t)
	defer e.close()
	day := int32(20000)
	early := []testRow{{time: micros(day, 1)}, {time: micros(day, 2)}}
	late := []testRow{{time: micros(day, 100)}, {time: micros(day, 101)}}
	e.mustApply(appendOf(1, "", 1, early...))
	e.checkpoint()
	e.mustApply(appendOf(1, "", 3, late...))
	e.checkpoint()
	e.mustApply(appendOf(1, "", 5, testRow{time: micros(day, 50)}))
	sn := e.snapshot()
	defer sn.Close()
	parts := e.s.head.parts[dayKey{1, day}]
	if len(parts) != 2 {
		t.Fatalf("the day has %d parts, want 2", len(parts))
	}
	for _, reverse := range []bool{false, true} {
		fsys.reset()
		batches := scanBatches(t, sn, 1, ScanOptions{Reverse: reverse}, 1)
		want := micros(day, 1)
		if reverse {
			want = micros(day, 101)
		}
		if len(batches) == 0 || batches[0][0].Time != want {
			t.Fatalf("reverse=%v: the first row is not at %d", reverse, want)
		}
		if len(fsys.opened) != 1 {
			t.Errorf("reverse=%v: the scan opened %d parts, want 1", reverse, len(fsys.opened))
		}
	}
	fsys.reset()
	var times []int64
	for _, b := range scanBatches(t, sn, 1, ScanOptions{}, 0) {
		for _, r := range b {
			times = append(times, r.Time)
		}
	}
	want := []int64{micros(day, 1), micros(day, 2), micros(day, 50), micros(day, 100), micros(day, 101)}
	if !slices.Equal(times, want) {
		t.Errorf("the scan gives the times %v, want %v", times, want)
	}
	if len(fsys.opened) != 2 {
		t.Errorf("the whole scan opened %d parts, want 2", len(fsys.opened))
	}
}

// TestAScanRefusesASelectionOutOfOrder checks that a Select that gives the
// indexes out of order, or outside its slice, fails the scan.
func TestAScanRefusesASelectionOutOfOrder(t *testing.T) {
	e := newSmallEnv(t)
	defer e.close()
	e.mustApply(appendOf(1, "", 1, testRow{time: micros(20000, 1)}, testRow{time: micros(20000, 2)}))
	sn := e.snapshot()
	defer sn.Close()
	for _, idx := range [][]int{{1, 0}, {0, 0}, {2}} {
		o := ScanOptions{Select: func([]Row) ([]int, error) { return idx, nil }}
		if err := sn.ScanBatches(1, o, func([]Row) error { return nil }); err == nil {
			t.Errorf("a Select that gives %v does not fail the scan", idx)
		}
	}
}

// A failure of Select is the failure of the caller: the scan returns it as
// it is, and the Store stays whole, so a later scan reads the part.
func TestAFailureOfSelectIsTheFailureOfTheCaller(t *testing.T) {
	e := newSmallEnv(t)
	defer e.close()
	var broken error
	e.s.onBroken = func(err error) { broken = err }
	e.mustApply(appendOf(1, "", 1, testRow{time: micros(20000, 1)}, testRow{time: micros(20000, 2)}))
	e.checkpoint()
	sn := e.snapshot()
	defer sn.Close()
	errEval := errors.New("the evaluation of the condition failed")
	o := ScanOptions{Filter: []uint32{2}, Select: func([]Row) ([]int, error) { return nil, errEval }}
	if err := sn.ScanBatches(1, o, func([]Row) error { return nil }); !errors.Is(err, errEval) || errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Errorf("the scan whose Select failed = %v, want the failure of Select alone", err)
	}
	if e.s.broken != nil || broken != nil {
		t.Fatalf("the failure of Select broke the Store: %v, %v", e.s.broken, broken)
	}
	if got := len(scanAll(t, sn, 1, ScanOptions{})); got != 2 {
		t.Errorf("a later scan reads %d rows, want 2", got)
	}
}

// countKV counts the keys that the scans of a KV Store in memory visit.
type countKV struct {
	*memKV
	visited int
}

func (k *countKV) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	return k.memKV.Scan(lower, upper, func(key, value []byte) error {
		k.visited++
		return fn(key, value)
	})
}

func (k *countKV) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return k.memKV.ScanReverse(lower, upper, func(key, value []byte) error {
		k.visited++
		return fn(key, value)
	})
}

// A scan reads the keys of the parts of a day when it reaches the day: a
// page of one row from the middle of the days, forward or in reverse,
// visits the same few keys of the KV Store whatever the number of the
// days. A scan of one tenant reads the tombstones of that tenant and of the
// expiries alone.
func TestAScanReadsTheKeysOfTheDaysThatItReaches(t *testing.T) {
	visits := map[bool][]int{}
	for _, days := range []int32{4, 64} {
		e := newSmallEnv(t)
		seq := uint64(1)
		for d := range days {
			e.mustApply(appendOf(1, "t", seq, testRow{time: micros(20000+d, 1)}, testRow{time: micros(20000+d, 2)}))
			seq += 2
			if d == 0 {
				for i := range 20 {
					e.mustApply(appendOf(1, fmt.Sprint("other", i), 1, testRow{time: micros(20000, 3)}))
				}
			}
			e.checkpoint()
		}
		for i := range 20 {
			e.mustApply(logentry.ColumnarDelete{TableID: 1, HasTenant: true, Tenant: fmt.Sprint("other", i)})
		}
		if n := len(e.kv.clone().m); n < int(days)+20 {
			t.Fatalf("the KV Store holds %d keys, want the parts of %d days and 20 tombstones of the other tenants", n, days)
		}
		kv := &countKV{memKV: e.kv.clone()}
		sn, err := e.s.Snapshot(kv, e.lsn)
		if err != nil {
			t.Fatal(err)
		}
		for _, reverse := range []bool{false, true} {
			kv.visited = 0
			o := ScanOptions{HasTenant: true, Tenant: "t", Times: true, TimeMin: micros(20002, 2), TimeMax: math.MaxInt64, Reverse: reverse}
			if reverse {
				o.TimeMin, o.TimeMax = math.MinInt64, micros(20001, 1)
			}
			batches := scanBatches(t, sn, 1, o, 1)
			if len(batches) == 0 {
				t.Fatalf("%d days, reverse=%v: the scan gave no row", days, reverse)
			}
			visits[reverse] = append(visits[reverse], kv.visited)
		}
		sn.Close()
		e.close()
	}
	for reverse, v := range visits {
		if v[0] != v[1] || v[1] > 3 {
			t.Errorf("reverse=%v: a page of one row visits %v keys with 4 and 64 days, want the same few", reverse, v)
		}
	}
}

// A scan after a place starts at the first row group that can hold a row
// after it, which a search by halves of the keys of the row groups finds:
// among many rows of one time, a page of one row reads a few chunks, not
// the chunks of the row groups before the place. The rows are those after
// the place, in either order, also in a part of several tenants.
func TestAScanAfterAPlaceStartsThere(t *testing.T) {
	e, fsys := newCountingEnv(t)
	defer e.close()
	at := micros(20000, 5)
	var rows []testRow
	for i := range 200 {
		rows = append(rows, testRow{time: at, n: int64(i)})
	}
	e.mustApply(appendOf(1, "a", 1, rows...), appendOf(1, "b", 1, rows...))
	e.mustApply(appendOf(1, "a", 201, testRow{time: micros(20000, 9), n: 200}))
	e.checkpoint()
	sn := e.snapshot()
	defer sn.Close()
	for _, tc := range []struct {
		reverse bool
		seq     uint64
		want    []int64
	}{
		{false, 150, []int64{150, 151}},
		{true, 150, []int64{148, 147}},
		{false, 200, []int64{200}},
		{true, 1, nil},
	} {
		fsys.reset()
		o := ScanOptions{HasTenant: true, Tenant: "a", Reverse: tc.reverse, After: true, AfterTime: at, AfterSeq: tc.seq}
		var got []int64
		for _, b := range scanBatches(t, sn, 1, o, len(tc.want)) {
			for _, r := range b {
				n, _ := fieldInt(r.Value, 2)
				got = append(got, n)
			}
		}
		if len(got) > len(tc.want) {
			got = got[:len(tc.want)]
		}
		if !slices.Equal(got, tc.want) {
			t.Errorf("after the sequence number %d, reverse=%v: the rows %v, want %v", tc.seq, tc.reverse, got, tc.want)
		}
		reads := 0
		for _, m := range fsys.reads {
			for _, n := range m {
				reads += n
			}
		}
		if reads > 60 {
			t.Errorf("after the sequence number %d, reverse=%v: the scan read the files %d times, want a few row groups", tc.seq, tc.reverse, reads)
		}
	}
}

// A scan after a place gives the rows of the model after the place, in
// either order, for one tenant and for every tenant, over random appends,
// deletions, expiries, flushes, merges, and restarts: the search of the
// row groups never skips a row after the place.
func TestAScanAfterAPlaceGivesTheRowsOfTheModel(t *testing.T) {
	for seed := range uint64(12) {
		e := newSmallEnv(t)
		r := rand.New(rand.NewPCG(seed, 31))
		md := newModel()
		for _, o := range randomOps(rand.New(rand.NewPCG(seed, 7)), 120, false) {
			switch o.name {
			case "checkpoint":
				e.checkpoint()
			case "step":
				e.step()
			case "reopen":
				e.checkpoint()
				e.reopenSmall()
			default:
				e.mustApply(o.muts...)
				md.apply(t, e.lsn, o.muts...)
			}
			sn := e.snapshot()
			for _, table := range []uint64{1, 2} {
				all := md.sorted(table)
				if len(all) == 0 {
					continue
				}
				for range 4 {
					p := all[r.IntN(len(all))]
					opts := ScanOptions{Reverse: r.IntN(2) == 0, After: true, AfterTime: p.Time, AfterSeq: p.Seq + uint64(r.IntN(2))}
					if p.Tenant != "" && r.IntN(2) == 0 {
						opts.HasTenant, opts.Tenant = true, p.Tenant
					}
					var want []Row
					for _, row := range all {
						if (!opts.HasTenant || row.Tenant == opts.Tenant) && opts.isAfter(&row) {
							want = append(want, row)
						}
					}
					if opts.Reverse {
						slices.Reverse(want)
					}
					if diff := sameRows(scanAll(t, sn, table, opts), want); diff != "" {
						t.Fatalf("seed %d, table %d, after (%d, %d) of %q, reverse=%v: %s", seed, table, opts.AfterTime, opts.AfterSeq, opts.Tenant, opts.Reverse, diff)
					}
				}
			}
			sn.Close()
		}
		e.close()
	}
}
