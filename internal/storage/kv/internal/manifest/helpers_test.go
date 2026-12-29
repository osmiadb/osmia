package manifest

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
)

// at is a time that the tests store.
var at = time.Date(2026, 12, 2, 10, 30, 0, 123456789, time.UTC)

// fileName returns the name of a file of the kind whose bytes are tag.
func fileName(kind base.FileKind, tag string) base.FileName {
	return base.NewFileName(kind, sha256.Sum256([]byte(tag)))
}

// dataFile returns a data file whose name comes from tag.
func dataFile(tag string, size uint64) DataFile {
	return DataFile{
		Name: fileName(base.DataFile, tag), Size: size, TailChecksum: 0xa1b2c3d4,
		Items: 10, DeleteMarks: 2, ValueRefs: 3, RawBytes: 3000,
		KeyRanges: []base.Range{{Lower: []byte{}, Upper: base.NoUpper()}},
	}
}

// valueFile returns a value file with the ID, whose name comes from tag.
func valueFile(id base.ValueFileID, tag string, size uint64) ValueFile {
	return ValueFile{
		ID: id, Name: fileName(base.ValueFile, tag), Size: size, TailChecksum: 0x0badcafe,
		Values: 4, ValueBytes: 4000, ReferencedBytes: 3000, Smallest: []byte("v-a"), Largest: []byte("v-z"),
	}
}

// slice returns the slice of the file from lower up to upper. An empty upper
// is no upper bound.
func slice(f DataFile, lower, upper string) base.Slice {
	u := base.NoUpper()
	if upper != "" {
		u = base.UpperAt([]byte(upper))
	}
	return base.Slice{File: f.Name, Range: base.Range{Lower: []byte(lower), Upper: u}}
}

// mustRun returns the run of the slices and the files.
func mustRun(t testing.TB, slices []base.Slice, files ...DataFile) *Run {
	t.Helper()
	r, err := NewRun(slices, files)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// mustBuild returns the state of b.
func mustBuild(t testing.TB, b *Builder) *State {
	t.Helper()
	s, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// exampleState returns a state of the generation 3 that has each part of a
// manifest.
func exampleState(t testing.TB) *State {
	t.Helper()
	a1, a2, b1 := dataFile("a1", 1000), dataFile("a2", 2000), dataFile("b1", 3000)
	a1.KeyRanges = []base.Range{
		{Lower: []byte("a"), Upper: base.UpperAt([]byte("c"))},
		{Lower: []byte("g"), Upper: base.UpperAt([]byte("h"))},
	}
	a2.KeyRanges = []base.Range{{Lower: []byte("d"), Upper: base.UpperAt([]byte("f"))}}
	b1.KeyRanges = []base.Range{{Lower: []byte{}, Upper: base.UpperAt([]byte("b"))}}
	c1 := dataFile("c1", 4000)
	c1.RangeDeleted = at
	c1.KeyRanges = []base.Range{{Lower: []byte("k"), Upper: base.UpperAt([]byte("m"))}}
	d1 := dataFile("d1", 5000)
	d1.KeyRanges = []base.Range{{Lower: []byte("n"), Upper: base.NoUpper()}}
	v2, v5 := valueFile(2, "v2", 6000), valueFile(5, "v5", 7000)
	v5.RangeDeleted = at.Add(time.Hour)
	b := Empty().Edit()
	s2 := mustBuild(t, b)
	b = s2.Edit()
	b.SetApplied([]byte("record 3"))
	b.SetRuns(0, []*Run{
		mustRun(t, []base.Slice{slice(a1, "a", "c"), slice(a2, "d", "f"), slice(a1, "g", "h")}, a1, a2),
		mustRun(t, []base.Slice{slice(b1, "", "b")}, b1),
	})
	b.SetRuns(3, []*Run{mustRun(t, []base.Slice{slice(c1, "k", "m")}, c1)})
	b.SetRuns(6, []*Run{mustRun(t, []base.Slice{slice(d1, "n", "")}, d1)})
	b.SetMergePosition(3, PositionAt([]byte("l")))
	b.SetMergePosition(5, PositionAt([]byte{}))
	b.SetValueFiles([]ValueFile{v2, v5})
	b.SetNextValueFileID(9)
	b.SetNewestTime(at.Add(2 * time.Hour))
	return mustBuild(t, b)
}

// randomState returns a state with random parts from r.
func randomState(t testing.TB, r *rand.Rand) *State {
	t.Helper()
	b := Empty().Edit()
	for range r.IntN(3) {
		b = mustBuild(t, b).Edit()
	}
	if r.IntN(2) == 0 {
		b.SetApplied(randomBytes(r, 8))
	}
	n := 0
	for lv := range NumLevels {
		runs := 1
		if lv == 0 {
			runs = r.IntN(4)
		} else if r.IntN(3) == 0 {
			runs = 0
		}
		var out []*Run
		for range runs {
			out = append(out, randomRun(t, r, &n))
		}
		b.SetRuns(lv, out)
		if r.IntN(2) == 0 {
			b.SetMergePosition(lv, PositionAt(randomBytes(r, 4)))
		}
	}
	next := base.ValueFileID(1)
	var vfs []ValueFile
	for range r.IntN(4) {
		next += base.ValueFileID(1 + r.IntN(3))
		f := valueFile(next, fmt.Sprintf("value %d", next), uint64(r.IntN(1<<20)))
		f.Smallest, f.Largest = sortedPair(r)
		f.ReferencedBytes = uint64(r.IntN(int(f.ValueBytes) + 1))
		f.RangeDeleted = randomTime(r)
		vfs = append(vfs, f)
		next++
	}
	b.SetValueFiles(vfs)
	b.SetNextValueFileID(next + base.ValueFileID(r.IntN(2)))
	b.SetNewestTime(randomTime(r))
	return mustBuild(t, b)
}

// randomRun returns a run of one to three data files, each with one slice to
// three, at random places. n counts the data files, so that each has a name
// of its own.
func randomRun(t testing.TB, r *rand.Rand, n *int) *Run {
	t.Helper()
	files := make([]DataFile, 1+r.IntN(3))
	for i := range files {
		*n++
		files[i] = dataFile(fmt.Sprintf("data %d", *n), uint64(1+r.IntN(1<<20)))
		files[i].RangeDeleted = randomTime(r)
		if r.IntN(2) == 0 {
			files[i].Verified = opt.Some(randomTime(r))
			if r.IntN(2) == 0 {
				files[i].Hidden = opt.Some(r.Uint64())
			}
		}
	}
	var bounds [][]byte
	for want := 2 * (len(files) + r.IntN(3)); len(bounds) < want; {
		b := randomBytes(r, 6)
		if !slices.ContainsFunc(bounds, func(c []byte) bool { return bytes.Equal(b, c) }) {
			bounds = append(bounds, b)
		}
	}
	slices.SortFunc(bounds, bytes.Compare)
	var out []base.Slice
	used := make([]bool, len(files))
	for i := 0; i+1 < len(bounds); i += 2 {
		j := r.IntN(len(files))
		if i/2 < len(files) {
			j = i / 2
		}
		used[j] = true
		out = append(out, base.Slice{File: files[j].Name, Range: base.Range{Lower: bounds[i], Upper: base.UpperAt(bounds[i+1])}})
	}
	if r.IntN(2) == 0 && len(out) > 0 {
		out[len(out)-1].Range.Upper = base.NoUpper()
	}
	var kept []DataFile
	for i, u := range used {
		if !u {
			continue
		}
		f := files[i]
		if r.IntN(2) == 0 {
			var krs []base.Range
			for _, sl := range out {
				if sl.File != f.Name {
					continue
				}
				if n := len(krs); n > 0 {
					if prev, ok := krs[n-1].Upper.Key(); !ok || bytes.Compare(prev, sl.Range.Lower) >= 0 {
						if base.CompareUpper(sl.Range.Upper, krs[n-1].Upper) > 0 {
							krs[n-1].Upper = sl.Range.Upper
						}
						continue
					}
				}
				krs = append(krs, sl.Range)
			}
			f.KeyRanges = krs
		}
		kept = append(kept, f)
	}
	return mustRun(t, out, kept...)
}

func randomBytes(r *rand.Rand, max int) []byte {
	b := make([]byte, r.IntN(max+1))
	for i := range b {
		b[i] = byte('a' + r.IntN(4))
	}
	return b
}

func sortedPair(r *rand.Rand) ([]byte, []byte) {
	a, b := randomBytes(r, 5), randomBytes(r, 5)
	if bytes.Compare(a, b) > 0 {
		a, b = b, a
	}
	return a, b
}

func randomTime(r *rand.Rand) time.Time {
	if r.IntN(2) == 0 {
		return time.Time{}
	}
	return time.Unix(0, r.Int64()-r.Int64()/2).UTC()
}

// sameState fails the test when the states a and b differ in a part.
func sameState(t testing.TB, what string, a, b *State) {
	t.Helper()
	if !bytes.Equal(a.Encode(), b.Encode()) {
		t.Fatalf("%s: the states of the generations %d and %d differ", what, a.gen, b.gen)
	}
}
