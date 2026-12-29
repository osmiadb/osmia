package manifest

import (
	"bytes"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
)

func TestTheEmptyStateHoldsNothing(t *testing.T) {
	s := Empty()
	if rec, ok := s.Applied(); s.Generation() != 1 || ok || rec != nil || s.NextValueFileID() != 1 || !s.NewestTime().IsZero() || len(s.Files()) != 0 || len(s.ValueFiles()) != 0 {
		t.Fatalf("the empty state has the generation %d, the applied record %q, %t, the next ID %d, and %d files", s.Generation(), rec, ok, s.NextValueFileID(), len(s.Files()))
	}
	for lv := range NumLevels {
		if _, ok := s.MergePosition(lv).Key(); ok || len(s.Runs(lv)) != 0 {
			t.Errorf("the level %d of the empty state has runs or a position", lv)
		}
	}
}

// TestANewStateSharesTheLevelsThatDidNotChange checks that a new state
// keeps the runs of each level that it did not change, and not a copy, so
// that a snapshot that holds the old state keeps little memory.
func TestANewStateSharesTheLevelsThatDidNotChange(t *testing.T) {
	old := exampleState(t)
	before := old.Encode()
	f := dataFile("new", 10)
	b := old.Edit()
	b.SetRuns(0, append(slices.Clone(old.Runs(0)), mustRun(t, []base.Slice{slice(f, "x", "y")}, f)))
	b.SetMergePosition(3, Position{})
	next := mustBuild(t, b)
	if next.Generation() != old.Generation()+1 {
		t.Errorf("the new state has the generation %d, want %d", next.Generation(), old.Generation()+1)
	}
	for lv := 1; lv < NumLevels; lv++ {
		o, n := old.Runs(lv), next.Runs(lv)
		if len(o) != len(n) || (len(o) > 0 && &o[0] != &n[0]) {
			t.Errorf("the new state does not share the list of the runs of the level %d", lv)
		}
	}
	for i, r := range old.Runs(0) {
		if next.Runs(0)[i] != r {
			t.Errorf("the new state does not share the run %d of the level 0", i)
		}
	}
	if &old.ValueFiles()[0] != &next.ValueFiles()[0] {
		t.Errorf("the new state does not share the list of the value files")
	}
	if !bytes.Equal(old.Encode(), before) {
		t.Errorf("the edit changed the old state")
	}
	if _, ok := next.MergePosition(3).Key(); ok {
		t.Errorf("the new state kept the position that the edit changed")
	}
}

func TestFilesListsEachFileOnceInTheOrderOfTheNames(t *testing.T) {
	s := exampleState(t)
	files := s.Files()
	want := []string{"a1", "a2", "b1", "c1", "d1", "v2", "v5"}
	if len(files) != len(want) {
		t.Fatalf("Files has %d files, want %d", len(files), len(want))
	}
	if !slices.IsSortedFunc(files, func(a, b File) int { return a.Name.Compare(b.Name) }) {
		t.Errorf("the files are not in the order of their names")
	}
	for _, tag := range want {
		kind := base.DataFile
		if tag[0] == 'v' {
			kind = base.ValueFile
		}
		name := fileName(kind, tag)
		i := slices.IndexFunc(files, func(f File) bool { return f.Name == name })
		if i < 0 {
			t.Errorf("Files lacks the file %s", tag)
		}
	}
	if f, ok := s.DataFile(fileName(base.DataFile, "b1")); !ok || f.Size != 3000 {
		t.Errorf("DataFile(b1) = %+v, %t", f, ok)
	}
	if _, ok := s.DataFile(fileName(base.DataFile, "none")); ok {
		t.Errorf("DataFile found a file that the state does not name")
	}
	if f, ok := s.Runs(0)[0].File(fileName(base.DataFile, "a2")); !ok || f.Size != 2000 {
		t.Errorf("File(a2) = %+v, %t", f, ok)
	}
}

func TestNewRunRefusesHiddenWithoutVerified(t *testing.T) {
	f := dataFile("h", 100)
	f.Hidden = opt.Some(uint64(42))
	if _, err := NewRun([]base.Slice{slice(f, "a", "b")}, []DataFile{f}); err == nil {
		t.Fatal("NewRun accepted a data file with Hidden and no Verified time")
	}
}

func TestNewRunChecksKeyRanges(t *testing.T) {
	mk := func(fn func(*DataFile)) error {
		f := dataFile("k", 100)
		fn(&f)
		_, err := NewRun([]base.Slice{slice(f, "a", "z")}, []DataFile{f})
		return err
	}
	if err := mk(func(f *DataFile) {
		f.KeyRanges = nil
	}); err == nil {
		t.Error("NewRun accepted nil key ranges")
	}
	if err := mk(func(f *DataFile) {
		f.KeyRanges = []base.Range{}
	}); err == nil {
		t.Error("NewRun accepted empty key ranges")
	}
	if err := mk(func(f *DataFile) {
		f.KeyRanges = []base.Range{{Lower: []byte("z"), Upper: base.NoUpper()}}
	}); err == nil {
		t.Error("NewRun accepted key ranges that do not overlap any slice of the file")
	}
	if err := mk(func(f *DataFile) {
		f.KeyRanges = make([]base.Range, MaxDataFileKeyRanges+1)
		for i := range f.KeyRanges {
			k := []byte{byte(i)}
			f.KeyRanges[i] = base.RangeOf(k, k)
		}
	}); err == nil {
		t.Error("NewRun accepted more than MaxDataFileKeyRanges key ranges")
	}
	if err := mk(func(f *DataFile) {
		f.KeyRanges = []base.Range{{Lower: make([]byte, MaxDataFileKeyRangeBound+1), Upper: base.NoUpper()}}
	}); err == nil {
		t.Error("NewRun accepted a lower bound longer than MaxDataFileKeyRangeBound")
	}
	if err := mk(func(f *DataFile) {
		f.KeyRanges = []base.Range{{Lower: []byte("a"), Upper: base.UpperAt(make([]byte, MaxDataFileKeyRangeBound+1))}}
	}); err == nil {
		t.Error("NewRun accepted an upper bound longer than MaxDataFileKeyRangeBound")
	}
	if err := mk(func(f *DataFile) {
		f.KeyRanges = []base.Range{{Lower: []byte("b"), Upper: base.UpperAt([]byte("b"))}}
	}); err == nil {
		t.Error("NewRun accepted an empty key range")
	}
	if err := mk(func(f *DataFile) {
		f.KeyRanges = []base.Range{
			{Lower: []byte("a"), Upper: base.UpperAt([]byte("m"))},
			{Lower: []byte("m"), Upper: base.UpperAt([]byte("z"))},
		}
	}); err == nil {
		t.Error("NewRun accepted touching key ranges")
	}
	if err := mk(func(f *DataFile) {
		f.KeyRanges = []base.Range{
			{Lower: []byte("a"), Upper: base.UpperAt([]byte("n"))},
			{Lower: []byte("m"), Upper: base.UpperAt([]byte("z"))},
		}
	}); err == nil {
		t.Error("NewRun accepted overlapping key ranges")
	}
	if err := mk(func(f *DataFile) {
		f.KeyRanges = []base.Range{
			{Lower: []byte("a"), Upper: base.UpperAt([]byte("c"))},
			{Lower: []byte("e"), Upper: base.NoUpper()},
		}
	}); err != nil {
		t.Errorf("NewRun rejected valid key ranges: %v", err)
	}
}

func TestNewRunSortsTheFilesByTheirNames(t *testing.T) {
	a, b, c := dataFile("a", 1), dataFile("b", 2), dataFile("c", 3)
	sl := []base.Slice{slice(a, "a", "b"), slice(b, "b", "c"), slice(c, "c", "")}
	r := mustRun(t, sl, c, a, b)
	if !slices.IsSortedFunc(r.Files(), func(x, y DataFile) int { return x.Name.Compare(y.Name) }) || len(r.Files()) != 3 {
		t.Errorf("the run did not sort its files")
	}
}

// TestNewRunAndBuildRefuseWhatDecodeRefuses gives each broken state of the
// decoder to the checks of NewRun and Build: NewRun sorts the files and runs
// the check of a run, and Build runs the check of a state. So the encoder
// never writes a state that the decoder refuses.
func TestNewRunAndBuildRefuseWhatDecodeRefuses(t *testing.T) {
	for _, c := range brokenStates {
		t.Run(c.name, func(t *testing.T) {
			s := *exampleState(t)
			c.change(&s)
			err := s.check()
			for lv := range NumLevels {
				for _, r := range s.levels[lv].runs {
					if rerr := r.check(); rerr != nil {
						err = rerr
					}
				}
			}
			if err == nil {
				t.Errorf("the checks of NewRun and Build took the broken state")
			}
		})
	}
}

func TestBuildRefusesATimeThatAManifestDoesNotHold(t *testing.T) {
	far := time.Unix(0, math.MaxInt64).Add(time.Second)
	b := Empty().Edit()
	b.SetNewestTime(far)
	if _, err := b.Build(); err == nil {
		t.Errorf("Build took a newest time after the times that a manifest holds")
	}
	f := dataFile("f", 1)
	f.RangeDeleted = time.Unix(0, math.MinInt64).Add(-time.Second)
	if _, err := NewRun([]base.Slice{slice(f, "a", "b")}, []DataFile{f}); err == nil {
		t.Errorf("NewRun took a time of a range deletion before the times that a manifest holds")
	}
	v := valueFile(1, "v", 1)
	v.RangeDeleted = far
	b = Empty().Edit()
	b.SetValueFiles([]ValueFile{v})
	b.SetNextValueFileID(2)
	if _, err := b.Build(); err == nil {
		t.Errorf("Build took a time of a range deletion of a value file after the times that a manifest holds")
	}
	edge := time.Unix(0, math.MinInt64)
	b = Empty().Edit()
	b.SetNewestTime(edge)
	s := mustBuild(t, b)
	got, err := Decode(s.Encode())
	if err != nil || !got.NewestTime().Equal(edge) {
		t.Errorf("the earliest time that a manifest holds came back as %v, %v", got.NewestTime(), err)
	}
}

func TestBuildRefusesAFileOfTheWrongKind(t *testing.T) {
	f := dataFile("f", 1)
	f.Name = fileName(base.ValueFile, "f")
	if _, err := NewRun([]base.Slice{slice(f, "a", "b")}, []DataFile{f}); err == nil {
		t.Errorf("NewRun took a data file with the name of a value file")
	}
	v := valueFile(1, "v", 1)
	v.Name = fileName(base.DataFile, "v")
	b := Empty().Edit()
	b.SetValueFiles([]ValueFile{v})
	b.SetNextValueFileID(2)
	if _, err := b.Build(); err == nil {
		t.Errorf("Build took a value file with the name of a data file")
	}
	b = Empty().Edit()
	b.SetRuns(1, []*Run{nil})
	if _, err := b.Build(); err == nil {
		t.Errorf("Build took a nil run")
	}
}

func TestSetAppliedKeepsAnEmptyRecordApartFromNoRecord(t *testing.T) {
	b := Empty().Edit()
	b.SetApplied(nil)
	s := mustBuild(t, b)
	got, err := Decode(s.Encode())
	if err != nil {
		t.Fatal(err)
	}
	if rec, ok := got.Applied(); !ok || rec == nil || len(rec) != 0 {
		t.Errorf("the empty applied record came back as %q, %t", rec, ok)
	}
}
