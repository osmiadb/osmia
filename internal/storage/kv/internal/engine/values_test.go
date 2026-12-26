package engine

import (
	"bytes"
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/datafile"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
)

// valueFixed returns the fixed values of the tests of the value files: the
// fixed values of the tests, with a large value of 8 bytes or more, a least
// amount to split of 32 bytes, value files of 128 bytes, and chunks of 4
// bytes, so that a value has several chunks.
func valueFixed() base.Fixed {
	f := testFixed()
	f.LargeValueThreshold = 8
	f.ValueSplitMin = 32
	f.ValueFileSizeTarget = 128
	f.ValueChunkSize = 4
	return f
}

// mergeValueFixed returns the fixed values of the tests of the value files
// with the merges of mergeFixed.
func mergeValueFixed() base.Fixed {
	f := valueFixed()
	m := mergeFixed()
	f.Level0RunsMax, f.Level0MergeRuns = m.Level0RunsMax, m.Level0MergeRuns
	f.BaseSize, f.LevelMultiplier, f.OverlapMax = m.BaseSize, m.LevelMultiplier, m.OverlapMax
	return f
}

// big returns a value of n bytes for the key k, which no other value of a
// test holds: the key, a dot, and the byte v to the length n.
func big(k string, v byte, n int) string {
	s := k + "."
	return s + strings.Repeat(string(v), n-len(s))
}

// sets returns a set of each key of keys to the value big(key, v, n).
func sets(keys []string, v byte, n int) []memtable.Op {
	var ops []memtable.Op
	for _, k := range keys {
		ops = append(ops, set(k, big(k, v, n)))
	}
	return ops
}

// keysOf returns the keys prefix1 to prefixN.
func keysOf(prefix string, n int) []string {
	var out []string
	for i := 1; i <= n; i++ {
		out = append(out, fmt.Sprintf("%s%d", prefix, i))
	}
	return out
}

// valueFilesOf returns the value files of the current state of e.
func valueFilesOf(e *Engine) []manifest.ValueFile { return e.current().ValueFiles() }

// valueFileNames returns the names of the value files in the directory of
// fsys.
func valueFileNames(t testing.TB, fsys vfs.FS) []string {
	t.Helper()
	names, err := fsys.List(dir)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, n := range names {
		if f, ok := base.ParseFileName(n); ok && f.Kind() == base.ValueFile {
			out = append(out, n)
		}
	}
	return out
}

// firstItem returns the first item of key in the current state of e.
func firstItem(t testing.TB, e *Engine, key string) base.Item {
	t.Helper()
	it, ok, err := e.get(&Snapshot{e: e, state: e.current(), cache: datafile.FillCache{}}, []byte(key))
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatalf("the state has no item of %q", key)
	}
	return it
}

// kinds returns the kind of the first item of each key in the current state
// of e, as "key:kind".
func kinds(t testing.TB, e *Engine, keys ...string) []string {
	t.Helper()
	var out []string
	for _, k := range keys {
		out = append(out, k+":"+firstItem(t, e, k).Kind.String())
	}
	return out
}

// bigValues returns the keys and the values of the sets ops, for
// mustContain.
func bigValues(want map[string]string, ops ...memtable.Op) map[string]string {
	for _, op := range ops {
		switch op.Kind {
		case memtable.OpSet:
			want[string(op.Key)] = string(op.Value)
		case memtable.OpDelete:
			delete(want, string(op.Key))
		case memtable.OpDeleteRange:
		}
	}
	return want
}

// runValueRewrite runs the rewrite of the value file of the ID as the row
// row chose it, as Step does, and returns its error.
func runValueRewrite(e *Engine, id base.ValueFileID, row Row) error {
	e.steps.lock()
	defer e.steps.unlock()
	if err := e.rewriteValue(e.current(), step{kind: StepRewriteValue, row: row, value: id}, false, &Result{}); err != nil {
		return err
	}
	if err := e.checkRuns(true); err != nil {
		return err
	}
	return e.checkRefs()
}

// TestTheFlushSplitsTheGroupsThatReachTheLeastAmount flushes groups of
// large values: a group whose large values add up to ValueSplitMin goes into
// value files, and a group just under it stays in the data file. A value of
// LargeValueThreshold bytes is large, and a value of one byte less is not.
// The value files of one group end at ValueFileSizeTarget, each with the next
// ID, and a value file holds the values of one group. Each read returns the
// values.
func TestTheFlushSplitsTheGroupsThatReachTheLeastAmount(t *testing.T) {
	mem := vfs.NewMem()
	f := valueFixed()
	f.ValueFileSizeTarget = 64
	e := mustOpen(t, options(mem, f, nil))
	var ops []memtable.Op
	// a: 4 values of the threshold, 32 bytes, which is ValueSplitMin.
	ops = append(ops, sets(keysOf("a", 4), 'v', 8)...)
	// b: 3 values of 10 bytes, 30 bytes, under ValueSplitMin.
	ops = append(ops, sets(keysOf("b", 3), 'v', 10)...)
	// c: 5 values of one byte under the threshold, which are not large.
	ops = append(ops, sets(keysOf("c", 5), 'v', 7)...)
	// d: 6 values of 20 bytes. A record of a value of 20 bytes in chunks of
	// 4 bytes is 40 bytes, so a value file of 64 bytes ends after 2 values.
	ops = append(ops, sets(keysOf("d", 6), 'v', 20)...)
	mustWrite(t, e, "r", ops...)
	mustFlush(t, e)

	for _, k := range append(keysOf("a", 4), keysOf("d", 6)...) {
		if got := firstItem(t, e, k).Kind; got != base.KindValueRef {
			t.Errorf("the item of %q is a %v, want a value reference", k, got)
		}
	}
	for _, k := range append(keysOf("b", 3), keysOf("c", 5)...) {
		if got := firstItem(t, e, k).Kind; got != base.KindValue {
			t.Errorf("the item of %q is a %v, want a value", k, got)
		}
	}
	type vf struct {
		id                base.ValueFileID
		values, bytes     uint64
		smallest, largest string
	}
	var got []vf
	gen := e.current().Generation()
	for _, f := range valueFilesOf(e) {
		got = append(got, vf{f.ID, f.Values, f.ValueBytes, string(f.Smallest), string(f.Largest)})
		if f.ReferencedBytes != f.ValueBytes || !f.RangeDeleted.IsZero() {
			t.Errorf("the new value file %d has the estimate %d of %d bytes and the time %v, want all its bytes and no time", f.ID, f.ReferencedBytes, f.ValueBytes, f.RangeDeleted)
		}
		vr, err := e.tables.valueReader(f)
		if err != nil {
			t.Fatal(err)
		}
		if vr.ID() != f.ID || vr.Generation() != gen {
			t.Errorf("the value file %d has the ID %d and the generation %d, want the generation %d of the flush", f.ID, vr.ID(), vr.Generation(), gen)
		}
	}
	want := []vf{
		{1, 4, 32, "a1", "a4"},
		{2, 2, 40, "d1", "d2"},
		{3, 2, 40, "d3", "d4"},
		{4, 2, 40, "d5", "d6"},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("the value files are %+v, want %+v", got, want)
	}
	if next := e.current().NextValueFileID(); next != 5 {
		t.Fatalf("the next ID of a value file is %d, want 5", next)
	}
	if n := len(valueFileNames(t, mem)); n != 4 {
		t.Fatalf("the directory holds %d value files, want 4", n)
	}
	// The data files count the large values that they hold as values: the
	// group b, and not the references.
	var g []datafile.GroupBytes
	for _, f := range e.current().Runs(0)[0].Files() {
		rd, err := e.tables.reader(f)
		if err != nil {
			t.Fatal(err)
		}
		g = append(g, rd.Properties().Groups...)
	}
	if len(g) != 1 || string(g[0].Prefix) != "b" || g[0].Bytes != 30 {
		t.Fatalf("the data files count the large values %+v, want 30 bytes of the group b", g)
	}
	mustContain(t, e, bigValues(map[string]string{}, ops...))
}

// TestTheFlushCountsTheValuesThatItWrites writes large values and then
// small values to the same keys in one memtable. The flush writes only the
// small ones, so it splits no group, and writes no value file.
func TestTheFlushCountsTheValuesThatItWrites(t *testing.T) {
	mem := vfs.NewMem()
	e := mustOpen(t, options(mem, valueFixed(), nil))
	mustWrite(t, e, "", sets(keysOf("a", 8), 'v', 16)...)
	small := sets(keysOf("a", 8), 's', 3)
	mustWrite(t, e, "", small...)
	mustFlush(t, e)
	if n := len(valueFilesOf(e)); n != 0 || len(valueFileNames(t, mem)) != 0 {
		t.Fatalf("the flush wrote %d value files, want none", n)
	}
	mustContain(t, e, bigValues(map[string]string{}, small...))
}

// TestAMergeSplitsByThePropertiesOfTheFilesThatItReads merges two runs of
// level 0 whose large values of one group stay in their data files, each
// under ValueSplitMin. The merge reads both, and their sum reaches
// ValueSplitMin, so it writes the group into a value file. A merge that only
// moves the files reads none of them, and writes no value file.
func TestAMergeSplitsByThePropertiesOfTheFilesThatItReads(t *testing.T) {
	for _, overlap := range []bool{true, false} {
		t.Run(fmt.Sprintf("overlap %t", overlap), func(t *testing.T) {
			mem := vfs.NewMem()
			e := mustOpen(t, options(mem, mergeValueFixed(), nil))
			first := sets([]string{"b1", "b3"}, 'v', 10)
			second := sets([]string{"b2", "b4"}, 'v', 10)
			if !overlap {
				second = sets([]string{"b5", "b6"}, 'v', 10)
			}
			mustWrite(t, e, "", first...)
			mustFlush(t, e)
			mustWrite(t, e, "", second...)
			mustFlush(t, e)
			if len(e.current().Runs(0)) != 0 {
				t.Fatal("the two flushes did not merge")
			}
			values := len(valueFilesOf(e))
			if overlap && values != 1 {
				t.Fatalf("the merge of two inputs with 40 bytes of large values wrote %d value files, want 1", values)
			}
			if !overlap && values != 0 {
				t.Fatalf("the merge that moved its inputs wrote %d value files, want none", values)
			}
			mustContain(t, e, bigValues(map[string]string{}, append(first, second...)...))
		})
	}
}

// TestAMergeCopiesAValueReferenceAndLowersTheEstimate writes a group into a
// value file, and then replaces one of its keys and deletes another in a
// newer run. The merge of level 0 copies the references of the other keys
// as they are, writes no value file, and leaves the value file as it is on
// the disk. It lowers the estimate of the referenced bytes by the two
// references that it read and did not copy.
func TestAMergeCopiesAValueReferenceAndLowersTheEstimate(t *testing.T) {
	mem := vfs.NewMem()
	e := mustOpen(t, options(mem, mergeValueFixed(), nil))
	keys := keysOf("a", 4)
	ops := sets(keys, 'v', 8)
	mustWrite(t, e, "", ops...)
	mustFlush(t, e)
	before := valueFilesOf(e)
	if len(before) != 1 || before[0].ReferencedBytes != 32 {
		t.Fatalf("the flush wrote the value files %+v, want one of 32 bytes", before)
	}
	refs := map[string]base.ValueRef{}
	for _, k := range keys {
		refs[k] = firstItem(t, e, k).Ref
	}
	newer := []memtable.Op{set("a2", "x"), del("a3")}
	mustWrite(t, e, "", newer...)
	mustFlush(t, e)
	if len(e.current().Runs(0)) != 0 {
		t.Fatal("the two flushes did not merge")
	}
	after := valueFilesOf(e)
	if len(after) != 1 || after[0].Name != before[0].Name || after[0].ReferencedBytes != 16 {
		t.Fatalf("after the merge, the value files are %+v, want the same file with the estimate 16", after)
	}
	if !slices.Equal(valueFileNames(t, mem), []string{before[0].Name.String()}) {
		t.Fatalf("the directory holds the value files %q, want only %s", valueFileNames(t, mem), before[0].Name)
	}
	for _, k := range []string{"a1", "a4"} {
		if it := firstItem(t, e, k); it.Kind != base.KindValueRef || it.Ref != refs[k] {
			t.Fatalf("the merge made the item of %q %v %+v, want the reference %+v", k, it.Kind, it.Ref, refs[k])
		}
	}
	mustContain(t, e, bigValues(bigValues(map[string]string{}, ops...), newer...), "a3")
}

func TestTheEstimateGoesDownToZeroAndNotBelow(t *testing.T) {
	files := []manifest.ValueFile{{ID: 1, ReferencedBytes: 5}, {ID: 2, ReferencedBytes: 9}}
	got, ok := valueFilesAfter(files, refDrops{1: 10, 2: 4, 7: 3}, nil)
	if !ok || got[0].ReferencedBytes != 0 || got[1].ReferencedBytes != 5 {
		t.Fatalf("the drops gave %+v, %t, want the estimates 0 and 5", got, ok)
	}
	if files[0].ReferencedBytes != 5 {
		t.Fatal("the drops changed the list of the state")
	}
	// A drop of an ID that the state does not hold, or of a file whose
	// estimate is 0, changes nothing, so the new state shares the list.
	if _, ok := valueFilesAfter([]manifest.ValueFile{{ID: 1}}, refDrops{1: 3, 7: 3}, nil); ok {
		t.Fatal("drops that change no estimate made a new list")
	}
}

// TestAReadChecksTheValueOfAReference changes a byte of a value in its value
// file. A get and a walk of its key return corrupted data, and no wrong
// value (SE-6), and the engine breaks once. The other values read before the
// change.
func TestAReadChecksTheValueOfAReference(t *testing.T) {
	for _, walk := range []bool{false, true} {
		t.Run(fmt.Sprintf("walk %t", walk), func(t *testing.T) {
			mem := vfs.NewMem()
			b := &breaks{}
			e := mustOpen(t, options(mem, valueFixed(), b))
			ops := sets(keysOf("a", 4), 'v', 8)
			mustWrite(t, e, "", ops...)
			mustFlush(t, e)
			mustContain(t, e, bigValues(map[string]string{}, ops...))
			// The record of the first value is its two chunk checksums and
			// its 8 bytes: the byte 9 is in its value.
			name := valueFileNames(t, mem)[0]
			flipByte(t, mem, path.Join(dir, name), 9)
			var err error
			if walk {
				err = e.Scan(all, func(k, v []byte) error {
					if string(k) == "a1" {
						return fmt.Errorf("the walk gave the value %q of a1", v)
					}
					return nil
				})
			} else {
				_, _, err = e.Get([]byte("a1"))
			}
			if !errors.Is(err, diskerr.ErrDataCorrupted) || b.count() != 1 || !errors.Is(e.fs.Err(), err) {
				t.Fatalf("the read of a changed value = %v with %d breaks, want corrupted data and one break", err, b.count())
			}
		})
	}
}

// flipByte changes the byte at off of the file at p of mem.
func flipByte(t testing.TB, mem *vfs.Mem, p string, off int64) {
	t.Helper()
	f, err := mem.OpenReadWrite(p)
	if err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 1)
	if _, err := f.ReadAt(b, off); err != nil {
		t.Fatal(err)
	}
	b[0] ^= 0x10
	if _, err := f.WriteAt(b, off); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestAReferenceToAValueFileThatTheStateDoesNotNameBreaksTheEngine adds a
// run whose first item of a key is a reference to a value file that the
// state does not name. A read of the key is a defect (SE-7): it breaks the
// engine with an error that has no mark of the disk.
func TestAReferenceToAValueFileThatTheStateDoesNotNameBreaksTheEngine(t *testing.T) {
	for _, walk := range []bool{false, true} {
		t.Run(fmt.Sprintf("walk %t", walk), func(t *testing.T) {
			b := &breaks{}
			e := mustOpen(t, options(vfs.NewMem(), testFixed(), b))
			addRun(t, e, []base.Item{
				{Key: []byte("a"), Kind: base.KindValue, Value: []byte("1")},
				{Key: []byte("b"), Kind: base.KindValueRef, Ref: base.ValueRef{File: 1, Size: 10}},
			})
			var err error
			if walk {
				err = e.Scan(all, func([]byte, []byte) error { return nil })
			} else {
				_, _, err = e.Get([]byte("b"))
			}
			if err == nil || !strings.Contains(err.Error(), "SE-7") || errors.Is(err, diskerr.ErrDataCorrupted) || errors.Is(err, diskerr.ErrWriteFailed) {
				t.Fatalf("a read of the reference = %v, want an error of a defect that names SE-7", err)
			}
			if b.count() != 1 || !errors.Is(e.fs.Err(), err) {
				t.Fatalf("the owner heard of %d breaks, and the engine keeps %v", b.count(), e.fs.Err())
			}
		})
	}
}

// TestADeleteOfAWholeGroupRemovesItsValueFilesAtTheFlush deletes the range
// of a whole group, as a dropped table does. The flush takes each value file
// of the group out of the state, and reads no file: with no snapshot open,
// the files leave the disk before the step returns. A snapshot that was open
// keeps them, and reads their values, until it closes. The value files of
// the other groups stay.
func TestADeleteOfAWholeGroupRemovesItsValueFilesAtTheFlush(t *testing.T) {
	for _, held := range []bool{false, true} {
		t.Run(fmt.Sprintf("held %t", held), func(t *testing.T) {
			mem := vfs.NewMem()
			f := valueFixed()
			f.ValueFileSizeTarget = 32
			e := mustOpen(t, options(mem, f, nil))
			a := sets(keysOf("a", 6), 'v', 8)
			c := sets(keysOf("c", 4), 'v', 8)
			mustWrite(t, e, "", append(a, c...)...)
			mustFlush(t, e)
			var group []base.FileName
			for _, vf := range valueFilesOf(e) {
				if vf.Smallest[0] == 'a' {
					group = append(group, vf.Name)
				}
			}
			if len(group) < 2 || len(valueFilesOf(e)) == len(group) {
				t.Fatalf("the flush wrote the value files %+v, want several of the group a and one of c", valueFilesOf(e))
			}
			var snap *Snapshot
			if held {
				snap = mustView(t, e)
			}
			mustWrite(t, e, "", delRange("a", "b"))
			if err := e.Freeze(); err != nil {
				t.Fatal(err)
			}
			if ran, err := e.Step(); err != nil || !ran {
				t.Fatalf("Step = %t, %v", ran, err)
			}
			for _, vf := range valueFilesOf(e) {
				if vf.Smallest[0] == 'a' || !vf.RangeDeleted.IsZero() {
					t.Fatalf("after the flush, the state has the value file %+v", vf)
				}
			}
			for _, name := range group {
				if onDisk(t, mem, name) != held {
					t.Fatalf("after the flush, the value file %s is on the disk: %t, want %t", name, !held, held)
				}
			}
			mustContain(t, e, bigValues(map[string]string{}, c...))
			if !held {
				return
			}
			mustContain(t, snap, bigValues(bigValues(map[string]string{}, a...), c...))
			if err := snap.Close(); err != nil {
				t.Fatal(err)
			}
			for _, name := range group {
				if onDisk(t, mem, name) {
					t.Fatalf("the value file %s stayed on the disk after the close of the snapshot", name)
				}
			}
		})
	}
}

// TestADeleteOfARangeInAGroupRecordsItsTimeOnTheValueFile deletes ranges
// that hold a part of the keys of a value file, and a range between its keys
// that deletes no value. The value file gets the time of the oldest range
// deletion that overlaps its keys, and keeps an older time. A value file
// whose keys the ranges do not overlap gets no time.
func TestADeleteOfARangeInAGroupRecordsItsTimeOnTheValueFile(t *testing.T) {
	o := options(vfs.NewMem(), valueFixed(), nil)
	c := o.Clock.(*TestClock)
	e := mustOpen(t, o)
	mustWrite(t, e, "", append(sets(keysOf("a", 4), 'v', 8), sets(keysOf("c", 4), 'v', 8)...)...)
	mustFlush(t, e)
	timeOfFile := func(prefix byte) string {
		for _, vf := range valueFilesOf(e) {
			if vf.Smallest[0] == prefix {
				if vf.RangeDeleted.IsZero() {
					return "none"
				}
				return vf.RangeDeleted.Sub(base.UptimeOrigin()).String()
			}
		}
		t.Fatalf("no value file of the group %c", prefix)
		return ""
	}
	c.Advance(1e9)
	// The range between a2 and a3 holds no key of the file, and overlaps
	// the range of its keys.
	mustWrite(t, e, "", delRange("a2x", "a3"))
	mustFlush(t, e)
	if got := timeOfFile('a'); got != "1s" || timeOfFile('c') != "none" {
		t.Fatalf("the value files have the times %s and %s, want 1s and none", got, timeOfFile('c'))
	}
	c.Advance(1e9)
	mustWrite(t, e, "", delRange("a3", "a4"))
	mustFlush(t, e)
	if got := timeOfFile('a'); got != "1s" {
		t.Fatalf("after a later range deletion, the value file has the time %s, want the older 1s", got)
	}
}

// valueRewriteState writes a value file of the 8 values a1 to a8, of 8 bytes
// each, in a run of level 0, and then replaces the keys of replaced with
// small values in a newer run. It returns the ID of the value file, the
// names of the data files, and the contents.
func valueRewriteState(t *testing.T, e *Engine, replaced ...string) (base.ValueFileID, []base.FileName, map[string]string) {
	t.Helper()
	ops := sets(keysOf("a", 8), 'v', 8)
	mustWrite(t, e, "", ops...)
	mustFlush(t, e)
	vfs := valueFilesOf(e)
	if len(vfs) != 1 || vfs[0].Values != 8 {
		t.Fatalf("the flush wrote the value files %+v, want one of 8 values", vfs)
	}
	want := bigValues(map[string]string{}, ops...)
	if len(replaced) > 0 {
		newer := sets(replaced, 's', 3)
		mustWrite(t, e, "", newer...)
		mustFlush(t, e)
		want = bigValues(want, newer...)
	}
	return vfs[0].ID, runNames(e.current(), 0), want
}

// TestTheRewriteOfAValueFileHasFourOutcomes rewrites a value file whose
// values are all live, half live, a few live, and none live, as RowRewrite
// and RowValue choose it. Each value that a newer run replaced is not live. Each
// outcome keeps the reads, and changes no data file. The estimate becomes
// the bytes of the live values, and the time of a range deletion goes.
func TestTheRewriteOfAValueFileHasFourOutcomes(t *testing.T) {
	for _, c := range []struct {
		name     string
		replaced []string
		row      Row
		// want is what the value file becomes: "kept", "copied",
		// "dissolved", or "removed".
		want  string
		bytes uint64
	}{
		{"each value live", nil, RowRewrite, "kept", 64},
		{"each value live, RowValue", nil, RowValue, "kept", 64},
		{"half live", keysOf("a", 4), RowValue, "copied", 32},
		{"two live, half of ValueSplitMin, RowValue", keysOf("a", 6), RowValue, "copied", 16},
		{"one live, RowValue", keysOf("a", 7), RowValue, "dissolved", 8},
		{"one live, RowRewrite", keysOf("a", 7), RowRewrite, "copied", 8},
		{"one live, RowUrgent", keysOf("a", 7), RowUrgent, "copied", 8},
		{"none live", keysOf("a", 8), RowValue, "removed", 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			mem := vfs.NewMem()
			e := mustOpen(t, options(mem, valueFixed(), nil))
			id, before, want := valueRewriteState(t, e, c.replaced...)
			old, _ := e.current().ValueFile(id)
			gen := e.current().Generation()
			if err := runValueRewrite(e, id, c.row); err != nil {
				t.Fatal(err)
			}
			cur := e.current()
			if cur.Generation() != gen+1 {
				t.Fatalf("the rewrite made the generation %d, want %d", cur.Generation(), gen+1)
			}
			after := runNames(cur, 0)
			nf, has := cur.ValueFile(id)
			switch c.want {
			case "kept":
				if !has || nf.Name != old.Name || nf.ReferencedBytes != c.bytes || !slices.Equal(after, before) {
					t.Fatalf("the value file is %+v, %t, and the data files %v, want the same file with the estimate %d", nf, has, after, c.bytes)
				}
			case "copied":
				if !has || nf.Name == old.Name || nf.ValueBytes != c.bytes || nf.ReferencedBytes != c.bytes || !slices.Equal(after, before) {
					t.Fatalf("the value file is %+v, %t, and the data files %v, want a new file of the ID with %d bytes, and the same data files", nf, has, after, c.bytes)
				}
				if onDisk(t, mem, old.Name) {
					t.Fatal("the old value file stayed on the disk")
				}
				vr, err := e.tables.valueReader(nf)
				if err != nil {
					t.Fatal(err)
				}
				if vr.Ordinals() != 8 || vr.Generation() != cur.Generation() {
					t.Fatalf("the copy has %d ordinals of the generation %d, want 8 of %d", vr.Ordinals(), vr.Generation(), cur.Generation())
				}
			case "dissolved":
				if has || onDisk(t, mem, old.Name) || len(after) != len(before)+1 || !slices.Equal(after[:len(before)], before) {
					t.Fatalf("the value file is %+v, %t, and the data files %v, want no value file and one new run", nf, has, after)
				}
				if got := kinds(t, e, "a8"); got[0] != "a8:value" {
					t.Fatalf("after the dissolve, the item of a8 is %v, want a value", got)
				}
			case "removed":
				if has || onDisk(t, mem, old.Name) || !slices.Equal(after, before) {
					t.Fatalf("the value file is %+v, %t, and the data files %v, want no value file and the same data files", nf, has, after)
				}
			}
			if has && !nf.RangeDeleted.IsZero() {
				t.Fatal("the rewrite kept the time of a range deletion")
			}
			if next := cur.NextValueFileID(); next != id+1 {
				t.Fatalf("the next ID is %d, want %d: a rewrite gives no new ID", next, id+1)
			}
			mustContain(t, e, want)
		})
	}
}

// TestTheRewriteClearsTheTimeOfAValueFileWithEachValueLive deletes a range
// between two keys of a value file, which deletes no value. The rewrite of
// RowRewrite finds each value live, writes no file, and takes the time away.
func TestTheRewriteClearsTheTimeOfAValueFileWithEachValueLive(t *testing.T) {
	o := options(vfs.NewMem(), valueFixed(), nil)
	c := o.Clock.(*TestClock)
	e := mustOpen(t, o)
	id, _, want := valueRewriteState(t, e)
	mustWrite(t, e, "", delRange("a2x", "a3"))
	mustFlush(t, e)
	vf, _ := e.current().ValueFile(id)
	if vf.RangeDeleted.IsZero() {
		t.Fatal("the range deletion gave the value file no time")
	}
	c.Advance(valueFixed().RewriteStartAge)
	if st := nextStep(e.current(), false, e.tick(), false, &e.fixed); st.kind != StepRewrite || st.row != RowRewrite {
		t.Fatalf("the next step is %v of %s, want the rewrite of the narrowed data file first", st.kind, st.row)
	}
	mustSteps(t, e)
	nf, _ := e.current().ValueFile(id)
	if nf.Name != vf.Name || !nf.RangeDeleted.IsZero() || nf.ReferencedBytes != 64 {
		t.Fatalf("after the steps, the value file is %+v, want the same file with no time", nf)
	}
	mustContain(t, e, want)
}

// TestAValueFileUnderHalfLiveIsRewrittenAndNoDataFileChanges writes a value
// file of 8 values, replaces 5 of them in a newer run, and merges level 0.
// The merge lowers the estimate under half of the bytes of the file, and the
// order of the steps then rewrites it by RowValue: the 3 live values, 24
// bytes, are not under half of ValueSplitMin, so they go into a new value
// file of the same ID. The names of the data files stay the same.
func TestAValueFileUnderHalfLiveIsRewrittenAndNoDataFileChanges(t *testing.T) {
	mem := vfs.NewMem()
	e := mustOpen(t, options(mem, mergeValueFixed(), nil))
	ops := sets(keysOf("a", 8), 'v', 8)
	mustWrite(t, e, "", ops...)
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	if ran, err := e.Step(); err != nil || !ran {
		t.Fatalf("Step = %t, %v", ran, err)
	}
	newer := sets(keysOf("a", 5), 's', 3)
	mustWrite(t, e, "", newer...)
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if ran, err := e.Step(); err != nil || !ran {
			t.Fatalf("Step = %t, %v", ran, err)
		}
	}
	if len(e.current().Runs(0)) != 0 {
		t.Fatal("the flush and the merge did not run")
	}
	vf := valueFilesOf(e)[0]
	if vf.ReferencedBytes != 24 || vf.ValueBytes != 64 {
		t.Fatalf("after the merge, the value file is %+v, want the estimate 24 of 64 bytes", vf)
	}
	data := dataFiles(t, mem)
	st := nextStep(e.current(), false, e.tick(), false, &e.fixed)
	if st.kind != StepRewriteValue || st.row != RowValue || st.value != vf.ID {
		t.Fatalf("the next step is %v of %s, want the rewrite of the value file %d by %s", st.kind, st.row, vf.ID, RowValue)
	}
	if n := mustSteps(t, e); n != 1 {
		t.Fatalf("the engine ran %d steps, want the rewrite", n)
	}
	if got := dataFiles(t, mem); !slices.Equal(got, data) {
		t.Fatalf("the rewrite of the value file changed the data files from %v to %v", data, got)
	}
	nf := valueFilesOf(e)[0]
	if nf.ID != vf.ID || nf.Name == vf.Name || nf.Values != 3 || nf.ReferencedBytes != 24 {
		t.Fatalf("after the rewrite, the value file is %+v, want a copy of 3 values with the same ID", nf)
	}
	mustContain(t, e, bigValues(bigValues(map[string]string{}, ops...), newer...))
}

// TestTheRewriteOfAValueFileTheStateDoesNotHoldBreaksTheEngine runs the
// rewrite of an ID that the state does not hold, which is a defect.
func TestTheRewriteOfAValueFileTheStateDoesNotHoldBreaksTheEngine(t *testing.T) {
	b := &breaks{}
	e := mustOpen(t, options(vfs.NewMem(), valueFixed(), b))
	err := runValueRewrite(e, 9, RowValue)
	if err == nil || !strings.Contains(err.Error(), "no such value file") || errors.Is(err, diskerr.ErrDataCorrupted) || b.count() != 1 {
		t.Fatalf("the rewrite of a missing value file = %v with %d breaks, want a defect and one break", err, b.count())
	}
}

// TestALiveReferenceWithAnotherChecksumBreaksTheRewrite adds a newer run
// whose item of a key of a value file refers to the ID and the ordinal of
// its value, with another checksum. The rewrite of the value file finds it,
// and breaks the engine with a defect.
func TestALiveReferenceWithAnotherChecksumBreaksTheRewrite(t *testing.T) {
	b := &breaks{}
	e := mustOpen(t, options(vfs.NewMem(), valueFixed(), b))
	id, _, _ := valueRewriteState(t, e)
	ref := firstItem(t, e, "a3").Ref
	ref.Checksum++
	addRun(t, e, []base.Item{{Key: []byte("a3"), Kind: base.KindValueRef, Ref: ref}})
	err := runValueRewrite(e, id, 7)
	if err == nil || !strings.Contains(err.Error(), "the checksum") || errors.Is(err, diskerr.ErrDataCorrupted) || b.count() != 1 {
		t.Fatalf("the rewrite = %v with %d breaks, want a defect that names the checksum, and one break", err, b.count())
	}
}

// TestAGroupOutsideTheKeyBreaksTheFlush opens the engine with a function of
// the groups that gives a length longer than the key. The flush of a large
// value is a defect of the owner, and breaks the engine.
func TestAGroupOutsideTheKeyBreaksTheFlush(t *testing.T) {
	b := &breaks{}
	o := options(vfs.NewMem(), valueFixed(), b)
	o.Group = func(key []byte) int { return len(key) + 1 }
	e := mustOpen(t, o)
	mustWrite(t, e, "", set("a1", big("a1", 'v', 8)))
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	_, err := e.Step()
	if err == nil || !strings.Contains(err.Error(), "group") || b.count() != 1 {
		t.Fatalf("the flush = %v with %d breaks, want the error of the group and one break", err, b.count())
	}
}

// TestTwoValueFilesOfOneGroupInOneStepFollowTheKeys flushes a group that
// fills three value files of 64 bytes, and checks that the keys of each file
// come after the keys of the one before it, so that the IDs follow the keys.
func TestTwoValueFilesOfOneGroupInOneStepFollowTheKeys(t *testing.T) {
	f := valueFixed()
	f.ValueFileSizeTarget = 64
	e := mustOpen(t, options(vfs.NewMem(), f, nil))
	mustWrite(t, e, "", sets(keysOf("a", 9), 'v', 8)...)
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	if ran, err := e.Step(); err != nil || !ran {
		t.Fatalf("Step = %t, %v", ran, err)
	}
	vfs := valueFilesOf(e)
	if len(vfs) != 3 {
		t.Fatalf("the flush wrote %d value files, want 3", len(vfs))
	}
	for i := 1; i < len(vfs); i++ {
		if vfs[i].ID != vfs[i-1].ID+1 || bytes.Compare(vfs[i].Smallest, vfs[i-1].Largest) <= 0 {
			t.Fatalf("the value file %+v does not follow %+v", vfs[i], vfs[i-1])
		}
	}
}

// TestRowValueDissolvesASmallValueFileWithEachValueLive cuts each value of a
// group into a value file of its own. Each such file holds 8 bytes, all
// live, which is under half of ValueSplitMin, so RowValue takes it. The
// rewrite dissolves it, also with each value live: a rewrite that wrote
// nothing would leave the file under half of ValueSplitMin, and RowValue
// would take it again with no end. The steps end with no value file.
func TestRowValueDissolvesASmallValueFileWithEachValueLive(t *testing.T) {
	f := valueFixed()
	f.ValueFileSizeTarget = 8
	f.Level0RunsMax = 16
	e := mustOpen(t, options(vfs.NewMem(), f, nil))
	ops := sets(keysOf("a", 4), 'v', 8)
	mustWrite(t, e, "", ops...)
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	if ran, err := e.Step(); err != nil || !ran {
		t.Fatalf("Step = %t, %v", ran, err)
	}
	if n := len(valueFilesOf(e)); n != 4 {
		t.Fatalf("the flush wrote %d value files, want 4", n)
	}
	if n := mustSteps(t, e); n != 4 {
		t.Fatalf("the engine ran %d steps, want 4 rewrites", n)
	}
	if n := len(valueFilesOf(e)); n != 0 || len(e.current().Runs(0)) != 5 {
		t.Fatalf("after the rewrites, the state has %d value files and %d runs, want none and 5", n, len(e.current().Runs(0)))
	}
	mustContain(t, e, bigValues(map[string]string{}, ops...))
}
