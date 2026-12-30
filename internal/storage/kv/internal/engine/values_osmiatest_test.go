//go:build osmiatest

package engine

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/datafile"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
)

// flushOnce writes the batch ops, freezes the active memtable, and runs one
// step: its flush.
func flushOnce(t *testing.T, e *Engine, ops ...memtable.Op) {
	t.Helper()
	mustWrite(t, e, "", ops...)
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	if ran, err := e.Step(); err != nil || !ran {
		t.Fatalf("Step = %t, %v", ran, err)
	}
}

// twoValueFiles writes the keys a1 to a4 in two flushes, each into a value
// file: the value file 1 of the older run, whose values are no longer live,
// and the value file 2 of the newer run. It returns the contents.
func twoValueFiles(t *testing.T, e *Engine) map[string]string {
	t.Helper()
	older, newer := sets(keysOf("a", 4), 'v', 8), sets(keysOf("a", 4), 'w', 8)
	flushOnce(t, e, older...)
	flushOnce(t, e, newer...)
	if len(valueFilesOf(e)) != 2 || len(e.current().Runs(0)) != 2 {
		t.Fatalf("the two flushes made the value files %+v and %d runs, want 2 of each", valueFilesOf(e), len(e.current().Runs(0)))
	}
	return bigValues(map[string]string{}, newer...)
}

// mergeAfterRemove removes the value file of the older run, whose values are
// not live, and then merges level 0. The merge keeps the newer reference of
// each key, so each first reference names a value of the state.
func mergeAfterRemove(t *testing.T) error {
	e := mustOpen(t, options(vfs.NewMem(), mergeValueFixed(), nil))
	want := twoValueFiles(t, e)
	if err := runValueRewrite(e, 1, 7); err != nil {
		t.Fatal(err)
	}
	if _, ok := e.current().ValueFile(1); ok {
		t.Fatal("the rewrite of the value file 1, with no live value, kept it")
	}
	if err := stepOnce(e); err != nil {
		return fmt.Errorf("the merge of level 0: %w", err)
	}
	return checkContents(e, want)
}

func TestAMergeKeepsTheNewestReferenceOfAKey(t *testing.T) {
	if err := mergeAfterRemove(t); err != nil {
		t.Fatal(err)
	}
}

// TestTheCheckOfTheReferencesFindsAMergeThatPutsAnOlderItemAbove turns on a
// merge that keeps the item of the oldest source of a key. The references
// of the older run come first again, and name the value file that the
// rewrite removed. The check of the references after the step finds it
// (SE-7), with the check of the reads off.
func TestTheCheckOfTheReferencesFindsAMergeThatPutsAnOlderItemAbove(t *testing.T) {
	withDefect(t, &mergeKeepsOlder)
	withDefect(t, &noReadCheck)
	if err := mergeAfterRemove(t); err == nil || !strings.Contains(err.Error(), "SE-7") {
		t.Fatalf("the merge that keeps the older items = %v, want the break of SE-7", err)
	}
}

// rewriteNewer rewrites the value file of the newer run of twoValueFiles,
// whose values are each live, by RowRewrite: the rewrite keeps it.
func rewriteNewer(t *testing.T) error {
	e := mustOpen(t, options(vfs.NewMem(), valueFixed(), nil))
	want := twoValueFiles(t, e)
	if err := runValueRewrite(e, 2, RowRewrite); err != nil {
		return err
	}
	if _, ok := e.current().ValueFile(2); !ok {
		return fmt.Errorf("the rewrite removed the value file 2, whose values are live")
	}
	return checkContents(e, want)
}

func TestTheRewriteOfAValueFileKeepsTheValuesThatTheirKeysFindFirst(t *testing.T) {
	if err := rewriteNewer(t); err != nil {
		t.Fatal(err)
	}
}

// TestTheCheckOfTheReferencesFindsALivenessCheckOfTheOldestItem turns on a
// rewrite of a value file that takes the item of each key in its oldest
// place. The values of the newer value file look not live, and the rewrite
// removes it. The check of the references after the step finds it (SE-7),
// with the check of the reads off.
func TestTheCheckOfTheReferencesFindsALivenessCheckOfTheOldestItem(t *testing.T) {
	withDefect(t, &liveFromOldest)
	withDefect(t, &noReadCheck)
	if err := rewriteNewer(t); err == nil || !strings.Contains(err.Error(), "SE-7") {
		t.Fatalf("the rewrite with the liveness of the oldest item = %v, want the break of SE-7", err)
	}
}

// TestNoFileHoldsTheValuesOfADeletedRangeOfAGroupAfterTheTime checks SE-8
// for large values. Keys of the group m with marker bytes, and their values
// with marker bytes, go into value files with other keys of the group. A
// delete of their range, inside the group, flushes: a value file that the
// range holds whole leaves the disk when the step returns, and the value
// file that it holds in part gets the time. With no other write, the clock
// advances: a file still holds the bytes just before RewriteStartAge, and
// after it no file of the directory holds them.
func TestNoFileHoldsTheValuesOfADeletedRangeOfAGroupAfterTheTime(t *testing.T) {
	if err := deletedValuesLeave(t); err != nil {
		t.Fatal(err)
	}
}

// TestTheTestOfSE8FindsAFlushThatRecordsNoTimeOnAValueFile turns on a flush
// that records no time on a value file whose keys its range deletions hold
// in part. No step rewrites that value file, and it keeps the deleted
// values.
func TestTheTestOfSE8FindsAFlushThatRecordsNoTimeOnAValueFile(t *testing.T) {
	withDefect(t, &noValueTimes)
	if err := deletedValuesLeave(t); err == nil {
		t.Fatal("the test of SE-8 passed a flush that records no time on a value file")
	}
}

// deletedValuesLeave runs the steps of the test of SE-8 for large values,
// and returns an error when a file holds the bytes of the deleted range
// after the time.
func deletedValuesLeave(t *testing.T) error {
	t.Helper()
	mem := vfs.NewMem()
	f := valueFixed()
	o := options(mem, f, nil)
	c := o.Clock.(*TestClock)
	e := mustOpen(t, o)
	// A value of 16 bytes has a record of 32 bytes, so a value file of 128
	// bytes holds 4 values: m0, m1, and two keys of the range; then four keys
	// of the range; then the last key of the range and m\xff.
	kept := []memtable.Op{set("m0", big("m0", 'k', 16)), set("m1", big("m1", 'k', 16)), set("m\xff", big("m\xff", 'k', 16))}
	ops := append([]memtable.Op{}, kept...)
	for i := range 7 {
		ops = append(ops, set(fmt.Sprintf("m%s%d", marker, i), marker+"value"+string(rune('0'+i))))
	}
	flushOnce(t, e, ops...)
	vfs := valueFilesOf(e)
	if len(vfs) != 3 {
		t.Fatalf("the flush wrote the value files %+v, want 3", vfs)
	}
	whole := vfs[1].Name
	if got := filesWith(t, mem); len(got) != len(e.current().Files())+1 {
		t.Fatalf("the scan of the bytes found the marker in %q, want each data file, each value file, and the manifest", got)
	}

	// The delete waits in its memtable until the freeze. The flush stamps
	// the value file with the time of the Write.
	start := c.WallNow().Time()
	mustWrite(t, e, "", delRange("m"+marker, "m"+marker+"\xff"))
	c.Advance(30 * time.Minute)
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	if ran, err := e.Step(); err != nil || !ran {
		t.Fatalf("Step = %t, %v", ran, err)
	}
	if onDisk(t, mem, whole) {
		t.Fatal("the value file that the range held whole stayed on the disk after the flush step")
	}
	if got := filesWith(t, mem); len(got) == 0 {
		t.Fatal("after the flush, no file holds the marker: the test checks nothing")
	}
	c.Set(start.Add(f.RewriteStartAge - time.Nanosecond))
	if n := mustSteps(t, e); n != 0 || len(filesWith(t, mem)) == 0 {
		t.Fatalf("before RewriteStartAge, the engine ran %d steps, and the files with the marker are gone: %t", n, len(filesWith(t, mem)) == 0)
	}
	c.Set(start.Add(f.RewriteStartAge))
	mustSteps(t, e)
	if got := filesWith(t, mem); len(got) > 0 {
		return fmt.Errorf("after the rewrites, the files %q hold the marker", got)
	}
	// The data directory keeps deleted data 24 hours at most.
	c.Set(start.Add(24 * time.Hour))
	mustSteps(t, e)
	if got := filesWith(t, mem); len(got) > 0 {
		return fmt.Errorf("24 hours after the delete of the range, the files %q hold the marker", got)
	}
	return checkContents(e, bigValues(map[string]string{}, kept...))
}

// referenced returns the bytes of the values of the value files of the
// state s that a value reference in a slice of s names, each value once.
func referenced(t *testing.T, e *Engine, s *manifest.State) uint64 {
	t.Helper()
	seen := map[base.ValueRef]bool{}
	var n uint64
	for level := range manifest.NumLevels {
		for _, r := range s.Runs(level) {
			it := &runIter{e: e, run: r, bounds: allKeys, cache: datafile.FillCache{}}
			for ok := it.First(); ok; ok = it.Next() {
				item := it.Item()
				if item.Kind != base.KindValueRef || seen[item.Ref] {
					continue
				}
				f, ok := s.ValueFile(item.Ref.File)
				if !ok {
					continue
				}
				vr, err := e.tables.valueReader(f)
				if err != nil {
					t.Fatal(err)
				}
				if en, ok := vr.Lookup(item.Ref.Ordinal); ok && en.Ref == item.Ref {
					seen[item.Ref] = true
					n += item.Ref.Size
				}
			}
			if err := it.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
	return n
}

// TestTheNumberOfValueFilesStaysUnderTheBound writes, replaces, and deletes
// large values of three groups for many rounds, with merges, deletes of
// keys, and deletes of ranges in a group and of whole groups. After each
// round, the clock passes RewriteStartAge and the steps run until none is
// left. Then the number of the value files is not more than the bytes of the
// values that the references of the state name, divided by half of
// ValueSplitMin: the rewrites of RowValue remove the smaller value files.
func TestTheNumberOfValueFilesStaysUnderTheBound(t *testing.T) {
	stats, err := valueFilesBound(t)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("the rounds: %s", stats)
}

// TestTheBoundFindsAnOrderWithoutRowValue takes RowValue out of the order of
// the steps. The value files with few live values stay, and their number
// passes the bound.
func TestTheBoundFindsAnOrderWithoutRowValue(t *testing.T) {
	withDefect(t, &noValueRow)
	if _, err := valueFilesBound(t); err == nil {
		t.Fatal("the bound of the number of the value files held with no RowValue")
	}
}

// valueFilesBound runs the rounds of the test of the bound, and returns an
// error at the first round whose value files pass it.
func valueFilesBound(t *testing.T) (string, error) {
	t.Helper()
	f := mergeValueFixed()
	f.ValueFileSizeTarget = 64
	o := options(vfs.NewMem(), f, nil)
	c := o.Clock.(*TestClock)
	e := mustOpen(t, o)
	rows := map[Row]int{}
	setHook(t, &onValue, func(s valueStats) { rows[s.row]++ })
	rng := rand.New(rand.NewPCG(5, 6))
	half := uint64(f.ValueSplitMin / 2)
	most := 0
	for round := range 60 {
		var ops []memtable.Op
		for range 14 {
			k := fmt.Sprintf("%c%02d", "abc"[rng.IntN(3)], rng.IntN(20))
			if rng.IntN(4) == 0 {
				ops = append(ops, del(k))
				continue
			}
			ops = append(ops, set(k, big(k, byte('a'+round%26), 8+rng.IntN(24))))
		}
		switch rng.IntN(8) {
		case 0:
			g := "abc"[rng.IntN(3)]
			ops = append(ops, delRange(string(g), string(g+1)))
		case 1, 2:
			g := "abc"[rng.IntN(3)]
			lo := rng.IntN(20)
			ops = append(ops, delRange(fmt.Sprintf("%c%02d", g, lo), fmt.Sprintf("%c%02d", g, lo+1+rng.IntN(6))))
		}
		mustWrite(t, e, "", ops...)
		mustFlush(t, e)
		c.Advance(f.RewriteStartAge)
		mustSteps(t, e)
		n := len(valueFilesOf(e))
		most = max(most, n)
		if ref := referenced(t, e, e.current()); uint64(n)*half > ref {
			return "", fmt.Errorf("after the round %d, the state has %d value files, and its references name %d bytes: more than one file for each %d bytes", round, n, ref, half)
		}
	}
	stats := fmt.Sprintf("at most %d value files at once, the rewrites of each row %v", most, rows)
	if most < 3 || rows[RowValue] == 0 {
		return "", fmt.Errorf("the rounds are too small to check the bound: %s", stats)
	}
	return stats, nil
}

// TestAFlushOvertakesTheCheckOfTheValuesOfARewrite runs the rewrite of a
// value file of 8 values, 2 of them live, as RowValue chooses it. The
// rewrite checks the liveness of the values without the lock of the steps,
// and a hook writes, freezes, and flushes a batch meanwhile: the flush runs
// at once. When the batch replaces the value of a7, the rewrite looks up the
// keys of the live values again in the state after the flush: one value is
// live, under half of ValueSplitMin, so the rewrite dissolves it into a run
// of level 0 after the run of the flush, and the reads keep the newer value
// of a7. When the batch deletes the range of each key of the value file,
// the state after the flush has no such value file, and the rewrite ends
// with no change. The checks of the step pass (SE-3, SE-7).
func TestAFlushOvertakesTheCheckOfTheValuesOfARewrite(t *testing.T) {
	for _, c := range []struct {
		name    string
		batch   []memtable.Op
		outcome string
	}{
		{"a write of a live key", []memtable.Op{set("a7", "new")}, "dissolved"},
		{"a delete of the range of the file", []memtable.Op{delRange("a", "b")}, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := mustOpen(t, options(vfs.NewMem(), valueFixed(), nil))
			id, _, want := valueRewriteState(t, e, keysOf("a", 6)...)
			want = bigValues(want, c.batch...)
			if c.outcome == "" {
				want = map[string]string{}
			}
			var flushed []bool
			setHook(t, &onLiveScanned, func() {
				mustWrite(t, e, "", c.batch...)
				if err := e.Freeze(); err != nil {
					t.Fatal(err)
				}
				ran, err := e.Step()
				if err != nil {
					t.Fatal(err)
				}
				flushed = append(flushed, ran)
			})
			var outcomes []string
			setHook(t, &onValue, func(s valueStats) { outcomes = append(outcomes, s.outcome.String()) })
			runs := len(e.current().Runs(0))
			if err := runValueRewrite(e, id, RowValue); err != nil {
				t.Fatal(err)
			}
			if len(flushed) != 1 || !flushed[0] {
				t.Fatalf("the hook ran a step %d times: %v, want the flush once", len(flushed), flushed)
			}
			want0 := []string{}
			if c.outcome != "" {
				want0 = []string{c.outcome}
			}
			if !slices.Equal(outcomes, want0) {
				t.Fatalf("the rewrite ended with %v, want %v", outcomes, want0)
			}
			if got := len(valueFilesOf(e)); got != 0 {
				t.Fatalf("after the rewrite, the state has %d value files, want none", got)
			}
			if c.outcome != "" && len(e.current().Runs(0)) != runs+2 {
				t.Fatalf("level 0 has %d runs, want the %d runs before, the run of the flush, and the run of the rewrite", len(e.current().Runs(0)), runs)
			}
			mustContain(t, e, want)
		})
	}
}

// TestFlushesThatFillLevel0StopTheDissolveOfARewrite runs the rewrite of a
// value file of 8 values, 1 of them live, as RowValue chooses it, with
// level 0 one run under Level0RunsMax. The rewrite checks the liveness of
// the values without the lock of the steps, and a hook flushes batches
// meanwhile until level 0 has Level0RunsMax runs. The one live value is
// under half of ValueSplitMin, so the rewrite would dissolve it into a new
// run of level 0: it ends with no change instead, and level 0 keeps
// Level0RunsMax runs. The value file stays, and the reads keep each value.
func TestFlushesThatFillLevel0StopTheDissolveOfARewrite(t *testing.T) {
	f := valueFixed()
	f.Level0RunsMax = 4
	e := mustOpen(t, options(vfs.NewMem(), f, nil))
	id, _, want := valueRewriteState(t, e, keysOf("a", 7)...)
	if got := len(e.current().Runs(0)); int64(got) >= f.Level0RunsMax {
		t.Fatalf("before the rewrite, level 0 has %d runs, want fewer than %d", got, f.Level0RunsMax)
	}
	var flushes int
	setHook(t, &onLiveScanned, func() {
		for i := 0; int64(len(e.current().Runs(0))) < f.Level0RunsMax; i++ {
			flushOnce(t, e, set(fmt.Sprintf("b%d", i), "v"))
			want[fmt.Sprintf("b%d", i)] = "v"
			flushes++
		}
	})
	var outcomes []string
	setHook(t, &onValue, func(s valueStats) { outcomes = append(outcomes, s.outcome.String()) })
	if err := runValueRewrite(e, id, RowValue); err != nil {
		t.Fatal(err)
	}
	if flushes == 0 {
		t.Fatal("the hook ran no flush")
	}
	if got := len(e.current().Runs(0)); int64(got) != f.Level0RunsMax {
		t.Fatalf("after the rewrite, level 0 has %d runs, want Level0RunsMax, %d", got, f.Level0RunsMax)
	}
	if len(outcomes) != 0 {
		t.Fatalf("the rewrite ended with %v, want no change", outcomes)
	}
	if got := valueFilesOf(e); len(got) != 1 || got[0].ID != id {
		t.Fatalf("after the rewrite, the state has the value files %+v, want the value file %d", got, id)
	}
	mustContain(t, e, want)
}
