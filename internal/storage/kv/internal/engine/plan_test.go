package engine

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// spaceFS is a vfs.FS whose disk has the free space that the test sets. Its
// Statfs can also fail, or have no support.
type spaceFS struct {
	vfstest.HookFS
	mu          sync.Mutex
	avail       uint64
	err         error
	unsupported bool
}

func newSpaceFS(avail uint64) *spaceFS {
	s := &spaceFS{avail: avail}
	s.HookFS = vfstest.HookFS{Base: vfs.NewMem(), OnStatfs: s.statfs}
	return s
}

func (s *spaceFS) statfs(vfs.FS, string) (vfs.DiskSpace, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.unsupported:
		return vfs.DiskSpace{}, errors.ErrUnsupported
	case s.err != nil:
		return vfs.DiskSpace{}, s.err
	}
	return vfs.DiskSpace{Total: 1 << 40, Avail: s.avail}, nil
}

func (s *spaceFS) set(avail uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.avail = avail
}

// TestStepIfRoomRunsNoStepWithoutRoom freezes a memtable on a disk with less
// free space than its flush may write. StepIfRoom runs no step, writes
// nothing, and does not break the engine. With the room, the flush runs, and
// writes at most the bytes that it may write. A disk whose file system
// cannot read its free space has room.
func TestStepIfRoomRunsNoStepWithoutRoom(t *testing.T) {
	fsys := newSpaceFS(0)
	e := mustOpen(t, options(fsys, testFixed(), nil))
	for i := range 40 {
		mustWrite(t, e, fmt.Sprintf("r%d", i), set(fmt.Sprintf("key %03d", i), "value"))
	}
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	r, err := e.StepIfRoom()
	if err != nil || !r.NoRoom || r.Ran() || r.Kind != StepFlush || r.Row != RowFlush || r.MayWrite <= 0 {
		t.Fatalf("StepIfRoom with no free space = %+v, %v, want a flush that did not run", r, err)
	}
	if got := dataFiles(t, fsys); len(got) != 0 || e.fs.Err() != nil {
		t.Fatalf("the step that did not run left the data files %v and the error %v", got, e.fs.Err())
	}
	fsys.set(uint64(r.MayWrite) - 1)
	if r2, err := e.StepIfRoom(); err != nil || !r2.NoRoom || r2.MayWrite != r.MayWrite {
		t.Fatalf("StepIfRoom with one byte less than the step may write = %+v, %v, want no step", r2, err)
	}
	fsys.set(uint64(r.MayWrite))
	r, err = e.StepIfRoom()
	if err != nil || !r.Ran() || r.Kind != StepFlush || r.Written == 0 || r.Written > uint64(r.MayWrite) || r.Files == 0 || r.Read != 0 {
		t.Fatalf("StepIfRoom with room = %+v, %v, want a flush that wrote at most %d bytes", r, err, r.MayWrite)
	}
	mustWrite(t, e, "last", set("z", "1"))
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	fsys.mu.Lock()
	fsys.unsupported = true
	fsys.mu.Unlock()
	if r, err := e.StepIfRoom(); err != nil || !r.Ran() {
		t.Fatalf("StepIfRoom on a file system that cannot read its free space = %+v, %v, want a step", r, err)
	}
}

// TestStepIfRoomWhileRunsOnlyTheStepsOfItsSide puts a merge of level 0 and
// a frozen memtable before the engine. The side of the frozen memtable runs
// the flush and not the merge, and the other side the merge and not the
// flush.
func TestStepIfRoomWhileRunsOnlyTheStepsOfItsSide(t *testing.T) {
	f := testFixed()
	f.Level0MergeRuns = 2
	e := mustOpen(t, options(vfs.NewMem(), f, nil))
	step := func(frozen bool, want StepKind) {
		t.Helper()
		r, err := e.StepIfRoomWhile(frozen)
		if err != nil || r.Kind != want || (want != StepNone) != r.Ran() {
			t.Fatalf("StepIfRoomWhile(%t) = %+v, %v, want %v", frozen, r, err, want)
		}
	}
	for i := range 2 {
		mustWrite(t, e, fmt.Sprintf("r%d", i), set(fmt.Sprintf("key %d", i), "value"))
		if err := e.Freeze(); err != nil {
			t.Fatal(err)
		}
		step(false, StepNone)
		step(true, StepFlush)
	}
	mustWrite(t, e, "r2", set("key 2", "value"))
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	step(false, StepNone)
	step(true, StepFlush)
	step(true, StepNone)
	step(false, StepMergeLevel0)
}

// TestAFailedReadOfTheFreeSpaceBreaksTheEngine makes the read of the free
// space fail. StepIfRoom breaks the engine with the mark of a failed read.
func TestAFailedReadOfTheFreeSpaceBreaksTheEngine(t *testing.T) {
	fsys := newSpaceFS(1 << 40)
	fsys.err = syscall.EIO
	var b breaks
	e := mustOpen(t, options(fsys, testFixed(), &b))
	mustWrite(t, e, "r", set("a", "1"))
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	_, err := e.StepIfRoom()
	if !errors.Is(err, diskerr.ErrDataCorrupted) || !errors.Is(err, syscall.EIO) || b.count() != 1 {
		t.Fatalf("StepIfRoom with a failed read of the free space returned %v, and OnBroken ran %d times, want a broken engine", err, b.count())
	}
}

// TestPlanGivesTheUrgentStepsAndTheTimeOfTheNextRewrite follows the plan of
// a data file that a range deletion narrows: the flush is urgent, then there
// is no step until the rewrite starts at RewriteStartAge, which is not
// urgent, and becomes urgent at RewriteUrgentAge.
func TestPlanGivesTheUrgentStepsAndTheTimeOfTheNextRewrite(t *testing.T) {
	f := testFixed()
	e := mustOpen(t, options(vfs.NewMem(), f, nil))
	c := clockOf(e)
	plan := func(when string, want Plan) {
		t.Helper()
		p, err := e.Plan()
		if err != nil || p != want {
			t.Fatalf("%s, Plan = %+v, %v, want %+v", when, p, err, want)
		}
	}
	plan("on an empty engine", Plan{})
	t0 := base.UptimeOrigin()
	mustWrite(t, e, "r1", set("a", "1"), set("b", "1"), set("c", "1"))
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	plan("with a frozen memtable", Plan{Kind: StepFlush, Urgent: true, Frozen: true})
	mustSteps(t, e)
	oldDeadline := t0.Add(f.OldVersionRewriteStartAge)
	mustWrite(t, e, "r2", delRange("b", "bb"))
	deleted := t0.Add(c.Now().Sub(Start))
	plan("with a range deletion in the active memtable", Plan{Rewrite: oldDeadline})
	// The flush stamps the narrowed file with the time of the Write, not of
	// the flush.
	c.Advance(time.Minute)
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	plan("with a frozen memtable of a range deletion", Plan{Kind: StepFlush, Urgent: true, Frozen: true, Rewrite: oldDeadline})
	mustSteps(t, e)
	start := deleted.Add(f.RewriteStartAge)
	plan("after the flush that narrowed the data file", Plan{Rewrite: start})
	c.Set(Start.Add(start.Sub(t0)))
	plan("at the time to start the rewrite", Plan{Kind: StepRewrite, Rewrite: start})
	c.Advance(f.RewriteUrgentAge - f.RewriteStartAge)
	plan("at the urgent time", Plan{Kind: StepRewrite, Urgent: true, Rewrite: start})
	if n := mustSteps(t, e); n != 1 {
		t.Fatalf("the steps after the urgent time were %d, want the rewrite", n)
	}
	plan("after the rewrite", Plan{Rewrite: start.Add(f.RewriteUrgentAge - f.RewriteStartAge + f.OldVersionRewriteStartAge)})
}

// TestAWriteWakesTheOwnerWhenItFreezes counts the calls of Wake: a Write
// calls it only when it freezes the active memtable, also with a delete of
// a range, and each Freeze and Flush calls it.
func TestAWriteWakesTheOwnerWhenItFreezes(t *testing.T) {
	f := testFixed()
	f.MemtableSize = 64 << 10
	o := options(vfs.NewMem(), f, nil)
	wakes := 0
	o.Wake = func() { wakes++ }
	e := mustOpen(t, o)
	value := string(make([]byte, 1000))
	i := 0
	for e.versions.frozen == nil {
		if wakes != 0 {
			t.Fatalf("%d Writes that froze no memtable woke the owner %d times", i, wakes)
		}
		mustWrite(t, e, "", set(fmt.Sprintf("key %05d", i), value))
		i++
	}
	if wakes != 1 {
		t.Fatalf("the Write that froze the full memtable woke the owner %d times, want once", wakes)
	}
	mustSteps(t, e)
	mustWrite(t, e, "", delRange("a", "b"))
	if wakes != 1 || e.versions.frozen != nil {
		t.Fatalf("after a Write with a delete of a range, Wake ran %d times, want once, and the memtable froze: %t", wakes, e.versions.frozen != nil)
	}
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	if wakes != 2 {
		t.Fatalf("after a Freeze, Wake ran %d times, want 2", wakes)
	}
	mustSteps(t, e)
	// A Freeze that runs while a Write inserts its batch asks for a freeze
	// that the end of the Write runs. That Write wakes the owner.
	e.versions.mu.Lock()
	e.versions.freezeWanted = true
	e.versions.mu.Unlock()
	mustWrite(t, e, "", set("after", "1"))
	if e.versions.frozen == nil || wakes != 3 {
		t.Fatalf("after a Write that ran the freeze that a Freeze asked for, the frozen memtable is %v and Wake ran %d times, want a frozen memtable and 3", e.versions.frozen, wakes)
	}
}

// TestAWriteThatWaitsForAFlushTellsTheOwner fills the active memtable while
// a frozen memtable waits. The next Write waits, and OnStall hears of the
// start and of the end of the wait. The test runs in a bubble, so that the
// Write waits in a goroutine of the bubble.
func TestAWriteThatWaitsForAFlushTellsTheOwner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := testFixed()
		f.MemtableSize = 16 << 10
		o := options(vfs.NewMem(), f, nil)
		var mu sync.Mutex
		starts, ends := 0, 0
		o.OnStall = func() func() {
			mu.Lock()
			starts++
			mu.Unlock()
			return func() {
				mu.Lock()
				ends++
				mu.Unlock()
			}
		}
		e := mustOpen(t, o)
		value := string(make([]byte, 1000))
		i := 0
		for e.versions.frozen == nil || !e.versions.active.m.Full() {
			mustWrite(t, e, "", set(fmt.Sprintf("key %05d", i), value))
			i++
		}
		done := make(chan error, 1)
		go func() { done <- e.Write([]memtable.Op{set("last", "1")}, nil) }()
		synctest.Wait()
		mu.Lock()
		s, n := starts, ends
		mu.Unlock()
		if s != 1 || n != 0 {
			t.Fatalf("while the Write waits, OnStall started %d times and ended %d times, want 1 and 0", s, n)
		}
		mustSteps(t, e)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		defer mu.Unlock()
		if starts != 1 || ends != 1 {
			t.Fatalf("after the Write, OnStall started %d times and ended %d times, want 1 and 1", starts, ends)
		}
	})
}

// TestStatsCountTheState checks the numbers of Stats against the state and
// the directory: the files, the runs, the manifest, the range deletions,
// the extra slices, the files that wait for their rewrite, and the pinned
// memory of a snapshot.
func TestStatsCountTheState(t *testing.T) {
	fsys := vfs.NewMem()
	e := mustOpen(t, options(fsys, testFixed(), nil))
	st, err := e.Stats()
	if err != nil || st.DataFiles != 0 || st.Level0Runs != 0 || st.MemtableBytes <= 0 || st.ManifestBytes <= 0 {
		t.Fatalf("Stats of an empty engine = %+v, %v", st, err)
	}
	for i := range 60 {
		mustWrite(t, e, "", set(fmt.Sprintf("key %03d", i), "value of the key"))
	}
	s := mustView(t, e)
	mustFlush(t, e)
	mustWrite(t, e, "", set("key 999", "1"))
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	mustWrite(t, e, "", delRange("key 002", "key 004"), delRange("key 032", "key 034"))
	st, err = e.Stats()
	if err != nil || st.RangeDeletions != 2 || st.MemtableBytes <= e.versions.active.m.Size() {
		t.Fatalf("Stats with two range deletions in the active memtable and a frozen memtable = %+v, %v", st, err)
	}
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	mustSteps(t, e)
	st, err = e.Stats()
	if err != nil {
		t.Fatal(err)
	}
	cur := e.current()
	var slices, files int
	for _, r := range cur.Runs(0) {
		slices += len(r.Slices())
		files += len(r.Files())
	}
	raw, err := vfs.ReadFile(fsys, dir+"/"+manifest.Name(cur.Generation()))
	if err != nil {
		t.Fatal(err)
	}
	if st.DataFiles != len(dataFiles(t, fsys)) || st.DataFiles != files || st.Level0Runs != len(cur.Runs(0)) ||
		st.ExtraSlices != int64(slices-files) || st.ExtraSlices == 0 || st.ManifestBytes != len(raw) ||
		st.DeletedFiles == 0 || st.DeletedOldest.IsZero() || st.PinnedMemory <= 0 || st.RangeDeletions != 0 {
		t.Fatalf("Stats = %+v, with %d data files, %d slices, %d runs, and a manifest of %d bytes", st, files, slices, len(cur.Runs(0)), len(raw))
	}
	if _, _, err := s.Get([]byte("key 001")); err != nil {
		t.Fatal(err)
	}
	if _, found, err := e.Get([]byte("key 050")); err != nil || !found {
		t.Fatalf("Get of a key of a data file = %t, %v", found, err)
	}
	if st, err = e.Stats(); err != nil || st.CacheBytes <= 0 || st.OpenFiles <= 0 {
		t.Fatalf("Stats after a read of a file = %+v, %v, want blocks in the cache and an open file", st, err)
	}
}

// bigLevel6Fixed returns the fixed values of the test of the threshold: a
// level 6 of more than BaseSize × LevelMultiplier^5 makes the target of the
// base level larger than BaseSize, so that a merge of level 0 reads a large
// base level.
func bigLevel6Fixed() base.Fixed {
	f := testFixed()
	f.MemtableSize = 12 << 10
	f.DataFileSizeTarget = 4 << 10
	f.BaseSize = 1 << 10
	f.LevelMultiplier = 2
	f.Level0RunsMax = 2
	f.Level0MergeRuns = 2
	f.OverlapMax = 40 << 10
	return f
}

// fillLevel6 makes the state of the test of the threshold: one batch of
// size bytes, which the merge of level 0 moves into level 6, and then
// batches of 128 bytes of other keys, each flushed when its memtable is
// full, with the steps until there is none after each. It calls check with
// the result of each step that ran, and with the threshold before it. It
// returns the largest bytes that a merge of level 0 read, and the first
// error of a step or of check.
func fillLevel6(t *testing.T, e *Engine, size int, check func(r Result, threshold int64) error) (uint64, error) {
	t.Helper()
	var big []memtable.Op
	for i := 0; i*64 < size; i++ {
		big = append(big, set(fmt.Sprintf("a%07d", i), string(make([]byte, 52))))
	}
	mustWrite(t, e, "", big...)
	var mostRead uint64
	steps := func() error {
		for {
			threshold := e.StepBytesMax()
			r, err := e.StepIfRoom()
			if err != nil {
				return err
			}
			if !r.Ran() {
				return nil
			}
			if r.Kind == StepMergeLevel0 {
				mostRead = max(mostRead, r.Read)
			}
			if err := check(r, threshold); err != nil {
				return err
			}
		}
	}
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	if err := steps(); err != nil {
		return mostRead, err
	}
	for i := range 1200 {
		mustWrite(t, e, "", set(fmt.Sprintf("b%05d", (i*7919)%1200), string(make([]byte, 116))))
		if err := steps(); err != nil {
			return mostRead, err
		}
	}
	return mostRead, nil
}

// boundedBy is the check of fillLevel6 that a step wrote at most the bytes
// that it may write, and that a step that is not a flush may write at most
// the threshold.
func boundedBy(r Result, threshold int64) error {
	if r.Written > uint64(r.MayWrite) {
		return fmt.Errorf("the %s wrote %d bytes, more than the %d that it may write", r.Kind, r.Written, r.MayWrite)
	}
	if r.Kind != StepFlush && r.MayWrite > threshold {
		return fmt.Errorf("the %s may write %d bytes, more than the threshold %d", r.Kind, r.MayWrite, threshold)
	}
	return nil
}

// TestTheThresholdHoldsAMergeOfLevel0WhenLevel6IsLarge fills level 6 above
// BaseSize × LevelMultiplier^5 with small fixed values. The target of the
// base level is then larger than BaseSize, and a merge of level 0 reads more
// of the base level than BaseSize. Each step writes at most the bytes that
// it may write (SE-11), and each step that is not a flush may write at most
// StepBytesMax of the state before it, so the threshold of the owner leaves
// the room that each step needs.
func TestTheThresholdHoldsAMergeOfLevel0WhenLevel6IsLarge(t *testing.T) {
	quickChecks(t)
	f := bigLevel6Fixed()
	e := mustOpen(t, options(vfs.NewMem(), f, nil))
	mostRead, err := fillLevel6(t, e, 2<<20, boundedBy)
	if err != nil {
		t.Fatal(err)
	}
	tg := targetsOf(e.current(), &e.fixed)
	if tg.base != 1 || tg.size[1] <= uint64(f.BaseSize) {
		t.Fatalf("level 6 has %d bytes, and the base level is %d with the target %d: want the base level 1 with a target above %d", levelSize(e.current(), 6), tg.base, tg.size[1], f.BaseSize)
	}
	if mostRead <= uint64(f.BaseSize) {
		t.Fatalf("the merges of level 0 read at most %d bytes, want more than BaseSize %d, so that the target of the base level matters", mostRead, f.BaseSize)
	}
	t.Logf("the merges of level 0 read at most %d bytes, the target of level 1 is %d, and StepBytesMax is %d", mostRead, tg.size[1], e.StepBytesMax())
}

// TestTheCheckOfTheBytesBreaksTheEngineInEachBuild gives the check of the
// bytes of a step, which runs after each step in each build, the results of
// steps over their bounds: a flush that wrote more than the bound of its
// input and its files, a flush that wrote more than it may write, and a
// rewrite that may write more than the bound of its kind on the state. Each
// breaks the engine with an error that names SE-11 or the threshold, and a
// result within the bounds passes.
func TestTheCheckOfTheBytesBreaksTheEngineInEachBuild(t *testing.T) {
	in := boundInput{raw: 1000, items: 10}
	for _, c := range []struct {
		name string
		r    func(e *Engine) Result
		want string
	}{
		{"within the bounds", func(e *Engine) Result {
			return Result{Kind: StepFlush, Raw: in.raw, Items: in.items, MayWrite: boundOf(&e.fixed, in, 0), Written: in.raw, Files: 1}
		}, ""},
		{"over the bound of the input", func(e *Engine) Result {
			bound := boundForOf(&e.fixed, in, 1)
			return Result{Kind: StepFlush, Raw: in.raw, Items: in.items, MayWrite: int64(bound) + 1, Written: bound + 1, Files: 1}
		}, "SE-11"},
		{"over the bytes that it may write", func(e *Engine) Result {
			return Result{Kind: StepFlush, Raw: in.raw, Items: in.items, MayWrite: int64(in.raw) - 1, Written: in.raw, Files: 1}
		}, "SE-11"},
		{"over the threshold of its kind", func(e *Engine) Result {
			return Result{Kind: StepRewrite, MayWrite: boundsOfState(e.current(), &e.fixed).rewrite + 1}
		}, "threshold"},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := mustOpen(t, options(vfs.NewMem(), testFixed(), nil))
			mustWrite(t, e, "", set("a", "1"))
			mustFlush(t, e)
			err := e.checkBytes(e.current(), c.r(e))
			if c.want == "" {
				if err != nil || e.fs.Err() != nil {
					t.Fatalf("the check of a step within its bounds = %v, and the engine has %v", err, e.fs.Err())
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), c.want) || !errors.Is(e.fs.Err(), err) {
				t.Fatalf("the check = %v, and the engine has %v, want the break of %s", err, e.fs.Err(), c.want)
			}
		})
	}
}
