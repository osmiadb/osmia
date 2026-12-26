package engine

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// spaceFS is a vfs.FS whose disk has the free space that the test sets. Its
// Statfs can also fail, or have no support. When enforce is true, Create
// wraps writes so they fail with syscall.ENOSPC when the write exceeds avail.
type spaceFS struct {
	vfstest.HookFS
	mu          sync.Mutex
	avail       uint64
	err         error
	unsupported bool
	enforce     bool
}

func newSpaceFS(avail uint64) *spaceFS {
	s := &spaceFS{avail: avail}
	s.HookFS = vfstest.HookFS{
		Base:     vfs.NewMem(),
		OnStatfs: s.statfs,
		OnCreate: s.create,
	}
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

func (s *spaceFS) create(base vfs.FS, name string) (vfs.File, error) {
	f, err := base.Create(name)
	if err != nil {
		return nil, err
	}
	return &vfstest.HookFile{
		Base: f,
		OnWrite: func(bf vfs.File, p []byte) (int, error) {
			s.mu.Lock()
			if s.enforce && uint64(len(p)) > s.avail {
				s.mu.Unlock()
				return 0, syscall.ENOSPC
			}
			enforce := s.enforce
			s.mu.Unlock()
			n, err := bf.Write(p)
			if enforce && n > 0 {
				s.mu.Lock()
				s.avail -= min(s.avail, uint64(n))
				s.mu.Unlock()
			}
			return n, err
		},
	}, nil
}

func (s *spaceFS) set(avail uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.avail = avail
}

func (s *spaceFS) setEnforce(on bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.enforce = on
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

// urgentLiveValueFixed returns fixed settings for staging a single live
// value file that needs copying and sits under RowUrgent at Level0RunsMax.
func urgentLiveValueFixed() base.Fixed {
	f := valueFixed()
	f.Level0RunsMax = 4
	f.Level0MergeRuns = 4
	f.LargeValueThreshold = 64
	f.ValueSplitMin = 256
	f.ValueFileSizeTarget = 1 << 20
	f.ValueChunkSize = 64
	return f
}

// stageUrgentLiveValueRewrite stages 4 level-0 runs and a half-live value file
// of 8 values of valSize bytes whose RangeDeleted deadline is due at RowUrgent
// ahead of any data file.
func stageUrgentLiveValueRewrite(t *testing.T, fsys vfs.FS, f base.Fixed, valSize int, beforeFlush func() error) *Engine {
	t.Helper()
	o := options(fsys, f, nil)
	o.BeforeFlush = beforeFlush
	e := mustOpen(t, o)
	ops := sets(keysOf("a", 8), 'v', valSize)
	mustWrite(t, e, "", ops...)
	mustFlush(t, e)
	if len(valueFilesOf(e)) != 1 {
		t.Fatalf("setup wrote %d value files, want 1", len(valueFilesOf(e)))
	}
	// Replace half so the value file stays live (needs copy, not 0-output).
	mustWrite(t, e, "", sets(keysOf("a", 4), 's', 3)...)
	mustFlush(t, e)
	// Stamp RangeDeleted on the value file without deleting all keys.
	mustWrite(t, e, "", delRange("a0", "a0z"), set("z0", "1"))
	mustFlush(t, e)
	mustWrite(t, e, "", set("z", "1"))
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	if res, err := e.StepIfRoomWhile(true); err != nil || !res.Ran() || res.Kind != StepFlush {
		t.Fatalf("setup flush 4 = (%+v, %v), want StepFlush", res, err)
	}
	if got := len(e.current().Runs(0)); got != 4 {
		t.Fatalf("setup left %d level-0 runs, want 4", got)
	}
	clockOf(e).Advance(f.RewriteUrgentAge)
	// Move only the value file's RangeDeleted earlier so RowUrgent picks
	// the value file ahead of any data file.
	testStep(t, e, nil, func(b *manifest.Builder, cur *manifest.State) {
		files := slices.Clone(cur.ValueFiles())
		files[0].RangeDeleted = base.UptimeOrigin()
		b.SetValueFiles(files)
	})
	return e
}

// TestStepIfRoomFlushesPastNoRoomStep verifies that when a chosen non-flush
// step lacks disk room and a frozen memtable waits, StepIfRoom and
// StepIfRoomWhile(true) run the flush past Level0RunsMax if the flush itself
// fits, return NoRoom when neither fits, and recover level 0 when space
// returns. It also verifies that a zero-live value file requires room only
// for its encoded next manifest (not MayWrite) and never poisons the engine
// at 0 B free.
func TestStepIfRoomFlushesPastNoRoomStep(t *testing.T) {
	t.Run("level-0 merge with no room flushes at Level0RunsMax", func(t *testing.T) {
		f := testFixed()
		f.Level0RunsMax = 4
		f.Level0MergeRuns = 2
		f.DataFileSizeTarget = 4 << 10
		fsys := newSpaceFS(1 << 40)
		e := mustOpen(t, options(fsys, f, nil))
		bigVal := string(bytes.Repeat([]byte("m"), 256))
		for r := range 4 {
			var ops []memtable.Op
			for i := range 20 {
				ops = append(ops, set(fmt.Sprintf("k%02d", i), fmt.Sprintf("%d-%s", r, bigVal)))
			}
			mustWrite(t, e, "", ops...)
			if err := e.Freeze(); err != nil {
				t.Fatal(err)
			}
			// Run only the flush so all 4 runs stay in level 0.
			res, err := e.StepIfRoomWhile(true)
			if err != nil || !res.Ran() || res.Kind != StepFlush {
				t.Fatalf("setup flush %d = (%+v, %v), want StepFlush", r, res, err)
			}
		}
		if got := len(e.current().Runs(0)); got != 4 {
			t.Fatalf("setup left %d level-0 runs, want 4", got)
		}
		mustWrite(t, e, "", set("small", "1"))
		if err := e.Freeze(); err != nil {
			t.Fatal(err)
		}
		fm, cur, _, _, err := e.versions.stepSnapshot()
		if err != nil || fm == nil {
			t.Fatalf("stepSnapshot = (%v, %v), want frozen memtable", fm, err)
		}
		stMerge := nextStep(cur, true, e.tick(), false, &e.fixed)
		if stMerge.kind != StepMergeLevel0 || stMerge.row != RowMergeLevel0 {
			t.Fatalf("nextStep = %+v, want RowMergeLevel0", stMerge)
		}
		flushIn, flushCuts := e.inputOf(cur, step{kind: StepFlush, row: RowFlush}, fm)
		flushMay := boundOf(&e.fixed, flushIn, flushCuts)
		mergeIn, mergeCuts := e.inputOf(cur, stMerge, fm)
		mergeMay := boundOf(&e.fixed, mergeIn, mergeCuts)
		if flushMay >= mergeMay {
			t.Fatalf("expected flushMay (%d) < mergeMay (%d)", flushMay, mergeMay)
		}

		// When neither merge nor flush fits, StepIfRoom returns NoRoom.
		fsys.set(0)
		if r, err := e.StepIfRoom(); err != nil || !r.NoRoom || r.Ran() {
			t.Fatalf("StepIfRoom with 0 B free = (%+v, %v), want NoRoom", r, err)
		}
		if got := len(e.current().Runs(0)); got != 4 {
			t.Fatalf("after NoRoom, level 0 has %d runs, want 4", got)
		}

		// When flush fits but merge does not, flush runs past Level0RunsMax.
		fsys.set(uint64(flushMay))
		if r, err := e.StepIfRoomWhile(false); err != nil || r.Kind != StepNone {
			t.Fatalf("StepIfRoomWhile(false) while frozen = (%+v, %v), want StepNone", r, err)
		}
		r, err := e.StepIfRoomWhile(true)
		if err != nil || !r.Ran() || r.Kind != StepFlush || r.Row != RowFlush {
			t.Fatalf("StepIfRoomWhile(true) = (%+v, %v), want fallback StepFlush", r, err)
		}
		if got := len(e.current().Runs(0)); got != 5 {
			t.Fatalf("after fallback flush, level 0 has %d runs, want 5", got)
		}

		// Once free space returns, level 0 merges back to <= Level0RunsMax.
		fsys.set(1 << 40)
		mustSteps(t, e)
		if got := len(e.current().Runs(0)); got > int(f.Level0RunsMax) {
			t.Fatalf("after space returned, level 0 has %d runs, want <= %d", got, f.Level0RunsMax)
		}
	})

	t.Run("urgent live value-file rewrite with no room flushes in same call", func(t *testing.T) {
		fsys := newSpaceFS(1 << 40)
		e := stageUrgentLiveValueRewrite(t, fsys, urgentLiveValueFixed(), 1024, nil)
		mustWrite(t, e, "", set("w", "2"))
		if err := e.Freeze(); err != nil {
			t.Fatal(err)
		}
		fm, cur, _, _, err := e.versions.stepSnapshot()
		if err != nil || fm == nil {
			t.Fatalf("stepSnapshot = (%v, %v), want frozen memtable", fm, err)
		}
		st := nextStep(cur, true, e.tick(), false, &e.fixed)
		if st.kind != StepRewriteValue || st.row != RowUrgent {
			t.Fatalf("nextStep = %+v, want RowUrgent StepRewriteValue", st)
		}
		flushIn, flushCuts := e.inputOf(cur, step{kind: StepFlush, row: RowFlush}, fm)
		flushMay := boundOf(&e.fixed, flushIn, flushCuts)
		valIn, valCuts := e.inputOf(cur, st, fm)
		valMay := boundOf(&e.fixed, valIn, valCuts)
		if flushMay >= valMay {
			t.Fatalf("expected flushMay (%d) < valMay (%d)", flushMay, valMay)
		}
		fsys.set(uint64(flushMay))
		r, err := e.StepIfRoom()
		if err != nil || !r.Ran() || r.Kind != StepFlush || r.Row != RowFlush {
			t.Fatalf("StepIfRoom = (%+v, %v), want fallback StepFlush past NoRoom value rewrite", r, err)
		}
		if got := len(e.current().Runs(0)); got != 5 {
			t.Fatalf("after fallback flush, level 0 has %d runs, want 5", got)
		}
		if got := len(valueFilesOf(e)); got != 1 {
			t.Fatalf("value file count = %d, want 1 (rewrite lacked room)", got)
		}
	})

	t.Run("zero-live value file requires manifest-size free space", func(t *testing.T) {
		f := valueFixed()
		f.Level0RunsMax = 4
		f.Level0MergeRuns = 4
		fsys := newSpaceFS(1 << 40)
		var reads int
		orig := fsys.OnStatfs
		fsys.OnStatfs = func(base vfs.FS, path string) (vfs.DiskSpace, error) {
			reads++
			return orig(base, path)
		}
		e := mustOpen(t, options(fsys, f, nil))
		id, _, _ := valueRewriteState(t, e, keysOf("a", 8)...)
		if got := len(valueFilesOf(e)); got != 1 {
			t.Fatalf("setup wrote %d value files, want 1", got)
		}
		// Mark ReferencedBytes = 0 so RowValue selects the dead value file.
		testStep(t, e, nil, func(b *manifest.Builder, cur *manifest.State) {
			files := slices.Clone(cur.ValueFiles())
			files[0].ReferencedBytes = 0
			b.SetValueFiles(files)
		})
		cur := e.current()
		st := nextStep(cur, false, e.tick(), false, &e.fixed)
		if st.kind != StepRewriteValue || st.value != id {
			t.Fatalf("nextStep = %+v, want StepRewriteValue(%d)", st, id)
		}
		valIn, valCuts := e.inputOf(cur, st, nil)
		valMay := boundOf(&e.fixed, valIn, valCuts)
		b := cur.Edit()
		b.SetValueFiles(withoutValueFile(cur.ValueFiles(), id))
		next, err := e.versions.build(b)
		if err != nil {
			t.Fatal(err)
		}
		wantManifest := next.EncodedSize()
		if int64(wantManifest) >= valMay {
			t.Fatalf("expected wantManifest (%d) < valMay (%d)", wantManifest, valMay)
		}

		// With real ENOSPC at 0 B free, StepIfRoom returns NoRoom cleanly without poisoning e.Err().
		fsys.setEnforce(true)
		fsys.set(0)
		reads = 0
		r, err := e.StepIfRoom()
		if err != nil || !r.NoRoom || r.Ran() || r.Kind != StepRewriteValue || e.Err() != nil {
			t.Fatalf("StepIfRoom at 0 B free = (%+v, %v), e.Err=%v, want NoRoom and nil error", r, err, e.Err())
		}
		if reads != 1 || len(valueFilesOf(e)) != 1 || len(valueFileNames(t, fsys)) != 1 {
			t.Fatalf("after 0 B NoRoom: reads=%d valueFiles=%d diskFiles=%d, want 1, 1, 1", reads, len(valueFilesOf(e)), len(valueFileNames(t, fsys)))
		}

		// One byte below manifest size still returns NoRoom.
		fsys.set(uint64(wantManifest) - 1)
		reads = 0
		r, err = e.StepIfRoom()
		if err != nil || !r.NoRoom || r.Ran() || e.Err() != nil || reads != 1 {
			t.Fatalf("StepIfRoom at manifest-1 B = (%+v, %v), e.Err=%v reads=%d, want NoRoom", r, err, e.Err(), reads)
		}

		// Exact manifest size succeeds and unlinks the dead value file.
		fsys.set(uint64(wantManifest))
		reads = 0
		r, err = e.StepIfRoom()
		if err != nil || !r.Ran() || r.Kind != StepRewriteValue || r.NoRoom || e.Err() != nil {
			t.Fatalf("StepIfRoom with manifest-size free = (%+v, %v), e.Err=%v, want ran StepRewriteValue", r, err, e.Err())
		}
		if reads != 1 {
			t.Fatalf("zero-live value rewrite made %d free-space reads, want 1", reads)
		}
		if got := valueFilesOf(e); len(got) != 0 {
			t.Fatalf("after rewrite, value files = %+v, want none", got)
		}
		if got := valueFileNames(t, fsys); len(got) != 0 {
			t.Fatalf("after rewrite, value files on disk = %v, want none", got)
		}
	})
}

// TestValueRewriteWritesFileRoomCheck verifies that a dissolving RowValue
// rewrite requires full MayWrite free space while an all-live RowValue
// rewrite without dissolve requires only the encoded next manifest.
func TestValueRewriteWritesFileRoomCheck(t *testing.T) {
	roomValueFixed := func() base.Fixed {
		f := valueFixed()
		f.Level0RunsMax = 4
		f.Level0MergeRuns = 4
		f.LargeValueThreshold = 64
		f.ValueSplitMin = 1024
		f.ValueFileSizeTarget = 1 << 20
		f.ValueChunkSize = 64
		return f
	}

	t.Run("dissolve requires MayWrite", func(t *testing.T) {
		f := roomValueFixed()
		f.ValueFileSizeTarget = 256
		fsys := newSpaceFS(1 << 40)
		e := mustOpen(t, options(fsys, f, nil))
		// Write 4 values of 256 B (1024 B >= ValueSplitMin) with
		// ValueFileSizeTarget=256 so each value file holds 1 live value
		// (256 B < ValueSplitMin/2=512 B). All values are live, so only the
		// dissolve arm marks writesFile=true.
		mustWrite(t, e, "", sets(keysOf("a", 4), 'v', 256)...)
		if err := e.Freeze(); err != nil {
			t.Fatal(err)
		}
		if ran, err := e.Step(); err != nil || !ran {
			t.Fatalf("setup Step = (%t, %v), want flush", ran, err)
		}
		vfs := valueFilesOf(e)
		if len(vfs) != 4 {
			t.Fatalf("setup wrote %d value files, want 4", len(vfs))
		}
		id := vfs[0].ID
		cur := e.current()
		st := nextStep(cur, false, e.tick(), false, &e.fixed)
		if st.kind != StepRewriteValue || st.row != RowValue || st.value != id {
			t.Fatalf("nextStep = %+v, want RowValue StepRewriteValue(%d)", st, id)
		}
		valIn, valCuts := e.inputOf(cur, st, nil)
		valMay := boundOf(&e.fixed, valIn, valCuts)
		const manifestRoom = uint64(4 << 10)
		if manifestRoom >= uint64(valMay) {
			t.Fatalf("expected manifestRoom (%d) < valMay (%d)", manifestRoom, valMay)
		}
		runsBefore := len(cur.Runs(0))
		dataBefore := len(dataFiles(t, fsys))

		fsys.setEnforce(true)
		fsys.set(manifestRoom)
		r, err := e.StepIfRoom()
		if err != nil || !r.NoRoom || r.Ran() || r.Kind != StepRewriteValue || e.Err() != nil {
			t.Fatalf("dissolve with manifest-only room = (%+v, %v), e.Err=%v, want NoRoom", r, err, e.Err())
		}
		if len(valueFilesOf(e)) != 4 || len(e.current().Runs(0)) != runsBefore || len(dataFiles(t, fsys)) != dataBefore {
			t.Fatalf("dissolve without MayWrite changed state: valueFiles=%d runs=%d (want %d) dataFiles=%d (want %d)",
				len(valueFilesOf(e)), len(e.current().Runs(0)), runsBefore, len(dataFiles(t, fsys)), dataBefore)
		}
	})

	t.Run("all-live without dissolve requires only manifest size", func(t *testing.T) {
		fsys := newSpaceFS(1 << 40)
		e := mustOpen(t, options(fsys, roomValueFixed(), nil))
		ops := sets(keysOf("a", 8), 'v', 256)
		mustWrite(t, e, "", ops...)
		mustFlush(t, e)
		vfs := valueFilesOf(e)
		if len(vfs) != 1 {
			t.Fatalf("setup wrote %d value files, want 1", len(vfs))
		}
		orig := vfs[0]
		testStep(t, e, nil, func(b *manifest.Builder, cur *manifest.State) {
			files := slices.Clone(cur.ValueFiles())
			files[0].ReferencedBytes = 0
			b.SetValueFiles(files)
		})
		cur := e.current()
		st := nextStep(cur, false, e.tick(), false, &e.fixed)
		if st.kind != StepRewriteValue || st.row != RowValue || st.value != orig.ID {
			t.Fatalf("nextStep = %+v, want RowValue StepRewriteValue(%d)", st, orig.ID)
		}
		valIn, valCuts := e.inputOf(cur, st, nil)
		valMay := boundOf(&e.fixed, valIn, valCuts)
		updated := cur.ValueFiles()[0]
		updated.ReferencedBytes, updated.RangeDeleted, updated.Verified = updated.ValueBytes, time.Time{}, opt.Some(e.versions.nowTime())
		b := cur.Edit()
		b.SetValueFiles(withValueFile(cur.ValueFiles(), updated))
		next, err := e.versions.build(b)
		if err != nil {
			t.Fatal(err)
		}
		wantManifest := next.EncodedSize()
		if int64(wantManifest) >= valMay {
			t.Fatalf("expected wantManifest (%d) < valMay (%d)", wantManifest, valMay)
		}

		fsys.setEnforce(true)
		fsys.set(0)
		r, err := e.StepIfRoom()
		if err != nil || !r.NoRoom || r.Ran() || e.Err() != nil {
			t.Fatalf("all-live rewrite at 0 B free = (%+v, %v), e.Err=%v, want NoRoom", r, err, e.Err())
		}

		fsys.set(uint64(wantManifest))
		r, err = e.StepIfRoom()
		if err != nil || !r.Ran() || r.Kind != StepRewriteValue || r.NoRoom || e.Err() != nil {
			t.Fatalf("all-live rewrite with manifest-size free = (%+v, %v), e.Err=%v, want ran", r, err, e.Err())
		}
		after := valueFilesOf(e)
		if len(after) != 1 || after[0].Name != orig.Name || after[0].ReferencedBytes != orig.ValueBytes {
			t.Fatalf("after all-live rewrite, value files = %+v, want unchanged name %s with ReferencedBytes %d", after, orig.Name, orig.ValueBytes)
		}
	})
}

// TestStepIfRoomDenseLevel0NoRoomFallsThroughToFlush verifies that when
// RowDenseLevel0 lacks room and yields to RowMergeLevel0 which also lacks
// room, StepIfRoom falls through to StepFlush in the same call using a single
// free-space read.
func TestStepIfRoomDenseLevel0NoRoomFallsThroughToFlush(t *testing.T) {
	f := testFixed()
	f.Level0RunsMax = 4
	f.Level0MergeRuns = 2
	f.DataFileSizeTarget = 4 << 10
	fsys := newSpaceFS(1 << 40)
	var reads int
	orig := fsys.OnStatfs
	fsys.OnStatfs = func(base vfs.FS, path string) (vfs.DiskSpace, error) {
		reads++
		return orig(base, path)
	}
	e := mustOpen(t, options(fsys, f, nil))
	var marks, l6Items []base.Item
	payload := bytes.Repeat([]byte("d"), 256)
	for i := range 40 {
		k := []byte(fmt.Sprintf("k%02d", i))
		marks = append(marks, mark(string(k)))
		l6Items = append(l6Items, base.Item{Key: k, Kind: base.KindValue, Value: payload})
	}
	layout(t, e, levelSpecs{
		0: {
			{file(marks...)},
			{file(base.Item{Key: []byte("x1"), Kind: base.KindValue, Value: []byte("1")})},
			{file(base.Item{Key: []byte("x2"), Kind: base.KindValue, Value: []byte("2")})},
			{file(base.Item{Key: []byte("x3"), Kind: base.KindValue, Value: []byte("3")})},
		},
		6: {{file(l6Items...)}},
	})
	mustWrite(t, e, "", set("small", "1"))
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	fm, cur, _, dense, err := e.versions.stepSnapshot()
	if err != nil || fm == nil {
		t.Fatalf("stepSnapshot = (%v, %v), want frozen memtable", fm, err)
	}
	now := e.tick()
	st1 := nextStepWith(cur, true, now, false, &e.fixed, dense, true)
	if st1.row != RowDenseLevel0 || st1.kind != StepMergeLevel0 || !st1.optional {
		t.Fatalf("first choice = %+v, want optional RowDenseLevel0", st1)
	}
	st2 := nextStepWith(cur, true, now, false, &e.fixed, dense, false)
	if st2.row != RowMergeLevel0 || st2.kind != StepMergeLevel0 || st2.optional {
		t.Fatalf("second choice = %+v, want non-optional RowMergeLevel0", st2)
	}
	flushIn, flushCuts := e.inputOf(cur, step{kind: StepFlush, row: RowFlush}, fm)
	flushMay := boundOf(&e.fixed, flushIn, flushCuts)
	mergeIn, mergeCuts := e.inputOf(cur, st2, fm)
	mergeMay := boundOf(&e.fixed, mergeIn, mergeCuts)
	if flushMay >= mergeMay {
		t.Fatalf("expected flushMay (%d) < mergeMay (%d)", flushMay, mergeMay)
	}

	fsys.set(uint64(flushMay))
	reads = 0
	r, err := e.StepIfRoom()
	if err != nil || !r.Ran() || r.Kind != StepFlush || r.Row != RowFlush {
		t.Fatalf("StepIfRoom = (%+v, %v), want fallback StepFlush", r, err)
	}
	if reads != 1 {
		t.Fatalf("StepIfRoom made %d free-space reads, want 1", reads)
	}
	if got := len(e.current().Runs(0)); got != 5 {
		t.Fatalf("after fallback flush, level 0 has %d runs, want 5", got)
	}
}
