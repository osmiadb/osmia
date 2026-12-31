//go:build osmiatest

package statemachine_test

import (
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// installMarkedAt returns the boundary of ops after the sync of the
// directory that made the file .installing durable, or -1.
func installMarkedAt(ops []vfs.Op) int {
	created := false
	for i, op := range ops {
		switch {
		case op.Kind == vfs.OpCreate && strings.HasSuffix(op.Path, "/state/.installing"):
			created = true
		case created && op.Kind == vfs.OpSyncDir && strings.HasSuffix(op.Path, "/state"):
			return i + 1
		}
	}
	return -1
}

// keepRemovals is the Crash of a disk that keeps the removals that were not
// durable, and loses the other operations: the disk does not keep them in
// their order.
func keepRemovals(_ int, op vfs.Op) vfs.Fate { return vfs.Fate{Keep: op.Kind == vfs.OpRemove} }

// checkRecovered opens a Machine on disk on the executor ex, and checks that
// it starts at the state before the install, or, when installed is true, at
// the state of the snapshot, and that its directory holds only its layers.
func checkRecovered(t *testing.T, disk vfs.FS, ex *background.Executor, installed bool, before, after logentry.LSN, digests map[logentry.LSN]statemachine.Digest) (err error) {
	t.Helper()
	m, err := statemachine.Open(disk, "state", statemachine.Options{Tables: kv.Options{Clock: clock.Real{}, Executor: ex}, StreamSegmentSize: smallSegments})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, m.Close()) }()
	lsn := m.AppliedLSN()
	switch {
	case installed && lsn != after:
		return fmt.Errorf("the Machine starts at LSN %d, and the install made the snapshot at LSN %d durable", lsn, after)
	case lsn != before && lsn != after:
		return fmt.Errorf("the Machine starts at LSN %d, neither the LSN %d before the install nor the LSN %d of the snapshot", lsn, before, after)
	}
	d, err := m.Digest()
	if err != nil {
		return err
	}
	if d != digests[lsn] {
		return fmt.Errorf("the Machine starts at LSN %d with the digest %s, want %s", lsn, d, digests[lsn])
	}
	names, err := disk.List("state")
	if err != nil {
		return err
	}
	if want := []string{"columnar", "kv", "streams"}; !slices.Equal(names, want) {
		return fmt.Errorf("the directory of the Machine holds %v, want %v", names, want)
	}
	return nil
}

// TestInstallSnapshotRecoversAfterEachCrash records an install of a snapshot
// into a lagging Machine, with the small thresholds, so that the Table /
// State layer keeps the large value in a value file. The test crashes the
// disk at each boundary of the recording, keeps or loses what is not
// durable, or keeps only its removals, and opens a Machine on the disk that the crash left. The Machine
// starts at the state before the install until the file .installing is
// durable, and at the state of the snapshot after it, and the directory
// holds only the two layers.
func TestInstallSnapshotRecoversAfterEachCrash(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })
	src, srcEx := buildSource(t, vfs.NewMem())
	checkpointAndWait(t, srcEx, src)
	snap := takeSnapshot(t, src)
	if !slices.ContainsFunc(snap.Files(), func(f statemachine.SnapshotFile) bool { return strings.HasSuffix(f.Path, ".value") }) {
		t.Fatalf("the snapshot has no value file: %v", snap.Files())
	}
	rec := vfs.NewRecording(vfs.NewMem())
	dst, _ := buildLagging(t, rec)
	digests := map[logentry.LSN]statemachine.Digest{dst.AppliedLSN(): digest(t, dst), snap.LSN(): digest(t, src)}
	before := dst.AppliedLSN()
	start := len(rec.Ops())
	if err := dst.InstallSnapshot(snap); err != nil {
		t.Fatalf("InstallSnapshot: %v", err)
	}
	ops := rec.Ops()
	marked := installMarkedAt(ops)
	if marked < start {
		t.Fatalf("the recording has no sync of the file .installing after the boundary %d", start)
	}
	ex := backgroundtest.New(t, clock.Real{})
	for b := start; b <= len(ops); b++ {
		for _, fate := range []struct {
			name  string
			crash vfs.Crash
		}{{"lose what is not durable", vfs.LoseUnsynced}, {"keep what is not durable", vfs.KeepUnsynced}, {"keep only the removals", keepRemovals}} {
			disk, err := rec.Crash(b, fate.crash)
			if err != nil {
				t.Fatalf("Crash at boundary %d: %v", b, err)
			}
			if err := checkRecovered(t, disk, ex, b >= marked, before, snap.LSN(), digests); err != nil {
				t.Fatalf("a crash at boundary %d of %d (.installing durable at %d) that does %q: %v", b, len(ops), marked, fate.name, err)
			}
		}
	}
}

// TestInstallSnapshotWaitsForTheOpenViews installs a snapshot while a View
// of the state before it is open. The install waits for the View: the View
// reads the state before the install, and Views gives no new View, until
// the View closes. Then the install ends, and the View that waited reads the
// state of the snapshot.
func TestInstallSnapshotWaitsForTheOpenViews(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src, _ := buildSource(t, vfs.NewMem())
		snap := takeSnapshot(t, src)
		want := digest(t, src)
		dst, _ := buildLagging(t, vfs.NewMem())
		before := digest(t, dst)
		old := view(t, dst)

		gate := newStageGate(statemachine.StageInstallDrain)
		statemachine.SetCommitHook(gate.hook)
		defer statemachine.SetCommitHook(nil)
		gate.armed.Store(true)
		var waited *statemachine.View
		err := testworkers.Start(3, func(i int) error {
			switch i {
			case 0:
				return dst.InstallSnapshot(snap)
			case 1:
				<-gate.entered
				v, err := dst.Views().View()
				if err != nil {
					return err
				}
				waited = v
				return nil
			}
			<-gate.entered
			close(gate.release)
			synctest.Wait()
			if lsn, err := dst.Views().Applied(); err != nil || lsn != old.LSN() {
				return errors.Join(fmt.Errorf("while a View is open, the Views are at LSN %d, want %d", lsn, old.LSN()), err, old.Close())
			}
			if waited != nil {
				return errors.Join(errors.New("View returned while the install waited for a View"), old.Close())
			}
			if d, err := old.Digest(); err != nil || d != before {
				return errors.Join(fmt.Errorf("the open View reads the digest %s, want %s", d, before), err, old.Close())
			}
			return old.Close()
		}).Wait()
		if waited != nil {
			defer closeView(t, waited)
		}
		if err != nil {
			t.Fatal(err)
		}
		if waited.LSN() != snap.LSN() {
			t.Errorf("the View that waited for the install is at LSN %d, want %d", waited.LSN(), snap.LSN())
		}
		if d, err := waited.Digest(); err != nil || d != want {
			t.Errorf("the View that waited for the install has the digest %s (%v), want %s", d, err, want)
		}
		if got := digest(t, dst); got != want {
			t.Errorf("after the install, the digest is %s, want %s", got, want)
		}
	})
}

// checkInstalled installs snap into a lagging Machine, and checks that its
// state is the state of the source, whose digest is want.
func checkInstalled(t *testing.T, snap *statemachine.Snapshot, want statemachine.Digest) error {
	t.Helper()
	dst, _ := buildLagging(t, vfs.NewMem())
	if err := dst.InstallSnapshot(snap); err != nil {
		return err
	}
	if got := digest(t, dst); got != want {
		return fmt.Errorf("after the install, the digest is %s, want %s", got, want)
	}
	return nil
}

// TestTheCheckOfAnInstallFindsAStaleState turns on the defect
// snapshot_keeps_stale_state, which keeps the leader time and the catalog
// version from before the install. The check of the state after an install
// fails with the defect, and passes without it.
func TestTheCheckOfAnInstallFindsAStaleState(t *testing.T) {
	src, _ := buildSource(t, vfs.NewMem())
	snap := takeSnapshot(t, src)
	want := digest(t, src)
	if err := checkInstalled(t, snap, want); err != nil {
		t.Fatalf("without the defect: %v", err)
	}
	testport.SetDefect("snapshot_keeps_stale_state", true)
	defer testport.SetDefect("snapshot_keeps_stale_state", false)
	if err := checkInstalled(t, snap, want); err == nil {
		t.Error("with the defect snapshot_keeps_stale_state, the check of the state after the install passed")
	}
}

// faultDisk is a disk in memory that counts its writes while counting is
// true, and fails the operations of the class failClass on the paths with
// the prefix failPrefix while failing is true.
type faultDisk struct {
	*vfs.Fault
	counting, failing atomic.Bool
	writes            atomic.Int64
}

func newFaultDisk(failClass vfs.Class, failPrefix string) *faultDisk {
	d := &faultDisk{}
	d.Fault = vfs.NewFault(vfs.NewMem(), func(class vfs.Class, path string) error {
		if d.counting.Load() && class == vfs.ClassWrite {
			d.writes.Add(1)
		}
		if d.failing.Load() && class == failClass && strings.HasPrefix(path, failPrefix) {
			return errDisk
		}
		return nil
	})
	return d
}

// openOnBroken opens a Machine in the directory "state" on fsys, whose
// OnBroken counts its calls in calls. The test closes it.
func openOnBroken(t *testing.T, fsys vfs.FS, calls *atomic.Int32) *statemachine.Machine {
	t.Helper()
	m, err := statemachine.Open(fsys, "state", statemachine.Options{
		Tables:            kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{}), OnBroken: func(error) { calls.Add(1) }},
		StreamSegmentSize: smallSegments,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return m
}

// TestAnInstallWritesNothingAfterAViewBrokeALayer breaks the Stream layer
// with a read of a View that fails. A later install fails, and writes
// nothing to the disk, as Apply and Checkpoint do.
func TestAnInstallWritesNothingAfterAViewBrokeALayer(t *testing.T) {
	src, _ := buildSource(t, vfs.NewMem())
	snap := takeSnapshot(t, src)
	disk := newFaultDisk(vfs.ClassRead, "state/streams/")
	var calls atomic.Int32
	m := openOnBroken(t, disk, &calls)
	defer func() { _ = m.Close() }()
	applyAll(t, m, entry{at: t0, mutations: []logentry.Mutation{emit(1, 0, "e0")}})
	v := view(t, m)
	disk.failing.Store(true)
	if _, err := v.StreamEvent(1, 0); !errors.Is(err, errDisk) {
		t.Fatalf("StreamEvent = %v, want %v", err, errDisk)
	}
	// The close fails too: the Stream layer is broken.
	_ = v.Close()
	if calls.Load() != 1 {
		t.Fatalf("OnBroken was called %d times after the failed read, want 1", calls.Load())
	}
	disk.counting.Store(true)
	if err := m.InstallSnapshot(snap); !errors.Is(err, errDisk) {
		t.Errorf("InstallSnapshot after the broken layer returned %v, want %v", err, errDisk)
	}
	if err := m.Apply(2, mustEncode(t, logentry.Entry{LeaderTime: ids.StampOf(t0)})); !errors.Is(err, errDisk) {
		t.Errorf("Apply after the broken layer returned %v, want %v", err, errDisk)
	}
	if err := m.Checkpoint(); !errors.Is(err, errDisk) {
		t.Errorf("Checkpoint after the broken layer returned %v, want %v", err, errDisk)
	}
	if n := disk.writes.Load(); n != 0 {
		t.Errorf("the Machine wrote %d times to the disk after the layer broke, want 0", n)
	}
}

// TestASnapshotThatCannotReadItsFilesStopsTheMachine makes the reads of the
// segment files fail while TakeSnapshot reads them. TakeSnapshot fails, calls
// OnBroken, and the Machine refuses Apply and Checkpoint.
func TestASnapshotThatCannotReadItsFilesStopsTheMachine(t *testing.T) {
	disk := newFaultDisk(vfs.ClassRead, "state/streams/")
	var calls atomic.Int32
	m := openOnBroken(t, disk, &calls)
	defer func() { _ = m.Close() }()
	applyAll(t, m, entry{at: t0, mutations: []logentry.Mutation{emit(1, 0, "e0"), put("a", "1")}})
	disk.failing.Store(true)
	if _, err := m.TakeSnapshot(); !errors.Is(err, errDisk) || !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Fatalf("TakeSnapshot = %v, want an error with %v and %v", err, errDisk, diskerr.ErrDataCorrupted)
	}
	if calls.Load() != 1 {
		t.Errorf("OnBroken was called %d times, want 1", calls.Load())
	}
	disk.failing.Store(false)
	disk.counting.Store(true)
	if err := m.Apply(2, mustEncode(t, logentry.Entry{LeaderTime: ids.StampOf(t0), Mutations: []logentry.Mutation{put("b", "1")}})); !errors.Is(err, errDisk) {
		t.Errorf("Apply after the failed snapshot returned %v, want %v", err, errDisk)
	}
	if err := m.Checkpoint(); !errors.Is(err, errDisk) {
		t.Errorf("Checkpoint after the failed snapshot returned %v, want %v", err, errDisk)
	}
	if n := disk.writes.Load(); n != 0 {
		t.Errorf("the Machine wrote %d times to the disk after the failed snapshot, want 0", n)
	}
}

// TestAnInstallThatCannotCreateItsMarkerLeavesNoCopy makes the creation of
// the file .installing fail. The install fails and removes its copies, and a
// Machine that opens on the disk starts at the state before the install.
func TestAnInstallThatCannotCreateItsMarkerLeavesNoCopy(t *testing.T) {
	src, _ := buildSource(t, vfs.NewMem())
	snap := takeSnapshot(t, src)
	disk := newFaultDisk(vfs.ClassWrite, "state/.installing")
	var calls atomic.Int32
	m := openOnBroken(t, disk, &calls)
	for _, e := range divergent {
		applyEntry(t, m, e, 2)
	}
	before, lsn := digest(t, m), m.AppliedLSN()
	disk.failing.Store(true)
	if err := m.InstallSnapshot(snap); !errors.Is(err, errDisk) {
		t.Fatalf("InstallSnapshot = %v, want %v", err, errDisk)
	}
	if err := m.Close(); !errors.Is(err, errDisk) {
		t.Errorf("Close after the failed install returned %v, want %v", err, errDisk)
	}
	checkOnlyLayers(t, disk)
	again := openOnBroken(t, disk, &calls)
	defer func() { _ = again.Close() }()
	if again.AppliedLSN() != lsn || digest(t, again) != before {
		t.Errorf("after the failed install, the Machine starts at LSN %d, want the state before the install at LSN %d", again.AppliedLSN(), lsn)
	}
}

// interleavedSource is a snapshot whose reads apply the next entry of
// entries to the source Machine src, and make a checkpoint and run the
// background work of src, before each read of a file. So the source writes,
// flushes, removes, and compacts while the install reads the snapshot.
type interleavedSource struct {
	*statemachine.Snapshot
	t       *testing.T
	src     *statemachine.Machine
	ex      *background.Executor
	entries []entry
	reads   int
}

func (s *interleavedSource) Open(path string) (*io.SectionReader, error) {
	r, err := s.Snapshot.Open(path)
	if err != nil {
		return nil, err
	}
	return io.NewSectionReader(interleavedReader{s: s, r: r}, 0, r.Size()), nil
}

type interleavedReader struct {
	s *interleavedSource
	r *io.SectionReader
}

func (r interleavedReader) ReadAt(p []byte, off int64) (int, error) {
	s := r.s
	s.reads++
	if len(s.entries) > 0 {
		applyAll(s.t, s.src, s.entries[0])
		s.entries = s.entries[1:]
		checkpointAndWait(s.t, s.ex, s.src)
	}
	return r.r.ReadAt(p, off)
}

// TestInstallSnapshotWhileTheSourceGoesOn installs a snapshot with a value
// file, while the source applies the entries after the snapshot between the
// reads of the install, with checkpoints that flush, retire, remove, and
// compact. The target has the state of the source at the snapshot, and the
// state of the source after the same entries.
func TestInstallSnapshotWhileTheSourceGoesOn(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })
	src, srcEx := buildSource(t, vfs.NewMem())
	checkpointAndWait(t, srcEx, src)
	want := digest(t, src)
	snap := takeSnapshot(t, src)
	if !slices.ContainsFunc(snap.Files(), func(f statemachine.SnapshotFile) bool { return strings.HasSuffix(f.Path, ".value") }) {
		t.Fatalf("the snapshot has no value file: %v", snap.Files())
	}
	after := slices.Clone(afterSnapshot)
	for i := range 6 {
		after = append(after, entry{at: t0.Add(11*time.Second + time.Duration(i)*time.Microsecond), mutations: []logentry.Mutation{
			emit(4, uint64(1+2*i), "h", "h"), deleteEvents(4, uint64(2*i), uint64(2*i+1)), put("big", bigValue), delRange("big", "big\x00"),
		}})
	}
	in := &interleavedSource{Snapshot: snap, t: t, src: src, ex: srcEx, entries: after}
	dst, _ := buildLagging(t, vfs.NewMem())
	if err := dst.InstallSnapshot(in); err != nil {
		t.Fatalf("InstallSnapshot: %v", err)
	}
	if len(in.entries) > 0 {
		t.Fatalf("the install read %d times, and %d entries of the source are left", in.reads, len(in.entries))
	}
	if got := digest(t, dst); got != want {
		t.Errorf("after the install, the digest is %s, want the digest %s of the source at the snapshot", got, want)
	}
	applyAll(t, dst, after...)
	if got, want := digest(t, dst), digest(t, src); got != want {
		t.Errorf("after the entries after the snapshot, the digest is %s, want the digest %s of the source", got, want)
	}
}

// TestAMachineWritesNothingAfterAViewBrokeTheTables breaks the Table / State
// layer with a read of a View that fails. The layer calls OnBroken from its
// task, which runs only when the test runs the executor. The small
// thresholds put a large value in a value file, which the read of the View
// reads from the disk. Before the task runs, a
// later install and Apply fail, and write nothing to the disk, and the
// channels of Wait close.
func TestAMachineWritesNothingAfterAViewBrokeTheTables(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })
	src, _ := buildSource(t, vfs.NewMem())
	snap := takeSnapshot(t, src)
	disk := newFaultDisk(vfs.ClassRead, "state/kv/")
	var calls atomic.Int32
	m := openOnBroken(t, disk, &calls)
	defer func() { _ = m.Close() }()
	// The large value is in a value file, which the Get reads.
	applyAll(t, m, entry{at: t0, mutations: []logentry.Mutation{put("a", bigValue)}})
	if err := m.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	wait := m.Views().Wait(2)
	v := view(t, m)
	disk.failing.Store(true)
	if _, _, err := v.Get([]byte("a")); !errors.Is(err, errDisk) {
		t.Fatalf("Get = %v, want %v", err, errDisk)
	}
	_ = v.Close()
	disk.failing.Store(false)
	tables, _ := m.Layers()
	if tables.Broken() == nil {
		t.Fatal("the Table / State layer is not broken after the failed read")
	}
	disk.counting.Store(true)
	if err := m.InstallSnapshot(snap); !errors.Is(err, errDisk) {
		t.Errorf("InstallSnapshot after the broken layer returned %v, want %v", err, errDisk)
	}
	if err := m.Apply(2, mustEncode(t, logentry.Entry{LeaderTime: ids.StampOf(t0), Mutations: []logentry.Mutation{emit(1, 0, "e0")}})); !errors.Is(err, errDisk) {
		t.Errorf("Apply after the broken layer returned %v, want %v", err, errDisk)
	}
	if n := disk.writes.Load(); n != 0 {
		t.Errorf("the Machine wrote %d times to the disk after the layer broke, want 0", n)
	}
	if !isClosed(wait) {
		t.Error("the channel of Wait(2) is open after the layer broke")
	}
	if calls.Load() != 1 {
		t.Errorf("OnBroken was called %d times, want 1", calls.Load())
	}
}

// TestAFailedSnapshotRemovesNoFileAfterOnBroken makes TakeSnapshot fail on
// its first read of a data file of the Table / State layer. Before the
// reads, after the snapshot holds its files, the background work merges the
// runs that the snapshot holds, so that the release of the hold removes
// their files. The release runs before OnBroken: after OnBroken, the
// Machine changes nothing on the disk.
func TestAFailedSnapshotRemovesNoFileAfterOnBroken(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })
	var failing, after atomic.Bool
	var writes atomic.Int64
	disk := vfs.NewFault(vfs.NewMem(), func(class vfs.Class, path string) error {
		if after.Load() && class == vfs.ClassWrite {
			writes.Add(1)
		}
		if failing.Load() && class == vfs.ClassRead && strings.HasPrefix(path, "state/kv/") && strings.HasSuffix(path, ".data") {
			return errDisk
		}
		return nil
	})
	ex := backgroundtest.New(t, clock.Real{})
	m, err := statemachine.Open(disk, "state", statemachine.Options{
		Tables:            kv.Options{Clock: clock.Real{}, Executor: ex, OnBroken: func(error) { after.Store(true) }},
		StreamSegmentSize: smallSegments,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = m.Close() }()
	for i := range 12 {
		applyAll(t, m, entry{at: t0.Add(time.Duration(i) * time.Microsecond), mutations: []logentry.Mutation{put(fmt.Sprintf("k%02d", i), "v"), put("k", fmt.Sprint(i))}})
		if err := m.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
	}
	statemachine.SetCommitHook(func(stage statemachine.CommitStage) {
		if stage == statemachine.StageSnapshotHeld {
			ex.RunUntilQuiet()
			failing.Store(true)
		}
	})
	defer statemachine.SetCommitHook(nil)
	_, err = m.TakeSnapshot()
	failing.Store(false)
	if !errors.Is(err, errDisk) {
		t.Fatalf("TakeSnapshot = %v, want %v", err, errDisk)
	}
	if !after.Load() {
		t.Fatal("OnBroken was not called after the failed snapshot")
	}
	if n := writes.Load(); n != 0 {
		t.Errorf("the Machine changed the disk %d times after OnBroken, want 0", n)
	}
}

func TestInstallSnapshotWaitsForMaintainStreams(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src, _ := buildSource(t, vfs.NewMem())
		snap := takeSnapshot(t, src)
		dst, _ := buildLagging(t, vfs.NewMem())

		gate := newStageGate(statemachine.StageBeforeStreamReclaim)
		statemachine.SetCommitHook(gate.hook)
		defer statemachine.SetCommitHook(nil)
		gate.armed.Store(true)

		var installed atomic.Bool
		err := testworkers.Start(3, func(i int) error {
			switch i {
			case 0:
				_, err := dst.MaintainStreams()
				return err
			case 1:
				<-gate.entered
				err := dst.InstallSnapshot(snap)
				installed.Store(true)
				return err
			}
			<-gate.entered
			synctest.Wait()
			if installed.Load() {
				close(gate.release)
				return errors.New("InstallSnapshot returned while MaintainStreams held the stream layer")
			}
			close(gate.release)
			return nil
		}).Wait()
		if err != nil {
			t.Fatal(err)
		}
	})
}

func TestMaintainStreamsReturnsZeroDuringInstallDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src, _ := buildSource(t, vfs.NewMem())
		snap := takeSnapshot(t, src)
		dst, _ := buildLagging(t, vfs.NewMem())
		old := view(t, dst)

		drainGate := newStageGate(statemachine.StageInstallDrain)
		var reclaimEntered atomic.Bool
		statemachine.SetCommitHook(func(stage statemachine.CommitStage) {
			switch stage {
			case statemachine.StageInstallDrain:
				drainGate.hook(stage)
			case statemachine.StageBeforeStreamReclaim:
				reclaimEntered.Store(true)
			case statemachine.StageAfterStreamMutate, statemachine.StageAfterTablesWrite, statemachine.StageSnapshotHeld, statemachine.StageBrokenReport, statemachine.StageBeforeStoreWrite, statemachine.StageAfterCatalogRecord:
			}
		})
		defer statemachine.SetCommitHook(nil)
		drainGate.armed.Store(true)

		err := testworkers.Start(2, func(i int) error {
			if i == 0 {
				return dst.InstallSnapshot(snap)
			}
			<-drainGate.entered
			res, err := dst.MaintainStreams()
			if err != nil {
				close(drainGate.release)
				_ = old.Close()
				return fmt.Errorf("MaintainStreams during drain: %w", err)
			}
			if res != (stream.MaintenanceResult{}) {
				close(drainGate.release)
				_ = old.Close()
				return fmt.Errorf("MaintainStreams during drain = %+v, want zero", res)
			}
			if reclaimEntered.Load() {
				close(drainGate.release)
				_ = old.Close()
				return errors.New("MaintainStreams entered stream layer while InstallSnapshot was draining")
			}
			close(drainGate.release)
			return old.Close()
		}).Wait()
		if err != nil {
			t.Fatal(err)
		}
	})
}

func TestMaintainStreamsReturnsZeroWhenClosedInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dst, _ := buildLagging(t, vfs.NewMem())
		gate := newStageGate(statemachine.StageBeforeStreamReclaim)
		statemachine.SetCommitHook(gate.hook)
		defer statemachine.SetCommitHook(nil)
		gate.armed.Store(true)

		err := testworkers.Start(2, func(i int) error {
			if i == 0 {
				res, err := dst.MaintainStreams()
				if err != nil {
					return fmt.Errorf("MaintainStreams after Close: %w", err)
				}
				if res != (stream.MaintenanceResult{}) {
					return fmt.Errorf("MaintainStreams after Close = %+v, want zero", res)
				}
				return nil
			}
			<-gate.entered
			cerr := dst.Close()
			close(gate.release)
			return cerr
		}).Wait()
		if err != nil {
			t.Fatal(err)
		}
	})
}
