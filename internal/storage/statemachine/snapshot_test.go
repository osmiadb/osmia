package statemachine_test

import (
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"path"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
)

// bigValue is a value larger than the threshold of a large value, so that
// the Table / State layer keeps it in a value file.
var bigValue = strings.Repeat("v", 40<<10)

// sourceHistory is the history, then an entry of a Data Shard that carries
// a catalog version and a large value, and then an entry that deletes
// events of a segment of stream 2 that stays, so that the segment is
// compactable at the snapshot.
func sourceHistory() []entry {
	h := slices.Clone(history)
	h = append(h,
		entry{at: t0.Add(7 * time.Second), mutations: []logentry.Mutation{put("big", bigValue), emit(2, 5, "f5", "f6", "f7", "f8")}},
		entry{at: t0.Add(8 * time.Second), mutations: []logentry.Mutation{deleteEvents(2, 4, 5), put("e", "10")}},
	)
	return h
}

// afterSnapshot are the entries after the snapshot: they append to the last
// segments, delete events, so that segments retire and compact, drop a
// stream, and write a range deletion.
var afterSnapshot = []entry{
	{at: t0.Add(9 * time.Second), mutations: []logentry.Mutation{emit(1, 9, "e9", "e10"), emit(2, 9, "f9")}},
	{at: t0.Add(9*time.Second + time.Microsecond), mutations: []logentry.Mutation{deleteEvents(1, 7, 10), deleteEvents(2, 5, 8), put("big", "small")}},
	{at: t0.Add(10 * time.Second), mutations: []logentry.Mutation{dropStream(2), delRange("a", "e"), emit(4, 0, "h0")}},
}

// divergent are the entries of a lagging Machine whose state is not a
// state of the history: its keys, its streams, and its catalog version.
var divergent = []entry{
	{at: t0, mutations: []logentry.Mutation{put("zz", "old"), put("a", "other"), emit(7, 0, "x0", "x1", "x2")}},
	{at: t0.Add(time.Microsecond), mutations: []logentry.Mutation{emit(1, 0, "y0"), deleteEvents(7, 0, 1)}},
}

// applyEntry applies e at the next LSN of m, with the catalog version
// catalog.
func applyEntry(t *testing.T, m *statemachine.Machine, e entry, catalog logentry.LSN) {
	t.Helper()
	lsn := m.AppliedLSN() + 1
	if err := m.Apply(lsn, mustEncode(t, logentry.Entry{LeaderTime: ids.StampOf(e.at), CatalogVersion: catalog, Mutations: e.mutations})); err != nil {
		t.Fatalf("Apply the entry at LSN %d: %v", lsn, err)
	}
}

// buildSource applies sourceHistory to a Machine on fsys with small
// segments, the entry at the last LSN with the catalog version 5, and
// returns the Machine and its executor.
func buildSource(t *testing.T, fsys vfs.FS) (*statemachine.Machine, *background.Executor) {
	t.Helper()
	m, ex := openMachine(t, fsys, smallSegments)
	h := sourceHistory()
	applyAll(t, m, h[:len(h)-1]...)
	applyEntry(t, m, h[len(h)-1], 5)
	return m, ex
}

// buildLagging applies divergent to a Machine on fsys, with the catalog
// version 2, and makes a checkpoint.
func buildLagging(t *testing.T, fsys vfs.FS) (*statemachine.Machine, *background.Executor) {
	t.Helper()
	m, ex := openMachine(t, fsys, smallSegments)
	for _, e := range divergent {
		applyEntry(t, m, e, 2)
	}
	if err := m.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	return m, ex
}

// takeSnapshot takes a snapshot of m, and closes it at the end of the test.
func takeSnapshot(t *testing.T, m *statemachine.Machine) *statemachine.Snapshot {
	t.Helper()
	snap, err := m.TakeSnapshot()
	if err != nil {
		t.Fatalf("TakeSnapshot: %v", err)
	}
	t.Cleanup(func() {
		if err := snap.Close(); err != nil {
			t.Errorf("Close of the snapshot: %v", err)
		}
	})
	return snap
}

// checkOnlyLayers fails the test when the directory "state" on fsys holds a
// name other than the two layers.
func checkOnlyLayers(t *testing.T, fsys vfs.FS) {
	t.Helper()
	names, err := fsys.List("state")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if want := []string{"columnar", "kv", "streams"}; !slices.Equal(names, want) {
		t.Errorf("the directory of the Machine holds %v, want %v", names, want)
	}
}

// TestInstallSnapshotGivesTheStateOfTheSource takes a snapshot of a source
// Machine, applies more entries to the source while the snapshot is open,
// with flushes, removals, and compactions of the Stream layer, and installs
// the snapshot into a running Machine that lags with another state. The
// target then has the state of the source at the LSN of the snapshot, and
// after the entries after it, the state of the source. The disk holds the
// same state at the next open.
func TestInstallSnapshotGivesTheStateOfTheSource(t *testing.T) {
	src, srcEx := buildSource(t, vfs.NewMem())
	want := digest(t, src)
	snap := takeSnapshot(t, src)
	if snap.LSN() != src.AppliedLSN() {
		t.Fatalf("the snapshot is at LSN %d, want %d", snap.LSN(), src.AppliedLSN())
	}
	files := snap.Files()
	if !slices.IsSortedFunc(files, func(a, b statemachine.SnapshotFile) int { return strings.Compare(a.Path, b.Path) }) {
		t.Errorf("the files of the snapshot are not in the order of their paths: %v", files)
	}
	for _, e := range afterSnapshot {
		applyAll(t, src, e)
		checkpointAndWait(t, srcEx, src)
	}

	fsys := vfs.NewMem()
	dst, _ := buildLagging(t, fsys)
	wait := dst.Views().Wait(snap.LSN())
	if err := dst.InstallSnapshot(snap); err != nil {
		t.Fatalf("InstallSnapshot: %v", err)
	}
	if got := digest(t, dst); got != want {
		t.Errorf("after the install, the digest is %s, want the digest %s of the source at the snapshot", got, want)
	}
	if dst.AppliedLSN() != snap.LSN() || dst.CatalogVersion() != 5 || dst.LeaderTime() != opt.Some(ids.StampOf(t0.Add(8*time.Second))) {
		t.Errorf("after the install, the Machine is at LSN %d, catalog version %d, leader time %v; want %d, 5, %s", dst.AppliedLSN(), dst.CatalogVersion(), dst.LeaderTime(), snap.LSN(), t0.Add(8*time.Second))
	}
	if !isClosed(wait) {
		t.Error("the channel of Wait for the LSN of the snapshot is open after the install")
	}
	v := view(t, dst)
	if v.LSN() != snap.LSN() || v.CatalogVersion() != 5 {
		t.Errorf("a View after the install is at LSN %d with catalog version %d, want %d and 5", v.LSN(), v.CatalogVersion(), snap.LSN())
	}
	closeView(t, v)
	checkOnlyLayers(t, fsys)

	if err := dst.Apply(dst.AppliedLSN()+1, mustEncode(t, logentry.Entry{LeaderTime: ids.StampOf(t0)})); err == nil {
		t.Error("Apply of an entry whose leader time is before the leader time of the snapshot succeeded")
	}
	for _, e := range afterSnapshot {
		applyAll(t, dst, e)
	}
	if got, want := digest(t, dst), digest(t, src); got != want {
		t.Errorf("after the entries after the snapshot, the digest is %s, want the digest %s of the source", got, want)
	}
	after := digest(t, dst)
	if err := dst.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	again, _ := openMachine(t, fsys, smallSegments)
	if got := digest(t, again); got != after {
		t.Errorf("after the open, the digest is %s, want %s", got, after)
	}
}

// TestInstallSnapshotIntoAnEmptyMachine installs a snapshot into a Machine
// that applied no entry.
func TestInstallSnapshotIntoAnEmptyMachine(t *testing.T) {
	src, _ := buildSource(t, vfs.NewMem())
	snap := takeSnapshot(t, src)
	fsys := vfs.NewMem()
	dst, _ := openMachine(t, fsys, smallSegments)
	if err := dst.InstallSnapshot(snap); err != nil {
		t.Fatalf("InstallSnapshot: %v", err)
	}
	if got, want := digest(t, dst), digest(t, src); got != want {
		t.Errorf("after the install, the digest is %s, want %s", got, want)
	}
	checkOnlyLayers(t, fsys)
}

// changedSource is a snapshot whose files change compared to another one.
type changedSource struct {
	statemachine.SnapshotSource
	lsn   logentry.LSN
	files []statemachine.SnapshotFile
	// data, when it is not nil, gives the bytes of each file in place of
	// the bytes of the snapshot.
	data func(path string) ([]byte, bool)
}

func (c changedSource) LSN() logentry.LSN                  { return c.lsn }
func (c changedSource) Files() []statemachine.SnapshotFile { return c.files }
func (c changedSource) Open(path string) (*io.SectionReader, error) {
	if c.data != nil {
		if b, ok := c.data(path); ok {
			return io.NewSectionReader(strings.NewReader(string(b)), 0, int64(len(b))), nil
		}
	}
	return c.SnapshotSource.Open(path)
}

// TestInstallSnapshotRefusesASnapshotThatIsNotWhole installs snapshots that
// are not whole states after the LSN of the target. Each install fails, and
// leaves the target as it was: it applies the next entry, and its directory
// holds only its layers.
func TestInstallSnapshotRefusesASnapshotThatIsNotWhole(t *testing.T) {
	src, _ := buildSource(t, vfs.NewMem())
	snap := takeSnapshot(t, src)
	files := snap.Files()
	last := files[len(files)-1]
	if !strings.HasPrefix(last.Path, "streams/") {
		t.Fatalf("the last file of the snapshot is %s, want a segment file", last.Path)
	}
	changeLast := func(f func(*statemachine.SnapshotFile)) []statemachine.SnapshotFile {
		out := slices.Clone(files)
		f(&out[len(out)-1])
		return out
	}
	// zeroManifest has the manifest of the snapshot with bytes of zero,
	// and their checksum.
	zeroManifest := slices.Clone(files)
	var manifest string
	for i, f := range zeroManifest {
		if strings.HasPrefix(f.Path, "kv/") && strings.HasSuffix(f.Path, ".manifest") {
			manifest = f.Path
			zeroManifest[i].CRC32C = crc32.Checksum(make([]byte, f.Size), crc32.MakeTable(crc32.Castagnoli))
		}
	}
	type refused struct {
		name string
		src  statemachine.SnapshotSource
	}
	cases := []refused{
		{"a checksum that does not match", changedSource{SnapshotSource: snap, lsn: snap.LSN(), files: changeLast(func(f *statemachine.SnapshotFile) { f.CRC32C++ })}},
		{"a size that is shorter", changedSource{SnapshotSource: snap, lsn: snap.LSN(), files: changeLast(func(f *statemachine.SnapshotFile) { f.Size-- })}},
		{"a size that is longer", changedSource{SnapshotSource: snap, lsn: snap.LSN(), files: changeLast(func(f *statemachine.SnapshotFile) { f.Size++ })}},
		{"a path outside the layers", changedSource{SnapshotSource: snap, lsn: snap.LSN(), files: changeLast(func(f *statemachine.SnapshotFile) { f.Path = "streams/zz/.." })}},
		{"paths out of order", changedSource{SnapshotSource: snap, lsn: snap.LSN(), files: append(slices.Clone(files), files[0])}},
		{"a missing file", changedSource{SnapshotSource: snap, lsn: snap.LSN(), files: slices.DeleteFunc(slices.Clone(files), func(f statemachine.SnapshotFile) bool {
			return strings.HasPrefix(f.Path, "kv/") && !strings.HasSuffix(f.Path, ".manifest")
		})}},
		{"another LSN", changedSource{SnapshotSource: snap, lsn: snap.LSN() + 1, files: files}},
		{"a file that cannot be read", changedSource{SnapshotSource: snap, lsn: snap.LSN(), files: append(slices.Clone(files[:len(files)-1]), statemachine.SnapshotFile{Path: last.Path + "x"})}},
		{"a manifest that is not valid", changedSource{SnapshotSource: snap, lsn: snap.LSN(), files: zeroManifest, data: func(path string) ([]byte, bool) {
			if path != manifest {
				return nil, false
			}
			for _, f := range zeroManifest {
				if f.Path == path {
					return make([]byte, f.Size), true
				}
			}
			return nil, false
		}}},
		{"an LSN that is not after the target", changedSource{SnapshotSource: snap, lsn: 1, files: files}},
	}
	// A source that did not check its files names the checksum of the bytes
	// that it gives, which are not the bytes of the file.
	kinds := map[string]bool{}
	for i, f := range files {
		kind := path.Ext(f.Path)
		if kinds[kind] || kind == ".manifest" {
			continue
		}
		kinds[kind] = true
		r, err := snap.Open(f.Path)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(r)
		if err != nil {
			t.Fatal(err)
		}
		data[len(data)/2] ^= 1
		changed := slices.Clone(files)
		changed[i].CRC32C = crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli))
		cases = append(cases, refused{"a changed " + kind + " file", changedSource{SnapshotSource: snap, lsn: snap.LSN(), files: changed, data: func(path string) ([]byte, bool) {
			return data, path == f.Path
		}}})
	}
	if !kinds[".data"] || !kinds[".seg"] {
		t.Fatalf("the snapshot has the kinds %v, want .data and .seg", kinds)
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			fsys := vfs.NewMem()
			dst, _ := buildLagging(t, fsys)
			before := digest(t, dst)
			if err := dst.InstallSnapshot(c.src); err == nil {
				t.Fatal("InstallSnapshot succeeded")
			}
			if got := digest(t, dst); got != before {
				t.Errorf("after the failed install, the digest is %s, want %s", got, before)
			}
			checkOnlyLayers(t, fsys)
			applyAll(t, dst, entry{at: t0.Add(2 * time.Microsecond), mutations: []logentry.Mutation{put("after", "1"), emit(7, 3, "x3")}})
			v := view(t, dst)
			closeView(t, v)
		})
	}
}

// TestTakeSnapshotFailsAfterClose checks that a closed Machine takes no
// snapshot and installs none, and that a snapshot fails to open its files
// after its Close.
func TestTakeSnapshotFailsAfterClose(t *testing.T) {
	src, _ := buildSource(t, vfs.NewMem())
	snap, err := src.TakeSnapshot()
	if err != nil {
		t.Fatalf("TakeSnapshot: %v", err)
	}
	if err := snap.Close(); err != nil {
		t.Fatalf("Close of the snapshot: %v", err)
	}
	if _, err := snap.Open(snap.Files()[0].Path); !errors.Is(err, statemachine.ErrSnapshotClosed) {
		t.Errorf("Open after Close returned %v, want %v", err, statemachine.ErrSnapshotClosed)
	}
	if err := src.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := src.TakeSnapshot(); !errors.Is(err, statemachine.ErrClosed) {
		t.Errorf("TakeSnapshot after Close returned %v, want %v", err, statemachine.ErrClosed)
	}
	if err := src.InstallSnapshot(snap); !errors.Is(err, statemachine.ErrClosed) {
		t.Errorf("InstallSnapshot after Close returned %v, want %v", err, statemachine.ErrClosed)
	}
}

// TestASnapshotKeepsASegmentThatWaitsForItsCompaction makes a segment that
// is not the last one compactable while a View holds the state before, so
// that the Stream layer does not compact it yet, and takes a snapshot at a
// later LSN. The View then closes, and more checkpoints let the Stream layer
// remove and compact what it can. The snapshot still reads the file of the
// segment, and installs the state of the source. After the snapshot closes,
// the Stream layer compacts the segment, and removes the file.
func TestASnapshotKeepsASegmentThatWaitsForItsCompaction(t *testing.T) {
	fsys := vfs.NewMem()
	src, ex := openMachine(t, fsys, smallSegments)
	// Each segment of stream 9 holds three empty events.
	applyAll(t, src, entry{at: t0, mutations: []logentry.Mutation{emit(9, 0, "", "", "", "", "", "", "", "", "")}})
	checkpointAndWait(t, ex, src)
	v := view(t, src)
	applyAll(t, src,
		entry{at: t0.Add(time.Microsecond), mutations: []logentry.Mutation{deleteEvents(9, 3, 5)}},
		entry{at: t0.Add(2 * time.Microsecond), mutations: []logentry.Mutation{put("a", "1")}},
	)
	checkpointAndWait(t, ex, src)
	want := digest(t, src)
	snap := takeSnapshot(t, src)
	closeView(t, v)
	for i := range 3 {
		applyAll(t, src, entry{at: t0.Add(time.Duration(3+i) * time.Microsecond), mutations: []logentry.Mutation{put("b", "1")}})
		checkpointAndWait(t, ex, src)
	}
	dst, _ := openMachine(t, vfs.NewMem(), smallSegments)
	if err := dst.InstallSnapshot(snap); err != nil {
		t.Fatalf("InstallSnapshot: %v", err)
	}
	if got := digest(t, dst); got != want {
		t.Errorf("after the install, the digest is %s, want %s", got, want)
	}
	const file = "00000000000000000003-00000000.seg"
	stream9 := fmt.Sprintf("%020d", 9)
	if !slices.Contains(segmentFiles(t, fsys)[stream9], file) {
		t.Fatalf("the file %s of stream 9 is removed while the snapshot is open: %v", file, segmentFiles(t, fsys))
	}
	if err := snap.Close(); err != nil {
		t.Fatalf("Close of the snapshot: %v", err)
	}
	for i := range 2 {
		applyAll(t, src, entry{at: t0.Add(time.Duration(6+i) * time.Microsecond), mutations: []logentry.Mutation{put("b", "2")}})
		checkpointAndWait(t, ex, src)
	}
	if slices.Contains(segmentFiles(t, fsys)[stream9], file) {
		t.Errorf("the file %s of stream 9 stays after the snapshot closed: %v", file, segmentFiles(t, fsys))
	}
}

// TestAnInstallEndsTheSnapshotsOfTheMachine takes a snapshot of a Machine,
// opens a reader of one of its files, and installs another snapshot into the
// Machine. The reader and a new Open then fail with ErrSnapshotClosed: they
// do not read the files of the installed state.
func TestAnInstallEndsTheSnapshotsOfTheMachine(t *testing.T) {
	src, _ := buildSource(t, vfs.NewMem())
	snap := takeSnapshot(t, src)
	dst, _ := buildLagging(t, vfs.NewMem())
	own := takeSnapshot(t, dst)
	var segment string
	for _, f := range own.Files() {
		if strings.HasPrefix(f.Path, "streams/") {
			segment = f.Path
		}
	}
	r, err := own.Open(segment)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if _, err := r.ReadAt(make([]byte, 1), 0); err != nil {
		t.Fatalf("ReadAt before the install: %v", err)
	}
	if err := dst.InstallSnapshot(snap); err != nil {
		t.Fatalf("InstallSnapshot: %v", err)
	}
	if _, err := r.ReadAt(make([]byte, 1), 0); !errors.Is(err, statemachine.ErrSnapshotClosed) {
		t.Errorf("ReadAt of a reader of the snapshot before the install returned %v, want %v", err, statemachine.ErrSnapshotClosed)
	}
	if _, err := own.Open(segment); !errors.Is(err, statemachine.ErrSnapshotClosed) {
		t.Errorf("Open of the snapshot before the install returned %v, want %v", err, statemachine.ErrSnapshotClosed)
	}
}

// TestASnapshotReadsAHeldSegmentAfterItsStreamIDIsUsedAgain takes a snapshot,
// and then drops a stream and appends to its ID again, so that the Stream
// layer moves the directory of the dropped stream, and the new stream has
// a segment file with the name of a file of the snapshot. The snapshot still
// reads the file of the dropped stream, and installs the state of the source.
func TestASnapshotReadsAHeldSegmentAfterItsStreamIDIsUsedAgain(t *testing.T) {
	src, ex := openMachine(t, vfs.NewMem(), smallSegments)
	applyAll(t, src, entry{at: t0, mutations: []logentry.Mutation{emit(5, 0, "a0", "a1"), put("k", "1")}})
	want := digest(t, src)
	snap := takeSnapshot(t, src)
	applyAll(t, src,
		entry{at: t0.Add(time.Microsecond), mutations: []logentry.Mutation{dropStream(5)}},
		entry{at: t0.Add(2 * time.Microsecond), mutations: []logentry.Mutation{emit(5, 0, "b0", "b1")}},
	)
	checkpointAndWait(t, ex, src)
	dst, _ := openMachine(t, vfs.NewMem(), smallSegments)
	if err := dst.InstallSnapshot(snap); err != nil {
		t.Fatalf("InstallSnapshot: %v", err)
	}
	if got := digest(t, dst); got != want {
		t.Errorf("after the install, the digest is %s, want %s", got, want)
	}
}

// The function that InstallSnapshotWith calls runs after the install opened
// the installed state and before the Views give it: it reads the installed
// state through its View, while Applied returns the LSN before the install
// and the channel of Wait at the LSN of the snapshot is open. After the
// install, the channel is closed and Applied returns the LSN of the snapshot.
func TestTheHookOfAnInstallRunsBeforeTheInstalledStateIsPublished(t *testing.T) {
	src, _ := buildSource(t, vfs.NewMem())
	snap := takeSnapshot(t, src)
	dst, _ := buildLagging(t, vfs.NewMem())
	before, err := dst.Views().Applied()
	if err != nil {
		t.Fatal(err)
	}
	wait := dst.Views().Wait(snap.LSN())
	ran := false
	err = dst.InstallSnapshotWith(snap, func(v *statemachine.View) error {
		ran = true
		if v.LSN() != snap.LSN() || v.CatalogVersion() != 5 {
			t.Errorf("the View of the hook is at LSN %d with the catalog version %d, want %d and 5", v.LSN(), v.CatalogVersion(), snap.LSN())
		}
		if lsn, err := dst.Views().Applied(); err != nil || lsn != before {
			t.Errorf("in the hook, Applied = %d, %v, want the LSN %d before the install", lsn, err, before)
		}
		select {
		case <-wait:
			t.Error("in the hook, the channel of Wait at the LSN of the snapshot is closed")
		default:
		}
		return nil
	})
	if err != nil || !ran {
		t.Fatalf("InstallSnapshotWith = %v, and the hook ran: %t", err, ran)
	}
	select {
	case <-wait:
	default:
		t.Fatal("after the install, the channel of Wait at the LSN of the snapshot is open")
	}
	if lsn, err := dst.Views().Applied(); err != nil || lsn != snap.LSN() {
		t.Errorf("after the install, Applied = %d, %v, want %d", lsn, err, snap.LSN())
	}
}

// TestASnapshotOpensEachFileOnce takes a snapshot and reads each of its files
// in small steps, many more than its files. The reads open no file: the
// snapshot keeps open each file on the disk that it opened for its
// checksum, and closes the files at its Close. The test runs no background
// step, and waits for the flushes of the KV Store before the reads, so that
// no background work opens a file during the reads.
func TestASnapshotOpensEachFileOnce(t *testing.T) {
	fsys := newFDFS()
	ex := background.New(background.Options{Clock: clock.Real{}, Stepped: true})
	t.Cleanup(func() {
		if err := ex.Close(); err != nil {
			t.Error(err)
		}
	})
	m, err := statemachine.Open(fsys, "state", statemachine.Options{Tables: kv.Options{Clock: clock.Real{}, Executor: ex}, StreamSegmentSize: smallSegments})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := m.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	h := sourceHistory()
	applyAll(t, m, h[:len(h)-1]...)
	applyEntry(t, m, h[len(h)-1], 5)
	snap, err := m.TakeSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	// The stage of the KV flushes runs on its own goroutine, and the flush
	// of TakeSnapshot can leave a pass of it that reads the files of the
	// KV Store. The test waits for the stage with the tasks paused, so that
	// no step replaces a file of the snapshot.
	ex.Pause(background.Autonomous)
	ex.Pause(background.Maintenance)
	ex.RunUntilQuiet()
	// The KV Store can keep its files open too: the Close of the snapshot
	// closes the one that the snapshot opened.
	disk := map[string]int{}
	for _, f := range snap.Files() {
		if path := "state/" + f.Path; strings.HasSuffix(path, ".data") || strings.HasSuffix(path, ".value") || strings.HasSuffix(path, ".cpart") {
			disk[path] = fsys.openOf(path)
		}
	}
	if len(disk) == 0 {
		t.Fatal("the snapshot reads no data file, value file, or .cpart file")
	}
	before, reads := fsys.openCalls(), 0
	for _, f := range snap.Files() {
		r, err := snap.Open(f.Path)
		if err != nil {
			t.Fatal(err)
		}
		h := crc32.New(crc32.MakeTable(crc32.Castagnoli))
		buf := make([]byte, 7)
		for off := int64(0); off < f.Size; off += int64(len(buf)) {
			n, err := r.ReadAt(buf, off)
			if err != nil && !errors.Is(err, io.EOF) {
				t.Fatalf("read %s at %d: %v", f.Path, off, err)
			}
			h.Write(buf[:n])
			reads++
		}
		if h.Sum32() != f.CRC32C {
			t.Fatalf("the file %s reads with the CRC-32C %08x, want %08x", f.Path, h.Sum32(), f.CRC32C)
		}
	}
	if opens := fsys.openCalls() - before; opens != 0 || reads <= 10*len(snap.Files()) {
		t.Fatalf("%d reads of a snapshot of %d files opened %d files, want none", reads, len(snap.Files()), opens)
	}
	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}
	for path, n := range disk {
		if got := fsys.openOf(path); got != n-1 {
			t.Errorf("the file %s has %d open files after the Close of the snapshot, and had %d before", path, got, n)
		}
	}
}

// TestTheCloseOfASnapshotReturnsAFailedCloseOfAFile reads a file of a
// snapshot, so that the snapshot keeps it open, and fails its close. The
// Close of the snapshot returns the error of the close.
func TestTheCloseOfASnapshotReturnsAFailedCloseOfAFile(t *testing.T) {
	fsys := newFDFS()
	m, _ := buildSource(t, fsys)
	snap, err := m.TakeSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	fsys.setFailClose(true)
	err = snap.Close()
	fsys.setFailClose(false)
	if !errors.Is(err, syscall.EIO) {
		t.Fatalf("Close of the snapshot = %v, want the error of the close of a file", err)
	}
}

// TestInstallSnapshotClearsStaleInitialDeleted verifies that InstallSnapshot
// discards InitialDeleted stamps configured at open time so segments lacking
// stamps on the installed snapshot start from current uptime.
func TestInstallSnapshotClearsStaleInitialDeleted(t *testing.T) {
	src, _ := openMachine(t, vfs.NewMem(), smallSegments)
	applyEntry(t, src, entry{at: t0, mutations: []logentry.Mutation{emit(1, 0, "d0", "k1", "k2")}}, 1)
	applyEntry(t, src, entry{at: t0.Add(time.Second), mutations: []logentry.Mutation{
		logentry.StreamDelete{Stream: 1, Ranges: []logentry.StreamPosRange{{Start: 0, End: 1}}, Erase: true},
	}}, 1)
	snap := takeSnapshot(t, src)

	var uptimeNow atomic.Int64
	uptimeNow.Store(int64(5 * time.Hour))
	clk := clock.NewVirtual(clock.Real{})
	ex := background.New(background.Options{Clock: clk, Stepped: true})
	pool := kv.NewPool(kv.PoolOptions{})
	t.Cleanup(func() {
		_ = pool.Close()
		_ = ex.Close()
	})
	dst, err := statemachine.Open(vfs.NewMem(), "state", statemachine.Options{
		Tables: kv.Options{OnBroken: func(error) {}, Clock: clk, Pool: pool, Executor: ex},
		Streams: stream.Options{
			OnBroken:    func(error) {},
			Files:       pool.Files(),
			SegmentSize: 1024,
			Timeline: stream.LiveTimeline{
				Now: func() time.Duration { return time.Duration(uptimeNow.Load()) },
				InitialDeleted: map[logentry.StreamID]map[ids.StreamPos]time.Duration{
					1: {0: time.Hour},
				},
			},
		},
		Columnar: columnar.Options{Cache: columnar.NewChunkCache(0), OnCorrupt: func(error) {}, OnFatalIO: func(error) {}, Files: pool.Files()},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dst.Close() })
	if err := dst.InstallSnapshot(snap); err != nil {
		t.Fatalf("InstallSnapshot: %v", err)
	}
	stamps := dst.StreamDeletedStamps()
	if len(stamps) != 1 || stamps[0].Stream != 1 || stamps[0].First != 0 || stamps[0].DeletedAt != opt.Some(5*time.Hour) {
		t.Fatalf("StreamDeletedStamps after InstallSnapshot = %+v, want [{1 0 5h}]", stamps)
	}
}
