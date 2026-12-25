package statemachine_test

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// TestCheckFileFindsOtherBytes checks a file of each kind: its own bytes
// pass, and give their checksums. One changed bit, a byte less, and a byte
// more fail, and only the bytes of a manifest can change with no error.
func TestCheckFileFindsOtherBytes(t *testing.T) {
	src, _ := buildSource(t, vfs.NewMem())
	snap := takeSnapshot(t, src)
	files := map[string][]byte{}
	for _, f := range snap.Files() {
		r, err := snap.Open(f.Path)
		if err != nil {
			t.Fatal(err)
		}
		if files[f.Path], err = io.ReadAll(r); err != nil {
			t.Fatal(err)
		}
	}
	part := []byte("the bytes of a .cpart file or of a value file")
	files[fmt.Sprintf("columnar/%x.cpart", sha256.Sum256(part))] = part
	files[fmt.Sprintf("kv/%x.value", sha256.Sum256(part))] = part
	kinds := map[string]bool{}
	for path, data := range files {
		kind := filepath.Ext(path)
		kinds[kind] = true
		size := int64(len(data))
		sums, err := statemachine.CheckFile(path, size, bytes.NewReader(data))
		if want := (statemachine.FileSums{SHA256: sha256.Sum256(data), CRC32C: crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli))}); err != nil || sums != want {
			t.Errorf("CheckFile(%s) = %x, %v, want %x", path, sums, err, want)
		}
		for _, off := range []int{0, len(data) / 2, len(data) - 1} {
			changed := bytes.Clone(data)
			changed[off] ^= 1
			if _, err := statemachine.CheckFile(path, size, bytes.NewReader(changed)); (err == nil) != (kind == ".manifest") {
				t.Errorf("CheckFile(%s) with a changed byte %d = %v", path, off, err)
			}
		}
		if _, err := statemachine.CheckFile(path, size, bytes.NewReader(data[:size-1])); err == nil {
			t.Errorf("CheckFile(%s) with a byte less succeeded", path)
		}
		if _, err := statemachine.CheckFile(path, size, bytes.NewReader(append(bytes.Clone(data), 0))); err == nil {
			t.Errorf("CheckFile(%s) with a byte more succeeded", path)
		}
		if _, err := statemachine.CheckFile(path, -1, bytes.NewReader(data)); err == nil {
			t.Errorf("CheckFile(%s) with a negative size succeeded", path)
		}
	}
	for _, kind := range []string{".data", ".value", ".cpart", ".seg", ".manifest"} {
		if !kinds[kind] {
			t.Errorf("the test has no %s file: %v", kind, kinds)
		}
	}
}

// TestCheckFileRefusesAFileOfNoKind checks files whose names say nothing
// about their bytes. A new kind of file is in no copy until CheckFile knows
// how to check it.
func TestCheckFileRefusesAFileOfNoKind(t *testing.T) {
	sum := fmt.Sprintf("%x", sha256.Sum256(nil))
	for _, path := range []string{
		"kv/lock",
		"kv/" + sum,
		"kv/" + sum + ".index",
		"kv/" + sum + ".cpart",
		"columnar/" + sum + ".data",
		"columnar/00000000000000000006.manifest",
		"streams/00000000000000000004/index",
		"streams/00000000000000000004/00000000000000000000-00000000.seg.tmp",
		"streams/00000000000000000004/" + sum + ".data",
		"vector/" + sum + ".data",
	} {
		if _, err := statemachine.CheckFile(path, 0, strings.NewReader("")); err == nil {
			t.Errorf("CheckFile(%s) succeeded", path)
		}
	}
}

var errReadFault = errors.New("injected read fault")

// TestAHeldFileThatChangesStopsTheMachine reads a held file as a copy does:
// a check that its caller ends does not stop the Machine. When the file
// changes, becomes shorter, or fails to read after its check, the second read
// gives neither its last byte nor an end, closes the snapshot, and stops the
// Machine.
func TestAHeldFileThatChangesStopsTheMachine(t *testing.T) {
	openHeld := func(t *testing.T) (*statemachine.Machine, vfs.FS, *atomic.Bool, *atomic.Int32, *statemachine.HeldSnapshot, statemachine.SnapshotFile) {
		t.Helper()
		mem := vfs.NewMem()
		var fail atomic.Bool
		var broken atomic.Int32
		fsys := &vfstest.HookFS{
			Base: mem,
			OnOpen: func(base vfs.FS, name string) (vfs.File, error) {
				f, err := base.Open(name)
				if err != nil {
					return nil, err
				}
				return &vfstest.HookFile{
					Base: f,
					OnReadAt: func(base vfs.File, p []byte, off int64) (int, error) {
						if fail.Load() {
							return 0, errReadFault
						}
						return base.ReadAt(p, off)
					},
				}, nil
			},
		}
		m, err := statemachine.Open(fsys, "state", statemachine.Options{
			Tables: kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{}), OnBroken: func(error) { broken.Add(1) }},
		})
		if err != nil {
			t.Fatal(err)
		}
		// The close fails after the Machine stopped.
		t.Cleanup(func() {
			fail.Store(false)
			_ = m.Close()
		})
		applyAll(t, m, sourceHistory()...)
		attempt, err := m.BeginHold()
		if err != nil {
			t.Fatal(err)
		}
		held, err := attempt.(*statemachine.PendingHold).Wait(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = held.Close() })
		var file statemachine.SnapshotFile
		for _, f := range held.Files() {
			if strings.HasSuffix(f.Path, ".data") {
				file = f
			}
		}
		return m, mem, &fail, &broken, held, file
	}

	readAll := func(t *testing.T, held *statemachine.HeldSnapshot, path string, sums statemachine.FileSums) (int, error) {
		t.Helper()
		r, err := held.Open(path, sums)
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for {
			k, err := r.Read(make([]byte, 100))
			n += k
			if err != nil {
				return n, err
			}
		}
	}

	t.Run("changed", func(t *testing.T) {
		m, fsys, _, broken, held, file := openHeld(t)
		errEnded := errors.New("the copy ended")
		if _, err := held.Check(file.Path, func() error { return errEnded }); !errors.Is(err, errEnded) {
			t.Errorf("Check of a copy that ended = %v, want %v", err, errEnded)
		}
		if n := broken.Load(); n != 0 {
			t.Fatalf("Check of a copy that ended stopped the Machine")
		}
		applyAll(t, m, entry{at: t0.Add(9 * time.Second), mutations: []logentry.Mutation{put("after", "1")}})
		sums, err := held.Check(file.Path, func() error { return nil })
		if err != nil {
			t.Fatal(err)
		}
		if n, err := readAll(t, held, file.Path, sums); int64(n) != file.Size || !errors.Is(err, io.EOF) {
			t.Fatalf("the second read gave %d bytes and %v, want %d and the end", n, err, file.Size)
		}
		w, err := fsys.OpenReadWrite(filepath.Join("state", filepath.FromSlash(file.Path)))
		if err != nil {
			t.Fatal(err)
		}
		b := make([]byte, 1)
		if _, err := w.ReadAt(b, 0); err != nil {
			t.Fatal(err)
		}
		b[0] ^= 1
		if _, err := w.WriteAt(b, 0); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		if n, err := readAll(t, held, file.Path, sums); int64(n) >= file.Size || !errors.Is(err, statemachine.ErrDataCorrupted) {
			t.Errorf("the second read of a changed file gave %d of %d bytes and %v, want fewer and an error of corrupted data", n, file.Size, err)
		}
		if broken.Load() == 0 {
			t.Error("a held file that changed did not stop the Machine")
		}
		if _, err := held.Open(file.Path, sums); !errors.Is(err, statemachine.ErrSnapshotClosed) {
			t.Errorf("Open after a changed file = %v, want ErrSnapshotClosed", err)
		}
	})

	t.Run("shorter", func(t *testing.T) {
		_, fsys, _, broken, held, file := openHeld(t)
		sums, err := held.Check(file.Path, func() error { return nil })
		if err != nil {
			t.Fatal(err)
		}
		w, err := fsys.OpenReadWrite(filepath.Join("state", filepath.FromSlash(file.Path)))
		if err != nil {
			t.Fatal(err)
		}
		if err := errors.Join(w.Truncate(file.Size-1), w.Close()); err != nil {
			t.Fatal(err)
		}
		if n, err := readAll(t, held, file.Path, sums); int64(n) >= file.Size || !errors.Is(err, statemachine.ErrDataCorrupted) {
			t.Errorf("the second read of a shorter file gave %d of %d bytes and %v, want fewer and an error of corrupted data", n, file.Size, err)
		}
		if broken.Load() == 0 {
			t.Error("a held file that became shorter did not stop the Machine")
		}
		if _, err := held.Open(file.Path, sums); !errors.Is(err, statemachine.ErrSnapshotClosed) {
			t.Errorf("Open after a shorter file = %v, want ErrSnapshotClosed", err)
		}
	})

	t.Run("read_error", func(t *testing.T) {
		_, _, fail, broken, held, file := openHeld(t)
		sums, err := held.Check(file.Path, func() error { return nil })
		if err != nil {
			t.Fatal(err)
		}
		fail.Store(true)
		n, err := readAll(t, held, file.Path, sums)
		fail.Store(false)
		if n != 0 || !errors.Is(err, statemachine.ErrDataCorrupted) || !errors.Is(err, errReadFault) {
			t.Errorf("the second read with a read fault gave %d bytes and %v, want 0 and corrupted data wrapping errReadFault", n, err)
		}
		if broken.Load() == 0 {
			t.Error("a read fault on the second read of a held file did not stop the Machine")
		}
		if _, err := held.Open(file.Path, sums); !errors.Is(err, statemachine.ErrSnapshotClosed) {
			t.Errorf("Open after a read fault = %v, want ErrSnapshotClosed", err)
		}
	})
}

// TestClosingSnapshotDuringCheckAndOpenDoesNotStopTheMachine closes a held
// snapshot during Check and before a read of Open. Neither case stops the
// Machine or reports corrupted data.
func TestClosingSnapshotDuringCheckAndOpenDoesNotStopTheMachine(t *testing.T) {
	openHeld := func(t *testing.T, ext string, minSize int64) (*statemachine.Machine, *statemachine.HeldSnapshot, statemachine.SnapshotFile, *atomic.Int32) {
		t.Helper()
		var broken atomic.Int32
		m, err := statemachine.Open(vfs.NewMem(), "state", statemachine.Options{
			Tables: kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{}), OnBroken: func(error) { broken.Add(1) }},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = m.Close() })
		applyAll(t, m, sourceHistory()...)
		if ext == ".seg" && minSize > 0 {
			applyAll(t, m, entry{
				at:        t0.Add(9 * time.Second),
				mutations: []logentry.Mutation{emit(9, 0, strings.Repeat("s", int(minSize)))},
			})
		}
		attempt, err := m.BeginHold()
		if err != nil {
			t.Fatal(err)
		}
		held, err := attempt.(*statemachine.PendingHold).Wait(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = held.Close() })
		var file statemachine.SnapshotFile
		for _, f := range held.Files() {
			if strings.HasSuffix(f.Path, ext) && f.Size >= minSize {
				file = f
			}
		}
		if file.Path == "" {
			t.Fatalf("held snapshot has no %s file of at least %d bytes: %v", ext, minSize, held.Files())
		}
		return m, held, file, &broken
	}

	assertStillRunning := func(t *testing.T, m *statemachine.Machine, broken *atomic.Int32) {
		t.Helper()
		if n := broken.Load(); n != 0 {
			t.Fatalf("closing the snapshot stopped the Machine (%d OnBroken calls)", n)
		}
		applyAll(t, m, entry{at: t0.Add(10 * time.Second), mutations: []logentry.Mutation{put("still-alive", "1")}})
		snap, err := m.TakeSnapshot()
		if err != nil {
			t.Fatalf("TakeSnapshot after snapshot close failed: %v", err)
		}
		if err := snap.Close(); err != nil {
			t.Fatalf("Close snapshot: %v", err)
		}
	}

	for _, tc := range []struct {
		name      string
		ext       string
		minSize   int64
		closeCall int
	}{
		{name: "during Check/.data", ext: ".data", closeCall: 1},
		{name: "during Check/.seg", ext: ".seg", closeCall: 1},
		{name: "during Check/.seg after header", ext: ".seg", minSize: 70 << 10, closeCall: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, held, file, broken := openHeld(t, tc.ext, tc.minSize)
			var calls int
			var closeErr error
			_, err := held.Check(file.Path, func() error {
				calls++
				if calls == tc.closeCall {
					closeErr = held.Close()
				}
				return nil
			})
			if closeErr != nil {
				t.Fatalf("held.Close: %v", closeErr)
			}
			if calls < tc.closeCall {
				t.Fatalf("mayRead called %d times, want at least %d", calls, tc.closeCall)
			}
			if !errors.Is(err, statemachine.ErrSnapshotClosed) || errors.Is(err, statemachine.ErrDataCorrupted) {
				t.Fatalf("Check after closing snapshot = %v, want ErrSnapshotClosed without ErrDataCorrupted", err)
			}
			assertStillRunning(t, m, broken)
		})
	}

	for _, ext := range []string{".data", ".seg"} {
		t.Run("before Open read/"+ext, func(t *testing.T) {
			m, held, file, broken := openHeld(t, ext, 0)
			sums, err := held.Check(file.Path, func() error { return nil })
			if err != nil {
				t.Fatalf("Check(%s): %v", file.Path, err)
			}
			r, err := held.Open(file.Path, sums)
			if err != nil {
				t.Fatalf("Open(%s): %v", file.Path, err)
			}
			if err := held.Close(); err != nil {
				t.Fatalf("held.Close: %v", err)
			}
			_, err = r.Read(make([]byte, 100))
			if !errors.Is(err, statemachine.ErrSnapshotClosed) || errors.Is(err, statemachine.ErrDataCorrupted) {
				t.Fatalf("Read after closing snapshot = %v, want ErrSnapshotClosed without ErrDataCorrupted", err)
			}
			assertStillRunning(t, m, broken)
		})
	}
}
