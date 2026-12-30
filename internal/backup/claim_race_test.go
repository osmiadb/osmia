package backup

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/osmiadb/osmia/internal/backup/internal/ledger"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

func claimOn(ctx context.Context, store objstore.Store, fsys vfs.FS, dir string) (ids.DatabaseHistory, error) {
	return Claim(ctx, ClaimConfig{
		Store: store, URL: "mem://dest", Records: newClaimRecords(fsys, dir),
		FS: fsys, Dir: dir, Clock: clock.Real{}, RequireNoDatabase: true,
	})
}

// A makes the directory, B locks it first, and A finds it busy. A removes
// nothing, so B goes on.
func TestClaimThatCannotTakeTheLockRemovesNothing(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	mem := objstore.NewMem()
	inProbe, release := make(chan struct{}), make(chan struct{})
	entered := sync.OnceFunc(func() { close(inProbe) })
	var hold sync.Once
	storeB := &claimHookStore{Store: mem, onPutExcl: func(context.Context, backupfmt.ObjectKey, []byte) (bool, error) {
		hold.Do(func() { entered(); <-release })
		return false, nil
	}}
	var errB error
	var workerB interface{ Wait() error }
	locks := 0
	fsA := &vfstest.HookFS{Base: vfs.OS{}, OnLockDir: func(base vfs.FS, name string) (io.Closer, error) {
		// The first call finds no directory. The second one is after A made it.
		if locks++; locks == 2 {
			workerB = testworkers.Start(1, func(int) error {
				defer entered()
				_, errB = claimOn(t.Context(), storeB, vfs.OS{}, dir)
				return nil
			})
			<-inProbe
		}
		return base.LockDir(name)
	}}
	_, errA := claimOn(t.Context(), mem, fsA, dir)
	_, statErr := os.Stat(dir)
	close(release)
	if err := workerB.Wait(); err != nil {
		t.Fatal(err)
	}
	if _, ok := errors.AsType[*DirInUseError](errA); !ok {
		t.Fatalf("Claim of A = %v, want *DirInUseError", errA)
	}
	if statErr != nil {
		t.Fatalf("directory after A while B holds its lock: %v", statErr)
	}
	if errB != nil {
		t.Fatalf("Claim of B = %v", errB)
	}
}

// Two claims run at the same time on a missing directory. The one that reaches
// log/1 holds the lock until the other returns.
func TestClaimConcurrentOnMissingDirExactlyOneWins(t *testing.T) {
	for range 50 {
		dir := filepath.Join(t.TempDir(), "data", "sub")
		mem := objstore.NewMem()
		done := [2]chan struct{}{make(chan struct{}), make(chan struct{})}
		var senders atomic.Int32
		var errs [2]error
		err := testworkers.Start(2, func(i int) error {
			defer close(done[i])
			store := &claimHookStore{Store: mem, onPutOnce: func(context.Context, backupfmt.ObjectKey, []byte) (bool, error) {
				if senders.Add(1) == 1 {
					<-done[1-i]
				}
				return false, nil
			}}
			_, errs[i] = claimOn(t.Context(), store, vfs.OS{}, dir)
			return nil
		}).Wait()
		if err != nil {
			t.Fatal(err)
		}
		winner, loser := errs[0], errs[1]
		if winner != nil {
			winner, loser = loser, winner
		}
		if _, ok := errors.AsType[*DirInUseError](loser); winner != nil || !ok {
			t.Fatalf("errors = %v / %v, want one success and one *DirInUseError", errs[0], errs[1])
		}
		assertDirNames(t, vfs.OS{}, dir, RecordFile)
	}
}

// Another claim removes the directory between the steps of createAndLockDir.
func TestClaimTriesAgainWhenTheNewDirectoryIsRemoved(t *testing.T) {
	gone := &fs.PathError{Op: "test", Path: "data", Err: syscall.ENOENT}
	t.Run("before_lock", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "data")
		locks := 0
		fsys := &vfstest.HookFS{Base: vfs.OS{}, OnLockDir: func(base vfs.FS, name string) (io.Closer, error) {
			if locks++; locks == 2 {
				return nil, gone
			}
			return base.LockDir(name)
		}}
		if _, err := claimOn(t.Context(), objstore.NewMem(), fsys, dir); err != nil {
			t.Fatalf("Claim = %v", err)
		}
	})
	t.Run("before_parent_is_used", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "data")
		mkdirs := 0
		fsys := &vfstest.HookFS{Base: vfs.OS{}, OnMkdir: func(base vfs.FS, name string) error {
			if mkdirs++; mkdirs == 1 {
				return gone
			}
			return base.Mkdir(name)
		}}
		if _, err := claimOn(t.Context(), objstore.NewMem(), fsys, dir); err != nil {
			t.Fatalf("Claim = %v", err)
		}
	})
	t.Run("every_time", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "data")
		fsys := &vfstest.HookFS{Base: vfs.OS{}, OnLockDir: func(vfs.FS, string) (io.Closer, error) {
			return nil, gone
		}}
		_, err := claimOn(t.Context(), objstore.NewMem(), fsys, dir)
		if _, ok := errors.AsType[*DirInUseError](err); !ok {
			t.Fatalf("Claim = %v, want *DirInUseError", err)
		}
		assertDirNames(t, vfs.OS{}, dir)
	})
}

func TestClaimRefusesAFileThatAnotherCreatorMade(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	fsys := &vfstest.HookFS{Base: vfs.OS{}, OnMkdir: func(_ vfs.FS, name string) error {
		if err := os.WriteFile(name, nil, 0o600); err != nil {
			return err
		}
		return &fs.PathError{Op: "mkdir", Path: name, Err: syscall.EEXIST}
	}}
	_, err := claimOn(t.Context(), objstore.NewMem(), fsys, dir)
	if err == nil || !strings.Contains(err.Error(), "the data directory "+dir+" is not a directory") {
		t.Fatalf("Claim = %v, want the data directory is not a directory", err)
	}
	if info, serr := os.Stat(dir); serr != nil || info.IsDir() {
		t.Fatalf("the file of the other creator is gone: %v", serr)
	}
}

func TestClaimOnARecordWithAKnownLogSaysToUseAnEmptyDirectory(t *testing.T) {
	mem := objstore.NewMem()
	dir := t.TempDir()
	id, err := claimOn(t.Context(), mem, vfs.OS{}, dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := ledger.New(mem, newClaimRecords(vfs.OS{}, dir), "mem://dest").Boot(t.Context(), id, clock.Real{}.WallNow().Time().UTC()); err != nil {
		t.Fatal(err)
	}
	var log bytes.Buffer
	_, err = Claim(t.Context(), ClaimConfig{
		Store: objstore.NewMem(), URL: "mem://fresh", Records: newClaimRecords(vfs.OS{}, dir),
		FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Logger: logging.New(&log, slog.LevelInfo),
	})
	if _, ok := errors.AsType[*ledger.UnidentifiedLogError](err); !ok {
		t.Fatalf("Claim = %v, want *ledger.UnidentifiedLogError", err)
	}
	msg := err.Error()
	if _, ok := errors.AsType[*DestinationError](err); !ok || !strings.Contains(msg, "data directory has a backup record") || !strings.Contains(msg, "use an empty data directory") || strings.Contains(msg, "--backup-url") {
		t.Fatalf("Claim message = %q", msg)
	}
	if strings.Contains(log.String(), "backup_destination_missing") {
		t.Fatalf("an event about the destination: %s", log.String())
	}
}

// The leaf cannot be made after the parent was made. The claim holds no lock,
// so it removes nothing.
func TestClaimMakeDataDirTrackErrorLeavesCreatedParent(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "a", "b")
	fsys := &vfstest.HookFS{Base: vfs.OS{}, OnMkdir: func(base vfs.FS, name string) error {
		if name == dir {
			return &fs.PathError{Op: "mkdir", Path: name, Err: syscall.EACCES}
		}
		return base.Mkdir(name)
	}}
	if _, err := claimOn(t.Context(), objstore.NewMem(), fsys, dir); !errors.Is(err, syscall.EACCES) {
		t.Fatalf("Claim = %v, want EACCES", err)
	}
	if _, err := os.Stat(filepath.Join(root, "a")); err != nil {
		t.Fatalf("parent after a claim without a lock: %v", err)
	}
}

// A refused claim removes the directory that it made while it still holds the
// lock, so no other claim can lock a directory that is being removed.
func TestClaimRemovesCreatedDirsWhileHoldingLock(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	removes := 0
	fsys := &vfstest.HookFS{Base: vfs.OS{}, OnRemove: func(base vfs.FS, name string) error {
		if name == dir {
			removes++
			l, err := base.LockDir(dir)
			if err == nil {
				t.Error("directory removed while its lock is free")
				if err := l.Close(); err != nil {
					return err
				}
			} else if !isDirBusy(err) {
				t.Errorf("LockDir during remove = %v, want busy", err)
			}
		}
		return base.Remove(name)
	}}
	refusal := errors.New("refused destination")
	store := &claimHookStore{Store: objstore.NewMem(), onPutOnce: func(context.Context, backupfmt.ObjectKey, []byte) (bool, error) {
		return true, refusal
	}}
	if _, err := claimOn(t.Context(), store, fsys, dir); !errors.Is(err, refusal) {
		t.Fatalf("Claim = %v, want the refusal", err)
	}
	if removes != 1 {
		t.Fatalf("removes of the data directory = %d, want 1", removes)
	}
}
