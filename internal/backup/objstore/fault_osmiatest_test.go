//go:build osmiatest

package objstore_test

import (
	"bytes"
	"errors"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func TestStoreContractWrappedOSStack(t *testing.T) {
	dir := t.TempDir()
	sp := vfs.NewSpaceFS(vfs.OS{})
	sp.SetRoot(dir)
	fault := vfs.NewFault(sp, func(vfs.Class, string) error { return nil })
	w := vfs.NewWatch(fault, vfs.StallLimit, clock.Monotonic, func(error) {})
	t.Cleanup(w.Close)

	st, err := objstore.Open(t.Context(), "file://"+dir, objstore.Options{FS: w})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	runStoreContract(t, st)
}

func TestFileStoreRejectsEscapingSymlinkOnWrappedStack(t *testing.T) {
	outside := t.TempDir()
	secret := filepath.Join(outside, "secret")
	if err := os.WriteFile(secret, []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.Symlink(secret, filepath.Join(dir, "marker")); err != nil {
		t.Fatal(err)
	}
	escBlob := testBlobKey(t, "meta", "escape")
	escDir := path.Dir(escBlob.String())
	if err := os.MkdirAll(filepath.Join(dir, path.Dir(escDir)), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(dir, escDir)); err != nil {
		t.Fatal(err)
	}
	sp := vfs.NewSpaceFS(vfs.OS{})
	sp.SetRoot(dir)
	fault := vfs.NewFault(sp, func(vfs.Class, string) error { return nil })
	w := vfs.NewWatch(fault, vfs.StallLimit, clock.Monotonic, func(error) {})
	t.Cleanup(w.Close)

	st, err := objstore.Open(t.Context(), "file://"+dir, objstore.Options{FS: w})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if _, err := st.Get(t.Context(), backupfmt.MarkerKey()); err == nil {
		t.Fatal("Get escaped root via symlink")
	}
	if err := st.PutExclusive(t.Context(), backupfmt.MarkerKey(), []byte("overwrite")); !errors.Is(err, objstore.ErrAlreadyExists) {
		t.Fatalf("PutExclusive on escaping symlink = %v, want ErrAlreadyExists", err)
	}
	if err := st.Put(t.Context(), escBlob, []byte("overwrite")); err == nil {
		t.Fatal("Put escaped root via directory symlink")
	}
	// Put replaces the symlink entry inside dir atomically without following
	// it to outside/secret.
	if err := st.Put(t.Context(), backupfmt.MarkerKey(), []byte("local-only")); err != nil {
		t.Fatalf("Put replacing symlink entry failed: %v", err)
	}
	got, err := os.ReadFile(secret)
	if err != nil || string(got) != "secret" {
		t.Fatalf("outside secret altered: %q, %v", got, err)
	}
	local, err := st.Get(t.Context(), backupfmt.MarkerKey())
	if err != nil || string(local) != "local-only" {
		t.Fatalf("local marker after replacing symlink = %q, %v; want local-only", local, err)
	}
}

func TestFileStoreSpaceAndVFSFaultIntegration(t *testing.T) {
	dir := t.TempDir()
	sp := vfs.NewSpaceFS(vfs.OS{})
	sp.SetRoot(dir)
	sp.SetCap(4, true)
	failNext := false
	fault := vfs.NewFault(sp, func(class vfs.Class, _ string) error {
		if failNext && class == vfs.ClassWrite {
			return syscall.EIO
		}
		return nil
	})
	w := vfs.NewWatch(fault, vfs.StallLimit, clock.Monotonic, func(error) {})
	t.Cleanup(w.Close)

	st, err := objstore.Open(t.Context(), "file://"+dir, objstore.Options{FS: w})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	// Exceeding SpaceFS cap fails cleanly without leaving a committed marker.
	if err := st.Put(t.Context(), backupfmt.MarkerKey(), []byte("too-large")); err == nil {
		t.Fatal("Put exceeding SpaceFS cap succeeded")
	}
	if _, err := st.Get(t.Context(), backupfmt.MarkerKey()); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("Get after failed Put = %v, want ErrNotFound", err)
	}

	sp.Clear()
	failNext = true
	if err := st.Put(t.Context(), backupfmt.MarkerKey(), []byte("ok")); err == nil {
		t.Fatal("Put under Fault EIO succeeded")
	}
}

func TestObjstoreFaultWrapperAndTestports(t *testing.T) {
	base := objstore.NewMem()
	t.Cleanup(func() { _ = base.Close() })

	marker := backupfmt.MarkerKey()
	wrapped := objstore.NewFault(base, func(op objstore.Op, _ opt.Val[backupfmt.ObjectKey]) error {
		if op == objstore.OpPut {
			return objstore.ErrUnreachable
		}
		return nil
	})
	if err := wrapped.Put(t.Context(), marker, []byte("x")); !errors.Is(err, objstore.ErrUnreachable) {
		t.Fatalf("Fault wrapper Put = %v, want ErrUnreachable", err)
	}

	testport.SetFault(testport.Network, testport.BackupDestinationUnreachable, true)
	defer testport.SetFault(testport.Network, testport.BackupDestinationUnreachable, false)
	if err := base.Put(t.Context(), marker, []byte("x")); !errors.Is(err, objstore.ErrUnreachable) {
		t.Fatalf("testport BackupDestinationUnreachable Put = %v, want ErrUnreachable", err)
	}
	testport.SetFault(testport.Network, testport.BackupDestinationUnreachable, false)

	testport.SetFault(testport.Network, testport.BackupDestinationConflict409, true)
	defer testport.SetFault(testport.Network, testport.BackupDestinationConflict409, false)
	err := base.PutExclusive(t.Context(), marker, []byte("x"))
	if !errors.Is(err, objstore.ErrConflict) || errors.Is(err, objstore.ErrAlreadyExists) {
		t.Fatalf("testport BackupDestinationConflict409 PutExclusive = %v, want ErrConflict", err)
	}
	se, ok := errors.AsType[*objstore.StoreError](err)
	if !ok {
		t.Fatalf("err type = %T, want *StoreError", err)
	}
	if status, ok := se.StatusCode.Get(); !ok || status != http.StatusConflict {
		t.Fatalf("StatusCode = %v (ok=%t), want 409", status, ok)
	}
}

func TestFileStoreDurabilityAcrossLoseUnsynced(t *testing.T) {
	openRecorded := func(t *testing.T) (*vfs.Recording, objstore.Store) {
		t.Helper()
		base := vfs.NewMem()
		if err := vfs.MkdirAll(base, "/backup"); err != nil {
			t.Fatal(err)
		}
		rec := vfs.NewRecording(base)
		st, err := objstore.Open(t.Context(), "file:///backup", objstore.Options{FS: rec})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.Close() })
		return rec, st
	}
	crashOpen := func(t *testing.T, rec *vfs.Recording) objstore.Store {
		t.Helper()
		crashed, err := rec.Crash(len(rec.Ops()), vfs.LoseUnsynced)
		if err != nil {
			t.Fatal(err)
		}
		st, err := objstore.Open(t.Context(), "file:///backup", objstore.Options{FS: crashed})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.Close() })
		return st
	}

	t.Run("nested_put", func(t *testing.T) {
		rec, st := openRecorded(t)
		key := testBlobKey(t, "meta", "durable-put")
		if err := st.Put(t.Context(), key, []byte("put-data")); err != nil {
			t.Fatal(err)
		}
		after := crashOpen(t, rec)
		got, err := after.Get(t.Context(), key)
		if err != nil || string(got) != "put-data" {
			t.Fatalf("Get after LoseUnsynced = %q, %v; want put-data", got, err)
		}
	})

	t.Run("nested_put_exclusive", func(t *testing.T) {
		rec, st := openRecorded(t)
		key := testBlobKey(t, "meta", "durable-put-excl")
		if err := st.PutExclusive(t.Context(), key, []byte("excl-data")); err != nil {
			t.Fatal(err)
		}
		after := crashOpen(t, rec)
		got, err := after.Get(t.Context(), key)
		if err != nil || string(got) != "excl-data" {
			t.Fatalf("Get after LoseUnsynced = %q, %v; want excl-data", got, err)
		}
	})

	t.Run("multipart_survives_before_and_after_complete", func(t *testing.T) {
		rec, st := openRecorded(t)
		key := testBlobKey(t, "shard_1", "durable-mp")
		up, err := st.StartMultipart(t.Context(), key, 20<<20)
		if err != nil {
			t.Fatal(err)
		}
		afterStart := crashOpen(t, rec)
		inc, err := afterStart.ListIncomplete(t.Context(), "")
		if err != nil || len(inc) != 1 || inc[0].Key != key || inc[0].UploadID != up.UploadID {
			t.Fatalf("ListIncomplete after StartMultipart crash = %+v, %v; want [%v]", inc, err, up.UploadID)
		}

		part1 := bytes.Repeat([]byte("m"), 5<<20)
		p1, err := st.UploadPart(t.Context(), up, 1, part1)
		if err != nil {
			t.Fatal(err)
		}
		afterPart := crashOpen(t, rec)
		parts, err := afterPart.ListUploadedParts(t.Context(), up)
		if err != nil || len(parts) != 1 || parts[0] != p1 {
			t.Fatalf("ListUploadedParts after UploadPart crash = %+v, %v; want [%+v]", parts, err, p1)
		}

		p2, err := st.UploadPart(t.Context(), up, 2, []byte("end"))
		if err != nil {
			t.Fatal(err)
		}
		if err := st.CompleteMultipart(t.Context(), up, []objstore.CompletedPart{p1, p2}); err != nil {
			t.Fatal(err)
		}
		afterComplete := crashOpen(t, rec)
		got, err := afterComplete.Get(t.Context(), key)
		if err != nil || len(got) != len(part1)+len("end") || !bytes.HasPrefix(got, part1) || !bytes.HasSuffix(got, []byte("end")) {
			t.Fatalf("Get after CompleteMultipart crash len=%d err=%v", len(got), err)
		}
		incAfter, err := afterComplete.ListIncomplete(t.Context(), "")
		if err != nil || len(incAfter) != 0 {
			t.Fatalf("ListIncomplete after CompleteMultipart crash = %+v, %v; want empty", incAfter, err)
		}
	})

	t.Run("retry_after_shards_syncdir_eio", func(t *testing.T) {
		base := vfs.NewMem()
		if err := vfs.MkdirAll(base, "/backup"); err != nil {
			t.Fatal(err)
		}
		rec := vfs.NewRecording(base)
		key := testBlobKey(t, "meta", "eio-shards-retry")
		failedOnce := false
		fault := vfs.NewFault(rec, func(class vfs.Class, p string) error {
			if !failedOnce && class == vfs.ClassSync && p == "/backup/h" {
				failedOnce = true
				return syscall.EIO
			}
			return nil
		})
		st, err := objstore.Open(t.Context(), "file:///backup", objstore.Options{FS: fault})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.Close() })

		if err := st.Put(t.Context(), key, []byte("after-eio")); err == nil {
			t.Fatal("first Put succeeded despite EIO on SyncDir(/backup/h)")
		}
		if !failedOnce {
			t.Fatal("expected EIO injection on SyncDir(/backup/h) to fire")
		}
		if err := st.Put(t.Context(), key, []byte("after-eio")); err != nil {
			t.Fatalf("retry Put failed: %v", err)
		}
		after := crashOpen(t, rec)
		got, err := after.Get(t.Context(), key)
		if err != nil || string(got) != "after-eio" {
			t.Fatalf("Get after LoseUnsynced = %q, %v; want after-eio", got, err)
		}
	})

	t.Run("reopen_with_unsynced_shards", func(t *testing.T) {
		base := vfs.NewMem()
		if err := vfs.MkdirAll(base, "/backup"); err != nil {
			t.Fatal(err)
		}
		rec := vfs.NewRecording(base)
		// Create "shards" without syncing "/backup" before opening the store.
		if err := rec.Mkdir("/backup/shards"); err != nil {
			t.Fatal(err)
		}
		st, err := objstore.Open(t.Context(), "file:///backup", objstore.Options{FS: rec})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.Close() })

		key := testBlobKey(t, "meta", "unsynced-shards-reopen")
		if err := st.Put(t.Context(), key, []byte("unsynced-ok")); err != nil {
			t.Fatalf("Put: %v", err)
		}
		after := crashOpen(t, rec)
		got, err := after.Get(t.Context(), key)
		if err != nil || string(got) != "unsynced-ok" {
			t.Fatalf("Get after LoseUnsynced = %q, %v; want unsynced-ok", got, err)
		}
	})

	t.Run("reopen_with_unsynced_tmp", func(t *testing.T) {
		base := vfs.NewMem()
		if err := vfs.MkdirAll(base, "/backup"); err != nil {
			t.Fatal(err)
		}
		rec := vfs.NewRecording(base)
		// Create ".tmp" without syncing "/backup" before opening the store.
		if err := rec.Mkdir("/backup/.tmp"); err != nil {
			t.Fatal(err)
		}
		st, err := objstore.Open(t.Context(), "file:///backup", objstore.Options{FS: rec})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.Close() })

		key := testBlobKey(t, "meta", "unsynced-tmp-reopen")
		up, err := st.StartMultipart(t.Context(), key, 10<<20)
		if err != nil {
			t.Fatalf("StartMultipart: %v", err)
		}
		after := crashOpen(t, rec)
		inc, err := after.ListIncomplete(t.Context(), "")
		if err != nil || len(inc) != 1 || inc[0].UploadID != up.UploadID {
			t.Fatalf("ListIncomplete after LoseUnsynced = %+v, %v; want [%v]", inc, err, up.UploadID)
		}
	})

	t.Run("put_recovers_after_destination_cleared", func(t *testing.T) {
		rec, st := openRecorded(t)
		key1 := testBlobKey(t, "meta", "before-clear")
		key2 := testBlobKey(t, "meta", "after-clear")
		if err := st.Put(t.Context(), key1, []byte("first")); err != nil {
			t.Fatalf("first Put: %v", err)
		}
		if err := vfs.RemoveAll(rec, "/backup/shards"); err != nil {
			t.Fatalf("RemoveAll shards: %v", err)
		}
		if err := vfs.RemoveAll(rec, "/backup/.tmp"); err != nil {
			t.Fatalf("RemoveAll .tmp: %v", err)
		}
		if err := st.Put(t.Context(), key2, []byte("second")); err != nil {
			t.Fatalf("second Put after clear: %v", err)
		}
		got, err := st.Get(t.Context(), key2)
		if err != nil || string(got) != "second" {
			t.Fatalf("Get after clear = %q, %v; want second", got, err)
		}
		after := crashOpen(t, rec)
		gotAfter, err := after.Get(t.Context(), key2)
		if err != nil || string(gotAfter) != "second" {
			t.Fatalf("Get after clear + LoseUnsynced = %q, %v; want second", gotAfter, err)
		}
	})
}
