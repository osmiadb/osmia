//go:build osmiatest

package objstore_test

import (
	"errors"
	"net/http"
	"os"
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
	if err := os.MkdirAll(filepath.Join(dir, "shards"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(dir, "shards", "meta")); err != nil {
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
	escBlob := testBlobKey(t, "meta", "escape")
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
	if !errors.Is(err, objstore.ErrAlreadyExists) {
		t.Fatalf("testport BackupDestinationConflict409 PutExclusive = %v, want ErrAlreadyExists", err)
	}
	se, ok := errors.AsType[*objstore.StoreError](err)
	if !ok {
		t.Fatalf("err type = %T, want *StoreError", err)
	}
	if status, ok := se.StatusCode.Get(); !ok || status != http.StatusConflict {
		t.Fatalf("StatusCode = %v (ok=%t), want 409", status, ok)
	}
}
