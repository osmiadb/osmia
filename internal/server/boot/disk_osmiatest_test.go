//go:build osmiatest

package boot

import (
	"errors"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func TestFaultDiskAppliesStartupOverrideAndRuntimeSpaceOps(t *testing.T) {
	dir := t.TempDir()
	preReply, _, err := testport.SetDiskSpace(testport.DiskSpaceCap{
		CapBytes: 32,
		ENOSPC:   true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if preReply.Now.IsZero() {
		t.Fatal("pre-bind SetDiskSpace returned zero Now while os_clock is running")
	}
	fsys, setOnSpace, cleanup, err := faultDisk(vfs.OS{}, dir, clock.Real{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cleanup)
	var notified int
	setOnSpace(func() error {
		notified++
		return nil
	})

	// Startup override is active before any runtime control call.
	ds, err := fsys.Statfs(dir)
	if err != nil {
		t.Fatal(err)
	}
	if ds.Total != 32 || ds.Used != 0 || ds.Avail != 32 {
		t.Fatalf("initial Statfs = %+v, want Total=32 Used=0 Avail=32", ds)
	}
	f, err := fsys.Create(filepath.Join(dir, "f"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(make([]byte, 33)); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("write past startup cap = %v, want ENOSPC", err)
	}
	if _, err := f.Write(make([]byte, 12)); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	reply, gen, err := testport.SetDiskSpace(testport.DiskSpaceAvail{AvailBytes: 512})
	if err != nil {
		t.Fatal(err)
	}
	if reply.AvailBytes != 512 || gen == 0 || reply.Now.IsZero() || notified != 1 {
		t.Fatalf("avail reply = (%+v, gen=%d, notified=%d), want AvailBytes=512 gen>0 non-zero Now notified=1", reply, gen, notified)
	}
	ds, err = fsys.Statfs(dir)
	if err != nil {
		t.Fatal(err)
	}
	if ds.Avail != 512 {
		t.Fatalf("Statfs after avail = %+v, want Avail=512", ds)
	}

	reply, gen2, err := testport.SetDiskSpace(testport.DiskSpaceCap{CapBytes: 64, ENOSPC: true})
	if err != nil {
		t.Fatal(err)
	}
	if reply.UsedBytes != 12 || reply.AvailBytes != 52 || gen2 <= gen {
		t.Fatalf("cap reply = (%+v, gen=%d), want Used=12 Avail=52 gen>%d", reply, gen2, gen)
	}
}
