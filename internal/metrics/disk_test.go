package metrics

import (
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
)

func TestDiskMetricsRegisterFreeOnlyWhenRequested(t *testing.T) {
	r, err := NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got := scrapeLine(t, r, "osmia_disk_free_bytes"); got != "" {
		t.Fatalf("before ObserveDisk, osmia_disk_free_bytes = %q, want absent", got)
	}
	if got := scrapeLine(t, r, "osmia_disk_write_stop_bytes"); got != "osmia_disk_write_stop_bytes 0" {
		t.Fatalf("before ObserveDisk, osmia_disk_write_stop_bytes = %q, want 0", got)
	}
	if got := scrapeLine(t, r, "osmia_disk_space_low"); got != "osmia_disk_space_low 0" {
		t.Fatalf("before ObserveDisk, osmia_disk_space_low = %q, want 0", got)
	}

	d := Disk{WriteStopBytes: 4096, SpaceLow: true}
	if err := r.ObserveDisk(false, func() Disk { return d }); err != nil {
		t.Fatal(err)
	}
	if got := scrapeLine(t, r, "osmia_disk_free_bytes"); got != "" {
		t.Fatalf("in-memory ObserveDisk registered osmia_disk_free_bytes = %q, want absent", got)
	}
	if got := scrapeLine(t, r, "osmia_disk_write_stop_bytes"); got != "osmia_disk_write_stop_bytes 4096" {
		t.Fatalf("osmia_disk_write_stop_bytes = %q, want 4096", got)
	}
	if got := scrapeLine(t, r, "osmia_disk_space_low"); got != "osmia_disk_space_low 1" {
		t.Fatalf("osmia_disk_space_low = %q, want 1", got)
	}

	r2, err := NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatal(err)
	}
	d2 := Disk{FreeBytes: opt.Some[uint64](8192), WriteStopBytes: 4096, SpaceLow: false}
	if err := r2.ObserveDisk(true, func() Disk { return d2 }); err != nil {
		t.Fatal(err)
	}
	if got := scrapeLine(t, r2, "osmia_disk_free_bytes"); got != "osmia_disk_free_bytes 8192" {
		t.Fatalf("osmia_disk_free_bytes = %q, want 8192", got)
	}
	if got := scrapeLine(t, r2, "osmia_disk_space_low"); got != "osmia_disk_space_low 0" {
		t.Fatalf("osmia_disk_space_low = %q, want 0", got)
	}
}
