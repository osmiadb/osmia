package vfs_test

import (
	"path/filepath"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
)

// BenchmarkWrite measures one WriteAt and one Sync of 100 bytes, without and
// with a Watch, on a disk in memory and on the disk of the operating system.
// The difference is the cost that a Watch adds to each write and each sync,
// as the WAL makes them for each group of commits.
func BenchmarkWrite(b *testing.B) {
	for _, c := range []struct {
		name  string
		os    bool
		watch bool
	}{
		{"fs=mem", false, false},
		{"fs=mem+watch", false, true},
		{"fs=os", true, false},
		{"fs=os+watch", true, true},
	} {
		b.Run(c.name, func(b *testing.B) {
			var fsys vfs.FS = vfs.NewMem()
			name := "/f"
			if c.os {
				fsys = vfs.OS{}
				name = filepath.Join(b.TempDir(), "f")
			}
			if c.watch {
				w := vfs.NewWatch(fsys, vfs.StallLimit, clock.Monotonic, func(err error) { b.Errorf("the Watch reported %v", err) })
				b.Cleanup(w.Close)
				fsys = w
			}
			f, err := fsys.Create(name)
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() {
				if err := f.Close(); err != nil {
					b.Error(err)
				}
			})
			data := make([]byte, 100)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := f.WriteAt(data, int64(i%4096)*100); err != nil {
					b.Fatal(err)
				}
				if err := f.Sync(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
