//go:build osmiatest

package backup

import (
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
)

func wrapRestoreTestFS(t *testing.T, base vfs.FS) vfs.FS {
	t.Helper()
	sf := vfs.NewSpaceFS(base)
	ff := vfs.NewFault(sf, func(vfs.Class, string) error { return nil })
	w := vfs.NewWatch(ff, vfs.StallLimit, clock.Monotonic, func(error) {})
	t.Cleanup(w.Close)
	return w
}
