//go:build !osmiatest

package backup

import (
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
)

func wrapRestoreTestFS(t *testing.T, base vfs.FS) vfs.FS {
	t.Helper()
	w := vfs.NewWatch(base, vfs.StallLimit, clock.Monotonic, func(error) {})
	t.Cleanup(w.Close)
	return w
}
