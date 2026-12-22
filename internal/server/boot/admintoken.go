package boot

import (
	"context"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/node"
)

// CreateAdminToken rotates the reserved admin token offline in dataDir using
// the OS filesystem and real clock, and returns the path of the written token
// file without exposing the token value.
func CreateAdminToken(ctx context.Context, dataDir string) (string, error) {
	return node.CreateAdminToken(ctx, vfs.OS{}, dataDir, clock.Real{})
}
