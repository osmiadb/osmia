//go:build osmiatest

package colbuild

import (
	"context"
	"fmt"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
)

// SetSealRows overrides the unsealed live row threshold for tests.
func (r *Runner) SetSealRows(n int64) { r.sealRows = n }

// PassIntervalDuration returns the configured interval between idle passes.
func (r *Runner) PassIntervalDuration() time.Duration { return r.passInterval }

// Work runs one maintenance step directly on shard id.
func (r *Runner) Work(ctx context.Context, id ids.ShardID) (written uint64, did bool, err error) {
	sh, ok := r.byID[id]
	if !ok {
		return 0, false, fmt.Errorf("shard %q is not a columnar data shard", id)
	}
	written, did, _, err = r.work(ctx, sh)
	return written, did, err
}
