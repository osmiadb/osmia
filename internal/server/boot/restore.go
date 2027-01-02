package boot

import (
	"context"
	"errors"
	"path/filepath"
	"time"

	"github.com/osmiadb/osmia/internal/backup"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/server"
)

// RestoreOptions configures an offline Restore run.
type RestoreOptions struct {
	From       string
	DataDir    string
	ToTime     opt.Val[time.Time]
	LookupEnv  func(string) (string, bool)
	IsolateEnv bool
}

// RestoreResult summarizes a completed offline Restore run.
type RestoreResult struct {
	DatabaseHistory ids.DatabaseHistory
	CutTime         time.Time
	PausedAt        ids.EpochMicros
	ShardCount      int
	ClockWentBack   bool
}

// Restore opens the destination object store and restores a consistent cut
// into a new data directory using the OS filesystem and real clock.
// Configuration errors (such as an invalid URL or AWS_S3_USE_PATH_STYLE) are
// wrapped in *server.StartupError so callers exit with code 3.
func Restore(ctx context.Context, opts RestoreOptions) (res RestoreResult, retErr error) {
	store, err := objstore.OpenReader(ctx, opts.From, objstore.Options{
		FS:         vfs.OS{},
		LookupEnv:  opts.LookupEnv,
		IsolateEnv: opts.IsolateEnv,
	})
	if err != nil {
		if _, ok := errors.AsType[*objstore.ConfigError](err); ok {
			return RestoreResult{}, server.NewStartupError(err)
		}
		return RestoreResult{}, err
	}
	defer func() {
		retErr = errors.Join(retErr, store.Close())
	}()
	absDir, err := filepath.Abs(opts.DataDir)
	if err != nil {
		return RestoreResult{}, err
	}
	r, err := backup.Restore(ctx, backup.RestoreOptions{
		FS:      vfs.OS{},
		Store:   store,
		DataDir: absDir,
		ToTime:  opts.ToTime,
		Clock:   clock.Real{},
	})
	if err != nil {
		return RestoreResult{}, err
	}
	return RestoreResult{
		DatabaseHistory: r.DatabaseHistory,
		CutTime:         time.Unix(0, int64(r.CutTime)).UTC(),
		PausedAt:        r.PausedAt,
		ShardCount:      len(r.Shards),
		ClockWentBack:   r.ClockWentBack,
	}, nil
}
