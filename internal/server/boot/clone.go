package boot

import (
	"context"
	"errors"
	"io"
	"path/filepath"
	"time"

	"github.com/osmiadb/osmia/internal/backup"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
)

// CloneLocalOptions configures an offline local clone.
type CloneLocalOptions struct {
	FromDir string
	DataDir string
}

// CloneRemoteOptions configures an online remote clone over DatabaseService.Clone.
type CloneRemoteOptions struct {
	Client  osmiav1connect.DatabaseServiceClient
	DataDir string
}

// CloneResult summarizes a completed clone run.
type CloneResult struct {
	DatabaseHistory ids.DatabaseHistory
	CutTime         time.Time
	ShardCount      int
}

// CloneLocal clones a stopped local data directory into a new directory using
// the OS filesystem and real clock.
func CloneLocal(ctx context.Context, opts CloneLocalOptions) (CloneResult, error) {
	absFrom, err := filepath.Abs(opts.FromDir)
	if err != nil {
		return CloneResult{}, err
	}
	absDir, err := filepath.Abs(opts.DataDir)
	if err != nil {
		return CloneResult{}, err
	}
	res, err := backup.CloneLocal(ctx, backup.CloneLocalOptions{
		FS:      vfs.OS{},
		FromDir: absFrom,
		DataDir: absDir,
		Clock:   clock.Real{},
	})
	if err != nil {
		return CloneResult{}, err
	}
	return CloneResult{
		DatabaseHistory: res.DatabaseHistory,
		CutTime:         res.CutTime,
		ShardCount:      len(res.Shards),
	}, nil
}

// CloneRemote clones a running server into a new data directory via opts.Client.
func CloneRemote(ctx context.Context, opts CloneRemoteOptions) (CloneResult, error) {
	if opts.Client == nil {
		return CloneResult{}, errors.New("clone remote: client is nil")
	}
	absDir, err := filepath.Abs(opts.DataDir)
	if err != nil {
		return CloneResult{}, err
	}
	res, err := backup.CloneRemote(ctx, backup.CloneRemoteOptions{
		FS:      vfs.OS{},
		DataDir: absDir,
		Clock:   clock.Real{},
		Stream: func(sctx context.Context, onResp func(*osmiav1.CloneResponse) error) error {
			stream, err := opts.Client.Clone(sctx, &osmiav1.CloneRequest{})
			if err != nil {
				return err
			}
			var rerr error
			for {
				msg, err := stream.Receive()
				if err != nil {
					if !errors.Is(err, io.EOF) {
						rerr = err
					}
					break
				}
				if err := onResp(msg); err != nil {
					rerr = err
					break
				}
			}
			return errors.Join(rerr, stream.Close())
		},
	})
	if err != nil {
		return CloneResult{}, err
	}
	return CloneResult{
		DatabaseHistory: res.DatabaseHistory,
		CutTime:         res.CutTime,
		ShardCount:      len(res.Shards),
	}, nil
}
