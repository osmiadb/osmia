//go:build osmiatest

package multiview

import "context"

// ChunkKeys and ChunkBytes expose the scan chunk limits for osmiatest
// integration tests in package queryprocessor.
const (
	ChunkKeys  = chunkKeys
	ChunkBytes = chunkBytes
)

// ErrChunkFull and ErrQueryEnded expose internal sentinel errors for osmiatest
// integration tests in package queryprocessor.
var (
	ErrChunkFull  = errChunkFull
	ErrQueryEnded = errQueryEnded
)

// ShardSnap exposes shardSnap for osmiatest synthetic MultiView tests that
// also require a real queryprocessor.Processor topology.
type ShardSnap = shardSnap

// OpenConfig exposes openConfig for osmiatest synthetic MultiView tests.
type OpenConfig = openConfig

// OpenShardSnapshot exposes openShardSnapshot for osmiatest synthetic
// MultiView tests.
func OpenShardSnapshot(ctx context.Context, sh Shard) (*ShardSnap, error) {
	return openShardSnapshot(ctx, sh)
}

// Open exposes open for osmiatest synthetic MultiView tests.
func Open(ctx context.Context, cfg OpenConfig) *MultiView {
	return open(ctx, cfg)
}
