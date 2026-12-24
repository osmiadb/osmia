package harness

import (
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/shardmap"
)

func TestCheckArchiveCoversBurst(t *testing.T) {
	burstAt := time.Date(2026, 6, 7, 22, 3, 0, 0, time.UTC)
	preBurst := backupfmt.UnixNanos(time.Date(2026, 6, 7, 22, 2, 0, 0, time.UTC).UnixNano())
	exactBurst := backupfmt.UnixNanos(burstAt.UnixNano())
	inBurst := backupfmt.UnixNanos(time.Date(2026, 6, 7, 22, 3, 0, 1_000_000, time.UTC).UnixNano())
	postFence := backupfmt.UnixNanos(time.Date(2026, 6, 14, 4, 2, 0, 0, time.UTC).UnixNano())
	s2 := shardmap.DataShardID(2)

	cases := []struct {
		name       string
		bases      map[ids.ShardID][]archiveBaseDetail
		wantShards []ids.ShardID
		wantErr    string
	}{
		{
			name: "global_pre_burst_and_post_fence",
			bases: map[ids.ShardID][]archiveBaseDetail{
				shardmap.GlobalID: {
					{key: "g/18", cutTime: preBurst, lsn: 18},
					{key: "g/25", cutTime: postFence, lsn: 25},
				},
			},
			wantShards: []ids.ShardID{shardmap.GlobalID},
		},
		{
			name: "global_only_in_burst_base",
			bases: map[ids.ShardID][]archiveBaseDetail{
				shardmap.GlobalID: {
					{key: "g/23", cutTime: inBurst, lsn: 23},
				},
			},
			wantShards: []ids.ShardID{shardmap.GlobalID},
			wantErr:    "LSN 23",
		},
		{
			name: "exact_burst_boundary_passes",
			bases: map[ids.ShardID][]archiveBaseDetail{
				shardmap.GlobalID: {
					{key: "g/18", cutTime: exactBurst, lsn: 18},
				},
			},
			wantShards: []ids.ShardID{shardmap.GlobalID},
		},
		{
			name: "tenant_shard_only_in_burst_base",
			bases: map[ids.ShardID][]archiveBaseDetail{
				shardmap.GlobalID: {
					{key: "g/18", cutTime: preBurst, lsn: 18},
					{key: "g/25", cutTime: postFence, lsn: 25},
				},
				s2: {
					{key: "s2/9", cutTime: inBurst, lsn: 9},
				},
			},
			wantShards: []ids.ShardID{shardmap.GlobalID, s2},
			wantErr:    string(s2),
		},
		{
			name:       "missing_shard_bases",
			bases:      map[ids.ShardID][]archiveBaseDetail{},
			wantShards: []ids.ShardID{shardmap.GlobalID},
			wantErr:    "missing base manifests",
		},
		{
			name:       "empty_want_shards",
			bases:      map[ids.ShardID][]archiveBaseDetail{},
			wantShards: nil,
			wantErr:    "at least one shard",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := checkArchiveCoversBurst(tc.bases, tc.wantShards, burstAt)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error %q does not contain %q", err.Error(), tc.wantErr)
			}
		})
	}
}
