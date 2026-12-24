package harness

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/testkit/s3fake"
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
			name: "exact_burst_boundary_fails",
			bases: map[ids.ShardID][]archiveBaseDetail{
				shardmap.GlobalID: {
					{key: "g/18", cutTime: exactBurst, lsn: 18},
				},
			},
			wantShards: []ids.ShardID{shardmap.GlobalID},
			wantErr:    "not before burst start",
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

func TestPostBase3GCPassCompleted(t *testing.T) {
	const pfx = "arch/"
	s1 := shardmap.MetaID
	s2 := shardmap.GlobalID
	wantShards := []ids.ShardID{s1, s2}
	manifestKey := func(sid ids.ShardID, lsn, gen uint64) string {
		return fmt.Sprintf("%sshards/%s/bases/%020d-%010d/manifest.pb", pfx, sid, lsn, gen)
	}
	base2Latest := map[ids.ShardID]string{
		s1: manifestKey(s1, 5, 0),
		s2: manifestKey(s2, 18, 0),
	}
	putManifest := func(key string, status int, rawQuery string) s3fake.RecordedRequest {
		return s3fake.RecordedRequest{Method: http.MethodPut, Key: key, Status: status, RawQuery: rawQuery}
	}
	listBases := func(sid ids.ShardID, status int, extra ...string) s3fake.RecordedRequest {
		q := "prefix=" + url.QueryEscape(pfx+"shards/"+string(sid)+"/bases/") + "&list-type=2"
		for _, e := range extra {
			q += "&" + e
		}
		return s3fake.RecordedRequest{Method: http.MethodGet, Status: status, RawQuery: q}
	}
	listIncomplete := func(rel string, status int, extra ...string) s3fake.RecordedRequest {
		q := "prefix=" + url.QueryEscape(pfx+rel) + "&uploads="
		for _, e := range extra {
			q += "&" + e
		}
		return s3fake.RecordedRequest{Method: http.MethodGet, Status: status, RawQuery: q}
	}
	fullPass := func() []s3fake.RecordedRequest {
		return []s3fake.RecordedRequest{
			listBases(s1, http.StatusOK, "x-id=ListObjectsV2"),
			listBases(s2, http.StatusOK),
			listIncomplete("shards/", http.StatusOK),
			listIncomplete("watermarks/single.pb", http.StatusOK),
			listIncomplete("marker", http.StatusOK),
		}
	}

	cases := []struct {
		name string
		reqs []s3fake.RecordedRequest
		want bool
	}{
		{
			name: "complete_pass_after_all_base3_puts",
			reqs: append([]s3fake.RecordedRequest{
				putManifest(manifestKey(s1, 5, 1), http.StatusOK, "x-id=PutObject"),
				putManifest(manifestKey(s2, 25, 0), http.StatusOK, ""),
			}, fullPass()...),
			want: true,
		},
		{
			name: "missing_second_shard_base3_put",
			reqs: append([]s3fake.RecordedRequest{
				putManifest(manifestKey(s1, 5, 1), http.StatusOK, ""),
				putManifest(manifestKey(s2, 25, 0), http.StatusInternalServerError, ""),
			}, fullPass()...),
			want: false,
		},
		{
			name: "multipart_upload_put_ignored",
			reqs: append([]s3fake.RecordedRequest{
				putManifest(manifestKey(s1, 5, 1), http.StatusOK, ""),
				putManifest(manifestKey(s2, 25, 0), http.StatusOK, "uploadId=u1&partNumber=1"),
			}, fullPass()...),
			want: false,
		},
		{
			name: "gc_disabled_after_base3",
			reqs: append(fullPass(),
				putManifest(manifestKey(s1, 5, 1), http.StatusOK, ""),
				putManifest(manifestKey(s2, 25, 0), http.StatusOK, ""),
			),
			want: false,
		},
		{
			name: "stale_pass_started_before_last_base3_put",
			reqs: []s3fake.RecordedRequest{
				putManifest(manifestKey(s1, 5, 1), http.StatusOK, ""),
				listBases(s1, http.StatusOK),
				putManifest(manifestKey(s2, 25, 0), http.StatusOK, ""),
				listBases(s2, http.StatusOK),
				listIncomplete("shards/", http.StatusOK),
				listIncomplete("watermarks/single.pb", http.StatusOK),
				listIncomplete("marker", http.StatusOK),
			},
			want: false,
		},
		{
			name: "fresh_pass_after_stale_tail_passes",
			reqs: append([]s3fake.RecordedRequest{
				putManifest(manifestKey(s1, 5, 1), http.StatusOK, ""),
				listBases(s1, http.StatusOK),
				putManifest(manifestKey(s2, 25, 0), http.StatusOK, ""),
				listBases(s2, http.StatusOK),
				listIncomplete("shards/", http.StatusOK),
				listIncomplete("watermarks/single.pb", http.StatusOK),
				listIncomplete("marker", http.StatusOK),
			}, fullPass()...),
			want: true,
		},
		{
			name: "incomplete_pass_missing_marker_list",
			reqs: []s3fake.RecordedRequest{
				putManifest(manifestKey(s1, 5, 1), http.StatusOK, ""),
				putManifest(manifestKey(s2, 25, 0), http.StatusOK, ""),
				listBases(s1, http.StatusOK),
				listBases(s2, http.StatusOK),
				listIncomplete("shards/", http.StatusOK),
				listIncomplete("watermarks/single.pb", http.StatusOK),
			},
			want: false,
		},
		{
			name: "failed_base_list_resets_pass",
			reqs: []s3fake.RecordedRequest{
				putManifest(manifestKey(s1, 5, 1), http.StatusOK, ""),
				putManifest(manifestKey(s2, 25, 0), http.StatusOK, ""),
				listBases(s1, http.StatusOK),
				listBases(s2, http.StatusInternalServerError),
				listIncomplete("shards/", http.StatusOK),
				listIncomplete("watermarks/single.pb", http.StatusOK),
				listIncomplete("marker", http.StatusOK),
			},
			want: false,
		},
		{
			name: "continuation_page_does_not_satisfy_base_list",
			reqs: []s3fake.RecordedRequest{
				putManifest(manifestKey(s1, 5, 1), http.StatusOK, ""),
				putManifest(manifestKey(s2, 25, 0), http.StatusOK, ""),
				listBases(s1, http.StatusOK, "continuation-token=tok"),
				listBases(s2, http.StatusOK),
				listIncomplete("shards/", http.StatusOK),
				listIncomplete("watermarks/single.pb", http.StatusOK),
				listIncomplete("marker", http.StatusOK),
			},
			want: false,
		},
		{
			name: "key_marker_page_does_not_satisfy_incomplete_list",
			reqs: []s3fake.RecordedRequest{
				putManifest(manifestKey(s1, 5, 1), http.StatusOK, ""),
				putManifest(manifestKey(s2, 25, 0), http.StatusOK, ""),
				listBases(s1, http.StatusOK),
				listBases(s2, http.StatusOK),
				listIncomplete("shards/", http.StatusOK),
				listIncomplete("watermarks/single.pb", http.StatusOK),
				listIncomplete("marker", http.StatusOK, "key-marker=m"),
			},
			want: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := postBase3GCPassCompleted(tc.reqs, pfx, wantShards, base2Latest); got != tc.want {
				t.Fatalf("postBase3GCPassCompleted() = %t, want %t", got, tc.want)
			}
		})
	}
}
