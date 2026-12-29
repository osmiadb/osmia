package harness

import (
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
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
	destID, err := backupfmt.ParseDestinationID("0123456789abcdef0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	histID, err := ids.HistoryIDFromBytes([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
	if err != nil {
		t.Fatal(err)
	}
	hist := backupfmt.HistoryRef{Index: 1, ID: histID}
	s1 := shardmap.MetaID
	s2 := shardmap.GlobalID
	wantShards := []ids.ShardID{s1, s2}
	fileKey := func(sid ids.ShardID, boot, seq uint64) string {
		var sum [32]byte
		sum[0] = byte(seq)
		k, ferr := backupfmt.FileKey(destID, hist, backupfmt.CommitSeq(boot), sid, backupfmt.ObjectSeq(seq), sum)
		if ferr != nil {
			t.Fatal(ferr)
		}
		return pfx + k.String()
	}
	base2Latest := map[ids.ShardID]string{
		s1: fileKey(s1, 1, 1),
		s2: fileKey(s2, 1, 1),
	}
	putFile := func(key string, status int, rawQuery string) s3fake.RecordedRequest {
		return s3fake.RecordedRequest{Method: http.MethodPut, Key: key, Status: status, RawQuery: rawQuery}
	}
	listPfx := func(rel string, status int, extra ...string) s3fake.RecordedRequest {
		q := "prefix=" + url.QueryEscape(pfx+rel) + "&list-type=2"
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
			listPfx(backupfmt.CommitPrefix(destID, hist), http.StatusOK),
			listPfx(backupfmt.WALPrefix(destID, hist), http.StatusOK),
			listPfx(backupfmt.FilePrefix(destID, hist), http.StatusOK),
			listIncomplete(backupfmt.DestinationPrefix(destID), http.StatusOK),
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
				putFile(fileKey(s1, 2, 1), http.StatusOK, "x-id=PutObject"),
				putFile(fileKey(s2, 2, 1), http.StatusOK, ""),
			}, fullPass()...),
			want: true,
		},
		{
			name: "missing_second_shard_base3_put",
			reqs: append([]s3fake.RecordedRequest{
				putFile(fileKey(s1, 2, 1), http.StatusOK, ""),
				putFile(fileKey(s2, 2, 1), http.StatusInternalServerError, ""),
			}, fullPass()...),
			want: false,
		},
		{
			name: "multipart_upload_put_ignored",
			reqs: append([]s3fake.RecordedRequest{
				putFile(fileKey(s1, 2, 1), http.StatusOK, ""),
				putFile(fileKey(s2, 2, 1), http.StatusOK, "uploadId=u1&partNumber=1"),
			}, fullPass()...),
			want: false,
		},
		{
			name: "gc_disabled_after_base3",
			reqs: append(fullPass(),
				putFile(fileKey(s1, 2, 1), http.StatusOK, ""),
				putFile(fileKey(s2, 2, 1), http.StatusOK, ""),
			),
			want: false,
		},
		{
			name: "missing_incomplete_list",
			reqs: []s3fake.RecordedRequest{
				putFile(fileKey(s1, 2, 1), http.StatusOK, ""),
				putFile(fileKey(s2, 2, 1), http.StatusOK, ""),
				listPfx(backupfmt.CommitPrefix(destID, hist), http.StatusOK),
				listPfx(backupfmt.WALPrefix(destID, hist), http.StatusOK),
				listPfx(backupfmt.FilePrefix(destID, hist), http.StatusOK),
			},
			want: false,
		},
		{
			name: "continuation_page_ignored",
			reqs: []s3fake.RecordedRequest{
				putFile(fileKey(s1, 2, 1), http.StatusOK, ""),
				putFile(fileKey(s2, 2, 1), http.StatusOK, ""),
				listPfx(backupfmt.CommitPrefix(destID, hist), http.StatusOK, "continuation-token=tok"),
				listPfx(backupfmt.WALPrefix(destID, hist), http.StatusOK),
				listPfx(backupfmt.FilePrefix(destID, hist), http.StatusOK),
				listIncomplete(backupfmt.DestinationPrefix(destID), http.StatusOK),
			},
			want: false,
		},
		{
			name: "key_marker_page_ignored",
			reqs: []s3fake.RecordedRequest{
				putFile(fileKey(s1, 2, 1), http.StatusOK, ""),
				putFile(fileKey(s2, 2, 1), http.StatusOK, ""),
				listPfx(backupfmt.CommitPrefix(destID, hist), http.StatusOK),
				listPfx(backupfmt.WALPrefix(destID, hist), http.StatusOK),
				listPfx(backupfmt.FilePrefix(destID, hist), http.StatusOK),
				listIncomplete(backupfmt.DestinationPrefix(destID), http.StatusOK, "key-marker=m"),
			},
			want: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := postBase3GCPassCompleted(tc.reqs, pfx, destID, hist, wantShards, base2Latest); got != tc.want {
				t.Fatalf("postBase3GCPassCompleted() = %t, want %t", got, tc.want)
			}
		})
	}
}

func TestCopyDirSkipLockRetriesRemovedFile(t *testing.T) {
	src := t.TempDir()
	dst := filepath.Join(t.TempDir(), "copy")
	for _, name := range []string{"LOCK", "a", "b"} {
		if err := os.WriteFile(filepath.Join(src, name), []byte(name), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	// The walk has listed b when a is read, so removing b then makes the read
	// of b miss, after a is already in dst.
	removed := false
	err := copyDirSkipLockReading(src, dst, func(p string) ([]byte, error) {
		if !removed {
			removed = true
			if err := os.Remove(filepath.Join(src, "b")); err != nil {
				return nil, err
			}
			if err := os.Rename(p, filepath.Join(src, "c")); err != nil {
				return nil, err
			}
			return []byte("a"), nil
		}
		return os.ReadFile(p)
	})
	if err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dst)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "c" {
		t.Fatalf("copy has %v, want only c", entries)
	}
}

func TestRetentionClockNext(t *testing.T) {
	base := time.Date(2026, 6, 14, 10, 2, 0, 0, time.UTC)
	step := time.Hour + time.Minute
	nanos := func(d time.Duration) opt.Val[backupfmt.UnixNanos] {
		return opt.Some(backupfmt.UnixNanos(base.Add(d).UnixNano()))
	}
	want := func(got opt.Val[time.Time], at time.Time) {
		t.Helper()
		if v, ok := got.Get(); !ok || !v.Equal(at) {
			t.Fatalf("step = %v (%t), want %v", v, ok, at)
		}
	}
	none := func(got opt.Val[time.Time]) {
		t.Helper()
		if v, ok := got.Get(); ok {
			t.Fatalf("step = %v, want none", v)
		}
	}

	// Every shard has its base, but the pass that ran listed before the last
	// upload, so only a clock step makes another one due.
	c := newRetentionClock(base)
	none(c.next(false, nanos(time.Second), false))
	for i := 1; i <= backupFaultMaxPassSteps; i++ {
		want(c.next(false, nanos(time.Second), true), base.Add(time.Duration(i)*step))
	}
	none(c.next(false, nanos(time.Second), true))

	// A pass listed the bases: only a new Close written after them steps.
	c = newRetentionClock(base)
	none(c.next(true, opt.None[backupfmt.UnixNanos](), true))
	none(c.next(true, nanos(-time.Second), true))
	want(c.next(true, nanos(time.Second), false), base.Add(time.Second+step))
	none(c.next(true, nanos(time.Second), true))

	// A Close older than an earlier step never moves the clock back.
	c = newRetentionClock(base)
	want(c.next(false, nanos(time.Second), true), base.Add(step))
	want(c.next(true, nanos(time.Second), false), base.Add(2*step))
}
