package boot

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/backup"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/server"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/pipelistener"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

const (
	testMetaShardID   ids.ShardID = "meta"
	testGlobalShardID ids.ShardID = "global"
)

type stubBootCloneSource struct {
	fn func(ctx context.Context, send func(*osmiav1.CloneResponse) error) error
}

func (s stubBootCloneSource) StreamClone(ctx context.Context, send func(*osmiav1.CloneResponse) error) error {
	return s.fn(ctx, send)
}

type closeHookHeld struct {
	backup.HeldCheckpoint
	onClose func()
}

func (h closeHookHeld) Close() error {
	err := h.HeldCheckpoint.Close()
	if h.onClose != nil {
		h.onClose()
	}
	return err
}

type interceptCloneHost struct {
	backup.CloneHost
	onReserveCut       func(cut time.Time)
	onAdvanceWM        func(t time.Time)
	onHold             func(sid ids.ShardID)
	onHoldClose        func(sid ids.ShardID)
	onPinnedCloneBytes func()
}

func (h interceptCloneHost) PinnedCloneBytes() int64 {
	if h.onPinnedCloneBytes != nil {
		h.onPinnedCloneBytes()
	}
	return h.CloneHost.PinnedCloneBytes()
}

func (h interceptCloneHost) HoldShardCheckpoint(ctx context.Context, sid ids.ShardID) (backup.HeldCheckpoint, error) {
	held, err := h.CloneHost.HoldShardCheckpoint(ctx, sid)
	if err != nil {
		return nil, err
	}
	if h.onHold != nil {
		h.onHold(sid)
	}
	if h.onHoldClose != nil {
		return closeHookHeld{HeldCheckpoint: held, onClose: func() { h.onHoldClose(sid) }}, nil
	}
	return held, nil
}

func (h interceptCloneHost) ReserveClosedCut(ctx context.Context) (time.Time, error) {
	cut, err := h.CloneHost.ReserveClosedCut(ctx)
	if err != nil {
		return time.Time{}, err
	}
	if h.onReserveCut != nil {
		h.onReserveCut(cut)
	}
	return cut, nil
}

func (h interceptCloneHost) AdvanceWatermarkFloor(t time.Time) error {
	err := h.CloneHost.AdvanceWatermarkFloor(t)
	if err != nil {
		return err
	}
	if h.onAdvanceWM != nil {
		h.onAdvanceWM(t)
	}
	return nil
}

type blockingRenameRoot struct {
	vfs.Root
	mu           *sync.Mutex
	blocked      *bool
	blockedShard *string
	entered      chan struct{}
	release      chan struct{}
}

func (r *blockingRenameRoot) Rename(oldname, newname string) error {
	slashed := filepath.ToSlash(newname)
	if strings.Contains(slashed, "/objects/") {
		r.mu.Lock()
		first := !*r.blocked
		if first {
			*r.blocked = true
			if _, rest, ok := strings.Cut(slashed, "shards/"); ok {
				if sid, _, ok := strings.Cut(rest, "/objects/"); ok {
					*r.blockedShard = sid
				}
			}
		}
		r.mu.Unlock()
		if first {
			close(r.entered)
			<-r.release
		}
	}
	return r.Root.Rename(oldname, newname)
}

func newBlockingObjectStoreFS(base vfs.FS) (vfs.FS, <-chan struct{}, chan struct{}, func() string) {
	var (
		mu           sync.Mutex
		blocked      bool
		blockedShard string
	)
	entered := make(chan struct{})
	release := make(chan struct{})
	hooked := &vfstest.HookFS{
		Base: base,
		OnOpenRoot: func(b vfs.FS, dir string) (vfs.Root, error) {
			r, err := b.OpenRoot(dir)
			if err != nil {
				return nil, err
			}
			return &blockingRenameRoot{
				Root:         r,
				mu:           &mu,
				blocked:      &blocked,
				blockedShard: &blockedShard,
				entered:      entered,
				release:      release,
			}, nil
		},
	}
	return hooked, entered, release, func() string {
		mu.Lock()
		defer mu.Unlock()
		return blockedShard
	}
}

func captureStreamFromCloner(ctx context.Context, host backup.CloneHost, onResp func(*osmiav1.CloneResponse) error) ([]*osmiav1.CloneResponse, error) {
	var frames []*osmiav1.CloneResponse
	err := backup.NewCloner(host).StreamClone(ctx, func(resp *osmiav1.CloneResponse) error {
		frames = append(frames, resp)
		if onResp != nil {
			return onResp(resp)
		}
		return nil
	})
	return frames, err
}

func replayFramesToCloneRemote(ctx context.Context, fsys vfs.FS, dir string, clk clock.Clock, frames []*osmiav1.CloneResponse) (backup.CloneResult, error) {
	return backup.CloneRemote(ctx, backup.CloneRemoteOptions{
		FS:      fsys,
		DataDir: dir,
		Clock:   clk,
		Stream: func(_ context.Context, onResp func(*osmiav1.CloneResponse) error) error {
			for _, r := range frames {
				if err := onResp(r); err != nil {
					return err
				}
			}
			return nil
		},
	})
}

func probeTwoTenantsDistinctShards(t *testing.T, env *testServerEnv) (string, string) {
	t.Helper()
	mustCatalogTx(t, env.client,
		"CREATE TENANT TYPE IF NOT EXISTS tk_s AS STRING",
		"CREATE TABLE _p (ws tk_s, id INT64, PRIMARY KEY (id)) TENANT KEY (ws)",
	)
	defer mustCatalogTx(t, env.client, "DROP TABLE _p")
	lags := func() map[string]struct{} {
		rec := httptest.NewRecorder()
		env.reg.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
		out := map[string]struct{}{}
		for line := range strings.SplitSeq(rec.Body.String(), "\n") {
			if !strings.HasPrefix(line, "osmia_catalog_sync_lag_versions{") || !strings.HasSuffix(line, " 0") {
				continue
			}
			if _, rest, ok := strings.Cut(line, `shard_id="`); ok {
				if sid, _, ok := strings.Cut(rest, `"`); ok {
					out[sid] = struct{}{}
				}
			}
		}
		return out
	}
	seen := lags()
	var found []string
	for i := range 200 {
		cand := fmt.Sprintf("boot-tn-%03d", i)
		_, _ = env.client.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
			Tenant: &osmiav1.TenantKey{Type: "tk_s", Id: cand},
			Steps:  []*osmiav1.SqlStep{{Sql: "SELECT id FROM _p"}},
		})
		for sid := range lags() {
			if _, ok := seen[sid]; !ok {
				seen[sid] = struct{}{}
				found = append(found, cand)
				if len(found) == 2 {
					return found[0], found[1]
				}
			}
		}
	}
	t.Fatalf("found only %d distinct tenant shards: %v", len(found), found)
	return "", ""
}

// TestCloneIdleSegmentAgeAndPostInsertSucceeds proves on a real Node + disk
// CommitLog that (a) after 2h idle on an empty active segment Clone succeeds,
// (b) immediately after 1 INSERT following 2h idle Clone succeeds, and
// (c) once a segment containing committed frames ages past 1h Clone fails
// with INVALID_STATE.
func TestCloneIdleSegmentAgeAndPostInsertSucceeds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		env := startTestServer(t, nil)
		defer func() {
			if err := env.stop(); err != nil {
				t.Errorf("stop server: %v", err)
			}
		}()

		mustCatalogTx(t, env.client, "CREATE TABLE items (id INT64, body STRING, PRIMARY KEY (id))")
		mustExecTx(t, env.client, &osmiav1.ExecuteTxRequest{
			Steps: []*osmiav1.SqlStep{{Sql: "INSERT INTO items (id, body) VALUES (1, 'seed')"}},
		})

		// Advance past the 1-minute statement_stats flush interval first so
		// pending stats flush into the current segment before the 25-minute
		// idle checkpoint rotates the WAL to a brand-new empty segment.
		sleepBubble(2 * time.Minute)
		env.runBackground()
		sleepBubble(31 * time.Minute)
		env.runBackground()
		host := node.CloneHost(env.node)
		if age := host.OldestSegmentAge(); age.IsSome() {
			t.Fatalf("OldestSegmentAge after idle checkpoint rotation = %v, want None", age)
		}

		// (a) Wait 2h idle on the empty segment: Clone must succeed.
		sleepBubble(2 * time.Hour)
		if err := backup.NewCloner(host).StreamClone(t.Context(), func(*osmiav1.CloneResponse) error { return nil }); err != nil {
			t.Fatalf("Clone after 2h idle failed: %v", err)
		}

		// (b) Immediately after 1 INSERT following 2h idle: Clone must succeed.
		mustExecTx(t, env.client, &osmiav1.ExecuteTxRequest{
			Steps: []*osmiav1.SqlStep{{Sql: "INSERT INTO items (id, body) VALUES (2, 'after-idle')"}},
		})
		if err := backup.NewCloner(host).StreamClone(t.Context(), func(*osmiav1.CloneResponse) error { return nil }); err != nil {
			t.Fatalf("Clone immediately after INSERT following 2h idle failed: %v", err)
		}

		// (c) Pause Maintenance tasks (including the checkpoint task) so the
		// framed segment ages past 1h without being rotated by background
		// checkpointing: Clone must fail with INVALID_STATE.
		env.ex.Pause(background.Maintenance)
		defer env.ex.Resume(background.Maintenance)
		sleepBubble(time.Hour + time.Minute)
		err := backup.NewCloner(host).StreamClone(t.Context(), func(*osmiav1.CloneResponse) error { return nil })
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != reasons.InvalidState {
			t.Fatalf("Clone with >1h framed segment err = %v, want INVALID_STATE", err)
		}
	})
}

// TestCloneForcedOrderCutMetaCausalityAndWatermarkFloor verifies with a real
// Node + Cloner + CloneRemote that Entry.LeaderTime > T_cut is excluded,
// WaitClosed completes before T_cut returns, AdvanceWatermarkFloor(T_cut) runs
// with exact T_cut, Meta catalog_version advances past base checkpoint, and
// cross-shard EMIT ASYNC INTO causality holds on the booted clone.
func TestCloneForcedOrderCutMetaCausalityAndWatermarkFloor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srcFS := vfs.NewMem()
		env := startTestServer(t, srcFS)
		defer func() {
			if err := env.stop(); err != nil {
				t.Errorf("stop source: %v", err)
			}
		}()

		tnA, tnB := probeTwoTenantsDistinctShards(t, env)
		mustCatalogTx(t, env.client,
			"CREATE TABLE post_cut (id INT64, PRIMARY KEY (id))",
			"CREATE TABLE src_log (ws tk_s, seq INT64, PRIMARY KEY (seq)) TENANT KEY (ws)",
			"CREATE STREAM dest_s (ws tk_s, seq INT64, note STRING) TENANT KEY (ws)",
		)

		var (
			didMetaDDL  bool
			didAsyncTx  bool
			didPostCut  bool
			reservedCut time.Time
			advancedWM  opt.Val[time.Time]
			sawMetaHold bool
		)
		host := interceptCloneHost{
			CloneHost: node.CloneHost(env.node),
			onHold: func(sid ids.ShardID) {
				if sid == testMetaShardID {
					sawMetaHold = true
				}
			},
			onReserveCut: func(cut time.Time) {
				reservedCut = cut.UTC()
			},
			onAdvanceWM: func(wm time.Time) {
				advancedWM = opt.Some(wm.UTC())
				if !wm.UTC().Equal(reservedCut) {
					t.Errorf("AdvanceWatermarkFloor(%v) != ReserveClosedCut(%v)", wm.UTC(), reservedCut)
				}
				// Advance clock strictly past T_cut and commit a post-cut entry
				// BEFORE drainFinalCut scans WAL so Entry.LeaderTime > T_cut is
				// present in WAL and must be excluded.
				sleepBubble(10 * time.Millisecond)
				mustExecTx(t, env.client, &osmiav1.ExecuteTxRequest{
					Steps: []*osmiav1.SqlStep{{Sql: "INSERT INTO post_cut (id) VALUES (999)"}},
				})
				didPostCut = true
			},
		}

		frames, err := captureStreamFromCloner(t.Context(), host, func(resp *osmiav1.CloneResponse) error {
			sb := resp.GetShardBegin()
			if sb == nil {
				return nil
			}
			// After Meta base checkpoint is held, run DDL to bump Meta catalog_version
			// past Meta's checkpoint so Meta tail WAL replay and maxCatVer are exercised.
			if sb.GetShardId() == string(testMetaShardID) && !didMetaDDL {
				didMetaDDL = true
				mustCatalogTx(t, env.client, "CREATE TABLE post_meta_tbl (id INT64, PRIMARY KEY (id))")
				mustExecTx(t, env.client, &osmiav1.ExecuteTxRequest{
					Steps: []*osmiav1.SqlStep{{Sql: "INSERT INTO post_meta_tbl (id) VALUES (42)"}},
				})
			}
			// After global base checkpoint is held, commit cross-shard T1 + EMIT ASYNC INTO (T3)
			// and drive outbox delivery so T1, T3, and ACK land in tail WAL.
			if sb.GetShardId() == string(testGlobalShardID) && !didAsyncTx {
				didAsyncTx = true
				mustExecTx(t, env.client, &osmiav1.ExecuteTxRequest{
					Tenant: &osmiav1.TenantKey{Type: "tk_s", Id: tnA},
					Steps: []*osmiav1.SqlStep{
						{Sql: "INSERT INTO src_log (seq) VALUES (1)"},
						{Sql: "EMIT ASYNC INTO dest_s (ws, seq, note) VALUES ($p1, 1, 'async')",
							Params: map[string]*osmiav1.Value{"p1": {Kind: &osmiav1.Value_StringValue{StringValue: tnB}}}},
					},
				})
				env.runBackground()
			}
			return nil
		})
		if err != nil {
			t.Fatalf("StreamClone: %v", err)
		}
		if !sawMetaHold || !didMetaDDL || !didAsyncTx || !didPostCut {
			t.Fatalf("flags meta=%v ddl=%v async=%v postCut=%v, want all true", sawMetaHold, didMetaDDL, didAsyncTx, didPostCut)
		}
		if wm, ok := advancedWM.Get(); !ok || !wm.Equal(reservedCut) {
			t.Fatalf("advancedWM = %v, want Some(%v)", advancedWM, reservedCut)
		}
		if _, err := srcFS.Stat(filepath.Join("data", "watermark-floor")); err != nil {
			t.Fatalf("source watermark-floor missing after AdvanceWatermarkFloor: %v", err)
		}

		// Verify WaitClosed fence: an entry committed before ReserveClosedCut
		// is included, while row 999 (after T_cut) is excluded.
		cloneFS := vfs.NewMem()
		res, err := replayFramesToCloneRemote(t.Context(), cloneFS, "clone", clock.Real{}, frames)
		if err != nil {
			t.Fatalf("CloneRemote: %v", err)
		}
		if !res.CutTime.Equal(reservedCut) {
			t.Fatalf("clone CutTime = %v, want %v", res.CutTime, reservedCut)
		}

		cenv := startTestServerAtDir(t, cloneFS, "clone")
		defer func() {
			if err := cenv.stop(); err != nil {
				t.Errorf("stop clone: %v", err)
			}
		}()

		postCutRes := mustExecTx(t, cenv.client, &osmiav1.ExecuteTxRequest{
			Steps: []*osmiav1.SqlStep{{Sql: "SELECT COUNT(*) FROM post_cut"}},
		})
		if got := postCutRes.GetResults()[0].GetRows().GetRows()[0].GetValues()[0].GetInt64Value(); got != 0 {
			t.Fatalf("post_cut count on clone = %d, want 0 (Entry.LeaderTime > T_cut must be excluded)", got)
		}
		metaTblRes := mustExecTx(t, cenv.client, &osmiav1.ExecuteTxRequest{
			Steps: []*osmiav1.SqlStep{{Sql: "SELECT id FROM post_meta_tbl"}},
		})
		if got := metaTblRes.GetResults()[0].GetRows().GetRows()[0].GetValues()[0].GetInt64Value(); got != 42 {
			t.Fatalf("post_meta_tbl id on clone = %d, want 42", got)
		}
		srcRes := mustExecTx(t, cenv.client, &osmiav1.ExecuteTxRequest{
			Tenant: &osmiav1.TenantKey{Type: "tk_s", Id: tnA},
			Steps:  []*osmiav1.SqlStep{{Sql: "SELECT COUNT(*) FROM src_log"}},
		})
		if got := srcRes.GetResults()[0].GetRows().GetRows()[0].GetValues()[0].GetInt64Value(); got != 1 {
			t.Fatalf("src_log count on clone = %d, want 1", got)
		}
		destRes := mustExecTx(t, cenv.client, &osmiav1.ExecuteTxRequest{
			Tenant: &osmiav1.TenantKey{Type: "tk_s", Id: tnB},
			Steps:  []*osmiav1.SqlStep{{Sql: "SELECT COUNT(*) FROM dest_s"}},
		})
		outboxStream, err := cenv.client.Query(t.Context(), &osmiav1.QueryRequest{
			Sql: "CROSS TENANT SELECT pending_count FROM system.outbox",
		})
		if err != nil {
			t.Fatalf("Query system.outbox: %v", err)
		}
		destCount := destRes.GetResults()[0].GetRows().GetRows()[0].GetValues()[0].GetInt64Value()
		var pending uint64
		for {
			msg, rerr := outboxStream.Receive()
			if rerr != nil {
				break
			}
			for _, row := range msg.GetRows() {
				pending += row.GetValues()[0].GetUint64Value()
			}
		}
		_ = outboxStream.Close()
		if uint64(destCount)+pending < 1 {
			t.Fatalf("lost cross-shard outbox event: dest=%d pending=%d", destCount, pending)
		}
	})
}

// TestCloneWaitClosedFenceHoldsUntilPreCutSyncFinishes verifies ReserveClosedCut
// waits until an in-flight write whose LeaderTime <= T_cut finishes its WAL sync
// before returning T_cut.
func TestCloneWaitClosedFenceHoldsUntilPreCutSyncFinishes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		env := startTestServer(t, nil)
		defer func() {
			if err := env.stop(); err != nil {
				t.Errorf("stop server: %v", err)
			}
		}()
		mustCatalogTx(t, env.client, "CREATE TABLE fence_t (id INT64, PRIMARY KEY (id))")
		// Warm global so its catalog-sync entry commits before arming the WAL
		// sync gate on the INSERT itself.
		mustExecTx(t, env.client, &osmiav1.ExecuteTxRequest{
			Steps: []*osmiav1.SqlStep{{Sql: "SELECT COUNT(*) FROM fence_t"}},
		})
		env.runBackground()

		entered, release := env.fs.arm()
		txErrCh := make(chan error, 1)
		go func() {
			_, err := env.client.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
				Steps: []*osmiav1.SqlStep{{Sql: "INSERT INTO fence_t (id) VALUES (7)"}},
			})
			txErrCh <- err
		}()
		<-entered
		synctest.Wait()
		lsnAtGate, _ := node.CloneHost(env.node).CommittedLSN(testGlobalShardID)

		cutDone := make(chan error, 1)
		var (
			frames  []*osmiav1.CloneResponse
			cutWall time.Time
		)
		host := interceptCloneHost{
			CloneHost: node.CloneHost(env.node),
			onReserveCut: func(cut time.Time) {
				cutWall = cut.UTC()
			},
		}
		go func() {
			var err error
			frames, err = captureStreamFromCloner(t.Context(), host, nil)
			cutDone <- err
		}()
		synctest.Wait()
		select {
		case err := <-cutDone:
			t.Fatalf("StreamClone returned before pre-cut WAL sync finished: err=%v", err)
		default:
		}
		close(release)
		if err := <-txErrCh; err != nil {
			t.Fatalf("pre-cut tx: %v", err)
		}
		if err := <-cutDone; err != nil {
			t.Fatalf("StreamClone: %v", err)
		}

		cloneFS := vfs.NewMem()
		if _, err := replayFramesToCloneRemote(t.Context(), cloneFS, "clone", clock.Real{}, frames); err != nil {
			t.Fatalf("CloneRemote: %v", err)
		}
		cenv := startTestServerAtDir(t, cloneFS, "clone")
		defer func() {
			if err := cenv.stop(); err != nil {
				t.Errorf("stop clone: %v", err)
			}
		}()
		res := mustExecTx(t, cenv.client, &osmiav1.ExecuteTxRequest{
			Steps: []*osmiav1.SqlStep{{Sql: "SELECT COUNT(*) FROM fence_t WHERE id = 7"}},
		})
		if got := res.GetResults()[0].GetRows().GetRows()[0].GetValues()[0].GetInt64Value(); got != 1 {
			srcRes := mustExecTx(t, env.client, &osmiav1.ExecuteTxRequest{
				Steps: []*osmiav1.SqlStep{{Sql: "SELECT COUNT(*) FROM fence_t WHERE id = 7"}},
			})
			srcCount := srcRes.GetResults()[0].GetRows().GetRows()[0].GetValues()[0].GetInt64Value()
			srcLSN, _ := node.CloneHost(env.node).CommittedLSN(testGlobalShardID)
			var cutLSNs map[string]uint64
			for _, f := range frames {
				if c := f.GetComplete(); c != nil {
					cutLSNs = c.GetCutLsns()
				}
			}
			t.Fatalf("pre-cut fenced row missing from clone: got %d, want 1 (lsnAtGate=%d srcCount=%d srcGlobalLSN=%d cutWall=%v cutLSNs=%v)", got, lsnAtGate, srcCount, srcLSN, cutWall, cutLSNs)
		}
	})
}

// TestCloneMultiChunkTailWAL60MiB commits a ~60 MiB transaction AFTER global's
// base checkpoint begins, asserting >1 CloneWalChunk messages are streamed and
// every row is present after booting the clone.
func TestCloneMultiChunkTailWAL60MiB(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		env := startTestServer(t, nil)
		defer func() {
			if err := env.stop(); err != nil {
				t.Errorf("stop source: %v", err)
			}
		}()
		mustCatalogTx(t, env.client, "CREATE TABLE big_tail (id INT64, payload STRING, PRIMARY KEY (id))")

		const (
			rowCount = 38
			rowBytes = 1_500_000 // ~57 MB total, >1 chunk at 1 MiB and <64 MiB RPC limit
		)
		payload := strings.Repeat("Z", rowBytes)
		steps := make([]*osmiav1.SqlStep, rowCount)
		for i := range steps {
			steps[i] = &osmiav1.SqlStep{
				Sql: "INSERT INTO big_tail (id, payload) VALUES ($id, $p)",
				Params: map[string]*osmiav1.Value{
					"id": {Kind: &osmiav1.Value_Int64Value{Int64Value: int64(i)}},
					"p":  {Kind: &osmiav1.Value_StringValue{StringValue: payload}},
				},
			}
		}

		var (
			committed bool
			walChunks int
		)
		frames, err := captureStreamFromCloner(t.Context(), node.CloneHost(env.node), func(resp *osmiav1.CloneResponse) error {
			if sb := resp.GetShardBegin(); sb != nil && sb.GetShardId() == string(testGlobalShardID) && !committed {
				mustExecTx(t, env.client, &osmiav1.ExecuteTxRequest{Steps: steps})
				committed = true
			}
			if wc := resp.GetWalChunk(); wc != nil && wc.GetShardId() == string(testGlobalShardID) {
				walChunks++
			}
			return nil
		})
		if err != nil {
			t.Fatalf("StreamClone 60MiB tail WAL: %v", err)
		}
		if !committed || walChunks <= 1 {
			t.Fatalf("committed=%v walChunks=%d, want committed=true and >1", committed, walChunks)
		}

		cloneFS := vfs.NewMem()
		if _, err := replayFramesToCloneRemote(t.Context(), cloneFS, "clone", clock.Real{}, frames); err != nil {
			t.Fatalf("CloneRemote: %v", err)
		}
		cenv := startTestServerAtDir(t, cloneFS, "clone")
		defer func() {
			if err := cenv.stop(); err != nil {
				t.Errorf("stop clone: %v", err)
			}
		}()
		res := mustExecTx(t, cenv.client, &osmiav1.ExecuteTxRequest{
			Steps: []*osmiav1.SqlStep{{Sql: "SELECT COUNT(*) FROM big_tail"}},
		})
		if got := res.GetResults()[0].GetRows().GetRows()[0].GetValues()[0].GetInt64Value(); got != rowCount {
			t.Fatalf("clone big_tail count = %d, want %d", got, rowCount)
		}
	})
}

// TestCloneRollingFloorRetainsWALAcrossForcedCheckpoint proves that while a
// clone floor is active, a forced checkpoint does not reclaim pinned tail WAL
// segments until rolling drain advances and clears the floor.
func TestCloneRollingFloorRetainsWALAcrossForcedCheckpoint(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		env := startTestServer(t, nil)
		defer func() {
			if err := env.stop(); err != nil {
				t.Errorf("stop server: %v", err)
			}
		}()
		mustCatalogTx(t, env.client, "CREATE TABLE pin_t (id INT64, body STRING, PRIMARY KEY (id))")
		mustExecTx(t, env.client, &osmiav1.ExecuteTxRequest{
			Steps: []*osmiav1.SqlStep{{Sql: "INSERT INTO pin_t (id, body) VALUES (1, 'base')"}},
		})

		baseHost := node.CloneHost(env.node)
		var (
			releasedGlobalHold bool
			forcedCheckpoint   bool
			pinnedDuringHold   int64
		)
		host := interceptCloneHost{
			CloneHost: baseHost,
			onHoldClose: func(sid ids.ShardID) {
				if sid == testGlobalShardID {
					releasedGlobalHold = true
				}
			},
			onPinnedCloneBytes: func() {
				if !releasedGlobalHold || forcedCheckpoint {
					return
				}
				forcedCheckpoint = true
				// Commit a post-base entry on global and force a checkpoint
				// while global's clone floor is pinned (outside send so the
				// send stall timer is not triggered).
				mustExecTx(t, env.client, &osmiav1.ExecuteTxRequest{
					Steps: []*osmiav1.SqlStep{{Sql: "INSERT INTO pin_t (id, body) VALUES (2, 'tail')"}},
				})
				sleepBubble(31 * time.Minute)
				env.runBackground()
				pinnedDuringHold = baseHost.PinnedCloneBytes()
			},
		}
		frames, err := captureStreamFromCloner(t.Context(), host, nil)
		if err != nil {
			t.Fatalf("StreamClone with forced checkpoint: %v", err)
		}
		if !forcedCheckpoint || pinnedDuringHold <= 0 {
			t.Fatalf("forcedCheckpoint=%v pinnedDuringHold=%d, want true and >0", forcedCheckpoint, pinnedDuringHold)
		}
		if got := baseHost.PinnedCloneBytes(); got != 0 {
			t.Fatalf("PinnedCloneBytes after Clone complete = %d, want 0", got)
		}
		if age := baseHost.OldestPinnedCloneSegmentAge(); age.IsSome() {
			t.Fatalf("OldestPinnedCloneSegmentAge after Clone complete = %v, want None", age)
		}

		cloneFS := vfs.NewMem()
		if _, err := replayFramesToCloneRemote(t.Context(), cloneFS, "clone", clock.Real{}, frames); err != nil {
			t.Fatalf("CloneRemote: %v", err)
		}
		cenv := startTestServerAtDir(t, cloneFS, "clone")
		defer func() {
			if err := cenv.stop(); err != nil {
				t.Errorf("stop clone: %v", err)
			}
		}()
		res := mustExecTx(t, cenv.client, &osmiav1.ExecuteTxRequest{
			Steps: []*osmiav1.SqlStep{{Sql: "SELECT COUNT(*) FROM pin_t"}},
		})
		if got := res.GetResults()[0].GetRows().GetRows()[0].GetValues()[0].GetInt64Value(); got != 2 {
			t.Fatalf("clone pin_t count = %d, want 2", got)
		}
	})
}

// TestCloneConcurrentWithShipperHold runs backup.Shipper holding a shard
// checkpoint while Cloner streams the same shard simultaneously.
func TestCloneConcurrentWithShipperHold(t *testing.T) {
	bdir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		clk := clock.NewVirtual(clock.Real{})
		mem := vfs.NewMem()
		var logBuf bytes.Buffer
		logger := logging.New(&logBuf, slog.LevelError)
		h := halt.New(logger, func(int) {})
		ex := backgroundtest.New(t, clk)
		storeFS, entered, release, blockedShard := newBlockingObjectStoreFS(vfs.OS{})
		bs, err := objstore.Open(ctx, "file://"+bdir, objstore.Options{FS: storeFS})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = bs.Close() }()

		n, err := openNode(ctx, server.Deps{
			Config: config.Config{DataDir: "src"},
			Logger: logger,
			Clock:  clk,
			Halt:   h,
		}, mem, nil, ex, &backup.Options{Store: bs, Retention: time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := n.Lead(ctx); err != nil {
			_ = n.Close(ctx, false)
			t.Fatal(err)
		}
		defer func() {
			if cerr := n.Close(ctx, true); cerr != nil {
				t.Errorf("close node: %v", cerr)
			}
		}()

		// Drive backup.Shipper until it blocks inside Rename of a base object
		// (while holding HoldShardCheckpoint).
		shipDone := make(chan map[string]int, 1)
		go func() {
			shipDone <- ex.RunUntilQuiet()
		}()
		<-entered

		// Stream Clone concurrently while Shipper holds its checkpoint.
		frames, cloneErr := captureStreamFromCloner(ctx, node.CloneHost(n), nil)
		close(release)
		ran := <-shipDone
		if ran["backup"] == 0 {
			t.Fatalf("expected backup task to run during RunUntilQuiet, got %v", ran)
		}
		if cloneErr != nil {
			t.Fatalf("Clone during active Shipper hold failed: %v", cloneErr)
		}
		if logBuf.Len() != 0 {
			t.Fatalf("unexpected error logs during concurrent Shipper + Clone:\n%s", logBuf.String())
		}
		targetShard := blockedShard()
		if targetShard == "" {
			t.Fatal("failed to record shard ID blocked inside Shipper object rename")
		}
		var foundManifest bool
		if err := filepath.WalkDir(filepath.Join(bdir, "shards", targetShard), func(p string, d fs.DirEntry, werr error) error {
			if werr != nil {
				return werr
			}
			if !d.IsDir() && d.Name() == "manifest.pb" {
				foundManifest = true
			}
			return nil
		}); err != nil {
			t.Fatalf("walk backup dir for shard %q: %v", targetShard, err)
		}
		if !foundManifest {
			t.Fatalf("expected manifest.pb for shard %q in backup destination %s after Shipper release", targetShard, bdir)
		}
		cloneFS := vfs.NewMem()
		if _, err := replayFramesToCloneRemote(ctx, cloneFS, "clone", clk, frames); err != nil {
			t.Fatalf("CloneRemote: %v", err)
		}
	})
}

// TestBootCloneLocalAndRemote covers boot.CloneLocal and boot.CloneRemote
// error handling and happy paths.
func TestBootCloneLocalAndRemote(t *testing.T) {
	t.Run("local_missing_dir_fails", func(t *testing.T) {
		_, err := CloneLocal(t.Context(), CloneLocalOptions{
			FromDir: filepath.Join(t.TempDir(), "missing"),
			DataDir: filepath.Join(t.TempDir(), "out"),
		})
		if err == nil {
			t.Fatal("CloneLocal on missing dir succeeded")
		}
	})

	t.Run("local_success", func(t *testing.T) {
		srcDir := filepath.Join(t.TempDir(), "src")
		dstDir := filepath.Join(t.TempDir(), "cloned")
		synctest.Test(t, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewVirtual(clock.Real{})
			logger := logging.New(&bytes.Buffer{}, slog.LevelError)
			h := halt.New(logger, func(int) {})
			ex := backgroundtest.New(t, clk)
			n, err := openNode(ctx, server.Deps{
				Config: config.Config{DataDir: srcDir},
				Logger: logger,
				Clock:  clk,
				Halt:   h,
			}, vfs.OS{}, nil, ex, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := n.Lead(ctx); err != nil {
				_ = n.Close(ctx, false)
				t.Fatal(err)
			}
			if err := n.Close(ctx, true); err != nil {
				t.Fatal(err)
			}
		})
		res, err := CloneLocal(t.Context(), CloneLocalOptions{
			FromDir: srcDir,
			DataDir: dstDir,
		})
		if err != nil {
			t.Fatalf("CloneLocal: %v", err)
		}
		if res.DatabaseHistory.Validate() != nil || res.DatabaseHistory.Number() != 1 || res.ShardCount < 2 {
			t.Fatalf("unexpected CloneLocal result: %+v", res)
		}
		if _, err := os.Stat(filepath.Join(dstDir, "shards", "meta")); err != nil {
			t.Fatalf("cloned meta dir missing: %v", err)
		}
	})

	t.Run("remote_nil_client_fails", func(t *testing.T) {
		_, err := CloneRemote(t.Context(), CloneRemoteOptions{
			DataDir: filepath.Join(t.TempDir(), "out"),
		})
		if err == nil {
			t.Fatal("CloneRemote with nil client succeeded")
		}
	})

	t.Run("remote_stream_error_and_success", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			env := startTestServer(t, nil)
			defer func() {
				if err := env.stop(); err != nil {
					t.Errorf("stop server: %v", err)
				}
			}()
			mustCatalogTx(t, env.client, "CREATE TABLE t (id INT64, PRIMARY KEY (id))")

			// Stream error path: clone source fails mid-stream.
			errDir := filepath.Join(t.TempDir(), "err-dst")
			logger := logging.New(&bytes.Buffer{}, slog.LevelError)
			h := halt.New(logger, func(int) {})
			reg, err := metrics.NewRegistry(logger.WriteFailures, 0)
			if err != nil {
				t.Fatal(err)
			}
			errSrv := server.New(server.Deps{
				Config: config.Config{Listen: "127.0.0.1:0"},
				Logger: logger,
				Clock:  clock.Real{},
				Halt:   h,
			}, reg)
			ln := pipelistener.New()
			errSrv.Start(ln)
			errSrv.Serving(t.Context(), "127.0.0.1:0")
			errSrv.Attach(nil, nil, nil, nil, stubBootCloneSource{
				fn: func(_ context.Context, _ func(*osmiav1.CloneResponse) error) error {
					return dberr.New(reasons.ServerBusy, "busy")
				},
			})
			errClient, errTr, _ := newBackpressureClient(ln)
			defer errTr.CloseIdleConnections()
			if _, cerr := CloneRemote(t.Context(), CloneRemoteOptions{Client: errClient, DataDir: errDir}); cerr == nil {
				t.Fatal("CloneRemote on stream error succeeded")
			}
			if cerr := errSrv.Close(); cerr != nil {
				t.Fatal(cerr)
			}

			// Success path: serve real Node CloneHost through server.Server.
			okDir := filepath.Join(t.TempDir(), "ok-dst")
			okSrv := server.New(server.Deps{
				Config: config.Config{Listen: "127.0.0.1:0"},
				Logger: logger,
				Clock:  clock.Real{},
				Halt:   h,
			}, reg)
			lnOK := pipelistener.New()
			okSrv.Start(lnOK)
			okSrv.Serving(t.Context(), "127.0.0.1:0")
			okSrv.Attach(nil, nil, nil, nil, backup.NewCloner(node.CloneHost(env.node)))
			okClient, okTr, _ := newBackpressureClient(lnOK)
			defer okTr.CloseIdleConnections()
			res, rerr := CloneRemote(t.Context(), CloneRemoteOptions{Client: okClient, DataDir: okDir})
			if rerr != nil {
				t.Fatalf("CloneRemote success path: %v", rerr)
			}
			if res.DatabaseHistory.Validate() != nil || res.DatabaseHistory.Number() != 1 || res.ShardCount < 2 {
				t.Fatalf("unexpected CloneRemote result: %+v", res)
			}
			if cerr := okSrv.Close(); cerr != nil {
				t.Fatal(cerr)
			}
		})
	})
}

// TestSIGTERMUnblocksBackpressuredCloneAtOnce mirrors
// TestSIGTERMUnblocksBackpressuredConsumeAtOnce: a Clone stream stalled inside
// HTTP/2 flow control unblocks immediately on SIGTERM without waiting for the
// 25s StopWait deadline.
func TestSIGTERMUnblocksBackpressuredCloneAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logBuf bytes.Buffer
		logger := logging.New(&logBuf, slog.LevelInfo)
		var codes []int
		h := halt.New(logger, func(code int) { codes = append(codes, code) })
		reg, err := metrics.NewRegistry(logger.WriteFailures, 0)
		if err != nil {
			t.Fatal(err)
		}
		ln := pipelistener.New()
		srv := server.New(server.Deps{
			Config: config.Config{Listen: "127.0.0.1:0"},
			Logger: logger,
			Clock:  clock.Real{},
			Halt:   h,
		}, reg)
		srv.Start(ln)
		ctx, cancel := context.WithCancel(t.Context())
		mem := vfs.NewMem()
		ex := backgroundtest.New(t, clock.Real{})
		n, err := openNode(ctx, server.Deps{
			Config: config.Config{DataDir: "data"},
			Logger: logger,
			Clock:  clock.Real{},
			Halt:   h,
		}, mem, reg, ex, nil)
		if err != nil {
			cancel()
			_ = srv.Close()
			t.Fatal(err)
		}
		lead, err := n.Lead(ctx)
		if err != nil {
			cancel()
			_ = n.Close(context.WithoutCancel(ctx), false)
			_ = srv.Close()
			t.Fatal(err)
		}
		rng := rand.New(rand.NewPCG(7, 0x9e3779b97f4a7c15))
		chunks := make([][]byte, 8)
		for i := range chunks {
			buf := make([]byte, 64<<10)
			for j := 0; j < len(buf); j += 8 {
				v := rng.Uint64()
				buf[j] = byte(v)
				buf[j+1] = byte(v >> 8)
				buf[j+2] = byte(v >> 16)
				buf[j+3] = byte(v >> 24)
				buf[j+4] = byte(v >> 32)
				buf[j+5] = byte(v >> 40)
				buf[j+6] = byte(v >> 48)
				buf[j+7] = byte(v >> 56)
			}
			chunks[i] = buf
		}
		sendingFlood := make(chan struct{})
		srv.Attach(lead, n.Delivery(), n, n, stubBootCloneSource{
			fn: func(_ context.Context, send func(*osmiav1.CloneResponse) error) error {
				if err := send(&osmiav1.CloneResponse{
					Part: &osmiav1.CloneResponse_Header{Header: &osmiav1.CloneHeader{FormatVersion: 1, ShardIds: []string{"meta", "global"}}},
				}); err != nil {
					return err
				}
				close(sendingFlood)
				for i, buf := range chunks {
					if err := send(&osmiav1.CloneResponse{
						Part: &osmiav1.CloneResponse_FileChunk{FileChunk: &osmiav1.CloneFileChunk{
							ShardId: "meta", Path: "f", Offset: uint64(i * (64 << 10)), Data: buf,
						}},
					}); err != nil {
						return err
					}
				}
				return nil
			},
		})
		done := make(chan error, 1)
		go func() {
			err := srv.Serve(ctx, n.Failed(), lead.StopWaiting)
			done <- srv.Finish(ctx, err, func(ok bool) error {
				return n.Close(context.WithoutCancel(ctx), ok)
			})
		}()
		<-srv.Started()

		bpClient, bpTr, getConn := newBackpressureClient(ln)
		defer bpTr.CloseIdleConnections()
		stream, err := bpClient.Clone(t.Context(), &osmiav1.CloneRequest{})
		if err != nil {
			t.Fatalf("Clone: %v", err)
		}
		defer func() { _ = stream.Close() }()
		if _, err := stream.Receive(); err != nil {
			t.Fatalf("Clone header Receive: %v", err)
		}
		<-sendingFlood
		synctest.Wait()
		fc := getConn()
		fc.mu.Lock()
		br := fc.bytesRead
		fc.mu.Unlock()
		if br < 64<<10 {
			t.Fatalf("client read only %d bytes, expected >= 64 KiB to saturate HTTP/2 window", br)
		}

		stopStart := clock.Real{}.Now()
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("SIGTERM stop returned %v, want nil", err)
		}
		elapsed := clock.Real{}.Now().Sub(stopStart)
		if elapsed >= 100*time.Millisecond {
			t.Fatalf("SIGTERM drain took %v virtual time with backpressured Clone, want immediate unblock (<100ms)", elapsed)
		}
		if len(codes) != 0 {
			t.Fatalf("unexpected Halter exit codes: %v", codes)
		}
	})
}

func startTestServerAtDir(t *testing.T, baseFS vfs.FS, dir string) *testServerEnv {
	t.Helper()
	gate := newSyncGateFS(baseFS)
	var logBuf bytes.Buffer
	logger := logging.New(&logBuf, slog.LevelInfo)
	var codes []int
	h := halt.New(logger, func(code int) { codes = append(codes, code) })
	d := server.Deps{
		Config: config.Config{Listen: "127.0.0.1:0", DataDir: dir},
		Logger: logger,
		Clock:  clock.Real{},
		Halt:   h,
		Disk:   gate,
	}
	reg, err := metrics.NewRegistry(d.Logger.WriteFailures, d.MemoryLimit)
	if err != nil {
		t.Fatalf("metrics.NewRegistry: %v", err)
	}
	ln := pipelistener.New()
	srv := server.New(d, reg)
	srv.Start(ln)
	ctx, cancel := context.WithCancel(t.Context())
	ex := backgroundtest.New(t, d.Clock)
	n, err := openNode(ctx, d, gate, reg, ex, nil)
	if err != nil {
		cancel()
		_ = srv.Close()
		t.Fatalf("openNode(%s): %v", dir, err)
	}
	lead, err := n.Lead(ctx)
	if err != nil {
		cancel()
		_ = n.Close(context.WithoutCancel(ctx), false)
		_ = srv.Close()
		t.Fatalf("node.Lead(%s): %v", dir, err)
	}
	srv.Attach(lead, n.Delivery(), n, n, nil)
	done := make(chan error, 1)
	go func() {
		err := srv.Serve(ctx, n.Failed(), lead.StopWaiting)
		done <- srv.Finish(ctx, err, func(ok bool) error {
			return n.Close(context.WithoutCancel(ctx), ok)
		})
	}()
	<-srv.Started()

	bpClient, tr, _ := newBackpressureClient(ln)
	return &testServerEnv{
		t:      t,
		fs:     gate,
		ex:     ex,
		ln:     ln,
		reg:    reg,
		node:   n,
		tr:     tr,
		client: bpClient,
		cancel: cancel,
		done:   done,
		codes:  &codes,
		logBuf: &logBuf,
	}
}
