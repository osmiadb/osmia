//go:build osmiatest

package harness

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/watchcheck"
	"github.com/osmiadb/osmia/test/harness/history"
)

const (
	historyDropWindow     = 500 * time.Millisecond
	historyDropPoolCap    = 64 << 10
	historyDropMaxBatches = 100
	historyDropBatchRows  = 40
	historyDropPadTable   = "w_drop_pad"
)

func historyDropScenes() []string {
	return []string{
		testport.CommitHistoryPoolDropped,
		testport.CommitHistoryAgeEmptied,
		watchcheck.SceneHistoryTrimConverged,
	}
}

func historyDropFaultRun(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
	return runWatchScenario(ctx, root, s, watchScenarioCfg{
		defects:        defects,
		historyWindow:  historyDropWindow,
		historyPoolCap: historyDropPoolCap,
	}, func(ctx context.Context, e *watchEnv) (func([]commitlog.FrameEntry, []history.WatchRecord, *checkcore.Findings) error, error) {
		const tn = "hdrop-t0"
		if err := setupBasicWatchSchema(ctx, e, tn); err != nil {
			return nil, err
		}
		// Give filler rows a wide primary key so each transaction adds real
		// key bytes to CommitHistory and exceeds historyDropPoolCap before
		// the 500 ms retention window expires.
		if err := e.execCatalog(ctx,
			"CREATE TABLE "+historyDropPadTable+" (tn "+watchTenantType+", id INT64, pad STRING, PRIMARY KEY (id, pad)) TENANT KEY (tn)",
		); err != nil {
			return nil, err
		}
		sqlText := "SELECT id, qty FROM " + watchTenantTable + " ORDER BY id"

		// 1. Read a base watermark on the tenant table.
		wm1Raw, _, _, err := e.queryWatermarkAndRows(ctx, history.WatchProtocolGRPC, tn, sqlText, "m48.histdrop.base", "", opt.None[int]())
		if err != nil {
			return nil, err
		}
		wm1Dec, err := history.DecodeWatchWatermark(wm1Raw)
		if err != nil {
			return nil, err
		}

		// 2. Hold Watch at WatchBeforeRegister and open it with after_watermark = base.
		beforePoolDrop, err := sceneCountOf(e.ctl, testport.CommitHistoryPoolDropped)
		if err != nil {
			return nil, err
		}
		if err := setFault(e.ctl, testport.Clock, testport.WatchBeforeRegister, true); err != nil {
			return nil, err
		}
		defer func() { _ = setFault(e.ctl, testport.Clock, testport.WatchBeforeRegister, false) }()

		ws, err := e.openWatchStream(ctx, watchOpenReq{
			Client:  e.grpcClient,
			Proto:   history.WatchProtocolGRPC,
			Tenant:  tn,
			SQL:     sqlText,
			Tag:     "m48.histdrop.w",
			AfterWM: wm1Raw,
		})
		if err != nil {
			return nil, err
		}
		defer ws.close()
		if err := waitFaultStalled(e.ctl, testport.Clock, testport.WatchBeforeRegister); err != nil {
			return nil, err
		}

		// 3. Write rows of the filler table until commit_history_pool_dropped rises.
		beforeApply, err := sceneCountOf(e.ctl, testport.WatchShardApplied)
		if err != nil {
			return nil, err
		}
		pad := strings.Repeat("x", 256)
		var (
			lastWM  string
			writes  int
			dropped bool
		)
		for batch := range historyDropMaxBatches {
			var b strings.Builder
			b.WriteString("INSERT INTO " + historyDropPadTable + " (id, pad) VALUES ")
			for r := range historyDropBatchRows {
				if r > 0 {
					b.WriteString(", ")
				}
				fmt.Fprintf(&b, "(%d, '%s')", batch*historyDropBatchRows+r+1, pad)
			}
			resp, werr := e.execTx(ctx, tn, "", b.String())
			if werr != nil {
				return nil, werr
			}
			lastWM = resp.GetWatermark()
			writes = batch + 1
			curDrop, derr := sceneCountOf(e.ctl, testport.CommitHistoryPoolDropped)
			if derr != nil {
				return nil, derr
			}
			if curDrop > beforePoolDrop {
				dropped = true
				break
			}
		}
		if !dropped {
			return nil, fmt.Errorf("historyDrop expected %s to rise within %d filler batches under %d-byte pool cap", testport.CommitHistoryPoolDropped, historyDropMaxBatches, historyDropPoolCap)
		}

		// 4. Wait until the shard applied the last write.
		lastDec, err := history.DecodeWatchWatermark(lastWM)
		if err != nil {
			return nil, fmt.Errorf("decode last filler watermark: %w", err)
		}
		if err := waitSceneAtLeast(e.ctl, testport.WatchShardApplied, beforeApply+uint64(writes)); err != nil {
			return nil, err
		}

		// 5. Stop writing and wait until commit_history_age_emptied rises by 2.
		// runWatchScenario pins OsClock, which schedules Pool.step while segment
		// expiry reads clock.Monotonic, so wait past the retention window on
		// monotonic time and advance OsClock one trim period per pass.
		beforeAgeEmptied, err := sceneCountOf(e.ctl, testport.CommitHistoryAgeEmptied)
		if err != nil {
			return nil, err
		}
		<-clock.NewElapsedTimer(historyDropWindow + 50*time.Millisecond).C()
		targetAgeEmptied := beforeAgeEmptied + 2
		// The trim task schedules its next pass after it counts the scene, so
		// an advance can come before the schedule and fire nothing. Advance
		// again on each poll until the passes ran.
		for try := 0; ; try++ {
			got, err := sceneCountOf(e.ctl, testport.CommitHistoryAgeEmptied)
			if err != nil {
				return nil, err
			}
			if got >= targetAgeEmptied {
				break
			}
			if try == watchPollTries {
				return nil, fmt.Errorf("scene %q reached %d, want at least %d", testport.CommitHistoryAgeEmptied, got, targetAgeEmptied)
			}
			if _, err := e.ctl.do(controlRequest{Op: "clock", Name: testport.OsClock, Advance: (historyDropWindow / 2).String()}); err != nil {
				return nil, err
			}
			<-clock.NewTimer(clock.Real{}, watchPollInterval).C()
		}

		// 6. Release the hold and record the first frame without judging it or
		// requiring testport.WatchHistoryTrimmed.
		if err := setFault(e.ctl, testport.Clock, testport.WatchBeforeRegister, false); err != nil {
			return nil, err
		}
		first, ok := <-ws.watching
		if !ok {
			wo := ws.wait()
			return nil, fmt.Errorf("historyDrop watch ended without frame: %w", wo.err)
		}
		if first.State == history.WatchFrameWatching {
			ws.cancel()
		}
		ws.wait()

		shardID := e.sm.ShardForTenant(wm1Dec.TenantTypeID, tn)
		return func(rawFrames []commitlog.FrameEntry, recs []history.WatchRecord, f *checkcore.Findings) error {
			return watchcheck.Check(watchcheck.Input{
				ShardMap:     e.sm,
				TenantLayout: e.layout,
				RawFrames:    rawFrames,
				WatchRecords: recs,
				HistoryTrims: []watchcheck.HistoryTrimWindow{{
					ShardID:               shardID,
					FromLSN:               wm1Dec.LSN,
					EvictionObservedAtLSN: lastDec.LSN,
				}},
				Findings: f,
			})
		}, nil
	})
}
