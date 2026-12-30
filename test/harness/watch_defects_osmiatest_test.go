//go:build osmiatest

package harness

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/fencecheck"
	"github.com/osmiadb/osmia/test/harness/check/watchcheck"
	"github.com/osmiadb/osmia/test/harness/history"
)

// 1. DefectWatchSkipsMinWatermarkCatchUp -> WT-1.
func TestRunFaultsWatchSkipsMinWatermarkCatchUp(t *testing.T) {
	checkDefect(t, testport.DefectWatchSkipsMinWatermarkCatchUp, ofInvariant("WT-1"), func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		return runWatchScenario(ctx, root, s, watchScenarioCfg{defects: defects}, func(ctx context.Context, e *watchEnv) (func([]commitlog.FrameEntry, []history.WatchRecord, *checkcore.Findings) error, error) {
			const tn = "wt1-t0"
			if err := setupBasicWatchSchema(ctx, e, tn); err != nil {
				return nil, err
			}
			sqlText := "SELECT id, qty FROM " + watchTenantTable + " ORDER BY id"
			wm1Raw, _, _, err := e.queryWatermarkAndRows(ctx, history.EntryGRPC, tn, sqlText, "m34.wt1.base", "", opt.None[int]())
			if err != nil {
				return nil, err
			}
			wm1Dec, err := history.DecodeWatchWatermark(wm1Raw)
			if err != nil {
				return nil, err
			}
			if err := setFault(e.ctl, testport.Clock, testport.WatchApplyHold, true); err != nil {
				return nil, err
			}
			defer func() { _ = setFault(e.ctl, testport.Clock, testport.WatchApplyHold, false) }()

			writer := testworkers.Start(1, func(int) error {
				_, werr := e.execTx(ctx, tn, "", "INSERT INTO "+watchTenantTable+" (id, qty) VALUES (2, 99)")
				return werr
			})
			if err := waitFaultStalled(e.ctl, testport.Clock, testport.WatchApplyHold); err != nil {
				_ = setFault(e.ctl, testport.Clock, testport.WatchApplyHold, false)
				_ = writer.Wait()
				return nil, err
			}
			wm2Raw, _, err := encodeDerivedWatermark(wm1Raw, wm1Dec.LSN+1)
			if err != nil {
				return nil, err
			}
			var (
				readerDone atomic.Bool
				followWM   string
				gotRows    [][]history.Value
				readID     int
				readErr    error
			)
			reader := testworkers.Start(1, func(int) error {
				defer readerDone.Store(true)
				followWM, gotRows, readID, readErr = e.queryWatermarkAndRows(ctx, history.EntryGRPC, tn, sqlText, "m34.wt1.reader", wm2Raw, opt.None[int]())
				return readErr
			})
			_ = waitWatchInFlightTag(ctx, e, "m34.wt1.reader", &readerDone)
			for range 25 {
				if readerDone.Load() {
					break
				}
				<-clock.NewTimer(clock.Real{}, watchPollInterval).C()
			}
			if err := setFault(e.ctl, testport.Clock, testport.WatchApplyHold, false); err != nil {
				return nil, err
			}
			if err := errors.Join(writer.Wait(), reader.Wait()); err != nil {
				return nil, err
			}
			if followWM == "" {
				return nil, errors.New("wt1 reader returned empty watermark")
			}
			followDec, err := history.DecodeWatchWatermark(followWM)
			if err != nil {
				return nil, fmt.Errorf("decode wt1 reader watermark: %w", err)
			}
			cs := []watchcheck.CausalReadState{{
				ReadID:         readID,
				ShardID:        e.sm.ShardForTenant(followDec.TenantTypeID, tn),
				ObservedLSN:    followDec.LSN,
				ObservedRefLSN: followDec.RefLSN,
				ObservedCatVer: followDec.CatalogVersion,
				ObservedEpoch:  followDec.ShardMapEpoch,
				ObservedRows:   gotRows,
			}}
			return func(rawFrames []commitlog.FrameEntry, recs []history.WatchRecord, f *checkcore.Findings) error {
				return watchcheck.Check(watchcheck.Input{
					ShardMap:     e.sm,
					TenantLayout: e.layout,
					RawFrames:    rawFrames,
					WatchRecords: recs,
					CausalStates: cs,
					Findings:     f,
				})
			}, nil
		})
	})
}

// 2. DefectWatchDropsGapCheck -> WT-2.
func TestRunFaultsWatchDropsGapCheck(t *testing.T) {
	checkDefect(t, testport.DefectWatchDropsGapCheck, ofInvariant("WT-2"), func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		return runWatchScenario(ctx, root, s, watchScenarioCfg{defects: defects}, func(ctx context.Context, e *watchEnv) (func([]commitlog.FrameEntry, []history.WatchRecord, *checkcore.Findings) error, error) {
			const tn = "wt2gap-t0"
			if err := setupBasicWatchSchema(ctx, e, tn); err != nil {
				return nil, err
			}
			sqlText := "SELECT id, qty FROM " + watchTenantTable + " ORDER BY id"
			wm1Raw, _, _, err := e.queryWatermarkAndRows(ctx, history.EntryGRPC, tn, sqlText, "m34.wt2gap.base", "", opt.None[int]())
			if err != nil {
				return nil, err
			}
			beforeGap, err := sceneCountOf(e.ctl, testport.WatchGapTriggered)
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
				Tag:     "m34.wt2gap.w",
				AfterWM: wm1Raw,
			})
			if err != nil {
				return nil, err
			}
			defer ws.close()
			if err := waitFaultStalled(e.ctl, testport.Clock, testport.WatchBeforeRegister); err != nil {
				return nil, err
			}
			beforeApply, err := sceneCountOf(e.ctl, testport.WatchShardApplied)
			if err != nil {
				return nil, err
			}
			if _, err := e.execTx(ctx, tn, "", "INSERT INTO "+watchTenantTable+" (id, qty) VALUES (2, 200)"); err != nil {
				return nil, err
			}
			if err := waitSceneAtLeast(e.ctl, testport.WatchShardApplied, beforeApply+1); err != nil {
				return nil, err
			}
			if err := setFault(e.ctl, testport.Clock, testport.WatchBeforeRegister, false); err != nil {
				return nil, err
			}
			first, ok := <-ws.watching
			if !ok {
				res := ws.wait()
				return nil, fmt.Errorf("watch ended without frame: %w", res.err)
			}
			if first.State == history.WatchFrameWatching {
				ws.cancel()
			} else if len(defects) == 0 {
				afterGap, gerr := sceneCountOf(e.ctl, testport.WatchGapTriggered)
				if gerr != nil {
					return nil, gerr
				}
				if afterGap <= beforeGap {
					return nil, errors.New("expected watch_gap_triggered scene on clean gap check")
				}
			}
			ws.wait()
			return func(rawFrames []commitlog.FrameEntry, recs []history.WatchRecord, f *checkcore.Findings) error {
				return watchcheck.Check(watchcheck.Input{
					ShardMap:     e.sm,
					TenantLayout: e.layout,
					RawFrames:    rawFrames,
					WatchRecords: recs,
					Findings:     f,
				})
			}, nil
		})
	})
}

// 3. DefectWatchIgnoresCatalogNameKey -> WT-2 (drops 0x09 NameKey and 0x08
// DescriptorKey recording in watchscan.RecordCatalogRefs per coordinator choice A).
func TestRunFaultsWatchIgnoresCatalogNameKey(t *testing.T) {
	checkDefect(t, testport.DefectWatchIgnoresCatalogNameKey, ofInvariant("WT-2"), func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		return runWatchScenario(ctx, root, s, watchScenarioCfg{defects: defects}, func(ctx context.Context, e *watchEnv) (func([]commitlog.FrameEntry, []history.WatchRecord, *checkcore.Findings) error, error) {
			const tn = "wt2cat-t0"
			if err := setupBasicWatchSchema(ctx, e, tn); err != nil {
				return nil, err
			}
			sqlText := "SELECT id, qty FROM " + watchTenantTable + " ORDER BY id"
			wm0Raw, _, _, err := e.queryWatermarkAndRows(ctx, history.EntryGRPC, tn, sqlText, "m34.wt2cat.base", "", opt.None[int]())
			if err != nil {
				return nil, err
			}
			if err := e.execCatalog(ctx,
				"DROP TABLE "+watchTenantTable,
				"CREATE TABLE "+watchTenantTable+" (tn "+watchTenantType+", id INT64, qty INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
			); err != nil {
				return nil, err
			}
			ws, err := e.openWatchStream(ctx, watchOpenReq{
				Client:  e.grpcClient,
				Proto:   history.WatchProtocolGRPC,
				Tenant:  tn,
				SQL:     sqlText,
				Tag:     "m34.wt2cat.w",
				AfterWM: wm0Raw,
			})
			if err != nil {
				return nil, err
			}
			defer ws.close()
			first, ok := <-ws.watching
			if !ok {
				res := ws.wait()
				return nil, fmt.Errorf("watch ended without frame: %w", res.err)
			}
			if first.State == history.WatchFrameWatching {
				ws.cancel()
			}
			ws.wait()
			return func(rawFrames []commitlog.FrameEntry, recs []history.WatchRecord, f *checkcore.Findings) error {
				return watchcheck.Check(watchcheck.Input{
					ShardMap:     e.sm,
					TenantLayout: e.layout,
					RawFrames:    rawFrames,
					WatchRecords: recs,
					Findings:     f,
				})
			}, nil
		})
	})
}

// 4. DefectWatchLeaksUnappliedAppend -> WT-2 (TX-3 Shape D pending leak).
func TestRunFaultsWatchLeaksUnappliedAppend(t *testing.T) {
	checkDefect(t, testport.DefectWatchLeaksUnappliedAppend, ofInvariant("WT-2"), func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		return runWatchScenario(ctx, root, s, watchScenarioCfg{defects: defects}, func(ctx context.Context, e *watchEnv) (func([]commitlog.FrameEntry, []history.WatchRecord, *checkcore.Findings) error, error) {
			const tn = "wt2pend-t0"
			if err := setupBasicWatchSchema(ctx, e, tn); err != nil {
				return nil, err
			}
			sqlText := "SELECT id, qty FROM " + watchTenantTable + " ORDER BY id"
			wm1Raw, _, _, err := e.queryWatermarkAndRows(ctx, history.EntryGRPC, tn, sqlText, "m34.wt2pend.base", "", opt.None[int]())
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
				Tag:     "m34.wt2pend.w",
				AfterWM: wm1Raw,
			})
			if err != nil {
				return nil, err
			}
			defer ws.close()
			if err := waitFaultStalled(e.ctl, testport.Clock, testport.WatchBeforeRegister); err != nil {
				return nil, err
			}
			if err := setFault(e.ctl, testport.Clock, testport.WatchApplyHold, true); err != nil {
				return nil, err
			}
			defer func() { _ = setFault(e.ctl, testport.Clock, testport.WatchApplyHold, false) }()

			writer := testworkers.Start(1, func(int) error {
				_, werr := e.execTx(ctx, tn, "", "INSERT INTO "+watchTenantTable+" (id, qty) VALUES (2, 77)")
				return werr
			})
			if err := waitFaultStalled(e.ctl, testport.Clock, testport.WatchApplyHold); err != nil {
				_ = setFault(e.ctl, testport.Clock, testport.WatchApplyHold, false)
				_ = setFault(e.ctl, testport.Clock, testport.WatchBeforeRegister, false)
				_ = writer.Wait()
				return nil, err
			}
			if err := setFault(e.ctl, testport.Clock, testport.WatchBeforeRegister, false); err != nil {
				_ = setFault(e.ctl, testport.Clock, testport.WatchApplyHold, false)
				_ = writer.Wait()
				return nil, err
			}
			first, ok := <-ws.watching
			if !ok {
				res := ws.wait()
				_ = setFault(e.ctl, testport.Clock, testport.WatchApplyHold, false)
				_ = writer.Wait()
				return nil, fmt.Errorf("watch ended without frame: %w", res.err)
			}
			if first.State == history.WatchFrameWatching {
				ws.cancel()
			}
			ws.wait()
			if err := setFault(e.ctl, testport.Clock, testport.WatchApplyHold, false); err != nil {
				return nil, err
			}
			if err := writer.Wait(); err != nil {
				return nil, err
			}
			return func(rawFrames []commitlog.FrameEntry, recs []history.WatchRecord, f *checkcore.Findings) error {
				return watchcheck.Check(watchcheck.Input{
					ShardMap:         e.sm,
					TenantLayout:     e.layout,
					RawFrames:        rawFrames,
					WatchRecords:     recs,
					UnappliedPending: true,
					Findings:         f,
				})
			}, nil
		})
	})
}

// 5. DefectWatchSwallowsHistoryTrimmed -> WT-3 (small 256B history budget).
func TestRunFaultsWatchSwallowsHistoryTrimmed(t *testing.T) {
	checkDefect(t, testport.DefectWatchSwallowsHistoryTrimmed, ofInvariant("WT-3"), func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		return runWatchScenario(ctx, root, s, watchScenarioCfg{defects: defects, historyBudget: 256}, func(ctx context.Context, e *watchEnv) (func([]commitlog.FrameEntry, []history.WatchRecord, *checkcore.Findings) error, error) {
			const tn = "wt3trim-t0"
			if err := setupBasicWatchSchema(ctx, e, tn); err != nil {
				return nil, err
			}
			sqlText := "SELECT id, qty FROM " + watchTenantTable + " ORDER BY id"
			wm1Raw, _, _, err := e.queryWatermarkAndRows(ctx, history.EntryGRPC, tn, sqlText, "m34.wt3.base", "", opt.None[int]())
			if err != nil {
				return nil, err
			}
			wm1Dec, err := history.DecodeWatchWatermark(wm1Raw)
			if err != nil {
				return nil, err
			}
			beforeTrim, err := sceneCountOf(e.ctl, testport.WatchHistoryTrimmed)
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
				Tag:     "m34.wt3.w",
				AfterWM: wm1Raw,
			})
			if err != nil {
				return nil, err
			}
			defer ws.close()
			if err := waitFaultStalled(e.ctl, testport.Clock, testport.WatchBeforeRegister); err != nil {
				return nil, err
			}
			beforeApply, err := sceneCountOf(e.ctl, testport.WatchShardApplied)
			if err != nil {
				return nil, err
			}
			if _, err := e.execTx(ctx, tn, "", "INSERT INTO "+watchTenantTable+" (id, qty) VALUES (2, 55)"); err != nil {
				return nil, err
			}
			pad := strings.Repeat("x", 64)
			var lastWM string
			for i := range 12 {
				resp, werr := e.execTx(ctx, tn, "", fmt.Sprintf("INSERT INTO %s (id, pad) VALUES (%d, '%s')", watchFillerTable, i+1, pad))
				if werr != nil {
					return nil, werr
				}
				lastWM = resp.GetWatermark()
			}
			lastDec, err := history.DecodeWatchWatermark(lastWM)
			if err != nil {
				return nil, fmt.Errorf("decode last filler watermark: %w", err)
			}
			if err := waitSceneAtLeast(e.ctl, testport.WatchShardApplied, beforeApply+13); err != nil {
				return nil, err
			}
			if err := setFault(e.ctl, testport.Clock, testport.WatchBeforeRegister, false); err != nil {
				return nil, err
			}
			first, ok := <-ws.watching
			if !ok {
				res := ws.wait()
				return nil, fmt.Errorf("watch ended without frame: %w", res.err)
			}
			if first.State == history.WatchFrameWatching {
				ws.cancel()
			}
			ws.wait()
			afterTrim, err := sceneCountOf(e.ctl, testport.WatchHistoryTrimmed)
			if err != nil {
				return nil, err
			}
			if afterTrim <= beforeTrim {
				return nil, errors.New("expected watch_history_trimmed scene to fire under 256B history budget")
			}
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
	})
}

// 6. DefectWatchSkipsPreSendAuthRecheck -> WT-4.
func TestRunFaultsWatchSkipsPreSendAuthRecheck(t *testing.T) {
	checkDefect(t, testport.DefectWatchSkipsPreSendAuthRecheck, ofInvariant("WT-4"), func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		return runWatchScenario(ctx, root, s, watchScenarioCfg{defects: defects, authSeed: opt.Some(uint64(2208))}, func(ctx context.Context, e *watchEnv) (func([]commitlog.FrameEntry, []history.WatchRecord, *checkcore.Findings) error, error) {
			const tn = "wt4auth-t0"
			if err := setupBasicWatchSchema(ctx, e, tn); err != nil {
				return nil, err
			}
			tok, tokHex, err := newWatchStaticToken()
			if err != nil {
				return nil, err
			}
			if err := e.execCatalog(ctx,
				"CREATE ROLE watcher_role",
				"GRANT ANY TENANT ON TENANT TYPE "+watchTenantType+" TO watcher_role",
				"GRANT SELECT ON TABLE public."+watchTenantTable+" TO watcher_role",
				"CREATE TOKEN watcher_tok SET role = 'watcher_role', sha256 = '"+tokHex+"'",
			); err != nil {
				return nil, err
			}
			watcherClient, err := newServerClient(e.proc.addr, history.EntryGRPC, authIdentity{
				token:     opt.Some(tok),
				tokenName: opt.Some("watcher_tok"),
				roleNames: []string{"watcher_role"},
			})
			if err != nil {
				return nil, err
			}
			defer watcherClient.close()

			sqlText := "SELECT id, qty FROM " + watchTenantTable + " ORDER BY id"
			ws, err := e.openWatchStream(ctx, watchOpenReq{
				Client: watcherClient,
				Proto:  history.WatchProtocolGRPC,
				Tenant: tn,
				SQL:    sqlText,
				Tag:    "m34.wt4.w",
			})
			if err != nil {
				return nil, err
			}
			defer ws.close()
			if fr, ok := <-ws.watching; !ok || fr.State != history.WatchFrameWatching {
				res := ws.wait()
				return nil, fmt.Errorf("expected initial WATCHING frame, got ok=%t fr=%+v err=%w", ok, fr, res.err)
			}
			revokeAt := clock.Real{}.WallNow().Time()
			if err := e.execCatalog(ctx, "REVOKE SELECT ON TABLE public."+watchTenantTable+" FROM watcher_role"); err != nil {
				return nil, err
			}
			revokeCompletedAt := clock.Real{}.WallNow().Time()
			revokeWM, _, _, err := e.queryWatermarkAndRows(ctx, history.EntryGRPC, tn, "SELECT id FROM "+watchTenantTable+" ORDER BY id LIMIT 1", "", "", opt.None[int]())
			if err != nil {
				return nil, err
			}
			revokeDec, err := history.DecodeWatchWatermark(revokeWM)
			if err != nil {
				return nil, fmt.Errorf("decode post-revoke watermark: %w", err)
			}
			if _, err := e.execTx(ctx, tn, "", "INSERT INTO "+watchTenantTable+" (id, qty) VALUES (2, 88)"); err != nil {
				return nil, err
			}
			_, finished := waitWatchResult(ws, watchWaitLimit)
			if !finished {
				ws.cancel()
				_ = ws.wait()
				return nil, errors.New("watch did not terminate after REVOKE")
			}
			postAt := clock.Real{}.WallNow().Time()
			return func(rawFrames []commitlog.FrameEntry, recs []history.WatchRecord, f *checkcore.Findings) error {
				return watchcheck.Check(watchcheck.Input{
					ShardMap:     e.sm,
					TenantLayout: e.layout,
					RawFrames:    rawFrames,
					WatchRecords: recs,
					AuthEvents: []watchcheck.AuthEvent{{
						WatchID:                 ws.id,
						At:                      opt.Some(revokeAt),
						CompletedAt:             opt.Some(revokeCompletedAt),
						CommittedCatalogVersion: opt.Some(revokeDec.CatalogVersion),
						PostEventAt:             opt.Some(postAt),
						Reason:                  "permission_denied",
					}},
					Findings: f,
				})
			}, nil
		})
	})
}

// 7. DefectWatchIgnoresFenceApply -> TN-4 (verified exclusively by fencecheck.CheckWatches).
func TestRunFaultsWatchIgnoresFenceApply(t *testing.T) {
	checkDefect(t, testport.DefectWatchIgnoresFenceApply, ofInvariant("TN-4"), func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		return runWatchScenario(ctx, root, s, watchScenarioCfg{defects: defects}, func(ctx context.Context, e *watchEnv) (func([]commitlog.FrameEntry, []history.WatchRecord, *checkcore.Findings) error, error) {
			const tn = "tn4fence-t0"
			if err := setupBasicWatchSchema(ctx, e, tn); err != nil {
				return nil, err
			}
			sqlText := "SELECT id, qty FROM " + watchTenantTable + " ORDER BY id"
			ws, err := e.openWatchStream(ctx, watchOpenReq{
				Client: e.grpcClient,
				Proto:  history.WatchProtocolGRPC,
				Tenant: tn,
				SQL:    sqlText,
				Tag:    "m34.tn4.w",
			})
			if err != nil {
				return nil, err
			}
			defer ws.close()
			if fr, ok := <-ws.watching; !ok || fr.State != history.WatchFrameWatching {
				res := ws.wait()
				return nil, fmt.Errorf("expected initial WATCHING frame, got ok=%t fr=%+v err=%w", ok, fr, res.err)
			}
			fenceTok, err := generateWatchFenceToken()
			if err != nil {
				return nil, err
			}
			beforeApply, err := sceneCountOf(e.ctl, testport.WatchShardApplied)
			if err != nil {
				return nil, err
			}
			fenceInvoked := e.rec.nextMark()
			fenceResp, err := e.execTx(ctx, tn, fenceTok, "FENCE TENANT FORCE")
			if err != nil {
				return nil, err
			}
			fenceEnded := e.rec.nextMark()
			fenceDec, err := history.DecodeWatchWatermark(fenceResp.GetWatermark())
			if err != nil {
				return nil, fmt.Errorf("decode fence watermark: %w", err)
			}
			if err := waitSceneAtLeast(e.ctl, testport.WatchShardApplied, beforeApply+1); err != nil {
				return nil, err
			}
			// Drain cleanly on the clean server before the post-fence INSERT so
			// TENANT_FENCED completes strictly before postFenceMark by happens-before.
			res, finished := waitWatchResult(ws, 150*time.Millisecond)
			if _, err := e.execTx(ctx, tn, fenceTok, "INSERT INTO "+watchTenantTable+" (id, qty) VALUES (2, 123)"); err != nil {
				return nil, err
			}
			if !finished {
				res, finished = waitWatchResult(ws, watchWaitLimit)
				if !finished {
					ws.cancel()
					res = ws.wait()
				}
			}
			postFenceMark := e.rec.nextMark()
			active := []fencecheck.ActiveWatch{activeWatchFromCallResult(ws.id, tn, res, finished, postFenceMark)}
			parsedFence, perr := syntax.Parse("FENCE TENANT FORCE")
			if perr != nil {
				return nil, perr
			}
			return func(rawFrames []commitlog.FrameEntry, recs []history.WatchRecord, f *checkcore.Findings) error {
				fc, h, berr := buildWatchFenceCheck(e.layout, rawFrames, fenceDec.LSN, tn, fenceTok, e.auth.tokenName, fenceInvoked, fenceEnded, "FENCE TENANT FORCE", parsedFence.Statement, f)
				if berr != nil {
					return berr
				}
				fc.CheckWatches(h, f, active)
				return nil
			}, nil
		})
	})
}

// 8. DefectWatchPinsPhase1Snapshot -> WT-5.
func TestRunFaultsWatchPinsPhase1Snapshot(t *testing.T) {
	checkDefect(t, testport.DefectWatchPinsPhase1Snapshot, ofInvariant("WT-5"), func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		return runWatchScenario(ctx, root, s, watchScenarioCfg{defects: defects}, func(ctx context.Context, e *watchEnv) (func([]commitlog.FrameEntry, []history.WatchRecord, *checkcore.Findings) error, error) {
			const tn = "wt5pin-t0"
			if err := setupBasicWatchSchema(ctx, e, tn); err != nil {
				return nil, err
			}
			sqlText := "SELECT id, qty FROM " + watchTenantTable + " ORDER BY id"
			ws, err := e.openWatchStream(ctx, watchOpenReq{
				Client: e.grpcClient,
				Proto:  history.WatchProtocolGRPC,
				Tenant: tn,
				SQL:    sqlText,
				Tag:    "m34.wt5.w",
			})
			if err != nil {
				return nil, err
			}
			defer ws.close()
			if fr, ok := <-ws.watching; !ok || fr.State != history.WatchFrameWatching {
				res := ws.wait()
				return nil, fmt.Errorf("expected initial WATCHING frame, got ok=%t fr=%+v err=%w", ok, fr, res.err)
			}
			if _, err := e.ctl.do(controlRequest{Op: "clock", Name: testport.OsClock, Advance: (60 * time.Second).String()}); err != nil {
				return nil, err
			}
			if _, err := e.execTx(ctx, tn, "", "INSERT INTO "+watchFillerTable+" (id, pad) VALUES (1, 'ok')"); err != nil {
				return nil, err
			}
			oldestAge, err := scrapeOldestSnapshotAge(ctx, e.proc.addr, e.auth)
			if err != nil {
				return nil, err
			}
			ws.cancel()
			ws.wait()
			return func(rawFrames []commitlog.FrameEntry, recs []history.WatchRecord, f *checkcore.Findings) error {
				return watchcheck.Check(watchcheck.Input{
					ShardMap:     e.sm,
					TenantLayout: e.layout,
					RawFrames:    rawFrames,
					WatchRecords: recs,
					SnapshotEvidence: []watchcheck.SnapshotObservation{{
						WatchID:                    ws.id,
						OLTPCommittedAfterWatching: true,
						ObservedOldestAge:          oldestAge,
						MaxAllowedIdleAge:          5 * time.Second,
					}},
					Findings: f,
				})
			}, nil
		})
	})
}

func TestRunFaultsWatchKillIgnoresFenceApply(t *testing.T) {
	checkDefect(t, testport.DefectWatchIgnoresFenceApply, ofInvariant("TN-4"), watchKillFaultRun)
}

func TestWatchCrashPointsCatchCommitWithoutFsync(t *testing.T) {
	NeedProcesses(t)
	run := commitWithoutFsyncServerCrashRun
	sc, stopped, err := recordServerScenarioWith(Context(t), t.TempDir(), run.seed, run.smallThresholds, run.defects)
	if err != nil || len(stopped) > 0 {
		t.Fatalf("record the scenario: stopped=%v err=%v", stopped, err)
	}
	if sc.watch == nil || len(sc.watch.anchors) == 0 {
		t.Fatalf("expected watch crash anchors in server scenario, got %+v", sc.watch)
	}
	var anchorMark int
	for _, a := range sc.watch.anchors {
		if a.mark > anchorMark {
			anchorMark = a.mark
		}
	}
	lose := crashFate{name: "lose what is not durable", crash: func() vfs.Crash { return vfs.LoseUnsynced }}
	crasher := sc.disk.NewCrasher()
	sawWT1 := false
	for b := anchorMark; b <= len(sc.disk.Ops()); b++ {
		vs, _, cerr := checkServerCrash(Context(t), sc, crasher, b, lose)
		if cerr != nil {
			t.Fatalf("check crash at boundary %d: %v", b, cerr)
		}
		for _, v := range vs {
			if v.Invariant == "WT-1" {
				sawWT1 = true
			}
		}
		if sawWT1 {
			break
		}
	}
	if !sawWT1 {
		t.Fatalf("commit_without_fsync did not trigger WT-1 on Watch crash anchors (anchorMark=%d, totalOps=%d)", anchorMark, len(sc.disk.Ops()))
	}
}

func TestWatchCrashAnchorRowMatchesDecodeError(t *testing.T) {
	def := catalog.NewTable(94)
	def.Shared = true
	pk, err := def.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddColumn("qty", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := def.SetPrimaryKey("pk", []catalog.ColumnID{pk}); err != nil {
		t.Fatal(err)
	}
	desc, err := catalog.EncodeDescriptor(def)
	if err != nil {
		t.Fatal(err)
	}
	target, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindTable, ID: def.ID})
	if err != nil {
		t.Fatal(err)
	}
	rk, err := codec.Table{Def: def}.RowKey([]types.Value{types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	live := map[ids.ShardID]history.Model{
		shardmap.GlobalID: {Tables: map[string]string{
			string(catalog.NameKey(catalog.PublicID, "w_anchor")): string(target),
			string(catalog.DescriptorKey(def.ID)):                 string(desc),
			string(rk):                                            "\xff\xff\xff",
		}},
	}
	_, err = watchCrashAnchorRowMatches(live, watchCrashAnchor{
		shardID: shardmap.GlobalID,
		table:   "w_anchor",
		wantID:  1,
		wantQty: opt.Some(int64(7)),
	})
	if err == nil || !strings.Contains(err.Error(), "decode watch anchor row") {
		t.Fatalf("watchCrashAnchorRowMatches err = %v, want decode watch anchor row error", err)
	}
}
