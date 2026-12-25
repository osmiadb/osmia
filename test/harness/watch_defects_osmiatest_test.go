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
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/watchcheck"
	"github.com/osmiadb/osmia/test/harness/history"
)

func setupBasicWatchSchema(ctx context.Context, e *watchEnv, tn string) error {
	if err := e.execCatalog(ctx,
		"CREATE TENANT TYPE "+watchTenantType+" AS STRING",
		"CREATE TABLE "+watchSharedTable+" (id INT64, lim INT64, PRIMARY KEY (id)) SHARED",
		"CREATE TABLE "+watchTenantTable+" (tn "+watchTenantType+", id INT64, qty INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
		"CREATE TABLE "+watchFillerTable+" (tn "+watchTenantType+", id INT64, pad STRING, PRIMARY KEY (id)) TENANT KEY (tn)",
	); err != nil {
		return err
	}
	if _, err := e.execTx(ctx, tn, "", "INSERT INTO "+watchTenantTable+" (id, qty) VALUES (1, 10)"); err != nil {
		return err
	}
	return nil
}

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
			wm2Raw, wm2Dec, err := encodeDerivedWatermark(wm1Raw, wm1Dec.LSN+1)
			if err != nil {
				return nil, err
			}
			var (
				readerDone atomic.Bool
				gotRows    [][]history.Value
				readID     int
				readErr    error
			)
			reader := testworkers.Start(1, func(int) error {
				defer readerDone.Store(true)
				_, gotRows, readID, readErr = e.queryWatermarkAndRows(ctx, history.EntryGRPC, tn, sqlText, "m34.wt1.reader", wm2Raw, opt.None[int]())
				return readErr
			})
			// Wait until reader is active (or already finished on the defective build).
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
			obsLSN := wm1Dec.LSN
			if hasRowID(gotRows, 2) {
				obsLSN = wm2Dec.LSN
			}
			cs := []watchcheck.CausalReadState{{
				ReadID:         readID,
				ShardID:        e.sm.ShardForTenant(1, tn),
				ObservedLSN:    obsLSN,
				ObservedRefLSN: wm2Dec.RefLSN,
				ObservedCatVer: wm2Dec.CatalogVersion,
				ObservedEpoch:  wm2Dec.ShardMapEpoch,
			}}
			return func(rawFrames []commitlog.FrameEntry, recs []history.WatchRecord, f *checkcore.Findings) error {
				return watchcheck.Check(watchcheck.Input{
					ShardMap:     e.sm,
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

			_, wCh, dCh, cancel := openWatchAndAwaitWatching(ctx, e, e.grpcClient, history.WatchProtocolGRPC, 0, tn, "", "", sqlText, "m34.wt2gap.w", wm1Raw)
			defer cancel()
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
			if err := waitSceneIncrease(e.ctl, testport.WatchShardApplied, beforeApply); err != nil {
				return nil, err
			}
			if _, err := sceneCountOf(e.ctl, testport.WatchRefApplied); err != nil {
				return nil, err
			}
			if err := setFault(e.ctl, testport.Clock, testport.WatchBeforeRegister, false); err != nil {
				return nil, err
			}
			first, ok := <-wCh
			if !ok {
				res := <-dCh
				return nil, fmt.Errorf("watch ended without frame: %w", res.err)
			}
			if first.State == history.WatchFrameWatching {
				cancel()
			} else if len(defects) == 0 {
				afterGap, _ := sceneCountOf(e.ctl, testport.WatchGapTriggered)
				if afterGap <= beforeGap {
					return nil, errors.New("expected watch_gap_triggered scene on clean gap check")
				}
			}
			<-dCh
			return func(rawFrames []commitlog.FrameEntry, recs []history.WatchRecord, f *checkcore.Findings) error {
				return watchcheck.Check(watchcheck.Input{
					ShardMap:     e.sm,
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
			// Drop and recreate w_items with the same name and zero rows.
			if err := e.execCatalog(ctx,
				"DROP TABLE "+watchTenantTable,
				"CREATE TABLE "+watchTenantTable+" (tn "+watchTenantType+", id INT64, qty INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
			); err != nil {
				return nil, err
			}
			_, wCh, dCh, cancel := openWatchAndAwaitWatching(ctx, e, e.grpcClient, history.WatchProtocolGRPC, 0, tn, "", "", sqlText, "m34.wt2cat.w", wm0Raw)
			defer cancel()
			first, ok := <-wCh
			if !ok {
				res := <-dCh
				return nil, fmt.Errorf("watch ended without frame: %w", res.err)
			}
			if first.State == history.WatchFrameWatching {
				cancel()
			}
			<-dCh
			return func(rawFrames []commitlog.FrameEntry, recs []history.WatchRecord, f *checkcore.Findings) error {
				return watchcheck.Check(watchcheck.Input{
					ShardMap:     e.sm,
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

			_, wCh, dCh, cancel := openWatchAndAwaitWatching(ctx, e, e.grpcClient, history.WatchProtocolGRPC, 0, tn, "", "", sqlText, "m34.wt2pend.w", wm1Raw)
			defer cancel()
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
			first, ok := <-wCh
			if !ok {
				res := <-dCh
				_ = setFault(e.ctl, testport.Clock, testport.WatchApplyHold, false)
				_ = writer.Wait()
				return nil, fmt.Errorf("watch ended without frame: %w", res.err)
			}
			if first.State == history.WatchFrameWatching {
				cancel()
			}
			<-dCh
			if err := setFault(e.ctl, testport.Clock, testport.WatchApplyHold, false); err != nil {
				return nil, err
			}
			if err := writer.Wait(); err != nil {
				return nil, err
			}
			return func(rawFrames []commitlog.FrameEntry, recs []history.WatchRecord, f *checkcore.Findings) error {
				return watchcheck.Check(watchcheck.Input{
					ShardMap:         e.sm,
					RawFrames:        rawFrames,
					WatchRecords:     recs,
					UnappliedPending: true,
					Findings:         f,
				})
			}, nil
		})
	})
}

// 5. DefectWatchSwallowsHistoryTrimmed -> WT-3 (small 256B history budget, not 128 MiB).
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

			_, wCh, dCh, cancel := openWatchAndAwaitWatching(ctx, e, e.grpcClient, history.WatchProtocolGRPC, 0, tn, "", "", sqlText, "m34.wt3.w", wm1Raw)
			defer cancel()
			if err := waitFaultStalled(e.ctl, testport.Clock, testport.WatchBeforeRegister); err != nil {
				return nil, err
			}
			// Mutate watched table then write enough filler rows to evict L2 from the 256B history.
			if _, err := e.execTx(ctx, tn, "", "INSERT INTO "+watchTenantTable+" (id, qty) VALUES (2, 55)"); err != nil {
				return nil, err
			}
			pad := strings.Repeat("x", 64)
			for i := range 12 {
				if _, err := e.execTx(ctx, tn, "", fmt.Sprintf("INSERT INTO %s (id, pad) VALUES (%d, '%s')", watchFillerTable, i+1, pad)); err != nil {
					return nil, err
				}
			}
			if err := setFault(e.ctl, testport.Clock, testport.WatchBeforeRegister, false); err != nil {
				return nil, err
			}
			first, ok := <-wCh
			if !ok {
				res := <-dCh
				return nil, fmt.Errorf("watch ended without frame: %w", res.err)
			}
			if first.State == history.WatchFrameWatching {
				cancel()
			}
			<-dCh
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
					RawFrames:    rawFrames,
					WatchRecords: recs,
					HistoryTrims: []watchcheck.HistoryTrimWindow{{
						ShardID: shardID,
						FromLSN: wm1Dec.LSN,
						ToLSN:   wm1Dec.LSN + 13,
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
			tok, tokHex, err := newTestStaticToken()
			if err != nil {
				return nil, err
			}
			if err := e.execCatalog(ctx,
				"CREATE ROLE watcher_role",
				"GRANT ANY TENANT ON TENANT TYPE "+watchTenantType+" TO watcher_role",
				"GRANT SELECT ON TABLE public."+watchTenantTable+" TO watcher_role",
				"CREATE TOKEN watcher_tok WITH (role = 'watcher_role', sha256 = '"+tokHex+"')",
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
			wid, wCh, dCh, cancel := openWatchAndAwaitWatching(ctx, e, watcherClient, history.WatchProtocolGRPC, 0, tn, "", "", sqlText, "m34.wt4.w", "")
			defer cancel()
			if fr, ok := <-wCh; !ok || fr.State != history.WatchFrameWatching {
				res := <-dCh
				return nil, fmt.Errorf("expected initial WATCHING frame, got ok=%t fr=%+v err=%w", ok, fr, res.err)
			}
			revokeAt := clock.Real{}.Now()
			if err := e.execCatalog(ctx, "REVOKE SELECT ON TABLE public."+watchTenantTable+" FROM watcher_role"); err != nil {
				return nil, err
			}
			// On the clean server REVOKE terminates the Watch with PERMISSION_DENIED;
			// on the defective server the row write triggers CHANGED after REVOKE.
			if _, err := e.execTx(ctx, tn, "", "INSERT INTO "+watchTenantTable+" (id, qty) VALUES (2, 88)"); err != nil {
				return nil, err
			}
			res := <-dCh
			_ = res
			return func(rawFrames []commitlog.FrameEntry, recs []history.WatchRecord, f *checkcore.Findings) error {
				return watchcheck.Check(watchcheck.Input{
					ShardMap:     e.sm,
					RawFrames:    rawFrames,
					WatchRecords: recs,
					AuthEvents:   []watchcheck.AuthEvent{{WatchID: wid, At: revokeAt, Reason: "permission_denied"}},
					Findings:     f,
				})
			}, nil
		})
	})
}

// 7. DefectWatchIgnoresFenceApply -> TN-4.
func TestRunFaultsWatchIgnoresFenceApply(t *testing.T) {
	checkDefect(t, testport.DefectWatchIgnoresFenceApply, ofInvariant("TN-4"), func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		return runWatchScenario(ctx, root, s, watchScenarioCfg{defects: defects}, func(ctx context.Context, e *watchEnv) (func([]commitlog.FrameEntry, []history.WatchRecord, *checkcore.Findings) error, error) {
			const tn = "tn4fence-t0"
			if err := setupBasicWatchSchema(ctx, e, tn); err != nil {
				return nil, err
			}
			sqlText := "SELECT id, qty FROM " + watchTenantTable + " ORDER BY id"
			_, wCh, dCh, cancel := openWatchAndAwaitWatching(ctx, e, e.grpcClient, history.WatchProtocolGRPC, 0, tn, "", "", sqlText, "m34.tn4.w", "")
			defer cancel()
			if fr, ok := <-wCh; !ok || fr.State != history.WatchFrameWatching {
				res := <-dCh
				return nil, fmt.Errorf("expected initial WATCHING frame, got ok=%t fr=%+v err=%w", ok, fr, res.err)
			}
			fenceTok, fenceRef, err := mustFenceToken(tn)
			if err != nil {
				return nil, err
			}
			fenceAt := clock.Real{}.Now()
			if _, err := e.execTx(ctx, tn, fenceTok, "FENCE TENANT FORCE"); err != nil {
				return nil, err
			}
			if _, err := e.execTx(ctx, tn, fenceTok, "INSERT INTO "+watchTenantTable+" (id, qty) VALUES (2, 123)"); err != nil {
				return nil, err
			}
			postAt := clock.Real{}.Now()
			res := <-dCh
			_ = res
			return func(rawFrames []commitlog.FrameEntry, recs []history.WatchRecord, f *checkcore.Findings) error {
				return watchcheck.Check(watchcheck.Input{
					ShardMap:     e.sm,
					RawFrames:    rawFrames,
					WatchRecords: recs,
					FenceEvents: []watchcheck.FenceEvent{{
						Tenant:        history.TenantRef{Type: "public." + watchTenantType, ID: tn},
						ShardID:       e.sm.ShardForTenant(ids.TenantTypeID(1), tn),
						FenceTokenRef: opt.Some(fenceRef),
						At:            fenceAt,
						PostFenceAt:   opt.Some(postAt),
					}},
					Findings: f,
				})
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
			wid, wCh, dCh, cancel := openWatchAndAwaitWatching(ctx, e, e.grpcClient, history.WatchProtocolGRPC, 0, tn, "", "", sqlText, "m34.wt5.w", "")
			defer cancel()
			if fr, ok := <-wCh; !ok || fr.State != history.WatchFrameWatching {
				res := <-dCh
				return nil, fmt.Errorf("expected initial WATCHING frame, got ok=%t fr=%+v err=%w", ok, fr, res.err)
			}
			if _, err := e.ctl.do(controlRequest{Op: "clock", Name: testport.OsClock, Advance: (60 * time.Second).String()}); err != nil {
				return nil, err
			}
			// Execute an unrelated OLTP write to advance leader time and prove OLTP progress.
			if _, err := e.execTx(ctx, tn, "", "INSERT INTO "+watchFillerTable+" (id, pad) VALUES (1, 'ok')"); err != nil {
				return nil, err
			}
			oldestAge, err := scrapeOldestSnapshotAge(ctx, e.proc.addr, e.auth)
			if err != nil {
				return nil, err
			}
			cancel()
			<-dCh
			return func(rawFrames []commitlog.FrameEntry, recs []history.WatchRecord, f *checkcore.Findings) error {
				return watchcheck.Check(watchcheck.Input{
					ShardMap:     e.sm,
					RawFrames:    rawFrames,
					WatchRecords: recs,
					SnapshotEvidence: []watchcheck.SnapshotObservation{{
						WatchID:                    wid,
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
