package harness

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/fencecheck"
	"github.com/osmiadb/osmia/test/harness/check/watchcheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func runWatchConcurrentLoop(ctx context.Context, root string, s Seed) (*Result, int, error) {
	return runWatchScenario(ctx, root, s, watchScenarioCfg{}, func(ctx context.Context, e *watchEnv) (func([]commitlog.FrameEntry, []history.WatchRecord, *checkcore.Findings) error, error) {
		if err := e.execCatalog(ctx,
			"CREATE TENANT TYPE "+watchTenantType+" AS STRING",
			"CREATE TABLE "+watchSharedTable+" (id INT64, lim INT64, PRIMARY KEY (id)) SHARED",
			"CREATE TABLE "+watchGlobalTable+" (id INT64, val INT64, PRIMARY KEY (id))",
			"CREATE TABLE "+watchTierTable+" (tn "+watchTenantType+", id INT64, name STRING, PRIMARY KEY (id)) TENANT KEY (tn)",
			"CREATE TABLE "+watchCustomerTable+" (tn "+watchTenantType+", id INT64, tier_id INT64, PRIMARY KEY (id), LINK tier (tier_id) TO "+watchTierTable+") TENANT KEY (tn)",
			"CREATE TABLE "+watchOrderTable+" (tn "+watchTenantType+", id INT64, customer_id INT64, PRIMARY KEY (id), LINK customer (customer_id) TO "+watchCustomerTable+") TENANT KEY (tn)",
			"CREATE TABLE "+watchTenantTable+" (tn "+watchTenantType+", id INT64, qty INT64, plan_id INT64, tags Array(STRING), PRIMARY KEY (id), LINK plan (plan_id) TO "+watchSharedTable+") TENANT KEY (tn)",
			"CREATE TABLE "+watchDropTable+" (tn "+watchTenantType+", id INT64, qty INT64, plan_id INT64, tags Array(STRING), PRIMARY KEY (id), LINK plan (plan_id) TO "+watchSharedTable+") TENANT KEY (tn)",
			"CREATE STREAM "+watchStreamName+" (tn "+watchTenantType+", type STRING, payload BYTES) TENANT KEY (tn)",
			"CREATE CONSUMER "+watchConsumerName+" ON "+watchStreamName,
		); err != nil {
			return nil, err
		}
		const (
			tn      = "watch-loop-t0"
			tnFence = "watch-loop-tf"
		)
		if _, err := e.execTx(ctx, "", "",
			"INSERT INTO "+watchSharedTable+" (id, lim) VALUES (1, 10)",
			"INSERT INTO "+watchGlobalTable+" (id, val) VALUES (1, 5)",
		); err != nil {
			return nil, err
		}
		for _, t := range []string{tn, tnFence} {
			if _, err := e.execTx(ctx, t, "",
				"INSERT INTO "+watchTierTable+" (id, name) VALUES (1, 'gold')",
				"INSERT INTO "+watchCustomerTable+" (id, tier_id) VALUES (1, 1)",
				"INSERT INTO "+watchOrderTable+" (id, customer_id) VALUES (1, 1)",
				"INSERT INTO "+watchTenantTable+" (id, qty, plan_id, tags) VALUES (1, 1, 1, ARRAY['a', 'b'])",
				"INSERT INTO "+watchDropTable+" (id, qty, plan_id, tags) VALUES (1, 1, 1, ARRAY['x'])",
			); err != nil {
				return nil, err
			}
		}

		specs := workload.NewWatchLoad(workload.WatchLoadConfig{
			Seed:          uint64(s),
			TenantType:    watchTenantType,
			Tenants:       []string{tn},
			TenantTable:   watchTenantTable,
			GlobalTable:   watchGlobalTable,
			SharedTable:   watchSharedTable,
			LinkRootTable: watchOrderTable,
			Stream:        watchStreamName,
			Consumer:      watchConsumerName,
		})
		specByKind := make(map[workload.WatchSpecKind]workload.WatchQuerySpec, len(specs))
		for _, sp := range specs {
			specByKind[sp.Kind] = sp
		}

		var (
			mu           sync.Mutex
			causalStates []watchcheck.CausalReadState
			killEvents   []watchcheck.KillEvent
			activeFences []fencecheck.ActiveWatch
		)

		// 1. Concurrent gRPC + HTTP/JSON Query <-> Watch(after_watermark) loops
		// using real captured followWM and followRows (A1, B3, C3).
		tenantSpec := specByKind[workload.WatchSpecTenantTable]
		protos := []history.WatchProtocol{history.WatchProtocolGRPC, history.WatchProtocolHTTPJSON}
		workers := testworkers.Start(len(protos), func(idx int) error {
			proto := protos[idx]
			cl := e.clientFor(proto)
			wm0, _, _, err := e.queryWatermarkAndRowsOpts(ctx, watchReadOpts{
				Client: cl,
				Proto:  proto,
				Worker: idx,
				Tenant: tn,
				SQL:    tenantSpec.SQL,
				Params: tenantSpec.Params,
				Tag:    fmt.Sprintf("m34.loop.init.%d", idx),
			})
			if err != nil {
				return err
			}
			ws, err := e.openWatchStream(ctx, watchOpenReq{
				Client:  cl,
				Proto:   proto,
				Worker:  idx,
				Tenant:  tn,
				SQL:     tenantSpec.SQL,
				Params:  tenantSpec.Params,
				Tag:     fmt.Sprintf("m34.loop.watch.%d", idx),
				AfterWM: wm0,
			})
			if err != nil {
				return err
			}
			defer ws.close()
			if _, err := e.execTx(ctx, tn, "", fmt.Sprintf("INSERT INTO %s (id, qty, plan_id, tags) VALUES (%d, %d, 1, ARRAY['c'])", watchTenantTable, 10+idx, 100+idx)); err != nil {
				return err
			}
			wo, ok := waitWatchResult(ws, watchWaitLimit)
			if !ok {
				// Trigger one more matching write before cancelling so a dropped
				// gap commit leaves an observable WATCHING frame for WT-2.
				_, _ = e.execTx(ctx, tn, "", fmt.Sprintf("INSERT INTO %s (id, qty, plan_id, tags) VALUES (%d, %d, 1, ARRAY['d'])", watchTenantTable, 20+idx, 200+idx))
				ws.cancel()
				wo = ws.wait()
				return fmt.Errorf("proto %s watch timed out waiting for CHANGED (err=%w)", proto, wo.err)
			}
			if wo.err != nil {
				return wo.err
			}
			if len(wo.frames) == 0 {
				return fmt.Errorf("proto %s watch returned no frames", proto)
			}
			last := wo.frames[len(wo.frames)-1]
			if last.State != history.WatchFrameChanged {
				return fmt.Errorf("proto %s watch last frame = %s, want CHANGED", proto, last.State)
			}
			rawWM, hasRaw := last.WatermarkRaw.Get()
			if !hasRaw || rawWM == "" {
				return fmt.Errorf("proto %s CHANGED frame missing watermark", proto)
			}
			followWM, followRows, rid, qerr := e.queryWatermarkAndRowsOpts(ctx, watchReadOpts{
				Client:        cl,
				Proto:         proto,
				Worker:        idx,
				Tenant:        tn,
				SQL:           tenantSpec.SQL,
				Params:        tenantSpec.Params,
				Tag:           fmt.Sprintf("m34.loop.followup.%d", idx),
				MinWM:         rawWM,
				SourceWatchID: opt.Some(wo.watchID),
			})
			if qerr != nil {
				return qerr
			}
			if followWM == "" {
				return fmt.Errorf("proto %s follow-up query returned empty watermark", proto)
			}
			followDec, derr := history.DecodeWatchWatermark(followWM)
			if derr != nil {
				return fmt.Errorf("proto %s follow-up query watermark decode: %w", proto, derr)
			}
			mu.Lock()
			causalStates = append(causalStates, watchcheck.CausalReadState{
				ReadID:         rid,
				ShardID:        e.sm.ShardForTenant(followDec.TenantTypeID, tn),
				ObservedLSN:    followDec.LSN,
				ObservedRefLSN: followDec.RefLSN,
				ObservedCatVer: followDec.CatalogVersion,
				ObservedEpoch:  followDec.ShardMapEpoch,
				ObservedRows:   opt.Some(followRows),
			})
			mu.Unlock()
			return nil
		})
		if err := workers.Wait(); err != nil {
			return nil, err
		}

		// 2. Execute generated workload.NewWatchLoad specs (A3, B4).
		runAndTrigger := func(sp workload.WatchQuerySpec, txTenant string, mutate func() error) error {
			reqTenant, _ := sp.Tenant.Get()
			ws, err := e.openWatchStream(ctx, watchOpenReq{
				Client:    e.clientFor(sp.Protocol),
				Proto:     sp.Protocol,
				Tenant:    reqTenant,
				SQL:       sp.SQL,
				Params:    sp.Params,
				Tag:       sp.Tag,
				PageSize:  sp.PageSize,
				PageToken: sp.PageToken,
			})
			if err != nil {
				return err
			}
			defer ws.close()
			fr, ok := <-ws.watching
			if !ok || fr.State != history.WatchFrameWatching {
				res := ws.wait()
				return fmt.Errorf("spec %s expected WATCHING, got ok=%t fr=%+v err=%w", sp.Tag, ok, fr, res.err)
			}
			if mutate == nil {
				ws.cancel()
				_ = ws.wait()
				return nil
			}
			if err := mutate(); err != nil {
				return err
			}
			res, finished := waitWatchResult(ws, watchWaitLimit)
			if !finished {
				ws.cancel()
				_ = ws.wait()
				return fmt.Errorf("spec %s timed out waiting for CHANGED", sp.Tag)
			}
			if res.err != nil {
				return fmt.Errorf("spec %s failed: %w", sp.Tag, res.err)
			}
			if len(res.frames) == 0 || res.frames[len(res.frames)-1].State != history.WatchFrameChanged {
				return fmt.Errorf("spec %s did not emit CHANGED (frames=%+v)", sp.Tag, res.frames)
			}
			_ = txTenant
			return nil
		}

		if err := runAndTrigger(specByKind[workload.WatchSpecGlobalTable], "", func() error {
			_, err := e.execTx(ctx, "", "", "INSERT INTO "+watchGlobalTable+" (id, val) VALUES (2, 50)")
			return err
		}); err != nil {
			return nil, err
		}
		if err := runAndTrigger(specByKind[workload.WatchSpecMultiHopLink], tn, func() error {
			_, err := e.execTx(ctx, tn, "", "UPDATE "+watchTierTable+" SET name = 'platinum' WHERE id = 1")
			return err
		}); err != nil {
			return nil, err
		}
		if err := runAndTrigger(specByKind[workload.WatchSpecSharedJoin], tn, func() error {
			_, err := e.execTx(ctx, "", "", "UPDATE "+watchSharedTable+" SET lim = 99 WHERE id = 1")
			return err
		}); err != nil {
			return nil, err
		}
		if err := runAndTrigger(specByKind[workload.WatchSpecSubquery], tn, func() error {
			_, err := e.execTx(ctx, tn, "", "UPDATE "+watchTenantTable+" SET qty = 77 WHERE id = 1")
			return err
		}); err != nil {
			return nil, err
		}
		if err := runAndTrigger(specByKind[workload.WatchSpecLimitPage], tn, func() error {
			_, err := e.execTx(ctx, tn, "", "UPDATE "+watchTenantTable+" SET qty = 33 WHERE id = 1")
			return err
		}); err != nil {
			return nil, err
		}
		if err := runAndTrigger(specByKind[workload.WatchSpecOrderBySwitch], tn, func() error {
			_, err := e.execTx(ctx, tn, "", "UPDATE "+watchTenantTable+" SET qty = 88 WHERE id = 1")
			return err
		}); err != nil {
			return nil, err
		}
		if err := runAndTrigger(specByKind[workload.WatchSpecStream], tn, func() error {
			_, err := e.execTx(ctx, tn, "", "EMIT INTO "+watchStreamName+" (type, payload) VALUES ('ev', X'01')")
			return err
		}); err != nil {
			return nil, err
		}
		if err := runAndTrigger(specByKind[workload.WatchSpecScheduledEvents], tn, func() error {
			_, err := e.execTx(ctx, tn, "", "EMIT INTO "+watchStreamName+" (type, payload) VALUES ('sched', X'02') VISIBLE AFTER INTERVAL '1 hour'")
			return err
		}); err != nil {
			return nil, err
		}
		if err := runAndTrigger(specByKind[workload.WatchSpecDeadLetters], tn, nil); err != nil {
			return nil, err
		}
		if err := runAndTrigger(specByKind[workload.WatchSpecBaseUnnest], tn, func() error {
			_, err := e.execTx(ctx, tn, "", "UPDATE "+watchTenantTable+" SET tags = ARRAY['a', 'z'] WHERE id = 1")
			return err
		}); err != nil {
			return nil, err
		}

		// 3. KILL WATCH via system.watches + Control RPC.
		killWS, err := e.openWatchStream(ctx, watchOpenReq{
			Client: e.grpcClient,
			Proto:  history.WatchProtocolGRPC,
			Tenant: tn,
			SQL:    tenantSpec.SQL,
			Params: tenantSpec.Params,
			Tag:    "m34.watch.kill_target",
		})
		if err != nil {
			return nil, err
		}
		defer killWS.close()
		if fr, ok := <-killWS.watching; !ok || fr.State != history.WatchFrameWatching {
			res := killWS.wait()
			return nil, fmt.Errorf("kill target expected WATCHING, got ok=%t fr=%+v err=%w", ok, fr, res.err)
		}
		_, swRows, _, err := e.queryWatermarkAndRows(ctx, history.WatchProtocolGRPC, "", "SELECT id FROM system.watches WHERE tag = 'm34.watch.kill_target'", "", "", opt.None[int]())
		if err != nil {
			return nil, err
		}
		if len(swRows) != 1 || swRows[0][0].UUID == nil {
			return nil, fmt.Errorf("system.watches rows for kill_target = %+v, want 1 UUID row", swRows)
		}
		killUUID := *swRows[0][0].UUID
		killAt := clock.Real{}.Now()
		_, killErr := e.grpcClient.db.Control(ctx, &osmiav1.ControlRequest{Sql: fmt.Sprintf("KILL WATCH '%s'", killUUID)})
		if killErr != nil {
			return nil, fmt.Errorf("KILL WATCH %s: %w", killUUID, killErr)
		}
		killRes, finished := waitWatchResult(killWS, watchWaitLimit)
		if !finished {
			killWS.cancel()
			_ = killWS.wait()
			return nil, errors.New("KILL WATCH target did not terminate within timeout")
		}
		postKillAt := clock.Real{}.Now()
		killEvents = append(killEvents, watchcheck.KillEvent{
			TargetWatchID:        killWS.id,
			CallerIsUnboundAdmin: true,
			Outcome:              history.OK,
			At:                   opt.Some(killAt),
			PostEventAt:          opt.Some(postKillAt),
		})
		_ = killRes

		// 4. FENCE TENANT FORCE checked via fencecheck.CheckWatches (A11).
		fenceWS, err := e.openWatchStream(ctx, watchOpenReq{
			Client: e.grpcClient,
			Proto:  history.WatchProtocolGRPC,
			Tenant: tnFence,
			SQL:    "SELECT id, qty FROM " + watchTenantTable + " ORDER BY id",
			Tag:    "m34.watch.fence_target",
		})
		if err != nil {
			return nil, err
		}
		defer fenceWS.close()
		if fr, ok := <-fenceWS.watching; !ok || fr.State != history.WatchFrameWatching {
			res := fenceWS.wait()
			return nil, fmt.Errorf("fence target expected WATCHING, got ok=%t fr=%+v err=%w", ok, fr, res.err)
		}
		fenceTok, _, err := generateWatchFenceToken()
		if err != nil {
			return nil, err
		}
		fenceInvoked := e.rec.nextMark()
		fenceResp, err := e.execTx(ctx, tnFence, fenceTok, "FENCE TENANT FORCE")
		if err != nil {
			return nil, err
		}
		fenceEnded := e.rec.nextMark()
		fenceDec, err := history.DecodeWatchWatermark(fenceResp.GetWatermark())
		if err != nil {
			return nil, err
		}
		fenceRes, finished := waitWatchResult(fenceWS, watchWaitLimit)
		if !finished {
			fenceWS.cancel()
			_ = fenceWS.wait()
			return nil, errors.New("fenced watch did not terminate within timeout")
		}
		postFenceMark := e.rec.nextMark()
		wMark := 0
		if m, ok := fenceRes.watchingMark.Get(); ok {
			wMark = m
		}
		activeFences = append(activeFences, fencecheck.ActiveWatch{
			WatchID:       fenceWS.id,
			Tenant:        tnFence,
			WatchingAt:    wMark,
			FrameMarks:    fenceRes.frameMarks,
			ChangedMarks:  fenceRes.changedMarks,
			ChangedLSN:    fenceRes.changedLSN,
			EndedMark:     opt.Some(fenceRes.endedMark),
			EndedReason:   fenceRes.end.Reason,
			PostFenceMark: opt.Some(postFenceMark),
		})

		// 5. DROP+recreate and RENAME on dedicated table w_drop_tbl.
		dropSpecs := workload.NewWatchLoad(workload.WatchLoadConfig{
			Seed:        uint64(s),
			TenantType:  watchTenantType,
			Tenants:     []string{tn},
			TenantTable: watchDropTable,
			SharedTable: watchSharedTable,
		})
		dropByKind := map[workload.WatchSpecKind]workload.WatchQuerySpec{}
		for _, sp := range dropSpecs {
			dropByKind[sp.Kind] = sp
		}
		if err := runAndTrigger(dropByKind[workload.WatchSpecDropRecreate], tn, func() error {
			return e.execCatalog(ctx, dropByKind[workload.WatchSpecDropRecreate].DDLSteps...)
		}); err != nil {
			return nil, err
		}
		if err := runAndTrigger(dropByKind[workload.WatchSpecRename], tn, func() error {
			if err := e.execCatalog(ctx, dropByKind[workload.WatchSpecRename].DDLSteps...); err != nil {
				return err
			}
			// Trigger tenant-shard catalog catch-up (catsync pulls non-DROP
			// Meta deltas on the next shard request).
			_, _, _, err := e.queryWatermarkAndRows(ctx, history.WatchProtocolGRPC, tn, "SELECT id FROM "+watchTenantTable+" ORDER BY id LIMIT 1", "", "", opt.None[int]())
			return err
		}); err != nil {
			return nil, err
		}

		parsedFence, perr := syntax.Parse("FENCE TENANT FORCE")
		if perr != nil {
			return nil, perr
		}
		return func(rawFrames []commitlog.FrameEntry, recs []history.WatchRecord, f *checkcore.Findings) error {
			if err := watchcheck.Check(watchcheck.Input{
				ShardMap:         e.sm,
				TenantLayout:     e.layout,
				RawFrames:        rawFrames,
				WatchRecords:     recs,
				CausalStates:     causalStates,
				KillEvents:       killEvents,
				SharedTableNames: []string{watchSharedTable},
				Findings:         f,
			}); err != nil {
				return err
			}
			return checkWatchFences(e.layout, rawFrames, fenceDec.LSN, tnFence, fenceTok, fenceInvoked, fenceEnded, parsedFence.Statement, activeFences, f)
		}, nil
	})
}

func generateWatchFenceToken() (string, string, error) {
	tok, err := fencetoken.GenerateFenceToken(rand.Reader)
	if err != nil {
		return "", "", err
	}
	return tok, "fence-ref", nil
}

func checkWatchFences(
	layout sqlmodel.TenantLayout,
	rawFrames []commitlog.FrameEntry,
	fenceLSN logentry.LSN,
	tn, fenceTok string,
	invoked, ended int,
	fenceStmt syntax.Statement,
	watches []fencecheck.ActiveWatch,
	f *checkcore.Findings,
) error {
	var writes []checkcore.FenceWrite
	for _, fe := range rawFrames {
		if fe.LSN != fenceLSN || fe.ShardID == shardmap.MetaID {
			continue
		}
		entry, err := logentry.DecodeEntry(fe.LSN, fe.Data)
		if err != nil {
			continue
		}
		for _, m := range entry.Mutations {
			put, ok := m.(logentry.TablePut)
			if !ok {
				continue
			}
			k, ok := keys.KindOf(put.Key)
			if !ok || k != keys.TenantFence {
				continue
			}
			kt, derr := keyspace.DecodeTenantFenceKey(put.Key)
			if derr != nil {
				continue
			}
			if id, has := kt.ID(); has && id == tn {
				writes = append(writes, checkcore.FenceWrite{Key: string(put.Key), Value: put.Value})
			}
		}
	}
	if len(writes) == 0 {
		return fmt.Errorf("committed tenant_fence write for %q at LSN %d not found in raw WAL", tn, fenceLSN)
	}
	h := &checkcore.HistoryIndex{
		Ops: []history.Op{{
			ID:      0,
			Outcome: history.OK,
			Invoked: invoked,
			Ended:   ended,
			Request: &history.Request{
				Tenant:     opt.Some(tn),
				FenceToken: opt.Some(fenceTok),
				Body:       history.ExecuteTxRequest{Steps: []history.Step{{SQL: "FENCE TENANT FORCE"}}},
			},
		}},
		Statements: [][]syntax.Statement{{fenceStmt}},
		CommitOp:   map[logentry.LSN]int{fenceLSN: 0},
	}
	fc := fencecheck.NewChecker(layout)
	var setupF checkcore.Findings
	fc.Apply(h, &checkcore.IdempotencyIndex{Marker: []int64{0}}, &setupF, fenceLSN, 0, writes, nil)
	for _, v := range setupF.Violations() {
		f.AddRawViolation(v)
	}
	fc.CheckWatches(h, f, watches)
	return nil
}
