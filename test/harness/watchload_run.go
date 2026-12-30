package harness

import (
	"context"
	"fmt"
	"sync"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/fencecheck"
	"github.com/osmiadb/osmia/test/harness/check/watchcheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func runWatchConcurrentLoop(ctx context.Context, root string, s Seed) (*Result, int, error) {
	return runWatchScenario(ctx, root, s, watchScenarioCfg{authSeed: opt.Some(uint64(2208))}, func(ctx context.Context, e *watchEnv) (func([]commitlog.FrameEntry, []history.WatchRecord, *checkcore.Findings) error, error) {
		if err := e.execCatalog(ctx,
			"CREATE TENANT TYPE "+watchTenantType+" AS STRING",
			"CREATE TABLE "+watchSharedTable+" (id INT64, lim INT64, PRIMARY KEY (id)) SHARED",
			"CREATE TABLE "+watchGlobalTable+" (id INT64, val INT64, PRIMARY KEY (id))",
			"CREATE TABLE "+watchFillerTable+" (tn "+watchTenantType+", id INT64, pad STRING, PRIMARY KEY (id)) TENANT KEY (tn)",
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
			mu             sync.Mutex
			causalStates   []watchcheck.CausalReadState
			observedBounds []watchcheck.WatchObservedBound
			authEvents     []watchcheck.AuthEvent
			killEvents     []watchcheck.KillEvent
			activeFences   []fencecheck.ActiveWatch
		)

		shardOf := func(reqTenant string, dec history.DecodedWatermark) ids.ShardID {
			if reqTenant == "" {
				return shardmap.GlobalID
			}
			return e.sm.ShardForTenant(dec.TenantTypeID, reqTenant)
		}

		recordBound := func(watchID int, reqTenant string, rawWM string) error {
			if rawWM == "" {
				tbl := watchTenantTable
				if reqTenant == "" {
					tbl = watchGlobalTable
				}
				wm, _, _, err := e.queryWatermarkAndRows(ctx, history.WatchProtocolGRPC, reqTenant, "SELECT id FROM "+tbl+" ORDER BY id LIMIT 1", "", "", opt.None[int]())
				if err != nil {
					return err
				}
				rawWM = wm
			}
			dec, err := history.DecodeWatchWatermark(rawWM)
			if err != nil {
				return fmt.Errorf("decode observed bound watermark: %w", err)
			}
			bound, err := watchObservedBoundOf(watchID, reqTenant, dec, e.sm)
			if err != nil {
				return err
			}
			mu.Lock()
			observedBounds = append(observedBounds, bound)
			mu.Unlock()
			return nil
		}

		runFollowUp := func(cl *serverClient, proto history.WatchProtocol, worker int, reqTenant string, sp workload.WatchQuerySpec, watchID int, rawWM, tag string) error {
			followWM, followRows, rid, qerr := e.queryWatermarkAndRowsOpts(ctx, watchReadOpts{
				Client:        cl,
				Proto:         proto,
				Worker:        worker,
				Tenant:        reqTenant,
				SQL:           sp.SQL,
				Params:        sp.Params,
				PageSize:      sp.PageSize,
				PageToken:     sp.PageToken,
				Tag:           tag,
				MinWM:         rawWM,
				SourceWatchID: opt.Some(watchID),
			})
			if qerr != nil {
				return qerr
			}
			if followWM == "" {
				return fmt.Errorf("spec %s follow-up query returned empty watermark", tag)
			}
			followDec, derr := history.DecodeWatchWatermark(followWM)
			if derr != nil {
				return fmt.Errorf("spec %s follow-up query watermark decode: %w", tag, derr)
			}
			if followRows == nil {
				followRows = [][]history.Value{}
			}
			mu.Lock()
			causalStates = append(causalStates, watchcheck.CausalReadState{
				ReadID:         rid,
				ShardID:        shardOf(reqTenant, followDec),
				ObservedLSN:    followDec.LSN,
				ObservedRefLSN: followDec.RefLSN,
				ObservedCatVer: followDec.CatalogVersion,
				ObservedEpoch:  followDec.ShardMapEpoch,
				ObservedRows:   followRows,
			})
			mu.Unlock()
			return nil
		}

		// 1. Concurrent gRPC + HTTP/JSON Query <-> Watch(after_watermark) loops
		// using real captured followWM and followRows. On timeout, record the
		// observed upper bound so watchcheck reports WT-2 instead of aborting.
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
			txResp, err := e.execTx(ctx, tn, "", fmt.Sprintf("INSERT INTO %s (id, qty, plan_id, tags) VALUES (%d, %d, 1, ARRAY['c'])", watchTenantTable, 10+idx, 100+idx))
			if err != nil {
				return err
			}
			wo, ok := waitWatchResult(ws, watchWaitLimit)
			if !ok {
				boundWM := txResp.GetWatermark()
				if resp2, err2 := e.execTx(ctx, tn, "", fmt.Sprintf("INSERT INTO %s (id, qty, plan_id, tags) VALUES (%d, %d, 1, ARRAY['d'])", watchTenantTable, 20+idx, 200+idx)); err2 == nil && resp2.GetWatermark() != "" {
					boundWM = resp2.GetWatermark()
				}
				ws.cancel()
				_ = ws.wait()
				return recordBound(ws.id, tn, boundWM)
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
			return runFollowUp(cl, proto, idx, tn, tenantSpec, wo.watchID, rawWM, fmt.Sprintf("m34.loop.followup.%d", idx))
		})
		if err := workers.Wait(); err != nil {
			return nil, err
		}

		// 2. Execute generated workload.NewWatchLoad specs with base Query ->
		// Watch(after_watermark) -> mutation -> min_watermark follow-up Query.
		// When mutateBeforeOpen is true, the mutation runs before opening the
		// Watch so gap evaluation catches it (firing gap/shared/catalog/transient scenes).
		runSpec := func(sp workload.WatchQuerySpec, mutateBeforeOpen, doFollowUp bool, mutate func() (string, error)) error {
			reqTenant, _ := sp.Tenant.Get()
			cl := e.clientFor(sp.Protocol)
			wm0, _, _, err := e.queryWatermarkAndRowsOpts(ctx, watchReadOpts{
				Client:    cl,
				Proto:     sp.Protocol,
				Tenant:    reqTenant,
				SQL:       sp.SQL,
				Params:    sp.Params,
				PageSize:  sp.PageSize,
				PageToken: sp.PageToken,
				Tag:       sp.Tag + ".init",
			})
			if err != nil {
				return err
			}
			var boundWM string
			if mutateBeforeOpen {
				if boundWM, err = mutate(); err != nil {
					return err
				}
			}
			ws, err := e.openWatchStream(ctx, watchOpenReq{
				Client:    cl,
				Proto:     sp.Protocol,
				Tenant:    reqTenant,
				SQL:       sp.SQL,
				Params:    sp.Params,
				Tag:       sp.Tag,
				PageSize:  sp.PageSize,
				PageToken: sp.PageToken,
				AfterWM:   wm0,
			})
			if err != nil {
				return err
			}
			defer ws.close()
			if !mutateBeforeOpen {
				fr, ok := <-ws.watching
				if !ok || fr.State != history.WatchFrameWatching {
					res := ws.wait()
					return fmt.Errorf("spec %s expected WATCHING, got ok=%t fr=%+v err=%w", sp.Tag, ok, fr, res.err)
				}
				if boundWM, err = mutate(); err != nil {
					return err
				}
			}
			res, finished := waitWatchResult(ws, watchWaitLimit)
			if !finished {
				ws.cancel()
				_ = ws.wait()
				return recordBound(ws.id, reqTenant, boundWM)
			}
			if res.err != nil {
				return fmt.Errorf("spec %s failed: %w", sp.Tag, res.err)
			}
			if len(res.frames) == 0 || res.frames[len(res.frames)-1].State != history.WatchFrameChanged {
				return fmt.Errorf("spec %s did not emit CHANGED (frames=%+v)", sp.Tag, res.frames)
			}
			if !doFollowUp {
				return nil
			}
			rawWM, hasRaw := res.frames[len(res.frames)-1].WatermarkRaw.Get()
			if !hasRaw || rawWM == "" {
				return fmt.Errorf("spec %s CHANGED frame missing watermark", sp.Tag)
			}
			return runFollowUp(cl, sp.Protocol, 0, reqTenant, sp, ws.id, rawWM, sp.Tag+".followup")
		}

		// Non-matching same-table write gap check: exercises findEffectiveChange
		// evaluation body live when id = 0 falls outside WHERE id >= $p1 ($p1 = 1).
		{
			wmNonMatch, _, _, err := e.queryWatermarkAndRowsOpts(ctx, watchReadOpts{
				Client: e.grpcClient,
				Proto:  history.WatchProtocolGRPC,
				Tenant: tn,
				SQL:    tenantSpec.SQL,
				Params: tenantSpec.Params,
				Tag:    "m34.loop.nonmatch.init",
			})
			if err != nil {
				return nil, err
			}
			if _, err := e.execTx(ctx, tn, "", "INSERT INTO "+watchTenantTable+" (id, qty, plan_id, tags) VALUES (0, 5, 1, ARRAY['n'])"); err != nil {
				return nil, err
			}
			nmWS, err := e.openWatchStream(ctx, watchOpenReq{
				Client:  e.grpcClient,
				Proto:   history.WatchProtocolGRPC,
				Tenant:  tn,
				SQL:     tenantSpec.SQL,
				Params:  tenantSpec.Params,
				Tag:     "m34.loop.nonmatch.watch",
				AfterWM: wmNonMatch,
			})
			if err != nil {
				return nil, err
			}
			if fr, ok := <-nmWS.watching; !ok || fr.State != history.WatchFrameWatching {
				res := nmWS.wait()
				nmWS.close()
				return nil, fmt.Errorf("non-matching gap watch expected WATCHING, got ok=%t fr=%+v err=%w", ok, fr, res.err)
			}
			nmWS.close()
		}

		// Global table transient change-then-revert (5 -> 999 -> 5) in gap:
		// exercises hasTransientRevert and credits gap + transient scenes.
		if err := runSpec(specByKind[workload.WatchSpecGlobalTable], true, true, func() (string, error) {
			if _, err := e.execTx(ctx, "", "", "UPDATE "+watchGlobalTable+" SET val = 999 WHERE id = 1"); err != nil {
				return "", err
			}
			resp, err := e.execTx(ctx, "", "", "UPDATE "+watchGlobalTable+" SET val = 5 WHERE id = 1")
			return resp.GetWatermark(), err
		}); err != nil {
			return nil, err
		}
		if err := runSpec(specByKind[workload.WatchSpecMultiHopLink], false, true, func() (string, error) {
			resp, err := e.execTx(ctx, tn, "", "UPDATE "+watchTierTable+" SET name = 'platinum' WHERE id = 1")
			return resp.GetWatermark(), err
		}); err != nil {
			return nil, err
		}
		// SHARED change in gap: exercises RefPointsBetween and credits shared scene.
		if err := runSpec(specByKind[workload.WatchSpecSharedJoin], true, true, func() (string, error) {
			resp, err := e.execTx(ctx, "", "", "UPDATE "+watchSharedTable+" SET lim = 99 WHERE id = 1")
			return resp.GetWatermark(), err
		}); err != nil {
			return nil, err
		}
		if err := runSpec(specByKind[workload.WatchSpecSubquery], false, true, func() (string, error) {
			resp, err := e.execTx(ctx, tn, "", "UPDATE "+watchTenantTable+" SET qty = 77 WHERE id = 1")
			return resp.GetWatermark(), err
		}); err != nil {
			return nil, err
		}
		if err := runSpec(specByKind[workload.WatchSpecLimitPage], false, true, func() (string, error) {
			resp, err := e.execTx(ctx, tn, "", "UPDATE "+watchTenantTable+" SET qty = 33 WHERE id = 1")
			return resp.GetWatermark(), err
		}); err != nil {
			return nil, err
		}
		if err := runSpec(specByKind[workload.WatchSpecOrderBySwitch], false, true, func() (string, error) {
			resp, err := e.execTx(ctx, tn, "", "UPDATE "+watchTenantTable+" SET qty = 88 WHERE id = 1")
			return resp.GetWatermark(), err
		}); err != nil {
			return nil, err
		}
		if err := runSpec(specByKind[workload.WatchSpecStream], false, true, func() (string, error) {
			resp, err := e.execTx(ctx, tn, "", "EMIT INTO "+watchStreamName+" (type, payload) VALUES ('ev', X'01')")
			return resp.GetWatermark(), err
		}); err != nil {
			return nil, err
		}
		if err := runSpec(specByKind[workload.WatchSpecScheduledEvents], false, true, func() (string, error) {
			resp, err := e.execTx(ctx, tn, "", "EMIT INTO "+watchStreamName+" (type, payload) VALUES ('sched', X'02') VISIBLE AFTER 1h")
			return resp.GetWatermark(), err
		}); err != nil {
			return nil, err
		}
		if err := runSpec(specByKind[workload.WatchSpecDeadLetters], false, true, func() (string, error) {
			resp, err := e.execTx(ctx, tn, "", "INSERT INTO dead_letters("+watchConsumerName+") (type, payload) VALUES ('dlq', X'03')")
			return resp.GetWatermark(), err
		}); err != nil {
			return nil, err
		}
		if err := runSpec(specByKind[workload.WatchSpecBaseUnnest], false, true, func() (string, error) {
			resp, err := e.execTx(ctx, tn, "", "UPDATE "+watchTenantTable+" SET tags = ARRAY['a', 'z'] WHERE id = 1")
			return resp.GetWatermark(), err
		}); err != nil {
			return nil, err
		}

		// 3. Auth revoke driven from WatchSpecAuthRevoke.
		{
			authSpec := specByKind[workload.WatchSpecAuthRevoke]
			authTenant, _ := authSpec.Tenant.Get()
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
			watcherClient, err := newServerClient(e.proc.addr, string(authSpec.Protocol), authIdentity{
				token:     opt.Some(tok),
				tokenName: opt.Some("watcher_tok"),
				roleNames: []string{"watcher_role"},
			})
			if err != nil {
				return nil, err
			}
			defer watcherClient.close()

			authWS, err := e.openWatchStream(ctx, watchOpenReq{
				Client: watcherClient,
				Proto:  authSpec.Protocol,
				Tenant: authTenant,
				SQL:    authSpec.SQL,
				Tag:    authSpec.Tag,
			})
			if err != nil {
				return nil, err
			}
			defer authWS.close()
			if fr, ok := <-authWS.watching; !ok || fr.State != history.WatchFrameWatching {
				res := authWS.wait()
				return nil, fmt.Errorf("auth target expected WATCHING, got ok=%t fr=%+v err=%w", ok, fr, res.err)
			}
			revokeAt := clock.Real{}.WallNow().Time()
			if err := e.execCatalog(ctx, authSpec.DDLSteps...); err != nil {
				return nil, err
			}
			revokeCompletedAt := clock.Real{}.WallNow().Time()
			revokeWM, _, _, err := e.queryWatermarkAndRows(ctx, history.WatchProtocolGRPC, authTenant, "SELECT id FROM "+watchTenantTable+" ORDER BY id LIMIT 1", "", "", opt.None[int]())
			if err != nil {
				return nil, err
			}
			revokeDec, err := history.DecodeWatchWatermark(revokeWM)
			if err != nil {
				return nil, fmt.Errorf("decode post-revoke watermark: %w", err)
			}
			if _, err := e.execTx(ctx, authTenant, "", "UPDATE "+watchTenantTable+" SET qty = 111 WHERE id = 1"); err != nil {
				return nil, err
			}
			_, finished := waitWatchResult(authWS, watchWaitLimit)
			postRevokeAt := clock.Real{}.WallNow().Time()
			if !finished {
				authWS.cancel()
				_ = authWS.wait()
			}
			wantAuthReason, _ := authSpec.ExpectReason.Get()
			authEvents = append(authEvents, watchcheck.AuthEvent{
				WatchID:                 authWS.id,
				At:                      opt.Some(revokeAt),
				CompletedAt:             opt.Some(revokeCompletedAt),
				CommittedCatalogVersion: opt.Some(revokeDec.CatalogVersion),
				PostEventAt:             opt.Some(postRevokeAt),
				Reason:                  wantAuthReason,
			})
		}

		// 4. KILL WATCH driven from WatchSpecKillWatch via system.watches + Control RPC.
		killSpec := specByKind[workload.WatchSpecKillWatch]
		killWS, err := e.openWatchStream(ctx, watchOpenReq{
			Client: e.grpcClient,
			Proto:  killSpec.Protocol,
			Tenant: tn,
			SQL:    tenantSpec.SQL,
			Params: tenantSpec.Params,
			Tag:    killSpec.Tag,
		})
		if err != nil {
			return nil, err
		}
		defer killWS.close()
		if fr, ok := <-killWS.watching; !ok || fr.State != history.WatchFrameWatching {
			res := killWS.wait()
			return nil, fmt.Errorf("kill target expected WATCHING, got ok=%t fr=%+v err=%w", ok, fr, res.err)
		}
		_, swRows, _, err := e.queryWatermarkAndRows(ctx, history.WatchProtocolGRPC, "", fmt.Sprintf("SELECT id FROM system.watches WHERE tag = '%s'", killSpec.Tag), "", "", opt.None[int]())
		if err != nil {
			return nil, err
		}
		if len(swRows) != 1 || swRows[0][0].UUID == nil {
			return nil, fmt.Errorf("system.watches rows for %s = %+v, want 1 UUID row", killSpec.Tag, swRows)
		}
		killUUID := *swRows[0][0].UUID
		killAt := clock.Real{}.WallNow().Time()
		_, killErr := e.grpcClient.db.Control(ctx, &osmiav1.ControlRequest{Sql: fmt.Sprintf("KILL WATCH '%s'", killUUID)})
		if killErr != nil {
			return nil, fmt.Errorf("KILL WATCH %s: %w", killUUID, killErr)
		}
		killCompletedAt := clock.Real{}.WallNow().Time()
		_, finished := waitWatchResult(killWS, watchWaitLimit)
		postKillAt := clock.Real{}.WallNow().Time()
		if !finished {
			killWS.cancel()
			_ = killWS.wait()
		}
		killEvents = append(killEvents, watchcheck.KillEvent{
			TargetWatchID:        killWS.id,
			CallerIsUnboundAdmin: true,
			Outcome:              history.OK,
			At:                   opt.Some(killAt),
			CompletedAt:          opt.Some(killCompletedAt),
			PostEventAt:          opt.Some(postKillAt),
		})

		// 5. FENCE TENANT FORCE driven from WatchSpecFenceChange and checked via fencecheck.CheckWatches.
		fenceSpec := specByKind[workload.WatchSpecFenceChange]
		fenceSQL := fenceSpec.DDLSteps[0] + " FORCE"
		fenceWS, err := e.openWatchStream(ctx, watchOpenReq{
			Client: e.grpcClient,
			Proto:  fenceSpec.Protocol,
			Tenant: tnFence,
			SQL:    fenceSpec.SQL,
			Tag:    fenceSpec.Tag,
		})
		if err != nil {
			return nil, err
		}
		defer fenceWS.close()
		if fr, ok := <-fenceWS.watching; !ok || fr.State != history.WatchFrameWatching {
			res := fenceWS.wait()
			return nil, fmt.Errorf("fence target expected WATCHING, got ok=%t fr=%+v err=%w", ok, fr, res.err)
		}
		fenceTok, err := generateWatchFenceToken()
		if err != nil {
			return nil, err
		}
		fenceInvoked := e.rec.nextMark()
		fenceResp, err := e.execTx(ctx, tnFence, fenceTok, fenceSQL)
		if err != nil {
			return nil, err
		}
		fenceEnded := e.rec.nextMark()
		fenceDec, err := history.DecodeWatchWatermark(fenceResp.GetWatermark())
		if err != nil {
			return nil, err
		}
		fenceRes, finished := waitWatchResult(fenceWS, watchWaitLimit)
		postFenceMark := e.rec.nextMark()
		if !finished {
			fenceWS.cancel()
			fenceRes = fenceWS.wait()
		}
		activeFences = append(activeFences, activeWatchFromCallResult(fenceWS.id, tnFence, fenceRes, finished, postFenceMark))

		// 6. DROP+recreate and RENAME on dedicated table w_drop_tbl in gap:
		// exercises catalog change detection and credits catalog scene.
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
		if err := runSpec(dropByKind[workload.WatchSpecDropRecreate], true, true, func() (string, error) {
			if err := e.execCatalog(ctx, dropByKind[workload.WatchSpecDropRecreate].DDLSteps...); err != nil {
				return "", err
			}
			wm, _, _, err := e.queryWatermarkAndRows(ctx, history.WatchProtocolGRPC, tn, "SELECT id FROM "+watchTenantTable+" ORDER BY id LIMIT 1", "", "", opt.None[int]())
			return wm, err
		}); err != nil {
			return nil, err
		}
		if err := runSpec(dropByKind[workload.WatchSpecRename], true, false, func() (string, error) {
			if err := e.execCatalog(ctx, dropByKind[workload.WatchSpecRename].DDLSteps...); err != nil {
				return "", err
			}
			// Trigger tenant-shard catalog catch-up (catsync pulls non-DROP
			// Meta deltas on the next shard request).
			wm, _, _, err := e.queryWatermarkAndRows(ctx, history.WatchProtocolGRPC, tn, "SELECT id FROM "+watchTenantTable+" ORDER BY id LIMIT 1", "", "", opt.None[int]())
			return wm, err
		}); err != nil {
			return nil, err
		}

		parsedFence, perr := syntax.Parse(fenceSQL)
		if perr != nil {
			return nil, perr
		}
		return func(rawFrames []commitlog.FrameEntry, recs []history.WatchRecord, f *checkcore.Findings) error {
			fc, h, err := buildWatchFenceCheck(e.layout, rawFrames, fenceDec.LSN, tnFence, fenceTok, e.auth.tokenName, fenceInvoked, fenceEnded, fenceSQL, parsedFence.Statement, f)
			if err != nil {
				return err
			}
			_, _, err = check.CheckWatch(watchcheck.Input{
				ShardMap:         e.sm,
				TenantLayout:     e.layout,
				RawFrames:        rawFrames,
				WatchRecords:     recs,
				ObservedBounds:   observedBounds,
				CausalStates:     causalStates,
				AuthEvents:       authEvents,
				KillEvents:       killEvents,
				SharedTableNames: []string{watchSharedTable},
				Findings:         f,
			}, opt.Some(fencecheck.WatchInput{Checker: &fc, History: h, Watches: activeFences}))
			return err
		}, nil
	})
}

func watchObservedBoundOf(watchID int, reqTenant string, dec history.DecodedWatermark, sm shardmap.Map) (watchcheck.WatchObservedBound, error) {
	b := watchcheck.WatchObservedBound{WatchID: watchID}
	if reqTenant == "" {
		b.Local = opt.Some(watchcheck.LocalShardBound{
			ShardID:  shardmap.GlobalID,
			UpperLSN: dec.LSN,
		})
		if dec.RefLSN.IsSome() {
			b.UpperRefLSN = dec.RefLSN
		} else {
			b.UpperRefLSN = opt.Some(dec.LSN)
		}
		return b, nil
	}
	if !dec.PartitionHasTenant {
		// Global Shard commit (e.g., SHARED write) recorded for a tenant Watch:
		// place its LSN on UpperRefLSN rather than conflating it with the tenant
		// shard's local LSN.
		b.UpperRefLSN = opt.Some(dec.LSN)
		return b, nil
	}
	if dec.TenantTypeID == 0 {
		return watchcheck.WatchObservedBound{}, fmt.Errorf("tenant watch %d bound watermark for %q has zero tenant type ID", watchID, reqTenant)
	}
	b.Local = opt.Some(watchcheck.LocalShardBound{
		ShardID:  sm.ShardForTenant(dec.TenantTypeID, reqTenant),
		UpperLSN: dec.LSN,
	})
	b.UpperRefLSN = dec.RefLSN
	return b, nil
}

// activeWatchFromCallResult converts one Watch call outcome into a
// fencecheck.ActiveWatch record, leaving EndedMark unset when the call did not
// finish before the caller moved on or ended by client cancellation.
func activeWatchFromCallResult(watchID int, tenant string, res watchCallResult, finished bool, postFenceMark int) fencecheck.ActiveWatch {
	var endedMark opt.Val[int]
	if finished && !res.end.ClientCancelled {
		endedMark = opt.Some(res.endedMark)
	}
	return fencecheck.ActiveWatch{
		WatchID:       watchID,
		Tenant:        tenant,
		WatchingAt:    res.watchingMark,
		FrameMarks:    res.frameMarks,
		ChangedMarks:  res.changedMarks,
		ChangedLSN:    res.changedLSN,
		EndedMark:     endedMark,
		EndedReason:   res.end.Reason,
		PostFenceMark: opt.Some(postFenceMark),
	}
}

func buildWatchFenceCheck(
	layout sqlmodel.TenantLayout,
	rawFrames []commitlog.FrameEntry,
	fenceLSN logentry.LSN,
	tn, fenceTok string,
	tokenName opt.Val[string],
	invoked, ended int,
	fenceSQL string,
	fenceStmt syntax.Statement,
	f *checkcore.Findings,
) (fencecheck.Checker, *checkcore.HistoryIndex, error) {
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
		return fencecheck.Checker{}, nil, fmt.Errorf("committed tenant_fence write for %q at LSN %d not found in raw WAL", tn, fenceLSN)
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
				TokenName:  tokenName,
				Body:       history.ExecuteTxRequest{Steps: []history.Step{{SQL: fenceSQL}}},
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
	return fc, h, nil
}
