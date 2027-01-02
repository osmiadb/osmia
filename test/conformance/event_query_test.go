package conformance

import (
	"context"
	"errors"
	"io"
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	dto "github.com/prometheus/client_model/go"

	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

func eventMetric(families map[string]*dto.MetricFamily, name, objectName string) []float64 {
	var got []float64
	for _, m := range families[name].GetMetric() {
		if l := endpointsLabels(m); l["object_type"] == "EVENT" && l["schema_name"] == "public" && l["object_name"] == objectName {
			if g := m.GetGauge(); g != nil {
				got = append(got, g.GetValue())
			} else {
				got = append(got, m.GetCounter().GetValue())
			}
		}
	}
	return got
}

func TestEventQueryReadExplainPaginationAndAlterBackfill(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlSteps(
				createTKString,
				"CREATE EVENT gev (k INT64, note STRING)",
				"CREATE EVENT tev (ws tk_string, k INT64, note STRING) TENANT KEY (ws)",
			)...)
			cl.emitIn(t, "",
				sqlStep("EMIT INTO gev (k, note, _headers) VALUES (1, 'a', MAP['x-k' => 'v1']), (2, 'b', MAP[]), (3, 'c', MAP[]), (4, 'd', MAP[])"),
			)
			cl.emitIn(t, "acme",
				sqlStep("EMIT INTO tev (k, note) VALUES (10, 't1'), (20, 't2'), (30, 't3')"),
			)
			cl.emitIn(t, "beta",
				sqlStep("EMIT INTO tev (k, note) VALUES (40, 'b1')"),
			)

			// SELECT * column order: 5 system columns followed by declared columns in DDL order.
			// Read directly without recording into the cross-run scenario diff because
			// _event_id (UUIDv7) and _emitted_at (wall clock) differ across server runs.
			wantCols := []*osmiav1.Column{
				{Name: "_event_id", Type: "UUID"},
				{Name: "_seq", Type: "UINT64"},
				{Name: "_emitted_at", Type: "TIMESTAMP"},
				{Name: "_headers", Type: "Map(STRING, STRING)"},
				{Name: "_caused_by", Type: "Array(UUID)"},
				{Name: "k", Type: "INT64"},
				{Name: "note", Type: "STRING"},
			}
			rawStream, err := cl.db.Query(t.Context(), &osmiav1.QueryRequest{Sql: "SELECT * FROM gev ORDER BY _seq"})
			if err != nil {
				t.Fatalf("SELECT * FROM gev open: %v", err)
			}
			var starCols []*osmiav1.Column
			var starRows []*osmiav1.Row
			var starWM string
			for {
				part, rerr := rawStream.Receive()
				if rerr != nil {
					if !errors.Is(rerr, io.EOF) {
						t.Fatalf("SELECT * FROM gev recv: %v", rerr)
					}
					break
				}
				if len(starCols) == 0 {
					starCols = part.GetColumns()
				}
				starRows = append(starRows, part.GetRows()...)
				if wm := part.GetWatermark(); wm != "" {
					starWM = wm
				}
			}
			_ = rawStream.Close()
			checkRowSet(t, "SELECT * FROM gev", starCols, nil, wantCols, nil, false)
			if len(starRows) != 4 {
				t.Fatalf("SELECT * FROM gev got %d rows, want 4", len(starRows))
			}
			if starWM == "" {
				t.Fatalf("SELECT * FROM gev returned empty watermark")
			}

			// min_watermark round-trip succeeds with the returned watermark.
			wmOut, wmRes := queryPage(t, cl, &osmiav1.QueryRequest{
				Sql:          "SELECT _seq FROM gev WHERE _seq > 2 ORDER BY _seq",
				MinWatermark: starWM,
			})
			if wmOut.code != 0 || len(wmRes.GetRows()) != 2 {
				t.Fatalf("min_watermark Query = (%v, %d rows), want OK with 2 rows", wmOut, len(wmRes.GetRows()))
			}

			// ExecuteTx / Transaction read sees committed events, not uncommitted intra-tx emits/truncates.
			txRes := cl.batchIn(t, "",
				sqlStep("EMIT INTO gev (k, note) VALUES (5, 'uncommitted_during_read')"),
				sqlStep("SELECT _seq FROM gev ORDER BY _seq"),
				sqlStep("TRUNCATE EVENT gev"),
				sqlStep("SELECT _seq FROM gev ORDER BY _seq"),
			)
			if len(txRes[1].GetRows().GetRows()) != 4 || len(txRes[3].GetRows().GetRows()) != 4 {
				t.Fatalf("intra-tx SELECT saw %d and %d rows, want 4 and 4", len(txRes[1].GetRows().GetRows()), len(txRes[3].GetRows().GetRows()))
			}

			// Forward and reverse pagination (next_page_token and prev_page_token).
			walkQuery(t, cl, "acme", "SELECT note FROM tev ORDER BY _seq ASC", 2).check(t, "tev ASC", []string{"t1", "t2", "t3"})
			walkQuery(t, cl, "acme", "SELECT note FROM tev ORDER BY _seq DESC", 2).check(t, "tev DESC", []string{"t3", "t2", "t1"})

			// CROSS TENANT and CROSS TENANT EXCLUDING FENCED.
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT k FROM tev ORDER BY k",
				[]*osmiav1.Column{{Name: "k", Type: "INT64"}},
				[]*osmiav1.Row{values(int64Value(10)), values(int64Value(20)), values(int64Value(30)), values(int64Value(40))},
				true,
			)
			cl.fenceOf(t, "FENCE TENANT", "beta", fenceToken("beta"), sqlStep("FENCE TENANT"))
			// Check TENANT_FENCED directly without recording the per-run fenceId UUID
			// into the cross-combination scenario comparison.
			fStream, err := cl.db.Query(t.Context(), &osmiav1.QueryRequest{Sql: "CROSS TENANT SELECT k FROM tev"})
			if err != nil {
				t.Fatalf("CROSS TENANT with fenced tenant open: %v", err)
			}
			_, ferr := fStream.Receive()
			_ = fStream.Close()
			if fOut := outcomeOf(t, "Query", nil, ferr); fOut.reason != "TENANT_FENCED" {
				t.Fatalf("CROSS TENANT with fenced tenant = %v, want TENANT_FENCED", fOut)
			}
			cl.checkQueryIn(t, "", "CROSS TENANT EXCLUDING FENCED SELECT k FROM tev ORDER BY k",
				[]*osmiav1.Column{{Name: "k", Type: "INT64"}},
				[]*osmiav1.Row{values(int64Value(10)), values(int64Value(20)), values(int64Value(30))},
				true,
			)

			// EXPLAIN reports object_type='EVENT', key_type='EVENT_SEQ', read_scope, and key_ordered.
			for _, tc := range []struct {
				sql       string
				pageSize  uint32
				wantScope string
				wantCols  []*osmiav1.Value
				wantOrder *osmiav1.Value
			}{
				{"SELECT _seq FROM tev WHERE _seq > 1 ORDER BY _seq", 2, "RANGE", []*osmiav1.Value{stringValue("_seq")}, boolValue(true)},
				{"SELECT _seq FROM tev WHERE _emitted_at < NOW() ORDER BY _seq", 2, "RANGE", []*osmiav1.Value{stringValue("_emitted_at")}, boolValue(true)},
				{"SELECT _seq FROM tev", 0, "FULL", nil, nullValue()},
			} {
				eOut, eRes := queryPage(t, cl, &osmiav1.QueryRequest{
					Sql:      "EXPLAIN " + tc.sql,
					Tenant:   tenantKey("acme"),
					PageSize: tc.pageSize,
				})
				if eOut.code != 0 || len(eRes.GetRows()) != 1 {
					t.Fatalf("EXPLAIN %q = (%v, %+v)", tc.sql, eOut, eRes.GetRows())
				}
				m := rowMap(eRes.GetColumns(), eRes.GetRows()[0])
				if m["object_type"].GetStringValue() != "EVENT" || m["key_type"].GetStringValue() != "EVENT_SEQ" || m["read_scope"].GetStringValue() != tc.wantScope {
					t.Errorf("EXPLAIN %q = %+v, want EVENT/EVENT_SEQ/%s", tc.sql, m, tc.wantScope)
				}
				if _, wantNull := tc.wantOrder.GetKind().(*osmiav1.Value_Null); wantNull {
					if _, gotNull := m["key_ordered"].GetKind().(*osmiav1.Value_Null); !gotNull {
						t.Errorf("EXPLAIN %q key_ordered = %v, want NULL", tc.sql, m["key_ordered"])
					}
				} else if m["key_ordered"].GetBoolValue() != tc.wantOrder.GetBoolValue() {
					t.Errorf("EXPLAIN %q key_ordered = %v, want %v", tc.sql, m["key_ordered"], tc.wantOrder)
				}
			}

			// ALTER EVENT ADD COLUMN fills origin default on previously emitted events.
			cl.execDDL(t, sqlStep("ALTER EVENT tev ADD COLUMN added STRING DEFAULT 'backfilled'"))
			cl.checkQueryIn(t, "acme", "SELECT k, added FROM tev ORDER BY _seq",
				[]*osmiav1.Column{{Name: "k", Type: "INT64"}, {Name: "added", Type: "STRING"}},
				[]*osmiav1.Row{
					values(int64Value(10), stringValue("backfilled")),
					values(int64Value(20), stringValue("backfilled")),
					values(int64Value(30), stringValue("backfilled")),
				},
				true,
			)

			// Reject scheduled_events(<event>), dead_letters(<event>), unsettled_events(<event>).
			for _, fn := range []string{"scheduled_events(tev)", "dead_letters(tev)", "unsettled_events(tev)"} {
				rOut, _ := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM " + fn, Tenant: tenantKey("acme")})
				checkFailure(t, fn, rOut, failure{
					code:     connect.CodeInvalidArgument,
					reason:   "INVALID_REQUEST",
					metadata: map[string]string{"objectType": "EVENT", "objectName": "public.tev"},
				})
			}
		},
	})
}

func TestEventMaxAgeExpiryVisibility(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("max_age expiry controls clock between batches"),
		run: func(t *testing.T, c combination) {
			s, _, advance := startClockControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE EVENT ev (k INT64) SET max_age = 10s"))
			cl.emitIn(t, "", sqlStep("EMIT INTO ev (k) VALUES (1)"))
			advance(11 * time.Second)
			awaitRows(t, cl, "", "SELECT k FROM ev", nil)
		},
	})
}

func TestEventWatchWakeupAndRangeSilence(t *testing.T) {
	parallel(t)
	s := startIn(t, configInMemory)
	cl := newClient(t, s, entryGRPC)
	cl.execDDL(t, sqlSteps(
		createTKString,
		"CREATE EVENT tev (ws tk_string, v INT64) TENANT KEY (ws)",
	)...)
	cl.emitIn(t, "acme", sqlStep("EMIT INTO tev (v) VALUES (1)"))

	// Watch on _seq > 10 must stay silent on seq=2 and other tenant writes, then wake on DROP.
	silentCtx, silentCancel := context.WithCancel(t.Context())
	defer silentCancel()
	initSilent, stSilent := openWatch(t, silentCtx, cl, &osmiav1.WatchRequest{
		Tenant: tenantKey("acme"),
		Sql:    "SELECT _seq, v FROM tev WHERE _seq > 10 ORDER BY _seq",
	})
	if initSilent.GetState() != osmiav1.WatchState_WATCH_STATE_WATCHING {
		t.Fatalf("silent watch initial state = %v, want WATCHING", initSilent.GetState())
	}
	// Matching Watch on acme wakes on matching EMIT.
	matchCtx, matchCancel := context.WithCancel(t.Context())
	defer matchCancel()
	_, stMatch := openWatch(t, matchCtx, cl, &osmiav1.WatchRequest{
		Tenant: tenantKey("acme"),
		Sql:    "SELECT _seq, v FROM tev WHERE _seq >= 1 ORDER BY _seq",
	})
	cl.emitIn(t, "beta", sqlStep("EMIT INTO tev (v) VALUES (99)"))
	cl.emitIn(t, "acme", sqlStep("EMIT INTO tev (v) VALUES (2)"))
	endMatch, outMatch := awaitWatchEnd(t, stMatch)
	if outMatch.code != 0 || endMatch.GetState() != osmiav1.WatchState_WATCH_STATE_CHANGED {
		t.Fatalf("matching Watch end = (%+v, %v), want CHANGED", endMatch, outMatch)
	}

	// TRUNCATE EVENT wakes a Watch on the truncated tenant.
	truncCtx, truncCancel := context.WithCancel(t.Context())
	defer truncCancel()
	_, stTrunc := openWatch(t, truncCtx, cl, &osmiav1.WatchRequest{
		Tenant: tenantKey("acme"),
		Sql:    "SELECT _seq, v FROM tev WHERE _seq >= 1 ORDER BY _seq",
	})
	cl.batchIn(t, "acme", sqlStep("TRUNCATE EVENT tev"))
	endTrunc, outTrunc := awaitWatchEnd(t, stTrunc)
	if outTrunc.code != 0 || endTrunc.GetState() != osmiav1.WatchState_WATCH_STATE_CHANGED {
		t.Fatalf("truncate Watch end = (%+v, %v), want CHANGED", endTrunc, outTrunc)
	}

	// DROP EVENT wakes the previously silent Watch!
	cl.execDDL(t, sqlStep("DROP EVENT tev"))
	endDrop, outDrop := awaitWatchEnd(t, stSilent)
	if outDrop.code != 0 || endDrop.GetState() != osmiav1.WatchState_WATCH_STATE_CHANGED {
		t.Fatalf("drop Watch end = (%+v, %v), want CHANGED", endDrop, outDrop)
	}
}

func TestEventSystemViewsTenantStatsAndMetrics(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("metrics and system views"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlSteps(
				createTKString,
				"CREATE EVENT ev (ws tk_string, payload BYTES) TENANT KEY (ws) SET max_bytes = 2MiB, max_bytes_per_tenant = 1MiB",
			)...)
			cl.emitIn(t, "acme", sqlStep("EMIT INTO ev (payload) VALUES (X'0102')"))
			cl.emitIn(t, "acme", sqlStep("EMIT INTO ev (payload) VALUES (X'030405')"))
			cl.emitIn(t, "beta", sqlStep("EMIT INTO ev (payload) VALUES (X'06')"))

			// system.event_stats
			sOut, sRes := queryPage(t, cl, &osmiav1.QueryRequest{Sql: "SELECT * FROM system.event_stats"})
			if sOut.code != 0 || len(sRes.GetRows()) != 1 {
				t.Fatalf("system.event_stats = (%v, %+v)", sOut, sRes.GetRows())
			}
			checkRowSet(t, "system.event_stats cols", sRes.GetColumns(), nil, viewColumns(systemviews.EventStats), nil, false)
			sm := rowMap(sRes.GetColumns(), sRes.GetRows()[0])
			if _, isNull := sm["utilization_pct"].GetKind().(*osmiav1.Value_Null); sm["scope"].GetStringValue() != "TENANT" || sm["event_count"].GetUint64Value() != 3 || isNull || sm["utilization_pct"].GetFloat64Value() <= 0 {
				t.Fatalf("system.event_stats row = %+v", sm)
			}

			// system.event_tenants (mode 1 and mode 3)
			t1Out, t1Res := queryPage(t, cl, &osmiav1.QueryRequest{Tenant: tenantKey("acme"), Sql: "SELECT * FROM system.event_tenants"})
			if t1Out.code != 0 || len(t1Res.GetRows()) != 1 {
				t.Fatalf("mode 1 system.event_tenants = (%v, %+v)", t1Out, t1Res.GetRows())
			}
			checkRowSet(t, "system.event_tenants cols", t1Res.GetColumns(), nil, viewColumns(systemviews.EventTenants), nil, false)
			t1m := rowMap(t1Res.GetColumns(), t1Res.GetRows()[0])
			if _, isNull := t1m["utilization_pct"].GetKind().(*osmiav1.Value_Null); t1m["tenant"].GetStringValue() != "acme" || t1m["event_count"].GetUint64Value() != 2 || isNull || t1m["utilization_pct"].GetFloat64Value() <= 0 {
				t.Fatalf("mode 1 row = %+v", t1m)
			}
			t3Out, t3Res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: "CROSS TENANT SELECT tenant, event_count FROM system.event_tenants ORDER BY tenant"})
			if t3Out.code != 0 || len(t3Res.GetRows()) != 2 {
				t.Fatalf("mode 3 system.event_tenants = (%v, %+v)", t3Out, t3Res.GetRows())
			}
			if got := rowStrings(t3Res.GetRows(), 0); !slices.Equal(got, []string{"acme", "beta"}) {
				t.Fatalf("mode 3 tenants = %v, want [acme beta]", got)
			}

			// system.tenant_stats.emitted_event_count
			tsOut, tsRes := queryPage(t, cl, &osmiav1.QueryRequest{Sql: "CROSS TENANT SELECT tenant, emitted_event_count FROM system.tenant_stats WHERE tenant = 'acme'"})
			if tsOut.code != 0 || len(tsRes.GetRows()) == 0 {
				t.Fatalf("system.tenant_stats = (%v, %+v)", tsOut, tsRes.GetRows())
			}
			var acmeEmitted uint64
			for _, r := range tsRes.GetRows() {
				acmeEmitted += r.GetValues()[1].GetUint64Value()
			}
			if acmeEmitted != 2 {
				t.Errorf("acme emitted_event_count = %d, want 2", acmeEmitted)
			}

			// /metrics before DROP EVENT
			families := endpointsScrape(t, s)
			for name, want := range map[string]float64{
				"osmia_buffer_events":         3,
				"osmia_buffer_max_size_bytes": 2 << 20,
				"osmia_emitted_events_total":  3,
			} {
				if got := eventMetric(families, name, "ev"); len(got) != 1 || got[0] != want {
					t.Errorf("%s of public.ev = %v, want [%v]", name, got, want)
				}
			}
			if got := eventMetric(families, "osmia_buffer_size_bytes", "ev"); len(got) != 1 || got[0] < 6 {
				t.Errorf("osmia_buffer_size_bytes of public.ev = %v, want >= 6", got)
			}

			// /metrics pruned after DROP EVENT
			cl.execDDL(t, sqlStep("DROP EVENT ev"))
			if !procrunner.Until(10*time.Second, func() bool {
				after := endpointsScrape(t, s)
				return len(eventMetric(after, "osmia_buffer_events", "ev")) == 0 &&
					len(eventMetric(after, "osmia_buffer_size_bytes", "ev")) == 0 &&
					len(eventMetric(after, "osmia_buffer_max_size_bytes", "ev")) == 0 &&
					len(eventMetric(after, "osmia_emitted_events_total", "ev")) == 0
			}) {
				t.Fatalf("EVENT metric series for public.ev were not pruned after DROP EVENT")
			}
		},
	})
}

func rowMap(cols []*osmiav1.Column, r *osmiav1.Row) map[string]*osmiav1.Value {
	m := make(map[string]*osmiav1.Value, len(cols))
	for i, c := range cols {
		m[c.GetName()] = r.GetValues()[i]
	}
	return m
}
