package conformance

import (
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"google.golang.org/protobuf/types/known/durationpb"
)

var completedGlobalColumns = []*osmiav1.Column{
	{Name: "_event_id", Type: "UUID"},
	{Name: "_seq", Type: "UINT64"},
	{Name: "_completed_at", Type: "TIMESTAMP"},
	{Name: "_outcome", Type: "STRING"},
	{Name: "_deliver_count", Type: "UINT64"},
	{Name: "_defer_count", Type: "UINT64"},
	{Name: "_redrive_count", Type: "UINT64"},
	{Name: "_last_error", Type: "Nullable(STRING)"},
}

var completedTenantColumns = append(slices.Clone(completedGlobalColumns), wsColumn)

func completedExplainRow(objType, objName string, ordered *bool, rangeCols ...string) *osmiav1.Row {
	elems := make([]*osmiav1.Value, len(rangeCols))
	for i, c := range rangeCols {
		elems[i] = stringValue(c)
	}
	ordVal := nullValue()
	if ordered != nil {
		ordVal = boolValue(*ordered)
	}
	return values(
		stringValue(objType),
		stringValue("public"),
		stringValue(objName),
		stringValue("COMPLETED_AT"),
		nullValue(),
		arrayValue(elems...),
		stringValue(objName),
		boolValue(false),
		nullValue(),
		ordVal,
	)
}

func TestCompletedEventsSQLTargetsOutcomesRedriveAndMaxAge(t *testing.T) {
	parallel(t)
	runScenario(t, unsettledScenario(BatchOnly("the test checks Query and read-only ExecuteTx"), func(t *testing.T, c combination) {
		cl, g, advance := dlqServer(t, c)
		cl.execDDL(t,
			sqlStep(createTKString),
			sqlStep("CREATE STREAM jobs "+globalEvents),
			sqlStep("CREATE CONSUMER w ON jobs WITH (ack_wait = '1 minute', max_deliver = 2, max_defer = 2, retry_delay_min = '1 second', retry_delay_max = '1 second')"),
			sqlStep("CREATE QUEUE gq "+globalEvents+" WITH (ack_wait = '1 minute', max_deliver = 2, max_defer = 2)"),
			sqlStep("CREATE SCHEDULE sc WITH (cron = '0 0 * * *', ack_wait = '1 minute')"),
			sqlStep("CREATE STREAM tjobs "+tenantEvents),
			sqlStep("CREATE CONSUMER tw ON tjobs WITH (ack_wait = '1 minute')"),
			sqlStep("CREATE QUEUE tq "+tenantEvents+" WITH (ack_wait = '1 minute')"),
		)

		// Exact 8-column global and 9-column TENANT KEY schemas.
		cl.checkUnsettledIn(t, "", "SELECT * FROM completed_events(w)", completedGlobalColumns, nil)
		cl.checkUnsettledIn(t, "", "SELECT * FROM completed_events(gq)", completedGlobalColumns, nil)
		cl.checkUnsettledIn(t, "", "SELECT * FROM completed_events(sc)", completedGlobalColumns, nil)
		cl.checkUnsettledIn(t, "acme", "SELECT * FROM completed_events(tw)", completedTenantColumns, nil)
		cl.checkUnsettledIn(t, "acme", "SELECT * FROM completed_events(tq)", completedTenantColumns, nil)

		// All 4 outcomes on consumer w plus _last_error preservation on ACK and REDRIVE replacement.
		cl.emitIn(t, "", emitStep("ack_err"), emitStep("term_ev"), emitStep("max_deliv"), emitStep("max_defer"))
		cs := g.consume(t, "w")
		cs.credit(t, 4)
		got := byType(t, cs.take(t, 4))

		// ack_err: NAK with reason 'transient', re-deliver, ACK -> _last_error preserved as 'transient'.
		advance(time.Second)
		g.settleOK(t, nakAction(got["ack_err"].GetReceipt(), durationpb.New(time.Second), "transient"))
		advance(2 * time.Second)
		cs.credit(t, 1)
		mAck := cs.next(t)
		g.settleOK(t, ackAction(mAck.GetReceipt()))

		// term_ev: TERM with reason 'bad'.
		advance(time.Second)
		g.settleOK(t, termAction(got["term_ev"].GetReceipt(), "bad"))

		// max_deliv: NAK once, re-deliver, NAK again -> MAX_DELIVER.
		advance(time.Second)
		g.settleOK(t, nakAction(got["max_deliv"].GetReceipt(), durationpb.New(time.Second), "fail1"))
		advance(2 * time.Second)
		cs.credit(t, 1)
		mDeliv := cs.next(t)
		g.settleOK(t, nakAction(mDeliv.GetReceipt(), durationpb.New(time.Second), "fail2"))

		// max_defer: DEFER three times with max_defer = 2 -> MAX_DEFER (defer_count = 2, last_error = 'wait3').
		advance(time.Second)
		cl.batchIn(t, "", deferStep("w", got["max_defer"].GetReceipt(), 1, "wait1"))
		advance(2 * time.Second)
		cs.credit(t, 1)
		mDefer := cs.next(t)
		advance(time.Second)
		cl.batchIn(t, "", deferStep("w", mDefer.GetReceipt(), 1, "wait2"))
		advance(2 * time.Second)
		cs.credit(t, 1)
		mDefer2 := cs.next(t)
		advance(time.Second)
		cl.batchIn(t, "", deferStep("w", mDefer2.GetReceipt(), 1, "wait3"))

		const factSQL = "SELECT _seq, _completed_at, _outcome, _deliver_count, _defer_count, _redrive_count, _last_error FROM completed_events(w) ORDER BY _completed_at ASC, _event_id ASC"
		rows := cl.queryNotRecorded(t, "", factSQL)
		if len(rows) != 4 {
			t.Fatalf("expected 4 completed rows on w, got %d: %v", len(rows), rows)
		}
		summary := func(r *osmiav1.Row) string {
			v := r.GetValues()
			last := "<NULL>"
			if sv, ok := v[6].GetKind().(*osmiav1.Value_StringValue); ok {
				last = sv.StringValue
			}
			return v[2].GetStringValue() + ":" + last
		}
		gotPairs := []string{summary(rows[0]), summary(rows[1]), summary(rows[2]), summary(rows[3])}
		wantPairs := []string{"ACK:transient", "TERM:bad", "MAX_DELIVER:fail2", "MAX_DEFER:wait3"}
		if !slices.Equal(gotPairs, wantPairs) {
			t.Fatalf("completed outcomes/errors = %v, want %v", gotPairs, wantPairs)
		}
		// Check exact counts on ACK (deliver=2), MAX_DELIVER (deliver=2), MAX_DEFER (defer=2).
		if got := rows[0].GetValues()[3].GetUint64Value(); got != 2 {
			t.Errorf("ACK _deliver_count = %d, want 2", got)
		}
		if got := rows[2].GetValues()[3].GetUint64Value(); got != 2 {
			t.Errorf("MAX_DELIVER _deliver_count = %d, want 2", got)
		}
		if got := rows[3].GetValues()[4].GetUint64Value(); got != 2 {
			t.Errorf("MAX_DEFER _defer_count = %d, want 2", got)
		}

		// REDRIVE term_ev (seq=2) and ACK -> replaces existing record for same _event_id (still 1 row).
		termEvID := string(cl.queryNotRecorded(t, "", "SELECT _event_id FROM completed_events(w) WHERE _seq = 2")[0].GetValues()[0].GetUuidValue())
		cl.emitIn(t, "", sqlStep("REDRIVE FROM dead_letters(w) WHERE _seq = 2"))
		cs.credit(t, 1)
		mRedrive := cs.next(t)
		advance(time.Second)
		g.settleOK(t, ackAction(mRedrive.GetReceipt()))
		replaced := cl.queryNotRecorded(t, "", "SELECT _event_id, _outcome, _redrive_count, _last_error FROM completed_events(w) WHERE _event_id = UUID '"+termEvID+"'")
		if len(replaced) != 1 {
			t.Fatalf("after REDRIVE+ACK, got %d rows for _event_id %s, want 1", len(replaced), termEvID)
		}
		rv := replaced[0].GetValues()
		if rv[1].GetStringValue() != "ACK" || rv[2].GetUint64Value() != 1 || rv[3].GetStringValue() != "bad" {
			t.Errorf("after REDRIVE+ACK row = %v, want (ACK, redrive=1, last_error=bad)", rv)
		}

		// Forward & backward pagination (key-ordered vs heap) across QueryPage and read-only ExecuteTx
		// before completed_max_age = '0 seconds' drains the records.
		for _, tc := range []struct {
			sql  string
			want []string
		}{
			{"SELECT _seq FROM completed_events(w) ORDER BY _completed_at ASC", []string{"1", "3", "4", "2"}},
			{"SELECT _seq FROM completed_events(w) ORDER BY _completed_at DESC", []string{"2", "4", "3", "1"}},
			{"SELECT _seq FROM completed_events(w) ORDER BY _event_id ASC", nil},
			{"SELECT _seq FROM completed_events(w) ORDER BY _deliver_count DESC, _completed_at ASC", nil},
		} {
			want := tc.want
			if want == nil {
				for _, r := range cl.queryNotRecorded(t, "", tc.sql) {
					want = append(want, formatVal(r.GetValues()[0]))
				}
				if len(want) != 4 {
					t.Fatalf("%s returned %d rows, want 4: %v", tc.sql, len(want), want)
				}
			}
			completedWalk(t, cl, "", tc.sql, 2).check(t, "Query "+tc.sql, want)
			completedWalkTx(t, cl, "", tc.sql, 2).check(t, "ReadOnlyTx "+tc.sql, want)
		}

		// completed_max_age = '0 seconds' stops recording new terminal events.
		cl.execDDL(t, sqlStep("ALTER CONSUMER w SET (completed_max_age = '0 seconds')"))
		cl.emitIn(t, "", emitStep("after_zero"))
		cs.credit(t, 1)
		mZero := cs.next(t)
		g.settleOK(t, ackAction(mZero.GetReceipt()))
		if r := cl.queryNotRecorded(t, "", "SELECT _seq FROM completed_events(w) WHERE _seq = 5"); len(r) != 0 {
			t.Errorf("completed_max_age = '0 seconds' still recorded seq=5: %v", r)
		}

		// Queue and Schedule completion records.
		cl.emitIn(t, "", sqlStep("EMIT INTO gq (type, payload) VALUES ('q1', X'')"))
		qs := g.consume(t, "gq")
		qs.credit(t, 1)
		qm := qs.next(t)
		g.settleOK(t, ackAction(qm.GetReceipt()))
		if r := cl.queryNotRecorded(t, "", "SELECT _outcome FROM completed_events(gq)"); len(r) != 1 || r[0].GetValues()[0].GetStringValue() != "ACK" {
			t.Errorf("completed_events(gq) = %v, want [ACK]", r)
		}

		cl.emitIn(t, "", sqlStep("TRIGGER SCHEDULE sc"))
		scs := g.consume(t, "sc")
		scs.credit(t, 1)
		sm := scs.next(t)
		g.settleOK(t, ackAction(sm.GetReceipt()))
		if r := cl.queryNotRecorded(t, "", "SELECT _outcome FROM completed_events(sc)"); len(r) != 1 || r[0].GetValues()[0].GetStringValue() != "ACK" {
			t.Errorf("completed_events(sc) = %v, want [ACK]", r)
		}

		// TENANT KEY Consumer/Queue, CROSS TENANT, and EXCLUDING FENCED.
		cl.emitIn(t, "acme", sqlStep("EMIT INTO tjobs (type, payload) VALUES ('a1', X'')"))
		cl.emitIn(t, "beta", sqlStep("EMIT INTO tjobs (type, payload) VALUES ('b1', X'')"))
		for _, tn := range []string{"acme", "beta"} {
			ts := g.consumeFor(t, "tw", tn)
			ts.credit(t, 1)
			g.settleOK(t, ackAction(ts.next(t).GetReceipt()))
		}
		cl.checkQueryIn(t, "", "CROSS TENANT SELECT ws, _outcome FROM completed_events(tw) ORDER BY ws", []*osmiav1.Column{wsColumn, completedGlobalColumns[3]}, []*osmiav1.Row{
			values(stringValue("acme"), stringValue("ACK")),
			values(stringValue("beta"), stringValue("ACK")),
		}, true)
		const byIDSQL = "CROSS TENANT EXCLUDING FENCED SELECT ws FROM completed_events(tw) WHERE _event_id = $p1"
		eventIDs := map[string]*osmiav1.Value{}
		for _, tn := range []string{"acme", "beta"} {
			eventIDs[tn] = cl.queryNotRecorded(t, tn, "SELECT _event_id FROM completed_events(tw)")[0].GetValues()[0]
		}
		if out := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
			Tenant:     tenantKey("beta"),
			FenceToken: fenceToken("beta"),
			Steps:      []*osmiav1.SqlStep{sqlStep("FENCE TENANT")},
		}); out.code != 0 {
			t.Fatalf("FENCE TENANT beta failed: %s", out)
		}
		fenceClient{cl}.wantCrossFenced(t, "CROSS TENANT SELECT ws FROM completed_events(tw)", "beta")
		cl.checkQueryIn(t, "", "CROSS TENANT EXCLUDING FENCED SELECT ws FROM completed_events(tw)", []*osmiav1.Column{wsColumn}, []*osmiav1.Row{values(stringValue("acme"))}, true)
		cl.checkQueryParamsIn(t, "", byIDSQL, []*osmiav1.Value{eventIDs["acme"]}, []*osmiav1.Column{wsColumn}, []*osmiav1.Row{values(stringValue("acme"))}, true)
		cl.checkQueryParamsIn(t, "", byIDSQL, []*osmiav1.Value{eventIDs["beta"]}, []*osmiav1.Column{wsColumn}, nil, true)
		cl.checkQueryIn(t, "", "CROSS TENANT SELECT ws FROM completed_events(tw) WHERE ws = 'acme'", []*osmiav1.Column{wsColumn}, []*osmiav1.Row{values(stringValue("acme"))}, true)
		cl.checkQueryIn(t, "", "EXPLAIN CROSS TENANT SELECT ws FROM completed_events(tw) WHERE ws = 'acme'", explainColumns, []*osmiav1.Row{completedExplainRow("CONSUMER", "tw", nil, "ws")}, true)

		// EXPLAIN output (unpaginated and paginated key_ordered true vs false).
		cl.checkQueryIn(t, "", "EXPLAIN SELECT * FROM completed_events(w)", explainColumns, []*osmiav1.Row{completedExplainRow("CONSUMER", "w", nil)}, true)
		cl.checkQueryIn(t, "", "EXPLAIN SELECT * FROM completed_events(gq) WHERE _event_id = UUID '"+termEvID+"'", explainColumns, []*osmiav1.Row{completedExplainRow("QUEUE", "gq", nil, "_event_id")}, true)
		cl.checkQueryIn(t, "", "EXPLAIN SELECT * FROM completed_events(sc) WHERE _completed_at >= NOW() - INTERVAL '1 hour'", explainColumns, []*osmiav1.Row{completedExplainRow("SCHEDULE", "sc", nil, "_completed_at")}, true)
		tTrue, tFalse := true, false
		for _, tc := range []struct {
			sql     string
			ordered *bool
		}{
			{"SELECT _seq FROM completed_events(w) ORDER BY _completed_at", &tTrue},
			{"SELECT _seq FROM completed_events(w) ORDER BY _completed_at DESC", &tTrue},
			{"SELECT _seq FROM completed_events(w) ORDER BY _completed_at ASC, _event_id ASC", &tTrue},
			{"SELECT _seq FROM completed_events(w) ORDER BY _completed_at ASC, _event_id DESC", &tFalse},
			{"SELECT _seq FROM completed_events(w) ORDER BY _event_id", &tFalse},
			{"SELECT _seq FROM completed_events(w) ORDER BY _deliver_count", &tFalse},
		} {
			out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: "EXPLAIN " + tc.sql, PageSize: 2})
			if out.code != 0 {
				t.Fatalf("EXPLAIN %s: %v", tc.sql, out)
			}
			checkRowSet(t, "EXPLAIN "+tc.sql, res.GetColumns(), res.GetRows(), explainColumns, []*osmiav1.Row{completedExplainRow("CONSUMER", "w", tc.ordered)}, true)
		}

		// Read-only boundary, target kinds, and partition validation.
		cl.execDDL(t, sqlStep("CREATE TABLE tbl (id INT64, PRIMARY KEY (id))"))
		for _, sql := range []string{
			"SELECT * FROM completed_events(w)",
			"EXPLAIN INSERT INTO tbl (id) SELECT _seq FROM completed_events(w)",
		} {
			if strings.HasPrefix(sql, "EXPLAIN ") {
				cl.queryFailsIn(t, "", sql, invalidRequest)
				checkFailure(t, "read_only EXPLAIN write "+sql, cl.executeTx(t, readOnlyIn("", sqlStep(sql))), stepFailure(invalidRequest, 1))
				continue
			}
			checkFailure(t, "writable batch "+sql, cl.executeTx(t, sqlBatch(sql)), stepFailure(invalidRequest, 1))
			dry := sqlBatch(sql)
			dry.DryRun = true
			checkFailure(t, "dry_run batch "+sql, cl.executeTx(t, dry), stepFailure(invalidRequest, 1))
		}
		cl.queryFailsIn(t, "", "SELECT * FROM completed_events(tbl)", invalidRequest)
		cl.queryFailsIn(t, "", "SELECT * FROM completed_events(jobs)", invalidRequest)
		cl.queryFailsIn(t, "", "SELECT * FROM completed_events(missing)", notFoundOf("CONSUMER", "public.missing"))
		cl.queryFailsIn(t, "acme", "SELECT nope FROM completed_events(tw) AS x", notFoundOf("COLUMN", "public.tw.nope"))
		cl.queryFailsIn(t, "acme", "SELECT x.nope FROM completed_events(tw) AS x", notFoundOf("COLUMN", "public.tw.nope"))
		cl.queryFailsIn(t, "", "SELECT * FROM completed_events(tw)", invalidRequest)
		cl.queryFailsIn(t, "acme", "SELECT * FROM completed_events(w)", invalidRequest)
		cl.queryFailsIn(t, "", "CROSS TENANT SELECT * FROM completed_events(w)", invalidRequest)
		if out, _ := queryPage(t, cl, &osmiav1.QueryRequest{Sql: "CROSS TENANT SELECT _seq FROM completed_events(tw) ORDER BY _completed_at", PageSize: 2}); out.reason != "INVALID_REQUEST" {
			t.Errorf("paginated CROSS TENANT = %v, want INVALID_REQUEST", out)
		}
	}))
}

func completedWalk(t *testing.T, cl *client, tenant, sql string, size uint32) pageWalk {
	t.Helper()
	return walkUint64(t, sql, func(tok string) ([]*osmiav1.Row, string, string) {
		res := queryPageNotRecorded(t, cl, &osmiav1.QueryRequest{Sql: sql, Tenant: tenantKey(tenant), PageSize: size, PageToken: tok})
		return res.GetRows(), res.GetNextPageToken(), res.GetPrevPageToken()
	})
}

func completedWalkTx(t *testing.T, cl *client, tenant, sql string, size uint32) pageWalk {
	t.Helper()
	return walkUint64(t, sql, func(tok string) ([]*osmiav1.Row, string, string) {
		res, err := cl.rawTx(t.Context(), readOnlyIn(tenant, pageStep(sql, size, tok)))
		if err != nil {
			t.Fatalf("the read-only ExecuteTx of %s with the page_token %q: %v", sql, tok, err)
		}
		r := res.GetResults()[0]
		return r.GetRows().GetRows(), r.GetNextPageToken(), r.GetPrevPageToken()
	})
}

func walkUint64(t *testing.T, sql string, page func(tok string) (rows []*osmiav1.Row, next, prev string)) pageWalk {
	t.Helper()
	rowVals := func(rows []*osmiav1.Row) []string {
		out := make([]string, len(rows))
		for i, r := range rows {
			out[i] = formatVal(r.GetValues()[0])
		}
		return out
	}
	var w pageWalk
	var last []string
	var prev string
	for i, tok := 0, ""; ; i++ {
		rows, next, p := page(tok)
		if i == 0 && p != "" {
			t.Errorf("the first page of %s has a prev_page_token", sql)
		}
		last = rowVals(rows)
		w.forward = append(w.forward, last...)
		prev = p
		if next == "" {
			break
		}
		tok = next
	}
	pages := [][]string{last}
	for tok := prev; tok != ""; {
		rows, next, p := page(tok)
		if next == "" {
			t.Errorf("a page of %s back from the last has no next_page_token", sql)
		}
		pages = append(pages, rowVals(rows))
		tok = p
	}
	for i := len(pages) - 1; i >= 0; i-- {
		w.backward = append(w.backward, pages[i]...)
	}
	return w
}

func formatVal(v *osmiav1.Value) string {
	if k, ok := v.GetKind().(*osmiav1.Value_Uint64Value); ok {
		return strconv.FormatUint(k.Uint64Value, 10)
	}
	return v.String()
}

func TestCompletedEventsSQLAuthModesAndBoundJWT(t *testing.T) {
	parallel(t)
	e := newJWTMatrixEnv(t)
	if err := execCatalogErr(t, e.admin,
		"CREATE STREAM gs (k INT64)",
		"CREATE CONSUMER gc ON gs",
		"CREATE QUEUE gq (k INT64)",
		"CREATE SCHEDULE gsc WITH (cron = '0 0 * * *')",
		"CREATE STREAM ts (ws public.tk_string, k INT64) TENANT KEY (ws)",
		"CREATE CONSUMER tc ON ts",
		"CREATE QUEUE tq (ws public.tk_string, k INT64) TENANT KEY (ws)",
	); err != nil {
		t.Fatalf("setup schema: %v", err)
	}

	selOnly := e.newBoundJWTClient(t, "sel", jwtMatrixID0, "sub-sel", nil,
		"GRANT SELECT ON CONSUMER public.gc TO %s",
		"GRANT SELECT ON QUEUE public.gq TO %s",
		"GRANT SELECT ON SCHEDULE public.gsc TO %s",
		"GRANT SELECT ON CONSUMER public.tc TO %s",
		"GRANT SELECT ON QUEUE public.tq TO %s",
	)
	// Bound JWT can read its own tenant (Mode 1), denied on ws-1 and CROSS TENANT (Mode 3).
	for _, q := range []string{"SELECT * FROM completed_events(tc)", "SELECT * FROM completed_events(tq)"} {
		assertOK(t, "bound JWT own tenant "+q, drainQueryErr(t, selOnly.client, &osmiav1.QueryRequest{Tenant: jwtMatrixTK0(jwtMatrixID0), Sql: q}))
		assertPermDenied(t, "bound JWT other tenant "+q, drainQueryErr(t, selOnly.client, &osmiav1.QueryRequest{Tenant: jwtMatrixTK0(jwtMatrixID1), Sql: q}))
		assertInvalidReq(t, "bound JWT CROSS TENANT "+q, drainQueryErr(t, selOnly.client, &osmiav1.QueryRequest{Tenant: jwtMatrixTK0(jwtMatrixID0), Sql: "CROSS TENANT " + q}))
	}

	// Unbound bearer callers for Mode 1, Mode 2, and Mode 3.
	unboundSelTok, unboundSelSum := makeBearerToken(t)
	unboundAnySelTok, unboundAnySelSum := makeBearerToken(t)
	unboundCrossOnlyTok, unboundCrossOnlySum := makeBearerToken(t)
	unboundBothTok, unboundBothSum := makeBearerToken(t)
	if err := execCatalogErr(t, e.admin,
		"CREATE ROLE r_ce_sel",
		"GRANT SELECT ON CONSUMER public.gc TO r_ce_sel",
		"GRANT SELECT ON QUEUE public.gq TO r_ce_sel",
		"GRANT SELECT ON SCHEDULE public.gsc TO r_ce_sel",
		"GRANT SELECT ON CONSUMER public.tc TO r_ce_sel",
		"GRANT SELECT ON QUEUE public.tq TO r_ce_sel",
		"CREATE TOKEN tok_ce_sel WITH (role = 'r_ce_sel', sha256 = '"+unboundSelSum+"')",
		"CREATE ROLE r_ce_any_sel",
		"GRANT ANY TENANT ON TENANT TYPE public.tk_string TO r_ce_any_sel",
		"GRANT SELECT ON CONSUMER public.tc TO r_ce_any_sel",
		"GRANT SELECT ON QUEUE public.tq TO r_ce_any_sel",
		"CREATE TOKEN tok_ce_any_sel WITH (role = 'r_ce_any_sel', sha256 = '"+unboundAnySelSum+"')",
		"CREATE ROLE r_ce_cross_only",
		"GRANT CROSS TENANT SELECT ON TENANT TYPE public.tk_string TO r_ce_cross_only",
		"CREATE TOKEN tok_ce_cross_only WITH (role = 'r_ce_cross_only', sha256 = '"+unboundCrossOnlySum+"')",
		"CREATE ROLE r_ce_both",
		"GRANT SELECT ON CONSUMER public.tc TO r_ce_both",
		"GRANT SELECT ON QUEUE public.tq TO r_ce_both",
		"GRANT CROSS TENANT SELECT ON TENANT TYPE public.tk_string TO r_ce_both",
		"CREATE TOKEN tok_ce_both WITH (role = 'r_ce_both', sha256 = '"+unboundBothSum+"')",
	); err != nil {
		t.Fatalf("setup unbound roles: %v", err)
	}
	unboundSel := newBearerClient(t, e.s, unboundSelTok)
	unboundAnySel := newBearerClient(t, e.s, unboundAnySelTok)
	unboundCrossOnly := newBearerClient(t, e.s, unboundCrossOnlyTok)
	unboundBoth := newBearerClient(t, e.s, unboundBothTok)

	// Mode 2 (global targets): SELECT allows, CROSS TENANT SELECT alone denies.
	for _, q := range []string{"SELECT * FROM completed_events(gc)", "SELECT * FROM completed_events(gq)", "SELECT * FROM completed_events(gsc)"} {
		assertOK(t, "mode2 sel "+q, drainQueryErr(t, unboundSel, &osmiav1.QueryRequest{Sql: q}))
		assertPermDenied(t, "mode2 cross_only "+q, drainQueryErr(t, unboundCrossOnly, &osmiav1.QueryRequest{Sql: q}))
	}
	// Mode 1 (single-tenant) & Mode 3 (CROSS TENANT):
	for _, name := range []string{"tc", "tq"} {
		assertPermDenied(t, "mode1 sel without ANY TENANT "+name, drainQueryErr(t, unboundSel, &osmiav1.QueryRequest{Tenant: jwtMatrixTK0(jwtMatrixID0), Sql: "SELECT * FROM completed_events(" + name + ")"}))
		assertOK(t, "mode1 any+sel "+name, drainQueryErr(t, unboundAnySel, &osmiav1.QueryRequest{Tenant: jwtMatrixTK0(jwtMatrixID0), Sql: "SELECT * FROM completed_events(" + name + ")"}))
		assertPermDenied(t, "mode1 cross_only "+name, drainQueryErr(t, unboundCrossOnly, &osmiav1.QueryRequest{Tenant: jwtMatrixTK0(jwtMatrixID0), Sql: "SELECT * FROM completed_events(" + name + ")"}))
		assertPermDenied(t, "mode3 sel_only "+name, drainQueryErr(t, unboundSel, &osmiav1.QueryRequest{Sql: "CROSS TENANT SELECT * FROM completed_events(" + name + ")"}))
		assertPermDenied(t, "mode3 any+sel "+name, drainQueryErr(t, unboundAnySel, &osmiav1.QueryRequest{Sql: "CROSS TENANT SELECT * FROM completed_events(" + name + ")"}))
		assertPermDenied(t, "mode3 cross_only "+name, drainQueryErr(t, unboundCrossOnly, &osmiav1.QueryRequest{Sql: "CROSS TENANT SELECT * FROM completed_events(" + name + ")"}))
		assertOK(t, "mode3 both "+name, drainQueryErr(t, unboundBoth, &osmiav1.QueryRequest{Sql: "CROSS TENANT SELECT * FROM completed_events(" + name + ")"}))
	}
}
