package conformance

import (
	"fmt"
	"testing"
	"time"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

// TestDiskFullCompletedSettlementsCancelExtend verifies DISK_FULL admission
// for standalone CANCEL (RECEIPT and NAMED on stream and queue), standalone
// ACK/NAK/DEFER/TERM (enforcing idempotency_ttl <= 1h), DatabaseService.Extend
// (delivery and scheduled), and ack_wait expiration (MAX_DELIVER into the DLQ),
// while space-growing writes and point DELETE fail with DISK_FULL.
func TestDiskFullCompletedSettlementsCancelExtend(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	recordServerConfig(t, configSingleNode)
	p, control := startControlled(t, []string{"--listen", listenAnyPort, "--data-dir", dir})
	control(`{"op":"clock","name":"` + faultOSClock + `","set":"` + clockStart + `"}`)
	control(`{"op":"resume"}`)
	s := awaitServer(t, p)
	cl := newClient(t, s, entryGRPC)

	cl.execDDL(t,
		sqlStep("CREATE TABLE t (id INT64, v INT64, PRIMARY KEY (id))"),
		sqlStep("CREATE STREAM s (label STRING)"),
		sqlStep("CREATE CONSUMER c ON s SET ack_wait = 10s, max_deliver = 2"),
		sqlStep("CREATE CONSUMER c_exp ON s SET ack_wait = 10s, max_deliver = 1"),
		sqlStep("CREATE QUEUE q (label STRING) SET ack_wait = 10s, max_deliver = 2"),
	)
	if out := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{sqlStep("INSERT INTO t (id, v) VALUES (1, 10)")},
	}); out.code != 0 {
		t.Fatalf("seed INSERT: %s", out)
	}
	// Emit 6 visible events for ACK, NAK, DEFER, TERM, ack_wait expiry, and Extend(delivery).
	if out := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{
			sqlStep("EMIT INTO s (label) VALUES ('ack')"),
			sqlStep("EMIT INTO s (label) VALUES ('nak')"),
			sqlStep("EMIT INTO s (label) VALUES ('defer')"),
			sqlStep("EMIT INTO s (label) VALUES ('term')"),
			sqlStep("EMIT INTO s (label) VALUES ('expire')"),
			sqlStep("EMIT INTO s (label) VALUES ('ext')"),
		},
	}); out.code != 0 {
		t.Fatalf("seed visible EMIT: %s", out)
	}
	// Emit scheduled events for all four CANCEL combinations (RECEIPT/NAMED x stream/queue) and Extend(scheduled).
	schedRes := cl.emitIn(t, "",
		sqlStep("EMIT INTO s (label) VALUES ('cancel-s-rcpt') VISIBLE AFTER 1m RETURNING _receipt"),
		sqlStep("EMIT INTO s (label) VALUES ('cancel-s-named') VISIBLE AFTER 1m NAMED 's-named' RETURNING _receipt"),
		sqlStep("EMIT INTO s (label) VALUES ('ext-s') VISIBLE AFTER 1m NAMED 's-ext' RETURNING _receipt"),
		sqlStep("EMIT INTO q (label) VALUES ('cancel-q-rcpt') VISIBLE AFTER 1m RETURNING _receipt"),
		sqlStep("EMIT INTO q (label) VALUES ('cancel-q-named') VISIBLE AFTER 1m NAMED 'q-named' RETURNING _receipt"),
	)
	cancelStreamReceipt := schedRes[0].GetRows().GetRows()[0].GetValues()[0].GetStringValue()
	extendSchedReceipt := schedRes[2].GetRows().GetRows()[0].GetValues()[0].GetStringValue()
	cancelQueueReceipt := schedRes[3].GetRows().GetRows()[0].GetValues()[0].GetStringValue()

	cs := cl.consume(t, "c")
	cs.credit(t, 6)
	delivered := map[string]*osmiav1.DeliveredMessage{}
	for _, m := range cs.take(t, 6) {
		delivered[deliveredValue(m, "label").GetStringValue()] = m
	}
	csExp := cl.consume(t, "c_exp")
	csExp.credit(t, 6)
	var expMsg *osmiav1.DeliveredMessage
	for _, m := range csExp.take(t, 6) {
		if deliveredValue(m, "label").GetStringValue() == "expire" {
			expMsg = m
			continue
		}
		if out := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
			Steps: []*osmiav1.SqlStep{sqlStep("ACK ON c_exp $p1", stringValue(m.GetReceipt()))},
		}); out.code != 0 {
			t.Fatalf("seed ACK on c_exp: %s", out)
		}
	}
	if expMsg == nil {
		t.Fatal("did not receive 'expire' message on c_exp")
	}

	// Enter DISK_FULL.
	stopBytes := uint64(gauge(t, s, "osmia_disk_write_stop_bytes"))
	if stopBytes == 0 {
		t.Fatal("osmia_disk_write_stop_bytes = 0 on durable server")
	}
	control(fmt.Sprintf(`{"op":"space","name":"disk_space","mode":"avail","avail_bytes":%d}`, stopBytes/2))

	// Space-growing writes and point DELETE fail with DISK_FULL.
	for name, req := range map[string]*osmiav1.ExecuteTxRequest{
		"insert":       {Steps: []*osmiav1.SqlStep{sqlStep("INSERT INTO t (id, v) VALUES (2, 20)")}},
		"emit":         {Steps: []*osmiav1.SqlStep{sqlStep("EMIT INTO s (label) VALUES ('blocked')")}},
		"point_delete": {Steps: []*osmiav1.SqlStep{sqlStep("DELETE FROM t WHERE id = 1")}},
		"ack_ttl_over": {
			IdempotencyKey: "ack-over-1h",
			IdempotencyTtl: durationpb.New(2 * time.Hour),
			Steps:          []*osmiav1.SqlStep{sqlStep("ACK ON c $p1", stringValue(delivered["ack"].GetReceipt()))},
		},
		"cancel_ttl_over": {
			IdempotencyKey: "cancel-over-1h",
			IdempotencyTtl: durationpb.New(2 * time.Hour),
			Steps:          []*osmiav1.SqlStep{sqlStep("CANCEL ON s RECEIPT $p1", stringValue(cancelStreamReceipt))},
		},
	} {
		if out := cl.executeTx(t, req); out.reason != "DISK_FULL" {
			t.Errorf("%s during DISK_FULL = %s, want DISK_FULL", name, out)
		}
	}

	// Standalone ACK (with idempotency_ttl <= 1h), NAK, DEFER, TERM succeed during DISK_FULL.
	ackReq := &osmiav1.ExecuteTxRequest{
		IdempotencyKey: "ack-ok-1h",
		IdempotencyTtl: durationpb.New(time.Hour),
		Steps:          []*osmiav1.SqlStep{sqlStep("ACK ON c $p1", stringValue(delivered["ack"].GetReceipt()))},
	}
	if out := cl.executeTx(t, ackReq); out.code != 0 {
		t.Fatalf("standalone ACK with ttl=1h during DISK_FULL failed: %s", out)
	}
	if out := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{sqlStep("NAK ON c $p1 DELAY 1h REASON 'nak-err'", stringValue(delivered["nak"].GetReceipt()))},
	}); out.code != 0 {
		t.Fatalf("standalone NAK during DISK_FULL failed: %s", out)
	}
	if out := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{sqlStep("DEFER ON c $p1 DELAY 1h REASON 'defer-err'", stringValue(delivered["defer"].GetReceipt()))},
	}); out.code != 0 {
		t.Fatalf("standalone DEFER during DISK_FULL failed: %s", out)
	}
	if out := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{sqlStep("TERM ON c $p1 REASON 'term-err'", stringValue(delivered["term"].GetReceipt()))},
	}); out.code != 0 {
		t.Fatalf("standalone TERM during DISK_FULL failed: %s", out)
	}

	// All four standalone CANCEL combinations (stream/queue x RECEIPT/NAMED) succeed during DISK_FULL.
	if out := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{sqlStep("CANCEL ON s RECEIPT $p1", stringValue(cancelStreamReceipt))},
	}); out.code != 0 {
		t.Fatalf("standalone CANCEL ON stream RECEIPT during DISK_FULL failed: %s", out)
	}
	if out := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{sqlStep("CANCEL ON s NAMED 's-named'")},
	}); out.code != 0 {
		t.Fatalf("standalone CANCEL ON stream NAMED during DISK_FULL failed: %s", out)
	}
	if out := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{sqlStep("CANCEL ON q RECEIPT $p1", stringValue(cancelQueueReceipt))},
	}); out.code != 0 {
		t.Fatalf("standalone CANCEL ON queue RECEIPT during DISK_FULL failed: %s", out)
	}
	if out := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{sqlStep("CANCEL ON q NAMED 'q-named'")},
	}); out.code != 0 {
		t.Fatalf("standalone CANCEL ON queue NAMED during DISK_FULL failed: %s", out)
	}

	// Extend for both delivery and scheduled succeeds during DISK_FULL.
	if out := cl.extend(t, &osmiav1.ExtendRequest{
		Target:  &osmiav1.ExtendRequest_Delivery{Delivery: "c"},
		Receipt: delivered["ext"].GetReceipt(),
	}); out.code != 0 {
		t.Fatalf("Extend(delivery) during DISK_FULL failed: %s", out)
	}
	if out := cl.extend(t, &osmiav1.ExtendRequest{
		Target:  &osmiav1.ExtendRequest_Scheduled{Scheduled: "s"},
		Receipt: extendSchedReceipt,
	}); out.code != 0 {
		t.Fatalf("Extend(scheduled) during DISK_FULL failed: %s", out)
	}

	// Advance past ack_wait while still in DISK_FULL so 'expire' transitions to MAX_DELIVER
	// in dead_letters(c_exp), while 'ext' (extended at t=0s and t=6s) stays inflight past t=12s.
	advanceClock(control, 6*time.Second)
	if out := cl.extend(t, &osmiav1.ExtendRequest{
		Target:  &osmiav1.ExtendRequest_Delivery{Delivery: "c"},
		Receipt: delivered["ext"].GetReceipt(),
	}); out.code != 0 {
		t.Fatalf("second Extend(delivery) during DISK_FULL failed: %s", out)
	}
	advanceClock(control, 6*time.Second)

	dlqCols := []*osmiav1.Column{
		{Name: "_seq", Type: "UINT64"},
		{Name: "_dead_letter_reason", Type: "STRING"},
		{Name: "_deliver_count", Type: "UINT64"},
		{Name: "_defer_count", Type: "UINT64"},
		{Name: "_redrive_count", Type: "UINT64"},
		{Name: "_last_error", Type: "Nullable(STRING)"},
	}
	wantDLQRows := []*osmiav1.Row{
		values(uint64Value(4), stringValue("TERM"), uint64Value(1), uint64Value(0), uint64Value(0), stringValue("term-err")),
	}
	wantExpDLQRows := []*osmiav1.Row{
		values(uint64Value(5), stringValue("MAX_DELIVER"), uint64Value(1), uint64Value(0), uint64Value(0), nullValue()),
	}
	unsettledCols := []*osmiav1.Column{
		{Name: "_seq", Type: "UINT64"},
		{Name: "_state", Type: "STRING"},
		{Name: "_deliver_count", Type: "UINT64"},
		{Name: "_defer_count", Type: "UINT64"},
		{Name: "_last_error", Type: "Nullable(STRING)"},
	}
	wantUnsettledRows := []*osmiav1.Row{
		values(uint64Value(2), stringValue("RETRY_WAITING"), uint64Value(1), uint64Value(0), stringValue("nak-err")),
		values(uint64Value(3), stringValue("DEFERRED"), uint64Value(1), uint64Value(1), stringValue("defer-err")),
		values(uint64Value(5), stringValue("RETRY_WAITING"), uint64Value(1), uint64Value(0), nullValue()),
		values(uint64Value(6), stringValue("INFLIGHT"), uint64Value(1), uint64Value(0), nullValue()),
	}
	const dlqSQL = "SELECT _seq, _dead_letter_reason, _deliver_count, _defer_count, _redrive_count, _last_error FROM dead_letters(c) ORDER BY _seq"
	const dlqExpSQL = "SELECT _seq, _dead_letter_reason, _deliver_count, _defer_count, _redrive_count, _last_error FROM dead_letters(c_exp) WHERE _seq = 5"
	const unsettledSQL = "SELECT _seq, _state, _deliver_count, _defer_count, _last_error FROM unsettled_events(c) ORDER BY _seq"
	if !procrunner.Until(processLimit, func() bool {
		rows := cl.queryNotRecorded(t, "", dlqSQL)
		expRows := cl.queryNotRecorded(t, "", dlqExpSQL)
		if len(rows) == 1 && len(expRows) == 1 {
			return true
		}
		procrunner.WaitWallClockAdvance(t, 50*time.Millisecond)
		return false
	}) {
		t.Fatalf("dead_letters during DISK_FULL: c=%v c_exp=%v", cl.queryNotRecorded(t, "", dlqSQL), cl.queryNotRecorded(t, "", dlqExpSQL))
	}
	cl.checkQueryIn(t, "", dlqSQL, dlqCols, wantDLQRows, true)
	cl.checkQueryIn(t, "", dlqExpSQL, dlqCols, wantExpDLQRows, true)
	cl.checkQueryIn(t, "", unsettledSQL, unsettledCols, wantUnsettledRows, true)

	// Re-check replay of the admitted idempotency_key <= 1h during DISK_FULL.
	if out, res := cl.executeTxResponse(t, ackReq); out.code != 0 || !res.GetReplayed() {
		t.Errorf("ACK replay with ttl=1h during DISK_FULL = (%s, replayed=%v), want ok replayed=true", out, res.GetReplayed())
	}

	// Verify scheduled cancels left zero scheduled events for s-ext only.
	schedRows := cl.queryNotRecorded(t, "", "SELECT label FROM scheduled_events(s)")
	if len(schedRows) != 1 || schedRows[0].GetValues()[0].GetStringValue() != "ext-s" {
		t.Errorf("scheduled_events(s) after CANCEL = %v, want [ext-s]", schedRows)
	}
	if qSched := cl.queryNotRecorded(t, "", "SELECT label FROM scheduled_events(q)"); len(qSched) != 0 {
		t.Errorf("scheduled_events(q) after CANCEL RECEIPT/NAMED = %v, want empty", qSched)
	}

	csExp.close(t)
	cs.close(t)
	if code := s.stop(t); code != 0 {
		t.Fatalf("server exited with %d, want 0", code)
	}

	// Restart from disk and verify dead_letters and unsettled_events survived deterministically.
	p2, control2 := startControlled(t, []string{"--listen", listenAnyPort, "--data-dir", dir})
	control2(`{"op":"clock","name":"` + faultOSClock + `","set":"` + clockStart + `"}`)
	control2(`{"op":"resume"}`)
	s2 := awaitServer(t, p2)
	cl2 := newClient(t, s2, entryGRPC)
	cl2.checkQueryIn(t, "", dlqSQL, dlqCols, wantDLQRows, true)
	cl2.checkQueryIn(t, "", dlqExpSQL, dlqCols, wantExpDLQRows, true)
	cl2.checkQueryIn(t, "", unsettledSQL, unsettledCols, wantUnsettledRows, true)
	if code := s2.stop(t); code != 0 {
		t.Fatalf("restarted server exited with %d, want 0", code)
	}
}
