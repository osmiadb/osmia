package harness

import (
	"errors"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/protobuf/types/known/timestamppb"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

func strPtr(s string) *string { return &s }
func intPtr(n int64) *int64   { return &n }

// keptWalk returns a read_only Transaction of ev_q of the tenant tenant-0
// that keeps the rules: a waiting event of the key k, an event in process
// of the key k, a deferred event with no key and a link to the row 7 of ap,
// and an event in process of the key j whose link names no row.
func keptWalk() *WalkRecord {
	rows := []UnsettledRow{
		{Seq: 1, State: StatePending, Key: strPtr("k"), Visible: true, HasLink: true},
		{Seq: 2, State: StateInflight, Key: strPtr("j"), Delivered: true, Due: intPtr(50), DeliverCount: 1, Visible: true, HasLink: true, LK: intPtr(9)},
		{Seq: 3, State: StateDeferred, Delivered: true, Due: intPtr(40), DeliverCount: 2, DeferCount: 1, Visible: true, HasLink: true, LK: intPtr(7), LinkW: strPtr("w7")},
		{Seq: 4, State: StatePending, Key: strPtr("j"), Visible: true, HasLink: true},
	}
	pick := func(keep func(UnsettledRow) bool) []UnsettledRow {
		var out []UnsettledRow
		for _, r := range rows {
			if keep(r) {
				out = append(out, r)
			}
		}
		return out
	}
	inProcess := pick(func(r UnsettledRow) bool { return r.State != StatePending })
	inProcess[0], inProcess[1] = inProcess[1], inProcess[0]
	return &WalkRecord{
		Target: queueName, Tenant: firstTenant, Method: MethodTransaction, Outcome: OK,
		Paths: []WalkPath{
			{Path: PathEventSeq, Pages: 2, Rows: rows},
			{Path: PathDeliveryState, Pages: 1, Rows: inProcess},
			{Path: PathOrderingKey, Key: "j", Pages: 1, Rows: pick(func(r UnsettledRow) bool { return r.Key != nil && *r.Key == "j" })},
		},
		Links: map[int64]*string{7: strPtr("w7"), 9: nil},
	}
}

// walkViolations returns the violations of the checks of the read w, which
// ends at the record 1 of the Consumers, and the history w.
func walkViolations(t *testing.T, w *WalkRecord) ([]Violation, *consumerHistory) {
	t.Helper()
	h := newConsumerHistory(t)
	h.c.consumes = append(h.c.consumes, ConsumeRecord{Index: 0, Kind: ConsumeWalk, Consumer: w.Target, Walk: w})
	return h.violations(), h
}

// A read of unsettled_events() that keeps the rules gives no violation, and
// its scenes.
func TestTheChecksOfTheUnsettledEventsFindNoViolationInAReadThatKeepsTheRules(t *testing.T) {
	vs, h := walkViolations(t, keptWalk())
	if len(vs) > 0 {
		t.Fatalf("the checks report %v", vs)
	}
	for _, name := range []string{SceneUnsettledTransactionPages, SceneUnsettledEventSeq, SceneUnsettledDeliveryState, SceneUnsettledOrderingKey, SceneUnsettledLink} {
		if h.c.consumers.scenes[name] != 1 {
			t.Errorf("the scene %s happened %d times, want 1", name, h.c.consumers.scenes[name])
		}
	}
}

// Each fault of a read of unsettled_events() is a violation of its rule.
func TestTheChecksOfTheUnsettledEventsReportTheFaultsOfARead(t *testing.T) {
	for _, tc := range []struct {
		name, invariant, want string
		change                func(w *WalkRecord)
	}{
		{"conflict", "TX-3", "failed with TX_CONFLICT", func(w *WalkRecord) {
			w.Outcome, w.Reason, w.Paths = Fail, "TX_CONFLICT", nil
		}},
		{"refused", "TX-3", "failed with INVALID_REQUEST", func(w *WalkRecord) {
			w.Outcome, w.Reason, w.Paths = Fail, "INVALID_REQUEST", nil
		}},
		{"internal", "TX-3", "(internal)", func(w *WalkRecord) {
			w.Outcome, w.Code, w.Paths = Fail, codeInternal, nil
		}},
		{"order of _seq", "TX-3", "out of the order of _seq", func(w *WalkRecord) {
			r := w.Paths[0].Rows
			r[0], r[1] = r[1], r[0]
		}},
		{"twice", "TX-3", "or twice", func(w *WalkRecord) {
			w.Paths[2].Rows = append(w.Paths[2].Rows, w.Paths[2].Rows[1])
		}},
		{"order of _due_at", "TX-3", "out of the order of _due_at", func(w *WalkRecord) {
			r := w.Paths[1].Rows
			r[0], r[1] = r[1], r[0]
		}},
		{"waiting event in process", "TX-3", "the path reads the events in process", func(w *WalkRecord) {
			w.Paths[1].Rows = append(w.Paths[1].Rows, w.Paths[0].Rows[0])
		}},
		{"other key", "TX-3", "of another ordering key", func(w *WalkRecord) {
			w.Paths[2].Key = "k"
		}},
		{"snapshot", "TX-3", "on one snapshot the event 3", func(w *WalkRecord) {
			w.Paths[1].Rows = w.Paths[1].Rows[1:]
		}},
		{"snapshot values", "TX-3", "on one snapshot the event 2", func(w *WalkRecord) {
			w.Paths[2].Rows[0].DeliverCount = 3
		}},
		{"link", "TX-3", `whose link el gives w "w8", and the row of ap on the snapshot`, func(w *WalkRecord) {
			w.Paths[0].Rows[2].LinkW = strPtr("w8")
		}},
		{"link of another table", "TX-3", `whose link el gives w "w8", and the row of sh_cfg on the snapshot`, func(w *WalkRecord) {
			w.Target, w.Tenant = tpqQueue, ""
			w.Paths[0].Rows[2].LinkW = strPtr("w8")
		}},
		{"missing link", "TX-3", `whose link el gives w "w9"`, func(w *WalkRecord) {
			w.Paths[0].Rows[1].LinkW = strPtr("w9")
		}},
		{"link of no column", "TX-3", "whose link el gives w", func(w *WalkRecord) {
			w.Paths[0].Rows[0].LinkW = strPtr("w1")
		}},
		{"waiting delivered", "EV-2", "waits for a delivery, with a delivery", func(w *WalkRecord) {
			w.Paths[0].Rows[0].DeliverCount = 1
		}},
		{"in process undelivered", "EV-2", "is INFLIGHT, with a delivery (false)", func(w *WalkRecord) {
			for i := range w.Paths {
				for k := range w.Paths[i].Rows {
					if w.Paths[i].Rows[k].Seq == 2 {
						w.Paths[i].Rows[k].Delivered = false
					}
				}
			}
		}},
		{"state", "EV-2", `has the state "DONE"`, func(w *WalkRecord) {
			w.Paths = w.Paths[:1]
			w.Paths[0].Rows[0].State = "DONE"
		}},
		{"deferred", "EV-2", "is DEFERRED with no DEFER", func(w *WalkRecord) {
			for i := range w.Paths {
				for k := range w.Paths[i].Rows {
					if w.Paths[i].Rows[k].Seq == 3 {
						w.Paths[i].Rows[k].DeferCount = 0
					}
				}
			}
		}},
		{"max_deliver", "EV-2", "past the max_deliver 3", func(w *WalkRecord) {
			for i := range w.Paths {
				for k := range w.Paths[i].Rows {
					if w.Paths[i].Rows[k].Seq == 3 {
						w.Paths[i].Rows[k].DeliverCount = 4
					}
				}
			}
		}},
		{"visible", "EV-5", "is not visible yet", func(w *WalkRecord) {
			w.Paths = w.Paths[:1]
			w.Paths[0].Rows[3].Visible = false
		}},
		{"ordering key", "EV-6", "another event of its ordering key j in process", func(w *WalkRecord) {
			w.Paths = w.Paths[:1]
			w.Paths[0].Rows[3] = UnsettledRow{Seq: 4, State: StateRetryWaiting, Key: strPtr("j"), Delivered: true, Due: intPtr(60), DeliverCount: 1, Visible: true, HasLink: true}
		}},
		{"max_inflight_per_tenant", "EV-7", "4 events in process", func(w *WalkRecord) {
			w.Paths = w.Paths[:1]
			w.Paths[0].Rows[0] = UnsettledRow{Seq: 1, State: StateRetryWaiting, Key: strPtr("k"), Delivered: true, Due: intPtr(60), DeliverCount: 1, Visible: true, HasLink: true}
			w.Paths[0].Rows[3] = UnsettledRow{Seq: 4, State: StateInflight, Delivered: true, Due: intPtr(60), DeliverCount: 1, Visible: true, HasLink: true}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := keptWalk()
			tc.change(w)
			vs, _ := walkViolations(t, w)
			expectOnly(t, vs, tc.invariant, tc.want)
		})
	}
}

// The path DELIVERY_STATE of one snapshot returns each event once: an event
// that comes again with a later _due_at keeps the order of _due_at and _seq.
// A Query of several pages reads a snapshot for each page, so it can return
// an event again with a later _due_at, but not out of that order.
func TestTheChecksOfTheUnsettledEventsReportAnEventTwiceByItsDeadline(t *testing.T) {
	again := func(method string, pages int, due int64) *WalkRecord {
		w := keptWalk()
		w.Method, w.Paths = method, w.Paths[1:2]
		w.Paths[0].Pages = pages
		r := w.Paths[0].Rows[0]
		r.Due = intPtr(due)
		w.Paths[0].Rows = append(w.Paths[0].Rows, r)
		return w
	}
	for _, tc := range []struct {
		method string
		pages  int
	}{{MethodExecuteTx, 1}, {MethodTransaction, 2}, {MethodQuery, 1}} {
		vs, _ := walkViolations(t, again(tc.method, tc.pages, 60))
		expectOnly(t, vs, "TX-3", "the event 3 twice")
	}
	// Each page of a Query reads a later snapshot, where the event can have
	// a later _due_at.
	if vs, _ := walkViolations(t, again(MethodQuery, 2, 60)); len(vs) > 0 {
		t.Errorf("the checks report %v for an event that a later page of a Query returns with a later _due_at", vs)
	}
	vs, _ := walkViolations(t, again(MethodQuery, 2, 40))
	expectOnly(t, vs, "TX-3", "out of the order of _due_at and _seq")
}

// A read that a fault ended says nothing of the rules, a Query of a
// Consumer checks no limit of a Queue, and a read whose path stopped before
// its last page compares no path with another.
func TestTheChecksOfTheUnsettledEventsLeaveAReadThatSaysNothing(t *testing.T) {
	cut := keptWalk()
	cut.Outcome, cut.Reason, cut.Paths = Unknown, "", nil
	query := keptWalk()
	query.Method, query.Target = MethodQuery, cwFanName
	query.Paths = []WalkPath{query.Paths[0]}
	query.Paths[0].Rows[3] = UnsettledRow{Seq: 4, State: StateRetryWaiting, Key: strPtr("j"), Delivered: true, Due: intPtr(60), DeliverCount: 1, Visible: true, HasLink: true}
	truncated := keptWalk()
	truncated.Paths[0].Truncated, truncated.Paths[0].Rows = true, truncated.Paths[0].Rows[:1]
	for _, w := range []*WalkRecord{cut, query, truncated} {
		if vs, _ := walkViolations(t, w); len(vs) > 0 {
			t.Errorf("the checks report %v for a read that says nothing of the rules", vs)
		}
	}
}

// A read overlaps the deliveries and the settlements of the other workers,
// and the requests with ALTER STREAM or ALTER QUEUE.
func TestTheChecksOfTheUnsettledEventsCountTheOverlapsOfARead(t *testing.T) {
	alter := Op{ID: 0, Request: &Request{Method: MethodExecuteTx, Steps: []Step{{SQL: "ALTER QUEUE alt_ev_q SET (max_inflight = 2)"}}}, Invoked: 3, Ended: 9}
	h := newConsumerHistory(t, alter)
	w := keptWalk()
	w.Start = 5
	h.c.consumes = append(h.c.consumes,
		ConsumeRecord{Index: 0, At: 6, Worker: 2, Kind: ConsumeSettle},
		ConsumeRecord{Index: 1, At: 8, Worker: 1, Kind: ConsumeWalk, Walk: w},
	)
	if vs := h.violations(); len(vs) > 0 {
		t.Fatalf("the checks report %v", vs)
	}
	for _, name := range []string{SceneUnsettledOverlapsSettle, SceneUnsettledOverlapsAlter} {
		if h.c.consumers.scenes[name] != 1 {
			t.Errorf("the scene %s happened %d times, want 1", name, h.c.consumers.scenes[name])
		}
	}
	h = newConsumerHistory(t, Op{ID: 0, Request: alter.Request, Invoked: 0, Ended: 4})
	h.c.consumes = append(h.c.consumes,
		ConsumeRecord{Index: 0, At: 9, Worker: 2, Kind: ConsumeSettle},
		ConsumeRecord{Index: 1, At: 8, Worker: 1, Kind: ConsumeWalk, Walk: w},
	)
	_ = h.violations()
	for _, name := range []string{SceneUnsettledOverlapsSettle, SceneUnsettledOverlapsAlter} {
		if h.c.consumers.scenes[name] != 0 {
			t.Errorf("the scene %s happened %d times for a read that overlaps nothing, want 0", name, h.c.consumers.scenes[name])
		}
	}
}

// A request of the probes of the refusals fails with its reason, and the
// objectType and the objectName of its rule when it names them.
func TestTheChecksOfTheUnsettledEventsReportARefusalThatDiffers(t *testing.T) {
	for _, tc := range []struct {
		name string
		got  ProbeRecord
		want string
	}{
		{"matched", ProbeRecord{Outcome: Fail, Reason: "DEPENDENTS_EXIST", ObjectType: "COLUMN", ObjectName: "public.ev_tps.g"}, ""},
		{"unknown", ProbeRecord{Outcome: Unknown}, ""},
		{"success", ProbeRecord{Outcome: OK}, "which succeeded"},
		{"other reason", ProbeRecord{Outcome: Fail, Reason: "INVALID_REQUEST"}, "which failed with INVALID_REQUEST"},
		{"other object", ProbeRecord{Outcome: Fail, Reason: "DEPENDENTS_EXIST", ObjectType: "COLUMN", ObjectName: "public.kt_ws.o"}, "on the COLUMN public.kt_ws.o"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newConsumerHistory(t)
			p := tc.got
			p.Step, p.Want, p.WantType, p.WantName = RefusalDropStreamType, "DEPENDENTS_EXIST", "COLUMN", "public.ev_tps.g"
			h.c.consumes = append(h.c.consumes, ConsumeRecord{Kind: ConsumeRefusal, Probe: &p})
			vs := h.violations()
			if tc.want == "" {
				if len(vs) > 0 {
					t.Errorf("the checks report %v for a request that the server answered as it says, or did not answer", vs)
				}
				if want := uint64(boolInt(tc.got.Outcome == Fail)); h.c.consumers.scenes[RefusalDropStreamType] != want {
					t.Errorf("the request counts %d scenes, want %d", h.c.consumers.scenes[RefusalDropStreamType], want)
				}
				return
			}
			expectOnly(t, vs, "TX-5", tc.want)
		})
	}
	h := newConsumerHistory(t)
	h.c.consumes = append(h.c.consumes, ConsumeRecord{Kind: ConsumeRefusal, Probe: &ProbeRecord{Step: RefusalExtendStale, Want: "RECEIPT_INVALID", Outcome: Fail, Reason: "RECEIPT_INVALID", ObjectType: "CONSUMER", ObjectName: "public.c_fan"}})
	if vs := h.violations(); len(vs) > 0 {
		t.Errorf("the checks report %v for a request whose rule names no object", vs)
	}
}

// keptReconcile returns the counts of ev_q after the load that agree.
func keptReconcile() *ReconcileRecord {
	a := DeliveryCounts{Pending: 2, Delivering: 1, RetryWaiting: 1, Deferred: 1, BlockedKeys: 2}
	b := DeliveryCounts{Pending: 1}
	all := a
	all.add(b)
	return &ReconcileRecord{
		Target: queueName, Queue: true, Quiet: true,
		Unsettled: map[string]DeliveryCounts{"tenant-0": a, "tenant-2": b},
		Tenants:   map[string]DeliveryCounts{"tenant-0": a, "tenant-2": b, "tenant-3": {}},
		Stats:     all, Metrics: all, Scheduled: 3, Buffer: all.total() + 3,
	}
}

// The counts of a Consumer or a Queue after the load agree in
// unsettled_events(), the system views, and the metrics, and no stream of
// Consume, Query, or snapshot stays open.
func TestTheChecksOfTheUnsettledEventsReportCountsThatDiffer(t *testing.T) {
	for _, tc := range []struct {
		name, invariant, want string
		change                func(r *ReconcileRecord)
	}{
		{"kept", "", "", func(*ReconcileRecord) {}},
		{"tenant", "EV-2", "the tenant tenant-2 has the counts", func(r *ReconcileRecord) {
			r.Tenants["tenant-2"] = DeliveryCounts{Pending: 2}
		}},
		{"missing tenant", "EV-2", "the tenant tenant-2 has the counts", func(r *ReconcileRecord) {
			delete(r.Tenants, "tenant-2")
		}},
		{"stats", "EV-2", "and system.queue_stats", func(r *ReconcileRecord) {
			r.Stats.Deferred++
		}},
		{"blocked keys", "EV-2", "and the metrics", func(r *ReconcileRecord) {
			r.Metrics.BlockedKeys++
		}},
		{"buffer", "EV-9", "the Queue keeps 10 events", func(r *ReconcileRecord) {
			r.Buffer++
		}},
		{"stream of Consume", "", "1 streams of Consume", func(r *ReconcileRecord) {
			r.Server.ConsumeStreams = 1
		}},
		{"snapshot", "", "a snapshot of 2 seconds open", func(r *ReconcileRecord) {
			r.Server.OldestSnapshotS = 2
		}},
		{"workers", "", "the view of the stats has 1 workers", func(r *ReconcileRecord) {
			r.Workers = 1
		}},
		{"changing", "", "", func(r *ReconcileRecord) {
			r.Quiet, r.Stats.Pending = false, 7
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := keptReconcile()
			tc.change(r)
			h := newConsumerHistory(t)
			h.c.consumes = append(h.c.consumes, ConsumeRecord{Kind: ConsumeReconcile, Consumer: r.Target, Reconcile: r})
			vs := h.violations()
			if tc.want == "" {
				if len(vs) > 0 {
					t.Errorf("the checks report %v", vs)
				}
				if want := uint64(boolInt(r.Quiet)); h.c.consumers.scenes[SceneUnsettledReconciled] != want {
					t.Errorf("the counts reconciled %d times, want %d", h.c.consumers.scenes[SceneUnsettledReconciled], want)
				}
				return
			}
			expectOnly(t, vs, tc.invariant, tc.want)
		})
	}
}

// The metrics of a server give the counts of a target by the sums of their
// samples, and two reads agree only when no sample of a delivery changed.
func TestTheMetricsOfTheDeliveriesSumTheirSamples(t *testing.T) {
	text := []string{
		`osmia_delivery_pending_events{object_type="QUEUE",schema_name="public",object_name="ev_q",shard_id="shard_1"} 2`,
		`osmia_delivery_pending_events{object_type="QUEUE",schema_name="public",object_name="ev_q",shard_id="shard_2"} 3`,
		`osmia_delivery_pending_events{object_type="CONSUMER",schema_name="public",object_name="ev_q",shard_id="shard_2"} 5`,
		`osmia_delivery_inflight_events{object_type="QUEUE",schema_name="public",object_name="ev_q",shard_id="shard_1",state="DEFERRED"} 1`,
		`osmia_buffer_events{object_type="QUEUE",schema_name="public",object_name="ev_q",shard_id="shard_1"} 9`,
		`osmia_delivery_workers{object_type="QUEUE",schema_name="public",object_name="ev_q"} 0`,
		`osmia_consume_streams_active 0`,
		`osmia_queries_active{kind="QUERY"} 1`,
	}
	var m serverMetrics
	for _, line := range text {
		s, ok := parseSample(line)
		if !ok {
			t.Fatalf("the line %q does not parse", line)
		}
		m = append(m, s)
	}
	c, workers, buffer := m.delivery(queueName, true)
	if want := (DeliveryCounts{Pending: 5, Deferred: 1}); c != want || workers != 0 || buffer != 9 {
		t.Errorf("the metrics give %+v, %d workers, and %d events kept, want %+v, 0, and 9", c, workers, buffer, want)
	}
	if g := m.server(); g != (ServerGauges{Queries: 1}) {
		t.Errorf("the metrics give the server %+v", g)
	}
	other := append(serverMetrics{}, m...)
	other[0].value = 3
	if m.deliveryEqual(m) == false || m.deliveryEqual(other) {
		t.Error("two reads of the metrics agree when a sample of a delivery changed, or disagree when none did")
	}
	worker := append(serverMetrics{}, m...)
	worker[5].value = 1
	if _, workers, _ := worker.delivery(queueName, true); workers != 1 || m.deliveryEqual(worker) {
		t.Errorf("the metrics give %d workers, and two reads agree when a worker came", workers)
	}
}

// The reads of the counts after the load settle only when the metrics of
// the deliveries did not change around them, the server had nothing open,
// and no target had a worker.
func TestTheReadsOfTheCountsSettleWithNoWorker(t *testing.T) {
	for _, tc := range []struct {
		name    string
		change  func(r *ReconcileRecord)
		settled bool
	}{
		{"kept", func(*ReconcileRecord) {}, true},
		{"changing", func(r *ReconcileRecord) { r.Quiet = false }, false},
		{"stream of Consume", func(r *ReconcileRecord) { r.Server.ConsumeStreams = 1 }, false},
		{"worker in the view", func(r *ReconcileRecord) { r.Workers = 1 }, false},
		{"worker in the metrics", func(r *ReconcileRecord) { r.MetricWorkers = 1 }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := keptReconcile()
			tc.change(r)
			if got := reconcileSettled([]ReconcileRecord{*keptReconcile(), *r}); got != tc.settled {
				t.Errorf("the reads settled: %v, want %v", got, tc.settled)
			}
		})
	}
}

// A row of unsettled_events() gives its columns.
func TestARowOfUnsettledEventsGivesItsColumns(t *testing.T) {
	cols := []string{"_seq", "_state", "_ordering_key", "_delivered_at", "_due_at", "_deliver_count", "_defer_count", "_redrive_count", "vis", "lk", "lw"}
	null := &osmiav1.Value{Kind: &osmiav1.Value_Null{}}
	u64 := func(n uint64) *osmiav1.Value { return &osmiav1.Value{Kind: &osmiav1.Value_Uint64Value{Uint64Value: n}} }
	str := func(s string) *osmiav1.Value { return &osmiav1.Value{Kind: &osmiav1.Value_StringValue{StringValue: s}} }
	ts := &osmiav1.Value{Kind: &osmiav1.Value_TimestampValue{TimestampValue: &timestamppb.Timestamp{Seconds: 2, Nanos: 3000}}}
	row := &osmiav1.Row{Values: []*osmiav1.Value{
		u64(7), str(StateDeferred), str("k"), ts, ts, u64(2), u64(1), u64(0),
		{Kind: &osmiav1.Value_BoolValue{BoolValue: true}}, {Kind: &osmiav1.Value_Int64Value{Int64Value: 4}}, null,
	}}
	got, err := unsettledRows(cols, []*osmiav1.Row{row})
	if err != nil {
		t.Fatal(err)
	}
	want := UnsettledRow{Seq: 7, State: StateDeferred, Key: strPtr("k"), Delivered: true, Due: intPtr(2_000_003), DeliverCount: 2, DeferCount: 1, Visible: true, HasLink: true, LK: intPtr(4)}
	if len(got) != 1 || !got[0].same(want) {
		t.Errorf("the row gives %+v, want %+v", got, want)
	}
	if _, err := unsettledRows(cols[:3], []*osmiav1.Row{row}); err == nil || !strings.Contains(err.Error(), "without _delivered_at") {
		t.Errorf("a read without a column gives %v", err)
	}
}

// A read of unsettled_events() that the server refuses with INVALID_REQUEST
// fails, so that checkWalk reports it, an error of the transport has an
// unknown outcome, and an answer that the client cannot read as a read
// fails the probes.
func TestTheOutcomeOfAReadOfUnsettledEventsKeepsTheErrorsOfTheClient(t *testing.T) {
	refused := connect.NewError(connect.CodeInvalidArgument, "refused")
	det, err := connectproto.NewErrorDetail(&errdetails.ErrorInfo{Reason: reasons.InvalidRequest.Reason()})
	if err != nil {
		t.Fatal(err)
	}
	refused = refused.WithDetail(det).WithRemote()
	o, code, reason, err := walkOutcome(refused)
	if err != nil || o != Fail || code != connect.CodeInvalidArgument.String() || reason != reasons.InvalidRequest.Reason() {
		t.Errorf("a refused read gives %s, %q, %q, %v, want %s, %q, %q, no error", o, code, reason, err, Fail, connect.CodeInvalidArgument, reasons.InvalidRequest.Reason())
	}
	if o, _, _, err := walkOutcome(connect.NewError(connect.CodeUnavailable, "connection reset")); err != nil || o != Unknown {
		t.Errorf("an error of the transport gives %s, %v, want %s, no error", o, err, Unknown)
	}
	local := errors.New("a row has 3 values, and the read 9 columns")
	if _, _, _, err := walkOutcome(local); !errors.Is(err, local) {
		t.Errorf("an answer that the client cannot read gives %v, want %v", err, local)
	}
}
