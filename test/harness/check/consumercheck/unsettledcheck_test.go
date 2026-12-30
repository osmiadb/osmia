package consumercheck

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func strPtr(s string) *string { return &s }
func intPtr(n int64) *int64   { return &n }

// keptWalk returns a read_only Transaction of ev_q of the tenant tenant-0
// that keeps the rules: a waiting event of the key k, an event in process
// of the key k, a deferred event with no key and a link to the row 7 of ap,
// and an event in process of the key j whose link names no row.
func keptWalk() *history.WalkRecord {
	rows := []history.UnsettledRow{
		{Seq: 1, State: workload.StatePending, Key: strPtr("k"), Visible: true, HasLink: true},
		{Seq: 2, State: workload.StateInflight, Key: strPtr("j"), Delivered: true, Due: intPtr(50), DeliverCount: 1, Visible: true, HasLink: true, LK: intPtr(9)},
		{Seq: 3, State: workload.StateDeferred, Delivered: true, Due: intPtr(40), DeliverCount: 2, DeferCount: 1, Visible: true, HasLink: true, LK: intPtr(7), LinkW: strPtr("w7")},
		{Seq: 4, State: workload.StatePending, Key: strPtr("j"), Visible: true, HasLink: true},
	}
	pick := func(keep func(history.UnsettledRow) bool) []history.UnsettledRow {
		var out []history.UnsettledRow
		for _, r := range rows {
			if keep(r) {
				out = append(out, r)
			}
		}
		return out
	}
	inProcess := pick(func(r history.UnsettledRow) bool { return r.State != workload.StatePending })
	inProcess[0], inProcess[1] = inProcess[1], inProcess[0]
	return &history.WalkRecord{
		Target: workload.QueueName, Tenant: workload.FirstTenant, Method: history.MethodTransaction, Outcome: history.OK,
		Paths: []history.WalkPath{
			{Path: workload.PathEventSeq, Pages: 2, Rows: rows},
			{Path: workload.PathDeliveryState, Pages: 1, Rows: inProcess},
			{Path: workload.PathOrderingKey, Key: "j", Pages: 1, Rows: pick(func(r history.UnsettledRow) bool { return r.Key != nil && *r.Key == "j" })},
		},
		Links: map[int64]*string{7: strPtr("w7"), 9: nil},
	}
}

// walkViolations returns the violations of the checks of the read w, which
// ends at the record 1 of the Consumers, and the history w.
func walkViolations(t *testing.T, w *history.WalkRecord) ([]history.Violation, *consumerHistory) {
	t.Helper()
	h := newConsumerHistory(t)
	h.consumes = append(h.consumes, history.ConsumeRecord{Index: 0, Kind: history.ConsumeWalk, Consumer: w.Target, Walk: w})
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
		if h.cc.scenes[name] != 1 {
			t.Errorf("the scene %s happened %d times, want 1", name, h.cc.scenes[name])
		}
	}
}

// Each fault of a read of unsettled_events() is a violation of its rule.
func TestTheChecksOfTheUnsettledEventsReportTheFaultsOfARead(t *testing.T) {
	for _, tc := range []struct {
		name, invariant, want string
		change                func(w *history.WalkRecord)
	}{
		{"conflict", "TX-3", "failed with TX_CONFLICT", func(w *history.WalkRecord) {
			w.Outcome, w.Reason, w.Paths = history.Fail, "TX_CONFLICT", nil
		}},
		{"refused", "TX-3", "failed with INVALID_REQUEST", func(w *history.WalkRecord) {
			w.Outcome, w.Reason, w.Paths = history.Fail, "INVALID_REQUEST", nil
		}},
		{"internal", "TX-3", "(internal)", func(w *history.WalkRecord) {
			w.Outcome, w.Code, w.Paths = history.Fail, workload.CodeInternal, nil
		}},
		{"order of _seq", "TX-3", "out of the order of _seq", func(w *history.WalkRecord) {
			r := w.Paths[0].Rows
			r[0], r[1] = r[1], r[0]
		}},
		{"twice", "TX-3", "or twice", func(w *history.WalkRecord) {
			w.Paths[2].Rows = append(w.Paths[2].Rows, w.Paths[2].Rows[1])
		}},
		{"order of _due_at", "TX-3", "out of the order of _due_at", func(w *history.WalkRecord) {
			r := w.Paths[1].Rows
			r[0], r[1] = r[1], r[0]
		}},
		{"waiting event in process", "TX-3", "the path reads the events in process", func(w *history.WalkRecord) {
			w.Paths[1].Rows = append(w.Paths[1].Rows, w.Paths[0].Rows[0])
		}},
		{"other key", "TX-3", "of another ordering key", func(w *history.WalkRecord) {
			w.Paths[2].Key = "k"
		}},
		{"snapshot", "TX-3", "on one snapshot the event 3", func(w *history.WalkRecord) {
			w.Paths[1].Rows = w.Paths[1].Rows[1:]
		}},
		{"snapshot values", "TX-3", "on one snapshot the event 2", func(w *history.WalkRecord) {
			w.Paths[2].Rows[0].DeliverCount = 3
		}},
		{"link", "TX-3", `whose link el gives w "w8", and the row of ap on the snapshot`, func(w *history.WalkRecord) {
			w.Paths[0].Rows[2].LinkW = strPtr("w8")
		}},
		{"link of another table", "TX-3", `whose link el gives w "w8", and the row of sh_cfg on the snapshot`, func(w *history.WalkRecord) {
			w.Target, w.Tenant = workload.TpqQueue, ""
			w.Paths[0].Rows[2].LinkW = strPtr("w8")
		}},
		{"missing link", "TX-3", `whose link el gives w "w9"`, func(w *history.WalkRecord) {
			w.Paths[0].Rows[1].LinkW = strPtr("w9")
		}},
		{"link of no column", "TX-3", "whose link el gives w", func(w *history.WalkRecord) {
			w.Paths[0].Rows[0].LinkW = strPtr("w1")
		}},
		{"waiting delivered", "EV-2", "waits for a delivery, with a delivery", func(w *history.WalkRecord) {
			w.Paths[0].Rows[0].DeliverCount = 1
		}},
		{"in process undelivered", "EV-2", "is INFLIGHT, with a delivery (false)", func(w *history.WalkRecord) {
			for i := range w.Paths {
				for k := range w.Paths[i].Rows {
					if w.Paths[i].Rows[k].Seq == 2 {
						w.Paths[i].Rows[k].Delivered = false
					}
				}
			}
		}},
		{"state", "EV-2", `has the state "DONE"`, func(w *history.WalkRecord) {
			w.Paths = w.Paths[:1]
			w.Paths[0].Rows[0].State = "DONE"
		}},
		{"deferred", "EV-2", "is DEFERRED with no DEFER", func(w *history.WalkRecord) {
			for i := range w.Paths {
				for k := range w.Paths[i].Rows {
					if w.Paths[i].Rows[k].Seq == 3 {
						w.Paths[i].Rows[k].DeferCount = 0
					}
				}
			}
		}},
		{"max_deliver", "EV-2", "past the max_deliver 3", func(w *history.WalkRecord) {
			for i := range w.Paths {
				for k := range w.Paths[i].Rows {
					if w.Paths[i].Rows[k].Seq == 3 {
						w.Paths[i].Rows[k].DeliverCount = 4
					}
				}
			}
		}},
		{"visible", "EV-5", "is not visible yet", func(w *history.WalkRecord) {
			w.Paths = w.Paths[:1]
			w.Paths[0].Rows[3].Visible = false
		}},
		{"ordering key", "EV-6", "another event of its ordering key j in process", func(w *history.WalkRecord) {
			w.Paths = w.Paths[:1]
			w.Paths[0].Rows[3] = history.UnsettledRow{Seq: 4, State: workload.StateRetryWaiting, Key: strPtr("j"), Delivered: true, Due: intPtr(60), DeliverCount: 1, Visible: true, HasLink: true}
		}},
		{"max_delivering_per_tenant", "EV-7", "4 events in process", func(w *history.WalkRecord) {
			w.Paths = w.Paths[:1]
			w.Paths[0].Rows[0] = history.UnsettledRow{Seq: 1, State: workload.StateRetryWaiting, Key: strPtr("k"), Delivered: true, Due: intPtr(60), DeliverCount: 1, Visible: true, HasLink: true}
			w.Paths[0].Rows[3] = history.UnsettledRow{Seq: 4, State: workload.StateInflight, Delivered: true, Due: intPtr(60), DeliverCount: 1, Visible: true, HasLink: true}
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
	again := func(method string, pages int, due int64) *history.WalkRecord {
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
	}{{history.MethodExecuteTx, 1}, {history.MethodTransaction, 2}, {history.MethodQuery, 1}} {
		vs, _ := walkViolations(t, again(tc.method, tc.pages, 60))
		expectOnly(t, vs, "TX-3", "the event 3 twice")
	}
	// Each page of a Query reads a later snapshot, where the event can have
	// a later _due_at.
	if vs, _ := walkViolations(t, again(history.MethodQuery, 2, 60)); len(vs) > 0 {
		t.Errorf("the checks report %v for an event that a later page of a Query returns with a later _due_at", vs)
	}
	vs, _ := walkViolations(t, again(history.MethodQuery, 2, 40))
	expectOnly(t, vs, "TX-3", "out of the order of _due_at and _seq")
}

// A read that a fault ended says nothing of the rules, a Query of a
// Consumer checks no limit of a Queue, and a read whose path stopped before
// its last page compares no path with another.
func TestTheChecksOfTheUnsettledEventsLeaveAReadThatSaysNothing(t *testing.T) {
	cut := keptWalk()
	cut.Outcome, cut.Reason, cut.Paths = history.Unknown, "", nil
	query := keptWalk()
	query.Method, query.Target = history.MethodQuery, workload.CwFanName
	query.Paths = []history.WalkPath{query.Paths[0]}
	query.Paths[0].Rows[3] = history.UnsettledRow{Seq: 4, State: workload.StateRetryWaiting, Key: strPtr("j"), Delivered: true, Due: intPtr(60), DeliverCount: 1, Visible: true, HasLink: true}
	truncated := keptWalk()
	truncated.Paths[0].Truncated, truncated.Paths[0].Rows = true, truncated.Paths[0].Rows[:1]
	for _, w := range []*history.WalkRecord{cut, query, truncated} {
		if vs, _ := walkViolations(t, w); len(vs) > 0 {
			t.Errorf("the checks report %v for a read that says nothing of the rules", vs)
		}
	}
}

// A read overlaps the deliveries and the settlements of the other workers,
// and the requests with ALTER STREAM or ALTER QUEUE.
func TestTheChecksOfTheUnsettledEventsCountTheOverlapsOfARead(t *testing.T) {
	alter := history.Op{ID: 0, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "ALTER QUEUE alt_ev_q SET max_delivering = 2"}}}}, Invoked: 3, Ended: 9}
	h := newConsumerHistory(t, alter)
	w := keptWalk()
	w.Start = 5
	h.consumes = append(h.consumes,
		history.ConsumeRecord{Index: 0, At: 6, Worker: 2, Kind: history.ConsumeSettle},
		history.ConsumeRecord{Index: 1, At: 8, Worker: 1, Kind: history.ConsumeWalk, Walk: w},
	)
	if vs := h.violations(); len(vs) > 0 {
		t.Fatalf("the checks report %v", vs)
	}
	for _, name := range []string{SceneUnsettledOverlapsSettle, SceneUnsettledOverlapsAlter} {
		if h.cc.scenes[name] != 1 {
			t.Errorf("the scene %s happened %d times, want 1", name, h.cc.scenes[name])
		}
	}
	h = newConsumerHistory(t, history.Op{ID: 0, Request: alter.Request, Invoked: 0, Ended: 4})
	h.consumes = append(h.consumes,
		history.ConsumeRecord{Index: 0, At: 9, Worker: 2, Kind: history.ConsumeSettle},
		history.ConsumeRecord{Index: 1, At: 8, Worker: 1, Kind: history.ConsumeWalk, Walk: w},
	)
	_ = h.violations()
	for _, name := range []string{SceneUnsettledOverlapsSettle, SceneUnsettledOverlapsAlter} {
		if h.cc.scenes[name] != 0 {
			t.Errorf("the scene %s happened %d times for a read that overlaps nothing, want 0", name, h.cc.scenes[name])
		}
	}
}

// A request of the probes of the refusals fails with its reason, and the
// objectType and the objectName of its rule when it names them.
func TestTheChecksOfTheUnsettledEventsReportARefusalThatDiffers(t *testing.T) {
	for _, tc := range []struct {
		name string
		got  history.ProbeRecord
		want string
	}{
		{"matched", history.ProbeRecord{Outcome: history.Fail, Reason: "DEPENDENTS_EXIST", ObjectType: "COLUMN", ObjectName: "public.ev_tps.g"}, ""},
		{"unknown", history.ProbeRecord{Outcome: history.Unknown}, ""},
		{"success", history.ProbeRecord{Outcome: history.OK}, "which succeeded"},
		{"other reason", history.ProbeRecord{Outcome: history.Fail, Reason: "INVALID_REQUEST"}, "which failed with INVALID_REQUEST"},
		{"other object", history.ProbeRecord{Outcome: history.Fail, Reason: "DEPENDENTS_EXIST", ObjectType: "COLUMN", ObjectName: "public.kt_ws.o"}, "on the COLUMN public.kt_ws.o"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newConsumerHistory(t)
			p := tc.got
			p.Step, p.Want, p.WantType, p.WantName = workload.RefusalDropStreamType, "DEPENDENTS_EXIST", "COLUMN", "public.ev_tps.g"
			h.consumes = append(h.consumes, history.ConsumeRecord{Kind: workload.ConsumeRefusal, Probe: &p})
			vs := h.violations()
			if tc.want == "" {
				if len(vs) > 0 {
					t.Errorf("the checks report %v for a request that the server answered as it says, or did not answer", vs)
				}
				var want uint64
				if tc.got.Outcome == history.Fail {
					want = 1
				}
				if h.cc.scenes[workload.RefusalDropStreamType] != want {
					t.Errorf("the request counts %d scenes, want %d", h.cc.scenes[workload.RefusalDropStreamType], want)
				}
				return
			}
			expectOnly(t, vs, "TX-5", tc.want)
		})
	}
	h := newConsumerHistory(t)
	h.consumes = append(h.consumes, history.ConsumeRecord{Kind: workload.ConsumeRefusal, Probe: &history.ProbeRecord{Step: workload.RefusalExtendTenant, Want: "TENANT_MISMATCH", Outcome: history.Fail, Reason: "TENANT_MISMATCH"}})
	if vs := h.violations(); len(vs) > 0 {
		t.Errorf("the checks report %v for a request whose rule names no object", vs)
	}
	for _, probe := range []struct {
		step, wantType, wantName, wrongType, wrongName string
	}{
		{workload.RefusalExtendTarget, "QUEUE", "public." + workload.QueueName, "STREAM", "public." + workload.KeepStream},
		{workload.RefusalExtendStale, "CONSUMER", "public." + workload.CwFanName, "QUEUE", "public." + workload.QueueName},
		{workload.RefusalExtendWrongKind, "STREAM", "public." + workload.CwFanName, "CONSUMER", "public." + workload.KeepStream},
	} {
		for _, tc := range []struct {
			name, gotType, gotName, want string
		}{
			{"matched", probe.wantType, probe.wantName, ""},
			{"wrong type", probe.wrongType, probe.wantName, "on the " + probe.wrongType + " " + probe.wantName},
			{"wrong name", probe.wantType, probe.wrongName, "on the " + probe.wantType + " " + probe.wrongName},
			{"missing object", "", "", "on the  "},
		} {
			t.Run(probe.step+"/"+tc.name, func(t *testing.T) {
				h := newConsumerHistory(t)
				p := &history.ProbeRecord{
					Step: probe.step, Want: "RECEIPT_INVALID", WantType: probe.wantType, WantName: probe.wantName,
					Outcome: history.Fail, Reason: "RECEIPT_INVALID", ObjectType: tc.gotType, ObjectName: tc.gotName,
				}
				h.consumes = append(h.consumes, history.ConsumeRecord{Kind: workload.ConsumeRefusal, Probe: p})
				vs := h.violations()
				if tc.want == "" {
					if len(vs) > 0 {
						t.Errorf("the checks report %v for a refusal matching its target", vs)
					}
					if h.cc.scenes[probe.step] != 1 {
						t.Errorf("scene %s = %d, want 1", probe.step, h.cc.scenes[probe.step])
					}
					return
				}
				expectOnly(t, vs, "EV-4", tc.want)
			})
		}
	}
}

// keptReconcile returns the counts of ev_q after the load that agree.
func keptReconcile() *history.ReconcileRecord {
	a := history.DeliveryCounts{Pending: 2, Delivering: 1, RetryWaiting: 1, Deferred: 1, BlockedKeys: 2}
	b := history.DeliveryCounts{Pending: 1}
	all := a
	all.Add(b)
	return &history.ReconcileRecord{
		Target: workload.QueueName, Queue: true, Quiet: true,
		Unsettled: map[string]history.DeliveryCounts{"tenant-0": a, "tenant-2": b},
		Tenants:   map[string]history.DeliveryCounts{"tenant-0": a, "tenant-2": b, "tenant-3": {}},
		Stats:     all, Metrics: all, Scheduled: 3, Buffer: all.Total() + 3,
	}
}

// The counts of a Consumer or a Queue after the load agree in
// unsettled_events(), the system views, and the metrics, and no stream of
// Consume, Query, or snapshot stays open.
func TestTheChecksOfTheUnsettledEventsReportCountsThatDiffer(t *testing.T) {
	for _, tc := range []struct {
		name, invariant, want string
		change                func(r *history.ReconcileRecord)
	}{
		{"kept", "", "", func(*history.ReconcileRecord) {}},
		{"tenant", "EV-2", "the tenant tenant-2 has the counts", func(r *history.ReconcileRecord) {
			r.Tenants["tenant-2"] = history.DeliveryCounts{Pending: 2}
		}},
		{"missing tenant", "EV-2", "the tenant tenant-2 has the counts", func(r *history.ReconcileRecord) {
			delete(r.Tenants, "tenant-2")
		}},
		{"stats", "EV-2", "and system.queue_stats", func(r *history.ReconcileRecord) {
			r.Stats.Deferred++
		}},
		{"blocked keys", "EV-2", "and the metrics", func(r *history.ReconcileRecord) {
			r.Metrics.BlockedKeys++
		}},
		{"buffer", "EV-9", "the Queue keeps 10 events", func(r *history.ReconcileRecord) {
			r.Buffer++
		}},
		{"stream of Consume", "", "1 streams of Consume", func(r *history.ReconcileRecord) {
			r.Server.ConsumeStreams = 1
		}},
		{"snapshot", "", "a snapshot of 2 seconds open", func(r *history.ReconcileRecord) {
			r.Server.OldestSnapshotS = 2
		}},
		{"workers", "", "the view of the stats has 1 workers", func(r *history.ReconcileRecord) {
			r.Workers = 1
		}},
		{"changing", "", "", func(r *history.ReconcileRecord) {
			r.Quiet, r.Stats.Pending = false, 7
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := keptReconcile()
			tc.change(r)
			h := newConsumerHistory(t)
			h.consumes = append(h.consumes, history.ConsumeRecord{Kind: history.ConsumeReconcile, Consumer: r.Target, Reconcile: r})
			vs := h.violations()
			if tc.want == "" {
				if len(vs) > 0 {
					t.Errorf("the checks report %v", vs)
				}
				var want uint64
				if r.Quiet {
					want = 1
				}
				if h.cc.scenes[SceneUnsettledReconciled] != want {
					t.Errorf("the counts reconciled %d times, want %d", h.cc.scenes[SceneUnsettledReconciled], want)
				}
				return
			}
			expectOnly(t, vs, tc.invariant, tc.want)
		})
	}
}

func TestUnsettledVisibleFalseAllowedOnlyAfterVisibleEntryAndClockMove(t *testing.T) {
	makeWalk := func() *history.WalkRecord {
		w := keptWalk()
		w.Paths = w.Paths[:1]
		w.Paths[0].Rows = w.Paths[0].Rows[:1]
		w.Paths[0].Rows[0].Visible = false
		return w
	}

	w := makeWalk()
	h := newConsumerHistory(t)
	h.wallClockMovedFromLife = opt.Some(0)
	h.streams.names[logentry.StreamID(testConsumer)] = w.Target
	h.streams.byID[consumerEventID(1)] = checkcore.StreamEventView{
		ID:        consumerEventID(1),
		Stream:    logentry.StreamID(testConsumer),
		LSN:       1,
		Seq:       1,
		VisibleAt: h.now,
		Tenant:    opt.Some(w.Tenant),
	}
	h.hi.LeaderTime[1] = time.UnixMicro(h.now)
	h.consumes = append(h.consumes, history.ConsumeRecord{Index: 0, Kind: history.ConsumeWalk, Consumer: w.Target, Walk: w})
	if vs := h.violations(); len(vs) != 0 {
		t.Fatalf("already-visible event after clock move reported %v, want none", vs)
	}

	// An event that was still scheduled (never promoted) must still report EV-5.
	w2 := makeWalk()
	h2 := newConsumerHistory(t)
	h2.wallClockMovedFromLife = opt.Some(0)
	h2.streams.names[logentry.StreamID(testConsumer)] = w2.Target
	h2.streams.byID[consumerEventID(1)] = checkcore.StreamEventView{
		ID:        consumerEventID(1),
		Stream:    logentry.StreamID(testConsumer),
		LSN:       1,
		Seq:       1,
		VisibleAt: h2.now + int64(ids.EpochMicros(10)),
		Tenant:    opt.Some(w2.Tenant),
		SchedAt:   opt.Some(logentry.LSN(1)),
	}
	h2.hi.LeaderTime[1] = time.UnixMicro(h2.now)
	h2.consumes = append(h2.consumes, history.ConsumeRecord{Index: 0, Kind: history.ConsumeWalk, Consumer: w2.Target, Walk: w2})
	expectOnly(t, h2.violations(), "EV-5", "is not visible yet")
}
