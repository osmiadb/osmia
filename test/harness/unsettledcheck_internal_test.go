package harness

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/test/harness/history"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

func strPtr(s string) *string { return &s }

func intPtr(n int64) *int64 { return &n }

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
	c, workers, buffer := m.delivery(workload.QueueName, true)
	if want := (history.DeliveryCounts{Pending: 5, Deferred: 1}); c != want || workers != 0 || buffer != 9 {
		t.Errorf("the metrics give %+v, %d workers, and %d events kept, want %+v, 0, and 9", c, workers, buffer, want)
	}
	if g := m.server(); g != (history.ServerGauges{Queries: 1}) {
		t.Errorf("the metrics give the server %+v", g)
	}
	other := append(serverMetrics{}, m...)
	other[0].value = 3
	if m.deliveryEqual(m) == false || m.deliveryEqual(other) {
		t.Error("two reads of the metrics agree when a sample of a delivery changed, or disagree when none did")
	}
	worker := append(serverMetrics{}, m...)
	worker[5].value = 1
	if _, workers, _ := worker.delivery(workload.QueueName, true); workers != 1 || m.deliveryEqual(worker) {
		t.Errorf("the metrics give %d workers, and two reads agree when a worker came", workers)
	}
}

// The reads of the counts after the load settle only when the metrics of
// the deliveries did not change around them, the server had nothing open,
// and no target had a worker.
func TestTheReadsOfTheCountsSettleWithNoWorker(t *testing.T) {
	for _, tc := range []struct {
		name    string
		change  func(r *history.ReconcileRecord)
		settled bool
	}{
		{"kept", func(*history.ReconcileRecord) {}, true},
		{"changing", func(r *history.ReconcileRecord) { r.Quiet = false }, false},
		{"stream of Consume", func(r *history.ReconcileRecord) { r.Server.ConsumeStreams = 1 }, false},
		{"worker in the view", func(r *history.ReconcileRecord) { r.Workers = 1 }, false},
		{"worker in the metrics", func(r *history.ReconcileRecord) { r.MetricWorkers = 1 }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := keptReconcile()
			tc.change(r)
			if got := reconcileSettled([]history.ReconcileRecord{*keptReconcile(), *r}); got != tc.settled {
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
		u64(7), str(workload.StateDeferred), str("k"), ts, ts, u64(2), u64(1), u64(0),
		{Kind: &osmiav1.Value_BoolValue{BoolValue: true}}, {Kind: &osmiav1.Value_Int64Value{Int64Value: 4}}, null,
	}}
	got, err := unsettledRows(cols, []*osmiav1.Row{row})
	if err != nil {
		t.Fatal(err)
	}
	want := history.UnsettledRow{Seq: 7, State: workload.StateDeferred, Key: strPtr("k"), Delivered: true, Due: intPtr(2_000_003), DeliverCount: 2, DeferCount: 1, Visible: true, HasLink: true, LK: intPtr(4)}
	if len(got) != 1 || !reflect.DeepEqual(got[0], want) {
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
	if err != nil || o != history.Fail || code != connect.CodeInvalidArgument.String() || reason != reasons.InvalidRequest.Reason() {
		t.Errorf("a refused read gives %s, %q, %q, %v, want %s, %q, %q, no error", o, code, reason, err, history.Fail, connect.CodeInvalidArgument, reasons.InvalidRequest.Reason())
	}
	if o, _, _, err := walkOutcome(connect.NewError(connect.CodeUnavailable, "connection reset")); err != nil || o != history.Unknown {
		t.Errorf("an error of the transport gives %s, %v, want %s, no error", o, err, history.Unknown)
	}
	local := errors.New("a row has 3 values, and the read 9 columns")
	if _, _, _, err := walkOutcome(local); !errors.Is(err, local) {
		t.Errorf("an answer that the client cannot read gives %v, want %v", err, local)
	}
}
