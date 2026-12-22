package harness

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"

	"connectrpc.com/connect/v2"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// The projection of the test of the rebuild with a SEEK: a Consumer of a
// 'LIMITS' Stream whose workers apply each event to a table of a tenant, one
// row for each application, with the ACK of the event in the same
// transaction. The events of another tenant check that the SEEK of one tenant
// leaves the others.
const (
	resetStream     = "rs_ev"
	resetConsumer   = "rs_proj"
	resetTable      = "rs_rows"
	resetTenant     = "rs-a"
	resetOther      = "rs-b"
	resetEvents     = 40
	resetWorkers    = 3
	resetPoll       = time.Millisecond
	resetQuietPolls = 50
	resetMaxPolls   = 60_000
)

// TestARebuildWithASeekMatchesTheProcessingFromScratch rebuilds a projection
// while its workers stay attached: one transaction deletes the rows of the
// projection of a tenant and SEEKs the Consumer TO EARLIEST for the tenant.
// A worker that held a delivery from before the SEEK then settles it, in a
// transaction that applies the event, and with Settle: both fail with
// RECEIPT_INVALID. After the workers process the events again, the
// projection holds each event of the Stream exactly once, as processing the
// events from scratch gives, and the events of the other tenant once, from
// before the SEEK.
func TestARebuildWithASeekMatchesTheProcessingFromScratch(t *testing.T) {
	NeedProcesses(t)
	dir := t.TempDir()
	p, err := startServer(Context(t), dir, "life-0.spec.json", serverSpec{Args: serverArgs(filepath.Join(dir, "data"))}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if p.addr == "" {
		t.Fatalf("the server did not start: %s", p.stdout())
	}
	defer func() {
		if _, _, err := endServer(p, dir, 0, syscall.SIGTERM); err != nil {
			t.Error(err)
		}
	}()
	c, err := newServerClient(p.addr, history.EntryGRPC, authIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer c.close()
	ctx := Context(t)
	for _, sql := range []string{
		workload.CreateTenantType,
		"CREATE STREAM " + resetStream + " " + workload.LoadEventColumns,
		"CREATE CONSUMER " + resetConsumer + " ON " + resetStream + " START AT EARLIEST WITH (ack_wait = '1 minute', max_inflight_per_tenant = 100)",
		"CREATE TABLE " + resetTable + " (g h_tenant, k STRING, PRIMARY KEY (k)) TENANT KEY (g)",
	} {
		mustExec(ctx, t, c, "", history.Step{SQL: sql})
	}
	emitResetEvents(ctx, t, c, resetTenant)

	// The holder takes a delivery of the tenant before the workers start,
	// and keeps it across the SEEK. It ends its stream, whose deliveries
	// stay in process, before the events of the other tenant.
	holder, err := openConsume(ctx, c.db, resetConsumer, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	var held *osmiav1.DeliveredMessage
	for held == nil {
		msg, ok, ended := holder.take()
		switch {
		case ended:
			t.Fatal("the stream of Consume of the holder ended")
		case ok:
			held = msg
		default:
			<-clock.NewTimer(clock.Real{}, resetPoll).C()
		}
	}
	if _, err := holder.close(); err != nil {
		t.Fatal(err)
	}
	emitResetEvents(ctx, t, c, resetOther)

	var stop atomic.Bool
	workers := testworkers.Start(resetWorkers, func(w int) error { return runResetWorker(ctx, c, w, &stop) })
	defer func() {
		stop.Store(true)
		if err := workers.Wait(); err != nil {
			t.Error(err)
		}
	}()

	waitForRows(ctx, t, c, resetTenant, resetEvents/2)
	mustExec(ctx, t, c, resetTenant,
		history.Step{SQL: "DELETE FROM " + resetTable},
		history.Step{SQL: "SEEK CONSUMER " + resetConsumer + " TO EARLIEST"},
	)
	_, err = c.send(ctx, &history.Request{Tenant: opt.Some(resetTenant), Body: history.ExecuteTxRequest{Steps: applySteps(held, "holder")}})
	if reason := reasonOfErr(t, err); reason != reasons.ReceiptInvalid.Reason() {
		t.Errorf("the transaction that applies the delivery from before the SEEK ended with %v, want RECEIPT_INVALID", err)
	}
	if reason := settleOne(ctx, t, c, resetConsumer, held); reason != reasons.ReceiptInvalid.Reason() {
		t.Errorf("the lone ACK of the delivery from before the SEEK answered the reason %q, want RECEIPT_INVALID", reason)
	}

	for _, tn := range []string{resetTenant, resetOther} {
		got := waitForRows(ctx, t, c, tn, resetEvents)
		want := map[string]int{}
		for k := range resetEvents {
			want[fmt.Sprintf("%s-%d", tn, k)] = 1
		}
		if !maps.Equal(got, want) {
			t.Errorf("the projection of the tenant %s applied the events %v, want each event of the Stream once: %v", tn, got, want)
		}
	}
}

// emitResetEvents emits the events of the tenant tn, whose payloads name
// them.
func emitResetEvents(ctx context.Context, t *testing.T, c *serverClient, tn string) {
	t.Helper()
	var steps []history.Step
	for k := range resetEvents {
		steps = append(steps, history.Step{SQL: "EMIT INTO " + resetStream + " (type, payload) VALUES ('job', $p1)", Params: []history.Value{history.BytesValue([]byte(fmt.Sprintf("%s-%d", tn, k)))}})
	}
	mustExec(ctx, t, c, tn, steps...)
}

// runResetWorker runs worker w of the projection until stop is set: it
// applies each delivery that it gets, and tolerates RECEIPT_INVALID, which a
// delivery from before the SEEK gets.
func runResetWorker(ctx context.Context, c *serverClient, w int, stop *atomic.Bool) error {
	conn, err := openConsume(ctx, c.db, resetConsumer, "", w+1)
	if err != nil {
		return err
	}
	defer func() { _, _ = conn.close() }()
	n := 0
	for !stop.Load() {
		msg, ok, ended := conn.take()
		if ended {
			return fmt.Errorf("worker %d: the stream of Consume ended", w)
		}
		if !ok {
			<-clock.NewTimer(clock.Real{}, resetPoll).C()
			continue
		}
		n++
		_, err := c.send(ctx, &history.Request{Tenant: opt.Some(msg.GetTenant().GetId()), Body: history.ExecuteTxRequest{Steps: applySteps(msg, fmt.Sprintf("w%d-%d", w, n))}})
		if err != nil && !isRemoteReason(err, reasons.ReceiptInvalid.Reason()) {
			return fmt.Errorf("worker %d: apply a delivery: %w", w, err)
		}
		conn.credit(1)
	}
	return nil
}

// applySteps returns the statements that apply the delivery msg to the
// projection, as the application app, and ACK it.
func applySteps(msg *osmiav1.DeliveredMessage, app string) []history.Step {
	return []history.Step{
		{SQL: "INSERT INTO " + resetTable + " (k) VALUES ($p1)", Params: []history.Value{history.StringValue(string(deliveredPayload(msg)) + "/" + app)}},
		{SQL: "ACK ON " + resetConsumer + " $p1", Params: []history.Value{history.StringValue(msg.GetReceipt())}},
	}
}

// waitForRows waits until the projection of the tenant tn holds n rows, and
// no more come for resetQuietPolls polls, and returns the number of the
// applications of each event. It fails the test after resetMaxPolls polls.
func waitForRows(ctx context.Context, t *testing.T, c *serverClient, tn string, n int) map[string]int {
	t.Helper()
	quiet := 0
	var last int
	for range resetMaxPolls {
		res, err := c.send(ctx, &history.Request{Tenant: optString(tn), Body: history.QueryRequest{Step: history.Step{SQL: "SELECT k FROM " + resetTable}}})
		if err != nil {
			t.Fatalf("read the projection of the tenant %s: %v", tn, err)
		}
		rows := res.Results[0].Rows
		if len(rows) == last && len(rows) >= n {
			quiet++
		} else {
			quiet = 0
		}
		last = len(rows)
		if quiet == resetQuietPolls {
			got := map[string]int{}
			for _, r := range rows {
				event, _, _ := strings.Cut(*r[0].String, "/")
				got[event]++
			}
			return got
		}
		<-clock.NewTimer(clock.Real{}, resetPoll).C()
	}
	t.Fatalf("the projection of the tenant %s holds %d rows after %d reads, want %d", tn, last, resetMaxPolls, n)
	return nil
}

// mustExec runs the batch of steps with the tenant tn, and fails the test
// when it does not commit.
func mustExec(ctx context.Context, t *testing.T, c *serverClient, tn string, steps ...history.Step) {
	t.Helper()
	if _, err := c.send(ctx, &history.Request{Tenant: optString(tn), Body: history.ExecuteTxRequest{Steps: steps}}); err != nil {
		t.Fatalf("the batch %v: %v", steps, err)
	}
}

// settleOne sends the ACK of the receipt of the delivery msg of the
// Consumer consumer in a batch of its own, and returns the reason of its
// failure, or "" when it took effect.
func settleOne(ctx context.Context, t *testing.T, c *serverClient, consumer string, msg *osmiav1.DeliveredMessage) string {
	t.Helper()
	return reasonOfErr(t, sendSettlement(ctx, c.db, history.Settlement{Receipt: msg.GetReceipt(), Action: history.SettleAck, Target: consumer, Tenant: deliveryTenant(msg)}))
}

// reasonOfErr returns the reason of the error err of the server, or "" for
// none.
func reasonOfErr(t *testing.T, err error) string {
	t.Helper()
	ce, ok := errors.AsType[*connect.Error](err)
	if !ok {
		return ""
	}
	reason, rerr := reasonOf(ce)
	if rerr != nil {
		t.Fatal(rerr)
	}
	return reason
}

// isRemoteReason reports whether err is an error of the server with the
// reason reason.
func isRemoteReason(err error, reason string) bool {
	ce, ok := errors.AsType[*connect.Error](err)
	if !ok || !ce.IsRemote() {
		return false
	}
	r, rerr := reasonOf(ce)
	return rerr == nil && r == reason
}
