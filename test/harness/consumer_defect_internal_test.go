//go:build osmiatest

package harness

import (
	"context"
	"errors"
	"fmt"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// The defects of the Consumers run on a server whose life with the load
// runs the setup of the load, and then one worker of c_fan that a test
// drives one step at a time (consumerRun): it emits events after the setup,
// takes their deliveries, settles them, SEEKs, REDRIVEs, and purges, and
// moves the clock of the server. The wall clock of the operating system, as
// the server reads it, stands still from the start of that life while the
// monotonic clock keeps running in real time, so an ack_wait passes either in
// real time or when the test advances the clock. The last life reads
// the Streams of the Consumers, their DLQs, and the events in process.

// consumerDrive is the worker of c_fan of a run of consumerRun, with the
// load and its planner, which gives the next markers.
type consumerDrive struct {
	l  workload.TxLoad
	p  *workload.Planner
	s  scriptServer
	cw *consumerWorker
}

// consumerRun returns the run on a server that runs drive after the setup
// of the load, as the comment of the defects of the Consumers says.
func consumerRun(drive func(ctx context.Context, d *consumerDrive) error) defectRun {
	return consumerRunIn(serverLife{}, drive)
}

// consumerRunIn returns the run of consumerRun whose life with the load
// has the faults of faults.
func consumerRunIn(faults serverLife, drive func(ctx context.Context, d *consumerDrive) error) defectRun {
	return func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		d := &consumerDrive{}
		first := faults
		first.load, first.small, first.clockAt = true, true, clock.Real{}.Now()
		lives := []serverLife{first, {small: true}}
		return runServerFault(ctx, root, serverRun{seed: s, lives: lives, defects: defects,
			script: func(l workload.TxLoad, p *workload.Planner) []workload.TxOp {
				d.l, d.p = l, p
				return nil
			},
			drive: func(ctx context.Context, srv scriptServer) error {
				d.s = srv
				client, err := newServerClient(srv.addr, history.EntryGRPC, authIdentity{})
				if err != nil {
					return err
				}
				defer client.close()
				d.cw = &consumerWorker{
					w: srv.worker, consumer: workload.CwFanName, rng: rand.New(rand.NewPCG(0, 0)), rec: srv.rec, client: client,
					markers: consumerMarkers, acked: map[string]int{}, termed: map[string]int{},
				}
				return errors.Join(drive(ctx, d), d.cw.closeConn())
			},
		})
	}
}

// open attaches the worker to c_fan with a new stream of Consume, and ends
// the stream before it, if any, whose deliveries that the worker did not
// settle stay in process. The server decides the deliveries of the events
// that wait when the worker attaches.
func (d *consumerDrive) open(ctx context.Context) error {
	if err := d.cw.closeConn(); err != nil {
		return err
	}
	return d.cw.open(ctx)
}

// send sends ops one after the other, as worker 0 of the history.
func (d *consumerDrive) send(ctx context.Context, ops ...workload.TxOp) error {
	return sendAll(ctx, d.s.addr, history.EntryGRPC, authIdentity{}, 0, 0, ops, d.s.rec)
}

// events returns a batch of the tenant tn, or of no tenant when tn is "",
// that emits n events of the type typ, of size bytes after their tags, with
// the ordering key key, or none when key is "", to the Stream of c_fan.
func (d *consumerDrive) events(tn, typ string, n, size int, key string) workload.TxOp {
	return d.p.EventsOf(tn, workload.CwFanStream, typ, n, size, key)
}

// takeTries is the most looks of take for a delivery, consumerPoll apart.
const takeTries = 5000

// take waits for the next n deliveries of the stream of Consume, records
// them, and gives a credit for each.
func (d *consumerDrive) take(n int) ([]*osmiav1.DeliveredMessage, error) {
	var got []*osmiav1.DeliveredMessage
	for i := 0; len(got) < n; i++ {
		msg, ok, ended := d.cw.conn.take()
		switch {
		case ok:
			d.cw.record(msg)
			d.cw.conn.credit(1)
			got = append(got, msg)
			continue
		case ended:
			return got, fmt.Errorf("the stream of Consume of %s ended after %d of %d deliveries", workload.CwFanName, len(got), n)
		case i == takeTries:
			return got, fmt.Errorf("the stream of Consume of %s got %d of %d deliveries after %d looks", workload.CwFanName, len(got), n, takeTries)
		}
		<-clock.NewTimer(clock.Real{}, consumerPoll).C()
	}
	return got, nil
}

// takeTag takes the deliveries of the stream of Consume until it takes the
// event with the tag tag: an event that waits after the events whose
// deliveries the server decides before it.
func (d *consumerDrive) takeTag(tag string) error {
	for range takeTries {
		got, err := d.take(1)
		if err != nil {
			return err
		}
		if check.PayloadTag(deliveredPayload(got[0])) == tag {
			return nil
		}
	}
	return fmt.Errorf("the stream of Consume of %s did not deliver the event %s", workload.CwFanName, tag)
}

// settle settles the deliveries msgs with the action action, each on its
// own, as a worker does.
func (d *consumerDrive) settle(ctx context.Context, action string, msgs ...*osmiav1.DeliveredMessage) error {
	for _, m := range msgs {
		if err := d.cw.settle(ctx, m, history.Settlement{Receipt: m.GetReceipt(), Action: action}); err != nil {
			return err
		}
	}
	return nil
}

// advance moves the clock of the server forward by by.
func (d *consumerDrive) advance(by time.Duration) error {
	_, err := d.s.ctl.do(controlRequest{Op: "clock", Name: testport.OsClock, Advance: by.String()})
	return err
}

// holdExpiry turns the clock fault delivery_expiry_hold of the server on or
// off: while it is on, the server ends no delivery whose ack_wait passed.
func (d *consumerDrive) holdExpiry(on bool) error {
	_, err := d.s.ctl.do(controlRequest{Op: "fault", Kind: "clock", Name: testport.DeliveryExpiryHold, On: on})
	return err
}

// expired sends Queries of the counts of c_fan until it has no event in
// delivery: the server ends a delivery whose deadline passed in its next
// pass over the times of its Consumers. The drive gives no credit for a
// redelivery and stops the clock, so no other delivery starts.
func (d *consumerDrive) expired(ctx context.Context) error {
	q := workload.QueryStepOp("", history.Step{SQL: "SELECT consumer_name FROM system.consumer_stats WHERE consumer_name = '" + workload.CwFanName + "' AND delivering_count > 0"})
	for range takeTries {
		o, _, res, err := d.cw.client.sendOp(ctx, 0, 0, q, "", d.s.rec)
		if err != nil {
			return err
		}
		if o == history.OK && len(res.Results) == 1 && len(res.Results[0].Rows) == 0 {
			return nil
		}
		<-clock.NewTimer(clock.Real{}, consumerPoll).C()
	}
	return fmt.Errorf("the deliveries of %s whose ack_wait passed stayed in process", workload.CwFanName)
}

// tagOf returns the tag of event k of the batch op, as payloadTag reads it.
func tagOf(op workload.TxOp, k int) string {
	m, _ := workload.OpMarker(op)
	return check.PayloadTag([]byte(workload.EventTag(m, k)))
}

// TestClockAtRecordsWallClockMoveForRealTimeExpiry verifies that a life
// started with clockAt records wallClockMovedFromLife so a delivery whose
// ack_wait expires in real time (while OsClock Set stops W and M keeps
// advancing) does not report a false EV-4.
func TestClockAtRecordsWallClockMoveForRealTimeExpiry(t *testing.T) {
	NeedProcesses(t)
	res, _, err := consumerRun(func(ctx context.Context, d *consumerDrive) error {
		if err := d.open(ctx); err != nil {
			return err
		}
		if err := d.send(ctx, d.events(workload.FirstTenant, workload.EventTypes[0], 1, 10, "")); err != nil {
			return err
		}
		if _, err := d.take(1); err != nil {
			return err
		}
		// Close the Consume stream so no spare credit redelivers the event
		// after it expires and moves to retry waiting.
		if err := d.cw.closeConn(); err != nil {
			return err
		}
		<-clock.NewTimer(clock.Real{}, 2*time.Second).C()
		return d.expired(ctx)
	})(Context(t), t.TempDir(), Seed(1), nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Violations) > 0 {
		t.Fatalf("real-time ack_wait expiry under clockAt reported violations: %v", res.Violations)
	}
}

// TestRunFaultsReportsAnExpiredDeliveryThatTheConsumerDrops runs a delivery
// of c_fan whose ack_wait passes, with a defect of the Adjudicator: a
// delivery whose ack_wait passed ends as an ACK ends it. The worker keeps
// the delivery, and the clock moves past its deadline. The server ends the
// delivery, and the check of the Consumers reports EV-2 for the event that
// leaves its Consumer with no ACK.
func TestRunFaultsReportsAnExpiredDeliveryThatTheConsumerDrops(t *testing.T) {
	checkDefect(t, "consumer_drops_expired_delivery", ofInvariant("EV-2"), consumerRun(func(ctx context.Context, d *consumerDrive) error {
		if err := d.send(ctx, d.events(d.l.Tenants[0], workload.CwJobType, 1, 8, "")); err != nil {
			return err
		}
		if err := d.open(ctx); err != nil {
			return err
		}
		if _, err := d.take(1); err != nil {
			return err
		}
		if err := d.advance(consumerJump); err != nil {
			return err
		}
		return d.expired(ctx)
	}))
}

// TestRunFaultsReportsAnAcknowledgedEventDeliveredAgain runs an ACK of a
// delivery of c_fan with a defect of the Adjudicator: an ACK makes its
// event wait for a redelivery, as a NAK does. The check of the Consumers
// reports EV-3 for the ACK after which the Consumer keeps the event.
func TestRunFaultsReportsAnAcknowledgedEventDeliveredAgain(t *testing.T) {
	checkDefect(t, "consumer_redelivers_acked_event", ofInvariant("EV-3"), consumerRun(func(ctx context.Context, d *consumerDrive) error {
		if err := d.send(ctx, d.events(d.l.Tenants[0], workload.CwJobType, 1, 8, "")); err != nil {
			return err
		}
		if err := d.open(ctx); err != nil {
			return err
		}
		got, err := d.take(1)
		if err != nil {
			return err
		}
		return d.settle(ctx, history.SettleAck, got...)
	}))
}

// TestRunFaultsReportsASettlementAfterItsAckWait verifies that settling an
// INFLIGHT delivery whose ack_wait elapsed before ConsumerExpire commits
// succeeds, and that with ack_after_expiry enabled, settling a delivery already
// transitioned to retry waiting (max_deliver > 1) commits and consumercheck
// reports EV-4.
func TestRunFaultsReportsASettlementAfterItsAckWait(t *testing.T) {
	checkDefect(t, "ack_after_expiry", ofInvariant("EV-4"), consumerRun(func(ctx context.Context, d *consumerDrive) error {
		if err := d.holdExpiry(true); err != nil {
			return err
		}
		if err := d.send(ctx, d.events(d.l.Tenants[0], workload.CwJobType, 2, 8, "")); err != nil {
			return err
		}
		if err := d.open(ctx); err != nil {
			return err
		}
		got, err := d.take(2)
		if err != nil {
			return err
		}
		// Close the Consume stream before expiring got[1] so no spare credit
		// can redeliver it after it moves to retry waiting.
		if err := d.cw.closeConn(); err != nil {
			return err
		}
		if err := d.advance(consumerJump); err != nil {
			return err
		}
		// While expiry is held, the INFLIGHT receipt of got[0] stays valid.
		before := d.s.rec.consumeCount()
		if err := d.settle(ctx, history.SettleAck, got[0]); err != nil {
			return err
		}
		recs := d.s.rec.consumeHistory()
		if len(recs) != before+1 || recs[before].Kind != history.ConsumeSettle || recs[before].Settle == nil {
			return fmt.Errorf("expected one ConsumeSettle record for got[0], got %d records", len(recs)-before)
		}
		sr := recs[before].Settle
		if sr.Outcome != history.OK || sr.Reason != "" || len(sr.Reasons) != 1 || sr.Reasons[0] != "" || sr.Error != "" {
			return fmt.Errorf("settlement of INFLIGHT got[0] while expiry held = (outcome=%s reason=%q reasons=%q error=%q), want OK with empty reason", sr.Outcome, sr.Reason, sr.Reasons, sr.Error)
		}
		if err := d.holdExpiry(false); err != nil {
			return err
		}
		// Advance past the stream upkeep sweep interval so a pass that already
		// ran while delivery_expiry_hold was enabled wakes and expires got[1].
		if err := d.advance(time.Minute); err != nil {
			return err
		}
		if err := d.expired(ctx); err != nil {
			return err
		}
		return d.settle(ctx, history.SettleAck, got[1])
	}))
}

// TestRunFaultsReportsDeliveriesOutOfOrder runs the deliveries of c_fan
// with a defect of the Adjudicator: a first delivery of a tenant takes its
// newest event that it can take. Three events of a tenant wait when the
// worker attaches, and the check of the Consumers reports EV-5 for the
// first delivery, which leaves an older event waiting.
func TestRunFaultsReportsDeliveriesOutOfOrder(t *testing.T) {
	checkDefect(t, "consumer_delivers_out_of_order", ofInvariant("EV-5"), consumerRun(func(ctx context.Context, d *consumerDrive) error {
		if err := d.send(ctx, d.events(d.l.Tenants[0], workload.CwJobType, 3, 8, "")); err != nil {
			return err
		}
		if err := d.open(ctx); err != nil {
			return err
		}
		_, err := d.take(1)
		return err
	}))
}

// TestRunFaultsReportsTwoEventsOfAnOrderingKeyInProcess runs the
// deliveries of c_fan with a defect of the Adjudicator: a first delivery
// takes an event whose ordering key an event in process holds. Three
// events of one ordering key wait, and the worker keeps the first delivery.
// It then emits an event without a key, and takes the deliveries up to
// that event. The server delivers the other events of the
// key before it, and the check of the Consumers reports EV-6.
func TestRunFaultsReportsTwoEventsOfAnOrderingKeyInProcess(t *testing.T) {
	checkDefect(t, "consumer_ignores_ordering_key", ofInvariant("EV-6"), consumerRun(func(ctx context.Context, d *consumerDrive) error {
		tn := d.l.Tenants[0]
		if err := d.send(ctx, d.events(tn, workload.CwJobType, 3, 8, "ok:9")); err != nil {
			return err
		}
		if err := d.open(ctx); err != nil {
			return err
		}
		if _, err := d.take(1); err != nil {
			return err
		}
		last := d.events(tn, workload.CwJobType, 1, 8, "")
		if err := d.send(ctx, last); err != nil {
			return err
		}
		return d.takeTag(tagOf(last, 0))
	}))
}

// TestRunFaultsReportsATenantOverMaxInflight runs the deliveries of c_fan
// with a defect of the Adjudicator: a first delivery does not check
// max_inflight_per_tenant. A tenant has two events more than the limit of
// c_fan waiting, and the worker keeps each delivery up to the limit. It
// then emits an event of another tenant, and takes the deliveries up to
// that event. The server delivers the events of the first
// tenant over the limit before it, and the check of the Consumers reports
// EV-7.
func TestRunFaultsReportsATenantOverMaxInflight(t *testing.T) {
	checkDefect(t, "consumer_ignores_max_inflight", ofInvariant("EV-7"), consumerRun(func(ctx context.Context, d *consumerDrive) error {
		spec, _ := workload.ConsumerSpecOf(workload.CwFanName)
		perTenant, _ := spec.Def.MaxInflightPerTenant.Get()
		limit := int(perTenant)
		if err := d.send(ctx, d.events(d.l.Tenants[0], workload.CwJobType, limit+2, 8, "")); err != nil {
			return err
		}
		if err := d.open(ctx); err != nil {
			return err
		}
		if _, err := d.take(limit); err != nil {
			return err
		}
		last := d.events(workload.FloodTenant(sqlmodel.DefaultTenantLayout(), d.l.Tenants), workload.CwJobType, 1, 8, "")
		if err := d.send(ctx, last); err != nil {
			return err
		}
		return d.takeTag(tagOf(last, 0))
	}))
}

// TestRunFaultsReportsATenantThatStarvesTheOthers runs the deliveries of
// c_fan with a defect of the Adjudicator: a decision of the deliveries goes
// on with the tenant that it delivered to. Two tenants of one shard have
// events waiting when the worker attaches, and the first decision delivers
// up to the credits of the worker. The check of the Consumers reports EV-8
// for the deliveries of that entry.
func TestRunFaultsReportsATenantThatStarvesTheOthers(t *testing.T) {
	checkDefect(t, "consumer_starves_other_tenants", ofInvariant("EV-8"), consumerRun(func(ctx context.Context, d *consumerDrive) error {
		if err := d.send(ctx, d.events(workload.FloodTenant(sqlmodel.DefaultTenantLayout(), d.l.Tenants), workload.CwJobType, workload.FloodEvents, 8, ""), d.events(d.l.Tenants[0], workload.CwJobType, 4, 8, "")); err != nil {
			return err
		}
		if err := d.open(ctx); err != nil {
			return err
		}
		_, err := d.take(workload.ConsumerWindow)
		return err
	}))
}

// TestRunFaultsReportsADLQOverItsMaxSize runs two TERMs of events of almost
// 1 MiB with a defect of the Adjudicator: the DLQ deletes no event for its
// dead_letter_max_size_per_tenant and its dead_letter_max_size. The DLQ of
// the tenant of c_fan then holds more than its limit, and the check of the
// Consumers reports EV-9.
func TestRunFaultsReportsADLQOverItsMaxSize(t *testing.T) {
	checkDefect(t, "consumer_ignores_dlq_max_size", ofInvariant("EV-9"), consumerRun(func(ctx context.Context, d *consumerDrive) error {
		if err := d.send(ctx, d.events(d.l.Tenants[0], workload.CwBigType, workload.BigEvents, workload.BigPayload, "")); err != nil {
			return err
		}
		if err := d.open(ctx); err != nil {
			return err
		}
		got, err := d.take(workload.BigEvents)
		if err != nil {
			return err
		}
		return d.settle(ctx, history.SettleTerm, got...)
	}))
}

// TestRunFaultsReportsAPurgeThatKeepsTheStateOfTheConsumers runs a PURGE
// TENANT of a tenant with a delivery in process of c_fan, with a defect of
// the Adjudicator: PURGE TENANT keeps the state of the Consumers for the
// tenant. The check of the Consumers reports TN-2.
func TestRunFaultsReportsAPurgeThatKeepsTheStateOfTheConsumers(t *testing.T) {
	checkDefect(t, "purge_keeps_consumer_state", ofInvariant("TN-2"), consumerRun(func(ctx context.Context, d *consumerDrive) error {
		tn := d.l.Tenants[0]
		if err := d.send(ctx, d.events(tn, workload.CwJobType, 2, 8, "")); err != nil {
			return err
		}
		if err := d.open(ctx); err != nil {
			return err
		}
		if _, err := d.take(1); err != nil {
			return err
		}
		return d.send(ctx, purgeFirstTenant(d.l, d.p)...)
	}))
}

// TestRunFaultsReportsASettlementOfAReceiptFromBeforeASeek runs a SEEK of
// c_fan TO EARLIEST for a tenant while a delivery of the tenant is in
// process, with a defect of the Adjudicator: a SEEK keeps the events in
// process of its tenant, and the epoch of the SEEKs that their receipts
// name. The worker ACKs the delivery after the SEEK, and the check of the
// Consumers reports EV-4 for the settlement of a delivery that started
// before the SEEK. The tenant has two more events, so that the ACK leaves
// the counts of the tenant, with which the check keeps the SEEKs of the
// tenant. The defect is not ack_after_expiry: that settlement is before the
// deadline of its delivery.
func TestRunFaultsReportsASettlementOfAReceiptFromBeforeASeek(t *testing.T) {
	checkDefect(t, "seek_accepts_stale_receipt", ofViolation("EV-4", "before the SEEK of its tenant at LSN"), consumerRun(func(ctx context.Context, d *consumerDrive) error {
		tn := d.l.Tenants[0]
		if err := d.send(ctx, d.events(tn, workload.CwJobType, 3, 8, "")); err != nil {
			return err
		}
		if err := d.open(ctx); err != nil {
			return err
		}
		got, err := d.take(1)
		if err != nil {
			return err
		}
		if err := d.send(ctx, d.p.SeekOpTo(tn, "EARLIEST")); err != nil {
			return err
		}
		return d.settle(ctx, history.SettleAck, got...)
	}))
}

// TestRunFaultsReportsASeekThatGivesTheEventsOfTheDLQ runs a SEEK of c_fan
// TO EARLIEST for a tenant with an event in the DLQ, with a defect of the
// Adjudicator: a SEEK gives the events in the DLQ again. The worker TERMs
// the delivery of the event before the SEEK, and the check of the Consumers
// reports EV-3 for an event in the DLQ that waits for a delivery too.
func TestRunFaultsReportsASeekThatGivesTheEventsOfTheDLQ(t *testing.T) {
	checkDefect(t, "seek_requeues_dlq_events", ofViolation("EV-3", "too, with no REDRIVE"), consumerRun(func(ctx context.Context, d *consumerDrive) error {
		tn := d.l.Tenants[0]
		if err := d.send(ctx, d.events(tn, workload.CwTermType, 1, 8, "")); err != nil {
			return err
		}
		if err := d.open(ctx); err != nil {
			return err
		}
		got, err := d.take(1)
		if err != nil {
			return err
		}
		if err := d.settle(ctx, history.SettleTerm, got...); err != nil {
			return err
		}
		return d.send(ctx, d.p.SeekOpTo(tn, "EARLIEST"))
	}))
}

// TestRunFaultsReportsARedriveThatKeepsTheRedriveCount runs a REDRIVE of
// c_fan for a tenant with an event in the DLQ, with a defect of the
// Adjudicator: a REDRIVE moves an event back with the redrive_count that it
// had in the DLQ. The worker TERMs the delivery of the event before the
// REDRIVE, and the check of the Consumers reports EV-1 for the event that
// the REDRIVE moves.
func TestRunFaultsReportsARedriveThatKeepsTheRedriveCount(t *testing.T) {
	checkDefect(t, "redrive_keeps_redrive_count", ofViolation("EV-1", "of a REDRIVE moves the event"), consumerRun(func(ctx context.Context, d *consumerDrive) error {
		tn := d.l.Tenants[0]
		if err := d.send(ctx, d.events(tn, workload.CwTermType, 1, 8, "")); err != nil {
			return err
		}
		if err := d.open(ctx); err != nil {
			return err
		}
		got, err := d.take(1)
		if err != nil {
			return err
		}
		if err := d.settle(ctx, history.SettleTerm, got...); err != nil {
			return err
		}
		return d.send(ctx, workload.ExecuteTxOp(tn, d.p.MarkedIn(tn, []history.Step{{SQL: "REDRIVE FROM dead_letters(" + workload.CwFanName + ")"}})...))
	}))
}

// crashPointsOnAServer is the run of the crash points of the scenario of
// batches on a server, at each boundary of its recording.
func crashPointsOnAServer(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
	return runServerCrashPoints(ctx, root, s, runtime.GOMAXPROCS(0), defects)
}

// TestRunFaultsReportsConsumerColdStartIgnoresInflight runs the crash
// points of the scenario on a server with a defect of the start of the
// Consumers: a start ignores the deliveries in process that the state
// holds. At the crash points where c_work holds a delivery that is not
// settled, the probe after the restart moves the clock past its deadline,
// the server neither ends nor delivers it again, and the harness reports
// EV-2.
func TestRunFaultsReportsConsumerColdStartIgnoresInflight(t *testing.T) {
	checkDefect(t, "consumer_cold_start_ignores_inflight", ofInvariant("EV-2"), crashPointsOnAServer)
}

// TestRunFaultsReportsSyncFromDiffSkipsDroppedSpans runs the crash points
// of the scenario on a server with a defect of the sync of the catalog: a
// sync from a difference of the catalog does not delete the spans of the
// dropped tables, columns, indexes, Streams, and Consumers. At the crash
// points where Meta is ahead of the checkpoint of shard_0, the probe after
// the restart finds the state of the dropped Stream of the scenario on
// shard_0, and the harness reports SH-3.
func TestRunFaultsReportsSyncFromDiffSkipsDroppedSpans(t *testing.T) {
	checkDefect(t, "sync_from_diff_skips_dropped_spans", ofInvariant("SH-3"), crashPointsOnAServer)
}

// control sends action of c_fan with Control, as the controller of the
// pauses does, and records it.
func (d *consumerDrive) control(ctx context.Context, action string) error {
	_, err := sendControl(ctx, d.cw.client.db, d.s.rec, d.s.worker, 0, action, workload.KindConsumer, workload.CwFanName)
	return err
}

// pollWait is the time for which poll waits for deliveries.
const pollWait = 300 * time.Millisecond

// poll takes the deliveries of the stream of Consume for pollWait, or until
// it took n, records them, and gives a credit for each.
func (d *consumerDrive) poll(n int) []*osmiav1.DeliveredMessage {
	var got []*osmiav1.DeliveredMessage
	wall := clock.Real{}
	for deadline := wall.Now().Add(pollWait); len(got) < n && wall.Now().Before(deadline); {
		msg, ok, ended := d.cw.conn.take()
		switch {
		case ok:
			d.cw.record(msg)
			d.cw.conn.credit(1)
			got = append(got, msg)
			continue
		case ended:
			return got
		}
		<-clock.NewTimer(wall, consumerPoll).C()
	}
	return got
}

// TestRunFaultsReportsADeliveryWhilePaused runs a pause of c_fan with a
// defect of the Adjudicator: a paused Consumer delivers as an active one
// does. The worker of c_fan attaches, the PAUSE of c_fan answers, and a
// batch emits events to c_fan after it. The server delivers them before the
// RESUME, and the check of the pauses reports EV-10 for a delivery of an
// event that came after the PAUSE. Without the defect, the events wait for
// the RESUME.
func TestRunFaultsReportsADeliveryWhilePaused(t *testing.T) {
	checkDefect(t, "consumer_delivers_while_paused", ofInvariant("EV-10"), consumerRun(func(ctx context.Context, d *consumerDrive) error {
		const n = 3
		if err := d.open(ctx); err != nil {
			return err
		}
		if err := d.control(ctx, workload.ActionPause); err != nil {
			return err
		}
		if err := d.send(ctx, d.events(d.l.Tenants[0], workload.CwJobType, n, 8, "")); err != nil {
			return err
		}
		got := d.poll(n)
		if err := d.control(ctx, workload.ActionResume); err != nil {
			return err
		}
		rest, err := d.take(n - len(got))
		if err != nil {
			return err
		}
		return d.settle(ctx, history.SettleAck, append(got, rest...)...)
	}))
}

// TestRunFaultsReportsADeliveryWhilePausedPastTheCredits runs a pause of
// c_fan with the defect of TestRunFaultsReportsADeliveryWhilePaused. Events
// wait for the worker of c_fan before it attaches, and it takes some of
// them before the PAUSE answers. After the PAUSE, it ACKs each delivery
// that it gets, and gives a credit for it. The server delivers more events
// before the RESUME than the credits that the worker gave before the PAUSE,
// and the check of the pauses reports EV-10. Without the defect, the worker
// gets at most the deliveries of those credits.
func TestRunFaultsReportsADeliveryWhilePausedPastTheCredits(t *testing.T) {
	checkDefect(t, "consumer_delivers_while_paused", ofInvariant("EV-10"), consumerRun(func(ctx context.Context, d *consumerDrive) error {
		const n = 4 * workload.ConsumerWindow
		if err := d.send(ctx, d.events(d.l.Tenants[0], workload.CwJobType, n, 8, "")); err != nil {
			return err
		}
		if err := d.open(ctx); err != nil {
			return err
		}
		got, err := d.take(workload.ConsumerWindow)
		if err != nil {
			return err
		}
		if err := d.settle(ctx, history.SettleAck, got...); err != nil {
			return err
		}
		if err := d.control(ctx, workload.ActionPause); err != nil {
			return err
		}
		taken := len(got)
		for taken < n {
			got := d.poll(1)
			if len(got) == 0 {
				break
			}
			if err := d.settle(ctx, history.SettleAck, got...); err != nil {
				return err
			}
			taken++
		}
		if err := d.control(ctx, workload.ActionResume); err != nil {
			return err
		}
		// c_fan has at most max_inflight_per_tenant events of the tenant in
		// process, so the worker ACKs each delivery before the next.
		for ; taken < n; taken++ {
			got, err := d.take(1)
			if err != nil {
				return err
			}
			if err := d.settle(ctx, history.SettleAck, got...); err != nil {
				return err
			}
		}
		return nil
	}))
}

// TestConsumerPauseHoldsTheDeliveriesThroughExpiryRedriveAndKill pauses
// c_fan while its worker holds two deliveries, and checks that the run
// keeps EV-10 and the other rules of the Consumers, and that it has the
// scenes of the pauses. While c_fan is paused, the worker extends and ACKs
// one delivery, the clock passes the ack_wait of the other, a batch emits
// an event, and another puts an event in the DLQ of c_fan and REDRIVEs it.
// The RESUME delivers the three events. Then a second PAUSE answers, and a
// kill ends the server: the next life reads c_fan paused.
func TestConsumerPauseHoldsTheDeliveriesThroughExpiryRedriveAndKill(t *testing.T) {
	NeedProcesses(t)
	seed, err := ResolveDefectSeed(*SeedFlag, NewSeed)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("the seed is %s; run it again with: go test -tags osmiatest ./test/harness -run '^%s$' -processes -seed=%s", seed, t.Name(), seed)
	run := consumerRunIn(serverLife{kill: &serverKill{Events: math.MaxInt32}}, func(ctx context.Context, d *consumerDrive) error {
		tn := d.l.Tenants[0]
		if err := d.send(ctx, d.events(tn, workload.CwJobType, 2, 8, "")); err != nil {
			return err
		}
		if err := d.open(ctx); err != nil {
			return err
		}
		held, err := d.take(2)
		if err != nil {
			return err
		}
		if err := d.control(ctx, workload.ActionPause); err != nil {
			return err
		}
		for _, action := range []string{history.SettleExtend, history.SettleAck} {
			if err := d.settle(ctx, action, held[0]); err != nil {
				return err
			}
			if !d.cw.settled {
				return fmt.Errorf("%s of a delivery of the paused %s did not take effect", action, workload.CwFanName)
			}
		}
		if err := d.advance(consumerJump); err != nil {
			return err
		}
		if err := d.expired(ctx); err != nil {
			return err
		}
		rng := rand.New(rand.NewPCG(1, 2))
		insert := workload.ExecuteTxOp(tn, d.p.MarkedIn(tn, []history.Step{d.p.DLQInsertStep(rng, workload.CwFanName, 1)})...)
		redrive := workload.ExecuteTxOp(tn, d.p.MarkedIn(tn, []history.Step{{SQL: "REDRIVE FROM dead_letters(" + workload.CwFanName + ")"}})...)
		if err := d.send(ctx, d.events(tn, workload.CwJobType, 1, 8, ""), insert, redrive, workload.PauseStatsOp(workload.KindConsumer, workload.CwFanName)); err != nil {
			return err
		}
		if got := d.poll(1); len(got) > 0 {
			return fmt.Errorf("the paused %s delivered the event %s", workload.CwFanName, check.PayloadTag(deliveredPayload(got[0])))
		}
		if err := d.control(ctx, workload.ActionPause); err != nil {
			return err
		}
		if err := d.control(ctx, workload.ActionResume); err != nil {
			return err
		}
		// The redelivery waits for retry_delay_min after the end of the
		// delivery, on the clock that stands still.
		if err := d.advance(time.Second); err != nil {
			return err
		}
		got, err := d.take(3)
		if err != nil {
			return err
		}
		if err := d.settle(ctx, history.SettleAck, got...); err != nil {
			return err
		}
		if err := d.control(ctx, workload.ActionPause); err != nil {
			return err
		}
		d.s.rec.mu.Lock()
		d.s.rec.killAt = len(d.s.rec.events) + 1
		d.s.rec.mu.Unlock()
		return d.send(ctx, workload.PauseStatsOp(workload.KindConsumer, workload.CwFanName))
	})
	res, _, err := run(Context(t), t.TempDir(), seed, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i, v := range res.Violations {
		t.Errorf("violation %d: %s", i, v)
	}
	for _, name := range []string{check.ScenePauseHeld, check.ScenePauseUnchanged, check.SceneSettleWhilePaused, check.SceneRedriveWhilePaused, check.SceneRedeliveredAfterPause, check.ScenePausedAcrossRestart} {
		if res.Scenes[name] == 0 {
			t.Errorf("the run has no scene of %s", name)
		}
	}
}

func startPlainServer(t *testing.T) (*serverClient, func()) {
	t.Helper()
	NeedProcesses(t)
	dir := t.TempDir()
	p, err := startServer(Context(t), dir, "life-0.spec.json", serverSpec{Args: serverArgs(filepath.Join(dir, "data"))}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if p.addr == "" {
		t.Fatalf("the server did not start: %s", p.stdout())
	}
	c, err := newServerClient(p.addr, history.EntryGRPC, authIdentity{})
	if err != nil {
		_, _, _ = endServer(p, dir, 0, syscall.SIGTERM)
		t.Fatal(err)
	}
	return c, func() {
		c.close()
		if _, _, err := endServer(p, dir, 0, syscall.SIGTERM); err != nil {
			t.Error(err)
		}
	}
}

type subSnap struct {
	target     string
	maxDeliver uint64
}

func openConsumeTracked(ctx context.Context, db osmiav1connect.DatabaseServiceClient, consumer string, n int, credits uint32) (*consumeConn, *atomic.Pointer[subSnap], error) {
	var sub atomic.Pointer[subSnap]
	conn, err := openConsumeWith(ctx, db, consumer, "", n, credits, func(r *osmiav1.SubscribeResult) {
		sub.Store(&subSnap{target: r.GetTarget(), maxDeliver: r.GetMaxDeliver()})
	})
	return conn, &sub, err
}

func termErrorOf(conn *consumeConn) (consumeTerm, bool) {
	conn.mu.Lock()
	defer conn.mu.Unlock()
	return conn.term, conn.term != nil
}

func waitForSubscribed(t *testing.T, conn *consumeConn, sub *atomic.Pointer[subSnap]) subSnap {
	t.Helper()
	for range takeTries {
		if got := sub.Load(); got != nil {
			return *got
		}
		if _, _, ended := conn.take(); ended {
			te, has := termErrorOf(conn)
			t.Fatalf("stream ended before SubscribeResult: has=%t err=%+v", has, te)
		}
		<-clock.NewTimer(clock.Real{}, consumerPoll).C()
	}
	t.Fatal("timed out waiting for SubscribeResult")
	return subSnap{}
}

func waitForDelivery(t *testing.T, conn *consumeConn) *osmiav1.DeliveredMessage {
	t.Helper()
	for range takeTries {
		msg, ok, ended := conn.take()
		switch {
		case ok:
			return msg
		case ended:
			te, has := termErrorOf(conn)
			t.Fatalf("stream ended before delivery: has=%t err=%+v", has, te)
		}
		<-clock.NewTimer(clock.Real{}, consumerPoll).C()
	}
	t.Fatal("timed out waiting for delivery")
	return nil
}

func waitForEnded(t *testing.T, conn *consumeConn) {
	t.Helper()
	for range takeTries {
		if _, _, ended := conn.take(); ended {
			return
		}
		<-clock.NewTimer(clock.Real{}, consumerPoll).C()
	}
	t.Fatal("timed out waiting for stream termination")
}

func assertDLQMaxDeliver(ctx context.Context, t *testing.T, c *serverClient, target string, wantDeliver uint64) {
	t.Helper()
	res, err := c.send(ctx, &history.Request{Body: history.QueryRequest{Step: history.Step{SQL: "SELECT _dead_letter_reason, _deliver_count FROM dead_letters(" + target + ")"}}})
	if err != nil {
		t.Fatalf("read dead_letters(%s): %v", target, err)
	}
	rows := res.Results[0].Rows
	if len(rows) != 1 {
		t.Fatalf("dead_letters(%s) has %d rows, want 1", target, len(rows))
	}
	if got := *rows[0][0].String; got != "MAX_DELIVER" {
		t.Errorf("dead_letters(%s) reason = %q, want MAX_DELIVER", target, got)
	}
	if got := *rows[0][1].Uint64; got != wantDeliver {
		t.Errorf("dead_letters(%s) deliver_count = %d, want %d", target, got, wantDeliver)
	}
}

// TestConsumeOnlineAlterMaxDeliverAndDLQBoundaries exercises online
// ALTER { CONSUMER | QUEUE | SCHEDULE } SET (max_deliver = ...) raising and
// lowering max_deliver while deliveries are in flight against a real server,
// checking SubscribeResult, DeliveredMessage.max_deliver, and DLQ transitions.
func TestConsumeOnlineAlterMaxDeliverAndDLQBoundaries(t *testing.T) {
	c, cleanup := startPlainServer(t)
	defer cleanup()
	ctx := Context(t)
	const eventCols = "(type STRING, payload BYTES)"
	mustExec(ctx, t, c, "",
		history.Step{SQL: "CREATE STREAM s_md " + eventCols},
		history.Step{SQL: "CREATE CONSUMER c_md ON s_md START AT EARLIEST WITH (ack_wait = '1 minute', max_deliver = 2, retry_delay_min = '1 millisecond', retry_delay_max = '2 milliseconds')"},
		history.Step{SQL: "CREATE QUEUE q_md " + eventCols + " WITH (ack_wait = '1 minute', max_deliver = 2, retry_delay_min = '1 millisecond', retry_delay_max = '2 milliseconds')"},
		history.Step{SQL: "CREATE SCHEDULE sc_md WITH (cron = '0 0 1 1 *', ack_wait = '1 minute', max_deliver = 2, retry_delay_min = '1 millisecond', retry_delay_max = '2 milliseconds')"},
	)

	cases := []struct {
		name    string
		kind    string
		target  string
		enqueue func(payload string) history.Step
	}{
		{
			name:   "consumer",
			kind:   "CONSUMER",
			target: "c_md",
			enqueue: func(payload string) history.Step {
				return history.Step{SQL: "EMIT INTO s_md (type, payload) VALUES ('job', $p1)", Params: []history.Value{history.BytesValue([]byte(payload))}}
			},
		},
		{
			name:   "queue",
			kind:   "QUEUE",
			target: "q_md",
			enqueue: func(payload string) history.Step {
				return history.Step{SQL: "EMIT INTO q_md (type, payload) VALUES ('job', $p1)", Params: []history.Value{history.BytesValue([]byte(payload))}}
			},
		},
		{
			name:   "schedule",
			kind:   "SCHEDULE",
			target: "sc_md",
			enqueue: func(string) history.Step {
				return history.Step{SQL: "TRIGGER SCHEDULE sc_md"}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mustExec(ctx, t, c, "", tc.enqueue("first"))
			conn1, sub1, err := openConsumeTracked(ctx, c.db, tc.target, 0, 1)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if _, cerr := conn1.close(); cerr != nil {
					t.Error(cerr)
				}
			}()
			if sub := waitForSubscribed(t, conn1, sub1); sub.target != "public."+tc.target || sub.maxDeliver != 2 {
				t.Fatalf("initial SubscribeResult = %+v, want target=public.%s max_deliver=2", sub, tc.target)
			}
			m1 := waitForDelivery(t, conn1)
			if m1.GetDeliverCount() != 1 || m1.GetMaxDeliver() != 2 {
				t.Fatalf("delivery 1 = count:%d max_deliver:%d, want 1 and 2", m1.GetDeliverCount(), m1.GetMaxDeliver())
			}
			if err := sendSettlement(ctx, c.db, history.Settlement{Receipt: m1.GetReceipt(), Action: history.SettleNak, Target: tc.target}); err != nil {
				t.Fatal(err)
			}
			conn1.credit(1)
			m1d2 := waitForDelivery(t, conn1)
			if m1d2.GetEventId() != m1.GetEventId() || m1d2.GetDeliverCount() != 2 || m1d2.GetMaxDeliver() != 2 {
				t.Fatalf("delivery 2 = event:%s count:%d max_deliver:%d, want %s count:2 max_deliver:2", m1d2.GetEventId(), m1d2.GetDeliverCount(), m1d2.GetMaxDeliver(), m1.GetEventId())
			}

			// Raise max_deliver from 2 to 4 while delivery 2 is in flight.
			mustExec(ctx, t, c, "", history.Step{SQL: "ALTER " + tc.kind + " " + tc.target + " SET (max_deliver = 4)"})
			conn2, sub2, err := openConsumeTracked(ctx, c.db, tc.target, 1, 0)
			if err != nil {
				t.Fatal(err)
			}
			if sub := waitForSubscribed(t, conn2, sub2); sub.target != "public."+tc.target || sub.maxDeliver != 4 {
				t.Errorf("after raise SubscribeResult = %+v, want target=public.%s max_deliver=4", sub, tc.target)
			}
			if _, cerr := conn2.close(); cerr != nil {
				t.Error(cerr)
			}

			// NAK at deliver_count=2 must now redeliver (not dead-letter) with max_deliver=4.
			if err := sendSettlement(ctx, c.db, history.Settlement{Receipt: m1d2.GetReceipt(), Action: history.SettleNak, Target: tc.target}); err != nil {
				t.Fatal(err)
			}
			conn1.credit(1)
			m1d3 := waitForDelivery(t, conn1)
			if m1d3.GetEventId() != m1.GetEventId() || m1d3.GetDeliverCount() != 3 || m1d3.GetMaxDeliver() != 4 {
				t.Fatalf("after raise delivery 3 = event:%s count:%d max_deliver:%d, want %s count:3 max_deliver:4", m1d3.GetEventId(), m1d3.GetDeliverCount(), m1d3.GetMaxDeliver(), m1.GetEventId())
			}

			// Lower max_deliver from 4 to 3 while delivery 3 is in flight.
			mustExec(ctx, t, c, "", history.Step{SQL: "ALTER " + tc.kind + " " + tc.target + " SET (max_deliver = 3)"})
			conn3, sub3, err := openConsumeTracked(ctx, c.db, tc.target, 2, 0)
			if err != nil {
				t.Fatal(err)
			}
			if sub := waitForSubscribed(t, conn3, sub3); sub.target != "public."+tc.target || sub.maxDeliver != 3 {
				t.Errorf("after lower SubscribeResult = %+v, want target=public.%s max_deliver=3", sub, tc.target)
			}
			if _, cerr := conn3.close(); cerr != nil {
				t.Error(cerr)
			}

			// NAK at deliver_count=3 must now move the event to the DLQ with MAX_DELIVER.
			if err := sendSettlement(ctx, c.db, history.Settlement{Receipt: m1d3.GetReceipt(), Action: history.SettleNak, Target: tc.target}); err != nil {
				t.Fatal(err)
			}
			assertDLQMaxDeliver(ctx, t, c, tc.target, 3)

			// Enqueue and deliver a second event on the original stream with max_deliver=3.
			mustExec(ctx, t, c, "", tc.enqueue("second"))
			conn1.credit(1)
			m2 := waitForDelivery(t, conn1)
			if m2.GetEventId() == m1.GetEventId() || m2.GetMaxDeliver() != 3 {
				t.Fatalf("second event = event:%s max_deliver:%d, want different from %s and max_deliver:3", m2.GetEventId(), m2.GetMaxDeliver(), m1.GetEventId())
			}
			if err := sendSettlement(ctx, c.db, history.Settlement{Receipt: m2.GetReceipt(), Action: history.SettleAck, Target: tc.target}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestConsumeOnlineQueueRenameDetachment verifies that ALTER QUEUE RENAME TO
// (alone and combined with CREATE QUEUE reusing the old name in one catalog
// transaction) detaches open Consume streams subscribed via bare or qualified
// old names with OBJECT_NOT_FOUND (objectType="QUEUE", objectName="public.<q>"),
// preserves that error across close, and leaves workers on the renamed and
// newly created Queues consuming cleanly.
func TestConsumeOnlineQueueRenameDetachment(t *testing.T) {
	c, cleanup := startPlainServer(t)
	defer cleanup()
	ctx := Context(t)

	assertDetached := func(t *testing.T, conn *consumeConn, wantName string) {
		t.Helper()
		waitForEnded(t, conn)
		check := func(phase string) {
			te, ok := termErrorOf(conn)
			if !ok {
				t.Fatalf("%s: missing preserved terminal receive error", phase)
			}
			re, isRemote := te.(consumeRemoteError)
			if !isRemote || re.reason != reasons.ObjectNotFound.Reason() || re.objectType != "QUEUE" || re.objectName != wantName {
				t.Fatalf("%s: termError = %#v, want consumeRemoteError OBJECT_NOT_FOUND QUEUE %q", phase, te, wantName)
			}
		}
		check("before close")
		if _, err := conn.close(); err != nil {
			t.Errorf("close returned unexpected framing error: %v", err)
		}
		check("after close")
	}

	t.Run("rename only", func(t *testing.T) {
		mustExec(ctx, t, c, "", history.Step{SQL: "CREATE QUEUE q_det (type STRING, payload BYTES) WITH (max_deliver = 3)"})
		wBare, subBare, err := openConsumeTracked(ctx, c.db, "q_det", 0, workload.ConsumerWindow)
		if err != nil {
			t.Fatal(err)
		}
		wQual, subQual, err := openConsumeTracked(ctx, c.db, "public.q_det", 1, workload.ConsumerWindow)
		if err != nil {
			t.Fatal(err)
		}
		if sub := waitForSubscribed(t, wBare, subBare); sub.target != "public.q_det" || sub.maxDeliver != 3 {
			t.Fatalf("wBare SubscribeResult = %+v, want public.q_det max_deliver=3", sub)
		}
		if sub := waitForSubscribed(t, wQual, subQual); sub.target != "public.q_det" || sub.maxDeliver != 3 {
			t.Fatalf("wQual SubscribeResult = %+v, want public.q_det max_deliver=3", sub)
		}

		mustExec(ctx, t, c, "", history.Step{SQL: "ALTER QUEUE q_det RENAME TO q_det2"})
		assertDetached(t, wBare, "public.q_det")
		assertDetached(t, wQual, "public.q_det")

		wNew, subNew, err := openConsumeTracked(ctx, c.db, "public.q_det2", 2, workload.ConsumerWindow)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if _, cerr := wNew.close(); cerr != nil {
				t.Error(cerr)
			}
		}()
		if sub := waitForSubscribed(t, wNew, subNew); sub.target != "public.q_det2" || sub.maxDeliver != 3 {
			t.Fatalf("wNew SubscribeResult = %+v, want public.q_det2 max_deliver=3", sub)
		}
		mustExec(ctx, t, c, "", history.Step{SQL: "EMIT INTO q_det2 (type, payload) VALUES ('job', $p1)", Params: []history.Value{history.BytesValue([]byte("after-rename"))}})
		msg := waitForDelivery(t, wNew)
		if got := string(deliveredPayload(msg)); got != "after-rename" || msg.GetMaxDeliver() != 3 {
			t.Fatalf("wNew delivery = payload:%q max_deliver:%d, want after-rename and 3", got, msg.GetMaxDeliver())
		}
		if err := sendSettlement(ctx, c.db, history.Settlement{Receipt: msg.GetReceipt(), Action: history.SettleAck, Target: "public.q_det2"}); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("rename and recreate same name in one catalog tx", func(t *testing.T) {
		mustExec(ctx, t, c, "", history.Step{SQL: "CREATE QUEUE qr_det (type STRING, payload BYTES) WITH (max_deliver = 3)"})
		wBare, subBare, err := openConsumeTracked(ctx, c.db, "qr_det", 0, workload.ConsumerWindow)
		if err != nil {
			t.Fatal(err)
		}
		wQual, subQual, err := openConsumeTracked(ctx, c.db, "public.qr_det", 1, workload.ConsumerWindow)
		if err != nil {
			t.Fatal(err)
		}
		if sub := waitForSubscribed(t, wBare, subBare); sub.target != "public.qr_det" || sub.maxDeliver != 3 {
			t.Fatalf("wBare SubscribeResult = %+v, want public.qr_det max_deliver=3", sub)
		}
		if sub := waitForSubscribed(t, wQual, subQual); sub.target != "public.qr_det" || sub.maxDeliver != 3 {
			t.Fatalf("wQual SubscribeResult = %+v, want public.qr_det max_deliver=3", sub)
		}

		mustExec(ctx, t, c, "",
			history.Step{SQL: "ALTER QUEUE qr_det RENAME TO qr_det2"},
			history.Step{SQL: "CREATE QUEUE qr_det (type STRING, payload BYTES) WITH (max_deliver = 7)"},
		)
		assertDetached(t, wBare, "public.qr_det")
		assertDetached(t, wQual, "public.qr_det")

		wRenamed, subRenamed, err := openConsumeTracked(ctx, c.db, "public.qr_det2", 2, workload.ConsumerWindow)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if _, cerr := wRenamed.close(); cerr != nil {
				t.Error(cerr)
			}
		}()
		wRecreated, subRecreated, err := openConsumeTracked(ctx, c.db, "public.qr_det", 3, workload.ConsumerWindow)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if _, cerr := wRecreated.close(); cerr != nil {
				t.Error(cerr)
			}
		}()
		if sub := waitForSubscribed(t, wRenamed, subRenamed); sub.target != "public.qr_det2" || sub.maxDeliver != 3 {
			t.Fatalf("wRenamed SubscribeResult = %+v, want public.qr_det2 max_deliver=3", sub)
		}
		if sub := waitForSubscribed(t, wRecreated, subRecreated); sub.target != "public.qr_det" || sub.maxDeliver != 7 {
			t.Fatalf("wRecreated SubscribeResult = %+v, want public.qr_det max_deliver=7", sub)
		}
		mustExec(ctx, t, c, "",
			history.Step{SQL: "EMIT INTO qr_det2 (type, payload) VALUES ('job', $p1)", Params: []history.Value{history.BytesValue([]byte("old-queue"))}},
			history.Step{SQL: "EMIT INTO qr_det (type, payload) VALUES ('job', $p1)", Params: []history.Value{history.BytesValue([]byte("new-queue"))}},
		)
		mOld := waitForDelivery(t, wRenamed)
		if got := string(deliveredPayload(mOld)); got != "old-queue" || mOld.GetMaxDeliver() != 3 {
			t.Fatalf("wRenamed delivery = payload:%q max_deliver:%d, want old-queue and 3", got, mOld.GetMaxDeliver())
		}
		mNew := waitForDelivery(t, wRecreated)
		if got := string(deliveredPayload(mNew)); got != "new-queue" || mNew.GetMaxDeliver() != 7 {
			t.Fatalf("wRecreated delivery = payload:%q max_deliver:%d, want new-queue and 7", got, mNew.GetMaxDeliver())
		}
		if err := sendSettlement(ctx, c.db, history.Settlement{Receipt: mOld.GetReceipt(), Action: history.SettleAck, Target: "public.qr_det2"}); err != nil {
			t.Fatal(err)
		}
		if err := sendSettlement(ctx, c.db, history.Settlement{Receipt: mNew.GetReceipt(), Action: history.SettleAck, Target: "public.qr_det"}); err != nil {
			t.Fatal(err)
		}
	})
}

type fakeConsumeHandler struct {
	osmiav1connect.UnimplementedDatabaseServiceHandler
	frames  []*osmiav1.ConsumeResponse
	termErr error
}

func (f *fakeConsumeHandler) Consume(_ context.Context, stream osmiav1connect.DatabaseServiceConsumeServerStream) error {
	if _, err := stream.Receive(); err != nil {
		return err
	}
	for _, frame := range f.frames {
		if err := stream.Send(frame); err != nil {
			return err
		}
	}
	return f.termErr
}

type scriptedCompactSide struct {
	frames  []*osmiav1.ConsumeResponse
	termErr error
	idx     int
	closed  bool
}

func (s *scriptedCompactSide) waiting(context.Context) (bool, error) { return true, nil }
func (s *scriptedCompactSide) send(*osmiav1.ConsumeRequest) error    { return nil }
func (s *scriptedCompactSide) receive() (*osmiav1.ConsumeResponse, error) {
	if s.idx >= len(s.frames) {
		if s.termErr != nil {
			return nil, s.termErr
		}
		return nil, errors.New("unexpected receive")
	}
	res := s.frames[s.idx]
	s.idx++
	return res, nil
}
func (s *scriptedCompactSide) settle(context.Context, history.Settlement) (settleAnswer, error) {
	return settleAnswer{outcome: history.OK}, nil
}
func (s *scriptedCompactSide) close() { s.closed = true }

// TestConsumeMalformedStreamFramingRejected verifies that openConsumeWith and
// driveCompact reject malformed Consume response framing and preserve both
// framing errors and remote OBJECT_NOT_FOUND metadata across close.
func TestConsumeMalformedStreamFramingRejected(t *testing.T) {
	subFrame := &osmiav1.ConsumeResponse{Result: &osmiav1.ConsumeResponse_Subscribed{Subscribed: &osmiav1.SubscribeResult{Target: "public.c_work", MaxDeliver: 3}}}
	msgFrame := &osmiav1.ConsumeResponse{Result: &osmiav1.ConsumeResponse_Message{Message: &osmiav1.DeliveredMessage{Receipt: "r1", EventId: "e1", MaxDeliver: 3}}}
	emptyFrame := &osmiav1.ConsumeResponse{}

	startFake := func(t *testing.T, frames []*osmiav1.ConsumeResponse, termErr error) (*serverClient, func()) {
		t.Helper()
		rpc := connect.NewServer()
		osmiav1connect.RegisterDatabaseServiceHandler(rpc, &fakeConsumeHandler{frames: frames, termErr: termErr})
		mux := http.NewServeMux()
		connecthttp.Mount(mux, rpc)
		srv := httptest.NewUnstartedServer(mux)
		var protocols http.Protocols
		protocols.SetUnencryptedHTTP2(true)
		srv.Config.Protocols = &protocols
		srv.Start()
		client, err := newServerClient(srv.Listener.Addr().String(), history.EntryGRPC, authIdentity{})
		if err != nil {
			srv.Close()
			t.Fatal(err)
		}
		return client, func() {
			client.close()
			srv.CloseClientConnections()
			srv.Close()
		}
	}

	for _, tc := range []struct {
		name   string
		frames []*osmiav1.ConsumeResponse
		want   string
	}{
		{"eof before subscribe", nil, "EOF before SubscribeResult"},
		{"message before subscribe", []*osmiav1.ConsumeResponse{msgFrame}, "DeliveredMessage before SubscribeResult"},
		{"duplicate subscribe", []*osmiav1.ConsumeResponse{subFrame, subFrame}, "duplicate SubscribeResult"},
		{"empty oneof before subscribe", []*osmiav1.ConsumeResponse{emptyFrame}, "empty ConsumeResponse oneof"},
		{"empty oneof after subscribe", []*osmiav1.ConsumeResponse{subFrame, emptyFrame}, "empty ConsumeResponse oneof"},
	} {
		t.Run("openConsumeWith/"+tc.name, func(t *testing.T) {
			client, stop := startFake(t, tc.frames, nil)
			defer stop()
			conn, err := openConsumeWith(Context(t), client.db, "c_work", "", 0, 1, nil)
			if err != nil {
				t.Fatal(err)
			}
			waitForEnded(t, conn)
			_, cerr := conn.close()
			if cerr == nil || !strings.Contains(cerr.Error(), tc.want) {
				t.Fatalf("close err = %v, want substring %q", cerr, tc.want)
			}
			te, ok := termErrorOf(conn)
			fe, isFrame := te.(consumeFrameError)
			if !ok || !isFrame || !strings.Contains(fe.err.Error(), tc.want) {
				t.Fatalf("termError = (%#v, %t), want consumeFrameError containing %q", te, ok, tc.want)
			}
		})
	}

	t.Run("openConsumeWith preserves remote OBJECT_NOT_FOUND across close", func(t *testing.T) {
		ce := connect.NewError(connect.CodeNotFound, "queue not found")
		det, err := connectproto.NewErrorDetail(&errdetails.ErrorInfo{
			Reason:   reasons.ObjectNotFound.Reason(),
			Metadata: map[string]string{"objectType": "QUEUE", "objectName": "public.q_old"},
		})
		if err != nil {
			t.Fatal(err)
		}
		ce = ce.WithDetail(det)
		client, stop := startFake(t, []*osmiav1.ConsumeResponse{subFrame}, ce)
		defer stop()
		conn, err := openConsumeWith(Context(t), client.db, "q_old", "", 0, 1, nil)
		if err != nil {
			t.Fatal(err)
		}
		waitForEnded(t, conn)
		if _, cerr := conn.close(); cerr != nil {
			t.Errorf("close returned unexpected framing error: %v", cerr)
		}
		te, ok := termErrorOf(conn)
		re, isRemote := te.(consumeRemoteError)
		if !ok || !isRemote || re.reason != reasons.ObjectNotFound.Reason() || re.objectType != "QUEUE" || re.objectName != "public.q_old" {
			t.Fatalf("termError = (%#v, %t), want consumeRemoteError OBJECT_NOT_FOUND QUEUE public.q_old", te, ok)
		}
	})

	for _, tc := range []struct {
		name    string
		frames  []*osmiav1.ConsumeResponse
		termErr error
		want    string
	}{
		{"eof before subscribe", nil, io.EOF, "EOF before SubscribeResult"},
		{"message before subscribe", []*osmiav1.ConsumeResponse{msgFrame}, nil, "expected SubscribeResult handshake"},
		{"empty oneof before subscribe", []*osmiav1.ConsumeResponse{emptyFrame}, nil, "empty ConsumeResponse oneof"},
		{"duplicate subscribe", []*osmiav1.ConsumeResponse{subFrame, subFrame}, nil, "expected DeliveredMessage"},
		{"empty oneof after subscribe", []*osmiav1.ConsumeResponse{subFrame, emptyFrame}, nil, "empty ConsumeResponse oneof"},
	} {
		t.Run("driveCompact/"+tc.name, func(t *testing.T) {
			side := &scriptedCompactSide{frames: tc.frames, termErr: tc.termErr}
			_, _, err := driveCompact(Context(t), side, 0, 0, &recorder{})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("driveCompact err = %v, want substring %q", err, tc.want)
			}
			if !side.closed {
				t.Error("driveCompact did not close the stream")
			}
		})
	}
}

type scriptedConsumeStream struct {
	ctx        context.Context
	creditErr  error
	creditSent atomic.Int32
	frames     []*osmiav1.ConsumeResponse
	termErr    error
	block      bool
	idx        int
}

func (s *scriptedConsumeStream) Send(req *osmiav1.ConsumeRequest) error {
	if req.GetCredit() != nil {
		s.creditSent.Add(1)
		return s.creditErr
	}
	return nil
}

func (s *scriptedConsumeStream) Receive() (*osmiav1.ConsumeResponse, error) {
	if s.idx < len(s.frames) {
		f := s.frames[s.idx]
		s.idx++
		return f, nil
	}
	if s.block {
		<-s.ctx.Done()
		return nil, s.ctx.Err()
	}
	return nil, s.termErr
}

func (s *scriptedConsumeStream) Close() error { return nil }

type failCreditStream struct {
	inner      consumeStream
	creditErr  error
	creditSent atomic.Int32
}

func (f *failCreditStream) Send(req *osmiav1.ConsumeRequest) error {
	if req.GetCredit() != nil {
		f.creditSent.Add(1)
		return f.creditErr
	}
	return f.inner.Send(req)
}

func (f *failCreditStream) Receive() (*osmiav1.ConsumeResponse, error) { return f.inner.Receive() }
func (f *failCreditStream) Close() error                               { return f.inner.Close() }

// TestConsumeCreditSendErrorPreservesPrimaryOutcome forces the initial
// PullCredit Send to fail before Receive runs and verifies that remote errors
// and framing violations still win, while a clean EOF after SubscribeResult
// falls back to creditErr unless the client closed the stream.
func TestConsumeCreditSendErrorPreservesPrimaryOutcome(t *testing.T) {
	subFrame := &osmiav1.ConsumeResponse{Result: &osmiav1.ConsumeResponse_Subscribed{Subscribed: &osmiav1.SubscribeResult{Target: "public.q_old", MaxDeliver: 3}}}
	emptyFrame := &osmiav1.ConsumeResponse{}
	creditSendErr := errors.New("initial credit send failed")

	notFound := connect.NewError(connect.CodeNotFound, "queue not found")
	det, err := connectproto.NewErrorDetail(&errdetails.ErrorInfo{
		Reason:   reasons.ObjectNotFound.Reason(),
		Metadata: map[string]string{"objectType": "QUEUE", "objectName": "public.q_old"},
	})
	if err != nil {
		t.Fatal(err)
	}
	notFound = notFound.WithDetail(det)

	t.Run("remote OBJECT_NOT_FOUND wins", func(t *testing.T) {
		rpc := connect.NewServer()
		osmiav1connect.RegisterDatabaseServiceHandler(rpc, &fakeConsumeHandler{frames: []*osmiav1.ConsumeResponse{subFrame}, termErr: notFound})
		mux := http.NewServeMux()
		connecthttp.Mount(mux, rpc)
		srv := httptest.NewUnstartedServer(mux)
		var protocols http.Protocols
		protocols.SetUnencryptedHTTP2(true)
		srv.Config.Protocols = &protocols
		srv.Start()
		client, err := newServerClient(srv.Listener.Addr().String(), history.EntryGRPC, authIdentity{})
		if err != nil {
			srv.Close()
			t.Fatal(err)
		}
		defer func() {
			client.close()
			srv.CloseClientConnections()
			srv.Close()
		}()
		ctx, cancel := context.WithCancel(Context(t))
		realStream, err := client.db.Consume(ctx)
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		st := &failCreditStream{inner: realStream, creditErr: creditSendErr}
		conn := startConsumeConn(st, "q_old", "", 0, 1, cancel, nil)
		waitForEnded(t, conn)
		if _, cerr := conn.close(); cerr != nil {
			t.Fatalf("close returned unexpected error: %v", cerr)
		}
		if got := st.creditSent.Load(); got != 1 {
			t.Fatalf("credit Send calls = %d, want 1", got)
		}
		te, ok := termErrorOf(conn)
		re, isRemote := te.(consumeRemoteError)
		if !ok || !isRemote || re.reason != reasons.ObjectNotFound.Reason() || re.objectType != "QUEUE" || re.objectName != "public.q_old" {
			t.Fatalf("termError = (%#v, %t), want consumeRemoteError OBJECT_NOT_FOUND QUEUE public.q_old", te, ok)
		}
	})

	t.Run("empty oneof frame error wins", func(t *testing.T) {
		ctx, cancel := context.WithCancel(Context(t))
		st := &scriptedConsumeStream{ctx: ctx, creditErr: creditSendErr, frames: []*osmiav1.ConsumeResponse{subFrame, emptyFrame}}
		conn := startConsumeConn(st, "c_work", "", 0, 1, cancel, nil)
		waitForEnded(t, conn)
		_, cerr := conn.close()
		if cerr == nil || !strings.Contains(cerr.Error(), "empty ConsumeResponse oneof") {
			t.Fatalf("close err = %v, want substring %q", cerr, "empty ConsumeResponse oneof")
		}
		if got := st.creditSent.Load(); got != 1 {
			t.Fatalf("credit Send calls = %d, want 1", got)
		}
		te, ok := termErrorOf(conn)
		if _, isFrame := te.(consumeFrameError); !ok || !isFrame {
			t.Fatalf("termError = (%#v, %t), want consumeFrameError", te, ok)
		}
	})

	t.Run("eof before subscribe wins", func(t *testing.T) {
		ctx, cancel := context.WithCancel(Context(t))
		st := &scriptedConsumeStream{ctx: ctx, creditErr: creditSendErr, termErr: io.EOF}
		conn := startConsumeConn(st, "c_work", "", 0, 1, cancel, nil)
		waitForEnded(t, conn)
		_, cerr := conn.close()
		if cerr == nil || !strings.Contains(cerr.Error(), "EOF before SubscribeResult") {
			t.Fatalf("close err = %v, want substring %q", cerr, "EOF before SubscribeResult")
		}
		if got := st.creditSent.Load(); got != 1 {
			t.Fatalf("credit Send calls = %d, want 1", got)
		}
		te, ok := termErrorOf(conn)
		if _, isFrame := te.(consumeFrameError); !ok || !isFrame {
			t.Fatalf("termError = (%#v, %t), want consumeFrameError", te, ok)
		}
	})

	t.Run("eof after subscribe falls back to creditErr", func(t *testing.T) {
		ctx, cancel := context.WithCancel(Context(t))
		st := &scriptedConsumeStream{ctx: ctx, creditErr: creditSendErr, frames: []*osmiav1.ConsumeResponse{subFrame}, termErr: io.EOF}
		conn := startConsumeConn(st, "c_work", "", 0, 1, cancel, nil)
		waitForEnded(t, conn)
		if _, cerr := conn.close(); cerr != nil {
			t.Fatalf("close returned unexpected error: %v", cerr)
		}
		if got := st.creditSent.Load(); got != 1 {
			t.Fatalf("credit Send calls = %d, want 1", got)
		}
		te, ok := termErrorOf(conn)
		le, isLocal := te.(consumeLocalError)
		if !ok || !isLocal || !errors.Is(le.err, creditSendErr) {
			t.Fatalf("termError = (%#v, %t), want consumeLocalError wrapping creditSendErr", te, ok)
		}
	})

	t.Run("client close suppresses creditErr fallback", func(t *testing.T) {
		ctx, cancel := context.WithCancel(Context(t))
		st := &scriptedConsumeStream{ctx: ctx, creditErr: creditSendErr, frames: []*osmiav1.ConsumeResponse{subFrame}, block: true}
		conn := startConsumeConn(st, "c_work", "", 0, 1, cancel, nil)
		if _, cerr := conn.close(); cerr != nil {
			t.Fatalf("close returned unexpected error: %v", cerr)
		}
		if got := st.creditSent.Load(); got != 1 {
			t.Fatalf("credit Send calls = %d, want 1", got)
		}
		if te, ok := termErrorOf(conn); ok || te != nil {
			t.Fatalf("termError = (%#v, %t), want (nil, false)", te, ok)
		}
	})
}

type delayedConsumeStep struct {
	delay time.Duration
	frame *osmiav1.ConsumeResponse
	err   error
}

type delayedConnectStream struct {
	steps     []delayedConsumeStep
	idx       int
	block     bool
	gate      chan struct{}
	closeOnce sync.Once
	closed    atomic.Bool
}

func (s *delayedConnectStream) SendHeaders() error { return nil }
func (s *delayedConnectStream) Send(any) error     { return nil }
func (s *delayedConnectStream) CloseSend() error   { return nil }

func (s *delayedConnectStream) Receive(msg any) error {
	if s.idx < len(s.steps) {
		step := s.steps[s.idx]
		s.idx++
		if step.delay > 0 {
			<-clock.NewTimer(clock.Real{}, step.delay).C()
		}
		if step.err != nil {
			return step.err
		}
		msg.(*osmiav1.ConsumeResponse).Result = step.frame.Result
		return nil
	}
	if s.block {
		<-s.gate
		return io.EOF
	}
	return io.EOF
}

func (s *delayedConnectStream) Close() error {
	s.closed.Store(true)
	if s.gate != nil {
		s.closeOnce.Do(func() { close(s.gate) })
	}
	return nil
}

type delayedConsumeTransport struct {
	stream *delayedConnectStream
}

func (tr delayedConsumeTransport) NewClientStream(context.Context, connect.Spec) (connect.ClientStream, error) {
	return tr.stream, nil
}

type fakeM33ConsumeDB struct {
	osmiav1connect.DatabaseServiceClient
}

func (fakeM33ConsumeDB) ExecuteTx(context.Context, *osmiav1.ExecuteTxRequest) (*osmiav1.ExecuteTxResponse, error) {
	return &osmiav1.ExecuteTxResponse{}, nil
}

func newFakeConsumeClient(stream *delayedConnectStream) *serverClient {
	db := osmiav1connect.NewDatabaseServiceClient(connect.NewClient(delayedConsumeTransport{stream: stream}))
	return &serverClient{db: fakeM33ConsumeDB{DatabaseServiceClient: db}}
}

func TestConsumeAwaitSubscribed(t *testing.T) {
	const (
		queue  = "alt_ev_m33_lq_0"
		tenant = "t0"
	)
	subFrame := &osmiav1.ConsumeResponse{Result: &osmiav1.ConsumeResponse_Subscribed{Subscribed: &osmiav1.SubscribeResult{Target: "public." + queue, MaxDeliver: 2}}}
	msgFrame := func(eventID, receipt string) *osmiav1.ConsumeResponse {
		return &osmiav1.ConsumeResponse{Result: &osmiav1.ConsumeResponse_Message{Message: &osmiav1.DeliveredMessage{
			EventId:    eventID,
			Receipt:    receipt,
			Tenant:     &osmiav1.TenantKey{Id: tenant},
			MaxDeliver: 2,
		}}}
	}

	t.Run("takeM33LightDeliveries waits for slow SubscribeResult before probeWait", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			stream := &delayedConnectStream{
				steps: []delayedConsumeStep{
					{delay: probeWait + 500*time.Millisecond, frame: subFrame},
					{delay: 5 * time.Millisecond, frame: msgFrame("e1", "r1")},
					{frame: msgFrame("e2", "r2")},
				},
				block: true,
				gate:  make(chan struct{}),
			}
			cl := newFakeConsumeClient(stream)
			rec := &recorder{}
			var marker int64 = 100
			got, _, err := takeM33LightDeliveries(t.Context(), cl, sqlmodel.DefaultTenantLayout(), queue, tenant, 1, 0, rec, &marker, 2)
			if err != nil {
				t.Fatalf("takeM33LightDeliveries returned unexpected error: %v", err)
			}
			if len(got) != 2 || got[0].EventID != "e1" || got[1].EventID != "e2" {
				t.Fatalf("deliveries = %+v, want [e1 e2]", got)
			}
			if !stream.closed.Load() {
				t.Error("takeM33LightDeliveries did not close the Consume stream")
			}
			recs := rec.consumeHistory()
			if len(recs) != 4 ||
				recs[0].Kind != history.ConsumeSubscribed ||
				recs[1].Kind != history.ConsumeDelivery ||
				recs[2].Kind != history.ConsumeDelivery ||
				recs[3].Kind != history.ConsumeDisconnect {
				t.Fatalf("consume history = %+v, want [subscribed delivery delivery disconnect]", recs)
			}
		})
	})

	t.Run("records ConsumeSubscribed before awaitSubscribed returns", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			stream := &delayedConnectStream{
				steps: []delayedConsumeStep{
					{delay: probeWait + 500*time.Millisecond, frame: subFrame},
					{delay: 5 * time.Millisecond, frame: msgFrame("e1", "r1")},
				},
				block: true,
				gate:  make(chan struct{}),
			}
			rec := &recorder{}
			cw := &consumerWorker{w: 1, consumer: queue, rec: rec, client: newFakeConsumeClient(stream)}
			if err := cw.openWith(t.Context(), 1); err != nil {
				t.Fatalf("openWith: %v", err)
			}
			defer func() {
				if err := cw.closeConn(); err != nil {
					t.Errorf("closeConn: %v", err)
				}
			}()
			if err := cw.awaitSubscribed(t.Context(), subscribeHandshakeWait); err != nil {
				t.Fatalf("awaitSubscribed: %v", err)
			}
			recs := rec.consumeHistory()
			if len(recs) != 1 || recs[0].Kind != history.ConsumeSubscribed {
				t.Fatalf("consume history right after awaitSubscribed = %+v, want exactly one ConsumeSubscribed", recs)
			}
			w := cw.awaitDelivery(probeWait)
			came, ok := w.(deliveryCame)
			if !ok || came.msg.GetEventId() != "e1" {
				t.Fatalf("awaitDelivery = %T (%+v), want deliveryCame e1", w, w)
			}
		})
	})

	t.Run("EOF before SubscribeResult returns immediately", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			stream := &delayedConnectStream{
				steps: []delayedConsumeStep{{err: io.EOF}},
			}
			cw := &consumerWorker{w: 1, consumer: queue, rec: &recorder{}, client: newFakeConsumeClient(stream)}
			if err := cw.openWith(t.Context(), 1); err != nil {
				t.Fatalf("openWith: %v", err)
			}
			start := clock.Real{}.Now()
			err := cw.awaitSubscribed(t.Context(), subscribeHandshakeWait)
			elapsed := clock.Real{}.Now().Sub(start)
			_ = cw.closeConn()
			if err == nil || !strings.Contains(err.Error(), "EOF before SubscribeResult") {
				t.Fatalf("awaitSubscribed err = %v, want substring %q", err, "EOF before SubscribeResult")
			}
			if elapsed >= time.Second {
				t.Fatalf("awaitSubscribed took %s, want immediate return before timeout", elapsed)
			}
		})
	})

	t.Run("remote error before SubscribeResult returns immediately", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			notFound := remoteReasonErr(t, connect.CodeNotFound, reasons.ObjectNotFound.Reason())
			stream := &delayedConnectStream{
				steps: []delayedConsumeStep{{err: notFound}},
			}
			cw := &consumerWorker{w: 1, consumer: queue, rec: &recorder{}, client: newFakeConsumeClient(stream)}
			if err := cw.openWith(t.Context(), 1); err != nil {
				t.Fatalf("openWith: %v", err)
			}
			start := clock.Real{}.Now()
			err := cw.awaitSubscribed(t.Context(), subscribeHandshakeWait)
			elapsed := clock.Real{}.Now().Sub(start)
			if cerr := cw.closeConn(); cerr != nil {
				t.Errorf("closeConn returned unexpected error: %v", cerr)
			}
			ce, ok := errors.AsType[*connect.Error](err)
			if err == nil || !strings.Contains(err.Error(), "ended before SubscribeResult") || !ok || !ce.IsRemote() {
				t.Fatalf("awaitSubscribed err = %v, want remote error wrapped in ended before SubscribeResult", err)
			}
			if elapsed >= time.Second {
				t.Fatalf("awaitSubscribed took %s, want immediate return before timeout", elapsed)
			}
		})
	})

	t.Run("context canceled before SubscribeResult returns ctx.Err immediately", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			stream := &delayedConnectStream{block: true, gate: make(chan struct{})}
			ctx, cancel := context.WithCancel(t.Context())
			cw := &consumerWorker{w: 1, consumer: queue, rec: &recorder{}, client: newFakeConsumeClient(stream)}
			if err := cw.openWith(ctx, 1); err != nil {
				cancel()
				t.Fatalf("openWith: %v", err)
			}
			cancel()
			start := clock.Real{}.Now()
			err := cw.awaitSubscribed(ctx, subscribeHandshakeWait)
			elapsed := clock.Real{}.Now().Sub(start)
			if cerr := cw.closeConn(); cerr != nil {
				t.Errorf("closeConn returned unexpected error: %v", cerr)
			}
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("awaitSubscribed err = %v, want context.Canceled", err)
			}
			if elapsed >= time.Second {
				t.Fatalf("awaitSubscribed took %s, want immediate return before timeout", elapsed)
			}
		})
	})

	t.Run("timeout waiting for SubscribeResult", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			stream := &delayedConnectStream{block: true, gate: make(chan struct{})}
			cw := &consumerWorker{w: 1, consumer: queue, rec: &recorder{}, client: newFakeConsumeClient(stream)}
			if err := cw.openWith(t.Context(), 1); err != nil {
				t.Fatalf("openWith: %v", err)
			}
			err := cw.awaitSubscribed(t.Context(), 50*time.Millisecond)
			if cerr := cw.closeConn(); cerr != nil {
				t.Errorf("closeConn returned unexpected error: %v", cerr)
			}
			if err == nil || !strings.Contains(err.Error(), "timed out waiting for SubscribeResult") {
				t.Fatalf("awaitSubscribed err = %v, want substring %q", err, "timed out waiting for SubscribeResult")
			}
		})
	})

	t.Run("EOF after SubscribeResult before first poll still succeeds awaitSubscribed", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			stream := &delayedConnectStream{
				steps: []delayedConsumeStep{{frame: subFrame}, {err: io.EOF}},
			}
			cw := &consumerWorker{w: 1, consumer: queue, rec: &recorder{}, client: newFakeConsumeClient(stream)}
			if err := cw.openWith(t.Context(), 1); err != nil {
				t.Fatalf("openWith: %v", err)
			}
			defer func() {
				if err := cw.closeConn(); err != nil {
					t.Errorf("closeConn: %v", err)
				}
			}()
			synctest.Wait()
			if err := cw.awaitSubscribed(t.Context(), subscribeHandshakeWait); err != nil {
				t.Fatalf("awaitSubscribed: %v", err)
			}
			if w, ok := cw.awaitDelivery(probeWait).(deliveryStreamEnded); !ok {
				t.Fatalf("awaitDelivery = %T, want deliveryStreamEnded", w)
			}
		})
	})

	t.Run("subscribed becomes true strictly after onSub finishes", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			stream := &delayedConnectStream{
				steps: []delayedConsumeStep{{frame: subFrame}},
				block: true,
				gate:  make(chan struct{}),
			}
			cl := newFakeConsumeClient(stream)
			ctx, cancel := context.WithCancel(t.Context())
			s, err := cl.db.Consume(ctx)
			if err != nil {
				cancel()
				t.Fatalf("Consume: %v", err)
			}
			c := startConsumeConn(s, queue, "", 0, 1, cancel, func(*osmiav1.SubscribeResult) {
				<-clock.NewTimer(clock.Real{}, time.Second).C()
			})
			synctest.Wait()
			early, _ := c.subscribeState()
			<-clock.NewTimer(clock.Real{}, 2*time.Second).C()
			synctest.Wait()
			late, _ := c.subscribeState()
			if _, err := c.close(); err != nil {
				t.Errorf("close: %v", err)
			}
			if early || !late {
				t.Fatalf("subscribed during onSub = %t, after onSub = %t, want false then true", early, late)
			}
		})
	})
}
