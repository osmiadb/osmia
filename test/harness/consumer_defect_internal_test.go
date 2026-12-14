//go:build osmiatest

package harness

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"testing"
	"time"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/testports"
)

// The defects of the Consumers run on a server whose life with the load
// runs the setup of the load, and then one worker of c_fan that a test
// drives one step at a time (consumerRun): it emits events after the setup,
// takes their deliveries, settles them, SEEKs, REDRIVEs, and purges, and
// moves the clock of the server. The clock of the operating system, as the
// server reads it, stands still from the start of that life, so an
// ack_wait passes only when the test moves the clock. The last life reads
// the Streams of the Consumers, their DLQs, and the events in process.

// consumerDrive is the worker of c_fan of a run of consumerRun, with the
// load and its planner, which gives the next markers.
type consumerDrive struct {
	l  txLoad
	p  *planner
	s  scriptServer
	cw *consumerWorker
}

// consumerRun returns the run on a server that runs drive after the setup
// of the load, as the comment of the defects of the Consumers says.
func consumerRun(drive func(ctx context.Context, d *consumerDrive) error) defectRun {
	return func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		d := &consumerDrive{}
		lives := []serverLife{{load: true, small: true, clockAt: clock.Real{}.Now()}, {small: true}}
		return runServerFault(ctx, root, serverRun{seed: s, lives: lives, defects: defects,
			script: func(l txLoad, p *planner) []txOp {
				d.l, d.p = l, p
				return nil
			},
			drive: func(ctx context.Context, srv scriptServer) error {
				d.s = srv
				client, err := newServerClient(srv.addr, EntryGRPC)
				if err != nil {
					return err
				}
				defer client.close()
				d.cw = &consumerWorker{
					w: srv.worker, consumer: cwFanName, rng: rand.New(rand.NewPCG(0, 0)), rec: srv.rec, client: client,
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
func (d *consumerDrive) send(ctx context.Context, ops ...txOp) error {
	return sendAll(ctx, d.s.addr, EntryGRPC, 0, 0, ops, d.s.rec)
}

// events returns a batch of the tenant tn, or of no tenant when tn is "",
// that emits n events of the type typ, of size bytes after their tags, with
// the ordering key key, or none when key is "", to the Stream of c_fan.
func (d *consumerDrive) events(tn, typ string, n, size int, key string) txOp {
	return d.p.eventsOf(tn, cwFanStream, typ, n, size, key)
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
			return got, fmt.Errorf("the stream of Consume of %s ended after %d of %d deliveries", cwFanName, len(got), n)
		case i == takeTries:
			return got, fmt.Errorf("the stream of Consume of %s got %d of %d deliveries after %d looks", cwFanName, len(got), n, takeTries)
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
		if payloadTag(deliveredPayload(got[0])) == tag {
			return nil
		}
	}
	return fmt.Errorf("the stream of Consume of %s did not deliver the event %s", cwFanName, tag)
}

// settle settles the deliveries msgs with the action action, each on its
// own, as a worker does.
func (d *consumerDrive) settle(ctx context.Context, action string, msgs ...*osmiav1.DeliveredMessage) error {
	for _, m := range msgs {
		if err := d.cw.settle(ctx, m, Settlement{Receipt: m.GetReceipt(), Action: action}); err != nil {
			return err
		}
	}
	return nil
}

// advance moves the clock of the server forward by by.
func (d *consumerDrive) advance(by time.Duration) error {
	_, err := d.s.ctl.do(controlRequest{Op: "clock", Name: testports.OsClock.Name(), Advance: by.String()})
	return err
}

// holdExpiry turns the clock fault delivery_expiry_hold of the server on or
// off: while it is on, the server ends no delivery whose ack_wait passed.
func (d *consumerDrive) holdExpiry(on bool) error {
	_, err := d.s.ctl.do(controlRequest{Op: "fault", Kind: "clock", Name: testports.DeliveryExpiryHold.Name(), On: on})
	return err
}

// expired sends Queries of the counts of c_fan until it has no event in
// delivery: the server ends a delivery whose deadline passed in its next
// pass over the times of its Consumers. The drive gives no credit for a
// redelivery and stops the clock, so no other delivery starts.
func (d *consumerDrive) expired(ctx context.Context) error {
	q := txOp{method: MethodQuery, steps: []Step{{SQL: "SELECT consumer_name FROM system.consumer_stats WHERE consumer_name = '" + cwFanName + "' AND delivering_count > 0"}}}
	for range takeTries {
		o, _, res, err := d.cw.client.sendOp(ctx, 0, 0, q, d.s.rec)
		if err != nil {
			return err
		}
		if o == OK && len(res.Results) == 1 && len(res.Results[0].Rows) == 0 {
			return nil
		}
		<-clock.NewTimer(clock.Real{}, consumerPoll).C()
	}
	return fmt.Errorf("the deliveries of %s whose ack_wait passed stayed in process", cwFanName)
}

// tagOf returns the tag of event k of the batch op, as payloadTag reads it.
func tagOf(op txOp, k int) string {
	m, _ := opMarker(op)
	return payloadTag([]byte(eventTag(m, k)))
}

// TestRunFaultsReportsAnExpiredDeliveryThatTheConsumerDrops runs a delivery
// of c_fan whose ack_wait passes, with a defect of the Adjudicator: a
// delivery whose ack_wait passed ends as an ACK ends it. The worker keeps
// the delivery, and the clock moves past its deadline. The server ends the
// delivery, and the check of the Consumers reports EV-2 for the event that
// leaves its Consumer with no ACK.
func TestRunFaultsReportsAnExpiredDeliveryThatTheConsumerDrops(t *testing.T) {
	checkDefect(t, "consumer_drops_expired_delivery", ofInvariant("EV-2"), consumerRun(func(ctx context.Context, d *consumerDrive) error {
		if err := d.send(ctx, d.events(d.l.tenants[0], cwJobType, 1, 8, "")); err != nil {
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
		if err := d.send(ctx, d.events(d.l.tenants[0], cwJobType, 1, 8, "")); err != nil {
			return err
		}
		if err := d.open(ctx); err != nil {
			return err
		}
		got, err := d.take(1)
		if err != nil {
			return err
		}
		return d.settle(ctx, SettleAck, got...)
	}))
}

// TestRunFaultsReportsASettlementAfterItsAckWait runs an ACK of a delivery
// of c_fan after its ack_wait passed, with a defect of the Adjudicator: a
// settlement of a delivery whose ack_wait passed still takes effect. The
// worker keeps the delivery, moves the clock past its deadline, and ACKs it,
// and the check of the Consumers reports EV-4 for the settlement that
// commits after the deadline of its delivery. The server holds the end of
// the deliveries whose ack_wait passed until the ACK returned, so the ACK
// comes before the end of its delivery in every run.
func TestRunFaultsReportsASettlementAfterItsAckWait(t *testing.T) {
	checkDefect(t, "ack_after_expiry", ofInvariant("EV-4"), consumerRun(func(ctx context.Context, d *consumerDrive) error {
		if err := d.holdExpiry(true); err != nil {
			return err
		}
		if err := d.send(ctx, d.events(d.l.tenants[0], cwJobType, 1, 8, "")); err != nil {
			return err
		}
		if err := d.open(ctx); err != nil {
			return err
		}
		got, err := d.take(1)
		if err != nil {
			return err
		}
		if err := d.advance(consumerJump); err != nil {
			return err
		}
		if err := d.settle(ctx, SettleAck, got...); err != nil {
			return err
		}
		return d.holdExpiry(false)
	}))
}

// TestRunFaultsReportsDeliveriesOutOfOrder runs the deliveries of c_fan
// with a defect of the Adjudicator: a first delivery of a tenant takes its
// newest event that it can take. Three events of a tenant wait when the
// worker attaches, and the check of the Consumers reports EV-5 for the
// first delivery, which leaves an older event waiting.
func TestRunFaultsReportsDeliveriesOutOfOrder(t *testing.T) {
	checkDefect(t, "consumer_delivers_out_of_order", ofInvariant("EV-5"), consumerRun(func(ctx context.Context, d *consumerDrive) error {
		if err := d.send(ctx, d.events(d.l.tenants[0], cwJobType, 3, 8, "")); err != nil {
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
		tn := d.l.tenants[0]
		if err := d.send(ctx, d.events(tn, cwJobType, 3, 8, "ok:9")); err != nil {
			return err
		}
		if err := d.open(ctx); err != nil {
			return err
		}
		if _, err := d.take(1); err != nil {
			return err
		}
		last := d.events(tn, cwJobType, 1, 8, "")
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
		spec, _ := consumerSpecOf(cwFanName)
		limit := int(spec.def.MaxInflightPerTenant)
		if err := d.send(ctx, d.events(d.l.tenants[0], cwJobType, limit+2, 8, "")); err != nil {
			return err
		}
		if err := d.open(ctx); err != nil {
			return err
		}
		if _, err := d.take(limit); err != nil {
			return err
		}
		last := d.events(floodTenant(d.l.tenants), cwJobType, 1, 8, "")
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
		if err := d.send(ctx, d.events(floodTenant(d.l.tenants), cwJobType, floodEvents, 8, ""), d.events(d.l.tenants[0], cwJobType, 4, 8, "")); err != nil {
			return err
		}
		if err := d.open(ctx); err != nil {
			return err
		}
		_, err := d.take(consumerWindow)
		return err
	}))
}

// TestRunFaultsReportsADLQOverItsMaxSize runs two TERMs of events of almost
// 1 MiB with a defect of the Adjudicator: the DLQ deletes no event for its
// dead_letter_max_size. The DLQ of c_fan then holds more than its limit,
// and the check of the Consumers reports EV-9.
func TestRunFaultsReportsADLQOverItsMaxSize(t *testing.T) {
	checkDefect(t, "consumer_ignores_dlq_max_size", ofInvariant("EV-9"), consumerRun(func(ctx context.Context, d *consumerDrive) error {
		if err := d.send(ctx, d.events(d.l.tenants[0], cwBigType, bigEvents, bigPayload, "")); err != nil {
			return err
		}
		if err := d.open(ctx); err != nil {
			return err
		}
		got, err := d.take(bigEvents)
		if err != nil {
			return err
		}
		return d.settle(ctx, SettleTerm, got...)
	}))
}

// TestRunFaultsReportsAPurgeThatKeepsTheStateOfTheConsumers runs a PURGE
// TENANT of a tenant with a delivery in process of c_fan, with a defect of
// the Adjudicator: PURGE TENANT keeps the state of the Consumers for the
// tenant. The check of the Consumers reports TN-2.
func TestRunFaultsReportsAPurgeThatKeepsTheStateOfTheConsumers(t *testing.T) {
	checkDefect(t, "purge_keeps_consumer_state", ofInvariant("TN-2"), consumerRun(func(ctx context.Context, d *consumerDrive) error {
		tn := d.l.tenants[0]
		if err := d.send(ctx, d.events(tn, cwJobType, 2, 8, "")); err != nil {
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
		tn := d.l.tenants[0]
		if err := d.send(ctx, d.events(tn, cwJobType, 3, 8, "")); err != nil {
			return err
		}
		if err := d.open(ctx); err != nil {
			return err
		}
		got, err := d.take(1)
		if err != nil {
			return err
		}
		if err := d.send(ctx, d.p.seekOpTo(tn, "EARLIEST")); err != nil {
			return err
		}
		return d.settle(ctx, SettleAck, got...)
	}))
}

// TestRunFaultsReportsASeekThatGivesTheEventsOfTheDLQ runs a SEEK of c_fan
// TO EARLIEST for a tenant with an event in the DLQ, with a defect of the
// Adjudicator: a SEEK gives the events in the DLQ again. The worker TERMs
// the delivery of the event before the SEEK, and the check of the Consumers
// reports EV-3 for an event in the DLQ that waits for a delivery too.
func TestRunFaultsReportsASeekThatGivesTheEventsOfTheDLQ(t *testing.T) {
	checkDefect(t, "seek_requeues_dlq_events", ofViolation("EV-3", "too, with no REDRIVE"), consumerRun(func(ctx context.Context, d *consumerDrive) error {
		tn := d.l.tenants[0]
		if err := d.send(ctx, d.events(tn, cwTermType, 1, 8, "")); err != nil {
			return err
		}
		if err := d.open(ctx); err != nil {
			return err
		}
		got, err := d.take(1)
		if err != nil {
			return err
		}
		if err := d.settle(ctx, SettleTerm, got...); err != nil {
			return err
		}
		return d.send(ctx, d.p.seekOpTo(tn, "EARLIEST"))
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
		tn := d.l.tenants[0]
		if err := d.send(ctx, d.events(tn, cwTermType, 1, 8, "")); err != nil {
			return err
		}
		if err := d.open(ctx); err != nil {
			return err
		}
		got, err := d.take(1)
		if err != nil {
			return err
		}
		if err := d.settle(ctx, SettleTerm, got...); err != nil {
			return err
		}
		return d.send(ctx, txOp{method: MethodExecuteTx, tenant: tn, steps: d.p.markedIn(tn, []Step{{SQL: "REDRIVE FROM dead_letters(" + cwFanName + ")"}})})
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
