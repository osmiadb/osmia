package harness

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"

	"connectrpc.com/connect/v2"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// settleDue settles each kept delivery whose ack_wait passed on the clock
// of the worker and whose expiry or redelivery already committed, with an ACK:
// a probe of a stale receipt.
func (cw *consumerWorker) settleDue(ctx context.Context) error {
	now := clock.Real{}.MonoNow()
	for i := 0; i < len(cw.kept); {
		kd := cw.kept[i]
		if now.Before(kd.deadline) {
			i++
			continue
		}
		expired, err := cw.deliveryExpired(ctx, kd.msg)
		if err != nil {
			if ce, ok := errors.AsType[*connect.Error](err); ok && ce.IsRemote() {
				reason, rerr := reasonOf(ce)
				if rerr != nil {
					return fmt.Errorf("worker %d: check delivery expiry: %w", cw.w, rerr)
				}
				if reason == reasons.LeaderUnavailable.Reason() || reason == reasons.ServerBusy.Reason() || reason == reasons.SnapshotExpired.Reason() {
					i++
					continue
				}
				return fmt.Errorf("worker %d: check delivery expiry: %w", cw.w, err)
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return err
			}
			i++
			continue
		}
		if !expired {
			i++
			continue
		}
		cw.kept = slices.Delete(cw.kept, i, i+1)
		if err := cw.settle(ctx, kd.msg, history.Settlement{Receipt: kd.msg.GetReceipt(), Action: history.SettleAck}); err != nil {
			return err
		}
	}
	return nil
}

// deliveryExpired reports whether msg is no longer INFLIGHT at its original
// deliver_count in unsettled_events(cw.consumer).
func (cw *consumerWorker) deliveryExpired(ctx context.Context, msg *osmiav1.DeliveredMessage) (expired bool, err error) {
	req := &osmiav1.QueryRequest{
		Tenant: msg.GetTenant(),
		Sql:    fmt.Sprintf("SELECT _state, _deliver_count FROM unsettled_events(%s) WHERE _seq = %d", cw.consumer, msg.GetSeq()),
	}
	in, err := cw.client.db.Query(ctx, req)
	if err != nil {
		return false, err
	}
	defer func() { err = errors.Join(err, in.Close()) }()
	var rows []*osmiav1.Row
	for {
		part, rerr := in.Receive()
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return false, rerr
		}
		rows = append(rows, part.GetRows()...)
	}
	if len(rows) == 0 {
		return true, nil
	}
	vals := rows[0].GetValues()
	if len(vals) < 2 {
		return false, nil
	}
	return vals[0].GetStringValue() != "INFLIGHT" || vals[1].GetUint64Value() != msg.GetDeliverCount(), nil
}

// settleKept settles each kept delivery with an ACK, at the end of the
// worker.
func (cw *consumerWorker) settleKept(ctx context.Context) error {
	for _, kd := range cw.kept {
		if err := cw.settle(ctx, kd.msg, history.Settlement{Receipt: kd.msg.GetReceipt(), Action: history.SettleAck}); err != nil {
			return err
		}
	}
	cw.kept = nil
	return nil
}

// settle sends the settlement or the extension s of the delivery msg on
// its own, in the partition of msg, with the Consumer of the worker as its
// target, and records it. A failure that the request answers for s alone,
// such as RECEIPT_INVALID, is the reason of s in the record, as the answer
// of a request that ran.
func (cw *consumerWorker) settle(ctx context.Context, msg *osmiav1.DeliveredMessage, s history.Settlement) error {
	s.Target, s.Tenant = cw.consumer, deliveryTenant(msg)
	rec := &history.SettleRecord{Invoked: cw.rec.position(), Actions: []history.Settlement{s}}
	sendErr := sendSettlement(ctx, cw.client.db, s)
	o, reason, err := settlementOutcome(sendErr)
	if err != nil {
		return fmt.Errorf("worker %d: %s: %w", cw.w, s.Action, err)
	}
	rec.Outcome = o
	if sendErr != nil {
		rec.Error = sendErr.Error()
	}
	cw.settled = o == history.OK && reason == ""
	if o == history.OK {
		rec.Reasons = []string{reason}
		if reason == "" {
			switch s.Action {
			case history.SettleAck:
				cw.acked[ackKey(s.Receipt)]++
			case history.SettleTerm:
				cw.termed[tenantOfReceipt(cw.layout, s.Receipt)]++
			}
		}
	} else {
		rec.Reason = reason
	}
	cw.rec.consume(cw.client.auth.applyConsume(history.ConsumeRecord{Worker: cw.w, Life: cw.life, Kind: history.ConsumeSettle, Consumer: cw.consumer, Settle: rec}))
	return nil
}

// settlementOutcome returns the outcome of a settlement or an extension
// that a worker sent on its own, which failed with err, or nil when it took
// effect. A failure of the receipt alone, RECEIPT_INVALID, is the outcome
// OK with that reason: the request ran, and the receipt named no delivery
// in progress.
func settlementOutcome(err error) (history.Outcome, string, error) {
	if ce, ok := errors.AsType[*connect.Error](err); ok && ce.IsRemote() {
		reason, rerr := reasonOf(ce)
		if rerr != nil {
			return "", "", rerr
		}
		if reason == reasons.ReceiptInvalid.Reason() {
			return history.OK, reason, nil
		}
	}
	o, _, reason, err := outcomeOf(err)
	return o, reason, err
}

// ackKey returns the event ID of a receipt with the epoch of the SEEKs of
// its tenant that it names, or the receipt when it does not decode, as the
// key of the events that a worker ACKed.
func ackKey(receipt string) string {
	r, err := streamkey.DecodeReceipt(receipt)
	if err != nil {
		return receipt
	}
	return fmt.Sprintf("%s/%d", check.EventIDText(r.EventID), r.SeekEpoch)
}

// tenantOfReceipt returns the tenant ref of the event of a receipt under
// layout, or "" for an event of no tenant or a receipt that does not decode.
func tenantOfReceipt(layout sqlmodel.TenantLayout, receipt string) string {
	r, err := streamkey.DecodeReceipt(receipt)
	if err != nil {
		return ""
	}
	tn, has := r.Tenant.ID()
	if !has {
		return ""
	}
	return layout.Ref(r.Tenant.TypeID(), tn)
}

// settleBatch settles the delivery msg in a transaction of the method
// method, with the action action, and with the marker of the next batch of
// the worker. An ACK also inserts the row of the effect, and emits an event
// to ev_out. A Transaction with rollback ends with RollbackTx.
func (cw *consumerWorker) settleBatch(ctx context.Context, msg *osmiav1.DeliveredMessage, action, method string, rollback bool) error {
	return cw.sendSettleOp(ctx, msg, action, cw.settleOp(msg, action, method, rollback))
}

// settlePipelined settles the delivery msg with the action action in a
// Transaction whose trailing settlement statement is pipelined before
// CommitTx{}, after the effect of an ACK and the marker.
func (cw *consumerWorker) settlePipelined(ctx context.Context, msg *osmiav1.DeliveredMessage, action string) error {
	return cw.sendSettleOp(ctx, msg, action, cw.settlePipelinedOp(msg, action))
}

func (cw *consumerWorker) settlePipelinedOp(msg *osmiav1.DeliveredMessage, action string) workload.TxOp {
	op := cw.settleOp(msg, action, history.MethodTransaction, false)
	tx, _ := op.Transaction()
	tx.Pipeline = opt.Some(workload.NewTxPipeline(1))
	op.Body = tx
	return op
}

// sendSettleOp sends op, which settles the delivery msg with the action
// action, and counts its ACK or its TERM when it commits.
func (cw *consumerWorker) sendSettleOp(ctx context.Context, msg *osmiav1.DeliveredMessage, action string, op workload.TxOp) error {
	var causal []history.CausalSettlement
	if evID := msg.GetEventId(); evID != "" {
		causal = []history.CausalSettlement{{
			EventID: evID,
			Action:  action,
			Target:  cw.consumer,
		}}
	}
	o, _, _, err := cw.client.sendOpCausal(ctx, cw.life, cw.w, op, "", cw.rec, causal)
	if err != nil {
		return err
	}
	tx, isTx := op.Transaction()
	switch {
	case o != history.OK || isTx && tx.Mode.IsRollback():
	case action == history.SettleAck:
		cw.acked[ackKey(msg.GetReceipt())]++
	case action == history.SettleTerm:
		cw.termed[op.Tenant]++
	}
	return nil
}

// effectSteps returns the statements of the effect of the processing of
// the delivery msg of the tenant ref tn in the batch with the marker m: the
// insert of the row of the effect into the table of the effects of its
// tenant type, and an EMIT to a Stream of that tenant type. An event of
// h_org has no table of the effects.
func (cw *consumerWorker) effectSteps(msg *osmiav1.DeliveredMessage, tn string, m int64) []history.Step {
	key := []history.Value{history.StringValue(workload.EffectKey(cw.consumer, msg.GetEventId(), msg.GetDeliverCount()))}
	done := []history.Value{history.StringValue("cw.done"), history.BytesValue([]byte(workload.EventTag(m, 0)))}
	switch workload.RefTypeName(tn) {
	case sqlmodel.TenantTypeName:
		if tn == "" {
			return []history.Step{
				{SQL: "INSERT INTO " + workload.CwTable + " (k) VALUES ($p1)", Params: key},
				{SQL: "EMIT INTO " + workload.GlobalKeepStream + " (type, payload) VALUES ($p1, $p2)", Params: done},
			}
		}
		return []history.Step{
			{SQL: "INSERT INTO " + workload.CwTenantTable + " (k) VALUES ($p1)", Params: key},
			{SQL: "EMIT INTO " + workload.CwOutStream + " (type, payload) VALUES ($p1, $p2)", Params: done},
		}
	}
	return []history.Step{{SQL: "EMIT INTO " + workload.OrgStream + " (type, payload) VALUES ($p1, $p2)", Params: done}}
}

// settleOp returns the transaction of the method method that settles the
// delivery msg with the action action, with the marker of the next batch of
// the worker. An ACK also writes the effect (effectSteps). A Transaction
// with rollback ends with RollbackTx.
func (cw *consumerWorker) settleOp(msg *osmiav1.DeliveredMessage, action, method string, rollback bool) workload.TxOp {
	cw.markers++
	m := cw.markers
	tn := deliveryTenant(msg)
	receipt := history.StringValue(msg.GetReceipt())
	var steps []history.Step
	if action == history.SettleAck {
		steps = append(steps, cw.effectSteps(msg, tn, m)...)
	}
	steps = append(steps, workload.MarkerStepIn(tn, m))
	var settlements []history.Settlement
	structured := method == history.MethodExecuteTx && cw.rng.IntN(3) == 0
	switch action {
	case history.SettleAck:
		if structured {
			settlements = append(settlements, history.Settlement{Receipt: msg.GetReceipt(), Action: history.SettleAck, Target: cw.consumer})
		} else {
			steps = append(steps, history.Step{SQL: "ACK ON " + cw.consumer + " $p1", Params: []history.Value{receipt}})
		}
	case history.SettleNak:
		s := cw.nak(msg.GetReceipt())
		switch {
		case structured:
			settlements = append(settlements, s)
		case s.DelayMicros != nil:
			iv, _ := timeval.IntervalFromMicros(*s.DelayMicros)
			steps = append(steps, history.Step{SQL: "NAK ON " + cw.consumer + " $p1 DELAY $p2", Params: []history.Value{receipt, sqlmodel.IntervalValue(iv)}})
		default:
			steps = append(steps, history.Step{SQL: "NAK ON " + cw.consumer + " $p1 REASON $p2", Params: []history.Value{receipt, history.StringValue("retry later")}})
		}
	case history.SettleDefer:
		s := cw.deferOf(msg.GetReceipt())
		if structured {
			settlements = append(settlements, s)
		} else {
			iv, _ := timeval.IntervalFromMicros(*s.DelayMicros)
			steps = append(steps, history.Step{SQL: "DEFER ON " + cw.consumer + " $p1 DELAY $p2 REASON $p3", Params: []history.Value{receipt, sqlmodel.IntervalValue(iv), history.StringValue("rate limited")}})
		}
	case history.SettleTerm:
		if structured {
			settlements = append(settlements, history.Settlement{Receipt: msg.GetReceipt(), Action: history.SettleTerm, Target: cw.consumer})
		} else {
			steps = append(steps, history.Step{SQL: "TERM ON " + cw.consumer + " $p1 REASON $p2", Params: []history.Value{receipt, history.StringValue("poison")}})
		}
	}
	if method == history.MethodTransaction {
		op := workload.InteractiveTxOp(tn, steps...)
		tx, _ := op.Transaction()
		tx.Mode = workload.TxReadWrite(rollback)
		op.Body = tx
		return op
	}
	op := workload.ExecuteTxOp(tn, steps...)
	ex, _ := op.ExecuteTx()
	ex.Settlements = settlements
	op.Body = ex
	return op
}
