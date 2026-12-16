package exec

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// settlement is one settlement of a transaction by a statement: an ACK, a
// NAK, a DEFER, or a TERM of the receipt of a delivery of its target.
type settlement struct {
	// Action is statements.Ack, statements.Nak, statements.Defer, or
	// statements.Term.
	Action  statements.Kind
	Target  bind.EventTarget
	Receipt string
	// HasDelay and Delay are the DELAY of a NAK or a DEFER, and HasReason
	// and Reason the REASON of a NAK, a DEFER, or a TERM.
	HasDelay  bool
	Delay     timeval.Interval
	HasReason bool
	Reason    string
}

// settle runs the plan p of an ACK, a NAK, a DEFER, or a TERM, which
// settles as settleReceipt does. A NULL receipt, and a NULL DELAY of a
// DEFER, fail with INVALID_VALUE. A NULL DELAY of a NAK, and a NULL REASON,
// are no DELAY and no REASON.
func (r *run) settle(p *plan.Settle, env *bind.Env) error {
	s := settlement{Action: p.Action, Target: p.Target}
	if p.Delay != nil {
		v, err := p.Delay.Eval(nil, env)
		if err != nil {
			return err
		}
		switch {
		case !v.IsNull():
			s.HasDelay, s.Delay = true, v.AsInterval()
		case p.Action == statements.Defer:
			return dberr.New(reasons.InvalidValue, "the DELAY of DEFER is NULL; DEFER takes the time until the next delivery")
		}
	}
	if p.Reason != nil {
		v, err := p.Reason.Eval(nil, env)
		if err != nil {
			return err
		}
		if !v.IsNull() {
			s.HasReason, s.Reason = true, v.AsString()
		}
	}
	receipt, err := p.Receipt.Eval(nil, env)
	if err != nil {
		return err
	}
	if receipt.IsNull() {
		//msgcheck:allow the message holds the name of a statement
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the receipt is NULL; %s takes the receipt of a delivery", p.Action.Name()))
	}
	s.Receipt = receipt.AsString()
	return settleReceipt(r.tx, s)
}

// settleReceipt gives tx the settlement s of the delivery of the Consumer
// or the Queue of s that the receipt of s names: an ACK, a NAK, a DEFER, or
// a TERM. The settlement takes effect at the commit, where the Adjudicator
// checks that the delivery is still in progress, so it reads no key of the
// delivery.
//
// It checks DELAY and REASON before the receipt: a DELAY outside the range
// from 0 to 24 hours, and a REASON longer than 1 KiB, fail with
// INVALID_VALUE. Then the receipt of an event of another tenant than the
// transaction fails with TENANT_MISMATCH, as receiptTenant says, a receipt
// that a statement of the transaction named before, whatever its kind, with
// INVALID_REQUEST, and a string that is not the receipt of a delivery of the
// target with RECEIPT_INVALID. The Stream of a Consumer does not change, nor the
// retention of a Stream, so the settlement counts in the writes of tx the
// most that it writes on that Stream.
func settleReceipt(tx Txn, s settlement) error {
	switch {
	case s.HasDelay && (s.Delay.Micros() < 0 || s.Delay.Micros() > commitrequest.MaxNakDelayMicros):
		//msgcheck:allow the message holds the name of a statement
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the DELAY of %s is outside the range from 0 to 24 hours", s.Action.Name()))
	case s.HasReason && len(s.Reason) > commitrequest.MaxReasonBytes:
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the REASON has %d bytes, more than the limit of %d bytes", len(s.Reason), commitrequest.MaxReasonBytes))
	}
	rc, err := keyspace.DecodeReceipt(s.Receipt)
	if err != nil {
		//msgcheck:allow the message holds the name of a statement
		return dberr.New(reasons.ReceiptInvalid, fmt.Sprintf("the receipt is not a receipt; %s takes the receipt of a delivery", s.Action.Name()))
	}
	if err := receiptTenant(tx, rc.Tenant); err != nil {
		return err
	}
	if err := tx.NameReceipt(rc); err != nil {
		return err
	}
	if rc.Kind != keyspace.ReceiptDelivery || catalog.ObjectID(rc.ObjectID) != s.Target.ID {
		//msgcheck:allow the message holds the name of a consumer or a queue, which the rule allows
		return dberr.New(reasons.ReceiptInvalid, fmt.Sprintf("the receipt is not the receipt of a delivery of %s", s.Target.Name))
	}
	tenant, has := rc.Tenant.ID()
	op := commitrequest.ConsumerSettle{
		Stream: logentry.StreamID(s.Target.Stream), Consumer: rc.ObjectID, HasTenant: has, TenantTypeID: rc.Tenant.TypeID(), Tenant: tenant,
		EventID: rc.EventID, SeekEpoch: rc.SeekEpoch, Token: rc.Token,
		HasDelay: s.HasDelay, DelayMicros: s.Delay.Micros(), HasReason: s.HasReason, Reason: s.Reason,
	}
	switch s.Action {
	case statements.Ack:
		op.Action = commitrequest.SettleAck
	case statements.Nak:
		op.Action = commitrequest.SettleNak
	case statements.Defer:
		op.Action = commitrequest.SettleDefer
	case statements.Term:
		op.Action = commitrequest.SettleTerm
	default:
		return fmt.Errorf("a settlement of a delivery has the action %s, which settles no delivery", s.Action)
	}
	return tx.Settle(op)
}

// takeDeadLetters runs the match m of a REDRIVE, when redrive is true, or of
// a DELETE FROM dead_letters(): it reads the DLQ of the Consumer or the
// Queue for the tenant of the transaction in the order of dead_lettered_at
// and then of event_id, in the range that its keys give, and takes each
// event for which WHERE holds, until LIMIT events. It skips an event that an
// earlier statement of the transaction took, and reads nothing when an
// earlier TRUNCATE STREAM or PURGE TENANT deletes the DLQ, or LIMIT is 0. It
// returns the number of the events, and their rows when keep is true, which
// count in the working memory of the statement. It reads the bytes of an
// event only for WHERE and for the rows.
func (r *run) takeDeadLetters(m *plan.DeadLetterMatch, redrive, keep bool, env *bind.Env) (uint64, []access.Row, error) {
	src := m.Source
	limit, err := count(m.Limit, env)
	if err != nil {
		return 0, nil, err
	}
	take, err := r.tx.TakeDeadLetters(deadLetterOwner(src), redrive)
	if err != nil {
		return 0, nil, err
	}
	rng, ok := deadLetterRange(m.Keys, nil, env)
	if limit == 0 || take.Gone() || !ok {
		return 0, nil, nil
	}
	kt := keyspace.NoTenant()
	tn := r.tx.Tenant()
	if id, has := tn.Get(); has {
		kt = keyspace.ForTenant(tn.TypeID(), id)
	}
	var n uint64
	var rows []access.Row
	err = access.MatchDeadLetters(r.tx, m, r.acct, src.DeadLetters, kt, rng, func(it commitrequest.DeadLetter, values func() ([]types.Value, error)) (bool, error) {
		taken, err := take.Taken(it.EventID)
		if err != nil || taken {
			return true, err
		}
		var row []types.Value
		if m.Where != nil || keep {
			if row, err = values(); err != nil {
				return false, err
			}
		}
		if ok, err := holds(m.Where, row, env); err != nil || !ok {
			return true, err
		}
		if err := take.Take(it); err != nil {
			return false, err
		}
		if keep {
			if err := r.acct.Hold(account.RowMemorySize(access.ValuesSize(row), row)); err != nil {
				return false, err
			}
			rows = append(rows, access.Row{Values: row})
		}
		n++
		return limit < 0 || n < uint64(limit), nil
	})
	return n, rows, err
}

// deadLetterOwner returns the Consumer, the Queue, or the Schedule of the
// DLQ d, as the transaction names it.
func deadLetterOwner(d bind.DeadLetters) txn.DeadLetterOwner {
	objectType := catalog.ObjectConsumer
	switch d.Kind {
	case catalog.KindQueue:
		objectType = catalog.ObjectQueue
	case catalog.KindSchedule:
		objectType = catalog.ObjectSchedule
	case catalog.KindNamespace, catalog.KindTable, catalog.KindStream, catalog.KindConsumer, catalog.KindType:
	}
	return txn.DeadLetterOwner{ID: d.ID, Stream: d.Stream, ObjectType: objectType, Name: d.Name}
}

// deadLetterRange returns the range of the DLQ of a tenant that the keys k
// give for the row left, in the environment env. ok is false when no event
// can be in the range: a key or a bound is NULL. A key whose evaluation
// fails, or whose value has another type than its column, narrows nothing,
// as a bound does: the statement then evaluates its term on each event.
func deadLetterRange(k plan.DeadLetterKeys, left []types.Value, env *bind.Env) (rng access.DeadLetterRange, ok bool) {
	key, kind := k.EventID, types.UUID
	if key == nil {
		key, kind = k.OrderingKey, types.String
	}
	if key != nil {
		v, err := key.Eval(left, env)
		switch {
		case err != nil || !v.IsNull() && v.Kind() != kind:
		case v.IsNull():
			return rng, false
		case kind == types.UUID:
			rng.Index, rng.EventID = access.DeadLettersByEventID, v.AsUUID()
			return rng, true
		default:
			rng.Index, rng.OrderingKey = access.DeadLettersByOrderingKey, v.AsString()
		}
	}
	for _, b := range k.Lower {
		v, ok, empty := streamBound(b, true, true, left, env)
		switch {
		case empty:
			return rng, false
		case ok && (!rng.HasLower || v.time > rng.Lower):
			rng.HasLower, rng.Lower = true, v.time
		}
	}
	for _, b := range k.Upper {
		v, ok, empty := streamBound(b, true, false, left, env)
		switch {
		case empty:
			return rng, false
		case ok && (!rng.HasUpper || v.time < rng.Upper):
			rng.HasUpper, rng.Upper = true, v.time
		}
	}
	return rng, true
}

// seek runs the plan p of a SEEK CONSUMER: it evaluates the place, and
// gives the transaction the SEEK, which takes effect at the commit for the
// tenant of the transaction. A NULL place fails with INVALID_VALUE, and a
// negative SEQ with VALUE_OUT_OF_RANGE.
func (r *run) seek(p *plan.SeekConsumer, env *bind.Env) error {
	tn, has := r.tx.Tenant().Get()
	op := commitrequest.ConsumerSeek{Stream: logentry.StreamID(p.Consumer.Stream), Consumer: uint64(p.Consumer.ID), HasTenant: has, TenantTypeID: r.tx.Tenant().TypeID(), Tenant: tn}
	switch p.To {
	case syntax.SeekEarliest:
		op.To = commitrequest.SeekEarliest
	case syntax.SeekLatest:
		op.To = commitrequest.SeekLatest
	case syntax.SeekTimestamp, syntax.SeekSeq:
		v, err := p.Value.Eval(nil, env)
		if err != nil {
			return err
		}
		if p.To == syntax.SeekTimestamp {
			if v.IsNull() {
				return dberr.New(reasons.InvalidValue, "the time of SEEK CONSUMER TO TIMESTAMP is NULL; write a TIMESTAMP")
			}
			op.To, op.TimeMicros = commitrequest.SeekTime, v.AsTimestamp().Micros()
			break
		}
		op.To = commitrequest.SeekSeq
		switch {
		case v.IsNull():
			return dberr.New(reasons.InvalidValue, "the sequence number of SEEK CONSUMER TO SEQ is NULL; write a sequence number")
		case v.Kind() == types.Int64 && v.AsInt64() < 0:
			return dberr.New(reasons.ValueOutOfRange, "the sequence number of SEEK CONSUMER TO SEQ is negative; a sequence number is 0 or more")
		case v.Kind() == types.Int64:
			op.Seq = uint64(v.AsInt64())
		default:
			op.Seq = v.AsUint64()
		}
	default:
		return fmt.Errorf("a SEEK CONSUMER has the place %d, which has no meaning", p.To)
	}
	return r.tx.Seek(op, p.Schema+"."+p.Object)
}
