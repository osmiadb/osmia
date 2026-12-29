package exec

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// receiptNamer records receipts named within a transaction so duplicate names
// fail with INVALID_REQUEST across settlements and cancellations.
type receiptNamer interface {
	NameReceipt(r streamkey.Receipt) error
}

// consumerDML executes Consumer settlement, DLQ, and seek statements using
// only ConsumerDMLContext, receiptNamer, PreconditionRecorder, and event-scan
// capabilities.
//
// # Invariants
//
//   - consumerDML holds no Table, DDL, or TenantAdmin capability.
//   - insertDeadLetters shares writeEvents with eventDML because uncommitted DLQ
//     events are invisible to SQL subqueries before commit.
//
//exhaustruct:enforce
type consumerDML struct {
	tx       ConsumerDMLContext
	receipts receiptNamer
	emits    func() int
	precond  access.PreconditionRecorder
	events   source.EventScanSource
	lead     Leader
	tenant   tenant.Key
	acct     *account.Statement
	rows     rowRunner
}

func newConsumerDML(tx Txn, r *run) *consumerDML {
	return &consumerDML{
		tx:       tx,
		receipts: tx,
		emits:    tx.Emits,
		precond:  tx,
		events:   r.tx.eventSource(),
		lead:     r.lead,
		tenant:   tx.Tenant(),
		acct:     r.acct,
		rows:     r.rowRunner(),
	}
}

// settlement is one settlement of a transaction by a statement: an ACK, a
// NAK, a DEFER, or a TERM of the receipt of a delivery of its target.
type settlement struct {
	// Action is statements.Ack, statements.Nak, statements.Defer, or
	// statements.Term.
	Action  statements.Kind
	Target  bind.EventTarget
	Receipt string
	// Delay is the DELAY of a NAK or a DEFER, and Reason the REASON of a
	// NAK, a DEFER, or a TERM.
	Delay  opt.Val[timeval.Interval]
	Reason opt.Val[string]
}

// settle runs the plan p of an ACK, a NAK, a DEFER, or a TERM, which
// settles as settleReceipt does. A NULL receipt, and a NULL DELAY of a
// DEFER, fail with INVALID_VALUE. A NULL DELAY of a NAK, and a NULL REASON,
// are no DELAY and no REASON.
func (d *consumerDML) settle(p *plan.Settle, env *bind.Env) error {
	s := settlement{Action: p.Action, Target: p.Target}
	if delayExpr, ok := p.Delay.Get(); ok {
		v, err := delayExpr.Eval(nil, env)
		if err != nil {
			return err
		}
		switch {
		case !v.IsNull():
			s.Delay = opt.Some(v.AsInterval())
		case p.Action == statements.Defer:
			return dberr.New(reasons.InvalidValue, "the DELAY of DEFER is NULL; DEFER takes the time until the next delivery")
		}
	}
	if reasonExpr, ok := p.Reason.Get(); ok {
		v, err := reasonExpr.Eval(nil, env)
		if err != nil {
			return err
		}
		if !v.IsNull() {
			s.Reason = opt.Some(v.AsString())
		}
	}
	receipt, err := p.Receipt.Eval(nil, env)
	if err != nil {
		return err
	}
	if receipt.IsNull() {
		return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the receipt is NULL; %s takes the receipt of a delivery", dberr.IdentOf(p.Action)))
	}
	s.Receipt = receipt.AsString()
	return settleReceipt(d.tx, d.receipts, d.tenant, s)
}

// settleReceipt gives tx the settlement s of the delivery of the Consumer
// or the Queue of s that the receipt of s names: an ACK, a NAK, a DEFER, or
// a TERM. The settlement takes effect at the commit, where the Adjudicator
// checks that the delivery is still in progress, so it reads no key of the
// delivery.
//
// It checks DELAY and REASON before the receipt: a DELAY outside the range
// from 0 to 24 hours, and a REASON longer than 1 KiB, fail with
// INVALID_VALUE. Then the receipt of an event of another tenant than
// txTenant fails with TENANT_MISMATCH, as receiptTenant says, a receipt
// that a statement of the transaction named before, whatever its kind, with
// INVALID_REQUEST, and a string that is not the receipt of a delivery of the
// target with RECEIPT_INVALID. The Stream of a Consumer does not change, nor the
// retention of a Stream, so the settlement counts in the writes of tx the
// most that it writes on that Stream.
func settleReceipt(tx ConsumerDMLContext, receipts receiptNamer, txTenant tenant.Key, s settlement) error {
	if delay, ok := s.Delay.Get(); ok && (delay.Micros() < 0 || delay.Micros() > commitrequest.MaxNakDelayMicros) {
		return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the DELAY of %s is outside the range from 0 to 24 hours", dberr.IdentOf(s.Action)))
	}
	if reason, ok := s.Reason.Get(); ok && len(reason) > commitrequest.MaxReasonBytes {
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the REASON has %d bytes, more than the limit of %d bytes", len(reason), commitrequest.MaxReasonBytes))
	}
	target, err := receiptTargetOf(s.Target)
	if err != nil {
		return err
	}
	rc, err := streamkey.DecodeReceipt(s.Receipt)
	if err != nil {
		return target.ReceiptInvalid(dberr.Sprintf("the receipt is not a receipt; %s takes the receipt of a delivery", dberr.IdentOf(s.Action)))
	}
	if err := receiptTenant(txTenant, rc.Tenant); err != nil {
		return err
	}
	if err := receipts.NameReceipt(rc); err != nil {
		return err
	}
	if rc.Kind != streamkey.ReceiptDelivery || catalog.ObjectID(rc.ObjectID) != s.Target.ID {
		return target.ReceiptInvalid(dberr.Sprintf("the receipt is not the receipt of a delivery of %s", s.Target.NameIdent))
	}
	op := commitrequest.ConsumerSettle{
		Stream: s.Target.Stream, Consumer: rc.ObjectID, Tenant: rc.Tenant,
		EventID: rc.EventID, SeekEpoch: uint64(rc.SeekEpoch), Token: rc.Token.Raw(),
		Reason: s.Reason, Target: target,
	}
	if delay, ok := s.Delay.Get(); ok {
		op.Delay = opt.Some(ids.DurationMicros(delay.Micros()))
	}
	action, ok := settleActions.Get(s.Action).Get()
	if !ok {
		return fmt.Errorf("a settlement of a delivery has the action %s, which settles no delivery", s.Action)
	}
	op.Action = action
	return tx.Settle(op)
}

var settleActions = statements.NewTable(statements.Cases[opt.Val[commitrequest.SettleAction]]{
	Ack:                    opt.Some(commitrequest.SettleAck),
	Nak:                    opt.Some(commitrequest.SettleNak),
	Defer:                  opt.Some(commitrequest.SettleDefer),
	Term:                   opt.Some(commitrequest.SettleTerm),
	Select:                 opt.None[commitrequest.SettleAction](),
	Explain:                opt.None[commitrequest.SettleAction](),
	Insert:                 opt.None[commitrequest.SettleAction](),
	Update:                 opt.None[commitrequest.SettleAction](),
	Delete:                 opt.None[commitrequest.SettleAction](),
	TruncateTable:          opt.None[commitrequest.SettleAction](),
	SetAutoIncrement:       opt.None[commitrequest.SettleAction](),
	Emit:                   opt.None[commitrequest.SettleAction](),
	Cancel:                 opt.None[commitrequest.SettleAction](),
	InsertIntoDeadLetters:  opt.None[commitrequest.SettleAction](),
	RedriveFromDeadLetters: opt.None[commitrequest.SettleAction](),
	DeleteFromDeadLetters:  opt.None[commitrequest.SettleAction](),
	SeekConsumer:           opt.None[commitrequest.SettleAction](),
	TruncateStream:         opt.None[commitrequest.SettleAction](),
	TruncateQueue:          opt.None[commitrequest.SettleAction](),
	TriggerSchedule:        opt.None[commitrequest.SettleAction](),
	PurgeTenant:            opt.None[commitrequest.SettleAction](),
	FenceTenant:            opt.None[commitrequest.SettleAction](),
	UnfenceTenant:          opt.None[commitrequest.SettleAction](),
	CreateSchema:           opt.None[commitrequest.SettleAction](),
	DropSchema:             opt.None[commitrequest.SettleAction](),
	CreateType:             opt.None[commitrequest.SettleAction](),
	DropType:               opt.None[commitrequest.SettleAction](),
	CreateTable:            opt.None[commitrequest.SettleAction](),
	AlterTable:             opt.None[commitrequest.SettleAction](),
	DropTable:              opt.None[commitrequest.SettleAction](),
	CreateStream:           opt.None[commitrequest.SettleAction](),
	AlterStream:            opt.None[commitrequest.SettleAction](),
	DropStream:             opt.None[commitrequest.SettleAction](),
	CreateQueue:            opt.None[commitrequest.SettleAction](),
	AlterQueue:             opt.None[commitrequest.SettleAction](),
	DropQueue:              opt.None[commitrequest.SettleAction](),
	CreateConsumer:         opt.None[commitrequest.SettleAction](),
	AlterConsumer:          opt.None[commitrequest.SettleAction](),
	DropConsumer:           opt.None[commitrequest.SettleAction](),
	CreateSchedule:         opt.None[commitrequest.SettleAction](),
	AlterSchedule:          opt.None[commitrequest.SettleAction](),
	DropSchedule:           opt.None[commitrequest.SettleAction](),
	CreateRole:             opt.None[commitrequest.SettleAction](),
	DropRole:               opt.None[commitrequest.SettleAction](),
	Grant:                  opt.None[commitrequest.SettleAction](),
	Revoke:                 opt.None[commitrequest.SettleAction](),
	CreateToken:            opt.None[commitrequest.SettleAction](),
	AlterToken:             opt.None[commitrequest.SettleAction](),
	DropToken:              opt.None[commitrequest.SettleAction](),
	CreateTokenIssuer:      opt.None[commitrequest.SettleAction](),
	AlterTokenIssuer:       opt.None[commitrequest.SettleAction](),
	DropTokenIssuer:        opt.None[commitrequest.SettleAction](),
	StartJob:               opt.None[commitrequest.SettleAction](),
	PauseJob:               opt.None[commitrequest.SettleAction](),
	ResumeJob:              opt.None[commitrequest.SettleAction](),
	KillJob:                opt.None[commitrequest.SettleAction](),
	PauseConsumer:          opt.None[commitrequest.SettleAction](),
	ResumeConsumer:         opt.None[commitrequest.SettleAction](),
	PauseQueue:             opt.None[commitrequest.SettleAction](),
	ResumeQueue:            opt.None[commitrequest.SettleAction](),
	PauseSchedule:          opt.None[commitrequest.SettleAction](),
	ResumeSchedule:         opt.None[commitrequest.SettleAction](),
	PauseOutbox:            opt.None[commitrequest.SettleAction](),
	ResumeOutbox:           opt.None[commitrequest.SettleAction](),
	PauseBackground:        opt.None[commitrequest.SettleAction](),
	ResumeBackground:       opt.None[commitrequest.SettleAction](),
	DropOutbox:             opt.None[commitrequest.SettleAction](),
	KillQuery:              opt.None[commitrequest.SettleAction](),
	KillWatch:              opt.None[commitrequest.SettleAction](),
	AlterCluster:           opt.None[commitrequest.SettleAction](),
	Begin:                  opt.None[commitrequest.SettleAction](),
	Commit:                 opt.None[commitrequest.SettleAction](),
	Rollback:               opt.None[commitrequest.SettleAction](),
	ExtendOn:               opt.None[commitrequest.SettleAction](),
})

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
func (d *consumerDML) takeDeadLetters(m *plan.DeadLetterMatch, redrive, keep bool, env *bind.Env) (uint64, []codec.Row, error) {
	src := m.Source
	limit, err := count(m.Limit, env)
	if err != nil {
		return 0, nil, err
	}
	take, err := d.tx.TakeDeadLetters(deadLetterOwner(src), redrive)
	if err != nil {
		return 0, nil, err
	}
	rng, ok := deadLetterRange(m.Keys, nil, env)
	if limit == 0 || take.Gone() || !ok {
		return 0, nil, nil
	}
	kt := txn.KeyTenant(d.tenant)
	var n uint64
	var rows []codec.Row
	err = access.MatchDeadLetters(d.events, m, d.acct, src.DeadLetters, kt, rng, func(it commitrequest.DeadLetter, values func() ([]types.Value, error)) (bool, error) {
		taken, err := take.Taken(it.EventID)
		if err != nil || taken {
			return true, err
		}
		var row []types.Value
		if m.Where.IsSome() || keep {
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
			if err := d.acct.Hold(account.RowMemorySize(codec.ValuesSize(row), row)); err != nil {
				return false, err
			}
			rows = append(rows, codec.Row{Values: row})
		}
		n++
		return limit < 0 || n < uint64(limit), nil
	})
	return n, rows, err
}

// deadLetterOwner returns the Consumer, the Queue, or the Schedule of the
// DLQ d, as the transaction names it.
func deadLetterOwner(d bind.DeadLetters) txn.DeadLetterOwner {
	return txn.DeadLetterOwner{ID: d.ID, Stream: d.EventsObjectID, Kind: d.Kind, Name: d.Name, NameIdent: d.NameIdent}
}

// deadLetterRange returns the range of the DLQ of a tenant that the keys k
// give for the row left, in the environment env. ok is false when no event
// can be in the range: a key or a bound is NULL. A key whose evaluation
// fails, or whose value has another type than its column, narrows nothing,
// as a bound does: the statement then evaluates its term on each event.
func deadLetterRange(k plan.DeadLetterKeys, left []types.Value, env *bind.Env) (rng access.DeadLetterRange, ok bool) {
	keyOpt, kind := k.EventID, types.UUID
	if !keyOpt.IsSome() {
		keyOpt, kind = k.OrderingKey, types.String
	}
	if key, ok := keyOpt.Get(); ok {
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
		case ok:
			at := ids.EpochMicros(v.time)
			if prev, has := rng.Lower.Get(); !has || at > prev {
				rng.Lower = opt.Some(at)
			}
		}
	}
	for _, b := range k.Upper {
		v, ok, empty := streamBound(b, true, false, left, env)
		switch {
		case empty:
			return rng, false
		case ok:
			at := ids.EpochMicros(v.time)
			if prev, has := rng.Upper.Get(); !has || at < prev {
				rng.Upper = opt.Some(at)
			}
		}
	}
	return rng, true
}

// seek runs the plan p of a SEEK CONSUMER: it evaluates the place, and
// gives the transaction the SEEK, which takes effect at the commit for the
// tenant of the transaction. A NULL place fails with INVALID_VALUE, and a
// negative SEQ with VALUE_OUT_OF_RANGE.
func (d *consumerDML) seek(p *plan.SeekConsumer, env *bind.Env) error {
	op := commitrequest.ConsumerSeek{Stream: p.Consumer.Stream, Consumer: p.Consumer.ID, Tenant: txn.KeyTenant(d.tenant)}
	switch p.To {
	case syntax.SeekEarliest:
		op.To = commitrequest.SeekEarliest
	case syntax.SeekLatest:
		op.To = commitrequest.SeekLatest
	case syntax.SeekTimestamp, syntax.SeekSeq:
		valExpr, _ := p.Value.Get()
		v, err := valExpr.Eval(nil, env)
		if err != nil {
			return err
		}
		if p.To == syntax.SeekTimestamp {
			if v.IsNull() {
				return dberr.New(reasons.InvalidValue, "the time of SEEK CONSUMER TO TIMESTAMP is NULL; write a TIMESTAMP")
			}
			op.To, op.TimeMicros = commitrequest.SeekTime, ids.EpochMicros(v.AsTimestamp().Micros())
			break
		}
		op.To = commitrequest.SeekSeq
		switch {
		case v.IsNull():
			return dberr.New(reasons.InvalidValue, "the sequence number of SEEK CONSUMER TO SEQ is NULL; write a sequence number")
		case v.Kind() == types.Int64 && v.AsInt64() < 0:
			return dberr.New(reasons.ValueOutOfRange, "the sequence number of SEEK CONSUMER TO SEQ is negative; a sequence number is 0 or more")
		case v.Kind() == types.Int64:
			op.Seq = ids.StreamSeq(v.AsInt64())
		default:
			op.Seq = ids.StreamSeq(v.AsUint64())
		}
	default:
		return fmt.Errorf("a SEEK CONSUMER has the place %d, which has no meaning", p.To)
	}
	return d.tx.Seek(op, p.Schema+"."+p.Object, p.NameIdent)
}
