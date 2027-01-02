package clockcheck

import (
	"bytes"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

type deliveryTokenKey struct {
	consumer ids.ObjectID
	eventID  [16]byte
	token    uint64
}

type activeDelivery struct {
	key     deliveryTokenKey
	ackWait ids.DurationMicros
	startW  entryWindow
}

type runningChecker struct {
	model    *clockModel
	ops      []history.Op
	findings *checkcore.Findings

	// settledByToken records every delivery token that has an OK or Unknown
	// NAK, DEFER, TERM, or ACK settlement in either a batch op or consumes.
	settledByToken map[deliveryTokenKey]bool
	// active maps encoded active consumer_state key to its delivering state.
	active map[string]activeDelivery
}

func newRunningChecker(m *clockModel, ops []history.Op, consumes []history.ConsumeRecord, f *checkcore.Findings) *runningChecker {
	settled := map[deliveryTokenKey]bool{}
	recordReceipt := func(receipt, action string) {
		switch action {
		case history.SettleNak, history.SettleDefer, history.SettleTerm, history.SettleAck:
		default:
			return
		}
		r, err := streamkey.DecodeReceipt(receipt)
		if err != nil || r.Kind != streamkey.ReceiptDelivery {
			return
		}
		settled[deliveryTokenKey{consumer: r.ObjectID, eventID: r.EventID, token: r.Token.Raw()}] = true
	}
	for _, op := range ops {
		if op.Request == nil || op.Outcome == history.Fail {
			continue
		}
		if ex, ok := op.Request.ExecuteTx(); ok {
			for _, st := range ex.Settlements {
				recordReceipt(st.Receipt, st.Action)
			}
		}
		for _, step := range op.Request.Steps() {
			p, err := syntax.Parse(step.SQL)
			if err != nil {
				continue
			}
			s, ok := p.Statement.(*syntax.Settle)
			if !ok {
				continue
			}
			action := settleActionString(s.Action)
			if action == "" {
				continue
			}
			receipt := ""
			if lit, ok := s.Receipt.(*syntax.Literal); ok && !lit.Text.IsEmpty() {
				receipt = lit.Text.Raw()
			} else if ref, ok := s.Receipt.(*syntax.Param); ok {
				if idx, ok := sqlmodel.ParamIndex(ref.Name, len(step.Params)); ok && step.Params[idx].String != nil {
					receipt = *step.Params[idx].String
				}
			}
			if receipt != "" {
				recordReceipt(receipt, action)
			}
		}
	}
	for _, rc := range consumes {
		if rc.Kind != history.ConsumeSettle || rc.Settle == nil || rc.Settle.Outcome == history.Fail {
			continue
		}
		for _, act := range rc.Settle.Actions {
			recordReceipt(act.Receipt, act.Action)
		}
	}
	return &runningChecker{
		model:          m,
		ops:            ops,
		findings:       f,
		settledByToken: settled,
		active:         map[string]activeDelivery{},
	}
}

var settleActions = statements.NewTable(statements.Cases[string]{
	Select:                 "",
	Explain:                "",
	Insert:                 "",
	Update:                 "",
	Delete:                 "",
	TruncateTable:          "",
	SetAutoIncrement:       "",
	Emit:                   "",
	Cancel:                 "",
	Ack:                    history.SettleAck,
	Nak:                    history.SettleNak,
	Defer:                  history.SettleDefer,
	Term:                   history.SettleTerm,
	InsertIntoDeadLetters:  "",
	RedriveFromDeadLetters: "",
	DeleteFromDeadLetters:  "",
	TruncateEvent:          "",
	TruncateStream:         "",
	TruncateQueue:          "",
	TriggerSchedule:        "",
	PurgeTenant:            "",
	FenceTenant:            "",
	UnfenceTenant:          "",
	CreateSchema:           "",
	DropSchema:             "",
	CreateType:             "",
	DropType:               "",
	CreateTable:            "",
	AlterTable:             "",
	DropTable:              "",
	CreateEvent:            "",
	AlterEvent:             "",
	DropEvent:              "",
	CreateStream:           "",
	AlterStream:            "",
	DropStream:             "",
	CreateQueue:            "",
	AlterQueue:             "",
	DropQueue:              "",
	CreateConsumer:         "",
	AlterConsumer:          "",
	DropConsumer:           "",
	CreateSchedule:         "",
	AlterSchedule:          "",
	DropSchedule:           "",
	CreateRole:             "",
	DropRole:               "",
	Grant:                  "",
	Revoke:                 "",
	CreateToken:            "",
	AlterToken:             "",
	DropToken:              "",
	CreateTokenIssuer:      "",
	AlterTokenIssuer:       "",
	DropTokenIssuer:        "",
	StartJob:               "",
	PauseJob:               "",
	ResumeJob:              "",
	KillJob:                "",
	PauseConsumer:          "",
	ResumeConsumer:         "",
	PauseQueue:             "",
	ResumeQueue:            "",
	PauseSchedule:          "",
	ResumeSchedule:         "",
	PauseOutbox:            "",
	ResumeOutbox:           "",
	PauseBackground:        "",
	ResumeBackground:       "",
	DropOutbox:             "",
	KillQuery:              "",
	KillWatch:              "",
	AlterCluster:           "",
	Begin:                  "",
	Commit:                 "",
	Rollback:               "",
})

func settleActionString(a statements.Kind) string {
	return settleActions.Get(a)
}

func (r *runningChecker) observe(de decodedShardEntry) {
	sid := de.shard
	lsn := de.commit.LSN
	dlqPut := map[consumerEventKey]consumerkey.DeadLetterReason{}
	for _, mut := range de.entry.Mutations {
		put, ok := mut.(logentry.TablePut)
		if !ok || !bytes.HasPrefix(put.Key, keys.ConsumerState.Tag()) {
			continue
		}
		if cid, _, _, evID, err := consumerkey.DecodeConsumerDLQKey(put.Key); err == nil {
			if d, derr := consumerkey.DecodeConsumerDeadLetter(put.Value); derr == nil {
				dlqPut[consumerEventKey{consumer: cid, eventID: evID}] = d.Reason
			}
		}
	}

	for _, mut := range de.entry.Mutations {
		switch mut := mut.(type) {
		case logentry.TableDeleteRange:
			for ks := range r.active {
				if inRange(mut, []byte(ks)) {
					delete(r.active, ks)
				}
			}
		case logentry.TableDelete:
			ks := string(mut.Key)
			prev, ok := r.active[ks]
			if !ok {
				continue
			}
			delete(r.active, ks)
			if reason, moved := dlqPut[consumerEventKey{consumer: prev.key.consumer, eventID: prev.key.eventID}]; moved && reason == consumerkey.DeadLetterMaxDeliver {
				r.checkExpired(sid, lsn, prev, de.win)
			}
		case logentry.TablePut:
			if !bytes.HasPrefix(mut.Key, keys.ConsumerState.Tag()) {
				continue
			}
			cid, _, _, evID, err := consumerkey.DecodeConsumerInflightKey(mut.Key)
			if err != nil {
				continue
			}
			f, err := consumerkey.DecodeConsumerInflight(mut.Value)
			if err != nil {
				continue
			}
			ks := string(mut.Key)
			prev, existed := r.active[ks]
			switch {
			case f.Delivering() && existed && prev.key.token == f.Token:
				// EXTEND refreshes the monotonic start window.
				prev.startW = de.win
				prev.ackWait = f.AckWaitMicros
				r.active[ks] = prev
			case f.Delivering():
				if existed && prev.key.token != f.Token {
					// Expiry + immediate redelivery in one entry.
					r.checkExpired(sid, lsn, prev, de.win)
				}
				r.active[ks] = activeDelivery{
					key:     deliveryTokenKey{consumer: cid, eventID: evID, token: f.Token},
					ackWait: f.AckWaitMicros,
					startW:  de.win,
				}
			default:
				if existed {
					delete(r.active, ks)
					if f.State == consumerkey.StateRetryWaiting {
						r.checkExpired(sid, lsn, prev, de.win)
					}
				}
			}
		case logentry.StreamAppend, logentry.StreamDelete:
		}
	}
}

func (r *runningChecker) checkExpired(sid ids.ShardID, lsn logentry.LSN, prev activeDelivery, endW entryWindow) {
	if r.settledByToken[prev.key] {
		return
	}
	want, ok := prev.ackWait.Duration()
	if !ok || want <= 0 {
		return
	}
	elapsedMax, has := r.model.maxElapsedMono(prev.startW, endW)
	if !has {
		return
	}
	if elapsedMax < want {
		r.findings.AddViolation("EV-4", "shard %q entry at LSN %d expires delivery of consumer %d event %x without settlement after at most %s, before ack_wait %s", sid, lsn, prev.key.consumer, prev.key.eventID, elapsedMax, want)
	}
}

func (r *runningChecker) checkSnapshotAges(hist []history.Event) {
	if !r.model.enabled {
		return
	}
	for _, op := range r.ops {
		if op.Outcome == history.Fail && op.Reason == reasons.SnapshotExpired.Reason() {
			if maxAge, ok := r.model.maxOpElapsedMono(op); ok && maxAge < MaxSnapshotAge {
				r.findings.AddViolation("TX-4", "operation %d returned SNAPSHOT_EXPIRED after at most %s of monotonic time, before limit %s", op.ID, maxAge, MaxSnapshotAge)
			}
		}
	}
	if len(hist) == 0 {
		return
	}
	type stepSpan struct {
		first, last int
		seen        bool
	}
	spans := map[int]stepSpan{}
	for _, ev := range hist {
		if _, isStep := ev.Kind.(history.StepEvent); !isStep {
			continue
		}
		sp := spans[ev.Op]
		if !sp.seen {
			sp = stepSpan{first: ev.Index, last: ev.Index, seen: true}
		} else {
			sp.first = min(sp.first, ev.Index)
			sp.last = max(sp.last, ev.Index)
		}
		spans[ev.Op] = sp
	}
	for _, op := range r.ops {
		if op.Request == nil || op.Request.Method() != history.MethodTransaction || op.Outcome != history.OK || op.Finish != history.FinishCommit || checkcore.Replayed(op) {
			continue
		}
		sp, ok := spans[op.ID]
		if !ok || !sp.seen {
			continue
		}
		// runTxStream waits for BeginTxResult before recording the first
		// StepEvent, and sends CommitTx only after recording the last
		// StepEvent, so [sp.first, sp.last] is strictly inside the snapshot
		// lifetime without interference from concurrent workers.
		minAge, ok := r.model.minElapsedMono(op.Request.Life, sp.first, sp.last)
		if !ok {
			continue
		}
		if minAge > MaxSnapshotAge {
			r.findings.AddViolation("TX-4", "transaction %d committed with snapshot age at least %s, exceeding limit %s", op.ID, minAge, MaxSnapshotAge)
		}
	}
}
