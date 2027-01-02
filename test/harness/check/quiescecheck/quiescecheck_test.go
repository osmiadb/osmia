package quiescecheck

import (
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func pauseEntry(t *testing.T, paused bool) logentry.Entry {
	t.Helper()
	st := catalog.ControlState{BackgroundPaused: paused}
	if paused {
		st.BackgroundPausedAtMicros = opt.Some(ids.EpochMicros(100))
	} else {
		st.ScheduleResumeMicros = opt.Some(ids.EpochMicros(200))
	}
	val, err := catalog.EncodeControlState(st)
	if err != nil {
		t.Fatal(err)
	}
	return logentry.Entry{
		CatalogVersion: 1,
		Mutations:      []logentry.Mutation{logentry.TablePut{Key: keyspace.ControlStateKey(), Value: val}},
	}
}

func inflightPut(t *testing.T, cid ids.ObjectID, evID [16]byte, token uint64, state consumerkey.ConsumerDeliveryState) logentry.TablePut {
	t.Helper()
	k, err := consumerkey.ConsumerActiveKey(cid, keyspace.NoTenant(), consumerkey.BandInStream, evID)
	if err != nil {
		t.Fatal(err)
	}
	v := consumerkey.EncodeConsumerInflight(consumerkey.ConsumerInflight{
		State: state,
		Token: token,
	})
	return logentry.TablePut{Key: k, Value: v}
}

func TestQuiesceCheckCatchesAllAutonomousEntryTypes(t *testing.T) {
	evID := [16]byte{1, 2, 3}
	cid := ids.ObjectID(10)
	sid := ids.ObjectID(5)

	schedPut := logentry.TablePut{Key: streamkey.ScheduleStateKey(sid), Value: streamkey.EncodeScheduleState(streamkey.ScheduleState{})}
	deliverPut := inflightPut(t, cid, evID, 42, consumerkey.StateDelivering)
	retryPut := inflightPut(t, cid, evID, 42, consumerkey.StateRetryWaiting)
	dlqKey, err := consumerkey.ConsumerDLQKey(cid, keyspace.NoTenant(), 100, evID)
	if err != nil {
		t.Fatal(err)
	}
	schedByIDKey, err := streamkey.StreamSchedByIDKey(sid, keyspace.NoTenant(), evID)
	if err != nil {
		t.Fatal(err)
	}
	bySeqKey, err := streamkey.StreamBySeqKey(sid, keyspace.NoTenant(), 1)
	if err != nil {
		t.Fatal(err)
	}
	byVisKey, err := streamkey.StreamByVisibleAtKey(sid, keyspace.NoTenant(), 100, 100, 1)
	if err != nil {
		t.Fatal(err)
	}
	pendKey, err := consumerkey.ConsumerPendingKey(cid, keyspace.NoTenant(), consumerkey.BandInStream, consumerkey.ConsumerQueuePos{}, evID)
	if err != nil {
		t.Fatal(err)
	}
	dedupKey, err := outboxkey.InboxDedupEventKey(keyspace.NoTenant(), evID)
	if err != nil {
		t.Fatal(err)
	}
	tickBytes, err := logentry.EncodeStreamEvent(logentry.StreamEvent{HasTick: true, ScheduledAt: 1, Trigger: logentry.TickCron})
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name  string
		entry logentry.Entry
		want  string
	}{
		{"schedule fire state", logentry.Entry{Mutations: []logentry.Mutation{schedPut}}, "ScheduleFire"},
		{"schedule fire tick", logentry.Entry{Mutations: []logentry.Mutation{logentry.StreamAppend{Stream: sid, Events: [][]byte{tickBytes}}}}, "ScheduleFire"},
		{"consumer deliver", logentry.Entry{Mutations: []logentry.Mutation{deliverPut}}, "ConsumerDeliver"},
		{"consumer expire retry", logentry.Entry{Mutations: []logentry.Mutation{retryPut}}, "ConsumerExpire"},
		{"consumer expire dlq put", logentry.Entry{Mutations: []logentry.Mutation{logentry.TablePut{Key: dlqKey, Value: []byte{}}}}, "ConsumerExpire"},
		{"consumer expire dlq del", logentry.Entry{Mutations: []logentry.Mutation{logentry.TableDelete{Key: dlqKey}}}, "ConsumerExpire"},
		{"stream promote", logentry.Entry{Mutations: []logentry.Mutation{
			logentry.TableDelete{Key: schedByIDKey},
			logentry.TablePut{Key: bySeqKey, Value: []byte{}},
		}}, "StreamPromote"},
		{"queue promote", logentry.Entry{Mutations: []logentry.Mutation{
			logentry.TableDelete{Key: schedByIDKey},
			logentry.TablePut{Key: pendKey, Value: []byte{}},
		}}, "StreamPromote"},
		{"stream expire", logentry.Entry{Mutations: []logentry.Mutation{logentry.TableDelete{Key: bySeqKey}}}, "StreamExpire"},
		{"stream expire vis", logentry.Entry{Mutations: []logentry.Mutation{logentry.TableDelete{Key: byVisKey}}}, "StreamExpire"},
		{"queue expire", logentry.Entry{Mutations: []logentry.Mutation{logentry.TableDelete{Key: pendKey}}}, "StreamExpire"},
		{"outbox deliver", logentry.Entry{Mutations: []logentry.Mutation{logentry.TablePut{Key: dedupKey, Value: []byte{}}}}, "OutboxDeliver"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var findings checkcore.Findings
			c := NewChecker(nil)
			if err := c.Apply(&findings, shardmap.GlobalID, 1, pauseEntry(t, true), OriginCatalogSync); err != nil {
				t.Fatal(err)
			}
			if err := c.Apply(&findings, shardmap.GlobalID, 2, tc.entry, OriginAutonomous); err != nil {
				t.Fatal(err)
			}
			vs := findings.Violations()
			if len(vs) != 1 || vs[0].Invariant != "OP-4" {
				t.Fatalf("violations = %+v, want 1 OP-4 violation mentioning %s", vs, tc.want)
			}
			if s := findings.Scenes(); s[SceneBackgroundPaused] != 1 {
				t.Fatalf("scenes = %+v, want %s=1", s, SceneBackgroundPaused)
			}
		})
	}
}

func TestQuiesceCheckAllowsValidSettlementsExtendAndNonAutonomousWork(t *testing.T) {
	evID := [16]byte{9, 8, 7}
	cid := ids.ObjectID(10)
	tok := uint64(77)
	rcpt, err := streamkey.EncodeReceipt(streamkey.Receipt{
		Kind:     streamkey.ReceiptDelivery,
		ObjectID: cid,
		EventID:  evID,
		Token:    streamkey.NewReceiptToken(tok),
		Tenant:   keyspace.NoTenant(),
	})
	if err != nil {
		t.Fatal(err)
	}
	consumes := []history.ConsumeRecord{
		{
			Kind: history.ConsumeSettle,
			Settle: &history.SettleRecord{
				Actions: []history.Settlement{{Receipt: rcpt, Action: history.SettleExtend}},
				Outcome: history.OK,
				Reasons: []string{""},
			},
		},
		{
			Kind: history.ConsumeSettle,
			Settle: &history.SettleRecord{
				Actions: []history.Settlement{{Receipt: rcpt, Action: history.SettleNak}},
				Outcome: history.OK,
				Reasons: []string{""},
			},
		},
	}
	c := NewChecker(consumes)
	var findings checkcore.Findings
	// Deliver before pause.
	deliver := logentry.Entry{Mutations: []logentry.Mutation{inflightPut(t, cid, evID, tok, consumerkey.StateDelivering)}}
	if err := c.Apply(&findings, shardmap.GlobalID, 1, deliver, OriginAutonomous); err != nil {
		t.Fatal(err)
	}
	if err := c.Apply(&findings, shardmap.GlobalID, 2, pauseEntry(t, true), OriginCatalogSync); err != nil {
		t.Fatal(err)
	}
	// Recorded Extend keeps the same (evID, token).
	if err := c.Apply(&findings, shardmap.GlobalID, 3, deliver, OriginAutonomous); err != nil {
		t.Fatal(err)
	}
	// Recorded lone NAK transitioning to retry waiting is allowed.
	nak := logentry.Entry{Mutations: []logentry.Mutation{inflightPut(t, cid, evID, tok, consumerkey.StateRetryWaiting)}}
	if err := c.Apply(&findings, shardmap.GlobalID, 4, nak, OriginAutonomous); err != nil {
		t.Fatal(err)
	}
	// Physical retirement (StreamDelete) and catalog-changing ScheduleLiquidate are allowed.
	retire := logentry.Entry{Mutations: []logentry.Mutation{logentry.StreamDelete{Stream: 1, Erase: true}}}
	if err := c.Apply(&findings, shardmap.GlobalID, 5, retire, OriginAutonomous); err != nil {
		t.Fatal(err)
	}
	liq := logentry.Entry{CatalogVersion: 2, Mutations: []logentry.Mutation{logentry.TablePut{Key: streamkey.ScheduleStateKey(5), Value: streamkey.EncodeScheduleState(streamkey.ScheduleState{})}}}
	if err := c.Apply(&findings, shardmap.GlobalID, 6, liq, OriginCatalogSync); err != nil {
		t.Fatal(err)
	}
	// Client operation is allowed.
	tickBytes, err := logentry.EncodeStreamEvent(logentry.StreamEvent{HasTick: true, ScheduledAt: 1, Trigger: logentry.TickCron})
	if err != nil {
		t.Fatal(err)
	}
	clientTick := logentry.Entry{Mutations: []logentry.Mutation{logentry.StreamAppend{Stream: 5, Events: [][]byte{tickBytes}}}}
	if err := c.Apply(&findings, shardmap.GlobalID, 7, clientTick, OriginClient); err != nil {
		t.Fatal(err)
	}
	// InboxDedup cutoff (DROP OUTBOX) and outbox retirement delete are allowed.
	cutoffKey, err := outboxkey.InboxDedupCutoffKey(keyspace.NoTenant(), 5, shardmap.GlobalID)
	if err != nil {
		t.Fatal(err)
	}
	dedupKey, err := outboxkey.InboxDedupEventKey(keyspace.NoTenant(), evID)
	if err != nil {
		t.Fatal(err)
	}
	outboxMaint := logentry.Entry{Mutations: []logentry.Mutation{
		logentry.TablePut{Key: cutoffKey, Value: []byte{}},
		logentry.TableDelete{Key: dedupKey},
	}}
	if err := c.Apply(&findings, shardmap.GlobalID, 8, outboxMaint, OriginAutonomous); err != nil {
		t.Fatal(err)
	}
	// Resume records scene and re-allows autonomous work.
	if err := c.Apply(&findings, shardmap.GlobalID, 9, pauseEntry(t, false), OriginCatalogSync); err != nil {
		t.Fatal(err)
	}
	if err := c.Apply(&findings, shardmap.GlobalID, 10, logentry.Entry{Mutations: []logentry.Mutation{inflightPut(t, cid, [16]byte{5}, 99, consumerkey.StateDelivering)}}, OriginAutonomous); err != nil {
		t.Fatal(err)
	}
	if vs := findings.Violations(); len(vs) > 0 {
		t.Fatalf("unexpected OP-4 violations: %+v", vs)
	}
	s := findings.Scenes()
	if s[SceneBackgroundPaused] != 1 || s[SceneBackgroundResumed] != 1 {
		t.Fatalf("scenes = %+v, want paused=1 resumed=1", s)
	}
}

func mustReceipt(t *testing.T, cid ids.ObjectID, evID [16]byte, tok uint64) string {
	t.Helper()
	rcpt, err := streamkey.EncodeReceipt(streamkey.Receipt{
		Kind:     streamkey.ReceiptDelivery,
		ObjectID: cid,
		EventID:  evID,
		Token:    streamkey.NewReceiptToken(tok),
		Tenant:   keyspace.NoTenant(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return rcpt
}

func inflightDel(t *testing.T, cid ids.ObjectID, evID [16]byte) logentry.TableDelete {
	t.Helper()
	k, err := consumerkey.ConsumerActiveKey(cid, keyspace.NoTenant(), consumerkey.BandInStream, evID)
	if err != nil {
		t.Fatal(err)
	}
	return logentry.TableDelete{Key: k}
}

func TestQuiesceCheckAllowsValidAckTickLeftAndTermIntoFullDLQ(t *testing.T) {
	t.Run("ack of last auto tick updating schedule state", func(t *testing.T) {
		sid := ids.ObjectID(5)
		evID := [16]byte{3, 1}
		tok := uint64(51)
		rcpt := mustReceipt(t, sid, evID, tok)
		c := NewChecker([]history.ConsumeRecord{{
			Kind: history.ConsumeSettle,
			Settle: &history.SettleRecord{
				Actions: []history.Settlement{{Receipt: rcpt, Action: history.SettleAck}},
				Outcome: history.OK,
				Reasons: []string{""},
			},
		}})
		var findings checkcore.Findings
		prior := streamkey.ScheduleState{
			HasLastScheduled:    true,
			LastScheduledMicros: 50,
			HasLastAutoTick:     true,
			LastAutoTickID:      evID,
			LastAutoTickSeq:     1,
		}
		cleared := streamkey.ScheduleState{
			HasLastScheduled:    true,
			LastScheduledMicros: 50,
		}
		if err := c.Apply(&findings, shardmap.GlobalID, 1, logentry.Entry{Mutations: []logentry.Mutation{
			logentry.TablePut{Key: streamkey.ScheduleStateKey(sid), Value: streamkey.EncodeScheduleState(prior)},
			inflightPut(t, sid, evID, tok, consumerkey.StateDelivering),
		}}, OriginAutonomous); err != nil {
			t.Fatal(err)
		}
		if err := c.Apply(&findings, shardmap.GlobalID, 2, pauseEntry(t, true), OriginCatalogSync); err != nil {
			t.Fatal(err)
		}
		if err := c.Apply(&findings, shardmap.GlobalID, 3, logentry.Entry{Mutations: []logentry.Mutation{
			inflightDel(t, sid, evID),
			logentry.TablePut{Key: streamkey.ScheduleStateKey(sid), Value: streamkey.EncodeScheduleState(cleared)},
		}}, OriginAutonomous); err != nil {
			t.Fatal(err)
		}
		if vs := findings.Violations(); len(vs) > 0 {
			t.Fatalf("valid ACK clearing last auto tick reported %+v, want none", vs)
		}
		// A ScheduleState advance with no settlement must still report OP-4.
		advanced := cleared
		advanced.LastScheduledMicros = 110
		if err := c.Apply(&findings, shardmap.GlobalID, 4, logentry.Entry{Mutations: []logentry.Mutation{
			logentry.TablePut{Key: streamkey.ScheduleStateKey(sid), Value: streamkey.EncodeScheduleState(advanced)},
		}}, OriginAutonomous); err != nil {
			t.Fatal(err)
		}
		if vs := findings.Violations(); len(vs) != 1 || vs[0].Invariant != "OP-4" {
			t.Fatalf("autonomous ScheduleState advance violations = %+v, want 1 OP-4", vs)
		}
	})

	t.Run("term into full dlq evicting oldest dlq key", func(t *testing.T) {
		cid := ids.ObjectID(10)
		evID := [16]byte{4, 1}
		evOld := [16]byte{4, 0}
		tok := uint64(61)
		rcpt := mustReceipt(t, cid, evID, tok)
		dlqNew, err := consumerkey.ConsumerDLQKey(cid, keyspace.NoTenant(), 200, evID)
		if err != nil {
			t.Fatal(err)
		}
		dlqOld, err := consumerkey.ConsumerDLQKey(cid, keyspace.NoTenant(), 100, evOld)
		if err != nil {
			t.Fatal(err)
		}
		c := NewChecker([]history.ConsumeRecord{{
			Kind: history.ConsumeSettle,
			Settle: &history.SettleRecord{
				Actions: []history.Settlement{{Receipt: rcpt, Action: history.SettleTerm}},
				Outcome: history.OK,
				Reasons: []string{""},
			},
		}})
		var findings checkcore.Findings
		if err := c.Apply(&findings, shardmap.GlobalID, 1, logentry.Entry{Mutations: []logentry.Mutation{
			inflightPut(t, cid, evID, tok, consumerkey.StateDelivering),
		}}, OriginAutonomous); err != nil {
			t.Fatal(err)
		}
		if err := c.Apply(&findings, shardmap.GlobalID, 2, pauseEntry(t, true), OriginCatalogSync); err != nil {
			t.Fatal(err)
		}
		if err := c.Apply(&findings, shardmap.GlobalID, 3, logentry.Entry{Mutations: []logentry.Mutation{
			inflightDel(t, cid, evID),
			logentry.TablePut{Key: dlqNew, Value: []byte{}},
			logentry.TableDelete{Key: dlqOld},
		}}, OriginAutonomous); err != nil {
			t.Fatal(err)
		}
		if vs := findings.Violations(); len(vs) > 0 {
			t.Fatalf("valid TERM evicting oldest DLQ key reported %+v, want none", vs)
		}
		// Unrelated DLQ eviction with no settlement must still report OP-4.
		if err := c.Apply(&findings, shardmap.GlobalID, 4, logentry.Entry{Mutations: []logentry.Mutation{
			logentry.TableDelete{Key: dlqNew},
		}}, OriginAutonomous); err != nil {
			t.Fatal(err)
		}
		if vs := findings.Violations(); len(vs) != 1 || vs[0].Invariant != "OP-4" {
			t.Fatalf("autonomous DLQ delete violations = %+v, want 1 OP-4", vs)
		}
	})

	t.Run("term self-evicting from full dlq", func(t *testing.T) {
		cid := ids.ObjectID(10)
		evID := [16]byte{4, 2}
		tok := uint64(62)
		dlqKey, err := consumerkey.ConsumerDLQKey(cid, keyspace.NoTenant(), 200, evID)
		if err != nil {
			t.Fatal(err)
		}
		c := NewChecker([]history.ConsumeRecord{{
			Kind: history.ConsumeSettle,
			Settle: &history.SettleRecord{
				Actions: []history.Settlement{{Receipt: mustReceipt(t, cid, evID, tok), Action: history.SettleTerm}},
				Outcome: history.OK,
				Reasons: []string{""},
			},
		}})
		var findings checkcore.Findings
		if err := c.Apply(&findings, shardmap.GlobalID, 1, logentry.Entry{Mutations: []logentry.Mutation{
			inflightPut(t, cid, evID, tok, consumerkey.StateDelivering),
		}}, OriginAutonomous); err != nil {
			t.Fatal(err)
		}
		if err := c.Apply(&findings, shardmap.GlobalID, 2, pauseEntry(t, true), OriginCatalogSync); err != nil {
			t.Fatal(err)
		}
		if err := c.Apply(&findings, shardmap.GlobalID, 3, logentry.Entry{Mutations: []logentry.Mutation{
			inflightDel(t, cid, evID),
			logentry.TableDelete{Key: dlqKey},
		}}, OriginAutonomous); err != nil {
			t.Fatal(err)
		}
		if vs := findings.Violations(); len(vs) > 0 {
			t.Fatalf("self-evicting TERM reported %+v, want none", vs)
		}
	})
}

func TestQuiesceCheckFiltersFailedSettlementsMatchesActionAndConsumesOnce(t *testing.T) {
	cid := ids.ObjectID(10)
	evID := [16]byte{7, 1}
	tok := uint64(81)
	rcpt := mustReceipt(t, cid, evID, tok)

	t.Run("refused NAK does not mask autonomous ConsumerExpire", func(t *testing.T) {
		c := NewChecker([]history.ConsumeRecord{{
			Kind: history.ConsumeSettle,
			Settle: &history.SettleRecord{
				Actions: []history.Settlement{{Receipt: rcpt, Action: history.SettleNak}},
				Outcome: history.OK,
				Reasons: []string{"RECEIPT_INVALID"},
			},
		}})
		var findings checkcore.Findings
		if err := c.Apply(&findings, shardmap.GlobalID, 1, pauseEntry(t, true), OriginCatalogSync); err != nil {
			t.Fatal(err)
		}
		if err := c.Apply(&findings, shardmap.GlobalID, 2, logentry.Entry{Mutations: []logentry.Mutation{
			inflightPut(t, cid, evID, tok, consumerkey.StateRetryWaiting),
		}}, OriginAutonomous); err != nil {
			t.Fatal(err)
		}
		if vs := findings.Violations(); len(vs) != 1 || vs[0].Invariant != "OP-4" {
			t.Fatalf("violations = %+v, want 1 OP-4 violation", vs)
		}
	})

	t.Run("refused ACK does not mask autonomous ConsumerExpire", func(t *testing.T) {
		c := NewChecker([]history.ConsumeRecord{{
			Kind: history.ConsumeSettle,
			Settle: &history.SettleRecord{
				Actions: []history.Settlement{{Receipt: rcpt, Action: history.SettleAck}},
				Outcome: history.OK,
				Reasons: []string{"RECEIPT_INVALID"},
			},
		}})
		var findings checkcore.Findings
		if err := c.Apply(&findings, shardmap.GlobalID, 1, pauseEntry(t, true), OriginCatalogSync); err != nil {
			t.Fatal(err)
		}
		if err := c.Apply(&findings, shardmap.GlobalID, 2, logentry.Entry{Mutations: []logentry.Mutation{
			inflightPut(t, cid, evID, tok, consumerkey.StateRetryWaiting),
		}}, OriginAutonomous); err != nil {
			t.Fatal(err)
		}
		if vs := findings.Violations(); len(vs) != 1 || vs[0].Invariant != "OP-4" {
			t.Fatalf("violations = %+v, want 1 OP-4 violation", vs)
		}
	})

	t.Run("valid ACK does not mask retry waiting transition", func(t *testing.T) {
		c := NewChecker([]history.ConsumeRecord{{
			Kind: history.ConsumeSettle,
			Settle: &history.SettleRecord{
				Actions: []history.Settlement{{Receipt: rcpt, Action: history.SettleAck}},
				Outcome: history.OK,
				Reasons: []string{""},
			},
		}})
		var findings checkcore.Findings
		if err := c.Apply(&findings, shardmap.GlobalID, 1, pauseEntry(t, true), OriginCatalogSync); err != nil {
			t.Fatal(err)
		}
		if err := c.Apply(&findings, shardmap.GlobalID, 2, logentry.Entry{Mutations: []logentry.Mutation{
			inflightPut(t, cid, evID, tok, consumerkey.StateRetryWaiting),
		}}, OriginAutonomous); err != nil {
			t.Fatal(err)
		}
		if vs := findings.Violations(); len(vs) != 1 || vs[0].Invariant != "OP-4" {
			t.Fatalf("violations = %+v, want 1 OP-4 violation", vs)
		}
	})

	t.Run("single valid NAK cannot excuse two transitions", func(t *testing.T) {
		c := NewChecker([]history.ConsumeRecord{{
			Kind: history.ConsumeSettle,
			Settle: &history.SettleRecord{
				Actions: []history.Settlement{{Receipt: rcpt, Action: history.SettleNak}},
				Outcome: history.OK,
				Reasons: []string{""},
			},
		}})
		var findings checkcore.Findings
		if err := c.Apply(&findings, shardmap.GlobalID, 1, pauseEntry(t, true), OriginCatalogSync); err != nil {
			t.Fatal(err)
		}
		entry := logentry.Entry{Mutations: []logentry.Mutation{inflightPut(t, cid, evID, tok, consumerkey.StateRetryWaiting)}}
		if err := c.Apply(&findings, shardmap.GlobalID, 2, entry, OriginAutonomous); err != nil {
			t.Fatal(err)
		}
		if vs := findings.Violations(); len(vs) != 0 {
			t.Fatalf("first matching NAK violations = %+v, want none", vs)
		}
		if err := c.Apply(&findings, shardmap.GlobalID, 3, entry, OriginAutonomous); err != nil {
			t.Fatal(err)
		}
		if vs := findings.Violations(); len(vs) != 1 || vs[0].Invariant != "OP-4" {
			t.Fatalf("second transition violations = %+v, want 1 OP-4 violation", vs)
		}
	})

	t.Run("unknown-outcome NAK excuses only one transition", func(t *testing.T) {
		c := NewChecker([]history.ConsumeRecord{{
			Kind: history.ConsumeSettle,
			Settle: &history.SettleRecord{
				Actions: []history.Settlement{{Receipt: rcpt, Action: history.SettleNak}},
				Outcome: history.Unknown,
			},
		}})
		var findings checkcore.Findings
		if err := c.Apply(&findings, shardmap.GlobalID, 1, pauseEntry(t, true), OriginCatalogSync); err != nil {
			t.Fatal(err)
		}
		entry := logentry.Entry{Mutations: []logentry.Mutation{inflightPut(t, cid, evID, tok, consumerkey.StateRetryWaiting)}}
		if err := c.Apply(&findings, shardmap.GlobalID, 2, entry, OriginAutonomous); err != nil {
			t.Fatal(err)
		}
		if vs := findings.Violations(); len(vs) != 0 {
			t.Fatalf("unknown NAK first transition violations = %+v, want none", vs)
		}
		if err := c.Apply(&findings, shardmap.GlobalID, 3, entry, OriginAutonomous); err != nil {
			t.Fatal(err)
		}
		if vs := findings.Violations(); len(vs) != 1 || vs[0].Invariant != "OP-4" {
			t.Fatalf("unknown NAK second transition violations = %+v, want 1 OP-4 violation", vs)
		}
	})

	t.Run("unrecorded same-token delivering put reports ConsumerDeliver", func(t *testing.T) {
		c := NewChecker(nil)
		var findings checkcore.Findings
		deliver := logentry.Entry{Mutations: []logentry.Mutation{inflightPut(t, cid, evID, tok, consumerkey.StateDelivering)}}
		if err := c.Apply(&findings, shardmap.GlobalID, 1, deliver, OriginAutonomous); err != nil {
			t.Fatal(err)
		}
		if err := c.Apply(&findings, shardmap.GlobalID, 2, pauseEntry(t, true), OriginCatalogSync); err != nil {
			t.Fatal(err)
		}
		if err := c.Apply(&findings, shardmap.GlobalID, 3, deliver, OriginAutonomous); err != nil {
			t.Fatal(err)
		}
		if vs := findings.Violations(); len(vs) != 1 || vs[0].Invariant != "OP-4" {
			t.Fatalf("unrecorded extend violations = %+v, want 1 OP-4 violation", vs)
		}
	})
}

func TestQuiesceCheckRecordsEveryScene(t *testing.T) {
	seen := map[string]bool{}

	// Boot --quiesce persistence (no matching client PAUSE BACKGROUND RPC)
	// records background_paused and background_quiesce_flag; resuming records
	// background_resumed.
	var quiesceFindings checkcore.Findings
	cCLI := NewChecker([]history.ConsumeRecord{{
		Kind: history.ConsumeControl,
		Control: &history.ControlRecord{
			Action:  "PAUSE",
			Kind:    workload.KindBackground,
			Outcome: history.Fail,
		},
	}})
	if err := cCLI.Apply(&quiesceFindings, shardmap.MetaID, 1, pauseEntry(t, true), OriginAutonomous); err != nil {
		t.Fatal(err)
	}
	s := quiesceFindings.Scenes()
	if s[SceneBackgroundPaused] != 1 || s[SceneBackgroundQuiesceCLI] != 1 || s[SceneBackgroundResumed] != 0 {
		t.Fatalf("boot quiesce scenes = %+v, want paused=1 quiesce_flag=1 resumed=0", s)
	}
	seen[SceneBackgroundPaused] = true
	seen[SceneBackgroundQuiesceCLI] = true

	if err := cCLI.Apply(&quiesceFindings, shardmap.MetaID, 2, pauseEntry(t, false), OriginAutonomous); err != nil {
		t.Fatal(err)
	}
	if got := quiesceFindings.Scenes()[SceneBackgroundResumed]; got != 1 {
		t.Fatalf("after resume, %s = %d, want 1", SceneBackgroundResumed, got)
	}
	seen[SceneBackgroundResumed] = true

	// Client PAUSE BACKGROUND RPC records background_paused but NOT
	// background_quiesce_flag.
	var rpcFindings checkcore.Findings
	cRPC := NewChecker([]history.ConsumeRecord{{
		Kind: history.ConsumeControl,
		Control: &history.ControlRecord{
			Action:  "PAUSE",
			Kind:    workload.KindBackground,
			Outcome: history.OK,
			Changed: true,
		},
	}})
	if err := cRPC.Apply(&rpcFindings, shardmap.MetaID, 1, pauseEntry(t, true), OriginAutonomous); err != nil {
		t.Fatal(err)
	}
	sRPC := rpcFindings.Scenes()
	if sRPC[SceneBackgroundPaused] != 1 || sRPC[SceneBackgroundQuiesceCLI] != 0 || sRPC[SceneBackgroundResumed] != 0 {
		t.Fatalf("client RPC pause scenes = %+v, want paused=1 quiesce_flag=0 resumed=0", sRPC)
	}

	// Absent pause records no scenes.
	var emptyFindings checkcore.Findings
	cNone := NewChecker(nil)
	if err := cNone.Apply(&emptyFindings, shardmap.MetaID, 1, pauseEntry(t, false), OriginAutonomous); err != nil {
		t.Fatal(err)
	}
	if got := emptyFindings.Scenes(); len(got) != 0 {
		t.Fatalf("unpaused scenes = %+v, want empty", got)
	}

	jid, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000499")
	var jobFindings checkcore.Findings
	cJob := NewChecker([]history.ConsumeRecord{{
		Kind: history.ConsumeControl,
		Control: &history.ControlRecord{
			Action:  "PAUSE",
			Kind:    workload.KindBackground,
			Outcome: history.OK,
			Changed: true,
		},
	}})
	_ = cJob.Apply(&jobFindings, shardmap.MetaID, 1, testJobEntry(t, jid, jobfmt.StatusRunning{}, 0), OriginClient)
	_ = cJob.Apply(&jobFindings, shardmap.MetaID, 2, pauseEntry(t, true), OriginAutonomous)
	for name := range jobFindings.Scenes() {
		seen[name] = true
	}

	for _, name := range append(append([]string(nil), SceneNames...), SceneJobPauseChecked) {
		if !seen[name] {
			t.Errorf("SceneNames entry %q was not exercised", name)
		}
	}
}

func TestQuiesceCheckBackgroundQuiesceFlagCounting(t *testing.T) {
	t.Run("one state-changing client PAUSE across Meta and data shards records zero quiesce_flag", func(t *testing.T) {
		var findings checkcore.Findings
		c := NewChecker([]history.ConsumeRecord{{
			Kind: history.ConsumeControl,
			Control: &history.ControlRecord{
				Action:  "PAUSE",
				Kind:    workload.KindBackground,
				Outcome: history.OK,
				Changed: true,
			},
		}})
		shards := append([]ids.ShardID{shardmap.MetaID, shardmap.GlobalID}, shardmap.DefaultDataShardIDs()...)
		for i, sid := range shards {
			if err := c.Apply(&findings, sid, logentry.LSN(i+1), pauseEntry(t, true), sidOrigin(sid)); err != nil {
				t.Fatal(err)
			}
		}
		s := findings.Scenes()
		if s[SceneBackgroundQuiesceCLI] != 0 {
			t.Fatalf("%s = %d, want 0 (scenes=%+v)", SceneBackgroundQuiesceCLI, s[SceneBackgroundQuiesceCLI], s)
		}
		if s[SceneBackgroundPaused] != uint64(len(shards)) {
			t.Fatalf("%s = %d, want %d (scenes=%+v)", SceneBackgroundPaused, s[SceneBackgroundPaused], len(shards), s)
		}
	})

	t.Run("boot quiesce on Meta plus no-op client PAUSE records one quiesce_flag", func(t *testing.T) {
		var findings checkcore.Findings
		c := NewChecker([]history.ConsumeRecord{{
			Kind: history.ConsumeControl,
			Control: &history.ControlRecord{
				Action:  "PAUSE",
				Kind:    workload.KindBackground,
				Outcome: history.OK,
				Changed: false,
			},
		}})
		if err := c.Apply(&findings, shardmap.MetaID, 1, pauseEntry(t, true), OriginAutonomous); err != nil {
			t.Fatal(err)
		}
		if err := c.Apply(&findings, shardmap.GlobalID, 2, pauseEntry(t, true), OriginCatalogSync); err != nil {
			t.Fatal(err)
		}
		s := findings.Scenes()
		if s[SceneBackgroundQuiesceCLI] != 1 {
			t.Fatalf("%s = %d, want 1 (scenes=%+v)", SceneBackgroundQuiesceCLI, s[SceneBackgroundQuiesceCLI], s)
		}
	})

	t.Run("unknown-outcome client PAUSE on Meta counts as client pause", func(t *testing.T) {
		var findings checkcore.Findings
		c := NewChecker([]history.ConsumeRecord{{
			Kind: history.ConsumeControl,
			Control: &history.ControlRecord{
				Action:  "PAUSE",
				Kind:    workload.KindBackground,
				Outcome: history.Unknown,
			},
		}})
		if err := c.Apply(&findings, shardmap.MetaID, 1, pauseEntry(t, true), OriginAutonomous); err != nil {
			t.Fatal(err)
		}
		if err := c.Apply(&findings, shardmap.GlobalID, 2, pauseEntry(t, true), OriginCatalogSync); err != nil {
			t.Fatal(err)
		}
		s := findings.Scenes()
		if s[SceneBackgroundQuiesceCLI] != 0 {
			t.Fatalf("%s = %d, want 0 (scenes=%+v)", SceneBackgroundQuiesceCLI, s[SceneBackgroundQuiesceCLI], s)
		}
	})
}

func TestQuiesceCheckUsesIsSyncNotCatalogVersion(t *testing.T) {
	evID := [16]byte{8, 1}
	cid := ids.ObjectID(10)
	var findings checkcore.Findings
	c := NewChecker(nil)
	if err := c.Apply(&findings, shardmap.GlobalID, 1, pauseEntry(t, true), OriginCatalogSync); err != nil {
		t.Fatal(err)
	}
	stamped := logentry.Entry{
		CatalogVersion: 1,
		Mutations:      []logentry.Mutation{inflightPut(t, cid, evID, 55, consumerkey.StateDelivering)},
	}
	if err := c.Apply(&findings, shardmap.GlobalID, 2, stamped, OriginCatalogSync); err != nil {
		t.Fatal(err)
	}
	if vs := findings.Violations(); len(vs) != 0 {
		t.Fatalf("sync entry violations = %+v, want none", vs)
	}
	if err := c.Apply(&findings, shardmap.GlobalID, 3, stamped, OriginAutonomous); err != nil {
		t.Fatal(err)
	}
	if vs := findings.Violations(); len(vs) != 1 || vs[0].Invariant != "OP-4" {
		t.Fatalf("non-sync stamped entry violations = %+v, want 1 OP-4", vs)
	}
}

func sidOrigin(sid ids.ShardID) EntryOrigin {
	if sid == shardmap.MetaID {
		return OriginAutonomous
	}
	return OriginCatalogSync
}

func testJobEntry(t *testing.T, jid ids.JobID, status jobfmt.JobStatus, processed uint64) logentry.Entry {
	t.Helper()
	raw, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
		ID:            jid,
		Statement:     "START JOB ALTER TABLE t ADD INDEX (k)",
		Status:        status,
		ProcessedRows: processed,
		StartedAt:     10,
		StopSeq:       0,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec:          jobfmt.DDLJobSpec{NamespaceID: catalog.PublicID, TableID: 5, CatalogVersion: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	return logentry.Entry{Mutations: []logentry.Mutation{logentry.TablePut{Key: keyspace.JobKey(jid), Value: raw}}}
}

func TestQuiesceCheckJobOperationsAndPauseBackground(t *testing.T) {
	jid, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000401")
	tbl := &catalog.Table{
		ID:              5,
		KeyVersion:      catalog.KeyVersion1,
		MaxColumnID:     2,
		MaxConstraintID: 1,
		Columns: []catalog.Column{
			{ID: 1, Name: "id", Type: types.Of(types.Int64)},
			{ID: 2, Name: "k", Type: types.Of(types.Int64)},
		},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
	}
	delOnly, err := catalog.BeginOnlineDDL(tbl, jid, catalog.StartAddIndex{Column: 2, KeyVersion: catalog.NewEntryKeyVersion})
	if err != nil {
		t.Fatal(err)
	}
	wo, err := catalog.PromoteToWriteOnly(delOnly, jid)
	if err != nil {
		t.Fatal(err)
	}
	woRaw, err := catalog.EncodeDescriptor(wo)
	if err != nil {
		t.Fatal(err)
	}
	progRaw, err := jobfmt.EncodeJobProgress(jobfmt.JobProgress{
		JobID:         jid,
		StopSeq:       0,
		ProcessedRows: 1,
		Cursor:        jobfmt.CursorAfterRow{TenantID: opt.None[string](), PrimaryKey: []byte{1}},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Clean: RUNNING job survives PAUSE BACKGROUND without flipping to PAUSED,
	// client ControlJob and catsync are allowed during pause, autonomous chunk
	// before pause and after resume are allowed.
	var f checkcore.Findings
	c := NewChecker([]history.ConsumeRecord{{
		Kind: history.ConsumeControl,
		Control: &history.ControlRecord{
			Action:  "PAUSE",
			Kind:    workload.KindBackground,
			Outcome: history.OK,
			Changed: true,
		},
	}})
	if err := c.Apply(&f, shardmap.MetaID, 1, testJobEntry(t, jid, jobfmt.StatusRunning{}, 0), OriginClient); err != nil {
		t.Fatal(err)
	}
	if err := c.Apply(&f, shardmap.MetaID, 2, pauseEntry(t, true), OriginAutonomous); err != nil {
		t.Fatal(err)
	}
	if err := c.Apply(&f, shardmap.MetaID, 3, testJobEntry(t, jid, jobfmt.StatusPaused{}, 0), OriginClient); err != nil {
		t.Fatal(err)
	}
	if err := c.Apply(&f, shardmap.GlobalID, 4, pauseEntry(t, true), OriginCatalogSync); err != nil {
		t.Fatal(err)
	}
	if err := c.Apply(&f, shardmap.GlobalID, 5, logentry.Entry{Mutations: []logentry.Mutation{
		logentry.TablePut{Key: catalog.DescriptorKey(5), Value: woRaw},
	}}, OriginCatalogSync); err != nil {
		t.Fatal(err)
	}
	if err := c.Apply(&f, shardmap.MetaID, 6, pauseEntry(t, false), OriginAutonomous); err != nil {
		t.Fatal(err)
	}
	if err := c.Apply(&f, shardmap.GlobalID, 7, pauseEntry(t, false), OriginCatalogSync); err != nil {
		t.Fatal(err)
	}
	if err := c.Apply(&f, shardmap.GlobalID, 8, logentry.Entry{Mutations: []logentry.Mutation{
		logentry.TablePut{Key: keyspace.JobProgressKey(0, 0, jid), Value: progRaw},
	}}, OriginAutonomous); err != nil {
		t.Fatal(err)
	}
	if len(f.Violations()) != 0 {
		t.Fatalf("clean job pause violations = %+v, want none", f.Violations())
	}
	if f.Scenes()[SceneJobPauseChecked] != 1 {
		t.Fatalf("%s = %d, want 1", SceneJobPauseChecked, f.Scenes()[SceneJobPauseChecked])
	}

	// Autonomous job backfill chunk while paused -> OP-4.
	var fChunk checkcore.Findings
	cChunk := NewChecker(nil)
	_ = cChunk.Apply(&fChunk, shardmap.GlobalID, 1, pauseEntry(t, true), OriginCatalogSync)
	_ = cChunk.Apply(&fChunk, shardmap.GlobalID, 2, logentry.Entry{Mutations: []logentry.Mutation{
		logentry.TablePut{Key: keyspace.JobProgressKey(0, 0, jid), Value: progRaw},
	}}, OriginAutonomous)
	if len(fChunk.Violations()) != 1 || fChunk.Violations()[0].Invariant != "OP-4" {
		t.Fatalf("chunk while paused violations = %+v, want 1 OP-4", fChunk.Violations())
	}

	// Autonomous job stage advance (0x08 PendingDDL change and 0x06 SUCCEEDED) while paused -> OP-4.
	var fStage checkcore.Findings
	cStage := NewChecker(nil)
	_ = cStage.Apply(&fStage, shardmap.MetaID, 1, testJobEntry(t, jid, jobfmt.StatusRunning{}, 0), OriginClient)
	_ = cStage.Apply(&fStage, shardmap.MetaID, 2, pauseEntry(t, true), OriginAutonomous)
	_ = cStage.Apply(&fStage, shardmap.MetaID, 3, logentry.Entry{Mutations: []logentry.Mutation{
		logentry.TablePut{Key: catalog.DescriptorKey(5), Value: woRaw},
		testJobEntry(t, jid, jobfmt.StatusSucceeded{FinishedAt: 50}, 1).Mutations[0],
	}}, OriginAutonomous)
	if len(fStage.Violations()) < 2 || fStage.Violations()[0].Invariant != "OP-4" {
		t.Fatalf("stage advance while paused violations = %+v, want OP-4", fStage.Violations())
	}

	// PAUSE BACKGROUND flipping RUNNING 0x06 to PAUSED -> OP-4.
	var fFlip checkcore.Findings
	cFlip := NewChecker(nil)
	_ = cFlip.Apply(&fFlip, shardmap.MetaID, 1, testJobEntry(t, jid, jobfmt.StatusRunning{}, 0), OriginClient)
	pausedAndJob := append(pauseEntry(t, true).Mutations, testJobEntry(t, jid, jobfmt.StatusPaused{}, 0).Mutations...)
	_ = cFlip.Apply(&fFlip, shardmap.MetaID, 2, logentry.Entry{Mutations: pausedAndJob}, OriginAutonomous)
	if len(fFlip.Violations()) != 1 || fFlip.Violations()[0].Invariant != "OP-4" || !strings.Contains(fFlip.Violations()[0].Message, "flipped RUNNING job") {
		t.Fatalf("RUNNING->PAUSED on PAUSE BACKGROUND violations = %+v, want 1 OP-4 flipped RUNNING job", fFlip.Violations())
	}

	// ApplyPreStartFixup flipping RUNNING 0x06 to PAUSED -> allowed!
	var fFix checkcore.Findings
	cFix := NewChecker(nil)
	_ = cFix.Apply(&fFix, shardmap.MetaID, 1, testJobEntry(t, jid, jobfmt.StatusRunning{}, 0), OriginClient)
	_ = cFix.Apply(&fFix, shardmap.MetaID, 2, logentry.Entry{Mutations: pausedAndJob}, OriginPreStartFixup)
	if len(fFix.Violations()) != 0 {
		t.Fatalf("OriginPreStartFixup violations = %+v, want none", fFix.Violations())
	}

	// Autonomous orphan 0x27 delete and 0x06 retention GC while paused -> OP-4.
	var fGC checkcore.Findings
	cGC := NewChecker(nil)
	_ = cGC.Apply(&fGC, shardmap.MetaID, 1, pauseEntry(t, true), OriginAutonomous)
	_ = cGC.Apply(&fGC, shardmap.MetaID, 2, logentry.Entry{Mutations: []logentry.Mutation{
		logentry.TableDelete{Key: keyspace.JobProgressKey(0, 0, jid)},
		logentry.TableDelete{Key: keyspace.JobKey(jid)},
	}}, OriginAutonomous)
	if len(fGC.Violations()) != 2 {
		t.Fatalf("GC/cleanup while paused violations = %+v, want 2 OP-4", fGC.Violations())
	}
}

func TestQuiesceCheckTableTTLChunk(t *testing.T) {
	ttlEntry := logentry.Entry{
		TTLOrigin: true,
		Mutations: []logentry.Mutation{
			logentry.TableDelete{Key: []byte{0x02, 1, 2, 3}},
		},
	}

	// Autonomous TableTTLChunk while background_paused is true -> OP-4.
	var fPaused checkcore.Findings
	c := NewChecker(nil)
	if err := c.Apply(&fPaused, shardmap.GlobalID, 1, ttlEntry, OriginAutonomous); err != nil {
		t.Fatal(err)
	}
	if len(fPaused.Violations()) != 0 {
		t.Fatalf("pre-pause TableTTLChunk violations = %+v, want none", fPaused.Violations())
	}
	if err := c.Apply(&fPaused, shardmap.GlobalID, 2, pauseEntry(t, true), OriginCatalogSync); err != nil {
		t.Fatal(err)
	}
	if err := c.Apply(&fPaused, shardmap.GlobalID, 3, ttlEntry, OriginAutonomous); err != nil {
		t.Fatal(err)
	}
	if len(fPaused.Violations()) != 1 || fPaused.Violations()[0].Invariant != "OP-4" || !strings.Contains(fPaused.Violations()[0].Message, "TableTTLChunk") {
		t.Fatalf("paused TableTTLChunk violations = %+v, want 1 OP-4 naming TableTTLChunk", fPaused.Violations())
	}

	// After resume, TableTTLChunk reports no OP-4.
	var fResumed checkcore.Findings
	if err := c.Apply(&fResumed, shardmap.GlobalID, 4, pauseEntry(t, false), OriginCatalogSync); err != nil {
		t.Fatal(err)
	}
	if err := c.Apply(&fResumed, shardmap.GlobalID, 5, ttlEntry, OriginAutonomous); err != nil {
		t.Fatal(err)
	}
	if len(fResumed.Violations()) != 0 {
		t.Fatalf("resumed TableTTLChunk violations = %+v, want none", fResumed.Violations())
	}
}

func TestQuiesceCheckEventExpire(t *testing.T) {
	const evID ids.ObjectID = 90
	bySeqKey, err := eventkey.EventBySeqKey(evID, keyspace.NoTenant(), 1)
	if err != nil {
		t.Fatal(err)
	}
	byEmittedKey, err := eventkey.EventByEmittedAtKey(evID, keyspace.NoTenant(), 100, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		origin EntryOrigin
		muts   []logentry.Mutation
		wantOP bool
	}{
		{"autonomous EventBySeq delete", OriginAutonomous, []logentry.Mutation{logentry.TableDelete{Key: bySeqKey}}, true},
		{"autonomous EventByEmittedAt delete", OriginAutonomous, []logentry.Mutation{logentry.TableDelete{Key: byEmittedKey}}, true},
		{"autonomous EventBySeq put", OriginAutonomous, []logentry.Mutation{logentry.TablePut{Key: bySeqKey}}, false},
		{"autonomous EventByEmittedAt put", OriginAutonomous, []logentry.Mutation{logentry.TablePut{Key: byEmittedKey}}, false},
		{"catalog sync DROP EVENT range delete", OriginCatalogSync, []logentry.Mutation{logentry.TableDeleteRange{Lower: bySeqKey, Upper: append(slices.Clone(bySeqKey), 0)}}, false},
		{"client EventTruncate range delete", OriginClient, []logentry.Mutation{logentry.TableDeleteRange{Lower: bySeqKey, Upper: append(slices.Clone(bySeqKey), 0)}}, false},
		{"autonomous physical StreamDelete", OriginAutonomous, []logentry.Mutation{logentry.StreamDelete{Stream: evID, Ranges: []logentry.StreamPosRange{{Start: 0, End: 1}}, Erase: true}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var findings checkcore.Findings
			c := NewChecker(nil)
			if err := c.Apply(&findings, shardmap.GlobalID, 1, pauseEntry(t, true), OriginCatalogSync); err != nil {
				t.Fatal(err)
			}
			if err := c.Apply(&findings, shardmap.GlobalID, 2, logentry.Entry{Mutations: tc.muts}, tc.origin); err != nil {
				t.Fatal(err)
			}
			vs := findings.Violations()
			if tc.wantOP {
				if len(vs) != 1 || vs[0].Invariant != "OP-4" || !strings.Contains(vs[0].Message, "EventExpire") {
					t.Fatalf("violations = %+v, want 1 OP-4 naming EventExpire", vs)
				}
			} else if len(vs) != 0 {
				t.Fatalf("violations = %+v, want none", vs)
			}
		})
	}
}
