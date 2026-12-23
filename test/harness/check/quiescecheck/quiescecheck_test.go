package quiescecheck

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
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
	byVisKey, err := streamkey.StreamByVisibleAtKey(sid, keyspace.NoTenant(), 100, 1)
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
			if err := c.Apply(&findings, shardmap.GlobalID, 1, pauseEntry(t, true), false); err != nil {
				t.Fatal(err)
			}
			if err := c.Apply(&findings, shardmap.GlobalID, 2, tc.entry, false); err != nil {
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
	consumes := []history.ConsumeRecord{{
		Kind: history.ConsumeSettle,
		Settle: &history.SettleRecord{
			Actions: []history.Settlement{{Receipt: rcpt, Action: history.SettleNak}},
		},
	}}
	c := NewChecker(consumes)
	var findings checkcore.Findings
	// Deliver before pause.
	deliver := logentry.Entry{Mutations: []logentry.Mutation{inflightPut(t, cid, evID, tok, consumerkey.StateDelivering)}}
	if err := c.Apply(&findings, shardmap.GlobalID, 1, deliver, false); err != nil {
		t.Fatal(err)
	}
	if err := c.Apply(&findings, shardmap.GlobalID, 2, pauseEntry(t, true), false); err != nil {
		t.Fatal(err)
	}
	// Extend keeps the same (evID, token).
	if err := c.Apply(&findings, shardmap.GlobalID, 3, deliver, false); err != nil {
		t.Fatal(err)
	}
	// Recorded lone NAK transitioning to retry waiting is allowed.
	nak := logentry.Entry{Mutations: []logentry.Mutation{inflightPut(t, cid, evID, tok, consumerkey.StateRetryWaiting)}}
	if err := c.Apply(&findings, shardmap.GlobalID, 4, nak, false); err != nil {
		t.Fatal(err)
	}
	// Physical retirement (StreamDelete) and catalog-changing ScheduleLiquidate are allowed.
	retire := logentry.Entry{Mutations: []logentry.Mutation{logentry.StreamDelete{Stream: 1, Erase: true}}}
	if err := c.Apply(&findings, shardmap.GlobalID, 5, retire, false); err != nil {
		t.Fatal(err)
	}
	liq := logentry.Entry{CatalogVersion: 2, Mutations: []logentry.Mutation{logentry.TablePut{Key: streamkey.ScheduleStateKey(5), Value: []byte{}}}}
	if err := c.Apply(&findings, shardmap.GlobalID, 6, liq, false); err != nil {
		t.Fatal(err)
	}
	// Client operation is allowed.
	tickBytes, err := logentry.EncodeStreamEvent(logentry.StreamEvent{HasTick: true, ScheduledAt: 1, Trigger: logentry.TickCron})
	if err != nil {
		t.Fatal(err)
	}
	clientTick := logentry.Entry{Mutations: []logentry.Mutation{logentry.StreamAppend{Stream: 5, Events: [][]byte{tickBytes}}}}
	if err := c.Apply(&findings, shardmap.GlobalID, 7, clientTick, true); err != nil {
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
	if err := c.Apply(&findings, shardmap.GlobalID, 8, outboxMaint, false); err != nil {
		t.Fatal(err)
	}
	// Resume records scene and re-allows autonomous work.
	if err := c.Apply(&findings, shardmap.GlobalID, 9, pauseEntry(t, false), false); err != nil {
		t.Fatal(err)
	}
	if err := c.Apply(&findings, shardmap.GlobalID, 10, logentry.Entry{Mutations: []logentry.Mutation{inflightPut(t, cid, [16]byte{5}, 99, consumerkey.StateDelivering)}}, false); err != nil {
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
