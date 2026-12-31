package check

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/consumercheck"
	"github.com/osmiadb/osmia/test/harness/check/fencecheck"
	"github.com/osmiadb/osmia/test/harness/check/schedulecheck"
	"github.com/osmiadb/osmia/test/harness/check/streamcheck"
	"github.com/osmiadb/osmia/test/harness/check/tablecheck"
	"github.com/osmiadb/osmia/test/harness/check/txmodel"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func TestStreamViewAdaptersAndHeldScopes(t *testing.T) {
	sc := streamcheck.NewChecker()
	var id [16]byte
	id[0] = 0xaa
	sid := logentry.StreamID(7)
	shard := ids.ShardID("shard-1")
	ev := logentry.StreamEvent{
		EventID:      id,
		Seq:          42,
		EmittedAt:    100,
		VisibleAt:    200,
		HasTenant:    true,
		TenantTypeID: ids.TenantTypeID(sqlmodel.TenantType),
		Tenant:       "t1",
		HasTick:      true,
		Trigger:      logentry.TickCron,
	}
	var id2 [16]byte
	id2[0] = 0xbb
	evNoTick := logentry.StreamEvent{EventID: id2, Seq: 43}
	b1, err := logentry.EncodeStreamEvent(ev)
	if err != nil {
		t.Fatal(err)
	}
	b2, err := logentry.EncodeStreamEvent(evNoTick)
	if err != nil {
		t.Fatal(err)
	}
	t1Keyspace := keyspace.ForTenant(ids.TenantTypeID(sqlmodel.TenantType), "t1")
	schedKey, err := streamkey.StreamSchedByIDKey(ids.ObjectID(sid), t1Keyspace, id)
	if err != nil {
		t.Fatal(err)
	}
	schedVal := streamkey.EncodeStreamScheduled(streamkey.StreamScheduled{StreamEventRef: streamkey.StreamEventRef{Pos: 0}, Seq: 42, VisibleAt: ids.EpochMicros(200)})
	bySeq1, err := streamkey.StreamBySeqKey(ids.ObjectID(sid), t1Keyspace, 42)
	if err != nil {
		t.Fatal(err)
	}
	bySeqVal1 := streamkey.EncodeStreamBySeqValue(streamkey.StreamBySeqValue{StreamEventRef: streamkey.StreamEventRef{Pos: 0, Size: 64}, EmittedAt: ids.EpochMicros(100), VisibleAt: ids.EpochMicros(200)})
	bySeq2, err := streamkey.StreamBySeqKey(ids.ObjectID(sid), keyspace.NoTenant(), 43)
	if err != nil {
		t.Fatal(err)
	}
	bySeqVal2 := streamkey.EncodeStreamBySeqValue(streamkey.StreamBySeqValue{StreamEventRef: streamkey.StreamEventRef{Pos: 1, Size: 64}, EmittedAt: ids.EpochMicros(200), VisibleAt: ids.EpochMicros(200)})
	h := &checkcore.HistoryIndex{
		ShardOf:    map[logentry.LSN]ids.ShardID{10: shard, 11: shard, 12: shard},
		LeaderTime: map[logentry.LSN]time.Time{10: time.UnixMicro(100), 11: time.UnixMicro(150), 12: time.UnixMicro(200)},
	}
	var f checkcore.Findings
	env := streamcheck.Env{History: h, Idem: &checkcore.IdempotencyIndex{}, Findings: &f}
	if err := sc.Apply(env, 10, -1, streamcheck.ApplyChanges{
		StreamNames: map[string]catalog.ObjectID{"s1": catalog.ObjectID(sid)},
		Streams:     map[catalog.ObjectID]*catalog.Stream{catalog.ObjectID(sid): {ID: catalog.ObjectID(sid)}},
		Events: []logentry.Mutation{
			logentry.StreamAppend{Stream: sid, Position: 0, Events: [][]byte{b1}},
			logentry.TablePut{Key: schedKey, Value: schedVal},
			logentry.TablePut{Key: bySeq1, Value: bySeqVal1},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := sc.Apply(env, 11, -1, streamcheck.ApplyChanges{
		Events: []logentry.Mutation{
			logentry.TableDelete{Key: bySeq1},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := sc.Apply(env, 12, -1, streamcheck.ApplyChanges{
		Events: []logentry.Mutation{
			logentry.StreamAppend{Stream: sid, Position: 1, Events: [][]byte{b2}},
			logentry.TablePut{Key: bySeq2, Value: bySeqVal2},
		},
	}); err != nil {
		t.Fatal(err)
	}

	var v checkcore.StreamView = &sc
	got, ok := v.EventByID(id)
	if !ok {
		t.Fatal("EventByID missed present event")
	}
	if got.Stream != sid || got.LSN != 10 || got.Seq != 42 {
		t.Fatalf("EventByID = %+v, want stream=%d lsn=10 seq=42", got, sid)
	}
	if tn, hasTn := got.Tenant.Get(); !hasTn || tn != "t1" {
		t.Fatalf("EventByID Tenant = %v, want Some(t1)", got.Tenant)
	}
	if held, hasHeld := got.HeldAt.Get(); !hasHeld || held != 10 {
		t.Fatalf("EventByID HeldAt = %v, want Some(10)", got.HeldAt)
	}
	if rem, hasRem := got.RemovedAt.Get(); !hasRem || rem != 11 {
		t.Fatalf("EventByID RemovedAt = %v, want Some(11)", got.RemovedAt)
	}
	if sched, hasSched := got.SchedAt.Get(); !hasSched || sched != 10 {
		t.Fatalf("EventByID SchedAt = %v, want Some(10)", got.SchedAt)
	}
	if !checkcore.IsCronTick(got.Tick) {
		t.Fatalf("EventByID Tick = %v, want Some(TickCron)", got.Tick)
	}
	got2, ok := v.EventByID(id2)
	if !ok || got2.Tick.IsSome() || got2.Tenant.IsSome() || checkcore.IsCronTick(got2.Tick) {
		t.Fatalf("EventByID(id2) = %+v, want no tick and no tenant", got2)
	}
	if len(slices.Collect(v.Events())) != 2 {
		t.Fatalf("Events len = %d, want 2", len(slices.Collect(v.Events())))
	}
	if app := slices.Collect(v.AppendedAt(10)); len(app) != 1 || app[0].ID != id {
		t.Fatalf("AppendedAt(10) = %+v, want single event %x", app, id)
	}
	if sch := slices.Collect(v.ScheduledOn(shard)); len(sch) != 1 || sch[0].ID != id {
		t.Fatalf("ScheduledOn = %+v, want single event %x", sch, id)
	}
	if n, ok := v.HeldBytes(sid, shard, checkcore.AllHeld{}); !ok || n != 128 {
		t.Fatalf("HeldBytes(AllHeld) = %d, %t; want 128, true", n, ok)
	}
	if n, ok := v.HeldBytes(sid, shard, checkcore.NoTenantHeld{}); !ok || n != 64 {
		t.Fatalf("HeldBytes(NoTenantHeld) = %d, %t; want 64, true", n, ok)
	}
	if n, ok := v.HeldBytes(sid, shard, checkcore.TenantHeld{Tenant: "t1"}); !ok || n != 64 {
		t.Fatalf("HeldBytes(TenantHeld(t1)) = %d, %t; want 64, true", n, ok)
	}
	if _, ok := v.HeldBytes(sid, shard, checkcore.TenantHeld{Tenant: "t2"}); ok {
		t.Fatal("HeldBytes(TenantHeld(t2)) returned ok=true for missing tenant")
	}
	if _, ok := v.HeldBytes(sid, shard, nil); ok {
		t.Fatal("HeldBytes(nil) returned ok=true")
	}
}

func TestFenceViewAdapters(t *testing.T) {
	fc := fencecheck.NewChecker(sqlmodel.DefaultTenantLayout())
	f1 := keyspace.TenantFence{FenceID: [16]byte{1}, TokenDigest: [32]byte{1}}
	f2 := keyspace.TenantFence{FenceID: [16]byte{2}, TokenDigest: [32]byte{2}}
	w1, err := keyspace.TenantFenceKey(sqlmodel.DefaultTenantLayout().Keyspace("t1"))
	if err != nil {
		t.Fatal(err)
	}
	b1 := keyspace.EncodeTenantFence(f1)
	b2 := keyspace.EncodeTenantFence(f2)
	var scratch checkcore.Findings
	h := &checkcore.HistoryIndex{}
	idem := &checkcore.IdempotencyIndex{}
	fc.Apply(h, idem, &scratch, 5, -1, []checkcore.FenceWrite{{Key: string(w1), Value: b1}}, nil)
	fc.Apply(h, idem, &scratch, 10, -1, []checkcore.FenceWrite{{Key: string(w1), Deleted: true}}, nil)
	fc.Apply(h, idem, &scratch, 15, -1, []checkcore.FenceWrite{{Key: string(w1), Value: b2}}, nil)
	fc.Begin([]checkcore.FenceWrite{{Key: string(w1), Value: b1}})

	var v checkcore.FenceView = &fc
	if _, ok := v.FenceAt("t1", 4); ok {
		t.Fatal("FenceAt(4) returned ok=true before first fence")
	}
	if got, ok := v.FenceAt("t1", 7); !ok || got.FenceID != f1.FenceID {
		t.Fatalf("FenceAt(7) = %+v, %t; want f1", got, ok)
	}
	if _, ok := v.FenceAt("t1", 12); ok {
		t.Fatal("FenceAt(12) returned ok=true while unfenced")
	}
	if got, ok := v.CurrentFence("t1"); !ok || got.FenceID != f2.FenceID {
		t.Fatalf("CurrentFence(t1) = %+v, %t; want f2", got, ok)
	}
	if !v.IsSetting("t1") || v.IsSetting("t2") || !v.HasAnySetting() {
		t.Fatal("IsSetting/HasAnySetting returned unexpected values")
	}
}

func TestConsumerAndModelViewAdapters(t *testing.T) {
	cid := ids.ObjectID(11)
	qid := catalog.ObjectID(22)
	var eid [16]byte
	eid[0] = 0x55
	var ackID [16]byte
	ackID[0] = 0x66

	cc := consumercheck.NewChecker()
	sc := streamcheck.NewChecker()
	fc := fencecheck.NewChecker(sqlmodel.DefaultTenantLayout())
	sch := schedulecheck.NewChecker()
	var f checkcore.Findings
	dlqKey, err := consumerkey.ConsumerDLQKey(cid, keyspace.NoTenant(), ids.EpochMicros(40), eid)
	if err != nil {
		t.Fatal(err)
	}
	dlqVal := consumerkey.EncodeConsumerDeadLetter(consumerkey.ConsumerDeadLetter{Reason: consumerkey.DeadLetterTerm})
	ackEv := consumerkey.ConsumerEvent{StreamEventRef: streamkey.StreamEventRef{Size: 64}, Seq: 1, VisibleAt: ids.EpochMicros(38)}
	pendKey, err := consumerkey.ConsumerPendingKey(cid, keyspace.NoTenant(), consumerkey.BandInStream, consumerkey.VisibleQueuePos(ackEv), ackID)
	if err != nil {
		t.Fatal(err)
	}
	pendVal := consumerkey.EncodeConsumerPending(consumerkey.ConsumerPending{Event: ackEv})
	infKey, err := consumerkey.ConsumerInflightKey(cid, keyspace.NoTenant(), ackID)
	if err != nil {
		t.Fatal(err)
	}
	infVal := consumerkey.EncodeConsumerInflight(consumerkey.ConsumerInflight{Event: ackEv, State: consumerkey.StateDelivering, DeliverCount: 1, Token: 9, DueAt: ids.EpochMicros(1000)})
	receipt, err := streamkey.EncodeReceipt(streamkey.Receipt{Kind: streamkey.ReceiptDelivery, ObjectID: cid, EventID: ackID, Token: streamkey.NewReceiptToken(9), Tenant: keyspace.NoTenant()})
	if err != nil {
		t.Fatal(err)
	}
	h := &checkcore.HistoryIndex{
		ShardOf:    map[logentry.LSN]ids.ShardID{38: shardmap.GlobalID, 39: shardmap.GlobalID, 40: shardmap.GlobalID},
		LeaderTime: map[logentry.LSN]time.Time{38: time.UnixMicro(38), 39: time.UnixMicro(39), 40: time.UnixMicro(40)},
	}
	cenv := consumercheck.Env{
		History:  h,
		Idem:     &checkcore.IdempotencyIndex{},
		Streams:  &sc,
		Fences:   &fc,
		Findings: &f,
		Consumes: []history.ConsumeRecord{
			{Kind: history.ConsumeDelivery, Consumer: "c1", OneTenant: "t1"},
			{Kind: history.ConsumeSettle, Consumer: "c1", Settle: &history.SettleRecord{Outcome: history.OK, Actions: []history.Settlement{{Action: history.SettleAck, Receipt: receipt}}, Reasons: []string{""}}},
		},
	}
	cc.ReadSettlements(h, cenv.Consumes)
	if err := cc.Apply(cenv, 38, -1, consumercheck.ApplyChanges{
		ConsumerNames: map[string]catalog.ObjectID{"c1": catalog.ObjectID(cid)},
		Consumers:     map[catalog.ObjectID]*catalog.Consumer{catalog.ObjectID(cid): {ID: catalog.ObjectID(cid), StreamName: "s1"}},
		StreamNames:   map[string]catalog.ObjectID{"q1": qid},
		Queues:        map[catalog.ObjectID]*catalog.Queue{qid: {ID: qid, MaxSize: opt.Some[uint64](512)}},
		CState:        []logentry.Mutation{logentry.TablePut{Key: pendKey, Value: pendVal}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := cc.Apply(cenv, 39, -1, consumercheck.ApplyChanges{
		CState: []logentry.Mutation{logentry.TableDelete{Key: pendKey}, logentry.TablePut{Key: infKey, Value: infVal}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := cc.Apply(cenv, 40, -1, consumercheck.ApplyChanges{
		CState: []logentry.Mutation{logentry.TableDelete{Key: infKey}, logentry.TablePut{Key: dlqKey, Value: dlqVal}},
	}); err != nil {
		t.Fatal(err)
	}

	var cv checkcore.ConsumerView = &cc
	if name, ok := cv.ConsumerName(cid); !ok || name != "c1" {
		t.Fatalf("ConsumerName = %q, %t; want c1, true", name, ok)
	}
	cd, ok := cv.ConsumerDef(cid)
	if !ok || cd.StreamName != "s1" {
		t.Fatalf("ConsumerDef = %+v, %t; want StreamName=s1", cd, ok)
	}
	cd.StreamName = "mutated"
	cd2, ok := cv.ConsumerDef(cid)
	if !ok || cd2.StreamName != "s1" {
		t.Fatal("mutating ConsumerDef return value mutated consumercheck.Checker state")
	}
	qd, ok := cv.QueueDef(qid)
	if !ok || qd.MaxSize != opt.Some[uint64](512) {
		t.Fatalf("QueueDef = %+v, %t; want MaxSize=512", qd, ok)
	}
	qd.MaxSize = opt.None[uint64]()
	qd2, ok := cv.QueueDef(qid)
	if !ok || qd2.MaxSize != opt.Some[uint64](512) {
		t.Fatal("mutating QueueDef return value mutated consumercheck.Checker state")
	}
	if !cv.HasOneTenant("c1") || cv.HasOneTenant("c2") {
		t.Fatal("HasOneTenant returned unexpected value")
	}
	if lsn, ok := cv.AckedAt(cid, ackID); !ok || lsn != 40 {
		t.Fatalf("AckedAt = %d, %t; want 40, true", lsn, ok)
	}
	if lsn, ok := cv.DeadAt(cid, eid); !ok || lsn != 40 {
		t.Fatalf("DeadAt = %d, %t; want 40, true", lsn, ok)
	}

	m := txmodel.NewModel(sqlmodel.DefaultTenantLayout())
	origTbl := &catalog.Table{ID: 100, Shared: true}
	applyTableFixture(t, m, 1, "empty_shared", origTbl)
	m.PutRow(200, "k", storedRow{Key: "k", Values: nil, RowID: 9})
	mv := m.View(tablecheck.MatchPageResult)
	if got := slices.Collect(mv.NamedTableIDs()); !slices.Equal(got, []catalog.ObjectID{100}) {
		t.Fatalf("NamedTableIDs = %v, want [100]", got)
	}
	if got := slices.Collect(mv.TableIDs()); !slices.Equal(got, []catalog.ObjectID{200}) {
		t.Fatalf("TableIDs = %v, want [200]", got)
	}
	if _, ok := mv.Version("missing", 10); ok {
		t.Fatal("Version(missing) returned ok=true")
	}
	var rowCount int
	for rawKey, rid := range mv.Rows(200) {
		rowCount++
		if rawKey != "k" || rid != 9 {
			t.Fatalf("Rows(200) = (%q, %d), want (k, 9)", rawKey, rid)
		}
	}
	if rowCount != 1 {
		t.Fatalf("Rows(200) yielded %d rows, want 1", rowCount)
	}
	tbl, ok := mv.TableByID(100)
	if !ok || !tbl.Shared {
		t.Fatalf("TableByID(100) = %+v, %t; want Shared=true", tbl, ok)
	}
	tbl.Shared = false
	if cur, ok := m.TableDef(100); !ok || !cur.Shared {
		t.Fatal("mutating TableByID return value mutated txModel state")
	}

	senv := streamcheck.Env{History: h, Idem: &checkcore.IdempotencyIndex{}, Findings: &f}
	if err := sc.Apply(senv, 40, -1, streamcheck.ApplyChanges{
		StreamNames: map[string]catalog.ObjectID{"s1": 300},
		Streams:     map[catalog.ObjectID]*catalog.Stream{300: {ID: 300}},
	}); err != nil {
		t.Fatal(err)
	}
	schenv := schedulecheck.Env{History: &checkcore.HistoryIndex{ShardOf: map[logentry.LSN]ids.ShardID{41: shardmap.MetaID}}, Idem: &checkcore.IdempotencyIndex{}, Findings: &f}
	if err := sch.Apply(schenv, 41, -1, schedulecheck.ApplyChanges{
		ScheduleNames: map[string]catalog.ObjectID{"sch1": 400},
		Schedules:     map[catalog.ObjectID]*catalog.Schedule{400: {ID: 400, Cron: "* * * * *"}},
	}); err != nil {
		t.Fatal(err)
	}
	c := &TxChecker{
		model:     m,
		streams:   sc,
		consumers: cc,
		schedules: sch,
	}
	var ev checkcore.EventSchemaView = eventSchemaView{c: c}
	st, ok := ev.StreamTable("s1")
	if !ok || st.ID != 300 {
		t.Fatalf("StreamTable = %+v, %t; want ID=300", st, ok)
	}
	sd, ok := ev.ScheduleDef(400)
	if !ok || sd.Cron != "* * * * *" {
		t.Fatalf("ScheduleDef = %+v, %t; want Cron=* * * * *", sd, ok)
	}
	sd.Cron = "mutated"
	sd2, ok := ev.ScheduleDef(400)
	if !ok || sd2.Cron != "* * * * *" {
		t.Fatal("mutating ScheduleDef return value mutated schedulecheck.Checker state")
	}
	if _, ok := ev.QueueDef(999); ok {
		t.Fatal("QueueDef(999) returned ok=true")
	}
	if _, ok := ev.ConsumerDef(999); ok {
		t.Fatal("ConsumerDef(999) returned ok=true")
	}
}

func TestCheckRunTransactionsCanSnapshotExpireHooks(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	makeClock := func(advance time.Duration) ([]workload.LifeClock, []workload.EventTiming) {
		lives := []workload.LifeClock{{
			Life:        0,
			WallStart:   t0,
			WallEnd:     t0.Add(time.Second),
			MonoElapsed: time.Second,
			Moves: []workload.ClockMove{{
				Kind:         workload.ClockAdvance{By: advance},
				BeforeEvents: 1,
				AfterEvents:  opt.Some(1),
				BeforeMono:   10 * time.Millisecond,
				AfterMono:    10 * time.Millisecond,
			}},
		}}
		events := []workload.EventTiming{
			{Life: 0, Mono: 0, Wall: t0},
			{Life: 0, Mono: 10 * time.Millisecond, Wall: t0},
			{Life: 0, Mono: 20 * time.Millisecond, Wall: t0},
			{Life: 0, Mono: 30 * time.Millisecond, Wall: t0},
			{Life: 0, Mono: 40 * time.Millisecond, Wall: t0},
			{Life: 0, Mono: 50 * time.Millisecond, Wall: t0},
		}
		return lives, events
	}
	hasViolation := func(vs []history.Violation, inv, substr string) bool {
		return slices.ContainsFunc(vs, func(v history.Violation) bool {
			return v.Invariant == inv && strings.Contains(v.Message, substr)
		})
	}

	t.Run("consumercheck hook", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			advance time.Duration
			wantErr bool
		}{
			{"short life reports EV-9", 4 * time.Minute, true},
			{"5m advance accepts SNAPSHOT_EXPIRED", 5 * time.Minute, false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				lives, events := makeClock(tc.advance)
				consumes := []history.ConsumeRecord{{
					Life:  0,
					At:    2,
					Kind:  history.ConsumeProbe,
					Probe: workload.StepProbeRecord(workload.ProbeQueueReclaimAck, 1, history.EndRequestEvent{Outcome: history.Fail, Reason: opt.Some(reasons.SnapshotExpired.Reason())}),
				}}
				c, err := CheckRunTransactions(nil, nil, nil, nil, consumes, nil, sqlmodel.DefaultTenantLayout(), opt.None[int](), nil, nil, lives, events)
				if err != nil {
					t.Fatal(err)
				}
				vs := c.Violations()
				if tc.wantErr {
					if !hasViolation(vs, "EV-9", "SNAPSHOT_EXPIRED") {
						t.Fatalf("violations = %v, want EV-9 containing SNAPSHOT_EXPIRED", vs)
					}
					return
				}
				if len(vs) != 0 {
					t.Fatalf("violations = %v, want none", vs)
				}
			})
		}
	})

	t.Run("probecheck hook", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			advance time.Duration
			wantErr bool
		}{
			{"short life reports TX-3", 4 * time.Minute, true},
			{"5m advance accepts TX_CONFLICT", 5 * time.Minute, false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				lives, events := makeClock(tc.advance)
				ops := []history.Op{
					{
						ID:       0,
						Worker:   0,
						Invoked:  0,
						Ended:    5,
						Outcome:  history.Fail,
						Reason:   reasons.TxConflict.Reason(),
						Request:  &history.Request{Life: 0, Tenant: opt.Some("ta"), Body: history.TransactionRequest{Forced: opt.Some(workload.ForcedOptionalOmitted)}},
						Response: &history.Response{Results: []history.StepResult{{Rows: [][]history.Value{{history.StringValue("v")}}}}},
					},
					{
						ID:       1,
						Worker:   0,
						Invoked:  1,
						Ended:    2,
						Outcome:  history.OK,
						Request:  &history.Request{Life: 0, Body: history.ExecuteTxRequest{}},
						Response: &history.Response{Results: []history.StepResult{{MatchedCount: 1}}},
					},
				}
				c, err := CheckRunTransactions(ops, nil, nil, nil, nil, nil, sqlmodel.DefaultTenantLayout(), opt.None[int](), nil, nil, lives, events)
				if err != nil {
					t.Fatal(err)
				}
				vs := c.Violations()
				if tc.wantErr {
					if !hasViolation(vs, "TX-3", "TX_CONFLICT") {
						t.Fatalf("violations = %v, want TX-3 containing TX_CONFLICT", vs)
					}
					return
				}
				if len(vs) != 0 {
					t.Fatalf("violations = %v, want none", vs)
				}
			})
		}
	})
}

func TestCheckRunTransactionsEventStraddleHooks(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	var events []workload.EventTiming
	for k := range 12 {
		events = append(events, workload.EventTiming{Life: 0, Mono: time.Duration(k) * 10 * time.Millisecond, Wall: t0})
	}
	// The clock jumps between the events 1 and 2.
	lives := func(advance time.Duration) []workload.LifeClock {
		return []workload.LifeClock{{
			Life:        0,
			WallStart:   t0,
			WallEnd:     t0.Add(time.Second),
			MonoElapsed: time.Second,
			Moves:       []workload.ClockMove{{Kind: workload.ClockAdvance{By: advance}, BeforeEvents: 2, AfterEvents: opt.Some(2), BeforeMono: 10 * time.Millisecond, AfterMono: 10 * time.Millisecond}},
		}}
	}
	// ops returns a Transaction across a change of a Stream that was sent at
	// the event sent and failed with reason, after a request of the plan
	// that ends with planned.
	ops := func(sent int, reason string, planned history.Outcome) []history.Op {
		return []history.Op{
			{ID: 0, Request: &history.Request{Planned: true, Body: history.ExecuteTxRequest{}}, Outcome: planned, Invoked: 0, Ended: 1},
			{ID: 1, Request: &history.Request{Body: history.TransactionRequest{Straddle: opt.Some(workload.StraddleWriteDropped)}}, Outcome: history.Fail, Reason: reason, Invoked: sent, Ended: 9},
			{ID: 2, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "ALTER STREAM alt_ev_s DROP COLUMN d0"}}}}, Outcome: history.OK, Invoked: sent + 1, Ended: sent + 2},
		}
	}
	window := []history.DiskSpaceWindow{{Life: 0, SetMark: opt.Some(history.DiskSpaceMark{At: 4})}}
	expired, full := reasons.SnapshotExpired.Reason(), reasons.DiskFull.Reason()
	conflict := reasons.TxConflict.Reason()
	for _, tc := range []struct {
		name    string
		ops     []history.Op
		windows []history.DiskSpaceWindow
		advance time.Duration
		wantErr bool
	}{
		{"short life", ops(1, expired, history.OK), nil, 4 * time.Minute, true},
		{"5m advance", ops(1, expired, history.OK), nil, 5 * time.Minute, false},
		{"full disk", ops(3, full, history.OK), window, 0, false},
		{"no full disk", ops(3, full, history.OK), nil, 0, true},
		{"broken plan", ops(3, conflict, history.Unknown), nil, 0, false},
		{"whole plan", ops(3, conflict, history.OK), nil, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, err := CheckRunTransactions(tc.ops, nil, nil, nil, nil, tc.windows, sqlmodel.DefaultTenantLayout(), opt.None[int](), nil, nil, lives(tc.advance), events)
			if err != nil {
				t.Fatal(err)
			}
			got := slices.ContainsFunc(c.Violations(), func(v history.Violation) bool {
				return v.Invariant == "OP-1" && strings.Contains(v.Message, "of an object of the changes")
			})
			if got != tc.wantErr {
				t.Fatalf("violations = %v, want the OP-1 of the Transaction: %t", c.Violations(), tc.wantErr)
			}
		})
	}
}
