package check

import (
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/consumercheck"
	"github.com/osmiadb/osmia/test/harness/check/fencecheck"
	"github.com/osmiadb/osmia/test/harness/check/schedulecheck"
	"github.com/osmiadb/osmia/test/harness/check/streamcheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func TestStreamViewAdaptersAndHeldScopes(t *testing.T) {
	var nilView checkcore.StreamView = (*streamcheck.Checker)(nil)
	var id [16]byte
	id[0] = 0xaa
	if _, ok := nilView.EventByID(id); ok {
		t.Fatal("nil streamcheck.Checker EventByID returned ok=true")
	}
	if evs := slices.Collect(nilView.Events()); len(evs) != 0 {
		t.Fatalf("nil streamcheck.Checker Events = %v, want empty", evs)
	}
	if evs := slices.Collect(nilView.AppendedAt(1)); len(evs) != 0 {
		t.Fatalf("nil streamcheck.Checker AppendedAt = %v, want empty", evs)
	}
	if evs := slices.Collect(nilView.ScheduledOn("s1")); len(evs) != 0 {
		t.Fatalf("nil streamcheck.Checker ScheduledOn = %v, want empty", evs)
	}
	if _, ok := nilView.HeldBytes(1, "s1", checkcore.AllHeld{}); ok {
		t.Fatal("nil streamcheck.Checker HeldBytes returned ok=true")
	}

	sc := streamcheck.NewChecker()
	sid := logentry.StreamID(7)
	shard := ids.ShardID("shard-1")
	ev := logentry.StreamEvent{
		EventID:      id,
		Seq:          42,
		EmittedAt:    100,
		VisibleAt:    200,
		HasTenant:    true,
		TenantTypeID: sqlmodel.TenantType,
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
	schedKey, err := streamkey.StreamSchedByIDKey(ids.ObjectID(sid), keyspace.ForTenant(ids.TenantTypeID(sqlmodel.TenantType), "t1"), id)
	if err != nil {
		t.Fatal(err)
	}
	schedVal := streamkey.EncodeStreamScheduled(streamkey.StreamScheduled{StreamEventRef: streamkey.StreamEventRef{Pos: 0}, Seq: 42, VisibleAt: ids.EpochMicros(200)})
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
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := sc.Apply(env, 12, -1, streamcheck.ApplyChanges{
		Events: []logentry.Mutation{
			logentry.StreamAppend{Stream: sid, Position: 1, Events: [][]byte{b2}},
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
	if n, ok := v.HeldBytes(sid, shard, checkcore.AllHeld{}); !ok || n != 64 {
		t.Fatalf("HeldBytes(AllHeld) = %d, %t; want 64, true", n, ok)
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
	var nilView checkcore.FenceView = (*fencecheck.Checker)(nil)
	if _, ok := nilView.FenceAt("t1", 5); ok {
		t.Fatal("nil fencecheck.Checker FenceAt returned ok=true")
	}
	if _, ok := nilView.CurrentFence("t1"); ok {
		t.Fatal("nil fencecheck.Checker CurrentFence returned ok=true")
	}
	if nilView.IsSetting("t1") || nilView.HasAnySetting() {
		t.Fatal("nil fencecheck.Checker reported setting=true")
	}

	fc := fencecheck.NewChecker()
	f1 := keyspace.TenantFence{FenceID: [16]byte{1}, TokenDigest: [32]byte{1}}
	f2 := keyspace.TenantFence{FenceID: [16]byte{2}, TokenDigest: [32]byte{2}}
	w1, err := keyspace.TenantFenceKey(sqlmodel.TenantKeyspace("t1"))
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
	var nilView checkcore.ConsumerView = (*consumercheck.Checker)(nil)
	cid := ids.ObjectID(11)
	qid := catalog.ObjectID(22)
	var eid [16]byte
	eid[0] = 0x55
	if _, ok := nilView.ConsumerName(cid); ok {
		t.Fatal("nil consumercheck.Checker ConsumerName returned ok=true")
	}
	if _, ok := nilView.ConsumerDef(cid); ok {
		t.Fatal("nil consumercheck.Checker ConsumerDef returned ok=true")
	}
	if _, ok := nilView.QueueDef(qid); ok {
		t.Fatal("nil consumercheck.Checker QueueDef returned ok=true")
	}
	if nilView.HasOneTenant("c1") {
		t.Fatal("nil consumercheck.Checker HasOneTenant returned true")
	}
	if _, ok := nilView.AckedAt(cid, eid); ok {
		t.Fatal("nil consumercheck.Checker AckedAt returned ok=true")
	}
	if _, ok := nilView.DeadAt(cid, eid); ok {
		t.Fatal("nil consumercheck.Checker DeadAt returned ok=true")
	}
	if nilView.UnsettledTick(qid, eid) || nilView.UnsettledTicks(qid) != 0 {
		t.Fatal("nil consumercheck.Checker reported unsettled ticks")
	}

	cc := consumercheck.NewChecker()
	sc := streamcheck.NewChecker()
	sch := schedulecheck.NewChecker()
	var f checkcore.Findings
	dlqKey, err := consumerkey.ConsumerDLQKey(cid, keyspace.NoTenant(), ids.EpochMicros(40), eid)
	if err != nil {
		t.Fatal(err)
	}
	dlqVal := consumerkey.EncodeConsumerDeadLetter(consumerkey.ConsumerDeadLetter{Reason: consumerkey.DeadLetterTerm})
	h := &checkcore.HistoryIndex{
		ShardOf:    map[logentry.LSN]ids.ShardID{40: shardmap.GlobalID},
		LeaderTime: map[logentry.LSN]time.Time{40: time.UnixMicro(40)},
	}
	cenv := consumercheck.Env{
		History:  h,
		Idem:     &checkcore.IdempotencyIndex{},
		Streams:  &sc,
		Findings: &f,
		Consumes: []history.ConsumeRecord{{Kind: history.ConsumeDelivery, Consumer: "c1", OneTenant: "t1"}},
	}
	cc.ReadSettlements(h, cenv.Consumes)
	if err := cc.Apply(cenv, 40, -1, consumercheck.ApplyChanges{
		ConsumerNames: map[string]catalog.ObjectID{"c1": catalog.ObjectID(cid)},
		Consumers:     map[catalog.ObjectID]*catalog.Consumer{catalog.ObjectID(cid): {ID: catalog.ObjectID(cid), StreamName: "s1"}},
		StreamNames:   map[string]catalog.ObjectID{"q1": qid},
		Queues:        map[catalog.ObjectID]*catalog.Queue{qid: {ID: qid, MaxSizeBytes: 512}},
		CState:        []logentry.Mutation{logentry.TablePut{Key: dlqKey, Value: dlqVal}},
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
	if !ok || qd.MaxSizeBytes != 512 {
		t.Fatalf("QueueDef = %+v, %t; want MaxSizeBytes=512", qd, ok)
	}
	qd.MaxSizeBytes = 0
	qd2, ok := cv.QueueDef(qid)
	if !ok || qd2.MaxSizeBytes != 512 {
		t.Fatal("mutating QueueDef return value mutated consumercheck.Checker state")
	}
	if !cv.HasOneTenant("c1") || cv.HasOneTenant("c2") {
		t.Fatal("HasOneTenant returned unexpected value")
	}
	if lsn, ok := cv.DeadAt(cid, eid); !ok || lsn != 40 {
		t.Fatalf("DeadAt = %d, %t; want 40, true", lsn, ok)
	}

	m := newTxModel()
	m.names["empty_shared"] = 100
	m.tables[100] = &catalog.Table{ID: 100, Shared: true}
	m.rows[200] = map[string]storedRow{"k": {key: "k", rowID: 9}}
	mv := txModelView{m: m}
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
	if !m.tables[100].Shared {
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
