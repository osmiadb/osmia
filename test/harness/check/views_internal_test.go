package check

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
)

func TestStreamViewAdaptersAndHeldScopes(t *testing.T) {
	var nilView checkcore.StreamView = (*streamChecker)(nil)
	var id [16]byte
	id[0] = 0xaa
	if _, ok := nilView.EventByID(id); ok {
		t.Fatal("nil streamChecker EventByID returned ok=true")
	}
	if ids := nilView.EventIDs(); ids != nil {
		t.Fatalf("nil streamChecker EventIDs = %v, want nil", ids)
	}
	if evs := nilView.AppendedAt(1); evs != nil {
		t.Fatalf("nil streamChecker AppendedAt = %v, want nil", evs)
	}
	if evs := nilView.ScheduledOn("s1"); evs != nil {
		t.Fatalf("nil streamChecker ScheduledOn = %v, want nil", evs)
	}
	if _, ok := nilView.HeldBytes(1, "s1", checkcore.AllHeld{}); ok {
		t.Fatal("nil streamChecker HeldBytes returned ok=true")
	}

	sc := newStreamChecker()
	sid := logentry.StreamID(7)
	shard := ids.ShardID("shard-1")
	ev := &committedEvent{
		stream:    sid,
		shard:     shard,
		lsn:       10,
		heldAt:    10,
		removedAt: 15,
		schedAt:   11,
		event: logentry.StreamEvent{
			EventID:   id,
			Seq:       42,
			EmittedAt: 100,
			VisibleAt: 200,
			HasTenant: true,
			Tenant:    "t1",
			HasTick:   true,
			Trigger:   logentry.TickCron,
		},
	}
	var id2 [16]byte
	id2[0] = 0xbb
	evNoTick := &committedEvent{
		stream: sid,
		shard:  shard,
		lsn:    12,
		event:  logentry.StreamEvent{EventID: id2, Seq: 43},
	}
	sc.byID[id] = ev
	sc.byID[id2] = evNoTick
	sc.appended[10] = []*committedEvent{ev}
	sc.sched[shard] = map[string]*committedEvent{string(id[:]): ev}
	sc.bytes[heldScope{shard: shard, stream: sid}] = 1000
	sc.bytes[heldScope{shard: shard, stream: sid, tenant: true}] = 250
	sc.bytes[heldScope{shard: shard, stream: sid, tenant: true, hasTenant: true, id: "t1"}] = 750

	var v checkcore.StreamView = sc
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
	if rem, hasRem := got.RemovedAt.Get(); !hasRem || rem != 15 {
		t.Fatalf("EventByID RemovedAt = %v, want Some(15)", got.RemovedAt)
	}
	if held, hasHeld := got.HeldAt.Get(); !hasHeld || held != 10 {
		t.Fatalf("EventByID HeldAt = %v, want Some(10)", got.HeldAt)
	}
	if sched, hasSched := got.SchedAt.Get(); !hasSched || sched != 11 {
		t.Fatalf("EventByID SchedAt = %v, want Some(11)", got.SchedAt)
	}
	if !checkcore.IsCronTick(got.Tick) {
		t.Fatalf("EventByID Tick = %v, want Some(TickCron)", got.Tick)
	}
	got2, ok := v.EventByID(id2)
	if !ok || got2.Tick.IsSome() || got2.Tenant.IsSome() || checkcore.IsCronTick(got2.Tick) {
		t.Fatalf("EventByID(id2) = %+v, want no tick and no tenant", got2)
	}
	if len(v.EventIDs()) != 2 {
		t.Fatalf("EventIDs len = %d, want 2", len(v.EventIDs()))
	}
	if app := v.AppendedAt(10); len(app) != 1 || app[0].ID != id {
		t.Fatalf("AppendedAt(10) = %+v, want single event %x", app, id)
	}
	if sch := v.ScheduledOn(shard); len(sch) != 1 || sch[0].ID != id {
		t.Fatalf("ScheduledOn = %+v, want single event %x", sch, id)
	}

	if n, ok := v.HeldBytes(sid, shard, checkcore.AllHeld{}); !ok || n != 1000 {
		t.Fatalf("HeldBytes(AllHeld) = %d, %t; want 1000, true", n, ok)
	}
	if n, ok := v.HeldBytes(sid, shard, checkcore.NoTenantHeld{}); !ok || n != 250 {
		t.Fatalf("HeldBytes(NoTenantHeld) = %d, %t; want 250, true", n, ok)
	}
	if n, ok := v.HeldBytes(sid, shard, checkcore.TenantHeld{Tenant: "t1"}); !ok || n != 750 {
		t.Fatalf("HeldBytes(TenantHeld(t1)) = %d, %t; want 750, true", n, ok)
	}
	if _, ok := v.HeldBytes(sid, shard, checkcore.TenantHeld{Tenant: "t2"}); ok {
		t.Fatal("HeldBytes(TenantHeld(t2)) returned ok=true for missing tenant")
	}
	if _, ok := v.HeldBytes(sid, shard, nil); ok {
		t.Fatal("HeldBytes(nil) returned ok=true")
	}
}

func TestFenceViewAdapters(t *testing.T) {
	var nilView checkcore.FenceView = (*fenceChecker)(nil)
	if _, ok := nilView.FenceAt("t1", 5); ok {
		t.Fatal("nil fenceChecker FenceAt returned ok=true")
	}
	if _, ok := nilView.CurrentFence("t1"); ok {
		t.Fatal("nil fenceChecker CurrentFence returned ok=true")
	}
	if nilView.IsSetting("t1") || nilView.HasAnySetting() {
		t.Fatal("nil fenceChecker reported setting=true")
	}

	fc := newFenceChecker()
	f1 := keyspace.TenantFence{FenceID: [16]byte{1}}
	f2 := keyspace.TenantFence{FenceID: [16]byte{2}}
	fc.log["t1"] = []fenceAt{{lsn: 5, fence: &f1}, {lsn: 10, fence: nil}, {lsn: 15, fence: &f2}}
	fc.setting["t1"] = true

	var v checkcore.FenceView = fc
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
	var nilView checkcore.ConsumerView = (*consumerChecker)(nil)
	cid := ids.ObjectID(11)
	qid := catalog.ObjectID(22)
	var eid [16]byte
	eid[0] = 0x55
	if _, ok := nilView.ConsumerName(cid); ok {
		t.Fatal("nil consumerChecker ConsumerName returned ok=true")
	}
	if _, ok := nilView.ConsumerDef(cid); ok {
		t.Fatal("nil consumerChecker ConsumerDef returned ok=true")
	}
	if _, ok := nilView.QueueDef(qid); ok {
		t.Fatal("nil consumerChecker QueueDef returned ok=true")
	}
	if nilView.HasOneTenant("c1") {
		t.Fatal("nil consumerChecker HasOneTenant returned true")
	}
	if _, ok := nilView.AckedAt(cid, eid); ok {
		t.Fatal("nil consumerChecker AckedAt returned ok=true")
	}
	if _, ok := nilView.DeadAt(cid, eid); ok {
		t.Fatal("nil consumerChecker DeadAt returned ok=true")
	}

	cc := newConsumerChecker()
	cc.names[cid] = "c1"
	cc.defs[cid] = &catalog.Consumer{ID: catalog.ObjectID(cid), StreamName: "s1"}
	cc.queues[ids.ObjectID(qid)] = &catalog.Queue{ID: qid, MaxSizeBytes: 512}
	cc.oneTenant["c1"] = true
	cc.acked[cevent{consumer: cid, id: eid}] = 30
	cc.dead[cevent{consumer: cid, id: eid}] = 40

	var cv checkcore.ConsumerView = cc
	if name, ok := cv.ConsumerName(cid); !ok || name != "c1" {
		t.Fatalf("ConsumerName = %q, %t; want c1, true", name, ok)
	}
	cd, ok := cv.ConsumerDef(cid)
	if !ok || cd.StreamName != "s1" {
		t.Fatalf("ConsumerDef = %+v, %t; want StreamName=s1", cd, ok)
	}
	cd.StreamName = "mutated"
	if cc.defs[cid].StreamName != "s1" {
		t.Fatal("mutating ConsumerDef return value mutated consumerChecker state")
	}
	qd, ok := cv.QueueDef(qid)
	if !ok || qd.MaxSizeBytes != 512 {
		t.Fatalf("QueueDef = %+v, %t; want MaxSizeBytes=512", qd, ok)
	}
	qd.MaxSizeBytes = 0
	if cc.queues[ids.ObjectID(qid)].MaxSizeBytes != 512 {
		t.Fatal("mutating QueueDef return value mutated consumerChecker state")
	}
	if !cv.HasOneTenant("c1") || cv.HasOneTenant("c2") {
		t.Fatal("HasOneTenant returned unexpected value")
	}
	if lsn, ok := cv.AckedAt(cid, eid); !ok || lsn != 30 {
		t.Fatalf("AckedAt = %d, %t; want 30, true", lsn, ok)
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

	c := &TxChecker{
		model:     m,
		streams:   newStreamChecker(),
		consumers: cc,
		schedules: newScheduleChecker(),
	}
	c.streams.tables["s1"] = &catalog.Table{ID: 300, Shared: true}
	c.schedules.defs[400] = &catalog.Schedule{ID: 400, Cron: "* * * * *"}
	var ev checkcore.EventSchemaView = eventSchemaView{c: c}
	st, ok := ev.StreamTable("s1")
	if !ok || !st.Shared {
		t.Fatalf("StreamTable = %+v, %t; want Shared=true", st, ok)
	}
	st.Shared = false
	if !c.streams.tables["s1"].Shared {
		t.Fatal("mutating StreamTable return value mutated streamChecker state")
	}
	sd, ok := ev.ScheduleDef(400)
	if !ok || sd.Cron != "* * * * *" {
		t.Fatalf("ScheduleDef = %+v, %t; want Cron=* * * * *", sd, ok)
	}
	sd.Cron = "mutated"
	if c.schedules.defs[400].Cron != "* * * * *" {
		t.Fatal("mutating ScheduleDef return value mutated scheduleChecker state")
	}
	if _, ok := ev.QueueDef(999); ok {
		t.Fatal("QueueDef(999) returned ok=true")
	}
	if _, ok := ev.ConsumerDef(999); ok {
		t.Fatal("ConsumerDef(999) returned ok=true")
	}
}
