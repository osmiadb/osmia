package queryprocessor

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/slotgate"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// control runs the statement sql with Control, and fails the test on an
// error.
func control(t *testing.T, l *Processor, sql string) ControlResult {
	t.Helper()
	res, err := l.Control(t.Context(), sql, nil, internalcap.MintLoopbackControl())
	if err != nil {
		t.Fatalf("Control %q: %v", sql, err)
	}
	return res
}

// timestampAt returns the TIMESTAMP of at.
func timestampAt(t *testing.T, at time.Time) types.Value {
	t.Helper()
	ts, ok := timeval.TimestampFromMicros(at.UnixMicro())
	if !ok {
		t.Fatalf("%v is outside the range of TIMESTAMP", at)
	}
	return types.TimestampValue(ts)
}

// pauseStateOf returns the state and the paused_at of the row of the
// Consumer or the Queue name in the view, which sql reads as the columns
// name, state, and paused_at.
func pauseStateOf(t *testing.T, l *Processor, sql, name string) (string, types.Value) {
	t.Helper()
	for _, r := range query(t, l, sql).Rows {
		if r[0].AsString() == name {
			return r[1].AsString(), r[2]
		}
	}
	t.Fatalf("%q has no row of %s", sql, name)
	return "", types.Value{}
}

// PAUSE and RESUME of a Consumer and of a Queue change the state that the
// system views show. The first PAUSE stamps the commit time, a PAUSE of a
// paused object and a RESUME of an active one change nothing, and a later
// ALTER keeps the state and the time.
func TestPauseAndResumeChangeTheStateOnce(t *testing.T) {
	e := newEnv(t, true)
	c := &fixedClock{t0}
	l := e.start(t, c)
	batch(t, l, step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"))
	batch(t, l,
		step("CREATE STREAM events (n INT64)"),
		step("CREATE CONSUMER w ON events"),
		step("CREATE QUEUE jobs (tn tk_string, n INT64) TENANT KEY (tn)"),
		step("CREATE SCHEDULE tick SET cron = '0 * * * *'"),
	)
	for i, o := range []struct{ kind, name, view, alter string }{
		{"CONSUMER", "w", "SELECT consumer_name, state, paused_at FROM system.consumer_stats", "ALTER CONSUMER w SET max_deliver = 7"},
		{"QUEUE", "jobs", "SELECT queue_name, state, paused_at FROM system.queue_stats", "ALTER QUEUE jobs SET max_deliver = 7"},
		{"SCHEDULE", "tick", "SELECT schedule_name, state, paused_at FROM system.schedule_stats", "ALTER SCHEDULE tick SET max_deliver = 7"},
	} {
		// The leader time does not go back, so each object starts later.
		base := t0.Add(time.Duration(i) * 3 * time.Hour)
		c.now = base
		pause, resume := "PAUSE "+o.kind+" "+o.name, "RESUME "+o.kind+" "+o.name
		if res := control(t, l, pause); res != (ControlResult{Changed: true}) {
			t.Errorf("%s = %+v, want a change", pause, res)
		}
		at := timestampAt(t, lastEntry(t, e).EntryDate().Time())
		if state, pausedAt := pauseStateOf(t, l, o.view, o.name); state != "PAUSED" || !types.Equal(pausedAt, at) {
			t.Errorf("after %s the state is %s at %v, want PAUSED at %v", pause, state, pausedAt, at)
		}
		c.now = base.Add(time.Hour)
		if res := control(t, l, pause); res != (ControlResult{}) {
			t.Errorf("a second %s = %+v, want no change", pause, res)
		}
		batch(t, l, step(o.alter))
		if state, pausedAt := pauseStateOf(t, l, o.view, o.name); state != "PAUSED" || !types.Equal(pausedAt, at) {
			t.Errorf("after a second %s and %s the state is %s at %v, want PAUSED at %v", pause, o.alter, state, pausedAt, at)
		}
		if res := control(t, l, resume); res != (ControlResult{Changed: true}) {
			t.Errorf("%s = %+v, want a change", resume, res)
		}
		if state, pausedAt := pauseStateOf(t, l, o.view, o.name); state != "ACTIVE" || !pausedAt.IsNull() {
			t.Errorf("after %s the state is %s at %v, want ACTIVE at NULL", resume, state, pausedAt)
		}
		if res := control(t, l, resume); res != (ControlResult{}) {
			t.Errorf("a second %s = %+v, want no change", resume, res)
		}
		c.now = base.Add(2 * time.Hour)
		control(t, l, pause)
		later := timestampAt(t, lastEntry(t, e).EntryDate().Time())
		if state, pausedAt := pauseStateOf(t, l, o.view, o.name); state != "PAUSED" || !types.Equal(pausedAt, later) {
			t.Errorf("after a PAUSE that follows RESUME the state is %s at %v, want PAUSED at %v", state, pausedAt, later)
		}
		control(t, l, resume)
	}
}

// A name of an object of another kind, of no object, or in no namespace
// fails with OBJECT_NOT_FOUND for the kind of the statement, and a parameter
// fails before the statement reads the catalog.
func TestControlFindsItsObjectByKind(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, l, step("CREATE STREAM events (n INT64)"), step("CREATE CONSUMER w ON events"), step("CREATE QUEUE jobs (n INT64)"),
		step("CREATE SCHEDULE tick SET cron = '0 * * * *'"))
	for _, c := range []struct {
		sql, objectType string
	}{
		{"PAUSE CONSUMER jobs", "CONSUMER"},
		{"RESUME QUEUE w", "QUEUE"},
		{"PAUSE QUEUE events", "QUEUE"},
		{"PAUSE CONSUMER none", "CONSUMER"},
		{"PAUSE CONSUMER other.w", "SCHEMA"},
		{"PAUSE SCHEDULE jobs", "SCHEDULE"},
		{"RESUME SCHEDULE none", "SCHEDULE"},
		{"PAUSE QUEUE tick", "QUEUE"},
	} {
		_, err := l.Control(t.Context(), c.sql, nil, internalcap.MintLoopbackControl())
		e, ok := errors.AsType[*dberr.Error](err)
		if !ok || e.Reason() != reasons.ObjectNotFound {
			t.Errorf("%s = %v, want OBJECT_NOT_FOUND", c.sql, err)
			continue
		}
		if got, _ := e.Value(reasons.MetadataObjectType); got != c.objectType {
			t.Errorf("%s names the object type %q, want %q", c.sql, got, c.objectType)
		}
	}
	_, err := l.Control(t.Context(), "PAUSE CONSUMER w", paramsOf(types.Int64Value(1)), internalcap.MintLoopbackControl())
	wantReason(t, "PAUSE CONSUMER with a parameter", err, reasons.InvalidRequest)
	if state, _ := pauseStateOf(t, l, "SELECT consumer_name, state, paused_at FROM system.consumer_stats", "w"); state != "ACTIVE" {
		t.Errorf("after the failures the consumer is %s, want ACTIVE", state)
	}
}

// Control is no transaction: it runs while the transactions and the
// queries in progress are at their limit, which ExecuteTx meets.
func TestControlTakesNoSlotOfTheTransactions(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, l, step("CREATE STREAM events (n INT64)"), step("CREATE CONSUMER w ON events"))
	for i := range slotgate.MaxInProgress {
		if err := l.slots.Begin(slotgate.KindBatch); err != nil {
			t.Fatalf("begin %d: %v", i+1, err)
		}
	}
	_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step("EMIT INTO events (n) VALUES (1)")}, nil, nil)
	wantReason(t, "ExecuteTx at the limit", err, reasons.ServerBusy)
	if res := control(t, l, "PAUSE CONSUMER w"); !res.Changed {
		t.Errorf("PAUSE CONSUMER at the limit = %+v, want a change", res)
	}
	for range slotgate.MaxInProgress {
		l.slots.End(slotgate.KindBatch)
	}
}

// The PAUSE of an object waits for the Data Shards that hold its events,
// also when the object is paused already: the Global Shard for an object
// without TENANT KEY, and every Data Shard for one with it. A requested
// catalog version ahead of Meta fails with INVALID_VALUE.
func TestControlWaitsForTheShardsOfTheObject(t *testing.T) {
	e := newMultiEnv(t)
	e.ddl(step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"))
	e.ddl(
		step("CREATE STREAM ev (n INT64)"),
		step("CREATE CONSUMER gw ON ev"),
		step("CREATE STREAM tev (tn tk_string, n INT64) TENANT KEY (tn)"),
		step("CREATE CONSUMER tw ON tev"),
		step("CREATE QUEUE gq (n INT64)"),
		step("CREATE QUEUE tq (tn tk_string, n INT64) TENANT KEY (tn)"),
		step("CREATE SCHEDULE gs SET cron = '0 * * * *'"),
	)
	every := append([]ids.ShardID{shardmap.GlobalID}, shardmap.DefaultDataShardIDs()...)
	for _, c := range []struct {
		sql  string
		want []ids.ShardID
	}{
		{"PAUSE CONSUMER gw", []ids.ShardID{shardmap.GlobalID}},
		{"PAUSE CONSUMER tw", every},
		{"PAUSE QUEUE gq", []ids.ShardID{shardmap.GlobalID}},
		{"PAUSE QUEUE tq", every},
		{"PAUSE SCHEDULE gs", []ids.ShardID{shardmap.GlobalID}},
		{"RESUME SCHEDULE gs", []ids.ShardID{shardmap.GlobalID}},
	} {
		for i := range 2 {
			e.router.catchUpCalls = nil
			res := control(t, e.query, c.sql)
			if res.Changed != (i == 0) {
				t.Errorf("%s %d = %+v, want a change only the first time", c.sql, i+1, res)
			}
			calls := e.router.catchUpCalls
			if len(calls) == 0 || !slices.Equal(calls[len(calls)-1].shardIDs, c.want) {
				t.Errorf("%s %d caught up the shards %+v, want last %v", c.sql, i+1, calls, c.want)
			}
		}
	}
	ver, err := e.router.MetaCatalogVersion(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	_, err = e.query.Control(WithMinCatalogVersion(t.Context(), uint64(ver)+1), "RESUME CONSUMER gw", nil, internalcap.MintLoopbackControl())
	wantReason(t, "RESUME CONSUMER after a catalog version ahead of Meta", err, reasons.InvalidValue)
}

// nextAtOf returns the next_at of the Schedule name in
// system.schedule_stats.
func nextAtOf(t *testing.T, l *Processor, name string) types.Value {
	t.Helper()
	for _, r := range query(t, l, "SELECT schedule_name, next_at FROM system.schedule_stats").Rows {
		if r[0].AsString() == name {
			return r[1]
		}
	}
	t.Fatalf("system.schedule_stats has no row of %s", name)
	return types.Value{}
}

// RESUME SCHEDULE writes its commit time as the anchor of the Schedule, so
// the next scheduled time is the first one after the RESUME, and none of
// the times of the pause. A paused Schedule has no next scheduled time. A
// RESUME of a Schedule that runs keeps the anchor.
func TestResumeScheduleMovesTheAnchorOnce(t *testing.T) {
	c := &fixedClock{t0}
	l := newEnv(t, true).start(t, c)
	batch(t, l, step("CREATE SCHEDULE tick SET cron = '0 * * * *'"))
	if got, want := nextAtOf(t, l, "tick"), timestampAt(t, t0.Add(time.Hour)); !types.Equal(got, want) {
		t.Fatalf("after CREATE SCHEDULE at %v, next_at is %v, want %v", t0, got, want)
	}
	c.now = t0.Add(90 * time.Minute)
	control(t, l, "PAUSE SCHEDULE tick")
	if got := nextAtOf(t, l, "tick"); !got.IsNull() {
		t.Fatalf("a paused schedule has next_at %v, want NULL", got)
	}
	c.now = t0.Add(5*time.Hour + 30*time.Minute)
	if res := control(t, l, "RESUME SCHEDULE tick"); res != (ControlResult{Changed: true}) {
		t.Fatalf("RESUME SCHEDULE = %+v, want a change", res)
	}
	want := timestampAt(t, t0.Add(6*time.Hour))
	if got := nextAtOf(t, l, "tick"); !types.Equal(got, want) {
		t.Fatalf("after RESUME SCHEDULE at %v, next_at is %v, want %v", c.now, got, want)
	}
	c.now = t0.Add(7*time.Hour + 10*time.Minute)
	if res := control(t, l, "RESUME SCHEDULE tick"); res != (ControlResult{}) {
		t.Fatalf("a second RESUME SCHEDULE = %+v, want no change", res)
	}
	if got := nextAtOf(t, l, "tick"); !types.Equal(got, want) {
		t.Fatalf("after a second RESUME SCHEDULE, next_at is %v, want %v from the anchor of the first", got, want)
	}
}

// outboxPausedOf returns outbox_paused of system.server.
func outboxPausedOf(t *testing.T, l *Processor) bool {
	t.Helper()
	rows := query(t, l, "SELECT outbox_paused FROM system.server").Rows
	if len(rows) != 1 {
		t.Fatalf("system.server has %d rows, want 1", len(rows))
	}
	return rows[0][0].AsBool()
}

// PAUSE OUTBOX and RESUME OUTBOX change the state of the outbox once, and
// each waits for every Data Shard with the catalog version that holds the
// state, also when it finds that state. A wait that fails fails the
// statement and leaves the state committed, and a retry finds it.
func TestPauseOutboxWaitsForEveryDataShard(t *testing.T) {
	e := newMultiEnv(t)
	every := append([]ids.ShardID{shardmap.GlobalID}, shardmap.DefaultDataShardIDs()...)
	run := func(sql string, changed, paused bool) {
		t.Helper()
		e.router.catchUpCalls = nil
		res := control(t, e.query, sql)
		if res != (ControlResult{Changed: changed}) {
			t.Errorf("%s = %+v, want changed %t and count 0", sql, res, changed)
		}
		ver, err := e.router.MetaCatalogVersion(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		calls := e.router.catchUpCalls
		if len(calls) == 0 || !slices.Equal(calls[len(calls)-1].shardIDs, every) || calls[len(calls)-1].minVersion != ver {
			t.Errorf("%s caught up the shards %+v, want last %v at the catalog version %d", sql, calls, every, ver)
		}
		if got := outboxPausedOf(t, e.query); got != paused {
			t.Errorf("after %s system.server has outbox_paused %t, want %t", sql, got, paused)
		}
	}
	if outboxPausedOf(t, e.query) {
		t.Fatal("a new server has outbox_paused true")
	}
	run("PAUSE OUTBOX", true, true)
	run("PAUSE OUTBOX", false, true)
	run("RESUME OUTBOX", true, false)
	run("RESUME OUTBOX", false, false)

	broken := errors.New("a Data Shard does not answer")
	e.router.catchUpErr = broken
	if _, err := e.query.Control(t.Context(), "PAUSE OUTBOX", nil, internalcap.MintLoopbackControl()); !errors.Is(err, broken) {
		t.Fatalf("PAUSE OUTBOX with a shard that does not answer = %v, want its error", err)
	}
	e.router.catchUpErr = nil
	if !outboxPausedOf(t, e.query) {
		t.Error("PAUSE OUTBOX whose wait failed left the outbox running")
	}
	run("PAUSE OUTBOX", false, true)

	_, err := e.query.Control(t.Context(), "RESUME OUTBOX", paramsOf(types.Int64Value(1)), internalcap.MintLoopbackControl())
	wantReason(t, "RESUME OUTBOX with a parameter", err, reasons.InvalidRequest)
	if !outboxPausedOf(t, e.query) {
		t.Error("RESUME OUTBOX that failed resumed the outbox")
	}
}

// DROP OUTBOX binds in the catalog of the Meta Shard: the tenant type, the
// tenant ID of a constant or a named parameter, and the Stream or the Queue
// of ON. The router discards what the statement names, and the count is
// the sum of the counts of the shards. Each statement that does not bind
// reaches no router.
func TestDropOutboxChecksItsStatement(t *testing.T) {
	e := newMultiEnv(t)
	e.ddl(step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"), step("CREATE TENANT TYPE tk_int64 AS INT64"), step("CREATE TYPE plain AS STRING"))
	e.ddl(
		step("CREATE STREAM ev (ws tk_string, n INT64) TENANT KEY (ws)"),
		step("CREATE QUEUE q (ws tk_string, n INT64) TENANT KEY (ws)"),
		step("CREATE STREAM ints (ik tk_int64, n INT64) TENANT KEY (ik)"),
		step("CREATE STREAM g (n INT64)"),
		step("CREATE TABLE tbl (id INT64, PRIMARY KEY (id))"),
		step("CREATE SCHEDULE tick SET cron = '0 * * * *'"),
	)
	ev, q, g := ids.ObjectID(metaObjectID(t, e, "ev")), ids.ObjectID(metaObjectID(t, e, "q")), ids.ObjectID(metaObjectID(t, e, "g"))
	tenantKeyOf := func(typ, id string) (keyspace.Tenant, tenant.Key) {
		k, err := e.query.ResolveTenant(t.Context(), typ, id, dberr.Sprintf("the tenant of the test"))
		if err != nil {
			t.Fatal(err)
		}
		return keyspace.ForTenant(k.TypeID(), id), k
	}
	acme, acmeKey := tenantKeyOf("tk_string", "acme")
	seven, sevenKey := tenantKeyOf("tk_int64", "7")
	e.router.dropped = []ShardDiscardCount{{ShardID: "shard_1", Count: 2}, {ShardID: "global", Count: 3}}
	for _, c := range []struct {
		sql    string
		params ParamMap
		want   OutboxDrop
	}{
		{"DROP OUTBOX TO TENANT tk_string 'acme'", nil, OutboxDrop{To: true, Tenant: acme, TenantKey: acmeKey, DiskFullPolicy: commitrequest.DiskFullAdmitClient}},
		{"DROP OUTBOX TO TENANT public.tk_string 'acme' ON ev", nil, OutboxDrop{To: true, Tenant: acme, TenantKey: acmeKey, Target: opt.Some(ev), DiskFullPolicy: commitrequest.DiskFullAdmitClient}},
		{"DROP OUTBOX FROM TENANT tk_int64 $p1 ON q", paramsOf(types.Int64Value(7)), OutboxDrop{Tenant: seven, TenantKey: sevenKey, Target: opt.Some(q), DiskFullPolicy: commitrequest.DiskFullAdmitClient}},
		{"DROP OUTBOX FROM TENANT tk_string CAST('ac' || 'me' AS tk_string)", nil, OutboxDrop{Tenant: acme, TenantKey: acmeKey, DiskFullPolicy: commitrequest.DiskFullAdmitClient}},
		{"DROP OUTBOX TO GLOBAL ON g", nil, OutboxDrop{To: true, Target: opt.Some(g), DiskFullPolicy: commitrequest.DiskFullAdmitClient}},
		{"DROP OUTBOX FROM GLOBAL", nil, OutboxDrop{DiskFullPolicy: commitrequest.DiskFullAdmitClient}},
	} {
		e.router.drops = nil
		res, err := e.query.Control(t.Context(), c.sql, c.params, internalcap.MintLoopbackControl())
		if err != nil || res != (ControlResult{Count: 5, Changed: true}) {
			t.Errorf("%s = %+v, %v, want the count 5", c.sql, res, err)
		}
		if len(e.router.drops) != 1 {
			t.Errorf("%s discarded %+v, want 1 drop %+v", c.sql, e.router.drops, c.want)
			continue
		}
		got := e.router.drops[0]
		if got.OnUnknownDiscard == nil {
			t.Errorf("%s did not wire OnUnknownDiscard", c.sql)
		}
		if got.To != c.want.To || got.Tenant != c.want.Tenant || got.TenantKey != c.want.TenantKey || got.Target != c.want.Target || got.DiskFullPolicy != c.want.DiskFullPolicy {
			t.Errorf("%s discarded %+v, want %+v", c.sql, got, c.want)
		}
	}
	e.router.dropped = nil
	if res := control(t, e.query, "DROP OUTBOX TO GLOBAL"); res != (ControlResult{}) {
		t.Errorf("DROP OUTBOX that discarded nothing = %+v, want no change", res)
	}

	e.router.drops = nil
	for _, c := range []struct {
		sql    string
		params ParamMap
		want   reasons.Error
	}{
		{"DROP OUTBOX TO TENANT nope 'a'", nil, reasons.ObjectNotFound},
		{"DROP OUTBOX TO TENANT no_such_schema.STRING 'a'", nil, reasons.ObjectNotFound},
		{"DROP OUTBOX TO TENANT plain 'a'", nil, reasons.InvalidRequest},
		{"DROP OUTBOX TO TENANT STRING 'a'", nil, reasons.InvalidRequest},
		{"DROP OUTBOX FROM TENANT public.string 'a'", nil, reasons.InvalidRequest},
		{"DROP OUTBOX TO TENANT UUID 'a'", nil, reasons.InvalidRequest},
		{"DROP OUTBOX TO TENANT tk_string 1", nil, reasons.TypeMismatch},
		{"DROP OUTBOX TO TENANT tk_string 'ac' || 'me'", nil, reasons.TypeMismatch},
		{"DROP OUTBOX TO TENANT tk_string NULL", nil, reasons.InvalidValue},
		{"DROP OUTBOX TO TENANT tk_string $p1", paramsOf(types.Null()), reasons.InvalidValue},
		{"DROP OUTBOX TO TENANT tk_string ''", nil, reasons.InvalidValue},
		{"DROP OUTBOX TO TENANT tk_string (SELECT 'a')", nil, reasons.InvalidRequest},
		{"DROP OUTBOX TO TENANT tk_string 'a' ON nope", nil, reasons.ObjectNotFound},
		{"DROP OUTBOX TO TENANT tk_string 'a' ON tbl", nil, reasons.ObjectNotFound},
		{"DROP OUTBOX FROM GLOBAL ON tick", nil, reasons.ObjectNotFound},
		{"DROP OUTBOX TO TENANT tk_string 'a' ON g", nil, reasons.InvalidRequest},
		{"DROP OUTBOX TO TENANT tk_string 'a' ON ints", nil, reasons.InvalidRequest},
		{"DROP OUTBOX TO GLOBAL ON ev", nil, reasons.InvalidRequest},
		{"DROP OUTBOX TO GLOBAL", paramsOf(types.Int64Value(1)), reasons.InvalidRequest},
	} {
		_, err := e.query.Control(t.Context(), c.sql, c.params, internalcap.MintLoopbackControl())
		wantReason(t, c.sql, err, c.want)
	}
	if len(e.router.drops) != 0 {
		t.Errorf("the statements that failed discarded %+v", e.router.drops)
	}

	broken := dberr.New(reasons.CommitResultUnknown, "a shard lost its answer")
	e.router.dropErr = broken
	if _, err := e.query.Control(t.Context(), "DROP OUTBOX FROM GLOBAL", nil, internalcap.MintLoopbackControl()); !errors.Is(err, broken) {
		t.Errorf("DROP OUTBOX whose router failed = %v, want its error", err)
	}
}

// metaObjectID returns the object ID of the name name in the namespace
// public of the catalog of the Meta Shard of e.
func metaObjectID(t *testing.T, e *multiEnv, name string) uint64 {
	t.Helper()
	v, err := e.router.meta.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	target, found, err := catalog.Get(v.Get).Name(catalog.PublicID, name)
	if err != nil || !found {
		t.Fatalf("the name %s = %+v, %t, %v", name, target, found, err)
	}
	return uint64(target.ID)
}

func backgroundPausedOf(t *testing.T, l *Processor) bool {
	t.Helper()
	rows := query(t, l, "SELECT background_paused FROM system.server").Rows
	if len(rows) != 1 {
		t.Fatalf("system.server has %d rows, want 1", len(rows))
	}
	return rows[0][0].AsBool()
}

func metaControlState(t *testing.T, e *multiEnv) catalog.ControlState {
	t.Helper()
	v, err := e.router.meta.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	st, err := catalog.Get(v.Get).ControlState()
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func TestPauseBackgroundPreservesControlsStampsCommitTimesAndWaitsForShards(t *testing.T) {
	e := newMultiEnv(t)
	every := append([]ids.ShardID{shardmap.GlobalID}, shardmap.DefaultDataShardIDs()...)
	run := func(sql string, changed, bg, outbox bool) {
		t.Helper()
		e.router.catchUpCalls = nil
		res := control(t, e.query, sql)
		if res != (ControlResult{Changed: changed}) {
			t.Errorf("%s = %+v, want changed %t", sql, res, changed)
		}
		ver, err := e.router.MetaCatalogVersion(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		calls := e.router.catchUpCalls
		if len(calls) == 0 || !slices.Equal(calls[len(calls)-1].shardIDs, every) || calls[len(calls)-1].minVersion != ver {
			t.Errorf("%s caught up %+v, want last %v at %d", sql, calls, every, ver)
		}
		if got := backgroundPausedOf(t, e.query); got != bg {
			t.Errorf("after %s background_paused = %t, want %t", sql, got, bg)
		}
		if got := outboxPausedOf(t, e.query); got != outbox {
			t.Errorf("after %s outbox_paused = %t, want %t", sql, got, outbox)
		}
	}

	run("PAUSE OUTBOX", true, false, true)
	run("PAUSE BACKGROUND", true, true, true)
	st1 := metaControlState(t, e)
	if !st1.BackgroundPaused || !st1.BackgroundPausedAtMicros.IsSome() || !st1.OutboxPaused {
		t.Fatalf("after PAUSE BACKGROUND state = %+v", st1)
	}
	pausedAt := st1.BackgroundPausedAtMicros

	// Idempotent PAUSE BACKGROUND keeps BackgroundPausedAtMicros untouched.
	run("PAUSE BACKGROUND", false, true, true)
	if st := metaControlState(t, e); st.BackgroundPausedAtMicros != pausedAt {
		t.Fatalf("no-op PAUSE BACKGROUND mutated BackgroundPausedAtMicros: %+v -> %+v", st1, st)
	}

	// RESUME/PAUSE OUTBOX preserve BackgroundPaused and BackgroundPausedAtMicros.
	run("RESUME OUTBOX", true, true, false)
	if st := metaControlState(t, e); !st.BackgroundPaused || st.BackgroundPausedAtMicros != pausedAt || st.OutboxPaused {
		t.Fatalf("RESUME OUTBOX clobbered background fields: %+v", st)
	}
	run("PAUSE OUTBOX", true, true, true)
	if st := metaControlState(t, e); !st.BackgroundPaused || st.BackgroundPausedAtMicros != pausedAt || !st.OutboxPaused {
		t.Fatalf("PAUSE OUTBOX clobbered background fields: %+v", st)
	}

	// RESUME BACKGROUND clears BackgroundPausedAtMicros, stamps
	// ScheduleResumeMicros, and preserves OutboxPaused.
	run("RESUME BACKGROUND", true, false, true)
	st2 := metaControlState(t, e)
	if st2.BackgroundPaused || st2.BackgroundPausedAtMicros.IsSome() || !st2.ScheduleResumeMicros.IsSome() || !st2.OutboxPaused {
		t.Fatalf("after RESUME BACKGROUND state = %+v", st2)
	}
	resumeAt := st2.ScheduleResumeMicros

	// Idempotent RESUME BACKGROUND preserves ScheduleResumeMicros.
	run("RESUME BACKGROUND", false, false, true)
	if st := metaControlState(t, e); st.ScheduleResumeMicros != resumeAt {
		t.Fatalf("no-op RESUME BACKGROUND mutated ScheduleResumeMicros: %+v -> %+v", st2, st)
	}

	// RESUME OUTBOX preserves ScheduleResumeMicros.
	run("RESUME OUTBOX", true, false, false)
	if st := metaControlState(t, e); st.BackgroundPaused || st.ScheduleResumeMicros != resumeAt || st.OutboxPaused {
		t.Fatalf("RESUME OUTBOX clobbered ScheduleResumeMicros: %+v", st)
	}
}

func TestResumeBackgroundCatchesUpPauseVersionBeforeCommit(t *testing.T) {
	e := newMultiEnv(t)
	every := append([]ids.ShardID{shardmap.GlobalID}, shardmap.DefaultDataShardIDs()...)
	control(t, e.query, "PAUSE BACKGROUND")
	pauseVer, err := e.router.MetaCatalogVersion(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	pausedAt := metaControlState(t, e).BackgroundPausedAtMicros

	// Cancel catch-up during RESUME BACKGROUND: Meta must stay paused with
	// BackgroundPausedAtMicros intact, and retrying after recovery succeeds.
	e.router.catchUpCalls = nil
	e.router.onCatchUp = func(_ context.Context) error {
		if st := metaControlState(t, e); !st.BackgroundPaused || st.BackgroundPausedAtMicros != pausedAt {
			t.Errorf("state changed before pre-resume catch-up finished: %+v", st)
		}
		return errors.New("catch-up canceled")
	}
	if _, err := e.query.Control(t.Context(), "RESUME BACKGROUND", nil, internalcap.MintLoopbackControl()); err == nil {
		t.Fatal("RESUME BACKGROUND succeeded despite failed pre-resume catch-up")
	}
	if st := metaControlState(t, e); !st.BackgroundPaused || st.BackgroundPausedAtMicros != pausedAt {
		t.Fatalf("failed pre-resume catch-up mutated Meta state: %+v", st)
	}

	// Verify the pre-resume catch-up targeted pauseVer before resume commits,
	// and the post-resume catch-up targeted the higher resume version.
	e.router.catchUpCalls = nil
	var observedDuringCatchUp []bool
	e.router.onCatchUp = func(_ context.Context) error {
		observedDuringCatchUp = append(observedDuringCatchUp, metaControlState(t, e).BackgroundPaused)
		return nil
	}
	res := control(t, e.query, "RESUME BACKGROUND")
	e.router.onCatchUp = nil
	if res != (ControlResult{Changed: true}) {
		t.Fatalf("RESUME BACKGROUND retry = %+v, want Changed=true", res)
	}
	resumeVer, err := e.router.MetaCatalogVersion(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if resumeVer <= pauseVer {
		t.Fatalf("resumeVer=%d <= pauseVer=%d", resumeVer, pauseVer)
	}
	calls := e.router.catchUpCalls
	if len(calls) < 2 {
		t.Fatalf("catchUpCalls = %+v, want pre-resume and post-resume calls", calls)
	}
	pre, post := calls[len(calls)-2], calls[len(calls)-1]
	if pre.minVersion != pauseVer || !slices.Equal(pre.shardIDs, every) {
		t.Fatalf("pre-resume catch-up = %+v, want pauseVer=%d on %v", pre, pauseVer, every)
	}
	if post.minVersion != resumeVer || !slices.Equal(post.shardIDs, every) {
		t.Fatalf("post-resume catch-up = %+v, want resumeVer=%d on %v", post, resumeVer, every)
	}
	if len(observedDuringCatchUp) < 2 || !observedDuringCatchUp[len(observedDuringCatchUp)-2] || observedDuringCatchUp[len(observedDuringCatchUp)-1] {
		t.Fatalf("BackgroundPaused during catch-up calls = %v, want true before commit and false after commit", observedDuringCatchUp)
	}
}
