package queryprocessor

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// control runs the statement sql with Control, and fails the test on an
// error.
func control(t *testing.T, l *Processor, sql string) ControlResult {
	t.Helper()
	res, err := l.Control(t.Context(), sql, nil)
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
	)
	for i, o := range []struct{ kind, name, view, alter string }{
		{"CONSUMER", "w", "SELECT consumer_name, state, paused_at FROM system.consumer_stats", "ALTER CONSUMER w SET (max_deliver = 7)"},
		{"QUEUE", "jobs", "SELECT queue_name, state, paused_at FROM system.queue_stats", "ALTER QUEUE jobs SET (max_deliver = 7)"},
	} {
		// The leader time does not go back, so each object starts later.
		base := t0.Add(time.Duration(i) * 3 * time.Hour)
		c.now = base
		pause, resume := "PAUSE "+o.kind+" "+o.name, "RESUME "+o.kind+" "+o.name
		if res := control(t, l, pause); res != (ControlResult{Changed: true}) {
			t.Errorf("%s = %+v, want a change", pause, res)
		}
		at := timestampAt(t, base)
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
		later := timestampAt(t, c.now)
		if state, pausedAt := pauseStateOf(t, l, o.view, o.name); state != "PAUSED" || !types.Equal(pausedAt, later) {
			t.Errorf("after a PAUSE that follows RESUME the state is %s at %v, want PAUSED at %v", state, pausedAt, later)
		}
		control(t, l, resume)
	}
}

// A name of an object of another kind, of no object, or in no namespace
// fails with OBJECT_NOT_FOUND for the kind of the statement. PAUSE SCHEDULE
// is not implemented, and a parameter fails before the statement reads the
// catalog.
func TestControlFindsItsObjectByKind(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, l, step("CREATE STREAM events (n INT64)"), step("CREATE CONSUMER w ON events"), step("CREATE QUEUE jobs (n INT64)"))
	for _, c := range []struct {
		sql, objectType string
	}{
		{"PAUSE CONSUMER jobs", "CONSUMER"},
		{"RESUME QUEUE w", "QUEUE"},
		{"PAUSE QUEUE events", "QUEUE"},
		{"PAUSE CONSUMER none", "CONSUMER"},
		{"PAUSE CONSUMER other.w", "SCHEMA"},
	} {
		_, err := l.Control(t.Context(), c.sql, nil)
		e, ok := errors.AsType[*dberr.Error](err)
		if !ok || e.Reason() != reasons.ObjectNotFound {
			t.Errorf("%s = %v, want OBJECT_NOT_FOUND", c.sql, err)
			continue
		}
		if got, _ := e.Value(reasons.MetadataObjectType); got != c.objectType {
			t.Errorf("%s names the object type %q, want %q", c.sql, got, c.objectType)
		}
	}
	_, err := l.Control(t.Context(), "PAUSE SCHEDULE s", nil)
	wantReason(t, "PAUSE SCHEDULE", err, reasons.Unimplemented)
	_, err = l.Control(t.Context(), "PAUSE CONSUMER w", paramsOf(types.Int64Value(1)))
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
	for i := range maxInProgress {
		if err := l.begin(kindBatch); err != nil {
			t.Fatalf("begin %d: %v", i+1, err)
		}
	}
	_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step("EMIT INTO events (n) VALUES (1)")}, nil, nil)
	wantReason(t, "ExecuteTx at the limit", err, reasons.ServerBusy)
	if res := control(t, l, "PAUSE CONSUMER w"); !res.Changed {
		t.Errorf("PAUSE CONSUMER at the limit = %+v, want a change", res)
	}
	for range maxInProgress {
		l.end(kindBatch)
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
	)
	every := append([]string{shardmap.GlobalID}, shardmap.DefaultDataShardIDs()...)
	for _, c := range []struct {
		sql  string
		want []string
	}{
		{"PAUSE CONSUMER gw", []string{shardmap.GlobalID}},
		{"PAUSE CONSUMER tw", every},
		{"PAUSE QUEUE gq", []string{shardmap.GlobalID}},
		{"PAUSE QUEUE tq", every},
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
	_, err = e.query.Control(WithMinCatalogVersion(t.Context(), uint64(ver)+1), "RESUME CONSUMER gw", nil)
	wantReason(t, "RESUME CONSUMER after a catalog version ahead of Meta", err, reasons.InvalidValue)
}
