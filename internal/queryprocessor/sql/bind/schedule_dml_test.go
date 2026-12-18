package bind

import (
	"errors"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// scheduleTargets returns the catalog of newEventTargets with the Schedule
// s.
func scheduleTargets(t *testing.T) eventTargets {
	t.Helper()
	c := newEventTargets(t)
	c.objects[60], c.names["s"] = &catalog.Schedule{ID: 60, Cron: "0 9 * * *", TimeZone: "UTC", MaxSizeBytes: 64 << 20, DeliveryPolicy: catalog.DeliveryPolicy{MaxInflight: opt.Some[uint64](1)}}, 60
	return c
}

// bindScheduleSQL binds sql on the catalog of scheduleTargets, in a
// read-only request of the tenant tn, which also reads unsettled_events().
func bindScheduleSQL(t *testing.T, sql string, tn tenant.Key) (Bound, error) {
	t.Helper()
	p, err := syntax.Parse(sql)
	if err != nil {
		t.Fatalf("parse %q: %v", sql, err)
	}
	c := scheduleTargets(t)
	return Bind(p, Catalog{Uses: c, Reads: c}, Request{Scope: ScopeOf(tn), ReadOnly: true})
}

// RETURNING of TRIGGER SCHEDULE reads the ten columns of a tick, which *
// gives in their order. An item that reads _seq, _emitted_at, _visible_at,
// or _caused_by is deferred to the commit, and so is one that reads
// _scheduled_at without AT: the scheduled time is then the commit time.
// With AT, _scheduled_at is the value of AT, and the statement evaluates it
// before the commit.
func TestTriggerScheduleDefersTheColumnsOfTheCommit(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want []bool
	}{
		{"TRIGGER SCHEDULE s RETURNING _event_id, _seq, _scheduled_at, _trigger, _headers", []bool{false, true, true, false, false}},
		{"TRIGGER SCHEDULE s AT NOW() RETURNING _event_id, _seq, _scheduled_at, _trigger, _caused_by", []bool{false, true, false, false, true}},
		{"TRIGGER SCHEDULE s AT NULL RETURNING _scheduled_at, _emitted_at = _visible_at", []bool{false, true}},
		{"TRIGGER SCHEDULE s RETURNING *", []bool{false, true, true, true, false, false, false, true, true, false}},
	} {
		b, err := bindScheduleSQL(t, tc.sql, tenant.Key{})
		if err != nil {
			t.Fatalf("bind %q: %v", tc.sql, err)
		}
		tr := b.Statement.(*TriggerSchedule)
		if !slices.Equal(tr.Deferred, tc.want) {
			t.Errorf("%q defers %v, want %v", tc.sql, tr.Deferred, tc.want)
		}
		if tr.Schedule.ID != 60 || tr.Schedule.Kind != catalog.KindSchedule {
			t.Errorf("%q adds a tick to %+v, want the Schedule s", tc.sql, tr.Schedule.StreamRef)
		}
	}
	b, err := bindScheduleSQL(t, "TRIGGER SCHEDULE s", tenant.Key{})
	if err != nil {
		t.Fatal(err)
	}
	if tr := b.Statement.(*TriggerSchedule); tr.At != nil || tr.Items != nil {
		t.Errorf("TRIGGER SCHEDULE without AT and RETURNING binds to %+v, want neither", tr)
	}
}

// The statements on a Schedule fail with the reason of their rule. Only the
// firings add ticks, so EMIT, CANCEL, and FROM <schedule> fail with
// INVALID_REQUEST; the statements and the functions that take another kind
// of object find no object of their kind, with OBJECT_NOT_FOUND. The ticks
// have no tenant, so a transaction with a tenant cannot reach them, and
// fails with INVALID_REQUEST. AT takes TIMESTAMP.
func TestTheStatementsOnAScheduleFailWithTheirReasons(t *testing.T) {
	tn, err := tenant.Parse(9, "acme", "the tenant")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		sql        string
		tn         tenant.Key
		want       reasons.Error
		objectType string
	}{
		{"EMIT INTO s", tenant.Key{}, reasons.InvalidRequest, catalog.ObjectSchedule},
		{"CANCEL ON s RECEIPT 'r'", tenant.Key{}, reasons.InvalidRequest, catalog.ObjectSchedule},
		{"SELECT * FROM s", tenant.Key{}, reasons.InvalidRequest, catalog.ObjectSchedule},
		{"INSERT INTO dead_letters(s) (_last_error) VALUES ('x')", tenant.Key{}, reasons.ObjectNotFound, catalog.ObjectConsumer},
		{"SELECT * FROM scheduled_events(s)", tenant.Key{}, reasons.ObjectNotFound, catalog.ObjectStream},
		{"TRIGGER SCHEDULE ev", tenant.Key{}, reasons.ObjectNotFound, catalog.ObjectSchedule},
		{"TRIGGER SCHEDULE s AT 1", tenant.Key{}, reasons.TypeMismatch, ""},
		{"TRIGGER SCHEDULE s", tn, reasons.InvalidRequest, ""},
		{"ACK ON s 'r'", tn, reasons.InvalidRequest, ""},
		{"SELECT * FROM dead_letters(s)", tn, reasons.InvalidRequest, ""},
		{"REDRIVE FROM dead_letters(s)", tn, reasons.InvalidRequest, ""},
	} {
		_, err := bindScheduleSQL(t, tc.sql, tc.tn)
		e, ok := errors.AsType[*dberr.Error](err)
		if !ok || e.Reason() != tc.want {
			t.Errorf("%q = %v, want %s", tc.sql, err, tc.want.Reason())
			continue
		}
		if got, _ := e.Value(reasons.MetadataObjectType); tc.objectType != "" && got != tc.objectType {
			t.Errorf("%q names the object type %q, want %q", tc.sql, got, tc.objectType)
		}
	}
	for _, sql := range []string{"ACK ON s 'r'", "SELECT * FROM dead_letters(s)", "SELECT * FROM unsettled_events(s)", "DELETE FROM dead_letters(s)"} {
		if _, err := bindScheduleSQL(t, sql, tenant.Key{}); err != nil {
			t.Errorf("%q without a tenant = %v, want it bound", sql, err)
		}
	}
}
