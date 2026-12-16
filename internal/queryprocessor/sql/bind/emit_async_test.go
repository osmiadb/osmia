package bind

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// EMIT ASYNC INTO binds for a target of any partition, from a transaction of
// any tenant or of no tenant: the target q has TENANT KEY of the tenant type
// 9, and g has none. The statement writes the column of TENANT KEY that it
// names, and the binder fills no tenant.
func TestEmitAsyncBindsForATargetOfAnyPartition(t *testing.T) {
	same, err := tenant.Parse(9, "acme", "the tenant")
	if err != nil {
		t.Fatal(err)
	}
	other, err := tenant.Parse(5, "shop", "the tenant")
	if err != nil {
		t.Fatal(err)
	}
	for _, tn := range []tenant.Key{{}, same, other} {
		for _, sql := range []string{"EMIT ASYNC INTO q (tn) VALUES ('x')", "EMIT ASYNC INTO g (tn) VALUES ('x')", "EMIT ASYNC INTO ev"} {
			b, err := bindSettleSQL(t, sql, tn)
			if err != nil {
				t.Errorf("bind %q in a transaction of the tenant %v: %v", sql, tn, err)
				continue
			}
			e := b.Statement.(*Emit)
			if !e.Async || e.FillsTenant || e.Stream.Tenant != (tenant.Key{}) {
				t.Errorf("bind %q = async %v, fills the tenant %v, target tenant %v; want async with no tenant", sql, e.Async, e.FillsTenant, e.Stream.Tenant)
			}
			if e.Stream.ID == 42 && !slices.Equal(e.Targets, []int{0}) {
				t.Errorf("bind %q writes %v, want the column of TENANT KEY", sql, e.Targets)
			}
		}
	}
}

// EMIT ASYNC INTO a target with TENANT KEY fails with INVALID_REQUEST when
// it does not write the column of TENANT KEY, also from a transaction of
// the tenant type of the target, and so does a clause of a timed event.
func TestEmitAsyncRefusesItsInvalidForms(t *testing.T) {
	same, err := tenant.Parse(9, "acme", "the tenant")
	if err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"EMIT ASYNC INTO q",
		"EMIT ASYNC INTO g (tn) VALUES ('x') VISIBLE AFTER INTERVAL '1 hour'",
		"EMIT ASYNC INTO g (tn) VALUES ('x') VISIBLE AT TIMESTAMP '2030-01-01 00:00:00'",
		"EMIT ASYNC INTO g (tn) VALUES ('x') VISIBLE AFTER INTERVAL '1 hour' NAMED 'n' ON CONFLICT IGNORE",
		"EMIT ASYNC INTO g (tn) VALUES ('x') RETURNING _seq",
		"EMIT ASYNC INTO g (tn) VALUES ('x') RETURNING _visible_at",
		"EMIT ASYNC INTO g (tn) VALUES ('x') RETURNING _receipt",
		"EMIT ASYNC INTO g (tn) VALUES ('x') RETURNING *",
		"EMIT ASYNC INTO g (tn) VALUES ('x') RETURNING _seq + 1 AS n",
	} {
		if _, err := bindSettleSQL(t, sql, same); reasonOf(err) != reasons.InvalidRequest {
			t.Errorf("bind %q = %v, want INVALID_REQUEST", sql, err)
		}
	}
}

// RETURNING of EMIT ASYNC INTO reads _event_id, _ordering_key, _name,
// _headers, and the columns of the event when the statement runs, and
// _emitted_at and _caused_by at the commit.
func TestEmitAsyncReturningDefersTheValuesOfTheCommit(t *testing.T) {
	b, err := bindSettleSQL(t, "EMIT ASYNC INTO q (tn) VALUES ('x'), ('y') ORDERING KEY 'k' ON ROW ERROR SKIP RETURNING _event_id, _ordering_key, _name, _headers, tn, _emitted_at, _caused_by", tenant.Key{})
	if err != nil {
		t.Fatal(err)
	}
	e := b.Statement.(*Emit)
	if want := []bool{false, false, false, false, false, true, true}; !slices.Equal(e.Deferred, want) {
		t.Errorf("the items of RETURNING are deferred %v, want %v", e.Deferred, want)
	}
	if !e.RowIndexed || !e.OnRowErrorSkip || e.Stream.Kind != catalog.KindQueue {
		t.Errorf("the statement is row-indexed %v with ON ROW ERROR SKIP %v to the kind %v, want a row-indexed statement with it to a Queue", e.RowIndexed, e.OnRowErrorSkip, e.Stream.Kind)
	}
}
