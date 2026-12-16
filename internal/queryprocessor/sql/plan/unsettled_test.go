package plan

import (
	"errors"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// unsettledPlanOf binds sql, which reads unsettled_events(w), as a Query
// with the tenant ID of acme, paginated when paginated is true, and returns
// its plan.
func unsettledPlanOf(t *testing.T, sql string, readOnly, paginated bool) (*Select, error) {
	t.Helper()
	tn, err := tenant.Of(typestest.TenantTypeID, types.StringValue("acme"), "")
	if err != nil {
		t.Fatal(err)
	}
	p, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	c := newOneConsumer()
	s, err := bind.Bind(p, bind.Catalog{Uses: c, Reads: c}, bind.Request{Scope: bind.ScopeOf(tn), Query: readOnly, ReadOnly: readOnly, Paginated: paginated})
	if err != nil {
		return nil, err
	}
	return Build(s.Statement).(*Select), nil
}

// The terms of WHERE choose the key of a read of unsettled_events() from
// the text alone: ORDERING_KEY first, then DELIVERY_STATE, then EVENT_SEQ.
// A read by state takes no event that waits for a delivery only when a
// literal, _state != 'PENDING', or a term of _due_at says so: a parameter
// can be 'PENDING'.
func TestTheTermsOfWhereChooseTheKeyOfUnsettledEvents(t *testing.T) {
	for _, c := range []struct {
		where     string
		keyType   string
		inProcess bool
		cols      []string
	}{
		{"", catalog.KeyTypeEventSeq, false, nil},
		{"WHERE _seq >= $a AND typ = 'x'", catalog.KeyTypeEventSeq, false, []string{"_seq"}},
		{"WHERE _state <> 'INFLIGHT' OR _seq = 1", catalog.KeyTypeEventSeq, false, nil},
		{"WHERE _ordering_key = $k AND _state = 'INFLIGHT'", catalog.KeyTypeOrderingKey, false, []string{"_ordering_key"}},
		{"WHERE has($keys, _ordering_key) AND _seq < 3", catalog.KeyTypeOrderingKey, false, []string{"_ordering_key", "_seq"}},
		{"WHERE _state IN ('INFLIGHT', 'DEFERRED')", catalog.KeyTypeDeliveryState, true, []string{"_state"}},
		{"WHERE _state IN ('INFLIGHT', 'PENDING')", catalog.KeyTypeDeliveryState, false, []string{"_state"}},
		{"WHERE _state = $s", catalog.KeyTypeDeliveryState, false, []string{"_state"}},
		{"WHERE _state IN ('INFLIGHT', $s)", catalog.KeyTypeDeliveryState, false, []string{"_state"}},
		{"WHERE has(ARRAY['INFLIGHT'], _state)", catalog.KeyTypeDeliveryState, false, []string{"_state"}},
		{"WHERE _state != 'PENDING'", catalog.KeyTypeDeliveryState, true, []string{"_state"}},
		{"WHERE _state != $s", catalog.KeyTypeEventSeq, false, nil},
		{"WHERE _due_at >= NOW() AND _seq = 2", catalog.KeyTypeDeliveryState, true, []string{"_due_at", "_seq"}},
		{"WHERE _state = $s AND _due_at < NOW()", catalog.KeyTypeDeliveryState, true, []string{"_state", "_due_at"}},
	} {
		sql := "SELECT typ FROM unsettled_events(w) " + c.where
		sel, err := unsettledPlanOf(t, sql, true, false)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		scans := UnsettledScans(sel)
		if len(scans) != 1 {
			t.Fatalf("%s: the plan has %d reads of the unsettled events, want 1", sql, len(scans))
		}
		k := scans[0].Keys
		n := scans[0].ReadName()
		if k.KeyType != c.keyType || k.InProcess != c.inProcess || n.KeyType != c.keyType || !slices.Equal(n.RangeColumns, c.cols) || n.ObjectType != catalog.ObjectConsumer {
			t.Errorf("%s: the read has the key %s, in process %v, and the range %v, want %s, %v, and %v", sql, k.KeyType, k.InProcess, n.RangeColumns, c.keyType, c.inProcess, c.cols)
		}
	}
}

// A paginated SELECT of unsettled_events() reads in the order of its keys
// for ORDER BY _seq, except by several ordering keys, and for ORDER BY
// _due_at of a read that takes no event that waits for a delivery.
func TestAPaginatedSelectOfUnsettledEventsReadsByKeyInTheOrderOfItsIndex(t *testing.T) {
	for _, c := range []struct {
		sql    string
		order  KeyOrder
		byDue  bool
		seqKey int
		dueKey int
	}{
		{"SELECT typ FROM unsettled_events(w) ORDER BY _seq", ForwardKeyOrder, false, 0, -1},
		{"SELECT typ FROM unsettled_events(w) ORDER BY tn, _seq DESC", ReverseKeyOrder, false, 1, -1},
		{"SELECT typ FROM unsettled_events(w) WHERE _ordering_key = 'k' ORDER BY _seq", ForwardKeyOrder, false, 0, -1},
		{"SELECT typ FROM unsettled_events(w) WHERE _ordering_key IN ('k', 'j') ORDER BY _seq", NoKeyOrder, false, 0, -1},
		{"SELECT typ FROM unsettled_events(w) WHERE _state = 'PENDING' ORDER BY _seq", ForwardKeyOrder, false, 0, -1},
		{"SELECT typ FROM unsettled_events(w) WHERE _state != 'PENDING' ORDER BY _due_at DESC", ReverseKeyOrder, true, 1, 0},
		{"SELECT typ FROM unsettled_events(w) WHERE _state != 'PENDING' ORDER BY _due_at, _seq DESC", NoKeyOrder, false, 1, 0},
		{"SELECT typ FROM unsettled_events(w) WHERE _state = $s ORDER BY _due_at", NoKeyOrder, false, 1, 0},
		{"SELECT typ FROM unsettled_events(w) ORDER BY _due_at", NoKeyOrder, false, 1, 0},
		{"SELECT typ FROM unsettled_events(w) ORDER BY typ", NoKeyOrder, false, 1, -1},
	} {
		sel, err := unsettledPlanOf(t, c.sql, true, true)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		p := sel.Page
		if u := p.Unsettled; u == nil || p.KeyOrder != c.order || u.ByDue != c.byDue || u.SeqKey != c.seqKey || u.DueKey != c.dueKey {
			t.Errorf("%s: the page reads %+v in the order %d, want the order %d, by due %v, _seq at %d, and _due_at at %d", c.sql, u, p.KeyOrder, c.order, c.byDue, c.seqKey, c.dueKey)
		}
	}
}

// Only a request that commits nothing reads unsettled_events(), also in a
// subquery or a WITH: another fails with INVALID_REQUEST.
func TestOnlyAReadOnlyRequestReadsUnsettledEvents(t *testing.T) {
	for _, sql := range []string{
		"SELECT typ FROM unsettled_events(w)",
		"SELECT typ FROM ev WHERE _seq IN (SELECT _seq FROM unsettled_events(w))",
		"WITH u AS (SELECT typ FROM unsettled_events(w)) SELECT typ FROM u",
	} {
		_, err := unsettledPlanOf(t, sql, false, false)
		if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.InvalidRequest {
			t.Errorf("%s in a request that may write = %v, want INVALID_REQUEST", sql, err)
		}
		if _, err := unsettledPlanOf(t, sql, true, false); err != nil {
			t.Errorf("%s in a read-only request = %v, want its plan", sql, err)
		}
	}
}
