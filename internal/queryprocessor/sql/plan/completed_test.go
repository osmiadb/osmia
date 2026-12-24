package plan

import (
	"errors"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

func completedPlanOf(t *testing.T, sql string, readOnly, paginated bool) (*Select, error) {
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

func TestCompletedEventsExplainAndRangeNarrowing(t *testing.T) {
	for _, tc := range []struct {
		where string
		cols  []string
		hasID bool
		lo    int
		hi    int
	}{
		{"", nil, false, 0, 0},
		{"WHERE _event_id = UUID '0195f0d2-1234-7000-8000-000000000001'", []string{"_event_id"}, true, 0, 0},
		{"WHERE _completed_at >= TIMESTAMP '2026-01-01T00:00:00Z' AND _completed_at < TIMESTAMP '2026-01-02T00:00:00Z'", []string{"_completed_at"}, false, 1, 1},
		{"WHERE _event_id = UUID '0195f0d2-1234-7000-8000-000000000001' AND _completed_at >= TIMESTAMP '2026-01-01T00:00:00Z'", []string{"_event_id", "_completed_at"}, true, 1, 0},
		{"WHERE _deliver_count > 1", nil, false, 0, 0},
	} {
		sql := "SELECT _event_id, _seq, _completed_at, _outcome, _deliver_count, _defer_count, _redrive_count, _last_error, tn FROM completed_events(w) " + tc.where
		sel, err := completedPlanOf(t, sql, true, false)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		scans := CompletedScans(sel)
		if len(scans) != 1 {
			t.Fatalf("%s: got %d CompletedScans, want 1", sql, len(scans))
		}
		rn := scans[0].ReadName()
		if rn.ObjectType != catalog.ObjectConsumer || rn.KeyType != catalog.KeyTypeCompletedAt || rn.KeyName != "" || !slices.Equal(rn.RangeColumns, tc.cols) {
			t.Errorf("%s: ReadName = %+v, want CONSUMER/COMPLETED_AT/empty/%v", sql, rn, tc.cols)
		}
		if scans[0].Keys.EventID.IsSome() != tc.hasID || len(scans[0].Keys.Lower) != tc.lo || len(scans[0].Keys.Upper) != tc.hi {
			t.Errorf("%s: keys = %+v, want hasID=%v lo=%d hi=%d", sql, scans[0].Keys, tc.hasID, tc.lo, tc.hi)
		}
		if scans[0].Width() != 9 {
			t.Errorf("%s: width = %d, want 9", sql, scans[0].Width())
		}
	}
}

func TestCompletedEventsPaginationKeyOrder(t *testing.T) {
	for _, tc := range []struct {
		sql   string
		order KeyOrder
		key   opt.Val[CompletedKeyOrder]
	}{
		{"SELECT _seq FROM completed_events(w) ORDER BY _completed_at", ForwardKeyOrder, opt.Some(CompletedKeyOrder{AtKey: 0, IDKey: 1})},
		{"SELECT _seq FROM completed_events(w) ORDER BY _completed_at DESC", ReverseKeyOrder, opt.Some(CompletedKeyOrder{AtKey: 0, IDKey: 1})},
		{"SELECT _seq FROM completed_events(w) ORDER BY _completed_at ASC, _event_id ASC", ForwardKeyOrder, opt.Some(CompletedKeyOrder{AtKey: 0, IDKey: 1})},
		{"SELECT _seq FROM completed_events(w) ORDER BY _completed_at DESC, _event_id DESC", ReverseKeyOrder, opt.Some(CompletedKeyOrder{AtKey: 0, IDKey: 1})},
		{"SELECT _seq FROM completed_events(w) ORDER BY tn, _completed_at ASC", ForwardKeyOrder, opt.Some(CompletedKeyOrder{AtKey: 1, IDKey: 2})},
		{"SELECT _seq FROM completed_events(w) ORDER BY tn DESC, _completed_at DESC", ReverseKeyOrder, opt.Some(CompletedKeyOrder{AtKey: 1, IDKey: 2})},
		{"SELECT _seq FROM completed_events(w) ORDER BY _completed_at ASC, _event_id DESC", NoKeyOrder, opt.None[CompletedKeyOrder]()},
		{"SELECT _seq FROM completed_events(w) ORDER BY _event_id ASC", NoKeyOrder, opt.None[CompletedKeyOrder]()},
		{"SELECT _seq FROM completed_events(w) ORDER BY _deliver_count DESC", NoKeyOrder, opt.None[CompletedKeyOrder]()},
	} {
		sel, err := completedPlanOf(t, tc.sql, true, true)
		if err != nil {
			t.Fatalf("%s: %v", tc.sql, err)
		}
		p := sel.Page
		if cp := p.Completed; cp == nil || p.KeyOrder != tc.order || cp.Key != tc.key {
			t.Errorf("%s: page=(%+v, order=%d), want order=%d key=%v", tc.sql, cp, p.KeyOrder, tc.order, tc.key)
		}
	}
}

func TestCompletedEventsCrossTenantExplainNarrowsTenant(t *testing.T) {
	p, perr := syntax.Parse("CROSS TENANT SELECT _seq FROM completed_events(w) WHERE tn = 'acme'")
	if perr != nil {
		t.Fatal(perr)
	}
	c := newOneConsumer()
	s, err := bind.Bind(p, bind.Catalog{Uses: c, Reads: c}, bind.Request{Query: true, ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	sel := Build(s.Statement).(*Select)
	scans := CompletedScans(sel)
	if len(scans) != 1 {
		t.Fatalf("got %d CompletedScans, want 1", len(scans))
	}
	if !scans[0].Keys.Tenant.IsSome() {
		t.Fatalf("expected Keys.Tenant to be set, got %+v", scans[0].Keys)
	}
	rn := scans[0].ReadName()
	if !slices.Equal(rn.RangeColumns, []string{"tn"}) {
		t.Fatalf("range_columns = %v, want [tn]", rn.RangeColumns)
	}
}

func TestCompletedEventsUnknownColumnReportsCanonicalObjectName(t *testing.T) {
	for _, sql := range []string{
		"SELECT nope FROM completed_events(w) AS x",
		"SELECT x.nope FROM completed_events(w) AS x",
	} {
		_, err := completedPlanOf(t, sql, true, false)
		e, ok := errors.AsType[*dberr.Error](err)
		if !ok || e.Reason() != reasons.ObjectNotFound {
			t.Fatalf("%s: err = %v, want OBJECT_NOT_FOUND", sql, err)
		}
		if got, ok := e.Value(reasons.MetadataObjectType); !ok || got != catalog.ObjectColumn {
			t.Errorf("%s: objectType = (%q, %v), want %q", sql, got, ok, catalog.ObjectColumn)
		}
		if got, ok := e.Value(reasons.MetadataObjectName); !ok || got != "public.w.nope" {
			t.Errorf("%s: objectName = (%q, %v), want %q", sql, got, ok, "public.w.nope")
		}
	}
}

func TestCompletedEventsReadOnlyAndTargetKinds(t *testing.T) {
	for _, sql := range []string{
		"SELECT _seq FROM completed_events(w)",
		"SELECT _seq FROM ev WHERE _seq IN (SELECT _seq FROM completed_events(w))",
		"WITH c AS (SELECT _seq FROM completed_events(w)) SELECT _seq FROM c",
	} {
		if _, err := completedPlanOf(t, sql, false, false); !isReason(err, reasons.InvalidRequest) {
			t.Errorf("%s in writable request = %v, want INVALID_REQUEST", sql, err)
		}
		if _, err := completedPlanOf(t, sql, true, false); err != nil {
			t.Errorf("%s in read-only request = %v, want plan", sql, err)
		}
	}
	// Stream argument must fail with INVALID_REQUEST, missing with OBJECT_NOT_FOUND.
	if _, err := completedPlanOf(t, "SELECT _seq FROM completed_events(ev)", true, false); !isReason(err, reasons.InvalidRequest) {
		t.Errorf("completed_events(stream) = %v, want INVALID_REQUEST", err)
	}
	if _, err := completedPlanOf(t, "SELECT _seq FROM completed_events(missing)", true, false); !isReason(err, reasons.ObjectNotFound) {
		t.Errorf("completed_events(missing) = %v, want OBJECT_NOT_FOUND", err)
	}
}

func isReason(err error, want reasons.Error) bool {
	e, ok := errors.AsType[*dberr.Error](err)
	return ok && e.Reason() == want
}
