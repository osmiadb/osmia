package plan

import (
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

type oneEvent struct{ e, g *catalog.Event }

func newOneEvent() oneEvent {
	te := catalog.NewEvent(60)
	te.Columns = []catalog.Column{
		{ID: 1, Name: "tn", Type: typestest.Tenant(types.Of(types.String)), Stage: catalog.StagePublic},
		{ID: 2, Name: "typ", Type: types.Of(types.String), Stage: catalog.StagePublic},
	}
	te.MaxColumnID = 2
	te.TenantKey = opt.Some(catalog.TenantKeySpec{Column: 1, Type: typestest.TenantTypeID})

	ge := catalog.NewEvent(61)
	ge.Columns = []catalog.Column{
		{ID: 1, Name: "typ", Type: types.Of(types.String), Stage: catalog.StagePublic},
	}
	ge.MaxColumnID = 1
	return oneEvent{e: te, g: ge}
}

func (c oneEvent) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	switch {
	case ns == catalog.NoNamespace && name == catalog.PublicName:
		return catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID}, true, nil
	case ns == catalog.PublicID && name == "ev":
		return c.e.Object(), true, nil
	case ns == catalog.PublicID && name == "gev":
		return c.g.Object(), true, nil
	}
	return catalog.NameTarget{}, false, nil
}

func (c oneEvent) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	switch id {
	case c.e.ID:
		return c.e, true, nil
	case c.g.ID:
		return c.g, true, nil
	}
	return nil, false, nil
}

func TestEventScanNarrowingAndExplain(t *testing.T) {
	cat := newOneEvent()
	for _, tc := range []struct {
		sql       string
		query     bool
		index     catalog.EventIndex
		bounds    int
		tenant    bool
		wantReads string
		wantScope string
	}{
		{"SELECT * FROM gev WHERE _seq >= 2 AND _emitted_at < NOW()", false, catalog.IndexEventSeq, 1, false, "EVENT public.gev EVENT_SEQ (_seq)", "RANGE"},
		{"SELECT * FROM gev WHERE _emitted_at < NOW()", false, catalog.IndexEmittedAt, 1, false, "EVENT public.gev EVENT_SEQ (_emitted_at)", "RANGE"},
		{"SELECT * FROM gev WHERE typ = 'x'", false, catalog.IndexEventSeq, 0, false, "EVENT public.gev EVENT_SEQ ()", "FULL"},
		{"CROSS TENANT SELECT * FROM ev WHERE _seq >= 2", true, catalog.IndexEventSeq, 0, false, "EVENT public.ev EVENT_SEQ ()", "FULL"},
		{"CROSS TENANT SELECT * FROM ev WHERE tn = $p1 AND _seq >= 2", true, catalog.IndexEventSeq, 1, true, "EVENT public.ev EVENT_SEQ (tn, _seq)", "RANGE"},
	} {
		p, perr := syntax.Parse(tc.sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", tc.sql, perr)
		}
		b, err := bind.Bind(p, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{Query: tc.query})
		if err != nil {
			t.Fatalf("bind %q: %v", tc.sql, err)
		}
		pl := Build(b.Statement)
		scans := EventScans(pl)
		if len(scans) != 1 || scans[0].Index != tc.index || len(scans[0].Lower)+len(scans[0].Upper) != tc.bounds || scans[0].Tenant.IsSome() != tc.tenant {
			t.Fatalf("%q: scan = %+v, want index=%d bounds=%d tenant=%v", tc.sql, scans, tc.index, tc.bounds, tc.tenant)
		}
		reads := Reads(pl)
		if got := formatReads(reads); got != tc.wantReads {
			t.Errorf("%q: reads = %q, want %q", tc.sql, got, tc.wantReads)
		}
		if got := reads[0].ReadScope(); got != tc.wantScope {
			t.Errorf("%q: read_scope = %q, want %q", tc.sql, got, tc.wantScope)
		}
	}
}

func TestEventPageOrderAndTimeBounds(t *testing.T) {
	cat := newOneEvent()
	tn, err := tenant.Of(typestest.TenantTypeID, types.StringValue("acme"), "")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		sql        string
		order      KeyOrder
		seqKey     int
		timeBounds int
		keyOrdered bool
	}{
		{"SELECT typ FROM ev ORDER BY _seq", ForwardKeyOrder, 0, 0, true},
		{"SELECT typ FROM ev ORDER BY _seq DESC", ReverseKeyOrder, 0, 0, true},
		{"SELECT typ FROM ev ORDER BY tn, _seq DESC", ReverseKeyOrder, 1, 0, true},
		{"SELECT typ FROM ev ORDER BY _emitted_at", NoKeyOrder, 1, 0, false},
		{"SELECT typ FROM ev WHERE _seq > 1 AND _emitted_at >= NOW() AND _emitted_at < NOW() ORDER BY _seq", ForwardKeyOrder, 0, 2, true},
		{"SELECT typ FROM ev WHERE _emitted_at < NOW() ORDER BY _seq", ForwardKeyOrder, 0, 0, true},
	} {
		p, perr := syntax.Parse(tc.sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", tc.sql, perr)
		}
		b, err := bind.Bind(p, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{Scope: bind.ScopeOf(tn), Query: true, Paginated: true})
		if err != nil {
			t.Fatalf("bind %q: %v", tc.sql, err)
		}
		pl := Build(b.Statement).(*Select)
		pp := pl.Page
		if pp.Event == nil || pp.KeyOrder != tc.order || pp.Event.SeqKey != tc.seqKey || len(pp.Event.TimeLower)+len(pp.Event.TimeUpper) != tc.timeBounds {
			t.Fatalf("%q: page = %+v keyOrder=%d, want order=%d seqKey=%d timeBounds=%d", tc.sql, pp.Event, pp.KeyOrder, tc.order, tc.seqKey, tc.timeBounds)
		}
		reads := Reads(pl)
		wantOrder := HeapPage
		if tc.keyOrdered {
			wantOrder = KeyOrderedPage
		}
		if len(reads) != 1 || reads[0].Order != wantOrder {
			t.Errorf("%q: reads[0].Order = %v, want %v", tc.sql, reads[0].Order, wantOrder)
		}
	}
}
