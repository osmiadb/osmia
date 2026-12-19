package plan

import (
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// oneStream is a catalog with the namespace public, the Stream ev with
// TENANT KEY (tn) and the column typ, and the Stream gev without TENANT KEY
// with the column typ.
type oneStream struct{ s, g *catalog.Stream }

// newOneStream returns the catalog of oneStream.
func newOneStream() oneStream {
	ev := catalog.NewStream(40)
	ev.Schema = catalog.EventSchema{
		ColumnSchema: catalog.ColumnSchema{
			Columns:      []catalog.Column{{ID: 1, Name: "tn", Type: typestest.Tenant(types.Of(types.String))}, {ID: 2, Name: "typ", Type: types.Of(types.String)}},
			MaxColumnID:  2,
			TenantColumn: 1,
			TenantType:   typestest.TenantTypeID,
		},
	}
	gev := catalog.NewStream(41)
	gev.Schema = catalog.EventSchema{ColumnSchema: catalog.ColumnSchema{Columns: []catalog.Column{{ID: 1, Name: "typ", Type: types.Of(types.String)}}, MaxColumnID: 1}}
	return oneStream{s: ev, g: gev}
}

func (c oneStream) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	switch {
	case ns == catalog.NoNamespace && name == catalog.PublicName:
		return catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID}, true, nil
	case ns == catalog.PublicID && name == "ev":
		return c.s.Object(), true, nil
	case ns == catalog.PublicID && name == "gev":
		return c.g.Object(), true, nil
	}
	return catalog.NameTarget{}, false, nil
}

func (c oneStream) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	for _, d := range []catalog.Descriptor{c.s, c.g} {
		if d.Object().ID == id {
			return d, true, nil
		}
	}
	return nil, false, nil
}

// streamPageOf binds the paginated SELECT sql of the events of ev, as a
// Query with the tenant ID tn, and returns its plan.
func streamPageOf(t *testing.T, tn tenant.Key, sql string) (*PagePlan, error) {
	t.Helper()
	p, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	c := newOneStream()
	s, err := bind.Bind(p, bind.Catalog{Uses: c, Reads: c}, bind.Request{Scope: bind.ScopeOf(tn), Query: true, Paginated: true})
	if err != nil {
		return nil, err
	}
	return Build(s.Statement).(*Select).Page, nil
}

// A paginated SELECT of the events of a Stream reads them in the order of
// their keys when its ORDER BY, after seq that the bind adds, is seq alone,
// with tenant, which has one value in the read, before it. Each other ORDER
// BY reads every event. A read by seq keeps the bounds of emitted_at, which
// narrow it too.
func TestAPaginatedSelectOfAStreamReadsByKeyOnlyInTheOrderOfSeq(t *testing.T) {
	tn, err := tenant.Of(typestest.TenantTypeID, types.StringValue("acme"), "")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		sql        string
		order      KeyOrder
		seqKey     int
		timeBounds int
	}{
		{"SELECT typ FROM ev ORDER BY _seq", ForwardKeyOrder, 0, 0},
		{"SELECT typ FROM ev ORDER BY _seq DESC", ReverseKeyOrder, 0, 0},
		{"SELECT typ FROM ev ORDER BY tn DESC", ReverseKeyOrder, 1, 0},
		{"SELECT typ FROM ev ORDER BY tn, _seq DESC", ReverseKeyOrder, 1, 0},
		{"SELECT typ FROM ev ORDER BY _emitted_at", NoKeyOrder, 1, 0},
		{"SELECT typ FROM ev ORDER BY _seq, typ", NoKeyOrder, 0, 0},
		{"SELECT typ FROM ev WHERE _seq > 1 AND _emitted_at < NOW() AND _emitted_at >= NOW() ORDER BY _seq", ForwardKeyOrder, 0, 2},
		{"SELECT typ FROM ev WHERE _emitted_at < NOW() ORDER BY _seq", ForwardKeyOrder, 0, 0},
	} {
		p, err := streamPageOf(t, tn, c.sql)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		if p.Stream == nil || p.KeyOrder != c.order || p.Stream.SeqKey != c.seqKey || len(p.Stream.TimeLower)+len(p.Stream.TimeUpper) != c.timeBounds {
			t.Errorf("%s: the page plan reads %+v in the order %d, want the order %d, seq at %d, and %d bounds of emitted_at", c.sql, p.Stream, p.KeyOrder, c.order, c.seqKey, c.timeBounds)
		}
	}
}

// A paginated Query without a tenant of a Stream without TENANT KEY reads
// the events with no tenant.
func TestAPaginatedQueryOfAStreamWithoutATenantReadsTheEventsWithNoTenant(t *testing.T) {
	for _, sql := range []string{
		"SELECT typ FROM gev WHERE typ IS NULL ORDER BY _seq",
		"SELECT typ FROM gev WHERE _seq > 1 AND typ = 'acme' ORDER BY _seq",
		"SELECT typ FROM gev ORDER BY _seq",
	} {
		p, err := streamPageOf(t, tenant.Key{}, sql)
		if err != nil || p.Stream.Scan.Stream.Every || p.Stream.Scan.Stream.Tenant != (tenant.Key{}) {
			t.Errorf("%s: %+v, %v, want a read of the events with no tenant", sql, p, err)
		}
	}
}

// A paginated SELECT of scheduled_events() reads the scheduled events in the
// order of their keys when its ORDER BY, after seq that the bind adds, is
// visible_at and then seq in one direction, with tenant, which has one value
// in the read, anywhere. Each other ORDER BY reads every event, also ORDER
// BY seq. Bounds of visible_at narrow the read in the order of visible_at,
// also next to a term that the scan of the events takes, and bounds of
// emitted_at do not.
func TestAPaginatedSelectOfScheduledEventsReadsByKeyOnlyInTheOrderOfVisibleAt(t *testing.T) {
	tn, err := tenant.Of(typestest.TenantTypeID, types.StringValue("acme"), "")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		sql                string
		order              KeyOrder
		visibleKey, seqKey int
		timeBounds         int
	}{
		{"SELECT typ FROM scheduled_events(ev) ORDER BY _visible_at", ForwardKeyOrder, 0, 1, 0},
		{"SELECT typ FROM scheduled_events(ev) ORDER BY _visible_at DESC", ReverseKeyOrder, 0, 1, 0},
		{"SELECT typ FROM scheduled_events(ev) ORDER BY tn, _visible_at", ForwardKeyOrder, 1, 2, 0},
		{"SELECT typ FROM scheduled_events(ev) ORDER BY _visible_at DESC, tn DESC", ReverseKeyOrder, 0, 2, 0},
		{"SELECT typ FROM scheduled_events(ev) ORDER BY _visible_at DESC, tn", NoKeyOrder, 0, 2, 0},
		{"SELECT typ FROM scheduled_events(ev) ORDER BY _visible_at, _seq", ForwardKeyOrder, 0, 1, 0},
		{"SELECT typ FROM scheduled_events(ev) WHERE _emitted_at < NOW() AND _seq > 1 ORDER BY _visible_at", ForwardKeyOrder, 0, 1, 0},
		{"SELECT typ FROM scheduled_events(ev) ORDER BY _visible_at, _seq DESC", NoKeyOrder, 0, 1, 0},
		{"SELECT typ FROM scheduled_events(ev) ORDER BY _seq", NoKeyOrder, -1, 0, 0},
		{"SELECT typ FROM scheduled_events(ev) ORDER BY _visible_at, typ", NoKeyOrder, 0, 2, 0},
		{"SELECT typ FROM scheduled_events(ev) ORDER BY _emitted_at", NoKeyOrder, -1, 1, 0},
		{"SELECT typ FROM scheduled_events(ev) WHERE _visible_at >= $p1 ORDER BY _visible_at", ForwardKeyOrder, 0, 1, 1},
		{"SELECT typ FROM scheduled_events(ev) WHERE _seq > 1 AND _visible_at BETWEEN $p1 AND $p2 ORDER BY _visible_at DESC", ReverseKeyOrder, 0, 1, 2},
		{"SELECT typ FROM scheduled_events(ev) WHERE _name = 'n' AND _visible_at < $p1 ORDER BY _visible_at", ForwardKeyOrder, 0, 1, 1},
	} {
		p, err := streamPageOf(t, tn, c.sql)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		s := p.Stream
		if s == nil || !s.Scan.Scheduled || p.KeyOrder != c.order || s.VisibleKey != c.visibleKey || s.SeqKey != c.seqKey || len(s.TimeLower)+len(s.TimeUpper) != c.timeBounds {
			t.Errorf("%s: the page plan reads %+v in the order %d, want the scheduled events in the order %d, visible_at at %d, seq at %d, and %d bounds of visible_at", c.sql, s, p.KeyOrder, c.order, c.visibleKey, c.seqKey, c.timeBounds)
		}
	}
}

// A paginated Query of scheduled_events() without a tenant reads the
// scheduled events with no tenant, as a read of the visible events does.
func TestAPaginatedQueryOfScheduledEventsWithoutATenantReadsTheEventsWithNoTenant(t *testing.T) {
	for _, sql := range []string{
		"SELECT typ FROM scheduled_events(gev) WHERE typ IS NULL ORDER BY _visible_at",
		"SELECT typ FROM scheduled_events(gev) WHERE typ = 'acme' ORDER BY _name",
		"SELECT typ FROM scheduled_events(gev) ORDER BY _visible_at",
	} {
		p, err := streamPageOf(t, tenant.Key{}, sql)
		if err != nil || p.Stream.Scan.Stream.Every || p.Stream.Scan.Stream.Tenant != (tenant.Key{}) {
			t.Errorf("%s: %+v, %v, want a read of the scheduled events with no tenant", sql, p, err)
		}
	}
}

// A read of scheduled_events() narrows by _event_id and by _name with =, and
// by _seq, by _visible_at, and by _emitted_at with bounds, in that order of
// preference: a Query without a tenant reads the events with no tenant of a
// Stream without TENANT KEY, which those narrow, and a CROSS TENANT query
// reads every tenant of a Stream with TENANT KEY, which nothing narrows but
// a term that gives the column of TENANT KEY: then the read takes that
// tenant, which the other terms narrow. EXPLAIN shows it as a read of the
// Stream with the key VISIBLE_AT, apart from a read of the visible events,
// whose key is EVENT_SEQ. Its rows have the column _receipt after the
// system columns of the events.
func TestAReadOfScheduledEventsIsARowOfExplainWithItsOwnKey(t *testing.T) {
	for _, c := range []struct {
		sql       string
		index     catalog.EventIndex
		bounds    int
		key       bool
		tenant    bool
		width     int
		wantReads string
	}{
		{"SELECT * FROM scheduled_events(gev)", catalog.IndexVisibleAt, 0, false, false, 10, "STREAM public.gev VISIBLE_AT ()"},
		{"SELECT * FROM scheduled_events(public.gev) AS s WHERE s._seq > 1 AND s._emitted_at < NOW()", catalog.IndexEventSeq, 1, false, false, 10, "STREAM public.gev VISIBLE_AT (_seq)"},
		{"SELECT * FROM scheduled_events(gev) WHERE _emitted_at < NOW() AND typ IS NULL", catalog.IndexEmittedAt, 1, false, false, 10, "STREAM public.gev VISIBLE_AT (_emitted_at)"},
		{"SELECT * FROM scheduled_events(gev) WHERE _visible_at BETWEEN $p1 AND $p2 AND _emitted_at < NOW()", catalog.IndexVisibleAt, 2, false, false, 10, "STREAM public.gev VISIBLE_AT (_visible_at)"},
		{"SELECT * FROM scheduled_events(gev) WHERE _name = $p1 AND _seq > 1", catalog.IndexEventName, 0, true, false, 10, "STREAM public.gev VISIBLE_AT (_name)"},
		{"SELECT * FROM scheduled_events(gev) WHERE _event_id = $p1 AND _name = 'n'", catalog.IndexEventID, 0, true, false, 10, "STREAM public.gev VISIBLE_AT (_event_id)"},
		{"CROSS TENANT SELECT * FROM scheduled_events(ev) WHERE _seq > 1", catalog.IndexVisibleAt, 0, false, false, 11, "STREAM public.ev VISIBLE_AT ()"},
		{"CROSS TENANT SELECT * FROM scheduled_events(ev) WHERE _seq > 1 AND tn = 'a'", catalog.IndexEventSeq, 1, false, true, 11, "STREAM public.ev VISIBLE_AT (tn, _seq)"},
		{"SELECT * FROM gev WHERE _seq IN (SELECT _seq FROM scheduled_events(gev))", catalog.IndexVisibleAt, 0, false, false, 10, "STREAM public.gev EVENT_SEQ (); STREAM public.gev VISIBLE_AT ()"},
	} {
		p, perr := syntax.Parse(c.sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", c.sql, perr)
		}
		cat := newOneStream()
		s, err := bind.Bind(p, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{Query: true})
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		pl := Build(s.Statement)
		var scheduled *StreamScan
		for _, scan := range StreamScans(pl) {
			if scan.Scheduled {
				scheduled = scan
			}
		}
		if scheduled == nil || scheduled.Index != c.index || len(scheduled.Lower)+len(scheduled.Upper) != c.bounds || scheduled.Key.IsSome() != c.key || scheduled.Tenant.IsSome() != c.tenant || scheduled.Width() != c.width {
			t.Errorf("%s: the scan of the scheduled events is %+v, want the index %d, %d bounds, a key %t, a tenant %t, and %d columns", c.sql, scheduled, c.index, c.bounds, c.key, c.tenant, c.width)
		}
		if got := formatReads(Reads(pl)); got != c.wantReads {
			t.Errorf("Reads(%q) = %q, want %q", c.sql, got, c.wantReads)
		}
	}
}

// A read of the visible events of a Stream narrows by _seq, or else by
// _emitted_at, and a CROSS TENANT read of a Stream with TENANT KEY narrows
// to one tenant by a term that gives the column of TENANT KEY.
func TestAReadOfAStreamNarrowsByItsKeys(t *testing.T) {
	for _, c := range []struct {
		sql       string
		query     bool
		index     catalog.EventIndex
		bounds    int
		tenant    bool
		wantReads string
	}{
		{"SELECT * FROM gev WHERE _seq >= 2 AND _emitted_at < NOW()", false, catalog.IndexEventSeq, 1, false, "STREAM public.gev EVENT_SEQ (_seq)"},
		{"SELECT * FROM gev WHERE _emitted_at < NOW()", false, catalog.IndexEmittedAt, 1, false, "STREAM public.gev EVENT_SEQ (_emitted_at)"},
		{"SELECT * FROM gev WHERE typ = 'x'", false, catalog.IndexEventSeq, 0, false, "STREAM public.gev EVENT_SEQ ()"},
		{"CROSS TENANT SELECT * FROM ev WHERE _seq >= 2", true, catalog.IndexEventSeq, 0, false, "STREAM public.ev EVENT_SEQ ()"},
		{"CROSS TENANT SELECT * FROM ev WHERE tn = $p1 AND _seq >= 2", true, catalog.IndexEventSeq, 1, true, "STREAM public.ev EVENT_SEQ (tn, _seq)"},
	} {
		p, perr := syntax.Parse(c.sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", c.sql, perr)
		}
		cat := newOneStream()
		s, err := bind.Bind(p, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{Query: c.query})
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		pl := Build(s.Statement)
		scans := StreamScans(pl)
		if len(scans) != 1 || scans[0].Index != c.index || len(scans[0].Lower)+len(scans[0].Upper) != c.bounds || scans[0].Tenant.IsSome() != c.tenant {
			t.Errorf("%s: the scans are %+v, want the index %d, %d bounds, and a tenant %t", c.sql, scans, c.index, c.bounds, c.tenant)
		}
		if got := formatReads(Reads(pl)); got != c.wantReads {
			t.Errorf("Reads(%q) = %q, want %q", c.sql, got, c.wantReads)
		}
	}
}

func TestScheduledEventsAliasPreservesPathIdent(t *testing.T) {
	p, perr := syntax.Parse(`SELECT s._seq FROM scheduled_events(public.gev) AS s`)
	if perr != nil {
		t.Fatalf("parse: %v", perr)
	}
	cat := newOneStream()
	b, err := bind.Bind(p, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{Query: true})
	if err != nil {
		t.Fatalf("bind: %v", err)
	}
	reads := Reads(Build(b.Statement))
	if len(reads) != 1 || reads[0].Path != "s" || reads[0].PathIdent.String() != "s" {
		t.Fatalf("reads = %+v, want Path and PathIdent \"s\"", reads)
	}
}
