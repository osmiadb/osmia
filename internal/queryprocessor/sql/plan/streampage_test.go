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

// oneStream is a catalog with the namespace public and the Stream ev.
type oneStream struct{ s *catalog.Stream }

func (c oneStream) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	switch {
	case ns == catalog.NoNamespace && name == catalog.PublicName:
		return catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID}, true, nil
	case ns == catalog.PublicID && name == "ev":
		return c.s.Object(), true, nil
	}
	return catalog.NameTarget{}, false, nil
}

func (c oneStream) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	if id == c.s.ID {
		return c.s, true, nil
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
	c := oneStream{catalog.NewStream(40)}
	s, err := bind.Bind(p, bind.Catalog{Uses: c, Reads: c}, bind.Request{Tenant: tn, Query: true, Paginated: true})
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
		{"SELECT type FROM ev ORDER BY seq", ForwardKeyOrder, 0, 0},
		{"SELECT type FROM ev ORDER BY seq DESC", ReverseKeyOrder, 0, 0},
		{"SELECT type FROM ev ORDER BY tenant DESC", ReverseKeyOrder, 1, 0},
		{"SELECT type FROM ev ORDER BY tenant, seq DESC", ReverseKeyOrder, 1, 0},
		{"SELECT type FROM ev ORDER BY emitted_at", NoKeyOrder, 1, 0},
		{"SELECT type FROM ev ORDER BY seq, type", NoKeyOrder, 0, 0},
		{"SELECT type FROM ev WHERE seq > 1 AND emitted_at < NOW() AND emitted_at >= NOW() ORDER BY seq", ForwardKeyOrder, 0, 2},
		{"SELECT type FROM ev WHERE emitted_at < NOW() ORDER BY seq", ForwardKeyOrder, 0, 0},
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

// A paginated Query without a tenant reads the events with no tenant,
// whatever its WHERE says of the tenant: no term narrows the read to the
// events of one tenant.
func TestAPaginatedQueryOfAStreamWithoutATenantReadsTheEventsWithNoTenant(t *testing.T) {
	for _, sql := range []string{
		"SELECT type FROM ev WHERE tenant IS NULL ORDER BY seq",
		"SELECT type FROM ev WHERE seq > 1 AND tenant = 'acme' ORDER BY seq",
		"SELECT type FROM ev ORDER BY seq",
		"SELECT type FROM ev WHERE tenant = type ORDER BY seq",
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
// BY seq. Bounds of emitted_at do not narrow the read in the order of
// visible_at.
func TestAPaginatedSelectOfScheduledEventsReadsByKeyOnlyInTheOrderOfVisibleAt(t *testing.T) {
	tn, err := tenant.Of(typestest.TenantTypeID, types.StringValue("acme"), "")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		sql                string
		order              KeyOrder
		visibleKey, seqKey int
	}{
		{"SELECT type FROM scheduled_events(ev) ORDER BY visible_at", ForwardKeyOrder, 0, 1},
		{"SELECT type FROM scheduled_events(ev) ORDER BY visible_at DESC", ReverseKeyOrder, 0, 1},
		{"SELECT type FROM scheduled_events(ev) ORDER BY tenant, visible_at", ForwardKeyOrder, 1, 2},
		{"SELECT type FROM scheduled_events(ev) ORDER BY visible_at DESC, tenant DESC", ReverseKeyOrder, 0, 2},
		{"SELECT type FROM scheduled_events(ev) ORDER BY visible_at DESC, tenant", NoKeyOrder, 0, 2},
		{"SELECT type FROM scheduled_events(ev) ORDER BY visible_at, seq", ForwardKeyOrder, 0, 1},
		{"SELECT type FROM scheduled_events(ev) WHERE emitted_at < NOW() AND seq > 1 ORDER BY visible_at", ForwardKeyOrder, 0, 1},
		{"SELECT type FROM scheduled_events(ev) ORDER BY visible_at, seq DESC", NoKeyOrder, 0, 1},
		{"SELECT type FROM scheduled_events(ev) ORDER BY seq", NoKeyOrder, -1, 0},
		{"SELECT type FROM scheduled_events(ev) ORDER BY visible_at, type", NoKeyOrder, 0, 2},
		{"SELECT type FROM scheduled_events(ev) ORDER BY emitted_at", NoKeyOrder, -1, 1},
	} {
		p, err := streamPageOf(t, tn, c.sql)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		s := p.Stream
		if s == nil || !s.Scan.Scheduled || p.KeyOrder != c.order || s.VisibleKey != c.visibleKey || s.SeqKey != c.seqKey || len(s.TimeLower)+len(s.TimeUpper) != 0 {
			t.Errorf("%s: the page plan reads %+v in the order %d, want the scheduled events in the order %d, visible_at at %d, seq at %d, and no bound of emitted_at", c.sql, s, p.KeyOrder, c.order, c.visibleKey, c.seqKey)
		}
	}
}

// A paginated Query of scheduled_events() without a tenant reads the
// scheduled events with no tenant, as a read of the visible events does.
func TestAPaginatedQueryOfScheduledEventsWithoutATenantReadsTheEventsWithNoTenant(t *testing.T) {
	for _, sql := range []string{
		"SELECT type FROM scheduled_events(ev) WHERE tenant IS NULL ORDER BY visible_at",
		"SELECT type FROM scheduled_events(ev) WHERE tenant = 'acme' ORDER BY name",
		"SELECT type FROM scheduled_events(ev) ORDER BY visible_at",
	} {
		p, err := streamPageOf(t, tenant.Key{}, sql)
		if err != nil || p.Stream.Scan.Stream.Every || p.Stream.Scan.Stream.Tenant != (tenant.Key{}) {
			t.Errorf("%s: %+v, %v, want a read of the scheduled events with no tenant", sql, p, err)
		}
	}
}

// A read of scheduled_events() narrows by seq and by emitted_at as a read
// of the Stream does: a Query without a tenant reads the events with no
// tenant, which seq and emitted_at narrow, and a CROSS TENANT query reads
// every tenant, which nothing narrows. EXPLAIN shows it as a read of the
// Stream with the key VISIBLE_AT, apart from a read of the visible events,
// whose key is EVENT_SEQ. Its rows have the column receipt after the
// columns of the events.
func TestAReadOfScheduledEventsIsARowOfExplainWithItsOwnKey(t *testing.T) {
	for _, c := range []struct {
		sql       string
		byTime    bool
		bounds    int
		wantReads string
	}{
		{"SELECT * FROM scheduled_events(ev)", false, 0, "STREAM public.ev VISIBLE_AT ()"},
		{"SELECT * FROM scheduled_events(public.ev) AS s WHERE s.seq > 1 AND s.emitted_at < NOW()", false, 1, "STREAM public.ev VISIBLE_AT (seq)"},
		{"SELECT * FROM scheduled_events(public.ev) AS s WHERE s.seq > 1 AND s.emitted_at < NOW() AND s.tenant = 'a'", false, 1, "STREAM public.ev VISIBLE_AT (seq)"},
		{"SELECT * FROM scheduled_events(ev) WHERE emitted_at < NOW() AND tenant IS NULL", true, 1, "STREAM public.ev VISIBLE_AT (emitted_at)"},
		{"CROSS TENANT SELECT * FROM scheduled_events(ev) WHERE seq > 1 AND tenant = 'a'", false, 0, "STREAM public.ev VISIBLE_AT ()"},
		{"SELECT * FROM ev WHERE seq IN (SELECT seq FROM scheduled_events(ev))", false, 0, "STREAM public.ev EVENT_SEQ (); STREAM public.ev VISIBLE_AT ()"},
	} {
		p, perr := syntax.Parse(c.sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", c.sql, perr)
		}
		cat := oneStream{catalog.NewStream(40)}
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
		if scheduled == nil || scheduled.ByTime != c.byTime || len(scheduled.Lower)+len(scheduled.Upper) != c.bounds || scheduled.Width() != 11 {
			t.Errorf("%s: the scan of the scheduled events is %+v, want by time %v, %d bounds, and 11 columns", c.sql, scheduled, c.byTime, c.bounds)
		}
		if got := formatReads(Reads(pl)); got != c.wantReads {
			t.Errorf("Reads(%q) = %q, want %q", c.sql, got, c.wantReads)
		}
	}
}
