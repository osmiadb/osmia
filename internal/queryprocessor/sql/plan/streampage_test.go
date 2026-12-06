package plan

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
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
func streamPageOf(t *testing.T, tn tenant.ID, sql string) (*PagePlan, error) {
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
	return Build(s).(*Select).Page, nil
}

// A paginated SELECT of the events of a Stream reads them in the order of
// their keys when its ORDER BY, after seq that the bind adds, is seq alone,
// with tenant, which has one value in the read, before it. Each other ORDER
// BY reads every event. A read by seq keeps the bounds of emitted_at, which
// narrow it too.
func TestAPaginatedSelectOfAStreamReadsByKeyOnlyInTheOrderOfSeq(t *testing.T) {
	tn, err := tenant.Of(types.StringValue("acme"), "")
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

// A paginated Query without a tenant ID reads the events of one tenant only
// when a term of the outermost AND of its WHERE pins the tenant to a value
// that is fixed for the statement.
func TestAPaginatedQueryOfAStreamWithoutATenantPinsOne(t *testing.T) {
	for _, c := range []struct {
		sql    string
		pinned bool
	}{
		{"SELECT type FROM ev WHERE tenant IS NULL ORDER BY seq", true},
		{"SELECT type FROM ev WHERE seq > 1 AND tenant = 'acme' ORDER BY seq", true},
		{"SELECT type FROM ev WHERE 'acme' = tenant ORDER BY seq", true},
		{"SELECT type FROM ev ORDER BY seq", false},
		{"SELECT type FROM ev WHERE tenant = 'a' OR tenant = 'b' ORDER BY seq", false},
		{"SELECT type FROM ev WHERE tenant = type ORDER BY seq", false},
		{"SELECT type FROM ev WHERE tenant = CAST(uuidv7() AS STRING) ORDER BY seq", false},
		{"SELECT type FROM ev WHERE tenant IS NOT NULL ORDER BY seq", false},
	} {
		p, err := streamPageOf(t, tenant.ID{}, c.sql)
		if !c.pinned {
			if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.InvalidRequest {
				t.Errorf("%s: %v, want INVALID_REQUEST", c.sql, err)
			}
			continue
		}
		if err != nil || !p.Stream.Scan.Pinned {
			t.Errorf("%s: %+v, %v, want a read of one tenant", c.sql, p, err)
		}
	}
}
