package queryprocessor

import (
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// sharedDLQCatalog is a catalog with the SHARED table plans, the Stream
// linked whose LINK leads to plans, the Stream plain, and their Consumers
// cl and cp.
type sharedDLQCatalog map[string]catalog.Descriptor

func newSharedDLQCatalog() sharedDLQCatalog {
	plans := catalog.NewTable(10)
	plans.Shared = true
	linked := catalog.NewStream(20)
	linked.Schema.Links = []catalog.Link{{ID: 1, Name: "pl", TargetTable: 10, TargetSchema: "public", TargetName: "plans"}}
	return sharedDLQCatalog{
		"plans":  plans,
		"linked": linked,
		"plain":  catalog.NewStream(30),
		"cl":     &catalog.Consumer{ID: 21, Stream: 20},
		"cp":     &catalog.Consumer{ID: 31, Stream: 30},
	}
}

func (c sharedDLQCatalog) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	if ns == catalog.NoNamespace && name == catalog.PublicName {
		return catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID}, true, nil
	}
	d, ok := c[name]
	if ns != catalog.PublicID || !ok {
		return catalog.NameTarget{}, false, nil
	}
	return d.Object(), true, nil
}

func (c sharedDLQCatalog) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	for _, d := range c {
		if d.Object().ID == id {
			return d, true, nil
		}
	}
	return nil, false, nil
}

// An INSERT INTO dead_letters() and a REDRIVE reference a SHARED table, so
// that their request pins the snapshot of the SHARED tables, when their
// target has a LINK that leads to it, or when their source query, WHERE, or
// RETURNING names it.
func TestAStatementOnADLQReferencesTheSharedTablesThatItCanRead(t *testing.T) {
	c := newSharedDLQCatalog()
	for _, x := range []struct {
		sql  string
		want bool
	}{
		{"INSERT INTO dead_letters(cl) (a) VALUES (1)", true},
		{"INSERT INTO dead_letters(cp) (a) VALUES (1)", false},
		{"INSERT INTO dead_letters(cp) (a) SELECT id FROM plans", true},
		{"INSERT INTO dead_letters(cp) (a) VALUES ((SELECT max(id) FROM plans))", true},
		{"INSERT INTO dead_letters(cp) (a) VALUES (1) RETURNING (SELECT max(id) FROM plans)", true},
		{"REDRIVE FROM dead_letters(cl)", true},
		{"REDRIVE FROM dead_letters(public.cl) AS d LIMIT 1", true},
		{"REDRIVE FROM dead_letters(cp)", false},
		{"REDRIVE FROM dead_letters(cp) WHERE a IN (SELECT id FROM plans)", true},
		{"REDRIVE FROM dead_letters(cp) RETURNING (SELECT max(id) FROM plans)", true},
		{"REDRIVE FROM dead_letters(cp) LIMIT (SELECT count(*) FROM plans)", true},
	} {
		p, perr := syntax.Parse(x.sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", x.sql, perr)
		}
		got, err := walkStmtForShared(p.Statement, c)
		if err != nil || got != x.want {
			t.Errorf("walkStmtForShared(%q) = %v, %v, want %v", x.sql, got, err, x.want)
		}
	}
}
