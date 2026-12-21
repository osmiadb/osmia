package queryprocessor

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// sharedDLQCatalog is a catalog with the SHARED table plans, the Stream
// linked whose LINK pl points to plans, the Stream plain, and their
// Consumers cl and cp. It also has the table tasks with the LINK plan to
// plans and the LINK proj to the table projects, whose LINK tier points to
// plans, and the table glob with the ENFORCED link ep to plans.
type sharedDLQCatalog map[string]catalog.Descriptor

func newSharedDLQCatalog() sharedDLQCatalog {
	plans := catalog.NewTable(10)
	plans.Shared = true
	linked := catalog.NewStream(20)
	linked.Schema.Links = []catalog.Link{{ID: 1, Name: "pl", TargetTable: 10, TargetSchema: "public", TargetName: "plans"}}
	tasks := catalog.NewTable(40)
	tasks.Links = []catalog.Link{
		{ID: 1, Name: "plan", TargetTable: 10, TargetSchema: "public", TargetName: "plans"},
		{ID: 2, Name: "proj", TargetTable: 50, TargetSchema: "public", TargetName: "projects"},
	}
	projects := catalog.NewTable(50)
	projects.Links = []catalog.Link{{ID: 1, Name: "tier", TargetTable: 10, TargetSchema: "public", TargetName: "plans"}}
	glob := catalog.NewTable(60)
	glob.Links = []catalog.Link{{ID: 1, Name: "ep", TargetTable: 10, TargetSchema: "public", TargetName: "plans", Enforced: true}}
	return sharedDLQCatalog{
		"plans":    plans,
		"linked":   linked,
		"plain":    catalog.NewStream(30),
		"cl":       &catalog.Consumer{ID: 21, Stream: 20},
		"cp":       &catalog.Consumer{ID: 31, Stream: 30},
		"tasks":    tasks,
		"projects": projects,
		"glob":     glob,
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
// that their request pins the snapshot of the SHARED tables, when they
// follow a LINK of their target that leads to it, or when their source
// query, WHERE, or RETURNING names it. A LINK that they do not follow reads
// nothing.
func TestAStatementOnADLQReferencesTheSharedTablesThatItCanRead(t *testing.T) {
	c := newSharedDLQCatalog()
	for _, x := range []struct {
		sql  string
		want bool
	}{
		{"INSERT INTO dead_letters(cl) (a) VALUES (1)", false},
		{"INSERT INTO dead_letters(cl) (a) VALUES (1) RETURNING pl.lim", true},
		{"INSERT INTO dead_letters(cp) (a) VALUES (1)", false},
		{"INSERT INTO dead_letters(cp) (a) SELECT id FROM plans", true},
		{"INSERT INTO dead_letters(cp) (a) VALUES ((SELECT max(id) FROM plans))", true},
		{"INSERT INTO dead_letters(cp) (a) VALUES (1) RETURNING (SELECT max(id) FROM plans)", true},
		{"REDRIVE FROM dead_letters(cl)", false},
		{"REDRIVE FROM dead_letters(public.cl) AS d LIMIT 1", false},
		{"REDRIVE FROM dead_letters(public.cl) AS d WHERE d.pl.lim > 1", true},
		{"DELETE FROM dead_letters(cl) AS d WHERE d.pl.lim > 1", true},
		{"DELETE FROM dead_letters(cl) AS d", false},
		{"REDRIVE FROM dead_letters(cp)", false},
		{"REDRIVE FROM dead_letters(cp) WHERE a IN (SELECT id FROM plans)", true},
		{"REDRIVE FROM dead_letters(cp) RETURNING (SELECT max(id) FROM plans)", true},
		{"REDRIVE FROM dead_letters(cp) LIMIT (SELECT count(*) FROM plans)", true},
	} {
		p, perr := syntax.Parse(x.sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", x.sql, perr)
		}
		got, err := sharedrefs.WalkStmt(p.Statement, c)
		if err != nil || got != x.want {
			t.Errorf("sharedrefs.WalkStmt(%q) = %v, %v, want %v", x.sql, got, err, x.want)
		}
	}
}

// A statement on a table references a SHARED table when it names it, when
// a path of its names follows LINKs to it, in any clause, subquery, or
// WITH, or when it writes a row whose ENFORCED link checks it. A LINK to a
// SHARED table that the statement does not follow reads nothing.
func TestAStatementReferencesASharedTableOnlyThroughTheLinksThatItFollows(t *testing.T) {
	c := newSharedDLQCatalog()
	for _, x := range []struct {
		sql  string
		want bool
	}{
		{"SELECT * FROM tasks", false},
		{"SELECT id FROM tasks AS t WHERE t.v = 1 ORDER BY t.id", false},
		{"INSERT INTO tasks (id, plan_id) VALUES (1, 2)", false},
		{"INSERT INTO tasks (id, plan_id) VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET plan_id = 3", false},
		{"UPDATE tasks SET plan_id = 3 WHERE id = 1", false},
		{"DELETE FROM tasks WHERE id = 1", false},
		{"SELECT t.proj.name FROM tasks AS t", false},
		{"SELECT t.proj.(name, id) FROM tasks AS t", false},
		{"SELECT tier FROM tasks", false},
		{"DELETE FROM glob WHERE id = 1", false},
		{"SELECT * FROM plans", true},
		{"SELECT (SELECT max(id) FROM plans)", true},
		{"SELECT t.plan.lim FROM tasks AS t", true},
		{"SELECT public.tasks.plan.lim FROM public.tasks", true},
		{"SELECT plan.lim FROM tasks", true},
		{"SELECT t.plan.id FROM tasks AS t", true},
		{"SELECT t.plan.(id, lim) FROM tasks AS t", true},
		{"SELECT id FROM tasks AS t WHERE t.plan.lim > 1", true},
		{"SELECT id FROM tasks AS t ORDER BY t.plan.lim", true},
		{"SELECT 1 WHERE EXISTS (SELECT 1 FROM tasks AS t WHERE t.plan.lim > 1)", true},
		{"WITH x AS (SELECT t.plan.lim AS l FROM tasks AS t) SELECT l FROM x", true},
		{"SELECT t.proj.tier.lim FROM tasks AS t", true},
		{"SELECT t.proj.(name, tier.(lim)) FROM tasks AS t", true},
		{"SELECT p.tier.lim FROM projects AS p", true},
		{"INSERT INTO tasks (id) VALUES (1) RETURNING plan.lim", true},
		{"UPDATE tasks SET v = 1 RETURNING tasks.plan.lim", true},
		{"UPDATE tasks SET v = tasks.plan.lim", true},
		{"DELETE FROM tasks WHERE plan.lim > 1", true},
		{"INSERT INTO glob (id, plan_id) VALUES (1, 1)", true},
		{"UPDATE glob SET plan_id = 2 WHERE id = 1", true},
		{"SET AUTO_INCREMENT ON tasks (id) = 5", false},
		{"SET AUTO_INCREMENT ON tasks (id) = COALESCE((SELECT lim FROM plans WHERE id = 1), 0)", true},
		{"SET AUTO_INCREMENT ON tasks (id) = (SELECT t.plan.lim FROM tasks AS t WHERE t.id = 1)", true},
		{"SEEK CONSUMER cl TO SEQ 0", false},
		{"SEEK CONSUMER cl TO SEQ COALESCE((SELECT lim FROM plans WHERE id = 1), 0)", true},
		{"SEEK CONSUMER cl TO TIMESTAMP (SELECT now() FROM tasks AS t WHERE t.plan.lim > 1)", true},
		{"FENCE TENANT REPLACE $p1", false},
		{"FENCE TENANT REPLACE (SELECT fid FROM plans WHERE id = 1)", true},
		{"TRIGGER SCHEDULE s AT now() RETURNING _seq", false},
		{"TRIGGER SCHEDULE s AT (SELECT max(ts) FROM plans)", true},
		{"TRIGGER SCHEDULE s RETURNING (SELECT max(lim) FROM plans)", true},
		{"DROP OUTBOX TO TENANT tk_string 'acme'", false},
		{"DROP OUTBOX TO TENANT tk_string (SELECT max(tn) FROM plans)", true},
		{"SELECT id FROM tasks AS t WHERE (t.id, t.plan.lim) IN ((1, 2))", true},
		{"SELECT id FROM tasks AS t WHERE (1, 2) IN ((t.id, t.plan.lim))", true},
		{"SELECT id FROM tasks AS t WHERE (t.id, 2) IN ((1, 2))", false},
		{"EXPLAIN SELECT * FROM plans", false},
		{"TRUNCATE TABLE tasks", false},
	} {
		p, perr := syntax.Parse(x.sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", x.sql, perr)
		}
		got, err := sharedrefs.WalkStmt(p.Statement, c)
		if err != nil || got != x.want {
			t.Errorf("sharedrefs.WalkStmt(%q) = %v, %v, want %v", x.sql, got, err, x.want)
		}
	}
}

// unlistedStatement is a statement of a type that sharedRefs does not list.
type unlistedStatement struct{ syntax.Query }

// A statement of a type that the walk does not list can read any SHARED
// table, so the walk never misses one.
func TestAStatementOfAnUnlistedTypeReferencesSharedTables(t *testing.T) {
	got, err := sharedrefs.WalkStmt(&unlistedStatement{}, newSharedDLQCatalog())
	if err != nil || !got {
		t.Fatalf("walkStmtForShared of an unlisted statement = %v, %v, want true", got, err)
	}
}

type failingSharedCatalog struct {
	base    sharedDLQCatalog
	nameErr error
	descErr error
}

func (c failingSharedCatalog) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	if c.nameErr != nil {
		return catalog.NameTarget{}, false, c.nameErr
	}
	return c.base.Name(ns, name)
}

func (c failingSharedCatalog) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	if c.descErr != nil {
		return nil, false, c.descErr
	}
	return c.base.Descriptor(id)
}

func TestWalkStmtForSharedReturnsCatalogErrorsDirectly(t *testing.T) {
	want := errors.New("catalog read failed")
	p, err := syntax.Parse("SELECT id FROM tasks WHERE plan.id = 1")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		cat  failingSharedCatalog
	}{
		{"name error", failingSharedCatalog{base: newSharedDLQCatalog(), nameErr: want}},
		{"descriptor error", failingSharedCatalog{base: newSharedDLQCatalog(), descErr: want}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got, err := sharedrefs.WalkStmt(p.Statement, tc.cat); got || !errors.Is(err, want) {
				t.Fatalf("walkStmtForShared = (%v, %v), want (false, %v)", got, err, want)
			}
		})
	}
}
