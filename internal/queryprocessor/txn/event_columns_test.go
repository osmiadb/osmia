package txn

import (
	"bytes"
	"errors"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// eventsKinds are the kinds of the objects with events, each with the type
// of the object that a conflict names.
var eventsKinds = []struct {
	kind       catalog.ObjectKind
	objectType string
}{
	{catalog.KindStream, catalog.ObjectStream},
	{catalog.KindQueue, catalog.ObjectQueue},
}

// eventsDef returns the definition of the Stream or the Queue 7, of the kind
// kind, whose events have the columns of the table d, and its LINKs and CHECK
// constraints.
func eventsDef(kind catalog.ObjectKind, d *catalog.Table) catalog.Descriptor {
	e := catalog.EventSchema{ColumnSchema: catalog.ColumnSchema{Columns: d.Columns, MaxColumnID: d.MaxColumnID, MaxConstraintID: d.MaxConstraintID, MaxLinkID: d.MaxLinkID, Checks: d.Checks, Links: d.Links}}
	if kind == catalog.KindQueue {
		return &catalog.Queue{ID: 7, Schema: e, DeliveryPolicy: catalog.DeliveryPolicy{
			MaxInflight: opt.Some[uint64](16), AckWait: 30_000_000, MaxDeliver: 20, MaxDefer: 100, RetryDelayMin: 1_000_000, RetryDelayMax: 300_000_000,
		}}
	}
	s := catalog.NewStream(7)
	s.Schema = e
	return s
}

// eventsDescriptor returns the key and the value of the definition d.
func eventsDescriptor(t *testing.T, d catalog.Descriptor) []string {
	t.Helper()
	value, err := catalog.EncodeDescriptor(d)
	if err != nil {
		t.Fatal(err)
	}
	return []string{string(catalog.DescriptorKey(d.Object().ID)), string(value)}
}

// partsEvents returns the definition of the Stream or the Queue 7 of the
// kind kind whose events have the columns of partsTable, without a key, as
// edit changes them.
func partsEvents(t *testing.T, kind catalog.ObjectKind, edit func(d *catalog.Table) error) catalog.Descriptor {
	t.Helper()
	d := partsTable(t, edit)
	d.PrimaryKey = catalog.PrimaryKey{}
	return eventsDef(kind, d)
}

// useEvents records that the statement of tx used the definition of the
// object 7 of the kind kind, public.ev.
func useEvents(tx *Tx, kind catalog.ObjectKind) {
	if kind == catalog.KindQueue {
		tx.UseQueue(7, "public", "ev", qualifiedIdent("public.ev"))
		return
	}
	tx.UseStream(7, "public", "ev", qualifiedIdent("public.ev"))
}

// eventsOfDef returns the events of d, a Stream or a Queue.
func eventsOfDef(t *testing.T, d catalog.Descriptor) *catalog.EventSchema {
	t.Helper()
	e, ok := catalog.EventsOf(d)
	if !ok {
		t.Fatalf("the definition %T has no events", d)
	}
	return e
}

// A transaction that wrote conflicts at its commit on the definition of a
// Stream or a Queue, as on the definition of a table, with the first
// statement whose use of the columns of the events the change breaks: the
// DEFAULT of a column that an EMIT left out, the expression of a generated
// column that it computed, and the type of a column that a statement read
// or wrote, with the fields of a Struct, and a column that a statement read
// and that the change dropped. A change of a part that no statement used is
// no conflict, and neither is a rename, or the drop of a column whose
// DEFAULT alone a statement used.
func TestACommitAfterAChangeOfAColumnOfTheEventsThatItUsedConflicts(t *testing.T) {
	for _, k := range eventsKinds {
		for _, c := range []struct {
			name string
			edit func(d *catalog.Table) error
			// step is the statement of the conflict, or -1 for no conflict.
			step int
		}{
			{"a new DEFAULT of a column that no statement left out", func(d *catalog.Table) error {
				d.Columns[3].Default = &catalog.Expression{SQL: "0"}
				return nil
			}, -1},
			{"a rename of a column", func(d *catalog.Table) error {
				d.Columns[0].Name = "k"
				d.Columns[2].Generated = &catalog.Expression{SQL: "k * 2"}
				return nil
			}, -1},
			{"a drop of the column whose DEFAULT a statement used", func(d *catalog.Table) error {
				d.Columns = slices.Delete(d.Columns, 1, 2)
				return nil
			}, -1},
			{"SET DEFAULT", func(d *catalog.Table) error {
				d.Columns[1].Default = &catalog.Expression{SQL: "'y'"}
				return nil
			}, 0},
			{"DROP DEFAULT", func(d *catalog.Table) error {
				d.Columns[1].Default = nil
				return nil
			}, 0},
			{"DROP EXPRESSION", func(d *catalog.Table) error {
				d.Columns[2].Generated = nil
				return nil
			}, 1},
			{"a type of a column that a statement read", func(d *catalog.Table) (err error) {
				d.Columns[3].Type, err = types.DecimalOf(18, 2)
				return err
			}, 2},
			{"a drop of a column that a statement read", func(d *catalog.Table) error {
				d.Columns = slices.Delete(d.Columns, 3, 4)
				return nil
			}, 2},
			{"RENAME FIELD of a column that a statement wrote", func(d *catalog.Table) (err error) {
				d.Columns[4].Type, err = d.Columns[4].Type.RenameStructField([]string{"b"}, "bb")
				return err
			}, 3},
			{"ADD FIELD of a column that a statement wrote", func(d *catalog.Table) (err error) {
				c := &d.Columns[4]
				field, err := types.NullableOf(types.Of(types.Int64))
				if err != nil {
					return err
				}
				c.Type, c.MaxFieldID, err = c.Type.AddStructField([]string{"c"}, field, c.MaxFieldID)
				return err
			}, 3},
		} {
			def := partsEvents(t, k.kind, func(*catalog.Table) error { return nil })
			tx := New(newSnapshot(3, eventsDescriptor(t, def)...), &counter{}, request(t))
			for step, use := range []ColumnUse{
				{Defaults: []catalog.ColumnID{2, 6}},
				{Generated: []catalog.ColumnID{3}},
				{Read: []catalog.ColumnID{4}},
				{Written: []catalog.ColumnID{5}},
			} {
				if _, err := tx.BeginStatement(step); err != nil {
					t.Fatal(err)
				}
				useEvents(tx, k.kind)
				tx.UseStreamColumns(catalog.StreamRef{Kind: k.kind, ID: 7, Events: eventsOfDef(t, def)}, "public", "ev", qualifiedIdent("public.ev"), use)
			}
			if err := tx.Put([]byte("\x7felsewhere"), []byte("v")); err != nil {
				t.Fatal(err)
			}
			req, _, err := tx.Request()
			if err != nil {
				t.Fatal(err)
			}
			after := newSnapshot(9, eventsDescriptor(t, partsEvents(t, k.kind, c.edit))...)
			_, err = tx.BuildAgain(req, after, catalog.NewVersions().Take(6), &changeRecorder{})
			if c.step < 0 {
				if err != nil {
					t.Errorf("%s: BuildAgain after %s: %v", k.objectType, c.name, err)
				}
				continue
			}
			d, ok := errors.AsType[DefinitionChanged](err)
			if !ok || d.Read.Step != c.step || !d.Read.InStep || !d.Read.Named || !d.Read.Name.Definition || d.Read.Name.ObjectType != k.objectType || d.Read.Name.Schema != "public" || d.Read.Name.Object != "ev" {
				t.Errorf("%s: BuildAgain after %s = %v, want DefinitionChanged on the definition of public.ev at the statement %d", k.objectType, c.name, err, c.step)
			}
		}
	}
}

// A statement that wrote a column of the events of a Stream or a Queue
// whose events the transaction wrote requires that the object still has
// it: a commit after a drop of the column fails with OBJECT_NOT_FOUND,
// which names the column. A column that no statement wrote can go.
func TestACommitAfterTheDropOfAColumnOfTheEventsThatItWroteFails(t *testing.T) {
	for _, k := range eventsKinds {
		def := eventsDef(k.kind, tableOf(t, 7, 3))
		tx := New(newSnapshot(3, eventsDescriptor(t, def)...), &counter{}, request(t))
		if _, err := tx.BeginStatement(0); err != nil {
			t.Fatal(err)
		}
		useEvents(tx, k.kind)
		tx.UseStreamColumns(catalog.StreamRef{Kind: k.kind, ID: 7, Events: eventsOfDef(t, def)}, "public", "ev", qualifiedIdent("public.ev"), ColumnUse{Written: []catalog.ColumnID{1, 2}})
		if err := tx.Put([]byte("\x7felsewhere"), []byte("v")); err != nil {
			t.Fatal(err)
		}
		tx.Require(wroteTable{id: 7})
		req, failure, err := tx.Request()
		if err != nil || failure != nil {
			t.Fatalf("Request: %v, %v", failure, err)
		}
		without := func(col catalog.ColumnID) *memSnapshot {
			d := tableOf(t, 7, 3).Clone()
			d.Columns = slices.DeleteFunc(d.Columns, func(c catalog.Column) bool { return c.ID == col })
			return newSnapshot(9, eventsDescriptor(t, eventsDef(k.kind, d))...)
		}
		if _, err := tx.BuildAgain(req, without(3), catalog.NewVersions().Take(6), &changeRecorder{}); err != nil {
			t.Errorf("%s: BuildAgain after the drop of a column that no statement wrote: %v", k.objectType, err)
		}
		_, err = tx.BuildAgain(req, without(2), catalog.NewVersions().Take(6), &changeRecorder{})
		wantReason(t, k.objectType+": BuildAgain after the drop of a written column", err, reasons.ObjectNotFound)
		if err == nil || !bytes.Contains([]byte(err.Error()), []byte("public.ev.c2")) {
			t.Errorf("%s: the error %v does not name the column public.ev.c2", k.objectType, err)
		}
	}
}

// UseDeadLettersColumns binds column tracking to EventsObjectID rather than
// the DLQ owner's own ID (for example, a Consumer whose ID differs from its
// Stream's ID).
func TestUseDeadLettersColumnsUsesEventsObjectID(t *testing.T) {
	def := eventsDef(catalog.KindStream, tableOf(t, 7, 3))
	tx := New(newSnapshot(3, eventsDescriptor(t, def)...), &counter{}, request(t))
	if _, err := tx.BeginStatement(0); err != nil {
		t.Fatal(err)
	}
	tx.UseStream(7, "public", "ev", qualifiedIdent("public.ev"))
	dl := catalog.DeadLetters{Kind: catalog.KindConsumer, ID: 9, EventsObjectID: 7, Events: eventsOfDef(t, def)}
	tx.UseDeadLettersColumns(dl, "public", "ev", qualifiedIdent("public.ev"), ColumnUse{Written: []catalog.ColumnID{1, 2}})
	if err := tx.Put([]byte("\x7felsewhere"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	tx.Require(wroteTable{id: 7})
	req, failure, err := tx.Request()
	if err != nil || failure != nil {
		t.Fatalf("Request: %v, %v", failure, err)
	}
	d := tableOf(t, 7, 3).Clone()
	d.Columns = slices.DeleteFunc(d.Columns, func(c catalog.Column) bool { return c.ID == 2 })
	_, err = tx.BuildAgain(req, newSnapshot(9, eventsDescriptor(t, eventsDef(catalog.KindStream, d))...), catalog.NewVersions().Take(6), &changeRecorder{})
	wantReason(t, "BuildAgain after drop of written dead-letter event column", err, reasons.ObjectNotFound)
	if err == nil || !bytes.Contains([]byte(err.Error()), []byte("public.ev.c2")) {
		t.Errorf("error %v does not name column public.ev.c2", err)
	}
}

// withEventsLink returns the definition of the Stream or the Queue 7 of the
// kind kind with two INT64 columns, and the LINK 1 pl of c2 to the table 8,
// when link is true.
func withEventsLink(t *testing.T, kind catalog.ObjectKind, link bool) catalog.Descriptor {
	t.Helper()
	d := tableOf(t, 7, 2).Clone()
	d.PrimaryKey = catalog.PrimaryKey{}
	if link {
		d.MaxLinkID = 1
		d.Links = []catalog.Link{{ID: 1, Name: "pl", Columns: []catalog.ColumnID{2}, TargetTable: 8, TargetSchema: "public", TargetName: "p"}}
	}
	return eventsDef(kind, d)
}

// A transaction that followed a LINK of the events of a Stream or a Queue,
// which a drop removed after its snapshot, and that wrote, conflicts at its
// commit on the LINK, which the conflict names with the object of the
// events. A change that keeps the LINK is no conflict.
func TestACommitAfterTheDropOfALinkOfTheEventsConflicts(t *testing.T) {
	for _, k := range eventsKinds {
		tx := New(newSnapshot(3, eventsDescriptor(t, withEventsLink(t, k.kind, true))...), &counter{}, request(t))
		if _, err := tx.BeginStatement(0); err != nil {
			t.Fatal(err)
		}
		useEvents(tx, k.kind)
		tx.UseLink(7, 1, "public.ev", "pl", qualifiedIdent("public.ev.pl"))
		if _, err := tx.BeginStatement(1); err != nil {
			t.Fatal(err)
		}
		if err := tx.Put([]byte("\x7felsewhere"), []byte("v")); err != nil {
			t.Fatal(err)
		}
		req, _, err := tx.Request()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.BuildAgain(req, newSnapshot(9, eventsDescriptor(t, withEventsLink(t, k.kind, true))...), catalog.NewVersions().Take(6), &changeRecorder{}); err != nil {
			t.Errorf("%s: BuildAgain with the LINK: %v", k.objectType, err)
		}
		_, err = tx.BuildAgain(req, newSnapshot(9, eventsDescriptor(t, withEventsLink(t, k.kind, false))...), catalog.NewVersions().Take(6), &changeRecorder{})
		d, ok := errors.AsType[DefinitionChanged](err)
		if !ok || d.Read.Step != 0 || !d.Read.Named || d.Read.Name.ObjectType != catalog.ObjectLink || d.Read.Name.Schema != "public" || d.Read.Name.Object != "ev.pl" {
			t.Errorf("%s: BuildAgain after the drop of the LINK = %v, want DefinitionChanged on the LINK public.ev.pl at the statement 0", k.objectType, err)
		}
	}
}

// withEventsCheck returns the definition of the Stream or the Queue 7 of
// the kind kind with n INT64 columns, and a CHECK constraint when check is
// true.
func withEventsCheck(t *testing.T, kind catalog.ObjectKind, n int, check bool) catalog.Descriptor {
	t.Helper()
	d := tableOf(t, 7, n).Clone()
	d.PrimaryKey = catalog.PrimaryKey{}
	if check {
		if _, err := d.AddCheck("ok", catalog.Expression{SQL: "c1 > 0"}); err != nil {
			t.Fatal(err)
		}
	}
	return eventsDef(kind, d)
}

// The commit builds an event that the transaction emitted again with the
// definition of the events of the commit when it is not the definition
// that built the event, and keeps it: a later commit with the same
// definition builds nothing again. The writes of the transaction count the
// new size of the event. A CHECK constraint that the definition of the
// commit added makes the commit conflict on the definition of the object,
// with the first statement that used it.
func TestBuildAgainBuildsTheEventsOfAChangedDefinition(t *testing.T) {
	for _, k := range eventsKinds {
		tx := New(newSnapshot(3, eventsDescriptor(t, withEventsCheck(t, k.kind, 2, false))...), &counter{}, request(t))
		if _, err := tx.BeginStatement(0); err != nil {
			t.Fatal(err)
		}
		useEvents(tx, k.kind)
		const payload = "built"
		if _, err := tx.Emit(7, k.kind, "public.ev", qualifiedIdent("public.ev"), logentry.StreamEvent{Payload: logentry.NewEventBytes([]byte(payload))}, commitrequest.Schedule{}, 40+len(payload)); err != nil {
			t.Fatal(err)
		}
		req, _, err := tx.Request()
		if err != nil {
			t.Fatal(err)
		}
		event := func(r commitrequest.Request) string {
			t.Helper()
			if len(r.StreamOps) != 1 {
				t.Fatalf("%s: the request has %d operations, want the event", k.objectType, len(r.StreamOps))
			}
			return string(r.StreamOps[0].(commitrequest.StreamEmit).Event.Payload.Bytes())
		}
		same, err := tx.BuildAgain(req, newSnapshot(9, eventsDescriptor(t, withEventsCheck(t, k.kind, 2, false))...), catalog.NewVersions().Take(6), shapes{})
		if err != nil || event(same) != payload {
			t.Errorf("%s: BuildAgain with the same definition = %v, %q, want the event as it was", k.objectType, err, event(same))
		}
		before := tx.acct.Writes()
		added := newSnapshot(9, eventsDescriptor(t, withEventsCheck(t, k.kind, 3, false))...)
		again, err := tx.BuildAgain(req, added, catalog.NewVersions().Take(6), shapes{})
		if err != nil || event(again) != "columns=3" {
			t.Fatalf("%s: BuildAgain after ADD COLUMN = %v, %q, want the event of the three columns", k.objectType, err, event(again))
		}
		if grown := tx.acct.Writes() - before; grown != int64(len("columns=3")-len(payload)) {
			t.Errorf("%s: the writes grew by %d bytes, want %d", k.objectType, grown, len("columns=3")-len(payload))
		}
		if _, err := tx.BuildAgain(req, added, catalog.NewVersions().Take(7), shapes{}); err != nil || tx.acct.Writes()-before != int64(len("columns=3")-len(payload)) {
			t.Errorf("%s: BuildAgain again with the definition that built the event: %v, the writes grew by %d bytes", k.objectType, err, tx.acct.Writes()-before)
		}
		_, err = tx.BuildAgain(req, newSnapshot(9, eventsDescriptor(t, withEventsCheck(t, k.kind, 3, true))...), catalog.NewVersions().Take(8), shapes{})
		d, ok := errors.AsType[DefinitionChanged](err)
		if !ok || d.Read.Step != 0 || d.Read.Name.ObjectType != k.objectType || d.Read.Name.Object != "ev" {
			t.Errorf("%s: BuildAgain after ADD CHECK = %v, want DefinitionChanged on the definition of public.ev at the statement 0", k.objectType, err)
		}
	}
}
