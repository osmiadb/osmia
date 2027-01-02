package check

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/consumercheck"
	"github.com/osmiadb/osmia/test/harness/check/ddlcheck"
	"github.com/osmiadb/osmia/test/harness/check/fencecheck"
	"github.com/osmiadb/osmia/test/harness/check/idempotency"
	"github.com/osmiadb/osmia/test/harness/check/probecheck"
	"github.com/osmiadb/osmia/test/harness/check/schedulecheck"
	"github.com/osmiadb/osmia/test/harness/check/streamcheck"
	"github.com/osmiadb/osmia/test/harness/check/tablecheck"
	"github.com/osmiadb/osmia/test/harness/check/txmodel"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// TestProjectValueMovesFieldsByTheirIDs projects a Struct through the drop
// of a field and the add of a field of the same name, which takes a new ID:
// the old value does not appear in the new field.
func TestProjectValueMovesFieldsByTheirIDs(t *testing.T) {
	from, err := types.StructOf([]types.Field{{Name: "a", ID: 1, Type: types.Of(types.Int64)}, {Name: "b", ID: 2, Type: types.Of(types.String)}})
	if err != nil {
		t.Fatal(err)
	}
	nullable, err := types.NullableOf(types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	to, err := types.StructOf([]types.Field{{Name: "bb", ID: 2, Type: types.Of(types.String)}, {Name: "a", ID: 3, Type: nullable}})
	if err != nil {
		t.Fatal(err)
	}
	got := sqlmodel.ProjectValue(history.StructValue(history.Int64Value(1), history.StringValue("x")), from, to)
	if want := history.StructValue(history.StringValue("x"), history.NullValue()); history.RowText([]history.Value{got}) != history.RowText([]history.Value{want}) {
		t.Fatalf("projectValue = %s, want %s", history.RowText([]history.Value{got}), history.RowText([]history.Value{want}))
	}
}

// TestRenameSnapshotsFollowTheRenamesAfterTheStart checks the states whose
// catalogs a transaction can have bound its statements against: the state
// before each rename after the start of the transaction, from the latest.
func TestRenameSnapshotsFollowTheRenamesAfterTheStart(t *testing.T) {
	m := txmodel.NewModel(sqlmodel.DefaultTenantLayout())
	if err := m.Apply(1, txmodel.NewEntryChanges(), []sqlmodel.Rename{{LSN: 2, From: "x", To: "y"}, {LSN: 5, From: "a", To: "b"}, {LSN: 5, From: "c", To: "e"}, {LSN: 6, From: "b", To: "a"}, {LSN: 7, From: "c", To: "d"}}); err != nil {
		t.Fatal(err)
	}
	idem := idempotency.NewTracker(2)
	idem.RecordMarkerCommit(nil, 3, 0)
	c := &TxChecker{
		ops:   []history.Op{{ID: 0, Outcome: history.OK, Invoked: 0, Ended: 1}, {ID: 1, Invoked: 2, Ended: 9}},
		idem:  idem,
		model: m,
	}
	if got, want := tablecheck.RenameSnapshots(c.historyIndex(), c.modelView(), 1, 8), []logentry.LSN{6, 5, 4}; !slices.Equal(got, want) {
		t.Fatalf("renameSnapshots = %v, want %v", got, want)
	}
}

// TestRenamedStepsBindAtTheSnapshotAndUnparseInTheNamesOfTheState checks
// that a statement that names a table and a column before RENAME TO and
// RENAME COLUMN is sent with the names of the state, and that a column of
// its result keeps the name of the snapshot.
func TestRenamedStepsBindAtTheSnapshotAndUnparseInTheNamesOfTheState(t *testing.T) {
	before := catalog.NewTable(10)
	k, err := before.AddColumn("k", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := before.AddColumn("c", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := before.SetPrimaryKey("b_pk", []catalog.ColumnID{k}); err != nil {
		t.Fatal(err)
	}
	after := before.Clone()
	after.Columns[1].Name = "d"
	m := txmodel.NewModel(sqlmodel.DefaultTenantLayout())
	applyVersionsFixture(t, m, map[string][]*txmodel.TableVersion{
		"b": {{LSN: 1, Table: before, Rows: nil}, {LSN: 5, Table: nil, Rows: nil}},
		"a": {{LSN: 5, Table: after, Rows: nil}},
	})
	ops := []history.Op{{ID: 0, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{
		{SQL: "UPDATE b SET c = 1 WHERE k = $p1", Params: []history.Value{history.Int64Value(2)}},
		{SQL: "SELECT c FROM b WHERE k = 2"},
	}}}}}
	c := &TxChecker{ops: ops, model: m, ddl: ddlcheck.NewChecker(), idem: idempotency.NewTracker(1), probes: probecheck.NewChecker(1), streams: streamcheck.NewChecker()}
	steps, stmts, ok, err := tablecheck.RenamedSteps(c.historyIndex(), c.modelView(), eventSchemaView{c: c}, 0, 4)
	if err != nil || !ok {
		t.Fatalf("renamedSteps = %v, %v", ok, err)
	}
	if len(stmts) != 2 || !strings.Contains(steps[0].SQL, `UPDATE "a" SET "d" = 1`) || !strings.Contains(steps[1].SQL, `"d" AS "c"`) || !strings.Contains(steps[1].SQL, `FROM "a"`) {
		t.Fatalf("renamedSteps = %q, want the names of the state and the name c of the result", []string{steps[0].SQL, steps[1].SQL})
	}
	if _, _, ok, err := tablecheck.RenamedSteps(c.historyIndex(), c.modelView(), eventSchemaView{c: c}, 0, 6); err != nil || ok {
		t.Fatalf("renamedSteps at the state after the renames = %v, %v, want no binding", ok, err)
	}
}

func TestRenamedStepsAndCheckEntryAsWithStepParamsAndDynamicSQL(t *testing.T) {
	before := catalog.NewTable(10)
	k, err := before.AddColumn("k", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := before.AddColumn("c", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := before.SetPrimaryKey("b_pk", []catalog.ColumnID{k}); err != nil {
		t.Fatal(err)
	}
	after := before.Clone()
	after.Columns[1].Name = "d"
	m := txmodel.NewModel(sqlmodel.DefaultTenantLayout())
	row := []history.Value{history.Int64Value(2), history.Int64Value(10)}
	applyVersionsFixture(t, m, map[string][]*txmodel.TableVersion{
		"b": {{LSN: 1, Table: before, Rows: [][]history.Value{row}}, {LSN: 5, Table: nil, Rows: nil}},
		"a": {{LSN: 5, Table: after, Rows: [][]history.Value{row}}},
	})
	om := history.OmittedValue()
	reqSteps := []history.Step{
		{SQL: "SELECT 2 AS k, 'desc' AS dir"},
		{
			SQL:        "SELECT k, c FROM b WHERE OPTIONAL (c = $p1) ORDER BY SWITCH $p2 DEFAULT 'asc' WHEN 'asc' THEN k ASC WHEN 'desc' THEN k DESC END",
			Params:     []history.Value{om, om},
			StepParams: map[string]history.StepRef{"p2": history.SingleColumnRef(0, "dir")},
		},
		{
			SQL:        "SELECT $p1 AS s FROM b",
			Params:     []history.Value{om},
			StepParams: map[string]history.StepRef{"p1": history.SingleColumnRef(0, "dir")},
		},
		{
			SQL:        "SELECT k, c FROM b WHERE k = $p1",
			Params:     []history.Value{om},
			StepParams: map[string]history.StepRef{"p1": history.SingleColumnRef(0, "k")},
		},
	}
	ops := []history.Op{{ID: 0, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: reqSteps}}}}
	c := &TxChecker{
		ops:       ops,
		model:     m,
		ddl:       ddlcheck.NewChecker(),
		idem:      idempotency.NewTracker(1),
		probes:    probecheck.NewChecker(1),
		tables:    tablecheck.NewTracker(),
		streams:   streamcheck.NewChecker(),
		consumers: consumercheck.NewChecker(),
		fences:    fencecheck.NewChecker(sqlmodel.DefaultTenantLayout()),
		schedules: schedulecheck.NewChecker(),
	}
	if err := c.probes.ReadRequests(c.ops, c.idem.Index(), &c.findings, staticRefusalAll(c.probes.Statements)); err != nil {
		t.Fatalf("ReadRequests: %v", err)
	}
	steps, stmts, ok, err := tablecheck.RenamedSteps(c.historyIndex(), c.modelView(), eventSchemaView{c: c}, 0, 4)
	if err != nil || !ok {
		t.Fatalf("renamedSteps = (%v, %v), want (true, nil)", ok, err)
	}
	if !strings.Contains(steps[1].SQL, `FROM "a"`) || !strings.Contains(steps[1].SQL, `ORDER BY SWITCH $p2`) {
		t.Fatalf("renamed dynamic SQL = %q, want table \"a\" with preserved ORDER BY SWITCH", steps[1].SQL)
	}
	if !strings.Contains(steps[2].SQL, `FROM "a"`) {
		t.Fatalf("renamed projected-param SQL = %q, want table \"a\"", steps[2].SQL)
	}
	out, err := c.checkEntryAs(6, 0, txmodel.NewEntryChanges(), stmts, steps, 0)
	if err != nil {
		t.Fatalf("checkEntryAs: %v", err)
	}
	if !out.Clean() {
		t.Fatalf("checkEntryAs violations = %v, want none", out.Violations())
	}
}

// TestUpperStopsAtACommitThatAnOperationCannotRead checks the last LSN that
// operation 0, which failed, can read: a commit of an operation that started
// after it ended stops it, and an entry that no operation committed after
// that does not count. In a run on more than one shard, a commit on a Data
// Shard does not stop it, as the order of the LSNs can put an entry of
// another shard that came before it after it, and a commit on Meta does.
func TestUpperStopsAtACommitThatAnOperationCannotRead(t *testing.T) {
	idem := idempotency.NewTracker(3)
	idem.Index().Group = []int{-1, -1, -1}
	for _, lsn := range []logentry.LSN{10, 11, 12, 13, 14, 15} {
		idem.RecordCommit(lsn, opt.None[idempotency.CommitClock]())
	}
	idem.RecordMarkerCommit(nil, 12, 1)
	idem.RecordMarkerCommit(nil, 14, 2)
	c := &TxChecker{
		ops:  []history.Op{{ID: 0, Outcome: history.Fail, Invoked: 0, Ended: 3}, {ID: 1, Outcome: history.OK, Invoked: 4, Ended: 5}, {ID: 2, Outcome: history.OK, Invoked: 6, Ended: 7}},
		idem: idem,
	}
	if got := c.historyIndex().Upper(c.idem.Index(), 0); got != 11 {
		t.Errorf("upper = %d in a run on one shard, want 11, before the commit of operation 1", got)
	}
	c.multiShard = true
	c.shardOf = map[logentry.LSN]ids.ShardID{10: ids.ShardID(string(shardmap.GlobalID)), 11: ids.ShardID(string(shardmap.GlobalID)), 12: ids.ShardID(string(shardmap.GlobalID)), 13: ids.ShardID(string(shardmap.GlobalID)), 14: ids.ShardID(string(shardmap.MetaID)), 15: ids.ShardID(string(shardmap.GlobalID))}
	if got := c.historyIndex().Upper(c.idem.Index(), 0); got != 13 {
		t.Errorf("upper = %d in a run on more than one shard, want 13, before the commit of operation 2 on Meta", got)
	}
}

// altEvLinkID is the object ID of the table that the links of the events of
// the unit tests name.
const altEvLinkID catalog.ObjectID = 100

// eventsDefOf returns the definition with the object ID id that the CREATE
// STREAM or the CREATE QUEUE sql gives, as the server gives it: the columns
// take the IDs from 1 in their order, the fields of each Struct the IDs
// from 1, the CHECK constraints the IDs from 1, the links the IDs from 1,
// and each link names altEvLinkID.
func eventsDefOf(t *testing.T, id catalog.ObjectID, sql string) sqlmodel.EventDef {
	t.Helper()
	p, err := syntax.Parse(sql)
	if err != nil {
		t.Fatal(err)
	}
	var ed *syntax.EventDef
	var sDef *catalog.Stream
	var qDef *catalog.Queue
	switch s := p.Statement.(type) {
	case *syntax.CreateStream:
		ed, sDef = &s.EventDef, catalog.NewStream(id)
	case *syntax.CreateQueue:
		ed, qDef = &s.EventDef, &catalog.Queue{ID: id}
	default:
		t.Fatalf("%q creates no Stream and no Queue", sql)
	}
	var e catalog.EventSchema
	for k, cd := range ed.Columns {
		typ, err := sqlmodel.TypeOf(cd.Type)
		if err != nil {
			t.Fatal(err)
		}
		typ, maxField, err := typ.GiveFieldIDs(0)
		if err != nil {
			t.Fatal(err)
		}
		c := catalog.Column{ID: catalog.ColumnID(k + 1), Name: cd.Name.Name, Type: typ, MaxFieldID: maxField}
		if cd.Default != nil {
			c.Default = &catalog.Expression{SQL: cd.DefaultText}
		}
		if cd.Generated != nil {
			c.Generated = &catalog.Expression{SQL: cd.GeneratedText}
		}
		e.Columns = append(e.Columns, c)
		if ed.TenantKey != nil && cd.Name.Name == ed.TenantKey.Name {
			e.TenantColumn = c.ID
		}
	}
	e.MaxColumnID = catalog.ColumnID(len(e.Columns))
	for _, ck := range ed.Constraints {
		e.MaxConstraintID++
		e.Checks = append(e.Checks, catalog.Check{ID: e.MaxConstraintID, Name: ck.Name.Name, Condition: catalog.Expression{SQL: ck.CheckText}})
	}
	for _, ld := range ed.Links {
		e.MaxLinkID++
		l := catalog.Link{ID: e.MaxLinkID, Name: ld.Name.Name, TargetTable: altEvLinkID, TargetSchema: "public", TargetName: ld.Target.Name.Name}
		for _, col := range ld.Columns {
			pos := slices.IndexFunc(e.Columns, func(c catalog.Column) bool { return c.Name == col.Name })
			l.Columns = append(l.Columns, e.Columns[pos].ID)
		}
		e.Links = append(e.Links, l)
	}
	var d sqlmodel.EventDef
	if sDef != nil {
		sDef.Schema = e
		d = sqlmodel.NewStreamEventDef(sDef)
	} else {
		qDef.Schema = e
		d = sqlmodel.NewQueueEventDef(qDef)
	}
	if err := sqlmodel.ApplyEventSettings(d, ed.Settings); err != nil {
		t.Fatal(err)
	}
	return d
}

// The definitions of the unit tests of the changes of the events: a Stream
// with the parts that the changes change, and a Queue.
const (
	evTestStream = "CREATE STREAM alt_ev_s (k INT64, w STRING, s Nullable(Struct(a INT64, b Nullable(STRING))), p Nullable(DECIMAL(10, 2)), gx Nullable(INT64) AS (k * 10) STORED, v Nullable(STRING) DEFAULT 'x', lk Nullable(INT64), CONSTRAINT ck CHECK (k >= 0), LINK el (lk) TO alt_lnk) SET max_bytes = 64MiB, max_bytes_per_tenant = 8MiB"
	evTestQueue  = "CREATE QUEUE alt_ev_q (k INT64, w STRING) SET max_bytes = 4MiB, max_delivering = 4"
)

// evTestID is the object ID of the definitions of the unit tests.
const evTestID catalog.ObjectID = 50

// eventsBatch returns a batch on a model whose state has the definition d of
// the object of the changes name from the LSN 1 on, and the table alt_lnk.
func eventsBatch(t *testing.T, name string, d sqlmodel.EventDef) *txmodel.BatchRun {
	t.Helper()
	m := txmodel.NewModel(sqlmodel.DefaultTenantLayout())
	lnk := catalog.NewTable(altEvLinkID)
	lnk.Columns = []catalog.Column{{ID: 1, Name: "k", Type: types.Of(types.Int64)}, {ID: 2, Name: "w", Type: types.Of(types.String)}}
	lnk.MaxColumnID, lnk.PrimaryKey = 2, catalog.PrimaryKey{Columns: []catalog.ColumnID{1}}
	applyTableFixture(t, m, 1, "alt_lnk", lnk)
	evHist := sqlmodel.NewEventHistory()
	evHist.Seed(name, 1, d)
	return txmodel.NewBatchRun(txmodel.BatchRunConfig{
		Model:        m,
		Changes:      txmodel.NewEntryChanges(),
		EventHist:    evHist,
		Tenant:       "",
		SharedTables: nil,
		IDs:          sqlmodel.AnyVolatile{},
		Numbers:      nil,
		Recorded:     nil,
		MissingName:  nil,
		EmitFails:    nil,
		EmitResult:   nil,
		DLQFails:     nil,
	})
}

// runEvents runs the statements sqls in the batch b.
func runEvents(b *txmodel.BatchRun, sqls ...string) error {
	for _, sql := range sqls {
		p, err := syntax.Parse(sql)
		if err != nil {
			return err
		}
		if _, err := b.Run(p.Statement, nil); err != nil {
			return err
		}
	}
	return nil
}

// checkEventsEntry runs checkEventAlters on an entry at the LSN 2 whose
// leader time is at, which writes the definition got with the names names,
// after the statements of the batch b, and returns the violations.
func checkEventsEntry(b *txmodel.BatchRun, got sqlmodel.EventDef, names map[string]catalog.ObjectID, at time.Time) []string {
	return checkEventsEntryAt(b, got, names, opt.Some(ids.StampOf(at)))
}

func streamOf(d sqlmodel.EventDef) *catalog.Stream {
	s, _ := d.Match(sqlmodel.EventDefCases[*catalog.Stream]{
		Stream: func(s *catalog.Stream) *catalog.Stream { return s },
		Queue:  func(*catalog.Queue) *catalog.Stream { return nil },
		Event:  func(*catalog.Event) *catalog.Stream { return nil },
	})
	return s
}

func queueOf(d sqlmodel.EventDef) *catalog.Queue {
	q, _ := d.Match(sqlmodel.EventDefCases[*catalog.Queue]{
		Stream: func(*catalog.Stream) *catalog.Queue { return nil },
		Queue:  func(q *catalog.Queue) *catalog.Queue { return q },
		Event:  func(*catalog.Event) *catalog.Queue { return nil },
	})
	return q
}

// checkEventsEntryAt is checkEventsEntry with the commit stamp stamp.
func checkEventsEntryAt(b *txmodel.BatchRun, got sqlmodel.EventDef, names map[string]catalog.ObjectID, stamp opt.Val[ids.Stamp]) []string {
	ch := ddlcheck.AlterChanges{Streams: map[catalog.ObjectID]*catalog.Stream{}, Queues: map[catalog.ObjectID]*catalog.Queue{}, StreamNames: names}
	if s := streamOf(got); s != nil {
		ch.Streams[got.ID()] = s
	} else {
		ch.Queues[got.ID()] = queueOf(got)
	}
	ddl := ddlcheck.NewChecker()
	var vs []string
	var origins []history.Value
	ddl.CheckEventAlters(stamp, b.DDL(), ch, func(invariant, format string, args ...any) {
		vs = append(vs, invariant+": "+fmt.Sprintf(format, args...))
	}, func(v history.Value) {
		origins = append(origins, v)
	})
	return vs
}

// withOrigin returns the column c with the value v of the events from
// before it, as ADD COLUMN gives it.
func withOrigin(t *testing.T, c catalog.Column, v types.Value) catalog.Column {
	t.Helper()
	nsID, err := types.ParseName("schema", "public")
	if err != nil {
		t.Fatal(err)
	}
	objID, err := types.ParseName("object", "alt_ev_s")
	if err != nil {
		t.Fatal(err)
	}
	b, err := codec.OriginDefaultIdent(catalog.KindStream, "public.alt_ev_s", dberr.Qualified(dberr.IdentOf(nsID), dberr.IdentOf(objID)), c, v)
	if err != nil {
		t.Fatal(err)
	}
	c.HasOriginDefault, c.OriginDefault = true, b
	return c
}

// mustType returns the type of the text sql.
func mustType(t *testing.T, sql string) types.Type {
	t.Helper()
	p, err := syntax.Parse("CREATE TABLE x (c " + sql + ", PRIMARY KEY (c))")
	if err != nil {
		t.Fatal(err)
	}
	typ, terr := sqlmodel.TypeOf(p.Statement.(*syntax.CreateTable).Columns[0].Type)
	if terr != nil {
		t.Fatal(terr)
	}
	return typ
}

// structOf returns the type Nullable(Struct(...)) of the fields.
func structOf(t *testing.T, fields ...types.Field) types.Type {
	t.Helper()
	st, err := types.StructOf(fields)
	if err != nil {
		t.Fatal(err)
	}
	n, err := types.NullableOf(st)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// eventsCase is a batch of ALTER STREAM or ALTER QUEUE statements of a unit
// test, and edit, which makes the definition that the batch gives from the
// definition before it, as the server writes it. names are the names that
// the entry writes, and breaks are edits of that definition that the checks
// report, each with a text of the violation.
type eventsCase struct {
	name   string
	base   string
	stmts  []string
	edit   func(t *testing.T, d sqlmodel.EventDef)
	names  map[string]catalog.ObjectID
	breaks map[string]func(t *testing.T, d sqlmodel.EventDef)
}

// column returns the column name of d.
func column(t *testing.T, d sqlmodel.EventDef, name string) *catalog.Column {
	t.Helper()
	e := schemaOf(d)
	pos := slices.IndexFunc(e.Columns, func(c catalog.Column) bool { return c.Name == name })
	if pos < 0 {
		t.Fatalf("the definition has no column %s", name)
	}
	return &e.Columns[pos]
}

// schemaOf returns the definition of the events of d, which the caller can
// change.
func schemaOf(d sqlmodel.EventDef) *catalog.EventSchema {
	if s := streamOf(d); s != nil {
		return &s.Schema
	}
	return &queueOf(d).Schema
}

// addColumn adds the column name of the type sql to d with the DEFAULT def,
// or none for "", and the value v of the events from before it.
func addColumn(t *testing.T, d sqlmodel.EventDef, name, sql, def string, v types.Value) {
	t.Helper()
	e := schemaOf(d)
	e.MaxColumnID++
	c := catalog.Column{ID: e.MaxColumnID, Name: name, Type: mustType(t, sql)}
	if def != "" {
		c.Default = &catalog.Expression{SQL: def}
	}
	e.Columns = append(e.Columns, withOrigin(t, c, v))
}

// eventsCases are the batches of each instant change of a Stream and of a
// Queue that the load sends.
func eventsCases() []eventsCase {
	int64Field := func(name string, id types.FieldID) types.Field {
		n, _ := types.NullableOf(types.Of(types.Int64))
		return types.Field{Name: name, ID: id, Type: n}
	}
	stringField := func(name string, id types.FieldID) types.Field {
		n, _ := types.NullableOf(types.Of(types.String))
		return types.Field{Name: name, ID: id, Type: n}
	}
	otherSize := func(_ *testing.T, d sqlmodel.EventDef) {
		if s := streamOf(d); s != nil {
			n, _ := s.MaxSize.Get()
			s.MaxSize = opt.Some(n + 1)
		} else {
			q := queueOf(d)
			n, _ := q.MaxSize.Get()
			q.MaxSize = opt.Some(n + 1)
		}
	}
	setOrigin := func(name string, v types.Value) func(t *testing.T, d sqlmodel.EventDef) {
		return func(t *testing.T, d sqlmodel.EventDef) {
			c := column(t, d, name)
			*c = withOrigin(t, *c, v)
		}
	}
	return []eventsCase{
		{name: "lower max_bytes", base: evTestStream, stmts: []string{"ALTER STREAM alt_ev_s SET max_bytes = 1MiB"},
			edit:   func(_ *testing.T, d sqlmodel.EventDef) { streamOf(d).MaxSize = opt.Some[uint64](1 << 20) },
			breaks: map[string]func(*testing.T, sqlmodel.EventDef){"settings": otherSize}},
		{name: "lower max_bytes_per_tenant and DROP_OLDEST", base: evTestStream, stmts: []string{"ALTER STREAM alt_ev_s SET max_bytes_per_tenant = 1MiB, on_full = 'DROP_OLDEST'"},
			edit: func(_ *testing.T, d sqlmodel.EventDef) {
				s := streamOf(d)
				s.MaxSizePerTenant, s.OnFull = opt.Some[uint64](1<<20), catalog.OnFullDropOldest
			},
			breaks: map[string]func(*testing.T, sqlmodel.EventDef){"settings": func(_ *testing.T, d sqlmodel.EventDef) { streamOf(d).OnFull = catalog.OnFullReject }}},
		{name: "max_age and no max_bytes", base: evTestStream, stmts: []string{"ALTER STREAM alt_ev_s SET max_age = 720h, max_bytes = NULL"},
			edit: func(_ *testing.T, d sqlmodel.EventDef) {
				s := streamOf(d)
				s.MaxAge = opt.Some(ids.DurationMicrosOf(720 * time.Hour))
				s.MaxSize = opt.None[uint64]()
			},
			breaks: map[string]func(*testing.T, sqlmodel.EventDef){"settings": func(_ *testing.T, d sqlmodel.EventDef) { streamOf(d).MaxAge = opt.None[ids.DurationMicros]() }}},
		{name: "queue settings", base: evTestQueue, stmts: []string{"ALTER QUEUE alt_ev_q SET max_delivering = 8, ack_wait = 10s, max_deliver = 5, max_bytes = 1MiB"},
			edit: func(_ *testing.T, d sqlmodel.EventDef) {
				q := queueOf(d)
				q.MaxInflight, q.AckWait, q.MaxDeliver, q.MaxSize = opt.Some[uint64](8), workload.Micros(10*time.Second), 5, opt.Some[uint64](1<<20)
			},
			breaks: map[string]func(*testing.T, sqlmodel.EventDef){"settings": otherSize}},
		{name: "ADD COLUMN Nullable", base: evTestStream, stmts: []string{"ALTER STREAM alt_ev_s ADD COLUMN c1 Nullable(INT64)"},
			edit:   func(t *testing.T, d sqlmodel.EventDef) { addColumn(t, d, "c1", "Nullable(INT64)", "", types.Null()) },
			breaks: map[string]func(*testing.T, sqlmodel.EventDef){"value from before it": setOrigin("c1", types.Int64Value(1))}},
		{name: "ADD COLUMN with a constant DEFAULT", base: evTestStream, stmts: []string{"ALTER STREAM alt_ev_s ADD COLUMN c2 INT64 DEFAULT 7"},
			edit: func(t *testing.T, d sqlmodel.EventDef) { addColumn(t, d, "c2", "INT64", "7", types.Int64Value(7)) },
			breaks: map[string]func(*testing.T, sqlmodel.EventDef){
				"value from before it": setOrigin("c2", types.Int64Value(8)),
				"highest column ID": func(t *testing.T, d sqlmodel.EventDef) {
					schemaOf(d).MaxColumnID++
					column(t, d, "c2").ID++
				},
			}},
		{name: "ADD COLUMN with the DEFAULT NOW() and DROP DEFAULT", base: evTestStream, stmts: []string{"ALTER STREAM alt_ev_s ADD COLUMN ct Nullable(TIMESTAMP) DEFAULT NOW()", "ALTER STREAM alt_ev_s ALTER COLUMN ct DROP DEFAULT"},
			edit: func(t *testing.T, d sqlmodel.EventDef) {
				addColumn(t, d, "ct", "Nullable(TIMESTAMP)", "", timestampAt(workload.ClockStart))
			},
			breaks: map[string]func(*testing.T, sqlmodel.EventDef){"after the commit stamp": setOrigin("ct", timestampAt(workload.ClockStart.Add(time.Hour)))}},
		{name: "DROP COLUMN", base: evTestStream, stmts: []string{"ALTER STREAM alt_ev_s DROP COLUMN v"},
			edit: func(t *testing.T, d sqlmodel.EventDef) {
				e := schemaOf(d)
				e.Columns = slices.DeleteFunc(e.Columns, func(c catalog.Column) bool { return c.Name == "v" })
			},
			breaks: map[string]func(*testing.T, sqlmodel.EventDef){"in place of": func(t *testing.T, d sqlmodel.EventDef) { column(t, d, "lk").Name = "v" }}},
		{name: "RENAME COLUMN", base: evTestStream, stmts: []string{"ALTER STREAM alt_ev_s RENAME COLUMN w TO w2"},
			edit:   func(t *testing.T, d sqlmodel.EventDef) { column(t, d, "w").Name = "w2" },
			breaks: map[string]func(*testing.T, sqlmodel.EventDef){"in place of": func(t *testing.T, d sqlmodel.EventDef) { column(t, d, "w2").Name = "w" }}},
		{name: "RENAME TO", base: evTestStream, stmts: []string{"ALTER STREAM alt_ev_s RENAME TO alt_ev_s2"},
			edit:  func(*testing.T, sqlmodel.EventDef) {},
			names: map[string]catalog.ObjectID{"alt_ev_s2": evTestID}},
		{name: "SET DEFAULT and DROP DEFAULT", base: evTestStream, stmts: []string{"ALTER STREAM alt_ev_s ALTER COLUMN v SET DEFAULT 'y'", "ALTER STREAM alt_ev_s ALTER COLUMN w SET DEFAULT 'z'", "ALTER STREAM alt_ev_s ALTER COLUMN w DROP DEFAULT"},
			edit:   func(t *testing.T, d sqlmodel.EventDef) { column(t, d, "v").Default = &catalog.Expression{SQL: "'y'"} },
			breaks: map[string]func(*testing.T, sqlmodel.EventDef){"DEFAULT": func(t *testing.T, d sqlmodel.EventDef) { column(t, d, "v").Default = &catalog.Expression{SQL: "'x'"} }}},
		{name: "SET DATA TYPE", base: evTestStream, stmts: []string{"ALTER STREAM alt_ev_s ALTER COLUMN p SET DATA TYPE Nullable(DECIMAL(12, 2))", "ALTER STREAM alt_ev_s ALTER COLUMN w SET DATA TYPE Nullable(STRING)"},
			edit: func(t *testing.T, d sqlmodel.EventDef) {
				column(t, d, "p").Type = mustType(t, "Nullable(DECIMAL(12, 2))")
				column(t, d, "w").Type = mustType(t, "Nullable(STRING)")
			},
			breaks: map[string]func(*testing.T, sqlmodel.EventDef){"DECIMAL(10, 2)": func(t *testing.T, d sqlmodel.EventDef) {
				column(t, d, "p").Type = mustType(t, "Nullable(DECIMAL(10, 2))")
			}}},
		{name: "DROP EXPRESSION", base: evTestStream, stmts: []string{"ALTER STREAM alt_ev_s ALTER COLUMN gx DROP EXPRESSION"},
			edit: func(t *testing.T, d sqlmodel.EventDef) { column(t, d, "gx").Generated = nil },
			breaks: map[string]func(*testing.T, sqlmodel.EventDef){"k * 10": func(t *testing.T, d sqlmodel.EventDef) {
				column(t, d, "gx").Generated = &catalog.Expression{SQL: "k * 10"}
			}}},
		{name: "ADD, RENAME, and DROP FIELD", base: evTestStream, stmts: []string{"ALTER STREAM alt_ev_s ALTER COLUMN s ADD FIELD c Nullable(INT64)", "ALTER STREAM alt_ev_s ALTER COLUMN s RENAME FIELD b TO bb", "ALTER STREAM alt_ev_s ALTER COLUMN s DROP FIELD a", "ALTER STREAM alt_ev_s ALTER COLUMN s ADD FIELD a Nullable(INT64)"},
			edit: func(t *testing.T, d sqlmodel.EventDef) {
				c := column(t, d, "s")
				c.Type, c.MaxFieldID = structOf(t, stringField("bb", 2), int64Field("c", 3), int64Field("a", 4)), 4
			},
			breaks: map[string]func(*testing.T, sqlmodel.EventDef){"a#1": func(t *testing.T, d sqlmodel.EventDef) {
				c := column(t, d, "s")
				c.Type = structOf(t, stringField("bb", 2), int64Field("c", 3), types.Field{Name: "a", ID: 1, Type: int64Field("a", 1).Type})
			}}},
		{name: "ADD LINK and DROP LINK", base: evTestStream, stmts: []string{"ALTER STREAM alt_ev_s ADD LINK el2 (k) TO alt_lnk", "ALTER STREAM alt_ev_s DROP LINK el"},
			edit: func(_ *testing.T, d sqlmodel.EventDef) {
				e := schemaOf(d)
				e.MaxLinkID++
				e.Links = []catalog.Link{{ID: e.MaxLinkID, Name: "el2", Columns: []catalog.ColumnID{1}, TargetTable: altEvLinkID, TargetSchema: "public", TargetName: "alt_lnk"}}
			},
			breaks: map[string]func(*testing.T, sqlmodel.EventDef){"links": func(_ *testing.T, d sqlmodel.EventDef) { schemaOf(d).Links = nil }}},
		{name: "DROP CONSTRAINT", base: evTestStream, stmts: []string{"ALTER STREAM alt_ev_s DROP CONSTRAINT ck"},
			edit: func(_ *testing.T, d sqlmodel.EventDef) { schemaOf(d).Checks = nil },
			breaks: map[string]func(*testing.T, sqlmodel.EventDef){"CHECK constraints": func(_ *testing.T, d sqlmodel.EventDef) {
				schemaOf(d).Checks = []catalog.Check{{ID: 1, Name: "ck", Condition: catalog.Expression{SQL: "k >= 0"}}}
			}}},
		{name: "ADD COLUMN and ADD CHECK", base: evTestStream, stmts: []string{"ALTER STREAM alt_ev_s ADD COLUMN st STRING DEFAULT 'V1'", "ALTER STREAM alt_ev_s ADD CONSTRAINT st_ck CHECK (st IN ('V1', 'V2'))"},
			edit: func(t *testing.T, d sqlmodel.EventDef) {
				addColumn(t, d, "st", "STRING", "'V1'", types.StringValue("V1"))
				e := schemaOf(d)
				e.MaxConstraintID++
				e.Checks = append(e.Checks, catalog.Check{ID: e.MaxConstraintID, Name: "st_ck", Condition: catalog.Expression{SQL: "st IN ('V1', 'V2')"}})
			},
			breaks: map[string]func(*testing.T, sqlmodel.EventDef){"CHECK constraints": func(_ *testing.T, d sqlmodel.EventDef) { schemaOf(d).Checks = schemaOf(d).Checks[:1] }}},
		{name: "queue ADD COLUMN, RENAME COLUMN, and DROP COLUMN", base: evTestQueue, stmts: []string{"ALTER QUEUE alt_ev_q ADD COLUMN c Nullable(INT64) DEFAULT 6", "ALTER QUEUE alt_ev_q RENAME COLUMN c TO cr", "ALTER QUEUE alt_ev_q DROP COLUMN w"},
			edit: func(t *testing.T, d sqlmodel.EventDef) {
				addColumn(t, d, "cr", "Nullable(INT64)", "6", types.Int64Value(6))
				e := schemaOf(d)
				e.Columns = slices.DeleteFunc(e.Columns, func(c catalog.Column) bool { return c.Name == "w" })
			},
			breaks: map[string]func(*testing.T, sqlmodel.EventDef){"value from before it": setOrigin("cr", types.Null())}},
		{name: "queue RENAME TO", base: evTestQueue, stmts: []string{"ALTER QUEUE alt_ev_q RENAME TO alt_ev_q2"},
			edit:  func(*testing.T, sqlmodel.EventDef) {},
			names: map[string]catalog.ObjectID{"alt_ev_q2": evTestID}},
	}
}

// TestEventAltersReplayEachChange runs each batch of eventsCases on the
// model of the events, and checks it against the definition that the
// server writes for it, which it accepts, and against each edit of that
// definition, which it reports as a violation of TX-2 or of TX-7. A RENAME
// TO whose entry does not move the name is a violation too.
func TestEventAltersReplayEachChange(t *testing.T) {
	at := workload.ClockStart.Add(time.Minute)
	for _, tc := range eventsCases() {
		t.Run(tc.name, func(t *testing.T) {
			name := "alt_ev_s"
			if strings.HasPrefix(tc.base, "CREATE QUEUE") {
				name = "alt_ev_q"
			}
			base := eventsDefOf(t, evTestID, tc.base)
			run := func(edit func(*testing.T, sqlmodel.EventDef), names map[string]catalog.ObjectID) []string {
				b := eventsBatch(t, name, base)
				if err := runEvents(b, tc.stmts...); err != nil {
					t.Fatalf("the batch %q fails on the model: %v", tc.stmts, err)
				}
				got := base.Clone()
				tc.edit(t, got)
				if edit != nil {
					edit(t, got)
				}
				return checkEventsEntry(b, got, names, at)
			}
			if vs := run(nil, tc.names); len(vs) > 0 {
				t.Fatalf("the checks report %q on the definition of the batch %q, want none", vs, tc.stmts)
			}
			for text, edit := range tc.breaks {
				vs := run(edit, tc.names)
				if len(vs) != 1 || !strings.Contains(vs[0], text) {
					t.Errorf("the checks report %q on the definition with the edit %q, want one violation that says %q", vs, text, text)
				}
			}
			if len(tc.names) > 0 {
				if vs := run(nil, map[string]catalog.ObjectID{}); len(vs) != 1 || !strings.Contains(vs[0], "RENAME TO") {
					t.Errorf("the checks report %q on an entry that keeps the name, want a violation of the RENAME TO", vs)
				}
			}
		})
	}
}

// TestEventAltersFailTheCheckOnTheValuesFromBefore runs ADD COLUMN and ADD
// CHECK in one batch whose condition is FALSE on the DEFAULT of the column:
// the statement fails with CHECK_VIOLATION on the model, as the server
// fails it.
func TestEventAltersFailTheCheckOnTheValuesFromBefore(t *testing.T) {
	b := eventsBatch(t, "alt_ev_s", eventsDefOf(t, evTestID, evTestStream))
	err := runEvents(b, "ALTER STREAM alt_ev_s ADD COLUMN sx STRING DEFAULT 'V3'", "ALTER STREAM alt_ev_s ADD CONSTRAINT sx_ck CHECK (sx IN ('V1', 'V2'))")
	fe, ok := errors.AsType[*sqlmodel.FailError](err)
	if !ok || fe.Fails&sqlmodel.FailCheck == 0 {
		t.Fatalf("the batch fails with %v, want a failure of CHECK_VIOLATION", err)
	}
	b = eventsBatch(t, "alt_ev_s", eventsDefOf(t, evTestID, evTestStream))
	if err := runEvents(b, "ALTER STREAM alt_ev_s ADD COLUMN sx STRING DEFAULT 'V1'", "ALTER STREAM alt_ev_s ADD CONSTRAINT sx_ck CHECK (sx IN ('V1', 'V2'))"); err != nil {
		t.Fatalf("the batch whose DEFAULT holds fails with %v, want none", err)
	}
}

// TestEventAltersReportAWriteThatNoStatementGives checks the definitions that
// an entry writes and that no statement of its batch gives: of a Queue, and
// a name of an object of the changes.
func TestEventAltersReportAWriteThatNoStatementGives(t *testing.T) {
	b := eventsBatch(t, "alt_ev_q", eventsDefOf(t, evTestID, evTestQueue))
	vs := checkEventsEntry(b, eventsDefOf(t, evTestID, evTestQueue), map[string]catalog.ObjectID{"alt_ev_q9": evTestID}, workload.ClockStart)
	if len(vs) != 2 || !strings.Contains(vs[0], "the name alt_ev_q9") || !strings.Contains(vs[1], "no statement of the batch creates or changes") {
		t.Fatalf("the checks report %q, want the name and the definition that no statement gives", vs)
	}
}

// TestEventCreateFollowsItsStatement checks the definition of a CREATE
// STREAM of the load: its columns, TENANT KEY, and settings.
func TestEventCreateFollowsItsStatement(t *testing.T) {
	p, err := syntax.Parse(evTestStream)
	if err != nil {
		t.Fatal(err)
	}
	d := eventsDefOf(t, evTestID, evTestStream)
	if err := sqlmodel.SameCreatedEvents(p.Statement, d); err != nil {
		t.Fatalf("SameCreatedEvents = %v on the definition of the statement, want nil", err)
	}
	other := d.Clone()
	streamOf(other).MaxSizePerTenant = opt.Some[uint64](1)
	if err := sqlmodel.SameCreatedEvents(p.Statement, other); err == nil || !strings.Contains(err.Error(), "settings") {
		t.Errorf("SameCreatedEvents = %v on other settings, want an error of the settings", err)
	}
	other = d.Clone()
	streamOf(other).Schema.Columns[1].Name = "w2"
	if err := sqlmodel.SameCreatedEvents(p.Statement, other); err == nil || !strings.Contains(err.Error(), "columns") {
		t.Errorf("SameCreatedEvents = %v on other columns, want an error of the columns", err)
	}
}

// timestampAt returns the TIMESTAMP of the time at.
func timestampAt(at time.Time) types.Value {
	ts, _ := timeval.TimestampFromMicros(at.UnixMicro())
	return types.TimestampValue(ts)
}

// TestEventStraddlesEndAsTheChangesSay gives checkEventStraddles a
// Transaction of each kind across an ALTER STREAM of the same worker. Each
// that ends as the rules of the changes say counts its scene, a commit that
// the change forbids breaks TX-3, and another error OP-1. A Transaction
// across an ALTER TABLE is no Transaction across a change of the events.
func TestEventStraddlesEndAsTheChangesSay(t *testing.T) {
	change := history.Op{ID: 1, Worker: 0, Invoked: 2, Ended: 3, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "ALTER STREAM alt_ev_s DROP COLUMN d0"}}}}}
	tx := func(kind string, outcome history.Outcome, reason string) history.Op {
		return history.Op{ID: 0, Worker: 0, Invoked: 1, Ended: 4, Outcome: outcome, Reason: reason, Request: &history.Request{Body: history.TransactionRequest{Straddle: opt.Some(kind)}}}
	}
	conflict, notFound := reasons.TxConflict.Reason(), reasons.ObjectNotFound.Reason()
	for _, tc := range []struct {
		kind              string
		outcome           history.Outcome
		reason, invariant string
	}{
		{kind: workload.StraddleReadOnly, outcome: history.OK},
		{kind: workload.StraddleDisjointWrite, outcome: history.OK},
		{kind: workload.StraddleAddColumnWrite, outcome: history.OK},
		{kind: workload.StraddleUnusedPartWrite, outcome: history.OK},
		{kind: workload.StraddleWriteDropped, outcome: history.Fail, reason: notFound},
		{kind: workload.StraddleReadDroppedWrite, outcome: history.Fail, reason: conflict},
		{kind: workload.StraddleUsedPartWrite, outcome: history.Fail, reason: conflict},
		{kind: workload.StraddleUsedPartWrite, outcome: history.OK, invariant: "TX-3"},
		{kind: workload.StraddleWriteDropped, outcome: history.OK, invariant: "TX-3"},
		{kind: workload.StraddleReadDroppedWrite, outcome: history.OK, invariant: "TX-3"},
		{kind: workload.StraddleDisjointWrite, outcome: history.Fail, reason: conflict, invariant: "OP-1"},
		{kind: workload.StraddleUsedPartWrite, outcome: history.Fail, reason: reasons.LeaderUnavailable.Reason()},
	} {
		t.Run(tc.kind+"/"+string(tc.outcome)+tc.reason, func(t *testing.T) {
			c := &TxChecker{ops: []history.Op{tx(tc.kind, tc.outcome, tc.reason), change}}
			ddlcheck.CheckEventStraddles(c.eventStraddleEnv())
			scene := EventStraddleScenes[tc.kind]
			switch {
			case tc.invariant != "":
				if len(c.Violations()) != 1 || c.Violations()[0].Invariant != tc.invariant || c.Scenes()[scene] != 0 {
					t.Fatalf("checkEventStraddles reported %v and the scenes %v, want one violation of %s and no scene", c.Violations(), c.Scenes(), tc.invariant)
				}
			case workload.NoAnswer(tc.reason) && tc.outcome == history.Fail:
				if len(c.Violations()) > 0 || c.Scenes()[scene] != 0 {
					t.Fatalf("checkEventStraddles reported %v and the scenes %v on a failure without an answer, want neither", c.Violations(), c.Scenes())
				}
			default:
				if len(c.Violations()) > 0 || c.Scenes()[scene] != 1 {
					t.Fatalf("checkEventStraddles reported %v and the scenes %v, want the scene %s alone", c.Violations(), c.Scenes(), scene)
				}
			}
		})
	}
	table := change
	table.Request = &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "ALTER TABLE alta DROP COLUMN dk0"}}}}
	c := &TxChecker{ops: []history.Op{tx(workload.StraddleWriteDropped, history.OK, ""), table}}
	ddlcheck.CheckEventStraddles(c.eventStraddleEnv())
	if len(c.Violations()) > 0 {
		t.Fatalf("checkEventStraddles reported %v on a Transaction across an ALTER TABLE, want none", c.Violations())
	}
}

// TestCountAlterScenesCountsEventProbesAndLimits counts the scenes of the
// requests of the worker of the changes that failed by their plans: an
// ALTER STREAM that the rules forbid, and an EMIT over a lowered limit. A
// failure with another reason than the plan, and a failure of a request out
// of the plan, count no scene.
func TestCountAlterScenesCountsEventProbesAndLimits(t *testing.T) {
	planned := func(reason, failsWith, sql string) history.Op {
		fail := opt.None[string]()
		if failsWith != "" {
			fail = opt.Some(failsWith)
		}
		return history.Op{Outcome: history.Fail, Reason: reason, Request: &history.Request{Planned: true, FailsWith: fail, Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: sql}}}}}
	}
	invalid, full, quota := reasons.InvalidRequest.Reason(), reasons.BufferFull.Reason(), reasons.TenantQuotaExceeded.Reason()
	emit := "EMIT INTO alt_ev_cap (k, pad) VALUES ($p1, $p2)"
	ops := []history.Op{
		planned(invalid, invalid, "ALTER STREAM alt_ev_s ADD INDEX (k)"),
		planned(reasons.CheckViolation.Reason(), reasons.CheckViolation.Reason(), "ALTER QUEUE alt_ev_q ADD COLUMN sx STRING DEFAULT 'V3'"),
		planned(full, full, emit),
		planned(quota, quota, emit),
		planned(full, quota, emit),
		planned(invalid, "", "ALTER STREAM alt_ev_s ADD INDEX (k)"),
	}
	ops = append(ops, history.Op{Outcome: history.Fail, Reason: full, Request: &history.Request{FailsWith: opt.Some(full), Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: emit}}}}})
	c := &TxChecker{probes: probecheck.NewChecker(len(ops))}
	s := CountAlterScenes(ops, c, nil)
	if s[SceneEventsAlterProbe] != 2 || s[SceneEventsLimitRejected] != 2 {
		t.Fatalf("countAlterScenes = %v, want 2 probes and 2 rejections of a limit", s)
	}
	for _, name := range EventAlterSceneNames {
		if _, ok := s[name]; !ok {
			t.Errorf("countAlterScenes has no count of the scene %s", name)
		}
	}
}

func TestCountAlterScenesSkipsEntryOps(t *testing.T) {
	p, err := syntax.Parse("ALTER TABLE " + workload.AltTypes + " ALTER COLUMN c DROP DEFAULT")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		ops  []history.Op
		sql  string
	}{
		{
			name: "only entry op",
			ops:  []history.Op{{ID: 0, Request: nil}},
		},
		{
			name: "entry op alongside part-changing alter",
			ops: []history.Op{
				{ID: 0, Request: nil},
				{ID: 1, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{}}},
			},
			sql: "ALTER TABLE " + workload.AltTypes + " ALTER COLUMN c DROP DEFAULT",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &TxChecker{ops: tc.ops, idem: idempotency.NewTracker(len(tc.ops)), probes: probecheck.NewChecker(len(tc.ops))}
			if tc.sql != "" {
				c.probes.Statements()[1] = []syntax.Statement{p.Statement}
			}
			s := CountAlterScenes(tc.ops, c, nil)
			for _, name := range []string{SceneWritesAcrossPartChange, SceneEventsAlterProbe, SceneEventsLimitRejected} {
				if s[name] != 0 {
					t.Errorf("scene %s = %d, want 0", name, s[name])
				}
			}
		})
	}
}

type heldBytesView struct {
	checkcore.StreamView
	all, tenant uint64
}

func (v heldBytesView) HeldBytes(_ logentry.StreamID, _ ids.ShardID, scope checkcore.HeldScope) (uint64, bool) {
	switch scope.(type) {
	case checkcore.AllHeld:
		return v.all, true
	case checkcore.TenantHeld:
		return v.tenant, true
	default:
		return 0, false
	}
}

// TestEventLimitsHoldAtTheAppends checks EV-9 on an append to an object of
// the changes after a change that lowered its limits: the bytes of the
// object and of the tenant of the event are at most the limits of the
// definition before the entry.
func TestEventLimitsHoldAtTheAppends(t *testing.T) {
	d := eventsDefOf(t, evTestID, "CREATE STREAM alt_ev_cap (k INT64) SET max_bytes = 1MiB, max_bytes_per_tenant = 1MiB")
	ce := checkcore.StreamEventView{Tenant: opt.Some("a"), Stream: logentry.StreamID(evTestID), Shard: "s"}
	for _, tc := range []struct {
		name          string
		all, ofTenant uint64
		want          string
	}{
		{name: "within the limits", all: 1 << 20, ofTenant: 1 << 20},
		{name: "over max_bytes", all: 1<<20 + 1, ofTenant: 1, want: "max_bytes of"},
		{name: "over max_bytes_per_tenant", all: 1, ofTenant: 1<<20 + 1, want: "max_bytes_per_tenant"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &TxChecker{model: txmodel.NewModel(sqlmodel.DefaultTenantLayout()), ddl: ddlcheck.NewChecker(), streams: streamcheck.NewChecker(), consumers: consumercheck.NewChecker(), fences: fencecheck.NewChecker(sqlmodel.DefaultTenantLayout()), schedules: schedulecheck.NewChecker()}
			c.ddl.History().Seed("alt_ev_cap", 1, d)
			c.ddl.CheckEventLimits(heldBytesView{StreamView: &c.streams, all: tc.all, tenant: tc.ofTenant}, &c.findings, 3, slices.Values([]checkcore.StreamEventView{ce}))
			switch {
			case tc.want == "" && len(c.Violations()) > 0:
				t.Fatalf("checkEventLimits reported %v, want none", c.Violations())
			case tc.want != "" && (len(c.Violations()) != 1 || c.Violations()[0].Invariant != "EV-9" || !strings.Contains(c.Violations()[0].Message, tc.want)):
				t.Fatalf("checkEventLimits reported %v, want a violation of EV-9 of the %s", c.Violations(), tc.want)
			}
		})
	}
}

// TestDefaultNowUsesCommitStampNotEntryDate checks that ALTER TABLE ADD COLUMN
// DEFAULT NOW(), ALTER STREAM ADD COLUMN DEFAULT NOW(), and INSERT DEFAULT NOW()
// validate NOW() against the entry's monotonic commit stamp rather than its
// wall-clock date when W jumped backward before commit.
func TestDefaultNowUsesCommitStampNotEntryDate(t *testing.T) {
	nowVal := workload.ClockStart.Add(time.Hour).Truncate(time.Microsecond)
	entryDate := nowVal.Add(-40 * time.Hour)
	commitStamp := ids.StampOf(nowVal)

	recorded := opt.Some(idempotency.NewCommitClock(entryDate, commitStamp))

	newChecker := func(t *testing.T, sql string, clock opt.Val[idempotency.CommitClock]) (*TxChecker, *txmodel.Model, []syntax.Statement, []history.Step) {
		t.Helper()
		m := txmodel.NewModel(sqlmodel.DefaultTenantLayout())
		p, err := syntax.Parse(sql)
		if err != nil {
			t.Fatal(err)
		}
		steps := []history.Step{{SQL: sql}}
		ops := []history.Op{{ID: 1, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: steps}}}}
		idem := idempotency.NewTracker(1)
		idem.RecordCommit(2, clock)
		c := &TxChecker{
			ops:       ops,
			model:     m,
			ddl:       ddlcheck.NewChecker(),
			idem:      idem,
			probes:    probecheck.NewChecker(1),
			tables:    tablecheck.NewTracker(),
			streams:   streamcheck.NewChecker(),
			consumers: consumercheck.NewChecker(),
			fences:    fencecheck.NewChecker(sqlmodel.DefaultTenantLayout()),
			schedules: schedulecheck.NewChecker(),
		}
		if err := c.probes.ReadRequests(c.ops, c.idem.Index(), &c.findings, staticRefusalAll(c.probes.Statements)); err != nil {
			t.Fatalf("ReadRequests: %v", err)
		}
		return c, m, []syntax.Statement{p.Statement}, steps
	}

	tableOrigin := func(t *testing.T, c catalog.Column, v types.Value) catalog.Column {
		t.Helper()
		nsID, err := types.ParseName("schema", "public")
		if err != nil {
			t.Fatal(err)
		}
		objID, err := types.ParseName("object", "t")
		if err != nil {
			t.Fatal(err)
		}
		b, err := codec.OriginDefaultIdent(catalog.KindTable, "public.t", dberr.Qualified(dberr.IdentOf(nsID), dberr.IdentOf(objID)), c, v)
		if err != nil {
			t.Fatal(err)
		}
		c.OriginDefault = b
		return c
	}

	t.Run("ALTER TABLE ADD COLUMN DEFAULT NOW()", func(t *testing.T) {
		tbl := catalog.NewTable(10)
		k, err := tbl.AddColumn("k", types.Of(types.Int64))
		if err != nil {
			t.Fatal(err)
		}
		if err := tbl.SetPrimaryKey("t_pk", []catalog.ColumnID{k}); err != nil {
			t.Fatal(err)
		}
		nullableTS, err := types.NullableOf(types.Of(types.Timestamp))
		if err != nil {
			t.Fatal(err)
		}
		runCase := func(t *testing.T, clock opt.Val[idempotency.CommitClock], origin time.Time) ProbeOutcome {
			t.Helper()
			c, m, stmts, steps := newChecker(t, "ALTER TABLE t ADD COLUMN bt Nullable(TIMESTAMP) DEFAULT NOW()", clock)
			applyTableFixture(t, m, 1, "t", tbl)
			got := tbl.Clone()
			btID, err := got.AddColumn("bt", nullableTS)
			if err != nil {
				t.Fatal(err)
			}
			pos, ok := got.ColumnIndex(btID)
			if !ok {
				t.Fatalf("missing added column %d", btID)
			}
			col := got.Columns[pos]
			col.Default = &catalog.Expression{SQL: "NOW()"}
			col.HasOriginDefault = true
			got.Columns[pos] = tableOrigin(t, col, timestampAt(origin))
			ch := txmodel.NewEntryChanges()
			ch.Tables[tbl.ID] = got
			out, err := c.checkEntryAs(2, 0, ch, stmts, steps, 0)
			if err != nil {
				t.Fatalf("checkEntryAs: %v", err)
			}
			return out
		}
		if out := runCase(t, recorded, nowVal); !out.Clean() {
			t.Fatalf("valid origin at commit stamp with earlier entry date reported %v, want none", out.Violations())
		}
		out := runCase(t, recorded, nowVal.Add(time.Microsecond))
		if len(out.Violations()) != 1 || out.Violations()[0].Invariant != "TX-7" || !strings.Contains(out.Violations()[0].Message, "after the commit stamp") {
			t.Fatalf("origin after commit stamp reported %v, want single TX-7 after the commit stamp", out.Violations())
		}
		if out := runCase(t, opt.None[idempotency.CommitClock](), nowVal.Add(time.Microsecond)); !out.Clean() {
			t.Fatalf("origin of a commit with no recorded stamp reported %v, want no upper bound", out.Violations())
		}
	})

	t.Run("ALTER STREAM ADD COLUMN DEFAULT NOW()", func(t *testing.T) {
		base := eventsDefOf(t, evTestID, evTestStream)
		runCase := func(t *testing.T, clock opt.Val[idempotency.CommitClock], origin time.Time) ProbeOutcome {
			t.Helper()
			c, _, stmts, steps := newChecker(t, "ALTER STREAM alt_ev_s ADD COLUMN ct Nullable(TIMESTAMP) DEFAULT NOW()", clock)
			c.ddl.History().Seed("alt_ev_s", 1, base)
			got := base.Clone()
			addColumn(t, got, "ct", "Nullable(TIMESTAMP)", "NOW()", timestampAt(origin))
			ch := txmodel.NewEntryChanges()
			ch.Streams[evTestID] = streamOf(got)
			out, err := c.checkEntryAs(2, 0, ch, stmts, steps, 0)
			if err != nil {
				t.Fatalf("checkEntryAs: %v", err)
			}
			return out
		}
		if out := runCase(t, recorded, nowVal); !out.Clean() {
			t.Fatalf("valid stream origin at commit stamp with earlier entry date reported %v, want none", out.Violations())
		}
		out := runCase(t, recorded, nowVal.Add(time.Microsecond))
		if len(out.Violations()) != 1 || out.Violations()[0].Invariant != "TX-7" || !strings.Contains(out.Violations()[0].Message, "after the commit stamp") {
			t.Fatalf("stream origin after commit stamp reported %v, want single TX-7 after the commit stamp", out.Violations())
		}
		if out := runCase(t, opt.None[idempotency.CommitClock](), nowVal.Add(time.Microsecond)); !out.Clean() {
			t.Fatalf("origin of a commit with no recorded stamp reported %v, want no upper bound", out.Violations())
		}
	})

	t.Run("INSERT DEFAULT NOW()", func(t *testing.T) {
		tbl := catalog.NewTable(11)
		k, err := tbl.AddColumn("k", types.Of(types.Int64))
		if err != nil {
			t.Fatal(err)
		}
		ct, err := tbl.AddColumn("ct", types.Of(types.Timestamp))
		if err != nil {
			t.Fatal(err)
		}
		pos, _ := tbl.ColumnIndex(ct)
		tbl.Columns[pos].Default = &catalog.Expression{SQL: "NOW()"}
		if err := tbl.SetPrimaryKey("t_pk", []catalog.ColumnID{k}); err != nil {
			t.Fatal(err)
		}
		runCase := func(t *testing.T, clock opt.Val[idempotency.CommitClock], written time.Time) ProbeOutcome {
			t.Helper()
			c, m, stmts, steps := newChecker(t, "INSERT INTO t (k) VALUES (1)", clock)
			applyTableFixture(t, m, 1, "t", tbl)
			rowVals := []history.Value{history.Int64Value(1), history.TimestampValue(written.Unix(), int32(written.Nanosecond()))}
			rawKey, err := txmodel.RowRawKey(tbl, rowVals)
			if err != nil {
				t.Fatal(err)
			}
			rk, err := sqlmodel.RowKey(tbl, rowVals)
			if err != nil {
				t.Fatal(err)
			}
			ctrKey, err := tablekey.RowIdCounterKey(tbl.ID, keyspace.NoTenant())
			if err != nil {
				t.Fatal(err)
			}
			mapKey, err := tablekey.RowIdMapKey(tbl.ID, keyspace.NoTenant(), 1)
			if err != nil {
				t.Fatal(err)
			}
			_, _, pkBytes, err := tablekey.DecodeTableRowPrefix(rawKey, 0)
			if err != nil {
				t.Fatal(err)
			}
			ch := txmodel.NewEntryChanges()
			ch.Puts[string(rawKey)] = nil
			ch.RowTables[string(rawKey)] = tbl
			ch.Stored[string(rawKey)] = txmodel.StoredRow{Key: rk, Values: rowVals, RowID: 1}
			ch.RowIDCounters[string(ctrKey)] = encodeRowIDCounterFixture(t, 1)
			ch.Entries[string(mapKey)] = true
			ch.EntryValues[string(mapKey)] = pkBytes
			out, err := c.checkEntryAs(2, 0, ch, stmts, steps, 0)
			if err != nil {
				t.Fatalf("checkEntryAs: %v", err)
			}
			return out
		}
		if out := runCase(t, recorded, nowVal); !out.Clean() {
			t.Fatalf("valid INSERT DEFAULT NOW() at commit stamp with earlier entry date reported %v, want none", out.Violations())
		}
		out := runCase(t, recorded, nowVal.Add(time.Microsecond))
		if len(out.Violations()) != 1 || !strings.Contains(out.Violations()[0].Message, "ct") {
			t.Fatalf("INSERT DEFAULT NOW() after commit stamp reported %v, want single violation on ct", out.Violations())
		}
		if out := runCase(t, opt.None[idempotency.CommitClock](), nowVal.Add(time.Microsecond)); !out.Clean() {
			t.Fatalf("INSERT DEFAULT NOW() of a commit with no recorded stamp reported %v, want no upper bound", out.Violations())
		}
	})
}

// TestAnEmitThatNamesAMissingNameDoesNotRunOnTheState runs EMIT statements
// on the state after RENAME COLUMN n TO m of the table t: into a Stream of
// the load from t, and into an object of the changes from another one. An
// EMIT whose FROM names n, which the state does not have, fails there with
// an error of a missing name, so the checks run it in the names of its
// snapshot. One that names m, and one whose FROM reads an object of the
// changes of the state, run.
func TestAnEmitThatNamesAMissingNameDoesNotRunOnTheState(t *testing.T) {
	tbl := catalog.NewTable(10)
	k, err := tbl.AddColumn("k", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddColumn("m", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := tbl.SetPrimaryKey("t_pk", []catalog.ColumnID{k}); err != nil {
		t.Fatal(err)
	}
	m := txmodel.NewModel(sqlmodel.DefaultTenantLayout())
	applyTableFixture(t, m, 1, "t", tbl)
	nullable, err := types.NullableOf(types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	schema := catalog.EventSchema{ColumnSchema: catalog.ColumnSchema{Columns: []catalog.Column{{ID: 1, Name: "k", Type: types.Of(types.Int64)}, {ID: 2, Name: "c", Type: nullable}}, MaxColumnID: 2}}
	ddl := ddlcheck.NewChecker()
	for id, name := range map[catalog.ObjectID]string{21: "alt_ev_a", 22: "alt_ev_b"} {
		ddl.History().Seed(name, 1, sqlmodel.NewStreamEventDef(&catalog.Stream{ID: id, Schema: schema}))
	}
	c := &TxChecker{model: m, ddl: ddl, idem: idempotency.NewTracker(0), probes: probecheck.NewChecker(0), streams: streamcheck.NewChecker(), consumers: consumercheck.NewChecker(), fences: fencecheck.NewChecker(sqlmodel.DefaultTenantLayout()), schedules: schedulecheck.NewChecker()}
	if err := c.streams.Apply(c.streamEnv(), 0, -1, streamcheck.ApplyChanges{
		StreamNames: map[string]catalog.ObjectID{"ev_a": 20},
		Streams:     map[catalog.ObjectID]*catalog.Stream{20: {ID: 20, Schema: schema}},
	}); err != nil {
		t.Fatal(err)
	}
	for _, f := range []struct {
		sql     string
		missing bool
	}{
		{"EMIT INTO ev_a (k, c) VALUES (h.k, h.n) FROM t AS h", true},
		{"EMIT INTO ev_a (k, c) VALUES (h.k, h.m) FROM t AS h", false},
		{"EMIT INTO alt_ev_a (k, c) VALUES (h.k, h.n) FROM t AS h", true},
		{"EMIT INTO alt_ev_a (k, c) VALUES (h.k, h.c) FROM alt_ev_b AS h", false},
	} {
		p, perr := syntax.Parse(f.sql)
		if perr != nil {
			t.Fatal(perr)
		}
		b := txmodel.NewBatchRun(c.batchConfig(txmodel.BatchRunConfig{
			Model:        m,
			Changes:      txmodel.NewEntryChanges(),
			EventHist:    c.ddl.History(),
			Tenant:       "",
			SharedTables: nil,
			IDs:          sqlmodel.AnyVolatile{},
			Numbers:      nil,
			Recorded:     nil,
			MissingName:  c.ddl.MissingNameAt(c.streams.StreamTableNames, c.streams.StreamTable, 1),
			EmitFails:    nil,
			EmitResult:   nil,
			DLQFails:     nil,
		}, time.Unix(1, 0), 1))
		_, err := b.Run(p.Statement, nil)
		if got := sqlmodel.MissingName(err); got != f.missing || !got && err != nil {
			t.Errorf("the run of %q = %v, want a missing name %v", f.sql, err, f.missing)
		}
	}
}
