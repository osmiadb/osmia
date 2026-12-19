package bind

import (
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// eventTargets is a catalog with the untyped Stream ev and its Consumer w,
// the Queue q with TENANT KEY of the tenant type 9, the Queue g with a
// column and no TENANT KEY, and the table t.
type eventTargets struct {
	objects map[catalog.ObjectID]catalog.Descriptor
	names   map[string]catalog.ObjectID
}

func newEventTargets(t *testing.T) eventTargets {
	t.Helper()
	ev := catalog.NewStream(40)
	ev.Consumers = []catalog.AttachedConsumer{{ID: 41, Namespace: catalog.PublicID, Schema: "public", Name: "w"}}
	col := catalog.Column{ID: 1, Name: "tn", Type: types.Of(types.String)}
	q := &catalog.Queue{ID: 42, Schema: catalog.EventSchema{ColumnSchema: catalog.ColumnSchema{Columns: []catalog.Column{col}, TenantColumn: 1, TenantType: 9}}}
	g := &catalog.Queue{ID: 43, Schema: catalog.EventSchema{ColumnSchema: catalog.ColumnSchema{Columns: []catalog.Column{col}}}}
	return eventTargets{
		objects: map[catalog.ObjectID]catalog.Descriptor{
			40: ev, 41: &catalog.Consumer{ID: 41, Stream: 40, StreamSchema: "public", StreamName: "ev"}, 42: q, 43: g, 7: items(t),
		},
		names: map[string]catalog.ObjectID{"ev": 40, "w": 41, "q": 42, "g": 43, "t": 7},
	}
}

func (c eventTargets) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	if ns == catalog.NoNamespace && name == catalog.PublicName {
		return catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID}, true, nil
	}
	id, ok := c.names[name]
	if ns != catalog.PublicID || !ok {
		return catalog.NameTarget{}, false, nil
	}
	return c.objects[id].Object(), true, nil
}

func (c eventTargets) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	d, ok := c.objects[id]
	return d, ok, nil
}

// bindSettleSQL binds sql on the catalog of newEventTargets, in a
// transaction of the tenant tn.
func bindSettleSQL(t *testing.T, sql string, tn tenant.Key) (Bound, error) {
	t.Helper()
	p, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	c := newEventTargets(t)
	return Bind(p, Catalog{Uses: c, Reads: c}, Request{Scope: ScopeOf(tn)})
}

// ACK, NAK, DEFER, and TERM bind their target, their receipt and REASON as
// STRING, and DELAY as INTERVAL. NULL binds in each place, and the
// statement checks it when it runs. A subquery of an expression is a
// subquery of the statement.
func TestSettleBindsItsParts(t *testing.T) {
	for _, c := range []struct {
		sql           string
		params        []types.Type
		action        statements.Kind
		delay, reason bool
		subqueries    int
	}{
		{sql: "ACK ON w 'r'", action: statements.Ack},
		{sql: "ACK ON w $p1", params: []types.Type{types.Of(types.String)}, action: statements.Ack},
		{sql: "ACK ON public.w NULL", action: statements.Ack},
		{sql: "ACK ON w (SELECT 'r')", action: statements.Ack, subqueries: 1},
		{sql: "NAK ON w 'r'", action: statements.Nak},
		{sql: "NAK ON w 'r' DELAY INTERVAL '10 minutes'", action: statements.Nak, delay: true},
		{sql: "NAK ON w 'r' DELAY $p1 REASON $p2", params: []types.Type{types.Of(types.Interval), types.Of(types.String)}, action: statements.Nak, delay: true, reason: true},
		{sql: "NAK ON w 'r' DELAY NULL REASON NULL", action: statements.Nak, delay: true, reason: true},
		{sql: "DEFER ON w 'r' DELAY INTERVAL '30 seconds'", action: statements.Defer, delay: true},
		{sql: "DEFER ON w 'r' DELAY $p1 REASON 'rate limited'", params: []types.Type{types.Of(types.Interval)}, action: statements.Defer, delay: true, reason: true},
		{sql: "TERM ON w 'r' REASON 'invalid order'", action: statements.Term, reason: true},
		{sql: "TERM ON w 'r' REASON 'a' || 'b'", action: statements.Term, reason: true},
	} {
		b, err := bindSettleSQL(t, c.sql, tenant.Key{})
		if err != nil {
			t.Errorf("%s: %v", c.sql, err)
			continue
		}
		s, ok := b.Statement.(*Settle)
		switch {
		case !ok:
			t.Errorf("%s bound to %T, want *Settle", c.sql, b.Statement)
		case s.Action != c.action || s.Receipt == nil || (s.Delay != nil) != c.delay || (s.Reason != nil) != c.reason || len(s.Subqueries) != c.subqueries:
			t.Errorf("%s bound to the action %s, the receipt %v, the delay %v, the reason %v, and %d subqueries", c.sql, s.Action, s.Receipt, s.Delay, s.Reason, len(s.Subqueries))
		case s.Target != (EventTarget{Kind: catalog.KindConsumer, ID: 41, Stream: 40, Schema: "public", Object: "w", Name: "public.w", NameIdent: qualifiedIdent("public.w")}):
			t.Errorf("%s bound to the target %+v, want the Consumer w of the Stream ev", c.sql, s.Target)
		}
		if len(b.Params) != len(c.params) {
			t.Errorf("%s inferred %d params, want %d", c.sql, len(b.Params), len(c.params))
			continue
		}
		for i, want := range c.params {
			if !b.Params[i].Type.NonNull().Equal(want) {
				t.Errorf("%s param %d inferred %s, want base %s", c.sql, i, b.Params[i].Type, want)
			}
		}
	}
}

// A settlement names a Consumer or a Queue, and a CANCEL a Stream or a
// Queue: another name fails with OBJECT_NOT_FOUND. The target fixes the
// partition of the transaction before the statement reads its receipt: a
// target with TENANT KEY takes a transaction of a tenant of its tenant
// type, and a target whose events have columns and no tenant a transaction
// without a tenant; the untyped Stream takes any. Another transaction fails
// with INVALID_REQUEST.
func TestATargetOfASettlementOrACancelFixesItsPartition(t *testing.T) {
	acme, err := tenant.Parse(9, "acme", "the tenant")
	if err != nil {
		t.Fatal(err)
	}
	other, err := tenant.Parse(10, "acme", "the tenant")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		sql  string
		tn   tenant.Key
		want reasons.Error
	}{
		{"ACK ON w 'r'", tenant.Key{}, reasons.Error{}},
		{"ACK ON w 'r'", acme, reasons.InvalidRequest},
		{"NAK ON q 'r'", acme, reasons.Error{}},
		{"DEFER ON g 'r' DELAY INTERVAL '1 second'", tenant.Key{}, reasons.Error{}},
		{"CANCEL ON ev RECEIPT 'r'", acme, reasons.InvalidRequest},
		{"CANCEL ON ev RECEIPT 'r'", tenant.Key{}, reasons.Error{}},
		{"CANCEL ON q NAMED 'n'", acme, reasons.Error{}},
		{"CANCEL ON g RECEIPT 'r'", tenant.Key{}, reasons.Error{}},
		{"ACK ON q 'r'", tenant.Key{}, reasons.InvalidRequest},
		{"ACK ON q 'r'", other, reasons.InvalidRequest},
		{"TERM ON g 'r'", acme, reasons.InvalidRequest},
		{"CANCEL ON q RECEIPT 'r'", tenant.Key{}, reasons.InvalidRequest},
		{"CANCEL ON g NAMED 'n'", acme, reasons.InvalidRequest},
		{"ACK ON ev 'r'", tenant.Key{}, reasons.ObjectNotFound},
		{"ACK ON t 'r'", tenant.Key{}, reasons.ObjectNotFound},
		{"ACK ON missing 'r'", tenant.Key{}, reasons.ObjectNotFound},
		{"CANCEL ON w RECEIPT 'r'", tenant.Key{}, reasons.ObjectNotFound},
		{"CANCEL ON t NAMED 'n'", tenant.Key{}, reasons.ObjectNotFound},
	} {
		_, err := bindSettleSQL(t, c.sql, c.tn)
		if got := failureOf(t, err).reason; got != c.want {
			t.Errorf("%s: %v, want %q", c.sql, err, c.want.Reason())
		}
	}
}

// A receipt or a REASON of another type than STRING, and a DELAY of another
// type than INTERVAL, fail with TYPE_MISMATCH at the offset of the
// expression.
func TestSettleRefusesAPartOfAnotherType(t *testing.T) {
	for _, c := range []struct {
		sql    string
		offset int
	}{
		{sql: "ACK ON w 1", offset: 9},
		{sql: "ACK ON w CAST($p1 AS BYTES)", offset: 9},
		{sql: "NAK ON w X'00'", offset: 9},
		{sql: "NAK ON w 'r' DELAY 5", offset: 19},
		{sql: "NAK ON w 'r' DELAY '10 minutes'", offset: 19},
		{sql: "NAK ON w 'r' DELAY CAST($p1 AS INT64)", offset: 19},
		{sql: "NAK ON w 'r' REASON 1", offset: 20},
		{sql: "NAK ON w 'r' DELAY INTERVAL '1 second' REASON TRUE", offset: 46},
		{sql: "DEFER ON w 'r' DELAY 5", offset: 21},
		{sql: "TERM ON w 'r' REASON X'00'", offset: 21},
		{sql: "TERM ON w CAST(1 AS INT64) REASON 'x'", offset: 10},
	} {
		_, err := bindSettleSQL(t, c.sql, tenant.Key{})
		want := failure{reason: reasons.TypeMismatch, offset: strconv.Itoa(c.offset)}
		if got := failureOf(t, err); got != want {
			t.Errorf("%s: %v, want TYPE_MISMATCH at %d", c.sql, err, c.offset)
		}
	}
}

// SEEK binds the Consumer of a 'LIMITS' Stream, and refuses a Consumer of a
// 'WORKQUEUE' Stream with INVALID_REQUEST and a missing Consumer with
// OBJECT_NOT_FOUND. TIMESTAMP takes TIMESTAMP, and SEQ takes UINT64 or
// INT64, with a parameter of UINT64. Another type fails with TYPE_MISMATCH,
// and NULL waits for the run of the statement.
func TestSeekBindsItsConsumerAndItsPlace(t *testing.T) {
	c := newStreamsCatalog()
	c.objects[5] = &catalog.Consumer{ID: 5, Stream: 3, StreamSchema: "public", StreamName: "log"}
	names := map[string]catalog.ObjectID{"jobs": 2, "log": 3, "mail": 4, "audit": 5}
	reader := namedCatalog{c, names}
	for sql, want := range map[string]struct {
		reason reasons.Error
		to     syntax.SeekTo
		// value is the kind of the type of the value, 0 for NULL, when has
		// is true.
		has   bool
		value types.Kind
	}{
		"SEEK CONSUMER audit TO EARLIEST":                         {to: syntax.SeekEarliest},
		"SEEK CONSUMER audit TO LATEST":                           {to: syntax.SeekLatest},
		"SEEK CONSUMER audit TO TIMESTAMP $p1":                    {to: syntax.SeekTimestamp, has: true, value: types.Timestamp},
		"SEEK CONSUMER audit TO TIMESTAMP '2026-01-01T00:00:00Z'": {to: syntax.SeekTimestamp, has: true, value: types.Timestamp},
		"SEEK CONSUMER audit TO SEQ 12345":                        {to: syntax.SeekSeq, has: true, value: types.Uint64},
		"SEEK CONSUMER audit TO SEQ $p1":                          {to: syntax.SeekSeq, has: true, value: types.Uint64},
		"SEEK CONSUMER audit TO SEQ CAST($p1 AS INT64)":           {to: syntax.SeekSeq, has: true, value: types.Int64},
		"SEEK CONSUMER audit TO SEQ NULL":                         {to: syntax.SeekSeq, has: true},
		"SEEK CONSUMER audit TO SEQ 'x'":                          {reason: reasons.TypeMismatch},
		"SEEK CONSUMER audit TO TIMESTAMP 1":                      {reason: reasons.TypeMismatch},
		"SEEK CONSUMER audit TO TIMESTAMP CAST($p1 AS STRING)":    {reason: reasons.TypeMismatch},
		"SEEK CONSUMER nothing TO EARLIEST":                       {reason: reasons.ObjectNotFound},
	} {
		s, err := bindIn(t, sql, reader, reader)
		if got := reasonOf(err); got != want.reason {
			t.Errorf("bind %q: %v, want the reason %v", sql, err, want.reason)
			continue
		}
		if err != nil {
			continue
		}
		seek := s.(*SeekConsumer)
		if seek.Consumer.ID != 5 || seek.To != want.to || (seek.Value != nil) != want.has || (seek.Value != nil && seek.Value.typ.Kind() != want.value) {
			t.Errorf("bind %q: %+v, want the Consumer 5 to %d with a value of %v", sql, seek, want.to, want.value)
		}
	}
}

// namedCatalog is the catalog c with the names names in the namespace
// public.
type namedCatalog struct {
	streamsCatalog
	names map[string]catalog.ObjectID
}

func (c namedCatalog) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	if ns != catalog.PublicID {
		return c.streamsCatalog.Name(ns, name)
	}
	id, ok := c.names[name]
	if !ok {
		return catalog.NameTarget{}, false, nil
	}
	return c.objects[id].Object(), true, nil
}

// dlqTargets returns the catalog of newEventTargets with the Stream jobs
// of the columns id INT64, note Nullable(STRING), and the generated twice,
// and its Consumer c.
func dlqTargets(t *testing.T) eventTargets {
	t.Helper()
	c := newEventTargets(t)
	jobs := catalog.NewStream(50)
	jobs.Schema = catalog.EventSchema{
		ColumnSchema: catalog.ColumnSchema{
			Columns: []catalog.Column{
				{ID: 1, Name: "id", Type: types.Of(types.Int64)},
				{ID: 2, Name: "note", Type: mustNullable(types.Of(types.String))},
				{ID: 3, Name: "twice", Type: mustNullable(types.Of(types.Int64)), Generated: &catalog.Expression{SQL: "id * 2"}},
			},
			MaxColumnID: 3,
		},
	}
	c.objects[50], c.names["jobs"] = jobs, 50
	c.objects[51], c.names["c"] = &catalog.Consumer{ID: 51, Stream: 50, StreamSchema: "public", StreamName: "jobs"}, 51
	return c
}

// bindDLQSQL binds sql on the catalog of dlqTargets, in a transaction of the
// tenant tn.
func bindDLQSQL(t *testing.T, sql string, tn tenant.Key) (Bound, error) {
	t.Helper()
	p, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	c := dlqTargets(t)
	return Bind(p, Catalog{Uses: c, Reads: c}, Request{Scope: ScopeOf(tn)})
}

// INSERT INTO dead_letters() writes the columns of the events and the eight
// writable system columns, in the order of its list, after the columns of
// the events in the row of the statement. Each value takes the type of its
// column, and an untyped unnest takes the types of the columns. RETURNING
// reads the columns of dead_letters(), and an item that reads a column that
// the commit gives is deferred.
func TestAnInsertIntoDeadLettersBindsItsColumns(t *testing.T) {
	b, err := bindDLQSQL(t, "INSERT INTO dead_letters(c) (_deliver_count, id, _dead_letter_reason, _headers) VALUES (20, 1, 'MAX_DELIVER', MAP['a' => 'b']), ($p1, 2, 'TERM', MAP[]) RETURNING _event_id, _seq, id, _dead_lettered_at, _deliver_count", tenant.Key{})
	if err != nil {
		t.Fatal(err)
	}
	ins := b.Statement.(*InsertDeadLetters)
	events := 3
	deliver, reason, headers := events+slices.Index(DeadLetterWritable, catalog.DeliverCountColumn), events+slices.Index(DeadLetterWritable, catalog.DeadLetterReasonColumn), events+slices.Index(DeadLetterWritable, catalog.HeadersColumn)
	if !slices.Equal(ins.Targets, []int{deliver, 0, reason, headers}) || len(ins.Rows) != 2 || !ins.RowIndexed || ins.Target.ID != 51 || ins.Target.EventsObjectID != 50 {
		t.Errorf("the statement writes %v in %d rows, row-indexed %v, to %+v; want the positions %v in 2 rows of the DLQ of c", ins.Targets, len(ins.Rows), ins.RowIndexed, ins.Target, []int{deliver, 0, reason, headers})
	}
	if typ := b.Params[0].Type; typ.Kind() != types.Uint64 {
		t.Errorf("the parameter of _deliver_count has the type %s, want UINT64", typ)
	}
	if len(ins.Generated) != 1 || ins.Generated[0].Pos != 2 {
		t.Errorf("the generated columns are %+v, want twice", ins.Generated)
	}
	if !slices.Equal(ins.Deferred, []bool{false, true, false, true, false}) {
		t.Errorf("the deferred items of RETURNING are %v, want _seq and _dead_lettered_at", ins.Deferred)
	}

	b, err = bindDLQSQL(t, "INSERT INTO dead_letters(c) (id, _ordering_key, _redrive_count) SELECT u.id, u.k, u.n FROM unnest($rows) AS u(id, k, n)", tenant.Key{})
	if err != nil {
		t.Fatal(err)
	}
	if got := b.Params[0].Type.String(); got != "Array(Struct(id INT64, k Nullable(STRING), n UINT64))" || !b.Statement.(*InsertDeadLetters).RowIndexed || !b.Params[0].RowIndexed {
		t.Errorf("the parameter of the unnest has the type %s, row-indexed %v, want the types of the columns and row-indexed", got, b.Params[0].RowIndexed)
	}
}

// Each input row of an EMIT and of an INSERT INTO dead_letters() has a
// position with one or more tuples of VALUES and no FROM, and with a
// standalone unnest(<parameter>) and no WHERE, ORDER BY, or aggregate
// function. An error of an input row names it by rowIndex with two or more
// tuples of VALUES, and with the unnest. ON ROW ERROR SKIP takes only a
// statement whose input rows have positions, and fails with INVALID_REQUEST
// on another statement.
func TestTheInputRowsOfAnEventWriteHavePositions(t *testing.T) {
	const rows = " FROM unnest($rows) AS u(id INT64)"
	for _, c := range []struct {
		sql                         string
		rowIndexed, errorRowIndexed bool
	}{
		{"EMIT INTO jobs (id) VALUES (1)", true, false},
		{"EMIT INTO jobs (id) VALUES (1), (2)", true, true},
		{"EMIT INTO jobs (id) VALUES (1) VISIBLE AFTER INTERVAL '1 hour' NAMED 'n'", true, false},
		{"EMIT INTO ev", false, false},
		{"EMIT INTO jobs (id) VALUES (u.id)" + rows, true, true},
		{"EMIT INTO jobs (id) VALUES (u.id) VISIBLE AFTER INTERVAL '1 hour' NAMED 'n'" + rows, true, true},
		{"EMIT INTO jobs (id) VALUES (u.id)" + rows + " WHERE u.id > 0", false, false},
		{"EMIT INTO jobs (id) VALUES (u.id)" + rows + " ORDER BY u.id", false, false},
		{"EMIT INTO jobs (id) VALUES (max(u.id))" + rows, false, false},
		{"EMIT INTO jobs (id) VALUES (j.id) FROM jobs AS j", false, false},
		{"INSERT INTO dead_letters(c) (id) VALUES (1)", true, false},
		{"INSERT INTO dead_letters(c) (id) VALUES (1), (2)", true, true},
		{"INSERT INTO dead_letters(c) (id) SELECT u.id" + rows, true, true},
		{"INSERT INTO dead_letters(c) (id) SELECT u.id" + rows + " WHERE u.id > 0", false, false},
		{"INSERT INTO dead_letters(c) (id) SELECT u.id" + rows + " ORDER BY u.id", false, false},
		{"INSERT INTO dead_letters(c) (id) SELECT DISTINCT u.id" + rows, false, false},
		{"INSERT INTO dead_letters(c) (id) SELECT u.id" + rows + " LIMIT 1", false, false},
		{"INSERT INTO dead_letters(c) (id) SELECT max(u.id)" + rows, false, false},
		{"INSERT INTO dead_letters(c) (id) SELECT j.id FROM jobs AS j", false, false},
	} {
		for _, skip := range []bool{false, true} {
			sql := c.sql
			if skip {
				sql += " ON ROW ERROR SKIP"
			}
			b, err := bindDLQSQL(t, sql, tenant.Key{})
			if skip && !c.rowIndexed {
				if reasonOf(err) != reasons.InvalidRequest {
					t.Errorf("bind %q = %v, want INVALID_REQUEST", sql, err)
				}
				continue
			}
			if err != nil {
				t.Errorf("bind %q: %v", sql, err)
				continue
			}
			var rowIndexed, errorRowIndexed, onSkip bool
			switch s := b.Statement.(type) {
			case *Emit:
				rowIndexed, errorRowIndexed, onSkip = s.RowIndexed, s.ErrorRowIndexed, s.OnRowErrorSkip
			case *InsertDeadLetters:
				rowIndexed, errorRowIndexed, onSkip = s.RowIndexed, s.ErrorRowIndexed, s.OnRowErrorSkip
			}
			if rowIndexed != c.rowIndexed || errorRowIndexed != c.errorRowIndexed || onSkip != skip {
				t.Errorf("%q: row-indexed %v, error row-indexed %v, ON ROW ERROR SKIP %v; want %v, %v, and %v", sql, rowIndexed, errorRowIndexed, onSkip, c.rowIndexed, c.errorRowIndexed, skip)
			}
		}
	}
}

// An EMIT without VALUES from a standalone unnest(<parameter>) into a Stream
// or a Queue has the positions of the elements of the unnest, and its
// clauses read the columns of the unnest. With WHERE or ORDER BY, its input
// rows have no positions, and ON ROW ERROR SKIP fails with INVALID_REQUEST.
func TestAnEmitWithoutValuesFromAnUnnestHasPositions(t *testing.T) {
	acme, err := tenant.Of(9, types.StringValue("acme"), "")
	if err != nil {
		t.Fatal(err)
	}
	const rows = " FROM unnest($events) AS u(k INT64, h Map(STRING, STRING), d INTERVAL, n Nullable(STRING))"
	for _, target := range []struct {
		name string
		tn   tenant.Key
	}{{"ev", tenant.Key{}}, {"q", acme}} {
		for _, c := range []struct {
			clauses, tail string
			rowIndexed    bool
		}{
			{"", "", true},
			{" HEADERS u.h", "", true},
			{" ORDERING KEY u.n HEADERS u.h VISIBLE AFTER u.d NAMED u.n", "", true},
			{" VISIBLE AT NOW() + u.d NAMED u.n ON CONFLICT IGNORE", "", true},
			{" HEADERS u.h", " WHERE u.k > 0", false},
			{" HEADERS u.h", " ORDER BY u.k", false},
		} {
			for _, skip := range []bool{false, true} {
				sql := "EMIT INTO " + target.name + c.clauses + rows + c.tail
				if skip {
					sql += " ON ROW ERROR SKIP"
				}
				b, err := bindSettleSQL(t, sql, target.tn)
				if skip && !c.rowIndexed {
					if reasonOf(err) != reasons.InvalidRequest {
						t.Errorf("bind %q = %v, want INVALID_REQUEST", sql, err)
					}
					continue
				}
				if err != nil {
					t.Errorf("bind %q: %v", sql, err)
					continue
				}
				e := b.Statement.(*Emit)
				if e.Query == nil || len(e.Rows) != 0 || e.RowIndexed != c.rowIndexed || e.ErrorRowIndexed != c.rowIndexed || e.OnRowErrorSkip != skip {
					t.Errorf("%q: a query %v with %d rows, row-indexed %v, error row-indexed %v, ON ROW ERROR SKIP %v; want a query with no rows, %v, %v, and %v",
						sql, e.Query != nil, len(e.Rows), e.RowIndexed, e.ErrorRowIndexed, e.OnRowErrorSkip, c.rowIndexed, c.rowIndexed, skip)
				}
			}
		}
	}
}

// An EMIT from an unnest, with VALUES and without them, and an INSERT INTO
// dead_letters() from an unnest take no ORDER BY SWITCH: it fails with
// INVALID_REQUEST, with ON ROW ERROR SKIP and without it.
func TestAnEventWriteFromAnUnnestTakesNoOrderBySwitch(t *testing.T) {
	const order = " FROM unnest($rows) AS u(id INT64, h Map(STRING, STRING)) ORDER BY SWITCH $s WHEN 'id' THEN u.id END"
	for _, sql := range []string{
		"EMIT INTO jobs (id) VALUES (u.id)" + order,
		"EMIT INTO ev HEADERS u.h" + order,
		"INSERT INTO dead_letters(c) (id) SELECT u.id" + order,
	} {
		for _, tail := range []string{"", " ON ROW ERROR SKIP"} {
			if _, err := bindDLQSQL(t, sql+tail, tenant.Key{}); reasonOf(err) != reasons.InvalidRequest {
				t.Errorf("bind %q = %v, want INVALID_REQUEST", sql+tail, err)
			}
		}
	}
}

// With ON ROW ERROR SKIP, a literal of a tuple of VALUES of an EMIT or of an
// INSERT INTO dead_letters() whose value fails binds to an expression that
// fails with the error, so the statement skips its row. Without it, the
// literal fails the statement. A literal of a clause of an EMIT, which every
// row shares, fails the statement in both.
func TestALiteralOfARowOfAnEventWriteFailsItsRow(t *testing.T) {
	for _, c := range []struct {
		sql      string
		deferred bool
	}{
		{"EMIT INTO jobs (id) VALUES (1), (99999999999999999999)", true},
		{"INSERT INTO dead_letters(c) (id, _deliver_count) VALUES (1, 1), (2, -1)", true},
		{"EMIT INTO jobs (id) VALUES (1) VISIBLE AT '2024-13-01'", false},
	} {
		if _, err := bindDLQSQL(t, c.sql, tenant.Key{}); err == nil {
			t.Errorf("bind %q without ON ROW ERROR SKIP succeeded", c.sql)
		}
		sql := c.sql + " ON ROW ERROR SKIP"
		_, err := bindDLQSQL(t, sql, tenant.Key{})
		if c.deferred && err != nil {
			t.Errorf("bind %q: %v", sql, err)
		}
		if !c.deferred && reasonOf(err) != reasons.InvalidValue {
			t.Errorf("bind %q = %v, want INVALID_VALUE", sql, err)
		}
	}
}

// INSERT INTO dead_letters() names a Consumer or a Queue in the partition
// of the request, and writes no read-only system column, no generated
// column, no column twice, and no unknown column. It takes no ON CONFLICT,
// and no START JOB.
func TestAnInsertIntoDeadLettersRefusesWhatItCannotWrite(t *testing.T) {
	tn, err := tenant.Of(9, types.StringValue("acme"), "")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		sql    string
		tn     tenant.Key
		reason reasons.Error
	}{
		{"INSERT INTO dead_letters(jobs) (id) VALUES (1)", tenant.Key{}, reasons.ObjectNotFound},
		{"INSERT INTO dead_letters(t) (id) VALUES (1)", tenant.Key{}, reasons.ObjectNotFound},
		{"INSERT INTO dead_letters(nope) (id) VALUES (1)", tenant.Key{}, reasons.ObjectNotFound},
		{"INSERT INTO dead_letters('c') (id) VALUES (1)", tenant.Key{}, reasons.TypeMismatch},
		{"INSERT INTO dead_letters(c) (id) VALUES (1)", tn, reasons.InvalidRequest},
		{"INSERT INTO dead_letters(q) (tn) VALUES ('acme')", tenant.Key{}, reasons.InvalidRequest},
		{"INSERT INTO dead_letters(q) (tn) VALUES ('acme')", tn, reasons.Error{}},
		{"INSERT INTO dead_letters(g) (tn) VALUES ('x')", tenant.Key{}, reasons.Error{}},
		{"INSERT INTO dead_letters(c) (id, _seq) VALUES (1, 1)", tenant.Key{}, reasons.InvalidRequest},
		{"INSERT INTO dead_letters(c) (id, _event_id) VALUES (1, uuidv7())", tenant.Key{}, reasons.InvalidRequest},
		{"INSERT INTO dead_letters(c) (id, _emitted_at) VALUES (1, NOW())", tenant.Key{}, reasons.InvalidRequest},
		{"INSERT INTO dead_letters(c) (id, _visible_at) VALUES (1, NOW())", tenant.Key{}, reasons.InvalidRequest},
		{"INSERT INTO dead_letters(c) (id, _dead_lettered_at) VALUES (1, NOW())", tenant.Key{}, reasons.InvalidRequest},
		{"INSERT INTO dead_letters(c) (id, _caused_by) VALUES (1, ARRAY[])", tenant.Key{}, reasons.InvalidRequest},
		{"INSERT INTO dead_letters(c) (id, twice) VALUES (1, 2)", tenant.Key{}, reasons.InvalidRequest},
		{"INSERT INTO dead_letters(c) (id, id) VALUES (1, 2)", tenant.Key{}, reasons.InvalidRequest},
		{"INSERT INTO dead_letters(c) (id, _name, _name) VALUES (1, 'a', 'b')", tenant.Key{}, reasons.InvalidRequest},
		{"INSERT INTO dead_letters(c) (id, _receipt) VALUES (1, 'r')", tenant.Key{}, reasons.ObjectNotFound},
		{"INSERT INTO dead_letters(c) (id, other) VALUES (1, 2)", tenant.Key{}, reasons.ObjectNotFound},
		{"INSERT INTO dead_letters(c) (id) VALUES (1) ON CONFLICT DO NOTHING", tenant.Key{}, reasons.InvalidRequest},
		{"START JOB INSERT INTO dead_letters(c) (id) VALUES (1)", tenant.Key{}, reasons.InvalidRequest},
		{"START JOB INSERT INTO dead_letters(q) (tn) SELECT tn FROM ev", tn, reasons.InvalidRequest},
		{"INSERT INTO dead_letters(c) (id, _deliver_count) VALUES (1, 'x')", tenant.Key{}, reasons.TypeMismatch},
		{"INSERT INTO dead_letters(c) (id, _headers) VALUES (1, 'x')", tenant.Key{}, reasons.TypeMismatch},
		{"INSERT INTO dead_letters(c) (id) VALUES (1, 2)", tenant.Key{}, reasons.InvalidRequest},
		{"INSERT INTO dead_letters(c) (id) VALUES (1) RETURNING _dead_lettered_at > (SELECT max(_emitted_at) FROM ev)", tenant.Key{}, reasons.InvalidRequest},
		{"INSERT INTO dead_letters(c) (id) VALUES (1) RETURNING id + (SELECT 1), _receipt", tenant.Key{}, reasons.ObjectNotFound},
	} {
		_, err := bindDLQSQL(t, c.sql, c.tn)
		if reasonOf(err) != c.reason {
			t.Errorf("bind %q: %v, want %q", c.sql, err, c.reason.Reason())
		}
	}
}

// A REDRIVE and a DELETE FROM dead_letters() take a Consumer or a Queue,
// with an alias that qualifies the columns. RETURNING of a REDRIVE reads
// the columns of dead_letters().
func TestAWriteOfTheDLQTakesAConsumerOrAQueue(t *testing.T) {
	tn, err := tenant.Of(9, types.StringValue("acme"), "")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		sql string
		tn  tenant.Key
	}{
		{"REDRIVE FROM dead_letters(c) AS d WHERE d.id = 1 AND d._redrive_count = 0 LIMIT 5 RETURNING d._event_id, d._deliver_count", tenant.Key{}},
		{"REDRIVE FROM dead_letters(q) WHERE q.tn = 'acme' RETURNING *", tn},
		{"DELETE FROM dead_letters(public.g) AS x WHERE x.tn = 'acme' RETURNING x.tn", tenant.Key{}},
	} {
		b, err := bindDLQSQL(t, c.sql, c.tn)
		if err != nil {
			t.Errorf("bind %q: %v", c.sql, err)
			continue
		}
		if r, ok := b.Statement.(*Redrive); ok && len(r.Columns) == 0 {
			t.Errorf("bind %q: RETURNING has no columns", c.sql)
		}
	}
	if _, err := bindDLQSQL(t, "REDRIVE FROM dead_letters(c) AS d WHERE c.id = 1", tenant.Key{}); reasonOf(err) == (reasons.Error{}) {
		t.Error("a REDRIVE with an alias reads the columns by the name of the Consumer, want an error")
	}
}

// EXPLAIN of a statement that Query does not send binds the statement as in
// a request that may write, so a read of unsettled_events() in it fails
// with INVALID_REQUEST, also when the EXPLAIN is sent with Query or in a
// read-only transaction. EXPLAIN of a query that reads them binds there.
func TestExplainOfAWriteRefusesUnsettledEventsInAReadOnlyRequest(t *testing.T) {
	c := newEventTargets(t)
	bindIn := func(sql string, req Request) error {
		t.Helper()
		p, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", sql, perr)
		}
		_, err := Bind(p, Catalog{Uses: c, Reads: c}, req)
		return err
	}
	requests := []struct {
		what string
		req  Request
	}{
		{"Query", Request{Query: true, ReadOnly: true}},
		{"a read-only transaction", Request{ReadOnly: true}},
	}
	for _, sql := range []string{
		"SELECT count(*) FROM unsettled_events(w)",
		"EXPLAIN SELECT count(*) FROM unsettled_events(w)",
		"EXPLAIN SELECT id FROM t WHERE id IN (SELECT 1 FROM unsettled_events(w))",
	} {
		for _, r := range requests {
			if err := bindIn(sql, r.req); err != nil {
				t.Errorf("%s with %s = %v, want bound", sql, r.what, err)
			}
		}
	}
	for _, sql := range []string{
		"INSERT INTO t (id) SELECT count(*) FROM unsettled_events(w)",
		"UPDATE t SET name = 'x' WHERE id IN (SELECT 1 FROM unsettled_events(w))",
		"DELETE FROM t WHERE id IN (SELECT 1 FROM unsettled_events(w))",
		"EMIT INTO g (tn) VALUES ('x') FROM unsettled_events(w)",
	} {
		for _, r := range requests {
			err := bindIn("EXPLAIN "+sql, r.req)
			if reasonOf(err) != reasons.InvalidRequest || !strings.Contains(err.Error(), "unsettled_events()") {
				t.Errorf("EXPLAIN %s with %s = %v, want INVALID_REQUEST for unsettled_events()", sql, r.what, err)
			}
		}
	}
}
