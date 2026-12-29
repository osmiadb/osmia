package bind

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// eventObjects is a catalog with the namespace public, the tenant types of
// testTenantTypes, and the objects of objects by their names.
type eventObjects map[string]catalog.Descriptor

func (c eventObjects) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	switch {
	case ns == catalog.NoNamespace && name == catalog.PublicName:
		return catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID}, true, nil
	case ns != catalog.PublicID:
		return catalog.NameTarget{}, false, nil
	case testTenantTypes[name] != nil:
		return testTenantTypes[name].Object(), true, nil
	case c[name] != nil:
		return c[name].Object(), true, nil
	}
	return catalog.NameTarget{}, false, nil
}

func (c eventObjects) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	for _, d := range c {
		if d.Object().ID == id {
			return d, true, nil
		}
	}
	for _, nt := range testTenantTypes {
		if nt.ID == id {
			return nt, true, nil
		}
	}
	return nil, false, nil
}

// tkString returns the type of a column of the tenant type tk_string.
func tkString() types.Type {
	tk := testTenantTypes["tk_string"]
	return types.NominalOf(types.NominalTarget{ID: tk.ID, Schema: catalog.PublicName, Name: "tk_string", IsTenant: true}, tk.Base)
}

// paidQueue returns the Queue q (ID 30) of the events (ws tk_string, total
// INT64) TENANT KEY (ws), and the columns that cols adds after them, as ALTER
// QUEUE ... ADD COLUMN adds them.
func paidQueue(t *testing.T, cols ...catalog.Column) *catalog.Queue {
	t.Helper()
	def := catalog.NewTable(30)
	for _, c := range append([]catalog.Column{{Name: "ws", Type: tkString()}, {Name: "total", Type: types.Of(types.Int64)}}, cols...) {
		if _, err := def.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
		def.Columns[len(def.Columns)-1].HasOriginDefault = c.HasOriginDefault
	}
	def.TenantColumn, def.TenantType = 1, ids.TenantTypeID(testTenantTypes["tk_string"].ID)
	return &catalog.Queue{ID: 30, Schema: catalog.EventSchema{ColumnSchema: def.ColumnSchema}, DeliveryPolicy: catalog.DeliveryPolicy{AckWait: 30_000_000, MaxDeliver: 20, MaxDefer: 100, RetryDelayMin: 1_000_000, RetryDelayMax: 300_000_000}, TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](16)}}
}

// An ALTER of the events binds into a copy of the definition: the
// definition that the statement read keeps its columns, CHECK constraints,
// and LINKs.
func TestAnAlterOfTheEventsChangesACopy(t *testing.T) {
	q := paidQueue(t)
	q.Schema.Checks = []catalog.Check{{ID: 1, Name: "_total_check", Condition: catalog.Expression{SQL: "total >= 0"}}}
	q.Schema.MaxConstraintID = 1
	c := eventObjects{"q": q}
	s, err := bindAlter(t, "ALTER QUEUE q RENAME COLUMN total TO amount", c, c, c)
	if err != nil {
		t.Fatal(err)
	}
	after := eventsIn(s.(*AlterStream).Def)
	if after.Columns[1].Name != "amount" || after.Checks[0].Condition.SQL != "amount >= 0" {
		t.Errorf("RENAME COLUMN gives the events %+v", after)
	}
	if q.Schema.Columns[1].Name != "total" || q.Schema.Checks[0].Condition.SQL != "total >= 0" {
		t.Errorf("RENAME COLUMN changed the definition that it read to %+v", q.Schema)
	}
}

// eventsIn returns the events of d, a Stream or a Queue.
func eventsIn(d catalog.Descriptor) *catalog.EventSchema {
	e, _ := catalog.EventsOf(d)
	return e
}

// CREATE QUEUE binds the events as a table without a key: the columns, the
// CHECK constraints with the names that the DB gives, the LINKs, and the
// TENANT KEY, with the settings of a Queue with TENANT KEY or without it.
func TestCreateQueueBindsTheEvents(t *testing.T) {
	c := eventObjects{"t": items(t)}
	s, err := bindIn(t, "CREATE QUEUE q (id INT64, note Nullable(STRING) DEFAULT 'n', CHECK (id > 0), LINK item (id) TO t) WITH (max_defer = 7)", c, c)
	if err != nil {
		t.Fatal(err)
	}
	q := s.(*CreateQueue)
	e := q.Def.Schema
	names := []string{}
	for _, col := range e.Columns {
		names = append(names, col.Name)
	}
	switch {
	case q.Full != "public.q" || !slices.Equal(names, []string{"id", "note"}) || e.HasTenant():
		t.Errorf("CREATE QUEUE binds %s with the columns %v and the tenant column %d", q.Full, names, e.TenantColumn)
	case len(e.Checks) != 1 || e.Checks[0].Name != "_id_check":
		t.Errorf("the CHECK constraints are %+v", e.Checks)
	case len(e.Links) != 1 || e.Links[0].TargetTable != 7 || e.Links[0].Enforced:
		t.Errorf("the links are %+v", e.Links)
	case e.Columns[1].Default == nil || e.Columns[1].HasOriginDefault:
		t.Errorf("the column note is %+v", e.Columns[1])
	case q.Def.MaxInflightPerTenant.IsSome() || q.Def.MaxInflight != opt.Some[uint64](16) || q.Def.MaxDefer != 7 || q.Def.DeadLetterMaxAge.IsSome() || q.Def.DeadLetterMaxSize.IsSome():
		t.Errorf("the settings are %+v", q.Def)
	}
	s, err = bindIn(t, "CREATE QUEUE q (n INT64, ws tk_string) TENANT KEY (ws)", c, c)
	if err != nil {
		t.Fatal(err)
	}
	q = s.(*CreateQueue)
	if e := q.Def.Schema; e.TenantColumn != 2 || e.TenantType != ids.TenantTypeID(testTenantTypes["tk_string"].ID) || q.Def.MaxInflightPerTenant != opt.Some[uint64](16) || q.Def.MaxInflight.IsSome() {
		t.Errorf("CREATE QUEUE with TENANT KEY binds %+v", q.Def)
	}
}

// ADD CHECK on an object that existed at the snapshot reads only the
// columns that the transaction added, and the statement checks them on the
// values that ADD COLUMN gave them. On an object that the transaction
// created, the constraint is added as CREATE adds it, with nothing to
// check.
func TestAddCheckOnEventsReadsTheColumnsThatTheTransactionAdded(t *testing.T) {
	status := catalog.Column{Name: "status", Type: types.Of(types.String), HasOriginDefault: true}
	before := eventObjects{"q": paidQueue(t)}
	now := eventObjects{"q": paidQueue(t, status)}
	s, err := bindAlter(t, "ALTER QUEUE q ADD CONSTRAINT ok CHECK (status <> '')", now, now, before)
	if err != nil {
		t.Fatal(err)
	}
	a := s.(*AlterStream)
	if a.OriginCheck == nil || a.OriginCheck.Name != "ok" || !slices.Equal(a.OriginCheck.Columns, []int{2}) {
		t.Errorf("ADD CHECK binds the check on the events %+v, want the column 2", a.OriginCheck)
	}
	if checks := eventsIn(a.Def).Checks; len(checks) != 1 || checks[0].Name != "ok" {
		t.Errorf("ADD CHECK gives the definition the checks %+v", checks)
	}
	_, err = bindAlter(t, "ALTER QUEUE q ADD CHECK (status <> '' AND total > 0)", now, now, before)
	if reasonOf(err) != reasons.InvalidRequest {
		t.Errorf("ADD CHECK of a column that the events have: %v, want INVALID_REQUEST", err)
	}
	s, err = bindAlter(t, "ALTER QUEUE q ADD CHECK (total > 0)", now, now, eventObjects{})
	if err != nil || s.(*AlterStream).OriginCheck != nil {
		t.Errorf("ADD CHECK on a Queue of the transaction = %+v, %v, want no check of the events", s, err)
	}
}

// A LINK of a Stream or a Queue takes no name that begins with _, which
// the system columns of the events have: CREATE and ADD LINK fail with
// INVALID_VALUE.
func TestEventLinksTakeNoReservedName(t *testing.T) {
	c := eventObjects{"t": items(t)}
	for _, sql := range []string{
		"CREATE QUEUE q (id INT64, LINK _event_id (id) TO t)",
		"CREATE STREAM s (id INT64, LINK _item (id) TO t)",
	} {
		_, err := bindIn(t, sql, c, c)
		if got := reasonOf(err); got != reasons.InvalidValue {
			t.Errorf("bind %q: %v, want INVALID_VALUE", sql, err)
		}
	}
	if _, err := bindIn(t, "CREATE STREAM s (id INT64, LINK item_ (id) TO t)", c, c); err != nil {
		t.Errorf("a link whose name has _ after its first character: %v", err)
	}
}

// RENAME TO of a table writes the new name into each link that points to
// it, also the links of a Stream and of a Queue, whose definitions the
// statement writes as its Events. The definitions that the catalog keeps
// stay as they are.
func TestRenameTableRenamesTheTargetOfTheLinksOfEvents(t *testing.T) {
	tbl := items(t)
	c := eventObjects{"t": tbl}
	for _, o := range []struct {
		name string
		kind catalog.ObjectKind
		id   catalog.ObjectID
	}{{"q", catalog.KindQueue, 31}, {"s", catalog.KindStream, 32}} {
		def := catalog.NewTable(o.id)
		if _, err := def.AddColumn("id", types.Of(types.Int64)); err != nil {
			t.Fatal(err)
		}
		lid, err := def.AddLink(catalog.Link{Name: "l", Columns: []catalog.ColumnID{1}, TargetTable: tbl.ID, TargetSchema: catalog.PublicName, TargetName: "t", Enforced: false})
		if err != nil {
			t.Fatal(err)
		}
		if o.kind == catalog.KindQueue {
			c[o.name] = &catalog.Queue{ID: o.id, Schema: catalog.EventSchema{ColumnSchema: def.ColumnSchema}}
		} else {
			st := catalog.NewStream(o.id)
			st.Schema = catalog.EventSchema{ColumnSchema: def.ColumnSchema}
			c[o.name] = st
		}
		tbl.AddIncomingTableLink(catalog.IncomingTableLink{ChildKind: o.kind, Table: o.id, Link: lid, TableName: "public." + o.name, LinkName: "l"})
	}
	s, err := bindAlter(t, "ALTER TABLE t RENAME TO t2", c, c, c)
	if err != nil {
		t.Fatal(err)
	}
	a := s.(*AlterTable)
	if len(a.Peers) != 0 || len(a.Events) != 2 {
		t.Fatalf("RENAME TO writes the tables %v and the events %v, want two events", a.Peers, a.Events)
	}
	for _, e := range a.Events {
		links := eventsIn(e.Def).Links
		if e.Name != "public."+map[catalog.ObjectID]string{31: "q", 32: "s"}[e.Def.Object().ID] || len(links) != 1 || links[0].TargetName != "t2" {
			t.Errorf("RENAME TO writes %s with the links %+v, want the target t2", e.Name, links)
		}
	}
	for _, name := range []string{"q", "s"} {
		if l := eventsIn(c[name]).Links[0]; l.TargetName != "t" {
			t.Errorf("RENAME TO changed the link of %s that the catalog keeps to %+v", name, l)
		}
	}
}

// The binder of an action refuses what the events do not have, and binds
// an action that would check or fill the events that are there only on an
// object that the transaction created.
func TestAlterEventsTakesOnlyActionsOnTheDefinition(t *testing.T) {
	now := eventObjects{"q": paidQueue(t)}
	for sql, want := range map[string]reasons.Error{
		"ALTER QUEUE q ADD COLUMN n Nullable(INT64)":            {},
		"ALTER QUEUE q ADD COLUMN id UUID DEFAULT uuidv7()":     reasons.InvalidRequest,
		"ALTER QUEUE q ADD COLUMN d INT64 AS (total) STORED":    reasons.InvalidRequest,
		"ALTER QUEUE q ALTER COLUMN total SET DATA TYPE UINT64": reasons.InvalidRequest,
		"ALTER QUEUE q ADD INDEX (total)":                       reasons.InvalidRequest,
		"ALTER QUEUE q REBUILD CONSTRAINT c":                    reasons.InvalidRequest,
		"ALTER QUEUE q DROP TTL":                                reasons.InvalidRequest,
		"ALTER QUEUE q DROP COLUMN ws":                          reasons.InvalidRequest,
		"ALTER QUEUE q ADD COLUMN _n Nullable(INT64)":           reasons.InvalidValue,
		"ALTER QUEUE q ADD COLUMN n INT64":                      reasons.InvalidRequest,
		"ALTER QUEUE q ADD LINK _event_id (total) TO t":         reasons.InvalidValue,
		"ALTER QUEUE q ADD LINK _l (total) TO t":                reasons.InvalidValue,
		"ALTER QUEUE q SET (max_inflight = 3)":                  reasons.InvalidRequest,
		"ALTER STREAM q SET (max_age = NULL)":                   reasons.ObjectNotFound,
	} {
		_, err := bindAlter(t, sql, now, now, now)
		if got := reasonOf(err); got != want {
			t.Errorf("bind %q: %v, want the reason %v", sql, err, want)
		}
	}
	for _, sql := range []string{
		"ALTER QUEUE q ADD COLUMN id UUID DEFAULT uuidv7()",
		"ALTER QUEUE q ADD COLUMN d INT64 AS (total) STORED",
		"ALTER QUEUE q ADD COLUMN n INT64",
	} {
		if _, err := bindAlter(t, sql, now, now, eventObjects{}); err != nil {
			t.Errorf("bind %q on a Queue of the transaction: %v", sql, err)
		}
	}
	s, err := bindAlter(t, "ALTER QUEUE q ADD COLUMN at TIMESTAMP DEFAULT NOW()", now, now, now)
	if err != nil {
		t.Fatal(err)
	}
	if a := s.(*AlterStream); a.Origin == nil || a.Origin.Pos != 2 || !eventsIn(a.Def).Columns[2].HasOriginDefault {
		t.Errorf("ADD COLUMN with NOW() binds %+v, want the value of the events before it", a)
	}
}

// CREATE CONSUMER takes max_inflight_per_tenant on a Stream with TENANT KEY
// and max_inflight on a Stream without it, with START AT and WITH, and
// without them.
func TestCreateConsumerFormsDecideTheInflightSetting(t *testing.T) {
	tenantStream := catalog.NewStream(10)
	def := catalog.NewTable(10)
	if _, err := def.AddColumn("ws", tkString()); err != nil {
		t.Fatal(err)
	}
	def.TenantColumn, def.TenantType = 1, ids.TenantTypeID(testTenantTypes["tk_string"].ID)
	tenantStream.Schema = catalog.EventSchema{ColumnSchema: def.ColumnSchema}
	c := eventObjects{"paid": tenantStream, "changed": catalog.NewStream(11), "q": paidQueue(t)}
	for _, tc := range []struct {
		sql                 string
		perTenant, inflight opt.Val[uint64]
		start               catalog.ConsumerStart
		deferAt             int64
	}{
		{"CREATE CONSUMER c ON paid", opt.Some[uint64](16), opt.None[uint64](), catalog.StartLatest{}, 100},
		{"CREATE CONSUMER c ON changed", opt.None[uint64](), opt.Some[uint64](16), catalog.StartLatest{}, 100},
		{"CREATE CONSUMER c ON paid START AT EARLIEST", opt.Some[uint64](16), opt.None[uint64](), catalog.StartEarliest{}, 100},
		{"CREATE CONSUMER c ON changed START AT LATEST", opt.None[uint64](), opt.Some[uint64](16), catalog.StartLatest{}, 100},
		{"CREATE CONSUMER c ON changed WITH (max_inflight = 9, max_defer = 3)", opt.None[uint64](), opt.Some[uint64](9), catalog.StartLatest{}, 3},
		{"CREATE CONSUMER c ON changed START AT TIMESTAMP '1970-01-01T00:00:02Z'", opt.None[uint64](), opt.Some[uint64](16), catalog.StartTime{At: 2_000_000}, 100},
	} {
		s, err := bindIn(t, tc.sql, c, c)
		if err != nil {
			t.Errorf("bind %q: %v", tc.sql, err)
			continue
		}
		d := s.(*CreateConsumer).Def
		if d.MaxInflightPerTenant != tc.perTenant || d.MaxInflight != tc.inflight || d.Start != tc.start || d.MaxDefer != uint64(tc.deferAt) || d.DeadLetterMaxAge.IsSome() || d.DeadLetterMaxSize.IsSome() {
			t.Errorf("bind %q = %+v", tc.sql, d)
		}
	}
	for sql, want := range map[string]reasons.Error{
		"CREATE CONSUMER c ON q":                                          reasons.ObjectNotFound,
		"CREATE CONSUMER c ON paid WITH (max_inflight = 4)":               reasons.InvalidRequest,
		"CREATE CONSUMER c ON changed WITH (max_inflight_per_tenant = 4)": reasons.InvalidRequest,
		"CREATE CONSUMER c ON changed START AT TIMESTAMP $p1":             reasons.InvalidRequest,
	} {
		_, err := bindIn(t, sql, c, c)
		if got := reasonOf(err); got != want {
			t.Errorf("bind %q: %v, want the reason %v", sql, err, want)
		}
	}
}

// TRUNCATE QUEUE takes the partition of the transaction: a Queue with
// TENANT KEY of the tenant type of the transaction, or a Queue without it
// in a transaction without a tenant.
func TestTruncateQueueTakesThePartitionOfTheTransaction(t *testing.T) {
	q := paidQueue(t)
	global := &catalog.Queue{ID: 31, DeliveryPolicy: catalog.DeliveryPolicy{MaxInflight: opt.Some[uint64](16), AckWait: 30_000_000, MaxDeliver: 20, MaxDefer: 100, RetryDelayMin: 1_000_000, RetryDelayMax: 300_000_000}}
	c := eventObjects{"q": q, "g": global}
	acme, err := tenant.Of(ids.TenantTypeID(testTenantTypes["tk_string"].ID), types.StringValue("acme"), "")
	if err != nil {
		t.Fatal(err)
	}
	other, err := tenant.Of(ids.TenantTypeID(testTenantTypes["tk_int64"].ID), types.Int64Value(7), "")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		sql    string
		tenant tenant.Key
		want   reasons.Error
	}{
		{"TRUNCATE QUEUE q", acme, reasons.Error{}},
		{"TRUNCATE QUEUE g", tenant.Key{}, reasons.Error{}},
		{"TRUNCATE QUEUE q", tenant.Key{}, reasons.InvalidRequest},
		{"TRUNCATE QUEUE g", acme, reasons.InvalidRequest},
		{"TRUNCATE QUEUE q", other, reasons.InvalidRequest},
		{"TRUNCATE QUEUE nope", acme, reasons.ObjectNotFound},
	} {
		p, perr := syntax.Parse(tc.sql)
		if perr != nil {
			t.Fatal(perr)
		}
		_, err := Bind(p, Catalog{Uses: c, Reads: c}, Request{Scope: ScopeOf(tc.tenant)})
		if got := reasonOf(err); got != tc.want {
			t.Errorf("bind %q with the tenant %v: %v, want the reason %v", tc.sql, tc.tenant, err, tc.want)
		}
	}
}

func TestParentheslessEventSettingsBind(t *testing.T) {
	c := eventObjects{
		"s": catalog.NewStream(20),
		"q": paidQueue(t),
	}
	cs, err := bindIn(t, "CREATE STREAM ns (id INT64) SET max_age = 7d, max_bytes = 2MiB, on_full = 'DROP_OLDEST'", c, c)
	if err != nil {
		t.Fatalf("CREATE STREAM SET: %v", err)
	}
	st := cs.(*CreateStream).Def
	if st.MaxAge != opt.Some[ids.DurationMicros](7*86_400_000_000) || st.MaxSize != opt.Some[uint64](2<<20) || st.OnFull != catalog.OnFullDropOldest {
		t.Fatalf("unexpected stream settings: %+v", st)
	}

	as, err := bindAlter(t, "ALTER STREAM s SET max_bytes = 4MiB, max_age = NULL", c, c, c)
	if err != nil {
		t.Fatalf("ALTER STREAM SET: %v", err)
	}
	altSt := as.(*AlterStream).Def.(*catalog.Stream)
	if altSt.MaxSize != opt.Some[uint64](4<<20) || altSt.MaxAge.IsSome() {
		t.Fatalf("unexpected altered stream: %+v", altSt)
	}

	cq, err := bindIn(t, "CREATE QUEUE nq (ws tk_string) TENANT KEY (ws) SET max_bytes = 4MiB, max_bytes_per_tenant = 1MiB, max_delivering_per_tenant = 8, dead_letter_max_bytes_per_tenant = 2MiB, completed_max_bytes = 8MiB", c, c)
	if err != nil {
		t.Fatalf("CREATE QUEUE SET: %v", err)
	}
	q := cq.(*CreateQueue).Def
	if q.MaxSize != opt.Some[uint64](4<<20) || q.MaxSizePerTenant != opt.Some[uint64](1<<20) || q.MaxInflightPerTenant != opt.Some[uint64](8) || q.DeadLetterMaxSizePerTenant != opt.Some[uint64](2<<20) || q.CompletedMaxSize != opt.Some[uint64](8<<20) {
		t.Fatalf("unexpected queue settings: %+v", q)
	}

	aq, err := bindAlter(t, "ALTER QUEUE q SET max_delivering_per_tenant = 4, ack_wait = 45s", c, c, c)
	if err != nil {
		t.Fatalf("ALTER QUEUE SET: %v", err)
	}
	altQ := aq.(*AlterStream).Def.(*catalog.Queue)
	if altQ.MaxInflightPerTenant != opt.Some[uint64](4) || altQ.AckWait != 45_000_000 {
		t.Fatalf("unexpected altered queue: %+v", altQ)
	}

	// SET ttl = ... on Stream and Queue is dispatched as a setting and rejected with INVALID_REQUEST.
	for _, sql := range []string{
		"ALTER STREAM s SET ttl = 1d",
		"ALTER STREAM s SET TTL = 1d",
		"ALTER QUEUE q SET ttl = 1d",
		"ALTER QUEUE q SET TTL = 1d",
		"ALTER STREAM s SET max_size = 2MiB",
		"ALTER QUEUE q SET max_inflight_per_tenant = 4",
		"ALTER STREAM s SET max_age = '7 days'",
		"ALTER STREAM s SET max_bytes = 1048576",
	} {
		_, err := bindAlter(t, sql, c, c, c)
		want := reasons.InvalidRequest
		if sql == "ALTER STREAM s SET max_age = '7 days'" || sql == "ALTER STREAM s SET max_bytes = 1048576" {
			want = reasons.TypeMismatch
		}
		if got := reasonOf(err); got != want {
			t.Errorf("bind %q = %v, want %v", sql, err, want)
		}
	}
}
