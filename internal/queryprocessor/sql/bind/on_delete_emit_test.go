package bind

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// bindWithOnDelete binds p using public Bind now that immediate ON DELETE
// DDL is publicly enabled.
func bindWithOnDelete(p *syntax.Parsed, c Catalog, req Request) (Bound, error) {
	return Bind(p, c, req)
}

type hookCatalog struct {
	nextID catalog.ObjectID
	ns     map[string]catalog.ObjectID
	names  map[catalog.ObjectID]map[string]catalog.NameTarget
	objs   map[catalog.ObjectID]catalog.Descriptor
}

func newHookCatalog() *hookCatalog {
	return &hookCatalog{
		nextID: 100,
		ns:     map[string]catalog.ObjectID{catalog.PublicName: catalog.PublicID},
		names:  map[catalog.ObjectID]map[string]catalog.NameTarget{catalog.PublicID: {}},
		objs:   map[catalog.ObjectID]catalog.Descriptor{},
	}
}

func (c *hookCatalog) addNamespace(name string) catalog.ObjectID {
	id := c.nextID
	c.nextID++
	c.ns[name] = id
	c.names[id] = map[string]catalog.NameTarget{}
	return id
}

func (c *hookCatalog) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	if ns == catalog.NoNamespace {
		id, ok := c.ns[name]
		if !ok {
			return catalog.NameTarget{}, false, nil
		}
		return catalog.NameTarget{Kind: catalog.KindNamespace, ID: id}, true, nil
	}
	t, ok := c.names[ns][name]
	return t, ok, nil
}

func (c *hookCatalog) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	d, ok := c.objs[id]
	return d, ok, nil
}

func (c *hookCatalog) scan(lower, upper []byte, fn func(key, value []byte) error) error {
	emit := func(ns catalog.ObjectID, name string, target catalog.NameTarget) error {
		k := catalog.NameKey(ns, name)
		if len(lower) > 0 && string(k) < string(lower) {
			return nil
		}
		if len(upper) > 0 && string(k) >= string(upper) {
			return nil
		}
		v, err := catalog.EncodeNameTarget(target)
		if err != nil {
			return err
		}
		return fn(k, v)
	}
	for name, id := range c.ns {
		if err := emit(catalog.NoNamespace, name, catalog.NameTarget{Kind: catalog.KindNamespace, ID: id}); err != nil {
			return err
		}
	}
	for ns, objs := range c.names {
		for name, t := range objs {
			if err := emit(ns, name, t); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *hookCatalog) catalog(snapshot catalog.Reader) Catalog {
	return Catalog{Uses: c, Reads: c, Snapshot: snapshot, Scan: c.scan}
}

func (c *hookCatalog) addTenantType(t *testing.T, schema, name string) *catalog.NominalType {
	t.Helper()
	id := c.nextID
	c.nextID++
	nt := &catalog.NominalType{ID: id, Base: types.Of(types.UUID), IsTenant: true}
	nsID := c.ns[schema]
	c.names[nsID][name] = catalog.NameTarget{Kind: catalog.KindType, ID: id}
	c.objs[id] = nt
	return nt
}

func (c *hookCatalog) addStream(t *testing.T, sql string) *catalog.Stream {
	t.Helper()
	p, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	b, err := Bind(p, c.catalog(c), Request{})
	if err != nil {
		t.Fatalf("bind %q: %v", sql, err)
	}
	cs := b.Statement.(*CreateStream)
	id := c.nextID
	c.nextID++
	cs.Def.ID = id
	c.names[cs.Namespace][cs.Name] = catalog.NameTarget{Kind: catalog.KindStream, ID: id}
	c.objs[id] = cs.Def
	return cs.Def
}

func (c *hookCatalog) addQueue(t *testing.T, sql string) *catalog.Queue {
	t.Helper()
	p, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	b, err := Bind(p, c.catalog(c), Request{})
	if err != nil {
		t.Fatalf("bind %q: %v", sql, err)
	}
	cq := b.Statement.(*CreateQueue)
	id := c.nextID
	c.nextID++
	cq.Def.ID = id
	c.names[cq.Namespace][cq.Name] = catalog.NameTarget{Kind: catalog.KindQueue, ID: id}
	c.objs[id] = cq.Def
	return cq.Def
}

func (c *hookCatalog) createTable(t *testing.T, sql string) (*catalog.Table, Bound) {
	t.Helper()
	p, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	b, err := bindWithOnDelete(p, c.catalog(c), Request{})
	if err != nil {
		t.Fatalf("bind %q: %v", sql, err)
	}
	ct := b.Statement.(*CreateTable)
	id := c.nextID
	c.nextID++
	ct.Def.SetID(id)
	c.names[ct.Namespace][ct.Name] = catalog.NameTarget{Kind: catalog.KindTable, ID: id}
	c.objs[id] = ct.Def
	for _, h := range ct.Def.OnDeleteEmits {
		_, tid, _ := catalog.OnDeleteEmitTargetID(h.Target)
		next, _, err := catalog.AddIncomingDeleteHook(c.objs[tid], catalog.IncomingDeleteHook{Table: id, Hook: h.ID, Stage: h.Stage})
		if err != nil {
			t.Fatal(err)
		}
		c.objs[tid] = next
	}
	return ct.Def, b
}

func (c *hookCatalog) bindOnDelete(t *testing.T, sql string, snap catalog.Reader, req Request) (Bound, error) {
	t.Helper()
	p, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	return bindWithOnDelete(p, c.catalog(snap), req)
}

func (c *hookCatalog) bindPublic(t *testing.T, sql string) (Bound, error) {
	t.Helper()
	p, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	return Bind(p, c.catalog(c), Request{})
}

func hasEventPriv(privs []authz.RequiredPrivilege, priv authz.Privilege, schema, name string, isQueue bool) bool {
	return slices.ContainsFunc(privs, func(rp authz.RequiredPrivilege) bool {
		if rp.Privilege != priv {
			return false
		}
		return rp.Target.Match(authz.PrivilegeTargetCases[bool]{
			Queue:      func(s, n types.ValidName) bool { return isQueue && s.String() == schema && n.String() == name },
			Stream:     func(s, n types.ValidName) bool { return !isQueue && s.String() == schema && n.String() == name },
			Instance:   func() bool { return false },
			Schema:     func(types.ValidName) bool { return false },
			TenantType: func(ids.TenantTypeID) bool { return false },
			Table:      func(types.ValidName, types.ValidName) bool { return false },
			Consumer:   func(types.ValidName, types.ValidName) bool { return false },
			Schedule:   func(types.ValidName, types.ValidName) bool { return false },
			SystemView: func(types.ValidName) bool { return false },
		})
	})
}

func hasTablePriv(privs []authz.RequiredPrivilege, priv authz.Privilege, schema, name string) bool {
	return slices.ContainsFunc(privs, func(rp authz.RequiredPrivilege) bool {
		if rp.Privilege != priv {
			return false
		}
		return rp.Target.Match(authz.PrivilegeTargetCases[bool]{
			Table:      func(s, n types.ValidName) bool { return s.String() == schema && n.String() == name },
			Instance:   func() bool { return false },
			Schema:     func(types.ValidName) bool { return false },
			TenantType: func(ids.TenantTypeID) bool { return false },
			Stream:     func(types.ValidName, types.ValidName) bool { return false },
			Queue:      func(types.ValidName, types.ValidName) bool { return false },
			Consumer:   func(types.ValidName, types.ValidName) bool { return false },
			Schedule:   func(types.ValidName, types.ValidName) bool { return false },
			SystemView: func(types.ValidName) bool { return false },
		})
	})
}

func errMeta(t *testing.T, de *dberr.Error) map[string]string {
	t.Helper()
	d := de.Wire("").Details()
	if len(d) == 0 {
		return nil
	}
	detail, err := connectproto.UnmarshalErrorDetail(d[0])
	if err != nil {
		t.Fatal(err)
	}
	return detail.(*errdetails.ErrorInfo).GetMetadata()
}

func wantBindErr(t *testing.T, sql string, err error, want reasons.Error, wantObjType, wantObjName string) {
	t.Helper()
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != want {
		t.Fatalf("%s: got %v, want %v", sql, err, want)
	}
	if wantObjType == "" {
		return
	}
	meta := errMeta(t, de)
	if meta["objectType"] != wantObjType || meta["objectName"] != wantObjName {
		t.Fatalf("%s: metadata = %v, want objectType=%q objectName=%q", sql, meta, wantObjType, wantObjName)
	}
}

func TestPublicImmediateOnDeleteDDLAndFailClosedGates(t *testing.T) {
	c := newHookCatalog()
	c.addQueue(t, "CREATE QUEUE cleanup (id INT64)")
	c.createTable(t, "CREATE TABLE items (id INT64, v INT64, PRIMARY KEY (id))")

	// Immediate CREATE TABLE ... ON DELETE EMIT INTO succeeds publicly and records EMIT privilege.
	b, err := c.bindPublic(t, "CREATE TABLE t2 (id INT64, PRIMARY KEY (id), ON DELETE EMIT INTO cleanup (id) VALUES (id))")
	if err != nil {
		t.Fatalf("CREATE TABLE ON DELETE: %v", err)
	}
	if !hasEventPriv(b.Privileges, authz.PrivEmit, "public", "cleanup", true) {
		t.Errorf("CREATE TABLE ON DELETE missing EMIT privilege: %+v", b.Privileges)
	}
	// Missing target schema still records no privilege and returns OBJECT_NOT_FOUND.
	_, err = c.bindPublic(t, "CREATE TABLE t3 (id INT64, PRIMARY KEY (id), ON DELETE EMIT INTO no_such_schema.cleanup (id) VALUES (id))")
	wantBindErr(t, "missing target schema", err, reasons.ObjectNotFound, "", "")

	// Existing-table immediate ADD ON DELETE returns INVALID_REQUEST (records EMIT privilege).
	b, err = c.bindPublic(t, "ALTER TABLE items ADD ON DELETE h EMIT INTO cleanup (id) VALUES (id)")
	wantBindErr(t, "existing ADD ON DELETE without START JOB", err, reasons.InvalidRequest, "", "")
	if !hasEventPriv(b.Privileges, authz.PrivEmit, "public", "cleanup", true) {
		t.Errorf("existing ADD ON DELETE missing EMIT privilege: %+v", b.Privileges)
	}

	// START JOB ADD ON DELETE stays UNIMPLEMENTED (records EMIT privilege).
	b, err = c.bindPublic(t, "START JOB ALTER TABLE items ADD ON DELETE h EMIT INTO cleanup (id) VALUES (id)")
	wantBindErr(t, "START JOB ADD ON DELETE", err, reasons.Unimplemented, "", "")
	if !hasEventPriv(b.Privileges, authz.PrivEmit, "public", "cleanup", true) {
		t.Errorf("START JOB ADD ON DELETE missing EMIT privilege: %+v", b.Privileges)
	}

	// Same-tx ADD ON DELETE succeeds publicly.
	b, err = c.bindOnDelete(t, "ALTER TABLE items ADD ON DELETE h EMIT INTO cleanup (id) VALUES (id)", newHookCatalog(), Request{})
	if err != nil {
		t.Fatalf("same-tx ADD ON DELETE: %v", err)
	}
	if !hasEventPriv(b.Privileges, authz.PrivEmit, "public", "cleanup", true) {
		t.Errorf("same-tx ADD ON DELETE missing EMIT privilege: %+v", b.Privileges)
	}

	// Public DROP ON DELETE succeeds; START JOB DROP ON DELETE returns INVALID_REQUEST.
	itemsTbl := c.objs[c.names[catalog.PublicID]["items"].ID].(*catalog.Table)
	_, _ = catalog.AddOnDeleteEmit(itemsTbl, catalog.OnDeleteEmit{Name: "h", Target: catalog.QueueTarget{ID: c.names[catalog.PublicID]["cleanup"].ID}, Stage: catalog.StagePublic})
	if _, err := c.bindPublic(t, "ALTER TABLE items DROP ON DELETE h"); err != nil {
		t.Fatalf("DROP ON DELETE: %v", err)
	}
	_, err = c.bindPublic(t, "START JOB ALTER TABLE items DROP ON DELETE h")
	wantBindErr(t, "START JOB DROP ON DELETE", err, reasons.InvalidRequest, "", "")

	// TTL + ON DELETE combinations remain UNIMPLEMENTED both publicly and with allowTTLDDL enabled.
	bindTTL := func(sql string, snap catalog.Reader) error {
		p, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", sql, perr)
		}
		cfg := configOf(c.catalog(snap), Request{})
		cfg.allowTTLDDL = true
		_, err := bindParsed(p, cfg, false)
		return err
	}
	for _, tc := range []struct {
		name string
		sql  string
		snap catalog.Reader
	}{
		{"CREATE row TTL + ON DELETE", "CREATE TABLE tr (id INT64, at TIMESTAMP, PRIMARY KEY (id), TTL (at), ON DELETE EMIT INTO cleanup (id) VALUES (id))", c},
		{"CREATE col TTL + ON DELETE", "CREATE TABLE tc (id INT64, at TIMESTAMP, note Nullable(STRING) TTL (at) SET NULL, PRIMARY KEY (id), ON DELETE EMIT INTO cleanup (id) VALUES (id))", c},
		{"ALTER SET TTL on hooked table", "ALTER TABLE items SET TTL (NOW())", c},
		{"ALTER col SET TTL on hooked table", "ALTER TABLE items ALTER COLUMN id SET TTL (NOW()) SET 0", c},
		{"ALTER ADD COLUMN TTL on hooked table", "ALTER TABLE items ADD COLUMN memo Nullable(STRING) TTL (NOW()) SET NULL", c},
	} {
		_, err := c.bindPublic(t, tc.sql)
		wantBindErr(t, "public "+tc.name, err, reasons.Unimplemented, "", "")
		wantBindErr(t, "allowTTLDDL "+tc.name, bindTTL(tc.sql, tc.snap), reasons.Unimplemented, "", "")
	}
	if err := func() error {
		p, _ := syntax.Parse("CREATE TABLE ttl_only (id INT64, at TIMESTAMP, PRIMARY KEY (id), TTL (at))")
		cfg := configOf(c.catalog(c), Request{})
		cfg.allowTTLDDL = true
		b, err := bindParsed(p, cfg, false)
		if err != nil {
			return err
		}
		ct := b.Statement.(*CreateTable)
		id := c.nextID
		c.nextID++
		ct.Def.SetID(id)
		c.names[ct.Namespace][ct.Name] = catalog.NameTarget{Kind: catalog.KindTable, ID: id}
		c.objs[id] = ct.Def
		return nil
	}(); err != nil {
		t.Fatalf("create ttl_only: %v", err)
	}
	_, err = c.bindOnDelete(t, "ALTER TABLE ttl_only ADD ON DELETE h EMIT INTO cleanup (id) VALUES (id)", newHookCatalog(), Request{})
	wantBindErr(t, "same-tx ADD ON DELETE on TTL table", err, reasons.Unimplemented, "", "")
	wantBindErr(t, "allowTTLDDL same-tx ADD ON DELETE on TTL table", bindTTL("ALTER TABLE ttl_only ADD ON DELETE h EMIT INTO cleanup (id) VALUES (id)", newHookCatalog()), reasons.Unimplemented, "", "")

	// DML jobs on hooked tables remain UNIMPLEMENTED.
	for _, sql := range []string{
		"START JOB DELETE FROM items WHERE id > 0",
		"START JOB UPDATE items SET v = v WHERE id > 0",
		"START JOB INSERT INTO items (id, v) SELECT id, v FROM items",
	} {
		_, err := c.bindPublic(t, sql)
		wantBindErr(t, sql, err, reasons.Unimplemented, "", "")
	}
}

func TestOnDeleteNamesAndCap(t *testing.T) {
	c := newHookCatalog()
	c.addNamespace("audit")
	c.addQueue(t, "CREATE QUEUE cleanup (id Nullable(INT64))")
	c.addStream(t, "CREATE STREAM audit.events (id Nullable(INT64))")

	// Reserved prefix '_' is INVALID_VALUE.
	_, err := c.bindOnDelete(t, "CREATE TABLE bad (id INT64, PRIMARY KEY (id), ON DELETE _custom EMIT INTO cleanup)", c, Request{})
	wantBindErr(t, "reserved prefix", err, reasons.InvalidValue, "", "")

	// Duplicate explicit name is OBJECT_ALREADY_EXISTS.
	_, err = c.bindOnDelete(t, "CREATE TABLE dup (id INT64, PRIMARY KEY (id), ON DELETE h EMIT INTO cleanup, ON DELETE h EMIT INTO cleanup)", c, Request{})
	wantBindErr(t, "duplicate hook name", err, reasons.ObjectAlreadyExists, "", "")

	// Auto names use _<target>_emit (same ns), _<ns>_<target>_emit (other ns), and smallest free suffix.
	tbl, _ := c.createTable(t, `CREATE TABLE items (
		id INT64,
		PRIMARY KEY (id),
		ON DELETE EMIT INTO cleanup,
		ON DELETE EMIT INTO cleanup,
		ON DELETE EMIT INTO cleanup,
		ON DELETE EMIT INTO audit.events,
		ON DELETE EMIT INTO audit.events
	)`)
	wantNames := []string{"_cleanup_emit", "_cleanup_emit1", "_cleanup_emit2", "_audit_events_emit", "_audit_events_emit1"}
	gotNames := make([]string, len(tbl.OnDeleteEmits))
	for i, h := range tbl.OnDeleteEmits {
		gotNames[i] = h.Name
		if !h.SystemNamed {
			t.Errorf("hook %q SystemNamed = false, want true", h.Name)
		}
	}
	if !slices.Equal(gotNames, wantNames) {
		t.Fatalf("auto names = %v, want %v", gotNames, wantNames)
	}

	// Dropping _cleanup_emit1 and adding an unnamed hook reuses _cleanup_emit1 on a new table (absent from snapshot).
	emptySnap := newHookCatalog()
	b, err := c.bindOnDelete(t, "ALTER TABLE items DROP ON DELETE _cleanup_emit1", emptySnap, Request{})
	if err != nil {
		t.Fatalf("drop hook: %v", err)
	}
	c.objs[tbl.ID] = b.Statement.(*AlterTable).Def
	b, err = c.bindOnDelete(t, "ALTER TABLE items ADD ON DELETE EMIT INTO cleanup", emptySnap, Request{})
	if err != nil {
		t.Fatalf("re-add hook: %v", err)
	}
	added := b.Statement.(*AlterTable).Def.OnDeleteEmits
	if got := added[len(added)-1].Name; got != "_cleanup_emit1" {
		t.Fatalf("reused suffix = %q, want _cleanup_emit1", got)
	}

	// Over-long DB-assigned name fails with INVALID_VALUE.
	longName := strings.Repeat("a", 58) // "_" + 58 + "_emit" = 64 > 63
	c.addQueue(t, "CREATE QUEUE "+longName)
	_, err = c.bindOnDelete(t, "CREATE TABLE long_tbl (id INT64, PRIMARY KEY (id), ON DELETE EMIT INTO "+longName+")", c, Request{})
	wantBindErr(t, "overlong auto name", err, reasons.InvalidValue, "", "")

	// Exactly 64 hooks succeeds; 65th fails with INVALID_VALUE.
	var parts []string
	for i := range catalog.MaxOnDeleteEmits {
		parts = append(parts, fmt.Sprintf("ON DELETE h%d EMIT INTO cleanup", i))
	}
	sql64 := "CREATE TABLE cap64 (id INT64, PRIMARY KEY (id), " + strings.Join(parts, ", ") + ")"
	if _, err := c.bindOnDelete(t, sql64, c, Request{}); err != nil {
		t.Fatalf("64 hooks rejected: %v", err)
	}
	parts = append(parts, "ON DELETE h64 EMIT INTO cleanup")
	sql65 := "CREATE TABLE cap65 (id INT64, PRIMARY KEY (id), " + strings.Join(parts, ", ") + ")"
	_, err = c.bindOnDelete(t, sql65, c, Request{})
	wantBindErr(t, "65 hooks", err, reasons.InvalidValue, "", "")
}

func TestOnDeleteScopesAndTargets(t *testing.T) {
	c := newHookCatalog()
	c.addTenantType(t, "public", "ws_id")
	c.addTenantType(t, "public", "org_id")
	c.addQueue(t, "CREATE QUEUE g_q (id INT64)")
	c.addStream(t, "CREATE STREAM g_s (id INT64)")
	c.addQueue(t, "CREATE QUEUE ws_q (ws ws_id, id INT64) TENANT KEY (ws)")
	c.addStream(t, "CREATE STREAM org_s (org org_id, id INT64) TENANT KEY (org)")
	c.createTable(t, "CREATE TABLE plain_tbl (id INT64, PRIMARY KEY (id))")

	// Valid combinations.
	for _, sql := range []string{
		"CREATE TABLE t_ws (ws ws_id, id INT64, PRIMARY KEY (id), ON DELETE EMIT INTO ws_q (id) VALUES (id)) TENANT KEY (ws)",
		"CREATE TABLE t_global (id INT64, PRIMARY KEY (id), ON DELETE EMIT INTO g_q (id) VALUES (id))",
		"CREATE TABLE t_shared (id INT64, PRIMARY KEY (id), ON DELETE EMIT INTO g_s (id) VALUES (id)) SHARED",
	} {
		if _, err := c.bindOnDelete(t, sql, c, Request{}); err != nil {
			t.Errorf("%s failed: %v", sql, err)
		}
	}

	// Missing target -> OBJECT_NOT_FOUND.
	_, err := c.bindOnDelete(t, "CREATE TABLE t_miss (id INT64, PRIMARY KEY (id), ON DELETE EMIT INTO no_such_q)", c, Request{})
	wantBindErr(t, "missing target", err, reasons.ObjectNotFound, "", "")

	// Non-Stream/Queue target -> INVALID_REQUEST.
	_, err = c.bindOnDelete(t, "CREATE TABLE t_tbl (id INT64, PRIMARY KEY (id), ON DELETE EMIT INTO plain_tbl (id) VALUES (id))", c, Request{})
	wantBindErr(t, "table target", err, reasons.InvalidRequest, "", "")

	// Scope mismatches -> INVALID_REQUEST.
	for _, sql := range []string{
		"CREATE TABLE t_ws_g (ws ws_id, id INT64, PRIMARY KEY (id), ON DELETE EMIT INTO g_q (id) VALUES (id)) TENANT KEY (ws)",
		"CREATE TABLE t_ws_org (ws ws_id, id INT64, PRIMARY KEY (id), ON DELETE EMIT INTO org_s (id) VALUES (id)) TENANT KEY (ws)",
		"CREATE TABLE t_g_ws (id INT64, PRIMARY KEY (id), ON DELETE EMIT INTO ws_q (id) VALUES (id))",
		"CREATE TABLE t_sh_ws (id INT64, PRIMARY KEY (id), ON DELETE EMIT INTO ws_q (id) VALUES (id)) SHARED",
	} {
		_, err := c.bindOnDelete(t, sql, c, Request{})
		wantBindErr(t, sql, err, reasons.InvalidRequest, "", "")
	}
}

func TestOnDeleteExpressionsPrivilegesAndEvents(t *testing.T) {
	c := newHookCatalog()
	c.createTable(t, "CREATE TABLE parents (id INT64, name STRING, PRIMARY KEY (id))")
	c.addQueue(t, "CREATE QUEUE ev (id INT64, label STRING, opt Nullable(STRING), def STRING DEFAULT 'x')")
	c.addQueue(t, "CREATE QUEUE opt_ev (opt Nullable(STRING), def STRING DEFAULT 'x')")
	c.addQueue(t, "CREATE QUEUE empty_ev")

	// Stored generated column, constants, deterministic operators, ORDERING KEY, HEADERS, WHERE all allowed.
	tbl, bound := c.createTable(t, `CREATE TABLE child (
		id INT64,
		pid INT64,
		tag STRING AS ('t:' || CAST(id AS STRING)) STORED,
		active BOOL,
		PRIMARY KEY (id),
		LINK parent (pid) TO parents,
		ON DELETE h EMIT INTO ev (id, label) VALUES (id, tag)
			ORDERING KEY (tag)
			HEADERS (MAP['src' => tag])
			WHERE (active AND id > 0)
	)`)
	if !hasEventPriv(bound.Privileges, authz.PrivEmit, "public", "ev", true) {
		t.Fatalf("CREATE TABLE missing EMIT privilege on ev: %+v", bound.Privileges)
	}
	if len(tbl.OnDeleteEmits[0].ReferencedColumnIDs) != 3 {
		t.Fatalf("ReferencedColumnIDs = %v, want 3 cols (id, tag, active)", tbl.OnDeleteEmits[0].ReferencedColumnIDs)
	}

	// DELETE records only DELETE on child, never EMIT on ev.
	delBound, err := c.bindOnDelete(t, "DELETE FROM child WHERE id = 1", c, Request{})
	if err != nil {
		t.Fatalf("DELETE bind: %v", err)
	}
	if !hasTablePriv(delBound.Privileges, authz.PrivDelete, "public", "child") {
		t.Fatalf("DELETE missing DELETE priv on child: %+v", delBound.Privileges)
	}
	if hasEventPriv(delBound.Privileges, authz.PrivEmit, "public", "ev", true) {
		t.Fatalf("DELETE unexpectedly required EMIT priv on ev: %+v", delBound.Privileges)
	}

	// Omitted column list allowed when target is empty or all columns omittable; rejected otherwise.
	if _, err := c.bindOnDelete(t, "CREATE TABLE ok_empty (id INT64, PRIMARY KEY (id), ON DELETE EMIT INTO empty_ev)", c, Request{}); err != nil {
		t.Errorf("empty target rejected: %v", err)
	}
	if _, err := c.bindOnDelete(t, "CREATE TABLE ok_opt (id INT64, PRIMARY KEY (id), ON DELETE EMIT INTO opt_ev)", c, Request{}); err != nil {
		t.Errorf("omittable target rejected: %v", err)
	}
	_, err = c.bindOnDelete(t, "CREATE TABLE bad_omit (id INT64, PRIMARY KEY (id), ON DELETE EMIT INTO ev)", c, Request{})
	wantBindErr(t, "omitted required cols", err, reasons.InvalidRequest, "", "")

	// Disallowed expressions.
	for _, sql := range []string{
		"CREATE TABLE e_now (id INT64, PRIMARY KEY (id), ON DELETE EMIT INTO ev (id, label) VALUES (id, CAST(NOW() AS STRING)))",
		"CREATE TABLE e_uuid7 (id INT64, PRIMARY KEY (id), ON DELETE EMIT INTO ev (id, label) VALUES (id, CAST(uuidv7() AS STRING)))",
		"CREATE TABLE e_uuid4 (id INT64, PRIMARY KEY (id), ON DELETE EMIT INTO ev (id, label) VALUES (id, CAST(uuidv4() AS STRING)))",
		"CREATE TABLE e_sub (id INT64, PRIMARY KEY (id), ON DELETE EMIT INTO ev (id, label) VALUES (id, (SELECT name FROM parents LIMIT 1)))",
		"CREATE TABLE e_param (id INT64, PRIMARY KEY (id), ON DELETE EMIT INTO ev (id, label) VALUES (id, $lbl))",
		"CREATE TABLE e_link (id INT64, pid INT64, PRIMARY KEY (id), LINK p (pid) TO parents, ON DELETE EMIT INTO ev (id, label) VALUES (id, p.name))",
		"CREATE TABLE e_mismatch (id INT64, PRIMARY KEY (id), ON DELETE EMIT INTO ev (id, label) VALUES (id))",
	} {
		_, err := c.bindOnDelete(t, sql, c, Request{})
		wantBindErr(t, sql, err, reasons.InvalidRequest, "", "")
	}
	for _, sql := range []string{
		"CREATE TABLE e_where (id INT64, PRIMARY KEY (id), ON DELETE EMIT INTO ev (id, label) VALUES (id, 'x') WHERE (id))",
		"CREATE TABLE e_ord (id INT64, PRIMARY KEY (id), ON DELETE EMIT INTO ev (id, label) VALUES (id, 'x') ORDERING KEY (id))",
		"CREATE TABLE e_hdr (id INT64, PRIMARY KEY (id), ON DELETE EMIT INTO ev (id, label) VALUES (id, 'x') HEADERS ('bad'))",
	} {
		_, err := c.bindOnDelete(t, sql, c, Request{})
		wantBindErr(t, sql, err, reasons.TypeMismatch, "", "")
	}

	// Stream and Queue reject ON DELETE in CREATE and ALTER.
	c.addStream(t, "CREATE STREAM existing_s (id INT64)")
	for _, sql := range []string{
		"CREATE STREAM bad_s (id INT64, ON DELETE EMIT INTO ev)",
		"CREATE QUEUE bad_q (id INT64, ON DELETE EMIT INTO ev)",
		"ALTER STREAM existing_s ADD ON DELETE EMIT INTO ev",
		"ALTER QUEUE ev DROP ON DELETE h",
	} {
		_, err := c.bindOnDelete(t, sql, c, Request{})
		wantBindErr(t, sql, err, reasons.InvalidRequest, "", "")
	}

	// Existing table requires START JOB for ADD ON DELETE (and StartJob is UNIMPLEMENTED until job runner lands).
	_, err = c.bindOnDelete(t, "ALTER TABLE child ADD ON DELETE h2 EMIT INTO opt_ev", c, Request{})
	wantBindErr(t, "existing ADD ON DELETE without START JOB", err, reasons.InvalidRequest, "", "")
	// Same-tx ADD ON DELETE on a new table succeeds and records EMIT privilege on the target.
	addBound, err := c.bindOnDelete(t, "ALTER TABLE child ADD ON DELETE h2 EMIT INTO opt_ev", newHookCatalog(), Request{})
	if err != nil {
		t.Fatalf("same-tx ADD ON DELETE: %v", err)
	}
	if !hasEventPriv(addBound.Privileges, authz.PrivEmit, "public", "opt_ev", true) {
		t.Fatalf("ALTER TABLE ADD ON DELETE missing EMIT privilege on opt_ev: %+v", addBound.Privileges)
	}
	_, err = c.bindOnDelete(t, "START JOB ALTER TABLE child ADD ON DELETE h2 EMIT INTO opt_ev", c, Request{})
	wantBindErr(t, "existing START JOB ADD ON DELETE", err, reasons.Unimplemented, "", "")
	_, err = c.bindOnDelete(t, "START JOB ALTER TABLE child DROP ON DELETE h", c, Request{})
	wantBindErr(t, "START JOB DROP ON DELETE", err, reasons.InvalidRequest, "", "")
}

func TestOnDeleteRenamesAndDependencies(t *testing.T) {
	c := newHookCatalog()
	c.addStream(t, "CREATE STREAM s (id INT64, city STRING, tag Nullable(STRING), req STRING DEFAULT 'd')")
	_, _ = c.createTable(t, `CREATE TABLE orders (
		id INT64,
		addr Struct(city STRING, zip STRING),
		note STRING,
		active BOOL,
		PRIMARY KEY (id),
		ON DELETE h EMIT INTO s (id, city) VALUES (orders.id, addr.city)
			ORDERING KEY (addr.city)
			HEADERS (MAP['n' => public.orders.note, 'c' => addr.city])
			WHERE (active AND orders.note <> '' AND addr.city <> '')
	)`)

	// RENAME COLUMN rewrites VALUES, ORDERING KEY, HEADERS, WHERE.
	b, err := c.bindOnDelete(t, "ALTER TABLE orders RENAME COLUMN note TO memo", c, Request{})
	if err != nil {
		t.Fatalf("RENAME COLUMN: %v", err)
	}
	tbl := b.Statement.(*AlterTable).Def
	c.objs[tbl.ID] = tbl
	h := tbl.OnDeleteEmits[0]
	if got, _ := h.Headers.Get(); got.SQL != "MAP['n' => public.orders.memo, 'c' => addr.city]" {
		t.Fatalf("Headers after RENAME COLUMN = %q", got.SQL)
	}
	if got, _ := h.Where.Get(); got.SQL != "active AND orders.memo <> '' AND addr.city <> ''" {
		t.Fatalf("Where after RENAME COLUMN = %q", got.SQL)
	}

	// RENAME FIELD rewrites struct field path inside VALUES, ORDERING KEY, HEADERS, and WHERE.
	b, err = c.bindOnDelete(t, "ALTER TABLE orders ALTER COLUMN addr RENAME FIELD city TO town", c, Request{})
	if err != nil {
		t.Fatalf("RENAME FIELD: %v", err)
	}
	tbl = b.Statement.(*AlterTable).Def
	c.objs[tbl.ID] = tbl
	h = tbl.OnDeleteEmits[0]
	if got := h.Values[1].SQL; got != "addr.town" {
		t.Fatalf("Values[1] after RENAME FIELD = %q, want addr.town", got)
	}
	if got, _ := h.OrderingKey.Get(); got.SQL != "addr.town" {
		t.Fatalf("OrderingKey after RENAME FIELD = %q, want addr.town", got)
	}
	if got, _ := h.Headers.Get(); got.SQL != "MAP['n' => public.orders.memo, 'c' => addr.town]" {
		t.Fatalf("Headers after RENAME FIELD = %q", got.SQL)
	}
	if got, _ := h.Where.Get(); got.SQL != "active AND orders.memo <> '' AND addr.town <> ''" {
		t.Fatalf("Where after RENAME FIELD = %q", got.SQL)
	}

	// RENAME TABLE rewrites qualified table references.
	b, err = c.bindOnDelete(t, "ALTER TABLE orders RENAME TO orders_v2", c, Request{})
	if err != nil {
		t.Fatalf("RENAME TABLE: %v", err)
	}
	alt := b.Statement.(*AlterTable)
	delete(c.names[catalog.PublicID], "orders")
	c.names[catalog.PublicID]["orders_v2"] = catalog.NameTarget{Kind: catalog.KindTable, ID: tbl.ID}
	c.objs[tbl.ID] = alt.Def
	if got := alt.Def.OnDeleteEmits[0].Values[0].SQL; got != "orders_v2.id" {
		t.Fatalf("Values[0] after RENAME TABLE = %q, want orders_v2.id", got)
	}

	// Source DROP COLUMN and incompatible type change fail with DEPENDENTS_EXIST (objectType = TABLE).
	idType := &catalog.NominalType{ID: 499, Base: types.Of(types.Int64)}
	c.names[catalog.PublicID]["id_t"] = catalog.NameTarget{Kind: catalog.KindType, ID: 499}
	c.objs[499] = idType
	for _, sql := range []string{
		"ALTER TABLE orders_v2 DROP COLUMN memo",
		"ALTER TABLE orders_v2 DROP COLUMN active",
		"ALTER TABLE orders_v2 ALTER COLUMN id SET DATA TYPE public.id_t",
		"ALTER TABLE orders_v2 ALTER COLUMN addr DROP FIELD town",
	} {
		_, err := c.bindOnDelete(t, sql, c, Request{})
		wantBindErr(t, sql, err, reasons.DependentsExist, catalog.ObjectTable, "public.orders_v2")
	}
	// Widening source struct to Nullable stays accepted at bind time (nullability is checked on row values, as in EMIT INTO).
	if _, err := c.bindOnDelete(t, "ALTER TABLE orders_v2 ALTER COLUMN addr SET DATA TYPE Nullable(Struct(town STRING, zip STRING))", c, Request{}); err != nil {
		t.Errorf("widening source struct to Nullable failed: %v", err)
	}

	// Target ADD COLUMN non-Nullable without default -> DEPENDENTS_EXIST (both existing and newly created target).
	_, err = c.bindOnDelete(t, "ALTER STREAM s ADD COLUMN mandatory INT64", c, Request{})
	wantBindErr(t, "target ADD COLUMN mandatory (existing)", err, reasons.DependentsExist, catalog.ObjectTable, "public.orders_v2")
	_, err = c.bindOnDelete(t, "ALTER STREAM s ADD COLUMN mandatory INT64", newHookCatalog(), Request{})
	wantBindErr(t, "target ADD COLUMN mandatory (new)", err, reasons.DependentsExist, catalog.ObjectTable, "public.orders_v2")

	// Target ADD COLUMN Nullable or with DEFAULT succeeds.
	for _, sql := range []string{
		"ALTER STREAM s ADD COLUMN extra Nullable(INT64)",
		"ALTER STREAM s ADD COLUMN dflt INT64 DEFAULT 0",
	} {
		if _, err := c.bindOnDelete(t, sql, c, Request{}); err != nil {
			t.Errorf("%s failed: %v", sql, err)
		}
	}

	// Target DROP COLUMN of referenced column fails; unreferenced column succeeds.
	_, err = c.bindOnDelete(t, "ALTER STREAM s DROP COLUMN city", c, Request{})
	wantBindErr(t, "target DROP COLUMN city", err, reasons.DependentsExist, catalog.ObjectTable, "public.orders_v2")
	if _, err := c.bindOnDelete(t, "ALTER STREAM s DROP COLUMN tag", c, Request{}); err != nil {
		t.Errorf("target DROP COLUMN unreferenced tag failed: %v", err)
	}

	// Target DROP DEFAULT on non-Nullable column omitted by hook fails with DEPENDENTS_EXIST.
	_, err = c.bindOnDelete(t, "ALTER STREAM s ALTER COLUMN req DROP DEFAULT", c, Request{})
	wantBindErr(t, "target DROP DEFAULT req", err, reasons.DependentsExist, catalog.ObjectTable, "public.orders_v2")

	// Missing Scan on target dependency check fails closed with INTERNAL.
	p, perr := syntax.Parse("ALTER STREAM s ADD COLUMN mandatory INT64")
	if perr != nil {
		t.Fatal(perr)
	}
	_, err = bindWithOnDelete(p, Catalog{Uses: c, Reads: c, Snapshot: c, Scan: nil}, Request{})
	wantBindErr(t, "nil scan fail closed", err, reasons.Internal, "", "")

	// Incompatible SET DATA TYPE on target column referenced by hook via nominal switch.
	nt := &catalog.NominalType{ID: 500, Base: types.Of(types.String)}
	c.names[catalog.PublicID]["city_t"] = catalog.NameTarget{Kind: catalog.KindType, ID: 500}
	c.objs[500] = nt
	_, err = c.bindOnDelete(t, "ALTER STREAM s ALTER COLUMN city SET DATA TYPE public.city_t", c, Request{})
	wantBindErr(t, "target nominal switch", err, reasons.DependentsExist, catalog.ObjectTable, "public.orders_v2")

	// Dropping a missing hook fails with OBJECT_NOT_FOUND.
	_, err = c.bindOnDelete(t, "ALTER TABLE orders_v2 DROP ON DELETE nope", c, Request{})
	wantBindErr(t, "DROP ON DELETE missing hook", err, reasons.ObjectNotFound, catalog.ObjectTable, "public.orders_v2")

	// Dropping the hook first permits dropping the previously referenced source and target columns.
	b, err = c.bindOnDelete(t, "ALTER TABLE orders_v2 DROP ON DELETE h", c, Request{})
	if err != nil {
		t.Fatalf("DROP ON DELETE: %v", err)
	}
	droppedTbl := b.Statement.(*AlterTable).Def
	c.objs[droppedTbl.ID] = droppedTbl
	sDesc := c.objs[c.names[catalog.PublicID]["s"].ID].(*catalog.Stream).Clone()
	sDesc.IncomingDeleteHooks = nil
	c.objs[sDesc.ID] = sDesc
	if _, err := c.bindOnDelete(t, "ALTER TABLE orders_v2 DROP COLUMN memo", c, Request{}); err != nil {
		t.Errorf("DROP COLUMN memo after DROP ON DELETE failed: %v", err)
	}
	if _, err := c.bindOnDelete(t, "ALTER STREAM s DROP COLUMN city", c, Request{}); err != nil {
		t.Errorf("target DROP COLUMN city after DROP ON DELETE failed: %v", err)
	}
}

func TestOnDeleteContextTypedLiterals(t *testing.T) {
	c := newHookCatalog()
	c.addQueue(t, "CREATE QUEUE q (id INT64, ts Nullable(TIMESTAMP), arr Array(INT64) DEFAULT ARRAY[1], st Nullable(Struct(x INT64)), m Map(STRING, STRING) DEFAULT MAP['a' => 'b'], d Nullable(DECIMAL(10,2)), u Nullable(UUID), j Nullable(JSON))")
	for i, v := range []string{
		"(id, ts) VALUES (id, NULL)",
		"(id, ts) VALUES (id, '2026-01-01T00:00:00Z')",
		"(id, arr) VALUES (id, ARRAY[])",
		"(id, arr) VALUES (id, ARRAY[NULL])",
		"(id, st) VALUES (id, STRUCT(1 AS x))",
		"(id, m) VALUES (id, MAP[])",
		"(id, d) VALUES (id, 1.5)",
		"(id, u) VALUES (id, '00000000-0000-0000-0000-000000000000')",
		"(id) VALUES (id) HEADERS (MAP[])",
		"(id) VALUES (id) HEADERS (NULL)",
		"(id) VALUES (id) WHERE (NULL)",
		"(id) VALUES (id) ORDERING KEY (NULL)",
	} {
		name := "t" + string(rune('a'+i))
		sql := "CREATE TABLE " + name + " (id INT64, a INT64, b INT64, PRIMARY KEY (id), ON DELETE h EMIT INTO q " + v + ")"
		if _, err := c.bindOnDelete(t, sql, c, Request{}); err != nil {
			t.Fatalf("create %s rejected: %v", v, err)
		}
		c.createTable(t, sql)
		for _, alt := range []string{" RENAME COLUMN a TO z", " DROP COLUMN b", " RENAME TO zz"} {
			if _, err := c.bindOnDelete(t, "ALTER TABLE "+name+alt, c, Request{}); err != nil {
				t.Errorf("%s then %s failed: %v", v, alt, err)
			}
		}
	}
}

func TestOnDeleteTargetAlterChecksAndNoPanic(t *testing.T) {
	c := newHookCatalog()
	c.addTenantType(t, "public", "ws_id")
	c.addStream(t, "CREATE STREAM g (id INT64, up INT64 AS (id + 1) STORED, up_opt Nullable(INT64) AS (id + 1) STORED, tag Nullable(STRING))")
	c.addStream(t, "CREATE STREAM og (o Nullable(INT64), up STRING AS ('x') STORED)")
	c.addQueue(t, "CREATE QUEUE tq (ws ws_id, id INT64) TENANT KEY (ws)")
	src, _ := c.createTable(t, "CREATE TABLE src (id INT64, a INT64, PRIMARY KEY (id), ON DELETE h EMIT INTO g (id) VALUES (id), ON DELETE o EMIT INTO og)")
	c.createTable(t, "CREATE TABLE tsrc (ws ws_id, id INT64, PRIMARY KEY (id), ON DELETE h EMIT INTO tq (id) VALUES (id)) TENANT KEY (ws)")

	// F2: DROP EXPRESSION on a non-Nullable generated target column fails for both explicit and omitted hooks.
	_, err := c.bindOnDelete(t, "ALTER STREAM g ALTER COLUMN up DROP EXPRESSION", c, Request{})
	wantBindErr(t, "explicit hook DROP EXPRESSION", err, reasons.DependentsExist, catalog.ObjectTable, "public.src")
	_, err = c.bindOnDelete(t, "ALTER STREAM og ALTER COLUMN up DROP EXPRESSION", c, Request{})
	wantBindErr(t, "omitted hook DROP EXPRESSION", err, reasons.DependentsExist, catalog.ObjectTable, "public.src")
	// Nullable generated column can still drop its expression.
	if _, err := c.bindOnDelete(t, "ALTER STREAM g ALTER COLUMN up_opt DROP EXPRESSION", c, Request{}); err != nil {
		t.Errorf("nullable DROP EXPRESSION failed: %v", err)
	}

	// F3: Same-tx SET DATA TYPE from Nullable(T) to T of an omitted column on a target fails with DEPENDENTS_EXIST.
	empty := newHookCatalog()
	_, err = c.bindOnDelete(t, "ALTER STREAM g ALTER COLUMN tag SET DATA TYPE STRING", empty, Request{})
	wantBindErr(t, "same-tx SET DATA TYPE g.tag", err, reasons.DependentsExist, catalog.ObjectTable, "public.src")
	_, err = c.bindOnDelete(t, "ALTER STREAM og ALTER COLUMN o SET DATA TYPE INT64", empty, Request{})
	wantBindErr(t, "same-tx SET DATA TYPE og.o", err, reasons.DependentsExist, catalog.ObjectTable, "public.src")

	// F5: DROP DEFAULT on the target TENANT KEY column succeeds when a hook exists.
	if _, err := c.bindOnDelete(t, "ALTER QUEUE tq ALTER COLUMN ws DROP DEFAULT", c, Request{}); err != nil {
		t.Errorf("DROP DEFAULT on tenant key failed: %v", err)
	}

	// F4: If a pre-existing omitted-column hook targets a stream with a required column,
	// altering the source table returns DEPENDENTS_EXIST naming the target when Scan is
	// present, and INTERNAL (without panicking) when Scan is nil.
	ogID := c.names[catalog.PublicID]["og"].ID
	ogBroken := c.objs[ogID].(*catalog.Stream).Clone()
	ogBroken.Schema.Columns[1].Generated = nil
	c.objs[ogID] = ogBroken
	_, err = c.bindOnDelete(t, "ALTER TABLE src ALTER COLUMN a SET DATA TYPE Nullable(INT64)", c, Request{})
	wantBindErr(t, "F4 with scan", err, reasons.DependentsExist, catalog.ObjectTable, "public.src")
	if !strings.Contains(err.Error(), "public.og") {
		t.Errorf("F4 with scan: error %q does not contain public.og", err.Error())
	}
	p, perr := syntax.Parse("ALTER TABLE src ALTER COLUMN a SET DATA TYPE Nullable(INT64)")
	if perr != nil {
		t.Fatal(perr)
	}
	_, err = bindWithOnDelete(p, Catalog{Uses: c, Reads: c, Snapshot: c, Scan: nil}, Request{})
	wantBindErr(t, "F4 without scan", err, reasons.Internal, "", "")

	// F11 (internal_masked_as_dependents): INTERNAL from a corrupt hook expression must not be rewritten to DEPENDENTS_EXIST.
	corruptSrc := src.Clone()
	corruptSrc.OnDeleteEmits[0].Values[0] = catalog.Expression{SQL: "((("}
	c.objs[src.ID] = corruptSrc
	_, err = c.bindOnDelete(t, "ALTER TABLE src ALTER COLUMN a SET DATA TYPE Nullable(INT64)", c, Request{})
	wantBindErr(t, "INTERNAL unmasked on source alter", err, reasons.Internal, "", "")
	_, err = c.bindOnDelete(t, "ALTER STREAM g ALTER COLUMN id SET DATA TYPE INT64", c, Request{})
	wantBindErr(t, "INTERNAL unmasked on target alter", err, reasons.Internal, "", "")

	// A hook whose target column ID is missing from the target is a catalog defect
	// and must report INTERNAL instead of DEPENDENTS_EXIST or INVALID_REQUEST.
	corruptColSrc := src.Clone()
	corruptColSrc.OnDeleteEmits[0].TargetColumnIDs[0] = 77
	c.objs[src.ID] = corruptColSrc
	_, err = c.bindOnDelete(t, "ALTER TABLE src RENAME COLUMN a TO b", c, Request{})
	wantBindErr(t, "corrupt target col on RENAME COLUMN", err, reasons.Internal, "", "")
	_, err = c.bindOnDelete(t, "ALTER TABLE src ALTER COLUMN a SET DATA TYPE Nullable(INT64)", c, Request{})
	wantBindErr(t, "corrupt target col on SET DATA TYPE", err, reasons.Internal, "", "")

	// A target column that exists but is not public is the same catalog defect.
	c.objs[src.ID] = src
	gID := c.names[catalog.PublicID]["g"].ID
	gHidden := c.objs[gID].(*catalog.Stream).Clone()
	hidden, found := gHidden.Schema.ColumnIndex(src.OnDeleteEmits[0].TargetColumnIDs[0])
	if !found {
		t.Fatal("target column of hook h is not on stream g")
	}
	gHidden.Schema.Columns[hidden].Stage = catalog.StageWriteOnly
	c.objs[gID] = gHidden
	_, err = c.bindOnDelete(t, "ALTER TABLE src RENAME COLUMN a TO b", c, Request{})
	wantBindErr(t, "non-public target col on RENAME COLUMN", err, reasons.Internal, "", "")
}

func TestOnDeleteDropColumnScansAllIncomingHooks(t *testing.T) {
	c := newHookCatalog()
	c.addStream(t, "CREATE STREAM s (id INT64, city Nullable(STRING))")
	c.createTable(t, "CREATE TABLE first_t (id INT64, PRIMARY KEY (id), ON DELETE h1 EMIT INTO s (id) VALUES (id))")
	c.createTable(t, "CREATE TABLE second_t (id INT64, PRIMARY KEY (id), ON DELETE h2 EMIT INTO s (id, city) VALUES (id, 'x'))")

	_, err := c.bindOnDelete(t, "ALTER STREAM s DROP COLUMN city", c, Request{})
	wantBindErr(t, "DROP COLUMN city hits second hook", err, reasons.DependentsExist, catalog.ObjectTable, "public.second_t")
}

// Every metadata field carried by new ON DELETE errors must be declared on the
// error's reason in defs/reasons.txtpb.
func TestOnDeleteErrorMetadataFields(t *testing.T) {
	c := newHookCatalog()
	c.addStream(t, "CREATE STREAM s (id INT64, city Nullable(STRING), tag Nullable(STRING), up STRING AS ('x') STORED, req STRING DEFAULT 'd')")
	idType := &catalog.NominalType{ID: 501, Base: types.Of(types.Int64)}
	c.names[catalog.PublicID]["id_t"] = catalog.NameTarget{Kind: catalog.KindType, ID: 501}
	c.objs[501] = idType
	c.createTable(t, "CREATE TABLE o (id INT64, a INT64, PRIMARY KEY (id), ON DELETE h EMIT INTO s (id, city) VALUES (id, CAST(a AS STRING)))")
	for _, sql := range []string{
		"ALTER TABLE o DROP COLUMN a",
		"ALTER TABLE o ALTER COLUMN id SET DATA TYPE public.id_t",
		"ALTER STREAM s DROP COLUMN city",
		"ALTER STREAM s ADD COLUMN m INT64",
		"ALTER STREAM s ALTER COLUMN req DROP DEFAULT",
		"ALTER STREAM s ALTER COLUMN up DROP EXPRESSION",
		"ALTER TABLE o DROP ON DELETE nope",
		"CREATE TABLE x (id INT64, PRIMARY KEY (id), ON DELETE h EMIT INTO s (id) VALUES (id), ON DELETE h EMIT INTO s (id) VALUES (id))",
	} {
		_, err := c.bindOnDelete(t, sql, c, Request{})
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok {
			t.Fatalf("%s: %v", sql, err)
		}
		listed := map[string]bool{}
		for _, f := range de.Reason().Metadata() {
			listed[f.Name()] = true
		}
		for k := range errMeta(t, de) {
			if !listed[k] {
				t.Errorf("%s: %s carries %q, which is not declared for that reason", sql, de.Reason().Reason(), k)
			}
		}
	}
	empty := newHookCatalog()
	_, err := c.bindOnDelete(t, "ALTER STREAM s ALTER COLUMN tag SET DATA TYPE STRING", empty, Request{})
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.DependentsExist {
		t.Fatalf("same-tx SET DATA TYPE: %v", err)
	}
	listed := map[string]bool{}
	for _, f := range de.Reason().Metadata() {
		listed[f.Name()] = true
	}
	for k := range errMeta(t, de) {
		if !listed[k] {
			t.Errorf("SET DATA TYPE: %s carries %q, which is not declared for that reason", de.Reason().Reason(), k)
		}
	}
}
