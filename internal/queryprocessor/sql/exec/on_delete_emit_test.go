package exec

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

type hookExecCatalog struct {
	objs  map[catalog.ObjectID]catalog.Descriptor
	names map[catalog.ObjectID]string
}

func (c *hookExecCatalog) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	if ns == catalog.NoNamespace && name == catalog.PublicName {
		return catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID}, true, nil
	}
	full := catalog.PublicName + "." + name
	for id, n := range c.names {
		if n == full {
			return catalog.NameTarget{Kind: c.objs[id].Object().Kind, ID: id}, true, nil
		}
	}
	return catalog.NameTarget{}, false, nil
}

func (c *hookExecCatalog) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	d, ok := c.objs[id]
	return d, ok, nil
}

func (c *hookExecCatalog) scan(lower, upper []byte, fn func(key, value []byte) error) error {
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
	if err := emit(catalog.NoNamespace, catalog.PublicName, catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID}); err != nil {
		return err
	}
	for id, full := range c.names {
		_, short := catalog.SplitName(full)
		if err := emit(catalog.PublicID, short, catalog.NameTarget{Kind: c.objs[id].Object().Kind, ID: id}); err != nil {
			return err
		}
	}
	return nil
}

type hookExecTxn struct {
	pageTestTxn
	cat    *hookExecCatalog
	emits  []emittedHook
	events []string
}

type emittedHook struct {
	stream catalog.ObjectID
	ev     logentry.StreamEvent
}

func (tx *hookExecTxn) Emit(id catalog.ObjectID, _ catalog.ObjectKind, name string, _ dberr.Ident, e logentry.StreamEvent, _ commitrequest.Schedule, _ int) (txn.Emitted, error) {
	tx.emits = append(tx.emits, emittedHook{stream: id, ev: e})
	tx.events = append(tx.events, name)
	return txn.Emitted{Index: len(tx.emits) - 1}, nil
}

func (tx *hookExecTxn) Savepoint() (*txn.Savepoint, error) {
	return nil, nil
}

func runHookSQL(t *testing.T, tx *hookExecTxn, sql string, params ...types.Value) (Result, error) {
	t.Helper()
	parsed, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	bc := bind.Catalog{Uses: tx.cat, Reads: tx.cat, Snapshot: tx.cat, Scan: tx.cat.scan}
	bound, err := bind.Bind(parsed, bc, bind.Request{})
	if err != nil {
		t.Fatalf("bind %q: %v", sql, err)
	}
	return Execute(tx, newMemAcct(t, nil), plan.Build(bound.Statement), bind.Values(params...), &pageTestLeader{})
}

func TestOnDeleteWriteValidationAndEmit(t *testing.T) {
	cat := &hookExecCatalog{
		objs:  map[catalog.ObjectID]catalog.Descriptor{},
		names: map[catalog.ObjectID]string{},
	}
	// Stream target with NOT NULL column + CHECK constraint.
	st := &catalog.Stream{
		ID: 20,
		Schema: catalog.EventSchema{
			ColumnSchema: catalog.ColumnSchema{
				Columns: []catalog.Column{
					{ID: 1, Name: "id", Type: types.Of(types.Int64), Stage: catalog.StagePublic},
					{ID: 2, Name: "body", Type: types.Of(types.String), Stage: catalog.StagePublic},
				},
				Checks: []catalog.Check{{ID: 1, Name: "body_ok", Condition: catalog.Expression{SQL: "body <> 'bad'"}}},
			},
		},
	}
	cat.objs[20] = st
	cat.names[20] = "public.audit_s"

	tbl := catalog.NewTable(10)
	nullStr, err := types.NullableOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = tbl.AddColumn("id", types.Of(types.Int64))
	_, _ = tbl.AddColumn("body", nullStr)
	_, _ = tbl.AddColumn("active", types.Of(types.Bool))
	_ = tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1})
	// Hook 1: StageWriteOnly — validates on writes, MUST NOT emit on DELETE.
	_, _ = catalog.AddOnDeleteEmit(tbl, catalog.OnDeleteEmit{
		Name:            "h_wo",
		Target:          catalog.StreamTarget{ID: 20},
		TargetColumnIDs: []catalog.ColumnID{1, 2},
		Values:          []catalog.Expression{{SQL: "id"}, {SQL: "body"}},
		Where:           opt.Some(catalog.Expression{SQL: "active"}),
		Stage:           catalog.StageWriteOnly,
	})
	// Hook 2: StagePublic — validates on writes AND emits on DELETE.
	_, _ = catalog.AddOnDeleteEmit(tbl, catalog.OnDeleteEmit{
		Name:            "h_pub",
		Target:          catalog.StreamTarget{ID: 20},
		TargetColumnIDs: []catalog.ColumnID{1, 2},
		Values:          []catalog.Expression{{SQL: "id"}, {SQL: "body"}},
		Where:           opt.Some(catalog.Expression{SQL: "active"}),
		Stage:           catalog.StagePublic,
	})
	cat.objs[10] = tbl
	cat.names[10] = "public.items"

	tx := &hookExecTxn{pageTestTxn: pageTestTxn{keys: map[string][]byte{}, cat: cat}, cat: cat}

	// StageWriteOnly fails NOT NULL with table objectType/objectName, column, onDelete, target.
	_, err = runHookSQL(t, tx, "INSERT INTO items (id, body, active) VALUES (1, NULL, TRUE)")
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.NotNullViolation {
		t.Fatalf("StageWriteOnly NOT NULL err = %v, want NOT_NULL_VIOLATION", err)
	}
	md := metadataOf(t, de)
	if md["objectType"] != "TABLE" || md["objectName"] != "public.items" || md["column"] != "body" || md["onDelete"] != "h_wo" || md["target"] != "public.audit_s" {
		t.Fatalf("NOT_NULL metadata = %v", md)
	}

	// Target CHECK violation carries constraint + table + onDelete + target (no duplicate keys).
	_, err = runHookSQL(t, tx, "INSERT INTO items (id, body, active) VALUES (1, 'bad', TRUE)")
	de, ok = errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.CheckViolation {
		t.Fatalf("CHECK err = %v, want CHECK_VIOLATION", err)
	}
	md = metadataOf(t, de)
	if md["objectType"] != "TABLE" || md["objectName"] != "public.items" || md["constraint"] != "body_ok" || md["onDelete"] != "h_wo" || md["target"] != "public.audit_s" {
		t.Fatalf("CHECK metadata = %v", md)
	}

	// 1 MiB event cap reports limit="event" with hook metadata.
	_, err = runHookSQL(t, tx, "INSERT INTO items (id, body, active) VALUES (1, $p1, TRUE)", types.StringValue(strings.Repeat("x", (1<<20)+10)))
	de, ok = errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.SizeLimitExceeded {
		t.Fatalf("event cap err = %v, want SIZE_LIMIT_EXCEEDED", err)
	}
	md = metadataOf(t, de)
	if md["limit"] != "event" || md["objectType"] != "TABLE" || md["objectName"] != "public.items" || md["onDelete"] != "h_wo" || md["target"] != "public.audit_s" {
		t.Fatalf("event cap metadata = %v", md)
	}

	// Zero events were emitted during all failed validations.
	if len(tx.emits) != 0 {
		t.Fatalf("failed validations emitted %d events", len(tx.emits))
	}

	// Valid INSERT emits zero events; WHERE=FALSE row skips validation.
	if _, err := runHookSQL(t, tx, "INSERT INTO items (id, body, active) VALUES (1, 'ok', TRUE), (2, NULL, FALSE)"); err != nil {
		t.Fatalf("valid INSERT: %v", err)
	}
	if len(tx.emits) != 0 {
		t.Fatalf("INSERT emitted %d events, want 0", len(tx.emits))
	}

	// Foreground DELETE emits ONLY StagePublic hook for row 1 (active=TRUE), never StageWriteOnly.
	if _, err := runHookSQL(t, tx, "DELETE FROM items ORDER BY id"); err != nil {
		t.Fatalf("DELETE: %v", err)
	}
	if got := len(tx.emits); got != 1 {
		t.Fatalf("DELETE emitted %d events, want 1 (StagePublic only for row 1)", got)
	}
}

func TestOnDeleteRowDeleteWrites64MiBCap(t *testing.T) {
	cat := &hookExecCatalog{
		objs:  map[catalog.ObjectID]catalog.Descriptor{},
		names: map[catalog.ObjectID]string{},
	}
	st := &catalog.Stream{
		ID: 20,
		Schema: catalog.EventSchema{
			ColumnSchema: catalog.ColumnSchema{
				Columns: []catalog.Column{
					{ID: 1, Name: "pad", Type: types.Of(types.String), Stage: catalog.StagePublic},
				},
			},
		},
	}
	cat.objs[20] = st
	cat.names[20] = "public.big_s"

	tbl := catalog.NewTable(10)
	_, _ = tbl.AddColumn("id", types.Of(types.Int64))
	_, _ = tbl.AddColumn("pad", types.Of(types.String))
	_ = tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1})
	// 64 hooks × ~1 MiB event exceeds 64 MiB row_delete_writes cap.
	for i := range catalog.MaxOnDeleteEmits {
		_, _ = catalog.AddOnDeleteEmit(tbl, catalog.OnDeleteEmit{
			Name:            fmt.Sprintf("h%d", i),
			Target:          catalog.StreamTarget{ID: 20},
			TargetColumnIDs: []catalog.ColumnID{1},
			Values:          []catalog.Expression{{SQL: "pad"}},
			Stage:           catalog.StagePublic,
		})
	}
	cat.objs[10] = tbl
	cat.names[10] = "public.big_t"

	tx := &hookExecTxn{pageTestTxn: pageTestTxn{keys: map[string][]byte{}, cat: cat}, cat: cat}
	big := types.StringValue(strings.Repeat("z", (1<<20)-32))
	small := types.StringValue("ok")

	res, err := runHookSQL(t, tx, "INSERT INTO big_t (id, pad) VALUES (1, $p1), (2, $p2) ON ROW ERROR SKIP", big, small)
	if err != nil {
		t.Fatalf("INSERT ON ROW ERROR SKIP: %v", err)
	}
	if len(res.RowErrors) != 1 || res.RowErrors[0].RowIndex != 0 || res.RowErrors[0].Reason != reasons.SizeLimitExceeded {
		t.Fatalf("RowErrors = %+v, want single row 0 SIZE_LIMIT_EXCEEDED", res.RowErrors)
	}
	md := res.RowErrors[0].Metadata
	if md["limit"] != "row_delete_writes" || md["objectType"] != "TABLE" || md["objectName"] != "public.big_t" || md["target"] != "public.big_s" || md["onDelete"] == "" {
		t.Fatalf("row_delete_writes metadata = %v", md)
	}
	if got, _ := res.ChangedCount.Get(); got != 1 {
		t.Fatalf("ChangedCount = %d, want 1 (row 2 written)", got)
	}

	// DELETE re-checks the 64 MiB row_delete_writes cap when the target grew after INSERT.
	nearLimit := types.StringValue(strings.Repeat("w", (1<<20)-1500))
	if _, err := runHookSQL(t, tx, "INSERT INTO big_t (id, pad) VALUES (3, $p1)", nearLimit); err != nil {
		t.Fatalf("INSERT near 64 MiB: %v", err)
	}
	grown := st.Clone()
	grown.Schema.Columns = append(grown.Schema.Columns, catalog.Column{
		ID:      2,
		Name:    "extra",
		Type:    types.Of(types.String),
		Default: &catalog.Expression{SQL: "'" + strings.Repeat("e", 1480) + "'"},
		Stage:   catalog.StagePublic,
	})
	cat.objs[20] = grown
	_, err = runHookSQL(t, tx, "DELETE FROM big_t WHERE id = 3")
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.SizeLimitExceeded {
		t.Fatalf("DELETE after target grew = %v, want SIZE_LIMIT_EXCEEDED", err)
	}
	md = metadataOf(t, de)
	if md["limit"] != "row_delete_writes" || md["objectType"] != "TABLE" || md["objectName"] != "public.big_t" || md["target"] != "public.big_s" || md["onDelete"] == "" {
		t.Fatalf("DELETE row_delete_writes metadata = %v", md)
	}
}

type recordingHookTxn struct {
	hookExecTxn
	usedQueues []catalog.ObjectID
	usedStream []catalog.ObjectID
	usedTypes  []catalog.ObjectID
	streamUses []txn.ColumnUse
	tableUses  []txn.ColumnUse
}

func (r *recordingHookTxn) UseQueue(id catalog.ObjectID, _, _ string, _ dberr.Ident) {
	r.usedQueues = append(r.usedQueues, id)
}
func (r *recordingHookTxn) UseStream(id catalog.ObjectID, _, _ string, _ dberr.Ident) {
	r.usedStream = append(r.usedStream, id)
}
func (r *recordingHookTxn) UseType(id catalog.ObjectID, _, _ string, _ dberr.Ident) {
	r.usedTypes = append(r.usedTypes, id)
}
func (r *recordingHookTxn) UseStreamColumns(_ catalog.StreamRef, _, _ string, _ dberr.Ident, use txn.ColumnUse) {
	r.streamUses = append(r.streamUses, use)
}
func (r *recordingHookTxn) UseColumns(_ *catalog.Table, _, _ string, _ dberr.Ident, use txn.ColumnUse) {
	r.tableUses = append(r.tableUses, use)
}

func (r *recordingHookTxn) resetUses() {
	r.usedQueues = nil
	r.usedStream = nil
	r.usedTypes = nil
	r.streamUses = nil
	r.tableUses = nil
}

func TestOnDeleteHookUsesAndSourceReads(t *testing.T) {
	cat := &hookExecCatalog{
		objs:  map[catalog.ObjectID]catalog.Descriptor{},
		names: map[catalog.ObjectID]string{},
	}
	nomDef := &catalog.NominalType{ID: 30, Base: types.Of(types.Int64)}
	cat.objs[30] = nomDef
	cat.names[30] = "public.my_num"
	nomType := types.NominalOf(types.NominalTarget{ID: 30, Schema: "public", Name: "my_num"}, types.Of(types.Int64))
	castDef := &catalog.NominalType{ID: 31, Base: types.Of(types.Int64)}
	cat.objs[31] = castDef
	cat.names[31] = "public.cast_num"
	tgtDef := &catalog.NominalType{ID: 32, Base: types.Of(types.Int64)}
	cat.objs[32] = tgtDef
	cat.names[32] = "public.tgt_num"
	tgtNullType, err := types.NullableOf(types.NominalOf(types.NominalTarget{ID: 32, Schema: "public", Name: "tgt_num"}, types.Of(types.Int64)))
	if err != nil {
		t.Fatal(err)
	}
	tgtDefCast := &catalog.NominalType{ID: 33, Base: types.Of(types.Int64)}
	cat.objs[33] = tgtDefCast
	cat.names[33] = "public.tgt_def_cast"
	nullStr, err := types.NullableOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	q := &catalog.Queue{
		ID: 20,
		Schema: catalog.EventSchema{
			ColumnSchema: catalog.ColumnSchema{
				MaxColumnID: 6,
				Columns: []catalog.Column{
					{ID: 1, Name: "id", Type: nomType, Stage: catalog.StagePublic},
					{ID: 2, Name: "tag", Type: nullStr, Stage: catalog.StagePublic},
					{ID: 3, Name: "g", Type: types.Of(types.Int64), Generated: &catalog.Expression{SQL: "1"}, Stage: catalog.StagePublic},
					{ID: 4, Name: "opt_t", Type: nullStr, Stage: catalog.StagePublic},
					{ID: 5, Name: "t_only", Type: tgtNullType, Default: &catalog.Expression{SQL: "NULL"}, Stage: catalog.StagePublic},
					{ID: 6, Name: "t_def_cast", Type: types.Of(types.Int64), Default: &catalog.Expression{SQL: "CASE WHEN CAST(1 AS tgt_def_cast) = CAST(1 AS tgt_def_cast) THEN 1 ELSE 0 END"}, Stage: catalog.StagePublic},
				},
			},
		},
	}
	cat.objs[20] = q
	cat.names[20] = "public.audit_q"

	tbl := catalog.NewTable(10)
	_, _ = tbl.AddColumn("id", nomType)
	_, _ = tbl.AddColumn("note", types.Of(types.String))
	_, _ = tbl.AddColumn("extra", types.Of(types.String))
	_ = tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1})
	_, _ = catalog.AddOnDeleteEmit(tbl, catalog.OnDeleteEmit{
		Name:                "h_pub",
		Target:              catalog.QueueTarget{ID: 20},
		TargetColumnIDs:     []catalog.ColumnID{1},
		Values:              []catalog.Expression{{SQL: "id"}},
		Where:               opt.Some(catalog.Expression{SQL: "note <> '' AND CAST(1 AS cast_num) = CAST(1 AS cast_num)"}),
		ReferencedColumnIDs: []catalog.ColumnID{1, 2},
		Stage:               catalog.StagePublic,
	})
	cat.objs[10] = tbl
	cat.names[10] = "public.items"

	tx := &recordingHookTxn{hookExecTxn: hookExecTxn{pageTestTxn: pageTestTxn{keys: map[string][]byte{}, cat: cat}, cat: cat}}
	readColsOf := func() []catalog.ColumnID {
		var cols []catalog.ColumnID
		for _, tu := range tx.tableUses {
			cols = append(cols, tu.Read...)
		}
		return cols
	}
	run := func(sql string) {
		t.Helper()
		tx.resetUses()
		parsed, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", sql, perr)
		}
		bc := bind.Catalog{Uses: cat, Reads: cat, Snapshot: cat, Scan: cat.scan}
		bound, err := bind.Bind(parsed, bc, bind.Request{Scope: bind.ScopeOf(tx.tenant)})
		if err != nil {
			t.Fatalf("bind %q: %v", sql, err)
		}
		if _, err := Execute(tx, newMemAcct(t, nil), plan.Build(bound.Statement), bind.Values(), &pageTestLeader{}); err != nil {
			t.Fatalf("exec %q: %v", sql, err)
		}
	}

	assertNoHookUses := func(label string) {
		t.Helper()
		if len(tx.usedQueues) != 0 || len(tx.streamUses) != 0 {
			t.Fatalf("%s recorded target uses: queues=%v streamUses=%+v", label, tx.usedQueues, tx.streamUses)
		}
		if cols := readColsOf(); slices.Contains(cols, 2) {
			t.Errorf("%s source Reads = %v, must not contain hook-only column 2 (note)", label, cols)
		}
		for _, tid := range []catalog.ObjectID{31, 32, 33} {
			if slices.Contains(tx.usedTypes, tid) {
				t.Errorf("%s usedTypes = %v, must not contain hook/target nominal type %d", label, tx.usedTypes, tid)
			}
		}
	}

	// INSERT, UPDATE, and 0-row DELETE record no target queue/stream uses,
	// no hook-only source columns, and no hook-only or target-only nominal types.
	run("INSERT INTO items (id, note, extra) VALUES (1, 'hi', 'x')")
	assertNoHookUses("INSERT")
	run("UPDATE items SET extra = 'y' WHERE id = 1")
	assertNoHookUses("UPDATE")
	run("DELETE FROM items WHERE id = 999")
	assertNoHookUses("0-row DELETE")

	// Non-empty DELETE records target queue, Written, Defaults (including nil-default omitted columns), Generated, nominal types, and source Reads (including hook-only column note).
	run("DELETE FROM items WHERE id = 1")
	if !slices.Equal(tx.usedQueues, []catalog.ObjectID{20}) {
		t.Fatalf("DELETE usedQueues = %v, want [20]", tx.usedQueues)
	}
	if len(tx.streamUses) != 1 {
		t.Fatalf("DELETE streamUses = %+v, want 1 entry", tx.streamUses)
	}
	su := tx.streamUses[0]
	if !slices.Equal(su.Written, []catalog.ColumnID{1}) {
		t.Errorf("DELETE target Written = %v, want [1]", su.Written)
	}
	if !slices.Equal(su.Defaults, []catalog.ColumnID{2, 4, 5, 6}) {
		t.Errorf("DELETE target Defaults = %v, want [2, 4, 5, 6]", su.Defaults)
	}
	if !slices.Equal(su.Generated, []catalog.ColumnID{3}) {
		t.Errorf("DELETE target Generated = %v, want [3]", su.Generated)
	}
	if !slices.Contains(tx.usedTypes, 30) {
		t.Errorf("DELETE usedTypes = %v, want target nominal type 30", tx.usedTypes)
	}
	if !slices.Contains(tx.usedTypes, 31) {
		t.Errorf("DELETE usedTypes = %v, want hook-expression nominal type 31", tx.usedTypes)
	}
	if !slices.Contains(tx.usedTypes, 32) {
		t.Errorf("DELETE usedTypes = %v, want target column nominal type 32", tx.usedTypes)
	}
	if !slices.Contains(tx.usedTypes, 33) {
		t.Errorf("DELETE usedTypes = %v, want target DEFAULT CAST nominal type 33", tx.usedTypes)
	}
	readCols := readColsOf()
	if !slices.Contains(readCols, 1) || !slices.Contains(readCols, 2) {
		t.Errorf("DELETE source Reads = %v, want both 1 (id) and 2 (note referenced by hook)", readCols)
	}

	// Tenant table + target: auto-filled target tenant column must be in Written and not in Defaults.
	tenantColType := typestest.Tenant(types.Of(types.String))
	tq := &catalog.Queue{
		ID: 21,
		Schema: catalog.EventSchema{
			MaxColumnID: 2,
			Columns: []catalog.Column{
				{ID: 1, Name: "ws", Type: tenantColType, Stage: catalog.StagePublic},
				{ID: 2, Name: "id", Type: types.Of(types.Int64), Stage: catalog.StagePublic},
			},
			TenantColumn: 1,
			TenantType:   typestest.TenantTypeID,
		},
	}
	cat.objs[21] = tq
	cat.names[21] = "public.tenant_q"
	ttbl := catalog.NewTable(11)
	_, _ = ttbl.AddColumn("ws", tenantColType)
	_, _ = ttbl.AddColumn("id", types.Of(types.Int64))
	ttbl.TenantColumn, ttbl.TenantType = 1, typestest.TenantTypeID
	_ = ttbl.SetPrimaryKey("_pkey", []catalog.ColumnID{2})
	_, _ = catalog.AddOnDeleteEmit(ttbl, catalog.OnDeleteEmit{
		Name:                "h_tenant",
		Target:              catalog.QueueTarget{ID: 21},
		TargetColumnIDs:     []catalog.ColumnID{2},
		Values:              []catalog.Expression{{SQL: "id"}},
		ReferencedColumnIDs: []catalog.ColumnID{2},
		Stage:               catalog.StagePublic,
	})
	cat.objs[11] = ttbl
	cat.names[11] = "public.tenant_items"

	tx.tenant = tenantKey(t, "t1")
	run("INSERT INTO tenant_items (id) VALUES (10)")
	run("DELETE FROM tenant_items WHERE id = 10")
	if !slices.Equal(tx.usedQueues, []catalog.ObjectID{21}) {
		t.Fatalf("tenant DELETE usedQueues = %v, want [21]", tx.usedQueues)
	}
	if len(tx.streamUses) != 1 {
		t.Fatalf("tenant DELETE streamUses = %+v, want 1 entry", tx.streamUses)
	}
	tsu := tx.streamUses[0]
	if !slices.Contains(tsu.Written, 1) {
		t.Errorf("tenant DELETE target Written = %v, want auto-filled tenant column 1", tsu.Written)
	}
	if slices.Contains(tsu.Defaults, 1) {
		t.Errorf("tenant DELETE target Defaults = %v, must not contain auto-filled tenant column 1", tsu.Defaults)
	}
}
