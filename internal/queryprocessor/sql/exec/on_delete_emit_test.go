package exec

import (
	"errors"
	"fmt"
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
}
