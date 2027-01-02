package queryprocessor

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func TestAlterEventAddColumnOriginDefault(t *testing.T) {
	e := newEnv(t, true)
	p := e.start(t, &fixedClock{t0})
	if _, _, err := p.ExecuteCatalogTx(t.Context(), []Step{
		step("CREATE EVENT ev (a INT64, CHECK (ev.a > 0))"),
	}, nil, nil); err != nil {
		t.Fatalf("CREATE EVENT: %v", err)
	}
	if _, _, err := p.ExecuteCatalogTx(t.Context(), []Step{
		step("ALTER EVENT ev ADD COLUMN extra INT64 DEFAULT 42"),
	}, nil, nil); err != nil {
		t.Fatalf("ALTER EVENT ADD COLUMN: %v", err)
	}

	v := lastState(t, e)
	cat := catalog.Get(v.Get)
	target, found, err := cat.Name(catalog.PublicID, "ev")
	if err != nil || !found || target.Kind != catalog.KindEvent {
		t.Fatalf("lookup ev = (%+v, %v, %v), want KindEvent", target, found, err)
	}
	d, found, err := cat.Descriptor(target.ID)
	if err != nil || !found {
		t.Fatalf("descriptor %d = (%T, %v, %v)", target.ID, d, found, err)
	}
	ev, ok := d.(*catalog.Event)
	if !ok {
		t.Fatalf("descriptor type = %T, want *catalog.Event", d)
	}
	pos, ok := ev.ColumnIndexByName("extra")
	if !ok {
		t.Fatalf("column extra missing from %+v", ev.Columns)
	}
	col := ev.Columns[pos]
	if !col.HasOriginDefault || len(col.OriginDefault) == 0 {
		t.Fatalf("column extra OriginDefault missing: HasOriginDefault=%v bytes=%x", col.HasOriginDefault, col.OriginDefault)
	}
	vals := make([]types.Value, 1)
	if err := codec.DecodeEventColumnsInto(ev.Columns, []int{int(pos)}, nil, vals); err != nil {
		t.Fatalf("decode OriginDefault: %v", err)
	}
	if got := vals[0]; got.Kind() != types.Int64 || got.AsInt64() != 42 {
		t.Fatalf("decoded OriginDefault = %v, want 42", got)
	}

	// ADD CHECK on a newly added column checks its OriginDefault and fails with CHECK_VIOLATION.
	_, _, err = p.ExecuteCatalogTx(t.Context(), []Step{
		step("ALTER EVENT ev ADD COLUMN flag INT64 DEFAULT 1"),
		step("ALTER EVENT ev ADD CONSTRAINT chk_flag CHECK (flag > 10)"),
	}, nil, nil)
	if got := errorReason(err); got != reasons.CheckViolation {
		t.Fatalf("ADD CHECK on OriginDefault = %v, want CHECK_VIOLATION", err)
	}

	// RENAME COLUMN and RENAME TO keep EVENT check expressions valid after alteration.
	if _, _, err := p.ExecuteCatalogTx(t.Context(), []Step{
		step("ALTER EVENT ev RENAME COLUMN a TO b"),
		step("ALTER EVENT ev RENAME TO ev2"),
	}, nil, nil); err != nil {
		t.Fatalf("RENAME COLUMN/EVENT: %v", err)
	}
}

func TestEventErrorMessagesUseAnEvent(t *testing.T) {
	e := newEnv(t, true)
	p := e.start(t, &fixedClock{t0})
	if _, _, err := p.ExecuteCatalogTx(t.Context(), []Step{
		step("CREATE EVENT ev (a INT64)"),
	}, nil, nil); err != nil {
		t.Fatalf("CREATE EVENT: %v", err)
	}
	for _, sql := range []string{
		"CREATE EVENT bad_pk (a INT64, PRIMARY KEY (a))",
		"ALTER EVENT ev ADD INDEX (a)",
		"ALTER EVENT ev ADD CHECK (a > 0)",
		"ALTER EVENT ev ADD COLUMN u UUID DEFAULT uuidv7()",
		"ALTER EVENT ev SET on_full = 'REJECT'",
		"ALTER EVENT ev SET max_bytes_per_tenant = 2MiB",
	} {
		_, _, err := p.ExecuteCatalogTx(t.Context(), []Step{step(sql)}, nil, nil)
		if err == nil {
			t.Fatalf("%q succeeded, want error", sql)
		}
		if strings.Contains(err.Error(), "a event") {
			t.Errorf("%q error contains \"a event\": %v", sql, err)
		}
		if !strings.Contains(err.Error(), "an event") {
			t.Errorf("%q error missing \"an event\": %v", sql, err)
		}
	}
}
