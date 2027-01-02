package watchscan

import (
	"errors"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func TestSurvivingSelectPrivilegesEventLogLifecycle(t *testing.T) {
	cat := newTestCat(t)
	ev := catalog.NewEvent(77)
	_, err := func() (catalog.ColumnID, error) {
		ev.MaxColumnID = 1
		ev.Columns = []catalog.Column{{ID: 1, Name: "sh", Type: types.Of(types.Int64), Stage: catalog.StagePublic}}
		return 1, nil
	}()
	if err != nil {
		t.Fatal(err)
	}
	cat.descs[ev.ID] = ev
	cat.names[catName{ns: catalog.PublicID, name: "ev"}] = catalog.NameTarget{Kind: catalog.KindEvent, ID: ev.ID}

	parse := func(sql string) *syntax.Query {
		t.Helper()
		p, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", sql, perr)
		}
		return p.Statement.(*syntax.Query)
	}
	gotTargets := func(sql string) []string {
		t.Helper()
		reqs, err := SurvivingSelectPrivileges(parse(sql), cat, tenant.Key{})
		if err != nil {
			t.Fatalf("SurvivingSelectPrivileges(%q): %v", sql, err)
		}
		out := make([]string, len(reqs))
		for i, r := range reqs {
			if r.Privilege != authz.PrivSelect {
				t.Fatalf("unexpected privilege %v", r.Privilege)
			}
			out[i] = targetSortKey(r.Target)
		}
		slices.Sort(out)
		return out
	}

	// Surviving EVENT requires SELECT on EVENT and shadows outer link named "sh".
	got := gotTargets("SELECT _seq, sh FROM ev")
	if !slices.Equal(got, []string{"9:public\x00ev"}) {
		t.Fatalf("SELECT from ev = %v, want [9:public\\x00ev]", got)
	}
	gotShadow := gotTargets("SELECT 1 FROM local AS l WHERE EXISTS (SELECT 1 FROM ev WHERE sh = 1)")
	if !slices.Equal(gotShadow, []string{"3:public\x00local", "9:public\x00ev"}) {
		t.Fatalf("ev.sh should shadow local.sh link, got %v", gotShadow)
	}
	// System columns (_event_id, _seq) on ev must shadow outer links of the same name.
	gotSys := gotTargets("SELECT _event_id, _seq, _emitted_at, _headers, _caused_by FROM ev")
	if !slices.Equal(gotSys, []string{"9:public\x00ev"}) {
		t.Fatalf("SELECT system cols from ev = %v, want [9:public\\x00ev]", gotSys)
	}
	gotSysShadow := gotTargets("SELECT 1 FROM local AS l WHERE EXISTS (SELECT 1 FROM ev WHERE _seq = 1 AND _event_id IS NOT NULL)")
	if !slices.Equal(gotSysShadow, []string{"3:public\x00local", "9:public\x00ev"}) {
		t.Fatalf("ev system columns should shadow local._seq and local._event_id links, got %v", gotSysShadow)
	}

	// After ALTER EVENT adds a column, SELECT privilege still survives.
	evAltered := ev.Clone()
	evAltered.MaxColumnID = 2
	evAltered.Columns = append(evAltered.Columns, catalog.Column{ID: 2, Name: "note", Type: types.Of(types.String), Stage: catalog.StagePublic})
	cat.descs[ev.ID] = evAltered
	gotAfterAlter := gotTargets("SELECT _seq, note FROM ev")
	if !slices.Equal(gotAfterAlter, []string{"9:public\x00ev"}) {
		t.Fatalf("after ALTER EVENT = %v, want [9:public\\x00ev]", gotAfterAlter)
	}

	// After DROP EVENT, the dropped event is skipped cleanly (no privilege required).
	delete(cat.names, catName{ns: catalog.PublicID, name: "ev"})
	delete(cat.descs, ev.ID)
	gotAfterDrop := gotTargets("SELECT _seq, note FROM ev")
	if len(gotAfterDrop) != 0 {
		t.Fatalf("after DROP EVENT = %v, want empty", gotAfterDrop)
	}

	// Invalid table-function forms on an EVENT must not treat the event as a valid target.
	evAgain := catalog.NewEvent(78)
	cat.descs[evAgain.ID] = evAgain
	cat.names[catName{ns: catalog.PublicID, name: "ev"}] = catalog.NameTarget{Kind: catalog.KindEvent, ID: evAgain.ID}
	for _, fn := range []string{"scheduled_events(ev)", "dead_letters(ev)", "unsettled_events(ev)"} {
		if got := gotTargets("SELECT * FROM " + fn); len(got) != 0 {
			t.Fatalf("%s returned privileges %v, want empty", fn, got)
		}
	}
}

func TestRecorderEventLogRangesStayLocalAndEnforceLimit(t *testing.T) {
	cat := newTestCat(t)
	rec := NewRecorder(cat, true)
	span, err := eventkey.EventBySeqSpan(77, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	if err := rec.RecordReadRange(nil, span.Start, span.End); err != nil {
		t.Fatal(err)
	}
	got := rec.Record()
	if got.ReadsShared || len(got.SharedReads) != 0 || len(got.LocalReads) != 1 {
		t.Fatalf("event range record = %+v, want 1 local range and 0 shared", got)
	}

	// Repeated insertions past MaxReadRecordBytes fail with TX_TOO_LARGE limit=watch_read_record.
	var limitErr error
	for seq := range 100000 {
		k, err := eventkey.EventBySeqKey(77, keyspace.NoTenant(), ids.StreamSeq(1+seq))
		if err != nil {
			t.Fatal(err)
		}
		if err := rec.RecordReadKey(nil, k); err != nil {
			limitErr = err
			break
		}
	}
	if limitErr == nil {
		t.Fatal("expected TX_TOO_LARGE on watch read record")
	}
	de, ok := errors.AsType[*dberr.Error](limitErr)
	if !ok || de.Reason() != reasons.TxTooLarge {
		t.Fatalf("got err %v, want TX_TOO_LARGE limit=watch_read_record", limitErr)
	}
	gotLimit, ok := de.Value(reasons.MetadataLimit)
	if !ok || gotLimit != "watch_read_record" {
		t.Fatalf("TX_TOO_LARGE limit = (%q, %v), want (watch_read_record, true)", gotLimit, ok)
	}
}
