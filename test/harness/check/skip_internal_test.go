package check

import (
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/test/harness/check/ddlcheck"
	"github.com/osmiadb/osmia/test/harness/check/idempotency"
	"github.com/osmiadb/osmia/test/harness/check/streamcheck"
	"github.com/osmiadb/osmia/test/harness/check/txmodel"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// TestAlterEmitsLeaveOutTheRowsThatSkipFails checks the events that the
// checks want of an EMIT with ON ROW ERROR SKIP to an object of the changes:
// the event of each row that the definition before the commit allows, and
// none of a row that fails on it, here a CAST of the marker of the names of
// the events. Without ON ROW ERROR SKIP, the failing row fails the whole
// EMIT.
func TestAlterEmitsLeaveOutTheRowsThatSkipFails(t *testing.T) {
	d := eventsDefOf(t, evTestID, "CREATE STREAM alt_ev_t (k INT64, w STRING, v Nullable(STRING) DEFAULT 'x')")
	params := []history.Value{history.Int64Value(7), history.StringValue("m1"), history.StringValue(workload.MarkerEventName + "-k"), history.StringValue("m1")}
	for _, tc := range []struct {
		sql      string
		payloads int
		fails    bool
	}{
		{"EMIT INTO alt_ev_t (k, w) VALUES ($p1, $p2), (CAST(lower($p3) AS INT64), $p4) ON ROW ERROR SKIP", 1, false},
		{"EMIT INTO alt_ev_t (k, w) VALUES ($p1, $p2), (CAST(lower($p3) AS INT64), $p4)", 1, true},
	} {
		c := &TxChecker{model: txmodel.NewModel(sqlmodel.DefaultTenantLayout()), idem: idempotency.NewTracker(1), ddl: ddlcheck.NewChecker(), streams: streamcheck.NewChecker()}
		c.idem.RecordMarkerCommit(nil, 3, 0)
		c.ddl.History().Seed("alt_ev_t", 1, d)
		c.ops = []history.Op{{Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: tc.sql, Params: params}}}}}}
		p, perr := syntax.Parse(tc.sql)
		if perr != nil {
			t.Fatal(perr)
		}
		s := p.Statement.(*syntax.Emit)
		w, err := streamcheck.EmitOf(s, params)
		if err != nil {
			t.Fatal(err)
		}
		got, err := c.ddl.AlterEmits(c.ddlEnv(), 0, 0, w, s, params)
		if err != nil {
			t.Fatalf("%s: %v", tc.sql, err)
		}
		if len(got) != tc.payloads {
			t.Fatalf("%s: alterEmits gives %d events, want %d", tc.sql, len(got), tc.payloads)
		}
		failed := strings.HasPrefix(got[0].Payload, "<an EMIT that fails")
		if failed != tc.fails || !tc.fails && (!got[0].Vis.Skips || got[0].Vis.Row != 0 || !strings.Contains(got[0].Payload, "m1")) {
			t.Errorf("%s: alterEmits gives the event %+v, want one that fails: %t", tc.sql, got[0], tc.fails)
		}
	}
}
