package syntax

import "testing"

func TestCountAxes(t *testing.T) {
	t.Parallel()
	if m, c := CountAxes(nil); m || c {
		t.Errorf("CountAxes(nil) = (%v, %v), want (false, false)", m, c)
	}
	for _, tc := range []struct {
		sql         string
		wantMatched bool
		wantChanged bool
	}{
		{"SELECT * FROM t", true, false},
		{"EXPLAIN SELECT * FROM t", true, false},
		{"INSERT INTO t (id) VALUES (1)", false, true},
		{"INSERT INTO t (id) VALUES (1) ON CONFLICT (id) DO NOTHING", false, true},
		{"INSERT INTO t (id, v) VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET v = excluded.v", true, true},
		{"INSERT INTO dead_letters(c) (v, _deliver_count) VALUES (1, 1)", false, true},
		{"UPDATE t SET v = 1", true, true},
		{"DELETE FROM t", true, true},
		{"EMIT INTO s (v) VALUES (1)", false, true},
		{"CANCEL ON s NAMED 'x'", true, true},
		{"REDRIVE FROM dead_letters(c)", true, true},
		{"DELETE FROM dead_letters(c)", true, true},
		{"TRIGGER SCHEDULE sch", false, true},
		{"TRUNCATE TABLE t", false, false},
		{"ACK ON c 'r'", false, false},
		{"FENCE TENANT", false, false},
		{"CREATE TABLE t (id INT64, PRIMARY KEY (id))", false, false},
		{"DROP OUTBOX TO GLOBAL", false, false},
	} {
		p, err := Parse(tc.sql)
		if err != nil {
			t.Fatalf("Parse(%q): %v", tc.sql, err)
		}
		gotM, gotC := CountAxes(p.Statement)
		if gotM != tc.wantMatched || gotC != tc.wantChanged {
			t.Errorf("CountAxes(%q) = (%v, %v), want (%v, %v)", tc.sql, gotM, gotC, tc.wantMatched, tc.wantChanged)
		}
	}
}
