package harness

import (
	"bytes"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// The harness changes a bit of a data file of the storage engine before a
// life, and changes it back after the life. A life that writes can merge the
// file into other files, and remove it, also a life that runs no load: the
// leader removes the expired records of the idempotency keys by itself. The
// removed file has no bit to change back. A WAL segment that is gone after
// the life is a failure of the run.
func TestTheChangeOfABitOfADataFileThatTheEngineRemovedHasNothingToUndo(t *testing.T) {
	dir := t.TempDir()
	original := bytes.Repeat([]byte{0x5a}, 64)
	path := filepath.Join(dir, "shard_0", check.EngineDir, "1.data")
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, original, 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := flipEngine(dir, Flip{Seed: 7})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.change.undo(); err != nil {
		t.Fatalf("change back the bit of a data file: %v", err)
	}
	if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, original) {
		t.Fatalf("the data file after the change back is %x (%v), want %x", got, err, original)
	}

	if c, err = flipEngine(dir, Flip{Seed: 7}); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := c.change.undo(); err != nil {
		t.Errorf("change back the bit of a data file that the engine removed: %v, want nothing to do", err)
	}

	segment := bitChange{path: filepath.Join(dir, "1.wal"), off: 0, bit: 1}
	if err := segment.undo(); err == nil {
		t.Error("the change back of the bit of a WAL segment that is gone returned no error")
	}
}

// queryHistory returns a history of one Query in each life, from 1, with
// sql and the value of its one row in that life.
func queryHistory(sql string, values ...history.Value) []history.Event {
	var h []history.Event
	for i, v := range values {
		req := history.Request{Life: i + 1, Body: history.QueryRequest{Step: history.Step{SQL: sql}}}
		res := history.Response{Results: []history.StepResult{{Rows: [][]history.Value{{v}}}}}
		h = append(h,
			history.Event{Index: len(h), Op: i, Kind: history.InvokeRequestEvent{Request: req}},
			history.Event{Index: len(h) + 1, Op: i, Kind: history.EndRequestEvent{Outcome: history.OK, Response: opt.Some(res)}},
		)
	}
	return h
}

// After a change of a bit of a data file, a life that did not stop reads
// the rows that the life before it read. A Query that calls NOW(),
// uuidv7(), or uuidv4() gets other values in each life, and the check of
// SE-6 does not report it. A Query of a table that gets other rows is a
// violation.
func TestTheCheckOfAChangedFileComparesOnlyTheRowsThatDoNotChangeByThemselves(t *testing.T) {
	c := engineChange{name: "1.data"}
	for _, sql := range []string{
		"SELECT uuidv7() AS u, NOW() AS t",
		"SELECT now() AS t",
		"SELECT k FROM ex WHERE k < 3 AND uuidv4() IS NOT NULL",
	} {
		vs, err := checkChangedEngine(c, check.Stop{}, queryHistory(sql, history.StringValue("a"), history.StringValue("b")), 2)
		if err != nil {
			t.Fatal(err)
		}
		if len(vs) != 0 {
			t.Errorf("the check of %q reported %v, want no violation", sql, vs)
		}
	}
	sql := "SELECT k FROM ex ORDER BY k"
	vs, err := checkChangedEngine(c, check.Stop{}, queryHistory(sql, history.StringValue("a"), history.StringValue("b")), 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) != 1 || vs[0].Invariant != "SE-6" {
		t.Errorf("the check of %q with other rows reported %v, want one violation of SE-6", sql, vs)
	}
}

// rowsHistory returns a history of one Query in each life, from 1, with sql
// and the rows of its result in that life.
func rowsHistory(sql string, lives ...[][]history.Value) []history.Event {
	var h []history.Event
	for i, rows := range lives {
		req := history.Request{Life: i + 1, Body: history.QueryRequest{Step: history.Step{SQL: sql}}}
		res := history.Response{Results: []history.StepResult{{Rows: rows}}}
		h = append(h,
			history.Event{Index: len(h), Op: i, Kind: history.InvokeRequestEvent{Request: req}},
			history.Event{Index: len(h) + 1, Op: i, Kind: history.EndRequestEvent{Outcome: history.OK, Response: opt.Some(res)}},
		)
	}
	return h
}

// A Query without ORDER BY returns its rows in any order: a table that the
// storage engine reads from another kind of file in the next life returns
// its rows in another order. After a change of a bit of a data file, the
// check of SE-6 compares the rows of such a Query as a multiset, and the
// rows of a Query with ORDER BY in their order. It does not change the
// responses of the history.
func TestTheCheckOfAChangedFileComparesTheRowsOfAQueryWithoutOrderByInAnyOrder(t *testing.T) {
	c := engineChange{name: "1.cpart"}
	row := func(g string, id int64) []history.Value {
		return []history.Value{history.StringValue(g), history.Int64Value(id)}
	}
	rows := [][]history.Value{row("tenant-2", 213), row("42", 13), row("tenant-2", 331)}
	reordered := [][]history.Value{row("42", 13), row("tenant-2", 331), row("tenant-2", 213)}
	changed := [][]history.Value{row("42", 13), row("tenant-2", 331), row("tenant-2", 214)}
	unordered := "CROSS TENANT SELECT * FROM tn_marker"
	ordered := "SELECT * FROM t ORDER BY id"
	for _, tc := range []struct {
		name         string
		sql          string
		life1, life2 [][]history.Value
		want         int
	}{
		{"the same rows in another order without ORDER BY", unordered, rows, reordered, 0},
		{"another row without ORDER BY", unordered, rows, changed, 1},
		{"a missing row without ORDER BY", unordered, rows, reordered[:2], 1},
		{"an extra row without ORDER BY", unordered, rows, append(slices.Clone(reordered), row("42", 14)), 1},
		{"a row twice without ORDER BY", unordered, rows, [][]history.Value{rows[0], rows[0], rows[1]}, 1},
		{"the same rows in another order with ORDER BY", ordered, rows, reordered, 1},
		{"the same rows in the same order with ORDER BY", ordered, rows, slices.Clone(rows), 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := rowsHistory(tc.sql, tc.life1, tc.life2)
			kept := slices.Clone(tc.life2)
			vs, err := checkChangedEngine(c, check.Stop{}, h, 2)
			if err != nil {
				t.Fatal(err)
			}
			if len(vs) != tc.want || (len(vs) == 1 && vs[0].Invariant != "SE-6") {
				t.Errorf("the check reported %v, want %d violations of SE-6", vs, tc.want)
			}
			if got := h[3].Kind.(history.EndRequestEvent).Response; !got.IsSome() || !reflect.DeepEqual(valOrZero(got).Results[0].Rows, kept) {
				t.Errorf("the rows of the response of life 2 are %v after the check, want %v", got, kept)
			}
		})
	}
}

// The check of SE-6 compares a Query with the Query of the life before that
// has its tenant ID and its SQL: the reads of a Stream of each tenant have
// one SQL, and other rows. A read of a Stream with max_age gets other events
// in each life, because the Stream deletes its old events, and the check
// does not report it.
func TestTheCheckOfAChangedFileComparesTheQueriesOfOneTenant(t *testing.T) {
	c := engineChange{name: "1.data"}
	sql := "SELECT * FROM ev_keep"
	var h []history.Event
	for life := 1; life <= 2; life++ {
		for _, tn := range []string{"", tenantA} {
			op := len(h) / 2
			req := history.Request{Life: life, Tenant: optString(tn), Body: history.QueryRequest{Step: history.Step{SQL: sql}}}
			res := history.Response{Results: []history.StepResult{{Rows: [][]history.Value{{history.StringValue("rows of " + tn)}}}}}
			h = append(h,
				history.Event{Index: len(h), Op: op, Kind: history.InvokeRequestEvent{Request: req}},
				history.Event{Index: len(h) + 1, Op: op, Kind: history.EndRequestEvent{Outcome: history.OK, Response: opt.Some(res)}},
			)
		}
	}
	vs, err := checkChangedEngine(c, check.Stop{}, h, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) != 0 {
		t.Errorf("the check of the reads of each tenant reported %v, want no violation", vs)
	}
	spec, _ := workload.StreamSpecOf("ev_drop")
	if spec.MaxAge == 0 {
		t.Fatal("the Stream ev_drop of the load has no max_age")
	}
	vs, err = checkChangedEngine(c, check.Stop{}, queryHistory("SELECT * FROM ev_drop", history.StringValue("a"), history.StringValue("b")), 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) != 0 {
		t.Errorf("the check of a read of a Stream with max_age reported %v, want no violation", vs)
	}
	vs, err = checkChangedEngine(c, check.Stop{}, queryHistory("CROSS TENANT SELECT * FROM "+workload.EventLogAge, history.StringValue("a"), history.StringValue("b")), 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) != 0 {
		t.Errorf("the check of a read of an EVENT with max_age reported %v, want no violation", vs)
	}
}

// A Query of the same rows at another snapshot has another Stamp. The
// encoding of a response does not depend on the Stamp, and depends on the
// rows, with and without ORDER BY. It does not change the response.
func TestEncodeQueryResultIgnoresTheStamp(t *testing.T) {
	response := func(stamp string, k int64) *history.Response {
		return &history.Response{
			Results: []history.StepResult{{Rows: [][]history.Value{{history.Int64Value(k)}}}},
			Stamp:   opt.Some(stamp),
		}
	}
	encode := func(sql string, resp *history.Response) string {
		s, err := encodeQueryResult(sql, resp)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	for _, sql := range []string{"SELECT * FROM t", "SELECT * FROM t ORDER BY k"} {
		before, after := response("before", 1), response("after", 1)
		want := encode(sql, before)
		if got := encode(sql, after); got != want {
			t.Errorf("the encodings of %q with other Stamps are %s and %s, want one encoding", sql, want, got)
		}
		if got := encode(sql, response("after", 2)); got == want {
			t.Errorf("the encoding of %q with other rows is %s, as with the rows before", sql, got)
		}
		if before.Stamp != opt.Some("before") || after.Stamp != opt.Some("after") {
			t.Errorf("the encoding of %q changed the Stamps to %v and %v", sql, before.Stamp, after.Stamp)
		}
	}
}

// After a change of a bit of a data file, the reads of a life can miss the
// bit, and the stop that SIGTERM begins after them can read it. The server
// answered every read of the life before that stop, so the life read what
// the life before it read, and a Query that gets other rows is a violation,
// as in a life that did not stop. The line of the stop names the changed
// file.
func TestTheCheckOfAChangedFileComparesTheReadsBeforeAStopThatSIGTERMBegan(t *testing.T) {
	c := engineChange{name: "1.data"}
	stop := func(file string) check.Stop {
		text := `{"level":"error","event":"data_corrupted","error":"read the block at the offset 5652 of the data file ` + file + `"}`
		return check.Stop{Want: "data_corrupted", Terminated: true, Stopped: true, ExitCode: 1, Lines: []check.LogLine{{Level: "error", Event: "data_corrupted", Text: text}}}
	}
	sql := "SELECT k FROM ex ORDER BY k"
	for _, tc := range []struct {
		name string
		stop check.Stop
		h    []history.Event
		want int
	}{
		{"the same rows", stop(c.name), queryHistory(sql, history.StringValue("a"), history.StringValue("a")), 0},
		{"other rows", stop(c.name), queryHistory(sql, history.StringValue("a"), history.StringValue("b")), 1},
		{"a stop at another file", stop("2.data"), queryHistory(sql, history.StringValue("a"), history.StringValue("a")), 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vs, err := checkChangedEngine(c, tc.stop, tc.h, 2)
			if err != nil {
				t.Fatal(err)
			}
			if len(vs) != tc.want || (len(vs) == 1 && vs[0].Invariant != "SE-6") {
				t.Errorf("the check reported %v, want %d violations of SE-6", vs, tc.want)
			}
		})
	}
}

// The change of a bit of the value of the row of flipTable lands in the
// bytes of the value, and keeps each byte an ASCII character. The harness
// fails when the data files hold the value in more than one place, because
// a read can then return the value that the change missed.
func TestTheChangeOfABitOfTheValueLandsInTheValue(t *testing.T) {
	dir := t.TempDir()
	kv := filepath.Join(dir, "shard_0", check.EngineDir)
	if err := os.MkdirAll(kv, 0o700); err != nil {
		t.Fatal(err)
	}
	prefix := bytes.Repeat([]byte{0x5a}, 40)
	original := append(append(slices.Clone(prefix), workload.FlipValue...), prefix...)
	path := filepath.Join(kv, "2.data")
	if err := os.WriteFile(filepath.Join(kv, "1.data"), prefix, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, original, 0o600); err != nil {
		t.Fatal(err)
	}
	for seed := range uint64(32) {
		c, err := flipEngineValue(dir, Flip{Seed: seed})
		if err != nil {
			t.Fatal(err)
		}
		if c.change.path != path || c.change.off < int64(len(prefix)) || c.change.off >= int64(len(prefix)+len(workload.FlipValue)) {
			t.Fatalf("the change of the seed %d is at the offset %d of %s, want an offset in the value in %s", seed, c.change.off, c.change.path, path)
		}
		if b := original[c.change.off] ^ c.change.bit; b >= 0x80 {
			t.Fatalf("the change of the seed %d makes the byte %#x, want an ASCII character", seed, b)
		}
		if err := c.change.undo(); err != nil {
			t.Fatal(err)
		}
	}

	if err := os.WriteFile(filepath.Join(kv, "1.data"), []byte(workload.FlipValue), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := flipEngineValue(dir, Flip{}); err == nil {
		t.Error("the change of a bit of a value that two data files hold returned no error")
	}
}
