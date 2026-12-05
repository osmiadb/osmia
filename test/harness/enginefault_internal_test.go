package harness

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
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
	path := filepath.Join(dir, "shard_0", engineDir, "1.data")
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
func queryHistory(sql string, values ...Value) []Event {
	var h []Event
	for i, v := range values {
		req := &Request{Method: MethodQuery, Life: i + 1, Steps: []Step{{SQL: sql}}}
		res := &Response{Results: []StepResult{{Rows: [][]Value{{v}}}}}
		h = append(h,
			Event{Index: len(h), Op: i, Type: typeInvoke, Request: req},
			Event{Index: len(h) + 1, Op: i, Type: string(OK), Response: res},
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
		vs, err := checkChangedEngine(c, Stop{}, queryHistory(sql, StringValue("a"), StringValue("b")), 2)
		if err != nil {
			t.Fatal(err)
		}
		if len(vs) != 0 {
			t.Errorf("the check of %q reported %v, want no violation", sql, vs)
		}
	}
	sql := "SELECT k FROM ex ORDER BY k"
	vs, err := checkChangedEngine(c, Stop{}, queryHistory(sql, StringValue("a"), StringValue("b")), 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) != 1 || vs[0].Invariant != "SE-6" {
		t.Errorf("the check of %q with other rows reported %v, want one violation of SE-6", sql, vs)
	}
}
