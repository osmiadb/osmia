package queryprocessor

import (
	"errors"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// A read of scheduled_events() reads the keys of one index of the scheduled
// events of its tenant, in the range that seq narrows. A commit after the
// snapshot of a transaction conflicts with the transaction only when it
// adds, cancels, or makes visible a scheduled event in that range: an
// event that is visible at its commit is no scheduled event. The conflict
// names the read as its row of EXPLAIN does: the Stream, the key VISIBLE_AT,
// the columns that narrow the range, and the path. The drop of the Stream
// conflicts with the transaction, and names the Stream.
func TestAReadOfTheScheduledEventsConflictsOnlyWithTheScheduledEventsOfItsRange(t *testing.T) {
	e := newEnv(t, true)
	c := &fixedClock{t0}
	l := e.start(t, c)
	batch(t, l, step("CREATE STREAM s (type Nullable(STRING), payload Nullable(BYTES))"), step("CREATE STREAM other (type Nullable(STRING), payload Nullable(BYTES))"), step("CREATE TABLE w (id INT64, PRIMARY KEY (id))"))
	// next is the sequence number of the next event of s.
	next := uint64(1)
	emit := func(stream, visibility string) func() {
		return func() {
			t.Helper()
			batch(t, l, step("EMIT INTO "+stream+" (type, payload) VALUES ('e', X'00') "+visibility))
			if stream == "s" {
				next++
			}
		}
	}
	later := "VISIBLE AFTER INTERVAL '1 hour'"
	emit("s", later)()
	emit("s", later)()
	cancelOne := func() {
		t.Helper()
		v := receiptIn(t, l, "EMIT INTO s (type, payload) VALUES ('c', X'') "+later+" RETURNING _receipt")
		next++
		batch(t, l, step("CANCEL ON s RECEIPT $p1", v))
	}
	id := 0
	for _, tc := range []struct {
		name string
		// before, when it is not nil, commits before the snapshot of the
		// transaction.
		before func()
		read   func() Step
		// between is what commits after the snapshot of the transaction.
		between func()
		// want is the metadata of the conflict in an interactive
		// transaction, or nil for a commit.
		want map[string]string
	}{
		{"below the new event", nil, func() Step {
			return step("SELECT * FROM scheduled_events(s) WHERE _seq < $p1", types.Uint64Value(next))
		}, emit("s", later), nil},
		{"at the new event", nil, func() Step {
			return step("SELECT * FROM scheduled_events(s) WHERE _seq >= $p1", types.Uint64Value(next))
		}, emit("s", later), map[string]string{"objectType": "STREAM", "objectName": "public.s", "keyType": "VISIBLE_AT", "rangeColumns": "_seq", "path": "scheduled_events"}},
		{"the whole index", nil, func() Step { return step("SELECT * FROM scheduled_events(s)") }, emit("s", later), map[string]string{"objectType": "STREAM", "objectName": "public.s", "keyType": "VISIBLE_AT", "rangeColumns": "", "path": "scheduled_events"}},
		{"an event that is visible at its commit", nil, func() Step { return step("SELECT * FROM scheduled_events(s)") }, emit("s", ""), nil},
		{"an event of another stream", nil, func() Step { return step("SELECT * FROM scheduled_events(s)") }, emit("other", later), nil},
		{"a cancel before the read", nil, func() Step {
			return step("SELECT * FROM scheduled_events(s) WHERE _seq < $p1", types.Uint64Value(next))
		}, cancelOne, nil},
		{"a cancel in the read", nil, func() Step { return step("SELECT * FROM scheduled_events(s)") }, cancelOne, map[string]string{"objectType": "STREAM", "objectName": "public.s", "keyType": "VISIBLE_AT", "rangeColumns": "", "path": "scheduled_events"}},
		{"the move to the visible events", emit("s", "VISIBLE AFTER INTERVAL '1 minute'"), func() Step { return step("SELECT * FROM scheduled_events(s)") }, func() {
			c.now = c.now.Add(2 * time.Minute)
			emit("s", "")()
		}, map[string]string{"objectType": "STREAM", "objectName": "public.s", "keyType": "VISIBLE_AT", "rangeColumns": "", "path": "scheduled_events"}},
		{"a dropped stream", nil, func() Step { return step("SELECT * FROM scheduled_events(s) WHERE _seq < 0") }, func() { batch(t, l, step("DROP STREAM s")) }, map[string]string{"objectType": "STREAM", "objectName": "public.s"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.before != nil {
				tc.before()
			}
			tx := begin(t, l)
			id++
			runInTenant(t, l, tx, tenant.Key{}, tc.read(), step("INSERT INTO w (id) VALUES ($p1)", types.Int64Value(int64(id))))
			tc.between()
			err := l.commit(t.Context(), tx, l.adj.Commit)
			if tc.want == nil {
				if err != nil {
					t.Fatalf("the commit = %v, want no conflict", err)
				}
				return
			}
			conflict, ok := errors.AsType[conflictError](err)
			if !ok {
				t.Fatalf("the commit = %v, want a conflict", err)
			}
			if got := metadataOf(t, dberr.New(reasons.TxConflict, "", conflictFields(conflict.read, nil)...)); !maps.Equal(got, tc.want) {
				t.Errorf("the metadata of the conflict = %v, want %v", got, tc.want)
			}
			inBatch := maps.Clone(tc.want)
			inBatch["stepIndex"] = "0"
			if got := metadataOf(t, dberr.New(reasons.TxConflict, "", conflictFields(conflict.read, &batchRun{steps: make([]Step, 2)})...)); !maps.Equal(got, inBatch) {
				t.Errorf("the metadata of the conflict in a batch = %v, want %v", got, inBatch)
			}
		})
	}
}

// pageOf runs the paginated Query sql with no tenant ID, the page size size,
// and the page token tok.
func pageOf(t *testing.T, l *Processor, sql string, size uint32, tok string) (*queryRows, exec.PageTokens, error) {
	t.Helper()
	out := &queryRows{}
	toks, err := l.QueryPage(t.Context(), tenant.Key{}, sql, nil, size, tok, out)
	return out, toks, err
}

// A page of the scheduled events in the order of visible_at ends after 64
// MiB of payloads and headers: with events of 1 MiB, a page reads 64
// events, and gives a page token after the last of them. A page in another
// order holds page_size + 1 events in the working memory of the statement,
// and a page back toward the start holds the rows that it returns: each
// counts up to the limit of 64 MiB, and fails with SIZE_LIMIT_EXCEEDED
// past it. The events with no tenant are 66 events of 1 MiB here, which
// become visible at one time, so they are in the order of seq.
func TestAPageOfTheScheduledEventsIsBoundedByItsScanAndItsMemory(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step("CREATE STREAM s (type Nullable(STRING), payload Nullable(BYTES))"))
	payload := types.BytesValue(strings.Repeat("p", 1<<20-64))
	const events = 66
	for range events {
		batch(t, l, step("EMIT INTO s (type, payload) VALUES ('e', $p1) VISIBLE AT $p2", payload, types.TimestampValue(timestampOf(t, t0.Add(time.Hour)))))
	}
	seqs := func(rows *queryRows) []uint64 {
		var out []uint64
		for _, r := range rows.Rows {
			out = append(out, r[0].AsUint64())
		}
		return out
	}
	statementMemory := func(t *testing.T, what string, err error) {
		t.Helper()
		e, ok := errors.AsType[*dberr.Error](err)
		if !ok || e.Reason() != reasons.SizeLimitExceeded || !maps.Equal(metadataOf(t, e), map[string]string{"limit": "statement_memory"}) {
			t.Errorf("%s = %v, want SIZE_LIMIT_EXCEEDED of statement_memory", what, err)
		}
	}

	t.Run("the scan", func(t *testing.T) {
		const sql = "SELECT _seq, payload FROM scheduled_events(s) ORDER BY _visible_at"
		first, toks, err := pageOf(t, l, sql, 100, "")
		if err != nil || len(first.Rows) != 64 || seqs(first)[63] != 64 || toks.Next == "" {
			t.Fatalf("the first page has the events %v, %+v, %v, want 1 to 64 and a next_page_token", seqs(first), toks, err)
		}
		second, toks, err := pageOf(t, l, sql, 100, toks.Next)
		if err != nil || len(second.Rows) != 2 || seqs(second)[0] != 65 || toks.Next != "" || toks.Prev == "" {
			t.Fatalf("the second page has the events %v, %+v, %v, want 65 and 66, and a prev_page_token alone", seqs(second), toks, err)
		}
		back, backToks, err := pageOf(t, l, sql, 63, toks.Prev)
		if err != nil || len(back.Rows) != 63 || seqs(back)[0] != 2 || seqs(back)[62] != 64 || backToks.Prev == "" {
			t.Errorf("the page of 63 events back from the second = %v, %+v, %v, want the events 2 to 64 and a prev_page_token", seqs(back), backToks, err)
		}
		_, _, err = pageOf(t, l, sql, 64, toks.Prev)
		statementMemory(t, "the page of 64 events of 1 MiB back from the second", err)
	})

	t.Run("another order", func(t *testing.T) {
		const sql = "SELECT _seq FROM scheduled_events(s) ORDER BY _seq"
		page, toks, err := pageOf(t, l, sql, 62, "")
		if err != nil || len(page.Rows) != 62 || toks.Next == "" {
			t.Errorf("the page of 62 events = %d rows, %+v, %v, want 62 rows and a next_page_token", len(page.Rows), toks, err)
		}
		_, _, err = pageOf(t, l, sql, 63, "")
		statementMemory(t, "the page of 63 events in another order", err)
	})
}

// timestampOf returns the TIMESTAMP of at.
func timestampOf(t *testing.T, at time.Time) timeval.Timestamp {
	t.Helper()
	ts, ok := timeval.TimestampFromMicros(at.UnixMicro())
	if !ok {
		t.Fatalf("the time %v is out of the range of TIMESTAMP", at)
	}
	return ts
}
