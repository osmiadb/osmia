package queryprocessor

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// outboxPayloads returns the payloads of the events of EMIT ASYNC INTO that
// the state of e holds.
func outboxPayloads(t *testing.T, e *env) []keyspace.OutboxPayload {
	t.Helper()
	var out []keyspace.OutboxPayload
	if err := lastState(t, e).Scan(keys.OutboxPayload.Tag(), keys.OutboxPayload.End(), func(_, value []byte) error {
		p, err := keyspace.DecodeOutboxPayload(value)
		out = append(out, p)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

// A transaction with an EMIT ASYNC INTO across an ALTER of its target after
// its snapshot commits as one with an EMIT does: a column that it wrote and
// the change dropped fails it with OBJECT_NOT_FOUND, and a DEFAULT that it
// used and the change changed with TX_CONFLICT. A batch across an ADD
// COLUMN commits its event with the DEFAULT of the new column and the
// catalog version of the commit. Across DROP STREAM, it fails with
// OBJECT_NOT_FOUND. The outbox holds the event of each transaction that
// committed, and of no other.
func TestEmitAsyncAcrossAChangeOfItsTarget(t *testing.T) {
	e := newEnv(t, true)
	p := e.start(t, &fixedClock{t0})
	batch(t, p, step("CREATE STREAM ev (k INT64, v STRING DEFAULT 'x', d Nullable(INT64))"))
	across := func(what, sql, change string, want reasons.Error) {
		t.Helper()
		err := p.Transaction(t.Context(), Begin{}, func(it *Interactive) (End, error) {
			if _, err := it.Execute(step(sql)); err != nil {
				return Rollback, err
			}
			batch(t, p, step(change))
			return Commit, nil
		})
		if got := errorReason(err); got != want {
			t.Errorf("a transaction that %s = %v, want %s", what, err, want.Reason())
		}
	}
	across("wrote a dropped column", "EMIT ASYNC INTO ev (k, d) VALUES (1, 5)", "ALTER STREAM ev DROP COLUMN d", reasons.ObjectNotFound)
	across("left out the column whose DEFAULT changed", "EMIT ASYNC INTO ev (k) VALUES (2)", "ALTER STREAM ev ALTER COLUMN v SET DEFAULT 'y'", reasons.TxConflict)
	if got := outboxPayloads(t, e); len(got) != 0 {
		t.Fatalf("the outbox holds %d events after the transactions that failed", len(got))
	}
	runs := 0
	if _, _, err := p.ExecuteBatch(t.Context(), Batch{
		Steps: []Step{step("EMIT ASYNC INTO ev (k, v) VALUES (3, 'c')")},
		Fit: func([]exec.Result) error {
			runs++
			if runs == 1 {
				batch(t, p, step("ALTER STREAM ev ADD COLUMN n INT64 DEFAULT 7"))
			}
			return nil
		},
	}); err != nil {
		t.Fatalf("a batch across an ADD COLUMN = %v after %d runs, want a commit", err, runs)
	}
	got := outboxPayloads(t, e)
	if len(got) != 1 {
		t.Fatalf("the outbox holds %d events, want the event of the transaction that committed", len(got))
	}
	v := lastState(t, e)
	cat := catalog.Get(v.Get)
	target, _, err := cat.Name(catalog.PublicID, "ev")
	if err != nil {
		t.Fatal(err)
	}
	d, _, err := cat.Descriptor(target.ID)
	if err != nil {
		t.Fatal(err)
	}
	cols := d.(*catalog.Stream).Schema.Columns
	values := make([]types.Value, len(cols))
	if err := access.DecodeEventColumnsInto(cols, nil, got[0].Columns, values); err != nil {
		t.Fatal(err)
	}
	if values[0].AsInt64() != 3 || values[1].AsString() != "c" || values[len(values)-1].AsInt64() != 7 {
		t.Errorf("the event of the outbox has the values %v, want 3, 'c', and the DEFAULT 7 of the new column", values)
	}
	if got[0].CatalogVersion != uint64(v.CatalogVersion()) {
		t.Errorf("the event of the outbox has the catalog version %d, want the version %d of its commit", got[0].CatalogVersion, v.CatalogVersion())
	}
	across("emitted before the drop", "EMIT ASYNC INTO ev (k) VALUES (4)", "DROP STREAM ev", reasons.ObjectNotFound)
	if got := outboxPayloads(t, e); len(got) != 1 {
		t.Fatalf("the outbox holds %d events after the drop, want the one event that committed before it", len(got))
	}
}
