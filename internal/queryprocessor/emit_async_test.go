package queryprocessor

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// outboxPayloads returns the payloads of the events of EMIT ASYNC INTO that
// the state of e holds.
func outboxPayloads(t *testing.T, e *env) []outboxkey.OutboxPayload {
	t.Helper()
	var out []outboxkey.OutboxPayload
	if err := lastState(t, e).Scan(keys.OutboxPayload.Tag(), keys.OutboxPayload.End(), func(_, value []byte) error {
		p, err := outboxkey.DecodeOutboxPayload(value)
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
		err := p.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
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
		Auth: DataBatch(internalcap.MintLoopbackDataTx())}); err != nil {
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
	if err := codec.DecodeEventColumnsInto(cols, nil, got[0].Columns, values); err != nil {
		t.Fatal(err)
	}
	if values[0].AsInt64() != 3 || values[1].AsString() != "c" || values[len(values)-1].AsInt64() != 7 {
		t.Errorf("the event of the outbox has the values %v, want 3, 'c', and the DEFAULT 7 of the new column", values)
	}
	if got[0].CatalogVersion != ids.CatalogVersion(uint64(v.CatalogVersion())) {
		t.Errorf("the event of the outbox has the catalog version %d, want the version %d of its commit", got[0].CatalogVersion, v.CatalogVersion())
	}
	across("emitted before the drop", "EMIT ASYNC INTO ev (k) VALUES (4)", "DROP STREAM ev", reasons.ObjectNotFound)
	if got := outboxPayloads(t, e); len(got) != 1 {
		t.Fatalf("the outbox holds %d events after the drop, want the one event that committed before it", len(got))
	}
}

// RETURNING of EMIT ASYNC INTO fails with INVALID_REQUEST when it follows
// a LINK of the event: the LINK leads to the rows of the partition of the
// receiver, and the transaction of the sender reads its own partition. The
// statement fails also when the receiver is the tenant of the transaction,
// and reads no row of the table of the sender.
func TestEmitAsyncReturningFollowsNoLinkOfTheEvent(t *testing.T) {
	l := startLeader(t, newEnv(t, true))
	batch(t, l,
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE shops (shop tk_string, id INT64, name STRING, PRIMARY KEY (id)) TENANT KEY (shop)"),
		step("CREATE STREAM card_refresh (shop tk_string, sid INT64, LINK s (sid) TO shops) TENANT KEY (shop)"),
	)
	a, err := tkString(l, "shop-A")
	if err != nil {
		t.Fatal(err)
	}
	b, err := tkString(l, "shop-B")
	if err != nil {
		t.Fatal(err)
	}
	for tn, name := range map[tenant.Key]string{a: "Secret A", b: "Name B"} {
		if _, err := executeTx(l, t.Context(), tn, []Step{step("INSERT INTO shops (id, name) VALUES (1, '" + name + "')")}, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	for _, to := range []string{"shop-B", "shop-A"} {
		for _, item := range []string{"card_refresh.s.name", "card_refresh.s.(id, name)", "(SELECT card_refresh.s.name)"} {
			sql := "EMIT ASYNC INTO card_refresh (shop, sid) VALUES (CAST('" + to + "' AS tk_string), 1) RETURNING " + item
			res, err := executeTx(l, t.Context(), a, []Step{step(sql)}, nil, nil)
			if errorReason(err) != reasons.InvalidRequest {
				t.Errorf("%s in a transaction of shop-A = %v, %v, want INVALID_REQUEST", sql, res, err)
			}
		}
	}
	if _, err := executeTx(l, t.Context(), a, []Step{step("EMIT ASYNC INTO card_refresh (shop, sid) VALUES (CAST('shop-B' AS tk_string), 1) RETURNING sid")}, nil, nil); err != nil {
		t.Errorf("EMIT ASYNC INTO with RETURNING of a column of the event = %v, want a commit", err)
	}
}
