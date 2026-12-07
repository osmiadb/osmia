package queryprocessor

import (
	"errors"
	"math"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// chunkSnapshot is a snapshot of the rows of an Append-Only table in a test.
// It gives its rows in batches of chunkRows rows, counts the rows that its
// scans gave, and fails a scan that runs while its reader holds no lock.
type chunkSnapshot struct {
	rows   int
	gave   int
	locked *bool
	t      *testing.T
}

// chunkRows is the number of the rows of a batch of a chunkSnapshot.
const chunkRows = 100

func (s *chunkSnapshot) ScanColumnar(_ txn.ColumnarRead, fn func(txn.ColumnarBatch) error) error {
	for at := 0; at < s.rows; at += chunkRows {
		if !*s.locked {
			s.t.Errorf("the scan gave the row %d while the reader held no lock", at)
		}
		var b txn.ColumnarBatch
		for i := at; i < min(at+chunkRows, s.rows); i++ {
			b.Tenants, b.Times, b.Seqs, b.Values = append(b.Tenants, ""), append(b.Times, int64(i)), append(b.Seqs, uint64(i+1)), append(b.Values, []byte{byte(i)})
		}
		s.gave += len(b.Times)
		if err := fn(b); err != nil {
			return err
		}
	}
	return nil
}

// chunkTable returns an Append-Only table with no tenant column.
func chunkTable(t *testing.T) *catalog.Table {
	t.Helper()
	def := catalog.NewTable(7)
	def.AppendOnly = true
	at, err := def.AddColumn("at", types.Of(types.Timestamp))
	if err != nil {
		t.Fatal(err)
	}
	def.TimeIndexColumn = at
	return def
}

var errViewClosed = errors.New("the view of the test closed")

// A query reads the rows of an Append-Only table in the batches of the
// snapshot: it reads one batch under the lock of its view, and passes its
// rows on after it left the view, so that a row that the query passes on
// can read the view again. A scan of more rows than a batch gives each row
// once, in order.
func TestAQueryReadsTheRowsOfAnAppendOnlyTableInChunks(t *testing.T) {
	locked := false
	snap := &chunkSnapshot{rows: 2*chunkRows + 5, locked: &locked, t: t}
	reads := 0
	read := func(f func(txn.ColumnarSnapshot) error) error {
		reads++
		locked = true
		defer func() { locked = false }()
		return f(snap)
	}
	var got []int64
	err := scanColumnarChunks(read, chunkTable(t), txn.ColumnarScan{TimeMin: math.MinInt64, TimeMax: math.MaxInt64}, txn.EachColumnarRow(func(r txn.ColumnarRow) error {
		if locked {
			t.Fatal("the query passed a row on under the lock of its view")
		}
		got = append(got, r.Time)
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != snap.rows {
		t.Fatalf("the query passed %d rows on, want %d", len(got), snap.rows)
	}
	for i, v := range got {
		if v != int64(i) {
			t.Fatalf("the row %d has the time %d, want %d", i, v, i)
		}
	}
	if reads != 4 {
		t.Errorf("the query read %d times, want 4: the 3 batches, and the end", reads)
	}
}

// A query whose view closed between two batches stops with the error of the
// closed view, and its scan gives no row after the batch before the close.
// An error of the receiver of the rows stops the scan too.
func TestAQueryStopsTheScanOfAnAppendOnlyTableWhenItsViewCloses(t *testing.T) {
	locked := false
	snap := &chunkSnapshot{rows: 3 * chunkRows, locked: &locked, t: t}
	open := true
	read := func(f func(txn.ColumnarSnapshot) error) error {
		if !open {
			return errViewClosed
		}
		locked = true
		defer func() { locked = false }()
		return f(snap)
	}
	n := 0
	err := scanColumnarChunks(read, chunkTable(t), txn.ColumnarScan{TimeMin: math.MinInt64, TimeMax: math.MaxInt64}, txn.EachColumnarRow(func(txn.ColumnarRow) error {
		n++
		open = false
		return nil
	}))
	if !errors.Is(err, errViewClosed) {
		t.Errorf("the scan after the close = %v, want the error of the closed view", err)
	}
	if n != chunkRows || snap.gave != chunkRows {
		t.Errorf("the query passed %d rows on, and its scan gave %d, want the %d of the first batch", n, snap.gave, chunkRows)
	}

	snap.gave, open = 0, true
	errStop := errors.New("the receiver stops")
	err = scanColumnarChunks(read, chunkTable(t), txn.ColumnarScan{TimeMin: math.MinInt64, TimeMax: math.MaxInt64}, txn.EachColumnarRow(func(txn.ColumnarRow) error { return errStop }))
	if !errors.Is(err, errStop) || snap.gave != chunkRows {
		t.Errorf("the scan whose receiver failed = %v after %d rows, want the error of the receiver after the first batch", err, snap.gave)
	}
}

// An INSERT and a structured AppendBatch that append rows to an Append-Only
// table add once the condition that the table still exists at the commit,
// as a write of the rows of a standard table does: on the state after a DROP
// TABLE of the table, the condition fails with OBJECT_NOT_FOUND, and an
// interactive transaction then gets that error and no TX_CONFLICT. An
// AppendBatch with no row writes nothing, and adds no condition.
func TestAnAppendRequiresThatItsTableStillExistsAtTheCommit(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	batch(t, l, step("CREATE APPEND ONLY TABLE f (at TIMESTAMP, n INT64, TIME INDEX (at))"))
	ts, _ := timeval.TimestampFromMicros(5)
	at := types.TimestampValue(ts)
	appends := map[string]func(tx *txn.Tx) error{
		"an INSERT of two rows": func(tx *txn.Tx) error {
			const sql = "INSERT INTO f (at, n) VALUES (?, 1), (?, 2)"
			parsed, err := parse(sql, 2, statements.RpcExecuteTx, tenant.ID{})
			if err != nil {
				return err
			}
			_, err = execute(tx, 0, parsed, step(sql, at, at), exec.PageRequest{}, l.lead, false)
			return err
		},
		"an AppendBatch of two rows": func(tx *txn.Tx) error {
			_, err := appendRows(tx, 0, Append{Table: "f", Columns: []string{"at", "n"}, Rows: [][]types.Value{{at, types.Int64Value(1)}, {at, types.Int64Value(2)}}}, l.lead)
			return err
		},
		"an AppendBatch with no row": func(tx *txn.Tx) error {
			_, err := appendRows(tx, 0, Append{Table: "f", Columns: []string{"at", "n"}}, l.lead)
			return err
		},
	}
	txs := map[string]*txn.Tx{}
	for name, run := range appends {
		s, err := l.snapshot(t.Context(), l.journal.CommittedLSN(), false)
		if err != nil {
			t.Fatal(err)
		}
		tx := l.newTx(s, newRequest(t.Context(), tenant.ID{}))
		t.Cleanup(func() {
			if err := tx.Close(); err != nil {
				t.Error(err)
			}
		})
		if err := run(tx); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		txs[name] = tx
	}
	batch(t, l, step("DROP TABLE f"))
	dropped := lastState(t, e)
	for name, tx := range txs {
		conds := tx.Preconditions()
		if name == "an AppendBatch with no row" {
			if len(conds) != 0 || !tx.WroteNothing() {
				t.Errorf("%s adds the conditions %v, and wrote nothing: %v; want no condition and no write", name, conds, tx.WroteNothing())
			}
			continue
		}
		if len(conds) != 1 {
			t.Errorf("%s adds %d conditions of the commit, want 1", name, len(conds))
			continue
		}
		err := conds[0].Check(dropped)
		if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.ObjectNotFound {
			t.Errorf("the condition of %s on the state after DROP TABLE = %v, want OBJECT_NOT_FOUND", name, err)
		}
	}
}

// The message of TX_CONFLICT names a read by the TIME INDEX of an
// Append-Only table as such, with no name of a key, as it names the reads by
// the other keys.
func TestTheConflictOfAReadByTheTimeIndexNamesTheTimeIndex(t *testing.T) {
	read := func(keyType, keyName string) txn.Conflicted {
		return txn.Conflicted{Named: true, Name: txn.ReadName{Schema: "public", Object: "f", KeyType: keyType, KeyName: keyName, RangeColumns: []string{"at"}, Path: "f"}}
	}
	for _, c := range []struct {
		read txn.Conflicted
		want string
	}{
		{read(access.KeyTypeTimeIndex, ""), "the read of the table public.f by its TIME INDEX"},
		{read(access.KeyTypePrimaryKey, ""), "the read of the table public.f by its primary key"},
		{read(access.KeyTypeIndex, "at"), "the read of the table public.f by the index at"},
		{read(access.KeyTypeRef, "at"), "the read of the table public.f by the key of the REF column at"},
	} {
		if got := conflictRead(c.read); got != c.want {
			t.Errorf("the read by %s is named %q, want %q", c.read.Name.KeyType, got, c.want)
		}
	}
}
