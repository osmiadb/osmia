package access_test

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/cursor"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/accesstest"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/colscan"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// colSource is the source of the reads of the scans of the tests.
type colSource string

func (s colSource) ReadName() catalog.ReadName {
	return catalog.ReadName{Schema: "public", Object: "events", KeyType: catalog.KeyTypeIndex, KeyName: string(s)}
}

// The positions of the columns of the table of the tests.
const (
	colTenant = iota
	colID
	colStatus
	colScore
	colNote
	colDoc
	colRatio
)

// eventsTable returns the table of the tests, with a tenant column:
//
//	tn STRING (1), id INT64 (2), status Nullable(STRING) (3) INDEX,
//	score Nullable(INT64) (4) INDEX, note Nullable(STRING) (5),
//	doc Nullable(JSON) (6), ratio Nullable(FLOAT64) (7), PRIMARY KEY (id)
func eventsTable() codec.Table {
	str, i64 := types.Of(types.String), types.Of(types.Int64)
	def := &catalog.Table{
		ID: 31,
		ColumnSchema: catalog.ColumnSchema{
			TenantColumn: 1,
			TenantType:   typestest.TenantTypeID,
			Columns: []catalog.Column{
				{ID: 1, Name: "tn", Type: str},
				{ID: 2, Name: "id", Type: i64},
				{ID: 3, Name: "status", Type: typestest.Nullable(str)},
				{ID: 4, Name: "score", Type: typestest.Nullable(i64)},
				{ID: 5, Name: "note", Type: typestest.Nullable(str)},
				{ID: 6, Name: "doc", Type: typestest.Nullable(types.Of(types.JSON))},
				{ID: 7, Name: "ratio", Type: typestest.Nullable(types.Of(types.Float64))},
			},
			MaxColumnID: 7,
		},
		PrimaryKey: catalog.PrimaryKey{Name: "events_pkey", Columns: []catalog.ColumnID{2}},
		Indexes: []catalog.Index{
			{ID: 1, Column: 3, KeyVersion: catalog.KeyVersion1},
			{ID: 2, Column: 4, KeyVersion: catalog.KeyVersion1},
		},
		MaxIndexID: 2,
		KeyVersion: 1,
	}
	return codec.Prepare(catalog.TableRef{Def: def, Name: "public.events"})
}

// world is a state of the KV Store with the projection of its table, and
// the counters of the row IDs of its tenants.
type world struct {
	t        *testing.T
	tbl      codec.Table
	values   map[string][]byte
	proj     *accesstest.Projection
	counters map[string]uint64
	tenants  []tenant.Key
	r        *rand.Rand
	nextID   int64
}

func newWorld(t *testing.T, seed uint64) *world {
	w := &world{t: t, tbl: eventsTable(), values: map[string][]byte{}, proj: accesstest.New(), counters: map[string]uint64{}, r: rand.New(rand.NewPCG(seed, 7))}
	for _, name := range []string{"a", "b", "c"} {
		k, err := tenant.Parse(typestest.TenantTypeID, name, "the tenant ID")
		if err != nil {
			t.Fatal(err)
		}
		w.tenants = append(w.tenants, k)
	}
	return w
}

// kt returns the tenant part of the keys of the tenant tn.
func (w *world) kt(tn tenant.Key) keyspace.Tenant {
	id, _ := tn.Get()
	return keyspace.ForTenant(typestest.TenantTypeID, id)
}

// row returns a new row of the tenant tn with the ID id and random values.
func (w *world) row(tn tenant.Key, id int64) []types.Value {
	name, _ := tn.Get()
	vals := []types.Value{types.StringValue(name), types.Int64Value(id), types.Null(), types.Null(), types.Null(), types.Null(), types.Null()}
	if w.r.IntN(6) > 0 {
		vals[colStatus] = types.StringValue([]string{"open", "done", "held"}[w.r.IntN(3)])
	}
	if w.r.IntN(8) > 0 {
		vals[colScore] = types.Int64Value(int64(w.r.IntN(1000)))
	}
	if w.r.IntN(4) > 0 {
		n := []int{3, 200, 256, 257, 900}[w.r.IntN(5)]
		vals[colNote] = types.StringValue(strings.Repeat(string(rune('a'+w.r.IntN(26))), n))
	}
	if w.r.IntN(3) > 0 {
		vals[colDoc] = typestest.JSON(fmt.Sprintf(`{"k":%d}`, w.r.IntN(50)))
	}
	if w.r.IntN(5) > 0 {
		vals[colRatio] = types.Float64Value(float64(w.r.IntN(10000)) / 7)
	}
	return vals
}

// snapshot returns a snapshot of the state, with its projection when col is
// true, whose reads of single keys points counts by their kinds.
func (w *world) snapshot(col bool, points map[keys.Kind]int) *colSnap {
	s := &colSnap{values: maps.Clone(w.values), points: points}
	if col {
		s.proj = w.proj
	}
	return s
}

// tx returns a transaction over a snapshot of the state, as snapshot does.
func (w *world) tx(col bool, points map[keys.Kind]int) *txn.Tx {
	lead := &colLeader{counters: maps.Clone(w.counters)}
	return txn.New(w.snapshot(col, points), lead, account.NewRequest(context.Background(), tenant.Key{}, account.User))
}

func beginColStmt(t *testing.T, tx *txn.Tx, step int) *account.Statement {
	t.Helper()
	stmt, err := tx.BeginStatement(step)
	if err != nil {
		t.Fatal(err)
	}
	return stmt
}

// commit writes the changes that write makes in a transaction to the
// state, as the commit of the transaction does.
func (w *world) commit(write func(tx *txn.Tx, acct *account.Statement)) {
	w.t.Helper()
	lead := &colLeader{counters: w.counters}
	tx := txn.New(w.snapshot(false, nil), lead, account.NewRequest(context.Background(), tenant.Key{}, account.User))
	defer func() { _ = tx.Close() }()
	write(tx, beginColStmt(w.t, tx, 0))
	req, failure, err := tx.Request()
	if err != nil || failure != nil {
		w.t.Fatalf("the request of the commit: %v, %v", failure, err)
	}
	for _, m := range req.Mutations {
		switch m := m.(type) {
		case logentry.TablePut:
			w.values[string(m.Key)] = bytes.Clone(m.Value)
		case logentry.TableDelete:
			delete(w.values, string(m.Key))
		case logentry.TableDeleteRange:
			for k := range w.values {
				if k >= string(m.Lower) && k < string(m.Upper) {
					delete(w.values, k)
				}
			}
		default:
			w.t.Fatalf("the commit has the mutation %T", m)
		}
	}
	for _, e := range req.BitmapEdits {
		merged, err := bitmap.ApplyChunk(w.values[string(e.Key)], e.Set, e.Clear)
		if err != nil {
			w.t.Fatal(err)
		}
		if len(merged) == 0 {
			delete(w.values, string(e.Key))
		} else {
			w.values[string(e.Key)] = merged
		}
	}
	for k, n := range w.counters {
		v, err := proto.Marshal(&internalv1.RowIdCounter{HighestRowId: n})
		if err != nil {
			w.t.Fatal(err)
		}
		w.values[k] = v
	}
}

// insert adds n rows to each tenant.
func (w *world) insert(n int) {
	w.commit(func(tx *txn.Tx, acct *account.Statement) {
		for _, tn := range w.tenants {
			for range n {
				w.nextID++
				w.apply(tx, acct, rowwrite.Change{New: w.encode(w.row(tn, w.nextID))})
			}
		}
	})
}

func (w *world) encode(values []types.Value) opt.Val[rowwrite.CheckedRow] {
	w.t.Helper()
	row, err := rowwrite.NewCheckedRow(w.tbl, values, nil, func([]types.Value) error { return nil })
	if err != nil {
		w.t.Fatalf("NewCheckedRow(%v): %v", values, err)
	}
	return opt.Some(row)
}

func (w *world) apply(tx *txn.Tx, acct *account.Statement, c rowwrite.Change) {
	w.t.Helper()
	if err := rowwrite.Apply(tx, acct, &w.tbl, "VALUES", c); err != nil {
		w.t.Fatal(err)
	}
}

// change makes n random changes of the rows of the state through tx: a
// change of the values of a row, a delete, a delete and an insert of its
// key, or an insert.
func (w *world) change(tx *txn.Tx, acct *account.Statement, n int) {
	w.t.Helper()
	var rows []codec.KVRow
	err := access.ScanKV(source.TransactionalScan(tx, tx), acct, w.tbl, access.Range{Key: catalog.PKKey()}, codec.Every(), colSource("rows"), func(row codec.KVRow, _ int) (bool, error) {
		rows = append(rows, row)
		return true, nil
	})
	if err != nil {
		w.t.Fatal(err)
	}
	for range n {
		old := rows[w.r.IntN(len(rows))]
		tn, err := tenant.Parse(typestest.TenantTypeID, old.Values()[colTenant].AsString(), "the tenant ID")
		if err != nil {
			w.t.Fatal(err)
		}
		next := w.row(tn, old.Values()[colID].AsInt64())
		switch w.r.IntN(4) {
		case 0:
			w.apply(tx, acct, rowwrite.Change{Old: opt.Some(old), New: w.encode(next)})
		case 1:
			w.apply(tx, acct, rowwrite.Change{Old: opt.Some(old)})
		case 2:
			w.apply(tx, acct, rowwrite.Change{Old: opt.Some(old)})
			w.apply(tx, acct, rowwrite.Change{New: w.encode(next)})
		default:
			w.nextID++
			w.apply(tx, acct, rowwrite.Change{New: w.encode(w.row(tn, w.nextID))})
		}
		// The changes of a scan read the rows of the state before them.
		rows = slices.DeleteFunc(rows, func(r codec.KVRow) bool { return types.Equal(r.Values()[colID], old.Values()[colID]) })
	}
}

// seal seals the rows of the tenant tn up to its highest Row ID, and the
// rows of its tenant b up to half of it.
func (w *world) seal(tn tenant.Key, half bool, rgRows int) {
	w.t.Helper()
	k, err := tablekey.RowIdCounterKey(w.tbl.Def.ID, w.kt(tn))
	if err != nil {
		w.t.Fatal(err)
	}
	upTo := w.counters[string(k)]
	if half {
		upTo /= 2
	}
	if err := w.proj.Seal(w.tbl, w.kt(tn), upTo, rgRows, w.snapshot(false, nil)); err != nil {
		w.t.Fatal(err)
	}
}

// markChanged marks the sealed rows that the commits changed.
func (w *world) markChanged() {
	w.t.Helper()
	for _, tn := range w.tenants {
		if err := w.proj.MarkChanged(w.tbl, w.kt(tn), w.snapshot(false, nil)); err != nil {
			w.t.Fatal(err)
		}
	}
}

// colSnap is a snapshot of the state of a world. sorted holds the keys of
// values in order, which the first scan sorts.
type colSnap struct {
	values map[string][]byte
	proj   *accesstest.Projection
	points map[keys.Kind]int
	sorted []string
}

// keys returns the keys of the snapshot in order.
func (s *colSnap) keys() []string {
	if s.sorted == nil {
		s.sorted = slices.Sorted(maps.Keys(s.values))
	}
	return s.sorted
}

var _ txn.Snapshot = (*colSnap)(nil)

func (s *colSnap) Columnar() (txn.ColumnarReader, bool) {
	if s.proj == nil {
		return nil, false
	}
	return txn.StateReader(s.proj), true
}

func (s *colSnap) Get(key []byte) ([]byte, bool, error) {
	if s.points != nil {
		k, _ := keys.KindOf(key)
		s.points[k]++
	}
	v, ok := s.values[string(key)]
	return bytes.Clone(v), ok, nil
}

func (s *colSnap) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	ks := s.keys()
	i, _ := slices.BinarySearch(ks, string(lower))
	for _, k := range ks[i:] {
		if upper != nil && k >= string(upper) {
			break
		}
		if err := fn([]byte(k), bytes.Clone(s.values[k])); err != nil {
			return err
		}
	}
	return nil
}

func (s *colSnap) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	ks := slices.Clone(s.keys())
	slices.Reverse(ks)
	for _, k := range ks {
		if k < string(lower) || upper != nil && k >= string(upper) {
			continue
		}
		if err := fn([]byte(k), bytes.Clone(s.values[k])); err != nil {
			return err
		}
	}
	return nil
}

func (s *colSnap) LSN() logentry.LSN                   { return 1 }
func (s *colSnap) Taken() time.Time                    { return time.Unix(0, 0) }
func (s *colSnap) Catalog() *catalog.Version           { return catalog.NewVersions().Take(0) }
func (s *colSnap) Check() error                        { return nil }
func (s *colSnap) Cursor() (cursor.RangeCursor, error) { return colCursor{s}, nil }
func (s *colSnap) Close() error                        { return nil }
func (s *colSnap) StreamEvent(logentry.StreamID, uint64) ([]byte, error) {
	return nil, errors.New("the snapshot of the test holds no event")
}

type colCursor struct{ s *colSnap }

func (c colCursor) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	return c.s.Scan(lower, upper, fn)
}
func (c colCursor) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return c.s.ScanReverse(lower, upper, fn)
}
func (c colCursor) Close() error { return nil }

type colLeader struct{ counters map[string]uint64 }

func (l *colLeader) NewObjectID() (uint64, error) { return 1, nil }
func (l *colLeader) TakeNumber(_ context.Context, m commitrequest.Mark, limit, _ uint64, _ logentry.LSN) (uint64, error) {
	if l.counters[string(m.Key)] >= limit {
		return 0, nil
	}
	l.counters[string(m.Key)]++
	return l.counters[string(m.Key)], nil
}

func (l *colLeader) TakeNumbersIfMatch(_ context.Context, takes []commitrequest.CounterTake, _ logentry.LSN) (commitrequest.CounterTakeOutcome, error) {
	outcome := commitrequest.SimulateCounterTakes(takes, l.counters, commitrequest.UseTakeLimit)
	if matched, ok := outcome.(commitrequest.CounterTakesMatched); ok {
		for k, n := range matched.Values {
			l.counters[k] = max(l.counters[k], n)
		}
	}
	return outcome, nil
}

// scanned is a row that a scan gave, as text, and its size.
type scanned struct {
	row  string
	size int
}

func rowText(values []types.Value) string { return fmt.Sprint(values) }

// colsText returns the values of the columns cols of a row as text, or the
// whole row for nil cols: a scan of the KV Store gives the other columns
// too, and a scan of the files NULL in them.
func colsText(values []types.Value, cols []int) string {
	if cols == nil {
		return rowText(values)
	}
	out := make([]types.Value, len(cols))
	for i, pos := range cols {
		out[i] = values[pos]
	}
	return fmt.Sprint(out)
}

func sortedRows(rows []scanned) []scanned {
	return slices.SortedFunc(slices.Values(rows), func(a, b scanned) int {
		return cmp.Or(strings.Compare(a.row, b.row), cmp.Compare(a.size, b.size))
	})
}

// sortedReads returns the reads of tx as text, in order.
func sortedReads(tx *txn.Tx) []string {
	var out []string
	for _, r := range tx.Reads() {
		out = append(out, fmt.Sprintf("%x-%x", r.Lower, r.Upper))
	}
	slices.Sort(out)
	return out
}

func reads(tx *txn.Tx) []string {
	var out []string
	for _, r := range tx.Reads() {
		out = append(out, fmt.Sprintf("%x-%x", r.Lower, r.Upper))
	}
	return out
}

// pending makes the same uncommitted changes in each transaction of txs.
func (w *world) pending(seed uint64, txs ...*txn.Tx) {
	for _, tx := range txs {
		r := w.r
		w.r = rand.New(rand.NewPCG(seed, 11))
		next := w.nextID
		w.change(tx, beginColStmt(w.t, tx, 0), 40)
		w.r, w.nextID = r, next
	}
}

// build returns a world with sealed and marked rows: the rows of the tenant
// a sealed, those of b sealed up to half of them, and none of c, and then
// changes of each.
func build(t *testing.T, seed uint64) *world {
	w := newWorld(t, seed)
	w.insert(700)
	w.seal(w.tenants[0], false, 300)
	w.seal(w.tenants[1], true, 250)
	w.commit(func(tx *txn.Tx, acct *account.Statement) { w.change(tx, acct, 300) })
	w.insert(50)
	w.markChanged()
	return w
}

// A columnar scan of every row of each tenant, and of one tenant, gives the
// rows of a scan of the KV Store with their sizes, in another order, and
// records the same reads, after a seal, writes that mark sealed rows, rows
// of the hot tail, and the uncommitted writes of the transaction.
func TestAColumnarScanGivesTheRowsOfAScanOfTheKVStore(t *testing.T) {
	for seed := range uint64(3) {
		w := build(t, seed)
		for _, ten := range append([]tenant.Key{{}}, w.tenants...) {
			kvTx, colTx := w.tx(false, nil), w.tx(true, nil)
			w.pending(seed, kvTx, colTx)
			tbl := w.tbl
			tbl.Tenant = ten
			rng := access.Range{Key: catalog.PKKey()}
			var want, got []scanned
			if err := access.Scan(source.TransactionalScan(kvTx, kvTx), beginColStmt(t, kvTx, 1), tbl, rng, nil, codec.Every(), colSource("rows"), func(row codec.Row, size int) (bool, error) {
				want = append(want, scanned{rowText(row.Values), size})
				return true, nil
			}); err != nil {
				t.Fatal(err)
			}
			opts := &colscan.Options{Columnar: source.TransactionalColumnar(colTx)}
			stmt := beginColStmt(t, colTx, 1)
			req, err := rng.SpanRequest(tbl, stmt)
			if err != nil {
				t.Fatal(err)
			}
			if err := colscan.ScanColumnar(source.TransactionalScan(colTx, colTx), stmt, tbl, req, codec.Every(), colSource("rows"), opts, func(row codec.Row, size int) (bool, error) {
				got = append(got, scanned{rowText(row.Values), size})
				return true, nil
			}); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(sortedRows(got), sortedRows(want)) {
				t.Errorf("seed %d, tenant %v: the columnar scan gives %d rows, and the scan of the KV Store %d other rows", seed, ten, len(got), len(want))
			}
			if !slices.Equal(reads(colTx), reads(kvTx)) {
				t.Errorf("seed %d, tenant %v: the columnar scan reads %v, and the scan of the KV Store %v", seed, ten, reads(colTx), reads(kvTx))
			}
			_ = kvTx.Close()
			_ = colTx.Close()
		}
	}
}

// A scan of the candidates of a bitmap reads the sealed rows from the files,
// in the order of their Row IDs, with the same rows and the same reads as a
// scan of the KV Store, and the reads of the row_id_map and of the rows
// stay records: with no write after the seal, it reads no key of the
// row_id_map and no row. An unordered scan reads many candidates of the KV
// Store in the order of their keys, with no read of the row_id_map.
func TestABitmapScanReadsTheSealedRowsFromTheFiles(t *testing.T) {
	where := access.RangePred{IndexID: 2, Source: colSource("score"), Lower: []scanplan.Bound[types.Value]{{Value: types.Int64Value(100), Inclusive: true}}, Upper: []scanplan.Bound[types.Value]{{Value: types.Int64Value(700)}}}
	var cols []int
	scan := func(tx *txn.Tx, tbl codec.Table, col bool, unordered bool) []scanned {
		t.Helper()
		opts := access.BitmapScanOptions{Where: where, RowSource: colSource("rows"), Unordered: unordered, Columns: cols}
		if col {
			opts.Columnar = &colscan.Options{Columnar: source.TransactionalColumnar(tx), Columns: cols}
		}
		var out []scanned
		if err := access.ScanBitmap(source.TransactionalScan(tx, tx), beginColStmt(t, tx, 1), tbl, codec.Every(), opts, func(row codec.Row, size int) (bool, error) {
			if cols != nil {
				// A row of the files has the size of the whole row, which
				// a caller of some columns does not count.
				size = 0
			}
			out = append(out, scanned{colsText(row.Values, cols), size})
			return true, nil
		}); err != nil {
			t.Fatal(err)
		}
		return out
	}
	// With the columns of the files alone, the scan reads the sealed rows
	// from the files, with marks, a hot tail, and uncommitted writes.
	for _, cols = range [][]int{nil, {colTenant, colID, colStatus, colScore, colRatio}} {
		batches := 0
		for seed := range uint64(3) {
			w := build(t, seed)
			for _, ten := range w.tenants {
				tbl := w.tbl
				tbl.Tenant = ten
				kvTx, colTx, wideTx := w.tx(false, nil), w.tx(true, nil), w.tx(true, nil)
				w.pending(seed, kvTx, colTx, wideTx)
				want := scan(kvTx, tbl, false, false)
				before := w.proj.Batches
				if got := scan(colTx, tbl, true, false); !slices.Equal(got, want) {
					t.Errorf("columns %v, seed %d, tenant %v: the bitmap scan of the files gives %d rows, and of the KV Store %d other rows", cols, seed, ten, len(got), len(want))
				}
				batches += w.proj.Batches - before
				if !slices.Equal(reads(colTx), reads(kvTx)) {
					t.Errorf("columns %v, seed %d, tenant %v: the bitmap scan of the files reads %d ranges, and of the KV Store %d other ranges", cols, seed, ten, len(colTx.Reads()), len(kvTx.Reads()))
				}
				if got := scan(wideTx, tbl, true, true); !slices.Equal(sortedRows(got), sortedRows(want)) {
					t.Errorf("columns %v, seed %d, tenant %v: the unordered bitmap scan gives %d rows, and the scan of the KV Store %d other rows", cols, seed, ten, len(got), len(want))
				}
				if !slices.Equal(sortedReads(wideTx), sortedReads(kvTx)) {
					t.Errorf("columns %v, seed %d, tenant %v: the unordered bitmap scan reads other ranges than the scan of the KV Store", cols, seed, ten)
				}
			}
		}
		if cols != nil && batches == 0 {
			t.Errorf("the bitmap scans of the columns %v read no batch of the files", cols)
		}
	}

	// With no write after the seal, the rows of the columns of the files
	// come from the files alone.
	cols = []int{colTenant, colID, colStatus, colScore, colRatio}
	w := newWorld(t, 9)
	w.insert(700)
	for _, tn := range w.tenants {
		w.seal(tn, false, 300)
	}
	tbl := w.tbl
	tbl.Tenant = w.tenants[0]
	points := map[keys.Kind]int{}
	tx := w.tx(true, points)
	got := scan(tx, tbl, true, false)
	if len(got) == 0 || points[keys.RowIdMap] != 0 || points[keys.TableRow] != 0 {
		t.Errorf("a bitmap scan of %d sealed rows reads %d keys of the row_id_map and %d rows", len(got), points[keys.RowIdMap], points[keys.TableRow])
	}

	// A table with no projection: many candidates come in one pass over
	// the rows, with no read of the row_id_map.
	cols = nil
	w = newWorld(t, 10)
	w.insert(700)
	points = map[keys.Kind]int{}
	tx = w.tx(true, points)
	kvTx := w.tx(false, nil)
	want := scan(kvTx, tbl, false, false)
	got = scan(tx, tbl, true, true)
	if len(want) < 64 || !slices.Equal(sortedRows(got), sortedRows(want)) || points[keys.RowIdMap] != 0 {
		t.Errorf("an unordered bitmap scan of %d candidates gives %d rows, and reads %d keys of the row_id_map", len(want), len(got), points[keys.RowIdMap])
	}
	if !slices.Equal(sortedReads(tx), sortedReads(kvTx)) {
		t.Errorf("an unordered bitmap scan of a table with no projection reads other ranges than the scan of the KV Store")
	}
}

// A columnar scan reads no row of the KV Store for a column that the files
// hold, gives NULL in a late column whose value the files do not hold, and
// Materialize then reads the row. A row of the KV Store whose late column
// is NULL keeps NULL, and one whose late columns hold values needs no read.
// Zones skip the Row Groups whose values are out of the bounds.
func TestAColumnarScanReadsTheRowsForTheirLateColumns(t *testing.T) {
	w := newWorld(t, 4)
	w.insert(1000)
	for _, tn := range w.tenants {
		w.seal(tn, false, 200)
	}
	// Rows after the seal come from the KV Store: one whose late columns
	// are NULL, and one whose late columns hold values.
	tn := w.tenants[0]
	name, _ := tn.Get()
	nullID, fullID := w.nextID+1, w.nextID+2
	w.nextID += 2
	w.commit(func(tx *txn.Tx, acct *account.Statement) {
		w.apply(tx, acct, rowwrite.Change{New: w.encode([]types.Value{types.StringValue(name), types.Int64Value(nullID), types.Null(), types.Int64Value(1), types.Null(), types.Null(), types.Null()})})
		w.apply(tx, acct, rowwrite.Change{New: w.encode([]types.Value{types.StringValue(name), types.Int64Value(fullID), types.Null(), types.Int64Value(1), types.StringValue(strings.Repeat("n", 900)), typestest.JSON(`{"k":1}`), types.Null()})})
	})
	rng := access.Range{Key: catalog.PKKey()}

	points := map[keys.Kind]int{}
	tx := w.tx(true, points)
	n := 0
	opts := &colscan.Options{Columnar: source.TransactionalColumnar(tx), Columns: []int{colTenant, colID, colScore, colRatio}}
	stmt := beginColStmt(t, tx, 0)
	req, err := rng.SpanRequest(w.tbl, stmt)
	if err != nil {
		t.Fatal(err)
	}
	if err := colscan.ScanColumnar(source.TransactionalScan(tx, tx), stmt, w.tbl, req, codec.Every(), colSource("rows"), opts, func(codec.Row, int) (bool, error) {
		n++
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	// The two rows after the seal come from the KV Store.
	if n != 3002 || points[keys.TableRow] != 2 {
		t.Errorf("a columnar scan of the columns of the files gives %d rows, and reads %d rows of the KV Store", n, points[keys.TableRow])
	}

	kvTx := w.tx(false, nil)
	want := map[string]bool{}
	if err := access.Scan(source.TransactionalScan(kvTx, kvTx), beginColStmt(t, kvTx, 0), w.tbl, rng, nil, codec.Every(), colSource("rows"), func(row codec.Row, _ int) (bool, error) {
		want[rowText(row.Values)] = true
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	points = map[keys.Kind]int{}
	tx = w.tx(true, points)
	late, fetched, kept := 0, 0, 0
	readOf := map[int64]int{}
	opts = &colscan.Options{Columnar: source.TransactionalColumnar(tx), Late: []int{colNote, colDoc}}
	stmt = beginColStmt(t, tx, 0)
	req, err = rng.SpanRequest(w.tbl, stmt)
	if err != nil {
		t.Fatal(err)
	}
	err = colscan.ScanColumnar(source.TransactionalScan(tx, tx), stmt, w.tbl, req, codec.Every(), colSource("rows"), opts, func(row codec.Row, _ int) (bool, error) {
		before := points[keys.TableRow]
		id := row.Values[colID].AsInt64()
		if row.Values[colNote].IsNull() || row.Values[colDoc].IsNull() {
			late++
		}
		if id != nullID && id != fullID && (row.Values[colScore].IsNull() || row.Values[colScore].AsInt64() >= 10) {
			return true, nil
		}
		kept++
		if err := colscan.Materialize(source.TransactionalScan(tx, tx), stmt, w.tbl, row.Values, []int{colNote, colDoc}); err != nil {
			return false, err
		}
		fetched += points[keys.TableRow] - before
		readOf[id] = points[keys.TableRow] - before
		if !want[rowText(row.Values)] {
			t.Errorf("Materialize gives %v, which no row of the KV Store is", row.Values)
		}
		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if late == 0 || fetched == 0 || kept == 0 {
		t.Errorf("a scan with late columns gives %d rows with NULL in a late column, keeps %d, and Materialize reads %d rows", late, kept, fetched)
	}
	// Materialize reads the row of the KV Store whose late columns are NULL
	// again, and not the row whose late columns hold values.
	if readOf[nullID] != 1 || readOf[fullID] != 0 {
		t.Errorf("the scan and Materialize read the row of the KV Store with NULL late columns %d times, and the row with late values %d times", readOf[nullID], readOf[fullID])
	}

	w.proj.RowGroups = 0
	tx = w.tx(true, nil)
	opts = &colscan.Options{Columnar: source.TransactionalColumnar(tx), Columns: []int{colTenant, colID, colScore}, Zones: []colscan.ZoneBound{{Pos: colScore, Lo: zone(t, 2000), LoIncl: true}}}
	stmt = beginColStmt(t, tx, 0)
	req, err = rng.SpanRequest(w.tbl, stmt)
	if err != nil {
		t.Fatal(err)
	}
	if err := colscan.ScanColumnar(source.TransactionalScan(tx, tx), stmt, w.tbl, req, codec.Every(), colSource("rows"), opts, func(row codec.Row, _ int) (bool, error) {
		if v := row.Values[colScore]; !v.IsNull() && v.AsInt64() >= 2000 {
			t.Errorf("a scan of a Row Group whose zone is out of the bound gives %v", row.Values)
		}
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if w.proj.RowGroups != 0 {
		t.Errorf("a scan of a bound that no Row Group holds opens %d Row Groups", w.proj.RowGroups)
	}
}

func zone(t *testing.T, n int64) []byte {
	b, ok := colscan.ZoneValue(types.Of(types.Int64), types.Int64Value(n))
	if !ok {
		t.Fatal("ZoneValue of an INT64")
	}
	return b
}

// A columnar scan fails with the error of a read of a file, and gives no
// row of it.
func TestAColumnarScanFailsWithTheErrorOfAFile(t *testing.T) {
	w := newWorld(t, 5)
	w.insert(300)
	w.seal(w.tenants[0], false, 100)
	corrupt := errors.New("the chunk does not have its checksum")
	w.proj.Corrupt = corrupt
	tx := w.tx(true, nil)
	tbl := w.tbl
	tbl.Tenant = w.tenants[0]
	opts := &colscan.Options{Columnar: source.TransactionalColumnar(tx)}
	stmt := beginColStmt(t, tx, 0)
	req, err := (access.Range{Key: catalog.PKKey()}).SpanRequest(tbl, stmt)
	if err != nil {
		t.Fatal(err)
	}
	err = colscan.ScanColumnar(source.TransactionalScan(tx, tx), stmt, tbl, req, codec.Every(), colSource("rows"), opts, func(codec.Row, int) (bool, error) {
		return true, nil
	})
	if !errors.Is(err, corrupt) {
		t.Errorf("a columnar scan of a corrupt file fails with %v, want %v", err, corrupt)
	}
}

// An unordered scan of many candidates of the hot tail reads them in one
// pass over the rows of the tenant, and gives a sealed row that the
// transaction changed once, with the reads of a scan of the KV Store.
func TestAWideBitmapScanGivesAChangedSealedRowOnce(t *testing.T) {
	w := newWorld(t, 12)
	w.insert(500)
	a := w.tenants[0]
	w.seal(a, true, 100)
	tbl := w.tbl
	tbl.Tenant = a
	cols := []int{colTenant, colID, colStatus, colScore, colRatio}
	where := access.RangePred{IndexID: 2, Source: colSource("score"), Lower: []scanplan.Bound[types.Value]{{Value: types.Int64Value(100), Inclusive: true}}, Upper: []scanplan.Bound[types.Value]{{Value: types.Int64Value(700)}}}
	sealed := w.proj.Sealed(w.tbl.Def.ID, w.kt(a))
	// update sets the score of the first sealed row of a whose score is in
	// the range to 500.
	update := func(tx *txn.Tx) {
		t.Helper()
		acct := beginColStmt(t, tx, 0)
		var old opt.Val[codec.KVRow]
		if err := access.ScanKV(source.TransactionalScan(tx, tx), acct, tbl, access.Range{Key: catalog.PKKey()}, codec.Every(), colSource("rows"), func(row codec.KVRow, _ int) (bool, error) {
			v := row.Values()[colScore]
			if uint64(row.RowID()) <= sealed && !v.IsNull() && v.AsInt64() >= 100 && v.AsInt64() < 700 {
				old = opt.Some(row)
				return false, nil
			}
			return true, nil
		}); err != nil || !old.IsSome() {
			t.Fatalf("find a sealed row: %v, %v", old, err)
		}
		oldRow, _ := old.Get()
		next := slices.Clone(oldRow.Values())
		next[colScore] = types.Int64Value(500)
		w.apply(tx, acct, rowwrite.Change{Old: old, New: w.encode(next)})
	}
	scan := func(tx *txn.Tx, col bool) []scanned {
		t.Helper()
		opts := access.BitmapScanOptions{Where: where, RowSource: colSource("rows"), Unordered: true, Columns: cols}
		if col {
			opts.Columnar = &colscan.Options{Columnar: source.TransactionalColumnar(tx), Columns: cols}
		}
		var out []scanned
		if err := access.ScanBitmap(source.TransactionalScan(tx, tx), beginColStmt(t, tx, 1), tbl, codec.Every(), opts, func(row codec.Row, _ int) (bool, error) {
			out = append(out, scanned{row: colsText(row.Values, cols)})
			return true, nil
		}); err != nil {
			t.Fatal(err)
		}
		return out
	}
	kvTx, colTx := w.tx(false, nil), w.tx(true, nil)
	update(kvTx)
	update(colTx)
	want := scan(kvTx, false)
	before := w.proj.Batches
	got := scan(colTx, true)
	if w.proj.Batches == before {
		t.Fatal("the unordered bitmap scan reads no batch of the files")
	}
	if !slices.Equal(sortedRows(got), sortedRows(want)) {
		t.Errorf("the unordered bitmap scan gives %d rows, and the scan of the KV Store %d rows", len(got), len(want))
	}
	if !slices.Equal(sortedReads(colTx), sortedReads(kvTx)) {
		t.Errorf("the unordered bitmap scan records %d reads, and the scan of the KV Store %d", len(colTx.Reads()), len(kvTx.Reads()))
	}
}

// A file that holds the rows of two tenants comes before the file of the
// earlier rows of the second tenant, in the order of the Columnar Store. A
// scan of the candidates of a bitmap of the second tenant still reads each
// sealed row from the files, with no read of the row_id_map or of a row.
func TestABitmapScanReadsTheFilesOfATenantInTheOrderOfItsRowIDs(t *testing.T) {
	w := newWorld(t, 13)
	w.insert(400)
	// a is the tenant whose keys come first, and b the other.
	a, b := w.tenants[0], w.tenants[1]
	prefix := func(tn tenant.Key) []byte {
		p, err := tablekey.TableRowPrefix(w.tbl.Def.ID, w.kt(tn))
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	if bytes.Compare(prefix(a), prefix(b)) > 0 {
		a, b = b, a
	}
	w.seal(b, true, 150)
	if err := w.proj.SealTenants(w.tbl, []keyspace.Tenant{w.kt(a), w.kt(b)}, []uint64{200, 400}, 150, w.snapshot(false, nil)); err != nil {
		t.Fatal(err)
	}
	if ps := w.proj.TableProjection(w.tbl.Def.ID).Parts(); len(ps) != 2 || ps[0].RowGroups() != 3 || len(ps[0].Tenants(1)) != 2 || ps[0].Tenants(1)[1].MinRowID != 201 {
		t.Fatalf("the files are not a file of a and b, and then a file of b: %d files", len(ps))
	}
	tbl := w.tbl
	tbl.Tenant = b
	cols := []int{colTenant, colID, colStatus, colScore, colRatio}
	where := access.RangePred{IndexID: 2, Source: colSource("score"), Lower: []scanplan.Bound[types.Value]{{Value: types.Int64Value(0), Inclusive: true}}}
	scan := func(tx *txn.Tx, col bool) []scanned {
		t.Helper()
		opts := access.BitmapScanOptions{Where: where, RowSource: colSource("rows"), Columns: cols}
		if col {
			opts.Columnar = &colscan.Options{Columnar: source.TransactionalColumnar(tx), Columns: cols}
		}
		var out []scanned
		if err := access.ScanBitmap(source.TransactionalScan(tx, tx), beginColStmt(t, tx, 1), tbl, codec.Every(), opts, func(row codec.Row, _ int) (bool, error) {
			out = append(out, scanned{row: colsText(row.Values, cols)})
			return true, nil
		}); err != nil {
			t.Fatal(err)
		}
		return out
	}
	kvTx := w.tx(false, nil)
	want := scan(kvTx, false)
	points := map[keys.Kind]int{}
	colTx := w.tx(true, points)
	got := scan(colTx, true)
	if len(want) < 300 || !slices.Equal(got, want) || !slices.Equal(reads(colTx), reads(kvTx)) {
		t.Errorf("the bitmap scan of the files gives %d rows, and of the KV Store %d rows", len(got), len(want))
	}
	if points[keys.RowIdMap] != 0 || points[keys.TableRow] != 0 {
		t.Errorf("a bitmap scan of %d sealed rows reads %d keys of the row_id_map and %d rows", len(got), points[keys.RowIdMap], points[keys.TableRow])
	}
}

// failingView is a Columnar whose ColumnarView fails.
type failingView struct {
	*txn.Tx
	err error
}

func (f failingView) ColumnarView(ids.ObjectID, keyspace.Tenant) (txn.ColumnarReader, bool, error) {
	return nil, false, f.err
}

// failingFiles is a Columnar whose view fails to read the files of a table.
type failingFiles struct {
	*txn.Tx
	err error
}

func (f failingFiles) ColumnarView(tableID ids.ObjectID, kt keyspace.Tenant) (txn.ColumnarReader, bool, error) {
	cv, ok, err := f.Tx.ColumnarView(tableID, kt)
	return failingFilesView{ColumnarReader: cv, err: f.err}, ok, err
}

// failingFilesView is a ColumnarReader that fails to read the files of a
// table.
type failingFilesView struct {
	txn.ColumnarReader
	err error
}

func (f failingFilesView) TableProjection(ids.ObjectID) (colpart.TableProjection, error) {
	return nil, f.err
}

// A columnar scan fails with the error of the read of the projection, and
// does not read the KV Store in its place: of the view, and of the files
// of the table in the view.
func TestAColumnarScanFailsWithTheErrorOfTheProjection(t *testing.T) {
	w := newWorld(t, 14)
	w.insert(300)
	w.seal(w.tenants[0], false, 100)
	failure := errors.New("the projection of the state cannot be read")
	tx := w.tx(true, nil)
	tbl := w.tbl
	tbl.Tenant = w.tenants[0]
	for _, col := range []txn.Columnar{failingView{tx, failure}, failingFiles{tx, failure}} {
		opts := &colscan.Options{Columnar: source.TransactionalColumnar(col), Columns: []int{colTenant, colID}}
		stmt := beginColStmt(t, tx, 0)
		req, err := (access.Range{Key: catalog.PKKey()}).SpanRequest(tbl, stmt)
		if err != nil {
			t.Fatal(err)
		}
		err = colscan.ScanColumnar(source.TransactionalScan(tx, tx), stmt, tbl, req, codec.Every(), colSource("rows"), opts, func(codec.Row, int) (bool, error) {
			return true, nil
		})
		if !errors.Is(err, failure) {
			t.Errorf("a columnar scan whose projection %T fails gives %v, want %v", col, err, failure)
		}
	}
}

// A columnar scan of every tenant after a delete of a range of the
// transaction gives the rows that the transaction inserted for a tenant
// that has no row in the state, as a scan of the KV Store does.
func TestAColumnarScanAfterADeleteOfARangeGivesTheNewTenants(t *testing.T) {
	w := newWorld(t, 15)
	w.insert(300)
	for _, tn := range w.tenants {
		w.seal(tn, false, 100)
	}
	d, err := tenant.Parse(typestest.TenantTypeID, "d", "the tenant ID")
	if err != nil {
		t.Fatal(err)
	}
	dRow := w.row(d, 10_000)
	write := func(tx *txn.Tx) {
		span, err := tablekey.TableRowSpan(w.tbl.Def.ID, w.kt(w.tenants[0]).Scope())
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.DeleteRange(span.Start, opt.Some(span.End)); err != nil {
			t.Fatal(err)
		}
		acct, err := tx.BeginStatement(0)
		if err != nil {
			t.Fatal(err)
		}
		w.apply(tx, acct, rowwrite.Change{New: w.encode(dRow)})
	}
	rng := access.Range{Key: catalog.PKKey()}
	kvTx, colTx := w.tx(false, nil), w.tx(true, nil)
	write(kvTx)
	write(colTx)
	var want, got []scanned
	cols := []int{colTenant, colID, colScore}
	if err := access.Scan(source.TransactionalScan(kvTx, kvTx), beginColStmt(t, kvTx, 1), w.tbl, rng, nil, codec.Every(), colSource("rows"), func(row codec.Row, _ int) (bool, error) {
		want = append(want, scanned{row: colsText(row.Values, cols)})
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	opts := &colscan.Options{Columnar: source.TransactionalColumnar(colTx), Columns: cols}
	stmt := beginColStmt(t, colTx, 1)
	req, err := rng.SpanRequest(w.tbl, stmt)
	if err != nil {
		t.Fatal(err)
	}
	if err := colscan.ScanColumnar(source.TransactionalScan(colTx, colTx), stmt, w.tbl, req, codec.Every(), colSource("rows"), opts, func(row codec.Row, _ int) (bool, error) {
		got = append(got, scanned{row: colsText(row.Values, cols)})
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(want) != 601 || !slices.Equal(sortedRows(got), sortedRows(want)) {
		t.Errorf("the columnar scan gives %d rows, and the scan of the KV Store %d rows, of which one of d", len(got), len(want))
	}
}

func TestRangeSpanRequestRejectsNonPKAndColumnConditions(t *testing.T) {
	w := newWorld(t, 16)
	stmt := beginColStmt(t, w.tx(true, nil), 0)
	if _, err := (access.Range{Key: catalog.UniqueKey(1)}).SpanRequest(w.tbl, stmt); err == nil {
		t.Errorf("SpanRequest accepted a unique-key range")
	}
	if _, err := (access.Range{Key: catalog.PKKey(), Columns: []access.Column{{}}}).SpanRequest(w.tbl, stmt); err == nil {
		t.Errorf("SpanRequest accepted a range with column conditions")
	}
}
