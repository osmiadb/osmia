package txn

import (
	"bytes"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// appendOnly returns the Append-Only table id with a tenant column when
// tenanted, a TIME INDEX, and an INT64 column with an index.
func appendOnly(t *testing.T, id catalog.ObjectID, tenanted bool) *catalog.Table {
	t.Helper()
	tab := catalog.NewTable(id)
	tab.AppendOnly = true
	if tenanted {
		tc, err := tab.AddColumn("tenant_id", types.Of(types.String))
		if err != nil {
			t.Fatal(err)
		}
		tab.TenantColumn = tc
	}
	at, err := tab.AddColumn("at", types.Of(types.Timestamp))
	if err != nil {
		t.Fatal(err)
	}
	tab.TimeIndexColumn = at
	nullable, err := types.NullableOf(types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	n, err := tab.AddColumn("n", nullable)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tab.AddIndex(n); err != nil {
		t.Fatal(err)
	}
	return tab
}

// tenantOfName returns the tenant ID s.
func tenantOfName(t *testing.T, s string) tenant.ID {
	t.Helper()
	id, err := tenant.Parse(s, "a tenant of the test")
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// requestIn returns the account of a request of a client with the tenant
// ID s.
func requestIn(t *testing.T, s string) *account.Request {
	return account.NewRequest(t.Context(), tenantOfName(t, s), account.User)
}

// scanned returns the time index values and the values of the rows that tx
// reads of def in the range of o.
func scanned(t *testing.T, tx *Tx, def *catalog.Table, o ColumnarScan) []string {
	t.Helper()
	var out []string
	err := tx.ScanColumnar(def, o, EachColumnarRow(func(r ColumnarRow) error {
		out = append(out, r.Tenant+"/"+string(r.Value))
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// every is the scan of every time index value of the tenant ten.
func every(ten tenant.ID) ColumnarScan {
	return ColumnarScan{Tenant: ten, TimeMin: math.MinInt64, TimeMax: math.MaxInt64}
}

// A statement of a transaction reads the rows of the snapshot and the rows
// that the earlier statements appended, of its tenant and in its range. The
// request has one append for each table, tenant, and UTC day, with the rows
// in their order and the key of the counter of the sequence numbers of the
// table and the tenant, and writes the key of the conflict of each time
// index value once. It reads nothing for the appends.
func TestAppendsAreReadByLaterStatementsAndGroupedByDay(t *testing.T) {
	def := appendOnly(t, 7, true)
	t1, t2 := tenantOfName(t, "t1"), tenantOfName(t, "t2")
	s := newSnapshot(3)
	s.rows = map[uint64][]ColumnarRow{7: {{Tenant: "t1", Time: 5, Value: []byte("old")}, {Tenant: "t2", Time: 5, Value: []byte("other")}}}
	tx := New(s, &counter{}, requestIn(t, "t1"))
	day := int64(logentry.MicrosPerDay)
	rows := []Appended{{Tenant: t1, Time: 10, Value: []byte("a")}, {Tenant: t1, Time: day + 1, Value: []byte("b")}, {Tenant: t1, Time: 10, Value: []byte("c")}}
	if err := tx.Append(def, rows); err != nil {
		t.Fatal(err)
	}
	if err := tx.Append(def, []Appended{{Tenant: t2, Time: 11, Value: []byte("d")}}); err != nil {
		t.Fatal(err)
	}
	recount(t, "the appends", tx)
	if got, want := scanned(t, tx, def, every(t1)), []string{"t1/old", "t1/a", "t1/c", "t1/b"}; !slices.Equal(got, want) {
		t.Errorf("the rows of t1 = %q, want %q", got, want)
	}
	if got, want := scanned(t, tx, def, ColumnarScan{Tenant: t1, TimeMin: 6, TimeMax: day}), []string{"t1/a", "t1/c"}; !slices.Equal(got, want) {
		t.Errorf("the rows of t1 from 6 up to a day = %q, want %q", got, want)
	}
	if got, want := scanned(t, tx, def, every(tenant.ID{})), []string{"t1/old", "t2/other", "t1/a", "t1/c", "t2/d", "t1/b"}; !slices.Equal(got, want) {
		t.Errorf("the rows of every tenant = %q, want %q", got, want)
	}
	if tx.WroteNothing() {
		t.Error("WroteNothing after the appends = true, want false")
	}
	req, failure, err := tx.Request()
	if err != nil || failure != nil {
		t.Fatalf("Request: %v, %v", failure, err)
	}
	if len(req.Reads) != 0 {
		t.Errorf("the request reads %v, want nothing", req.Reads)
	}
	seq := func(ten string) []byte {
		k, err := keyspace.ColumnarSeqKey(7, keyspace.ForTenant(ten))
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	type want struct {
		seq    []byte
		tenant string
		day    int32
		times  []int64
		rows   []string
	}
	wants := []want{
		{seq("t1"), "t1", 0, []int64{10, 10}, []string{"a", "c"}},
		{seq("t1"), "t1", 1, []int64{day + 1}, []string{"b"}},
		{seq("t2"), "t2", 0, []int64{11}, []string{"d"}},
	}
	if len(req.ColumnarAppends) != len(wants) {
		t.Fatalf("the request has %d appends, want %d", len(req.ColumnarAppends), len(wants))
	}
	for i, w := range wants {
		a := req.ColumnarAppends[i]
		var got []string
		for _, r := range a.Rows {
			got = append(got, string(r))
		}
		if !bytes.Equal(a.SeqKey, w.seq) || a.TableID != 7 || !a.HasTenant || a.Tenant != w.tenant || a.PartitionDay != w.day || !slices.Equal(a.Timestamps, w.times) || !slices.Equal(got, w.rows) || a.FirstSeq != 0 {
			t.Errorf("the append %d = %+v, want %+v", i, a, w)
		}
		if a.TimeIndexColumnID != uint32(def.TimeIndexColumn) || len(a.Columns) != 3 || !a.Columns[2].Indexed || !a.Columns[2].Nullable || a.Columns[1].Nullable {
			t.Errorf("the columns of the append %d = %+v, want the 3 columns of the table", i, a.Columns)
		}
	}
	var points []commitrequest.Range
	for _, r := range [][2]any{{"t1", int64(10)}, {"t1", day + 1}, {"t2", int64(11)}} {
		k, err := keyspace.TableRowKey(7, keyspace.ForTenant(r[0].(string)), []keyspace.Value{keyspace.Int64(r[1].(int64))})
		if err != nil {
			t.Fatal(err)
		}
		points = append(points, commitrequest.Point(k))
	}
	if !slices.EqualFunc(req.Writes, points, sameRange) {
		t.Errorf("the request writes %v, want the point of each time index value once: %v", req.Writes, points)
	}
}

// TRUNCATE TABLE of an Append-Only table in a transaction hides the rows
// of the snapshot of its tenant, or of the whole table, and forgets the
// rows that the transaction appended to them before: an entry applies its
// deletions before its appends, and a deletion removes the rows of the
// entries before it. The rows that the transaction appends after it stay.
// The request has the deletion and writes the range of the rows that it
// deletes. The account no longer counts the forgotten rows.
func TestATruncateForgetsTheEarlierAppendsAndHidesTheSnapshot(t *testing.T) {
	for _, c := range []struct {
		name     string
		tenanted bool
		tenant   string
		want     logentry.ColumnarDelete
	}{
		{name: "a tenant", tenanted: true, tenant: "t1", want: logentry.ColumnarDelete{TableID: 7, HasTenant: true, Tenant: "t1"}},
		{name: "a shared table", want: logentry.ColumnarDelete{TableID: 7}},
	} {
		t.Run(c.name, func(t *testing.T) {
			def := appendOnly(t, 7, c.tenanted)
			s := newSnapshot(3)
			var ten tenant.ID
			req := request(t)
			if c.tenanted {
				ten = tenantOfName(t, c.tenant)
				req = requestIn(t, c.tenant)
				s.rows = map[uint64][]ColumnarRow{7: {{Tenant: "t1", Time: 5, Value: []byte("old")}, {Tenant: "t2", Time: 5, Value: []byte("other")}}}
			} else {
				s.rows = map[uint64][]ColumnarRow{7: {{Time: 5, Value: []byte("old")}}}
			}
			tx := New(s, &counter{}, req)
			if err := tx.Append(def, []Appended{{Tenant: ten, Time: 1, Value: []byte("before")}}); err != nil {
				t.Fatal(err)
			}
			if err := tx.TruncateColumnar(def, ten); err != nil {
				t.Fatal(err)
			}
			recount(t, "the truncate", tx)
			if got := scanned(t, tx, def, every(ten)); len(got) != 0 {
				t.Errorf("the rows after the truncate = %q, want none", got)
			}
			if err := tx.Append(def, []Appended{{Tenant: ten, Time: 2, Value: []byte("after")}}); err != nil {
				t.Fatal(err)
			}
			wantRow := c.tenant + "/after"
			if got := scanned(t, tx, def, every(ten)); !slices.Equal(got, []string{wantRow}) {
				t.Errorf("the rows after the truncate and an append = %q, want %q", got, wantRow)
			}
			if c.tenanted {
				if got := scanned(t, tx, def, every(tenant.ID{})); !slices.Equal(got, []string{"t2/other", wantRow}) {
					t.Errorf("the rows of every tenant = %q, want the row of t2 and %q", got, wantRow)
				}
			}
			r, failure, err := tx.Request()
			if err != nil || failure != nil {
				t.Fatalf("Request: %v, %v", failure, err)
			}
			if !slices.Equal(r.ColumnarDeletes, []logentry.ColumnarDelete{c.want}) {
				t.Errorf("the deletions of the request = %+v, want %+v", r.ColumnarDeletes, c.want)
			}
			if len(r.ColumnarAppends) != 1 || len(r.ColumnarAppends[0].Rows) != 1 || string(r.ColumnarAppends[0].Rows[0]) != "after" {
				t.Errorf("the appends of the request = %+v, want the row after the truncate alone", r.ColumnarAppends)
			}
			scope := keyspace.AllTenants()
			if c.tenanted {
				scope = keyspace.ForTenant(c.tenant).Scope()
			}
			span, err := keyspace.TableRowSpan(7, scope)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.ContainsFunc(r.Writes, func(w commitrequest.Range) bool {
				return sameRange(w, commitrequest.Range{Lower: span.Start, Upper: span.End})
			}) {
				t.Errorf("the request writes %v, want the range of the deleted rows", r.Writes)
			}
		})
	}
}

// PURGE TENANT deletes the rows of the tenant in each Append-Only table
// with a tenant column of the catalog at the commit: when the catalog
// changed after the snapshot, the request built again deletes them in a
// table that another transaction created. It forgets the rows that the
// transaction appended for the tenant before it.
func TestAPurgeDeletesTheTenantInEachAppendOnlyTableAtTheCommit(t *testing.T) {
	encoded := func(def *catalog.Table) []string {
		v, err := catalog.EncodeDescriptor(def)
		if err != nil {
			t.Fatal(err)
		}
		return []string{string(catalog.DescriptorKey(def.ID)), string(v)}
	}
	t7, t8, shared := appendOnly(t, 7, true), appendOnly(t, 8, true), appendOnly(t, 9, false)
	s := newSnapshot(3, append(encoded(t7), encoded(shared)...)...)
	s.catalog = catalog.NewVersions().Take(2)
	t1 := tenantOfName(t, "t1")
	tx := New(s, &counter{}, requestIn(t, "t1"))
	if err := tx.Append(t7, []Appended{{Tenant: t1, Time: 1, Value: []byte("gone")}}); err != nil {
		t.Fatal(err)
	}
	if err := tx.PurgeColumnar(t1); err != nil {
		t.Fatal(err)
	}
	if got := scanned(t, tx, t7, every(t1)); len(got) != 0 {
		t.Errorf("the rows of t1 after the purge = %q, want none", got)
	}
	recount(t, "the purge", tx)
	req, failure, err := tx.Request()
	if err != nil || failure != nil {
		t.Fatalf("Request: %v, %v", failure, err)
	}
	purge := func(ids ...uint64) []logentry.ColumnarDelete {
		var out []logentry.ColumnarDelete
		for _, id := range ids {
			out = append(out, logentry.ColumnarDelete{TableID: id, HasTenant: true, Tenant: "t1"})
		}
		return out
	}
	if !slices.Equal(req.ColumnarDeletes, purge(7)) || len(req.ColumnarAppends) != 0 {
		t.Errorf("the request deletes %+v and appends %+v, want the rows of t1 in the table 7 alone", req.ColumnarDeletes, req.ColumnarAppends)
	}
	if err := tx.Close(); err != nil {
		t.Fatal(err)
	}
	state := newSnapshot(9, append(append(encoded(t7), encoded(t8)...), encoded(shared)...)...)
	again, err := tx.BuildAgain(req, state, catalog.NewVersions().Take(6), shapes{})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(again.ColumnarDeletes, purge(7, 8)) {
		t.Errorf("the request built again deletes %+v, want the rows of t1 in the tables 7 and 8", again.ColumnarDeletes)
	}
}

// The range of the conflicts of the rows from lo up to hi holds the key of
// the conflict of a row exactly when its time index value is from lo up to
// hi, for one tenant and for a table with no tenant column, and the range of
// every tenant holds the key of each row of the table.
func TestTheRangeOfTheConflictsHoldsTheTimeIndexValuesOfItsRange(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	value := func() int64 {
		switch r.IntN(4) {
		case 0:
			return math.MinInt64 + r.Int64N(3)
		case 1:
			return math.MaxInt64 - r.Int64N(3)
		}
		return r.Int64N(2000) - 1000
	}
	for _, tenanted := range []bool{true, false} {
		def := appendOnly(t, 7, tenanted)
		ten := tenant.ID{}
		if tenanted {
			ten = tenantOfName(t, "t1")
		}
		for range 2000 {
			lo, hi, v := value(), value(), value()
			if lo > hi {
				lo, hi = hi, lo
			}
			lower, upper, err := ColumnarRange(def, ten, lo, hi)
			if err != nil {
				t.Fatal(err)
			}
			key, err := appendPoint(def, ten, v)
			if err != nil {
				t.Fatal(err)
			}
			in := bytes.Compare(key, lower) >= 0 && bytes.Compare(key, upper) < 0
			if want := lo <= v && v <= hi; in != want {
				t.Fatalf("the range from %d up to %d holds the value %d: %v, want %v", lo, hi, v, in, want)
			}
		}
	}
	def := appendOnly(t, 7, true)
	lower, upper, err := ColumnarRange(def, tenant.ID{}, 5, 5)
	if err != nil {
		t.Fatal(err)
	}
	key, err := appendPoint(def, tenantOfName(t, "t9"), 100)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Compare(key, lower) < 0 || bytes.Compare(key, upper) >= 0 {
		t.Error("the range of every tenant does not hold the key of a row of a tenant outside the time range")
	}
}

// An append that would grow the writes of a transaction over their limit
// fails with TX_TOO_LARGE, and the transaction fails.
func TestAnAppendOverTheWriteLimitFails(t *testing.T) {
	def := appendOnly(t, 7, false)
	tx := New(newSnapshot(3), &counter{}, request(t))
	big := make([]byte, account.WritesMax/2)
	if err := tx.Append(def, []Appended{{Time: 1, Value: big}}); err != nil {
		t.Fatal(err)
	}
	err := tx.Append(def, []Appended{{Time: 2, Value: big}})
	wantReason(t, "an append over the limit of the writes", err, reasons.TxTooLarge)
	wantReason(t, "a read after the failure", tx.Failed(), reasons.TxTooLarge)
}

// scannedRows returns the rows that tx reads of def in the range of o, and
// the number of the batches that they came in.
func scannedRows(t *testing.T, tx *Tx, def *catalog.Table, o ColumnarScan) ([]ColumnarRow, int) {
	t.Helper()
	var out []ColumnarRow
	batches := 0
	err := tx.ScanColumnar(def, o, func(b ColumnarBatch) error {
		batches++
		return EachColumnarRow(func(r ColumnarRow) error {
			out = append(out, r)
			return nil
		})(b)
	})
	if err != nil {
		t.Fatal(err)
	}
	return out, batches
}

// The rows that a transaction appended merge with the rows of the snapshot
// in the order of the time index values: after the rows of the snapshot
// with the same time, in the order of their appends, and before them in a
// scan in reverse. Their sequence numbers follow the highest of the table
// and the tenant at the snapshot, in the order of the appends to the table
// and the tenant, so that a page token can point between them. Select of
// the scan chooses among them as among the rows of the snapshot.
func TestOwnAppendsMergeWithTheSnapshotByTime(t *testing.T) {
	def := appendOnly(t, 7, true)
	t1, t2 := tenantOfName(t, "t1"), tenantOfName(t, "t2")
	seqKey, err := keyspace.ColumnarSeqKey(7, keyspace.ForTenant("t1"))
	if err != nil {
		t.Fatal(err)
	}
	highest, err := proto.Marshal(&internalv1.ColumnarSeqCounter{HighestSeq: 3})
	if err != nil {
		t.Fatal(err)
	}
	s := newSnapshot(3, string(seqKey), string(highest))
	s.rows = map[uint64][]ColumnarRow{7: {{Tenant: "t1", Time: 5, Value: []byte("s5")}, {Tenant: "t1", Time: 10, Value: []byte("s10")}, {Tenant: "t1", Time: 20, Value: []byte("s20")}}}
	tx := New(s, &counter{}, requestIn(t, "t1"))
	for _, r := range []Appended{{Tenant: t1, Time: 10, Value: []byte("a")}, {Tenant: t1, Time: 1, Value: []byte("b")}, {Tenant: t2, Time: 10, Value: []byte("other")}, {Tenant: t1, Time: 20, Value: []byte("c")}, {Tenant: t1, Time: 10, Value: []byte("d")}} {
		if err := tx.Append(def, []Appended{r}); err != nil {
			t.Fatal(err)
		}
	}
	type row struct {
		value string
		seq   uint64
	}
	rowsOf := func(rs []ColumnarRow) []row {
		var out []row
		for _, r := range rs {
			out = append(out, row{string(r.Value), r.Seq})
		}
		return out
	}
	forward := []row{{"b", 5}, {"s5", 1}, {"s10", 2}, {"a", 4}, {"d", 7}, {"s20", 3}, {"c", 6}}
	got, batches := scannedRows(t, tx, def, every(t1))
	if !slices.Equal(rowsOf(got), forward) || batches != 2 {
		t.Errorf("the rows of t1 = %v in %d batches, want %v in 2: the batch of the snapshot, and the rows after it", rowsOf(got), batches, forward)
	}
	o := every(t1)
	o.Reverse = true
	got, _ = scannedRows(t, tx, def, o)
	reverse := slices.Clone(forward)
	slices.Reverse(reverse)
	if !slices.Equal(rowsOf(got), reverse) {
		t.Errorf("the rows of t1 in reverse = %v, want %v", rowsOf(got), reverse)
	}
	o = every(t1)
	o.Select = func(b ColumnarBatch) ([]int, error) {
		var keep []int
		for i, v := range b.Values {
			if len(v) == 1 {
				keep = append(keep, i)
			}
		}
		return keep, nil
	}
	got, _ = scannedRows(t, tx, def, o)
	if want := []row{{"b", 5}, {"a", 4}, {"d", 7}, {"c", 6}}; !slices.Equal(rowsOf(got), want) {
		t.Errorf("the rows of t1 that Select keeps = %v, want %v", rowsOf(got), want)
	}
	for _, reverse := range []bool{false, true} {
		o = every(t1)
		o.Reverse, o.After, o.AfterTime, o.AfterSeq = reverse, true, 10, 2
		got, _ = scannedRows(t, tx, def, o)
		want := []row{{"a", 4}, {"d", 7}, {"s20", 3}, {"c", 6}}
		if reverse {
			want = []row{{"s5", 1}, {"b", 5}}
		}
		if !slices.Equal(rowsOf(got), want) {
			t.Errorf("the rows of t1 after the time 10 and the sequence number 2, reverse=%v = %v, want %v", reverse, rowsOf(got), want)
		}
	}
	o = every(t1)
	o.Select = func(ColumnarBatch) ([]int, error) { return []int{1, 0}, nil }
	if err := tx.ScanColumnar(def, o, func(ColumnarBatch) error { return nil }); err == nil {
		t.Error("a Select that gives the indexes out of order does not fail the scan")
	}
}
