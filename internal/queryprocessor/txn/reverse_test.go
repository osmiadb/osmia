package txn

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// rowsOf returns the bitmap of the row IDs ids.
func rowsOf(ids ...uint64) *bitmap.RoaringBitmap {
	b := bitmap.NewRoaring()
	for _, id := range ids {
		b.Add(id)
	}
	return b
}

// rowsIn returns the bitmap of the row IDs from lo up to hi, both in it, by
// the step step.
func rowsIn(lo, hi, step uint64) *bitmap.RoaringBitmap {
	b := bitmap.NewRoaring()
	for id := lo; id <= hi; id += step {
		b.Add(id)
	}
	return b
}

// reversePrefix returns the reverse prefix of the index indexID of the table
// tableID and the tenant kt.
func reversePrefix(t *testing.T, tableID, indexID uint64, kt keyspace.Tenant) []byte {
	t.Helper()
	p, err := tablekey.BitmapReversePrefix(ids.ObjectID(tableID), ids.IndexID(indexID), kt)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// sameRows reports whether a and b hold the same row IDs.
func sameRows(a, b *bitmap.RoaringBitmap) bool { return bytes.Equal(a.Encode(), b.Encode()) }

// recordReverse records the reverse bitmap read of rows of the index indexID
// of the table 7, and fails the test on an error.
func recordReverse(t *testing.T, tx *Tx, src catalog.ReadSource, indexID uint64, rows *bitmap.RoaringBitmap) {
	t.Helper()
	if err := tx.RecordReadReverseBitmap(src, 7, ids.IndexID(indexID), keyspace.NoTenant(), rows); err != nil {
		t.Fatal(err)
	}
}

// The reverse bitmap reads of one statement of one index through one source
// are one read of the union of their rows, whose range is the span of the
// union. The record keeps a copy of the rows. Another source, another index,
// and another statement make reads of their own. The account counts the
// prefix and the canonical encoding of each read, also when a union shrinks
// it, and the request has each read with its rows, in the order of the
// reads.
func TestTheReverseBitmapReadsOfAStatementAreOneReadOfTheirUnion(t *testing.T) {
	tx := New(newSnapshot(1), &counter{}, request(t))
	srcA := &testSource{name: catalog.ReadName{Schema: "public", Object: "tasks", KeyType: "INDEX", KeyName: "status"}}
	srcB := &testSource{name: catalog.ReadName{Schema: "public", Object: "tasks", KeyType: "INDEX", KeyName: "due"}}
	prefix := reversePrefix(t, 7, 2, keyspace.NoTenant())
	size := func(rows *bitmap.RoaringBitmap) int64 {
		return account.ReverseBitmapReadSize(prefix, len(rows.Encode()))
	}

	if _, err := tx.BeginStatement(0); err != nil {
		t.Fatal(err)
	}
	first := rowsOf(1, 2, 3, 100)
	recordReverse(t, tx, srcA, 2, first)
	first.Add(5000)
	if got := tx.Reads(); len(got) != 1 || !sameRows(got[0].rows, rowsOf(1, 2, 3, 100)) || tx.acct.ReadRecord() != size(rowsOf(1, 2, 3, 100)) {
		t.Fatalf("one reverse read is %d reads with the record of %d bytes, want one read of the rows 1, 2, 3, 100", len(got), tx.acct.ReadRecord())
	}
	recordReverse(t, tx, srcA, 2, rowsOf(50, 200))
	union := rowsOf(1, 2, 3, 50, 100, 200)
	got := tx.Reads()
	span := tablekey.BitmapReverseRowSpan(prefix, 1, 200)
	if len(got) != 1 || !sameRows(got[0].rows, union) || !bytes.Equal(got[0].Lower, span.Start) || !bytes.Equal(got[0].Upper, span.End) {
		t.Fatalf("two reverse reads of one index are %d reads, want one read of the union with its span", len(got))
	}
	if got[0].Kind != keys.IndexEntry || got[0].Object != 7 {
		t.Errorf("the reverse read has the kind %v of the object %d, want index_entry of the table 7", got[0].Kind, got[0].Object)
	}
	if tx.acct.ReadRecord() != size(union) {
		t.Errorf("the record is %d bytes, want %d", tx.acct.ReadRecord(), size(union))
	}
	recount(t, "a union of reverse reads", tx)

	recordReverse(t, tx, srcB, 2, rowsOf(9))
	recordReverse(t, tx, srcA, 3, rowsOf(9))
	if _, err := tx.BeginStatement(1); err != nil {
		t.Fatal(err)
	}
	recordReverse(t, tx, srcA, 2, rowsOf(9))
	if got := tx.Reads(); len(got) != 4 {
		t.Fatalf("reverse reads through another source, of another index, and by another statement are %d reads, want 4", len(got))
	}
	recount(t, "reverse reads of several sources, indexes, and statements", tx)

	// The even rows of two chunks are an array each, and with the odd rows
	// they are one run: the union is smaller than the read that it replaces.
	if _, err := tx.BeginStatement(2); err != nil {
		t.Fatal(err)
	}
	before := tx.acct.ReadRecord()
	recordReverse(t, tx, srcA, 2, rowsIn(0, 1<<17-2, 2))
	grown := tx.acct.ReadRecord()
	recordReverse(t, tx, srcA, 2, rowsIn(1, 1<<17-1, 2))
	if after := tx.acct.ReadRecord(); after >= grown || after != before+size(rowsIn(0, 1<<17-1, 1)) {
		t.Fatalf("the union that shrinks the read leaves the record of %d bytes, after %d, want %d", after, grown, before+size(rowsIn(0, 1<<17-1, 1)))
	}
	recount(t, "a union that shrinks a reverse read", tx)

	req, failure, err := tx.Request()
	if err != nil || failure != nil {
		t.Fatalf("Request = %v, %v", failure, err)
	}
	var reverse []commitrequest.Range
	for _, r := range req.Reads {
		if r.ReverseRows != nil {
			reverse = append(reverse, r)
		}
	}
	if len(reverse) != 5 || !sameRows(reverse[0].ReverseRows, union) || !bytes.Equal(reverse[0].ReversePrefix, prefix) ||
		!bytes.Equal(reverse[0].Lower, span.Start) || !bytes.Equal(reverse[0].Upper, span.End) || !sameRows(reverse[4].ReverseRows, rowsIn(0, 1<<17-1, 1)) {
		t.Fatalf("the request has %d reverse reads, want the 5 reads with their rows, prefixes, and spans", len(reverse))
	}
	if c := tx.Conflicted(0); !c.Named || c.Name.KeyName != "status" || c.Step != 0 {
		t.Errorf("the conflict of the first reverse read is %+v, want the source status of the statement 0", c)
	}
}

// A reverse bitmap read of no rows, and any reverse bitmap read of a
// transaction that only reads its snapshot, records nothing.
func TestAReverseBitmapReadOfNoRowsOrOfAReadOnlyTransactionRecordsNothing(t *testing.T) {
	tx := New(newSnapshot(1), &counter{}, request(t))
	if _, err := tx.BeginStatement(0); err != nil {
		t.Fatal(err)
	}
	recordReverse(t, tx, nil, 2, nil)
	recordReverse(t, tx, nil, 2, bitmap.NewRoaring())
	if len(tx.Reads()) != 0 || tx.acct.ReadRecord() != 0 {
		t.Fatalf("reverse reads of no rows are %d reads of %d bytes, want none", len(tx.Reads()), tx.acct.ReadRecord())
	}
	tx.ReadOnly()
	recordReverse(t, tx, nil, 2, rowsOf(1))
	if len(tx.Reads()) != 0 || tx.acct.ReadRecord() != 0 {
		t.Fatalf("a reverse read of a read-only transaction is %d reads of %d bytes, want none", len(tx.Reads()), tx.acct.ReadRecord())
	}
}

// fillReads adds reads of ranges of n bytes in all to the record of tx by
// its current statement: each range has a lower end of its own and no upper
// end.
func fillReads(t *testing.T, tx *Tx, n int) {
	t.Helper()
	for i := 0; n > 0; i++ {
		l := min(n, 4000)
		lower := bytes.Repeat([]byte{'~'}, l)
		if l >= 8 {
			lower = append(fmt.Appendf(nil, "~%07d", i), bytes.Repeat([]byte{'a'}, l-8)...)
		}
		if err := tx.RecordReadRange(nil, lower, nil); err != nil {
			t.Fatal(err)
		}
		n -= l
	}
}

// A reverse bitmap read that the record cannot hold fails with
// TX_TOO_LARGE and records nothing, and a union that the record cannot hold
// fails and keeps the read that it would replace. Both fit at the limit
// exactly.
func TestAReverseBitmapReadOverTheLimitOfTheRecordChangesNothing(t *testing.T) {
	prefix := reversePrefix(t, 7, 2, keyspace.NoTenant())
	small, big := rowsOf(1, 2), rowsOf(1, 2, 1000, 70000)
	smallSize := account.ReverseBitmapReadSize(prefix, len(small.Encode()))
	unionSize := account.ReverseBitmapReadSize(prefix, len(big.Encode()))
	for _, over := range []int64{0, 1} {
		t.Run(fmt.Sprintf("new read, over %d", over), func(t *testing.T) {
			tx := New(newSnapshot(1), &counter{}, request(t))
			if _, err := tx.BeginStatement(0); err != nil {
				t.Fatal(err)
			}
			fillReads(t, tx, int(account.ReadRecordMax-smallSize+over))
			n, record := len(tx.Reads()), tx.acct.ReadRecord()
			err := tx.RecordReadReverseBitmap(nil, 7, 2, keyspace.NoTenant(), small)
			if over == 0 && (err != nil || tx.acct.ReadRecord() != account.ReadRecordMax) {
				t.Fatalf("a reverse read up to the limit = %v with the record of %d bytes, want nil and the limit", err, tx.acct.ReadRecord())
			}
			if over == 1 {
				wantReason(t, "a reverse read over the limit", err, reasons.TxTooLarge)
				if len(tx.Reads()) != n || tx.acct.ReadRecord() != record {
					t.Fatalf("the refused reverse read left %d reads of %d bytes, want %d of %d", len(tx.Reads()), tx.acct.ReadRecord(), n, record)
				}
			}
			recount(t, "a reverse read at the limit", tx)
		})
		t.Run(fmt.Sprintf("union, over %d", over), func(t *testing.T) {
			tx := New(newSnapshot(1), &counter{}, request(t))
			if _, err := tx.BeginStatement(0); err != nil {
				t.Fatal(err)
			}
			recordReverse(t, tx, nil, 2, small)
			fillReads(t, tx, int(account.ReadRecordMax-unionSize+over))
			record := tx.acct.ReadRecord()
			err := tx.RecordReadReverseBitmap(nil, 7, 2, keyspace.NoTenant(), big)
			if over == 0 && (err != nil || tx.acct.ReadRecord() != account.ReadRecordMax || !sameRows(tx.Reads()[0].rows, big)) {
				t.Fatalf("a union up to the limit = %v with the record of %d bytes, want nil, the limit, and the union", err, tx.acct.ReadRecord())
			}
			if over == 1 {
				wantReason(t, "a union over the limit", err, reasons.TxTooLarge)
				if tx.acct.ReadRecord() != record || !sameRows(tx.Reads()[0].rows, small) {
					t.Fatalf("the refused union left the record of %d bytes, want %d and the read that it would replace", tx.acct.ReadRecord(), record)
				}
			}
			recount(t, "a union at the limit", tx)
		})
	}
}

// A reverse bitmap read of a SHARED table is a read of Shard 0: the request
// has it in SharedReads, with an empty range in its place in Reads, and the
// reverse read of a table of the tenant is in Reads.
func TestAReverseBitmapReadOfASharedTableIsASharedRead(t *testing.T) {
	sharedTbl := catalog.NewTable(30)
	c1, _ := sharedTbl.AddColumn("id", types.Of(types.Int64))
	_ = sharedTbl.SetPrimaryKey("_pkey", []catalog.ColumnID{c1})
	sharedTbl.Shared = true
	tenantTbl := catalog.NewTable(31)
	tc, _ := tenantTbl.AddColumn("tn", typestest.Tenant(types.Of(types.String)))
	c2, _ := tenantTbl.AddColumn("id", types.Of(types.Int64))
	_ = tenantTbl.SetPrimaryKey("_pkey", []catalog.ColumnID{c2})
	tenantTbl.TenantColumn, tenantTbl.TenantType = tc, typestest.TenantTypeID

	local := newSnapshot(10)
	local.values[string(catalog.DescriptorKey(sharedTbl.ID))] = encodeTableDesc(t, sharedTbl)
	local.values[string(catalog.DescriptorKey(tenantTbl.ID))] = encodeTableDesc(t, tenantTbl)
	tn, _ := tenant.Parse(typestest.TenantTypeID, "acme", "the tenant ID")
	tx := NewWithShared(local, newSnapshot(77), nil, account.NewRequest(t.Context(), tn, account.User))
	kt := keyspace.ForTenant(typestest.TenantTypeID, "acme")

	if _, err := tx.BeginStatement(0); err != nil {
		t.Fatal(err)
	}
	if err := tx.RecordReadReverseBitmap(nil, 30, 1, keyspace.NoTenant(), rowsOf(4)); err != nil {
		t.Fatal(err)
	}
	if err := tx.RecordReadReverseBitmap(nil, 31, 1, kt, rowsOf(5)); err != nil {
		t.Fatal(err)
	}
	reads, shared := tx.conflictReads()
	if len(reads) != 2 || len(shared) != 2 {
		t.Fatalf("the request has %d reads and %d shared reads, want 2 and 2", len(reads), len(shared))
	}
	if shared[0].ReverseRows == nil || !shared[0].ReverseRows.Contains(4) || reads[0].ReverseRows != nil || len(reads[0].Lower) != 0 {
		t.Errorf("the reverse read of the SHARED table is not the first shared read with an empty read in its place")
	}
	if reads[1].ReverseRows == nil || !reads[1].ReverseRows.Contains(5) || shared[1].ReverseRows != nil || len(shared[1].Lower) != 0 {
		t.Errorf("the reverse read of the table of the tenant is not the second read with an empty shared read in its place")
	}
	if !bytes.Equal(shared[0].ReversePrefix, reversePrefix(t, 30, 1, keyspace.NoTenant())) || !bytes.Equal(reads[1].ReversePrefix, reversePrefix(t, 31, 1, kt)) {
		t.Errorf("the reverse reads have the prefixes %x and %x", shared[0].ReversePrefix, reads[1].ReversePrefix)
	}
	recount(t, "reverse reads of a SHARED table and of a table of the tenant", tx)
}
