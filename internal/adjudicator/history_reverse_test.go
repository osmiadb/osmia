package adjudicator

import (
	"testing"

	"github.com/osmiadb/osmia/internal/commithistory"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

// reversePrefixOf returns the reverse prefix of the index indexID of the
// table tableID and the tenant kt.
func reversePrefixOf(t *testing.T, tableID, indexID uint64, kt keyspace.Tenant) []byte {
	t.Helper()
	p, err := tablekey.BitmapReversePrefix(ids.ObjectID(tableID), ids.IndexID(indexID), kt)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// reverseKey returns the reverse key of the row rowID under prefix.
func reverseKey(prefix []byte, rowID uint64) []byte {
	return tablekey.BitmapReverseRowSpan(prefix, ids.RowID(rowID), ids.RowID(rowID)).Start
}

// reverseRead returns the reverse read of the rows ids under prefix.
func reverseRead(prefix []byte, ids ...uint64) Range {
	rows := bitmap.NewRoaring()
	for _, id := range ids {
		rows.Add(id)
	}
	return commitrequest.ReverseRead(prefix, rows)
}

// A request whose reverse read meets an entry that wrote the reverse key of
// one of its rows aborts with the index of that read; one whose rows the
// entry did not write commits. A range delete aborts the reverse reads of
// the rows in it, and not those of the rows around it. The history of the
// SHARED tables checks a reverse read in the same way.
func TestAReverseReadOfARequestConflictsWithTheKeysOfItsRows(t *testing.T) {
	prefix := reversePrefixOf(t, 7, 2, keyspace.NoTenant())
	a := Start(Config{Journal: newJournal(0), Clock: fixedClock{}, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	k5 := string(reverseKey(prefix, 5))
	if ans := commit(t, a, write(0, k5)); ans.Kind != Committed || ans.LSN != 1 {
		t.Fatalf("the write of the reverse key of row 5 got %+v", ans)
	}
	if ans := commit(t, a, Request{Snapshot: 0, Reads: []Range{Point([]byte("x")), reverseRead(prefix, 4, 6)}}); ans.Kind != Committed {
		t.Fatalf("a reverse read of rows 4 and 6 around the written row 5 got %+v, want Committed", ans)
	}
	if ans := commit(t, a, Request{Snapshot: 0, Reads: []Range{Point([]byte("x")), reverseRead(prefix, 5, 9)}}); ans.Kind != Aborted || ans.Reason != Conflict || ans.Read != 1 {
		t.Fatalf("a reverse read of rows 5 and 9 got %+v, want a conflict on the read 1", ans)
	}
	del := Range{Lower: reverseKey(prefix, 100), Upper: reverseKey(prefix, 200)}
	ans := commit(t, a, Request{Snapshot: 1, Writes: []Range{del}, Mutations: []logentry.Mutation{logentry.TableDeleteRange{Lower: del.Lower, Upper: del.Upper}}, BaseCatalogVersion: 1})
	if ans.Kind != Committed || ans.LSN != 2 {
		t.Fatalf("the range delete got %+v", ans)
	}
	if ans := commit(t, a, Request{Snapshot: 1, Reads: []Range{reverseRead(prefix, 99, 200, 201)}}); ans.Kind != Committed {
		t.Fatalf("a reverse read of the rows around the range delete got %+v, want Committed", ans)
	}
	if ans := commit(t, a, Request{Snapshot: 1, Reads: []Range{reverseRead(prefix, 99, 150, 201)}}); ans.Kind != Aborted || ans.Read != 0 {
		t.Fatalf("a reverse read of a row in the range delete got %+v, want a conflict on the read 0", ans)
	}

	shared := commithistory.NewCommitHistory(0)
	shared.Add(1, []Range{Point(reverseKey(prefix, 1<<40))})
	reads := []Range{{Lower: []byte{}, Upper: []byte{}}, reverseRead(prefix, 1<<40-1, 1<<40+1), reverseRead(prefix, 7, 1<<40)}
	if reason, idx, aborted := shared.Check(0, reads); !aborted || reason != Conflict || idx != 2 {
		t.Fatalf("the shared reads got (%v, %d, %t), want a conflict on the read 2", reason, idx, aborted)
	}
}
