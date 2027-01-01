package txn

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/cursor"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }

// memSnapshot is a snapshot in memory. Its Check returns expired. It counts
// its reads of single keys in gets.
type memSnapshot struct {
	lsn     logentry.LSN
	values  map[string][]byte
	expired error
	catalog *catalog.Version
	gets    int
}

// newSnapshot returns a snapshot at lsn with the keys of kv, each with its
// value. Its catalog version is 0, in a Versions of its own.
func newSnapshot(lsn logentry.LSN, kv ...string) *memSnapshot {
	s := &memSnapshot{lsn: lsn, values: map[string][]byte{}, catalog: catalog.NewVersions().Take(0)}
	for i := 0; i < len(kv); i += 2 {
		s.values[kv[i]] = []byte(kv[i+1])
	}
	return s
}

func (s *memSnapshot) Get(key []byte) ([]byte, bool, error) {
	s.gets++
	v, ok := s.values[string(key)]
	return v, ok, nil
}

func (s *memSnapshot) Catalog() *catalog.Version { return s.catalog }

func (s *memSnapshot) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	var keys []string
	for k := range s.values {
		if k >= string(lower) && (upper == nil || k < string(upper)) {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	for _, k := range keys {
		if err := fn([]byte(k), s.values[k]); err != nil {
			return err
		}
	}
	return nil
}

func (s *memSnapshot) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	var keys []string
	for k := range s.values {
		if k >= string(lower) && (upper == nil || k < string(upper)) {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	for i := len(keys) - 1; i >= 0; i-- {
		k := keys[i]
		if err := fn([]byte(k), s.values[k]); err != nil {
			return err
		}
	}
	return nil
}

func (s *memSnapshot) LSN() logentry.LSN { return s.lsn }
func (s *memSnapshot) Taken() time.Time  { return time.Time{} }
func (s *memSnapshot) Check() error      { return s.expired }
func (s *memSnapshot) Close() error      { return nil }

func (s *memSnapshot) Columnar() (ColumnarReader, bool) { return nil, false }

// Cursor returns a RangeCursor whose reads are the scans of s, and which counts
// its reads and its closes.
func (s *memSnapshot) Cursor() (cursor.RangeCursor, error) { return &memCursor{s: s}, nil }
func (s *memSnapshot) StreamEvent(logentry.StreamID, uint64) ([]byte, error) {
	return nil, errors.New("the snapshot of the test holds no event")
}

// memCursor is the Cursor of a memSnapshot.
type memCursor struct {
	s             *memSnapshot
	scans, closes int
}

func (c *memCursor) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	c.scans++
	return c.s.Scan(lower, upper, fn)
}

func (c *memCursor) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	c.scans++
	var keys []string
	for k := range c.s.values {
		if k >= string(lower) && (upper == nil || k < string(upper)) {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	for i := len(keys) - 1; i >= 0; i-- {
		k := keys[i]
		if err := fn([]byte(k), c.s.values[k]); err != nil {
			return err
		}
	}
	return nil
}

func (c *memCursor) Close() error {
	c.closes++
	return nil
}

// counter gives the object IDs after the highest one, and the numbers of
// the counters after the highest number of each.
type counter struct {
	highest uint64
	numbers map[string]uint64
}

func (c *counter) NewObjectID() (uint64, error) {
	c.highest++
	return c.highest, nil
}

func (c *counter) TakeNumber(_ context.Context, m commitrequest.Mark, limit, floor uint64, _ logentry.LSN) (uint64, error) {
	if c.numbers == nil {
		c.numbers = map[string]uint64{}
	}
	n := max(c.numbers[string(m.Key)], floor)
	if n >= limit {
		return 0, nil
	}
	c.numbers[string(m.Key)] = n + 1
	return n + 1, nil
}

func (c *counter) TakeNumbersIfMatch(_ context.Context, takes []commitrequest.CounterTake, _ logentry.LSN) (commitrequest.CounterTakeOutcome, error) {
	if c.numbers == nil {
		c.numbers = map[string]uint64{}
	}
	outcome := commitrequest.SimulateCounterTakes(takes, c.numbers, commitrequest.UseTakeLimit)
	if matched, ok := outcome.(commitrequest.CounterTakesMatched); ok {
		for k, n := range matched.Values {
			c.numbers[k] = max(c.numbers[k], n)
		}
	}
	return outcome, nil
}

// wantReason fails the test when err is not the error want of the list.
func wantReason(t *testing.T, what string, err error, want reasons.Error) {
	t.Helper()
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() != want {
		t.Errorf("%s = %v, want the error %s", what, err, want.Reason())
	}
}

// request returns the account of a request of a client with no tenant,
// which the end of the test cancels.
func request(t *testing.T) *account.Request {
	return account.NewRequest(t.Context(), tenant.Key{}, account.User)
}

// deleteRange deletes the keys from lower up to upper in tx, and stops the
// test when the delete fails.
func deleteRange(t *testing.T, tx *Tx, lower, upper []byte) {
	t.Helper()
	if err := tx.DeleteRange(lower, opt.Some(upper)); err != nil {
		t.Fatalf("DeleteRange(%q, %q): %v", lower, upper, err)
	}
}

// recount fails the test when the account of tx counts other sizes than the
// content of its writes and of its record of the reads.
func recount(t *testing.T, what string, tx *Tx) {
	t.Helper()
	if err := tx.Recount(); err != nil {
		t.Errorf("after %s: %v", what, err)
	}
}

// TestTheSizesOfTheWritesAndTheReadsHaveLimits fills the writes and the
// record of the reads of transactions up to their limits. A transaction at
// a limit goes on. One byte more fails with TX_TOO_LARGE, also at each later
// read, and the transaction does not keep the write or the read that failed.
// A write counts its key and its value, a write again at a key counts only
// its last value, and a delete counts its key.
func TestTheSizesOfTheWritesAndTheReadsHaveLimits(t *testing.T) {
	probe := catalog.NameKey(catalog.PublicID, "probe")

	tx := New(newSnapshot(1), &counter{}, request(t))
	if err := tx.Put([]byte("key"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Put([]byte("key"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Delete([]byte("gone")); err != nil {
		t.Fatal(err)
	}
	if got, want := tx.acct.Writes(), int64(len("key")+len("v")+len("gone")); got != want {
		t.Errorf("the size of the writes is %d, want %d", got, want)
	}
	recount(t, "writes again at a key", tx)

	key := catalog.NameKey(catalog.PublicID, "big")
	for _, over := range []int{0, 1} {
		tx := New(newSnapshot(1), &counter{}, request(t))
		putErr := tx.Put(key, make([]byte, account.WritesMax-len(key)+over))
		if over == 0 && putErr != nil {
			t.Fatalf("a put at the limit = %v, want nil", putErr)
		}
		if over == 1 {
			wantReason(t, "a put one byte over the limit", putErr, reasons.TxTooLarge)
		}
		recount(t, fmt.Sprintf("writes of %d bytes", account.WritesMax+over), tx)
		_, _, err := tx.Get(nil, probe)
		if over == 0 && (err != nil || tx.CheckLive() != nil) {
			t.Errorf("a read after writes of %d bytes = %v, want nil", account.WritesMax, err)
		}
		if over == 1 {
			wantReason(t, "a read after writes of one byte over the limit", err, reasons.TxTooLarge)
			_, _, err = tx.Lookup(probe)
			wantReason(t, "a second read after writes of one byte over the limit", err, reasons.TxTooLarge)
		}
		if over == 1 && (tx.Wrote(key) || tx.acct.Writes() != 0) {
			t.Errorf("the transaction keeps the write over the limit, and counts %d bytes of writes, want neither", tx.acct.Writes())
		}
		delErr := tx.Delete(key)
		recount(t, "a delete of the key", tx)
		if over == 0 && delErr != nil {
			t.Fatalf("a delete of the key = %v, want nil", delErr)
		}
		if over == 1 {
			wantReason(t, "a delete of the key after a failed put", delErr, reasons.TxTooLarge)
			wantReason(t, "the failure after a delete", tx.CheckLive(), reasons.TxTooLarge)
		}
	}

	for _, over := range []int{0, 1} {
		tx := New(newSnapshot(1), &counter{}, request(t))
		// One range, and then reads of one key up to the limit. A second
		// read of a key counts again.
		lower, upper := catalog.NamePrefix(catalog.PublicID), catalog.NamePrefix(catalog.PublicID+1)
		err := tx.Scan(nil, lower, upper, func(_, _ []byte) error { return nil })
		size := len(lower) + len(upper)
		empty := len(catalog.NameKey(catalog.PublicID, ""))
		for err == nil && size < account.ReadRecordMax+over {
			k := catalog.NameKey(catalog.PublicID, strings.Repeat("a", min(1000, account.ReadRecordMax+over-size-empty)))
			_, _, err = tx.Get(nil, k)
			size += len(k)
		}
		if size != account.ReadRecordMax+over {
			t.Fatalf("the reads add up to %d bytes, want %d", size, account.ReadRecordMax+over)
		}
		recount(t, fmt.Sprintf("reads of %d bytes", size), tx)
		if over == 0 && (err != nil || tx.acct.ReadRecord() != account.ReadRecordMax) {
			t.Errorf("reads of %d bytes = %v, with the record of %d bytes, want nil", account.ReadRecordMax, err, tx.acct.ReadRecord())
		}
		if over == 1 {
			wantReason(t, "reads of one byte over the limit", err, reasons.TxTooLarge)
			err = tx.Scan(nil, lower, upper, func(_, _ []byte) error { return nil })
			wantReason(t, "a scan after reads of one byte over the limit", err, reasons.TxTooLarge)
		}
	}
}

// The account of a transaction ends it when its snapshot passed the limit:
// at once on the next read (before recording any OCC read), scan, or check.
// Before the limit, they go on.
func TestATransactionStopsWhenItsSnapshotPassesTheLimit(t *testing.T) {
	expired := dberr.New(reasons.SnapshotExpired, "the transaction held its snapshot past the limit")
	s := newSnapshot(1, "k1", "v")
	tx := New(s, &counter{}, request(t))
	if err := tx.Scan(nil, []byte("k"), []byte("l"), func(_, _ []byte) error { return nil }); err != nil || tx.CheckLive() != nil {
		t.Fatalf("a scan within the limit = %v, and the check after it = %v, want nil", err, tx.CheckLive())
	}
	readsBefore := len(tx.Reads())
	s.expired = expired
	_, _, err := tx.Get(nil, []byte("k1"))
	wantReason(t, "a Get after snapshot expiry", err, reasons.SnapshotExpired)
	if len(tx.Reads()) != readsBefore {
		t.Errorf("Get after expiry recorded %d new reads, want 0", len(tx.Reads())-readsBefore)
	}
	wantReason(t, "the check after the statement", tx.CheckLive(), reasons.SnapshotExpired)
	_, _, err = tx.Get(nil, []byte("k1"))
	wantReason(t, "a Get after the check", err, reasons.SnapshotExpired)
	err = tx.Scan(nil, []byte("k"), []byte("l"), func(_, _ []byte) error { return nil })
	wantReason(t, "a scan after the check", err, reasons.SnapshotExpired)
}

// The account of a transaction counts the content of its writes and of its
// record of the reads after each operation, in a long run of operations of
// each kind in a seeded order. A put over the limit of the writes fails the
// transaction, which keeps neither that put nor any later growth, and still
// counts the deletes that shrink its writes.
func TestTheAccountCountsTheContentOfTheWritesAndTheReads(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	key := func() []byte { return fmt.Appendf(nil, "k%02d", rng.IntN(40)) }
	s := newSnapshot(1)
	for i := range 40 {
		if i%3 == 0 {
			s.values[fmt.Sprintf("k%02d", i)] = []byte("snapshot")
		}
	}
	tx := New(s, &counter{}, request(t))
	// A large value takes the writes close to their limit, so that later
	// puts reach it.
	big := []byte("big")
	if err := tx.Put(big, make([]byte, account.WritesMax-len(big)-200)); err != nil {
		t.Fatal(err)
	}
	recount(t, "the large put", tx)
	for i := range 2000 {
		var what string
		switch op := rng.IntN(5); op {
		case 0:
			k, v := key(), make([]byte, rng.IntN(30))
			what = fmt.Sprintf("Put(%q) of %d bytes", k, len(v))
			if err := tx.Put(k, v); err != nil {
				wantReason(t, what, err, reasons.TxTooLarge)
			}
		case 1:
			k := key()
			what = fmt.Sprintf("Delete(%q)", k)
			if err := tx.Delete(k); err != nil {
				wantReason(t, what, err, reasons.TxTooLarge)
			}
		case 2:
			lower, upper := key(), key()
			if string(lower) >= string(upper) {
				continue
			}
			what = fmt.Sprintf("DeleteRange(%q, %q)", lower, upper)
			if err := tx.DeleteRange(lower, opt.Some(upper)); err != nil {
				wantReason(t, what, err, reasons.TxTooLarge)
			}
		case 3:
			k := key()
			_, _, _ = tx.Get(nil, k)
			what = fmt.Sprintf("Get(%q)", k)
		case 4:
			lower := key()
			_ = tx.Scan(nil, lower, nil, func(_, _ []byte) error { return nil })
			what = fmt.Sprintf("Scan(%q)", lower)
		}
		recount(t, fmt.Sprintf("operation %d, %s", i, what), tx)
		if tx.acct.Writes() > account.WritesMax || tx.acct.ReadRecord() > account.ReadRecordMax {
			t.Fatalf("after operation %d, %s, the account counts %d bytes of writes and %d bytes of reads, over a limit", i, what, tx.acct.Writes(), tx.acct.ReadRecord())
		}
	}
	wantReason(t, "the transaction after the puts over the limit", tx.CheckLive(), reasons.TxTooLarge)
}

// keyIs is a precondition that holds when the state has the value want at
// key.
type keyIs struct {
	key, want []byte
}

func (keyIs) precondition() {}

func (p keyIs) Check(state State) error {
	value, found, err := state.Get(p.key)
	if err != nil {
		return err
	}
	if !found || !bytes.Equal(value, p.want) {
		return errPreconditionFailed
	}
	return nil
}

var errPreconditionFailed = errors.New("the precondition does not hold")

// points returns the point range of each key.
func points(keys ...[]byte) []commitrequest.Range {
	rs := make([]commitrequest.Range, len(keys))
	for i, k := range keys {
		rs[i] = commitrequest.Point(k)
	}
	return rs
}

// The request of a transaction reads what its statements read and the
// definition of each table that they used, in the order of the statements,
// and then what the checks of its preconditions read on the snapshot. The
// answer to a conflict gives the index of a read of the request, which
// gives the statement of the read, and its name. It writes each range that
// it deleted, and the
// point of each key that it wrote. It marks the counter of the object IDs
// when it took an ID, and changes the catalog when it wrote a name or a
// definition. A precondition that does not hold makes the request one with
// no write, with the failure of the precondition.
func TestTheRequestHoldsTheReadsTheWritesAndTheMarks(t *testing.T) {
	read := catalog.NameKey(catalog.PublicID, "read")
	checked := catalog.NameKey(catalog.PublicID, "checked")
	row := []byte("\x7frow")
	for _, c := range []struct {
		name string
		// holds is false for a precondition that does not hold.
		holds bool
		// newObject is true for a transaction that takes an ID and writes a
		// definition.
		newObject bool
	}{
		{"a write of a row", true, false},
		{"a new object", true, true},
		{"a precondition that does not hold", false, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := newSnapshot(7, string(checked), "yes")
			s.catalog = catalog.NewVersions().Take(5)
			tx := New(s, &counter{highest: 40}, request(t))
			if _, err := tx.BeginStatement(0); err != nil {
				t.Fatal(err)
			}
			if _, _, err := tx.Get(nil, read); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.BeginStatement(1); err != nil {
				t.Fatal(err)
			}
			tx.UseTable(9, "public", "t", qualifiedIdent("public.t"))
			want := []byte("yes")
			if !c.holds {
				want = []byte("no")
			}
			tx.Require(keyIs{key: checked, want: want})
			if err := tx.Put(row, []byte("v")); err != nil {
				t.Fatal(err)
			}
			deleteRange(t, tx, []byte("\x7fa"), []byte("\x7fb"))
			var descriptor []byte
			if c.newObject {
				id, err := tx.NewObjectID()
				if err != nil || id != 41 {
					t.Fatalf("NewObjectID = %d, %v, want 41", id, err)
				}
				descriptor = catalog.DescriptorKey(id)
				if err := tx.Put(descriptor, []byte("d")); err != nil {
					t.Fatal(err)
				}
			}
			req, failure, err := tx.Request()
			if err != nil {
				t.Fatal(err)
			}
			wantReads := points(read, catalog.DescriptorKey(9), checked)
			if !slices.EqualFunc(req.Reads, wantReads, sameRange) || req.Snapshot != 7 || req.BaseCatalogVersion != 5 {
				t.Errorf("the request reads %v at LSN %d with the catalog version %d, want %v at LSN 7 with the catalog version of the snapshot, 5", req.Reads, req.Snapshot, req.BaseCatalogVersion, wantReads)
			}
			for i, want := range []Conflicted{
				{Step: 0, InStep: true},
				{Step: 1, InStep: true, Name: catalog.ReadName{ObjectType: catalog.ObjectTable, Definition: true, Schema: "public", Object: "t", FullIdent: qualifiedIdent("public.t")}, Named: true},
				{Step: 1, InStep: true},
				{},
			} {
				if got := tx.Conflicted(i); !reflect.DeepEqual(got, want) {
					t.Errorf("the read %d of the request is %+v, want %+v", i, got, want)
				}
			}
			if !c.holds {
				if !errors.Is(failure, errPreconditionFailed) || !req.NoWrite() || len(req.Writes) != 0 {
					t.Errorf("the request with a failed precondition has the failure %v and %d mutations, %d marks, %d writes, want the failure and no write", failure, len(req.Mutations), len(req.Marks), len(req.Writes))
				}
				return
			}
			if failure != nil {
				t.Fatalf("the request has the failure %v, want none", failure)
			}
			written := [][]byte{row}
			if c.newObject {
				written = [][]byte{descriptor, row}
			}
			wantWrites := append([]commitrequest.Range{{Lower: []byte("\x7fa"), Upper: []byte("\x7fb")}}, points(written...)...)
			if !slices.EqualFunc(req.Writes, wantWrites, sameRange) {
				t.Errorf("the request writes %v, want the deleted range and the points of %q", req.Writes, written)
			}
			if n := len(req.Mutations); n != len(written)+1 {
				t.Errorf("the request has %d mutations, want the delete of the range and %d writes", n, len(written))
			}
			wantMarks := 0
			if c.newObject {
				wantMarks = 1
			}
			if len(req.Marks) != wantMarks || req.CatalogChange.IsSome() != c.newObject {
				t.Errorf("the request has the marks %v and changes the catalog %t, want %d marks and %t", req.Marks, req.CatalogChange.IsSome(), wantMarks, c.newObject)
			}
			if c.newObject {
				m := req.Marks[0]
				if !bytes.Equal(m.Key, catalog.IDCounterKey()) || !bytes.Equal(m.Prefix, catalog.IDCounterPrefix()) || m.Value != commitrequest.HighestObjectID {
					t.Errorf("the mark is %+v, want the highest object ID at the id_counter key", m)
				}
			}
		})
	}
}

// sameRange reports whether a and b are the same range.
func sameRange(a, b commitrequest.Range) bool {
	return bytes.Equal(a.Lower, b.Lower) && bytes.Equal(a.Upper, b.Upper) && (a.Upper == nil) == (b.Upper == nil)
}

// A transaction that records an idempotency key has the mark of the record,
// and writes the key of the record. With other writes, its reads are those of
// its statements. With no other write, the key of the record is its only
// read. The account counts the record as a write of the value that the mark
// fills.
func TestTheRequestOfATransactionWithARecordWritesTheRecord(t *testing.T) {
	read, row, key := []byte("\x7fread"), []byte("\x7frow"), []byte("\x05\x00k")
	mark := commitrequest.Mark{Key: key, Prefix: []byte("p"), Value: commitrequest.LeaderTime, Plus: []uint64{1}, Suffix: []byte("response")}
	for _, writes := range []bool{true, false} {
		tx := New(newSnapshot(7, string(read), "v"), &counter{}, request(t))
		if _, _, err := tx.Get(nil, read); err != nil {
			t.Fatal(err)
		}
		if writes {
			if err := tx.Put(row, []byte("v")); err != nil {
				t.Fatal(err)
			}
		}
		if err := tx.Record(mark); err != nil {
			t.Fatal(err)
		}
		if tx.WroteNothing() {
			t.Fatal("WroteNothing reports true for a transaction with a record")
		}
		if err := tx.Recount(); err != nil {
			t.Error(err)
		}
		req, failure, err := tx.Request()
		if err != nil || failure != nil {
			t.Fatalf("Request: %v, %v", failure, err)
		}
		wantReads, wantWrites := points(key), points(key)
		if writes {
			wantReads, wantWrites = points(read), points(row, key)
		}
		if !slices.EqualFunc(req.Reads, wantReads, sameRange) || !slices.EqualFunc(req.Writes, wantWrites, sameRange) {
			t.Errorf("with writes %t, the request reads %v and writes %v, want %v and %v", writes, req.Reads, req.Writes, wantReads, wantWrites)
		}
		if len(req.Marks) != 1 || !bytes.Equal(req.Marks[0].Key, key) || req.Marks[0].Value != commitrequest.LeaderTime {
			t.Errorf("with writes %t, the request has the marks %+v, want the mark of the record", writes, req.Marks)
		}
	}
}

// A transaction has one record, whose mark is of the leader time.
func TestATransactionHasOneRecordOfTheLeaderTime(t *testing.T) {
	tx := New(newSnapshot(7), &counter{}, request(t))
	key := []byte("\x05\x00k")
	if err := tx.Record(commitrequest.Mark{Key: key, Value: commitrequest.HighestObjectID}); err == nil {
		t.Error("Record took a mark of the highest object ID")
	}
	if err := tx.Record(commitrequest.Mark{Key: key, Value: commitrequest.LeaderTime}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Record(commitrequest.Mark{Key: key, Value: commitrequest.LeaderTime}); err == nil {
		t.Error("Record took a second record")
	}
}

// The record counts toward the write limit: a record whose value would take
// the writes over the limit fails with TX_TOO_LARGE.
func TestARecordOverTheWriteLimitFails(t *testing.T) {
	tx := New(newSnapshot(7), &counter{}, request(t))
	key := []byte("\x05\x00k")
	over := account.WritesMax - len(key) - 2*commitrequest.LeaderTimeBytes + 1
	err := tx.Record(commitrequest.Mark{Key: key, Value: commitrequest.LeaderTime, Plus: []uint64{1}, Suffix: make([]byte, over)})
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.TxTooLarge {
		t.Fatalf("Record over the limit = %v, want TX_TOO_LARGE", err)
	}
}

// A statement that reads one range several times records the range once,
// and the account counts it once: a join reads the range of a table again
// for each row of the tables before it. A range with another end is a read
// of its own, also when the bytes of its two ends together are the same,
// and when it has no upper end: the record keeps an empty upper end as
// none. The read of the same range by another statement, and each read of
// one key, are reads of their own. A read that the record has adds nothing
// to the memory of the transaction.
func TestAStatementRecordsARangeThatItReadsAgainOnce(t *testing.T) {
	tx := New(newSnapshot(1, "b", "1"), &counter{}, request(t))
	scan := func(lower string, upper []byte) {
		t.Helper()
		if err := tx.Scan(nil, []byte(lower), upper, func(_, _ []byte) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := tx.BeginStatement(0); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		scan("a", []byte("c"))
	}
	if got := tx.Reads(); len(got) != 1 || tx.acct.ReadRecord() != 2 {
		t.Fatalf("three reads of one range are %d reads of %d bytes, want one read of 2 bytes", len(got), tx.acct.ReadRecord())
	}
	scan("ab", []byte("c"))
	scan("a", []byte("bc"))
	scan("a", nil)
	scan("a", []byte{})
	for range 2 {
		scan("ab", []byte("c"))
		scan("a", nil)
		if _, _, err := tx.Get(nil, []byte("a")); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := tx.BeginStatement(1); err != nil {
		t.Fatal(err)
	}
	scan("a", []byte("c"))
	scan("a", []byte("c"))
	var got []string
	for _, r := range tx.Reads() {
		upper := fmt.Sprintf("%q", r.Upper)
		if r.Upper == nil {
			upper = "nil"
		}
		got = append(got, fmt.Sprintf("%d %q %s", r.Step, r.Lower, upper))
	}
	want := []string{
		`0 "a" "c"`, `0 "ab" "c"`, `0 "a" "bc"`, `0 "a" nil`,
		`0 "a" "a\x00"`, `0 "a" "a\x00"`,
		`1 "a" "c"`,
	}
	if !slices.Equal(got, want) {
		t.Errorf("the record of the reads is %q, want %q", got, want)
	}
	recount(t, "the reads", tx)
	lower, upper := []byte("a"), []byte("c")
	if n := testing.AllocsPerRun(100, func() {
		if err := tx.occ.reads.span(1, nil, lower, upper, nil); err != nil {
			t.Fatal(err)
		}
	}); n != 0 {
		t.Errorf("a read of a range that the record has allocates %v times, want 0", n)
	}
}

// LookupRange reads the keys of a range as Scan reads them: the writes of
// the transaction over its snapshot, without the keys that it deleted. It
// records no read, so the commit request has no range of it. After the
// transaction held its snapshot past the limit, it fails as Scan does.
func TestLookupRangeReadsAsScanAndRecordsNoRead(t *testing.T) {
	s := newSnapshot(1, "a", "1", "b", "2", "c", "3")
	tx := New(s, &counter{}, request(t))
	if err := tx.Put([]byte("bb"), []byte("4")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Delete([]byte("c")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Put([]byte("a"), []byte("5")); err != nil {
		t.Fatal(err)
	}
	read := func(f func(lower, upper []byte, fn func(key, value []byte) error) error) []string {
		t.Helper()
		var got []string
		if err := f([]byte("a"), []byte("d"), func(key, value []byte) error {
			got = append(got, string(key)+"="+string(value))
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return got
	}
	got := read(tx.LookupRange)
	if want := []string{"a=5", "b=2", "bb=4"}; !slices.Equal(got, want) {
		t.Errorf("LookupRange reads %q, want %q", got, want)
	}
	if len(tx.Reads()) != 0 || tx.acct.ReadRecord() != 0 {
		t.Errorf("after LookupRange, the transaction records %d reads of %d bytes, want none", len(tx.Reads()), tx.acct.ReadRecord())
	}
	scan := func(lower, upper []byte, fn func(key, value []byte) error) error {
		return tx.Scan(nil, lower, upper, fn)
	}
	if scanned := read(scan); !slices.Equal(scanned, got) {
		t.Errorf("Scan reads %q, and LookupRange %q, want the same keys", scanned, got)
	}
	s.expired = dberr.New(reasons.SnapshotExpired, "the transaction held its snapshot past the limit")
	if tx.CheckLive() == nil {
		t.Fatal("the check after the expiry passed")
	}
	err := tx.LookupRange([]byte("a"), nil, func(_, _ []byte) error { return nil })
	wantReason(t, "a LookupRange after the check", err, reasons.SnapshotExpired)
}

// A Cursor of a transaction reads each range as LookupRange reads it: the
// writes of the transaction over its snapshot, with no record of a read, in
// the order of the keys and in its reverse. It reads the snapshot through
// one Cursor of the snapshot, which its Close closes. After the transaction
// held its snapshot past the limit, it fails as LookupRange does.
func TestACursorReadsAsLookupRange(t *testing.T) {
	s := newSnapshot(1, "a", "1", "b", "2", "c", "3", "d", "4")
	looked := New(s, &counter{}, request(t))
	cursed := New(s, &counter{}, request(t))
	for _, tx := range []*Tx{looked, cursed} {
		if err := tx.Put([]byte("bb"), []byte("5")); err != nil {
			t.Fatal(err)
		}
		if err := tx.Delete([]byte("c")); err != nil {
			t.Fatal(err)
		}
		if err := tx.Put([]byte("a"), []byte("6")); err != nil {
			t.Fatal(err)
		}
	}
	c, err := cursed.Cursor()
	if err != nil {
		t.Fatal(err)
	}
	ranges := [][2]string{{"a", "c"}, {"c", "e"}, {"a", "b"}, {"bb", ""}}
	for _, r := range ranges {
		read := func(scan func(lower, upper []byte, fn func(key, value []byte) error) error) []string {
			t.Helper()
			var upper []byte
			if r[1] != "" {
				upper = []byte(r[1])
			}
			var got []string
			if err := scan([]byte(r[0]), upper, func(key, value []byte) error {
				got = append(got, string(key)+"="+string(value))
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			return got
		}
		if got, want := read(c.LookupRange), read(looked.LookupRange); !slices.Equal(got, want) {
			t.Errorf("the cursor reads %q in [%q, %q), want %q as LookupRange", got, r[0], r[1], want)
		}
		if got, want := read(c.LookupRangeReverse), read(looked.LookupRangeReverse); !slices.Equal(got, want) {
			t.Errorf("the cursor reads %q in [%q, %q) in reverse, want %q as LookupRangeReverse", got, r[0], r[1], want)
		}
	}
	if reads := cursed.Reads(); len(reads) != 0 {
		t.Errorf("the cursor records the reads %v, want none", reads)
	}
	s.expired = dberr.New(reasons.SnapshotExpired, "the transaction held its snapshot past the limit")
	err = c.LookupRange([]byte("a"), nil, func(_, _ []byte) error { return nil })
	wantReason(t, "a read of the cursor after the expiry", err, reasons.SnapshotExpired)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	sc := c.(*txCursor).state.c.(*memCursor)
	if sc.scans != 2*len(ranges) || sc.closes != 1 {
		t.Errorf("the cursor of the snapshot read %d ranges and closed %d times, want %d and 1", sc.scans, sc.closes, 2*len(ranges))
	}
}

// namedSource is a source of reads whose name is the name of a table. It
// counts the calls of ReadName.
type namedSource struct {
	table string
	calls int
}

func (s *namedSource) ReadName() catalog.ReadName {
	s.calls++
	return catalog.ReadName{Schema: "public", Object: s.table, KeyType: "PRIMARY_KEY", RangeColumns: []string{"id"}}
}

// The record of the reads names each read by its source, and asks a source
// for its name once for each statement that reads through it. A range that
// a statement read before keeps the name of its first source, and a read
// with no source has no name. The names do not count in the account of the
// transaction. A request that reads only the record of an idempotency key
// names no read.
func TestTheRecordNamesEachReadByItsSource(t *testing.T) {
	tx := New(newSnapshot(3, "a", "1", "b", "2"), &counter{}, request(t))
	first, second := &namedSource{table: "first"}, &namedSource{table: "second"}
	scan := func(src catalog.ReadSource, lower, upper string) {
		t.Helper()
		if err := tx.Scan(src, []byte(lower), []byte(upper), func(_, _ []byte) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := tx.BeginStatement(0); err != nil {
		t.Fatal(err)
	}
	scan(first, "a", "b")
	if _, _, err := tx.Get(first, []byte("b")); err != nil {
		t.Fatal(err)
	}
	scan(second, "a", "b")
	scan(second, "c", "d")
	if _, _, err := tx.Get(nil, []byte("e")); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.BeginStatement(1); err != nil {
		t.Fatal(err)
	}
	scan(first, "f", "g")
	recount(t, "the reads with sources", tx)
	if first.calls != 2 || second.calls != 1 {
		t.Errorf("the record asked the first source %d times and the second %d times for their names, want 2 and 1", first.calls, second.calls)
	}
	if err := tx.Put([]byte("w"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := tx.Request(); err != nil {
		t.Fatal(err)
	}
	named := func(table string) catalog.ReadName {
		return catalog.ReadName{Schema: "public", Object: table, KeyType: "PRIMARY_KEY", RangeColumns: []string{"id"}}
	}
	for i, want := range []Conflicted{
		{Step: 0, InStep: true, Name: named("first"), Named: true},
		{Step: 0, InStep: true, Name: named("first"), Named: true},
		{Step: 0, InStep: true, Name: named("second"), Named: true},
		{Step: 0, InStep: true},
		{Step: 1, InStep: true, Name: named("first"), Named: true},
	} {
		if got := tx.Conflicted(i); !reflect.DeepEqual(got, want) {
			t.Errorf("the read %d of the request is %+v, want %+v", i, got, want)
		}
	}

	keyed := New(newSnapshot(3), &counter{}, request(t))
	if _, _, err := keyed.Get(first, []byte("k")); err != nil {
		t.Fatal(err)
	}
	if err := keyed.Record(commitrequest.Mark{Key: []byte("r"), Value: commitrequest.LeaderTime}); err != nil {
		t.Fatal(err)
	}
	req, _, err := keyed.Request()
	if err != nil || len(req.Reads) != 1 {
		t.Fatalf("the request of a transaction with a record alone = %+v, %v, want one read", req, err)
	}
	if got := keyed.Conflicted(0); !reflect.DeepEqual(got, Conflicted{}) {
		t.Errorf("the read of the record of the idempotency key is %+v, want no statement and no name", got)
	}
}

func TestScanReverseMergesBufferedWritesAndRecordsReads(t *testing.T) {
	tx := New(newSnapshot(5, "a", "1", "b", "2", "c", "3", "d", "4", "e", "5"), &counter{}, request(t))
	if err := tx.Put([]byte("b"), []byte("22")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Put([]byte("c5"), []byte("35")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Delete([]byte("d")); err != nil {
		t.Fatal(err)
	}
	deleteRange(t, tx, []byte("a"), []byte("b"))

	var got []string
	err := tx.ScanReverse(nil, []byte("a"), []byte("z"), func(k, v []byte) error {
		got = append(got, string(k)+"="+string(v))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"e=5", "c5=35", "c=3", "b=22"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("ScanReverse got %v, want %v", got, want)
	}

	// LookupRangeReverse must NOT record reads unless RecordReadRange is called.
	tx2 := New(newSnapshot(5, "a", "1", "b", "2", "c", "3", "d", "4", "e", "5"), &counter{}, request(t))
	stop := errors.New("stop")
	var got2 []string
	err = tx2.LookupRangeReverse([]byte("b"), []byte("e"), func(k, v []byte) error {
		got2 = append(got2, string(k)+"="+string(v))
		if len(got2) == 2 {
			return stop
		}
		return nil
	})
	if !errors.Is(err, stop) {
		t.Fatalf("LookupRangeReverse err = %v, want stop", err)
	}
	if !reflect.DeepEqual(got2, []string{"d=4", "c=3"}) {
		t.Fatalf("LookupRangeReverse got %v, want [d=4 c=3]", got2)
	}
	if err := tx2.RecordReadRange(nil, []byte("c"), []byte("e")); err != nil {
		t.Fatal(err)
	}
	if err := tx2.Put([]byte("w"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	req, _, err := tx2.Request()
	if err != nil {
		t.Fatal(err)
	}
	if len(req.Reads) != 1 || string(req.Reads[0].Lower) != "c" || string(req.Reads[0].Upper) != "e" {
		t.Fatalf("RecordReadRange recorded %+v, want [c, e)", req.Reads)
	}
}

func fixedTimeTemplate(t *testing.T, placeholder []byte, off int) commitrequest.ValueTemplate {
	t.Helper()
	tmpl, err := commitrequest.NewValueTemplate(placeholder, commitrequest.FillSpan{
		Offset: off,
		Len:    8,
		Value:  commitrequest.FillCommitTimeMicrosLE64,
	})
	if err != nil {
		t.Fatal(err)
	}
	return tmpl
}

// A put of PutOnCommit reads as its placeholder in the transaction, counts
// the size of its placeholder, and emits one CommitFill for the key without a
// duplicate TablePut in req.Mutations.
func TestAPutOnCommitWritesTheValueOfTheCommitTime(t *testing.T) {
	key, other := catalog.DescriptorKey(9), catalog.DescriptorKey(10)
	placeholder := []byte("12345678")
	tmpl := fixedTimeTemplate(t, placeholder, 0)
	tx := New(newSnapshot(1), &counter{}, request(t))
	if err := tx.PutOnCommit(key, tmpl); err != nil {
		t.Fatal(err)
	}
	if err := tx.Put(other, []byte("v")); err != nil {
		t.Fatal(err)
	}
	if v, ok, err := tx.Lookup(key); err != nil || !ok || !bytes.Equal(v, placeholder) {
		t.Fatalf("Lookup of the put = %q, %v, %v, want the placeholder", v, ok, err)
	}
	if got, want := tx.acct.Writes(), int64(len(key)+len(placeholder)+len(other)+1); got != want {
		t.Errorf("the size of the writes is %d, want %d", got, want)
	}
	recount(t, "a put on the commit", tx)
	req, failure, err := tx.Request()
	if err != nil || failure != nil {
		t.Fatalf("Request = %v, %v, want nil", failure, err)
	}
	if req.Finalize != nil || req.EmitCompletion.IsSome() {
		t.Fatal("Request with PutOnCommit set Finalize or EmitCompletion, want declarative CommitFills")
	}
	if !req.CatalogChange.IsSome() {
		t.Error("the request of a put of a descriptor does not change the catalog")
	}
	if len(req.CommitFills) != 1 || !bytes.Equal(req.CommitFills[0].Key, key) {
		t.Fatalf("req.CommitFills = %+v, want single fill for %x", req.CommitFills, key)
	}
	for _, m := range req.Mutations {
		if p, ok := m.(logentry.TablePut); ok && bytes.Equal(p.Key, key) {
			t.Errorf("req.Mutations also contains TablePut for CommitFill key %x", key)
		}
	}
	at := ids.EpochMicros(1_700_000_000_123_456)
	got, err := req.CommitFills[0].Template.Materialize(at, commitrequest.CommitPos{})
	if err != nil {
		t.Fatalf("Materialize: %v", err)
	}
	want := binary.LittleEndian.AppendUint64(nil, uint64(at))
	if !bytes.Equal(got, want) {
		t.Errorf("Materialize = %x, want %x", got, want)
	}
	if v, _, _ := tx.Lookup(key); !bytes.Equal(v, placeholder) {
		t.Errorf("Materialize changed the write of the transaction to %q", v)
	}
}

// A later write of the key replaces a put of PutOnCommit, and PutOnCommit
// rejects uninitialized or variable-length templates before mutating tx.
func TestAPutOnCommitKeepsItsSize(t *testing.T) {
	key := catalog.DescriptorKey(9)
	tx := New(newSnapshot(1), &counter{}, request(t))
	if err := tx.PutOnCommit(key, fixedTimeTemplate(t, []byte("12345678"), 0)); err != nil {
		t.Fatal(err)
	}
	if err := tx.Put(key, []byte("v")); err != nil {
		t.Fatal(err)
	}
	if req, _, err := tx.Request(); err != nil || len(req.CommitFills) != 0 || req.Finalize != nil || req.EmitCompletion.IsSome() {
		t.Fatalf("Request after a put over the put on the commit = %v, fills=%d, finalize=%v, emitCompletion=%v, want none", err, len(req.CommitFills), req.Finalize != nil, req.EmitCompletion.IsSome())
	}

	tx = New(newSnapshot(1), &counter{}, request(t))
	if err := tx.PutOnCommit(key, commitrequest.ValueTemplate{}); err == nil {
		t.Error("PutOnCommit accepted zero ValueTemplate")
	}
	varLenTmpl, err := commitrequest.NewValueTemplate([]byte{1}, commitrequest.FillSpan{
		Offset: 0,
		Len:    1,
		Value:  commitrequest.FillCommitTimeProtoInt64,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.PutOnCommit(key, varLenTmpl); err == nil {
		t.Error("PutOnCommit accepted variable-length ValueTemplate (PlaceholderLen != MaxEncodedLen)")
	}
	if !tx.WroteNothing() || tx.acct.Writes() != 0 {
		t.Errorf("rejected PutOnCommit mutated tx: wrote=%v bytes=%d", !tx.WroteNothing(), tx.acct.Writes())
	}
}

// BuildAgain emits the CommitFill template of PutOnCommit cleanly and
// CatalogChange distinguishes catalog-key fills from non-catalog data fills.
func TestAPutOnCommitFillsTheMutationsBuiltAgain(t *testing.T) {
	dataKey := []byte("\x00data-fill")
	tmpl := fixedTimeTemplate(t, []byte("........"), 0)
	tx := New(newSnapshot(3), &counter{}, request(t))
	if err := tx.PutOnCommit(dataKey, tmpl); err != nil {
		t.Fatal(err)
	}
	req, _, err := tx.Request()
	if err != nil || len(req.CommitFills) != 1 || req.Finalize != nil || req.EmitCompletion.IsSome() {
		t.Fatalf("Request = %v, fills=%d, finalize=%v, emitCompletion=%v", err, len(req.CommitFills), req.Finalize != nil, req.EmitCompletion.IsSome())
	}
	if req.CatalogChange.IsSome() {
		t.Fatalf("non-catalog CommitFill key %x set req.CatalogChange", dataKey)
	}
	again, err := tx.BuildAgain(req, newSnapshot(9), catalog.NewVersions().Take(6), shapes{})
	if err != nil {
		t.Fatal(err)
	}
	if len(again.Mutations) != 0 || len(again.CommitFills) != 1 || !bytes.Equal(again.CommitFills[0].Key, dataKey) {
		t.Fatalf("BuildAgain mutations=%+v fills=%+v, want 0 mutations and 1 fill", again.Mutations, again.CommitFills)
	}
	at := ids.EpochMicros(7_000_000)
	got, err := again.CommitFills[0].Template.Materialize(at, commitrequest.CommitPos{})
	if err != nil {
		t.Fatal(err)
	}
	want := binary.LittleEndian.AppendUint64(nil, uint64(at))
	if !bytes.Equal(got, want) {
		t.Errorf("Materialize after BuildAgain = %x, want %x", got, want)
	}

	catKey := catalog.DescriptorKey(42)
	catTx := New(newSnapshot(3), &counter{}, request(t))
	if err := catTx.PutOnCommit(catKey, tmpl); err != nil {
		t.Fatal(err)
	}
	catReq, _, err := catTx.Request()
	if err != nil {
		t.Fatal(err)
	}
	if !catReq.CatalogChange.IsSome() {
		t.Fatalf("catalog CommitFill key %x did not set req.CatalogChange", catKey)
	}
}

type failingReadSnapshot struct {
	*memSnapshot
	getErr  error
	scanErr error
}

func (s *failingReadSnapshot) Get(key []byte) ([]byte, bool, error) {
	if s.getErr != nil {
		return nil, false, s.getErr
	}
	return s.memSnapshot.Get(key)
}

func (s *failingReadSnapshot) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	if s.scanErr != nil {
		return s.scanErr
	}
	return s.memSnapshot.Scan(lower, upper, fn)
}

type scanPrecondition struct{ stopErr error }

func (scanPrecondition) precondition() {}

func (p scanPrecondition) Check(state State) error {
	if p.stopErr != nil {
		return state.Scan([]byte("a"), []byte("z"), func(_, _ []byte) error { return p.stopErr })
	}
	return state.Scan([]byte("a"), []byte("z"), func(_, _ []byte) error { return nil })
}

func TestCheckPreconditionsSeparatesSnapshotErrorsFromFailures(t *testing.T) {
	want := errors.New("snapshot io failed")
	tx := New(&failingReadSnapshot{memSnapshot: newSnapshot(1), getErr: want}, &counter{}, request(t))
	tx.Require(keyIs{key: []byte("k"), want: []byte("v")})
	if _, failure, err := tx.Request(); !errors.Is(err, want) || failure != nil {
		t.Fatalf("Get failure: (failure=%v, err=%v), want (nil, %v)", failure, err, want)
	}

	tx = New(&failingReadSnapshot{memSnapshot: newSnapshot(1), scanErr: want}, &counter{}, request(t))
	tx.Require(scanPrecondition{})
	if _, failure, err := tx.Request(); !errors.Is(err, want) || failure != nil {
		t.Fatalf("Scan failure: (failure=%v, err=%v), want (nil, %v)", failure, err, want)
	}

	cbErr := errors.New("precondition mismatch")
	ms := newSnapshot(1)
	ms.values["b"] = []byte("1")
	tx = New(&failingReadSnapshot{memSnapshot: ms}, &counter{}, request(t))
	tx.Require(scanPrecondition{stopErr: cbErr})
	if _, failure, err := tx.Request(); err != nil || !errors.Is(failure, cbErr) {
		t.Fatalf("Scan callback failure: (failure=%v, err=%v), want (%v, nil)", failure, err, cbErr)
	}
}
