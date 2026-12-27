package account

import (
	"context"
	"errors"
	"maps"
	"os"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }

// newTransaction returns the account of a transaction of a request of a
// client, whose snapshot never ends.
func newTransaction(t *testing.T) *Transaction {
	return NewRequest(t.Context(), tenant.Key{}, User).Transaction(func() error { return nil })
}

// wantLimit fails the test when err is not the error want with the
// metadata limit.
func wantLimit(t *testing.T, what string, err error, want reasons.Error, limit string) {
	t.Helper()
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() != want {
		t.Fatalf("%s = %v, want the error %s", what, err, want.Reason())
	}
	m, err := connectproto.UnmarshalErrorDetail(e.Wire("t").Details()[0])
	if err != nil {
		t.Fatal(err)
	}
	if got := m.(*errdetails.ErrorInfo).GetMetadata(); !maps.Equal(got, map[string]string{"limit": limit}) {
		t.Errorf("%s has the metadata %v, want limit=%s", what, got, limit)
	}
}

// limit is one limit of a request in bytes: how to add n bytes to a new
// account, and how to read the count.
type limit struct {
	name   string
	max    int
	reason reasons.Error
	// metadata is the value of the metadata limit of its error.
	metadata string
	// start returns the functions that add n bytes to a new account, and
	// that read its count.
	start func(t *testing.T) (add func(n int) error, count func() int64)
}

// limits are the limits of a request in bytes. Each one adds its bytes by
// one of its rules.
var limits = []limit{
	{"the writes of a transaction", WritesMax, reasons.TxTooLarge, "writes", func(t *testing.T) (func(int) error, func() int64) {
		tx := newTransaction(t)
		// Each write is a new key of one byte, and a value of the rest.
		keys := 0
		return func(n int) error {
			keys++
			return tx.Write([]byte{byte(keys)}, make([]byte, n-1))
		}, tx.Writes
	}},
	{"the record of the reads of a transaction", ReadRecordMax, reasons.TxTooLarge, "read_record", func(t *testing.T) (func(int) error, func() int64) {
		tx := newTransaction(t)
		// A read of a range of n bytes, or of one key when n is 1.
		return func(n int) error {
			if n == 1 {
				return tx.ReadKey([]byte{0})
			}
			return tx.ReadRange(make([]byte, n/2), make([]byte, n-n/2))
		}, tx.ReadRecord
	}},
	{"the record of the reads of a transaction by a change of size", ReadRecordMax, reasons.TxTooLarge, "read_record", func(t *testing.T) (func(int) error, func() int64) {
		tx := newTransaction(t)
		return func(n int) error { return tx.AddReadRecord(int64(n)) }, tx.ReadRecord
	}},
	{"the working memory of a statement", MemoryMax, reasons.SizeLimitExceeded, "statement_memory", func(t *testing.T) (func(int) error, func() int64) {
		st := newTransaction(t).Statement()
		return st.Hold, st.Memory
	}},
}

// TestEachLimitOfARequestAcceptsTheLimitAndRefusesOneByteMore fills each
// limit of a request in bytes. The account accepts the limit, in one step
// and after a smaller step. It refuses one byte more, in one step and at the
// limit, and then does not count the refused bytes.
func TestEachLimitOfARequestAcceptsTheLimitAndRefusesOneByteMore(t *testing.T) {
	for _, l := range limits {
		t.Run(l.name, func(t *testing.T) {
			add, count := l.start(t)
			if err := add(l.max); err != nil || count() != int64(l.max) {
				t.Fatalf("an add of the limit of %d bytes = %v with the count %d, want nil and the limit", l.max, err, count())
			}

			add, count = l.start(t)
			wantLimit(t, "an add of the limit and one byte more", add(l.max+1), l.reason, l.metadata)
			if count() != 0 {
				t.Errorf("the count after the refused add is %d, want 0", count())
			}

			add, count = l.start(t)
			if err := add(1000); err != nil {
				t.Fatal(err)
			}
			if err := add(l.max - 1000); err != nil || count() != int64(l.max) {
				t.Fatalf("an add up to the limit = %v with the count %d, want nil and the limit", err, count())
			}
			wantLimit(t, "an add of one byte at the limit", add(1), l.reason, l.metadata)
			if count() != int64(l.max) {
				t.Errorf("the count after the refused byte is %d, want the limit %d", count(), l.max)
			}
		})
	}
}

// The working memory of a statement counts the rows of its scopes until
// each is released. A scope counts the rows that it holds itself, the
// limit is the limit of the statement with all its scopes, and a refused
// row counts nowhere. After the release of a scope, the statement holds as
// much as before the scope, so a part that runs many times, each in a scope
// of its own, holds only the rows of one run.
func TestAScopeOfAStatementCountsItsRowsUntilItsRelease(t *testing.T) {
	st := newTransaction(t).Statement()
	if err := st.Hold(1000); err != nil {
		t.Fatal(err)
	}
	outer := st.Scope()
	if outer.Transaction() != st.Transaction() {
		t.Error("the scope has another transaction than its statement")
	}
	if err := outer.Hold(200); err != nil {
		t.Fatal(err)
	}
	inner := outer.Scope()
	if err := inner.Hold(30); err != nil || st.Memory() != 1230 || outer.Memory() != 200 || inner.Memory() != 30 {
		t.Fatalf("after the holds: %v, the statement %d, the outer scope %d, the inner scope %d; want 1230, 200, and 30", err, st.Memory(), outer.Memory(), inner.Memory())
	}
	// The limit is the limit of the statement: the scopes fill it together.
	if err := inner.Hold(MemoryMax - 1230); err != nil || st.Memory() != MemoryMax {
		t.Fatalf("a hold of a scope up to the limit = %v with the count %d, want nil and the limit", err, st.Memory())
	}
	for _, s := range []*Statement{st, outer, inner} {
		before := s.Memory()
		wantLimit(t, "a hold of one byte at the limit", s.Hold(1), reasons.SizeLimitExceeded, "statement_memory")
		if s.Memory() != before || st.Memory() != MemoryMax {
			t.Errorf("the counts after the refused byte are %d and %d, want %d and the limit", s.Memory(), st.Memory(), before)
		}
	}
	inner.Release()
	if st.Memory() != 1200 || inner.Memory() != 0 || outer.Memory() != 200 {
		t.Errorf("after the release of the inner scope: the statement %d, the inner scope %d, the outer scope %d; want 1200, 0, and 200", st.Memory(), inner.Memory(), outer.Memory())
	}
	outer.Release()
	if st.Memory() != 1000 {
		t.Errorf("the statement holds %d bytes after the release of its scopes, want 1000", st.Memory())
	}
	// A part that runs once for each row holds the rows of one run.
	for range 100 {
		run := st.Scope()
		if err := run.Hold(MemoryMax - 1000); err != nil {
			t.Fatalf("a run that fills the working memory: %v", err)
		}
		run.Release()
	}
	if st.Memory() != 1000 {
		t.Errorf("the statement holds %d bytes after the runs, want 1000", st.Memory())
	}
}

// A transaction keeps its first failure. After a refused write, it refuses
// every growth of its writes and of its record of the reads with that
// failure, also a growth within the limits. It still counts the writes that
// shrink and the writes that leave, so the count stays the size of the
// content.
func TestATransactionThatFailedCountsOnlyWhatShrinks(t *testing.T) {
	tx := newTransaction(t)
	if err := tx.Write([]byte("a"), make([]byte, 99)); err != nil {
		t.Fatal(err)
	}
	if err := tx.Write([]byte("b"), make([]byte, WritesMax)); err == nil {
		t.Fatal("a write over the limit = nil, want TX_TOO_LARGE")
	}
	first := tx.Err()
	for what, err := range map[string]error{
		"a new write":                tx.Write([]byte("c"), nil),
		"a write that grows a value": tx.Replace([]byte("a"), make([]byte, 99), make([]byte, 100)),
		"a read of a key":            tx.ReadKey([]byte("c")),
		"a check":                    tx.Check(),
		"a pass":                     tx.Pass(0),
	} {
		if !errors.Is(err, first) {
			t.Errorf("%s after the failure = %v, want the first failure %v", what, err, first)
		}
	}
	if tx.Writes() != 100 || tx.ReadRecord() != 0 {
		t.Errorf("the counts after the refusals are %d and %d, want 100 and 0", tx.Writes(), tx.ReadRecord())
	}
	if err := tx.Replace([]byte("a"), make([]byte, 99), nil); err != nil || tx.Writes() != 1 {
		t.Errorf("a delete that replaces the value = %v with the writes %d, want nil and 1", err, tx.Writes())
	}
	tx.Unwrite([]byte("a"), nil)
	if tx.Writes() != 0 {
		t.Errorf("the writes after the write left are %d, want 0", tx.Writes())
	}
}

// Pass checks the transaction after passWork turns of a loop, and after
// fewer turns when they handle many bytes. The snapshot ends during a loop,
// so the loop stops at the next check, and each later pass fails at once.
func TestPassChecksAfterAFixedAmountOfWork(t *testing.T) {
	expired := dberr.New(reasons.SnapshotExpired, "the transaction held its snapshot past the limit")
	var end error
	checks := 0
	tx := NewRequest(t.Context(), tenant.Key{}, User).Transaction(func() error {
		checks++
		return end
	})
	for range passWork - 1 {
		if err := tx.Pass(0); err != nil {
			t.Fatal(err)
		}
	}
	if checks != 0 {
		t.Fatalf("%d checks after %d turns, want none", checks, passWork-1)
	}
	if err := tx.Pass(0); err != nil || checks != 1 {
		t.Fatalf("the turn %d = %v after %d checks, want nil after 1", passWork, err, checks)
	}
	if err := tx.Pass((passWork - 1) * passUnitBytes); err != nil || checks != 2 {
		t.Fatalf("a turn of %d KiB = %v after %d checks, want nil after 2", passWork-1, err, checks)
	}

	turns := 0
	for err := error(nil); err == nil; turns++ {
		if turns == 10 {
			end = expired
		}
		err = tx.Pass(0)
	}
	if turns != passWork || checks != 3 {
		t.Errorf("the loop stopped after %d turns and %d checks, want %d turns and 3 checks", turns, checks, passWork)
	}
	if err := tx.Pass(0); !errors.Is(err, expired) || checks != 3 {
		t.Errorf("a pass after the end = %v after %d checks, want the end without a check", err, checks)
	}
}

func TestPassRowsCountsBatchRowsAndBytes(t *testing.T) {
	expired := dberr.New(reasons.SnapshotExpired, "the transaction held its snapshot past the limit")
	var end error
	checks := 0
	tx := NewRequest(t.Context(), tenant.Key{}, User).Transaction(func() error {
		checks++
		return end
	})
	st := tx.Statement()
	if err := st.PassRows(500, 0); err != nil || checks != 0 {
		t.Fatalf("PassRows(500, 0) = %v after %d checks, want nil and 0", err, checks)
	}
	if err := st.PassRows(-50, -4096); err != nil || checks != 0 {
		t.Fatalf("PassRows(-50, -4096) = %v after %d checks, want nil and 0", err, checks)
	}
	if err := st.PassRows(passWork-501, 0); err != nil || checks != 0 {
		t.Fatalf("PassRows(%d, 0) = %v after %d checks, want nil and 0", passWork-501, err, checks)
	}
	if err := st.PassRows(1, 0); err != nil || checks != 1 {
		t.Fatalf("PassRows(1, 0) at threshold = %v after %d checks, want nil and 1", err, checks)
	}
	if err := st.PassRows(2048, 0); err != nil || checks != 2 {
		t.Fatalf("PassRows(2048, 0) = %v after %d checks, want nil and 2", err, checks)
	}
	if err := st.PassRows(0, passWork*passUnitBytes); err != nil || checks != 3 {
		t.Fatalf("PassRows(0, %d) = %v after %d checks, want nil and 3", passWork*passUnitBytes, err, checks)
	}
	end = expired
	if err := st.PassRows(2048, 0); !errors.Is(err, expired) || checks != 4 {
		t.Fatalf("PassRows after expiry = %v after %d checks, want expired and 4", err, checks)
	}
	if err := st.PassRows(2048, 0); !errors.Is(err, expired) || checks != 4 {
		t.Fatalf("second PassRows after expiry = %v after %d checks, want cached expired and 4", err, checks)
	}
}

// Check reports the cancellation of the request before the end of the
// snapshot, and keeps reporting it.
func TestCheckReportsTheCancellationOfTheRequest(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	tx := NewRequest(ctx, tenant.Key{}, User).Transaction(func() error {
		return dberr.New(reasons.SnapshotExpired, "the transaction held its snapshot past the limit")
	})
	cancel()
	if err := tx.Check(); !errors.Is(err, context.Canceled) {
		t.Errorf("a check after the cancellation = %v, want context.Canceled", err)
	}
	if err := tx.Pass(0); !errors.Is(err, context.Canceled) {
		t.Errorf("a pass after the cancellation = %v, want context.Canceled", err)
	}
}

// A request carries its tenant and the class of its work to its accounts.
func TestARequestCarriesItsTenantAndItsClass(t *testing.T) {
	acme, err := tenant.Parse(typestest.TenantTypeID, "acme", "the tenant ID")
	if err != nil {
		t.Fatalf("parse the tenant ID acme: %v", err)
	}
	r := NewRequest(t.Context(), acme, Background)
	tx := r.Transaction(func() error { return nil })
	id, ok := tx.Statement().Transaction().Request().Tenant().Get()
	if !ok || id != "acme" || tx.Request().Class() != Background {
		t.Errorf("the request has the tenant %q (%t) and the class %d, want acme and Background", id, ok, tx.Request().Class())
	}
}

// ReleaseBytes frees held bytes on both a root Statement and a nested Scope so
// bounded eviction structures stay within MemoryMax.
func TestStatementReleaseBytesFreesMemory(t *testing.T) {
	st := newTransaction(t).Statement()
	sc := st.Scope()
	half := MemoryMax / 2
	for range 10 {
		if err := sc.Hold(half); err != nil {
			t.Fatalf("Hold(%d) failed: %v", half, err)
		}
		if st.Memory() != int64(half) || sc.Memory() != int64(half) {
			t.Fatalf("after Hold: st=%d sc=%d, want %d", st.Memory(), sc.Memory(), half)
		}
		sc.ReleaseBytes(half)
		if st.Memory() != 0 || sc.Memory() != 0 {
			t.Fatalf("after ReleaseBytes: st=%d sc=%d, want 0", st.Memory(), sc.Memory())
		}
	}
	if err := sc.Hold(100); err != nil {
		t.Fatal(err)
	}
	sc.ReleaseBytes(40)
	if st.Memory() != 60 || sc.Memory() != 60 {
		t.Fatalf("after partial ReleaseBytes: st=%d sc=%d, want 60", st.Memory(), sc.Memory())
	}
	sc.Release()
	if st.Memory() != 0 || sc.Memory() != 0 {
		t.Fatalf("after Scope.Release: st=%d sc=%d, want 0", st.Memory(), sc.Memory())
	}
	if err := st.Hold(200); err != nil {
		t.Fatal(err)
	}
	st.ReleaseBytes(80)
	if st.Memory() != 120 {
		t.Fatalf("root st.Memory() = %d, want 120", st.Memory())
	}
}

// ActiveScopes and PeakMemory track open child scopes and peak statement
// working memory across nested scopes, double releases, and reused scopes.
func TestStatementScopeAuditAndPeakMemory(t *testing.T) {
	st := newTransaction(t).Statement()
	if st.ActiveScopes() != 0 || st.PeakMemory() != 0 {
		t.Fatalf("initial ActiveScopes=%d PeakMemory=%d, want 0, 0", st.ActiveScopes(), st.PeakMemory())
	}
	s1 := st.Scope()
	s2 := s1.Scope()
	if st.ActiveScopes() != 2 || s1.ActiveScopes() != 2 || s2.ActiveScopes() != 2 {
		t.Fatalf("after 2 Scope(): ActiveScopes = (%d, %d, %d), want (2, 2, 2)", st.ActiveScopes(), s1.ActiveScopes(), s2.ActiveScopes())
	}
	if err := s1.Hold(1000); err != nil {
		t.Fatal(err)
	}
	if err := s2.Hold(2500); err != nil {
		t.Fatal(err)
	}
	if st.PeakMemory() != 3500 || s2.PeakMemory() != 3500 {
		t.Fatalf("PeakMemory = (%d, %d), want 3500", st.PeakMemory(), s2.PeakMemory())
	}
	s2.Release()
	// Double release must be a no-op and not underflow ActiveScopes.
	s2.Release()
	if st.ActiveScopes() != 1 || st.Memory() != 1000 || st.PeakMemory() != 3500 {
		t.Fatalf("after s2.Release() x2: scopes=%d mem=%d peak=%d, want 1, 1000, 3500", st.ActiveScopes(), st.Memory(), st.PeakMemory())
	}
	// Reusing a released scope via Hold reactivates it cleanly.
	if err := s2.Hold(500); err != nil {
		t.Fatal(err)
	}
	if st.ActiveScopes() != 2 || st.Memory() != 1500 {
		t.Fatalf("after s2 reuse: scopes=%d mem=%d, want 2, 1500", st.ActiveScopes(), st.Memory())
	}
	s2.Release()
	s1.Release()
	if st.ActiveScopes() != 0 || st.Memory() != 0 || st.PeakMemory() != 3500 {
		t.Fatalf("after all released: scopes=%d mem=%d peak=%d, want 0, 0, 3500", st.ActiveScopes(), st.Memory(), st.PeakMemory())
	}
}

// A RowError counts 64 bytes, its reason, its message, and each key and
// value of its metadata.
func TestTheSizeOfARowErrorAndOfAReturnedRowIndex(t *testing.T) {
	re := dberr.RowError{RowIndex: 9, Reason: reasons.CheckViolation, Message: "the row breaks the CHECK constraint c", Metadata: map[string]string{"constraint": "c", "objectName": "app.t"}}
	want := 64 + len("CHECK_VIOLATION") + len(re.Message) + len("constraint") + len("c") + len("objectName") + len("app.t")
	if got := RowErrorMemorySize(re); got != want {
		t.Errorf("RowErrorMemorySize = %d, want %d", got, want)
	}
	if got := RowErrorMemorySize(dberr.RowError{Reason: reasons.DivisionByZero}); got != 64+len("DIVISION_BY_ZERO") {
		t.Errorf("RowErrorMemorySize of an error without message and metadata = %d, want %d", got, 64+len("DIVISION_BY_ZERO"))
	}
}

// A reverse bitmap read counts its prefix and the canonical encoding of its
// row IDs. A change of the size of a read can shrink the record, also at the
// limit, and then lets the record grow again by as much.
func TestTheRecordOfTheReadsShrinksByANegativeChange(t *testing.T) {
	if got := ReverseBitmapReadSize([]byte("prefix"), 11); got != 17 {
		t.Fatalf("the size of a reverse bitmap read is %d, want 17", got)
	}
	tx := newTransaction(t)
	if err := tx.AddReadRecord(ReadRecordMax); err != nil {
		t.Fatal(err)
	}
	if err := tx.AddReadRecord(-100); err != nil || tx.ReadRecord() != ReadRecordMax-100 {
		t.Fatalf("a shrink of 100 bytes at the limit = %v with the record of %d bytes, want nil and %d", err, tx.ReadRecord(), ReadRecordMax-100)
	}
	if err := tx.AddReadRecord(100); err != nil || tx.ReadRecord() != ReadRecordMax {
		t.Fatalf("a growth of 100 bytes after the shrink = %v with the record of %d bytes, want nil and the limit", err, tx.ReadRecord())
	}
	wantLimit(t, "a growth of one byte at the limit", tx.AddReadRecord(1), reasons.TxTooLarge, "read_record")
	if tx.ReadRecord() != ReadRecordMax {
		t.Errorf("the record after the refused growth is %d bytes, want the limit", tx.ReadRecord())
	}
}

// The ORDER BY key of each row of a page is at most PageOrderKeyMax bytes.
// Each key counts alone, not added to the others, and the statement keeps
// the largest, also of the keys that its scopes record. A key one byte over
// the limit fails with SIZE_LIMIT_EXCEEDED, and the peak does not count it.
func TestThePageOrderKeyOfARowIsAtMostTheLimit(t *testing.T) {
	st := newTransaction(t).Statement()
	for _, size := range []int{1000, PageOrderKeyMax - 1000, 2000} {
		if err := st.RecordPageOrderKey(size); err != nil {
			t.Fatalf("a key of %d bytes = %v, want nil", size, err)
		}
	}
	if got := st.MaxPageOrderKeyBytes(); got != PageOrderKeyMax-1000 {
		t.Fatalf("the peak key is %d, want %d", got, PageOrderKeyMax-1000)
	}
	scope := st.Scope()
	if err := scope.RecordPageOrderKey(PageOrderKeyMax); err != nil {
		t.Fatalf("a key of the limit in a scope = %v, want nil", err)
	}
	scope.Release()
	wantLimit(t, "a key of the limit and one byte more", st.RecordPageOrderKey(PageOrderKeyMax+1), reasons.SizeLimitExceeded, "page_order_key")
	if got := st.MaxPageOrderKeyBytes(); got != PageOrderKeyMax {
		t.Errorf("the peak key after the refused key is %d, want the limit %d", got, PageOrderKeyMax)
	}
}

func TestStatementComputedValueAndScanBytesOnRootAndScopes(t *testing.T) {
	st := newTransaction(t).Statement()
	if st.MaxValueBytes() != 0 || st.ScannedBytes() != 0 {
		t.Fatalf("initial MaxValueBytes=%d ScannedBytes=%d, want 0, 0", st.MaxValueBytes(), st.ScannedBytes())
	}
	st.RecordComputedValue(0)
	st.RecordComputedValue(-5)
	st.RecordComputedValue(128)
	sc := st.Scope()
	sc.RecordComputedValue(64)
	sc.RecordComputedValue(512)
	sc.AddScanBytes(0)
	sc.AddScanBytes(300)
	sc.Release()
	st.AddScanBytes(700)
	if got := st.MaxValueBytes(); got != 512 {
		t.Errorf("st.MaxValueBytes() = %d, want 512", got)
	}
	if got := sc.MaxValueBytes(); got != 512 {
		t.Errorf("sc.MaxValueBytes() = %d, want 512", got)
	}
	if got := st.ScannedBytes(); got != 1000 {
		t.Errorf("st.ScannedBytes() = %d, want 1000", got)
	}
	if got := sc.ScannedBytes(); got != 1000 {
		t.Errorf("sc.ScannedBytes() = %d, want 1000", got)
	}
	if got := sc.ScopeScannedBytes(); got != 300 {
		t.Errorf("sc.ScopeScannedBytes() = %d, want 300 (excludes direct root writes)", got)
	}
	nested := sc.Scope()
	nested.AddScanBytes(50)
	nested.Release()
	sibling := st.Scope()
	sibling.AddScanBytes(100)
	sibling.Release()
	if got := nested.ScopeScannedBytes(); got != 50 {
		t.Errorf("nested.ScopeScannedBytes() = %d, want 50", got)
	}
	if got := sc.ScopeScannedBytes(); got != 350 {
		t.Errorf("sc.ScopeScannedBytes() = %d, want 350 (includes nested, excludes sibling and root)", got)
	}
	if got := st.ScannedBytes(); got != 1150 {
		t.Errorf("st.ScannedBytes() = %d, want 1150", got)
	}
	if st.PageScannedBytes() != 0 {
		t.Errorf("initial PageScannedBytes() = %d, want 0", st.PageScannedBytes())
	}
	st.RecordPageScannedBytes(1200)
	sc.RecordPageScannedBytes(800)
	if got := st.PageScannedBytes(); got != 1200 {
		t.Errorf("PageScannedBytes() = %d, want 1200", got)
	}
	shardA := newTransaction(t).Statement()
	shardA.AddScanBytes(400)
	shardA.RecordComputedValue(900)
	if err := shardA.RecordPageOrderKey(300); err != nil {
		t.Fatal(err)
	}
	shardB := newTransaction(t).Statement()
	shardB.AddScanBytes(250)
	shardB.RecordComputedValue(150)
	if err := shardB.RecordPageOrderKey(700); err != nil {
		t.Fatal(err)
	}
	st.MergeShard(shardA)
	st.MergeShard(shardB)
	if got := st.ScannedBytes(); got != 1800 {
		t.Errorf("after MergeShard ScannedBytes() = %d, want 1800", got)
	}
	if got := st.MaxValueBytes(); got != 900 {
		t.Errorf("after MergeShard MaxValueBytes() = %d, want 900", got)
	}
	if got := st.MaxPageOrderKeyBytes(); got != 700 {
		t.Errorf("after MergeShard MaxPageOrderKeyBytes() = %d, want 700", got)
	}
	if err := st.RecordPageOrderKey(PageOrderKeyMax); err != nil {
		t.Fatal(err)
	}
	st.MergeShard(shardA)
	st.MergeShard(shardB)
	if got := st.MaxPageOrderKeyBytes(); got != PageOrderKeyMax {
		t.Errorf("after MergeShard with higher parent peak MaxPageOrderKeyBytes() = %d, want %d", got, PageOrderKeyMax)
	}
}

func TestWriteSizeRowCellAndTableRow(t *testing.T) {
	rowKey := append(keys.TableRow.Tag(), 0x01, 0x00, 0x05)
	cellKey, err := rowvalue.CellKey(rowKey, 2)
	if err != nil {
		t.Fatal(err)
	}
	payload := make([]byte, 1000)
	if got := WriteSize(cellKey, payload); got != 0 {
		t.Errorf("WriteSize(row_cell put) = %d, want 0", got)
	}
	if got := WriteSize(cellKey, nil); got != int64(len(cellKey)) {
		t.Errorf("WriteSize(row_cell delete) = %d, want %d", got, len(cellKey))
	}
	mark := rowvalue.Mark{EncodedLength: 1000, MemorySize: ValueSlotBytes + 1000}
	markVal := rowvalue.EncodeMarkField(nil, 2, mark)
	wantInline := int64(len(rowKey) + rowvalue.UvarintLen(2) + rowvalue.UvarintLen(1001) + 1000)
	if got := WriteSize(rowKey, markVal); got != wantInline {
		t.Errorf("WriteSize(table_row put with mark) = %d, want %d", got, wantInline)
	}
	if got := WriteSize(rowKey, nil); got != int64(len(rowKey)) {
		t.Errorf("WriteSize(table_row delete) = %d, want %d", got, len(rowKey))
	}
}
