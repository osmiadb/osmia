package trackedbm

import (
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func TestTrackedBitmapSyncAndRelease(t *testing.T) {
	tx := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil })
	acct := tx.Statement()
	tb := New(acct)
	// Spread elements across multiple high containers so removing them shrinks
	// ByteSize strictly while keeping the bitmap non-empty.
	for i := range 200 {
		if err := tb.Add(uint64(i) * 70_000); err != nil {
			t.Fatalf("Add: %v", err)
		}
	}
	full := tb.ByteSize()
	if full <= 0 || tb.charged != full || acct.Memory() != full {
		t.Fatalf("after Add: charged=%d ByteSize=%d acct.Memory=%d, want equal > 0", tb.charged, full, acct.Memory())
	}
	// Shrink across the delta < 0 branch and verify acct.Memory tracks ByteSize.
	for i := range 190 {
		if err := tb.Remove(uint64(i) * 70_000); err != nil {
			t.Fatalf("Remove: %v", err)
		}
	}
	shrunk := tb.ByteSize()
	if shrunk <= 0 || shrunk >= full {
		t.Fatalf("shrunk ByteSize=%d, want in (0, %d)", shrunk, full)
	}
	if tb.charged != shrunk || acct.Memory() != shrunk {
		t.Fatalf("after shrink: charged=%d acct.Memory=%d, want ByteSize=%d", tb.charged, acct.Memory(), shrunk)
	}
	cp, err := tb.CloneInto(acct)
	if err != nil {
		t.Fatalf("CloneInto: %v", err)
	}
	if err := cp.Remove(199 * 70_000); err != nil {
		t.Fatalf("clone Remove: %v", err)
	}
	cp.Release()
	tb.Release()
	var nilBM *Bitmap
	nilBM.Release()
	if got := acct.Memory(); got != 0 {
		t.Fatalf("memory after Release = %d, want 0", got)
	}
}

func TestTrackedBitmapTransferToHoldFailure(t *testing.T) {
	srcTx := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil })
	src := srcTx.Statement()
	tb := New(src)
	for i := range 200 {
		if err := tb.Add(uint64(i + 1)); err != nil {
			t.Fatalf("Add: %v", err)
		}
	}
	need := tb.ByteSize()
	if need <= 0 || src.Memory() != need {
		t.Fatalf("src memory = %d, want %d > 0", src.Memory(), need)
	}

	dstTx := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil })
	dst := dstTx.Statement()
	fill := int(account.MemoryMax - need + 1)
	if err := dst.Hold(fill); err != nil {
		t.Fatalf("dst.Hold: %v", err)
	}

	if err := tb.TransferTo(dst); err == nil {
		t.Fatalf("TransferTo succeeded despite destination lacking space")
	}
	if tb.charged != 0 {
		t.Fatalf("tb.charged after failed TransferTo = %d, want 0", tb.charged)
	}
	if got := src.Memory(); got != 0 {
		t.Fatalf("src.Memory after failed TransferTo = %d, want 0", got)
	}
	if got := dst.Memory(); got != int64(fill) {
		t.Fatalf("dst.Memory after failed TransferTo = %d, want %d", got, fill)
	}
	// Observable check that tb switched to dst: growing tb charges the full dst
	// account and fails rather than charging src.
	if err := tb.Add(100_000); err == nil {
		t.Fatalf("Add after failed TransferTo succeeded; expected full dst account to reject it")
	}
	if got := src.Memory(); got != 0 {
		t.Fatalf("src.Memory after Add following failed TransferTo = %d, want 0", got)
	}
	if got := dst.Memory(); got != int64(fill) {
		t.Fatalf("dst.Memory after Add following failed TransferTo = %d, want %d", got, fill)
	}
	tb.Release()
	if got := src.Memory(); got != 0 {
		t.Fatalf("src.Memory after Release = %d, want 0", got)
	}
	if got := dst.Memory(); got != int64(fill) {
		t.Fatalf("dst.Memory after Release = %d, want %d", got, fill)
	}
}
