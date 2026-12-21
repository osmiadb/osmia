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
	for i := range 50 {
		tb.BM.Add(uint64(i + 1))
	}
	if err := tb.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if got := tb.BM.ByteSize(); got <= 0 || tb.charged != got {
		t.Fatalf("charged = %d, ByteSize = %d, want equal > 0", tb.charged, got)
	}
	cp, err := tb.CloneInto(acct)
	if err != nil {
		t.Fatalf("CloneInto: %v", err)
	}
	cp.BM.Remove(1)
	if err := cp.Sync(); err != nil {
		t.Fatalf("clone Sync: %v", err)
	}
	cp.Release()
	tb.Release()
	var nilBM *Bitmap
	nilBM.Release()
	if got := acct.Memory(); got != 0 {
		t.Fatalf("memory after Release = %d, want 0", got)
	}
}
