package txn

import (
	"bytes"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

func TestFenceTenantRequiresCallerResolver(t *testing.T) {
	raw, err := fencetoken.GenerateFenceToken(bytes.NewReader(bytes.Repeat([]byte{1}, 32)))
	if err != nil {
		t.Fatal(err)
	}
	token, err := fencetoken.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	tx := New(newSnapshot(1), &counter{}, request(t))
	defer func() { _ = tx.Close() }()
	if _, err := tx.BeginStatement(0); err != nil {
		t.Fatal(err)
	}

	tx.RequireFence(token, nil)
	err = tx.FenceTenant(commitrequest.FencePlain, [16]byte{})
	wantReason(t, "FenceTenant with nil resolveCaller", err, reasons.Internal)
	if got := tx.FenceTransition(); got.Fence != commitrequest.NoFenceStep {
		t.Fatalf("FenceTransition().Fence = %v, want NoFenceStep", got.Fence)
	}
}
