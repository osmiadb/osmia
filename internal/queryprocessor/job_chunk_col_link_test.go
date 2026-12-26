package queryprocessor

import (
	"context"
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// cancelingSnapshot holds a value of 2 MiB at each key, and cancels the
// request while it reads it.
type cancelingSnapshot struct {
	fenceTestSnapshot
	cancel context.CancelFunc
}

func (s *cancelingSnapshot) Get([]byte) ([]byte, bool, error) {
	s.cancel()
	return make([]byte, 2<<20), true, nil
}

// The lookup of a backfill counts each cell that it loads through the account
// of its transaction, so a job that was canceled during the load stops there.
func TestTheLookupOfABackfillPassesItsCellsThroughTheAccount(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	snap := &cancelingSnapshot{cancel: cancel}
	tx := txn.New(snap, nil, account.NewRequest(ctx, tenant.Key{}, account.User))
	defer func() { _ = tx.Close() }()
	if _, _, err := (txCellLookup{tx: tx}).Lookup([]byte("\x7fcell")); !errors.Is(err, context.Canceled) {
		t.Errorf("Lookup = %v, want %v", err, context.Canceled)
	}
}
