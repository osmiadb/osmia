package server

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

func TestRefuseUncommittedModes(t *testing.T) {
	modeCases := []struct {
		readOnly bool
		dryRun   bool
		want     txCommitMode
	}{
		{false, false, txCommitWrite},
		{true, false, txCommitReadOnly},
		{false, true, txCommitDryRun},
		{true, true, txCommitReadOnlyDryRun},
	}
	for _, tc := range modeCases {
		if got := txCommitModeOf(tc.readOnly, tc.dryRun); got != tc.want {
			t.Errorf("txCommitModeOf(%t, %t) = %d, want %d", tc.readOnly, tc.dryRun, got, tc.want)
		}
	}
	if got := txIdempotencyModeOf(false); got != txIdempotencyAbsent {
		t.Errorf("txIdempotencyModeOf(false) = %d, want %d", got, txIdempotencyAbsent)
	}
	if got := txIdempotencyModeOf(true); got != txIdempotencyPresent {
		t.Errorf("txIdempotencyModeOf(true) = %d, want %d", got, txIdempotencyPresent)
	}

	cases := []struct {
		name        string
		commit      txCommitMode
		idempotency txIdempotencyMode
		message     dberr.ConstMsg
		wantMsg     string
	}{
		{
			name:        "write without idempotency",
			commit:      txCommitWrite,
			idempotency: txIdempotencyAbsent,
			message:     "ExecuteTxRequest",
		},
		{
			name:        "write with idempotency",
			commit:      txCommitWrite,
			idempotency: txIdempotencyPresent,
			message:     "ExecuteTxRequest",
		},
		{
			name:        "read only without idempotency",
			commit:      txCommitReadOnly,
			idempotency: txIdempotencyAbsent,
			message:     "ExecuteTxRequest",
		},
		{
			name:        "dry run without idempotency",
			commit:      txCommitDryRun,
			idempotency: txIdempotencyAbsent,
			message:     "ExecuteCatalogTxRequest",
		},
		{
			name:        "read only and dry run without idempotency",
			commit:      txCommitReadOnlyDryRun,
			idempotency: txIdempotencyAbsent,
			message:     "ExecuteTxRequest",
			wantMsg:     "the fields read_only and dry_run of ExecuteTxRequest are both set; a read-only transaction commits nothing already, so set one of them",
		},
		{
			name:        "read only and dry run with idempotency",
			commit:      txCommitReadOnlyDryRun,
			idempotency: txIdempotencyPresent,
			message:     "ExecuteTxRequest",
			wantMsg:     "the fields read_only and dry_run of ExecuteTxRequest are both set; a read-only transaction commits nothing already, so set one of them",
		},
		{
			name:        "read only with idempotency",
			commit:      txCommitReadOnly,
			idempotency: txIdempotencyPresent,
			message:     "ExecuteTxRequest",
			wantMsg:     "the field read_only of ExecuteTxRequest is set with an idempotency key or TTL; a transaction that commits nothing has no record to replay, so leave out idempotency_key and idempotency_ttl",
		},
		{
			name:        "dry run with idempotency",
			commit:      txCommitDryRun,
			idempotency: txIdempotencyPresent,
			message:     "ExecuteCatalogTxRequest",
			wantMsg:     "the field dry_run of ExecuteCatalogTxRequest is set with an idempotency key or TTL; a transaction that commits nothing has no record to replay, so leave out idempotency_key and idempotency_ttl",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := refuseUncommitted(tc.commit, tc.idempotency, tc.message)
			if tc.wantMsg == "" {
				if err != nil {
					t.Fatalf("refuseUncommitted(%d, %d, %q) = %v, want nil", tc.commit, tc.idempotency, tc.message, err)
				}
				return
			}
			dbErr, ok := errors.AsType[*dberr.Error](err)
			if !ok {
				t.Fatalf("refuseUncommitted(%d, %d, %q) = %v, want *dberr.Error", tc.commit, tc.idempotency, tc.message, err)
			}
			if dbErr.Reason() != reasons.InvalidRequest {
				t.Errorf("reason = %s, want %s", dbErr.Reason().Reason(), reasons.InvalidRequest.Reason())
			}
			if dbErr.Error() != tc.wantMsg {
				t.Errorf("message = %q, want %q", dbErr.Error(), tc.wantMsg)
			}
		})
	}
}
