package server

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

func TestExecuteTxCommitMode(t *testing.T) {
	txCases := []struct {
		name string
		req  *osmiav1.ExecuteTxRequest
		want txCommitMode
	}{
		{"write", &osmiav1.ExecuteTxRequest{}, txCommitWrite},
		{"read only", &osmiav1.ExecuteTxRequest{ReadOnly: true}, txCommitReadOnly},
		{"dry run", &osmiav1.ExecuteTxRequest{DryRun: true}, txCommitDryRun},
		{"read only and dry run", &osmiav1.ExecuteTxRequest{ReadOnly: true, DryRun: true}, txCommitReadOnlyDryRun},
	}
	for _, tc := range txCases {
		if got := executeTxCommitMode(tc.req); got != tc.want {
			t.Errorf("%s: executeTxCommitMode(%+v) = %d, want %d", tc.name, tc.req, got, tc.want)
		}
	}

	catalogCases := []struct {
		name string
		req  *osmiav1.ExecuteCatalogTxRequest
		want txCommitMode
	}{
		{"write", &osmiav1.ExecuteCatalogTxRequest{}, txCommitWrite},
		{"dry run", &osmiav1.ExecuteCatalogTxRequest{DryRun: true}, txCommitDryRun},
	}
	for _, tc := range catalogCases {
		if got := executeCatalogTxCommitMode(tc.req); got != tc.want {
			t.Errorf("%s: executeCatalogTxCommitMode(%+v) = %d, want %d", tc.name, tc.req, got, tc.want)
		}
	}
}

func TestRefuseUncommittedModes(t *testing.T) {
	cases := []struct {
		name    string
		commit  txCommitMode
		keyed   bool
		message dberr.ConstMsg
		wantMsg string
	}{
		{
			name:    "execute tx write without idempotency",
			commit:  executeTxCommitMode(&osmiav1.ExecuteTxRequest{}),
			keyed:   false,
			message: "ExecuteTxRequest",
		},
		{
			name:    "execute tx write with idempotency",
			commit:  executeTxCommitMode(&osmiav1.ExecuteTxRequest{}),
			keyed:   true,
			message: "ExecuteTxRequest",
		},
		{
			name:    "execute tx read only without idempotency",
			commit:  executeTxCommitMode(&osmiav1.ExecuteTxRequest{ReadOnly: true}),
			keyed:   false,
			message: "ExecuteTxRequest",
		},
		{
			name:    "execute tx dry run without idempotency",
			commit:  executeTxCommitMode(&osmiav1.ExecuteTxRequest{DryRun: true}),
			keyed:   false,
			message: "ExecuteTxRequest",
		},
		{
			name:    "execute tx read only and dry run without idempotency",
			commit:  executeTxCommitMode(&osmiav1.ExecuteTxRequest{ReadOnly: true, DryRun: true}),
			keyed:   false,
			message: "ExecuteTxRequest",
			wantMsg: "the fields read_only and dry_run of ExecuteTxRequest are both set; a read-only transaction commits nothing already, so set one of them",
		},
		{
			name:    "execute tx read only and dry run with idempotency",
			commit:  executeTxCommitMode(&osmiav1.ExecuteTxRequest{ReadOnly: true, DryRun: true}),
			keyed:   true,
			message: "ExecuteTxRequest",
			wantMsg: "the fields read_only and dry_run of ExecuteTxRequest are both set; a read-only transaction commits nothing already, so set one of them",
		},
		{
			name:    "execute tx read only with idempotency",
			commit:  executeTxCommitMode(&osmiav1.ExecuteTxRequest{ReadOnly: true}),
			keyed:   true,
			message: "ExecuteTxRequest",
			wantMsg: "the field read_only of ExecuteTxRequest is set with an idempotency key or TTL; a transaction that commits nothing has no record to replay, so leave out idempotency_key and idempotency_ttl",
		},
		{
			name:    "execute tx dry run with idempotency",
			commit:  executeTxCommitMode(&osmiav1.ExecuteTxRequest{DryRun: true}),
			keyed:   true,
			message: "ExecuteTxRequest",
			wantMsg: "the field dry_run of ExecuteTxRequest is set with an idempotency key or TTL; a transaction that commits nothing has no record to replay, so leave out idempotency_key and idempotency_ttl",
		},
		{
			name:    "catalog tx write with idempotency",
			commit:  executeCatalogTxCommitMode(&osmiav1.ExecuteCatalogTxRequest{}),
			keyed:   true,
			message: "ExecuteCatalogTxRequest",
		},
		{
			name:    "catalog tx dry run without idempotency",
			commit:  executeCatalogTxCommitMode(&osmiav1.ExecuteCatalogTxRequest{DryRun: true}),
			keyed:   false,
			message: "ExecuteCatalogTxRequest",
		},
		{
			name:    "catalog tx dry run with idempotency",
			commit:  executeCatalogTxCommitMode(&osmiav1.ExecuteCatalogTxRequest{DryRun: true}),
			keyed:   true,
			message: "ExecuteCatalogTxRequest",
			wantMsg: "the field dry_run of ExecuteCatalogTxRequest is set with an idempotency key or TTL; a transaction that commits nothing has no record to replay, so leave out idempotency_key and idempotency_ttl",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := refuseUncommitted(tc.commit, tc.keyed, tc.message)
			if tc.wantMsg == "" {
				if err != nil {
					t.Fatalf("refuseUncommitted(%d, %t, %q) = %v, want nil", tc.commit, tc.keyed, tc.message, err)
				}
				return
			}
			dbErr, ok := errors.AsType[*dberr.Error](err)
			if !ok {
				t.Fatalf("refuseUncommitted(%d, %t, %q) = %v, want *dberr.Error", tc.commit, tc.keyed, tc.message, err)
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
