package reasons

import (
	"slices"
	"testing"

	"connectrpc.com/connect/v2"
	osmiadefsv1 "github.com/osmiadb/osmia/internal/gen/osmia/defs/v1"
)

func TestErrorRetryAndCodeFallbacks(t *testing.T) {
	if got := (Error{}).Retry(); got != osmiadefsv1.Retry_RETRY_UNSPECIFIED {
		t.Errorf("zero Error{}.Retry() = %v, want %v", got, osmiadefsv1.Retry_RETRY_UNSPECIFIED)
	}
	for _, e := range All() {
		switch r := e.Retry(); r {
		case osmiadefsv1.Retry_RETRY_ALWAYS,
			osmiadefsv1.Retry_RETRY_IF_IDEMPOTENCY_KEY,
			osmiadefsv1.Retry_RETRY_WITH_NEW_TOKEN,
			osmiadefsv1.Retry_RETRY_NEVER:
		case osmiadefsv1.Retry_RETRY_UNSPECIFIED,
			osmiadefsv1.Retry_RETRY_SAFE_OR_IDEMPOTENT:
			t.Errorf("%s.Retry() = %v, want error retry subset", e.IdentName(), r)
		}
	}
	if TxConflict.Retry() != osmiadefsv1.Retry_RETRY_ALWAYS {
		t.Errorf("TxConflict.Retry() = %v, want RETRY_ALWAYS", TxConflict.Retry())
	}
	if CommitResultUnknown.Retry() != osmiadefsv1.Retry_RETRY_IF_IDEMPOTENCY_KEY {
		t.Errorf("CommitResultUnknown.Retry() = %v, want RETRY_IF_IDEMPOTENCY_KEY", CommitResultUnknown.Retry())
	}
	if Unauthenticated.Retry() != osmiadefsv1.Retry_RETRY_WITH_NEW_TOKEN {
		t.Errorf("Unauthenticated.Retry() = %v, want RETRY_WITH_NEW_TOKEN", Unauthenticated.Retry())
	}
	if InvalidRequest.Retry() != osmiadefsv1.Retry_RETRY_NEVER {
		t.Errorf("InvalidRequest.Retry() = %v, want RETRY_NEVER", InvalidRequest.Retry())
	}

	want := []CodeFallback{
		{Code: connect.CodeAborted, Retry: osmiadefsv1.Retry_RETRY_ALWAYS},
		{Code: connect.CodeUnavailable, Retry: osmiadefsv1.Retry_RETRY_SAFE_OR_IDEMPOTENT},
		{Code: connect.CodeUnknown, Retry: osmiadefsv1.Retry_RETRY_IF_IDEMPOTENCY_KEY},
		{Code: connect.CodeDeadlineExceeded, Retry: osmiadefsv1.Retry_RETRY_IF_IDEMPOTENCY_KEY},
	}
	got := CodeFallbacks()
	if !slices.Equal(got, want) {
		t.Errorf("CodeFallbacks() = %v, want %v", got, want)
	}
	got[0].Retry = osmiadefsv1.Retry_RETRY_NEVER
	if again := CodeFallbacks(); !slices.Equal(again, want) {
		t.Errorf("CodeFallbacks() after mutation = %v, want %v", again, want)
	}
	if other := OtherCodeFallback(); other != osmiadefsv1.Retry_RETRY_NEVER {
		t.Errorf("OtherCodeFallback() = %v, want RETRY_NEVER", other)
	}
}
