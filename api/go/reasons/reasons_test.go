package reasons

import (
	"slices"
	"testing"

	"connectrpc.com/connect/v2"
)

func TestLookup(t *testing.T) {
	tests := []struct {
		code   connect.Code
		reason string
		want   Error
		retry  Retry
	}{
		{connect.CodeAborted, "TX_CONFLICT", TxConflict, RetryAlways},
		{connect.CodeUnknown, "COMMIT_RESULT_UNKNOWN", CommitResultUnknown, RetryIfIdempotencyKey},
		{connect.CodeCanceled, "QUERY_KILLED", QueryKilled, RetryNever},
		{connect.CodeCanceled, "", Cancelled, RetryNever},
		{connect.CodeDeadlineExceeded, "", DeadlineExceeded, RetryIfIdempotencyKey},
		{connect.CodeUnauthenticated, "", Unauthenticated, RetryWithNewToken},
	}
	for _, tt := range tests {
		got, ok := Lookup(tt.code, tt.reason)
		if !ok || got != tt.want {
			t.Errorf("Lookup(%v, %q) = %v, %v; want %v, true", tt.code, tt.reason, got, ok, tt.want)
		}
		if got.Code() != tt.code || got.Reason() != tt.reason || got.Retry() != tt.retry {
			t.Errorf("Lookup(%v, %q) gives code %v, reason %q, retry %v", tt.code, tt.reason, got.Code(), got.Reason(), got.Retry())
		}
	}
}

func TestLookupFailsForAnErrorThatIsNotInTheList(t *testing.T) {
	for _, tt := range []struct {
		code   connect.Code
		reason string
	}{
		{connect.CodeUnavailable, "TX_CONFLICT"}, // a reason with another code
		{connect.CodeAborted, ""},                // a code that has no error without a reason
		{connect.CodeAborted, "NO_SUCH_REASON"},
		{0, ""},
	} {
		if got, ok := Lookup(tt.code, tt.reason); ok || got != (Error{}) {
			t.Errorf("Lookup(%v, %q) = %v, %v; want the zero value, false", tt.code, tt.reason, got, ok)
		}
	}
}

func TestZeroValues(t *testing.T) {
	var e Error
	if e.Reason() != "" || e.Code() != 0 || e.Retry() != 0 || e.Metadata() != nil {
		t.Errorf("the zero Error has reason %q, code %v, retry %v, metadata %v", e.Reason(), e.Code(), e.Retry(), e.Metadata())
	}
	var f MetadataField
	if f.Name() != "" || f.Values() != nil {
		t.Errorf("the zero MetadataField has name %q, values %q", f.Name(), f.Values())
	}
}

func TestMetadata(t *testing.T) {
	if got, want := ObjectNotFound.Metadata(), []MetadataField{MetadataObjectType, MetadataObjectName}; !slices.Equal(got, want) {
		t.Errorf("ObjectNotFound.Metadata() = %v, want %v", got, want)
	}
	if got, want := TxConflict.Metadata(), []MetadataField{MetadataObjectType, MetadataObjectName, MetadataKeyType, MetadataKeyName, MetadataRangeColumns, MetadataPath}; !slices.Equal(got, want) {
		t.Errorf("TxConflict.Metadata() = %v, want %v", got, want)
	}
	if got := LeaderUnavailable.Metadata(); got != nil {
		t.Errorf("LeaderUnavailable.Metadata() = %v, want nil", got)
	}
	if got := MetadataLimit.Values(); !slices.Equal(got, []string{"row", "request", "response", "event", "statement_memory", "computed_value", "fill_buckets", "definition", "catalog", "shared_data_size", "writes", "read_record", "transactions_in_progress", "consume_streams_in_progress", "outbox"}) {
		t.Errorf("MetadataLimit.Values() = %q", got)
	}
	values := MetadataLimit.Values()
	values[0] = "changed"
	if MetadataLimit.Values()[0] != "row" {
		t.Error("a change to the result of Values changed the field")
	}
	if MetadataStepIndex.Name() != "stepIndex" || MetadataStepIndex.Values() != nil {
		t.Errorf("MetadataStepIndex has name %q, values %q", MetadataStepIndex.Name(), MetadataStepIndex.Values())
	}
}

func TestRetryOf(t *testing.T) {
	tests := []struct {
		name   string
		code   connect.Code
		reason string
		want   Retry
	}{
		{"a reason in the list", connect.CodeAborted, "TX_CONFLICT", RetryAlways},
		{"a code with no reason in the list", connect.CodeUnauthenticated, "", RetryWithNewToken},
		{"a reason that does not retry", connect.CodeFailedPrecondition, "CHECK_VIOLATION", RetryNever},

		// A gRPC code with no ErrorInfo, which the list does not have.
		{"no ErrorInfo, ABORTED", connect.CodeAborted, "", RetryAlways},
		{"no ErrorInfo, UNAVAILABLE", connect.CodeUnavailable, "", RetryAlways},
		{"no ErrorInfo, UNKNOWN", connect.CodeUnknown, "", RetryIfIdempotencyKey},
		{"no ErrorInfo, RESOURCE_EXHAUSTED", connect.CodeResourceExhausted, "", RetryNever},
		{"no ErrorInfo, UNIMPLEMENTED", connect.CodeUnimplemented, "", RetryNever},

		// A reason that the list does not have.
		{"an unknown reason, UNAVAILABLE", connect.CodeUnavailable, "NEW_REASON", RetryAlways},
		{"an unknown reason, DEADLINE_EXCEEDED", connect.CodeDeadlineExceeded, "NEW_REASON", RetryIfIdempotencyKey},
		{"an unknown reason, UNAUTHENTICATED", connect.CodeUnauthenticated, "NEW_REASON", RetryNever},
		{"an unknown reason, INVALID_ARGUMENT", connect.CodeInvalidArgument, "NEW_REASON", RetryNever},

		// A reason of the list with another gRPC code.
		{"a known reason with another code, ABORTED", connect.CodeAborted, "CHECK_VIOLATION", RetryAlways},
		{"a known reason with another code, UNKNOWN", connect.CodeUnknown, "QUERY_KILLED", RetryIfIdempotencyKey},
		{"a known reason with another code, INTERNAL", connect.CodeInternal, "TX_CONFLICT", RetryNever},
	}
	for _, tt := range tests {
		if got := RetryOf(tt.code, tt.reason); got != tt.want {
			t.Errorf("%s: RetryOf(%v, %q) = %v, want %v", tt.name, tt.code, tt.reason, got, tt.want)
		}
	}
}
