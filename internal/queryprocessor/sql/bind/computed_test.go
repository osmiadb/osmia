package bind

import (
	"errors"
	"strings"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/opkernel"
)

// A value that an expression computes has at most 32 MiB, as
// account.BytesMemorySize counts a STRING or a BYTES value. A value with one
// byte more fails with SIZE_LIMIT_EXCEEDED and the limit computed_value, and
// the message names the operator, its offset, the size, and the limit.
func TestAComputedValueOverTheLimitFails(t *testing.T) {
	n := opkernel.ComputedMax - account.ValueSlotBytes
	if account.BytesMemorySize(n) != opkernel.ComputedMax {
		t.Fatalf("account.BytesMemorySize(%d) = %d, want %d", n, account.BytesMemorySize(n), opkernel.ComputedMax)
	}
	if err := opkernel.CheckComputed(account.BytesMemorySize(n), dberr.Sprintf("the operator ||"), 7); err != nil {
		t.Errorf("a value of exactly %d bytes: %v, want no error", opkernel.ComputedMax, err)
	}
	err := opkernel.CheckComputed(account.BytesMemorySize(n+1), dberr.Sprintf("the operator ||"), 7)
	var e *dberr.Error
	if !errors.As(err, &e) || e.Reason() != reasons.SizeLimitExceeded {
		t.Fatalf("a value of %d bytes: %v, want SIZE_LIMIT_EXCEEDED", opkernel.ComputedMax+1, err)
	}
	for _, part := range []string{"the operator || at the offset 7", "33554433 bytes", "33554432 bytes"} {
		if !strings.Contains(e.Error(), part) {
			t.Errorf("the message %q has no %q", e.Error(), part)
		}
	}
	var limit string
	for _, d := range e.Wire("t").Details() {
		m, err := connectproto.UnmarshalErrorDetail(d)
		if err != nil {
			t.Fatal(err)
		}
		if info, ok := m.(*errdetails.ErrorInfo); ok {
			limit = info.GetMetadata()["limit"]
		}
	}
	if limit != "computed_value" {
		t.Errorf("the error has the limit %q, want computed_value", limit)
	}
}
