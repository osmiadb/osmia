package commitrequest_test

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

type testNamed string

func (n testNamed) IdentName() string { return string(n) }

func TestReceiptTargetValidKindsAndMetadata(t *testing.T) {
	name := dberr.Qualified(dberr.IdentOf(testNamed("public")), dberr.IdentOf(testNamed("obj")))
	for _, tc := range []struct {
		kind     commitrequest.ReceiptObjectKind
		wantType string
	}{
		{commitrequest.ReceiptObjectStream, "STREAM"},
		{commitrequest.ReceiptObjectQueue, "QUEUE"},
		{commitrequest.ReceiptObjectConsumer, "CONSUMER"},
		{commitrequest.ReceiptObjectSchedule, "SCHEDULE"},
	} {
		target, err := commitrequest.NewReceiptTarget(tc.kind, name)
		if err != nil {
			t.Fatalf("NewReceiptTarget(%d, %q) unexpected error: %v", tc.kind, name, err)
		}
		if err := target.Check(); err != nil {
			t.Fatalf("Check(%d, %q) unexpected error: %v", tc.kind, name, err)
		}
		gotErr := target.ReceiptInvalid(dberr.Const("invalid receipt"))
		de, ok := errors.AsType[*dberr.Error](gotErr)
		if !ok || de.Reason() != reasons.ReceiptInvalid {
			t.Fatalf("ReceiptInvalid(%d) = %v, want RECEIPT_INVALID", tc.kind, gotErr)
		}
		if gotType, has := de.Value(reasons.MetadataObjectType); !has || gotType != tc.wantType {
			t.Errorf("objectType = (%q, %v), want (%q, true)", gotType, has, tc.wantType)
		}
		if gotName, has := de.Value(reasons.MetadataObjectName); !has || gotName != name.String() {
			t.Errorf("objectName = (%q, %v), want (%q, true)", gotName, has, name)
		}
	}
}

func TestReceiptTargetRejectsZeroUnknownKindAndEmptyName(t *testing.T) {
	name := dberr.Qualified(dberr.IdentOf(testNamed("public")), dberr.IdentOf(testNamed("obj")))
	for _, tc := range []struct {
		label string
		kind  commitrequest.ReceiptObjectKind
		name  dberr.Ident
	}{
		{"zero kind", 0, name},
		{"unknown kind", commitrequest.ReceiptObjectKind(99), name},
		{"empty name", commitrequest.ReceiptObjectConsumer, dberr.Ident{}},
	} {
		if _, err := commitrequest.NewReceiptTarget(tc.kind, tc.name); err == nil {
			t.Errorf("NewReceiptTarget(%s) = nil, want error", tc.label)
		}
	}
	var zero commitrequest.ReceiptTarget
	if err := zero.Check(); err == nil {
		t.Fatal("zero ReceiptTarget.Check() = nil, want error")
	}
	gotErr := zero.ReceiptInvalid(dberr.Const("invalid receipt"))
	if de, ok := errors.AsType[*dberr.Error](gotErr); !ok || de.Reason() != reasons.Internal {
		t.Fatalf("zero ReceiptTarget.ReceiptInvalid = %v, want INTERNAL", gotErr)
	}
}
