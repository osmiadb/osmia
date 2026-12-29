package commitrequest

import (
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// ReceiptObjectKind is the kind of object that owns a receipt.
type ReceiptObjectKind uint8

const (
	// ReceiptObjectStream names a Stream.
	ReceiptObjectStream ReceiptObjectKind = iota + 1
	// ReceiptObjectQueue names a Queue.
	ReceiptObjectQueue
	// ReceiptObjectConsumer names a Consumer.
	ReceiptObjectConsumer
	// ReceiptObjectSchedule names a Schedule.
	ReceiptObjectSchedule
)

func (k ReceiptObjectKind) objectType() (dberr.ConstMsg, bool) {
	switch k {
	case ReceiptObjectStream:
		return "STREAM", true
	case ReceiptObjectQueue:
		return "QUEUE", true
	case ReceiptObjectConsumer:
		return "CONSUMER", true
	case ReceiptObjectSchedule:
		return "SCHEDULE", true
	}
	return "", false
}

// ReceiptTarget identifies the validated object kind and canonical name of the
// owner of a receipt. Its fields are unexported so callers must build it with
// NewReceiptTarget. It lives only in memory and is never persisted.
type ReceiptTarget struct {
	kind ReceiptObjectKind
	name dberr.Ident
}

// NewReceiptTarget constructs a ReceiptTarget after verifying that kind is
// known and name is non-empty.
func NewReceiptTarget(kind ReceiptObjectKind, name dberr.Ident) (ReceiptTarget, error) {
	t := ReceiptTarget{kind: kind, name: name}
	if err := t.Check(); err != nil {
		return ReceiptTarget{}, err
	}
	return t, nil
}

// Check reports an error when t is the zero value, has an unknown object kind,
// or has an empty object name.
func (t ReceiptTarget) Check() error {
	if _, ok := t.kind.objectType(); !ok {
		return fmt.Errorf("receipt target has unknown object kind %d", t.kind)
	}
	if t.name.String() == "" {
		return errors.New("receipt target has empty object name")
	}
	return nil
}

// ReceiptInvalid builds a RECEIPT_INVALID error carrying both objectType and
// objectName metadata for t. It returns an internal error when t fails Check.
func (t ReceiptTarget) ReceiptInvalid(msg dberr.Msg) error {
	objectType, ok := t.kind.objectType()
	if !ok {
		return dberr.Internal(fmt.Errorf("receipt target has unknown object kind %d", t.kind))
	}
	if t.name.String() == "" {
		return dberr.Internal(errors.New("receipt target has empty object name"))
	}
	return dberr.NewMsg(reasons.ReceiptInvalid, msg,
		dberr.Field(reasons.MetadataObjectType, objectType),
		dberr.FieldIdent(reasons.MetadataObjectName, t.name),
	)
}
