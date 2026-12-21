package codec

import (
	"fmt"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/gen/internalv1"
)

// DecodeCounter decodes the value of the key of a counter.
func DecodeCounter(value []byte) (uint64, error) {
	var msg internalv1.AutoIncrementCounter
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(value, &msg); err != nil {
		return 0, fmt.Errorf("decode the value of the key of a counter: %w", err)
	}
	return msg.GetHighestNumber(), nil
}

// DecodeRowIDCounter decodes the value of a row_id_counter key.
func DecodeRowIDCounter(value []byte) (uint64, error) {
	var msg internalv1.RowIdCounter
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(value, &msg); err != nil {
		return 0, fmt.Errorf("decode the value of a row_id_counter key: %w", err)
	}
	return msg.GetHighestRowId(), nil
}
