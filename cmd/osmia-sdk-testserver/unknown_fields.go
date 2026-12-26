package main

import (
	"fmt"

	contractv1 "github.com/osmiadb/osmia/internal/gen/osmia/sdkcontract/v1"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func validateUnknownFields(fields []*contractv1.UnknownField) error {
	for i, f := range fields {
		num := protowire.Number(f.GetFieldNumber())
		if !num.IsValid() {
			return fmt.Errorf("unknown_fields[%d]: invalid field number %d", i, f.GetFieldNumber())
		}
		switch f.GetValue().(type) {
		case *contractv1.UnknownField_Varint,
			*contractv1.UnknownField_LengthDelimited,
			*contractv1.UnknownField_Fixed32,
			*contractv1.UnknownField_Fixed64:
		case nil:
			return fmt.Errorf("unknown_fields[%d]: value must be set", i)
		default:
			return fmt.Errorf("unknown_fields[%d]: unsupported value type", i)
		}
	}
	return nil
}

func encodeUnknownFields(fields []*contractv1.UnknownField) ([]byte, error) {
	if len(fields) == 0 {
		return nil, nil
	}
	var buf []byte
	for i, f := range fields {
		num := protowire.Number(f.GetFieldNumber())
		if !num.IsValid() {
			return nil, fmt.Errorf("unknown_fields[%d]: invalid field number %d", i, f.GetFieldNumber())
		}
		switch v := f.GetValue().(type) {
		case *contractv1.UnknownField_Varint:
			buf = protowire.AppendTag(buf, num, protowire.VarintType)
			buf = protowire.AppendVarint(buf, v.Varint)
		case *contractv1.UnknownField_LengthDelimited:
			buf = protowire.AppendTag(buf, num, protowire.BytesType)
			buf = protowire.AppendBytes(buf, v.LengthDelimited)
		case *contractv1.UnknownField_Fixed32:
			buf = protowire.AppendTag(buf, num, protowire.Fixed32Type)
			buf = protowire.AppendFixed32(buf, v.Fixed32)
		case *contractv1.UnknownField_Fixed64:
			buf = protowire.AppendTag(buf, num, protowire.Fixed64Type)
			buf = protowire.AppendFixed64(buf, v.Fixed64)
		case nil:
			return nil, fmt.Errorf("unknown_fields[%d]: value must be set", i)
		default:
			return nil, fmt.Errorf("unknown_fields[%d]: unsupported value type", i)
		}
	}
	return buf, nil
}

func applyUnknownFields(msg proto.Message, fields []*contractv1.UnknownField) error {
	if len(fields) == 0 {
		return nil
	}
	raw, err := encodeUnknownFields(fields)
	if err != nil {
		return err
	}
	ref := msg.ProtoReflect()
	existing := ref.GetUnknown()
	if len(existing) == 0 {
		ref.SetUnknown(raw)
		return nil
	}
	combined := make([]byte, len(existing)+len(raw))
	copy(combined, existing)
	copy(combined[len(existing):], raw)
	ref.SetUnknown(combined)
	return nil
}
