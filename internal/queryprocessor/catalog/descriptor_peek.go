package catalog

import (
	"fmt"

	"google.golang.org/protobuf/encoding/protowire"
)

// Wire field numbers of internal.v1.Descriptor, TableDescriptor, and
// TypeDescriptor. Tests verify these match the generated protobuf descriptors.
const (
	descriptorFieldNamespace   protowire.Number = 1
	descriptorFieldTable       protowire.Number = 2
	descriptorFieldStream      protowire.Number = 3
	descriptorFieldConsumer    protowire.Number = 4
	descriptorFieldNominalType protowire.Number = 5
	descriptorFieldQueue       protowire.Number = 6
	descriptorFieldSchedule    protowire.Number = 7
	descriptorFieldEvent       protowire.Number = 8

	tableDescriptorFieldIsShared protowire.Number = 16
	typeDescriptorFieldIsTenant  protowire.Number = 3
)

// descriptorKindForField maps a Descriptor oneof kind field number to its
// ObjectKind.
func descriptorKindForField(num protowire.Number) (ObjectKind, bool) {
	switch int32(num) {
	case int32(descriptorFieldNamespace):
		return KindNamespace, true
	case int32(descriptorFieldTable):
		return KindTable, true
	case int32(descriptorFieldStream):
		return KindStream, true
	case int32(descriptorFieldConsumer):
		return KindConsumer, true
	case int32(descriptorFieldNominalType):
		return KindType, true
	case int32(descriptorFieldQueue):
		return KindQueue, true
	case int32(descriptorFieldSchedule):
		return KindSchedule, true
	case int32(descriptorFieldEvent):
		return KindEvent, true
	default:
		return 0, false
	}
}

// PeekDescriptorKind returns the object kind of an encoded Descriptor without
// allocating or decoding its payload. It skips unknown fields, applies
// protobuf oneof last-wins semantics across kind fields, and returns an error
// on malformed wire bytes, a wrong wire type on a known kind field, or a
// missing kind.
func PeekDescriptorKind(value []byte) (ObjectKind, error) {
	var kind ObjectKind
	b := value
	for len(b) > 0 {
		num, typ, tagLen := protowire.ConsumeTag(b)
		if tagLen < 0 {
			return 0, fmt.Errorf("peek descriptor kind: %w", protowire.ParseError(tagLen))
		}
		b = b[tagLen:]
		k, known := descriptorKindForField(num)
		if !known {
			valLen := protowire.ConsumeFieldValue(num, typ, b)
			if valLen < 0 {
				return 0, fmt.Errorf("peek descriptor kind: skip field %d: %w", num, protowire.ParseError(valLen))
			}
			b = b[valLen:]
			continue
		}
		if typ != protowire.BytesType {
			return 0, fmt.Errorf("peek descriptor kind: field %d has wire type %d, want bytes", num, typ)
		}
		_, valLen := protowire.ConsumeBytes(b)
		if valLen < 0 {
			return 0, fmt.Errorf("peek descriptor kind: read field %d: %w", num, protowire.ParseError(valLen))
		}
		kind = k
		b = b[valLen:]
	}
	if kind == 0 {
		return 0, fmt.Errorf("peek descriptor kind: the descriptor has no known kind")
	}
	return kind, nil
}

// IsSharedTableDescriptor reports whether value, the value of a descriptor
// key, is the definition of a SHARED table. It inspects wire fields without
// allocating or decoding the full descriptor. Valid wire bytes with no known
// kind return false and a nil error; malformed wire bytes or a wrong wire type
// on a known kind or flag field return an error.
func IsSharedTableDescriptor(value []byte) (bool, error) {
	return peekDescriptorFlag(value, KindTable, tableDescriptorFieldIsShared)
}

// IsTenantTypeDescriptor reports whether value, the value of a descriptor
// key, is the definition of a tenant type. It inspects wire fields without
// allocating or decoding the full descriptor. Valid wire bytes with no known
// kind return false and a nil error; malformed wire bytes or a wrong wire type
// on a known kind or flag field return an error.
func IsTenantTypeDescriptor(value []byte) (bool, error) {
	return peekDescriptorFlag(value, KindType, typeDescriptorFieldIsTenant)
}

// peekDescriptorFlag reports whether value encodes a Descriptor of targetKind
// whose boolean field flagField is true, without allocating or decoding the
// full message. Across different oneof kind fields, last-wins applies; when
// targetKind repeats without an intervening kind field, the submessages merge
// so an omitted flagField preserves the prior value while an explicit value
// overrides it. Valid wire bytes with no known kind return false and a nil
// error.
func peekDescriptorFlag(value []byte, targetKind ObjectKind, flagField protowire.Number) (bool, error) {
	var kind ObjectKind
	var flag bool
	b := value
	for len(b) > 0 {
		num, typ, tagLen := protowire.ConsumeTag(b)
		if tagLen < 0 {
			return false, fmt.Errorf("peek descriptor flag: %w", protowire.ParseError(tagLen))
		}
		b = b[tagLen:]
		k, known := descriptorKindForField(num)
		if !known {
			valLen := protowire.ConsumeFieldValue(num, typ, b)
			if valLen < 0 {
				return false, fmt.Errorf("peek descriptor flag: skip field %d: %w", num, protowire.ParseError(valLen))
			}
			b = b[valLen:]
			continue
		}
		if typ != protowire.BytesType {
			return false, fmt.Errorf("peek descriptor flag: field %d has wire type %d, want bytes", num, typ)
		}
		payload, valLen := protowire.ConsumeBytes(b)
		if valLen < 0 {
			return false, fmt.Errorf("peek descriptor flag: read field %d: %w", num, protowire.ParseError(valLen))
		}
		if k != kind {
			kind = k
			flag = false
		}
		if k == targetKind {
			v, present, err := peekBoolField(payload, flagField)
			if err != nil {
				return false, fmt.Errorf("peek descriptor flag: %w", err)
			}
			if present {
				flag = v
			}
		}
		b = b[valLen:]
	}
	return kind == targetKind && flag, nil
}

// peekBoolField scans a submessage payload for boolean field target without
// allocating. It returns present=false when target does not appear, uses
// last-wins when target repeats, and returns an error on malformed wire bytes
// or a wrong wire type on target.
func peekBoolField(payload []byte, target protowire.Number) (val, present bool, err error) {
	b := payload
	for len(b) > 0 {
		num, typ, tagLen := protowire.ConsumeTag(b)
		if tagLen < 0 {
			return false, false, protowire.ParseError(tagLen)
		}
		b = b[tagLen:]
		if num != target {
			valLen := protowire.ConsumeFieldValue(num, typ, b)
			if valLen < 0 {
				return false, false, fmt.Errorf("skip field %d: %w", num, protowire.ParseError(valLen))
			}
			b = b[valLen:]
			continue
		}
		if typ != protowire.VarintType {
			return false, false, fmt.Errorf("field %d has wire type %d, want varint", num, typ)
		}
		v, valLen := protowire.ConsumeVarint(b)
		if valLen < 0 {
			return false, false, fmt.Errorf("read field %d: %w", num, protowire.ParseError(valLen))
		}
		val = protowire.DecodeBool(v)
		present = true
		b = b[valLen:]
	}
	return val, present, nil
}
