//go:build osmiatest

package codec

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// valueSlotBytes matches account.ValueSlotBytes for computing the exact
// in-memory size carried by holes without creating a codec -> account cycle.
const valueSlotBytes = 64

func omittedFieldValue(c catalog.Column, null bool, payload []byte) (types.Value, error) {
	size, err := fieldMemorySize(c, null, payload)
	if err != nil {
		return types.Value{}, err
	}
	return types.HoleValue(size), nil
}

func omittedOriginValue(v types.Value) types.Value {
	return types.HoleValue(valueMemorySize(v))
}

func fieldMemorySize(c catalog.Column, null bool, payload []byte) (int, error) {
	if null {
		return valueSlotBytes, nil
	}
	return payloadMemorySize(c.Type, c.MaxFieldID, payload)
}

func payloadMemorySize(t types.Type, maxField types.FieldID, b []byte) (int, error) {
	t = t.ValueType()
	switch t.Kind() {
	case types.Bool, types.Int64, types.Uint64, types.Float64, types.Decimal,
		types.UUID, types.Timestamp, types.Date, types.Interval:
		return valueSlotBytes, nil
	case types.String, types.Bytes, types.JSON:
		return valueSlotBytes + len(b), nil
	case types.Array:
		n, rest, err := count(b, "elements of the Array")
		if err != nil {
			return 0, err
		}
		sum := valueSlotBytes
		elem := t.Elem()
		for i := range n {
			var ep []byte
			if ep, rest, err = sized(rest); err != nil {
				return 0, fmt.Errorf("the element %d of the Array: %w", i+1, err)
			}
			m, err := payloadMemorySize(elem, maxField, ep)
			if err != nil {
				return 0, fmt.Errorf("the element %d of the Array: %w", i+1, err)
			}
			sum += m
		}
		if len(rest) != 0 {
			return 0, fmt.Errorf("the Array value has %d bytes after its elements", len(rest))
		}
		return sum, nil
	case types.Map:
		n, rest, err := count(b, "entries of the Map")
		if err != nil {
			return 0, err
		}
		sum := valueSlotBytes
		kt, vt := t.Key(), t.Value()
		for i := range n {
			var kp, vp []byte
			if kp, rest, err = sized(rest); err != nil {
				return 0, fmt.Errorf("the key of the entry %d of the Map: %w", i+1, err)
			}
			km, err := payloadMemorySize(kt, maxField, kp)
			if err != nil {
				return 0, fmt.Errorf("the key of the entry %d of the Map: %w", i+1, err)
			}
			if vp, rest, err = sized(rest); err != nil {
				return 0, fmt.Errorf("the value of the entry %d of the Map: %w", i+1, err)
			}
			vm, err := payloadMemorySize(vt, maxField, vp)
			if err != nil {
				return 0, fmt.Errorf("the value of the entry %d of the Map: %w", i+1, err)
			}
			sum += km + vm
		}
		if len(rest) != 0 {
			return 0, fmt.Errorf("the Map value has %d bytes after its entries", len(rest))
		}
		return sum, nil
	case types.Struct:
		fields := t.Fields()
		sum := valueSlotBytes + len(fields)*valueSlotBytes
		var last uint64
		for rest := b; len(rest) > 0; {
			id, n := uvarint(rest)
			switch {
			case n == 0:
				return 0, fmt.Errorf("the field ID at the position %d of the Struct is not a varint in its shortest form", len(b)-len(rest))
			case id == 0 || id > uint64(maxField):
				return 0, fmt.Errorf("the Struct has the field ID %d, which is not from 1 to the highest field ID %d", id, maxField)
			case id <= last:
				return 0, fmt.Errorf("the Struct has the field ID %d after the field ID %d", id, last)
			}
			last = id
			i := slices.IndexFunc(fields, func(f types.Field) bool { return uint64(f.ID) == id })
			if i < 0 {
				var err error
				if rest, err = skipSized(rest[n:]); err != nil {
					return 0, fmt.Errorf("the field ID %d of the Struct: %w", id, err)
				}
				continue
			}
			var fp []byte
			var err error
			if fp, rest, err = sized(rest[n:]); err != nil {
				return 0, fmt.Errorf("the field %s of the Struct: %w", fields[i].Name, err)
			}
			fm, err := payloadMemorySize(fields[i].Type.NonNull(), maxField, fp)
			if err != nil {
				return 0, fmt.Errorf("the field %s of the Struct: %w", fields[i].Name, err)
			}
			sum += fm - valueSlotBytes
		}
		return sum, nil
	case types.Nominal:
	}
	return 0, fmt.Errorf("the type %s has no payload", t)
}

func valueMemorySize(v types.Value) int {
	n := valueSlotBytes
	if v.IsNull() {
		return n
	}
	switch v.Kind() {
	case types.String:
		n += len(v.AsString())
	case types.Bytes:
		n += len(v.AsBytes())
	case types.JSON:
		n += len(v.AsJSON())
	case types.Array:
		for _, e := range v.Elems() {
			n += valueMemorySize(e)
		}
	case types.Map:
		for i := range v.Entries() {
			k, e := v.Entry(i)
			n += valueMemorySize(k) + valueMemorySize(e)
		}
	case types.Struct:
		for _, f := range v.Fields() {
			n += valueMemorySize(f)
		}
	case types.Bool, types.Int64, types.Uint64, types.Decimal, types.Float64,
		types.UUID, types.Timestamp, types.Date, types.Interval, types.Nominal:
	}
	return n
}
