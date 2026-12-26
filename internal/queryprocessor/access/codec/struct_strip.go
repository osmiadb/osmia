package codec

import (
	"encoding/binary"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func hasStructType(t types.Type) bool {
	t = t.ValueType()
	switch t.Kind() {
	case types.Struct:
		return true
	case types.Array:
		return hasStructType(t.Elem())
	case types.Map:
		return hasStructType(t.Key()) || hasStructType(t.Value())
	case types.Bool, types.Int64, types.Uint64, types.Decimal, types.Float64,
		types.String, types.Bytes, types.UUID, types.Timestamp, types.Date,
		types.Interval, types.JSON, types.Nominal:
	}
	return false
}

func liveFieldCount(t types.Type) int {
	t = t.ValueType()
	switch t.Kind() {
	case types.Struct:
		fields := t.Fields()
		n := len(fields)
		for _, f := range fields {
			n += liveFieldCount(f.Type)
		}
		return n
	case types.Array:
		return liveFieldCount(t.Elem())
	case types.Map:
		return liveFieldCount(t.Key()) + liveFieldCount(t.Value())
	case types.Bool, types.Int64, types.Uint64, types.Decimal, types.Float64,
		types.String, types.Bytes, types.UUID, types.Timestamp, types.Date,
		types.Interval, types.JSON, types.Nominal:
	}
	return 0
}

// stripDroppedFields checks whether a non-null encoded payload of c contains
// any dropped struct field ID (recursively across nested structs, arrays, and
// maps). If none are present, it returns changed=false so callers copy the raw
// bytes verbatim; otherwise it returns the payload with dropped fields removed.
func stripDroppedFields(c catalog.Column, payload []byte) (stripped []byte, changed bool, err error) {
	if liveFieldCount(c.Type) == int(c.MaxFieldID) {
		return nil, false, nil
	}
	has, err := payloadHasDroppedField(c.Type, c.MaxFieldID, payload)
	if err != nil || !has {
		return nil, false, err
	}
	out, err := stripPayload(c.Type, c.MaxFieldID, payload)
	if err != nil {
		return nil, false, err
	}
	return out, true, nil
}

func payloadHasDroppedField(t types.Type, maxField types.FieldID, b []byte) (bool, error) {
	t = t.ValueType()
	switch t.Kind() {
	case types.Array:
		if !hasStructType(t.Elem()) {
			return false, nil
		}
		n, rest, err := count(b, "elements of the Array")
		if err != nil {
			return false, err
		}
		elem := t.Elem()
		for i := range n {
			var ep []byte
			if ep, rest, err = sized(rest); err != nil {
				return false, fmt.Errorf("the element %d of the Array: %w", i+1, err)
			}
			has, err := payloadHasDroppedField(elem, maxField, ep)
			if err != nil || has {
				return has, err
			}
		}
		if len(rest) != 0 {
			return false, fmt.Errorf("the Array value has %d bytes after its elements", len(rest))
		}
		return false, nil
	case types.Map:
		checkKey, checkVal := hasStructType(t.Key()), hasStructType(t.Value())
		if !checkKey && !checkVal {
			return false, nil
		}
		n, rest, err := count(b, "entries of the Map")
		if err != nil {
			return false, err
		}
		kt, vt := t.Key(), t.Value()
		for i := range n {
			var kp, vp []byte
			if kp, rest, err = sized(rest); err != nil {
				return false, fmt.Errorf("the key of the entry %d of the Map: %w", i+1, err)
			}
			if checkKey {
				if has, err := payloadHasDroppedField(kt, maxField, kp); err != nil || has {
					return has, err
				}
			}
			if vp, rest, err = sized(rest); err != nil {
				return false, fmt.Errorf("the value of the entry %d of the Map: %w", i+1, err)
			}
			if checkVal {
				if has, err := payloadHasDroppedField(vt, maxField, vp); err != nil || has {
					return has, err
				}
			}
		}
		if len(rest) != 0 {
			return false, fmt.Errorf("the Map value has %d bytes after its entries", len(rest))
		}
		return false, nil
	case types.Struct:
		fields := t.Fields()
		var last uint64
		for rest := b; len(rest) > 0; {
			id, n := uvarint(rest)
			switch {
			case n == 0:
				return false, fmt.Errorf("the field ID at the position %d of the Struct is not a varint in its shortest form", len(b)-len(rest))
			case id == 0 || id > uint64(maxField):
				return false, fmt.Errorf("the Struct has the field ID %d, which is not from 1 to the highest field ID %d", id, maxField)
			case id <= last:
				return false, fmt.Errorf("the Struct has the field ID %d after the field ID %d", id, last)
			}
			last = id
			fp, after, err := sized(rest[n:])
			if err != nil {
				return false, fmt.Errorf("the field ID %d of the Struct: %w", id, err)
			}
			rest = after
			i := slices.IndexFunc(fields, func(f types.Field) bool { return uint64(f.ID) == id })
			if i < 0 {
				return true, nil
			}
			ft := fields[i].Type.NonNull()
			if hasStructType(ft) {
				has, err := payloadHasDroppedField(ft, maxField, fp)
				if err != nil {
					return false, fmt.Errorf("the field %s of the Struct: %w", fields[i].Name, err)
				}
				if has {
					return true, nil
				}
			}
		}
		return false, nil
	case types.Bool, types.Int64, types.Uint64, types.Decimal, types.Float64,
		types.String, types.Bytes, types.UUID, types.Timestamp, types.Date,
		types.Interval, types.JSON, types.Nominal:
	}
	return false, nil
}

func stripPayload(t types.Type, maxField types.FieldID, b []byte) ([]byte, error) {
	t = t.ValueType()
	switch t.Kind() {
	case types.Array:
		elem := t.Elem()
		if !hasStructType(elem) {
			return b, nil
		}
		n, rest, err := count(b, "elements of the Array")
		if err != nil {
			return nil, err
		}
		out := binary.AppendUvarint(nil, uint64(n))
		for i := range n {
			var ep []byte
			if ep, rest, err = sized(rest); err != nil {
				return nil, fmt.Errorf("the element %d of the Array: %w", i+1, err)
			}
			clean, err := stripPayload(elem, maxField, ep)
			if err != nil {
				return nil, fmt.Errorf("the element %d of the Array: %w", i+1, err)
			}
			out = binary.AppendUvarint(out, uint64(len(clean)))
			out = append(out, clean...)
		}
		if len(rest) != 0 {
			return nil, fmt.Errorf("the Array value has %d bytes after its elements", len(rest))
		}
		return out, nil
	case types.Map:
		kt, vt := t.Key(), t.Value()
		if !hasStructType(kt) && !hasStructType(vt) {
			return b, nil
		}
		n, rest, err := count(b, "entries of the Map")
		if err != nil {
			return nil, err
		}
		out := binary.AppendUvarint(nil, uint64(n))
		for i := range n {
			var kp, vp []byte
			if kp, rest, err = sized(rest); err != nil {
				return nil, fmt.Errorf("the key of the entry %d of the Map: %w", i+1, err)
			}
			cleanK, err := stripPayload(kt, maxField, kp)
			if err != nil {
				return nil, fmt.Errorf("the key of the entry %d of the Map: %w", i+1, err)
			}
			if vp, rest, err = sized(rest); err != nil {
				return nil, fmt.Errorf("the value of the entry %d of the Map: %w", i+1, err)
			}
			cleanV, err := stripPayload(vt, maxField, vp)
			if err != nil {
				return nil, fmt.Errorf("the value of the entry %d of the Map: %w", i+1, err)
			}
			out = binary.AppendUvarint(out, uint64(len(cleanK)))
			out = append(out, cleanK...)
			out = binary.AppendUvarint(out, uint64(len(cleanV)))
			out = append(out, cleanV...)
		}
		if len(rest) != 0 {
			return nil, fmt.Errorf("the Map value has %d bytes after its entries", len(rest))
		}
		return out, nil
	case types.Struct:
		fields := t.Fields()
		var out []byte
		var last uint64
		for rest := b; len(rest) > 0; {
			id, n := uvarint(rest)
			switch {
			case n == 0:
				return nil, fmt.Errorf("the field ID at the position %d of the Struct is not a varint in its shortest form", len(b)-len(rest))
			case id == 0 || id > uint64(maxField):
				return nil, fmt.Errorf("the Struct has the field ID %d, which is not from 1 to the highest field ID %d", id, maxField)
			case id <= last:
				return nil, fmt.Errorf("the Struct has the field ID %d after the field ID %d", id, last)
			}
			last = id
			fp, after, err := sized(rest[n:])
			if err != nil {
				return nil, fmt.Errorf("the field ID %d of the Struct: %w", id, err)
			}
			rest = after
			i := slices.IndexFunc(fields, func(f types.Field) bool { return uint64(f.ID) == id })
			if i < 0 {
				continue
			}
			clean, err := stripPayload(fields[i].Type.NonNull(), maxField, fp)
			if err != nil {
				return nil, fmt.Errorf("the field %s of the Struct: %w", fields[i].Name, err)
			}
			out = binary.AppendUvarint(out, id)
			out = binary.AppendUvarint(out, uint64(len(clean)))
			out = append(out, clean...)
		}
		return out, nil
	case types.Bool, types.Int64, types.Uint64, types.Decimal, types.Float64,
		types.String, types.Bytes, types.UUID, types.Timestamp, types.Date,
		types.Interval, types.JSON, types.Nominal:
	}
	return b, nil
}
