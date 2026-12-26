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
		// A key of a Map is never a Struct.
		return hasStructType(t.Value())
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
		return liveFieldCount(t.Value())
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
	return stripPayload(c.Type, c.MaxFieldID, payload)
}

// rewrite builds the copy of the payload src from the first item that
// differs from src, so that a payload with no dropped field allocates
// nothing.
type rewrite struct {
	src     []byte
	out     []byte
	changed bool
}

// diverge starts the copy with the bytes of src before the offset at.
func (w *rewrite) diverge(at int) {
	if !w.changed {
		w.out = append(make([]byte, 0, len(w.src)), w.src[:at]...)
		w.changed = true
	}
}

// keep adds the bytes of src from start to end, which do not differ.
func (w *rewrite) keep(start, end int) {
	if w.changed {
		w.out = append(w.out, w.src[start:end]...)
	}
}

func (w *rewrite) sized(payload []byte) {
	w.out = binary.AppendUvarint(w.out, uint64(len(payload)))
	w.out = append(w.out, payload...)
}

func (w *rewrite) result() ([]byte, bool) {
	if !w.changed {
		return w.src, false
	}
	return w.out, true
}

// stripPayload validates the framing of the payload b of a value of t that
// holds a Struct, and returns it without the dropped struct fields. When b
// has none, it returns b itself and changed=false.
func stripPayload(t types.Type, maxField types.FieldID, b []byte) (out []byte, changed bool, err error) {
	t = t.ValueType()
	switch t.Kind() {
	case types.Array:
		elem := t.Elem()
		if !hasStructType(elem) {
			return b, false, nil
		}
		n, rest, err := count(b, "elements of the Array")
		if err != nil {
			return nil, false, err
		}
		w := rewrite{src: b}
		for i := range n {
			start := len(b) - len(rest)
			var ep []byte
			if ep, rest, err = sized(rest); err != nil {
				return nil, false, fmt.Errorf("the element %d of the Array: %w", i+1, err)
			}
			clean, changed, err := stripPayload(elem, maxField, ep)
			if err != nil {
				return nil, false, fmt.Errorf("the element %d of the Array: %w", i+1, err)
			}
			if changed {
				w.diverge(start)
				w.sized(clean)
			} else {
				w.keep(start, len(b)-len(rest))
			}
		}
		if len(rest) != 0 {
			return nil, false, fmt.Errorf("the Array value has %d bytes after its elements", len(rest))
		}
		out, changed := w.result()
		return out, changed, nil
	case types.Map:
		vt := t.Value()
		if !hasStructType(vt) {
			return b, false, nil
		}
		n, rest, err := count(b, "entries of the Map")
		if err != nil {
			return nil, false, err
		}
		w := rewrite{src: b}
		for i := range n {
			start := len(b) - len(rest)
			if rest, err = skipSized(rest); err != nil {
				return nil, false, fmt.Errorf("the key of the entry %d of the Map: %w", i+1, err)
			}
			valueStart := len(b) - len(rest)
			var vp []byte
			if vp, rest, err = sized(rest); err != nil {
				return nil, false, fmt.Errorf("the value of the entry %d of the Map: %w", i+1, err)
			}
			clean, changed, err := stripPayload(vt, maxField, vp)
			if err != nil {
				return nil, false, fmt.Errorf("the value of the entry %d of the Map: %w", i+1, err)
			}
			if changed {
				w.diverge(start)
				w.out = append(w.out, b[start:valueStart]...)
				w.sized(clean)
			} else {
				w.keep(start, len(b)-len(rest))
			}
		}
		if len(rest) != 0 {
			return nil, false, fmt.Errorf("the Map value has %d bytes after its entries", len(rest))
		}
		out, changed := w.result()
		return out, changed, nil
	case types.Struct:
		fields := t.Fields()
		w := rewrite{src: b}
		var last uint64
		for rest := b; len(rest) > 0; {
			start := len(b) - len(rest)
			id, n := uvarint(rest)
			switch {
			case n == 0:
				return nil, false, fmt.Errorf("the field ID at the position %d of the Struct is not a varint in its shortest form", start)
			case id == 0 || id > uint64(maxField):
				return nil, false, fmt.Errorf("the Struct has the field ID %d, which is not from 1 to the highest field ID %d", id, maxField)
			case id <= last:
				return nil, false, fmt.Errorf("the Struct has the field ID %d after the field ID %d", id, last)
			}
			last = id
			fp, after, err := sized(rest[n:])
			if err != nil {
				return nil, false, fmt.Errorf("the field ID %d of the Struct: %w", id, err)
			}
			rest = after
			i := slices.IndexFunc(fields, func(f types.Field) bool { return uint64(f.ID) == id })
			if i < 0 {
				w.diverge(start)
				continue
			}
			clean, changed, err := stripPayload(fields[i].Type.NonNull(), maxField, fp)
			if err != nil {
				return nil, false, fmt.Errorf("the field %s of the Struct: %w", fields[i].Name, err)
			}
			if changed {
				w.diverge(start)
				w.out = binary.AppendUvarint(w.out, id)
				w.sized(clean)
			} else {
				w.keep(start, len(b)-len(rest))
			}
		}
		out, changed := w.result()
		return out, changed, nil
	case types.Bool, types.Int64, types.Uint64, types.Decimal, types.Float64,
		types.String, types.Bytes, types.UUID, types.Timestamp, types.Date,
		types.Interval, types.JSON, types.Nominal:
	}
	return b, false, nil
}
