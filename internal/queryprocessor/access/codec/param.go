package codec

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/jsonvalue"
)

const (
	paramTagNull byte = iota
	paramTagBool
	paramTagInt64
	paramTagUint64
	paramTagFloat64
	paramTagDecimal
	paramTagString
	paramTagBytes
	paramTagUUID
	paramTagTimestamp
	paramTagDate
	paramTagInterval
	paramTagJSON
	paramTagArray
	paramTagStruct
	paramTagMap
)

// EncodeParamValue encodes a named SQL parameter value losslessly into a
// non-empty self-describing byte slice suitable for DMLExecPayload.Params.
// A NULL value encodes as the single byte paramTagNull.
func EncodeParamValue(v types.Value) ([]byte, error) {
	if v.IsNull() {
		return []byte{paramTagNull}, nil
	}
	return appendParamValue(nil, v, 0)
}

// DecodeParamValue decodes a byte slice produced by EncodeParamValue,
// returning isNull=true for paramTagNull or the reconstructed types.Value.
func DecodeParamValue(data []byte) (isNull bool, v types.Value, err error) {
	if len(data) == 0 {
		return false, types.Value{}, errors.New("decode DML job parameter: value bytes are empty")
	}
	if data[0] == paramTagNull {
		if len(data) != 1 {
			return false, types.Value{}, fmt.Errorf("decode DML job parameter: NULL value has %d bytes, want 1", len(data))
		}
		return true, types.Value{}, nil
	}
	budget := len(data)
	val, rest, err := readParamValue(data, 0, &budget)
	if err != nil {
		return false, types.Value{}, err
	}
	if len(rest) != 0 {
		return false, types.Value{}, fmt.Errorf("decode DML job parameter: %d trailing bytes", len(rest))
	}
	return false, val, nil
}

func appendParamValue(dst []byte, v types.Value, depth int) ([]byte, error) {
	if depth > types.MaxDepth {
		return nil, fmt.Errorf("encode DML job parameter: nesting depth exceeds limit %d", types.MaxDepth)
	}
	if v.IsNull() {
		return append(dst, paramTagNull), nil
	}
	switch v.Kind() {
	case types.Bool:
		b := byte(0)
		if v.AsBool() {
			b = 1
		}
		return append(dst, paramTagBool, b), nil
	case types.Int64:
		return binary.AppendVarint(append(dst, paramTagInt64), v.AsInt64()), nil
	case types.Uint64:
		return binary.AppendUvarint(append(dst, paramTagUint64), v.AsUint64()), nil
	case types.Float64:
		return binary.BigEndian.AppendUint64(append(dst, paramTagFloat64), math.Float64bits(v.AsFloat64())), nil
	case types.Decimal:
		d := v.AsDecimal()
		scale := d.Scale()
		hi, lo, ok := d.Unscaled(scale)
		if !ok {
			return nil, errors.New("encode DML job parameter: DECIMAL value overflows int128")
		}
		dst = append(dst, paramTagDecimal, byte(scale))
		var buf [16]byte
		binary.BigEndian.PutUint64(buf[:8], uint64(hi))
		binary.BigEndian.PutUint64(buf[8:], lo)
		return append(dst, buf[:]...), nil
	case types.String:
		s := v.AsString()
		if !utf8.ValidString(s) {
			return nil, errors.New("encode DML job parameter: STRING is not valid UTF-8")
		}
		dst = binary.AppendUvarint(append(dst, paramTagString), uint64(len(s)))
		return append(dst, s...), nil
	case types.Bytes:
		bs := v.AsBytes()
		dst = binary.AppendUvarint(append(dst, paramTagBytes), uint64(len(bs)))
		return append(dst, bs...), nil
	case types.UUID:
		u := v.AsUUID()
		return append(append(dst, paramTagUUID), u[:]...), nil
	case types.Timestamp:
		return binary.AppendVarint(append(dst, paramTagTimestamp), v.AsTimestamp().Micros()), nil
	case types.Date:
		return binary.AppendVarint(append(dst, paramTagDate), int64(v.AsDate().Days())), nil
	case types.Interval:
		return binary.AppendVarint(append(dst, paramTagInterval), v.AsInterval().Micros()), nil
	case types.JSON:
		j := v.AsJSON()
		dst = binary.AppendUvarint(append(dst, paramTagJSON), uint64(len(j)))
		return append(dst, j...), nil
	case types.Array:
		elems := v.Elems()
		dst = binary.AppendUvarint(append(dst, paramTagArray), uint64(len(elems)))
		var err error
		for _, elem := range elems {
			if dst, err = appendParamValue(dst, elem, depth+1); err != nil {
				return nil, err
			}
		}
		return dst, nil
	case types.Struct:
		fields := v.Fields()
		dst = binary.AppendUvarint(append(dst, paramTagStruct), uint64(len(fields)))
		var err error
		for _, f := range fields {
			if dst, err = appendParamValue(dst, f, depth+1); err != nil {
				return nil, err
			}
		}
		return dst, nil
	case types.Map:
		n := v.Entries()
		dst = binary.AppendUvarint(append(dst, paramTagMap), uint64(n))
		var err error
		for i := range n {
			k, e := v.Entry(i)
			if dst, err = appendParamValue(dst, k, depth+1); err != nil {
				return nil, err
			}
			if dst, err = appendParamValue(dst, e, depth+1); err != nil {
				return nil, err
			}
		}
		return dst, nil
	case types.Nominal:
	}
	return nil, fmt.Errorf("encode DML job parameter: unsupported value kind %s", v.Kind())
}

func readParamValue(b []byte, depth int, budget *int) (types.Value, []byte, error) {
	if depth > types.MaxDepth {
		return types.Value{}, nil, fmt.Errorf("decode DML job parameter: nesting depth exceeds limit %d", types.MaxDepth)
	}
	if len(b) == 0 {
		return types.Value{}, nil, errors.New("decode DML job parameter: truncated tag")
	}
	tag, rest := b[0], b[1:]
	switch tag {
	case paramTagNull:
		return types.Null(), rest, nil
	case paramTagBool:
		if len(rest) < 1 || rest[0] > 1 {
			return types.Value{}, nil, errors.New("decode DML job parameter: invalid BOOL byte")
		}
		return types.BoolValue(rest[0] == 1), rest[1:], nil
	case paramTagInt64:
		n, sz := binary.Varint(rest)
		if sz <= 0 {
			return types.Value{}, nil, errors.New("decode DML job parameter: invalid INT64 varint")
		}
		return types.Int64Value(n), rest[sz:], nil
	case paramTagUint64:
		n, sz := binary.Uvarint(rest)
		if sz <= 0 {
			return types.Value{}, nil, errors.New("decode DML job parameter: invalid UINT64 varint")
		}
		return types.Uint64Value(n), rest[sz:], nil
	case paramTagFloat64:
		if len(rest) < 8 {
			return types.Value{}, nil, errors.New("decode DML job parameter: truncated FLOAT64")
		}
		val, err := Float64Value(math.Float64frombits(binary.BigEndian.Uint64(rest[:8])))
		if err != nil {
			return types.Value{}, nil, fmt.Errorf("decode DML job parameter: %w", err)
		}
		return val, rest[8:], nil
	case paramTagDecimal:
		if len(rest) < 17 {
			return types.Value{}, nil, errors.New("decode DML job parameter: truncated DECIMAL")
		}
		scale := int(rest[0])
		hi := int64(binary.BigEndian.Uint64(rest[1:9]))
		lo := binary.BigEndian.Uint64(rest[9:17])
		d, ok := decimal.FromUnscaled(hi, lo, scale)
		if !ok {
			return types.Value{}, nil, errors.New("decode DML job parameter: invalid DECIMAL value")
		}
		return types.DecimalValue(d), rest[17:], nil
	case paramTagString:
		raw, after, err := readParamBytes(rest, "STRING")
		if err != nil {
			return types.Value{}, nil, err
		}
		if !utf8.Valid(raw) {
			return types.Value{}, nil, errors.New("decode DML job parameter: STRING is not valid UTF-8")
		}
		return types.StringValue(string(raw)), after, nil
	case paramTagBytes:
		raw, after, err := readParamBytes(rest, "BYTES")
		if err != nil {
			return types.Value{}, nil, err
		}
		return types.BytesValue(string(raw)), after, nil
	case paramTagUUID:
		if len(rest) < 16 {
			return types.Value{}, nil, errors.New("decode DML job parameter: truncated UUID")
		}
		return types.UUIDValue([16]byte(rest[:16])), rest[16:], nil
	case paramTagTimestamp, paramTagDate, paramTagInterval:
		n, sz := binary.Varint(rest)
		if sz <= 0 {
			return types.Value{}, nil, errors.New("decode DML job parameter: invalid temporal varint")
		}
		var t types.Type
		switch tag {
		case paramTagTimestamp:
			t = types.Of(types.Timestamp)
		case paramTagDate:
			t = types.Of(types.Date)
		case paramTagInterval:
			t = types.Of(types.Interval)
		}
		val, err := TimeValue(t, n)
		if err != nil {
			return types.Value{}, nil, fmt.Errorf("decode DML job parameter: %w", err)
		}
		return val, rest[sz:], nil
	case paramTagJSON:
		raw, after, err := readParamBytes(rest, "JSON")
		if err != nil {
			return types.Value{}, nil, err
		}
		doc, jerr := jsonvalue.Parse(string(raw))
		if jerr != nil {
			return types.Value{}, nil, fmt.Errorf("decode DML job parameter: JSON: %w", jerr)
		}
		return types.JSONValue(doc), after, nil
	case paramTagArray:
		n, after, err := readParamCount(rest, "ARRAY", 1, budget)
		if err != nil {
			return types.Value{}, nil, err
		}
		elems := make([]types.Value, n)
		for i := range n {
			if elems[i], after, err = readParamValue(after, depth+1, budget); err != nil {
				return types.Value{}, nil, err
			}
		}
		return types.ArrayValue(elems), after, nil
	case paramTagStruct:
		n, after, err := readParamCount(rest, "STRUCT", 1, budget)
		if err != nil {
			return types.Value{}, nil, err
		}
		fields := make([]types.Value, n)
		for i := range n {
			if fields[i], after, err = readParamValue(after, depth+1, budget); err != nil {
				return types.Value{}, nil, err
			}
		}
		return types.StructValue(fields), after, nil
	case paramTagMap:
		n, after, err := readParamCount(rest, "MAP", 2, budget)
		if err != nil {
			return types.Value{}, nil, err
		}
		keys := make([]types.Value, n)
		vals := make([]types.Value, n)
		for i := range n {
			if keys[i], after, err = readParamValue(after, depth+1, budget); err != nil {
				return types.Value{}, nil, err
			}
			if vals[i], after, err = readParamValue(after, depth+1, budget); err != nil {
				return types.Value{}, nil, err
			}
		}
		mv, merr := types.MapValue(keys, vals)
		if merr != nil {
			return types.Value{}, nil, fmt.Errorf("decode DML job parameter: MAP: %w", merr)
		}
		return mv, after, nil
	default:
		return types.Value{}, nil, fmt.Errorf("decode DML job parameter: unknown tag %d", tag)
	}
}

func readParamBytes(b []byte, what string) ([]byte, []byte, error) {
	n, sz := binary.Uvarint(b)
	if sz <= 0 {
		return nil, nil, fmt.Errorf("decode DML job parameter: invalid %s length", what)
	}
	rest := b[sz:]
	if n > uint64(len(rest)) {
		return nil, nil, fmt.Errorf("decode DML job parameter: truncated %s payload", what)
	}
	return rest[:n], rest[n:], nil
}

func readParamCount(b []byte, what string, minElemBytes uint64, budget *int) (int, []byte, error) {
	n, sz := binary.Uvarint(b)
	if sz <= 0 {
		return 0, nil, fmt.Errorf("decode DML job parameter: invalid %s length", what)
	}
	rest := b[sz:]
	if n > uint64(len(rest))/minElemBytes {
		return 0, nil, fmt.Errorf("decode DML job parameter: %s count %d exceeds capacity of remaining %d bytes", what, n, len(rest))
	}
	cost := int(n * minElemBytes)
	if cost > *budget {
		return 0, nil, fmt.Errorf("decode DML job parameter: %s count %d exceeds remaining decode budget %d", what, n, *budget)
	}
	*budget -= cost
	return int(n), rest, nil
}
