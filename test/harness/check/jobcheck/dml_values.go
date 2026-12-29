package jobcheck

import (
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func decodePayloadParams(names []string, stored []jobfmt.NamedParamValue) ([]history.Value, error) {
	if len(names) == 0 {
		return nil, nil
	}
	byName := make(map[string]jobfmt.NamedParamValue, len(stored))
	for _, p := range stored {
		byName[p.Name] = p
	}
	out := make([]history.Value, len(names))
	for i, name := range names {
		p, ok := byName[name]
		if !ok {
			out[i] = history.OmittedValue()
			continue
		}
		isNull, tv, err := codec.DecodeParamValue(p.ValueBytes)
		if err != nil {
			return nil, fmt.Errorf("param %q: %w", name, err)
		}
		if isNull {
			out[i] = history.NullValue()
			continue
		}
		hv, verr := sqlmodel.ValueOf(tv, inferParamType(tv))
		if verr != nil {
			return nil, fmt.Errorf("param %q: %w", name, verr)
		}
		out[i] = hv
	}
	return out, nil
}

func nullableOrSelf(t types.Type) types.Type {
	nt, err := types.NullableOf(t)
	if err != nil {
		return t
	}
	return nt
}

func inferParamType(v types.Value) types.Type {
	if v.IsNull() {
		return nullableOrSelf(types.Of(types.Int64))
	}
	switch v.Kind() {
	case types.Decimal:
		dt, err := types.DecimalOf(38, v.AsDecimal().Scale())
		if err != nil {
			return types.Of(types.Decimal)
		}
		return dt
	case types.Array:
		elems := v.Elems()
		elem := types.Of(types.Int64)
		for _, e := range elems {
			if !e.IsNull() {
				elem = inferParamType(e)
				break
			}
		}
		t, err := types.ArrayOf(nullableOrSelf(elem))
		if err != nil {
			return types.Of(types.Array)
		}
		return t
	case types.Struct:
		vals := v.Fields()
		fields := make([]types.Field, len(vals))
		for i, fv := range vals {
			fields[i] = types.Field{Name: fmt.Sprintf("f%d", i), Type: nullableOrSelf(inferParamType(fv))}
		}
		t, err := types.StructOf(fields)
		if err != nil {
			return types.Of(types.Struct)
		}
		return t
	case types.Map:
		kt, vt := types.Of(types.String), types.Of(types.String)
		if v.Entries() > 0 {
			ek, ev := v.Entry(0)
			if !ek.IsNull() {
				kt = inferParamType(ek)
			}
			if !ev.IsNull() {
				vt = inferParamType(ev)
			}
		}
		t, err := types.MapOf(kt, nullableOrSelf(vt))
		if err != nil {
			return types.Of(types.Map)
		}
		return t
	case types.Bool, types.Int64, types.Uint64, types.Float64, types.String, types.Bytes,
		types.UUID, types.Timestamp, types.Date, types.Interval, types.JSON, types.Nominal:
		return types.Of(v.Kind())
	default:
		return types.Of(v.Kind())
	}
}

func decodeKVRowToHistory(tbl *catalog.Table, key, value []byte, look codec.Lookup) ([]history.Value, uint64, error) {
	st, err := (codec.Table{TableRef: catalog.TableRef{Def: checkcore.Nullable(tbl)}}).DecodeStored(key, value)
	if err != nil {
		return nil, 0, err
	}
	kv, err := st.Row(look, codec.Every())
	if err != nil {
		return nil, 0, err
	}
	typed, rowID := kv.Values(), kv.RowID()
	row := make([]history.Value, len(typed))
	for i, v := range typed {
		if row[i], err = sqlmodel.ValueOf(v, tbl.Columns[i].Type); err != nil {
			return nil, 0, fmt.Errorf("column %s: %w", tbl.Columns[i].Name, err)
		}
	}
	return row, uint64(rowID), nil
}

func typedRowFromHistory(tbl *catalog.Table, row []history.Value) ([]types.Value, error) {
	out := make([]types.Value, len(row))
	for i, v := range row {
		tv, err := typedValueFromHistory(v, tbl.Columns[i].Type.ValueType())
		if err != nil {
			return nil, fmt.Errorf("column %s: %w", tbl.Columns[i].Name, err)
		}
		out[i] = tv
	}
	return out, nil
}

func typedValueFromHistory(v history.Value, t types.Type) (types.Value, error) {
	if v.IsNull() {
		return types.Null(), nil
	}
	switch t.Kind() {
	case types.Bool:
		return types.BoolValue(*v.Bool), nil
	case types.Int64:
		return types.Int64Value(*v.Int64), nil
	case types.Uint64:
		return types.Uint64Value(*v.Uint64), nil
	case types.Float64:
		return types.Float64Value(*v.Float64), nil
	case types.Decimal:
		d, err := decimal.Parse(*v.Decimal)
		if err != nil {
			return types.Value{}, err
		}
		return types.DecimalValue(d), nil
	case types.String:
		return types.StringValue(*v.String), nil
	case types.Bytes:
		b, err := hex.DecodeString(*v.Bytes)
		if err != nil {
			return types.Value{}, err
		}
		return types.BytesValue(string(b)), nil
	case types.UUID:
		raw := strings.ReplaceAll(*v.UUID, "-", "")
		b, err := hex.DecodeString(raw)
		if err != nil || len(b) != 16 {
			return types.Value{}, fmt.Errorf("invalid UUID %q", *v.UUID)
		}
		var u [16]byte
		copy(u[:], b)
		return types.UUIDValue(u), nil
	case types.Timestamp:
		ts, err := timeval.ParseTimestamp(*v.Timestamp)
		if err != nil {
			return types.Value{}, err
		}
		return types.TimestampValue(ts), nil
	case types.Date:
		d, err := timeval.ParseDate(*v.Date)
		if err != nil {
			return types.Value{}, err
		}
		return types.DateValue(d), nil
	case types.Interval:
		iv, err := timeval.ParseUnitInterval(*v.Interval)
		if err != nil {
			return types.Value{}, err
		}
		return types.IntervalValue(iv), nil
	case types.JSON:
		return sqlmodel.ParseJSONValue(*v.JSON)
	case types.Array:
		elems := make([]types.Value, len(*v.Array))
		for i, ev := range *v.Array {
			tv, err := typedValueFromHistory(ev, t.Elem().ValueType())
			if err != nil {
				return types.Value{}, err
			}
			elems[i] = tv
		}
		return types.ArrayValue(elems), nil
	case types.Struct:
		fields := t.Fields()
		vals := make([]types.Value, len(*v.Struct))
		for i, fv := range *v.Struct {
			tv, err := typedValueFromHistory(fv, fields[i].Type.ValueType())
			if err != nil {
				return types.Value{}, err
			}
			vals[i] = tv
		}
		return types.StructValue(vals), nil
	case types.Map:
		ks := make([]types.Value, len(*v.Map))
		vs := make([]types.Value, len(*v.Map))
		for i, en := range *v.Map {
			kv, err := typedValueFromHistory(en.Key, t.Key().ValueType())
			if err != nil {
				return types.Value{}, err
			}
			vv, err := typedValueFromHistory(en.Value, t.Value().ValueType())
			if err != nil {
				return types.Value{}, err
			}
			ks[i], vs[i] = kv, vv
		}
		return types.MapValue(ks, vs)
	case types.Nominal:
		return typedValueFromHistory(v, t.ValueType())
	default:
		return types.Value{}, errors.New("unsupported type kind")
	}
}
