package columnar

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/opt"
)

// Each Row Group holds a ZoneMap of each user column: the number of the
// NULL values, the number of the oversized STRING values, and the bounds of
// the other values, encoded by the Bound functions of colpart. The bounds of
// a STRING column also hold the oversized values: their prefixes count in
// Min and Max. So HasMinMax is false only when each value is NULL.

// zoneOf returns the ZoneMap of the Row Group of the column c.
func zoneOf(c *colBuilder) colpart.ZoneMap {
	b := &c.blk
	z := colpart.ZoneMap{NullCount: uint32(b.nullCount), OversizedCount: uint32(b.oversizedCount)}
	lo, hi, ok := zoneBounds(b)
	if c.lo != nil {
		if !ok || bytes.Compare(c.lo, lo) < 0 {
			lo = c.lo
		}
		if !ok || bytes.Compare(c.hi, hi) > 0 {
			hi = c.hi
		}
		ok = true
	}
	if ok {
		z.MinMax = opt.Some(colpart.ZoneRange{Min: lo, Max: hi})
	}
	return z
}

// zoneBounds returns the encoded bounds of the values that b holds, and
// false when it holds none.
func zoneBounds(b *block) (lo, hi []byte, ok bool) {
	lowest, highest := -1, -1
	for i := range b.rows {
		if !b.present(i) {
			continue
		}
		if lowest < 0 {
			lowest, highest = i, i
			continue
		}
		if c := compareRows(b, i, lowest); c < 0 {
			lowest = i
		}
		if c := compareRows(b, i, highest); c > 0 {
			highest = i
		}
	}
	if lowest < 0 {
		return nil, nil, false
	}
	switch b.codec {
	case codecBool:
		return colpart.BoolBound(b.bools[lowest]), colpart.BoolBound(b.bools[highest]), true
	case codecInt64:
		return colpart.Int64Bound(b.i64[lowest]), colpart.Int64Bound(b.i64[highest]), true
	case codecUint64:
		return colpart.Uint64Bound(b.u64[lowest]), colpart.Uint64Bound(b.u64[highest]), true
	case codecFloat64:
		return colpart.Float64Bound(b.f64[lowest]), colpart.Float64Bound(b.f64[highest]), true
	case codecDecimal:
		return colpart.DecimalBound(b.dec[lowest]), colpart.DecimalBound(b.dec[highest]), true
	case codecBytes16:
		return colpart.Bytes16Bound(b.b16[lowest]), colpart.Bytes16Bound(b.b16[highest]), true
	case codecString, codecRowID, codecPK, codecKVBytes:
	}
	hi, _ = colpart.StringUpperBound(b.str(highest))
	return colpart.StringLowerBound(b.str(lowest)), hi, true
}

// compareRows compares the values of the rows i and j of b in SQL order.
func compareRows(b *block, i, j int) int {
	switch b.codec {
	case codecBool:
		return cmp.Compare(boolBit(b.bools[i]), boolBit(b.bools[j]))
	case codecInt64:
		return cmp.Compare(b.i64[i], b.i64[j])
	case codecUint64:
		return cmp.Compare(b.u64[i], b.u64[j])
	case codecFloat64:
		// cmp.Compare finds -0 and +0 equal, as SQL does.
		return cmp.Compare(b.f64[i], b.f64[j])
	case codecDecimal:
		return compareDecimal(b.dec[i], b.dec[j])
	case codecBytes16:
		return bytes.Compare(b.b16[i][:], b.b16[j][:])
	case codecString, codecRowID, codecPK, codecKVBytes:
	}
	return bytes.Compare(b.str(i), b.str(j))
}

func compareDecimal(a, b colpart.Decimal128) int {
	if c := cmp.Compare(a.Hi, b.Hi); c != 0 {
		return c
	}
	return cmp.Compare(a.Lo, b.Lo)
}

// zoneBoundBytes returns the bytes of a bound of a ZoneMap of the kind k, or
// -1 for the bound of a STRING column, which has at most
// colpart.ZoneStringBoundBytes bytes.
func zoneBoundBytes(k colpart.Kind) int {
	switch k {
	case colpart.KindBool:
		return 1
	case colpart.KindInt64, colpart.KindUint64, colpart.KindFloat64:
		return 8
	case colpart.KindDecimal, colpart.KindBytes16:
		return 16
	case colpart.KindString, colpart.KindInvalid:
	}
	return -1
}

// readZone reads a ZoneMap of a column of the kind k in a Row Group of rows
// rows from r into z.
func readZone(r *dirReader, z *colpart.ZoneMap, k colpart.Kind, rows int) error {
	flags := r.u8()
	z.NullCount, z.OversizedCount = r.u32(), r.u32()
	lo := r.take(int(r.u8()))
	hi := r.take(int(r.u8()))
	if r.err != nil {
		return nil
	}
	hasMinMax := flags&zoneMinMax != 0
	switch {
	case flags&^zoneMinMax != 0:
		return fmt.Errorf("the flags are %#x", flags)
	case uint64(z.NullCount)+uint64(z.OversizedCount) > uint64(rows):
		return fmt.Errorf("%d NULL and %d oversized values are more than the %d rows", z.NullCount, z.OversizedCount, rows)
	case z.OversizedCount > 0 && k != colpart.KindString:
		return fmt.Errorf("a column of the kind %d has %d oversized values", k, z.OversizedCount)
	case hasMinMax != (int(z.NullCount) < rows):
		return fmt.Errorf("it has %d NULL values of %d rows, and a Min and a Max is %v", z.NullCount, rows, hasMinMax)
	}
	if !hasMinMax {
		if len(lo) != 0 || len(hi) != 0 {
			return errors.New("it has no Min and Max, and has their bytes")
		}
		z.MinMax = opt.None[colpart.ZoneRange]()
		return nil
	}
	if n := zoneBoundBytes(k); n >= 0 && (len(lo) != n || len(hi) != n) {
		return fmt.Errorf("its Min has %d bytes and its Max %d, want %d", len(lo), len(hi), n)
	}
	if k == colpart.KindString && (len(lo) > colpart.ZoneStringBoundBytes || len(hi) > colpart.ZoneStringBoundBytes) {
		return fmt.Errorf("its Min has %d bytes and its Max %d, more than %d", len(lo), len(hi), colpart.ZoneStringBoundBytes)
	}
	if k == colpart.KindBool && (hi[0] > 1) {
		return fmt.Errorf("its Max is %d, which is no BOOL", hi[0])
	}
	if bytes.Compare(lo, hi) > 0 {
		return errors.New("its Min is after its Max")
	}
	z.MinMax = opt.Some(colpart.ZoneRange{Min: lo, Max: hi})
	return nil
}
