package access

import (
	"bytes"
	"errors"
	"fmt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/cells"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/colscan"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"slices"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// Range is a set of ranges of the rows of a table by the values of one of
// its keys: Key says which. Columns holds the conditions on the first
// len(Columns) columns of the key, in the order of the key: a row is in the
// set when the value of each of these columns meets the conditions of its
// column. Each column but the last has a condition of equality, so the set
// holds a range for each combination of the values of those columns that
// meet their conditions. A Range with no column holds every row.
//
// Tenants selects the tenants whose rows the set holds, when the statement
// reads the rows of every tenant of the table. Its zero value selects every
// tenant.
type Range struct {
	Key     catalog.Key
	Columns []Column
	Tenants Tenants
}

// Tenants selects the tenants whose rows a scan of every tenant of a table
// reads. When Listed is true, the scan reads only the tenants of Keys, which
// can repeat a tenant: a tenant out of Keys holds no row of the set. Keep,
// when it is not nil, reports whether the scan reads the rows of a tenant:
// the scan calls it before it reads a row of the tenant, and reads no row of
// a tenant for which it returns false. A scan in the reverse order of the
// keys calls Keep only for the tenants of Keys.
type Tenants struct {
	Listed bool
	Keys   []tenant.Key
	Keep   func(tenant.Key) (bool, error)
}

// Interval is the values of a column from Lo up to Hi, both in it.
type Interval struct {
	Lo, Hi types.Value
}

// Column holds the conditions on one column of a key. A value meets them
// when it is one of the values of each element of Equal, after each bound
// of Lower, and before each bound of Upper. NULL in an element of Equal is
// the NULL of the column, the value that IS NULL takes, and a bound of NULL
// holds no row. No value of a column of a primary key is NULL. A row of a
// multi-valued index meets the conditions of its Array column when one of
// the elements of its Array meets them: Equal holds elements, and no bound
// is on that column.
//
// Within, when it is not nil, holds intervals of the column in the order of
// their values, and a value meets the conditions only in one of them. It
// narrows only a column without a condition of equality.
//
// Tuples, when it is not nil, holds the tuples of a condition of equality
// on the column and the columns of the key after it, each tuple of
// len(Tuples[0]) values, in the order of the key: the column and those
// columns together take the values of one of the tuples, and no NULL. The
// elements of the Range for those other columns hold no condition, and
// Tuples holds at least one tuple.
type Column struct {
	// Equal holds the values of each condition of equality on the column.
	Equal        [][]types.Value
	Lower, Upper []scanplan.Bound[types.Value]
	Within       []Interval
	Tuples       [][]types.Value
}

// keyLayout is the way that the keys that a scan reads hold the values of
// the columns of the key of the scan: the keys of the rows for the primary
// key, and the keys of the entries for a unique constraint or an index.
type keyLayout interface {
	// width returns the number of the columns of the key.
	width() int
	// column returns the type of the column i of the key as the keys hold
	// its values: the type of the elements for the Array of a multi-valued
	// index.
	column(i int) (types.Type, error)
	// nulls reports whether the keys hold NULL in a column.
	nulls() bool
	// span returns the range of the keys whose first len(vs) columns have
	// the values vs. A NULL of vs is the NULL of its column.
	span(vs []types.Value) (keyspace.Span, error)
	// between returns the range of the keys whose first len(vs) columns have
	// the values vs, and whose next column has a value that is not NULL,
	// after each bound of lower, and before each bound of upper. Each bound
	// has a value of the type of the column that the keys hold. The range
	// can be empty.
	between(vs []types.Value, lower, upper []scanplan.Bound[types.Value]) (keyspace.Span, error)
}

// tableKeyLayout returns the layout of the keys of the key k of t.
func tableKeyLayout(t codec.Table, k catalog.Key) (keyLayout, error) {
	if k.Kind() == catalog.PrimaryKeyKind {
		return rowKeys{t}, nil
	}
	e, err := t.EntryKeysOf(k)
	if err != nil {
		return nil, err
	}
	return entryKeyLayout{EntryKeys: e}, nil
}

// rowKeys is the primary key of a table as the keys of its rows hold it.
type rowKeys struct{ t codec.Table }

func (k rowKeys) width() int { return len(k.t.Def.PrimaryKey.Columns) }

func (k rowKeys) column(i int) (types.Type, error) {
	c, err := codec.KeyColumn(k.t.Def, i)
	return c.Type, err
}

func (rowKeys) nulls() bool { return false }

func (k rowKeys) span(vs []types.Value) (keyspace.Span, error) { return k.t.KeySpan(vs) }

func (k rowKeys) between(vs []types.Value, lower, upper []scanplan.Bound[types.Value]) (keyspace.Span, error) {
	s, err := k.t.KeySpan(vs)
	if err != nil {
		return keyspace.Span{}, err
	}
	key := func(b scanplan.Bound[types.Value]) (keyspace.Span, error) {
		return k.t.KeySpan(append(vs[:len(vs):len(vs)], b.Value))
	}
	for _, b := range lower {
		ks, err := key(b)
		if err != nil {
			return keyspace.Span{}, err
		}
		end := ks.End
		if b.Inclusive {
			end = ks.Start
		}
		if bytes.Compare(end, s.Start) > 0 {
			s.Start = end
		}
	}
	for _, b := range upper {
		ks, err := key(b)
		if err != nil {
			return keyspace.Span{}, err
		}
		end := ks.Start
		if b.Inclusive {
			end = ks.End
		}
		if bytes.Compare(end, s.End) < 0 {
			s.End = end
		}
	}
	return s, nil
}

// ranges calls fn with the keys of each range of r that can hold a row, in
// the order of the keys. No two ranges hold one key. When the statement
// reads the rows of every tenant of t, r is no range of their keys, so
// ranges gives the keys of every row of each listed tenant of r.Tenants
// that its Keep keeps, or of every row of t when r.Tenants lists none: r
// then reads by the primary key.
// It stops at the first error of fn, and returns it.
//
// The values of each column of the key that meet the conditions of the
// column do not depend on the columns before it, so ranges takes them once
// for each column, and makes the ranges one by one, as the product of the
// values of the columns. The columns of a condition of tuples take the
// values of each of its tuples together, as one factor of the product. It
// passes each value through the account acct.
//
// A value can be a value that no key holds: a DECIMAL with more digits
// after the point than the scale of its column, or with an integer part too
// large for the column. No row has such a value, and a bound of such a
// value bounds the column at the closest value that a key can hold inside
// the range, so that the ranges hold the rows of r and no other row.
// SpanRequest returns the colscan.SpanRequest selecting the rows of r in t.
// r must read by the primary key with no conditions on its columns.
func (r Range) SpanRequest(t codec.Table, acct *account.Statement) (colscan.SpanRequest, error) {
	ranges := func(fn func(keyspace.Span) error) error {
		return r.ranges(t, acct, fn)
	}
	if !r.Tenants.Listed && r.Tenants.Keep != nil {
		return colscan.NewFilteredSpanRequest(t.Def.ID, r.Key, len(r.Columns), r.Tenants.Keep, ranges)
	}
	return colscan.NewSpanRequest(t.Def.ID, r.Key, len(r.Columns), ranges)
}

func (r Range) ranges(t codec.Table, acct *account.Statement, fn func(keyspace.Span) error) error {
	return r.rangesOrder(t, acct, false, fn)
}

func (r Range) rangesOrder(t codec.Table, acct *account.Statement, reverse bool, fn func(keyspace.Span) error) error {
	if t.EveryTenant() {
		if r.Key.Kind() != catalog.PrimaryKeyKind {
			return fmt.Errorf("a read of the rows of every tenant of the table %d reads by the key %+v, and such a read reads by the primary key", t.Def.ID, r.Key)
		}
		if r.Tenants.Listed {
			return r.Tenants.spans(t, acct, reverse, fn)
		}
		all, err := tablekey.TableRowSpan(t.Def.ID, keyspace.AllTenants())
		if err != nil {
			return err
		}
		return fn(all)
	}
	lay, err := tableKeyLayout(t, r.Key)
	if err != nil {
		return err
	}
	if n := lay.width(); len(r.Columns) > n {
		return fmt.Errorf("the ranges of the rows of the table %d have conditions on %d columns, and the key %+v has %d columns", t.Def.ID, len(r.Columns), r.Key, n)
	}
	scratch := acct.Scope()
	defer scratch.Release()
	plan, empty, err := compileRangePlan(lay, r.Columns, acct, scratch)
	if err != nil || empty {
		return err
	}
	return plan.emit(lay, reverse, fn)
}

type rangeGroup struct {
	rows        [][]types.Value
	maxKeyBytes uint64
}

type compiledRange struct {
	groups       []rangeGroup
	bounds       int
	tailCol      Column
	tailWithin   []Interval
	tailMaxBytes uint64
}

func compileRangePlan(lay keyLayout, cols []Column, acct, scratch *account.Statement) (compiledRange, bool, error) {
	cr := compiledRange{bounds: -1}
	var first []types.Value
	for i := 0; i < len(cols); {
		c := cols[i]
		if c.Tuples != nil {
			w := len(c.Tuples[0])
			if i+w > len(cols) {
				return compiledRange{}, false, fmt.Errorf("a condition of tuples of %d values on column %d exceeds %d columns", w, i, len(cols))
			}
			rows, maxBytes, err := tuplesMeeting(lay, first, i, c.Tuples, cols[i:i+w], acct, scratch)
			if err != nil || len(rows) == 0 {
				return compiledRange{}, len(rows) == 0, err
			}
			cr.groups = append(cr.groups, rangeGroup{rows: rows, maxKeyBytes: maxBytes})
			first = append(first, rows[0]...)
			i += w
			continue
		}
		if len(c.Equal) == 0 {
			cr.bounds = i
			cr.tailCol = c
			if c.Within != nil {
				typ, err := lay.column(i)
				if err != nil {
					return compiledRange{}, false, err
				}
				ivs, maxBytes, empty, err := pruneWithin(lay, first, typ, c.Lower, c.Upper, c.Within)
				if err != nil || empty {
					return compiledRange{}, empty, err
				}
				cr.tailWithin = ivs
				cr.tailMaxBytes = maxBytes
			} else {
				typ, err := lay.column(i)
				if err != nil {
					return compiledRange{}, false, err
				}
				sp, empty, err := bounded(lay, first, typ, c.Lower, c.Upper)
				if err != nil || empty {
					return compiledRange{}, empty, err
				}
				cr.tailMaxBytes = max(uint64(len(sp.Start)), uint64(len(sp.End)))
			}
			break
		}
		typ, err := lay.column(i)
		if err != nil {
			return compiledRange{}, false, err
		}
		var values []types.Value
		if v, ok := c.one(); ok {
			if err := acct.Pass(0); err != nil {
				return compiledRange{}, false, err
			}
			if !holds(lay, typ, v) {
				return compiledRange{}, true, nil
			}
			values = c.Equal[0]
		} else {
			within, empty, err := bounded(lay, first, typ, c.Lower, c.Upper)
			if err != nil || empty {
				return compiledRange{}, empty, err
			}
			if values, err = meeting(lay, first, typ, c.Equal, within, acct, scratch); err != nil || len(values) == 0 {
				return compiledRange{}, len(values) == 0, err
			}
		}
		var maxBytes uint64
		for _, v := range values {
			sp, err := lay.span(append(first[:len(first):len(first)], v))
			if err != nil {
				return compiledRange{}, false, err
			}
			if b := max(uint64(len(sp.Start)), uint64(len(sp.End))); b > maxBytes {
				maxBytes = b
			}
		}
		if err := holdBytes(scratch, mulCharge(uint64(len(values)), 24)); err != nil {
			return compiledRange{}, false, err
		}
		group := make([][]types.Value, len(values))
		for j := range values {
			group[j] = values[j : j+1 : j+1]
		}
		cr.groups = append(cr.groups, rangeGroup{rows: group, maxKeyBytes: maxBytes})
		first = append(first, values[0])
		i++
	}
	return cr, false, nil
}

func (cr compiledRange) emit(lay keyLayout, reverse bool, fn func(keyspace.Span) error) error {
	at := make([]int, len(cr.groups))
	vs := make([]types.Value, 0, len(cr.groups))
	if reverse {
		for i, g := range cr.groups {
			at[i] = len(g.rows) - 1
		}
	}
	for {
		vs = vs[:0]
		for i, g := range cr.groups {
			vs = append(vs, g.rows[at[i]]...)
		}
		if cr.bounds >= 0 && cr.tailWithin != nil {
			col := cr.tailCol
			col.Within = cr.tailWithin
			if err := col.within(lay, vs, cr.bounds, reverse, fn); err != nil {
				return err
			}
		} else {
			s, err := lay.span(vs)
			empty := false
			if err == nil && cr.bounds >= 0 {
				var typ types.Type
				if typ, err = lay.column(cr.bounds); err == nil {
					s, empty, err = bounded(lay, vs, typ, cr.tailCol.Lower, cr.tailCol.Upper)
				}
			}
			if err != nil {
				return err
			}
			if !empty {
				if err := fn(s); err != nil {
					return err
				}
			}
		}
		if reverse {
			i := len(at) - 1
			for ; i >= 0; i-- {
				if at[i]--; at[i] >= 0 {
					break
				}
				at[i] = len(cr.groups[i].rows) - 1
			}
			if i < 0 {
				return nil
			}
		} else {
			i := len(at) - 1
			for ; i >= 0; i-- {
				if at[i]++; at[i] < len(cr.groups[i].rows) {
					break
				}
				at[i] = 0
			}
			if i < 0 {
				return nil
			}
		}
	}
}

func pruneWithin(lay keyLayout, vs []types.Value, typ types.Type, lower, upper []scanplan.Bound[types.Value], within []Interval) ([]Interval, uint64, bool, error) {
	var out []Interval
	var maxBytes uint64
	for _, iv := range within {
		lo := append(lower[:len(lower):len(lower)], scanplan.Bound[types.Value]{Value: iv.Lo, Inclusive: true})
		hi := append(upper[:len(upper):len(upper)], scanplan.Bound[types.Value]{Value: iv.Hi, Inclusive: true})
		s, empty, err := bounded(lay, vs, typ, lo, hi)
		if err != nil {
			return nil, 0, false, err
		}
		if empty {
			continue
		}
		out = append(out, iv)
		if b := max(uint64(len(s.Start)), uint64(len(s.End))); b > maxBytes {
			maxBytes = b
		}
	}
	if len(out) == 0 {
		return nil, 0, true, nil
	}
	return out, maxBytes, false, nil
}

// tuplesMeeting returns the tuples of tuples whose values the columns of
// lay from the column i on take, after the values vs of the columns before
// them, intersected with the scalar conditions on cols: the tuples whose
// values a key holds, each once, in the order of the keys. It charges peak
// memory in scratch and passes each tuple through acct.
func tuplesMeeting(lay keyLayout, vs []types.Value, i int, tuples [][]types.Value, cols []Column, acct, scratch *account.Statement) ([][]types.Value, uint64, error) {
	w := len(tuples[0])
	if n := lay.width(); i+w > n {
		return nil, 0, fmt.Errorf("a condition of tuples of %d values on the column %d of a key of %d columns", w, i, n)
	}
	typs := make([]types.Type, w)
	for j := range typs {
		typ, err := lay.column(i + j)
		if err != nil {
			return nil, 0, err
		}
		typs[j] = typ
	}
	// Precompute scalar equality key-value sets per tuple column.
	eqSets := make([][]map[string]struct{}, w)
	for j, c := range cols {
		if len(c.Equal) == 0 {
			continue
		}
		eqSets[j] = make([]map[string]struct{}, 0, len(c.Equal))
		for _, list := range c.Equal {
			m := make(map[string]struct{}, len(list))
			for _, ev := range list {
				if ev.IsNull() || !keyHolds(typs[j], ev) {
					continue
				}
				enc, err := encodeSingleKeyVal(typs[j], ev)
				if err != nil {
					return nil, 0, err
				}
				m[enc] = struct{}{}
			}
			if len(m) == 0 {
				return nil, 0, nil
			}
			eqSets[j] = append(eqSets[j], m)
		}
	}
	tupleMatchesScalar := func(j int, v types.Value) (bool, error) {
		c := cols[j]
		if len(eqSets[j]) > 0 {
			enc, err := encodeSingleKeyVal(typs[j], v)
			if err != nil {
				return false, err
			}
			for _, m := range eqSets[j] {
				if _, ok := m[enc]; !ok {
					return false, nil
				}
			}
		}
		for _, b := range c.Lower {
			if b.Value.IsNull() {
				return false, nil
			}
			cmpRes, ok := compareKeyVal(typs[j], v, b.Value, false)
			if !ok || cmpRes < 0 || (!b.Inclusive && cmpRes == 0) {
				return false, nil
			}
		}
		for _, b := range c.Upper {
			if b.Value.IsNull() {
				return false, nil
			}
			cmpRes, ok := compareKeyVal(typs[j], v, b.Value, true)
			if !ok || cmpRes > 0 || (!b.Inclusive && cmpRes == 0) {
				return false, nil
			}
		}
		if c.Within != nil {
			inAny := false
			for _, iv := range c.Within {
				loCmp, okLo := compareKeyVal(typs[j], v, iv.Lo, false)
				hiCmp, okHi := compareKeyVal(typs[j], v, iv.Hi, true)
				if okLo && okHi && loCmp >= 0 && hiCmp <= 0 {
					inAny = true
					break
				}
			}
			if !inAny {
				return false, nil
			}
		}
		return true, nil
	}

	type keyed struct {
		key   []byte
		tuple []types.Value
	}
	if err := holdBytes(scratch, mulCharge(uint64(len(tuples)), 48)); err != nil {
		return nil, 0, err
	}
	out := make([]keyed, 0, len(tuples))
	var maxBytes uint64
	for _, tuple := range tuples {
		held := true
		for j, v := range tuple {
			if v.IsNull() || !keyHolds(typs[j], v) {
				held = false
				break
			}
			ok, err := tupleMatchesScalar(j, v)
			if err != nil {
				return nil, 0, err
			}
			if !ok {
				held = false
				break
			}
		}
		if !held {
			continue
		}
		s, err := lay.span(append(vs[:len(vs):len(vs)], tuple...))
		if err != nil {
			return nil, 0, err
		}
		if err := acct.Pass(len(s.Start)); err != nil {
			return nil, 0, err
		}
		if err := holdBytes(scratch, addCharge(uint64(len(s.Start)), uint64(len(s.End)))); err != nil {
			return nil, 0, err
		}
		if b := max(uint64(len(s.Start)), uint64(len(s.End))); b > maxBytes {
			maxBytes = b
		}
		out = append(out, keyed{s.Start, tuple})
	}
	slices.SortFunc(out, func(a, b keyed) int { return bytes.Compare(a.key, b.key) })
	out = slices.CompactFunc(out, func(a, b keyed) bool { return bytes.Equal(a.key, b.key) })
	rows := make([][]types.Value, len(out))
	for j, o := range out {
		rows[j] = o.tuple
	}
	return rows, maxBytes, nil
}

func encodeSingleKeyVal(typ types.Type, v types.Value) (string, error) {
	kv, err := codec.KeyValue(typ, v)
	if err != nil {
		return "", err
	}
	b, err := tablekey.EncodeBitmapValue(tablekey.BitmapOf(kv))
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func compareKeyVal(typ types.Type, v, bound types.Value, upper bool) (int, bool) {
	b, holds, past := keyBound(typ, scanplan.Bound[types.Value]{Value: bound, Inclusive: true}, upper)
	if past {
		return 0, false
	}
	if !holds {
		if upper {
			return -1, true
		}
		return 1, true
	}
	return types.Compare(v, b.Value), true
}

// within calls fn with the keys of lay whose first columns have the values
// vs, and whose column i, the column of c, meets the bounds of c in one of
// the intervals of c, interval by interval, in the order of the keys or its
// reverse.
func (c Column) within(lay keyLayout, vs []types.Value, i int, reverse bool, fn func(keyspace.Span) error) error {
	typ, err := lay.column(i)
	if err != nil {
		return err
	}
	for j := range c.Within {
		iv := c.Within[j]
		if reverse {
			iv = c.Within[len(c.Within)-1-j]
		}
		lower := append(c.Lower[:len(c.Lower):len(c.Lower)], scanplan.Bound[types.Value]{Value: iv.Lo, Inclusive: true})
		upper := append(c.Upper[:len(c.Upper):len(c.Upper)], scanplan.Bound[types.Value]{Value: iv.Hi, Inclusive: true})
		s, empty, err := bounded(lay, vs, typ, lower, upper)
		if err != nil {
			return err
		}
		if !empty {
			if err := fn(s); err != nil {
				return err
			}
		}
	}
	return nil
}

// spans calls fn with the keys of the rows of each tenant of ts.Keys in t
// that ts.Keep keeps, each tenant once, in the order of the keys or its
// reverse. It passes each tenant through acct.
func (ts Tenants) spans(t codec.Table, acct *account.Statement, reverse bool, fn func(keyspace.Span) error) error {
	type keyed struct {
		span keyspace.Span
		id   tenant.Key
	}
	list := make([]keyed, 0, len(ts.Keys))
	for _, id := range ts.Keys {
		kt, err := codec.KeyTenant(t.Def, id)
		if err != nil {
			return err
		}
		s, err := tablekey.TableRowSpan(t.Def.ID, kt.Scope())
		if err != nil {
			return err
		}
		if err := acct.Pass(len(s.Start)); err != nil {
			return err
		}
		list = append(list, keyed{s, id})
	}
	slices.SortFunc(list, func(a, b keyed) int { return bytes.Compare(a.span.Start, b.span.Start) })
	list = slices.CompactFunc(list, func(a, b keyed) bool { return bytes.Equal(a.span.Start, b.span.Start) })
	if reverse {
		slices.Reverse(list)
	}
	for _, k := range list {
		if ts.Keep != nil {
			keep, err := ts.Keep(k.id)
			if err != nil {
				return err
			}
			if !keep {
				continue
			}
		}
		if err := fn(k.span); err != nil {
			return err
		}
	}
	return nil
}

// meeting returns the values of the column of the type typ after the values
// vs of the columns before it in the keys of lay that meet the conditions
// equal and are in the keys within, each once, in the order of the keys. A
// value is one of the values of each element of equal. It charges peak
// memory to scratch and passes each value through acct.
func meeting(lay keyLayout, vs []types.Value, typ types.Type, equal [][]types.Value, within keyspace.Span, acct, scratch *account.Statement) ([]types.Value, error) {
	// start returns the first key of the keys with the value v after vs,
	// or false when no key has v.
	start := func(v types.Value) ([]byte, bool, error) {
		if !holds(lay, typ, v) {
			return nil, false, nil
		}
		s, err := lay.span(append(vs[:len(vs):len(vs)], v))
		if err != nil {
			return nil, false, err
		}
		if err := acct.Pass(len(s.Start)); err != nil {
			return nil, false, err
		}
		return s.Start, bytes.Compare(s.Start, within.Start) >= 0 && bytes.Compare(s.End, within.End) <= 0, nil
	}
	// others holds the first keys of the values of each other condition.
	others := make([]map[string]bool, len(equal)-1)
	for j, list := range equal[1:] {
		others[j] = map[string]bool{}
		for _, v := range list {
			k, ok, err := start(v)
			if err != nil {
				return nil, err
			}
			if ok {
				if !others[j][string(k)] {
					if err := holdBytes(scratch, addCharge(uint64(account.HashEntryOverhead), uint64(len(k)))); err != nil {
						return nil, err
					}
					others[j][string(k)] = true
				}
			}
		}
		if len(others[j]) == 0 {
			return nil, nil
		}
	}
	type keyed struct {
		key   []byte
		value types.Value
	}
	var out []keyed
	seen := map[string]bool{}
	for _, v := range equal[0] {
		k, ok, err := start(v)
		if err != nil {
			return nil, err
		}
		if !ok || seen[string(k)] || slices.ContainsFunc(others, func(o map[string]bool) bool { return !o[string(k)] }) {
			continue
		}
		if err := holdBytes(scratch, addCharge(uint64(account.HashEntryOverhead)+40, uint64(len(k)))); err != nil {
			return nil, err
		}
		seen[string(k)] = true
		out = append(out, keyed{k, v})
	}
	slices.SortFunc(out, func(a, b keyed) int { return bytes.Compare(a.key, b.key) })
	values := make([]types.Value, len(out))
	for i, o := range out {
		values[i] = o.value
	}
	return values, nil
}

// one returns the value of c when c has one condition, of one value, and
// no bound.
func (c Column) one() (types.Value, bool) {
	if len(c.Equal) != 1 || len(c.Equal[0]) != 1 || len(c.Lower)+len(c.Upper) != 0 {
		return types.Value{}, false
	}
	return c.Equal[0][0], true
}

// holds reports whether a key of lay holds the value v of its column of
// the type typ: NULL when the keys hold NULL, and a value that keyHolds.
func holds(lay keyLayout, typ types.Type, v types.Value) bool {
	if v.IsNull() {
		return lay.nulls()
	}
	return keyHolds(typ, v)
}

// bounded returns the keys of lay whose first columns have the values vs,
// and whose next column, of the type typ, is after each bound of lower and
// before each bound of upper. With no bound, it is the keys of every value
// of the next column, NULL too; a bound holds no NULL. empty is true when
// no key can be in them: a bound is NULL, or the lower end is not before
// the upper end.
func bounded(lay keyLayout, vs []types.Value, typ types.Type, lower, upper []scanplan.Bound[types.Value]) (s keyspace.Span, empty bool, err error) {
	if len(lower)+len(upper) == 0 {
		s, err = lay.span(vs)
		return s, false, err
	}
	lo, ok := keyBounds(typ, lower, false)
	if !ok {
		return keyspace.Span{}, true, nil
	}
	hi, ok := keyBounds(typ, upper, true)
	if !ok {
		return keyspace.Span{}, true, nil
	}
	if s, err = lay.between(vs, lo, hi); err != nil {
		return keyspace.Span{}, true, err
	}
	return s, bytes.Compare(s.Start, s.End) >= 0, nil
}

// keyBounds returns the bounds bs on a column of the type t as bounds whose
// values a key holds, without the bounds that bound nothing. upper is true
// for upper bounds. ok is false when no value of the column is in the
// bounds: a bound is NULL, or every value is past it.
func keyBounds(t types.Type, bs []scanplan.Bound[types.Value], upper bool) (out []scanplan.Bound[types.Value], ok bool) {
	for _, b := range bs {
		if b.Value.IsNull() {
			return nil, false
		}
		b, holds, past := keyBound(t, b, upper)
		switch {
		case past:
			return nil, false
		case holds:
			out = append(out, b)
		}
	}
	return out, true
}

// keyHolds reports whether a key holds the value v of a column of the type
// t: v is not a DECIMAL that does not fit t.
func keyHolds(t types.Type, v types.Value) bool {
	t = t.ValueType()
	return t.Kind() != types.Decimal || v.AsDecimal().FitsIn(t.Precision(), t.Scale())
}

// keyBound returns the bound b on a column of the type t as a bound whose
// value a key holds, with the same values of the column in the range. upper
// is true for an upper bound. A DECIMAL with more digits after the point
// than the scale of t becomes the closest value of that scale inside the
// range, which the range then holds: no value of the column is between the
// two. ok is false when every value of the column is on the side of b that
// the range has, so that b bounds nothing, and past is true when no value
// is.
func keyBound(t types.Type, b scanplan.Bound[types.Value], upper bool) (out scanplan.Bound[types.Value], ok, past bool) {
	if keyHolds(t, b.Value) {
		return b, true, false
	}
	d := b.Value.AsDecimal()
	r := d.Round(t.Scale())
	fits := true
	// A scale of a column has a unit, so ulp is a Decimal.
	ulp, _ := decimal.FromUnscaled(0, 1, t.Scale())
	switch c := r.Compare(d); {
	case !upper && c < 0:
		r, fits = r.Add(ulp)
	case upper && c > 0:
		r, fits = r.Sub(ulp)
	}
	if v := types.DecimalValue(r); fits && keyHolds(t, v) {
		return scanplan.Bound[types.Value]{Value: v, Inclusive: true}, true, false
	}
	// The integer part of the bound is too large for any value of the
	// column.
	positive := d.Compare(decimal.Decimal{}) > 0
	if upper {
		return scanplan.Bound[types.Value]{}, false, !positive
	}
	return scanplan.Bound[types.Value]{}, false, positive
}

// errRecorded stops the read of a range of a scan: the read records the
// part of the range that it read.
var errRecorded = errors.New("the range is recorded")

// Scan reads the rows of t in the ranges of r through tx, and calls fn with
// each row and its size: the bytes of its key and of its value as the table
// stores them. When r reads by the primary key, the rows are in the order
// of the primary key, or, when the statement reads the rows of every tenant
// of t, of the tenant ID and then the primary key. When it reads the rows of
// every tenant, it reads every row of the tenants of r.Tenants, also the
// rows out of the ranges of its columns. When r
// reads by a unique constraint or an index, Scan reads the entries in the
// ranges, and each row of an entry by its primary key, in the order of the
// entries: a read of a multi-valued index passes each row once. The row has
// no value to write. fn returns false to stop the scan. Scan stops at the
// first error of fn, and returns it. It reads no range that holds no row.
//
// The reads of the scan are the keys that it read: each range of r that it
// read to its end, and the part of the range in which fn stopped it from the
// start of the range up to and including the key that fn stopped at, with
// the key of each row that it read through an entry. So it adds no range of
// r after that key to the reads of tx, and a later write of a key past it
// does not conflict with the scan.
//
// cols holds the positions of the columns that fn reads, or is nil for every
// column. When r reads by a unique constraint whose entries hold each of
// them, the scan reads no row: a row holds the values of cols that its entry
// holds and NULL in each other column, its size is the size of the key of the
// entry, and the reads of the scan are the keys of the entries alone
// (cover.go).
//
// The scan passes each range after the first through the account acct, as
// a turn of the loop over its ranges. Each read of the scan has the source
// src, the read of the statement that the scan is.
func Scan(tx source.ScanSource, acct *account.Statement, t codec.Table, r Range, cols []int, need codec.Need, src catalog.ReadSource, fn func(row codec.Row, size int) (bool, error)) error {
	return scanRows(tx, acct, t, r, cols, need, src, false, anyRowSink{fn: fn})
}

// ScanReverse reads the rows of t in the ranges of r through tx as Scan
// does, in the reverse order: the ranges in the reverse order of the keys,
// and the keys of each range from its end. The reads of the scan are those
// of Scan, with the part of the range in which fn stopped it from the key
// that fn stopped at up to the end of the range. A scan of every tenant of
// t calls Keep only for the tenants of r.Tenants.Keys.
func ScanReverse(tx source.ScanSource, acct *account.Statement, t codec.Table, r Range, cols []int, need codec.Need, src catalog.ReadSource, fn func(row codec.Row, size int) (bool, error)) error {
	return scanRows(tx, acct, t, r, cols, need, src, true, anyRowSink{fn: fn})
}

// scanRows reads the rows of t in the ranges of r through tx as Scan does,
// in the reverse order when reverse is true.
func scanRows(tx source.ScanSource, acct *account.Statement, t codec.Table, sel Selection, cols []int, need codec.Need, src catalog.ReadSource, reverse bool, out rowSink) error {
	if sel.selectionKey().Kind() != catalog.PrimaryKeyKind {
		return scanEntries(tx, acct, t, sel, cols, need, src, reverse, out)
	}
	reader := cells.New(tx, acct)
	return scanKeys(tx, acct, t, sel, src, reverse, func(key, value []byte) (bool, error) {
		size := int(rowvalue.CountedSize(key, value))
		acct.AddScanBytes(uint64(size))
		return decodeSendRow(out, reader, t, bytes.Clone(key), value, need, size, nil)
	})
}

// scanKeys reads the keys of the ranges of sel in t through tx, and calls fn
// with each key and its value, as Scan does with each row, in the reverse
// order when reverse is true. fn returns false to stop the scan. The scan
// adds the keys that it read to the reads of tx, with the source src, as
// Scan does.
func scanKeys(tx source.ScanSource, acct *account.Statement, t codec.Table, sel Selection, src catalog.ReadSource, reverse bool, fn func(key, value []byte) (bool, error)) error {
	ts := sel.selectionTenants()
	if !reverse && t.EveryTenant() && !ts.Listed && ts.Keep != nil {
		return scanKept(tx, acct, t, ts.Keep, src, fn)
	}
	n := 0
	err := sel.spansOrder(t, acct, reverse, func(s keyspace.Span) error {
		if n++; n > 1 {
			if err := acct.Pass(len(s.Start) + len(s.End)); err != nil {
				return err
			}
		}
		more, err := scanSpan(tx, src, s, reverse, fn)
		if err == nil && !more {
			return errRecorded
		}
		return err
	})
	if errors.Is(err, errRecorded) {
		return nil
	}
	return err
}

// scanSpan reads the keys of the range s through tx, in the order of the
// keys, or in its reverse when reverse is true, and calls fn with each key
// and its value. fn returns false to stop the read, and more is then false.
// It adds the keys that it read to the reads of tx, with the source src: s
// whole when it read s to its end, and otherwise the keys from the start of s
// up to and including the key at which fn stopped or failed, or from that key
// up to the end of s in reverse.
func scanSpan(tx source.ScanSource, src catalog.ReadSource, s keyspace.Span, reverse bool, fn func(key, value []byte) (bool, error)) (more bool, err error) {
	cs := NewClippedScan(tx, src, s, reverse)
	more = true
	stopped, err := cs.Walk(func(key, value []byte) error {
		var ferr error
		if more, ferr = fn(key, value); ferr != nil || !more {
			cs.Touch(key)
			if ferr == nil {
				return errPageStop
			}
		}
		return ferr
	})
	if !stopped && err == nil {
		return true, cs.Record(false)
	}
	if rerr := cs.Record(true); err == nil {
		err = rerr
	}
	return more && err == nil, err
}

// scanKept reads the keys of the rows of every tenant of t that keep keeps
// through tx, and calls fn with each key and its value, as scanKeys does,
// in the order of the keys. It delegates tenant enumeration, boundary-key
// cloning, intra-transaction tenant merging, and TableRow gap OCC recording
// to TenantEnumerator.
func scanKept(tx source.ScanSource, acct *account.Statement, t codec.Table, keep func(tenant.Key) (bool, error), src catalog.ReadSource, fn func(key, value []byte) (bool, error)) error {
	enum, err := colscan.NewTenantEnumerator(tx, acct, t, src)
	if err != nil {
		return err
	}
	return enum.Each(keep, func(_ keyspace.Tenant, rows keyspace.Span) (bool, error) {
		return scanSpan(tx, src, rows, false, fn)
	})
}
