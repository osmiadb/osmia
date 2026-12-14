package access

import (
	"bytes"
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A scan of a table that is not SHARED can read the sealed rows of a tenant
// from the .cpart files of the projection of the table, and the other rows
// from the KV Store. For each tenant, the watermark gives sealed_row_id and
// purged_up_to_row_id, and the marks give the sealed rows whose copy is
// stale. The scan reads:
//
//   - from the files, each row whose Row ID is above purged_up_to_row_id and
//     at sealed_row_id or below, is not marked, and whose key the
//     transaction did not write;
//   - from the KV Store through the row_id_map, each marked row, and each
//     row above sealed_row_id: the rows of the hot tail, and the rows that
//     the transaction inserted;
//   - from the writes of the transaction, each row that it wrote whose Row
//     ID the files hold and that no mark names.
//
// So the scan reads each row of the state of the transaction once. A tenant
// with no watermark, a tenant whose rows a delete of a range of the
// transaction covers, and a table with no projection, read the KV Store
// alone. The rows of the files come in the order of their Row IDs, not of
// their keys, so a scan by the primary key reads the files only when the
// caller does not need the order of the keys.
//
// The reads of the transaction stay those of a scan of the KV Store: a scan
// of the ranges of a primary key records the ranges, and a scan of the
// candidates of a bitmap records the key of the row_id_map and the key of the
// row of each candidate that it visits, from the Row ID and the primary key
// of the file. The keys of the watermarks and of the marks are local to the
// replica, and their reads are no reads of the transaction.
//
// A row of a file holds the values of the columns of the projection. The
// values of a column that the projection does not hold, such as BYTES and
// JSON, and a STRING value longer than the limit of the projection, come
// from the row in the KV Store, unless the caller reads the column only
// after it filtered the rows: the row then holds lateValue there, and the
// caller reads the row again for the rows that it keeps (Materialize).

// Columnar is the columnar projection of the state that a transaction reads,
// with the writes of the transaction over that state.
type Columnar interface {
	// ColumnarView returns the projection of the state that holds the rows of
	// the tenant kt of the table tableID, or nil when the state has none.
	ColumnarView(tableID uint64, kt keyspace.Tenant) (txn.ColumnarView, error)
	// Written calls fn with each key from lower up to upper that the
	// transaction wrote, as txn.Tx.Written does.
	Written(lower, upper []byte, fn func(key []byte, deleted bool) error) (ranged bool, err error)
	// Projected reports whether the projection of the state holds a file of
	// the table tableID.
	Projected(tableID uint64) (bool, error)
}

// ColumnarScan says what ScanColumnar reads.
type ColumnarScan struct {
	Columnar Columnar
	// Columns holds the positions of the columns that the caller reads, or
	// is nil for every column. A row holds NULL in each other column.
	Columns []int
	// Late holds the positions of the columns of Columns that the caller
	// reads only for the rows that it keeps, which it reads again from the
	// KV Store. A row of a file holds lateValue in such a column when the
	// file does not hold its value.
	Late []int
	// Zones skip the Row Groups of the files in which no row is in one of
	// the bounds.
	Zones []ZoneBound
	// Batch, when it is not nil, takes each batch of rows of a file, whose
	// Sel holds the rows of the state of the transaction, in place of fn: it
	// passes the rows that it keeps with ColBatch.Row. It returns false to
	// stop the scan.
	Batch func(b *ColBatch) (bool, error)
}

// ZoneBound is a bound of the values of the column at the position Pos of a
// table, encoded as colpart encodes the bounds of a ZoneMap: Lo and Hi, or
// nil for no bound. A Row Group whose ZoneMap shows that no value is in the
// bound holds no row that the bound keeps. NoNulls is true when the bound
// keeps a row whose value is NULL too: it skips only a Row Group with no
// NULL.
type ZoneBound struct {
	Pos            int
	Lo, Hi         []byte
	LoIncl, HiIncl bool
	NoNulls        bool
}

// ZoneValue returns the encoding of the value v of a column of the type t in
// the bounds of a ZoneMap, and false when the projection holds no value of
// t, or when v is NULL or is no value of t.
func ZoneValue(t types.Type, v types.Value) ([]byte, bool) {
	k, ok := projectedKind(t)
	if !ok || v.IsNull() || v.Kind() != t.ValueType().Kind() {
		return nil, false
	}
	//exhaustive:ignore
	switch k {
	case colpart.KindBool:
		return colpart.BoolBound(v.AsBool()), true
	case colpart.KindInt64:
		n, ok := int64Of(v)
		return colpart.Int64Bound(n), ok
	case colpart.KindUint64:
		return colpart.Uint64Bound(v.AsUint64()), true
	case colpart.KindFloat64:
		return colpart.Float64Bound(v.AsFloat64()), true
	case colpart.KindBytes16:
		return colpart.Bytes16Bound([16]byte(v.AsUUID())), true
	case colpart.KindString:
		return []byte(v.AsString()), true
	case colpart.KindDecimal:
		vt := t.ValueType()
		if !v.AsDecimal().FitsIn(vt.Precision(), vt.Scale()) {
			return nil, false
		}
		hi, lo, ok := v.AsDecimal().Unscaled(vt.Scale())
		return colpart.DecimalBound(colpart.Decimal128{Hi: hi, Lo: lo}), ok
	}
	return nil, false
}

// int64Of returns the integer that a .cpart file holds for v, a value of a
// kind that the files hold as KindInt64.
func int64Of(v types.Value) (int64, bool) {
	//exhaustive:ignore
	switch v.Kind() {
	case types.Int64:
		return v.AsInt64(), true
	case types.Timestamp:
		return v.AsTimestamp().Micros(), true
	case types.Date:
		return int64(v.AsDate().Days()), true
	case types.Interval:
		return v.AsInterval().Micros(), true
	}
	return 0, false
}

// projectedKind returns the layout of the values of a column of the type t
// in the files, and false when the projection does not hold the column.
func projectedKind(t types.Type) (colpart.Kind, bool) {
	//exhaustive:ignore
	switch t.ValueType().Kind() {
	case types.Bool:
		return colpart.KindBool, true
	case types.Int64, types.Timestamp, types.Date, types.Interval:
		return colpart.KindInt64, true
	case types.Uint64:
		return colpart.KindUint64, true
	case types.Float64:
		return colpart.KindFloat64, true
	case types.Decimal:
		return colpart.KindDecimal, true
	case types.UUID:
		return colpart.KindBytes16, true
	case types.String:
		return colpart.KindString, true
	}
	return colpart.KindInvalid, false
}

// Projected reports whether the files of the projection can hold the values
// of a column of the type t.
func Projected(t types.Type) bool {
	_, ok := projectedKind(t)
	return ok
}

// colUse is what a columnar scan does with a column of the table.
type colUse uint8

const (
	// colSkip is a column that the caller does not read: NULL.
	colSkip colUse = iota
	// colKey is a column whose value the key of the row holds.
	colKey
	// colVec is a column whose values the files hold.
	colVec
	// colLate is a column that the caller reads again for the rows that it
	// keeps.
	colLate
	// colKV is a column whose value only the KV Store holds.
	colKV
)

// colScan is one columnar scan of a table.
type colScan struct {
	tx   ReverseTxn
	col  Columnar
	acct *account.Statement
	t    Table
	d    *rowDecoder
	src  catalog.ReadSource
	opts *ColumnarScan
	// uses holds the use of each column, kinds the layout of the values of
	// each column whose values the scan reads from the files, and late
	// whether the caller reads it late.
	uses  []colUse
	kinds []colpart.Kind
	late  []bool
	// ids holds the IDs of the columns whose values the scan reads from the
	// files.
	ids   []uint64
	batch colpart.ColBatch
	cb    ColBatch
}

// newColScan returns the columnar scan of t through tx and col.
func newColScan(tx ReverseTxn, acct *account.Statement, t Table, src catalog.ReadSource, opts *ColumnarScan) *colScan {
	def := t.Def
	c := &colScan{tx: tx, col: opts.Columnar, acct: acct, t: t, d: t.rowDecoder(), src: src, opts: opts}
	c.uses = make([]colUse, len(def.Columns))
	c.kinds = make([]colpart.Kind, len(def.Columns))
	c.late = make([]bool, len(def.Columns))
	for _, pos := range opts.Late {
		c.late[pos] = true
	}
	need := func(pos int) {
		col := def.Columns[pos]
		switch k, ok := projectedKind(col.Type); {
		case c.d.inKey[pos]:
			// The key gives the value of the row, and the files the values
			// of a batch.
			c.uses[pos] = colKey
			if ok {
				c.kinds[pos] = k
				c.ids = append(c.ids, uint64(col.ID))
			}
		case ok:
			c.uses[pos], c.kinds[pos] = colVec, k
			c.ids = append(c.ids, uint64(col.ID))
		case c.late[pos]:
			c.uses[pos] = colLate
		default:
			c.uses[pos] = colKV
		}
	}
	if opts.Columns == nil {
		for pos := range def.Columns {
			need(pos)
		}
	} else {
		for _, pos := range opts.Columns {
			need(pos)
		}
	}
	slices.Sort(c.ids)
	c.ids = slices.Compact(c.ids)
	c.cb = ColBatch{scan: c, vecs: make([]*colpart.Vec, len(def.Columns))}
	return c
}

// reads reports whether a row of a file serves the scan without its row in
// the KV Store, other than for its late columns: each column that it reads
// is in the files or in the key.
func (c *colScan) reads() bool { return !slices.Contains(c.uses, colKV) }

// ScanColumnar reads the rows of the ranges of r in t through tx, as Scan
// does, from the columnar projection of opts.Columnar and the KV Store, and
// calls fn with each row and its size. r reads by the primary key, and has
// no condition on its columns: each range is every row of a tenant, or of
// every tenant. The rows of a range are in no order. The reads of the scan
// are the ranges of r, as for Scan.
func ScanColumnar(tx ReverseTxn, acct *account.Statement, t Table, r Range, src catalog.ReadSource, opts *ColumnarScan, fn func(row Row, size int) (bool, error)) error {
	if r.Key.Kind != catalog.PrimaryKeyKind || len(r.Columns) > 0 {
		return fmt.Errorf("a columnar scan of the table %d reads every row of a tenant, and its ranges have conditions on %d columns of the key %+v", t.Def.ID, len(r.Columns), r.Key)
	}
	c := newColScan(tx, acct, t, src, opts)
	more := true
	span := func(s keyspace.Span) error {
		if err := tx.RecordReadRange(src, s.Start, s.End); err != nil || !more {
			return err
		}
		tenants, err := c.tenantsOf(s)
		if err != nil {
			return err
		}
		for _, kt := range tenants {
			if more, err = c.tenant(kt, fn); err != nil || !more {
				return err
			}
		}
		return nil
	}
	if t.EveryTenant() && !r.Tenants.Listed && r.Tenants.Keep != nil {
		return keptTenants(tx, acct, t, r.Tenants.Keep, src, func(s keyspace.Span) (bool, error) {
			err := span(s)
			return more, err
		})
	}
	n := 0
	return r.ranges(t, acct, func(s keyspace.Span) error {
		if n++; n > 1 {
			if err := acct.Pass(len(s.Start) + len(s.End)); err != nil {
				return err
			}
		}
		return span(s)
	})
}

// tenantsOf returns the tenant parts of the keys of the rows of t in the
// range s, which is every row of one tenant, or of every tenant, in the
// order of the keys. A table with a tenant column has a counter of row IDs
// for each tenant that wrote a row in it, and the transaction can have
// inserted the first rows of a tenant.
func (c *colScan) tenantsOf(s keyspace.Span) ([]keyspace.Tenant, error) {
	def := c.t.Def
	id, typeID := uint64(def.ID), def.TenantTypeID()
	all, err := keyspace.TableRowSpan(id, keyspace.AllTenants())
	if err != nil {
		return nil, err
	}
	if !def.HasTenant() || !bytes.Equal(s.Start, all.Start) {
		_, kt, _, err := keyspace.DecodeTableRowPrefix(s.Start, typeID)
		return []keyspace.Tenant{kt}, err
	}
	type keyed struct {
		prefix []byte
		kt     keyspace.Tenant
	}
	var list []keyed
	add := func(kt keyspace.Tenant) error {
		prefix, err := keyspace.TableRowPrefix(id, kt)
		if err != nil {
			return err
		}
		list = append(list, keyed{prefix, kt})
		return nil
	}
	counters, err := keyspace.RowIdCounterSpan(id, keyspace.AllTenants())
	if err != nil {
		return nil, err
	}
	err = c.tx.LookupRange(counters.Start, counters.End, func(key, _ []byte) error {
		_, kt, err := keyspace.DecodeRowIdCounterKey(key, typeID)
		if err != nil {
			return err
		}
		return add(kt)
	})
	if err != nil {
		return nil, err
	}
	if _, err := c.col.Written(all.Start, all.End, func(key []byte, deleted bool) error {
		if deleted {
			return nil
		}
		_, kt, _, err := keyspace.DecodeTableRowPrefix(key, typeID)
		if err != nil {
			return err
		}
		return add(kt)
	}); err != nil {
		return nil, err
	}
	slices.SortFunc(list, func(a, b keyed) int { return bytes.Compare(a.prefix, b.prefix) })
	list = slices.CompactFunc(list, func(a, b keyed) bool { return bytes.Equal(a.prefix, b.prefix) })
	out := make([]keyspace.Tenant, len(list))
	for i, k := range list {
		out[i] = k.kt
	}
	return out, nil
}

// colTenant is what a columnar scan reads of one tenant of its table: the
// projection, the watermark, the marks, and the keys of the rows that the
// transaction wrote.
type colTenant struct {
	view       txn.ColumnarView
	kt         keyspace.Tenant
	prefix     []byte
	enc        []byte
	sealed     uint64
	purgedUpTo uint64
	marks      *bitmap.RoaringBitmap
	// dirty holds the primary keys of the rows that the transaction wrote,
	// after the tenant part of their keys, and puts those that it put.
	dirty map[string]bool
	puts  [][]byte
}

// errNoProjection is the result of openTenant for a tenant that the scan
// reads from the KV Store alone.
var errNoProjection = errors.New("the tenant has no projection that the scan reads")

// openTenant returns what the scan reads of the tenant kt from the
// projection, or errNoProjection when it reads the KV Store alone.
func (c *colScan) openTenant(kt keyspace.Tenant) (*colTenant, error) {
	id := uint64(c.t.Def.ID)
	view, err := c.col.ColumnarView(id, kt)
	if err != nil || view == nil {
		return nil, errors.Join(err, errNoProjection)
	}
	wm, err := view.ColumnarWatermark(id, kt)
	if err != nil {
		return nil, err
	}
	if wm.GetSealedRowId() == 0 || wm.GetSealedRowId() <= wm.GetPurgedUpToRowId() {
		return nil, errNoProjection
	}
	prefix, err := keyspace.TableRowPrefix(id, kt)
	if err != nil {
		return nil, err
	}
	ct := &colTenant{view: view, kt: kt, prefix: prefix, enc: prefix[len(keyspace.TableRowGroupSpan(id).Start):], sealed: wm.GetSealedRowId(), purgedUpTo: wm.GetPurgedUpToRowId()}
	span, err := keyspace.TableRowSpan(id, kt.Scope())
	if err != nil {
		return nil, err
	}
	ranged, err := c.col.Written(span.Start, span.End, func(key []byte, deleted bool) error {
		if ct.dirty == nil {
			ct.dirty = map[string]bool{}
		}
		pk := key[len(prefix):]
		ct.dirty[string(pk)] = true
		if !deleted {
			ct.puts = append(ct.puts, pk)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if ranged {
		return nil, errNoProjection
	}
	if ct.marks, err = view.ColumnarMarks(id, kt); err != nil {
		return nil, err
	}
	return ct, nil
}

// clean reports whether the file that holds the Row ID r has the row of the
// state: r is sealed, after the purge, and not marked.
func (ct *colTenant) clean(r uint64) bool {
	return r > ct.purgedUpTo && r <= ct.sealed && !ct.marks.Contains(r)
}

// tenant reads the rows of the tenant kt and calls fn with each, as
// ScanColumnar does. more is false when fn stopped the scan.
func (c *colScan) tenant(kt keyspace.Tenant, fn func(row Row, size int) (bool, error)) (more bool, err error) {
	ct, err := c.openTenant(kt)
	if errors.Is(err, errNoProjection) {
		return c.kvTenant(kt, fn)
	}
	if err != nil {
		return false, err
	}
	more = true
	err = c.parts(ct, func(b *colpart.ColBatch) (bool, error) {
		b.Sel = b.Sel[:0]
		for i := range b.Len {
			if ct.clean(b.RowIDs[i]) && !ct.dirty[string(b.PKs.At(i))] {
				b.Sel = append(b.Sel, uint16(i))
			}
		}
		if len(b.Sel) == 0 {
			return true, nil
		}
		more, err = c.deliver(ct, b, fn)
		return more, err
	})
	if err != nil || !more {
		return more, err
	}
	// The marked rows, in the state of the transaction.
	var loopErr error
	ct.marks.ForEach(func(r uint64) bool {
		if r <= ct.purgedUpTo {
			return true
		}
		if r > ct.sealed {
			return false
		}
		more, loopErr = c.mapped(ct, r, fn)
		return loopErr == nil && more
	})
	if loopErr != nil || !more {
		return more, loopErr
	}
	// The rows of the hot tail, and the rows that the transaction inserted.
	lower, err := keyspace.RowIdMapKey(uint64(c.t.Def.ID), kt, ct.sealed+1)
	if err != nil {
		return false, err
	}
	maps, err := keyspace.RowIdMapSpan(uint64(c.t.Def.ID), kt.Scope())
	if err != nil {
		return false, err
	}
	err = c.tx.LookupRange(lower, maps.End, func(_, pk []byte) error {
		key := append(slices.Clip(ct.prefix), pk...)
		value, found, err := c.tx.Lookup(key)
		if err != nil {
			return err
		}
		if !found {
			return fmt.Errorf("a columnar scan of the table %d: the row_id_map names the key %x, which has no row", c.t.Def.ID, key)
		}
		if more, err = c.kvRow(key, value, fn); err == nil && !more {
			return errRecorded
		}
		return err
	})
	if errors.Is(err, errRecorded) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	// The rows that the transaction wrote, whose Row IDs the files hold.
	for _, pk := range ct.puts {
		key := append(slices.Clip(ct.prefix), pk...)
		value, found, err := c.tx.Lookup(key)
		if err != nil {
			return false, err
		}
		if !found {
			continue
		}
		r, _, err := decodeRowIDPrefix(c.t.Def.ID, value)
		if err != nil {
			return false, err
		}
		if !ct.clean(r) {
			continue
		}
		if more, err = c.kvRow(key, value, fn); err != nil || !more {
			return more, err
		}
	}
	return true, nil
}

// kvTenant reads the rows of the tenant kt from the KV Store, through the
// writes of the transaction, without a record of a read.
func (c *colScan) kvTenant(kt keyspace.Tenant, fn func(row Row, size int) (bool, error)) (bool, error) {
	span, err := keyspace.TableRowSpan(uint64(c.t.Def.ID), kt.Scope())
	if err != nil {
		return false, err
	}
	more := true
	err = c.tx.LookupRange(span.Start, span.End, func(key, value []byte) error {
		var err error
		if more, err = c.kvRow(key, value, fn); err == nil && !more {
			return errRecorded
		}
		return err
	})
	if errors.Is(err, errRecorded) {
		return false, nil
	}
	return more, err
}

// kvRow decodes the row of the KV Store with the key and the value, and
// calls fn with it.
func (c *colScan) kvRow(key, value []byte, fn func(row Row, size int) (bool, error)) (bool, error) {
	values, rowID, err := c.t.DecodeRowWithID(key, value)
	if err != nil {
		return false, err
	}
	return fn(Row{Values: values, key: bytes.Clone(key), rowID: rowID}, len(key)+len(value))
}

// mapped reads the row whose Row ID is r through the row_id_map, in the
// state of the transaction, without a record of a read, and calls fn with
// it. The row is gone when the row_id_map has no key of r.
func (c *colScan) mapped(ct *colTenant, r uint64, fn func(row Row, size int) (bool, error)) (bool, error) {
	mapKey, err := keyspace.RowIdMapKey(uint64(c.t.Def.ID), ct.kt, r)
	if err != nil {
		return false, err
	}
	pk, found, err := c.tx.Lookup(mapKey)
	if err != nil || !found {
		return err == nil, err
	}
	key := append(slices.Clip(ct.prefix), pk...)
	value, found, err := c.tx.Lookup(key)
	if err != nil {
		return false, err
	}
	if !found {
		return false, fmt.Errorf("a columnar scan of the table %d: the row ID %d points to the key %x, which has no row", c.t.Def.ID, r, key)
	}
	return c.kvRow(key, value, fn)
}

// parts calls fn with each batch of the rows of the tenant of ct in the
// files, in the order of their Row IDs, after the Row Groups that the zones
// of the scan skip. A batch holds the rows of the tenant alone. fn returns
// false to stop.
func (c *colScan) parts(ct *colTenant, fn func(b *colpart.ColBatch) (bool, error)) error {
	proj := ct.view.TableProjection(uint64(c.t.Def.ID))
	if proj == nil {
		return fmt.Errorf("a columnar scan of the table %d: the projection of the state holds no files of the table", c.t.Def.ID)
	}
	for _, p := range proj.Parts() {
		for rg := range p.RowGroups() {
			i := slices.IndexFunc(p.Tenants(rg), func(s colpart.TenantSpan) bool { return bytes.Equal(s.EncTenant, ct.enc) })
			if i < 0 {
				continue
			}
			sp := p.Tenants(rg)[i]
			if max(sp.MinRowID, ct.purgedUpTo+1) > min(sp.MaxRowID, ct.sealed) || c.pruned(p, rg) {
				continue
			}
			if err := c.acct.Pass(0); err != nil {
				return err
			}
			reader, err := p.RowGroup(rg)
			if err != nil {
				return err
			}
			end := int(sp.StartRow + sp.RowCount)
			for start := int(sp.StartRow); start < end; start += colpart.MaxBatchRows {
				n := min(colpart.MaxBatchRows, end-start)
				if err := reader.Read(&c.batch, start, n, c.ids); err != nil {
					return err
				}
				more, err := fn(&c.batch)
				if err != nil || !more {
					return err
				}
			}
		}
	}
	return nil
}

// pruned reports whether a zone of the scan skips the Row Group rg of p.
func (c *colScan) pruned(p colpart.PartView, rg int) bool {
	for _, z := range c.opts.Zones {
		zm, ok := p.ZoneMap(rg, uint64(c.t.Def.Columns[z.Pos].ID))
		switch {
		case !ok, z.NoNulls && zm.NullCount > 0:
			continue
		case !zm.HasMinMax:
			return true
		case z.Lo != nil && (bytes.Compare(zm.Max, z.Lo) < 0 || !z.LoIncl && bytes.Equal(zm.Max, z.Lo)):
			return true
		case z.Hi != nil && (bytes.Compare(zm.Min, z.Hi) > 0 || !z.HiIncl && bytes.Compare(zm.Min, z.Hi) >= 0):
			return true
		}
	}
	return false
}

// deliver passes the rows of Sel of the batch b of the tenant of ct: to the
// Batch of the scan, or one by one to fn.
func (c *colScan) deliver(ct *colTenant, b *colpart.ColBatch, fn func(row Row, size int) (bool, error)) (bool, error) {
	c.cb.bind(ct, b)
	if c.opts.Batch != nil {
		return c.opts.Batch(&c.cb)
	}
	for _, i := range b.Sel {
		row, size, err := c.cb.Row(int(i))
		if err != nil {
			return false, err
		}
		if more, err := fn(row, size); err != nil || !more {
			return false, err
		}
	}
	return true, nil
}

// ColBatch is a batch of rows of a .cpart file that a columnar scan reads,
// with the values of the columns of the table that it reads. Sel holds the
// rows of the batch that the scan keeps; the Batch of a scan can narrow it.
type ColBatch struct {
	*colpart.ColBatch
	scan *colScan
	ct   *colTenant
	// vecs holds the Vec of each column whose values the batch holds, by
	// the position of the column.
	vecs []*colpart.Vec
}

// bind makes cb the batch b of the tenant of ct.
func (cb *ColBatch) bind(ct *colTenant, b *colpart.ColBatch) {
	cb.ColBatch, cb.ct = b, ct
	c := cb.scan
	for pos := range cb.vecs {
		cb.vecs[pos] = nil
		if c.kinds[pos] == colpart.KindInvalid {
			continue
		}
		id := uint64(c.t.Def.Columns[pos].ID)
		for _, v := range b.Cols {
			if v.ID == id {
				if cb.fits(pos, v) {
					cb.vecs[pos] = v
				}
				break
			}
		}
	}
}

// fits reports whether the Vec v holds the values of the column at pos in
// the layout of its type.
func (cb *ColBatch) fits(pos int, v *colpart.Vec) bool {
	t := cb.scan.t.Def.Columns[pos].Type.ValueType()
	k, ok := projectedKind(t)
	return ok && v.Kind == k && (k != colpart.KindDecimal || int(v.Scale) == t.Scale())
}

// Vec returns the values of the column at the position pos for the rows of
// the batch, or false when the batch does not hold them. A row of the Vec
// whose Oversized bit is set has no value in the Vec.
func (cb *ColBatch) Vec(pos int) (*colpart.Vec, bool) {
	v := cb.vecs[pos]
	return v, v != nil
}

// Row returns the row i of the batch, and its size in the KV Store: the
// bytes of its key and of its value. It reads the row from the KV Store
// when a column that the scan reads, and not late, has no value in the
// file.
func (cb *ColBatch) Row(i int) (Row, int, error) {
	c, ct := cb.scan, cb.ct
	key := append(slices.Clip(ct.prefix), cb.PKs.At(i)...)
	size := int(cb.KVBytes[i])
	values, err := c.d.decodeKey(c.t.Def, key)
	if err != nil {
		return Row{}, 0, err
	}
	for pos, use := range c.uses {
		var ok bool
		switch use {
		case colSkip, colKey:
			continue
		case colLate:
			values[pos] = lateValue
			continue
		case colVec:
			values[pos], ok, err = cb.value(pos, i)
		case colKV:
		}
		if err != nil {
			return Row{}, 0, err
		}
		if !ok {
			return cb.kv(key, i)
		}
	}
	return Row{Values: values, key: key, rowID: cb.RowIDs[i]}, size, nil
}

// kv returns the row i of the batch, whose key is key, from the KV Store.
func (cb *ColBatch) kv(key []byte, i int) (Row, int, error) {
	c := cb.scan
	value, found, err := c.tx.Lookup(key)
	if err != nil {
		return Row{}, 0, err
	}
	if !found {
		return Row{}, 0, fmt.Errorf("a columnar scan of the table %d: the file holds the row %d of the key %x, which has no row", c.t.Def.ID, cb.RowIDs[i], key)
	}
	values, rowID, err := c.t.DecodeRowWithID(key, value)
	if err != nil {
		return Row{}, 0, err
	}
	if rowID != cb.RowIDs[i] {
		return Row{}, 0, fmt.Errorf("a columnar scan of the table %d: the file holds the row %d of the key %x, which has the row ID %d", c.t.Def.ID, cb.RowIDs[i], key, rowID)
	}
	return Row{Values: values, key: key, rowID: rowID}, len(key) + len(value), nil
}

// value returns the value of the column at pos for the row i of the batch,
// and false when the file does not hold it. A late column holds lateValue
// in place of a value that the file does not hold.
func (cb *ColBatch) value(pos, i int) (types.Value, bool, error) {
	c := cb.scan
	col := c.t.Def.Columns[pos]
	v := cb.vecs[pos]
	if v == nil {
		id := uint64(col.ID)
		if slices.ContainsFunc(cb.Cols, func(v *colpart.Vec) bool { return v.ID == id && v.Kind == colpart.KindInvalid }) && col.HasOriginDefault && c.d.origins != nil {
			return c.d.origins[pos], true, nil
		}
		return lateValue, c.late[pos], nil
	}
	if v.Nulls.Test(i) {
		return types.Null(), true, nil
	}
	if v.Kind == colpart.KindString && v.Oversized.Test(i) {
		return lateValue, c.late[pos], nil
	}
	out, err := VecValue(col.Type, v, i)
	return out, err == nil, err
}

// VecValue returns the value of the column of the type t that the row i of
// the Vec v holds, which is not NULL and not Oversized. v has the layout of
// t.
func VecValue(t types.Type, v *colpart.Vec, i int) (types.Value, error) {
	t = t.ValueType()
	//exhaustive:ignore
	switch v.Kind {
	case colpart.KindBool:
		return types.BoolValue(v.Bools[i]), nil
	case colpart.KindInt64:
		if t.Kind() == types.Int64 {
			return types.Int64Value(v.Int64s[i]), nil
		}
		return timeValue(t, v.Int64s[i])
	case colpart.KindUint64:
		return types.Uint64Value(v.Uint64s[i]), nil
	case colpart.KindFloat64:
		return float64Value(v.Float64s[i])
	case colpart.KindDecimal:
		return decimalValue(t, v.Decimals[i].Hi, v.Decimals[i].Lo)
	case colpart.KindBytes16:
		return types.UUIDValue(v.Bytes16[i]), nil
	case colpart.KindString:
		return types.StringValue(string(v.Strings.At(i))), nil
	}
	return types.Value{}, fmt.Errorf("a Vec of the kind %d holds no value of the type %s", v.Kind, t)
}

// lateValue is the value of a late column in a row of a file that does not
// hold it. It is a JSON value of no text, which no column holds: a JSON
// value has a text, and a column of another type holds no JSON value.
// Nothing reads a late column before Materialize, and its working memory
// is the memory of NULL.
var lateValue = types.JSONValue("")

// IsLate reports whether v is the value of a late column of a row whose
// file does not hold it.
func IsLate(v types.Value) bool { return v.Kind() == types.JSON && v.AsJSON() == "" }

// Materialize reads the values of the columns at the positions late of the
// row row of t from the KV Store, through tx, without a record of a read:
// the scan of the row recorded it. It reads nothing when the row holds the
// value of each of them: a row of the KV Store, or of the keys of an index.
func Materialize(tx Txn, t Table, row []types.Value, late []int) error {
	def := t.Def
	if !slices.ContainsFunc(late, func(pos int) bool { return IsLate(row[pos]) }) {
		return nil
	}
	id, err := rowTenant(def, t.Name, row)
	if err != nil {
		return err
	}
	kt, err := keyTenant(def, id)
	if err != nil {
		return err
	}
	pk := make([]types.Value, len(def.PrimaryKey.Columns))
	for i, cid := range def.PrimaryKey.Columns {
		pos, _ := def.ColumnIndex(cid)
		pk[i] = row[pos]
	}
	key, err := rowKey(def, kt, pk)
	if err != nil {
		return err
	}
	value, found, err := tx.Lookup(key)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("read the late columns of a row of the table %d: the key %x has no row", def.ID, key)
	}
	values, _, err := t.DecodeRowWithID(key, value)
	if err != nil {
		return err
	}
	for _, pos := range late {
		row[pos] = values[pos]
	}
	return nil
}

// wideKVRows is the least number of candidates of a bitmap from the KV
// Store that a scan reads in the order of the keys of the rows, when they
// are a quarter of the unsealed rows of the tenant or more.
const wideKVRows = 64

// scanBitmapColumnar reads the rows of the candidates bm of a bitmap scan of
// the tenant kt of t, as ScanBitmap does without an order: it calls probe
// with each candidate, and fetch or fn with each that probe keeps. It reads
// the candidates whose rows the files hold from the files, and records the
// keys of their row_id_map and of their rows, as fetch reads them. It reads
// the others with fetch, in the order of their Row IDs, or, when opts is
// Unordered and they are many, in one pass over the rows of the tenant in
// the KV Store, in the order of the keys.
func scanBitmapColumnar(tx ReverseTxn, acct *account.Statement, t Table, kt keyspace.Tenant, opts BitmapScanOptions, bm *bitmap.RoaringBitmap, probe func(rowID uint64) (bool, error), fetch func(rowID uint64) (bool, error), fn func(row Row, size int) (bool, error)) error {
	c := newColScan(tx, acct, t, opts.RowSource, opts.Columnar)
	ct, err := c.openTenant(kt)
	switch {
	case errors.Is(err, errNoProjection) || err == nil && !c.reads():
		ct = nil
	case err != nil:
		return err
	}
	// files reports whether the files hold the row of the candidate r.
	files := func(r uint64) bool { return ct != nil && ct.clean(r) }
	wide := false
	if opts.Unordered {
		if wide, err = c.wide(ct, kt, bm); err != nil {
			return err
		}
	}
	cur := &colCursor{c: c, ct: ct}
	var loopErr error
	more := true
	bm.ForEach(func(r uint64) bool {
		if !files(r) && wide {
			return true
		}
		ok, err := probe(r)
		if err != nil || !ok {
			loopErr = err
			return err == nil
		}
		if !files(r) {
			more, loopErr = fetch(r)
			return loopErr == nil && more
		}
		more, loopErr = cur.emit(r, fetch, fn)
		return loopErr == nil && more
	})
	if loopErr != nil || !more || !wide {
		return loopErr
	}
	// The other candidates, in one pass over the rows of the tenant.
	span, err := keyspace.TableRowSpan(uint64(t.Def.ID), kt.Scope())
	if err != nil {
		return err
	}
	err = tx.LookupRange(span.Start, span.End, func(key, value []byte) error {
		r, _, err := decodeRowIDPrefix(t.Def.ID, value)
		if err != nil {
			return err
		}
		if !bm.Contains(r) || files(r) && !ct.dirty[string(key[len(ct.prefix):])] {
			return nil
		}
		ok, err := probe(r)
		if err != nil || !ok {
			return err
		}
		if err := c.recordRow(kt, r, key); err != nil {
			return err
		}
		size := len(key) + len(value)
		if err := acct.Pass(size); err != nil {
			return err
		}
		if more, err = c.kvRow(key, value, fn); err == nil && !more {
			return errRecorded
		}
		return err
	})
	if errors.Is(err, errRecorded) {
		return nil
	}
	return err
}

// wide reports whether the candidates of bm that the files of ct do not
// hold are wideKVRows or more, and a quarter or more of the rows of the
// tenant kt that are not sealed: the rows of the hot tail and the marked
// rows. ct is nil for a tenant whose files the scan does not read.
func (c *colScan) wide(ct *colTenant, kt keyspace.Tenant, bm *bitmap.RoaringBitmap) (bool, error) {
	counter, err := keyspace.RowIdCounterKey(uint64(c.t.Def.ID), kt)
	if err != nil {
		return false, err
	}
	value, found, err := c.tx.Lookup(counter)
	if err != nil || !found {
		return false, err
	}
	highest, err := DecodeRowIDCounter(value)
	if err != nil {
		return false, err
	}
	kv := bm.Cardinality()
	unsealed := highest
	if ct != nil {
		marked, inFiles := uint64(0), bm.CountRange(ct.purgedUpTo+1, ct.sealed+1)
		ct.marks.ForEach(func(r uint64) bool {
			if r <= ct.purgedUpTo {
				return true
			}
			if r > ct.sealed {
				return false
			}
			marked++
			if bm.Contains(r) {
				inFiles--
			}
			return true
		})
		kv -= inFiles
		unsealed = highest - min(highest, ct.sealed) + marked
	}
	return kv >= wideKVRows && 4*kv >= unsealed, nil
}

// recordRow records the reads of the row of the Row ID r of the tenant kt,
// whose key is key: the key of its row_id_map and its key, as a scan of the
// candidates of a bitmap reads them.
func (c *colScan) recordRow(kt keyspace.Tenant, r uint64, key []byte) error {
	mapKey, err := keyspace.RowIdMapKey(uint64(c.t.Def.ID), kt, r)
	if err != nil {
		return err
	}
	if err := c.tx.RecordReadKey(c.src, mapKey); err != nil {
		return err
	}
	return c.tx.RecordReadKey(c.src, key)
}

// colCursor reads the rows of the files of a tenant in the order of their
// Row IDs, a batch at a time, for the candidates of a bitmap. It reads a
// Row Group only when a candidate is in the range of its Row IDs.
type colCursor struct {
	c     *colScan
	ct    *colTenant
	parts []colpart.PartView
	open  bool
	// pi and rg are the file and the Row Group of the batch, sp the rows of
	// the tenant in the Row Group, and next the row of the next batch.
	pi, rg int
	sp     colpart.TenantSpan
	reader colpart.RowGroupReader
	next   int
	loaded bool
}

// emit passes the row of the candidate r, which the files hold, to fn, with
// the record of its reads. It reads the row with fetch when the transaction
// wrote its key, or when the files do not have it.
func (cur *colCursor) emit(r uint64, fetch func(rowID uint64) (bool, error), fn func(row Row, size int) (bool, error)) (bool, error) {
	c, ct := cur.c, cur.ct
	i, ok, err := cur.seek(r)
	if err != nil {
		return false, err
	}
	b := &c.batch
	if !ok || ct.dirty[string(b.PKs.At(i))] {
		return fetch(r)
	}
	key := append(slices.Clip(ct.prefix), b.PKs.At(i)...)
	if err := c.recordRow(ct.kt, r, key); err != nil {
		return false, err
	}
	c.cb.bind(ct, b)
	row, size, err := c.cb.Row(i)
	if err != nil {
		return false, err
	}
	if err := c.acct.Pass(size); err != nil {
		return false, err
	}
	return fn(row, size)
}

// seek moves the cursor to the batch that holds the Row ID r, and returns
// the row of r in it. ok is false when no file has r.
func (cur *colCursor) seek(r uint64) (i int, ok bool, err error) {
	c, ct := cur.c, cur.ct
	if !cur.open {
		proj := ct.view.TableProjection(uint64(c.t.Def.ID))
		if proj == nil {
			return 0, false, fmt.Errorf("a columnar scan of the table %d: the projection of the state holds no files of the table", c.t.Def.ID)
		}
		cur.open, cur.parts, cur.rg = true, proj.Parts(), -1
	}
	b := &c.batch
	for {
		if cur.loaded && b.Len > 0 && b.RowIDs[b.Len-1] >= r {
			i, ok := slices.BinarySearch(b.RowIDs[:b.Len], r)
			return i, ok, nil
		}
		if cur.reader != nil && cur.next < int(cur.sp.StartRow+cur.sp.RowCount) && cur.sp.MaxRowID >= r {
			n := min(colpart.MaxBatchRows, int(cur.sp.StartRow+cur.sp.RowCount)-cur.next)
			if err := cur.reader.Read(b, cur.next, n, c.ids); err != nil {
				return 0, false, err
			}
			cur.next += n
			cur.loaded = true
			continue
		}
		cur.reader, cur.loaded = nil, false
		if !cur.advance(r) {
			return 0, false, nil
		}
		if err := c.acct.Pass(0); err != nil {
			return 0, false, err
		}
		if cur.reader, err = cur.parts[cur.pi].RowGroup(cur.rg); err != nil {
			return 0, false, err
		}
		cur.next = int(cur.sp.StartRow)
	}
}

// advance moves the cursor to the next Row Group with rows of the tenant
// whose Row IDs reach r, and reports whether it found one. It skips the
// Row Groups whose rows are all before r, without a read.
func (cur *colCursor) advance(r uint64) bool {
	for cur.pi < len(cur.parts) {
		p := cur.parts[cur.pi]
		if cur.rg++; cur.rg >= p.RowGroups() {
			cur.pi, cur.rg = cur.pi+1, -1
			continue
		}
		spans := p.Tenants(cur.rg)
		i := slices.IndexFunc(spans, func(s colpart.TenantSpan) bool { return bytes.Equal(s.EncTenant, cur.ct.enc) })
		if i < 0 || spans[i].MaxRowID < r {
			continue
		}
		if spans[i].MinRowID > r {
			// The Row Groups after this one hold later Row IDs: r is in no
			// file. Stay on the Row Group for the next candidate.
			cur.rg--
			return false
		}
		cur.sp = spans[i]
		return true
	}
	return false
}
