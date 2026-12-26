package colscan

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/cells"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// Options configures ScanColumnar and ScanBitmapColumnar.
type Options struct {
	Columnar source.ColumnarSource
	// Columns holds the positions of the columns that the caller reads, or
	// is nil for every column. A row holds NULL in each other column.
	Columns []int
	// Late holds the positions of the columns of Columns that the caller
	// reads only for the rows that it keeps, which it reads again from the
	// KV Store. A row of a file holds NULL in such a column when the
	// file does not hold its value.
	Late []int
	// Zones skip the Row Groups of the files in which no row is in one of
	// the bounds.
	Zones []ZoneBound
	// Whole is true when the caller holds the rows by the size of the whole
	// row: the scan then counts the size of each row as account.RowMemorySize
	// does for the row in the KV Store with all its values.
	Whole bool
	// Batch, when it is not nil, takes each batch of rows of a file, whose
	// Sel holds the rows of the state of the transaction, in place of fn.
	// It returns false to stop the scan.
	Batch func(b *ColBatch) (bool, error)
}

// ZoneBound is a bound of the values of the column at the position Pos of a
// table, encoded as colpart encodes the bounds of a ZoneMap: Lo and Hi, or
// nil for no bound. A Row Group whose ZoneMap shows that no value is in the
// bound holds no row that the bound keeps. NoNulls is true when the bound
// keeps a row whose value is NULL too: it skips only a Row Group with no
// NULL. Also holds more bounds of the same column: the bound keeps the
// values of each, and skips a Row Group whose values are in none.
type ZoneBound struct {
	Pos            int
	Lo, Hi         []byte
	LoIncl, HiIncl bool
	NoNulls        bool
	Also           []ZoneBound
}

// ZoneValue returns the encoding of the value v of a column of the type t in
// the bounds of a ZoneMap, and false when the projection holds no value of
// t, or when v is NULL or is no value of t.
func ZoneValue(t types.Type, v types.Value) ([]byte, bool) {
	k, ok := projectedKind(t)
	if !ok || v.IsNull() || v.Kind() != t.ValueType().Kind() {
		return nil, false
	}
	t = t.ValueType()
	switch k {
	case colpart.KindInvalid:
		return nil, false
	case colpart.KindBool:
		return colpart.BoolBound(v.AsBool()), true
	case colpart.KindInt64:
		n, ok := int64Value(t, v)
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
		hi, lo, ok := v.AsDecimal().Unscaled(t.Scale())
		if !ok {
			return nil, false
		}
		return colpart.DecimalBound(colpart.Decimal128{Hi: hi, Lo: lo}), ok
	}
	return nil, false
}

func int64Value(t types.Type, v types.Value) (int64, bool) {
	switch t.Kind() {
	case types.Int64:
		return v.AsInt64(), true
	case types.Timestamp:
		return v.AsTimestamp().Micros(), true
	case types.Date:
		return int64(v.AsDate().Days()), true
	case types.Interval:
		return v.AsInterval().Micros(), true
	case types.Bool, types.Uint64, types.Decimal, types.Float64,
		types.String, types.Bytes, types.UUID, types.JSON,
		types.Array, types.Struct, types.Map, types.Nominal:
	}
	return 0, false
}

// Projected reports whether the columnar projection stores values of type t.
func Projected(t types.Type) bool {
	_, ok := projectedKind(t)
	return ok
}

func projectedKind(t types.Type) (colpart.Kind, bool) {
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
	case types.Bytes, types.JSON, types.Array, types.Struct, types.Map, types.Nominal:
	}
	return colpart.KindInvalid, false
}

type colUse uint8

const (
	colSkip colUse = iota
	colKey
	colVec
	colLate
	colKV
)

// SpanRequest supplies the tenant filter and primary-key spans for
// ScanColumnar. Construct one with NewSpanRequest or NewFilteredSpanRequest.
type SpanRequest struct {
	keep   func(tenant.Key) (bool, error)
	ranges func(fn func(keyspace.Span) error) error
}

func checkSpanRequest(tableID catalog.ObjectID, key catalog.Key, colCount int, ranges func(fn func(keyspace.Span) error) error) error {
	if key.Kind() != catalog.PrimaryKeyKind || colCount > 0 {
		return fmt.Errorf("a columnar scan of the table %d reads every row of a tenant, and its ranges have conditions on %d columns of the key %+v", tableID, colCount, key)
	}
	if ranges == nil {
		return errors.New("a columnar span request requires a ranges function")
	}
	return nil
}

// NewSpanRequest returns a SpanRequest for a full primary-key scan with no
// column conditions. It fails for non-primary keys, positive colCount, or a nil
// ranges callback.
func NewSpanRequest(tableID catalog.ObjectID, key catalog.Key, colCount int, ranges func(fn func(keyspace.Span) error) error) (SpanRequest, error) {
	if err := checkSpanRequest(tableID, key, colCount, ranges); err != nil {
		return SpanRequest{}, err
	}
	return SpanRequest{ranges: ranges}, nil
}

// NewFilteredSpanRequest returns a SpanRequest that filters every tenant via
// keep, falling back to ranges when the table is not scanned across every
// tenant. It fails for non-primary keys, positive colCount, or a nil callback.
func NewFilteredSpanRequest(tableID catalog.ObjectID, key catalog.Key, colCount int, keep func(tenant.Key) (bool, error), ranges func(fn func(keyspace.Span) error) error) (SpanRequest, error) {
	if err := checkSpanRequest(tableID, key, colCount, ranges); err != nil {
		return SpanRequest{}, err
	}
	if keep == nil {
		return SpanRequest{}, errors.New("a filtered columnar span request requires a tenant filter")
	}
	return SpanRequest{keep: keep, ranges: ranges}, nil
}

// RowIDSet is a read-only view of candidate row IDs for ScanBitmapColumnar.
type RowIDSet interface {
	Contains(uint64) bool
	Cardinality() uint64
	CountRange(lo, hi uint64) uint64
	ForEach(func(uint64) bool)
}

// MetaScan reads sealed .cpart metadata (ZoneMaps, row IDs, primary keys, and
// projected vectors) and cannot decode KV table_row entries.
type MetaScan struct {
	tx     source.ScanSource
	col    source.ColumnarSource
	acct   *account.Statement
	t      codec.Table
	layout codec.RowLayout
	src    catalog.ReadSource
	uses   []colUse
	kinds  []colpart.Kind
	late   []bool
	cols   []ids.ColumnID
	batch  colpart.ColBatch
	mb     MetaBatch
	index  map[txn.ColumnarReader]*spanIndex
}

// Scan reads the sealed rows of a table from its .cpart files and falls back
// to the KV Store for unsealed, marked, and uncommitted rows.
type Scan struct {
	*MetaScan
	opts   *Options
	kvRows bool
	need   codec.Need
	cb     ColBatch
}

type spanIndex struct {
	spans []Group
	next  int
}

// NewMeta constructs a metadata-only MetaScan for col and columns that cannot
// decode KV table_row entries.
func NewMeta(tx source.ScanSource, acct *account.Statement, t codec.Table, src catalog.ReadSource, col source.ColumnarSource, columns []int) (*MetaScan, error) {
	return newMeta(tx, acct, t, src, col, columns, nil)
}

func newMeta(tx source.ScanSource, acct *account.Statement, t codec.Table, src catalog.ReadSource, col source.ColumnarSource, columns, late []int) (*MetaScan, error) {
	layout, err := t.Layout()
	if err != nil {
		return nil, err
	}
	def := t.Def
	m := &MetaScan{
		tx:     tx,
		col:    col,
		acct:   acct,
		t:      t,
		layout: layout,
		src:    src,
		uses:   make([]colUse, len(def.Columns)),
		kinds:  make([]colpart.Kind, len(def.Columns)),
		late:   make([]bool, len(def.Columns)),
	}
	for _, pos := range late {
		m.late[pos] = true
	}
	mark := func(pos int) {
		col := def.Columns[pos]
		switch k, ok := projectedKind(col.Type); {
		case m.layout.InKey(pos):
			m.uses[pos] = colKey
			if ok {
				m.kinds[pos], m.cols = k, append(m.cols, col.ID)
			}
		case ok:
			m.uses[pos], m.kinds[pos], m.cols = colVec, k, append(m.cols, col.ID)
		case m.late[pos]:
			m.uses[pos] = colLate
		default:
			m.uses[pos] = colKV
		}
	}
	if columns == nil {
		for pos, col := range def.Columns {
			if col.Stage != catalog.StagePublic {
				continue
			}
			mark(pos)
		}
	} else {
		for _, pos := range columns {
			mark(pos)
		}
	}
	slices.Sort(m.cols)
	m.cols = slices.Compact(m.cols)
	m.mb = MetaBatch{meta: m, vecs: make([]*colpart.Vec, len(def.Columns))}
	return m, nil
}

// newScan constructs a Scan of t through tx, need, and opts.
func newScan(tx source.ScanSource, acct *account.Statement, t codec.Table, src catalog.ReadSource, need codec.Need, opts *Options) (*Scan, error) {
	m, err := newMeta(tx, acct, t, src, opts.Columnar, opts.Columns, opts.Late)
	if err != nil {
		return nil, err
	}
	c := &Scan{MetaScan: m, opts: opts, need: need, kvRows: opts.Whole && !codec.SealedSizes(t.Def)}
	c.cb = ColBatch{MetaBatch: MetaBatch{meta: m, vecs: make([]*colpart.Vec, len(t.Def.Columns))}, scan: c}
	return c, nil
}

// Kind returns the projected colpart.Kind for the column at pos.
func (m *MetaScan) Kind(pos int) colpart.Kind { return m.kinds[pos] }

func (c *Scan) reads() bool { return !c.kvRows && !slices.Contains(c.uses, colKV) }

var errStop = errors.New("stop scan")

// ErrNoProjection reports that a tenant has no readable columnar projection
// and must be read from the KV Store alone.
var ErrNoProjection = errors.New("the tenant has no projection that the scan reads")

// ScanColumnar reads the rows selected by req in t through tx, from the
// columnar projection of opts.Columnar and the KV Store, calling fn with each
// row and its size. The rows of a range are in no order.
func ScanColumnar(tx source.ScanSource, acct *account.Statement, t codec.Table, req SpanRequest, need codec.Need, src catalog.ReadSource, opts *Options, fn func(row codec.Row, size int) (bool, error)) error {
	if req.ranges == nil {
		return errors.New("a columnar scan requires a SpanRequest constructed by NewSpanRequest or NewFilteredSpanRequest")
	}
	c, err := newScan(tx, acct, t, src, need, opts)
	if err != nil {
		return err
	}
	more := true
	span := func(s keyspace.Span) error {
		if err := tx.RecordReadRange(src, s.Start, s.End); err != nil || !more {
			return err
		}
		tenants, kv, err := c.tenantsOf(s)
		if err != nil {
			return err
		}
		if kv {
			more, err = c.kvSpan(s, fn)
			return err
		}
		for _, kt := range tenants {
			if more, err = c.tenant(kt, fn); err != nil || !more {
				return err
			}
		}
		return nil
	}
	if t.EveryTenant() && req.keep != nil {
		enum, err := NewTenantEnumerator(tx, acct, t, src)
		if err != nil {
			return err
		}
		return enum.Each(req.keep, func(kt keyspace.Tenant, rows keyspace.Span) (bool, error) {
			if err := tx.RecordReadRange(src, rows.Start, rows.End); err != nil || !more {
				return false, err
			}
			if more, err = c.tenant(kt, fn); err != nil || !more {
				return false, err
			}
			return true, nil
		})
	}
	n := 0
	return req.ranges(func(s keyspace.Span) error {
		if n++; n > 1 {
			if err := acct.Pass(len(s.Start) + len(s.End)); err != nil {
				return err
			}
		}
		return span(s)
	})
}

func (c *Scan) tenantsOf(s keyspace.Span) (tenants []keyspace.Tenant, kv bool, err error) {
	def := c.t.Def
	id, typeID := def.ID, def.TenantTypeID()
	all, err := tablekey.TableRowSpan(id, keyspace.AllTenants())
	if err != nil {
		return nil, false, err
	}
	if !def.HasTenant() || !bytes.Equal(s.Start, all.Start) {
		_, kt, _, err := tablekey.DecodeTableRowPrefix(s.Start, typeID)
		return []keyspace.Tenant{kt}, false, err
	}
	enum, err := NewTenantEnumerator(c.tx, c.acct, c.t, c.src)
	if err != nil {
		return nil, false, err
	}
	return enum.listAll()
}

// Tenant holds the opened columnar projection state of one tenant during a
// Scan.
type Tenant struct {
	view       txn.ColumnarReader
	kt         keyspace.Tenant
	prefix     []byte
	enc        []byte
	sealed     ids.RowID
	purgedUpTo ids.RowID
	marks      *bitmap.RoaringBitmap
	dirty      map[string]bool
	puts       [][]byte
}

// OpenTenant opens the columnar projection for tenant kt, or returns
// ErrNoProjection when the tenant must be scanned from the KV Store alone.
func (c *MetaScan) OpenTenant(kt keyspace.Tenant) (*Tenant, error) {
	id := c.t.Def.ID
	view, ok, err := c.col.ColumnarView(id, kt)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, ErrNoProjection
	}
	wm, err := view.ColumnarWatermark(id, kt)
	if err != nil {
		return nil, err
	}
	if wm.GetSealedRowId() == 0 || wm.GetSealedRowId() <= wm.GetPurgedUpToRowId() {
		return nil, ErrNoProjection
	}
	prefix, err := tablekey.TableRowPrefix(id, kt)
	if err != nil {
		return nil, err
	}
	ct := &Tenant{
		view:       view,
		kt:         kt,
		prefix:     prefix,
		enc:        prefix[len(tablekey.TableRowGroupSpan(id).Start):],
		sealed:     ids.RowID(wm.GetSealedRowId()),
		purgedUpTo: ids.RowID(wm.GetPurgedUpToRowId()),
	}
	span, err := tablekey.TableRowSpan(id, kt.Scope())
	if err != nil {
		return nil, err
	}
	ranged, err := c.col.Written(span.Start, opt.Some(span.End), func(key []byte, deleted bool) error {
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
		return nil, ErrNoProjection
	}
	if ct.marks, err = view.ColumnarMarks(id, kt); err != nil {
		return nil, err
	}
	return ct, nil
}

// SealedRange returns the inclusive (purgedUpTo+1, sealed) row ID bounds of ct.
func (ct *Tenant) SealedRange() (minID, maxID ids.RowID) {
	return ct.purgedUpTo + 1, ct.sealed
}

// FilterInFiles splits candidate bitmap bm into the subset cleanly served by
// ct's .cpart files and the remaining subset that must be read from the KV
// Store.
func (c *MetaScan) FilterInFiles(ct *Tenant, rowPrefix []byte, bm *bitmap.RoaringBitmap) (fileBM, kvBM *bitmap.RoaringBitmap, err error) {
	inFiles := bitmap.NewRoaring()
	inFiles.AddRange(uint64(ct.purgedUpTo+1), uint64(ct.sealed+1))
	inFiles.AndNot(ct.marks)
	for _, pk := range ct.puts {
		value, found, err := c.tx.Lookup(append(slices.Clip(rowPrefix), pk...))
		if err != nil {
			return nil, nil, err
		}
		if !found {
			continue
		}
		r, _, err := codec.DecodeRowIDPrefix(c.t.Def.ID, value)
		if err != nil {
			return nil, nil, err
		}
		inFiles.Remove(uint64(r))
	}
	fileBM = bm.Clone()
	fileBM.And(inFiles)
	kvBM = bm.Clone()
	kvBM.AndNot(fileBM)
	return fileBM, kvBM, nil
}

func (c *MetaScan) readGroupRows(ct *Tenant, g Group, fileBM *bitmap.RoaringBitmap, cols []ids.ColumnID, sys colpart.Sys, bindBatch bool, visit func(rid ids.RowID, b *colpart.ColBatch, i int) error) error {
	if err := c.acct.Pass(0); err != nil {
		return err
	}
	reader, err := g.Part.RowGroup(g.RowGroup)
	if err != nil {
		return err
	}
	end := int(g.Span.StartRow + g.Span.RowCount)
	for start := int(g.Span.StartRow); start < end; start += colpart.MaxBatchRows {
		n := min(colpart.MaxBatchRows, end-start)
		if err := c.acct.PassRows(n, 0); err != nil {
			return err
		}
		if err := reader.Read(&c.batch, start, n, cols, sys); err != nil {
			return err
		}
		b := &c.batch
		if bindBatch {
			c.mb.bind(ct, b)
		}
		for i := range b.Len {
			rid := b.RowIDs[i]
			if !fileBM.Contains(uint64(rid)) || sys&colpart.SysPKs != 0 && ct.dirty[string(b.PKs.At(i))] {
				continue
			}
			if err := visit(rid, b, i); err != nil {
				return err
			}
		}
	}
	return nil
}

// ReadGroup iterates the candidates of fileBM in g from the .cpart files,
// invoking visit with each row's ID, the Vec for firstPos (or nil when absent),
// row index i inside the batch, and the bound MetaBatch.
func (c *MetaScan) ReadGroup(ct *Tenant, g Group, fileBM *bitmap.RoaringBitmap, firstPos int, visit func(rid ids.RowID, v *colpart.Vec, i int, mb *MetaBatch) error) error {
	sys := colpart.SysRowIDs
	if len(ct.dirty) > 0 {
		sys |= colpart.SysPKs
	}
	return c.readGroupRows(ct, g, fileBM, c.cols, sys, true, func(rid ids.RowID, _ *colpart.ColBatch, i int) error {
		v, _ := c.mb.Vec(firstPos)
		return visit(rid, v, i, &c.mb)
	})
}

// ReadPKs iterates the candidates of fileBM in g from the .cpart files,
// reading only row IDs and encoded primary keys (no data columns), and invokes
// visit for each clean candidate row.
func (c *MetaScan) ReadPKs(ct *Tenant, g Group, fileBM *bitmap.RoaringBitmap, visit func(rid ids.RowID, pk []byte) error) error {
	return c.readGroupRows(ct, g, fileBM, nil, colpart.SysRowIDs|colpart.SysPKs, false, func(rid ids.RowID, b *colpart.ColBatch, i int) error {
		return visit(rid, b.PKs.At(i))
	})
}

// HasRows reports whether the tenant of t has a row in the state of tx: a
// key of its row_id_map. It records no read.
func HasRows(tx source.ScanSource, t codec.Table) (bool, error) {
	kt, err := codec.KeyTenant(t.Def, t.Tenant)
	if err != nil {
		return false, err
	}
	span, err := tablekey.RowIdMapSpan(t.Def.ID, kt.Scope())
	if err != nil {
		return false, err
	}
	found := false
	err = tx.LookupRange(span.Start, span.End, func(_, _ []byte) error {
		found = true
		return errStop
	})
	if errors.Is(err, errStop) {
		err = nil
	}
	return found, err
}

func (ct *Tenant) clean(r ids.RowID) bool {
	return r > ct.purgedUpTo && r <= ct.sealed && !ct.marks.Contains(uint64(r))
}

func (c *Scan) tenant(kt keyspace.Tenant, fn func(row codec.Row, size int) (bool, error)) (more bool, err error) {
	ct, err := c.OpenTenant(kt)
	if errors.Is(err, ErrNoProjection) {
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
	var loopErr error
	ct.marks.ForEach(func(raw uint64) bool {
		r := ids.RowID(raw)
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
	lower, err := tablekey.RowIdMapKey(c.t.Def.ID, kt, ct.sealed+1)
	if err != nil {
		return false, err
	}
	maps, err := tablekey.RowIdMapSpan(c.t.Def.ID, kt.Scope())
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
			return errStop
		}
		return err
	})
	if errors.Is(err, errStop) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	for _, pk := range ct.puts {
		key := append(slices.Clip(ct.prefix), pk...)
		value, found, err := c.tx.Lookup(key)
		if err != nil {
			return false, err
		}
		if !found {
			continue
		}
		r, _, err := codec.DecodeRowIDPrefix(c.t.Def.ID, value)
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

func (c *Scan) kvTenant(kt keyspace.Tenant, fn func(row codec.Row, size int) (bool, error)) (bool, error) {
	span, err := tablekey.TableRowSpan(c.t.Def.ID, kt.Scope())
	if err != nil {
		return false, err
	}
	return c.kvSpan(span, fn)
}

func (c *Scan) kvSpan(span keyspace.Span, fn func(row codec.Row, size int) (bool, error)) (bool, error) {
	more := true
	err := c.tx.LookupRange(span.Start, span.End, func(key, value []byte) error {
		var err error
		if more, err = c.kvRow(key, value, fn); err == nil && !more {
			return errStop
		}
		return err
	})
	if errors.Is(err, errStop) {
		return false, nil
	}
	return more, err
}

func (c *Scan) kvRow(key, value []byte, fn func(row codec.Row, size int) (bool, error)) (bool, error) {
	row, err := cells.New(c.tx, c.acct).DecodeRead(c.t, bytes.Clone(key), value, c.need)
	if err != nil {
		return false, err
	}
	size := int(rowvalue.CountedSize(key, value))
	c.acct.AddScanBytes(uint64(size))
	return fn(row, size)
}

func (c *Scan) mapped(ct *Tenant, r ids.RowID, fn func(row codec.Row, size int) (bool, error)) (bool, error) {
	mapKey, err := tablekey.RowIdMapKey(c.t.Def.ID, ct.kt, r)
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

// Group describes the rows of one tenant inside a single Row Group of a
// .cpart file.
type Group struct {
	Part     colpart.PartView
	RowGroup int
	Span     colpart.TenantSpan
}

// Groups returns the Row Groups of the files that hold rows of ct between
// purged_up_to_row_id and sealed_row_id, ordered by RowID.
func (c *MetaScan) Groups(ct *Tenant) ([]Group, error) {
	ix, err := c.indexOf(ct.view)
	if err != nil {
		return nil, err
	}
	at := func(i int) int { return bytes.Compare(ix.spans[i].Span.EncTenant, ct.enc) }
	if ix.next > 0 && at(ix.next-1) >= 0 {
		ix.next, _ = slices.BinarySearchFunc(ix.spans, ct.enc, func(g Group, enc []byte) int { return bytes.Compare(g.Span.EncTenant, enc) })
	}
	for ix.next < len(ix.spans) && at(ix.next) < 0 {
		ix.next++
	}
	var out []Group
	for ; ix.next < len(ix.spans) && at(ix.next) == 0; ix.next++ {
		g := ix.spans[ix.next]
		if max(g.Span.MinRowID, ct.purgedUpTo+1) > min(g.Span.MaxRowID, ct.sealed) {
			continue
		}
		out = append(out, g)
	}
	return out, nil
}

func (c *MetaScan) indexOf(view txn.ColumnarReader) (*spanIndex, error) {
	if ix := c.index[view]; ix != nil {
		return ix, nil
	}
	proj, err := view.TableProjection(c.t.Def.ID)
	if err != nil {
		return nil, err
	}
	ix := &spanIndex{}
	for _, p := range proj.Parts() {
		for rg := range p.RowGroups() {
			for _, sp := range p.Tenants(rg) {
				ix.spans = append(ix.spans, Group{Part: p, RowGroup: rg, Span: sp})
			}
		}
	}
	slices.SortStableFunc(ix.spans, func(a, b Group) int {
		if c := bytes.Compare(a.Span.EncTenant, b.Span.EncTenant); c != 0 {
			return c
		}
		return cmp.Compare(a.Span.MinRowID, b.Span.MinRowID)
	})
	if c.index == nil {
		c.index = map[txn.ColumnarReader]*spanIndex{}
	}
	c.index[view] = ix
	return ix, nil
}

func (c *Scan) parts(ct *Tenant, fn func(b *colpart.ColBatch) (bool, error)) error {
	gs, err := c.Groups(ct)
	if err != nil {
		return err
	}
	for _, g := range gs {
		if c.pruned(g.Part, g.RowGroup) {
			continue
		}
		if err := c.acct.Pass(0); err != nil {
			return err
		}
		reader, err := g.Part.RowGroup(g.RowGroup)
		if err != nil {
			return err
		}
		end := int(g.Span.StartRow + g.Span.RowCount)
		for start := int(g.Span.StartRow); start < end; start += colpart.MaxBatchRows {
			n := min(colpart.MaxBatchRows, end-start)
			if err := c.acct.PassRows(n, 0); err != nil {
				return err
			}
			if err := reader.Read(&c.batch, start, n, c.cols, colpart.SysAll); err != nil {
				return err
			}
			more, err := fn(&c.batch)
			if err != nil || !more {
				return err
			}
		}
	}
	return nil
}

func (c *Scan) pruned(p colpart.PartView, rg int) bool {
	for _, z := range c.opts.Zones {
		zm, ok := p.ZoneMap(rg, c.t.Def.Columns[z.Pos].ID)
		switch {
		case !ok, z.NoNulls && zm.NullCount > 0:
			continue
		case !zm.MinMax.IsSome():
			return true
		case outside(zm, z) && !slices.ContainsFunc(z.Also, func(a ZoneBound) bool { return !outside(zm, a) }):
			return true
		}
	}
	return false
}

func outside(zm colpart.ZoneMap, z ZoneBound) bool {
	r, _ := zm.MinMax.Get()
	return z.Lo != nil && (bytes.Compare(r.Max, z.Lo) < 0 || !z.LoIncl && bytes.Equal(r.Max, z.Lo)) ||
		z.Hi != nil && (bytes.Compare(r.Min, z.Hi) > 0 || !z.HiIncl && bytes.Compare(r.Min, z.Hi) >= 0)
}

func (c *Scan) deliver(ct *Tenant, b *colpart.ColBatch, fn func(row codec.Row, size int) (bool, error)) (bool, error) {
	c.cb.bind(ct, b)
	if c.opts.Batch != nil {
		var batchBytes uint64
		for _, i := range b.Sel {
			batchBytes += uint64(b.KVBytes[i])
		}
		if err := c.acct.PassRows(0, int(batchBytes)); err != nil {
			return false, err
		}
		c.acct.AddScanBytes(batchBytes)
		return c.opts.Batch(&c.cb)
	}
	for _, i := range b.Sel {
		row, size, err := c.cb.Row(int(i))
		if err != nil {
			return false, err
		}
		c.acct.AddScanBytes(uint64(size))
		if more, err := fn(row, size); err != nil || !more {
			return false, err
		}
	}
	return true, nil
}

// MetaBatch is a batch of projected .cpart columns without KV fallback.
type MetaBatch struct {
	*colpart.ColBatch
	meta *MetaScan
	ct   *Tenant
	vecs []*colpart.Vec
}

// ColBatch is a batch of rows of a .cpart file that a columnar scan reads,
// with the values of the columns of the table that it reads. Sel holds the
// rows of the batch that the scan keeps; the Batch of a scan can narrow it.
type ColBatch struct {
	MetaBatch
	scan *Scan
}

func (mb *MetaBatch) bind(ct *Tenant, b *colpart.ColBatch) {
	mb.ColBatch, mb.ct = b, ct
	c := mb.meta
	for pos := range mb.vecs {
		mb.vecs[pos] = nil
		if c.kinds[pos] == colpart.KindInvalid {
			continue
		}
		id := c.t.Def.Columns[pos].ID
		for _, v := range b.Cols {
			if v.ID == id {
				if mb.fits(pos, v) {
					mb.vecs[pos] = v
				}
				break
			}
		}
	}
}

func (mb *MetaBatch) fits(pos int, v *colpart.Vec) bool {
	t := mb.meta.t.Def.Columns[pos].Type.ValueType()
	k, ok := projectedKind(t)
	return ok && v.Kind == k && (k != colpart.KindDecimal || int(v.Scale) == t.Scale())
}

// Vec returns the values of the column at the position pos for the rows of
// the batch, or false when the batch does not hold them.
func (mb *MetaBatch) Vec(pos int) (*colpart.Vec, bool) {
	v := mb.vecs[pos]
	return v, v != nil
}

// Row returns the row i of the batch and its size.
func (cb *ColBatch) Row(i int) (codec.Row, int, error) {
	c, ct := cb.scan, cb.ct
	key := append(slices.Clip(ct.prefix), cb.PKs.At(i)...)
	if c.kvRows {
		return cb.kv(key, i)
	}
	size := int(cb.KVBytes[i])
	values, err := c.t.DecodeKey(key)
	if err != nil {
		return codec.Row{}, 0, err
	}
	lacksLate := false
	for pos, use := range c.uses {
		switch use {
		case colSkip, colKey:
			continue
		case colLate:
			lacksLate = true
			continue
		case colVec:
			v, err := cb.Value(pos, i)
			if err != nil {
				return codec.Row{}, 0, err
			}
			if held, ok := v.Get(); ok {
				values[pos] = held
				continue
			}
			if c.late[pos] {
				lacksLate = true
				continue
			}
		case colKV:
		}
		return cb.kv(key, i)
	}
	return codec.NewProjectionRow(values, key, cb.RowIDs[i], lacksLate), size, nil
}

func (cb *ColBatch) kv(key []byte, i int) (codec.Row, int, error) {
	c := cb.scan
	value, found, err := c.tx.Lookup(key)
	if err != nil {
		return codec.Row{}, 0, err
	}
	if !found {
		return codec.Row{}, 0, fmt.Errorf("a columnar scan of the table %d: the file holds the row %d of the key %x, which has no row", c.t.Def.ID, cb.RowIDs[i], key)
	}
	row, err := cells.New(c.tx, c.acct).DecodeRead(c.t, key, value, c.need)
	if err != nil {
		return codec.Row{}, 0, err
	}
	if row.RowID() != cb.RowIDs[i] {
		return codec.Row{}, 0, fmt.Errorf("a columnar scan of the table %d: the file holds the row %d of the key %x, which has the row ID %d", c.t.Def.ID, cb.RowIDs[i], key, row.RowID())
	}
	return row, int(rowvalue.CountedSize(key, value)), nil
}

// Value returns the value of the column at pos for the row i of the batch,
// or None when the file does not hold it.
func (mb *MetaBatch) Value(pos, i int) (opt.Val[types.Value], error) {
	c := mb.meta
	col := c.t.Def.Columns[pos]
	v := mb.vecs[pos]
	if v == nil {
		id := col.ID
		if slices.ContainsFunc(mb.Cols, func(v *colpart.Vec) bool { return v.ID == id && v.Kind == colpart.KindInvalid }) && col.HasOriginDefault && c.layout.HasOrigins() {
			if ov, ok := c.layout.Origin(pos); ok {
				return opt.Some(ov), nil
			}
		}
		return opt.None[types.Value](), nil
	}
	if v.Nulls.Test(i) {
		return opt.Some(types.Null()), nil
	}
	if v.Kind == colpart.KindString && v.Oversized.Test(i) {
		return opt.None[types.Value](), nil
	}
	out, err := VecValue(col.Type, v, i)
	if err != nil {
		return opt.Val[types.Value]{}, err
	}
	return opt.Some(out), nil
}

// VecValue returns the value of the column of the type t that the row i of
// the Vec v holds, which is not NULL and not Oversized.
func VecValue(t types.Type, v *colpart.Vec, i int) (types.Value, error) {
	t = t.ValueType()
	switch v.Kind {
	case colpart.KindInvalid:
	case colpart.KindBool:
		return types.BoolValue(v.Bools[i]), nil
	case colpart.KindInt64:
		if t.Kind() == types.Int64 {
			return types.Int64Value(v.Int64s[i]), nil
		}
		return codec.TimeValue(t, v.Int64s[i])
	case colpart.KindUint64:
		return types.Uint64Value(v.Uint64s[i]), nil
	case colpart.KindFloat64:
		return codec.Float64Value(v.Float64s[i])
	case colpart.KindDecimal:
		return codec.DecimalValue(t, v.Decimals[i].Hi, v.Decimals[i].Lo)
	case colpart.KindBytes16:
		return types.UUIDValue(v.Bytes16[i]), nil
	case colpart.KindString:
		return types.StringValue(string(v.Strings.At(i))), nil
	}
	return types.Value{}, fmt.Errorf("a Vec of the kind %d holds no value of the type %s", v.Kind, t)
}

const wideKVRows = 64

// ScanBitmapColumnar reads the rows of the candidates bm of a bitmap scan of
// the tenant kt of t using .cpart files where clean and KV Store otherwise.
func ScanBitmapColumnar(tx source.ScanSource, acct *account.Statement, t codec.Table, kt keyspace.Tenant, need codec.Need, rowSrc catalog.ReadSource, opts *Options, unordered bool, bm RowIDSet, probe func(rowID ids.RowID) (bool, error), fetch func(rowID ids.RowID) (bool, error), fn func(row codec.Row, size int) (bool, error)) error {
	c, err := newScan(tx, acct, t, rowSrc, need, opts)
	if err != nil {
		return err
	}
	ct, err := c.OpenTenant(kt)
	switch {
	case errors.Is(err, ErrNoProjection) || err == nil && !c.reads():
		ct = nil
	case err != nil:
		return err
	}
	files := func(r ids.RowID) bool { return ct != nil && ct.clean(r) }
	wide := false
	if unordered {
		if wide, err = c.wide(ct, kt, bm); err != nil {
			return err
		}
	}
	cur := &colCursor{c: c, ct: ct}
	var loopErr error
	more := true
	bm.ForEach(func(raw uint64) bool {
		r := ids.RowID(raw)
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
	rowPrefix, err := tablekey.TableRowPrefix(t.Def.ID, kt)
	if err != nil {
		return err
	}
	span, err := tablekey.TableRowSpan(t.Def.ID, kt.Scope())
	if err != nil {
		return err
	}
	err = tx.LookupRange(span.Start, span.End, func(key, value []byte) error {
		r, _, err := codec.DecodeRowIDPrefix(t.Def.ID, value)
		if err != nil {
			return err
		}
		if !bm.Contains(uint64(r)) || files(r) {
			return nil
		}
		ok, err := probe(r)
		if err != nil || !ok {
			return err
		}
		mapBytes, err := c.recordRow(kt, r, key, len(key)-len(rowPrefix))
		if err != nil {
			return err
		}
		size := len(key) + len(value)
		if err := acct.Pass(size); err != nil {
			return err
		}
		acct.AddScanBytes(uint64(mapBytes))
		if more, err = c.kvRow(key, value, fn); err == nil && !more {
			return errStop
		}
		return err
	})
	if errors.Is(err, errStop) {
		return nil
	}
	return err
}

func (c *Scan) wide(ct *Tenant, kt keyspace.Tenant, bm RowIDSet) (bool, error) {
	counter, err := tablekey.RowIdCounterKey(c.t.Def.ID, kt)
	if err != nil {
		return false, err
	}
	value, found, err := c.tx.Lookup(counter)
	if err != nil || !found {
		return false, err
	}
	highest, err := codec.DecodeRowIDCounter(value)
	if err != nil {
		return false, err
	}
	kv := bm.Cardinality()
	unsealed := highest
	if ct != nil {
		marked, inFiles := uint64(0), bm.CountRange(uint64(ct.purgedUpTo+1), uint64(ct.sealed+1))
		ct.marks.ForEach(func(raw uint64) bool {
			r := ids.RowID(raw)
			if r <= ct.purgedUpTo {
				return true
			}
			if r > ct.sealed {
				return false
			}
			marked++
			if bm.Contains(raw) {
				inFiles--
			}
			return true
		})
		kv -= inFiles
		unsealed = highest - min(highest, uint64(ct.sealed)) + marked
	}
	return kv >= wideKVRows && 4*kv >= unsealed, nil
}

func (c *Scan) recordRow(kt keyspace.Tenant, r ids.RowID, key []byte, pkLen int) (int, error) {
	mapKey, err := tablekey.RowIdMapKey(c.t.Def.ID, kt, r)
	if err != nil {
		return 0, err
	}
	if err := c.tx.RecordReadKey(c.src, mapKey); err != nil {
		return 0, err
	}
	if err := c.tx.RecordReadKey(c.src, key); err != nil {
		return 0, err
	}
	return len(mapKey) + pkLen, nil
}
