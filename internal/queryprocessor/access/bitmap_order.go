package access

import (
	"bytes"
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// A scan in the order of scalar bitmap indexes (<col>, <then...>, <pk...>)
// takes one of two ways, which only the statement and the state of the
// snapshot choose, so each replica reads alike whether or not it has the
// columnar projection of the table:
//
//   - CandidateTopK, when WHERE narrows the candidates to a bitmap that has
//     at most SmallCandidateLimit row IDs, or fewer than one in
//     SparseOrderDenom of the row IDs that the tenant has used: it reads the
//     value of each ORDER BY index of each candidate from its 0x01 entry,
//     through one cursor of each index that moves forward with the row IDs,
//     or from the .cpart files for the sealed candidates, keeps the first
//     Want of them in a bounded heap, and reads the rows of those alone. It
//     records the 0x01 entries of the candidates as one reverse bitmap read
//     of each index, and no 0x00 entry of <col>.
//   - ForwardOrderStream otherwise: it walks the 0x00 entries of <col> in the
//     order of ORDER BY, one value of <col> at a time, and orders the rows
//     of the value: by their primary keys from row_id_map when they are at
//     most SmallCandidateLimit; by CandidateTopK on the primary key when
//     they are more, the caller takes at most Want rows, and they are fewer
//     than one in SparseOrderDenom of the row IDs that the tenant has used;
//     by a walk of table_row in the order of the primary key when they are
//     more in other cases; or, with ThenBy, by CandidateTopK over the rows
//     of the value. So a page walks the whole table for the rows of a value
//     only when they are one in SparseOrderDenom of its row IDs or more. The
//     choice reads one key, the row_id_counter of the table, so the .cpart
//     files do not change it. A walk of table_row records the key of each
//     row of the value that it visits, and no other row: the 0x00 entries
//     of <col> and of WHERE decide which rows are in the value, and a
//     primary key does not change. When <col> is the first column of the
//     primary key, or the first after the tenant column, the walk reads the
//     range of table_row of the value alone. When <col> is a later column
//     of the primary key, a scan that can stop past ScanLimit orders the
//     rows of the value by CandidateTopK on the primary key instead: the
//     walk visits the rows of other values of <col> among them, and the
//     caller could not resume after such a row, whose primary key holds the
//     other value.
//
// A walk over the candidates of WHERE, for a caller that takes at most Want
// rows, pivots to CandidateTopK once it read OrderStreamProbeLimit 0x00
// entries of <col>: at the end of the value of <col> that it read last, it
// passes the candidates that it did not read by CandidateTopK. It records
// the span of the 0x00 entries that it read up to that value, and the 0x01
// entries of the other candidates as one reverse bitmap read of each index.
// It pivots only when that read fits what the transaction can still record,
// and goes on with the walk otherwise. The pivot bounds the 0x00 entries
// that a page reads before it finds its rows, which values of <col> with no
// candidate would make as many as the values of the table.
//
// A caller that checks a condition on each row can drop the candidates
// that one selection of CandidateTopK kept. Each selection after the first
// then reads the candidates again, and keeps twice as many as the one
// before, up to what the working memory of the statement can hold: the
// scan reads the candidates a number of times that grows with the
// logarithm of the rows that the caller drops.
//
// Every row that the scan passes, and every row of the value of <col> that
// a walk of table_row visits, counts its bytes toward ScanLimit. The scan
// stops past ScanLimit after one such unit, and the caller resumes after
// the last one: the values of its ORDER BY columns and its primary key, or
// past the value of <col> when the value had no row.
//
// The heap of CandidateTopK charges the Want largest sizes of the
// candidates that it took, each of a fixed part and of the bytes of its
// encoded values: a value of a fixed width counts its width, NULL too. A
// heap that orders the rows of one value of <col> by the primary key alone
// holds the primary key of each candidate, and counts its bytes. The
// .cpart files can skip a Row Group whose values on the first column that
// the heap orders by cannot come before the last entry of a full heap, and
// a row of the files whose value comes after that entry, only when every
// such value has a fixed width, so the scan charges the same sizes with or
// without the files. A row of the files whose value comes before the last
// candidate of the selection before is skipped with any width: no
// selection charges it. The files compare these values as they hold them,
// before the scan encodes them, and read no chunk of the primary keys and
// the sizes of the rows, and no chunk of the Row IDs of rows with
// consecutive Row IDs.

// SparseOrderDenom is the share of the row IDs that the tenant has used,
// as one in SparseOrderDenom, below which the candidates of WHERE take
// CandidateTopK.
const SparseOrderDenom = 16

// SmallCandidateLimit returns the most candidates that CandidateTopK and the
// order of one value of <col> by row_id_map hold at once in any case.
func SmallCandidateLimit() uint64 { return uint64(testport.Threshold(1024, 4)) }

// OrderStreamProbeLimit returns the number of 0x00 entries of <col> that a
// walk over the candidates of WHERE reads before it can pivot to
// CandidateTopK.
func OrderStreamProbeLimit() int { return int(testport.Threshold(4096, 16)) }

// errPivot stops a walk of the 0x00 entries of <col> that pivots to
// CandidateTopK over the rest of the candidates.
var errPivot = errors.New("the walk of the order pivots to CandidateTopK")

const (
	sceneCandidatesSmall  = "bitmap_order_candidates_small"
	sceneCandidatesSparse = "bitmap_order_candidates_sparse"
	sceneGroupSort        = "bitmap_order_group_sort"
	sceneGroupTopK        = "bitmap_order_group_topk"
	sceneGroupPKWalk      = "bitmap_order_group_pk_walk"
	sceneGroupPKTopK      = "bitmap_order_group_pk_topk"
	sceneGroupRead        = "bitmap_order_cpart_group_read"
	sceneGroupSkipped     = "bitmap_order_cpart_group_skipped"
	sceneGroupPruned      = "bitmap_order_cpart_group_pruned"
	sceneStreamPivot      = "bitmap_order_stream_pivot"
)

// orderCol is one ORDER BY column of an orderScan, in the direction of the
// walk.
type orderCol struct {
	spec       bitmapIndexSpec
	valKind    tablekey.ValueKind
	desc       bool
	nullsFirst bool
	src        catalog.ReadSource
}

// keyPlace is the place of <col> in the primary key.
type keyPlace uint8

const (
	// keyNone is a <col> that is not a column of the primary key.
	keyNone keyPlace = iota
	// keyLeads is a <col> that is the first column of the primary key, or
	// the first after the tenant column: the rows of one value of <col> are
	// one range of table_row.
	keyLeads
	// keyInner is a <col> that is a later column of the primary key.
	keyInner
)

// keyPlaceOf returns the place of the column col in the primary key of t,
// and the values of the columns of the primary key before it when it leads
// the key: those of the tenant column.
func keyPlaceOf(t Table, col catalog.ColumnID) (keyPlace, []types.Value, error) {
	def := t.Def
	if !slices.Contains(def.PrimaryKey.Columns, col) {
		return keyNone, nil, nil
	}
	var lead []types.Value
	for _, id := range def.PrimaryKey.Columns {
		switch {
		case id == col:
			return keyLeads, lead, nil
		case def.HasTenant() && id == def.TenantColumn:
			v, err := t.tenantValue()
			if err != nil {
				return keyNone, nil, err
			}
			lead = append(lead, v)
		default:
			return keyInner, nil, nil
		}
	}
	return keyNone, nil, nil
}

// orderScan is one scan of ScanBitmapPage.
type orderScan struct {
	tx           ReverseTxn
	acct         *account.Statement
	t            Table
	opts         BitmapPageOptions
	kt           keyspace.Tenant
	tableID      uint64
	rowPrefix    []byte
	fwdPrefix    []byte
	fwdPrefixLen int
	cols         []orderCol
	pkDesc       bool
	// key is the place of <col> in the primary key, and keyLead the values
	// of the columns of the primary key before it when it leads the key.
	key       keyPlace
	keyLead   []types.Value
	scanLimit int64
	phases    []bitmapPagePhase
	// bEnc is the encoded boundary value of <col>, bThen those of ThenBy,
	// and bPK the encoded primary key of the boundary. bEnc is nil when the
	// boundary skips its value of <col>.
	bEnc        []byte
	bThen       [][]byte
	bPK         []byte
	whereBM     *bitmap.RoaringBitmap
	probes      []*lazyLinkProbe
	extraBM     *BitmapEvalResult
	extraNullBM *bitmap.RoaringBitmap
	cover       *bitmapCover
	byRowID     bool
	fn          func(row Row, size int) (PageAction, error)
	res         BitmapPageResult
	mode        PageAction
	// units counts the units that counted their bytes, and rows the rows
	// passed to fn.
	units int
	rows  uint64
	// then holds the rows of the values of <col> whose ORDER BY columns
	// after <col> the scan read from their 0x01 entries, which finish
	// records as one reverse bitmap read of each index, and thenScope holds
	// its memory.
	then      *bitmap.RoaringBitmap
	thenScope *account.Statement
	// lastKey and lastVal hold the last row of a walk of table_row that is
	// not in its value of <col>, when it is the last unit, and lastOrder the
	// value of <col>.
	lastKey, lastVal []byte
	lastOrder        types.Value
	// used is the highest row ID that the tenant has used, once hasUsed is
	// true.
	used    uint64
	hasUsed bool
	// walked holds the candidates of WHERE in the 0x00 entries of <col>
	// that the walk read, while it can pivot to CandidateTopK, and probed
	// counts those entries. rest holds the other candidates once it
	// pivoted. walkScope holds their memory.
	walked    *bitmap.RoaringBitmap
	rest      *bitmap.RoaringBitmap
	walkScope *account.Statement
	probed    int
}

func newOrderScan(tx ReverseTxn, acct *account.Statement, t Table, opts BitmapPageOptions, whereBM *bitmap.RoaringBitmap, probes []*lazyLinkProbe, initial int64, fn func(row Row, size int) (PageAction, error)) (*orderScan, error) {
	if opts.ExtraNullWhere != nil && len(opts.ThenBy) > 0 {
		return nil, fmt.Errorf("bitmap page scan on table %d: a scan with ExtraNullWhere orders by one index", t.Def.ID)
	}
	kt, err := keyTenant(t.Def, t.Tenant)
	if err != nil {
		return nil, err
	}
	s := &orderScan{tx: tx, acct: acct, t: t, opts: opts, kt: kt, tableID: uint64(t.Def.ID), whereBM: whereBM, probes: probes, fn: fn, mode: PageContinue}
	s.res.ScannedBytes = initial
	col := func(id uint32, desc, nullsFirst bool, src catalog.ReadSource) error {
		spec, err := bitmapIndexByID(t.Def, id)
		if err != nil {
			return err
		}
		if spec.isArray {
			return fmt.Errorf("bitmap page scan on table %d: index %s is an Array column", t.Def.ID, spec.what)
		}
		valKind, ok := keyKinds[spec.colType.ValueType().Kind()]
		if !ok {
			return fmt.Errorf("bitmap page scan on table %d: unsupported column type %s", t.Def.ID, spec.colType)
		}
		if opts.Reverse {
			desc, nullsFirst = !desc, !nullsFirst
		}
		s.cols = append(s.cols, orderCol{spec: spec, valKind: valKind, desc: desc, nullsFirst: nullsFirst, src: src})
		return nil
	}
	if err := col(opts.OrderIndexID, opts.Desc, opts.NullsFirst, opts.OrderSource); err != nil {
		return nil, err
	}
	for _, oc := range opts.ThenBy {
		if err := col(oc.Key.ID, oc.Desc, oc.NullsFirst, oc.Source); err != nil {
			return nil, err
		}
	}
	s.pkDesc = opts.PKDesc != opts.Reverse
	if s.key, s.keyLead, err = keyPlaceOf(t, t.Def.Columns[s.cols[0].spec.colPos].ID); err != nil {
		return nil, err
	}
	if s.rowPrefix, err = tablekey.TableRowPrefix(ids.ObjectID(s.tableID), kt); err != nil {
		return nil, err
	}
	fwdPrefix, err := tablekey.IndexEntryPrefix(ids.ObjectID(s.tableID), s.cols[0].spec.id, kt)
	if err != nil {
		return nil, err
	}
	s.fwdPrefix = append(fwdPrefix, 0x00) // the mark of a forward entry
	s.fwdPrefixLen = len(s.fwdPrefix)
	s.scanLimit = opts.ScanLimit
	if s.scanLimit == 0 {
		s.scanLimit = pageScanLimit()
	}
	if s.phases, s.bEnc, s.bPK, err = buildBitmapPagePhases(t, ids.ObjectID(s.tableID), s.cols[0].spec, kt, s.cols[0].desc, s.cols[0].nullsFirst, opts); err != nil {
		return nil, err
	}
	if b := opts.Boundary; b != nil && !b.SkipOrderValue && len(opts.ThenBy) > 0 {
		if len(b.ThenValues) != len(opts.ThenBy) {
			return nil, invalidPageBoundary()
		}
		for i, v := range b.ThenValues {
			enc, err := encodedValue(s.cols[i+1].spec, v)
			if err != nil {
				return nil, invalidPageBoundary()
			}
			s.bThen = append(s.bThen, enc)
		}
	}
	if len(probes) == 0 && opts.ExtraNullWhere == nil {
		given := make([]uint32, len(s.cols))
		for i, c := range s.cols {
			given[i] = uint32(c.spec.id)
		}
		if s.cover, err = newBitmapCover(t, kt, opts.Columns, opts.Where, given); err != nil {
			return nil, err
		}
	}
	s.byRowID = s.cover != nil && !s.cover.pk && opts.Boundary == nil && len(s.cols) == 1
	if opts.ExtraNullWhere != nil {
		res, err := EvalBitmap(tx, acct, t, opts.ExtraNullWhere)
		if err != nil {
			return nil, err
		}
		s.extraBM = res
		s.res.ScannedBytes += res.ScannedBytes
		if !res.Rows.IsEmpty() {
			s.extraNullBM = res.Rows
		}
	}
	return s, nil
}

// encodedValue returns the encoding of the value v of the column of spec in
// its bitmap index.
func encodedValue(spec bitmapIndexSpec, v types.Value) ([]byte, error) {
	if v.IsNull() {
		return bitmapNullEncoded, nil
	}
	if !keyHolds(spec.colType, v) {
		return nil, fmt.Errorf("the index %s holds no such value of its type %s", spec.what, spec.colType)
	}
	kv, err := keyValue(spec.colType, v)
	if err != nil {
		return nil, err
	}
	return tablekey.EncodeBitmapValue(tablekey.BitmapOf(kv))
}

func (s *orderScan) release() {
	if s.extraBM != nil {
		s.extraBM.Release()
	}
	if s.walkScope != nil {
		s.walkScope.Release()
	}
	if s.thenScope != nil {
		s.thenScope.Release()
	}
}

// run reads the page in the way that orderScan says.
func (s *orderScan) run() error {
	if s.whereBM != nil && s.opts.ExtraNullWhere == nil {
		if s.whereBM.IsEmpty() {
			return nil
		}
		top, err := s.candidateTopK()
		if err != nil {
			return err
		}
		if top {
			return s.topK(s.whereBM, nil)
		}
		if s.opts.Want > 0 {
			s.walked, s.walkScope = bitmap.NewRoaring(), s.acct.Scope()
		}
	}
	return s.forward()
}

// walk adds the candidates g of WHERE in an entry that the walk read to
// walked.
func (s *orderScan) walk(g *bitmap.RoaringBitmap) error {
	if s.walked == nil {
		return nil
	}
	before := s.walked.ByteSize()
	s.walked.Or(g)
	if d := s.walked.ByteSize() - before; d > 0 {
		return s.walkScope.Hold(int(d))
	}
	return nil
}

// pivot ends the walk w at the last value of <col> that it read, through
// errPivot, when it read OrderStreamProbeLimit entries or more, and the
// record of the span that the walk read and of the reverse bitmap reads of
// the rest of the candidates fits what the transaction can still record.
// The scan then passes the rest by CandidateTopK. Otherwise the walk goes
// on, and does not pivot later.
func (s *orderScan) pivot(w *phaseWalk) error {
	if s.walked == nil || s.probed < OrderStreamProbeLimit() {
		return nil
	}
	rest := s.whereBM.Clone()
	rest.AndNot(s.walked)
	enc := rest.Clone()
	enc.RunOptimize()
	// The walk records the span up to the end of its last value.
	marked := *w
	if err := marked.mark(s, w.lastEnc); err != nil {
		return err
	}
	var size int64
	if lower, upper, ok := marked.stoppedSpan(); ok {
		size += account.RangeReadSize(lower, upper)
	}
	for _, c := range s.cols {
		prefix, err := tablekey.BitmapReversePrefix(ids.ObjectID(s.tableID), c.spec.id, s.kt)
		if err != nil {
			return err
		}
		size += account.ReverseBitmapReadSize(prefix, enc.EncodedLen())
	}
	if size > s.tx.RemainingReadRecord() {
		s.walked = nil
		return nil
	}
	if err := s.walkScope.Hold(int(rest.ByteSize())); err != nil {
		return err
	}
	testport.Scene(sceneStreamPivot)
	if err := w.mark(s, w.lastEnc); err != nil {
		return err
	}
	s.rest, s.walked = rest, nil
	return errPivot
}

// finish records the reverse bitmap reads of the values of <col> that the
// scan ordered by the columns after <col>, and sets the last row of a page
// that a walk of table_row cut off at a row that is not in its value of
// <col>.
func (s *orderScan) finish() error {
	if s.then != nil {
		for _, c := range s.cols[1:] {
			if err := s.tx.RecordReadReverseBitmap(c.src, ids.ObjectID(s.tableID), c.spec.id, s.kt, s.then); err != nil {
				return err
			}
		}
	}
	if !s.res.CutOff || len(s.lastKey) == 0 {
		return nil
	}
	values, _, err := s.t.DecodeRowWithID(s.lastKey, s.lastVal)
	if err != nil {
		return err
	}
	values[s.cols[0].spec.colPos] = s.lastOrder
	s.res.LastScannedRow = values
	return nil
}

// candidateTopK reports whether the scan of the candidates of WHERE takes
// CandidateTopK.
func (s *orderScan) candidateTopK() (bool, error) {
	n := s.whereBM.Cardinality()
	if n <= SmallCandidateLimit() {
		testport.Scene(sceneCandidatesSmall)
		return true, nil
	}
	sparse, err := s.sparse(n)
	if err != nil || !sparse {
		return false, err
	}
	testport.Scene(sceneCandidatesSparse)
	return true, nil
}

// sparse reports whether n candidates are fewer than one in
// SparseOrderDenom of the row IDs that the tenant has used.
func (s *orderScan) sparse(n uint64) (bool, error) {
	used, err := s.usedRowIDs()
	if err != nil || used == 0 {
		return false, err
	}
	return n <= (used-1)/SparseOrderDenom, nil
}

// usedRowIDs returns the highest row ID that the tenant has used, in the
// state of the transaction. It records no read: the choice of the way of
// the scan does not change its rows.
func (s *orderScan) usedRowIDs() (uint64, error) {
	if s.hasUsed {
		return s.used, nil
	}
	key, err := tablekey.RowIdCounterKey(ids.ObjectID(s.tableID), s.kt)
	if err != nil {
		return 0, err
	}
	value, found, err := s.tx.Lookup(key)
	if err != nil {
		return 0, err
	}
	if found {
		if s.used, err = DecodeRowIDCounter(value); err != nil {
			return 0, err
		}
	}
	s.hasUsed = true
	return s.used, nil
}

// orderGroup is the rows of one value of <col> that a walk of the 0x00
// entries passes.
type orderGroup struct {
	s        *orderScan
	w        *phaseWalk
	encVal   []byte
	orderVal types.Value
	isNull   bool
	bm       *bitmap.RoaringBitmap
	// bytes is the bytes of the 0x00 entries of the value, and skipped the
	// bytes of the row_id_map entries of its rows before the boundary.
	bytes, skipped int64
	charged        bool
	scope          *account.Statement
}

// addChunk adds the rows of the 0x00 chunk val to g, as WHERE and the extra
// NULL rows keep them.
func (g *orderGroup) addChunk(chunkID uint64, val []byte) error {
	s := g.s
	ch, err := bitmap.DecodeChunk(val)
	if err != nil {
		return err
	}
	before := g.bm.ByteSize()
	if s.whereBM == nil && (g.isNull || s.extraNullBM == nil) {
		g.bm.AddDecodedChunk(chunkID, &ch)
		return g.hold(before)
	}
	ch.ForEach(func(off uint16) bool {
		rid := tablekey.BitmapRowID(ids.ChunkID(chunkID), off)
		if s.whereBM != nil && !s.whereBM.Contains(uint64(rid)) {
			return true
		}
		if !g.isNull && s.extraNullBM != nil && s.extraNullBM.Contains(uint64(rid)) {
			return true
		}
		g.bm.Add(uint64(rid))
		return true
	})
	return g.hold(before)
}

// hold charges the growth of the bitmap of g since it had the size before.
func (g *orderGroup) hold(before int64) error {
	if d := g.bm.ByteSize() - before; d > 0 {
		return g.scope.Hold(int(d))
	}
	return nil
}

// mark extends the span that the walk records to the value of g.
func (g *orderGroup) mark() error {
	if g.w == nil {
		return nil
	}
	return g.w.mark(g.s, g.encVal)
}

// process passes the rows of the value g of <col> in the order of the rest
// of ORDER BY, as orderScan says.
func (s *orderScan) process(g *orderGroup) error {
	defer g.scope.Release()
	if err := s.walk(g.bm); err != nil {
		return err
	}
	if s.scanLimit > 0 && s.units > 0 && s.res.ScannedBytes+g.bytes > s.scanLimit {
		s.res.HasMore, s.res.CutOff = true, true
		return errPageStop
	}
	if g.isNull && s.extraNullBM != nil {
		before := g.bm.ByteSize()
		s.extraNullBM.ForEach(func(rid uint64) bool {
			if s.whereBM == nil || s.whereBM.Contains(rid) {
				g.bm.Add(rid)
			}
			return true
		})
		if err := g.hold(before); err != nil {
			return err
		}
	}
	if g.bm.IsEmpty() {
		return s.emptyGroup(g)
	}
	switch {
	case len(s.cols) > 1:
		return s.topK(g.bm, g)
	case s.byRowID:
		return s.groupByRowID(g)
	case s.opts.ExtraNullWhere != nil || g.bm.Cardinality() <= SmallCandidateLimit():
		return s.sortGroup(g)
	case s.key == keyInner && s.scanLimit > 0:
		return s.topK(g.bm, g)
	}
	if s.opts.Want > 0 {
		sparse, err := s.sparse(g.bm.Cardinality())
		if err != nil {
			return err
		}
		if sparse {
			return s.topK(g.bm, g)
		}
	}
	return s.walkGroupPK(g)
}

// emptyGroup counts the value g of <col>, which has no row past the
// boundary, as one unit.
func (s *orderScan) emptyGroup(g *orderGroup) error {
	if err := g.mark(); err != nil {
		return err
	}
	total := g.bytes + g.skipped
	s.res.ScannedBytes += total
	s.units++
	s.setLast(nil, g)
	return s.acct.Pass(int(total))
}

// setLast makes values, with the value of <col> of g, the last row that the
// scan processed.
func (s *orderScan) setLast(values []types.Value, g *orderGroup) {
	s.lastKey, s.lastVal = s.lastKey[:0], s.lastVal[:0]
	s.res.LastScannedRow = values
	if g != nil {
		s.res.LastScannedOrderValue, s.res.HasLastOrderValue = g.orderVal, true
	}
}

// isBoundary reports whether encVal is the boundary value of <col>.
func (s *orderScan) isBoundary(encVal []byte) bool {
	return s.bEnc != nil && bytes.Equal(encVal, s.bEnc)
}

// pkPasses reports whether the encoded primary key pk is past the boundary.
func (s *orderScan) pkPasses(pk []byte) bool {
	if s.opts.Boundary == nil || s.opts.Boundary.SkipOrderValue {
		return true
	}
	c := bytes.Compare(pk, s.bPK)
	if s.pkDesc {
		c = -c
	}
	if s.opts.Boundary.Inclusive {
		return c >= 0
	}
	return c > 0
}

// lookupPK returns the row_id_map key of the row ID rid and the primary key
// that it holds, without a record of a read.
func (s *orderScan) lookupPK(rid uint64) (mapKey, pk []byte, err error) {
	mapKey, err = tablekey.RowIdMapKey(ids.ObjectID(s.tableID), s.kt, ids.RowID(rid))
	if err != nil {
		return nil, nil, err
	}
	pk, found, err := s.tx.Lookup(mapKey)
	if err != nil {
		return nil, nil, err
	}
	if !found {
		return nil, nil, fmt.Errorf("bitmap page scan on table %d: row ID %d missing from row_id_map", s.t.Def.ID, rid)
	}
	return mapKey, pk, nil
}

// probesPass reports whether the row rid passes every lazy probe, and adds
// the bytes that they read to scanned when it is not nil.
func (s *orderScan) probesPass(rid uint64, scanned *int64) (bool, error) {
	for _, p := range s.probes {
		ok, err := p.probeRowID(s.tx, s.acct, rid, nil, scanned)
		if err != nil || !ok {
			return false, err
		}
	}
	return true, nil
}

// lookaheadAt tells the caller that the page has more rows when the row
// rid of g, or the candidate rid, passes the lazy probes.
func (s *orderScan) lookaheadAt(g *orderGroup, rid uint64) error {
	if ok, err := s.probesPass(rid, nil); err != nil || !ok {
		return err
	}
	return s.lookahead(g)
}

// lookahead tells the caller that the page has more rows: a row of g, or
// a candidate, is past the last row of the page.
func (s *orderScan) lookahead(g *orderGroup) error {
	if g != nil {
		if err := g.mark(); err != nil {
			return err
		}
	}
	s.res.HasMore = true
	return errPageStop
}

// take counts one unit of the bytes n, and the bytes extra of the probes,
// with the bytes of the 0x00 entries of g for its first unit. It stops the
// scan through errPageStop when the unit would pass ScanLimit after another
// unit.
func (s *orderScan) take(g *orderGroup, n, extra int64) error {
	pass := n
	if g != nil && !g.charged {
		pass += g.bytes + g.skipped
	}
	if s.scanLimit > 0 && s.units > 0 && s.res.ScannedBytes+pass+extra > s.scanLimit {
		if g != nil && g.charged {
			if err := g.mark(); err != nil {
				return err
			}
		}
		s.res.HasMore, s.res.CutOff = true, true
		return errPageStop
	}
	if g != nil {
		if err := g.mark(); err != nil {
			return err
		}
		g.charged = true
	}
	s.units++
	s.res.ScannedBytes += pass + extra
	if pass > 0 {
		return s.acct.Pass(int(pass))
	}
	return nil
}

// tableRow returns the key and the value of the row of the primary key pk.
func (s *orderScan) tableRow(rid uint64, pk []byte) (key, value []byte, err error) {
	key = make([]byte, len(s.rowPrefix)+len(pk))
	copy(key, s.rowPrefix)
	copy(key[len(s.rowPrefix):], pk)
	value, found, err := s.tx.Lookup(key)
	if err != nil {
		return nil, nil, err
	}
	if !found {
		return nil, nil, fmt.Errorf("bitmap page scan on table %d: row ID %d points to missing table_row %x", s.t.Def.ID, rid, key)
	}
	return key, value, nil
}

// visit passes the candidate rid, whose row_id_map key is mapKey and whose
// primary key is pk, as one unit: it reads its row, from the keys of the
// scan when they hold every column that the caller reads, records its
// reads, and passes it to fn. given holds the encoded values of the ORDER BY
// columns of the row. pk and mapKey are nil for a scan that needs no primary
// key.
func (s *orderScan) visit(g *orderGroup, rid uint64, mapKey, pk []byte, given [][]byte) error {
	var mapBytes int64
	if mapKey != nil {
		mapBytes = int64(len(mapKey) + len(pk))
	}
	var probeBytes int64
	if len(s.probes) > 0 {
		ok, err := s.probesPass(rid, &probeBytes)
		if err != nil {
			return err
		}
		if !ok {
			// The row counts its bytes toward ScanLimit, and a scan with no
			// limit does not read it.
			var rowKey, rowVal []byte
			if s.scanLimit > 0 {
				if rowKey, rowVal, err = s.tableRow(rid, pk); err != nil {
					return err
				}
			}
			if err := s.take(g, mapBytes+int64(len(rowKey)+len(rowVal)), probeBytes); err != nil {
				return err
			}
			if err := s.tx.RecordReadKey(s.opts.RowSource, mapKey); err != nil {
				return err
			}
			var values []types.Value
			if rowKey != nil {
				if values, _, err = s.t.DecodeRowWithID(rowKey, rowVal); err != nil {
					return err
				}
			}
			s.setLast(values, g)
			return nil
		}
	}
	var (
		row    Row
		size   int
		rowKey []byte
	)
	if s.cover != nil {
		var err error
		if row, size, err = s.cover.row(s.tx, s.opts.RowSource, rid, pk, given); err != nil {
			return err
		}
	} else {
		key, value, err := s.tableRow(rid, pk)
		if err != nil {
			return err
		}
		rowKey, size = key, len(key)+len(value)
		values, id, err := s.t.DecodeRowWithID(key, value)
		if err != nil {
			return err
		}
		row = Row{Values: values, key: key, rowID: id}
	}
	if err := s.take(g, mapBytes+int64(size), probeBytes); err != nil {
		return err
	}
	if mapKey != nil {
		if err := s.tx.RecordReadKey(s.opts.RowSource, mapKey); err != nil {
			return err
		}
	}
	if rowKey != nil {
		if err := s.tx.RecordReadKey(s.opts.RowSource, rowKey); err != nil {
			return err
		}
	}
	return s.emit(g, row, size)
}

// emit passes the row of g to fn, with the value of <col> of g in the
// values of the row from which the caller resumes.
func (s *orderScan) emit(g *orderGroup, row Row, size int) error {
	values := row.Values
	var cursor []types.Value
	if pos := s.cols[0].spec.colPos; g != nil && (s.opts.ExtraNullWhere == nil || !g.isNull) && !types.Equal(values[pos], g.orderVal) {
		cursor = slices.Clone(values)
		cursor[pos] = g.orderVal
	}
	if cursor != nil {
		s.setLast(cursor, g)
	} else {
		s.setLast(values, g)
	}
	row.cursor = cursor
	s.rows++
	mode, err := s.fn(row, size)
	if err != nil {
		return err
	}
	s.mode = mode
	if mode == PageStop {
		return errPageStop
	}
	return nil
}

// groupByRowID passes the rows of g in the order of their row IDs, from the
// keys of the scan.
func (s *orderScan) groupByRowID(g *orderGroup) error {
	var loopErr error
	g.bm.ForEach(func(rid uint64) bool {
		if s.mode == PageLookahead {
			loopErr = s.lookaheadAt(g, rid)
		} else {
			loopErr = s.visit(g, rid, nil, nil, [][]byte{g.encVal})
		}
		return loopErr == nil
	})
	return loopErr
}

// sortGroup passes the rows of g, at most SmallCandidateLimit, in the order
// of their primary keys from row_id_map, past the boundary.
func (s *orderScan) sortGroup(g *orderGroup) error {
	testport.Scene(sceneGroupSort)
	scope := s.acct.Scope()
	defer scope.Release()
	type tie struct {
		rid        uint64
		mapKey, pk []byte
	}
	ties := make([]tie, 0, min(g.bm.Cardinality(), 1024))
	needPK := s.isBoundary(g.encVal)
	var loopErr error
	g.bm.ForEach(func(rid uint64) bool {
		if loopErr = s.acct.Pass(0); loopErr != nil {
			return false
		}
		mapKey, pk, err := s.lookupPK(rid)
		if err != nil {
			loopErr = err
			return false
		}
		if needPK && !s.pkPasses(pk) {
			g.skipped += int64(len(mapKey) + len(pk))
			return true
		}
		if err := scope.Hold(account.BitmapOrderEntryOverhead + len(mapKey) + len(pk)); err != nil {
			loopErr = err
			return false
		}
		ties = append(ties, tie{rid: rid, mapKey: mapKey, pk: bytes.Clone(pk)})
		return true
	})
	if loopErr != nil {
		return loopErr
	}
	if len(ties) == 0 {
		return s.emptyGroup(g)
	}
	slices.SortFunc(ties, func(a, b tie) int {
		c := bytes.Compare(a.pk, b.pk)
		if s.pkDesc {
			return -c
		}
		return c
	})
	for _, tie := range ties {
		var err error
		if s.mode == PageLookahead {
			err = s.lookaheadAt(g, tie.rid)
		} else {
			err = s.visit(g, tie.rid, tie.mapKey, tie.pk, [][]byte{g.encVal})
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// walkGroupPK passes the rows of g, more than SmallCandidateLimit, by a walk
// of table_row in the order of the primary key from the boundary: of the
// range of the value of g when <col> leads the primary key, and of the whole
// table otherwise. Each row that the walk visits is one unit. It records the
// key of each row of g that it visits, and of no other row.
func (s *orderScan) walkGroupPK(g *orderGroup) error {
	testport.Scene(sceneGroupPKWalk)
	var span keyspace.Span
	var err error
	if s.key == keyLeads {
		span, err = s.t.keySpan(append(slices.Clip(s.keyLead), g.orderVal))
	} else {
		span, err = tablekey.TableRowSpan(ids.ObjectID(s.tableID), s.kt.Scope())
	}
	if err != nil {
		return err
	}
	lo, hi := span.Start, span.End
	if s.isBoundary(g.encVal) && s.bPK != nil {
		key := append(slices.Clip(s.rowPrefix), s.bPK...)
		incl := s.opts.Boundary.Inclusive
		var from, to []byte
		switch {
		case !s.pkDesc && incl:
			from = key
		case !s.pkDesc:
			from = keyAfter(key)
		case incl:
			to = keyAfter(key)
		default:
			to = key
		}
		if from != nil && bytes.Compare(from, lo) > 0 {
			lo = from
		}
		if to != nil && bytes.Compare(to, hi) < 0 {
			hi = to
		}
	}
	visit := func(key, value []byte) error {
		rid, _, err := decodeRowIDPrefix(s.t.Def.ID, value)
		if err != nil {
			return err
		}
		member := g.bm.Contains(rid)
		if s.mode == PageLookahead {
			if !member {
				return nil
			}
			return s.lookaheadAt(g, rid)
		}
		size := int64(len(key) + len(value))
		if !member {
			if err := s.take(g, size, 0); err != nil {
				return err
			}
			s.setLast(nil, g)
			s.lastKey = append(s.lastKey, key...)
			s.lastVal = append(s.lastVal, value...)
			s.lastOrder = g.orderVal
			return nil
		}
		var probeBytes int64
		ok, err := s.probesPass(rid, &probeBytes)
		if err != nil {
			return err
		}
		if err := s.take(g, size, probeBytes); err != nil {
			return err
		}
		if err := s.tx.RecordReadKey(s.opts.RowSource, key); err != nil {
			return err
		}
		values, id, err := s.t.DecodeRowWithID(key, value)
		if err != nil {
			return err
		}
		if !ok {
			s.setLast(values, g)
			return nil
		}
		return s.emit(g, Row{Values: values, key: bytes.Clone(key), rowID: id}, int(size))
	}
	if s.pkDesc {
		err = s.tx.LookupRangeReverse(lo, hi, visit)
	} else {
		err = s.tx.LookupRange(lo, hi, visit)
	}
	if err != nil {
		return err
	}
	if !g.charged {
		return s.emptyGroup(g)
	}
	return nil
}

// recordThen adds the candidates bm of one value of <col> to the rows whose
// ORDER BY columns after <col> the scan reads, which finish records once:
// a record for each value would merge a growing bitmap again and again.
func (s *orderScan) recordThen(bm *bitmap.RoaringBitmap) error {
	if s.then == nil {
		s.then, s.thenScope = bitmap.NewRoaring(), s.acct.Scope()
	}
	before := s.then.ByteSize()
	s.then.Or(bm)
	if d := s.then.ByteSize() - before; d > 0 {
		return s.thenScope.Hold(int(d))
	}
	return nil
}
