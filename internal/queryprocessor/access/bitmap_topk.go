package access

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// topEntry is one candidate of CandidateTopK: its row ID, the encoded values
// of the ORDER BY columns that it orders by, and, for a candidate that it
// passes, its row_id_map key and its primary key.
type topEntry struct {
	rid    ids.RowID
	vals   [][]byte
	size   int
	mapKey []byte
	pk     []byte
}

// topSel is the candidates that one selection of CandidateTopK keeps, in the
// order of ORDER BY. full is true when it kept as many as it could hold, so
// more candidates can follow them.
type topSel struct {
	out   []topEntry
	full  bool
	scope *account.Statement
	// largest is the largest size of a candidate that the heap charged.
	largest int
}

func (t *topSel) release() { t.scope.Release() }

// topK passes the candidates bm in the order of the ORDER BY columns, or of
// those after <col> for the rows of the value g of <col>, and then of the
// primary key, past the boundary. It selects the first candidates in a
// bounded heap, passes them, and, when the caller dropped some of them and
// the heap was full, selects the next ones after the last that it passed.
func (s *orderScan) topK(bm *bitmap.RoaringBitmap, g *orderGroup) error {
	switch {
	case g != nil && len(s.cols) == 1:
		testport.Scene(sceneGroupPKTopK)
	case g != nil:
		testport.Scene(sceneGroupTopK)
		if err := s.recordThen(bm); err != nil {
			return err
		}
	default:
		for _, c := range s.cols {
			if err := s.tx.RecordReadReverseBitmap(c.src, s.tableID, c.spec.id, s.kt, bm); err != nil {
				return err
			}
		}
	}
	residual := s.opts.Residual || len(s.probes) > 0
	var (
		after *topEntry
		// grown is the capacity of the next selection of a scan whose
		// caller can drop the rows that it passes.
		grown = min(s.opts.Want, uint64(maxCapacity))
	)
	for {
		capacity := 0
		switch {
		case s.mode == PageLookahead && len(s.probes) == 0:
			capacity = 1
		case s.opts.Want == 0 || residual && bm.Cardinality() <= SmallCandidateLimit():
		case residual:
			capacity = int(grown)
		default:
			capacity = int(min(s.opts.Want-min(s.rows, s.opts.Want-1), uint64(maxCapacity)))
		}
		sel, err := s.selectTop(bm, g, capacity, after)
		if err != nil {
			return err
		}
		next := sel.grow(grown)
		err = s.passTop(g, sel.out)
		if err == nil && sel.full {
			last := sel.out[len(sel.out)-1]
			after = &last
		}
		full := sel.full
		sel.release()
		if err != nil {
			return err
		}
		if !full {
			break
		}
		grown = next
	}
	if g != nil && !g.charged {
		return s.emptyGroup(g.groupHeader)
	}
	return nil
}

// maxCapacity bounds the heap of a selection whose Want does not fit an int.
const maxCapacity = 1 << 30

// grow returns the capacity of the selection after t, whose capacity was
// capacity, for a caller that can drop the rows that it passes: twice
// capacity, so that the selections of the scan read the candidates a number
// of times that grows with the logarithm of their count, rather than with
// the count. The heap of the next selection charges the largest sizes of
// candidates that came after the candidates of t, and no candidate after
// them is larger than the largest that t charged. So the next capacity
// stays at or below half of what the statement can still hold for heaps of
// that size, and at or above capacity. The capacity depends only on the
// candidates, so each replica reads alike.
func (t *topSel) grow(capacity uint64) uint64 {
	next := min(2*capacity, uint64(maxCapacity))
	if t.largest > 0 {
		next = min(next, max(capacity, uint64(t.scope.Available()/2/int64(t.largest))))
	}
	return next
}

// passTop passes the selected candidates out, in their order.
func (s *orderScan) passTop(g *orderGroup, out []topEntry) error {
	for _, e := range out {
		if s.mode == PageLookahead {
			if err := s.lookaheadAt(g, e.rid); err != nil {
				return err
			}
			continue
		}
		given := e.vals
		if g != nil {
			given = append([][]byte{g.encVal}, e.vals...)
		}
		if err := s.visit(g, e.rid, e.mapKey, e.pk, given); err != nil {
			return err
		}
	}
	return nil
}

// selector selects the first candidates of CandidateTopK in a bounded heap.
type selector struct {
	s     *orderScan
	g     *orderGroup
	cols  []orderCol
	after *topEntry
	// capacity bounds heap, which holds the worst kept candidate at its
	// root, or is 0 for no bound.
	capacity int
	heap     []topEntry
	// sizes holds the capacity largest sizes of the candidates kept, in a
	// min-heap, and charged their sum, which scope holds.
	sizes   []int
	charged int
	scope   *account.Statement
	// fixed is true when every value of cols has a fixed width, so each
	// candidate has the same size.
	fixed bool
	err   error
	// rawAfter is the value of after on the first column of cols, and
	// rawWorst holds the cached value of the worst candidate of a full heap
	// (outer None before computation, inner None when no raw key exists), for
	// the comparisons of rawSkips.
	rawAfter opt.Val[rawKey]
	rawWorst opt.Val[opt.Val[rawKey]]
}

// selectTop selects the first candidates of bm past the boundary and after,
// at most capacity of them, or every one for 0, with their primary keys.
func (s *orderScan) selectTop(bm *bitmap.RoaringBitmap, g *orderGroup, capacity int, after *topEntry) (*topSel, error) {
	first := 0
	if g != nil {
		first = 1
	}
	sel := &selector{s: s, g: g, cols: s.cols[first:], after: after, capacity: capacity, scope: s.acct.Scope(), fixed: true}
	for _, c := range sel.cols {
		if _, ok := fixedWidth(c.spec.colType); !ok {
			sel.fixed = false
		}
	}
	if after != nil && len(sel.cols) > 0 {
		if rk, ok := rawKeyOf(sel.cols[0], after.vals[0]); ok {
			sel.rawAfter = opt.Some(rk)
		}
	}
	out, err := sel.run(bm)
	if err != nil {
		sel.scope.Release()
		return nil, err
	}
	return &topSel{out: out, full: capacity > 0 && len(out) == capacity, scope: sel.scope, largest: slices.Max(append([]int{0}, sel.sizes...))}, nil
}

func (sel *selector) run(bm *bitmap.RoaringBitmap) ([]topEntry, error) {
	s := sel.s
	kv := bm
	if s.opts.Columnar != nil && !s.t.Def.Shared && len(sel.cols) > 0 && bm.Cardinality() > SmallCandidateLimit() {
		var err error
		if kv, err = sel.files(bm); err != nil {
			return nil, err
		}
	}
	if err := sel.kvCandidates(kv); err != nil {
		return nil, err
	}
	out := sel.heap
	sel.heap = nil
	for i := range out {
		e := &out[i]
		if e.pk != nil {
			// The heap holds the primary key, and charged it.
			mapKey, err := tablekey.RowIdMapKey(s.tableID, s.kt, e.rid)
			if err != nil {
				return nil, err
			}
			if err := sel.scope.Hold(len(mapKey)); err != nil {
				return nil, err
			}
			e.mapKey = mapKey
			continue
		}
		mapKey, pk, err := s.lookupPK(e.rid)
		if err != nil {
			return nil, err
		}
		if err := sel.scope.Hold(len(mapKey) + len(pk)); err != nil {
			return nil, err
		}
		e.mapKey, e.pk = mapKey, bytes.Clone(pk)
	}
	slices.SortFunc(out, func(a, b topEntry) int {
		if c := sel.cmpVals(a.vals, b.vals); c != 0 {
			return c
		}
		return s.cmpPK(a.pk, b.pk)
	})
	return out, nil
}

// kvCandidates considers the candidates kv, in the order of their row IDs,
// with the values of the columns of sel from their 0x01 entries. It reads
// the entries of each column through one cursor, which moves forward as the
// row IDs grow.
func (sel *selector) kvCandidates(kv *bitmap.RoaringBitmap) (err error) {
	s := sel.s
	if kv.IsEmpty() {
		return nil
	}
	curs := make([]*reverseCursor, 0, len(sel.cols))
	defer func() {
		for _, rc := range curs {
			if cerr := rc.close(); cerr != nil && err == nil {
				err = cerr
			}
		}
	}()
	for _, c := range sel.cols {
		rc, err := openReverseCursor(s.tx, s.t.Def.ID, c.spec, s.kt)
		if err != nil {
			return err
		}
		curs = append(curs, rc)
	}
	var loopErr error
	kv.ForEach(func(raw uint64) bool {
		if loopErr = s.acct.Pass(0); loopErr != nil {
			return false
		}
		rid := ids.RowID(raw)
		vals := make([][]byte, len(sel.cols))
		for i, rc := range curs {
			if vals[i], _, loopErr = rc.value(rid); loopErr != nil {
				return false
			}
		}
		loopErr = sel.consider(rid, vals)
		return loopErr == nil
	})
	return loopErr
}

// reverseCursor reads the 0x01 entries of one index for row IDs in
// increasing order, through one cursor of the transaction, without a record
// of a read.
type reverseCursor struct {
	cur     txn.ReadCursor
	tableID catalog.ObjectID
	spec    bitmapIndexSpec
	kt      keyspace.Tenant
}

// openReverseCursor returns a reverseCursor of the index spec of the table
// tableID and the tenant kt. The caller closes it.
func openReverseCursor(tx Reader, tableID catalog.ObjectID, spec bitmapIndexSpec, kt keyspace.Tenant) (*reverseCursor, error) {
	cur, err := tx.Cursor()
	if err != nil {
		return nil, err
	}
	return &reverseCursor{cur: cur, tableID: tableID, spec: spec, kt: kt}, nil
}

func (rc *reverseCursor) close() error { return rc.cur.Close() }

// value returns the encoded value of the row rid from its 0x01 entry, and
// the bytes of the key and the value of the entry. rid is larger than the
// row ID of the call before.
func (rc *reverseCursor) value(rid ids.RowID) (enc []byte, n int, err error) {
	key, err := tablekey.BitmapReverseKey(rc.tableID, rc.spec.id, rc.kt, rid)
	if err != nil {
		return nil, 0, err
	}
	found := false
	err = rc.cur.LookupRange(key, keyAfter(key), func(_, v []byte) error {
		enc, found = bytes.Clone(v), true
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	if !found {
		return nil, 0, missingReverse(rc.tableID, rc.spec, rid)
	}
	return enc, len(key) + len(enc), nil
}

// missingReverse is the error of a candidate rid with no 0x01 entry in the
// index spec of the table tableID.
func missingReverse(tableID catalog.ObjectID, spec bitmapIndexSpec, rid ids.RowID) error {
	return fmt.Errorf("the row ID %d of the table %d has no 0x01 entry in the index %s", rid, tableID, spec.what)
}

// reverseValue returns the encoded value of the column c of the row rid from
// its 0x01 entry, without a record of a read: the scan records the reverse
// bitmap read of the candidates.
func (s *orderScan) reverseValue(c orderCol, rid ids.RowID) ([]byte, error) {
	key, err := tablekey.BitmapReverseKey(ids.ObjectID(s.tableID), c.spec.id, s.kt, rid)
	if err != nil {
		return nil, err
	}
	val, found, err := s.tx.Lookup(key)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, missingReverse(s.t.Def.ID, c.spec, rid)
	}
	return bytes.Clone(val), nil
}

// cmpPK compares two encoded primary keys in the order of the scan.
func (s *orderScan) cmpPK(a, b []byte) int {
	c := bytes.Compare(a, b)
	if s.pkDesc {
		return -c
	}
	return c
}

// cmpVals compares the encoded values a and b of the columns of sel.
func (sel *selector) cmpVals(a, b [][]byte) int {
	for i, c := range sel.cols {
		if r := compareEncodedBitmapValues(a[i], b[i], c.desc, c.nullsFirst); r != 0 {
			return r
		}
	}
	return 0
}

// pkOf returns the primary key of e, from row_id_map when e has none.
func (sel *selector) pkOf(e *topEntry) []byte {
	if e.pk != nil {
		return e.pk
	}
	_, pk, err := sel.s.lookupPK(e.rid)
	if err != nil && sel.err == nil {
		sel.err = err
	}
	return pk
}

// cmp compares the candidates a and b in the order of the scan.
func (sel *selector) cmp(a, b *topEntry) int {
	if c := sel.cmpVals(a.vals, b.vals); c != 0 {
		return c
	}
	return sel.s.cmpPK(sel.pkOf(a), sel.pkOf(b))
}

// passes reports whether the candidate e is past the boundary and after.
func (sel *selector) passes(e *topEntry) bool {
	s := sel.s
	var bvals [][]byte
	bounded := false
	switch {
	case sel.g == nil:
		if !s.inPhases(e.vals[0]) {
			return false
		}
		if s.isBoundary(e.vals[0]) {
			bvals, bounded = append([][]byte{e.vals[0]}, s.bThen...), true
		}
	case s.isBoundary(sel.g.encVal):
		bvals, bounded = s.bThen, true
	}
	if bounded {
		c := sel.cmpVals(e.vals, bvals)
		if c == 0 {
			c = s.cmpPK(sel.pkOf(e), s.bPK)
			if c == 0 && s.opts.Boundary.Inclusive {
				c = 1
			}
		}
		if c <= 0 {
			return false
		}
	}
	return sel.after == nil || sel.cmp(e, sel.after) > 0
}

// inPhases reports whether the encoded value encVal of <col> is in a phase
// of the walk: in the bounds of WHERE on <col>, and not before the boundary.
func (s *orderScan) inPhases(encVal []byte) bool {
	key := append(slices.Clip(s.fwdPrefix), encVal...)
	for _, p := range s.phases {
		if bytes.Compare(key, p.span.Start) >= 0 && (p.span.End == nil || bytes.Compare(key, p.span.End) < 0) {
			return true
		}
	}
	return false
}

// size returns the size that the heap charges for the candidate e: of its
// encoded values, and of its primary key when it holds one.
func (sel *selector) size(e *topEntry) int {
	n := account.BitmapOrderEntryOverhead + len(e.pk)
	for i, c := range sel.cols {
		n += account.BitmapOrderKeyOverhead
		if w, ok := fixedWidth(c.spec.colType); ok {
			n += w
		} else {
			n += len(e.vals[i])
		}
	}
	return n
}

// consider keeps the candidate rid with the encoded values vals when it
// passes and comes before the worst candidate of a full heap. A selection
// of no ORDER BY column orders the candidates by their primary keys alone,
// so the heap holds the primary key of each, rather than read it for each
// comparison.
func (sel *selector) consider(rid ids.RowID, vals [][]byte) error {
	e := topEntry{rid: rid, vals: vals}
	if len(sel.cols) == 0 {
		_, pk, err := sel.s.lookupPK(rid)
		if err != nil {
			return err
		}
		e.pk = bytes.Clone(pk)
	}
	if !sel.passes(&e) {
		return sel.err
	}
	size := sel.size(&e)
	if err := sel.charge(size); err != nil {
		return err
	}
	switch {
	case sel.capacity == 0 || len(sel.heap) < sel.capacity:
		e.size = size
		sel.heap = append(sel.heap, e)
		sel.up(len(sel.heap) - 1)
		sel.rawWorst = opt.None[opt.Val[rawKey]]()
	case sel.cmp(&e, &sel.heap[0]) < 0:
		sel.heap[0] = e
		sel.down(0)
		sel.rawWorst = opt.None[opt.Val[rawKey]]()
	}
	return sel.err
}

// rawKey is a value of the first column of a selection, decoded from its
// encoding in the index, for a comparison with the values that a batch of
// the files holds before the scan encodes them.
type rawKey struct {
	null bool
	v    tablekey.Value
}

// rawKeyOf returns the raw key of the encoded value enc of the column c.
func rawKeyOf(c orderCol, enc []byte) (rawKey, bool) {
	if bytes.Equal(enc, bitmapNullEncoded) {
		return rawKey{null: true}, true
	}
	bv, rest, err := tablekey.DecodeBitmapValue(enc, c.valKind)
	if err != nil || len(rest) != 0 || bv.IsNull() {
		return rawKey{}, false
	}
	return rawKey{v: bv.Value()}, true
}

// rawCmp compares the value of the row i of the Vec v of the column c with
// k, in the order of the scan, as compareEncodedBitmapValues compares their
// encodings. ok is false when v does not hold the value of the row. v holds
// the values of c in the layout of its type, which encodes them in the
// order of these comparisons.
func rawCmp(c orderCol, v *colpart.Vec, i int, k rawKey) (r int, ok bool) {
	null := v.Nulls.Test(i)
	switch {
	case null && k.null:
		return 0, true
	case null || k.null:
		if null == c.nullsFirst {
			return -1, true
		}
		return 1, true
	}
	switch v.Kind {
	case colpart.KindBool:
		r = cmpBool(v.Bools[i], k.v.AsBool())
	case colpart.KindInt64:
		r = cmp.Compare(v.Int64s[i], k.v.AsInt64())
	case colpart.KindUint64:
		r = cmp.Compare(v.Uint64s[i], k.v.AsUint64())
	case colpart.KindFloat64:
		r = cmp.Compare(v.Float64s[i], k.v.AsFloat64())
	case colpart.KindDecimal:
		hi, lo := k.v.AsInt128()
		d := v.Decimals[i]
		if r = cmp.Compare(d.Hi, hi); r == 0 {
			r = cmp.Compare(d.Lo, lo)
		}
	case colpart.KindBytes16:
		b := k.v.AsBytes16()
		r = bytes.Compare(v.Bytes16[i][:], b[:])
	case colpart.KindString:
		if v.Oversized.Test(i) {
			return 0, false
		}
		r = bytes.Compare(v.Strings.At(i), []byte(k.v.AsString()))
	case colpart.KindInvalid:
		return 0, false
	}
	if c.desc {
		r = -r
	}
	return r, true
}

// cmpBool compares two BOOL values: FALSE comes before TRUE.
func cmpBool(a, b bool) int {
	switch {
	case a == b:
		return 0
	case b:
		return -1
	}
	return 1
}

// rawSkips reports whether the row i of the Vec v of the first column of
// sel, from the files, cannot be kept, from its value alone: it comes
// before after, or, when each candidate has the same size, after the worst
// candidate of a full heap. Such a row changes neither the heap nor its
// charge, so the scan skips it before it encodes its values.
func (sel *selector) rawSkips(v *colpart.Vec, i int) bool {
	c := sel.cols[0]
	if after, ok := sel.rawAfter.Get(); ok {
		if r, ok := rawCmp(c, v, i, after); ok && r < 0 {
			return true
		}
	}
	if !sel.fixed || sel.capacity == 0 || len(sel.heap) < sel.capacity {
		return false
	}
	cached, set := sel.rawWorst.Get()
	if !set {
		if rk, ok := rawKeyOf(c, sel.heap[0].vals[0]); ok {
			cached = opt.Some(rk)
		}
		sel.rawWorst = opt.Some(cached)
	}
	worst, ok := cached.Get()
	if !ok {
		return false
	}
	r, ok := rawCmp(c, v, i, worst)
	return ok && r > 0
}

// charge counts the size n of a candidate that passes: the heap charges the
// capacity largest sizes of such candidates, so its charge does not depend
// on the order in which it takes them.
func (sel *selector) charge(n int) error {
	if sel.capacity == 0 || len(sel.sizes) < sel.capacity {
		sel.sizes = append(sel.sizes, n)
		for i := len(sel.sizes) - 1; i > 0; {
			p := (i - 1) / 2
			if sel.sizes[p] <= sel.sizes[i] {
				break
			}
			sel.sizes[p], sel.sizes[i] = sel.sizes[i], sel.sizes[p]
			i = p
		}
		sel.charged += n
		return sel.scope.Hold(n)
	}
	if n <= sel.sizes[0] {
		return nil
	}
	delta := n - sel.sizes[0]
	sel.sizes[0] = n
	for i := 0; ; {
		l, small := 2*i+1, i
		if l < len(sel.sizes) && sel.sizes[l] < sel.sizes[small] {
			small = l
		}
		if r := l + 1; r < len(sel.sizes) && sel.sizes[r] < sel.sizes[small] {
			small = r
		}
		if small == i {
			break
		}
		sel.sizes[i], sel.sizes[small] = sel.sizes[small], sel.sizes[i]
		i = small
	}
	sel.charged += delta
	return sel.scope.Hold(delta)
}

// up and down keep the worst candidate of the heap at its root.
func (sel *selector) up(i int) {
	for i > 0 {
		p := (i - 1) / 2
		if sel.cmp(&sel.heap[p], &sel.heap[i]) >= 0 {
			return
		}
		sel.heap[p], sel.heap[i] = sel.heap[i], sel.heap[p]
		i = p
	}
}

func (sel *selector) down(i int) {
	n := len(sel.heap)
	for {
		l, worst := 2*i+1, i
		if l < n && sel.cmp(&sel.heap[l], &sel.heap[worst]) > 0 {
			worst = l
		}
		if r := l + 1; r < n && sel.cmp(&sel.heap[r], &sel.heap[worst]) > 0 {
			worst = r
		}
		if worst == i {
			return
		}
		sel.heap[i], sel.heap[worst] = sel.heap[worst], sel.heap[i]
		i = worst
	}
}

// fixedWidth returns the width of the encoded values of a column of the
// type t in a bitmap index, when each value that is not NULL has the same
// width.
func fixedWidth(t types.Type) (int, bool) {
	var v types.Value
	switch t.ValueType().Kind() {
	case types.Bool:
		v = types.BoolValue(false)
	case types.Int64:
		v = types.Int64Value(0)
	case types.Uint64:
		v = types.Uint64Value(math.MaxUint64)
	case types.Float64:
		v = types.Float64Value(0)
	case types.UUID:
		v = types.UUIDValue([16]byte{})
	case types.Timestamp, types.Date, types.Interval:
		zero, err := timeValue(t.ValueType(), 0)
		if err != nil {
			return 0, false
		}
		v = zero
	case types.Decimal:
		// Each DECIMAL value of the column is a 128-bit integer at the scale
		// of the column.
		return encodedWidth(tablekey.Int128(0, 0))
	case types.String, types.Bytes, types.JSON, types.Array, types.Struct, types.Map, types.Nominal:
		return 0, false
	}
	kv, err := keyValue(t, v)
	if err != nil {
		return 0, false
	}
	return encodedWidth(kv)
}

// encodedWidth returns the width of the encoding of kv in a bitmap index.
func encodedWidth(kv tablekey.Value) (int, bool) {
	enc, err := tablekey.EncodeBitmapValue(tablekey.BitmapOf(kv))
	if err != nil {
		return 0, false
	}
	return len(enc), true
}

// zoneKey is a value of a column in the bounds of the ZoneMaps: NULL, or the
// encoding of a value that is not NULL.
type zoneKey struct {
	null bool
	v    []byte
}

// zoneCmp compares two keys of the ZoneMaps of the column c in the order of
// the scan.
func zoneCmp(c orderCol, a, b zoneKey) int {
	switch {
	case a.null && b.null:
		return 0
	case a.null || b.null:
		r := 1
		if a.null == c.nullsFirst {
			r = -1
		}
		return r
	}
	r := bytes.Compare(a.v, b.v)
	if c.desc {
		return -r
	}
	return r
}

// zoneEnds returns the first and the last keys of the ZoneMap zm of the
// column c in the order of the scan.
func zoneEnds(c orderCol, zm colpart.ZoneMap) (best, worst zoneKey) {
	var keys []zoneKey
	if zm.NullCount > 0 {
		keys = append(keys, zoneKey{null: true})
	}
	if r, ok := zm.MinMax.Get(); ok {
		keys = append(keys, zoneKey{v: r.Min}, zoneKey{v: r.Max})
	}
	best, worst = keys[0], keys[0]
	for _, k := range keys[1:] {
		if zoneCmp(c, k, best) < 0 {
			best = k
		}
		if zoneCmp(c, k, worst) > 0 {
			worst = k
		}
	}
	return best, worst
}

// zoneOf returns the key of the encoded value enc of the column c in the
// bounds of the ZoneMaps, and false when the ZoneMaps hold no such value.
func zoneOf(c orderCol, enc []byte) (zoneKey, bool) {
	if len(enc) == 1 && enc[0] == bitmapNullEncoded[0] {
		return zoneKey{null: true}, true
	}
	v, err := reverseValue(c.spec, enc)
	if err != nil {
		return zoneKey{}, false
	}
	z, ok := ZoneValue(c.spec.colType, v)
	return zoneKey{v: z}, ok
}

// fileGroup is a Row Group of the files that holds candidates, with the
// first and the last keys of its ZoneMap of the first column of the
// selection.
type fileGroup struct {
	colGroup
	zoned       bool
	best, worst zoneKey
}

// files takes the candidates of bm that the .cpart files of the tenant hold,
// from the files, and returns the other candidates, which the KV Store
// holds: the rows after sealed_row_id, the marked rows, and the rows that
// the transaction wrote. It reads the Row Groups that hold a candidate, in
// the order of the first key of their ZoneMap of the first column of the
// selection, and skips a Row Group whose keys all come before the boundary,
// or, when each candidate has the same size, after the worst candidate of a
// full heap.
func (sel *selector) files(bm *bitmap.RoaringBitmap) (*bitmap.RoaringBitmap, error) {
	s := sel.s
	positions := make([]int, len(sel.cols))
	for i, c := range sel.cols {
		positions[i] = c.spec.colPos
	}
	c := newColScan(s.tx, s.acct, s.t, s.opts.RowSource, &ColumnarScan{Columnar: s.opts.Columnar, Columns: positions})
	for _, pos := range positions {
		if c.kinds[pos] == colpart.KindInvalid {
			return bm, nil
		}
	}
	ct, err := c.openTenant(s.kt)
	if errors.Is(err, errNoProjection) {
		return bm, nil
	}
	if err != nil {
		return nil, err
	}
	inFiles := bitmap.NewRoaring()
	inFiles.AddRange(uint64(ct.purgedUpTo+1), uint64(ct.sealed+1))
	inFiles.AndNot(ct.marks)
	for _, pk := range ct.puts {
		value, found, err := s.tx.Lookup(append(slices.Clip(s.rowPrefix), pk...))
		if err != nil {
			return nil, err
		}
		if !found {
			continue
		}
		r, _, err := decodeRowIDPrefix(s.t.Def.ID, value)
		if err != nil {
			return nil, err
		}
		inFiles.Remove(uint64(r))
	}
	fileBM := bm.Clone()
	fileBM.And(inFiles)
	kv := bm.Clone()
	kv.AndNot(fileBM)

	gs, err := c.groups(ct)
	if err != nil {
		return nil, err
	}
	first := sel.cols[0]
	colID := s.t.Def.Columns[first.spec.colPos].ID
	var groups []fileGroup
	for _, g := range gs {
		if !fileBM.HasAnyInRange(uint64(max(g.sp.MinRowID, ct.purgedUpTo+1)), uint64(min(g.sp.MaxRowID, ct.sealed))) {
			testport.Scene(sceneGroupSkipped)
			continue
		}
		fg := fileGroup{colGroup: g}
		if zm, ok := g.p.ZoneMap(g.rg, colID); ok && (zm.MinMax.IsSome() || zm.NullCount > 0) {
			fg.zoned = true
			fg.best, fg.worst = zoneEnds(first, zm)
		}
		groups = append(groups, fg)
	}
	slices.SortStableFunc(groups, func(a, b fileGroup) int {
		switch {
		case a.zoned && b.zoned:
			return zoneCmp(first, a.best, b.best)
		case a.zoned:
			return 1
		case b.zoned:
			return -1
		}
		return cmp.Compare(a.sp.MinRowID, b.sp.MinRowID)
	})
	low, hasLow := sel.lowZone()
	for _, g := range groups {
		if g.zoned && (hasLow && zoneCmp(first, g.worst, low) < 0 || sel.dominated(g.best)) {
			testport.Scene(sceneGroupPruned)
			continue
		}
		testport.Scene(sceneGroupRead)
		if err := sel.readGroup(c, ct, g.colGroup, fileBM); err != nil {
			return nil, err
		}
	}
	return kv, nil
}

// lowZone returns the key of the first column of the selection before which
// no candidate passes: the value of the boundary on it, when the boundary
// applies to the selection.
func (sel *selector) lowZone() (zoneKey, bool) {
	s := sel.s
	b := s.opts.Boundary
	if b == nil {
		return zoneKey{}, false
	}
	var enc []byte
	switch {
	case sel.g == nil && !b.SkipOrderValue:
		enc = s.bEnc
	case sel.g != nil && s.isBoundary(sel.g.encVal) && len(s.bThen) > 0:
		enc = s.bThen[0]
	}
	if enc == nil {
		return zoneKey{}, false
	}
	return zoneOf(sel.cols[0], enc)
}

// dominated reports whether a Row Group whose first key on the first column
// of the selection is best holds no candidate that comes before the worst
// candidate of a full heap. A Row Group that can tie it is not dominated.
func (sel *selector) dominated(best zoneKey) bool {
	if !sel.fixed || sel.capacity == 0 || len(sel.heap) < sel.capacity {
		return false
	}
	worst, ok := zoneOf(sel.cols[0], sel.heap[0].vals[0])
	return ok && zoneCmp(sel.cols[0], best, worst) > 0
}

// readGroup takes the candidates of fileBM in the Row Group g from the
// files, a batch at a time.
func (sel *selector) readGroup(c *colScan, ct *colTenant, g colGroup, fileBM *bitmap.RoaringBitmap) error {
	s := sel.s
	if err := s.acct.Pass(0); err != nil {
		return err
	}
	reader, err := g.p.RowGroup(g.rg)
	if err != nil {
		return err
	}
	// fileBM holds no row that the transaction put, and no row that it
	// deleted, so only a key that it wrote of another row needs the primary
	// keys of the batch.
	sys := colpart.SysRowIDs
	if len(ct.dirty) > 0 {
		sys |= colpart.SysPKs
	}
	end := int(g.sp.StartRow + g.sp.RowCount)
	for start := int(g.sp.StartRow); start < end; start += colpart.MaxBatchRows {
		n := min(colpart.MaxBatchRows, end-start)
		if err := reader.Read(&c.batch, start, n, c.cols, sys); err != nil {
			return err
		}
		b := &c.batch
		c.cb.bind(ct, b)
		for i := range b.Len {
			rid := b.RowIDs[i]
			if !fileBM.Contains(uint64(rid)) || sys&colpart.SysPKs != 0 && ct.dirty[string(b.PKs.At(i))] {
				continue
			}
			if v, ok := c.cb.Vec(sel.cols[0].spec.colPos); ok && sel.rawSkips(v, i) {
				continue
			}
			vals := make([][]byte, len(sel.cols))
			for j, col := range sel.cols {
				v, err := c.cb.value(col.spec.colPos, i)
				if err != nil {
					return err
				}
				if held, ok := v.Get(); ok {
					vals[j], err = encodedValue(col.spec, held)
				} else {
					vals[j], err = s.reverseValue(col, rid)
				}
				if err != nil {
					return err
				}
			}
			if err := sel.consider(rid, vals); err != nil {
				return err
			}
		}
	}
	return nil
}
