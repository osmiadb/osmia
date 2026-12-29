package commithistory

import (
	"fmt"
	"unsafe"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/keyrange"
)

const (
	// maxPendingRanges caps the number of ranges indexed in one pending segment.
	maxPendingRanges = 512

	segmentBytes        = int64(unsafe.Sizeof(segment{}))
	pendingSegmentBytes = int64(unsafe.Sizeof(pendingSegment{}))
	pendingRecordBytes  = int64(unsafe.Sizeof(pendingRecord{}))
	pendingPointBytes   = int64(unsafe.Sizeof(pendingPoint{}))
	rangeStructBytes    = int64(unsafe.Sizeof(keyrange.Range{}))
	ticketBytes         = int64(unsafe.Sizeof(appliedEntry{}))
)

// appliedWriteSet wraps writeSet with the live deduplicated key-byte count
// maintained for applied segments. Pending segments use pendingWriteSet and
// account for retained bytes per live pendingRecord on pendingSegment.
type appliedWriteSet struct {
	writeSet
	keyBytes int64
}

// pendingWriteSet wraps writeSet with the mutators of pending segments, which
// keep no key-byte count in the write set.
type pendingWriteSet struct {
	writeSet
}

// writeSet indexes deduplicated point keys in an arena-backed pointIndex and
// non-point spans in a keyrange.Tree.
type writeSet struct {
	points pointIndex
	spans  keyrange.Tree
}

func (ws *writeSet) empty() bool {
	return ws.points.count == 0 && ws.spans.Count() == 0
}

func (ws *writeSet) heapBytes() int64 {
	return ws.points.heapBytes + ws.spans.HeapBytes()
}

func (ws *writeSet) hasExactAtLeast(a *chunkedArena, r keyrange.Range, lsn logentry.LSN) bool {
	if r.Empty() {
		return true
	}
	if r.IsPoint() {
		if got, ok := ws.points.lookupLSN(a, r.Lower); ok && got >= lsn {
			return true
		}
	}
	if ws.spans.Count() > 0 {
		if got, ok := ws.spans.LookupLSN(r); ok && got >= lsn {
			return true
		}
	}
	return false
}

// addRange inserts r at lsn into ws, cloning key bytes into pa (points) or sa
// (spans) only when r is newly inserted. Returns the net change in
// ws.keyBytes.
func (ws *appliedWriteSet) addRange(pa *chunkedArena, sa *spanArena, r keyrange.Range, lsn logentry.LSN) int64 {
	if r.Empty() {
		return 0
	}
	if r.IsPoint() {
		delta := ws.addPoint(pa, sa, r.Lower, 0, false, r, lsn)
		ws.keyBytes += delta
		return delta
	}
	if prev, ok := ws.spans.LookupLSN(r); ok {
		if prev < lsn {
			ws.spans.Upsert(r, lsn)
		}
		return 0
	}
	owned := keyrange.Range{
		Lower: sa.cloneOptional(r.Lower),
		Upper: sa.cloneOptional(r.Upper),
	}
	ws.spans.Upsert(owned, lsn)
	n := owned.Size()
	ws.keyBytes += n
	return n
}

// addOwnedRange inserts r whose key bytes already live in pa (at preOff when
// prePoint is true) or sa.
func (ws *pendingWriteSet) addOwnedRange(pa *chunkedArena, sa *spanArena, r keyrange.Range, preOff uint32, prePoint bool, lsn logentry.LSN) {
	if r.Empty() {
		return
	}
	if r.IsPoint() {
		ws.addPoint(pa, sa, r.Lower, preOff, prePoint, r, lsn)
		return
	}
	if prev, ok := ws.spans.LookupLSN(r); ok {
		if prev < lsn {
			ws.spans.Upsert(r, lsn)
		}
		return
	}
	ws.spans.Upsert(r, lsn)
}

func (ws *writeSet) addPoint(pa *chunkedArena, sa *spanArena, key []byte, preOff uint32, preallocated bool, r keyrange.Range, lsn logentry.LSN) int64 {
	if len(key) <= maxPointKeyLen && ws.points.canHoldLSN(lsn) && (preallocated || pa.canAlloc(len(key))) {
		if ws.spans.Count() > 0 {
			if prev, ok := ws.spans.LookupLSN(r); ok {
				if prev < lsn {
					ws.spans.Upsert(r, lsn)
				}
				return 0
			}
		}
		_, found := ws.points.upsert(pa, key, preOff, preallocated, lsn)
		if found {
			return 0
		}
		return int64(len(key))
	}
	// Spill keys exceeding maxPointKeyLen or LSN deltas exceeding uint32 into spans.
	var delta int64
	if prev, ok := ws.points.lookupLSN(pa, key); ok {
		if prev >= lsn {
			return 0
		}
		if ws.points.deleteIfLSN(pa, key, prev) {
			delta -= int64(len(key))
		}
	}
	if prev, ok := ws.spans.LookupLSN(r); ok {
		if prev < lsn {
			ws.spans.Upsert(r, lsn)
		}
		return delta
	}
	owned := r
	if !preallocated {
		owned = keyrange.Range{
			Lower: sa.cloneOptional(r.Lower),
			Upper: sa.cloneOptional(r.Upper),
		}
	}
	ws.spans.Upsert(owned, lsn)
	return delta + owned.Size()
}

// deleteIfLSN removes r only when its stored LSN equals lsn.
func (ws *pendingWriteSet) deleteIfLSN(a *chunkedArena, r keyrange.Range, lsn logentry.LSN) {
	if r.Empty() {
		return
	}
	if r.IsPoint() && ws.points.deleteIfLSN(a, r.Lower, lsn) {
		return
	}
	if ws.spans.Count() > 0 {
		ws.spans.DeleteIfLSN(r, lsn)
	}
}

// supersedeAtMost removes r when its stored LSN is <= maxLSN and returns the
// net change in ws.keyBytes.
func (ws *appliedWriteSet) supersedeAtMost(a *chunkedArena, r keyrange.Range, maxLSN logentry.LSN) int64 {
	if r.Empty() {
		return 0
	}
	var delta int64
	if r.IsPoint() {
		if prev, ok := ws.points.lookupLSN(a, r.Lower); ok && prev <= maxLSN {
			if ws.points.deleteIfLSN(a, r.Lower, prev) {
				delta -= int64(len(r.Lower))
			}
		}
	}
	if ws.spans.Count() > 0 {
		if prev, ok := ws.spans.LookupLSN(r); ok && prev <= maxLSN {
			if ws.spans.DeleteIfLSN(r, prev) {
				delta -= r.Size()
			}
		}
	}
	ws.keyBytes += delta
	return delta
}

func (ws *writeSet) overlapsAfter(a *chunkedArena, r commitrequest.Range, snapshot logentry.LSN) bool {
	return ws.overlapsAfterVisits(a, r, snapshot, nil)
}

func (ws *writeSet) overlapsAfterVisits(a *chunkedArena, r commitrequest.Range, snapshot logentry.LSN, visits *int) bool {
	if r.ReverseRows != nil {
		return ws.reverseOverlapsAfter(a, r, snapshot, visits)
	}
	k := keyrange.Of(r)
	if k.Empty() {
		return false
	}
	if ws.points.overlapsRangeAfter(a, k.Lower, k.Upper, snapshot, visits) {
		return true
	}
	return ws.spans.Count() > 0 && ws.spans.OverlapsAfterVisits(k, snapshot, visits)
}

func (ws *writeSet) reverseOverlapsAfter(a *chunkedArena, r commitrequest.Range, snapshot logentry.LSN, visits *int) bool {
	prefix, rows := r.ReversePrefix, r.ReverseRows
	pt := func(key []byte) bool {
		rowID, ok := tablekey.DecodeBitmapReverseSuffix(key[len(prefix):])
		return ok && rows.Contains(uint64(rowID))
	}
	if ws.points.anyPointInRangeAfter(a, r.Lower, r.Upper, snapshot, pt, visits) {
		return true
	}
	if ws.spans.Count() == 0 {
		return false
	}
	return ws.spans.AnyOverlapAfter(keyrange.Of(r), snapshot, func(w keyrange.Range) bool {
		lo, hi, ok := tablekey.BitmapReverseRowRange(prefix, w.Lower, w.Upper)
		return ok && rows.HasAnyInRange(uint64(lo), uint64(hi))
	}, visits)
}

func (ws *writeSet) checkInvariants(name string, a *chunkedArena) error {
	if err := ws.points.checkInvariants(a); err != nil {
		return fmt.Errorf("%s points: %w", name, err)
	}
	if err := ws.spans.CheckInvariants(); err != nil {
		return fmt.Errorf("%s spans: %w", name, err)
	}
	return nil
}

// storedKeyBytes returns the sum of the key sizes of every point and range in
// ws, counted from the indexes themselves.
func (ws *writeSet) storedKeyBytes() int64 {
	total := ws.points.storedKeyBytes()
	ws.spans.AnyOverlapAfter(keyrange.Range{}, 0, func(r keyrange.Range) bool {
		total += r.Size()
		return false
	}, nil)
	return total
}

func (ws *appliedWriteSet) checkInvariants(name string, a *chunkedArena) error {
	if err := ws.writeSet.checkInvariants(name, a); err != nil {
		return err
	}
	if got := ws.storedKeyBytes(); got != ws.keyBytes {
		return fmt.Errorf("%s keyBytes=%d want %d", name, ws.keyBytes, got)
	}
	return nil
}

// segment stores applied writes spanning up to segSpan monotonic time or
// segBytes of key bytes across conflict, watchOnly, and backfill write sets.
type segment struct {
	arena     chunkedArena
	spanArena spanArena
	conflict  appliedWriteSet
	watchOnly appliedWriteSet
	backfill  appliedWriteSet
	minLSN    logentry.LSN
	maxLSN    logentry.LSN
	firstAt   clock.Mono
	lastAt    clock.Mono
	term      logentry.Term
	keyBytes  int64
}

func (s *segment) empty() bool {
	return s.conflict.empty() && s.watchOnly.empty() && s.backfill.empty()
}

func (s *segment) heapBytes() int64 {
	return s.arena.heapBytes + s.spanArena.heapBytes + s.conflict.heapBytes() + s.watchOnly.heapBytes() + s.backfill.heapBytes()
}

func (s *segment) touch(lsn logentry.LSN, term logentry.Term, now clock.Mono) {
	if s.minLSN == 0 || lsn < s.minLSN {
		s.minLSN = lsn
	}
	if lsn > s.maxLSN {
		s.maxLSN = lsn
	}
	if s.firstAt.IsZero() {
		s.firstAt = now
		s.lastAt = now
	} else if s.lastAt.Before(now) {
		s.lastAt = now
	}
	if term != 0 {
		s.term = term
	}
}

func (s *segment) checkInvariants() error {
	if err := s.conflict.checkInvariants("conflict", &s.arena); err != nil {
		return err
	}
	if err := s.watchOnly.checkInvariants("watchOnly", &s.arena); err != nil {
		return err
	}
	if err := s.backfill.checkInvariants("backfill", &s.arena); err != nil {
		return err
	}
	if got := s.conflict.keyBytes + s.watchOnly.keyBytes + s.backfill.keyBytes; got != s.keyBytes {
		return fmt.Errorf("segment keyBytes=%d want %d", s.keyBytes, got)
	}
	return nil
}

// pendingPoint references a point key inside pendingSegment.arena by offset
// and length so no Go slice pins old arena chunks during growth.
type pendingPoint struct {
	off    uint32
	length uint16
}

type pendingRecord struct {
	lsn      logentry.LSN
	term     logentry.Term
	cpStart  uint32
	cpLen    uint32
	csStart  uint32
	csLen    uint32
	bpStart  uint32
	bpLen    uint32
	bsStart  uint32
	bsLen    uint32
	keyBytes int64
}

// pendingSegment groups unapplied writes of one leader term up to
// maxPendingRanges ranges. records and its flat point/span slices are drained
// from their heads in O(1) per apply with zero per-record slice allocations.
type pendingSegment struct {
	arena          chunkedArena
	spanArena      spanArena
	term           logentry.Term
	maxLSN         logentry.LSN
	firstAt        clock.Mono
	conflict       pendingWriteSet
	backfill       pendingWriteSet
	records        []pendingRecord
	head           int
	conflictPoints []pendingPoint
	conflictPHead  int
	conflictSpans  []keyrange.Range
	conflictSHead  int
	backfillPoints []pendingPoint
	backfillPHead  int
	backfillSpans  []keyrange.Range
	backfillSHead  int
	rangeCount     int
	keyBytes       int64
}

func (ps *pendingSegment) liveCount() int {
	return len(ps.records) - ps.head
}

func (ps *pendingSegment) heapBytes() int64 {
	return ps.arena.heapBytes + ps.spanArena.heapBytes + ps.conflict.heapBytes() + ps.backfill.heapBytes() +
		int64(cap(ps.records))*pendingRecordBytes +
		int64(cap(ps.conflictPoints)+cap(ps.backfillPoints))*pendingPointBytes +
		int64(cap(ps.conflictSpans)+cap(ps.backfillSpans))*rangeStructBytes
}

func (ps *pendingSegment) appendRecord(rec pendingRecord) {
	ps.records = append(ps.records, rec)
	ps.keyBytes += rec.keyBytes
}

func (ps *pendingSegment) popHead() (rec pendingRecord, cPts []pendingPoint, cSpans []keyrange.Range, bPts []pendingPoint, bSpans []keyrange.Range) {
	rec = ps.records[ps.head]
	ps.records[ps.head] = pendingRecord{}
	ps.head++
	ps.keyBytes -= rec.keyBytes
	if rec.cpLen > 0 {
		cPts = ps.conflictPoints[rec.cpStart : rec.cpStart+rec.cpLen]
		ps.conflictPHead += int(rec.cpLen)
	}
	if rec.csLen > 0 {
		cSpans = ps.conflictSpans[rec.csStart : rec.csStart+rec.csLen]
		ps.conflictSHead += int(rec.csLen)
	}
	if rec.bpLen > 0 {
		bPts = ps.backfillPoints[rec.bpStart : rec.bpStart+rec.bpLen]
		ps.backfillPHead += int(rec.bpLen)
	}
	if rec.bsLen > 0 {
		bSpans = ps.backfillSpans[rec.bsStart : rec.bsStart+rec.bsLen]
		ps.backfillSHead += int(rec.bsLen)
	}
	if ps.head >= 64 && ps.head*2 >= len(ps.records) {
		ps.compactRecords()
	}
	return rec, cPts, cSpans, bPts, bSpans
}

func (ps *pendingSegment) compactRecords() {
	live := len(ps.records) - ps.head
	cpOff, csOff := uint32(ps.conflictPHead), uint32(ps.conflictSHead)
	bpOff, bsOff := uint32(ps.backfillPHead), uint32(ps.backfillSHead)

	var cpBuf, bpBuf []pendingPoint
	if n := len(ps.conflictPoints) - ps.conflictPHead; n > 0 {
		cpBuf = make([]pendingPoint, n)
		copy(cpBuf, ps.conflictPoints[ps.conflictPHead:])
	}
	if n := len(ps.backfillPoints) - ps.backfillPHead; n > 0 {
		bpBuf = make([]pendingPoint, n)
		copy(bpBuf, ps.backfillPoints[ps.backfillPHead:])
	}
	var csBuf, bsBuf []keyrange.Range
	if n := len(ps.conflictSpans) - ps.conflictSHead; n > 0 {
		csBuf = make([]keyrange.Range, n)
		copy(csBuf, ps.conflictSpans[ps.conflictSHead:])
	}
	if n := len(ps.backfillSpans) - ps.backfillSHead; n > 0 {
		bsBuf = make([]keyrange.Range, n)
		copy(bsBuf, ps.backfillSpans[ps.backfillSHead:])
	}
	buf := make([]pendingRecord, live)
	copy(buf, ps.records[ps.head:])
	for i := range buf {
		if buf[i].cpLen > 0 {
			buf[i].cpStart -= cpOff
		}
		if buf[i].csLen > 0 {
			buf[i].csStart -= csOff
		}
		if buf[i].bpLen > 0 {
			buf[i].bpStart -= bpOff
		}
		if buf[i].bsLen > 0 {
			buf[i].bsStart -= bsOff
		}
	}
	ps.records, ps.head = buf, 0
	ps.conflictPoints, ps.conflictPHead = cpBuf, 0
	ps.conflictSpans, ps.conflictSHead = csBuf, 0
	ps.backfillPoints, ps.backfillPHead = bpBuf, 0
	ps.backfillSpans, ps.backfillSHead = bsBuf, 0
}

func (ps *pendingSegment) checkInvariants() error {
	if err := ps.conflict.checkInvariants("pending.conflict", &ps.arena); err != nil {
		return err
	}
	if err := ps.backfill.checkInvariants("pending.backfill", &ps.arena); err != nil {
		return err
	}
	var sum int64
	for i := ps.head; i < len(ps.records); i++ {
		if i > ps.head && ps.records[i].lsn < ps.records[i-1].lsn {
			return fmt.Errorf("pendingSegment record %d lsn=%d < prev=%d", i, ps.records[i].lsn, ps.records[i-1].lsn)
		}
		sum += ps.records[i].keyBytes
	}
	if sum != ps.keyBytes {
		return fmt.Errorf("pendingSegment keyBytes=%d want %d", ps.keyBytes, sum)
	}
	return nil
}

func estimateNewRanges(a *chunkedArena, ws *writeSet, rs []commitrequest.Range) int64 {
	var est int64
	for _, w := range rs {
		r := keyrange.Of(w)
		if r.Empty() || ws.hasExactAtLeast(a, r, 0) {
			continue
		}
		est += r.Size()
	}
	return est
}

func estimateNewKeyRanges(a *chunkedArena, ws *writeSet, rs []keyrange.Range) int64 {
	var est int64
	for _, r := range rs {
		if r.Empty() || ws.hasExactAtLeast(a, r, 0) {
			continue
		}
		est += r.Size()
	}
	return est
}

func pointRangeOf(k []byte) keyrange.Range {
	u := make([]byte, len(k)+1)
	copy(u, k)
	return keyrange.Range{Lower: u[:len(k)], Upper: u}
}

func appendPendingSlice(ps *pendingSegment, pts *[]pendingPoint, spans *[]keyrange.Range, ws *pendingWriteSet, lsn logentry.LSN, src []commitrequest.Range) (pStart, pLen, sStart, sLen uint32, keyBytes int64) {
	pStart = uint32(len(*pts))
	sStart = uint32(len(*spans))
	for _, w := range src {
		r := keyrange.Of(w)
		if r.Empty() {
			continue
		}
		if r.IsPoint() && len(r.Lower) <= maxPointKeyLen && ws.points.canHoldLSN(lsn) && ps.arena.canAlloc(len(r.Lower)) {
			off := ps.arena.alloc(r.Lower)
			ws.addOwnedRange(&ps.arena, &ps.spanArena, r, off, true, lsn)
			*pts = append(*pts, pendingPoint{off: off, length: uint16(len(r.Lower))})
			keyBytes += int64(len(r.Lower))
			pLen++
			continue
		}
		owned := keyrange.Range{
			Lower: ps.spanArena.cloneOptional(r.Lower),
			Upper: ps.spanArena.cloneOptional(r.Upper),
		}
		ws.addOwnedRange(&ps.arena, &ps.spanArena, owned, 0, false, lsn)
		*spans = append(*spans, owned)
		keyBytes += owned.Size()
		sLen++
	}
	return pStart, pLen, sStart, sLen, keyBytes
}

type appliedEntry struct {
	ticket   logentry.Ticket
	consumed bool
}
