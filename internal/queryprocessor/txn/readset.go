package txn

import (
	"bytes"
	"encoding/binary"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/keyroute"
)

// Read is one read of a transaction that decides its conflicts: the keys
// from Lower up to Upper. Lower is in the range, and Upper is not. A nil
// Upper is after every key. A read of one key has the range of that key
// alone: Upper is the key with a zero byte after it, the first key after the
// key.
//
// A reverse bitmap read reads the reverse keys of one index and tenant of
// the rows of a set of row IDs alone, and not the keys between them. Lower
// and Upper are then the range from the key of the smallest row up to and
// including the key of the largest, which holds those keys.
//
// A read also keeps the statement that read, and the object and the key
// that it read through: the kind of its keys, and the ID at their start. It
// keeps the name of its source too, so that a conflict names it.
type Read struct {
	// Step is the position of the part of the batch that read, as Statement
	// took it, or -1 for a read before the first part.
	Step int
	// Kind is the kind of the keys of the range. The rows of a table are
	// the keys of its primary key, and a read by a unique constraint or an
	// index reads the keys of its entries. It is the zero Kind when Lower
	// has no kind.
	Kind keys.Kind
	// Object is the ID of the object of the keys: the table of the rows or
	// of the entries, the Stream of the events, the object of the
	// descriptor, or the namespace of the name. It is 0 when the keys of the
	// kind belong to no object, such as the key of id_counter, and when
	// Lower ends before the ID.
	Object ids.ObjectID
	// Lower and Upper are the range.
	Lower, Upper []byte
	// point is true for the read of the key Lower alone.
	point bool
	// name is the index of the name of the source of the read in the names
	// of the record of the reads, plus 1, or 0 for a read with no source.
	name int32
	// shared is true when the read targeted a SHARED table on Shard 0.
	shared bool
	// rows is the set of the row IDs of a reverse bitmap read, and prefix
	// the start of its keys. Both are nil for another read. No one changes it after
	// the record takes it.
	prefix []byte
	rows   *bitmap.RoaringBitmap
}

// size returns the size of the read in the record of the reads, by the rule
// of the account.
// ReverseRows returns the row IDs of a reverse bitmap read, or nil for
// another read.
func (r Read) ReverseRows() *bitmap.RoaringBitmap { return r.rows }

func (r Read) size() int64 {
	if r.rows != nil {
		return account.ReverseBitmapReadSize(r.prefix, r.rows.EncodedLen())
	}
	if r.point {
		return account.KeyReadSize(r.Lower)
	}
	return account.RangeReadSize(r.Lower, r.Upper)
}

// pointRead returns the read of key alone by the statement step, whose
// source has the name at the index name less 1, or no name for 0. Lower and
// Upper share one copy of key.
func pointRead(step int, name int32, key []byte) Read {
	kind, object := keyroute.Object(key)
	buf := make([]byte, len(key)+1)
	copy(buf, key)
	return Read{Step: step, Kind: kind, Object: object, Lower: buf[:len(key):len(key)], Upper: buf, point: true, name: name}
}

// spanRead returns the read of the range from lower up to upper by the
// statement step, whose source has the name at the index name less 1.
func spanRead(step int, name int32, lower, upper []byte) Read {
	kind, object := keyroute.Object(lower)
	r := Read{Step: step, Kind: kind, Object: object, Lower: append([]byte(nil), lower...), name: name}
	if upper != nil {
		r.Upper = append([]byte(nil), upper...)
	}
	return r
}

// reverseRead returns the reverse bitmap read of the rows of rows, whose
// reverse keys begin with prefix, by the statement step, whose source has the
// name at the index name less 1. The read keeps prefix and rows. rows is not
// empty.
func reverseRead(step int, name int32, prefix []byte, rows *bitmap.RoaringBitmap) Read {
	kind, object := keyroute.Object(prefix)
	lo, _ := rows.Minimum()
	hi, _ := rows.Maximum()
	span := tablekey.BitmapReverseRowSpan(prefix, ids.RowID(lo), ids.RowID(hi))
	return Read{Step: step, Kind: kind, Object: object, Lower: span.Start, Upper: span.End, name: name, prefix: prefix, rows: rows}
}

// rebuildRead is the metadata of one range of RebuildReads: the name of its
// source, size, the bytes that the account counts for the range, and step,
// the batch statement index that wrote the probed row when present.
type rebuildRead struct {
	name  catalog.ReadName
	named bool
	size  int64
	step  opt.Val[int]
}

// rebuildSize returns the bytes that the account counts for the ranges of
// rebuildReads.
func (s *occReadSet) rebuildSize() int64 {
	var n int64
	for _, r := range s.rebuildReads {
		n += r.size
	}
	return n
}

// occReadSet holds the recorded OCC reads, preconditions, and last-request
// check state of a transaction.
type occReadSet struct {
	reads         readSet
	preconditions []Required
	// checked holds the reads of the checks of preconditions at the last
	// request, and onlyRecord is true when that request read the record of
	// the idempotency key alone.
	checked    []Read
	onlyRecord bool
	// rebuildReads holds the read metadata for RebuildReads gathered during
	// the most recent BuildAgain, parallel to req.RebuildReads.Ranges.
	rebuildReads []rebuildRead
}

// readSet is the record of the reads of a transaction, in the order of the
// reads. It keeps each read as its own range, and never merges two. A
// statement that reads one range several times, as a join does for each row
// of the tables before a table, records the range once: a range that the
// statement recorded before adds nothing to the record. The account of the
// transaction counts the reads.
//
// A statement that reads the reverse keys of one index and tenant several
// times through one source records one reverse bitmap read: the union of the row IDs of
// its reads. The union replaces the read, and the account counts the change
// of its size, which is negative when the canonical encoding of the union is
// smaller.
//
// The record keeps the name of the source of each read: once for each
// statement and source, in names, and the index of the name in each read.
// So the record holds no string for each read, and a statement that reads
// one source many times, as the inner table of a join is, names it once.
type readSet struct {
	acct  *account.Transaction
	reads []Read
	// names holds the name of each source that a statement read through,
	// once for each statement.
	names []catalog.ReadName
	// sources holds the sources of the statement sourceStep, each with the
	// index of its name in names, plus 1.
	sources    []sourced
	sourceStep int
	// step is the statement of spans, and spans holds the ranges that the
	// statement step recorded, each as the key that spanKey gives.
	step  int
	spans map[string]struct{}
	// buf is the buffer of the key of a range.
	buf []byte
	// reverseStep is the statement of reverse, and reverse holds the index
	// in reads of each reverse bitmap read of the statement reverseStep.
	reverseStep int
	reverse     map[reverseKey]int
	// first holds the table of the first rows that its step read, which the
	// defect defectFirstTableOnly keeps.
	first opt.Val[firstTable]
	// hasShared is true when reads contains at least one SHARED-table read.
	hasShared bool
	// off is true for a transaction that only reads its snapshot: it
	// records no read, and its reads take nothing of the budget of the
	// record.
	off bool
}

// reverseKey is what a reverse bitmap read of a statement is one of: its
// source, the prefix of its keys, and whether it read a SHARED table.
type reverseKey struct {
	source catalog.ReadSource
	prefix string
	shared bool
}

// sourced is a source of the reads of a statement, and the index of its name
// in the names of the record, plus 1.
type sourced struct {
	source catalog.ReadSource
	name   int32
}

// nameOf returns the index of the name of the source src of a read by the
// statement step, plus 1, or 0 when src is nil. It adds the name at the
// first read of the statement through src.
func (s *readSet) nameOf(step int, src catalog.ReadSource, sp *Savepoint) int32 {
	if src == nil {
		return 0
	}
	if s.sourceStep != step {
		sp.recordSourcesReset(s)
		clear(s.sources)
		s.sources, s.sourceStep = s.sources[:0], step
	}
	for _, e := range s.sources {
		if e.source == src {
			return e.name
		}
	}
	sp.recordSourcesReset(s)
	s.names = append(s.names, src.ReadName())
	name := int32(len(s.names))
	s.sources = append(s.sources, sourced{source: src, name: name})
	return name
}

// named returns the name of the read r, and false when r has no source.
func (s *readSet) named(r Read) (catalog.ReadName, bool) {
	if r.name == 0 {
		return catalog.ReadName{}, false
	}
	return s.names[r.name-1], true
}

// laterTable reports whether the defect defectFirstTableOnly drops the read
// of key by the statement step: a read of the rows or of the entries of a
// table other than the first table whose rows or entries the statement
// read.
func (s *readSet) laterTable(step int, key []byte) bool {
	if !defectOn(defectFirstTableOnly) {
		return false
	}
	kind, object := keyroute.Object(key)
	if !keyroute.Of(kind).RowData() || object == 0 {
		return false
	}
	prev, ok := s.first.Get()
	if !ok || prev.step != step {
		s.first = opt.Some(firstTable{step: step, object: object})
		return false
	}
	return object != prev.object
}

// firstTable is the first table whose rows or entries a statement read.
type firstTable struct {
	step   int
	object ids.ObjectID
}

// key records the read of key by the statement step through the source src,
// or with no source for nil. It fails when the account refuses the read,
// and then records nothing.
func (s *readSet) key(step int, src catalog.ReadSource, key []byte, sp *Savepoint) error {
	return s.addKey(step, src, key, false, sp)
}

// keyShared records a point read on Shard 0 for a SHARED table, charging the
// same transaction read_record budget and preserving unified statement order.
func (s *readSet) keyShared(step int, src catalog.ReadSource, key []byte, sp *Savepoint) error {
	return s.addKey(step, src, key, true, sp)
}

func (s *readSet) addKey(step int, src catalog.ReadSource, key []byte, shared bool, sp *Savepoint) error {
	if s.off || s.laterTable(step, key) {
		return nil
	}
	if err := s.acct.ReadKey(key); err != nil {
		return err
	}
	r := pointRead(step, s.nameOf(step, src, sp), key)
	r.shared = shared
	if shared {
		s.hasShared = true
	}
	s.reads = append(s.reads, r)
	return nil
}

// span records the read of the range from lower up to upper by the
// statement step through the source src, unless the statement recorded the
// same range before: the range keeps the source of its first read. It fails
// as key does.
func (s *readSet) span(step int, src catalog.ReadSource, lower, upper []byte, sp *Savepoint) error {
	return s.addSpan(step, src, lower, upper, false, sp)
}

// spanShared records a range read on Shard 0 for a SHARED table, charging the
// same transaction read_record budget and preserving unified statement order.
func (s *readSet) spanShared(step int, src catalog.ReadSource, lower, upper []byte, sp *Savepoint) error {
	return s.addSpan(step, src, lower, upper, true, sp)
}

func (s *readSet) addSpan(step int, src catalog.ReadSource, lower, upper []byte, shared bool, sp *Savepoint) error {
	if s.off || s.laterTable(step, lower) {
		return nil
	}
	if s.spans == nil || s.step != step {
		sp.recordSpansReset(s)
		s.step, s.spans = step, map[string]struct{}{}
	}
	s.buf = spanKey(s.buf[:0], lower, upper)
	if _, ok := s.spans[string(s.buf)]; ok {
		return nil
	}
	if err := s.acct.ReadRange(lower, upper); err != nil {
		return err
	}
	sk := string(s.buf)
	s.spans[sk] = struct{}{}
	sp.recordAddedSpan(sk)
	r := spanRead(step, s.nameOf(step, src, sp), lower, upper)
	r.shared = shared
	if shared {
		s.hasShared = true
	}
	s.reads = append(s.reads, r)
	return nil
}

// spanKey appends to dst a key that only the range from lower up to upper
// has in the record, and returns it: the length of lower, lower, and upper.
// A range with no upper end has no byte of upper, as its read in the record
// has none.
func spanKey(dst, lower, upper []byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(lower)))
	dst = append(dst, lower...)
	return append(dst, upper...)
}

// reverseRows records the read of the reverse keys under prefix of the rows
// of rows by the statement step through the source src, or with no source
// for nil. When the statement recorded such a read before, the union of the
// two replaces it. It records nothing for an empty rows. It fails as key
// does, and then changes nothing. The record keeps a copy of rows.
func (s *readSet) reverseRows(step int, src catalog.ReadSource, prefix []byte, rows *bitmap.RoaringBitmap, shared bool, sp *Savepoint) error {
	if s.off || rows == nil || rows.IsEmpty() || s.laterTable(step, prefix) {
		return nil
	}
	if s.reverse == nil || s.reverseStep != step {
		sp.recordReverseReset(s)
		s.reverseStep, s.reverse = step, map[reverseKey]int{}
	}
	k := reverseKey{source: src, prefix: string(prefix), shared: shared}
	if i, ok := s.reverse[k]; ok {
		old := s.reads[i]
		merged := old.rows.Clone()
		merged.Or(rows)
		merged.RunOptimize()
		r := reverseRead(step, old.name, old.prefix, merged)
		r.shared = shared
		if err := s.acct.AddReadRecord(r.size() - old.size()); err != nil {
			return err
		}
		sp.beforeReadOverwrite(s, i)
		s.reads[i] = r
		return nil
	}
	own := rows.Clone()
	own.RunOptimize()
	if err := s.acct.AddReadRecord(account.ReverseBitmapReadSize(prefix, own.EncodedLen())); err != nil {
		return err
	}
	r := reverseRead(step, s.nameOf(step, src, sp), bytes.Clone(prefix), own)
	r.shared = shared
	if shared {
		s.hasShared = true
	}
	s.reverse[k] = len(s.reads)
	sp.recordAddedReverse(k)
	s.reads = append(s.reads, r)
	return nil
}
