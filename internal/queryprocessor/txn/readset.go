package txn

import (
	"encoding/binary"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// defectFirstTableOnly is the defect of the test-only build that makes a
// statement record the reads of the rows of only the first table whose rows
// it reads.
const defectFirstTableOnly = "statement_records_first_table_only"

// Read is one read of a transaction that decides its conflicts: the keys
// from Lower up to Upper. Lower is in the range, and Upper is not. A nil
// Upper is after every key. A read of one key has the range of that key
// alone: Upper is the key with a zero byte after it, the first key after the
// key.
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
	Object uint64
	// Lower and Upper are the range.
	Lower, Upper []byte
	// point is true for the read of the key Lower alone.
	point bool
	// name is the index of the name of the source of the read in the names
	// of the record of the reads, plus 1, or 0 for a read with no source.
	name int32
	// shared is true when the read targeted a SHARED table on Shard 0.
	shared bool
}

// size returns the size of the read in the record of the reads, by the rule
// of the account.
func (r Read) size() int64 {
	if r.point {
		return account.KeyReadSize(r.Lower)
	}
	return account.RangeReadSize(r.Lower, r.Upper)
}

// pointRead returns the read of key alone by the statement step, whose
// source has the name at the index name less 1, or no name for 0. Lower and
// Upper share one copy of key.
func pointRead(step int, name int32, key []byte) Read {
	kind, object := readObject(key)
	buf := make([]byte, len(key)+1)
	copy(buf, key)
	return Read{Step: step, Kind: kind, Object: object, Lower: buf[:len(key):len(key)], Upper: buf, point: true, name: name}
}

// spanRead returns the read of the range from lower up to upper by the
// statement step, whose source has the name at the index name less 1.
func spanRead(step int, name int32, lower, upper []byte) Read {
	kind, object := readObject(lower)
	r := Read{Step: step, Kind: kind, Object: object, Lower: append([]byte(nil), lower...), name: name}
	if upper != nil {
		r.Upper = append([]byte(nil), upper...)
	}
	return r
}

// readObject returns the kind of key, and the ID of the object at its start.
// The ID is 0 when the keys of the kind do not begin with the ID of an
// object, and when key ends before the ID.
func readObject(key []byte) (keys.Kind, uint64) {
	kind, id, ok := keyspace.GroupID(key)
	switch kind {
	case keys.TableRow, keys.IndexEntry, keys.UniqueEntry, keys.RowIdMap, keys.StreamEvent, keys.Descriptor, keys.Name:
		if ok {
			return kind, id
		}
	}
	return kind, 0
}

// tableData reports whether the keys of the kind kind are the data of the
// rows of a table: its rows, its row ID map, and the entries of its unique
// constraints and of its indexes.
func tableData(kind keys.Kind) bool {
	return kind == keys.TableRow || kind == keys.IndexEntry || kind == keys.UniqueEntry || kind == keys.RowIdMap
}

// readSet is the record of the reads of a transaction, in the order of the
// reads. It keeps each read as its own range, and never merges two. A
// statement that reads one range several times, as a join does for each row
// of the tables before a table, records the range once: a range that the
// statement recorded before adds nothing to the record. The account of the
// transaction counts the reads.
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
	// firstStep is the statement of first, the table of the first rows that
	// it read, which the defect defectFirstTableOnly keeps.
	firstStep int
	first     uint64
	// hasShared is true when reads contains at least one SHARED-table read.
	hasShared bool
	// off is true for a transaction that only reads its snapshot: it
	// records no read, and its reads take nothing of the budget of the
	// record.
	off bool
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
func (s *readSet) nameOf(step int, src catalog.ReadSource) int32 {
	if src == nil {
		return 0
	}
	if s.sourceStep != step {
		clear(s.sources)
		s.sources, s.sourceStep = s.sources[:0], step
	}
	for _, e := range s.sources {
		if e.source == src {
			return e.name
		}
	}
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
	if !testport.Enabled || !testport.Defect(defectFirstTableOnly) {
		return false
	}
	kind, object := readObject(key)
	if !tableData(kind) || object == 0 {
		return false
	}
	if s.first == 0 || s.firstStep != step {
		s.firstStep, s.first = step, object
		return false
	}
	return object != s.first
}

// key records the read of key by the statement step through the source src,
// or with no source for nil. It fails when the account refuses the read,
// and then records nothing.
func (s *readSet) key(step int, src catalog.ReadSource, key []byte) error {
	return s.addKey(step, src, key, false)
}

// keyShared records a point read on Shard 0 for a SHARED table, charging the
// same transaction read_record budget and preserving unified statement order.
func (s *readSet) keyShared(step int, src catalog.ReadSource, key []byte) error {
	return s.addKey(step, src, key, true)
}

func (s *readSet) addKey(step int, src catalog.ReadSource, key []byte, shared bool) error {
	if s.off || s.laterTable(step, key) {
		return nil
	}
	if err := s.acct.ReadKey(key); err != nil {
		return err
	}
	r := pointRead(step, s.nameOf(step, src), key)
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
func (s *readSet) span(step int, src catalog.ReadSource, lower, upper []byte) error {
	return s.addSpan(step, src, lower, upper, false)
}

// spanShared records a range read on Shard 0 for a SHARED table, charging the
// same transaction read_record budget and preserving unified statement order.
func (s *readSet) spanShared(step int, src catalog.ReadSource, lower, upper []byte) error {
	return s.addSpan(step, src, lower, upper, true)
}

func (s *readSet) addSpan(step int, src catalog.ReadSource, lower, upper []byte, shared bool) error {
	if s.off || s.laterTable(step, lower) {
		return nil
	}
	if s.spans == nil || s.step != step {
		s.step, s.spans = step, map[string]struct{}{}
	}
	s.buf = spanKey(s.buf[:0], lower, upper)
	if _, ok := s.spans[string(s.buf)]; ok {
		return nil
	}
	if err := s.acct.ReadRange(lower, upper); err != nil {
		return err
	}
	s.spans[string(s.buf)] = struct{}{}
	r := spanRead(step, s.nameOf(step, src), lower, upper)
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
