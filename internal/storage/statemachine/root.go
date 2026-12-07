package statemachine

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/stream"
)

// ErrDataCorrupted is in the chain of an error of the State Machine that
// found that the disk does not hold what the State Machine made durable: the
// applied record or the end of a stream in the Table / State layer is not
// valid, or a stream of the Stream layer has fewer events than its end. The
// State Machine does not skip or repair the data. It is
// diskerr.ErrDataCorrupted, the mark of corrupted data of every layer on a
// disk. A failed write or sync of a checkpoint has the mark
// diskerr.ErrWriteFailed.
var ErrDataCorrupted = diskerr.ErrDataCorrupted

// The directory that Open gets holds the three layers:
//
//	<dir>/kv/        the Table / State layer, the root of the durable state
//	<dir>/streams/   the Stream layer
//	<dir>/columnar/  the Columnar Store, made with its first part
//
// The durable state of the Table / State layer names everything that a
// start needs: the applied record names the LSN and the leader time of the
// last entry in it, the catalog version of the state, and the LSN up to which
// the parts of the Columnar Store hold the rows; the keys of the kind
// stream_end hold the end and the deleted positions of each stream at that
// entry; and the keys of the kinds columnar_part and columnar_tombstone name
// the live parts and the deletions that they still hold. The Stream layer
// holds the events up to those ends, and can hold more after a crash. The
// Columnar Store holds the named parts, and can hold more files after a
// crash. No other file names a point of the state.
//
// The value of a key of the kind stream_end is the end as 8 bytes, big
// endian, and then, when the stream has deleted positions, the canonical
// encoding of the set of them (bitmap.RoaringBitmap). A StreamDelete that
// drops the stream deletes the key. The bitmap keeps each run of chunks of
// 65,536 deleted positions as one span, so its size grows with the gaps
// between the deleted positions, and not with their number: the positions of
// the retired segments, and the positions below the first segment with an
// event that is not deleted, are each one span and at most two partial
// chunks. Equal sets have equal encodings, so the value, which the state
// digest hashes, does not depend on the order of the deletions or on the
// compactions of the Stream layer.

// root is the point at which the durable state of the two layers starts.
type root struct {
	// record names the last entry in the state.
	record
	// streams holds the end and the deleted positions of each stream that
	// has a position.
	streams map[uint64]stream.StreamRoot
}

// record is what an applied record names: the last entry in a state of the
// Table / State layer, and the catalog version of that state.
type record struct {
	// lsn is the LSN of the entry, and leaderTime is its leader time.
	lsn        logentry.LSN
	leaderTime time.Time
	// catalog is the catalog version of the state: the Meta LSN of the last
	// catalog change reflected in this state, or 0 when none was recorded.
	catalog logentry.LSN
	// colFlushed is the LSN up to which the parts of the Columnar Store hold
	// the rows of the entries. It is lsn when the MemParts hold no row.
	colFlushed logentry.LSN
}

// readRoot reads the root of the durable state from tables, which has just
// opened, so that it holds its durable state.
func readRoot(tables kv.Store) (root, error) {
	var r root
	data, err := tables.Applied()
	if err != nil {
		return root{}, err
	}
	if r.record, err = decodeRecord(data); err != nil {
		return root{}, err
	}
	r.streams = map[uint64]stream.StreamRoot{}
	err = tables.Scan(keys.StreamEnd.Tag(), keys.StreamEnd.End(), func(key, value []byte) error {
		id, sr, err := decodeStreamEnd(key, value)
		if err != nil {
			return err
		}
		r.streams[id] = sr
		return nil
	})
	if err != nil {
		return root{}, err
	}
	return r, nil
}

// encode returns the applied record that names r.
func (r record) encode() ([]byte, error) {
	data, err := proto.MarshalOptions{Deterministic: true}.Marshal(&internalv1.AppliedRecord{
		Lsn:                uint64(r.lsn),
		LeaderTime:         timestamppb.New(r.leaderTime),
		CatalogVersion:     uint64(r.catalog),
		ColumnarFlushedLsn: uint64(r.colFlushed),
	})
	if err != nil {
		return nil, fmt.Errorf("encode the applied record: %w", err)
	}
	return data, nil
}

// decodeRecord returns what the applied record data names, or the empty
// state before the first entry for no record. It fails, with
// ErrDataCorrupted in the chain, when the record is not valid.
func decodeRecord(data []byte) (record, error) {
	if data == nil {
		return record{}, nil
	}
	var msg internalv1.AppliedRecord
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(data, &msg); err != nil {
		return record{}, diskerr.Corrupted(fmt.Errorf("the applied record of the table / state layer is not valid: %w", err))
	}
	if err := msg.GetLeaderTime().CheckValid(); err != nil {
		return record{}, diskerr.Corrupted(fmt.Errorf("the applied record of the table / state layer at LSN %d has no valid leader time: %w", msg.GetLsn(), err))
	}
	if msg.GetColumnarFlushedLsn() > msg.GetLsn() {
		return record{}, diskerr.Corrupted(fmt.Errorf("the applied record of the table / state layer at LSN %d names the flush of the columnar store at the later LSN %d", msg.GetLsn(), msg.GetColumnarFlushedLsn()))
	}
	r := record{
		lsn: logentry.LSN(msg.GetLsn()), leaderTime: msg.GetLeaderTime().AsTime(), catalog: logentry.LSN(msg.GetCatalogVersion()),
		colFlushed: logentry.LSN(msg.GetColumnarFlushedLsn()),
	}
	if r.colFlushed == 0 {
		// A record of an older build has no columnar flushed LSN, and its
		// MemParts held no row. A record of this build never has 0 after an
		// entry: the entry at LSN 1 flushes the rows that it appends.
		r.colFlushed = r.lsn
	}
	return r, nil
}

// streamEndKey returns the key of the end of the stream id.
func streamEndKey(id logentry.StreamID) []byte {
	return keyspace.StreamEndKey(uint64(id))
}

// streamEndValue returns the value of the key of the end of a stream: the
// end as 8 bytes, big endian, and then the encoding of the deleted
// positions, which is empty when none is deleted.
func streamEndValue(r stream.StreamRoot) []byte {
	return append(binary.BigEndian.AppendUint64(nil, r.End), r.Deleted.Encode()...)
}

// decodeStreamEnd returns the stream, and its end and deleted positions,
// that a key of the end of a stream and its value hold. It fails, with
// ErrDataCorrupted in the chain, when they are not valid: the value is
// shorter than 8 bytes, its positions are not a canonical encoding, or a
// deleted position is at the end or after it.
func decodeStreamEnd(key, value []byte) (uint64, stream.StreamRoot, error) {
	id, err := keyspace.DecodeStreamEndKey(key)
	if err != nil {
		return 0, stream.StreamRoot{}, diskerr.Corrupted(fmt.Errorf("the key %x of the end of a stream is not valid: %w", key, err))
	}
	r, err := decodeStreamEndValue(value)
	if err != nil {
		return 0, stream.StreamRoot{}, diskerr.Corrupted(fmt.Errorf("the end of stream %d: %w", id, err))
	}
	return id, r, nil
}

// decodeStreamEndValue returns the end and the deleted positions that the
// value of a key of the end of a stream holds.
func decodeStreamEndValue(value []byte) (stream.StreamRoot, error) {
	if len(value) < 8 {
		return stream.StreamRoot{}, fmt.Errorf("the value has %d bytes, and an end has 8", len(value))
	}
	r := stream.StreamRoot{End: binary.BigEndian.Uint64(value)}
	deleted, err := bitmap.DecodeRoaring(value[8:])
	if err != nil {
		return stream.StreamRoot{}, err
	}
	for last := range deleted.Backward() {
		if last >= r.End {
			return stream.StreamRoot{}, fmt.Errorf("a deleted position is at the end %d or after it", r.End)
		}
		break
	}
	r.Deleted = *deleted
	return r, nil
}

// The keys of the kinds stream_end, columnar_part, columnar_tombstone, and
// columnar_table belong to the State Machine. A mutation that writes or
// deletes one is a defect of the leader: it would make the Table / State
// layer name another end of a stream than the Stream layer holds, or other
// parts, deletions, or columns than the Columnar Store holds. A Columnar
// mutation changes the rows or the columns of the Columnar Store, and the
// State Machine writes these keys for it.

// ownKinds are the kinds of the keys that only the State Machine writes.
var ownKinds = []keys.Kind{keys.StreamEnd, keys.ColumnarPart, keys.ColumnarTombstone, keys.ColumnarTable}

// checkKey reports why mutation i of n cannot write or delete key.
func checkKey(i, n int, key []byte) error {
	for _, k := range ownKinds {
		if bytes.HasPrefix(key, k.Tag()) {
			return fmt.Errorf("mutation %d of %d writes a key of the kind %s, which only the state machine writes", i, n, k.Name())
		}
	}
	return nil
}

// checkRangeOfEnds reports why mutation i of n cannot delete the range r: it
// holds keys of a kind that only the State Machine writes.
func checkRangeOfEnds(i, n int, r logentry.TableDeleteRange) error {
	for _, k := range ownKinds {
		if bytes.Compare(r.Lower, k.End()) < 0 && bytes.Compare(k.Tag(), r.Upper) < 0 {
			return fmt.Errorf("mutation %d of %d deletes a range that holds keys of the kind %s, which only the state machine writes", i, n, k.Name())
		}
	}
	return nil
}

// ownKey reports whether key is of a kind of the bookkeeping of the
// Columnar Store: columnar_part or columnar_tombstone. These keys follow the
// files of the Columnar Store, which its steps change outside the entries,
// so the state digest leaves them out, and hashes the rows instead.
func ownKey(key []byte) bool {
	return bytes.HasPrefix(key, keys.ColumnarPart.Tag()) || bytes.HasPrefix(key, keys.ColumnarTombstone.Tag())
}

// syncDir makes the names in the directory dir durable.
func syncDir(fsys vfs.FS, dir string) error {
	d, err := fsys.OpenDir(dir)
	if err != nil {
		return diskerr.WriteFailed(fmt.Errorf("open the directory %s to sync it: %w", dir, err))
	}
	serr := d.Sync()
	cerr := d.Close()
	if serr != nil {
		return diskerr.WriteFailed(fmt.Errorf("sync the directory %s: %w", dir, serr))
	}
	if cerr != nil {
		return diskerr.WriteFailed(fmt.Errorf("close the directory %s after its sync: %w", dir, cerr))
	}
	return nil
}

// makeDir makes the directory dir and each parent that does not exist, and
// syncs the parent of each directory that it makes.
func makeDir(fsys vfs.FS, dir string) error {
	info, err := fsys.Stat(dir)
	switch {
	case err == nil && !info.IsDir():
		return fmt.Errorf("make the directory %s: a file that is not a directory has this name", dir)
	case err == nil:
		return nil
	case !errors.Is(err, fs.ErrNotExist):
		return fmt.Errorf("make the directory %s: %w", dir, err)
	}
	parent := filepath.Dir(dir)
	if parent != dir {
		if err := makeDir(fsys, parent); err != nil {
			return err
		}
	}
	if err := fsys.Mkdir(dir); err != nil {
		return diskerr.WriteFailed(fmt.Errorf("make the directory %s: %w", dir, err))
	}
	return syncDir(fsys, parent)
}
