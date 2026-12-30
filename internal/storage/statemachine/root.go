package statemachine

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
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

// The directory that Open gets holds the two layers:
//
//	<dir>/kv/        the Table / State layer, the root of the durable state
//	<dir>/streams/   the Stream layer
//
// The durable state of the Table / State layer names everything that a
// start needs: the applied record names the LSN and the leader time of the
// last entry in it, and the catalog version of the state; and the keys of the
// kind stream_end hold the end and the deleted positions of each stream at
// that entry. The Stream layer holds the events up to those ends, and can
// hold more after a crash. No other file names a point of the state. An
// install of a snapshot makes other names in the directory for a while, and
// Open removes them, as snapshot.go says.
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
	streams map[logentry.StreamID]stream.StreamRoot
}

// record is what an applied record names: the last entry in a state of the
// Table / State layer, and the catalog version of that state.
type record struct {
	// lsn is the LSN of the entry, and leaderTime is its stamp.
	lsn        logentry.LSN
	leaderTime opt.Val[ids.Stamp]
	// catalog is the catalog version of the state: the Meta LSN of the last
	// catalog change reflected in this state, or 0 when none was recorded.
	catalog logentry.LSN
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
	r.streams = map[logentry.StreamID]stream.StreamRoot{}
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
	var ts *timestamppb.Timestamp
	if s, ok := r.leaderTime.Get(); ok {
		ts = timestamppb.New(s.Time())
	}
	data, err := proto.MarshalOptions{Deterministic: true}.Marshal(&internalv1.AppliedRecord{
		Lsn:            uint64(r.lsn),
		LeaderTime:     ts,
		CatalogVersion: uint64(r.catalog),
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
	lsn := logentry.LSN(msg.GetLsn())
	var lt opt.Val[ids.Stamp]
	if lsn != 0 || msg.LeaderTime != nil {
		lt = opt.Some(ids.StampOf(msg.GetLeaderTime().AsTime()))
	}
	return record{lsn: lsn, leaderTime: lt, catalog: logentry.LSN(msg.GetCatalogVersion())}, nil
}

// streamEndKey returns the key of the end of the stream id.
func streamEndKey(id logentry.StreamID) []byte {
	return streamkey.StreamEndKey(id)
}

// streamEndValue returns the value of the key of the end of a stream: the
// end as 8 bytes, big endian, and then the encoding of the deleted
// positions, which is empty when none is deleted.
func streamEndValue(r stream.StreamRoot) []byte {
	return append(binary.BigEndian.AppendUint64(nil, uint64(r.End)), r.Deleted.Encode()...)
}

// decodeStreamEnd returns the stream, and its end and deleted positions,
// that a key of the end of a stream and its value hold. It fails, with
// ErrDataCorrupted in the chain, when they are not valid: the value is
// shorter than 8 bytes, its positions are not a canonical encoding, or a
// deleted position is at the end or after it.
func decodeStreamEnd(key, value []byte) (logentry.StreamID, stream.StreamRoot, error) {
	id, err := streamkey.DecodeStreamEndKey(key)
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
	r := stream.StreamRoot{End: logentry.StreamPos(binary.BigEndian.Uint64(value))}
	deleted, err := bitmap.DecodeRoaring(value[8:])
	if err != nil {
		return stream.StreamRoot{}, err
	}
	for last := range deleted.Backward() {
		if last >= uint64(r.End) {
			return stream.StreamRoot{}, fmt.Errorf("a deleted position is at the end %d or after it", r.End)
		}
		break
	}
	r.Deleted = *deleted
	return r, nil
}

// The keys of the kind stream_end belong to the State Machine. A mutation
// that writes or deletes one is a defect of the leader: it would make the
// Table / State layer name another end of a stream than the Stream layer
// holds.

// checkKey reports why mutation i of n cannot write or delete key.
func checkKey(i, n int, key []byte) error {
	if bytes.HasPrefix(key, keys.StreamEnd.Tag()) {
		return fmt.Errorf("mutation %d of %d writes a key of the kind %s, which only the state machine writes", i, n, keys.StreamEnd.Name())
	}
	return nil
}

// checkRangeOfEnds reports why mutation i of n cannot delete the range r: it
// holds keys of the kind that only the State Machine writes.
func checkRangeOfEnds(i, n int, r logentry.TableDeleteRange) error {
	if bytes.Compare(r.Lower, keys.StreamEnd.End()) < 0 && bytes.Compare(keys.StreamEnd.Tag(), r.Upper) < 0 {
		return fmt.Errorf("mutation %d of %d deletes a range that holds keys of the kind %s, which only the state machine writes", i, n, keys.StreamEnd.Name())
	}
	return nil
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
