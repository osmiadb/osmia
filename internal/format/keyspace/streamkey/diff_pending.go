package streamkey

import (
	"encoding/binary"
	"fmt"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

// StreamDiffPendingValueSize is the encoded byte length of a DiffPending value:
// an 8-byte big-endian Cursor and a 1-byte NeedsPass flag.
const StreamDiffPendingValueSize = 8 + 1

// DiffPending is the value of the stream_meta diff_pending key (sub-mark 0x04).
// It drives bounded, non-starving scattered retirement across a stream:
// Cursor is the next stream position to scan, and NeedsPass records that
// another range deletion arrived while a pass was already past position 0.
type DiffPending struct {
	Cursor    ids.StreamPos
	NeedsPass bool
}

// StreamDiffPendingKey returns the stream_meta diff_pending key of streamID.
func StreamDiffPendingKey(streamID ids.ObjectID) []byte {
	return append(StreamMetaPrefix(streamID), streamShardDiffPendingMark)
}

// DecodeStreamDiffPendingKey reads a key created by StreamDiffPendingKey.
func DecodeStreamDiffPendingKey(key []byte) (streamID ids.ObjectID, err error) {
	streamID, _, err = cutStreamMetaKey(key, streamShardDiffPendingMark, 0, "of a pending scattered retirement")
	return streamID, err
}

// EncodeDiffPending encodes v into its canonical 9-byte representation.
func EncodeDiffPending(v DiffPending) []byte {
	out := binary.BigEndian.AppendUint64(make([]byte, 0, StreamDiffPendingValueSize), uint64(v.Cursor))
	if v.NeedsPass {
		return append(out, 1)
	}
	return append(out, 0)
}

// DecodeDiffPending decodes a value created by EncodeDiffPending.
func DecodeDiffPending(value []byte) (DiffPending, error) {
	if len(value) != StreamDiffPendingValueSize {
		return DiffPending{}, fmt.Errorf("decode the pending scattered retirement value: it has %d bytes, want %d", len(value), StreamDiffPendingValueSize)
	}
	switch value[8] {
	case 0:
		return DiffPending{Cursor: ids.StreamPos(binary.BigEndian.Uint64(value))}, nil
	case 1:
		return DiffPending{Cursor: ids.StreamPos(binary.BigEndian.Uint64(value)), NeedsPass: true}, nil
	default:
		return DiffPending{}, fmt.Errorf("decode the pending scattered retirement value: the needs_pass flag %d is not 0 or 1", value[8])
	}
}

// NextDiffPending returns the DiffPending value to write when a new range
// deletion fires on a stream. When existing is absent it returns {0, false}.
// When existing is present it preserves Cursor and sets NeedsPass when the
// active pass is already past position 0 or already flagged, avoiding cursor
// resets that would starve high positions.
func NextDiffPending(existing opt.Val[DiffPending]) DiffPending {
	if cur, ok := existing.Get(); ok {
		return DiffPending{Cursor: cur.Cursor, NeedsPass: cur.NeedsPass || cur.Cursor > 0}
	}
	return DiffPending{}
}
