package node

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"math"
	"path/filepath"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/node/internal/atomicfile"
)

// WatermarkFloorFile is the node-local durable high-watermark file name in the
// data directory.
const WatermarkFloorFile = "watermark-floor"

const (
	watermarkFloorMagic = "OSMW"
	watermarkFloorBytes = 4 + 8 + 4
)

// EncodeWatermarkFloor encodes t as a 16-byte big-endian record:
// "OSMW" + unix nanoseconds (1..math.MaxInt64) + CRC-32C.
func EncodeWatermarkFloor(t time.Time) ([]byte, error) {
	t = t.Round(0).UTC()
	sec := t.Unix()
	nsec := int64(t.Nanosecond())
	const maxSec = math.MaxInt64 / int64(time.Second)
	const maxRem = math.MaxInt64 % int64(time.Second)
	if sec < 0 || sec > maxSec || (sec == maxSec && nsec > maxRem) {
		return nil, fmt.Errorf("encode watermark floor: timestamp %s is outside unix nanosecond bounds", t.Format(time.RFC3339Nano))
	}
	nanos := sec*int64(time.Second) + nsec
	if nanos <= 0 {
		return nil, fmt.Errorf("encode watermark floor: timestamp %s must be after the unix epoch", t.Format(time.RFC3339Nano))
	}
	buf := make([]byte, 0, watermarkFloorBytes)
	buf = append(buf, watermarkFloorMagic...)
	buf = binary.BigEndian.AppendUint64(buf, uint64(nanos))
	crc := crc32.Checksum(buf, crc32.MakeTable(crc32.Castagnoli))
	return binary.BigEndian.AppendUint32(buf, crc), nil
}

// DecodeWatermarkFloor validates and decodes a 16-byte watermark-floor record.
func DecodeWatermarkFloor(data []byte) (time.Time, error) {
	if len(data) != watermarkFloorBytes {
		return time.Time{}, fmt.Errorf("decode watermark floor: got %d bytes, want %d", len(data), watermarkFloorBytes)
	}
	if string(data[:4]) != watermarkFloorMagic {
		return time.Time{}, errors.New("decode watermark floor: invalid magic")
	}
	wantCRC := binary.BigEndian.Uint32(data[12:16])
	if gotCRC := crc32.Checksum(data[:12], crc32.MakeTable(crc32.Castagnoli)); gotCRC != wantCRC {
		return time.Time{}, fmt.Errorf("decode watermark floor: checksum %08x does not match %08x", gotCRC, wantCRC)
	}
	nanos := binary.BigEndian.Uint64(data[4:12])
	if nanos == 0 || nanos > math.MaxInt64 {
		return time.Time{}, fmt.Errorf("decode watermark floor: unix nanoseconds %d outside 1..%d", nanos, int64(math.MaxInt64))
	}
	return time.Unix(0, int64(nanos)).UTC(), nil
}

func loadWatermarkFloor(fsys vfs.FS, dir string) (time.Time, error) {
	path := filepath.Join(dir, WatermarkFloorFile)
	info, err := fsys.Stat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return time.Time{}, nil
	}
	if err != nil {
		return time.Time{}, diskerr.Corrupted(fmt.Errorf("stat watermark floor file %s: %w", path, err))
	}
	if info.Size() != watermarkFloorBytes {
		return time.Time{}, diskerr.Corrupted(fmt.Errorf("watermark floor file %s has %d bytes, want %d", path, info.Size(), watermarkFloorBytes))
	}
	data, err := vfs.ReadFile(fsys, path)
	if err != nil {
		return time.Time{}, diskerr.Corrupted(fmt.Errorf("read watermark floor file %s: %w", path, err))
	}
	t, err := DecodeWatermarkFloor(data)
	if err != nil {
		return time.Time{}, diskerr.Corrupted(fmt.Errorf("decode watermark floor file %s: %w", path, err))
	}
	return t, nil
}

// watermarkFloorOf returns the highest durably recorded watermark floor.
func watermarkFloorOf(n *Node) time.Time {
	n.clockMu.Lock()
	defer n.clockMu.Unlock()
	return n.watermarkFloor
}

// AdvanceWatermarkFloor durably persists t to <data-dir>/watermark-floor
// whenever t is strictly greater than the recorded floor, and advances the
// active LeaderClock past t so no subsequent timestamp on this node (including
// after a restart with a backward OS clock step) is at or before t.
func (n *Node) AdvanceWatermarkFloor(t time.Time) error {
	t = t.Round(0).UTC()
	if t.IsZero() {
		return nil
	}
	n.clockMu.Lock()
	defer n.clockMu.Unlock()
	if !t.After(n.watermarkFloor) {
		return nil
	}
	if !n.o.InMemory {
		encoded, err := EncodeWatermarkFloor(t)
		if err != nil {
			return err
		}
		path := filepath.Join(n.o.Dir, WatermarkFloorFile)
		if err := atomicfile.Write(n.o.FS, n.o.Dir, path, encoded); err != nil {
			return diskerr.WriteFailed(fmt.Errorf("write watermark floor file %s: %w", path, err))
		}
	}
	n.watermarkFloor = t
	if n.clock != nil {
		n.clock.Advance(t.Add(time.Nanosecond))
	}
	return nil
}

// CloseShardTime closes the leader timestamp on shardID and waits until every
// entry on shardID with LeaderTime <= closed is durably committed.
func (n *Node) CloseShardTime(ctx context.Context, shardID ids.ShardID) (time.Time, error) {
	sh := n.byID[shardID]
	if sh == nil {
		return time.Time{}, fmt.Errorf("close shard time: unknown shard %q", shardID)
	}
	adj, err := sh.leading()
	if err != nil {
		return time.Time{}, err
	}
	return adj.CloseTime(ctx)
}

// ReserveClosedCut reserves a single closed timestamp across the node's shared
// LeaderClock and waits until every shard's already-appended entries are
// durably committed in the WAL. After ReserveClosedCut returns closed, no
// shard on this node can commit an entry with LeaderTime <= closed.
func (n *Node) ReserveClosedCut(ctx context.Context) (time.Time, error) {
	adjs := make([]*adjudicator.Adjudicator, len(n.shards))
	for i, sh := range n.shards {
		adj, err := sh.leading()
		if err != nil {
			return time.Time{}, err
		}
		adjs[i] = adj
	}
	closed := n.termClock(time.Time{}).ReserveClosedTime()
	for _, adj := range adjs {
		if err := adj.WaitClosed(ctx); err != nil {
			return time.Time{}, err
		}
	}
	return closed, nil
}
