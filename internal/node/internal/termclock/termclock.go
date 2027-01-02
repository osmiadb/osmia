// Package termclock owns the shared LeaderClock across a node's shard terms
// and the durable node-local <data-dir>/watermark-floor high-watermark file.
//
// Invariants:
//   - All fields of Clock are unexported; mu guards both clock and
//     watermarkFloor on every read and write.
//   - Whenever watermarkFloor is present, any LeaderClock created or returned
//     by Clock, Raise, or RaiseToFloor starts strictly after watermarkFloor
//     (at least watermarkFloor + 1us).
//   - AdvanceWatermarkFloor ignores non-increasing stamps; for a strictly
//     greater stamp in durable mode it atomically writes and syncs
//     <data-dir>/watermark-floor before updating watermarkFloor or advancing
//     clock.
//   - EncodeWatermarkFloor produces a 16-byte big-endian record:
//     "OSMW" + unix nanoseconds (1..math.MaxInt64) + CRC-32C.
//     DecodeWatermarkFloor rejects any wrong length, magic, checksum, or
//     timestamp bound.
//   - OpenWithShardClocks is test-only and does not preserve node-wide deadline
//     promises: Clock(), ReserveClosedCut, AdvanceWatermarkFloor, and Now
//     remain on the primary clock.
package termclock

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"maps"
	"math"
	"path/filepath"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/environment/atomicfile"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

// FileName is the node-local durable high-watermark file name in the data
// directory.
const FileName = "watermark-floor"

const (
	magic       = "OSMW"
	recordBytes = 4 + 8 + 4
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// Clock owns the shared LeaderClock for a node's shard terms and the durable
// watermark floor that keeps stamps monotonic across backward OS clock steps
// and restarts. Every field is unexported.
type Clock struct {
	fs       vfs.FS
	dir      string
	base     clock.Clock
	inMemory bool

	mu             sync.Mutex
	clock          *adjudicator.LeaderClock
	shardBases     map[ids.ShardID]clock.Clock
	shardClocks    map[ids.ShardID]*adjudicator.LeaderClock
	watermarkFloor opt.Val[ids.Stamp]
}

// Open creates a Clock backed by base. When inMemory is false, it loads
// <dir>/watermark-floor if present and returns diskerr.ErrDataCorrupted when
// the file cannot be read or fails validation.
func Open(fsys vfs.FS, dir string, base clock.Clock, inMemory bool) (*Clock, error) {
	return OpenWithShardClocks(fsys, dir, base, inMemory, nil)
}

// OpenWithShardClocks creates a Clock backed by base with independent
// per-shard clocks for the entries in shards.
//
// This constructor is test-only and does not preserve node-wide deadline
// promises: Clock(), ReserveClosedCut, AdvanceWatermarkFloor, and Now remain
// on the primary clock.
func OpenWithShardClocks(fsys vfs.FS, dir string, base clock.Clock, inMemory bool, shards map[ids.ShardID]clock.Clock) (*Clock, error) {
	if base == nil {
		return nil, errors.New("open term clock: clock is nil")
	}
	if !inMemory && fsys == nil {
		return nil, errors.New("open term clock: filesystem is nil")
	}
	for id, sc := range shards {
		if sc == nil {
			return nil, fmt.Errorf("open term clock: clock for shard %q is nil", id)
		}
	}
	var floor opt.Val[ids.Stamp]
	if !inMemory {
		var err error
		floor, err = loadFloor(fsys, dir)
		if err != nil {
			return nil, err
		}
	}
	var shardBases map[ids.ShardID]clock.Clock
	if len(shards) > 0 {
		shardBases = maps.Clone(shards)
	}
	return &Clock{
		fs:             fsys,
		dir:            dir,
		base:           base,
		inMemory:       inMemory,
		shardBases:     shardBases,
		watermarkFloor: floor,
	}, nil
}

// EncodeWatermarkFloor encodes s as a 16-byte big-endian record:
// "OSMW" + unix nanoseconds (1..math.MaxInt64) + CRC-32C.
func EncodeWatermarkFloor(s ids.Stamp) ([]byte, error) {
	t := s.Time()
	sec := t.Unix()
	nsec := int64(t.Nanosecond())
	const maxSec = math.MaxInt64 / int64(time.Second)
	const maxRem = math.MaxInt64 % int64(time.Second)
	if sec < 0 || sec > maxSec || (sec == maxSec && nsec > maxRem) {
		return nil, fmt.Errorf("encode watermark floor: stamp %d is outside unix nanosecond bounds", s)
	}
	nanos := sec*int64(time.Second) + nsec
	if nanos <= 0 {
		return nil, fmt.Errorf("encode watermark floor: stamp %d must be after the unix epoch", s)
	}
	buf := make([]byte, 0, recordBytes)
	buf = append(buf, magic...)
	buf = binary.BigEndian.AppendUint64(buf, uint64(nanos))
	crc := crc32.Checksum(buf, crcTable)
	return binary.BigEndian.AppendUint32(buf, crc), nil
}

// DecodeWatermarkFloor validates and decodes a 16-byte watermark-floor record.
func DecodeWatermarkFloor(data []byte) (ids.Stamp, error) {
	if len(data) != recordBytes {
		return 0, fmt.Errorf("decode watermark floor: got %d bytes, want %d", len(data), recordBytes)
	}
	if string(data[:4]) != magic {
		return 0, errors.New("decode watermark floor: invalid magic")
	}
	wantCRC := binary.BigEndian.Uint32(data[12:16])
	if gotCRC := crc32.Checksum(data[:12], crcTable); gotCRC != wantCRC {
		return 0, fmt.Errorf("decode watermark floor: checksum %08x does not match %08x", gotCRC, wantCRC)
	}
	nanos := binary.BigEndian.Uint64(data[4:12])
	if nanos == 0 || nanos > math.MaxInt64 {
		return 0, fmt.Errorf("decode watermark floor: unix nanoseconds %d outside 1..%d", nanos, int64(math.MaxInt64))
	}
	return ids.StampOf(time.Unix(0, int64(nanos)).UTC()), nil
}

func loadFloor(fsys vfs.FS, dir string) (opt.Val[ids.Stamp], error) {
	path := filepath.Join(dir, FileName)
	info, err := fsys.Stat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return opt.None[ids.Stamp](), nil
	}
	if err != nil {
		return opt.None[ids.Stamp](), diskerr.Corrupted(fmt.Errorf("stat watermark floor file %s: %w", path, err))
	}
	if info.Size() != recordBytes {
		return opt.None[ids.Stamp](), diskerr.Corrupted(fmt.Errorf("watermark floor file %s has %d bytes, want %d", path, info.Size(), recordBytes))
	}
	data, err := vfs.ReadFile(fsys, path)
	if err != nil {
		return opt.None[ids.Stamp](), diskerr.Corrupted(fmt.Errorf("read watermark floor file %s: %w", path, err))
	}
	s, err := DecodeWatermarkFloor(data)
	if err != nil {
		return opt.None[ids.Stamp](), diskerr.Corrupted(fmt.Errorf("decode watermark floor file %s: %w", path, err))
	}
	return opt.Some(s), nil
}

// RaiseToFloor creates or advances the shared LeaderClock to
// max(maxAppliedEntryStamp, watermarkFloor) + 1us (or None when both are None)
// and returns it.
func (c *Clock) RaiseToFloor(maxAppliedEntryStamp opt.Val[ids.Stamp]) *adjudicator.LeaderClock {
	c.mu.Lock()
	defer c.mu.Unlock()
	var floor opt.Val[ids.Stamp]
	if s, ok := maxAppliedEntryStamp.Get(); ok {
		floor = opt.Some(s.Next())
	}
	return c.raiseLocked(floor)
}

// Raise creates or advances the shared LeaderClock to at least floor (and
// strictly past watermarkFloor when watermarkFloor is set) and returns it.
func (c *Clock) Raise(floor opt.Val[ids.Stamp]) *adjudicator.LeaderClock {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.raiseLocked(floor)
}

// ForShard returns the LeaderClock for shard id, creating or advancing it to
// at least floor (and strictly past watermarkFloor when set). When no
// per-shard clocks were configured with OpenWithShardClocks, ForShard returns
// the single node-wide LeaderClock via Raise(floor).
func (c *Clock) ForShard(id ids.ShardID, floor opt.Val[ids.Stamp]) *adjudicator.LeaderClock {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.shardBases == nil {
		return c.raiseLocked(floor)
	}
	sb, ok := c.shardBases[id]
	if !ok {
		return c.raiseLocked(floor)
	}
	floor = c.clampToWatermarkFloor(floor)
	if c.shardClocks == nil {
		c.shardClocks = make(map[ids.ShardID]*adjudicator.LeaderClock, len(c.shardBases))
	}
	lc := c.shardClocks[id]
	if lc == nil {
		lc = adjudicator.NewLeaderClock(sb, floor)
		c.shardClocks[id] = lc
	} else if f, has := floor.Get(); has {
		lc.Advance(f)
	}
	return lc
}

// Clock returns the shared LeaderClock, initializing it strictly past
// watermarkFloor if it has not been created yet.
func (c *Clock) Clock() *adjudicator.LeaderClock {
	return c.Raise(opt.None[ids.Stamp]())
}

func (c *Clock) clampToWatermarkFloor(floor opt.Val[ids.Stamp]) opt.Val[ids.Stamp] {
	if wf, ok := c.watermarkFloor.Get(); ok {
		if f, has := floor.Get(); !has || f <= wf {
			return opt.Some(wf.Next())
		}
	}
	return floor
}

func (c *Clock) raiseLocked(floor opt.Val[ids.Stamp]) *adjudicator.LeaderClock {
	floor = c.clampToWatermarkFloor(floor)
	if c.clock == nil {
		c.clock = adjudicator.NewLeaderClock(c.base, floor)
	} else if f, ok := floor.Get(); ok {
		c.clock.Advance(f)
	}
	return c.clock
}

// AdvanceWatermarkFloor durably persists s to <data-dir>/watermark-floor
// whenever s is strictly greater than the recorded floor, and advances the
// active LeaderClock past s so no subsequent stamp on this node (including
// after a restart with a backward OS clock step) is at or before s.
func (c *Clock) AdvanceWatermarkFloor(s ids.Stamp) error {
	if s <= 0 {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if wf, ok := c.watermarkFloor.Get(); ok && s <= wf {
		return nil
	}
	if !c.inMemory {
		encoded, err := EncodeWatermarkFloor(s)
		if err != nil {
			return err
		}
		path := filepath.Join(c.dir, FileName)
		if err := atomicfile.Write(c.fs, c.dir, path, encoded); err != nil {
			return diskerr.WriteFailed(fmt.Errorf("write watermark floor file %s: %w", path, err))
		}
	}
	c.watermarkFloor = opt.Some(s)
	if c.clock != nil {
		c.clock.Advance(s.Next())
	}
	return nil
}
