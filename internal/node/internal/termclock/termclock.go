// Package termclock owns the shared LeaderClock across a node's shard terms
// and the durable node-local <data-dir>/watermark-floor high-watermark file.
//
// Invariants:
//   - All fields of Clock are unexported; mu guards both clock and
//     watermarkFloor on every read and write.
//   - Whenever watermarkFloor is non-zero, any LeaderClock created or returned
//     by Clock, Raise, or RaiseToFloor starts strictly after watermarkFloor
//     (at least watermarkFloor + 1ns).
//   - AdvanceWatermarkFloor ignores zero and non-increasing timestamps; for a
//     strictly greater timestamp in durable mode it atomically writes and syncs
//     <data-dir>/watermark-floor before updating watermarkFloor or advancing
//     clock.
//   - EncodeWatermarkFloor produces a 16-byte big-endian record:
//     "OSMW" + unix nanoseconds (1..math.MaxInt64) + CRC-32C.
//     DecodeWatermarkFloor rejects any wrong length, magic, checksum, or
//     timestamp bound.
package termclock

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"math"
	"path/filepath"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/node/internal/atomicfile"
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
// watermark floor that keeps timestamps monotonic across backward OS clock
// steps and restarts. Every field is unexported.
type Clock struct {
	fs       vfs.FS
	dir      string
	base     clock.Clock
	inMemory bool

	mu             sync.Mutex
	clock          *adjudicator.LeaderClock
	watermarkFloor time.Time
}

// Open creates a Clock backed by base. When inMemory is false, it loads
// <dir>/watermark-floor if present and returns diskerr.ErrDataCorrupted when
// the file cannot be read or fails validation.
func Open(fsys vfs.FS, dir string, base clock.Clock, inMemory bool) (*Clock, error) {
	if base == nil {
		return nil, errors.New("open term clock: clock is nil")
	}
	if !inMemory && fsys == nil {
		return nil, errors.New("open term clock: filesystem is nil")
	}
	var floor time.Time
	if !inMemory {
		var err error
		floor, err = loadFloor(fsys, dir)
		if err != nil {
			return nil, err
		}
	}
	return &Clock{
		fs:             fsys,
		dir:            dir,
		base:           base,
		inMemory:       inMemory,
		watermarkFloor: floor,
	}, nil
}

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
	buf := make([]byte, 0, recordBytes)
	buf = append(buf, magic...)
	buf = binary.BigEndian.AppendUint64(buf, uint64(nanos))
	crc := crc32.Checksum(buf, crcTable)
	return binary.BigEndian.AppendUint32(buf, crc), nil
}

// DecodeWatermarkFloor validates and decodes a 16-byte watermark-floor record.
func DecodeWatermarkFloor(data []byte) (time.Time, error) {
	if len(data) != recordBytes {
		return time.Time{}, fmt.Errorf("decode watermark floor: got %d bytes, want %d", len(data), recordBytes)
	}
	if string(data[:4]) != magic {
		return time.Time{}, errors.New("decode watermark floor: invalid magic")
	}
	wantCRC := binary.BigEndian.Uint32(data[12:16])
	if gotCRC := crc32.Checksum(data[:12], crcTable); gotCRC != wantCRC {
		return time.Time{}, fmt.Errorf("decode watermark floor: checksum %08x does not match %08x", gotCRC, wantCRC)
	}
	nanos := binary.BigEndian.Uint64(data[4:12])
	if nanos == 0 || nanos > math.MaxInt64 {
		return time.Time{}, fmt.Errorf("decode watermark floor: unix nanoseconds %d outside 1..%d", nanos, int64(math.MaxInt64))
	}
	return time.Unix(0, int64(nanos)).UTC(), nil
}

func loadFloor(fsys vfs.FS, dir string) (time.Time, error) {
	path := filepath.Join(dir, FileName)
	info, err := fsys.Stat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return time.Time{}, nil
	}
	if err != nil {
		return time.Time{}, diskerr.Corrupted(fmt.Errorf("stat watermark floor file %s: %w", path, err))
	}
	if info.Size() != recordBytes {
		return time.Time{}, diskerr.Corrupted(fmt.Errorf("watermark floor file %s has %d bytes, want %d", path, info.Size(), recordBytes))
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

// RaiseToFloor creates or advances the shared LeaderClock to
// max(maxAppliedEntryTime, watermarkFloor) + 1ns (or zero when both are zero)
// and returns it.
func (c *Clock) RaiseToFloor(maxAppliedEntryTime time.Time) *adjudicator.LeaderClock {
	c.mu.Lock()
	defer c.mu.Unlock()
	floor := maxAppliedEntryTime.Round(0)
	if !floor.IsZero() {
		floor = floor.Add(time.Nanosecond)
	}
	return c.raiseLocked(floor)
}

// Raise creates or advances the shared LeaderClock to at least floor (and
// strictly past watermarkFloor when watermarkFloor is non-zero) and returns it.
func (c *Clock) Raise(floor time.Time) *adjudicator.LeaderClock {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.raiseLocked(floor.Round(0))
}

// Clock returns the shared LeaderClock, initializing it strictly past
// watermarkFloor if it has not been created yet.
func (c *Clock) Clock() *adjudicator.LeaderClock {
	return c.Raise(time.Time{})
}

func (c *Clock) raiseLocked(floor time.Time) *adjudicator.LeaderClock {
	if !c.watermarkFloor.IsZero() && !floor.After(c.watermarkFloor) {
		floor = c.watermarkFloor.Add(time.Nanosecond)
	}
	if c.clock == nil {
		c.clock = adjudicator.NewLeaderClock(c.base, floor)
	} else {
		c.clock.Advance(floor)
	}
	return c.clock
}

// AdvanceWatermarkFloor durably persists t to <data-dir>/watermark-floor
// whenever t is strictly greater than the recorded floor, and advances the
// active LeaderClock past t so no subsequent timestamp on this node (including
// after a restart with a backward OS clock step) is at or before t.
func (c *Clock) AdvanceWatermarkFloor(t time.Time) error {
	t = t.Round(0).UTC()
	if t.IsZero() {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !t.After(c.watermarkFloor) {
		return nil
	}
	if !c.inMemory {
		encoded, err := EncodeWatermarkFloor(t)
		if err != nil {
			return err
		}
		path := filepath.Join(c.dir, FileName)
		if err := atomicfile.Write(c.fs, c.dir, path, encoded); err != nil {
			return diskerr.WriteFailed(fmt.Errorf("write watermark floor file %s: %w", path, err))
		}
	}
	c.watermarkFloor = t
	if c.clock != nil {
		c.clock.Advance(t.Add(time.Nanosecond))
	}
	return nil
}

// Floor returns the highest durably recorded watermark floor.
func (c *Clock) Floor() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.watermarkFloor
}
