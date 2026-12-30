package termclock

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"syscall"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

type fixedClock struct{ now time.Time }

func (c fixedClock) WallNow() clock.Wall { return clock.WallOf(c.now) }
func (c fixedClock) MonoNow() clock.Mono { return clock.MonoFromElapsed(0) }

func FuzzDecodeWatermarkFloor(f *testing.F) {
	valid, err := EncodeWatermarkFloor(ids.StampOf(time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)))
	if err != nil {
		f.Fatal(err)
	}
	f.Add(valid)
	f.Add([]byte(nil))
	f.Add([]byte("OSMW"))
	badMagic := bytes.Clone(valid)
	badMagic[0] = 'X'
	f.Add(badMagic)
	badCRC := bytes.Clone(valid)
	badCRC[15] ^= 0xff
	f.Add(badCRC)
	f.Add(make([]byte, recordBytes))

	f.Fuzz(func(t *testing.T, data []byte) {
		var got ids.Stamp
		var err error
		fuzzcheck.AllocPerByte(t, len(data), 16, func() {
			got, err = DecodeWatermarkFloor(data)
		})
		if err != nil {
			return
		}
		reencoded, err := EncodeWatermarkFloor(got)
		if err != nil {
			t.Fatalf("EncodeWatermarkFloor(%v) failed after valid decode: %v", got, err)
		}
		if !bytes.Equal(reencoded, data) {
			t.Fatalf("round-trip mismatch: got %x, want %x", reencoded, data)
		}
	})
}

func TestOpenValidationAndDecodeBounds(t *testing.T) {
	t0 := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	if _, err := Open(vfs.NewMem(), "data", nil, false); err == nil {
		t.Fatal("Open with nil clock returned nil error")
	}
	if _, err := Open(nil, "data", fixedClock{now: t0}, false); err == nil {
		t.Fatal("Open with nil filesystem in durable mode returned nil error")
	}

	if _, err := EncodeWatermarkFloor(ids.Stamp(0)); err == nil {
		t.Fatal("EncodeWatermarkFloor(zero) returned nil error")
	}
	if _, err := EncodeWatermarkFloor(ids.Stamp(-1)); err == nil {
		t.Fatal("EncodeWatermarkFloor(negative) returned nil error")
	}
	if _, err := EncodeWatermarkFloor(ids.StampOf(time.Date(2300, 1, 1, 0, 0, 0, 0, time.UTC))); err == nil {
		t.Fatal("EncodeWatermarkFloor(out-of-range) returned nil error")
	}

	withCRC := func(micros uint64) []byte {
		buf := make([]byte, 0, recordBytes)
		buf = append(buf, magic...)
		buf = binary.BigEndian.AppendUint64(buf, micros)
		return binary.BigEndian.AppendUint32(buf, crc32.Checksum(buf, crcTable))
	}
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{"wrong length", []byte("OSMW")},
		{"bad magic", func() []byte { b := withCRC(1); b[0] = 'X'; return b }()},
		{"bad crc", func() []byte { b := withCRC(1); b[15] ^= 1; return b }()},
		{"zero micros", withCRC(0)},
		{"overflow micros", withCRC(math.MaxInt64 + 1)},
	} {
		if _, err := DecodeWatermarkFloor(tc.data); err == nil {
			t.Errorf("DecodeWatermarkFloor(%s) returned nil error", tc.name)
		}
	}
}

func floorOf(c *Clock) opt.Val[ids.Stamp] {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.watermarkFloor
}

func TestClockPersistenceFloorAndRaise(t *testing.T) {
	fsys := vfs.NewMem()
	if err := fsys.Mkdir("data"); err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 12, 23, 18, 0, 0, 0, time.UTC)
	baseStamp := ids.StampOf(base)
	c1, err := Open(fsys, "data", fixedClock{now: base}, false)
	if err != nil {
		t.Fatal(err)
	}
	if floorOf(c1).IsSome() {
		t.Fatalf("initial floor = %v, want None", floorOf(c1))
	}
	// Zero and backward updates are no-ops.
	if err := c1.AdvanceWatermarkFloor(0); err != nil {
		t.Fatal(err)
	}
	tHi := baseStamp.Add(ids.DurationMicrosOf(time.Hour))
	if err := c1.AdvanceWatermarkFloor(tHi); err != nil {
		t.Fatal(err)
	}
	if err := c1.AdvanceWatermarkFloor(tHi.Sub(ids.DurationMicrosOf(time.Minute))); err != nil {
		t.Fatal(err)
	}
	if got := floorOf(c1); got != opt.Some(tHi) {
		t.Fatalf("floor = %v, want Some(%v)", got, tHi)
	}
	// Clock initialized before RaiseToFloor stays strictly past watermarkFloor.
	if got := c1.Clock().StampNow(); got <= tHi {
		t.Fatalf("Clock().StampNow() = %v, want > %v", got, tHi)
	}

	// Reopen with a clock stepped backward and lower maxAppliedEntryTime.
	c2, err := Open(fsys, "data", fixedClock{now: base.Add(-time.Hour)}, false)
	if err != nil {
		t.Fatal(err)
	}
	lc := c2.RaiseToFloor(opt.Some(baseStamp))
	if got := lc.StampNow(); got <= tHi {
		t.Fatalf("RaiseToFloor(base).StampNow() = %v, want > %v", got, tHi)
	}
	// Raising with a higher applied entry time moves the shared clock forward.
	higher := tHi.Add(ids.DurationMicrosOf(2 * time.Hour))
	if got := c2.RaiseToFloor(opt.Some(higher)); got != lc {
		t.Fatal("RaiseToFloor replaced LeaderClock instance")
	}
	if got := lc.StampNow(); got <= higher {
		t.Fatalf("RaiseToFloor(higher).StampNow() = %v, want > %v", got, higher)
	}

	// Write failure leaves in-memory floor and clock unchanged.
	hooked := &vfstest.HookFS{
		Base: fsys,
		OnCreate: func(vfs.FS, string) (vfs.File, error) {
			return nil, syscall.ENOSPC
		},
	}
	cErr, err := Open(hooked, "data", fixedClock{now: base}, false)
	if err != nil {
		t.Fatal(err)
	}
	lcErr := cErr.RaiseToFloor(opt.Some(baseStamp))
	tooHigh := tHi.Add(ids.DurationMicrosOf(5 * time.Hour))
	if err := cErr.AdvanceWatermarkFloor(tooHigh); !errors.Is(err, diskerr.ErrWriteFailed) {
		t.Fatalf("AdvanceWatermarkFloor on ENOSPC = %v, want ErrWriteFailed", err)
	}
	if got := floorOf(cErr); got != opt.Some(tHi) {
		t.Fatalf("floor after failed write = %v, want unchanged Some(%v)", got, tHi)
	}
	if got := lcErr.StampNow(); got >= tooHigh {
		t.Fatalf("LeaderClock stamp after failed write = %v, want < %v", got, tooHigh)
	}

	// Corrupt file size fails Open with ErrDataCorrupted.
	if err := fsys.Remove("data/" + FileName); err != nil {
		t.Fatal(err)
	}
	f, err := fsys.Create("data/" + FileName)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("short")); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(fsys, "data", fixedClock{now: base}, false); !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Fatalf("Open with truncated file = %v, want ErrDataCorrupted", err)
	}
}
