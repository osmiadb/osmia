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
	"github.com/osmiadb/osmia/internal/format/shardmap"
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

func TestOpenWithShardClocksAndForShard(t *testing.T) {
	t0 := time.Date(2026, 12, 23, 18, 0, 0, 0, time.UTC)
	s0 := ids.StampOf(t0)

	if _, err := OpenWithShardClocks(vfs.NewMem(), "data", fixedClock{now: t0}, true, map[ids.ShardID]clock.Clock{
		shardmap.GlobalID: nil,
	}); err == nil {
		t.Fatal("OpenWithShardClocks with nil shard clock returned nil error")
	}

	// Empty shard map keeps ForShard on the single shared primary clock.
	shared, err := OpenWithShardClocks(vfs.NewMem(), "data", fixedClock{now: t0}, true, map[ids.ShardID]clock.Clock{})
	if err != nil {
		t.Fatal(err)
	}
	if a, b := shared.ForShard(shardmap.GlobalID, opt.None[ids.Stamp]()), shared.ForShard("shard_1", opt.None[ids.Stamp]()); a != b || a != shared.Clock() {
		t.Fatal("empty OpenWithShardClocks did not return shared primary LeaderClock")
	}

	// Independent per-shard clocks do not advance each other, and mutating the
	// caller's map after open has no effect.
	override := map[ids.ShardID]clock.Clock{
		shardmap.GlobalID: fixedClock{now: t0.Add(20 * time.Second)},
		"shard_1":         fixedClock{now: t0.Add(10 * time.Second)},
		"shard_2":         fixedClock{now: t0},
	}
	tc, err := OpenWithShardClocks(vfs.NewMem(), "data", fixedClock{now: t0}, true, override)
	if err != nil {
		t.Fatal(err)
	}
	delete(override, "shard_2")
	override["shard_3"] = fixedClock{now: t0.Add(time.Hour)}

	lcG := tc.ForShard(shardmap.GlobalID, opt.None[ids.Stamp]())
	lc1 := tc.ForShard("shard_1", opt.None[ids.Stamp]())
	lc2 := tc.ForShard("shard_2", opt.None[ids.Stamp]())
	lc3 := tc.ForShard("shard_3", opt.None[ids.Stamp]())
	if lcG == lc1 || lc1 == lc2 || lcG == lc2 {
		t.Fatal("overridden shards shared a LeaderClock instance")
	}
	if lc3 != tc.Clock() {
		t.Fatal("non-overridden shard added after open did not use primary clock")
	}
	if gotG, got1, got2 := lcG.StampNow(), lc1.StampNow(), lc2.StampNow(); gotG < s0.Add(ids.DurationMicrosOf(20*time.Second)) || got1 < s0.Add(ids.DurationMicrosOf(10*time.Second)) || got2 != s0 {
		t.Fatalf("initial shard stamps = (G=%v, s1=%v, s2=%v), base=%v", gotG, got1, got2, s0)
	}
	// Re-fetching the same shard returns the same instance and advances only it.
	bump := s0.Add(ids.DurationMicrosOf(30 * time.Second))
	if got := tc.ForShard("shard_1", opt.Some(bump)); got != lc1 {
		t.Fatal("ForShard replaced existing shard LeaderClock")
	}
	if lc1.StampNow() < bump || lc2.StampNow() != s0 {
		t.Fatalf("advancing shard_1 affected shard_2: s1=%v s2=%v bump=%v", lc1.StampNow(), lc2.StampNow(), bump)
	}

	// Persistent watermarkFloor still clamps newly created shard clocks.
	fsys := vfs.NewMem()
	if err := fsys.Mkdir("data"); err != nil {
		t.Fatal(err)
	}
	cBase, err := Open(fsys, "data", fixedClock{now: t0}, false)
	if err != nil {
		t.Fatal(err)
	}
	wf := s0.Add(ids.DurationMicrosOf(time.Minute))
	if err := cBase.AdvanceWatermarkFloor(wf); err != nil {
		t.Fatal(err)
	}
	cReopen, err := OpenWithShardClocks(fsys, "data", fixedClock{now: t0}, false, map[ids.ShardID]clock.Clock{
		"shard_2": fixedClock{now: t0},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := cReopen.ForShard("shard_2", opt.Some(s0)).StampNow(); got <= wf {
		t.Fatalf("shard_2 stamp %v did not honor persisted watermarkFloor %v", got, wf)
	}
}
