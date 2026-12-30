package uptime_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io/fs"
	"math"
	"path/filepath"
	"reflect"
	"syscall"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/node/internal/uptime"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

type manualClock struct {
	now  time.Time
	mono time.Duration
}

func (c *manualClock) WallNow() clock.Wall { return clock.WallOf(c.now) }
func (c *manualClock) MonoNow() clock.Mono { return clock.MonoFromElapsed(c.mono) }

func (c *manualClock) set(t time.Time) { c.now = t }

func (c *manualClock) setMono(d time.Duration) { c.mono = d }

func (c *manualClock) advance(d time.Duration) {
	c.now = c.now.Add(d)
	c.mono += d
}

func TestOpenMintsFreshTimelineOnMissingAndNonEmptyDir(t *testing.T) {
	fsys := vfs.NewMem()
	if err := fsys.Mkdir("data"); err != nil {
		t.Fatal(err)
	}
	// Create an unrelated file to represent a non-empty data directory.
	f, err := fsys.Create("data/existing")
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	clk := &manualClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	tr, err := uptime.Open(fsys, "data", clk, false)
	if err != nil {
		t.Fatal(err)
	}
	if tr.TimelineID().IsZero() {
		t.Fatal("expected non-zero TimelineID")
	}
	if got := tr.Now(); got != 0 {
		t.Fatalf("initial uptime = %s, want 0", got)
	}
	if err := tr.Save(); err != nil {
		t.Fatal(err)
	}
	// Reopen with a different missing dir should mint a different TimelineID.
	tr2, err := uptime.Open(fsys, "data", clk, false)
	if err != nil {
		t.Fatal(err)
	}
	if tr2.TimelineID() != tr.TimelineID() {
		t.Fatalf("reopened TimelineID = %s, want %s", tr2.TimelineID(), tr.TimelineID())
	}
}

func TestUptimeExcludesDowntimeAndHandlesBackwardJump(t *testing.T) {
	fsys := vfs.NewMem()
	if err := fsys.Mkdir("data"); err != nil {
		t.Fatal(err)
	}
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clk := &manualClock{now: t0}

	tr, err := uptime.Open(fsys, "data", clk, false)
	if err != nil {
		t.Fatal(err)
	}
	clk.advance(30 * time.Second)
	if got := tr.Now(); got != 30*time.Second {
		t.Fatalf("uptime after +30s = %s, want 30s", got)
	}
	// Backward wall-clock jump adds 0 and leaves monotonic progress intact.
	clk.set(t0.Add(-10 * time.Second))
	if got := tr.Now(); got != 30*time.Second {
		t.Fatalf("uptime after backward wall jump = %s, want 30s", got)
	}
	clk.advance(5 * time.Second)
	if got := tr.Now(); got != 35*time.Second {
		t.Fatalf("uptime after +5s from backward wall jump = %s, want 35s", got)
	}
	// Backward monotonic jump adds 0 and re-anchors lastClock so subsequent
	// forward monotonic readings advance from the re-anchored point.
	clk.setMono(10 * time.Second)
	if got := tr.Now(); got != 35*time.Second {
		t.Fatalf("uptime after backward monotonic jump = %s, want 35s", got)
	}
	clk.advance(5 * time.Second)
	if got := tr.Now(); got != 40*time.Second {
		t.Fatalf("uptime after +5s from re-anchored monotonic clock = %s, want 40s", got)
	}
	if err := tr.Save(); err != nil {
		t.Fatal(err)
	}

	// Simulate 48 hours of process downtime before reopen.
	clk.set(t0.Add(48 * time.Hour))
	reopened, err := uptime.Open(fsys, "data", clk, false)
	if err != nil {
		t.Fatal(err)
	}
	if got := reopened.Now(); got != 40*time.Second {
		t.Fatalf("uptime after 48h downtime = %s, want 40s", got)
	}
}

func TestUptimeIgnoresWallClockJump(t *testing.T) {
	fsys := vfs.NewMem()
	if err := fsys.Mkdir("data"); err != nil {
		t.Fatal(err)
	}
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clk := &manualClock{now: t0}
	tr, err := uptime.Open(fsys, "data", clk, false)
	if err != nil {
		t.Fatal(err)
	}
	clk.set(t0.Add(20 * 24 * time.Hour))
	if got := tr.Now(); got != 0 {
		t.Fatalf("uptime after +20d wall jump = %s, want 0", got)
	}
	wrote, err := tr.SaveIfDue()
	if err != nil {
		t.Fatal(err)
	}
	if wrote {
		t.Fatal("SaveIfDue wrote after +20d wall jump with 0 monotonic progress")
	}
	clk.advance(time.Minute)
	if got := tr.Now(); got != time.Minute {
		t.Fatalf("uptime after +1m monotonic advance = %s, want 1m0s", got)
	}
}

func TestStampsPersistAndSortDeterministically(t *testing.T) {
	fsys := vfs.NewMem()
	if err := fsys.Mkdir("data"); err != nil {
		t.Fatal(err)
	}
	clk := &manualClock{now: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)}
	tr, err := uptime.Open(fsys, "data", clk, false)
	if err != nil {
		t.Fatal(err)
	}
	var d1, d2 uptime.PartDigest
	d1[0] = 0x01
	d2[0] = 0x02
	tr.SetCpart("shard_2", d2, uptime.CpartStamp{MarkedAt: time.Second, DeletedAt: opt.Some(2 * time.Second)})
	tr.SetCpart("shard_1", d1, uptime.CpartStamp{MarkedAt: 3 * time.Second})
	tr.SetSeg("shard_2", logentry.StreamID(9), ids.StreamPos(10), 4*time.Second)
	tr.SetSeg("shard_1", logentry.StreamID(1), ids.StreamPos(2), 5*time.Second)
	if err := tr.Save(); err != nil {
		t.Fatal(err)
	}

	reopened, err := uptime.Open(fsys, "data", clk, false)
	if err != nil {
		t.Fatal(err)
	}
	st, ok := reopened.Cpart("shard_2", d2)
	if !ok || st.MarkedAt != time.Second {
		t.Fatalf("Cpart shard_2 = (%+v, %v), want marked 1s", st, ok)
	}
	if del, has := st.DeletedAt.Get(); !has || del != 2*time.Second {
		t.Fatalf("Cpart shard_2 deleted = (%s, %v), want 2s", del, has)
	}
	st1, ok := reopened.Cpart("shard_1", d1)
	if !ok || st1.MarkedAt != 3*time.Second || st1.DeletedAt.IsSome() {
		t.Fatalf("Cpart shard_1 = (%+v, %v), want marked 3s with unset deleted", st1, ok)
	}
	segAt, ok := reopened.Seg("shard_1", logentry.StreamID(1), ids.StreamPos(2))
	if !ok || segAt != 5*time.Second {
		t.Fatalf("Seg shard_1 = (%s, %v), want 5s", segAt, ok)
	}
	reopened.DeleteCpart("shard_1", d1)
	reopened.DeleteSeg("shard_1", logentry.StreamID(1), ids.StreamPos(2))
	if _, ok := reopened.Cpart("shard_1", d1); ok {
		t.Fatal("expected deleted cpart to be absent")
	}
	if _, ok := reopened.Seg("shard_1", logentry.StreamID(1), ids.StreamPos(2)); ok {
		t.Fatal("expected deleted seg to be absent")
	}
	cparts := reopened.Cparts()
	segs := reopened.Segs()
	if len(cparts) != 1 || cparts[0].Key.Shard != "shard_2" || len(segs) != 1 || segs[0].Key.Shard != "shard_2" {
		t.Fatalf("unexpected remaining entries: cparts=%+v segs=%+v", cparts, segs)
	}
}

func TestSaveIfDueRateLimitsAndInMemorySkipsDisk(t *testing.T) {
	clk := &manualClock{now: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)}
	memTr, err := uptime.Open(nil, "", clk, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := memTr.Save(); err != nil {
		t.Fatal(err)
	}
	clk.advance(10 * time.Minute)
	if wrote, err := memTr.SaveIfDue(); err != nil || wrote {
		t.Fatalf("inMemory SaveIfDue = (%v, %v), want (false, nil)", wrote, err)
	}

	fsys := vfs.NewMem()
	if err := fsys.Mkdir("data"); err != nil {
		t.Fatal(err)
	}
	tr, err := uptime.Open(fsys, "data", clk, false)
	if err != nil {
		t.Fatal(err)
	}
	// Frozen clock: 0 writes.
	if wrote, err := tr.SaveIfDue(); err != nil || wrote {
		t.Fatalf("frozen SaveIfDue = (%v, %v), want (false, nil)", wrote, err)
	}
	// Less than 1 minute: 0 writes.
	clk.advance(uptime.SaveInterval - time.Nanosecond)
	if wrote, err := tr.SaveIfDue(); err != nil || wrote {
		t.Fatalf("under-interval SaveIfDue = (%v, %v), want (false, nil)", wrote, err)
	}
	// Exactly 1 minute: 1 write, then immediate second call writes nothing.
	clk.advance(time.Nanosecond)
	if wrote, err := tr.SaveIfDue(); err != nil || !wrote {
		t.Fatalf("at-interval SaveIfDue = (%v, %v), want (true, nil)", wrote, err)
	}
	if wrote, err := tr.SaveIfDue(); err != nil || wrote {
		t.Fatalf("repeat SaveIfDue = (%v, %v), want (false, nil)", wrote, err)
	}
}

func TestOpenReturnsDataCorruptedAndSaveReturnsWriteFailed(t *testing.T) {
	fsys := vfs.NewMem()
	if err := fsys.Mkdir("data"); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join("data", uptime.FileName)
	f, err := fsys.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("not an uptime file")); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := uptime.Open(fsys, "data", clock.Real{}, false); !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Fatalf("corrupt Open error = %v, want diskerr.ErrDataCorrupted", err)
	}

	// Verify write/sync/rename failure marks ErrWriteFailed and stale .tmp is removed.
	clean := vfs.NewMem()
	if err := clean.Mkdir("data"); err != nil {
		t.Fatal(err)
	}
	tmp, err := clean.Create(path + ".tmp")
	if err != nil {
		t.Fatal(err)
	}
	if err := tmp.Close(); err != nil {
		t.Fatal(err)
	}
	tr, err := uptime.Open(clean, "data", clock.Real{}, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := tr.Save(); err != nil {
		t.Fatalf("Save with stale .tmp failed: %v", err)
	}
	if _, err := clean.Stat(path + ".tmp"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("expected stale .tmp to be gone, stat err = %v", err)
	}

	hooked := &vfstest.HookFS{
		Base: clean,
		OnCreate: func(vfs.FS, string) (vfs.File, error) {
			return nil, syscall.ENOSPC
		},
	}
	faultTr, err := uptime.Open(hooked, "data", clock.Real{}, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := faultTr.Save(); !errors.Is(err, diskerr.ErrWriteFailed) {
		t.Fatalf("Save on ENOSPC = %v, want diskerr.ErrWriteFailed", err)
	}
}

func TestDecodeRejectsMalformedPayloads(t *testing.T) {
	valid, err := uptime.Encode(uptime.State{
		TimelineID: uptime.TimelineID{1, 2, 3},
		Uptime:     42 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	withCRC := func(b []byte) []byte {
		out := bytes.Clone(b)
		crc := crc32.Checksum(out[:len(out)-4], crc32.MakeTable(crc32.Castagnoli))
		binary.BigEndian.PutUint32(out[len(out)-4:], crc)
		return out
	}

	// Huge cpartCount and segCount rejected before allocation.
	for _, tc := range []struct {
		name string
		off  int
	}{
		{"cpartCount", 44},
		{"segCount", 48},
	} {
		hugeCount := bytes.Clone(valid)
		binary.BigEndian.PutUint32(hugeCount[tc.off:tc.off+4], 1<<17)
		hugeCount = withCRC(hugeCount)
		var decodeErr error
		fuzzcheck.AllocPerByte(t, len(hugeCount), 128, func() {
			_, decodeErr = uptime.Decode(hugeCount)
		})
		if decodeErr == nil {
			t.Fatalf("expected huge %s to fail", tc.name)
		}
	}

	// uptime > MaxInt64 rejected.
	bigUptime := bytes.Clone(valid)
	binary.BigEndian.PutUint64(bigUptime[28:36], math.MaxInt64+1)
	bigUptime = withCRC(bigUptime)
	if _, err := uptime.Decode(bigUptime); err == nil {
		t.Fatal("expected uptime_nanos > MaxInt64 to fail")
	}

	// Wrong version (including former version 1) rejected.
	for _, ver := range []uint32{1, 3} {
		badVer := bytes.Clone(valid)
		binary.BigEndian.PutUint32(badVer[8:12], ver)
		badVer = withCRC(badVer)
		if _, err := uptime.Decode(badVer); err == nil {
			t.Fatalf("expected bad version %d to fail", ver)
		}
	}

	// Bad CRC rejected.
	badCRC := bytes.Clone(valid)
	badCRC[len(badCRC)-1] ^= 0xff
	if _, err := uptime.Decode(badCRC); err == nil {
		t.Fatal("expected bad CRC to fail")
	}

	// Trailing garbage rejected.
	trailing := append(bytes.Clone(valid[:len(valid)-4]), 0x00, 0, 0, 0, 0)
	trailing = withCRC(trailing)
	if _, err := uptime.Decode(trailing); err == nil {
		t.Fatal("expected trailing byte to fail")
	}
}

func FuzzDecodeUptime(f *testing.F) {
	var d uptime.PartDigest
	d[31] = 0xab
	addValid := func(st uptime.State) {
		b, err := uptime.Encode(st)
		if err != nil {
			f.Fatalf("Encode seed: %v", err)
		}
		f.Add(b)
	}
	addValid(uptime.State{})
	addValid(uptime.State{
		TimelineID:    uptime.TimelineID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		Uptime:        123 * time.Second,
		DeletableUpTo: ids.EpochMicros(1_700_000_000_000_000),
		Cparts: []uptime.CpartEntry{
			{Key: uptime.CpartKey{Shard: "global", Digest: d}, Stamp: uptime.CpartStamp{MarkedAt: 10 * time.Second, DeletedAt: opt.Some(20 * time.Second)}},
			{Key: uptime.CpartKey{Shard: "shard_1", Digest: d}, Stamp: uptime.CpartStamp{MarkedAt: 30 * time.Second}},
		},
		Segs: []uptime.SegEntry{
			{Key: uptime.SegKey{Shard: "global", Stream: 7, Pos: 3}, DeletedAt: 40 * time.Second},
		},
	})
	addValid(uptime.State{
		TimelineID:    uptime.TimelineID{9},
		DeletableUpTo: -1_000_000,
	})
	f.Add([]byte(nil))
	f.Add([]byte("OSMIAUPT"))
	if empty, err := uptime.Encode(uptime.State{}); err == nil {
		huge := bytes.Clone(empty)
		binary.BigEndian.PutUint32(huge[44:48], 1<<17)
		crc := crc32.Checksum(huge[:len(huge)-4], crc32.MakeTable(crc32.Castagnoli))
		binary.BigEndian.PutUint32(huge[len(huge)-4:], crc)
		f.Add(huge)
	}

	f.Fuzz(func(t *testing.T, b []byte) {
		var st uptime.State
		var err error
		fuzzcheck.AllocPerByte(t, len(b), 128, func() {
			st, err = uptime.Decode(b)
		})
		if err != nil {
			return
		}
		enc, err := uptime.Encode(st)
		if err != nil {
			t.Fatalf("Encode failed on decoded state: %v", err)
		}
		enc2, err := uptime.Encode(st)
		if err != nil {
			t.Fatalf("second Encode failed: %v", err)
		}
		fuzzcheck.SameBytes(t, "uptime state", b, enc)
		fuzzcheck.SameBytes(t, "re-encoded uptime state", enc, enc2)
		rt, err := uptime.Decode(enc)
		if err != nil {
			t.Fatalf("round-trip Decode failed: %v", err)
		}
		if !reflect.DeepEqual(rt, st) {
			t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", rt, st)
		}
	})
}
