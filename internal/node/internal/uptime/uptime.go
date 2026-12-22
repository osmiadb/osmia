// Package uptime tracks cumulative process uptime and typed physical-erasure
// timestamps for .cpart and .seg files in node-local <data-dir>/uptime.
//
// Invariants:
//   - All fields of Tracker are unexported so hub packages holding *Tracker do
//     not expose internal synchronization or map state.
//   - Cumulative uptime advances monotonically by max(0, clk.Now()-lastClock)
//     from the anchor taken at Open; downtime between process runs is never
//     counted, and backward clock jumps add 0 and re-anchor lastClock.
//   - Lock order: saveMu -> mu (never the reverse). File I/O never holds mu.
//   - Encode emits entries in strictly sorted key order so every valid state
//     has one canonical byte representation with a trailing CRC-32C.
//   - Decode validates magic, version, CRC-32C, count limits, minimum byte
//     size, and duration upper bounds before allocating entry tables.
//   - Start registers a periodic Maintenance task that calls SaveIfDue on
//     SaveInterval cadence in durable mode; Close stops it before shutdown.
package uptime

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"math"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

// FileName is the node-local file name inside the data directory.
const FileName = "uptime"

// SaveInterval is the minimum positive uptime progress between periodic saves
// via SaveIfDue.
const SaveInterval = time.Minute

const saveTaskName = "save uptime"

const (
	magic         = "OSMIAUPT"
	formatVersion = uint32(1)
	headerBytes   = 8 + 4 + 16 + 8 + 4 + 4 // magic + version + timelineID + uptime + cpartCount + segCount
	trailerBytes  = 4                      // CRC-32C

	minCpartEntryBytes = 2 + 1 + 32 + 8 + 1 + 8
	minSegEntryBytes   = 2 + 1 + 8 + 8 + 8

	maxShardIDBytes = 256
	maxCpartEntries = 1 << 18
	maxSegEntries   = 1 << 18
	maxFileBytes    = 160 << 20
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// TimelineID uniquely identifies one cumulative-uptime timeline on a node.
type TimelineID [16]byte

// String returns the lowercase hexadecimal encoding of id.
func (id TimelineID) String() string { return hex.EncodeToString(id[:]) }

// IsZero reports whether id is all zero bytes.
func (id TimelineID) IsZero() bool { return id == (TimelineID{}) }

// PartDigest identifies a columnar .cpart file by its 32-byte digest.
type PartDigest [32]byte

// String returns the lowercase hexadecimal encoding of d.
func (d PartDigest) String() string { return hex.EncodeToString(d[:]) }

// CpartKey identifies a tracked .cpart file on one shard.
type CpartKey struct {
	Shard  ids.ShardID
	Digest PartDigest
}

// CpartStamp holds cumulative-uptime timestamps for one .cpart file.
type CpartStamp struct {
	MarkedAt  time.Duration
	DeletedAt opt.Val[time.Duration]
}

// CpartEntry pairs a CpartKey with its CpartStamp.
type CpartEntry struct {
	Key   CpartKey
	Stamp CpartStamp
}

// SegKey identifies a tracked .seg position on one shard and stream.
type SegKey struct {
	Shard  ids.ShardID
	Stream logentry.StreamID
	Pos    ids.StreamPos
}

// SegEntry pairs a SegKey with its deletion uptime timestamp.
type SegEntry struct {
	Key       SegKey
	DeletedAt time.Duration
}

// State is the decoded persisted payload of <data-dir>/uptime.
type State struct {
	TimelineID TimelineID
	Uptime     time.Duration
	Cparts     []CpartEntry
	Segs       []SegEntry
}

// Tracker owns node-local cumulative uptime and typed .cpart/.seg timestamps.
// Every field is unexported.
type Tracker struct {
	fs       vfs.FS
	dir      string
	clk      clock.Clock
	inMemory bool

	timelineID TimelineID

	task   *background.Task
	saveMu sync.Mutex

	mu              sync.Mutex
	lastClock       time.Time
	uptime          time.Duration
	lastSavedUptime time.Duration
	cparts          map[CpartKey]CpartStamp
	segs            map[SegKey]time.Duration
}

// Open loads <dir>/uptime when present (returning diskerr.ErrDataCorrupted on
// corrupt contents), or mints a fresh TimelineID at uptime 0 when absent or
// when inMemory is true. It does not count downtime between runs.
func Open(fsys vfs.FS, dir string, clk clock.Clock, inMemory bool) (*Tracker, error) {
	if clk == nil {
		return nil, errors.New("open the uptime tracker: clock is nil")
	}
	if !inMemory && fsys == nil {
		return nil, errors.New("open the uptime tracker: filesystem is nil")
	}
	now := clk.Now()
	t := &Tracker{
		fs:        fsys,
		dir:       dir,
		clk:       clk,
		inMemory:  inMemory,
		lastClock: now,
		cparts:    map[CpartKey]CpartStamp{},
		segs:      map[SegKey]time.Duration{},
	}
	if inMemory {
		id, err := newTimelineID()
		if err != nil {
			return nil, err
		}
		t.timelineID = id
		return t, nil
	}

	path := filepath.Join(dir, FileName)
	info, err := fsys.Stat(path)
	if errors.Is(err, fs.ErrNotExist) {
		id, merr := newTimelineID()
		if merr != nil {
			return nil, merr
		}
		t.timelineID = id
		return t, nil
	}
	if err != nil {
		return nil, diskerr.Corrupted(fmt.Errorf("stat the uptime file %s: %w", path, err))
	}
	if info.Size() > maxFileBytes {
		return nil, diskerr.Corrupted(fmt.Errorf("uptime file %s has %d bytes, more than the limit of %d bytes", path, info.Size(), maxFileBytes))
	}
	data, err := vfs.ReadFile(fsys, path)
	if err != nil {
		return nil, diskerr.Corrupted(fmt.Errorf("read the uptime file %s: %w", path, err))
	}
	st, err := Decode(data)
	if err != nil {
		return nil, diskerr.Corrupted(fmt.Errorf("decode the uptime file %s: %w", path, err))
	}
	t.timelineID = st.TimelineID
	t.uptime = st.Uptime
	t.lastSavedUptime = st.Uptime
	for _, e := range st.Cparts {
		t.cparts[e.Key] = e.Stamp
	}
	for _, e := range st.Segs {
		t.segs[e.Key] = e.DeletedAt
	}
	return t, nil
}

func newTimelineID() (TimelineID, error) {
	var id TimelineID
	if _, err := rand.Read(id[:]); err != nil {
		return TimelineID{}, fmt.Errorf("generate uptime timeline ID: %w", err)
	}
	return id, nil
}

func (t *Tracker) advanceLocked() time.Duration {
	now := t.clk.Now()
	if now.After(t.lastClock) {
		d := now.Sub(t.lastClock)
		if d > math.MaxInt64-t.uptime {
			t.uptime = math.MaxInt64
		} else {
			t.uptime += d
		}
	}
	t.lastClock = now
	return t.uptime
}

// Now advances cumulative uptime by max(0, clk.Now()-lastClock), re-anchors
// lastClock to the current clock reading, and returns the cumulative uptime.
func (t *Tracker) Now() time.Duration {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.advanceLocked()
}

// WakeAt returns clk.Now().Add(max(0, remaining)).
func (t *Tracker) WakeAt(remaining time.Duration) time.Time {
	return t.clk.Now().Add(max(0, remaining))
}

// TimelineID returns the immutable TimelineID of t.
func (t *Tracker) TimelineID() TimelineID { return t.timelineID }

// Cpart looks up the stamp of (shard, digest).
func (t *Tracker) Cpart(shard ids.ShardID, digest PartDigest) (CpartStamp, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	st, ok := t.cparts[CpartKey{Shard: shard, Digest: digest}]
	return st, ok
}

// SetCpart records stamp for (shard, digest).
func (t *Tracker) SetCpart(shard ids.ShardID, digest PartDigest, stamp CpartStamp) {
	t.mu.Lock()
	t.cparts[CpartKey{Shard: shard, Digest: digest}] = stamp
	t.mu.Unlock()
}

// DeleteCpart removes any stamp for (shard, digest).
func (t *Tracker) DeleteCpart(shard ids.ShardID, digest PartDigest) {
	t.mu.Lock()
	delete(t.cparts, CpartKey{Shard: shard, Digest: digest})
	t.mu.Unlock()
}

// Cparts returns all tracked .cpart entries sorted by (Shard, Digest).
func (t *Tracker) Cparts() []CpartEntry {
	t.mu.Lock()
	out := cpartEntriesLocked(t.cparts)
	t.mu.Unlock()
	return out
}

// Seg looks up the deletion uptime timestamp of (shard, stream, pos).
func (t *Tracker) Seg(shard ids.ShardID, stream logentry.StreamID, pos ids.StreamPos) (time.Duration, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	at, ok := t.segs[SegKey{Shard: shard, Stream: stream, Pos: pos}]
	return at, ok
}

// SetSeg records deletedAt for (shard, stream, pos).
func (t *Tracker) SetSeg(shard ids.ShardID, stream logentry.StreamID, pos ids.StreamPos, deletedAt time.Duration) {
	t.mu.Lock()
	t.segs[SegKey{Shard: shard, Stream: stream, Pos: pos}] = deletedAt
	t.mu.Unlock()
}

// DeleteSeg removes any stamp for (shard, stream, pos).
func (t *Tracker) DeleteSeg(shard ids.ShardID, stream logentry.StreamID, pos ids.StreamPos) {
	t.mu.Lock()
	delete(t.segs, SegKey{Shard: shard, Stream: stream, Pos: pos})
	t.mu.Unlock()
}

// ReplaceShardSegs atomically replaces all tracked .seg stamps belonging to
// shard with entries.
func (t *Tracker) ReplaceShardSegs(shard ids.ShardID, entries []SegEntry) {
	t.mu.Lock()
	for k := range t.segs {
		if k.Shard == shard {
			delete(t.segs, k)
		}
	}
	for _, e := range entries {
		if e.Key.Shard == shard {
			t.segs[e.Key] = e.DeletedAt
		}
	}
	t.mu.Unlock()
}

// Segs returns all tracked .seg entries sorted by (Shard, Stream, Pos).
func (t *Tracker) Segs() []SegEntry {
	t.mu.Lock()
	out := segEntriesLocked(t.segs)
	t.mu.Unlock()
	return out
}

// Save atomically persists the current uptime state to <dir>/uptime using
// temp + File.Sync + Rename + Dir.Sync. In memory mode, Save is a no-op.
func (t *Tracker) Save() error {
	if t.inMemory {
		return nil
	}
	t.saveMu.Lock()
	defer t.saveMu.Unlock()
	t.mu.Lock()
	st := State{
		TimelineID: t.timelineID,
		Uptime:     t.advanceLocked(),
		Cparts:     cpartEntriesLocked(t.cparts),
		Segs:       segEntriesLocked(t.segs),
	}
	t.mu.Unlock()
	if err := t.writeState(st); err != nil {
		return err
	}
	t.mu.Lock()
	t.lastSavedUptime = max(t.lastSavedUptime, st.Uptime)
	t.mu.Unlock()
	return nil
}

// Start registers the periodic save task on ex when t is not in memory mode.
func (t *Tracker) Start(ex *background.Executor, stopOnFailure func(error)) {
	if t.inMemory {
		return
	}
	t.task = ex.Register(saveTaskName, background.Maintenance, t.saveStep, stopOnFailure)
	t.task.Schedule(t.WakeAt(SaveInterval))
}

// Close stops the periodic save task if started.
func (t *Tracker) Close() error {
	if t.task == nil {
		return nil
	}
	if err := t.task.Close(); err != nil && !errors.Is(err, context.Canceled) {
		return fmt.Errorf("close the background task %s: %w", saveTaskName, err)
	}
	return nil
}

func (t *Tracker) saveStep(context.Context) (background.Next, error) {
	_, remaining, err := t.saveIfDue()
	if err != nil {
		return background.Next{}, err
	}
	return background.Next{At: t.WakeAt(remaining)}, nil
}

// SaveIfDue persists state only when positive uptime progress since the last
// save is at least SaveInterval. It returns whether a save was written.
func (t *Tracker) SaveIfDue() (bool, error) {
	wrote, _, err := t.saveIfDue()
	return wrote, err
}

func (t *Tracker) saveIfDue() (bool, time.Duration, error) {
	if t.inMemory {
		return false, SaveInterval, nil
	}
	t.saveMu.Lock()
	defer t.saveMu.Unlock()
	t.mu.Lock()
	nowUptime := t.advanceLocked()
	if nowUptime <= t.lastSavedUptime || nowUptime-t.lastSavedUptime < SaveInterval {
		remaining := SaveInterval
		if nowUptime > t.lastSavedUptime {
			remaining = SaveInterval - (nowUptime - t.lastSavedUptime)
		}
		t.mu.Unlock()
		return false, remaining, nil
	}
	st := State{
		TimelineID: t.timelineID,
		Uptime:     nowUptime,
		Cparts:     cpartEntriesLocked(t.cparts),
		Segs:       segEntriesLocked(t.segs),
	}
	t.mu.Unlock()
	if err := t.writeState(st); err != nil {
		return false, 0, err
	}
	t.mu.Lock()
	t.lastSavedUptime = max(t.lastSavedUptime, st.Uptime)
	t.mu.Unlock()
	return true, SaveInterval, nil
}

func (t *Tracker) writeState(st State) error {
	encoded, err := Encode(st)
	if err != nil {
		return fmt.Errorf("encode uptime state: %w", err)
	}
	path := filepath.Join(t.dir, FileName)
	tmp := path + ".tmp"
	if err := t.fs.Remove(tmp); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return diskerr.WriteFailed(fmt.Errorf("remove stale uptime temp file %s: %w", tmp, err))
	}
	f, err := t.fs.Create(tmp)
	if err != nil {
		return diskerr.WriteFailed(fmt.Errorf("create uptime temp file %s: %w", tmp, err))
	}
	writeErr := writeAll(f, encoded)
	syncErr := f.Sync()
	closeErr := f.Close()
	if writeErr != nil || syncErr != nil || closeErr != nil {
		return diskerr.WriteFailed(fmt.Errorf("write and sync uptime temp file %s: %w", tmp, errors.Join(writeErr, syncErr, closeErr)))
	}
	if err := t.fs.Rename(tmp, path); err != nil {
		return diskerr.WriteFailed(fmt.Errorf("rename uptime temp file %s to %s: %w", tmp, path, err))
	}
	if err := syncDir(t.fs, t.dir); err != nil {
		return diskerr.WriteFailed(fmt.Errorf("sync uptime directory %s: %w", t.dir, err))
	}
	return nil
}

func writeAll(w io.Writer, b []byte) error {
	for len(b) > 0 {
		n, err := w.Write(b)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		b = b[n:]
	}
	return nil
}

func syncDir(fsys vfs.FS, dir string) error {
	d, err := fsys.OpenDir(dir)
	if err != nil {
		return err
	}
	serr := d.Sync()
	cerr := d.Close()
	return errors.Join(serr, cerr)
}

func compareCpartKey(a, b CpartKey) int {
	if c := cmp.Compare(a.Shard, b.Shard); c != 0 {
		return c
	}
	return bytes.Compare(a.Digest[:], b.Digest[:])
}

func compareSegKey(a, b SegKey) int {
	if c := cmp.Compare(a.Shard, b.Shard); c != 0 {
		return c
	}
	if c := cmp.Compare(a.Stream, b.Stream); c != 0 {
		return c
	}
	return cmp.Compare(a.Pos, b.Pos)
}

func cpartEntriesLocked(m map[CpartKey]CpartStamp) []CpartEntry {
	if len(m) == 0 {
		return nil
	}
	out := make([]CpartEntry, 0, len(m))
	for k, v := range m {
		out = append(out, CpartEntry{Key: k, Stamp: v})
	}
	slices.SortFunc(out, func(a, b CpartEntry) int {
		return compareCpartKey(a.Key, b.Key)
	})
	return out
}

func segEntriesLocked(m map[SegKey]time.Duration) []SegEntry {
	if len(m) == 0 {
		return nil
	}
	out := make([]SegEntry, 0, len(m))
	for k, v := range m {
		out = append(out, SegEntry{Key: k, DeletedAt: v})
	}
	slices.SortFunc(out, func(a, b SegEntry) int {
		return compareSegKey(a.Key, b.Key)
	})
	return out
}

// Encode serializes st into its canonical CRC-32C-protected binary form.
func Encode(st State) ([]byte, error) {
	if st.Uptime < 0 {
		return nil, fmt.Errorf("uptime duration %s is negative", st.Uptime)
	}
	if len(st.Cparts) > maxCpartEntries {
		return nil, fmt.Errorf("cpart entry count %d exceeds limit %d", len(st.Cparts), maxCpartEntries)
	}
	if len(st.Segs) > maxSegEntries {
		return nil, fmt.Errorf("seg entry count %d exceeds limit %d", len(st.Segs), maxSegEntries)
	}
	cparts := slices.Clone(st.Cparts)
	slices.SortFunc(cparts, func(a, b CpartEntry) int {
		return compareCpartKey(a.Key, b.Key)
	})
	segs := slices.Clone(st.Segs)
	slices.SortFunc(segs, func(a, b SegEntry) int {
		return compareSegKey(a.Key, b.Key)
	})

	size := headerBytes + trailerBytes
	for i, e := range cparts {
		if i > 0 && compareCpartKey(cparts[i-1].Key, e.Key) == 0 {
			return nil, fmt.Errorf("duplicate cpart entry for shard %q", e.Key.Shard)
		}
		if len(e.Key.Shard) == 0 || len(e.Key.Shard) > maxShardIDBytes {
			return nil, fmt.Errorf("cpart entry shard ID length %d is outside 1..%d", len(e.Key.Shard), maxShardIDBytes)
		}
		if e.Stamp.MarkedAt < 0 {
			return nil, fmt.Errorf("cpart entry marked_at %s is negative", e.Stamp.MarkedAt)
		}
		if del, ok := e.Stamp.DeletedAt.Get(); ok && del < 0 {
			return nil, fmt.Errorf("cpart entry deleted_at %s is negative", del)
		}
		size += 2 + len(e.Key.Shard) + 32 + 8 + 1 + 8
	}
	for i, e := range segs {
		if i > 0 && compareSegKey(segs[i-1].Key, e.Key) == 0 {
			return nil, fmt.Errorf("duplicate seg entry for shard %q", e.Key.Shard)
		}
		if len(e.Key.Shard) == 0 || len(e.Key.Shard) > maxShardIDBytes {
			return nil, fmt.Errorf("seg entry shard ID length %d is outside 1..%d", len(e.Key.Shard), maxShardIDBytes)
		}
		if e.DeletedAt < 0 {
			return nil, fmt.Errorf("seg entry deleted_at %s is negative", e.DeletedAt)
		}
		size += 2 + len(e.Key.Shard) + 8 + 8 + 8
	}
	if size > maxFileBytes {
		return nil, fmt.Errorf("encoded uptime size %d exceeds limit %d", size, maxFileBytes)
	}

	buf := make([]byte, 0, size)
	buf = append(buf, magic...)
	buf = binary.BigEndian.AppendUint32(buf, formatVersion)
	buf = append(buf, st.TimelineID[:]...)
	buf = binary.BigEndian.AppendUint64(buf, uint64(st.Uptime))
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(cparts)))
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(segs)))

	for _, e := range cparts {
		buf = binary.BigEndian.AppendUint16(buf, uint16(len(e.Key.Shard)))
		buf = append(buf, e.Key.Shard...)
		buf = append(buf, e.Key.Digest[:]...)
		buf = binary.BigEndian.AppendUint64(buf, uint64(e.Stamp.MarkedAt))
		if del, ok := e.Stamp.DeletedAt.Get(); ok {
			buf = append(buf, 1)
			buf = binary.BigEndian.AppendUint64(buf, uint64(del))
		} else {
			buf = append(buf, 0)
			buf = binary.BigEndian.AppendUint64(buf, 0)
		}
	}
	for _, e := range segs {
		buf = binary.BigEndian.AppendUint16(buf, uint16(len(e.Key.Shard)))
		buf = append(buf, e.Key.Shard...)
		buf = binary.BigEndian.AppendUint64(buf, uint64(e.Key.Stream))
		buf = binary.BigEndian.AppendUint64(buf, uint64(e.Key.Pos))
		buf = binary.BigEndian.AppendUint64(buf, uint64(e.DeletedAt))
	}
	crc := crc32.Checksum(buf, crcTable)
	buf = binary.BigEndian.AppendUint32(buf, crc)
	return buf, nil
}

// Decode validates and decodes bytes produced by Encode. It checks all byte
// bounds upfront before allocating entry slices.
func Decode(b []byte) (State, error) {
	if len(b) < headerBytes+trailerBytes {
		return State{}, fmt.Errorf("uptime payload has %d bytes, want at least %d", len(b), headerBytes+trailerBytes)
	}
	if len(b) > maxFileBytes {
		return State{}, fmt.Errorf("uptime payload has %d bytes, more than the limit of %d bytes", len(b), maxFileBytes)
	}
	if string(b[:8]) != magic {
		return State{}, errors.New("uptime payload has invalid magic")
	}
	ver := binary.BigEndian.Uint32(b[8:12])
	if ver != formatVersion {
		return State{}, fmt.Errorf("uptime payload has version %d, want %d", ver, formatVersion)
	}
	payloadEnd := len(b) - trailerBytes
	wantCRC := binary.BigEndian.Uint32(b[payloadEnd:])
	if gotCRC := crc32.Checksum(b[:payloadEnd], crcTable); gotCRC != wantCRC {
		return State{}, fmt.Errorf("uptime payload checksum %08x does not match %08x", gotCRC, wantCRC)
	}

	var st State
	copy(st.TimelineID[:], b[12:28])
	uptimeNanos := binary.BigEndian.Uint64(b[28:36])
	if uptimeNanos > math.MaxInt64 {
		return State{}, fmt.Errorf("uptime payload has uptime_nanos %d above %d", uptimeNanos, int64(math.MaxInt64))
	}
	st.Uptime = time.Duration(uptimeNanos)

	cpartCount := binary.BigEndian.Uint32(b[36:40])
	segCount := binary.BigEndian.Uint32(b[40:44])
	if cpartCount > maxCpartEntries {
		return State{}, fmt.Errorf("uptime payload has %d cpart entries, more than limit %d", cpartCount, maxCpartEntries)
	}
	if segCount > maxSegEntries {
		return State{}, fmt.Errorf("uptime payload has %d seg entries, more than limit %d", segCount, maxSegEntries)
	}
	minBytes := uint64(headerBytes+trailerBytes) + uint64(cpartCount)*minCpartEntryBytes + uint64(segCount)*minSegEntryBytes
	if minBytes > uint64(len(b)) {
		return State{}, fmt.Errorf("uptime payload has %d bytes, fewer than the minimum %d bytes for %d cpart and %d seg entries", len(b), minBytes, cpartCount, segCount)
	}

	off := headerBytes
	if cpartCount > 0 {
		st.Cparts = make([]CpartEntry, cpartCount)
	}
	for i := range cpartCount {
		if payloadEnd-off < 2 {
			return State{}, fmt.Errorf("uptime payload truncated at cpart entry %d shard length", i)
		}
		shardLen := int(binary.BigEndian.Uint16(b[off : off+2]))
		off += 2
		if shardLen == 0 || shardLen > maxShardIDBytes {
			return State{}, fmt.Errorf("uptime payload cpart entry %d shard length %d is outside 1..%d", i, shardLen, maxShardIDBytes)
		}
		const fixedRest = 32 + 8 + 1 + 8
		if payloadEnd-off < shardLen+fixedRest {
			return State{}, fmt.Errorf("uptime payload truncated at cpart entry %d", i)
		}
		shard := ids.ShardID(b[off : off+shardLen])
		off += shardLen
		var digest PartDigest
		copy(digest[:], b[off:off+32])
		off += 32
		markedNanos := binary.BigEndian.Uint64(b[off : off+8])
		off += 8
		if markedNanos > math.MaxInt64 {
			return State{}, fmt.Errorf("uptime payload cpart entry %d marked_at %d above %d", i, markedNanos, int64(math.MaxInt64))
		}
		hasDeleted := b[off]
		off++
		deletedNanos := binary.BigEndian.Uint64(b[off : off+8])
		off += 8
		var deleted opt.Val[time.Duration]
		switch hasDeleted {
		case 0:
			if deletedNanos != 0 {
				return State{}, fmt.Errorf("uptime payload cpart entry %d has unset deleted_at with non-zero value %d", i, deletedNanos)
			}
		case 1:
			if deletedNanos > math.MaxInt64 {
				return State{}, fmt.Errorf("uptime payload cpart entry %d deleted_at %d above %d", i, deletedNanos, int64(math.MaxInt64))
			}
			deleted = opt.Some(time.Duration(deletedNanos))
		default:
			return State{}, fmt.Errorf("uptime payload cpart entry %d has invalid has_deleted flag %d", i, hasDeleted)
		}
		key := CpartKey{Shard: shard, Digest: digest}
		if i > 0 && compareCpartKey(st.Cparts[i-1].Key, key) >= 0 {
			return State{}, fmt.Errorf("uptime payload cpart entries are not strictly sorted at index %d", i)
		}
		st.Cparts[i] = CpartEntry{
			Key:   key,
			Stamp: CpartStamp{MarkedAt: time.Duration(markedNanos), DeletedAt: deleted},
		}
	}

	if segCount > 0 {
		st.Segs = make([]SegEntry, segCount)
	}
	for i := range segCount {
		if payloadEnd-off < 2 {
			return State{}, fmt.Errorf("uptime payload truncated at seg entry %d shard length", i)
		}
		shardLen := int(binary.BigEndian.Uint16(b[off : off+2]))
		off += 2
		if shardLen == 0 || shardLen > maxShardIDBytes {
			return State{}, fmt.Errorf("uptime payload seg entry %d shard length %d is outside 1..%d", i, shardLen, maxShardIDBytes)
		}
		const fixedRest = 8 + 8 + 8
		if payloadEnd-off < shardLen+fixedRest {
			return State{}, fmt.Errorf("uptime payload truncated at seg entry %d", i)
		}
		shard := ids.ShardID(b[off : off+shardLen])
		off += shardLen
		streamID := logentry.StreamID(binary.BigEndian.Uint64(b[off : off+8]))
		off += 8
		pos := ids.StreamPos(binary.BigEndian.Uint64(b[off : off+8]))
		off += 8
		deletedNanos := binary.BigEndian.Uint64(b[off : off+8])
		off += 8
		if deletedNanos > math.MaxInt64 {
			return State{}, fmt.Errorf("uptime payload seg entry %d deleted_at %d above %d", i, deletedNanos, int64(math.MaxInt64))
		}
		key := SegKey{Shard: shard, Stream: streamID, Pos: pos}
		if i > 0 && compareSegKey(st.Segs[i-1].Key, key) >= 0 {
			return State{}, fmt.Errorf("uptime payload seg entries are not strictly sorted at index %d", i)
		}
		st.Segs[i] = SegEntry{Key: key, DeletedAt: time.Duration(deletedNanos)}
	}
	if off != payloadEnd {
		return State{}, fmt.Errorf("uptime payload has %d trailing bytes", payloadEnd-off)
	}
	return st, nil
}
