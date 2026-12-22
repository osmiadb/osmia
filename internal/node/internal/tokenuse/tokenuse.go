// Package tokenuse tracks node-local last_used_at timestamps for static
// tokens (keyed by ids.ObjectID) and persists dirty state to
// <data-dir>/token-usage at most once per minute without bumping
// catalog_version.
//
// Invariants:
//   - All fields of Tracker are unexported so hub packages holding *Tracker do
//     not expose internal synchronization or map state.
//   - Lock order: saveMu -> mu (never the reverse). File I/O never holds mu.
//   - Encode emits magic, version, catalog_version, count, entries in strictly
//     sorted TokenID order, and a trailing CRC-32C checksum.
//   - Decode validates size bounds, magic, version, CRC-32C, count limit,
//     non-zero TokenID, and strict sort order before allocating.
//   - Prune ignores any ids.CatalogVersion strictly less than the highest
//     persisted or observed version. Otherwise it advances catalogVersion
//     monotonically, removes IDs for which isLive returns false, and marks the
//     tracker dirty when the version advances or any entry is removed.
//   - Callers must invoke RecordTokenUse(id, at) only for tokens obtained from
//     a catalog snapshot whose version has already passed Prune(ver, ...),
//     such as the snapshot delivered to
//     authz.CatalogObserver.OnCatalogApplied. Otherwise Prune for that
//     snapshot version can treat the token as absent and drop its timestamp.
//   - Dirty transitions and Start schedule periodic flushing with task.Wake
//     and enforce FlushInterval under mu via nextFlush inside flush, so a
//     mutation arriving while a flush step is running cannot lose its wake.
//   - In memory mode (--in-memory), timestamps stay in memory and no
//     background flush task or file I/O runs.
package tokenuse

import (
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"maps"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
)

// FileName is the node-local file name inside the data directory.
const FileName = "token-usage"

// FlushInterval is the minimum interval between periodic disk flushes.
const FlushInterval = time.Minute

const flushTaskName = "flush token usage"

const (
	magic         = "OSMIATKU"
	formatVersion = uint32(1)
	headerBytes   = 8 + 4 + 8 + 4 // magic + version + catalog_version + count
	entryBytes    = 8 + 8         // token_id + last_used_micros
	trailerBytes  = 4             // CRC-32C

	// CatalogMaxBytes mirrors catalog.MaxBytes (64 MiB), the total encoded
	// byte limit across descriptors and auth records.
	catalogMaxBytes = 64 << 20
	// MinTokenCatalogBytes is the strict lower bound of encoded catalog bytes
	// per static token: TokenRecord (name:3 + role_name:3 + sha256:34 +
	// generation:2 = 42) plus TokenHashRecord (token_id:2 = 2).
	MinTokenCatalogBytes = 44
	// MaxEntries bounds persisted token usage entries so every valid catalog
	// within catalogMaxBytes fits without halting a node on flush.
	MaxEntries   = catalogMaxBytes / MinTokenCatalogBytes
	maxFileBytes = headerBytes + MaxEntries*entryBytes + trailerBytes
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// Entry is one persisted token usage timestamp.
type Entry struct {
	TokenID        ids.ObjectID
	LastUsedMicros ids.EpochMicros
}

// Tracker owns node-local static token last_used_at timestamps and their
// rate-limited persistence to <dir>/token-usage.
type Tracker struct {
	fs       vfs.FS
	dir      string
	clk      clock.Clock
	inMemory bool

	task   *background.Task
	saveMu sync.Mutex

	// afterFlushUnlock, when non-nil, runs in flushStep after flush releases
	// mu and saveMu and before flushStep returns background.Next.
	afterFlushUnlock func()

	mu             sync.Mutex
	catalogVersion ids.CatalogVersion
	entries        map[ids.ObjectID]ids.EpochMicros
	dirty          bool
	nextFlush      opt.Val[time.Time]
}

var _ authz.UsageRecorder = (*Tracker)(nil)

// Open loads <dir>/token-usage when present (returning diskerr.ErrDataCorrupted
// on corrupt contents), or starts empty when absent or in memory mode.
func Open(fsys vfs.FS, dir string, clk clock.Clock, inMemory bool) (*Tracker, error) {
	if clk == nil {
		return nil, errors.New("open token usage tracker: clock is nil")
	}
	if !inMemory && fsys == nil {
		return nil, errors.New("open token usage tracker: filesystem is nil")
	}
	t := &Tracker{
		fs:       fsys,
		dir:      dir,
		clk:      clk,
		inMemory: inMemory,
		entries:  map[ids.ObjectID]ids.EpochMicros{},
	}
	if inMemory {
		return t, nil
	}
	path := filepath.Join(dir, FileName)
	info, err := fsys.Stat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return t, nil
	}
	if err != nil {
		return nil, diskerr.Corrupted(fmt.Errorf("stat token usage file %s: %w", path, err))
	}
	if info.Size() > maxFileBytes {
		return nil, diskerr.Corrupted(fmt.Errorf("token usage file %s has %d bytes, more than limit %d", path, info.Size(), maxFileBytes))
	}
	data, err := vfs.ReadFile(fsys, path)
	if err != nil {
		return nil, diskerr.Corrupted(fmt.Errorf("read token usage file %s: %w", path, err))
	}
	catVer, entries, err := Decode(data)
	if err != nil {
		return nil, diskerr.Corrupted(fmt.Errorf("decode token usage file %s: %w", path, err))
	}
	t.catalogVersion = catVer
	for _, e := range entries {
		t.entries[e.TokenID] = e.LastUsedMicros
	}
	return t, nil
}

// RecordTokenUse advances the last_used_at timestamp for static token id
// monotonically. Zero IDs are ignored.
//
// Callers must pass only tokens obtained from a catalog snapshot whose version
// has already passed Prune(ver, ...), such as the snapshot delivered to
// authz.CatalogObserver.OnCatalogApplied, so Prune cannot drop the timestamp
// under the monotonic catalogVersion watermark.
func (t *Tracker) RecordTokenUse(id ids.ObjectID, at time.Time) {
	if id == 0 {
		return
	}
	micros := ids.EpochMicrosOf(at)
	t.mu.Lock()
	prev, exists := t.entries[id]
	var task *background.Task
	if !exists || micros > prev {
		t.entries[id] = micros
		task = t.markDirtyLocked()
	}
	t.mu.Unlock()
	if task != nil {
		task.Wake()
	}
}

// LastUsed returns the recorded last_used_at timestamp for id.
func (t *Tracker) LastUsed(id ids.ObjectID) (time.Time, bool) {
	t.mu.Lock()
	micros, ok := t.entries[id]
	t.mu.Unlock()
	if !ok {
		return time.Time{}, false
	}
	return micros.Time(), true
}

// Prune removes entries for which isLive returns false when ver is at least
// the highest catalog version persisted or observed by the tracker. Calls with
// an older ver return immediately without inspecting or removing entries so
// replayed intermediate catalog versions cannot prune live tokens.
func (t *Tracker) Prune(ver ids.CatalogVersion, isLive func(ids.ObjectID) bool) {
	t.mu.Lock()
	if ver < t.catalogVersion {
		t.mu.Unlock()
		return
	}
	advanced := ver > t.catalogVersion
	t.catalogVersion = ver
	before := len(t.entries)
	maps.DeleteFunc(t.entries, func(id ids.ObjectID, _ ids.EpochMicros) bool {
		return !isLive(id)
	})
	removed := len(t.entries) != before
	var task *background.Task
	if advanced || removed {
		task = t.markDirtyLocked()
	}
	t.mu.Unlock()
	if task != nil {
		task.Wake()
	}
}

func (t *Tracker) markDirtyLocked() *background.Task {
	if t.dirty {
		return nil
	}
	t.dirty = true
	if !t.nextFlush.IsSome() {
		t.nextFlush = opt.Some(t.clk.Now().Add(FlushInterval))
	}
	return t.task
}

// Start registers the periodic flush task on ex when not in memory mode.
func (t *Tracker) Start(ex *background.Executor, stopOnFailure func(error)) {
	if t.inMemory {
		return
	}
	t.mu.Lock()
	t.task = ex.Register(flushTaskName, background.Maintenance, t.flushStep, stopOnFailure)
	dirty := t.dirty
	task := t.task
	t.mu.Unlock()
	if dirty {
		task.Wake()
	}
}

// Close stops the periodic flush task if started.
func (t *Tracker) Close() error {
	t.mu.Lock()
	task := t.task
	t.mu.Unlock()
	if task == nil {
		return nil
	}
	if err := task.Close(); err != nil && !errors.Is(err, context.Canceled) {
		return fmt.Errorf("close the background task %s: %w", flushTaskName, err)
	}
	return nil
}

func (t *Tracker) flushStep(context.Context) (background.Next, error) {
	nextAt, err := t.flush(true)
	if t.afterFlushUnlock != nil {
		t.afterFlushUnlock()
	}
	if err != nil {
		return background.Next{}, err
	}
	if at, ok := nextAt.Get(); ok {
		return background.Next{At: at}, nil
	}
	return background.Next{}, nil
}

// Flush atomically writes dirty entries to <dir>/token-usage immediately.
// It is a no-op in memory mode or when no changes are pending.
func (t *Tracker) Flush() error {
	_, err := t.flush(false)
	return err
}

func (t *Tracker) flush(respectInterval bool) (opt.Val[time.Time], error) {
	if t.inMemory {
		return opt.None[time.Time](), nil
	}
	t.saveMu.Lock()
	defer t.saveMu.Unlock()
	t.mu.Lock()
	if !t.dirty {
		t.mu.Unlock()
		return opt.None[time.Time](), nil
	}
	now := t.clk.Now()
	if respectInterval {
		due, ok := t.nextFlush.Get()
		if !ok {
			due = now.Add(FlushInterval)
			t.nextFlush = opt.Some(due)
		}
		if now.Before(due) {
			t.mu.Unlock()
			return opt.Some(due), nil
		}
	}
	catVer := t.catalogVersion
	entries := sortedEntriesLocked(t.entries)
	t.dirty = false
	t.mu.Unlock()
	if err := t.writeState(catVer, entries); err != nil {
		t.mu.Lock()
		t.dirty = true
		t.mu.Unlock()
		return opt.None[time.Time](), err
	}
	t.mu.Lock()
	due := now.Add(FlushInterval)
	t.nextFlush = opt.Some(due)
	stillDirty := t.dirty
	t.mu.Unlock()
	if stillDirty {
		return opt.Some(due), nil
	}
	return opt.None[time.Time](), nil
}

func sortedEntriesLocked(m map[ids.ObjectID]ids.EpochMicros) []Entry {
	if len(m) == 0 {
		return nil
	}
	out := make([]Entry, 0, len(m))
	for id, micros := range m {
		out = append(out, Entry{TokenID: id, LastUsedMicros: micros})
	}
	slices.SortFunc(out, func(a, b Entry) int { return cmp.Compare(a.TokenID, b.TokenID) })
	return out
}

func (t *Tracker) writeState(catVer ids.CatalogVersion, entries []Entry) error {
	encoded, err := Encode(catVer, entries)
	if err != nil {
		return fmt.Errorf("encode token usage state: %w", err)
	}
	path := filepath.Join(t.dir, FileName)
	tmp := path + ".tmp"
	if err := t.fs.Remove(tmp); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return diskerr.WriteFailed(fmt.Errorf("remove stale token usage temp file %s: %w", tmp, err))
	}
	f, err := t.fs.Create(tmp)
	if err != nil {
		return diskerr.WriteFailed(fmt.Errorf("create token usage temp file %s: %w", tmp, err))
	}
	werr := writeAll(f, encoded)
	serr := f.Sync()
	cerr := f.Close()
	if werr != nil || serr != nil || cerr != nil {
		return diskerr.WriteFailed(fmt.Errorf("write and sync token usage temp file %s: %w", tmp, errors.Join(werr, serr, cerr)))
	}
	if err := t.fs.Rename(tmp, path); err != nil {
		return diskerr.WriteFailed(fmt.Errorf("rename token usage temp file %s to %s: %w", tmp, path, err))
	}
	if err := syncDir(t.fs, t.dir); err != nil {
		return diskerr.WriteFailed(fmt.Errorf("sync token usage directory %s: %w", t.dir, err))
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

// Encode serializes catalogVersion and entries into the canonical
// CRC-32C-protected binary form.
func Encode(catalogVersion ids.CatalogVersion, entries []Entry) ([]byte, error) {
	if len(entries) > MaxEntries {
		return nil, fmt.Errorf("token usage entry count %d exceeds limit %d", len(entries), MaxEntries)
	}
	sorted := slices.Clone(entries)
	slices.SortFunc(sorted, func(a, b Entry) int { return cmp.Compare(a.TokenID, b.TokenID) })
	buf := make([]byte, 0, headerBytes+len(sorted)*entryBytes+trailerBytes)
	buf = append(buf, magic...)
	buf = binary.BigEndian.AppendUint32(buf, formatVersion)
	buf = binary.BigEndian.AppendUint64(buf, uint64(catalogVersion))
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(sorted)))
	for i, e := range sorted {
		if e.TokenID == 0 {
			return nil, errors.New("token usage entry has token_id 0")
		}
		if i > 0 && sorted[i-1].TokenID == e.TokenID {
			return nil, fmt.Errorf("duplicate token usage entry for token_id %d", e.TokenID)
		}
		buf = binary.BigEndian.AppendUint64(buf, uint64(e.TokenID))
		buf = binary.BigEndian.AppendUint64(buf, uint64(e.LastUsedMicros))
	}
	crc := crc32.Checksum(buf, crcTable)
	return binary.BigEndian.AppendUint32(buf, crc), nil
}

// Decode validates and decodes bytes produced by Encode. All byte and count
// checks run before allocating the output slice.
func Decode(b []byte) (ids.CatalogVersion, []Entry, error) {
	if len(b) < headerBytes+trailerBytes {
		return 0, nil, fmt.Errorf("token usage payload has %d bytes, want at least %d", len(b), headerBytes+trailerBytes)
	}
	if len(b) > maxFileBytes {
		return 0, nil, fmt.Errorf("token usage payload has %d bytes, more than limit %d", len(b), maxFileBytes)
	}
	if string(b[:8]) != magic {
		return 0, nil, errors.New("token usage payload has invalid magic")
	}
	if ver := binary.BigEndian.Uint32(b[8:12]); ver != formatVersion {
		return 0, nil, fmt.Errorf("token usage payload has version %d, want %d", ver, formatVersion)
	}
	payloadEnd := len(b) - trailerBytes
	wantCRC := binary.BigEndian.Uint32(b[payloadEnd:])
	if gotCRC := crc32.Checksum(b[:payloadEnd], crcTable); gotCRC != wantCRC {
		return 0, nil, fmt.Errorf("token usage payload checksum %08x does not match %08x", gotCRC, wantCRC)
	}
	catVer := ids.CatalogVersion(binary.BigEndian.Uint64(b[12:20]))
	count := binary.BigEndian.Uint32(b[20:24])
	if count > MaxEntries {
		return 0, nil, fmt.Errorf("token usage payload has %d entries, more than limit %d", count, MaxEntries)
	}
	wantBytes := headerBytes + uint64(count)*entryBytes + trailerBytes
	if wantBytes != uint64(len(b)) {
		return 0, nil, fmt.Errorf("token usage payload has %d bytes, want %d for %d entries", len(b), wantBytes, count)
	}
	if count == 0 {
		return catVer, nil, nil
	}
	out := make([]Entry, count)
	off := headerBytes
	for i := range count {
		id := ids.ObjectID(binary.BigEndian.Uint64(b[off : off+8]))
		off += 8
		micros := ids.EpochMicros(binary.BigEndian.Uint64(b[off : off+8]))
		off += 8
		if id == 0 {
			return 0, nil, fmt.Errorf("token usage entry %d has token_id 0", i)
		}
		if i > 0 && out[i-1].TokenID >= id {
			return 0, nil, fmt.Errorf("token usage entries are not strictly sorted at index %d", i)
		}
		out[i] = Entry{TokenID: id, LastUsedMicros: micros}
	}
	return catVer, out, nil
}
