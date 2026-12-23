package backup

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// RestoreWindow is the closed-open restorable timestamp range [TMin, TSafe).
// Explicit --to-time values must satisfy TMin <= T < TSafe; omitting --to-time
// restores all entries with timestamp <= TSafe.
type RestoreWindow struct {
	TMin  backupfmt.UnixNanos
	TSafe backupfmt.UnixNanos
}

// String formats w as "[TMin, TSafe)" in RFC 3339 Nano UTC.
func (w RestoreWindow) String() string {
	return fmt.Sprintf("[%s, %s)", formatUnixNanos(w.TMin), formatUnixNanos(w.TSafe))
}

func formatUnixNanos(ns backupfmt.UnixNanos) string {
	return time.Unix(0, int64(ns)).UTC().Format(time.RFC3339Nano)
}

// ArchiveError reports a malformed, unsupported, truncated, incomplete, or
// checksum-invalid backup archive object.
type ArchiveError struct {
	Key    opt.Val[backupfmt.ObjectKey]
	Offset opt.Val[int64]
	Msg    string
	Err    error
}

func (e *ArchiveError) Error() string {
	var b strings.Builder
	b.WriteString("backup archive")
	if k, ok := e.Key.Get(); ok {
		b.WriteByte(' ')
		b.WriteString(k.String())
	}
	if off, ok := e.Offset.Get(); ok {
		fmt.Fprintf(&b, " at byte offset %d", off)
	}
	b.WriteString(": ")
	b.WriteString(e.Msg)
	return b.String()
}

func (e *ArchiveError) Unwrap() error { return e.Err }

func archiveErr(key backupfmt.ObjectKey, off opt.Val[int64], msg string, cause error) error {
	return &ArchiveError{Key: opt.Some(key), Offset: off, Msg: msg, Err: cause}
}

// DatabaseWindow summarizes one DatabaseID discovered in a backup destination
// and its restorable window (when computable).
type DatabaseWindow struct {
	DatabaseID ids.DatabaseID
	Window     opt.Val[RestoreWindow]
	Err        error
}

// MixedDatabaseIDsError reports that a backup destination contains objects
// belonging to two or more DatabaseID values.
type MixedDatabaseIDsError struct {
	Databases []DatabaseWindow
}

func (e *MixedDatabaseIDsError) Error() string {
	var b strings.Builder
	b.WriteString("backup destination contains objects from multiple database IDs: ")
	for i, db := range e.Databases {
		if i > 0 {
			b.WriteString("; ")
		}
		b.WriteString(db.DatabaseID.String())
		if w, ok := db.Window.Get(); ok {
			b.WriteByte(' ')
			b.WriteString(w.String())
		} else if db.Err != nil {
			fmt.Fprintf(&b, " (window unavailable: %v)", db.Err)
		} else {
			b.WriteString(" (window unavailable)")
		}
	}
	return b.String()
}

// RangeError reports a requested restore time outside [TMin, TSafe).
type RangeError struct {
	Requested backupfmt.UnixNanos
	Window    RestoreWindow
}

func (e *RangeError) Error() string {
	return fmt.Sprintf("requested restore time %s is outside restorable range %s", formatUnixNanos(e.Requested), e.Window)
}

// LSNGapError reports a missing contiguous LSN span in a shard's archived WAL.
type LSNGapError struct {
	ShardID      ids.ShardID
	MissingFirst logentry.LSN
	MissingLast  logentry.LSN
	PrevTime     opt.Val[backupfmt.UnixNanos]
	NextTime     opt.Val[backupfmt.UnixNanos]
}

func (e *LSNGapError) Error() string {
	prev := "unknown"
	if t, ok := e.PrevTime.Get(); ok {
		prev = formatUnixNanos(t)
	}
	next := "unknown"
	if t, ok := e.NextTime.Get(); ok {
		next = formatUnixNanos(t)
	}
	return fmt.Sprintf("shard %q is missing WAL LSN range [%d, %d] between adjacent entry timestamps %s and %s",
		e.ShardID, e.MissingFirst, e.MissingLast, prev, next)
}

type archiveWALSpan struct {
	key   backupfmt.ObjectKey
	first logentry.LSN
	last  logentry.LSN
	size  int64
}

type archiveBase struct {
	key      backupfmt.ObjectKey
	manifest backupfmt.BaseManifest
}

type archiveDB struct {
	id         ids.DatabaseID
	watermarks map[ids.ShardID]backupfmt.ShardWatermark
	bases      map[ids.ShardID][]archiveBase
	wals       map[ids.ShardID][]archiveWALSpan
}

func newArchiveDB(id ids.DatabaseID) *archiveDB {
	return &archiveDB{
		id:         id,
		watermarks: map[ids.ShardID]backupfmt.ShardWatermark{},
		bases:      map[ids.ShardID][]archiveBase{},
		wals:       map[ids.ShardID][]archiveWALSpan{},
	}
}

type shardMapSnapshot struct {
	lsn  logentry.LSN
	time backupfmt.UnixNanos
	sm   shardmap.Map
}

// SnapshotReader is a server-free, read-only inspector of one validated,
// single-DatabaseID backup archive. It performs zero identity-mutating fixups
// and never writes to store.
type SnapshotReader struct {
	store     objstore.Store
	db        *archiveDB
	window    RestoreWindow
	shards    []ids.ShardID
	smHistory []shardMapSnapshot
	closed    bool
}

// maxArchiveScanRetries bounds the re-scans of one open. A retention sweep of a
// live archive removes obsolete manifests one at a time across shards, so
// several consecutive scans can each lose a different one.
const maxArchiveScanRetries = 16

// OpenSnapshotReader lists and validates every object in store, enforces
// supported envelope and manifest versions, enforces single-DatabaseID
// homogeneity across all objects, reconstructs the active shard set from
// Meta's shard_map history, and computes [TMin, TSafe).
//
// Watermarks are read before shards are listed so concurrent WAL shipping
// never advances shipped_lsn past the listed shard set. Concurrent GC
// deletions returning objstore.ErrNotFound trigger up to maxArchiveScanRetries
// fresh re-scans.
func OpenSnapshotReader(ctx context.Context, store objstore.Store) (*SnapshotReader, error) {
	if store == nil {
		return nil, errors.New("open backup snapshot reader: store is nil")
	}
	for attempt := 0; ; attempt++ {
		byDB, err := scanArchiveObjects(ctx, store)
		if err != nil {
			if errors.Is(err, objstore.ErrNotFound) && attempt < maxArchiveScanRetries {
				continue
			}
			return nil, err
		}
		if len(byDB) == 0 {
			return nil, &ArchiveError{Msg: "backup destination contains no backup objects"}
		}
		dbIDs := make([]ids.DatabaseID, 0, len(byDB))
		for id := range byDB {
			dbIDs = append(dbIDs, id)
		}
		slices.SortFunc(dbIDs, func(a, b ids.DatabaseID) int {
			return cmp.Compare(a.String(), b.String())
		})
		if len(dbIDs) > 1 {
			windows := make([]DatabaseWindow, 0, len(dbIDs))
			retry := false
			for _, id := range dbIDs {
				w, _, _, ierr := inspectArchiveDB(ctx, store, byDB[id])
				if errors.Is(ierr, objstore.ErrNotFound) && attempt < maxArchiveScanRetries {
					retry = true
					break
				}
				dw := DatabaseWindow{DatabaseID: id, Err: ierr}
				if ierr == nil {
					dw.Window = opt.Some(w)
				}
				windows = append(windows, dw)
			}
			if retry {
				continue
			}
			return nil, &MixedDatabaseIDsError{Databases: windows}
		}
		db := byDB[dbIDs[0]]
		window, shards, history, err := inspectArchiveDB(ctx, store, db)
		if err != nil {
			if errors.Is(err, objstore.ErrNotFound) && attempt < maxArchiveScanRetries {
				continue
			}
			return nil, err
		}
		return &SnapshotReader{
			store:     store,
			db:        db,
			window:    window,
			shards:    shards,
			smHistory: history,
		}, nil
	}
}

// DatabaseID returns the single DatabaseID of the archive.
func (r *SnapshotReader) DatabaseID() ids.DatabaseID { return r.db.id }

// Window returns the archive's restorable [TMin, TSafe) range.
func (r *SnapshotReader) Window() RestoreWindow { return r.window }

// Shards returns the active shard set reconstructed from Meta's latest
// shard_map in canonical order ("meta", "global", "shard_<n>"...).
func (r *SnapshotReader) Shards() []ids.ShardID { return slices.Clone(r.shards) }

// Close marks the reader closed. It never closes the caller-supplied store.
func (r *SnapshotReader) Close() error {
	r.closed = true
	return nil
}

// BaseManifests returns the deduplicated base manifests of shardID sorted by
// ascending CheckpointLSN.
func (r *SnapshotReader) BaseManifests(shardID ids.ShardID) []backupfmt.BaseManifest {
	bases := r.db.bases[shardID]
	out := make([]backupfmt.BaseManifest, len(bases))
	for i, b := range bases {
		out[i] = b.manifest
	}
	return out
}

// ReadBaseObject fetches, envelope-verifies, and integrity-checks one
// content-addressed base checkpoint object referenced by file.
func (r *SnapshotReader) ReadBaseObject(ctx context.Context, shardID ids.ShardID, file backupfmt.BaseFile) ([]byte, error) {
	if r.closed {
		return nil, errors.New("backup snapshot reader is closed")
	}
	return readVerifiedBaseObject(ctx, r.store, r.db.id, shardID, file)
}

// ReadWALSegment fetches, envelope-verifies, and frame-decodes one archived WAL
// segment object.
func (r *SnapshotReader) ReadWALSegment(ctx context.Context, key backupfmt.ObjectKey) ([]DecodedWALFrame, error) {
	if r.closed {
		return nil, errors.New("backup snapshot reader is closed")
	}
	return readVerifiedWALSegment(ctx, r.store, r.db.id, key)
}

func (r *SnapshotReader) shardMapAt(target backupfmt.UnixNanos) (shardmap.Map, error) {
	var chosen opt.Val[shardmap.Map]
	for _, snap := range r.smHistory {
		if snap.time <= target {
			chosen = opt.Some(snap.sm)
		}
	}
	if sm, ok := chosen.Get(); ok {
		return sm, nil
	}
	if len(r.smHistory) > 0 {
		return r.smHistory[0].sm, nil
	}
	return shardmap.Map{}, &ArchiveError{Msg: "meta shard history contains no shard_map"}
}

func (r *SnapshotReader) selectBase(shardID ids.ShardID, target backupfmt.UnixNanos) (archiveBase, error) {
	bases := r.db.bases[shardID]
	if len(bases) == 0 {
		return archiveBase{}, &ArchiveError{Msg: fmt.Sprintf("shard %q has no base checkpoint", shardID)}
	}
	var chosen opt.Val[archiveBase]
	for _, b := range bases {
		if b.manifest.CutTime <= target {
			cur, ok := chosen.Get()
			if !ok || b.manifest.CutTime > cur.manifest.CutTime ||
				(b.manifest.CutTime == cur.manifest.CutTime && b.manifest.CheckpointLSN > cur.manifest.CheckpointLSN) {
				chosen = opt.Some(b)
			}
		}
	}
	b, ok := chosen.Get()
	if !ok {
		return archiveBase{}, &RangeError{Requested: target, Window: r.window}
	}
	return b, nil
}

func (r *SnapshotReader) validateWindow(toTime opt.Val[time.Time]) (backupfmt.UnixNanos, error) {
	t, ok := toTime.Get()
	if !ok {
		return r.window.TSafe, nil
	}
	ns, inRange := unixNanosBounded(t)
	if !inRange {
		return 0, fmt.Errorf("requested restore time %s is outside restorable range %s", t.UTC().Format(time.RFC3339Nano), r.window)
	}
	if ns < r.window.TMin || ns >= r.window.TSafe {
		return 0, &RangeError{Requested: ns, Window: r.window}
	}
	return ns, nil
}

func unixNanosBounded(t time.Time) (backupfmt.UnixNanos, bool) {
	minT := time.Unix(0, -1<<63).UTC()
	maxT := time.Unix(0, 1<<63-1).UTC()
	u := t.UTC()
	if u.Before(minT) || u.After(maxT) {
		return 0, false
	}
	return backupfmt.UnixNanos(u.UnixNano()), true
}

func scanArchiveObjects(ctx context.Context, store objstore.Store) (map[ids.DatabaseID]*archiveDB, error) {
	byDB := map[ids.DatabaseID]*archiveDB{}
	// Read watermarks before listing shards so a live shipper that writes WAL
	// segments and then advances watermarks never produces a watermark ahead of
	// the listed shard objects.
	if err := listAndIngestPrefix(ctx, store, byDB, "watermarks/"); err != nil {
		return nil, err
	}
	if err := listAndIngestPrefix(ctx, store, byDB, "shards/"); err != nil {
		return nil, err
	}
	markerKey := backupfmt.MarkerKey()
	markerData, err := store.Get(ctx, markerKey)
	if err != nil {
		if !errors.Is(err, objstore.ErrNotFound) {
			return nil, fmt.Errorf("read backup marker %s: %w", markerKey, err)
		}
	} else if err := ingestMarkerData(byDB, markerKey, markerData); err != nil {
		return nil, err
	}
	for _, db := range byDB {
		for shard, raw := range db.bases {
			db.bases[shard] = dedupBases(raw)
		}
		for shard, spans := range db.wals {
			slices.SortFunc(spans, compareWALSpans)
			db.wals[shard] = spans
		}
	}
	return byDB, nil
}

func listAndIngestPrefix(ctx context.Context, store objstore.Store, byDB map[ids.DatabaseID]*archiveDB, pfx string) error {
	var cursor opt.Val[objstore.PageCursor]
	for {
		page, err := store.ListPage(ctx, pfx, cursor, objstore.MaxListPageSize)
		if err != nil {
			return fmt.Errorf("list backup destination %q: %w", pfx, err)
		}
		for _, obj := range page.Objects {
			if err := ingestArchiveObject(ctx, store, byDB, obj); err != nil {
				if pfx == "shards/" && isShardObjectBlobKey(obj.Key) && errors.Is(err, objstore.ErrNotFound) {
					// Concurrent GC removed this unreferenced object blob
					// between ListPage and GetRange; any blob still required
					// by a retained manifest fails when read. Vanished bases/
					// and wal/ entries propagate ErrNotFound to trigger a
					// bounded re-scan.
					continue
				}
				return err
			}
		}
		if !page.NextCursor.IsSome() {
			return nil
		}
		cursor = page.NextCursor
	}
}

func isShardObjectBlobKey(key backupfmt.ObjectKey) bool {
	rest, ok := strings.CutPrefix(key.String(), "shards/")
	if !ok {
		return false
	}
	_, tail, ok := strings.Cut(rest, "/")
	return ok && strings.HasPrefix(tail, "objects/")
}

func ingestMarkerData(byDB map[ids.DatabaseID]*archiveDB, key backupfmt.ObjectKey, data []byte) error {
	if int64(len(data)) < backupfmt.EnvelopeHeaderSize+backupfmt.EnvelopeTrailerSize {
		return archiveErr(key, opt.Some(int64(0)), fmt.Sprintf("object size %d is smaller than envelope minimum %d", len(data), backupfmt.EnvelopeHeaderSize+backupfmt.EnvelopeTrailerSize), nil)
	}
	ehdr, payload, err := decodeEnvelopeAt(key, data)
	if err != nil {
		return err
	}
	if byDB[ehdr.DatabaseID] == nil {
		byDB[ehdr.DatabaseID] = newArchiveDB(ehdr.DatabaseID)
	}
	m, err := backupfmt.DecodeMarker(payload)
	if err != nil {
		return archiveErr(key, opt.Some(int64(backupfmt.EnvelopeHeaderSize)), err.Error(), err)
	}
	if m.DatabaseID != ehdr.DatabaseID {
		return archiveErr(key, opt.Some(int64(backupfmt.EnvelopeHeaderSize)), fmt.Sprintf("marker database ID %s does not match envelope database ID %s", m.DatabaseID, ehdr.DatabaseID), nil)
	}
	return nil
}

func ingestArchiveObject(ctx context.Context, store objstore.Store, byDB map[ids.DatabaseID]*archiveDB, obj objstore.ObjectInfo) error {
	key, err := backupfmt.ParseObjectKey(obj.Key.String())
	if err != nil {
		return archiveErr(obj.Key, opt.Some(int64(0)), fmt.Sprintf("unrecognized backup object key: %v", err), err)
	}
	if obj.Size < backupfmt.EnvelopeHeaderSize+backupfmt.EnvelopeTrailerSize {
		return archiveErr(key, opt.Some(int64(0)), fmt.Sprintf("object size %d is smaller than envelope minimum %d", obj.Size, backupfmt.EnvelopeHeaderSize+backupfmt.EnvelopeTrailerSize), nil)
	}
	hdrBytes, err := store.GetRange(ctx, key, 0, backupfmt.EnvelopeHeaderSize)
	if err != nil {
		return fmt.Errorf("read backup object header %s: %w", key, err)
	}
	hdr, err := decodeEnvelopeHeaderAt(key, hdrBytes)
	if err != nil {
		return err
	}
	db := byDB[hdr.DatabaseID]
	if db == nil {
		db = newArchiveDB(hdr.DatabaseID)
		byDB[hdr.DatabaseID] = db
	}
	keyStr := key.String()
	switch {
	case strings.HasPrefix(keyStr, "watermarks/"):
		data, err := store.Get(ctx, key)
		if err != nil {
			return fmt.Errorf("read backup watermarks %s: %w", key, err)
		}
		ehdr, payload, err := decodeEnvelopeAt(key, data)
		if err != nil {
			return err
		}
		wm, err := backupfmt.DecodeNodeWatermarks(payload)
		if err != nil {
			return archiveErr(key, opt.Some(int64(backupfmt.EnvelopeHeaderSize)), err.Error(), err)
		}
		if wm.DatabaseID != ehdr.DatabaseID {
			return archiveErr(key, opt.Some(int64(backupfmt.EnvelopeHeaderSize)), fmt.Sprintf("watermarks database ID %s does not match envelope database ID %s", wm.DatabaseID, ehdr.DatabaseID), nil)
		}
		for _, sw := range wm.Watermarks {
			prev, ok := db.watermarks[sw.ShardID]
			if !ok || sw.HighTime > prev.HighTime || (sw.HighTime == prev.HighTime && sw.ShippedLSN > prev.ShippedLSN) {
				db.watermarks[sw.ShardID] = sw
			}
		}
		return nil

	default:
		rest, ok := strings.CutPrefix(keyStr, "shards/")
		if !ok {
			return archiveErr(key, opt.Some(int64(0)), "unrecognized backup object key", nil)
		}
		shardStr, tail, ok := strings.Cut(rest, "/")
		if !ok {
			return archiveErr(key, opt.Some(int64(0)), "unrecognized backup shard key", nil)
		}
		shardID := ids.ShardID(shardStr)
		switch {
		case strings.HasPrefix(tail, "bases/"):
			wantLSN, wantGen, ok := parseBaseKey(key)
			if !ok {
				return archiveErr(key, opt.Some(int64(0)), "invalid base manifest key", nil)
			}
			data, err := store.Get(ctx, key)
			if err != nil {
				return fmt.Errorf("read backup base manifest %s: %w", key, err)
			}
			ehdr, payload, err := decodeEnvelopeAt(key, data)
			if err != nil {
				return err
			}
			m, err := backupfmt.DecodeBaseManifest(payload)
			if err != nil {
				return archiveErr(key, opt.Some(int64(backupfmt.EnvelopeHeaderSize)), err.Error(), err)
			}
			if m.DatabaseID != ehdr.DatabaseID {
				return archiveErr(key, opt.Some(int64(backupfmt.EnvelopeHeaderSize)), fmt.Sprintf("manifest database ID %s does not match envelope database ID %s", m.DatabaseID, ehdr.DatabaseID), nil)
			}
			if m.ShardID != shardID || m.CheckpointLSN != wantLSN || m.Generation != wantGen {
				return archiveErr(key, opt.Some(int64(backupfmt.EnvelopeHeaderSize)), fmt.Sprintf("manifest metadata (%s, LSN %d, gen %d) does not match key (%s, LSN %d, gen %d)", m.ShardID, m.CheckpointLSN, m.Generation, shardID, wantLSN, wantGen), nil)
			}
			db.bases[shardID] = append(db.bases[shardID], archiveBase{key: key, manifest: m})
			return nil

		case strings.HasPrefix(tail, "wal/"):
			first, last, ok := parseWALKey(key)
			if !ok {
				return archiveErr(key, opt.Some(int64(0)), "invalid WAL segment key", nil)
			}
			db.wals[shardID] = append(db.wals[shardID], archiveWALSpan{
				key:   key,
				first: first,
				last:  last,
				size:  obj.Size,
			})
			return nil

		case strings.HasPrefix(tail, "objects/"):
			if _, ok := parseObjectDigest(key); !ok {
				return archiveErr(key, opt.Some(int64(0)), "invalid object blob key", nil)
			}
			return nil

		default:
			return archiveErr(key, opt.Some(int64(0)), "unrecognized backup shard object", nil)
		}
	}
}

func dedupBases(raw []archiveBase) []archiveBase {
	if len(raw) == 0 {
		return nil
	}
	bestByLSN := map[logentry.LSN]archiveBase{}
	for _, b := range raw {
		prev, ok := bestByLSN[b.manifest.CheckpointLSN]
		if !ok || b.manifest.Generation > prev.manifest.Generation {
			bestByLSN[b.manifest.CheckpointLSN] = b
		}
	}
	out := make([]archiveBase, 0, len(bestByLSN))
	for _, b := range bestByLSN {
		out = append(out, b)
	}
	slices.SortFunc(out, func(a, b archiveBase) int {
		if c := cmp.Compare(a.manifest.CheckpointLSN, b.manifest.CheckpointLSN); c != 0 {
			return c
		}
		return cmp.Compare(a.manifest.Generation, b.manifest.Generation)
	})
	return out
}

func compareWALSpans(a, b archiveWALSpan) int {
	if c := cmp.Compare(a.first, b.first); c != 0 {
		return c
	}
	return cmp.Compare(a.last, b.last)
}

func inspectArchiveDB(ctx context.Context, store objstore.Store, db *archiveDB) (RestoreWindow, []ids.ShardID, []shardMapSnapshot, error) {
	metaBases := db.bases[shardmap.MetaID]
	if len(metaBases) == 0 {
		return RestoreWindow{}, nil, nil, &ArchiveError{Msg: fmt.Sprintf("database %s has no base checkpoint for shard %q", db.id, shardmap.MetaID)}
	}
	metaWM, ok := db.watermarks[shardmap.MetaID]
	if !ok {
		return RestoreWindow{}, nil, nil, &ArchiveError{Msg: fmt.Sprintf("database %s has no watermark for shard %q", db.id, shardmap.MetaID)}
	}
	history, err := readMetaShardMapHistory(ctx, store, db, metaBases, metaWM.ShippedLSN)
	if err != nil {
		return RestoreWindow{}, nil, nil, err
	}
	if len(history) == 0 {
		return RestoreWindow{}, nil, nil, &ArchiveError{Msg: fmt.Sprintf("database %s meta shard contains no shard_map", db.id)}
	}
	latestSM := history[len(history)-1].sm
	activeTenants := latestSM.ActiveTenantShards()
	shards := make([]ids.ShardID, 0, 2+len(activeTenants))
	shards = append(shards, shardmap.MetaID, shardmap.GlobalID)
	shards = append(shards, activeTenants...)

	var (
		hasWindow bool
		tMin      backupfmt.UnixNanos
		tSafe     backupfmt.UnixNanos
	)
	for _, sid := range shards {
		bases := db.bases[sid]
		if len(bases) == 0 {
			return RestoreWindow{}, nil, nil, &ArchiveError{Msg: fmt.Sprintf("database %s has no base checkpoint for shard %q", db.id, sid)}
		}
		wm, ok := db.watermarks[sid]
		if !ok {
			return RestoreWindow{}, nil, nil, &ArchiveError{Msg: fmt.Sprintf("database %s has no watermark for shard %q", db.id, sid)}
		}
		minCut := bases[0].manifest.CutTime
		for _, b := range bases[1:] {
			minCut = min(minCut, b.manifest.CutTime)
		}
		if !hasWindow {
			tMin, tSafe = minCut, wm.HighTime
			hasWindow = true
		} else {
			tMin = max(tMin, minCut)
			tSafe = min(tSafe, wm.HighTime)
		}
	}
	return RestoreWindow{TMin: tMin, TSafe: tSafe}, shards, history, nil
}

type metaRunGap struct {
	key backupfmt.ObjectKey
	lsn logentry.LSN
}

// readMetaShardMapHistory rebuilds Meta's 0x17 shard_map timeline one
// contiguous run at a time, restarting cleanly at each newer base checkpoint
// when earlier WAL segments have been reclaimed.
func readMetaShardMapHistory(ctx context.Context, store objstore.Store, db *archiveDB, metaBases []archiveBase, shippedLSN logentry.LSN) ([]shardMapSnapshot, error) {
	var history []shardMapSnapshot
	for i := range metaBases {
		runSnaps, nextLSN, prevTime, gap, reached, err := readMetaShardMapRun(ctx, store, db, metaBases[i], shippedLSN)
		if err != nil {
			return nil, err
		}
		for _, snap := range runSnaps {
			if len(history) == 0 || snap.lsn > history[len(history)-1].lsn {
				history = append(history, snap)
			}
		}
		if reached || nextLSN > shippedLSN {
			return history, nil
		}
		if i+1 < len(metaBases) {
			continue
		}
		missingLast := shippedLSN
		var nextTime opt.Val[backupfmt.UnixNanos]
		if g, ok := gap.Get(); ok {
			if g.lsn > 0 && g.lsn-1 < missingLast {
				missingLast = g.lsn - 1
			}
			if frames, ferr := readVerifiedWALSegment(ctx, store, db.id, g.key); ferr == nil && len(frames) > 0 {
				nextTime = opt.Some(frames[0].Meta.Time)
			}
		}
		return nil, &LSNGapError{
			ShardID:      shardmap.MetaID,
			MissingFirst: nextLSN,
			MissingLast:  missingLast,
			PrevTime:     opt.Some(prevTime),
			NextTime:     nextTime,
		}
	}
	return history, nil
}

func readMetaShardMapRun(
	ctx context.Context,
	store objstore.Store,
	db *archiveDB,
	base archiveBase,
	shippedLSN logentry.LSN,
) (history []shardMapSnapshot, nextLSN logentry.LSN, prevTime backupfmt.UnixNanos, gap opt.Val[metaRunGap], reached bool, retErr error) {
	mem := vfs.NewMem()
	rootDir := "meta"
	if err := mem.Mkdir(rootDir); err != nil {
		return nil, 0, 0, opt.None[metaRunGap](), false, err
	}
	root, err := vfs.OpenRoot(mem, rootDir)
	if err != nil {
		return nil, 0, 0, opt.None[metaRunGap](), false, err
	}
	for _, f := range base.manifest.Files {
		payload, err := readVerifiedBaseObject(ctx, store, db.id, shardmap.MetaID, f)
		if err != nil {
			return nil, 0, 0, opt.None[metaRunGap](), false, errors.Join(err, root.Close())
		}
		if err := writeConfinedFile(root, f.Path, payload); err != nil {
			return nil, 0, 0, opt.None[metaRunGap](), false, errors.Join(err, root.Close())
		}
	}
	if err := root.Close(); err != nil {
		return nil, 0, 0, opt.None[metaRunGap](), false, err
	}
	clk := clock.Real{}
	ex := background.New(background.Options{Clock: clk, Stepped: true})
	m, err := statemachine.Open(mem, rootDir, statemachine.Options{
		CatalogOnly: true,
		Tables:      kv.Options{Clock: clk, Executor: ex},
	})
	if err != nil {
		return nil, 0, 0, opt.None[metaRunGap](), false, errors.Join(err, ex.Close())
	}
	defer func() {
		retErr = errors.Join(retErr, m.Close(), ex.Close())
	}()

	if m.AppliedLSN() != base.manifest.CheckpointLSN {
		return nil, 0, 0, opt.None[metaRunGap](), false, archiveErr(base.key, opt.Some(int64(backupfmt.EnvelopeHeaderSize)),
			fmt.Sprintf("shard %q base checkpoint applied LSN %d does not match manifest LSN %d", shardmap.MetaID, m.AppliedLSN(), base.manifest.CheckpointLSN), nil)
	}

	v, err := m.Views().View()
	if err != nil {
		return nil, 0, 0, opt.None[metaRunGap](), false, err
	}
	rawSM, found, gerr := v.Get(keyspace.ShardMapKey())
	gerr = errors.Join(gerr, v.Close())
	if gerr != nil {
		return nil, 0, 0, opt.None[metaRunGap](), false, gerr
	}
	if found {
		sm, err := shardmap.Unmarshal(rawSM)
		if err != nil {
			return nil, 0, 0, opt.None[metaRunGap](), false, archiveErr(base.key, opt.Some(int64(backupfmt.EnvelopeHeaderSize)), fmt.Sprintf("decode shard_map in meta base: %v", err), err)
		}
		history = append(history, shardMapSnapshot{
			lsn:  base.manifest.CheckpointLSN,
			time: base.manifest.CutTime,
			sm:   sm,
		})
	}
	nextLSN = base.manifest.CheckpointLSN + 1
	prevTime = base.manifest.CutTime
	if shippedLSN <= base.manifest.CheckpointLSN {
		return history, nextLSN, prevTime, opt.None[metaRunGap](), true, nil
	}
	for _, sp := range db.wals[shardmap.MetaID] {
		if sp.last < nextLSN {
			continue
		}
		if sp.first > nextLSN {
			if sp.first <= shippedLSN {
				return history, nextLSN, prevTime, opt.Some(metaRunGap{key: sp.key, lsn: sp.first}), false, nil
			}
			return history, nextLSN, prevTime, opt.None[metaRunGap](), false, nil
		}
		frames, err := readVerifiedWALSegment(ctx, store, db.id, sp.key)
		if err != nil {
			return nil, 0, 0, opt.None[metaRunGap](), false, err
		}
		for _, fr := range frames {
			if fr.Meta.LSN < nextLSN {
				prevTime = fr.Meta.Time
				continue
			}
			if fr.Meta.LSN != nextLSN {
				return history, nextLSN, prevTime, opt.Some(metaRunGap{key: sp.key, lsn: fr.Meta.LSN}), false, nil
			}
			entry, err := logentry.DecodeEntry(fr.Meta.LSN, fr.Entry)
			if err != nil {
				return nil, 0, 0, opt.None[metaRunGap](), false, archiveErr(sp.key, opt.Some(int64(backupfmt.EnvelopeHeaderSize+fr.Offset)), fmt.Sprintf("decode WAL entry at LSN %d: %v", fr.Meta.LSN, err), err)
			}
			for _, mut := range entry.Mutations {
				put, ok := mut.(logentry.TablePut)
				if !ok || !bytes.Equal(put.Key, keyspace.ShardMapKey()) {
					continue
				}
				sm, err := shardmap.Unmarshal(put.Value)
				if err != nil {
					return nil, 0, 0, opt.None[metaRunGap](), false, archiveErr(sp.key, opt.Some(int64(backupfmt.EnvelopeHeaderSize+fr.Offset)), fmt.Sprintf("decode shard_map at LSN %d: %v", fr.Meta.LSN, err), err)
				}
				history = append(history, shardMapSnapshot{
					lsn:  fr.Meta.LSN,
					time: fr.Meta.Time,
					sm:   sm,
				})
			}
			prevTime = fr.Meta.Time
			nextLSN++
			if nextLSN > shippedLSN {
				return history, nextLSN, prevTime, opt.None[metaRunGap](), true, nil
			}
		}
	}
	return history, nextLSN, prevTime, opt.None[metaRunGap](), false, nil
}

func decodeEnvelopeHeaderAt(key backupfmt.ObjectKey, data []byte) (backupfmt.EnvelopeHeader, error) {
	if len(data) < backupfmt.EnvelopeHeaderSize {
		return backupfmt.EnvelopeHeader{}, archiveErr(key, opt.Some(int64(0)), fmt.Sprintf("truncated envelope header (%d bytes, want %d)", len(data), backupfmt.EnvelopeHeaderSize), nil)
	}
	hdr, err := backupfmt.DecodeEnvelopeHeader(data[:backupfmt.EnvelopeHeaderSize])
	if err != nil {
		off := int64(0)
		if herr, ok := errors.AsType[*backupfmt.HeaderError](err); ok {
			off = herr.Offset
		}
		return backupfmt.EnvelopeHeader{}, archiveErr(key, opt.Some(off), err.Error(), err)
	}
	return hdr, nil
}

func decodeEnvelopeAt(key backupfmt.ObjectKey, data []byte) (backupfmt.EnvelopeHeader, []byte, error) {
	if len(data) < backupfmt.EnvelopeHeaderSize+backupfmt.EnvelopeTrailerSize {
		return backupfmt.EnvelopeHeader{}, nil, archiveErr(key, opt.Some(int64(0)), fmt.Sprintf("truncated envelope (%d bytes, want at least %d)", len(data), backupfmt.EnvelopeHeaderSize+backupfmt.EnvelopeTrailerSize), nil)
	}
	hdr, err := decodeEnvelopeHeaderAt(key, data[:backupfmt.EnvelopeHeaderSize])
	if err != nil {
		return backupfmt.EnvelopeHeader{}, nil, err
	}
	_, payload, err := backupfmt.DecodeEnvelope(data)
	if err != nil {
		trailerOff := int64(len(data) - backupfmt.EnvelopeTrailerSize)
		return backupfmt.EnvelopeHeader{}, nil, archiveErr(key, opt.Some(trailerOff), err.Error(), err)
	}
	return hdr, payload, nil
}

func readVerifiedBaseObject(ctx context.Context, store objstore.Store, wantDB ids.DatabaseID, shardID ids.ShardID, file backupfmt.BaseFile) ([]byte, error) {
	key, err := backupfmt.ObjectBlobKey(shardID, file.SHA256)
	if err != nil {
		return nil, &ArchiveError{Msg: fmt.Sprintf("build object key for shard %q file %s: %v", shardID, file.Path, err), Err: err}
	}
	data, err := store.Get(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("read backup object %s for %s: %w", key, file.Path, err)
	}
	hdr, payload, err := decodeEnvelopeAt(key, data)
	if err != nil {
		return nil, err
	}
	if hdr.DatabaseID != wantDB {
		return nil, archiveErr(key, opt.Some(int64(12)), fmt.Sprintf("object database ID %s does not match expected %s", hdr.DatabaseID, wantDB), nil)
	}
	if uint64(len(payload)) != file.Size {
		return nil, archiveErr(key, opt.Some(int64(backupfmt.EnvelopeHeaderSize)), fmt.Sprintf("file %s size %d does not match manifest size %d", file.Path, len(payload), file.Size), nil)
	}
	gotCRC := crc32.Checksum(payload, crc32cTable)
	if gotCRC != file.CRC32C {
		return nil, archiveErr(key, opt.Some(int64(backupfmt.EnvelopeHeaderSize)), fmt.Sprintf("file %s crc32c mismatch: got %08x, want %08x", file.Path, gotCRC, file.CRC32C), nil)
	}
	gotSHA := sha256.Sum256(payload)
	if gotSHA != file.SHA256 {
		return nil, archiveErr(key, opt.Some(int64(backupfmt.EnvelopeHeaderSize)), fmt.Sprintf("file %s sha256 mismatch: got %x, want %x", file.Path, gotSHA, file.SHA256), nil)
	}
	return payload, nil
}

func readVerifiedWALSegment(ctx context.Context, store objstore.Store, wantDB ids.DatabaseID, key backupfmt.ObjectKey) ([]DecodedWALFrame, error) {
	first, last, ok := parseWALKey(key)
	if !ok {
		return nil, archiveErr(key, opt.Some(int64(0)), "invalid WAL segment key", nil)
	}
	data, err := store.Get(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("read backup WAL segment %s: %w", key, err)
	}
	hdr, payload, err := decodeEnvelopeAt(key, data)
	if err != nil {
		return nil, err
	}
	if hdr.DatabaseID != wantDB {
		return nil, archiveErr(key, opt.Some(int64(12)), fmt.Sprintf("WAL database ID %s does not match expected %s", hdr.DatabaseID, wantDB), nil)
	}
	frames, err := decodeWALFramesWithOffset(key, payload)
	if err != nil {
		return nil, err
	}
	if len(frames) == 0 {
		return nil, archiveErr(key, opt.Some(int64(backupfmt.EnvelopeHeaderSize)), "WAL segment contains no frames", nil)
	}
	if frames[0].Meta.LSN != first {
		return nil, archiveErr(key, opt.Some(int64(backupfmt.EnvelopeHeaderSize+frames[0].Offset)),
			fmt.Sprintf("WAL segment first frame LSN %d does not match key start LSN %d", frames[0].Meta.LSN, first), nil)
	}
	if frames[len(frames)-1].Meta.LSN != last {
		return nil, archiveErr(key, opt.Some(int64(backupfmt.EnvelopeHeaderSize+frames[len(frames)-1].Offset)),
			fmt.Sprintf("WAL segment last frame LSN %d does not match key end LSN %d", frames[len(frames)-1].Meta.LSN, last), nil)
	}
	for i := 1; i < len(frames); i++ {
		if frames[i].Meta.LSN != frames[i-1].Meta.LSN+1 {
			return nil, archiveErr(key, opt.Some(int64(backupfmt.EnvelopeHeaderSize+frames[i].Offset)),
				fmt.Sprintf("WAL segment frame LSN %d is not consecutive after %d", frames[i].Meta.LSN, frames[i-1].Meta.LSN), nil)
		}
	}
	return frames, nil
}

func decodeWALFramesWithOffset(key backupfmt.ObjectKey, payload []byte) ([]DecodedWALFrame, error) {
	frames, err := DecodeWALFrames(payload)
	if err == nil {
		return frames, nil
	}
	// Re-scan to report the exact byte offset inside the object envelope.
	off := 0
	for off < len(payload) {
		frameStart := off
		objOff := int64(backupfmt.EnvelopeHeaderSize + frameStart)
		if len(payload)-off < 4 {
			return nil, archiveErr(key, opt.Some(objOff), "truncated WAL frame metadata length", err)
		}
		metaLen := uint64(payload[off]) | uint64(payload[off+1])<<8 | uint64(payload[off+2])<<16 | uint64(payload[off+3])<<24
		off += 4
		if metaLen > uint64(len(payload)-off) || uint64(len(payload)-off)-metaLen < 4 {
			return nil, archiveErr(key, opt.Some(objOff), fmt.Sprintf("truncated WAL frame metadata (%d bytes)", metaLen), err)
		}
		metaBytes := payload[off : off+int(metaLen)]
		off += int(metaLen)
		entryLen := uint64(payload[off]) | uint64(payload[off+1])<<8 | uint64(payload[off+2])<<16 | uint64(payload[off+3])<<24
		off += 4
		if entryLen > uint64(len(payload)-off) || uint64(len(payload)-off)-entryLen < 4 {
			return nil, archiveErr(key, opt.Some(objOff), fmt.Sprintf("truncated WAL frame entry (%d bytes)", entryLen), err)
		}
		off += int(entryLen)
		wantCRC := uint32(payload[off]) | uint32(payload[off+1])<<8 | uint32(payload[off+2])<<16 | uint32(payload[off+3])<<24
		gotCRC := crc32.Checksum(payload[frameStart:off], crc32cTable)
		off += 4
		if gotCRC != wantCRC {
			return nil, archiveErr(key, opt.Some(objOff), fmt.Sprintf("WAL frame crc32c mismatch: got %08x, want %08x", gotCRC, wantCRC), err)
		}
		if _, merr := backupfmt.DecodeWalEntryMeta(metaBytes); merr != nil {
			return nil, archiveErr(key, opt.Some(objOff), merr.Error(), merr)
		}
	}
	return nil, archiveErr(key, opt.Some(int64(backupfmt.EnvelopeHeaderSize)), err.Error(), err)
}

func ensureConfinedParentDirs(root vfs.Root, dir string) ([]string, error) {
	var createdDirs []string
	if dir == "." || dir == "" {
		return nil, nil
	}
	for cur := dir; cur != "." && cur != "/" && cur != ""; cur = path.Dir(cur) {
		if _, serr := root.Stat(filepath.FromSlash(cur)); errors.Is(serr, fs.ErrNotExist) {
			createdDirs = append(createdDirs, cur)
			continue
		} else if serr != nil {
			return nil, fmt.Errorf("stat staged directory %s: %w", cur, serr)
		}
		break
	}
	if len(createdDirs) > 0 {
		if err := root.MkdirAll(filepath.FromSlash(dir)); err != nil {
			return nil, fmt.Errorf("create staged directory %s: %w", dir, err)
		}
	}
	return createdDirs, nil
}

func syncCreatedDirs(root vfs.Root, dir string, createdDirs []string) error {
	if dir == "." || dir == "" {
		return nil
	}
	if err := root.SyncDir(filepath.FromSlash(dir)); err != nil {
		return fmt.Errorf("sync staged directory %s: %w", dir, err)
	}
	// Sync every newly created ancestor and the existing parent that holds
	// the topmost newly created directory entry.
	for i := 1; i < len(createdDirs); i++ {
		if err := root.SyncDir(filepath.FromSlash(createdDirs[i])); err != nil {
			return fmt.Errorf("sync staged directory %s: %w", createdDirs[i], err)
		}
	}
	if len(createdDirs) > 0 {
		topParent := path.Dir(createdDirs[len(createdDirs)-1])
		if topParent == "" {
			topParent = "."
		}
		if err := root.SyncDir(filepath.FromSlash(topParent)); err != nil {
			return fmt.Errorf("sync staged directory %s: %w", topParent, err)
		}
	}
	return nil
}

func writeConfinedFile(root vfs.Root, relSlash string, data []byte) (err error) {
	rel := filepath.FromSlash(relSlash)
	dir := path.Dir(relSlash)
	createdDirs, err := ensureConfinedParentDirs(root, dir)
	if err != nil {
		return err
	}
	f, err := root.Create(rel)
	if err != nil {
		return fmt.Errorf("create staged file %s: %w", relSlash, err)
	}
	if _, werr := f.Write(data); werr != nil {
		return errors.Join(fmt.Errorf("write staged file %s: %w", relSlash, werr), f.Close())
	}
	serr := f.Sync()
	cerr := f.Close()
	if serr != nil {
		return errors.Join(fmt.Errorf("sync staged file %s: %w", relSlash, serr), cerr)
	}
	if cerr != nil {
		return fmt.Errorf("close staged file %s: %w", relSlash, cerr)
	}
	return syncCreatedDirs(root, dir, createdDirs)
}
