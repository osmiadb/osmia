package backup

import (
	"bytes"
	"context"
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
	"github.com/osmiadb/osmia/internal/backup/internal/ledger"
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

// RestoreWindow is the closed restorable timestamp range [TMin, TSafe].
type RestoreWindow struct {
	TMin  backupfmt.UnixNanos
	TSafe backupfmt.UnixNanos
}

// String formats w as "[TMin, TSafe]" in RFC 3339 Nano UTC.
func (w RestoreWindow) String() string {
	return fmt.Sprintf("[%s, %s]", formatUnixNanos(w.TMin), formatUnixNanos(w.TSafe))
}

func formatUnixNanos(ns backupfmt.UnixNanos) string {
	return time.Unix(0, int64(ns)).UTC().Format(time.RFC3339Nano)
}

// ArchiveError reports a malformed, unsupported, truncated, incomplete,
// missing, or checksum-invalid backup archive object.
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

func toArchiveError(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := errors.AsType[*ArchiveError](err); ok {
		return err
	}
	if fe, ok := errors.AsType[*ledger.FormatError](err); ok {
		return archiveErr(fe.Key, fe.Offset, fe.Error(), fe)
	}
	return &ArchiveError{Msg: err.Error(), Err: err}
}

// RangeError reports a requested restore time outside [TMin, TSafe].
type RangeError struct {
	Requested backupfmt.UnixNanos
	Window    RestoreWindow
}

func (e *RangeError) Error() string {
	return fmt.Sprintf("requested restore time %s is outside restorable range %s", formatUnixNanos(e.Requested), e.Window)
}

// GapError reports a requested restore time inside an unrestorable gap, along
// with the nearest restorable times before and after it.
type GapError struct {
	Requested    backupfmt.UnixNanos
	After, Until opt.Val[backupfmt.UnixNanos]
}

func (e *GapError) Error() string {
	msg := fmt.Sprintf("backup has no restorable state at %s because a local WAL range was reclaimed", formatUnixNanos(e.Requested))
	if t, ok := e.After.Get(); ok {
		msg += "; the last restorable time before it is " + formatUnixNanos(t)
	}
	if t, ok := e.Until.Get(); ok {
		msg += "; the first restorable time after it is " + formatUnixNanos(t)
	}
	return msg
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

// archiveWALSpan is the WAL of one shard in one commit: inline frames or an
// external object reference.
type archiveWALSpan struct {
	key    backupfmt.ObjectKey
	first  logentry.LSN
	last   logentry.LSN
	object bool
	frames []byte
}

type archiveBase struct {
	key      backupfmt.ObjectKey
	manifest backupfmt.BaseManifest
}

// archiveDB holds what a restore to one commit needs: one base per shard and
// the WAL spans after them.
type archiveDB struct {
	id    ids.DatabaseID
	ends  map[ids.ShardID]logentry.LSN
	bases map[ids.ShardID][]archiveBase
	wals  map[ids.ShardID][]archiveWALSpan
}

type shardMapSnapshot struct {
	lsn  logentry.LSN
	time backupfmt.UnixNanos
	sm   shardmap.Map
}

// SnapshotReader is a server-free, read-only inspector of one backup archive
// commit. It never writes to store.
type SnapshotReader struct {
	store         objstore.Reader
	destID        backupfmt.DestinationID
	current       backupfmt.HistoryRef
	cutHist       backupfmt.HistoryRef
	cutSeq        backupfmt.CommitSeq
	cutID         backupfmt.CommitID
	time          backupfmt.UnixNanos
	clockWentBack bool
	db            *archiveDB
	window        RestoreWindow
	shards        []ids.ShardID
	smHistory     []shardMapSnapshot
	closed        bool
}

// maxArchiveScanRetries bounds re-scans when the log moves during an open.
const maxArchiveScanRetries = 16

// OpenSnapshotReader opens the latest restorable commit in store without
// modifying store.
func OpenSnapshotReader(ctx context.Context, store objstore.Reader) (*SnapshotReader, error) {
	return openSnapshotReaderAt(ctx, store, opt.None[backupfmt.UnixNanos]())
}

func openSnapshotReaderAt(ctx context.Context, store objstore.Reader, target opt.Val[backupfmt.UnixNanos]) (*SnapshotReader, error) {
	if store == nil {
		return nil, errors.New("open backup snapshot reader: store is nil")
	}
	for attempt := 0; ; attempt++ {
		firstOpt, err := ledger.ReadFirstItem(ctx, store)
		if err != nil {
			return nil, toArchiveError(err)
		}
		if !firstOpt.IsSome() {
			if _, merr := store.Get(ctx, backupfmt.MarkerKey()); merr == nil {
				return nil, &ArchiveError{Msg: "backup destination uses an incompatible older format; restore requires a backup written by this version"}
			} else if !errors.Is(merr, objstore.ErrNotFound) {
				return nil, &ArchiveError{Msg: merr.Error(), Err: merr}
			}
			return nil, &ArchiveError{Msg: "backup destination has no backup yet"}
		}
		h, err := ledger.ReadHistory(ctx, store)
		if err != nil {
			return nil, toArchiveError(err)
		}
		r, err := openHistoryAt(ctx, store, h, target)
		_, isLSNGap := errors.AsType[*LSNGapError](err)
		if (errors.Is(err, objstore.ErrNotFound) || isLSNGap) && attempt < maxArchiveScanRetries {
			moved, merr := h.Moved(ctx)
			if merr != nil {
				return nil, merr
			}
			if moved {
				continue
			}
		}
		if isLSNGap {
			return r, err
		}
		if errors.Is(err, objstore.ErrNotFound) {
			err = &ArchiveError{Msg: err.Error(), Err: err}
		}
		return r, err
	}
}

func openHistoryAt(ctx context.Context, store objstore.Reader, h *ledger.History, target opt.Val[backupfmt.UnixNanos]) (*SnapshotReader, error) {
	seg := h.Segments[0]
	if seg.End < seg.First {
		return nil, &ArchiveError{Msg: "backup destination has no restorable commit yet"}
	}
	head, err := h.Head(ctx)
	if err != nil {
		return nil, toArchiveError(err)
	}
	last := head
	if !last.Commit.Commit.Restorable {
		place, ok := last.Commit.Commit.LastRestorable.Get()
		if !ok {
			return nil, &ArchiveError{Msg: "backup destination has no restorable commit yet"}
		}
		if last, err = h.Find(ctx, place); err != nil {
			if errors.Is(err, objstore.ErrNotFound) {
				return nil, err
			}
			return nil, toArchiveError(err)
		}
	}
	var oldestPlace opt.Val[backupfmt.Place]
	var oldestTime backupfmt.UnixNanos
	if fl, hasFloor := h.Item.ItemFloor().Get(); hasFloor {
		oldestPlace = opt.Some(fl.Oldest)
		oldestTime = fl.OldestTime
	} else {
		oldest, ok, err := h.Oldest(ctx)
		if err != nil {
			if errors.Is(err, objstore.ErrNotFound) {
				return nil, err
			}
			return nil, toArchiveError(err)
		}
		if !ok {
			oldest = last
		}
		oldestPlace = opt.Some(oldest.Commit.Commit.Place)
		tMin, err := h.OldestTime(ctx, opt.None[backupfmt.Place](), oldest)
		if err != nil {
			if errors.Is(err, objstore.ErrNotFound) {
				return nil, err
			}
			return nil, toArchiveError(err)
		}
		oldestTime = tMin
	}
	tSafe := last.Commit.Commit.Date()
	window := RestoreWindow{TMin: min(oldestTime, tSafe), TSafe: tSafe}
	at := last
	cutTime := last.Commit.Commit.CutTime
	clockWentBack := false
	if t, hasTarget := target.Get(); hasTarget {
		if t > window.TSafe {
			return nil, &RangeError{Requested: t, Window: window}
		}
		at, cutTime, clockWentBack, err = findCommit(ctx, store, h, head, oldestPlace, oldestTime, t, window)
		if err != nil {
			return nil, err
		}
	}
	db, err := readCommitsOf(ctx, store, h, at)
	if err != nil {
		return nil, err
	}
	shards, history, err := inspectArchiveDB(ctx, store, db)
	if err != nil {
		return nil, err
	}
	return &SnapshotReader{
		store:         store,
		destID:        h.Destination,
		current:       h.Segments[0].History,
		cutHist:       h.Segments[at.Segment].History,
		cutSeq:        at.Commit.Commit.Place.Seq,
		cutID:         at.Commit.ID,
		db:            db,
		window:        window,
		time:          cutTime,
		clockWentBack: clockWentBack,
		shards:        shards,
		smHistory:     history,
	}, nil
}

// findCommit maps target date t via ledger.History.SearchDate, refusing dates
// before oldestTime when no dated commit is found and reporting a GapError when
// the last commit read is unrestorable.
func findCommit(
	ctx context.Context,
	store objstore.Reader,
	h *ledger.History,
	head ledger.At,
	oldestPlace opt.Val[backupfmt.Place],
	oldestTime backupfmt.UnixNanos,
	t backupfmt.UnixNanos,
	window RestoreWindow,
) (ledger.At, backupfmt.UnixNanos, bool, error) {
	scan := func(at ledger.At, maxStamp, maxDate backupfmt.UnixNanos) (opt.Val[backupfmt.UnixNanos], error) {
		return maxEntryStampAtOrBefore(ctx, store, h.Destination, h.Item.ItemIdentity().DatabaseID(), h.Segments[at.Segment].History, at.Commit, maxStamp, maxDate)
	}
	match, err := h.SearchDate(ctx, head, oldestPlace, oldestTime, t, scan)
	if err != nil {
		if errors.Is(err, objstore.ErrNotFound) {
			return ledger.At{}, 0, false, err
		}
		return ledger.At{}, 0, false, toArchiveError(err)
	}
	switch m := match.(type) {
	case ledger.DateBeforeOldest:
		return ledger.At{}, 0, false, &RangeError{Requested: t, Window: window}
	case ledger.DateFound:
		return m.At, m.CutTime, m.ClockWentBack, nil
	case ledger.DateGap:
		return ledger.At{}, 0, false, gapErrorAt(ctx, h, head, oldestPlace, oldestTime, t, window.TSafe, m.At, scan)
	default:
		return ledger.At{}, 0, false, fmt.Errorf("unexpected date search result %T", match)
	}
}

// gapErrorAt builds the GapError for target t, whose search ended at the
// unrestorable commit at. It reports After only when that date is before t, and
// Until only when that date is after t. Each reported bound is one that a
// restore accepts: it is not after tSafe, and the date search finds a state at it.
func gapErrorAt(
	ctx context.Context,
	h *ledger.History,
	head ledger.At,
	oldestPlace opt.Val[backupfmt.Place],
	oldestTime backupfmt.UnixNanos,
	t, tSafe backupfmt.UnixNanos,
	at ledger.At,
	scan func(at ledger.At, maxStamp, maxDate backupfmt.UnixNanos) (opt.Val[backupfmt.UnixNanos], error),
) error {
	// The clock can go back after a commit, so its date can be one that no
	// restore accepts.
	accepted := func(bound backupfmt.UnixNanos) (bool, error) {
		if bound > tSafe {
			return false, nil
		}
		match, err := h.SearchDate(ctx, head, oldestPlace, oldestTime, bound, scan)
		if err != nil {
			if errors.Is(err, objstore.ErrNotFound) {
				return false, err
			}
			return false, toArchiveError(err)
		}
		switch match.(type) {
		case ledger.DateFound:
			return true, nil
		case ledger.DateBeforeOldest, ledger.DateGap:
			return false, nil
		default:
			return false, fmt.Errorf("unexpected date search result %T", match)
		}
	}
	e := &GapError{Requested: t}
	if place, hasPlace := at.Commit.Commit.LastRestorable.Get(); hasPlace {
		oldest, hasOldest := oldestPlace.Get()
		if !hasOldest || !place.Before(oldest) {
			before, err := h.Find(ctx, place)
			if err != nil {
				if errors.Is(err, objstore.ErrNotFound) {
					return err
				}
				return toArchiveError(err)
			}
			if d := before.Commit.Commit.Date(); d < t {
				ok, err := accepted(d)
				if err != nil {
					return err
				}
				if ok {
					e.After = opt.Some(d)
				}
			}
		}
	}
	after, ok, err := h.Restorable(ctx, at)
	if err != nil {
		if errors.Is(err, objstore.ErrNotFound) {
			return err
		}
		return toArchiveError(err)
	}
	if ok {
		until, err := h.OldestTime(ctx, opt.None[backupfmt.Place](), after)
		if err != nil {
			if errors.Is(err, objstore.ErrNotFound) {
				return err
			}
			return toArchiveError(err)
		}
		if u := min(until, after.Commit.Commit.Date()); u > t {
			ok, err := accepted(u)
			if err != nil {
				return err
			}
			if ok {
				e.Until = opt.Some(u)
			}
		}
	}
	return e
}

func maxEntryStampAtOrBefore(
	ctx context.Context,
	store objstore.Reader,
	destID backupfmt.DestinationID,
	dbID ids.DatabaseID,
	hist backupfmt.HistoryRef,
	c ledger.Commit,
	maxStamp, maxDate backupfmt.UnixNanos,
) (opt.Val[backupfmt.UnixNanos], error) {
	var best opt.Val[backupfmt.UnixNanos]
	if len(c.Commit.WAL) == 0 {
		return best, nil
	}
	commitKey, err := backupfmt.CommitKey(destID, hist, c.Commit.Place.Seq)
	if err != nil {
		return best, err
	}
	for _, w := range c.Commit.WAL {
		sp := archiveWALSpan{key: commitKey, first: w.FirstLSN, last: w.LastLSN}
		baseOff := int64(0)
		switch p := w.Payload.(type) {
		case backupfmt.InlineWAL:
			sp.frames = p.Frames
		case backupfmt.ObjectWAL:
			sp.key = p.Key
			sp.object = true
			baseOff = backupfmt.EnvelopeHeaderSize
		}
		frames, err := readSpan(ctx, store, dbID, sp)
		if err != nil {
			return best, err
		}
		for _, fr := range frames {
			if fr.Meta.Time > maxStamp {
				continue
			}
			entry, derr := logentry.DecodeEntry(fr.Meta.LSN, fr.Entry)
			if derr != nil {
				return best, archiveErr(sp.key, opt.Some(baseOff+int64(fr.Offset)),
					fmt.Sprintf("decode WAL entry at LSN %d: %v", fr.Meta.LSN, derr), derr)
			}
			if backupfmt.UnixNanos(entry.EntryDate().Time().UnixNano()) <= maxDate {
				if cur, ok := best.Get(); !ok || fr.Meta.Time > cur {
					best = opt.Some(fr.Meta.Time)
				}
			}
		}
	}
	return best, nil
}

// readCommitsOf reads the bases of at and the commits from the earliest WAL
// commit they need up to at.
func readCommitsOf(ctx context.Context, store objstore.Reader, h *ledger.History, at ledger.At) (*archiveDB, error) {
	db := &archiveDB{
		id:    h.Item.ItemIdentity().DatabaseID(),
		ends:  map[ids.ShardID]logentry.LSN{},
		bases: map[ids.ShardID][]archiveBase{},
		wals:  map[ids.ShardID][]archiveWALSpan{},
	}
	for _, e := range at.Commit.Commit.Ends {
		db.ends[e.ShardID] = e.LSN
	}
	state, err := h.State(ctx, at)
	if err != nil {
		if errors.Is(err, objstore.ErrNotFound) {
			return nil, err
		}
		return nil, toArchiveError(err)
	}
	first := at.Commit.Commit.Place.Seq + 1
	for _, b := range state.Bases {
		m, err := readManifest(ctx, store, h.Destination, b.Manifest)
		if err != nil {
			return nil, err
		}
		if m.DatabaseID != db.id {
			return nil, archiveErr(b.Manifest, opt.Some(int64(backupfmt.EnvelopeHeaderSize)),
				fmt.Sprintf("manifest database ID %s does not match archive database ID %s", m.DatabaseID, db.id), nil)
		}
		db.bases[m.ShardID] = []archiveBase{{key: b.Manifest, manifest: m}}
		first = min(first, b.WalFrom.Seq)
	}
	err = h.Range(ctx, first, at, func(hist backupfmt.HistoryRef, c ledger.Commit) error {
		commitKey, kerr := backupfmt.CommitKey(h.Destination, hist, c.Commit.Place.Seq)
		if kerr != nil {
			return kerr
		}
		for _, w := range c.Commit.WAL {
			sp := archiveWALSpan{
				key:   commitKey,
				first: w.FirstLSN,
				last:  w.LastLSN,
			}
			switch p := w.Payload.(type) {
			case backupfmt.InlineWAL:
				sp.frames = p.Frames
			case backupfmt.ObjectWAL:
				sp.key = p.Key
				sp.object = true
			}
			db.wals[w.ShardID] = append(db.wals[w.ShardID], sp)
		}
		return nil
	})
	if err != nil && !errors.Is(err, objstore.ErrNotFound) {
		err = toArchiveError(err)
	}
	return db, err
}

func readManifest(ctx context.Context, store objstore.Reader, destID backupfmt.DestinationID, key backupfmt.ObjectKey) (backupfmt.BaseManifest, error) {
	mOpt, err := ledger.ReadBaseManifest(ctx, store, destID, key)
	if err != nil {
		if fe, ok := errors.AsType[*ledger.FormatError](err); ok {
			return backupfmt.BaseManifest{}, archiveErr(fe.Key, fe.Offset, fe.Error(), fe)
		}
		return backupfmt.BaseManifest{}, archiveErr(key, opt.Some(int64(backupfmt.EnvelopeHeaderSize)), err.Error(), err)
	}
	m, ok := mOpt.Get()
	if !ok {
		return backupfmt.BaseManifest{}, fmt.Errorf("read backup base manifest %s: %w", key.IdentName(), objstore.ErrNotFound)
	}
	return m, nil
}

// DatabaseID returns the single DatabaseID of the archive.
func (r *SnapshotReader) DatabaseID() ids.DatabaseID { return r.db.id }

// Window returns the archive's closed restorable [TMin, TSafe] date range.
func (r *SnapshotReader) Window() RestoreWindow { return r.window }

// ClockWentBack reports whether resolving the requested restore date found a
// commit with its own cut date after a backward clock step.
func (r *SnapshotReader) ClockWentBack() bool { return r.clockWentBack }

// Shards returns the active shard set reconstructed from Meta's shard_map in
// canonical order ("meta", "global", "shard_<n>"...).
func (r *SnapshotReader) Shards() []ids.ShardID { return slices.Clone(r.shards) }

// Close marks the reader closed. It never closes the caller-supplied store.
func (r *SnapshotReader) Close() error {
	r.closed = true
	return nil
}

// BaseManifests returns the base manifests of shardID.
func (r *SnapshotReader) BaseManifests(shardID ids.ShardID) []backupfmt.BaseManifest {
	bases := r.db.bases[shardID]
	out := make([]backupfmt.BaseManifest, len(bases))
	for i, b := range bases {
		out[i] = b.manifest
	}
	return out
}

// ReadBaseObject fetches, envelope-verifies, and integrity-checks one base
// checkpoint object referenced by file.
func (r *SnapshotReader) ReadBaseObject(ctx context.Context, shardID ids.ShardID, file backupfmt.BaseFile) ([]byte, error) {
	if r.closed {
		return nil, errors.New("backup snapshot reader is closed")
	}
	return readVerifiedBaseObject(ctx, r.store, r.db.id, shardID, file)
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
		return r.time, nil
	}
	ns, inRange := unixNanosBounded(t)
	if !inRange {
		return 0, fmt.Errorf("requested restore time %s is outside restorable range %s", t.UTC().Format(time.RFC3339Nano), r.window)
	}
	if ns > r.window.TSafe {
		return 0, &RangeError{Requested: ns, Window: r.window}
	}
	return r.time, nil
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

// inspectArchiveDB returns the active shards of db and Meta's shard_map
// history.
func inspectArchiveDB(ctx context.Context, store objstore.Reader, db *archiveDB) ([]ids.ShardID, []shardMapSnapshot, error) {
	metaBases := db.bases[shardmap.MetaID]
	if len(metaBases) == 0 {
		return nil, nil, &ArchiveError{Msg: fmt.Sprintf("database %s has no base checkpoint for shard %q", db.id, shardmap.MetaID)}
	}
	history, err := readMetaShardMapHistory(ctx, store, db, metaBases, db.ends[shardmap.MetaID])
	if err != nil {
		return nil, nil, err
	}
	if len(history) == 0 {
		return nil, nil, &ArchiveError{Msg: fmt.Sprintf("database %s meta shard contains no shard_map", db.id)}
	}
	shards := append([]ids.ShardID{shardmap.MetaID, shardmap.GlobalID}, history[len(history)-1].sm.ActiveTenantShards()...)
	for _, sid := range shards {
		if len(db.bases[sid]) == 0 {
			return nil, nil, &ArchiveError{Msg: fmt.Sprintf("database %s has no base checkpoint for shard %q", db.id, sid)}
		}
	}
	return shards, history, nil
}

type metaRunGap = archiveWALSpan

func readMetaShardMapHistory(ctx context.Context, store objstore.Reader, db *archiveDB, metaBases []archiveBase, shippedLSN logentry.LSN) ([]shardMapSnapshot, error) {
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
			if g.first > 0 && g.first-1 < missingLast {
				missingLast = g.first - 1
			}
			if frames, ferr := readSpan(ctx, store, db.id, g); ferr == nil && len(frames) > 0 {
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
	store objstore.Reader,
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
	metaSpans := db.wals[shardmap.MetaID]
	for si, sp := range metaSpans {
		if sp.last < nextLSN {
			continue
		}
		if sp.first > nextLSN {
			if sp.first <= shippedLSN {
				return history, nextLSN, prevTime, opt.Some(sp), false, nil
			}
			return history, nextLSN, prevTime, opt.None[metaRunGap](), false, nil
		}
		frames, err := readSpan(ctx, store, db.id, sp)
		if err != nil {
			if sp.object && errors.Is(err, objstore.ErrNotFound) {
				return nil, 0, 0, opt.None[metaRunGap](), false, missingSpanGapError(ctx, store, db.id, shardmap.MetaID, sp, metaSpans[si+1:], nextLSN, shippedLSN, true, prevTime)
			}
			return nil, 0, 0, opt.None[metaRunGap](), false, err
		}
		for _, fr := range frames {
			if fr.Meta.LSN < nextLSN {
				prevTime = fr.Meta.Time
				continue
			}
			if fr.Meta.LSN != nextLSN {
				return history, nextLSN, prevTime, opt.Some(sp), false, nil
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

func readVerifiedBaseObject(ctx context.Context, store objstore.Reader, wantDB ids.DatabaseID, shardID ids.ShardID, file backupfmt.BaseFile) ([]byte, error) {
	key, ok := file.Object.Get()
	if !ok {
		return nil, &ArchiveError{Msg: fmt.Sprintf("shard %q file %s has no object key", shardID, file.Path)}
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
	sums, err := statemachine.CheckFile(file.Path, int64(len(payload)), bytes.NewReader(payload))
	if err != nil {
		return nil, archiveErr(key, opt.Some(int64(backupfmt.EnvelopeHeaderSize)), err.Error(), err)
	}
	if want := (statemachine.FileSums{SHA256: file.SHA256, CRC32C: file.CRC32C}); sums != want {
		return nil, archiveErr(key, opt.Some(int64(backupfmt.EnvelopeHeaderSize)), fmt.Sprintf("file %s has checksums %x, want %x", file.Path, sums, want), nil)
	}
	return payload, nil
}

func missingSpanGapError(
	ctx context.Context,
	store objstore.Reader,
	dbID ids.DatabaseID,
	shardID ids.ShardID,
	missing archiveWALSpan,
	later []archiveWALSpan,
	nextLSN, shippedLSN logentry.LSN,
	hasEnd bool,
	prevTime backupfmt.UnixNanos,
) *LSNGapError {
	missingFirst := max(nextLSN, missing.first)
	missingLast := missing.last
	if hasEnd && shippedLSN < missingLast {
		missingLast = shippedLSN
	}
	var nextTime opt.Val[backupfmt.UnixNanos]
	for _, next := range later {
		if next.last < missingLast+1 {
			continue
		}
		if frames, ferr := readSpan(ctx, store, dbID, next); ferr == nil && len(frames) > 0 {
			nextTime = opt.Some(frames[0].Meta.Time)
			break
		}
	}
	return &LSNGapError{
		ShardID:      shardID,
		MissingFirst: missingFirst,
		MissingLast:  missingLast,
		PrevTime:     opt.Some(prevTime),
		NextTime:     nextTime,
	}
}

func readSpan(ctx context.Context, store objstore.Reader, wantDB ids.DatabaseID, sp archiveWALSpan) ([]DecodedWALFrame, error) {
	payload := sp.frames
	baseOff := int64(0)
	if sp.object {
		baseOff = backupfmt.EnvelopeHeaderSize
		data, err := store.Get(ctx, sp.key)
		if err != nil {
			return nil, fmt.Errorf("read backup WAL %s: %w", sp.key, err)
		}
		hdr, decoded, err := decodeEnvelopeAt(sp.key, data)
		if err != nil {
			return nil, err
		}
		if hdr.DatabaseID != wantDB {
			return nil, archiveErr(sp.key, opt.Some(int64(12)), fmt.Sprintf("object database ID %s does not match expected %s", hdr.DatabaseID, wantDB), nil)
		}
		payload = decoded
	}
	frames, err := decodeWALFramesWithOffset(sp.key, baseOff, payload)
	if err != nil {
		return nil, err
	}
	next := sp.first
	for _, fr := range frames {
		if fr.Meta.LSN != next {
			return nil, archiveErr(sp.key, opt.Some(baseOff+int64(fr.Offset)), fmt.Sprintf("WAL frame has LSN %d, want %d", fr.Meta.LSN, next), nil)
		}
		next++
	}
	if next != sp.last+1 {
		return nil, archiveErr(sp.key, opt.None[int64](), fmt.Sprintf("WAL ends at LSN %d, and the commit says %d", next-1, sp.last), nil)
	}
	return frames, nil
}

func decodeWALFramesWithOffset(key backupfmt.ObjectKey, baseOff int64, payload []byte) ([]DecodedWALFrame, error) {
	frames, err := DecodeWALFrames(payload)
	if err == nil {
		return frames, nil
	}
	off := 0
	for off < len(payload) {
		frameStart := off
		objOff := baseOff + int64(frameStart)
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
	return nil, archiveErr(key, opt.Some(baseOff), err.Error(), err)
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
