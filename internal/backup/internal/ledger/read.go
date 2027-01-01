package ledger

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

// ReadFirstItem returns log item 1, or None when the log is empty.
func ReadFirstItem(ctx context.Context, store objstore.Reader) (opt.Val[backupfmt.KnownItem], error) {
	return readItemAt(ctx, store, backupfmt.FirstItemKey(), 1)
}

// ReadItem returns the log item at index in the destination log identified by
// destID, or None when that index is free.
func ReadItem(ctx context.Context, store objstore.Reader, destID backupfmt.DestinationID, index backupfmt.LogIndex) (opt.Val[backupfmt.KnownItem], error) {
	key, err := backupfmt.ItemKey(index, destID)
	if err != nil {
		return opt.None[backupfmt.KnownItem](), err
	}
	return readItemAt(ctx, store, key, index)
}

// FormatError reports a malformed, unsupported, truncated, or mismatched backup
// archive object together with its key and byte offset when known.
type FormatError struct {
	Key    backupfmt.ObjectKey
	Offset opt.Val[int64]
	Err    error
}

func (e *FormatError) Error() string { return e.Err.Error() }
func (e *FormatError) Unwrap() error { return e.Err }

func formatErr(key backupfmt.ObjectKey, off opt.Val[int64], err error) error {
	return &FormatError{Key: key, Offset: off, Err: err}
}

func readItemAt(ctx context.Context, store objstore.Reader, key backupfmt.ObjectKey, index backupfmt.LogIndex) (opt.Val[backupfmt.KnownItem], error) {
	hdr, payload, exists, err := readPayload(ctx, store, key)
	if !exists || err != nil {
		return opt.None[backupfmt.KnownItem](), err
	}
	it, err := backupfmt.DecodeLogItem(payload)
	if err != nil {
		return opt.None[backupfmt.KnownItem](), formatErr(key, opt.Some(int64(backupfmt.EnvelopeHeaderSize)), fmt.Errorf("read log item %d: %w", index, err))
	}
	if hdr.DatabaseID != it.ItemIdentity().DatabaseID() {
		return opt.None[backupfmt.KnownItem](), formatErr(key, opt.Some(int64(12)), fmt.Errorf("read log item %d: envelope database ID %s does not match item database ID %s", index, hdr.DatabaseID, it.ItemIdentity().DatabaseID()))
	}
	return opt.Some(backupfmt.KnownItem{Index: index, Item: it}), nil
}

// ReadCommit returns commit seq of hist under destID, or None when that number
// is free.
func ReadCommit(ctx context.Context, store objstore.Reader, destID backupfmt.DestinationID, hist backupfmt.HistoryRef, seq backupfmt.CommitSeq) (opt.Val[Commit], error) {
	c, _, err := readCommit(ctx, store, destID, hist, seq)
	return c, err
}

func readCommit(ctx context.Context, store objstore.Reader, destID backupfmt.DestinationID, hist backupfmt.HistoryRef, seq backupfmt.CommitSeq) (opt.Val[Commit], ids.DatabaseID, error) {
	key, err := backupfmt.CommitKey(destID, hist, seq)
	if err != nil {
		return opt.None[Commit](), ids.DatabaseID{}, err
	}
	hdr, payload, exists, err := readPayload(ctx, store, key)
	if !exists || err != nil {
		return opt.None[Commit](), ids.DatabaseID{}, err
	}
	c, id, err := backupfmt.DecodeCommit(payload)
	if err != nil {
		return opt.None[Commit](), ids.DatabaseID{}, formatErr(key, opt.Some(int64(backupfmt.EnvelopeHeaderSize)), fmt.Errorf("read %s: %w", key.IdentName(), err))
	}
	if c.Place.Seq != seq || c.Place.History != hist.Index {
		return opt.None[Commit](), ids.DatabaseID{}, formatErr(key, opt.Some(int64(backupfmt.EnvelopeHeaderSize)), fmt.Errorf("object %s holds commit for %v", key.IdentName(), c.Place))
	}
	if err := checkCommitObjects(destID, hist, c); err != nil {
		return opt.None[Commit](), ids.DatabaseID{}, formatErr(key, opt.Some(int64(backupfmt.EnvelopeHeaderSize)), fmt.Errorf("object %s: %w", key.IdentName(), err))
	}
	return opt.Some(Commit{Commit: c, ID: id}), hdr.DatabaseID, nil
}

// ReadBaseManifest returns the base manifest at key under destID, or None when
// that name is free. It refuses a manifest whose name or files are under
// another DestinationID, or whose shard is not the shard of its name.
func ReadBaseManifest(ctx context.Context, store objstore.Reader, destID backupfmt.DestinationID, key backupfmt.ObjectKey) (opt.Val[backupfmt.BaseManifest], error) {
	none := opt.None[backupfmt.BaseManifest]()
	own, ok := fileObjectUnder(destID, key)
	if !ok {
		return none, formatErr(key, opt.None[int64](), fmt.Errorf("manifest key %s does not belong to destination %s", key.IdentName(), destID))
	}
	hdr, payload, exists, err := readPayload(ctx, store, key)
	if !exists || err != nil {
		return none, err
	}
	m, err := backupfmt.DecodeBaseManifest(payload)
	if err != nil {
		return none, formatErr(key, opt.Some(int64(backupfmt.EnvelopeHeaderSize)), fmt.Errorf("read %s: %w", key.IdentName(), err))
	}
	if hdr.DatabaseID != m.DatabaseID {
		return none, formatErr(key, opt.Some(int64(12)), fmt.Errorf("read %s: envelope database ID %s does not match manifest database ID %s", key.IdentName(), hdr.DatabaseID, m.DatabaseID))
	}
	if m.ShardID != own.Shard {
		return none, formatErr(key, opt.Some(int64(backupfmt.EnvelopeHeaderSize)), fmt.Errorf("object %s holds a manifest of shard %s", key.IdentName(), m.ShardID))
	}
	for i, f := range m.Files {
		obj, ok := f.Object.Get()
		if !ok {
			continue
		}
		if _, ok := fileObjectUnder(destID, obj); !ok {
			return none, formatErr(key, opt.Some(int64(backupfmt.EnvelopeHeaderSize)), fmt.Errorf("object %s: file %d: object key %s does not belong to destination %s", key.IdentName(), i, obj.IdentName(), destID))
		}
	}
	return opt.Some(m), nil
}

// fileObjectUnder parses key as a base file or manifest key under destID.
func fileObjectUnder(destID backupfmt.DestinationID, key backupfmt.ObjectKey) (backupfmt.FileObject, bool) {
	parsed, ok := backupfmt.ParseHistoryObject(key)
	if !ok {
		return backupfmt.FileObject{}, false
	}
	obj, ok := parsed.(backupfmt.FileObject)
	return obj, ok && obj.Destination == destID
}

func checkCommitObjects(destID backupfmt.DestinationID, hist backupfmt.HistoryRef, c backupfmt.Commit) error {
	for i, w := range c.WAL {
		obj, ok := w.Payload.(backupfmt.ObjectWAL)
		if !ok {
			continue
		}
		parsed, ok := backupfmt.ParseHistoryObject(obj.Key)
		if !ok {
			return fmt.Errorf("wal %d: object key %s is not a WAL key", i, obj.Key.IdentName())
		}
		walObj, isWAL := parsed.(backupfmt.WALObject)
		if !isWAL || walObj.Destination != destID || walObj.History != hist || walObj.Seq != c.Place.Seq {
			return fmt.Errorf("wal %d: object key %s does not belong to destination %s history %d commit %d", i, obj.Key.IdentName(), destID, hist.Index, c.Place.Seq)
		}
	}
	if nb, ok := c.Bases.(backupfmt.NewBases); ok {
		return checkBaseStateDestination(destID, nb.State)
	}
	return nil
}

func checkBaseStateDestination(destID backupfmt.DestinationID, st backupfmt.BaseState) error {
	for i, b := range st.Bases {
		if _, ok := fileObjectUnder(destID, b.Manifest); !ok {
			return fmt.Errorf("base %d: manifest key %s does not belong to destination %s", i, b.Manifest.IdentName(), destID)
		}
	}
	return nil
}

func readPayload(ctx context.Context, store objstore.Reader, key backupfmt.ObjectKey) (backupfmt.EnvelopeHeader, []byte, bool, error) {
	data, err := store.Get(ctx, key)
	if errors.Is(err, objstore.ErrNotFound) {
		return backupfmt.EnvelopeHeader{}, nil, false, nil
	}
	if err != nil {
		return backupfmt.EnvelopeHeader{}, nil, false, err
	}
	hdr, payload, err := backupfmt.DecodeEnvelope(data)
	if err != nil {
		var off int64
		if herr, ok := errors.AsType[*backupfmt.HeaderError](err); ok {
			off = herr.Offset
		} else if len(data) >= backupfmt.EnvelopeHeaderSize+backupfmt.EnvelopeTrailerSize {
			off = int64(len(data) - backupfmt.EnvelopeTrailerSize)
		}
		return backupfmt.EnvelopeHeader{}, nil, false, formatErr(key, opt.Some(off), fmt.Errorf("read %s: %w", key.IdentName(), err))
	}
	return hdr, payload, true, nil
}

// lastOf returns the largest contiguous number after from that exists, or
// from. It doubles step size until missing, then binary-searches the interval.
func lastOf(ctx context.Context, store objstore.Reader, from uint64, key func(uint64) (backupfmt.ObjectKey, error)) (uint64, error) {
	there := func(n uint64) (bool, error) {
		k, err := key(n)
		if err != nil {
			return false, err
		}
		_, err = store.GetRange(ctx, k, 0, 1)
		if errors.Is(err, objstore.ErrNotFound) {
			return false, nil
		}
		return err == nil, err
	}
	lo, step := from, uint64(1)
	var hi uint64
	for {
		if step > math.MaxUint64-lo {
			ok, err := there(math.MaxUint64)
			if err != nil {
				return 0, err
			}
			if ok {
				return math.MaxUint64, nil
			}
			hi = math.MaxUint64
			break
		}
		probe := lo + step
		ok, err := there(probe)
		if err != nil {
			return 0, err
		}
		if !ok {
			hi = probe
			break
		}
		lo = probe
		if step > math.MaxUint64/2 {
			step = math.MaxUint64 - lo
		} else {
			step *= 2
		}
	}
	for lo+1 < hi {
		mid := lo + (hi-lo)/2
		ok, err := there(mid)
		if err != nil {
			return 0, err
		}
		if ok {
			lo = mid
		} else {
			hi = mid
		}
	}
	return lo, nil
}

// LastItem reads log item 1 and returns the last contiguous log item carrying
// its DestinationID, or None when log item 1 is missing. Items with any other
// DestinationID are ignored.
func LastItem(ctx context.Context, store objstore.Reader) (opt.Val[backupfmt.KnownItem], error) {
	firstOpt, err := ReadFirstItem(ctx, store)
	if err != nil {
		return opt.None[backupfmt.KnownItem](), err
	}
	first, ok := firstOpt.Get()
	if !ok {
		return opt.None[backupfmt.KnownItem](), nil
	}
	last, err := lastItemFrom(ctx, store, first)
	if err != nil {
		return opt.None[backupfmt.KnownItem](), err
	}
	return opt.Some(last), nil
}

func lastItemFrom(ctx context.Context, store objstore.Reader, first backupfmt.KnownItem) (backupfmt.KnownItem, error) {
	destID := backupfmt.DestinationIDOf(first.Item.ItemID())
	i, err := lastOf(ctx, store, 1, func(n uint64) (backupfmt.ObjectKey, error) {
		return backupfmt.ItemKey(backupfmt.LogIndex(n), destID)
	})
	if err != nil {
		return backupfmt.KnownItem{}, err
	}
	if i == 1 {
		return first, nil
	}
	lastOpt, err := ReadItem(ctx, store, destID, backupfmt.LogIndex(i))
	if err != nil {
		return backupfmt.KnownItem{}, err
	}
	last, ok := lastOpt.Get()
	if !ok {
		return backupfmt.KnownItem{}, fmt.Errorf("log item %d: %w", i, objstore.ErrNotFound)
	}
	if firstDB, lastDB := first.Item.ItemIdentity().DatabaseID(), last.Item.ItemIdentity().DatabaseID(); lastDB != firstDB {
		key, kerr := backupfmt.ItemKey(backupfmt.LogIndex(i), destID)
		err := fmt.Errorf("log item %d database ID %s does not match log item 1 database ID %s", i, lastDB, firstDB)
		if kerr == nil {
			return backupfmt.KnownItem{}, formatErr(key, opt.Some(int64(12)), err)
		}
		return backupfmt.KnownItem{}, err
	}
	return last, nil
}

// StateOf returns the newest base state after commit c of hist under destID.
func StateOf(ctx context.Context, store objstore.Reader, destID backupfmt.DestinationID, hist backupfmt.HistoryRef, c Commit) (backupfmt.BaseState, error) {
	return stateOf(ctx, store, destID, hist, c, opt.None[ids.DatabaseID]())
}

func stateOf(ctx context.Context, store objstore.Reader, destID backupfmt.DestinationID, hist backupfmt.HistoryRef, c Commit, wantDB opt.Val[ids.DatabaseID]) (backupfmt.BaseState, error) {
	switch b := c.Commit.Bases.(type) {
	case backupfmt.NewBases:
		if err := checkBaseStateDestination(destID, b.State); err != nil {
			return backupfmt.BaseState{}, err
		}
		return b.State, nil
	case backupfmt.NoBases:
		return backupfmt.BaseState{}, nil
	case backupfmt.BasesAt:
		sOpt, dbID, err := readCommit(ctx, store, destID, hist, b.Seq)
		if err != nil {
			return backupfmt.BaseState{}, err
		}
		s, ok := sOpt.Get()
		if !ok {
			return backupfmt.BaseState{}, missingCommit(destID, hist, b.Seq)
		}
		if expected, hasWant := wantDB.Get(); hasWant && dbID != expected {
			k, kerr := backupfmt.CommitKey(destID, hist, b.Seq)
			err := fmt.Errorf("commit %s database ID %s does not match archive database ID %s", commitKeyName(destID, hist, b.Seq), dbID, expected)
			if kerr == nil {
				return backupfmt.BaseState{}, formatErr(k, opt.Some(int64(12)), err)
			}
			return backupfmt.BaseState{}, err
		}
		nb, ok := s.Commit.Bases.(backupfmt.NewBases)
		if !ok {
			k, kerr := backupfmt.CommitKey(destID, hist, b.Seq)
			err := fmt.Errorf("commit %s has no new base state", commitKeyName(destID, hist, b.Seq))
			if kerr == nil {
				return backupfmt.BaseState{}, formatErr(k, opt.Some(int64(backupfmt.EnvelopeHeaderSize)), err)
			}
			return backupfmt.BaseState{}, err
		}
		return nb.State, nil
	default:
		return backupfmt.BaseState{}, fmt.Errorf("unknown bases type %T", c.Commit.Bases)
	}
}

func commitKeyName(destID backupfmt.DestinationID, hist backupfmt.HistoryRef, seq backupfmt.CommitSeq) string {
	k, err := backupfmt.CommitKey(destID, hist, seq)
	if err != nil {
		return fmt.Sprintf("h/%s/%d-%s/main/c/%d", destID, hist.Index, hist.ID, seq)
	}
	return k.IdentName()
}

func missingCommit(destID backupfmt.DestinationID, hist backupfmt.HistoryRef, seq backupfmt.CommitSeq) error {
	return fmt.Errorf("%s: %w", commitKeyName(destID, hist, seq), objstore.ErrNotFound)
}

// Segment is the open range of commits in one history column.
type Segment struct {
	History backupfmt.HistoryRef
	First   backupfmt.CommitSeq
	End     backupfmt.CommitSeq
	// ToTime is set on segments superseded by a takeover cut and clamps search
	// timestamps entering this segment.
	ToTime opt.Val[backupfmt.UnixNanos]
}

// firstOpen returns the first commit sequence in history index that is not
// closed by it.
func firstOpen(it backupfmt.Item, index backupfmt.LogIndex) backupfmt.CommitSeq {
	if fl, ok := it.ItemFloor().Get(); ok && fl.Closed.History == index {
		return max(1, fl.Closed.Seq)
	}
	return 1
}

// History represents the current history at a destination and lazily loads
// unclosed parent segments across takeovers.
type History struct {
	store       objstore.Reader
	Destination backupfmt.DestinationID
	Index       backupfmt.LogIndex
	Item        backupfmt.Item
	// Segments holds the newest segment first.
	Segments []Segment
	whole    bool
}

// At identifies a commit returned by a History lookup together with the search
// timestamp clamped by any takeover cuts traversed to reach it.
type At struct {
	Segment int
	Commit  Commit
	Time    backupfmt.UnixNanos
}

// ReadHistory reads the latest log item and last commit, retrying if the log
// advances while reading.
func ReadHistory(ctx context.Context, store objstore.Reader) (*History, error) {
	for {
		firstOpt, err := ReadFirstItem(ctx, store)
		if err != nil {
			return nil, err
		}
		firstItem, ok := firstOpt.Get()
		if !ok {
			return nil, errors.New("backup destination has no log")
		}
		destID := backupfmt.DestinationIDOf(firstItem.Item.ItemID())
		known, err := lastItemFrom(ctx, store, firstItem)
		if err != nil {
			return nil, err
		}
		idx, it := known.Index, known.Item
		hist := it.ItemCurrent()
		first := firstOpen(it, hist.Index)
		end, err := lastOf(ctx, store, uint64(first-1), func(n uint64) (backupfmt.ObjectKey, error) {
			return backupfmt.CommitKey(destID, hist, backupfmt.CommitSeq(n))
		})
		if err != nil {
			return nil, err
		}
		h := &History{
			store:       store,
			Destination: destID,
			Index:       idx,
			Item:        it,
			Segments:    []Segment{{History: hist, First: first, End: backupfmt.CommitSeq(end)}},
		}
		moved, err := h.Moved(ctx)
		if err != nil {
			return nil, err
		}
		if !moved {
			return h, nil
		}
	}
}

// Moved reports whether an item exists after h.Index.
func (h *History) Moved(ctx context.Context) (bool, error) {
	next, err := ReadItem(ctx, h.store, h.Destination, h.Index+1)
	return next.IsSome(), err
}

func (h *History) older(ctx context.Context) (bool, error) {
	if h.whole {
		return false, nil
	}
	s := h.Segments[len(h.Segments)-1]
	fl, hasFloor := h.Item.ItemFloor().Get()
	if hasFloor && s.History.Index <= fl.Closed.History {
		h.whole = true
		return false, nil
	}
	startOpt, err := ReadItem(ctx, h.store, h.Destination, s.History.Index)
	if err != nil {
		return false, err
	}
	startItem, ok := startOpt.Get()
	if !ok {
		return false, fmt.Errorf("log item %d: %w", s.History.Index, objstore.ErrNotFound)
	}
	st, ok := startItem.Item.(backupfmt.StartItem)
	if !ok {
		return false, fmt.Errorf("log item %d is not a start item", s.History.Index)
	}
	cut, hasCut := st.Cut.Get()
	if !hasCut || (hasFloor && cut.History.Index < fl.Closed.History) {
		h.whole = true
		return false, nil
	}
	h.Segments = append(h.Segments, Segment{
		History: cut.History,
		First:   firstOpen(h.Item, cut.History.Index),
		End:     cut.Seq,
		ToTime:  opt.Some(cut.ToTime),
	})
	return true, nil
}

// LoadAll loads every unclosed parent segment of h.
func (h *History) LoadAll(ctx context.Context) error {
	for {
		ok, err := h.older(ctx)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
	}
}

func (h *History) read(ctx context.Context, s Segment, seq backupfmt.CommitSeq) (Commit, error) {
	cOpt, dbID, err := readCommit(ctx, h.store, h.Destination, s.History, seq)
	if err != nil {
		return Commit{}, err
	}
	c, ok := cOpt.Get()
	if !ok {
		return Commit{}, missingCommit(h.Destination, s.History, seq)
	}
	if h.Item != nil {
		if wantDB := h.Item.ItemIdentity().DatabaseID(); dbID != wantDB {
			k, kerr := backupfmt.CommitKey(h.Destination, s.History, seq)
			err := fmt.Errorf("commit %s database ID %s does not match archive database ID %s", commitKeyName(h.Destination, s.History, seq), dbID, wantDB)
			if kerr == nil {
				return Commit{}, formatErr(k, opt.Some(int64(12)), err)
			}
			return Commit{}, err
		}
	}
	return c, nil
}

// Head returns the last commit in the newest segment.
func (h *History) Head(ctx context.Context) (At, error) {
	s := h.Segments[0]
	if s.End < s.First {
		return At{}, errors.New("backup destination has no commit yet")
	}
	c, err := h.read(ctx, s, s.End)
	return At{Commit: c, Time: c.Commit.CutTime}, err
}

// Next returns the commit after at, or false at the head.
func (h *History) Next(ctx context.Context, at At) (At, bool, error) {
	s, seq := at.Segment, at.Commit.Commit.Place.Seq+1
	for seq > h.Segments[s].End {
		if s == 0 {
			return At{}, false, nil
		}
		s--
		seq = h.Segments[s].First
	}
	c, err := h.read(ctx, h.Segments[s], seq)
	if err != nil {
		return At{}, false, err
	}
	return At{Segment: s, Commit: c, Time: c.Commit.CutTime}, true, nil
}

// Find returns the commit at place.
func (h *History) Find(ctx context.Context, place backupfmt.Place) (At, error) {
	for i := 0; ; i++ {
		if i == len(h.Segments) {
			ok, err := h.older(ctx)
			if err != nil {
				return At{}, err
			}
			if !ok {
				return At{}, fmt.Errorf("history has no column %d: %w", place.History, objstore.ErrNotFound)
			}
		}
		if s := h.Segments[i]; s.History.Index == place.History {
			if place.Seq < s.First || place.Seq > s.End {
				return At{}, fmt.Errorf("commit %s is outside open range %d..%d: %w", commitKeyName(h.Destination, s.History, place.Seq), s.First, s.End, objstore.ErrNotFound)
			}
			c, err := h.read(ctx, s, place.Seq)
			if err != nil {
				return At{}, err
			}
			return At{Segment: i, Commit: c, Time: c.Commit.CutTime}, nil
		}
	}
}

// Search returns the first commit with a cut time at or after t, or false when
// t is after the last cut. When t precedes a history's first commit, Search
// walks to the parent segment and clamps t to that segment's cut time. For the
// first commit without an open parent, Search returns that same commit for
// every earlier time, so a caller must compare t with Floor.OldestTime and not
// only the commit place.
func (h *History) Search(ctx context.Context, t backupfmt.UnixNanos) (At, bool, error) {
	for i := 0; ; i++ {
		s := h.Segments[i]
		if to, ok := s.ToTime.Get(); ok {
			t = min(t, to)
		}
		if s.End < s.First {
			if i+1 == len(h.Segments) {
				ok, err := h.older(ctx)
				if err != nil {
					return At{}, false, err
				}
				if !ok {
					return At{}, false, nil
				}
			}
			continue
		}
		best, err := h.read(ctx, s, s.First)
		if err != nil {
			return At{}, false, err
		}
		if best.Commit.CutTime > t {
			if i+1 == len(h.Segments) {
				ok, err := h.older(ctx)
				if err != nil {
					return At{}, false, err
				}
				if !ok {
					return At{Segment: i, Commit: best, Time: t}, true, nil
				}
			}
			continue
		}
		if best.Commit.CutTime < t {
			lo, hi := s.First, s.End+1
			for lo+1 < hi {
				mid := lo + (hi-lo)/2
				c, err := h.read(ctx, s, mid)
				if err != nil {
					return At{}, false, err
				}
				if c.Commit.CutTime < t {
					lo = mid
				} else {
					hi, best = mid, c
				}
			}
			if hi > s.End {
				return At{}, false, nil
			}
		}
		return At{Segment: i, Commit: best, Time: t}, true, nil
	}
}

// DateMatch is the sealed result of History.SearchDate.
//
//sumtype:decl
type DateMatch interface {
	isDateMatch()
}

// DateBeforeOldest reports that no commit with its own cut date at or before
// target was found and target precedes the oldest stamp of the log.
type DateBeforeOldest struct{}

// DateGap reports that the last commit read for target is not restorable.
type DateGap struct {
	At At
}

// DateFound reports the resolved commit, the ending stamp CutTime, and whether
// the backward walk found a commit with its own cut date at or before target.
type DateFound struct {
	At            At
	CutTime       backupfmt.UnixNanos
	ClockWentBack bool
}

func (DateBeforeOldest) isDateMatch() {}
func (DateGap) isDateMatch()          {}
func (DateFound) isDateMatch()        {}

func (h *History) cutLimit(at At) backupfmt.UnixNanos {
	limit := at.Commit.Commit.CutTime
	s := h.Segments[at.Segment]
	if to, ok := s.ToTime.Get(); ok && at.Commit.Commit.Place.Seq == s.End && to < limit {
		limit = to
	}
	return limit
}

// SearchDate maps wall-clock date target to the last moment (an entry or a
// commit cut, in stamp order) whose date is not after target. It first locates
// the search commit via Search, then walks backward from head along LastDated
// to the last commit whose own CutDate is at or before target, stopping if the
// walk would pass before the search commit or oldestPlace (both inclusive).
// If the next commit after that dated commit is not restorable, SearchDate
// still returns the dated commit when it is restorable and its CutDate equals
// target; otherwise it returns DateGap. scan inspects one commit's WAL entries
// with stamp <= maxStamp and returns the largest stamp whose entry date is
// <= maxDate.
func (h *History) SearchDate(
	ctx context.Context,
	head At,
	oldestPlace opt.Val[backupfmt.Place],
	oldestTime backupfmt.UnixNanos,
	target backupfmt.UnixNanos,
	scan func(at At, maxStamp, maxDate backupfmt.UnixNanos) (opt.Val[backupfmt.UnixNanos], error),
) (DateMatch, error) {
	searchAt, ok, err := h.Search(ctx, target)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("backup has no commit at or after %d", target)
	}
	dated, foundDated, err := h.findDated(ctx, head, searchAt.Commit.Commit.Place, oldestPlace, target)
	if err != nil {
		return nil, err
	}
	if foundDated {
		s := h.Segments[dated.Segment]
		if dated.Commit.Commit.Place.Seq < s.End {
			nextCommit, err := h.read(ctx, s, dated.Commit.Commit.Place.Seq+1)
			if err != nil {
				return nil, err
			}
			nextAt := At{Segment: dated.Segment, Commit: nextCommit, Time: nextCommit.Commit.CutTime}
			if !nextCommit.Commit.Restorable {
				if dated.Commit.Commit.Restorable && dated.Commit.Commit.Date() == target {
					return DateFound{At: dated, CutTime: h.cutLimit(dated), ClockWentBack: true}, nil
				}
				return DateGap{At: nextAt}, nil
			}
			matched, err := scan(nextAt, h.cutLimit(nextAt), target)
			if err != nil {
				return nil, err
			}
			if stamp, has := matched.Get(); has {
				return DateFound{At: nextAt, CutTime: stamp, ClockWentBack: true}, nil
			}
		}
		if !dated.Commit.Commit.Restorable {
			return DateGap{At: dated}, nil
		}
		return DateFound{At: dated, CutTime: h.cutLimit(dated), ClockWentBack: true}, nil
	}
	if target < oldestTime {
		return DateBeforeOldest{}, nil
	}
	if !searchAt.Commit.Commit.Restorable {
		return DateGap{At: searchAt}, nil
	}
	matched, err := scan(searchAt, h.cutLimit(searchAt), target)
	if err != nil {
		return nil, err
	}
	if stamp, has := matched.Get(); has {
		return DateFound{At: searchAt, CutTime: stamp, ClockWentBack: false}, nil
	}
	cutTime, err := h.OldestTime(ctx, opt.None[backupfmt.Place](), searchAt)
	if err != nil {
		return nil, err
	}
	return DateFound{At: searchAt, CutTime: cutTime, ClockWentBack: false}, nil
}

func (h *History) findDated(
	ctx context.Context,
	head At,
	searchPlace backupfmt.Place,
	oldestPlace opt.Val[backupfmt.Place],
	target backupfmt.UnixNanos,
) (At, bool, error) {
	oldest, hasOldest := oldestPlace.Get()
	cur := head
	for {
		place := cur.Commit.Commit.Place
		if place.Before(searchPlace) || (hasOldest && place.Before(oldest)) {
			return At{}, false, nil
		}
		if d, hasDate := cur.Commit.Commit.CutDate.Get(); hasDate && d <= target {
			return cur, true, nil
		}
		prev, hasPrev := cur.Commit.Commit.LastDated.Get()
		if !hasPrev || prev.Before(searchPlace) || (hasOldest && prev.Before(oldest)) {
			return At{}, false, nil
		}
		var err error
		cur, err = h.Find(ctx, prev)
		if err != nil {
			return At{}, false, err
		}
	}
}

// Restorable returns at, or the first restorable commit after it.
func (h *History) Restorable(ctx context.Context, at At) (At, bool, error) {
	for !at.Commit.Commit.Restorable {
		var ok bool
		var err error
		if at, ok, err = h.Next(ctx, at); !ok || err != nil {
			return At{}, false, err
		}
	}
	return at, true, nil
}

// Oldest returns the first commit that a restore can choose.
func (h *History) Oldest(ctx context.Context) (At, bool, error) {
	if fl, ok := h.Item.ItemFloor().Get(); ok {
		at, err := h.Find(ctx, fl.Oldest)
		return at, err == nil, err
	}
	if err := h.LoadAll(ctx); err != nil {
		return At{}, false, err
	}
	i := len(h.Segments) - 1
	s := h.Segments[i]
	if s.End < s.First {
		return At{}, false, nil
	}
	c, err := h.read(ctx, s, s.First)
	if err != nil {
		return At{}, false, err
	}
	return h.Restorable(ctx, At{Segment: i, Commit: c, Time: c.Commit.CutTime})
}

// FirstCommitTime returns the oldest timestamp mapped to a newly committed
// first restorable commit of a root history with no floor and no open parent,
// given its optional predecessor commit and its base state.
func FirstCommitTime(prev opt.Val[Commit], state backupfmt.BaseState) (backupfmt.UnixNanos, bool) {
	if p, ok := prev.Get(); ok {
		return p.Commit.CutTime + 1, true
	}
	return latestBaseCutTime(state)
}

func latestBaseCutTime(state backupfmt.BaseState) (backupfmt.UnixNanos, bool) {
	if len(state.Bases) == 0 {
		return 0, false
	}
	latest := state.Bases[0].CutTime
	for _, b := range state.Bases[1:] {
		latest = max(latest, b.CutTime)
	}
	return latest, true
}

// OldestTime returns the first time that Search maps to oldest once the log
// closes what is before closed and what its floor already closes. So the answer
// is the same before and after the log records closed. The
// answer is one nanosecond after the cut of the commit before oldest. When
// oldest is the first commit of a history and a parent history keeps an open
// commit, it is the cut time of oldest. When no parent history does, it is the
// latest cut time of the bases of oldest. It returns an error when an open
// predecessor does not have an earlier cut time than oldest, when a
// same-segment predecessor is already closed and the log floor does not match
// oldest, or when no parent is open and the base state is empty.
func (h *History) OldestTime(ctx context.Context, closed opt.Val[backupfmt.Place], oldest At) (backupfmt.UnixNanos, error) {
	if oldest.Segment < 0 || oldest.Segment >= len(h.Segments) {
		return 0, fmt.Errorf("oldest segment %d is out of range", oldest.Segment)
	}
	s := h.Segments[oldest.Segment]
	place := oldest.Commit.Commit.Place
	if place.History != s.History.Index || place.Seq < s.First || place.Seq > s.End {
		return 0, fmt.Errorf("oldest commit %s is outside open range %d..%d", commitKeyName(h.Destination, s.History, place.Seq), s.First, s.End)
	}
	if place.Seq > s.First {
		prev, err := h.read(ctx, s, place.Seq-1)
		if err != nil {
			return 0, err
		}
		if prev.Commit.CutTime >= oldest.Commit.Commit.CutTime {
			return 0, fmt.Errorf("oldest commit %s cut time %d does not exceed commit %d cut time %d", commitKeyName(h.Destination, s.History, place.Seq), oldest.Commit.Commit.CutTime, place.Seq-1, prev.Commit.CutTime)
		}
		return prev.Commit.CutTime + 1, nil
	}
	if place.Seq > 1 {
		if fl, ok := h.Item.ItemFloor().Get(); ok && fl.Oldest == place {
			return fl.OldestTime, nil
		}
		return 0, fmt.Errorf("oldest commit %s predecessor is closed and floor does not match", commitKeyName(h.Destination, s.History, place.Seq))
	}
	open, err := h.openParent(ctx, oldest.Segment, closed)
	if err != nil {
		return 0, err
	}
	if open {
		return oldest.Commit.Commit.CutTime, nil
	}
	st, err := h.State(ctx, oldest)
	if err != nil {
		return 0, err
	}
	latest, ok := latestBaseCutTime(st)
	if !ok {
		return 0, fmt.Errorf("oldest commit %s has no bases", commitKeyName(h.Destination, s.History, place.Seq))
	}
	return latest, nil
}

// openParent reports whether a history before segment i keeps an open commit
// when the log closes what is before closed. The segments of h already leave
// out what its own floor closes, so a closed older than the floor changes
// nothing.
func (h *History) openParent(ctx context.Context, i int, closed opt.Val[backupfmt.Place]) (bool, error) {
	limit, limited := closed.Get()
	for j := i + 1; ; j++ {
		if j == len(h.Segments) {
			ok, err := h.older(ctx)
			if err != nil || !ok {
				return false, err
			}
		}
		s := h.Segments[j]
		first := s.First
		if limited {
			if s.History.Index < limit.History {
				return false, nil
			}
			if s.History.Index == limit.History {
				first = max(first, limit.Seq)
			}
		}
		if s.End >= first {
			return true, nil
		}
	}
}

// State returns the newest base state after at.
func (h *History) State(ctx context.Context, at At) (backupfmt.BaseState, error) {
	var wantDB opt.Val[ids.DatabaseID]
	if h.Item != nil {
		wantDB = opt.Some(h.Item.ItemIdentity().DatabaseID())
	}
	return stateOf(ctx, h.store, h.Destination, h.Segments[at.Segment].History, at.Commit, wantDB)
}

// EndState returns the newest base state at the end of segment i.
func (h *History) EndState(ctx context.Context, i int) (backupfmt.BaseState, error) {
	s := h.Segments[i]
	c, err := h.read(ctx, s, s.End)
	if err != nil {
		return backupfmt.BaseState{}, err
	}
	return h.State(ctx, At{Segment: i, Commit: c})
}

// Range calls fn with each commit from from up to to.Commit.Commit.Place.Seq,
// oldest first, and verifies the PreviousCommitID chain and final commit ID.
func (h *History) Range(ctx context.Context, from backupfmt.CommitSeq, to At, fn func(backupfmt.HistoryRef, Commit) error) error {
	s := h.Segments[to.Segment]
	var before opt.Val[Commit]
	for seq := from; seq <= to.Commit.Commit.Place.Seq; seq++ {
		c, err := h.read(ctx, s, seq)
		if err != nil {
			return err
		}
		if prev, hasPrev := before.Get(); hasPrev {
			prevID, ok := c.Commit.PreviousCommitID.Get()
			if !ok || prevID != prev.ID {
				return fmt.Errorf("commit %s does not follow the commit before it", commitKeyName(h.Destination, s.History, seq))
			}
		}
		before = opt.Some(c)
		if err := fn(s.History, c); err != nil {
			return err
		}
	}
	if last, hasLast := before.Get(); hasLast && last.ID != to.Commit.ID {
		return fmt.Errorf("commit %s changed", commitKeyName(h.Destination, s.History, to.Commit.Commit.Place.Seq))
	}
	return nil
}
