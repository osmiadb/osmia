package backup

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/backup/internal/ledger"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

// gcPass is one run of retention. It checks the log at round start, deletes
// what the log put out of use more than gcGrace ago (plus unfinished uploads
// from earlier processes, abandoned attempts, and superseded histories or
// losing drafts), and then writes the next Close.
type gcPass struct {
	checked bool
	uploads bool
	planned bool
	dest    backupfmt.DestinationID
	targets []gcTarget
	cursor  opt.Val[objstore.PageCursor]
	objects []backupfmt.ObjectKey
	aborts  []objstore.IncompleteUpload
	// need is the commit whose proof lets deletes begin, or None while listing.
	need   opt.Val[backupfmt.CommitSeq]
	oldest map[ids.ShardID]baseFiles
}

// sweepBatch bounds the object and upload names queued for one proof commit.
const sweepBatch = 10_000

// waitsForCommit reports whether the pass needs a commit after its listing.
func (g *gcPass) waitsForCommit(made backupfmt.CommitSeq) bool {
	if g == nil {
		return false
	}
	need, ok := g.need.Get()
	return ok && need > made
}

// waitsForProof reports whether the commit that the pass needs is made and not
// yet proved.
func (g *gcPass) waitsForProof(made, proved backupfmt.CommitSeq) bool {
	if g == nil {
		return false
	}
	need, ok := g.need.Get()
	return ok && need <= made && proved < need
}

func (s *Shipper) gcReady() bool {
	need, ok := s.gc.need.Get()
	if !ok {
		return true
	}
	proved, _ := s.led.Proved()
	return proved >= need
}

// gcTarget is one prefix to list under the followed destination log.
type gcTarget struct {
	prefix string
	gone   func(o backupfmt.HistoryObject, key backupfmt.ObjectKey) (gone, done bool)
}

// baseFiles holds the manifest and file object keys referenced by one base.
type baseFiles struct {
	manifest backupfmt.FileObject
	keys     map[string]bool
}

func (s *Shipper) stepGC(ctx context.Context, now instant) error {
	if s.gc == nil {
		s.gc = &gcPass{}
	}
	g := s.gc
	if !g.checked {
		if err := s.led.Check(ctx); err != nil {
			return err
		}
		g.checked = true
	}
	known, ok := s.led.Item()
	if !ok {
		return errors.New("run backup retention: ledger has no known log item")
	}
	_, isStart := known.Item.(backupfmt.StartItem)
	afterTakeover := isStart && known.Index > 1
	hasFloor := known.Item.ItemFloor().IsSome()
	var aged bool
	if afterTakeover {
		aged = now.mono.Sub(s.startedMono) >= s.gcGrace
	} else {
		aged = hasFloor && now.wall.Sub(time.Unix(0, int64(known.Item.ItemWrittenAt())).UTC()) >= s.gcGrace
	}
	if afterTakeover && !aged {
		s.gc = nil
		return nil
	}
	waiting := len(g.aborts) + len(g.objects)
	_, hasNeed := g.need.Get()
	switch {
	case hasNeed && len(g.aborts) > 0:
		if err := s.store.AbortIncomplete(ctx, g.aborts[0]); err != nil && !errors.Is(err, objstore.ErrNotFound) {
			return err
		}
		g.aborts = g.aborts[1:]
	case hasNeed && len(g.objects) > 0:
		s.fireHook(hookBeforeGCDelete, "", g.objects[0])
		if err := s.store.Delete(ctx, g.objects[0]); err != nil && !errors.Is(err, objstore.ErrNotFound) {
			return err
		}
		g.objects = g.objects[1:]
	case hasNeed:
		g.need = opt.None[backupfmt.CommitSeq]()
	case waiting >= sweepBatch:
		made, _ := s.led.Made()
		g.need = opt.Some(made + 1)
		s.nextWAL = now
	case !g.uploads:
		return s.listUploads(ctx, g, sweepBatch-waiting)
	case !g.planned && aged:
		g.planned = true
		return s.planSweep(ctx, g)
	case len(g.targets) > 0:
		return s.listTarget(ctx, g, sweepBatch-waiting)
	case waiting > 0:
		made, _ := s.led.Made()
		g.need = opt.Some(made + 1)
		s.nextWAL = now
	default:
		s.gc = nil
		if !hasFloor || aged {
			return s.closeOld(ctx, now.wall)
		}
	}
	return nil
}

// listUploads finds unfinished uploads under this destination log that belong
// to an earlier process or abandoned attempt in the current history, or to any
// other history whose log index is already in the log (including losing drafts
// at the same index as the winner). Uploads under a number not yet in the log
// are left alone.
func (s *Shipper) listUploads(ctx context.Context, g *gcPass, maxKeys int) error {
	h, err := s.led.History()
	if err != nil {
		return err
	}
	bootSeq, ok := s.led.BootSeq()
	if !ok {
		return errors.New("list incomplete backup uploads: ledger has not booted")
	}
	curHist := h.Segments[0].History
	page, err := s.store.ListIncompletePage(ctx, backupfmt.DestinationPrefix(h.Destination), g.cursor, maxKeys)
	if err != nil {
		return err
	}
	activeKey, sending := s.base.sending()
	for _, u := range page.Uploads {
		parsed, ok := backupfmt.ParseHistoryObject(u.Key)
		if !ok {
			continue
		}
		var dest backupfmt.DestinationID
		var hist backupfmt.HistoryRef
		var boot backupfmt.CommitSeq
		switch o := parsed.(type) {
		case backupfmt.FileObject:
			dest, hist, boot = o.Destination, o.History, o.Boot
		case backupfmt.WALObject:
			dest, hist, boot = o.Destination, o.History, o.Boot
		default:
			continue
		}
		if dest != h.Destination || hist.Index > h.Index {
			continue
		}
		if hist == curHist && (boot > bootSeq || boot == bootSeq && sending && u.Key == activeKey) {
			continue
		}
		g.aborts = append(g.aborts, u)
	}
	g.cursor, g.uploads = page.NextCursor, !page.NextCursor.IsSome()
	return nil
}

func historyObjectMeta(parsed backupfmt.HistoryObject) (backupfmt.DestinationID, backupfmt.HistoryRef) {
	switch o := parsed.(type) {
	case backupfmt.CommitObject:
		return o.Destination, o.History
	case backupfmt.WALObject:
		return o.Destination, o.History
	case backupfmt.FileObject:
		return o.Destination, o.History
	default:
		panic(fmt.Sprintf("unexpected history object type %T", parsed))
	}
}

// listHistories discovers distinct histories with objects under dest whose log
// index does not exceed maxIndex, jumping past each history with SkipTo and
// AfterHistory so the number of list calls depends on the histories present
// rather than the length of the log.
func (s *Shipper) listHistories(ctx context.Context, dest backupfmt.DestinationID, maxIndex backupfmt.LogIndex) ([]backupfmt.HistoryRef, error) {
	prefix := backupfmt.DestinationPrefix(dest)
	var out []backupfmt.HistoryRef
	var cursor opt.Val[objstore.PageCursor]
	for {
		page, err := s.store.ListPage(ctx, prefix, cursor, 1)
		if err != nil {
			return nil, err
		}
		if len(page.Objects) == 0 {
			return out, nil
		}
		parsed, ok := backupfmt.ParseHistoryObject(page.Objects[0].Key)
		if !ok {
			if !page.NextCursor.IsSome() {
				return out, nil
			}
			cursor = page.NextCursor
			continue
		}
		objDest, hist := historyObjectMeta(parsed)
		if objDest != dest {
			if !page.NextCursor.IsSome() {
				return out, nil
			}
			cursor = page.NextCursor
			continue
		}
		if hist.Index > maxIndex {
			return out, nil
		}
		out = append(out, hist)
		cursor = opt.Some(objstore.SkipTo(backupfmt.AfterHistory(dest, hist)))
	}
}

// planSweep selects prefixes of every history present under the followed
// DestinationID up to the current log index according to the floor and lineage.
func (s *Shipper) planSweep(ctx context.Context, g *gcPass) error {
	h, err := s.led.History()
	if err != nil {
		return err
	}
	if err := h.LoadAll(ctx); err != nil {
		return err
	}
	g.dest = h.Destination
	floor, hasFloor := h.Item.ItemFloor().Get()
	if hasFloor {
		at, err := h.Find(ctx, floor.Oldest)
		if err != nil {
			return err
		}
		state, err := h.State(ctx, at)
		if err != nil {
			return err
		}
		oldest, err := s.filesOf(ctx, h.Destination, state)
		if err != nil {
			return err
		}
		g.oldest = oldest
	}
	histories, err := s.listHistories(ctx, h.Destination, h.Index)
	if err != nil {
		return err
	}
	for _, hist := range histories {
		i := slices.IndexFunc(h.Segments, func(seg ledger.Segment) bool { return seg.History == hist })
		switch {
		case i == 0:
			if hasFloor && floor.Closed.History == hist.Index {
				closedSeq := floor.Closed.Seq
				beforeCommit := func(parsed backupfmt.HistoryObject, _ backupfmt.ObjectKey) (bool, bool) {
					o, ok := parsed.(backupfmt.CommitObject)
					return ok && o.Seq < closedSeq, ok && o.Seq >= closedSeq
				}
				beforeWAL := func(parsed backupfmt.HistoryObject, _ backupfmt.ObjectKey) (bool, bool) {
					o, ok := parsed.(backupfmt.WALObject)
					return ok && o.Seq < closedSeq, ok && o.Seq >= closedSeq
				}
				g.targets = append(g.targets,
					gcTarget{prefix: backupfmt.CommitPrefix(h.Destination, hist), gone: beforeCommit},
					gcTarget{prefix: backupfmt.WALPrefix(h.Destination, hist), gone: beforeWAL},
				)
			}
			if hasFloor {
				g.targets = append(g.targets, gcTarget{
					prefix: backupfmt.FilePrefix(h.Destination, hist),
					gone: func(parsed backupfmt.HistoryObject, key backupfmt.ObjectKey) (bool, bool) {
						o, ok := parsed.(backupfmt.FileObject)
						return ok && g.unused(o, key), false
					},
				})
			}
		case i > 0:
			seg := h.Segments[i]
			end, err := h.EndState(ctx, i)
			if err != nil {
				return err
			}
			cutSeq := seg.End
			if hasFloor && floor.Closed.History == hist.Index {
				closedSeq := floor.Closed.Seq
				g.targets = append(g.targets,
					gcTarget{
						prefix: backupfmt.CommitPrefix(h.Destination, hist),
						gone: func(parsed backupfmt.HistoryObject, _ backupfmt.ObjectKey) (bool, bool) {
							o, ok := parsed.(backupfmt.CommitObject)
							return ok && (o.Seq < closedSeq || o.Seq > cutSeq), false
						},
					},
					gcTarget{
						prefix: backupfmt.WALPrefix(h.Destination, hist),
						gone: func(parsed backupfmt.HistoryObject, _ backupfmt.ObjectKey) (bool, bool) {
							o, ok := parsed.(backupfmt.WALObject)
							return ok && (o.Seq < closedSeq || o.Seq > cutSeq), false
						},
					},
				)
			} else {
				g.targets = append(g.targets,
					gcTarget{
						prefix: backupfmt.CommitPrefix(h.Destination, hist),
						gone: func(parsed backupfmt.HistoryObject, _ backupfmt.ObjectKey) (bool, bool) {
							o, ok := parsed.(backupfmt.CommitObject)
							return ok && o.Seq > cutSeq, false
						},
					},
					gcTarget{
						prefix: backupfmt.WALPrefix(h.Destination, hist),
						gone: func(parsed backupfmt.HistoryObject, _ backupfmt.ObjectKey) (bool, bool) {
							o, ok := parsed.(backupfmt.WALObject)
							return ok && o.Seq > cutSeq, false
						},
					},
				)
			}
			g.targets = append(g.targets, gcTarget{
				prefix: backupfmt.FilePrefix(h.Destination, hist),
				gone: func(parsed backupfmt.HistoryObject, key backupfmt.ObjectKey) (bool, bool) {
					o, ok := parsed.(backupfmt.FileObject)
					return ok && (hasFloor && g.unused(o, key) || sentAfter(o, end)), false
				},
			})
		case hasFloor && hist.Index < floor.Closed.History:
			g.targets = append(g.targets, gcTarget{
				prefix: backupfmt.HistoryPrefix(h.Destination, hist),
				gone: func(parsed backupfmt.HistoryObject, key backupfmt.ObjectKey) (bool, bool) {
					switch o := parsed.(type) {
					case backupfmt.CommitObject, backupfmt.WALObject:
						return true, false
					case backupfmt.FileObject:
						oldest, ok := g.oldest[o.Shard]
						return !ok || !oldest.keys[key.String()], false
					default:
						return false, false
					}
				},
			})
		default:
			g.targets = append(g.targets, gcTarget{
				prefix: backupfmt.HistoryPrefix(h.Destination, hist),
				gone: func(backupfmt.HistoryObject, backupfmt.ObjectKey) (bool, bool) {
					return true, false
				},
			})
		}
	}
	return nil
}

func (s *Shipper) filesOf(ctx context.Context, destID backupfmt.DestinationID, state backupfmt.BaseState) (map[ids.ShardID]baseFiles, error) {
	out := map[ids.ShardID]baseFiles{}
	for _, b := range state.Bases {
		mOpt, err := ledger.ReadBaseManifest(ctx, s.store, destID, b.Manifest)
		if err != nil {
			return nil, err
		}
		m, ok := mOpt.Get()
		if !ok {
			return nil, fmt.Errorf("read backup base manifest %s: %w", b.Manifest.IdentName(), objstore.ErrNotFound)
		}
		parsed, ok := backupfmt.ParseHistoryObject(b.Manifest)
		if !ok {
			return nil, fmt.Errorf("parse backup base manifest key %s", b.Manifest.IdentName())
		}
		manObj, ok := parsed.(backupfmt.FileObject)
		if !ok {
			return nil, fmt.Errorf("manifest key %s is not a base file object", b.Manifest.IdentName())
		}
		f := baseFiles{manifest: manObj, keys: map[string]bool{b.Manifest.String(): true}}
		for _, file := range m.Files {
			if obj, hasObj := file.Object.Get(); hasObj {
				f.keys[obj.String()] = true
			}
		}
		out[b.ShardID] = f
	}
	return out, nil
}

// sentBefore reports whether a was sent before b.
func sentBefore(a, b backupfmt.FileObject) bool {
	if a.History.Index != b.History.Index {
		return a.History.Index < b.History.Index
	}
	if a.Boot != b.Boot {
		return a.Boot < b.Boot
	}
	return a.N < b.N
}

// sentAfter reports whether file object o was sent after the last base
// manifest of its shard in state, so that no commit up to state names it.
func sentAfter(o backupfmt.FileObject, state backupfmt.BaseState) bool {
	b, ok := baseOf(state, o.Shard).Get()
	if !ok {
		return true
	}
	parsed, ok := backupfmt.ParseHistoryObject(b.Manifest)
	if !ok {
		return false
	}
	man, ok := parsed.(backupfmt.FileObject)
	if !ok {
		return false
	}
	return sentBefore(man, o)
}

// unused reports whether file object o was sent before the oldest retained
// base manifest of its shard and is not named by that manifest.
func (g *gcPass) unused(o backupfmt.FileObject, key backupfmt.ObjectKey) bool {
	oldest, ok := g.oldest[o.Shard]
	return ok && !oldest.keys[key.String()] && sentBefore(o, oldest.manifest)
}

func (s *Shipper) listTarget(ctx context.Context, g *gcPass, maxKeys int) error {
	t := g.targets[0]
	page, err := s.store.ListPage(ctx, t.prefix, g.cursor, maxKeys)
	if err != nil {
		return err
	}
	g.cursor = page.NextCursor
	end := !page.NextCursor.IsSome()
	for _, object := range page.Objects {
		parsed, ok := backupfmt.ParseHistoryObject(object.Key)
		if !ok {
			continue
		}
		objDest, _ := historyObjectMeta(parsed)
		if objDest != g.dest {
			continue
		}
		gone, done := t.gone(parsed, object.Key)
		if gone {
			g.objects = append(g.objects, object.Key)
		}
		if done {
			end = true
			break
		}
	}
	if end {
		g.targets, g.cursor = g.targets[1:], opt.None[objstore.PageCursor]()
	}
	return nil
}

// closeOld maps the retention edge with History.Search and writes a Close item
// advancing the destination log floor (or checking the log when no place
// moves).
func (s *Shipper) closeOld(ctx context.Context, now time.Time) error {
	h, err := s.led.History()
	if err != nil {
		return err
	}
	edge := backupfmt.UnixNanos(now.Add(-s.retention).UnixNano())
	at, ok, err := h.Search(ctx, edge)
	if err != nil {
		return err
	}
	if ok {
		if at, ok, err = h.Restorable(ctx, at); err != nil {
			return err
		}
	}
	if !ok {
		last, hasLast := s.led.Last().Get()
		if !hasLast {
			return s.led.Check(ctx)
		}
		place := last.Commit.LastRestorable
		if last.Commit.Restorable {
			place = opt.Some(last.Commit.Place)
		}
		targetPlace, hasPlace := place.Get()
		if !hasPlace {
			return s.led.Check(ctx)
		}
		if at, err = h.Find(ctx, targetPlace); err != nil {
			return err
		}
		// Re-map the cut time through Search so equal-cut commits choose the
		// earliest one as oldest.
		mapped, found, err := h.Search(ctx, at.Commit.Commit.CutTime)
		if err != nil {
			return err
		}
		if found {
			if rest, hasRest, err := h.Restorable(ctx, mapped); err != nil {
				return err
			} else if hasRest {
				at = rest
			}
		}
	}
	if prevFloor, hasPrev := h.Item.ItemFloor().Get(); hasPrev && at.Commit.Commit.Place.Before(prevFloor.Oldest) {
		return s.led.Check(ctx)
	}
	state, err := h.State(ctx, at)
	if err != nil {
		return err
	}
	stateSeq := at.Commit.Commit.Place.Seq
	if ba, isAt := at.Commit.Commit.Bases.(backupfmt.BasesAt); isAt {
		stateSeq = ba.Seq
	}
	closed := backupfmt.Place{History: at.Commit.Commit.Place.History, Seq: stateSeq}
	for _, b := range state.Bases {
		if b.WalFrom.Before(closed) {
			closed = b.WalFrom
		}
	}
	oldestTime, err := h.OldestTime(ctx, opt.Some(closed), at)
	if err != nil {
		return err
	}
	floor := backupfmt.Floor{
		Closed:     closed,
		Oldest:     at.Commit.Commit.Place,
		OldestTime: oldestTime,
	}
	if err := s.led.Close(ctx, now, floor, backupfmt.DurationNanos(s.retention)); err != nil {
		return err
	}
	s.flushLedgerEvents(ctx)
	return nil
}
