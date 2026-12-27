// Package ledger decides what a backup destination holds. It owns the log of
// the destination, the commits, and the durable record of them in the data
// directory. Nothing else writes them.
//
// # Invariants
//
//   - An item of the log and a commit are only ever created under a free name
//     with PutExclusive. Only the writer that gets the next number goes on.
//   - No item of the log is deleted or changed. A missing or changed item means
//     that the destination is not the one this data directory wrote to.
//   - A made commit gets at most one successor.
//   - The cut time never goes back. A commit that becomes restorable again has
//     a strictly later cut time than the commit before it.
//   - Close moves both floor places forward (without moving either place or
//     oldest time back) or writes nothing. ledger checks this itself, also
//     when another writer closes concurrently.
//   - The ID of a commit is durable in the data directory before the commit is
//     sent, and stays until the number has a commit. So a data directory knows
//     each commit that it made, also when it arrives late.
//   - A process sends no other object before its first commit, the boot commit
//     (which carries no new files), is made and proved. The names of uploaded
//     files and WAL objects carry the boot commit number and an incrementing
//     object counter, so repeated content gets a new name and names order sends.
//   - A commit is proved when a Look begun after it was made finds the last
//     known item unchanged, follows any later items, and finds that the commit
//     is not closed. A deleted number can be created again, and only Look tells
//     that it was closed. Nothing is released or deleted for an unproved commit.
//   - History.Search is the only mapping from a time to a commit, used by both
//     restore and retention.
//   - What a process holds about a destination (the last commit and its bases,
//     the commit without an answer, the proof, the probe, and the boot commit)
//     belongs to the active entry of the record. It is dropped when another
//     entry becomes active.
//   - The record holds at most 8 destinations and records only what the data
//     directory saw at each destination. The caller supplies the own
//     ids.DatabaseHistory.
//   - Every name except log/1 carries the ID of log item 1, the DestinationID.
//     A reader ignores names with another ID, and refuses an object that names
//     one. The record keeps the DestinationID, and Boot, Close, and Check
//     compare it with log/1. Nothing under another DestinationID is touched.
//
// # Limits
//
//   - The record on the disk holds the newest commit only as a sent ID. When
//     the destination loses that exact commit, a start cannot tell it from one
//     that never arrived, and uses the number again. WAL that is gone by then
//     shows as a gap.
//   - An entry of the record follows the content. When the last known item is
//     found under another URL, the entry gets that URL. After a server uses a
//     copy of a destination, it does not go back to the first one; it refuses
//     that one as lost.
package ledger

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

// OldFormatError reports that the destination holds the old backup marker
// format rather than a log.
type OldFormatError struct{ Owner ids.DatabaseID }

func (e *OldFormatError) Error() string {
	return dberr.Sprintf("backup destination uses old format for database %s", dberr.IdentOf(e.Owner)).String()
}

// ForeignDatabaseError reports that the destination belongs to another
// database.
type ForeignDatabaseError struct{ Owner ids.DatabaseID }

func (e *ForeignDatabaseError) Error() string {
	return dberr.Sprintf("backup destination belongs to database %s", dberr.IdentOf(e.Owner)).String()
}

// SupersededError reports that another data directory took over the database
// with a start item after the last known item or a larger history number.
type SupersededError struct {
	Found ids.DatabaseHistory
	Own   ids.DatabaseHistory
}

func (e *SupersededError) Error() string {
	return dberr.Sprintf(
		"backup destination was taken over by history %s#%d-%s (own history %s#%d-%s)",
		dberr.IdentOf(e.Found.DatabaseID()), e.Found.Number(), dberr.IdentOf(e.Found.HistoryID()),
		dberr.IdentOf(e.Own.DatabaseID()), e.Own.Number(), dberr.IdentOf(e.Own.HistoryID()),
	).String()
}

// OtherBranchError reports that the destination belongs to the same database
// with another history ID at the same or smaller history number.
type OtherBranchError struct {
	Found ids.DatabaseHistory
	Own   ids.DatabaseHistory
}

func (e *OtherBranchError) Error() string {
	return dberr.Sprintf(
		"backup destination holds another branch or older history %s#%d-%s (own history %s#%d-%s)",
		dberr.IdentOf(e.Found.DatabaseID()), e.Found.Number(), dberr.IdentOf(e.Found.HistoryID()),
		dberr.IdentOf(e.Own.DatabaseID()), e.Own.Number(), dberr.IdentOf(e.Own.HistoryID()),
	).String()
}

// OtherWriterError reports that another writer left an unexpected commit or log
// item for this history, or closed a commit made by this process.
type OtherWriterError struct{ msg string }

func (e *OtherWriterError) Error() string { return e.msg }

// LostError reports a destination that no longer holds the log or commits that
// this data directory wrote.
type LostError struct{ msg string }

func (e *LostError) Error() string { return e.msg }

// Commit is a decoded commit at the destination together with its SHA-256 ID.
type Commit struct {
	Commit backupfmt.Commit
	ID     backupfmt.CommitID
}

// CommitInput carries the caller-supplied fields of a new commit. Ledger assigns
// Place, PreviousCommitID, BootSeq, BootID, LastRestorable, Bases, and Nonce.
type CommitInput struct {
	CutTime    backupfmt.UnixNanos
	Restorable bool
	Ends       []backupfmt.ShardEnd
	WAL        []backupfmt.CommitWAL
	NewState   opt.Val[backupfmt.BaseState]
}

// Ledger is not safe for concurrent use.
type Ledger struct {
	store   objstore.Store
	local   Local
	url     string
	rec     opt.Val[backupfmt.BackupRecord]
	own     opt.Val[ids.DatabaseHistory]
	boot    opt.Val[backupfmt.ProcessID]
	bootSeq opt.Val[backupfmt.CommitSeq]
	last    opt.Val[Commit]
	state   backupfmt.BaseState
	// sending holds the encoded payload of the commit without an answer yet.
	sending opt.Val[[]byte]
	proved  opt.Val[backupfmt.CommitSeq]
	probed  bool
	objects backupfmt.ObjectSeq
}

// New returns a Ledger for the destination identified by canonical url.
func New(store objstore.Store, local Local, url string) *Ledger {
	return &Ledger{store: store, local: local, url: url}
}

// Load reads the record of the data directory and reports whether it contains
// at least one destination history.
func (l *Ledger) Load() (bool, error) {
	if !l.rec.IsSome() {
		rec, err := LoadRecord(l.local)
		if err != nil {
			return false, err
		}
		l.rec = opt.Some(rec)
	}
	rec, _ := l.rec.Get()
	return len(rec.Histories) > 0, nil
}

func (l *Ledger) save(rec backupfmt.BackupRecord) error {
	data, err := EncodeRecord(rec)
	if err != nil {
		return err
	}
	if err := l.local.Save(data); err != nil {
		return err
	}
	l.rec = opt.Some(rec)
	return nil
}

func (l *Ledger) cur() (backupfmt.LocalHistory, bool) {
	rec, ok := l.rec.Get()
	if !ok || len(rec.Histories) == 0 {
		return backupfmt.LocalHistory{}, false
	}
	return rec.Histories[0], true
}

func (l *Ledger) saveCur(cur backupfmt.LocalHistory) error {
	rec, _ := l.rec.Get()
	rec.Histories = slices.Clone(rec.Histories)
	rec.Histories[0] = cur
	return l.save(rec)
}

func (l *Ledger) setCur(h backupfmt.LocalHistory) {
	rec, _ := l.rec.Get()
	rec.Histories = slices.Clone(rec.Histories)
	rec.Histories[0] = h
	l.rec = opt.Some(rec)
}

// Item returns the last item of the log that this data directory knows, and its
// index.
func (l *Ledger) Item() (backupfmt.KnownItem, bool) {
	h, ok := l.cur()
	if !ok {
		return backupfmt.KnownItem{}, false
	}
	return h.LastItem.Get()
}

// currentHistory returns the HistoryRef of the active destination entry.
func (l *Ledger) currentHistory() (backupfmt.HistoryRef, error) {
	h, ok := l.cur()
	if !ok {
		return backupfmt.HistoryRef{}, errors.New("backup ledger has no active destination")
	}
	if pend, ok := h.PendingItem.Get(); ok {
		return pend.Current, nil
	}
	if last, ok := h.LastItem.Get(); ok {
		return last.Item.ItemCurrent(), nil
	}
	return backupfmt.HistoryRef{}, errors.New("backup ledger active destination has no log item")
}

// Begin records a pending StartItem for own at this ledger's URL so the next
// Boot claims an empty destination with own.
func (l *Ledger) Begin(own ids.DatabaseHistory, now time.Time) error {
	if err := own.Validate(); err != nil {
		return err
	}
	// Saving without the stored record would drop its destinations and sent IDs.
	if _, err := l.Load(); err != nil {
		return err
	}
	itemID, err := backupfmt.NewItemID(rand.Reader)
	if err != nil {
		return err
	}
	rec, _ := l.rec.Get()
	writtenAt := backupfmt.UnixNanos(now.UnixNano())
	start := backupfmt.StartItem{
		Version:   backupfmt.LogItemVersion,
		ID:        itemID,
		WrittenAt: writtenAt,
		Identity:  own,
		Current:   backupfmt.HistoryRef{Index: 1, ID: own.HistoryID()},
	}
	next := backupfmt.LocalHistory{
		URL:           l.url,
		DestinationID: opt.Some(backupfmt.DestinationIDOf(itemID)),
		PendingItem:   opt.Some(start),
	}
	rec.Histories = pushHistory(rec.Histories, next)
	if err := l.save(rec); err != nil {
		return err
	}
	l.dropDestinationState()
	l.own = opt.Some(own)
	return nil
}

// Booted reports whether this process has made and proved its boot commit.
func (l *Ledger) Booted() bool { return l.bootSeq.IsSome() }

// Ready reports whether Commit may run. A commit error clears readiness until
// Settle succeeds.
func (l *Ledger) Ready() bool { return l.Booted() && !l.sending.IsSome() }

// Boot makes and proves the first commit of this process for own. It writes
// nothing before it knows that the destination is empty or matches own and this
// data directory's record. After an error, the caller runs Boot again.
func (l *Ledger) Boot(ctx context.Context, own ids.DatabaseHistory, now time.Time) error {
	l.bootSeq = opt.None[backupfmt.CommitSeq]()
	if err := own.Validate(); err != nil {
		return err
	}
	if _, err := l.Load(); err != nil {
		return err
	}
	if !l.boot.IsSome() {
		pid, err := backupfmt.NewProcessID(rand.Reader)
		if err != nil {
			return err
		}
		l.boot = opt.Some(pid)
	}
	bootID, _ := l.boot.Get()
	l.own = opt.Some(own)
	if err := l.choose(ctx, own, now); err != nil {
		return err
	}
	if err := l.follow(ctx, own); err != nil {
		return err
	}
	if err := l.probe(ctx); err != nil {
		return err
	}
	if err := l.findLast(ctx); err != nil {
		return err
	}
	if l.sending.IsSome() {
		if err := l.Settle(ctx); err != nil {
			return err
		}
	}
	if last, ok := l.last.Get(); ok && last.Commit.BootID == bootID {
		if err := l.Look(ctx); err != nil {
			return err
		}
		l.bootSeq = opt.Some(last.Commit.BootSeq)
		return nil
	}
	for {
		in := l.bootCommitInput()
		seq, err := l.commit(ctx, in)
		if err != nil {
			return err
		}
		last, _ := l.last.Get()
		if seq == last.Commit.Place.Seq && last.Commit.BootID == bootID {
			if err := l.Look(ctx); err != nil {
				return err
			}
			l.bootSeq = opt.Some(last.Commit.BootSeq)
			return nil
		}
		// A late commit from an earlier process arrived first and now counts.
	}
}

func (l *Ledger) bootCommitInput() CommitInput {
	last, ok := l.last.Get()
	if !ok {
		return CommitInput{}
	}
	return CommitInput{
		CutTime:    last.Commit.CutTime,
		Restorable: last.Commit.Restorable,
		Ends:       slices.Clone(last.Commit.Ends),
	}
}

func classifyIdentityError(found, own ids.DatabaseHistory) error {
	if found.DatabaseID() != own.DatabaseID() {
		return &ForeignDatabaseError{Owner: found.DatabaseID()}
	}
	if found.Number() > own.Number() {
		return &SupersededError{Found: found, Own: own}
	}
	if found.HistoryID() != own.HistoryID() {
		return &OtherBranchError{Found: found, Own: own}
	}
	return &OtherWriterError{msg: "backup destination has an unexpected log item for this history"}
}

// choose matches the destination against this directory's record, refuses
// mismatched or lost destinations without writing, or starts a new destination.
func (l *Ledger) choose(ctx context.Context, own ids.DatabaseHistory, now time.Time) error {
	rec, _ := l.rec.Get()
	missingKnown := false
	for i, h := range rec.Histories {
		known, ok := h.LastItem.Get()
		if !ok {
			continue
		}
		destID, hasDest := h.DestinationID.Get()
		if !hasDest {
			return errors.New("backup ledger record entry has last item without destination ID")
		}
		there, err := ReadItem(ctx, l.store, destID, known.Index)
		if err != nil {
			return err
		}
		thereItem, exists := there.Get()
		if !exists {
			if h.URL == l.url {
				missingKnown = true
			}
			continue
		}
		if thereItem.Item.ItemID() != known.Item.ItemID() {
			continue
		}
		if thereItem.Item.ItemIdentity() != own {
			return l.classifyDestination(ctx, own)
		}
		if known.Index > 1 {
			firstOpt, err := ReadFirstItem(ctx, l.store)
			if err != nil {
				return err
			}
			firstItem, ok := firstOpt.Get()
			if !ok || backupfmt.DestinationIDOf(firstItem.Item.ItemID()) != destID {
				return &LostError{msg: "backup destination is missing log item 1"}
			}
		}
		if err := l.promoteHistory(rec, i, h); err != nil {
			return err
		}
		return nil
	}

	first, err := ReadFirstItem(ctx, l.store)
	if err != nil {
		return err
	}
	if firstItem, exists := first.Get(); exists {
		for i, h := range rec.Histories {
			if h.LastItem.IsSome() {
				continue
			}
			pend, ok := h.PendingItem.Get()
			if !ok || firstItem.Item.ItemID() != pend.ID {
				continue
			}
			if pend.Identity != own {
				return classifyIdentityError(pend.Identity, own)
			}
			if firstItem.Item.ItemIdentity() != own {
				return l.classifyDestination(ctx, own)
			}
			return l.promoteHistory(rec, i, h)
		}
		if missingKnown {
			lastItem, err := lastItemFrom(ctx, l.store, firstItem)
			if err != nil {
				if errors.Is(err, objstore.ErrNotFound) {
					return &LostError{msg: "backup destination log disappeared during check"}
				}
				return err
			}
			if lastItem.Item.ItemIdentity() != own {
				return classifyIdentityError(lastItem.Item.ItemIdentity(), own)
			}
			return &LostError{msg: "backup destination is missing a log item that this data directory wrote"}
		}
		return l.classifyDestination(ctx, own)
	}

	old, err := l.store.Get(ctx, backupfmt.MarkerKey())
	if err == nil {
		hdr, _, derr := backupfmt.DecodeEnvelope(old)
		if derr != nil {
			return fmt.Errorf("read old backup marker: %w", derr)
		}
		return &OldFormatError{Owner: hdr.DatabaseID}
	}
	if !errors.Is(err, objstore.ErrNotFound) {
		return err
	}

	for _, h := range rec.Histories {
		if h.LastItem.IsSome() && h.URL == l.url {
			return &LostError{msg: "backup destination has no log, and this data directory wrote to it before"}
		}
	}
	for i, h := range rec.Histories {
		if h.LastItem.IsSome() || h.URL != l.url {
			continue
		}
		pend, ok := h.PendingItem.Get()
		if !ok {
			continue
		}
		if pend.Identity != own {
			return classifyIdentityError(pend.Identity, own)
		}
		return l.promoteHistory(rec, i, h)
	}
	return l.Begin(own, now)
}

func (l *Ledger) promoteHistory(rec backupfmt.BackupRecord, i int, h backupfmt.LocalHistory) error {
	urlChanged := h.URL != l.url
	if i == 0 && !urlChanged {
		return nil
	}
	h.URL = l.url
	rec.Histories = slices.Clone(rec.Histories)
	if i == 0 {
		rec.Histories[0] = h
		return l.save(rec)
	}
	rec.Histories = slices.Delete(rec.Histories, i, i+1)
	rec.Histories = pushHistory(rec.Histories, h)
	if err := l.save(rec); err != nil {
		return err
	}
	l.dropDestinationState()
	return nil
}

// dropDestinationState forgets what the process holds about the destination of
// the entry that was active.
func (l *Ledger) dropDestinationState() {
	l.last, l.state = opt.None[Commit](), backupfmt.BaseState{}
	l.sending, l.proved = opt.None[[]byte](), opt.None[backupfmt.CommitSeq]()
	l.bootSeq, l.probed = opt.None[backupfmt.CommitSeq](), false
}

func (l *Ledger) classifyDestination(ctx context.Context, own ids.DatabaseHistory) error {
	lastOpt, err := LastItem(ctx, l.store)
	if err != nil {
		return err
	}
	lastItem, ok := lastOpt.Get()
	if !ok {
		return &LostError{msg: "backup destination log disappeared during check"}
	}
	return classifyIdentityError(lastItem.Item.ItemIdentity(), own)
}

// follow settles a pending start item and reads every subsequent item in the
// log. A CloseItem for this history is accepted from any writer because it
// depends only on the commits and the writer's retention setting.
func (l *Ledger) follow(ctx context.Context, own ids.DatabaseHistory) error {
	for {
		cur, ok := l.cur()
		if !ok {
			return errors.New("follow backup log: ledger has no active destination")
		}
		var nextIndex backupfmt.LogIndex = 1
		known, hasKnown := cur.LastItem.Get()
		var destID backupfmt.DestinationID
		var nextOpt opt.Val[backupfmt.KnownItem]
		var err error
		if hasKnown {
			var hasDest bool
			destID, hasDest = cur.DestinationID.Get()
			if !hasDest {
				return errors.New("follow backup log: active destination has no destination ID")
			}
			nextIndex = known.Index + 1
			nextOpt, err = ReadItem(ctx, l.store, destID, nextIndex)
		} else {
			nextOpt, err = ReadFirstItem(ctx, l.store)
		}
		if err != nil {
			return err
		}
		pend, hasPend := cur.PendingItem.Get()
		nextKnown, hasNext := nextOpt.Get()
		switch {
		case !hasNext && !hasPend:
			return nil
		case !hasNext:
			putDest := destID
			if nextIndex == 1 {
				putDest = backupfmt.DestinationIDOf(pend.ID)
			}
			err := l.putItem(ctx, nextIndex, putDest, pend)
			if err == nil {
				continue
			}
			if !errors.Is(err, objstore.ErrAlreadyExists) {
				return err
			}
			checkOpt, rerr := ReadItem(ctx, l.store, putDest, nextIndex)
			if rerr != nil {
				return rerr
			}
			if !checkOpt.IsSome() {
				return fmt.Errorf("follow backup log: item %d reported already existing but is not present: %w", nextIndex, err)
			}
		case hasPend && nextKnown.Item.ItemID() == pend.ID:
			if nextKnown.Index == 1 {
				cur.DestinationID = opt.Some(backupfmt.DestinationIDOf(nextKnown.Item.ItemID()))
			}
			cur.LastItem = opt.Some(nextKnown)
			cur.PendingItem = opt.None[backupfmt.StartItem]()
			if err := l.saveCur(cur); err != nil {
				return err
			}
		case hasKnown:
			if closeIt, ok := asOwnClose(nextKnown.Item, known.Item, own); ok {
				if prevFloor, hasPrev := known.Item.ItemFloor().Get(); hasPrev {
					if closeIt.Floor.Closed.Before(prevFloor.Closed) || closeIt.Floor.Oldest.Before(prevFloor.Oldest) || closeIt.Floor.OldestTime < prevFloor.OldestTime {
						return fmt.Errorf("follow backup log: item %d moved floor back", nextIndex)
					}
				}
				cur.LastItem = opt.Some(nextKnown)
				if err := l.saveCur(cur); err != nil {
					return err
				}
				continue
			}
			if nextKnown.Item.ItemIdentity().DatabaseID() == own.DatabaseID() {
				if _, isStart := nextKnown.Item.(backupfmt.StartItem); isStart {
					return &SupersededError{Found: nextKnown.Item.ItemIdentity(), Own: own}
				}
			}
			return classifyIdentityError(nextKnown.Item.ItemIdentity(), own)
		default:
			return classifyIdentityError(nextKnown.Item.ItemIdentity(), own)
		}
	}
}

func asOwnClose(next, known backupfmt.Item, own ids.DatabaseHistory) (backupfmt.CloseItem, bool) {
	c, ok := next.(backupfmt.CloseItem)
	if !ok {
		return backupfmt.CloseItem{}, false
	}
	return c, c.Identity == own && c.Current == known.ItemCurrent()
}

func (l *Ledger) destinationID() (backupfmt.DestinationID, error) {
	cur, ok := l.cur()
	if !ok {
		return backupfmt.DestinationID{}, errors.New("backup ledger has no active destination")
	}
	destID, ok := cur.DestinationID.Get()
	if !ok {
		return backupfmt.DestinationID{}, errors.New("backup ledger active destination has no destination ID")
	}
	return destID, nil
}

func (l *Ledger) putItem(ctx context.Context, index backupfmt.LogIndex, destID backupfmt.DestinationID, it backupfmt.Item) error {
	payload, err := backupfmt.EncodeLogItem(it)
	if err != nil {
		return err
	}
	env, err := backupfmt.EncodeEnvelope(it.ItemIdentity().DatabaseID(), payload)
	if err != nil {
		return err
	}
	key, err := backupfmt.ItemKey(index, destID)
	if err != nil {
		return err
	}
	return l.store.PutExclusive(ctx, key, env)
}

// probe verifies that the destination rejects a conditional create for an
// existing key by re-creating the last log item.
func (l *Ledger) probe(ctx context.Context) error {
	if l.probed {
		return nil
	}
	known, ok := l.Item()
	if !ok {
		return errors.New("probe backup destination: no known log item")
	}
	destID, err := l.destinationID()
	if err != nil {
		return err
	}
	err = l.putItem(ctx, known.Index, destID, known.Item)
	if err == nil {
		return objstore.ErrConditionalCreateUnsupported
	}
	if !errors.Is(err, objstore.ErrAlreadyExists) {
		return err
	}
	l.probed = true
	return nil
}

// findLast settles any late commit sent for the number after LastCommit and
// verifies that LastCommit still exists unchanged and is not closed.
func (l *Ledger) findLast(ctx context.Context) error {
	if cur, _ := l.cur(); !cur.LastCommit.IsSome() {
		known, _ := cur.LastItem.Get()
		if floor, hasFloor := known.Item.ItemFloor().Get(); hasFloor {
			place := backupfmt.Place{History: known.Item.ItemCurrent().Index, Seq: 1}
			if place.Before(floor.Closed) {
				return &OtherWriterError{msg: "backup destination log closed commit 1"}
			}
		}
	}
	for {
		cur, _ := l.cur()
		var nextSeq backupfmt.CommitSeq = 1
		if lc, ok := cur.LastCommit.Get(); ok {
			nextSeq = lc.Seq + 1
		}
		nextOpt, err := l.read(ctx, nextSeq)
		if err != nil {
			return err
		}
		next, ok := nextOpt.Get()
		if !ok {
			break
		}
		if !l.sent(next.ID) {
			return &OtherWriterError{msg: fmt.Sprintf("backup destination has unexpected commit %d", nextSeq)}
		}
		if err := l.accept(ctx, next); err != nil {
			return err
		}
	}
	cur, _ := l.cur()
	lc, hasLast := cur.LastCommit.Get()
	if !hasLast {
		l.last = opt.None[Commit]()
		l.state = backupfmt.BaseState{}
		return nil
	}
	known, _ := cur.LastItem.Get()
	if floor, hasFloor := known.Item.ItemFloor().Get(); hasFloor {
		place := backupfmt.Place{History: known.Item.ItemCurrent().Index, Seq: lc.Seq}
		if place.Before(floor.Closed) {
			return &OtherWriterError{msg: fmt.Sprintf("backup destination log closed commit %d", lc.Seq)}
		}
	}
	lastOpt, err := l.read(ctx, lc.Seq)
	if err != nil {
		return err
	}
	last, exists := lastOpt.Get()
	if !exists {
		return &LostError{msg: fmt.Sprintf("backup destination is missing commit %d of this data directory", lc.Seq)}
	}
	if last.ID != lc.ID {
		return &OtherWriterError{msg: fmt.Sprintf("backup destination commit %d differs from the commit written by this data directory", lc.Seq)}
	}
	return l.setLast(ctx, last)
}

func (l *Ledger) accept(ctx context.Context, c Commit) error {
	if err := l.setLast(ctx, c); err != nil {
		return err
	}
	l.sending = opt.None[[]byte]()
	cur, _ := l.cur()
	cur.LastCommit = opt.Some(backupfmt.CommitRef{Seq: c.Commit.Place.Seq, ID: c.ID})
	cur.SentCommitIDs = nil
	l.setCur(cur)
	return nil
}

func (l *Ledger) setLast(ctx context.Context, c Commit) error {
	switch b := c.Commit.Bases.(type) {
	case backupfmt.NewBases:
		l.state = b.State
	case backupfmt.NoBases:
		l.state = backupfmt.BaseState{}
	case backupfmt.BasesAt:
		if !l.hasCachedBases(c.Commit.Place.History, b.Seq) {
			destID, err := l.destinationID()
			if err != nil {
				return err
			}
			hist, err := l.currentHistory()
			if err != nil {
				return err
			}
			st, err := StateOf(ctx, l.store, destID, hist, c)
			if err != nil {
				return err
			}
			l.state = st
		}
	}
	if len(c.Commit.WAL) > 0 {
		wals := make([]backupfmt.CommitWAL, len(c.Commit.WAL))
		for i, w := range c.Commit.WAL {
			if _, isInline := w.Payload.(backupfmt.InlineWAL); isInline {
				w.Payload = backupfmt.InlineWAL{Frames: []byte{}}
			}
			wals[i] = w
		}
		c.Commit.WAL = wals
	}
	l.last = opt.Some(c)
	return nil
}

func (l *Ledger) hasCachedBases(histIndex backupfmt.LogIndex, seq backupfmt.CommitSeq) bool {
	prev, ok := l.last.Get()
	if !ok || prev.Commit.Place.History != histIndex {
		return false
	}
	switch pb := prev.Commit.Bases.(type) {
	case backupfmt.NewBases:
		return prev.Commit.Place.Seq == seq
	case backupfmt.BasesAt:
		return pb.Seq == seq
	case backupfmt.NoBases:
		return false
	default:
		return false
	}
}

func (l *Ledger) read(ctx context.Context, seq backupfmt.CommitSeq) (opt.Val[Commit], error) {
	destID, err := l.destinationID()
	if err != nil {
		return opt.None[Commit](), err
	}
	hist, err := l.currentHistory()
	if err != nil {
		return opt.None[Commit](), err
	}
	return ReadCommit(ctx, l.store, destID, hist, seq)
}

// Commit writes in as the next commit. After an error, the caller runs Settle
// before calling Commit again.
func (l *Ledger) Commit(ctx context.Context, in CommitInput) error {
	if !l.Ready() {
		return errors.New("commit to backup destination: ledger is not ready")
	}
	_, err := l.commit(ctx, in)
	return err
}

func (l *Ledger) commit(ctx context.Context, in CommitInput) (backupfmt.CommitSeq, error) {
	hist, err := l.currentHistory()
	if err != nil {
		return 0, err
	}
	bootID, ok := l.boot.Get()
	if !ok {
		return 0, errors.New("commit to backup destination: process ID is unset")
	}
	cur, _ := l.cur()
	var seq backupfmt.CommitSeq = 1
	var prevID opt.Val[backupfmt.CommitID]
	if lc, hasLast := cur.LastCommit.Get(); hasLast {
		seq = lc.Seq + 1
		prevID = opt.Some(lc.ID)
	}
	if prev, hasPrev := l.last.Get(); hasPrev {
		if in.CutTime < prev.Commit.CutTime {
			return 0, fmt.Errorf("commit %d to backup destination: cut time goes back from %d to %d", seq, prev.Commit.CutTime, in.CutTime)
		}
		if !prev.Commit.Restorable && in.Restorable && in.CutTime <= prev.Commit.CutTime {
			return 0, fmt.Errorf("commit %d to backup destination: restorable transition cut time %d must exceed %d", seq, in.CutTime, prev.Commit.CutTime)
		}
	}
	bootSeq, ok := l.bootSeq.Get()
	if !ok {
		bootSeq = seq
	}
	var bases backupfmt.CommitBases = backupfmt.NoBases{}
	if newSt, hasNew := in.NewState.Get(); hasNew {
		bases = backupfmt.NewBases{State: newSt}
	} else if prev, hasPrev := l.last.Get(); hasPrev {
		switch pb := prev.Commit.Bases.(type) {
		case backupfmt.NewBases:
			bases = backupfmt.BasesAt{Seq: prev.Commit.Place.Seq}
		case backupfmt.BasesAt:
			bases = pb
		case backupfmt.NoBases:
			bases = backupfmt.NoBases{}
		}
	}
	nonce, err := backupfmt.NewCommitNonce(rand.Reader)
	if err != nil {
		return 0, err
	}
	c := backupfmt.Commit{
		Version:          backupfmt.CommitVersion,
		Place:            backupfmt.Place{History: hist.Index, Seq: seq},
		PreviousCommitID: prevID,
		BootSeq:          bootSeq,
		BootID:           bootID,
		CutTime:          in.CutTime,
		Restorable:       in.Restorable,
		LastRestorable:   l.nextLastRestorable(),
		Ends:             in.Ends,
		WAL:              in.WAL,
		Bases:            bases,
		Nonce:            nonce,
	}
	destID, err := l.destinationID()
	if err != nil {
		return 0, err
	}
	if err := checkCommitObjects(destID, hist, c); err != nil {
		return 0, err
	}
	payload, err := backupfmt.EncodeCommit(c)
	if err != nil {
		return 0, err
	}
	id := backupfmt.CommitIDOf(payload)
	if !l.sent(id) {
		cur.SentCommitIDs = append(slices.Clone(cur.SentCommitIDs), id)
	}
	if err := l.saveCur(cur); err != nil {
		return 0, err
	}
	l.sending = opt.Some(payload)
	return seq, l.Settle(ctx)
}

func (l *Ledger) nextLastRestorable() opt.Val[backupfmt.Place] {
	prev, ok := l.last.Get()
	if !ok {
		return opt.None[backupfmt.Place]()
	}
	if prev.Commit.Restorable {
		return opt.Some(prev.Commit.Place)
	}
	return prev.Commit.LastRestorable
}

func (l *Ledger) sent(id backupfmt.CommitID) bool {
	cur, ok := l.cur()
	if !ok {
		return false
	}
	return slices.Contains(cur.SentCommitIDs, id)
}

// Settle retries the commit without an answer until the next commit number is
// decided.
func (l *Ledger) Settle(ctx context.Context) error {
	payload, ok := l.sending.Get()
	if !ok {
		return nil
	}
	own, err := l.identity()
	if err != nil {
		return err
	}
	hist, err := l.currentHistory()
	if err != nil {
		return err
	}
	env, err := backupfmt.EncodeEnvelope(own.DatabaseID(), payload)
	if err != nil {
		return err
	}
	cur, _ := l.cur()
	var seq backupfmt.CommitSeq = 1
	if lc, hasLast := cur.LastCommit.Get(); hasLast {
		seq = lc.Seq + 1
	}
	destID, err := l.destinationID()
	if err != nil {
		return err
	}
	key, err := backupfmt.CommitKey(destID, hist, seq)
	if err != nil {
		return err
	}
	c, id, err := backupfmt.DecodeCommit(payload)
	if err != nil {
		return err
	}
	if c.Place != (backupfmt.Place{History: hist.Index, Seq: seq}) {
		return fmt.Errorf("settle backup commit %d of history %d: the commit without an answer is for %v", seq, hist.Index, c.Place)
	}
	err = l.store.PutExclusive(ctx, key, env)
	if err == nil {
		return l.accept(ctx, Commit{Commit: c, ID: id})
	}
	if !errors.Is(err, objstore.ErrAlreadyExists) {
		return err
	}
	thereOpt, rerr := l.read(ctx, seq)
	if rerr != nil {
		return errors.Join(rerr, l.Look(ctx))
	}
	there, exists := thereOpt.Get()
	if !exists {
		if lerr := l.Look(ctx); lerr != nil {
			return lerr
		}
		return fmt.Errorf("backup commit %d reported already existing but is not present: %w", seq, err)
	}
	if !l.sent(there.ID) {
		return &OtherWriterError{msg: fmt.Sprintf("another writer made commit %d", seq)}
	}
	return l.accept(ctx, there)
}

func (l *Ledger) identity() (ids.DatabaseHistory, error) {
	if own, ok := l.own.Get(); ok {
		return own, nil
	}
	known, ok := l.Item()
	if ok {
		return known.Item.ItemIdentity(), nil
	}
	cur, hasCur := l.cur()
	if hasCur {
		if pend, ok := cur.PendingItem.Get(); ok {
			return pend.Identity, nil
		}
	}
	return ids.DatabaseHistory{}, errors.New("backup ledger has no database history identity")
}

// Look verifies that the last known log item is still present and unchanged,
// follows any items after it, and proves all commits made before Look began if
// none of them are closed.
func (l *Ledger) Look(ctx context.Context) error {
	known, ok := l.Item()
	if !ok {
		return errors.New("look at backup log: ledger has no known log item")
	}
	own, err := l.identity()
	if err != nil {
		return err
	}
	made, hasMade := l.Made()
	destID, err := l.destinationID()
	if err != nil {
		return err
	}
	thereOpt, err := ReadItem(ctx, l.store, destID, known.Index)
	if err != nil {
		return err
	}
	there, exists := thereOpt.Get()
	if !exists || there.Item.ItemID() != known.Item.ItemID() {
		return &LostError{msg: fmt.Sprintf("backup destination no longer has log item %d", known.Index)}
	}
	if err := l.follow(ctx, own); err != nil {
		return err
	}
	updated, _ := l.Item()
	if hasMade {
		if floor, hasFloor := updated.Item.ItemFloor().Get(); hasFloor {
			place := backupfmt.Place{History: updated.Item.ItemCurrent().Index, Seq: made}
			if place.Before(floor.Closed) {
				return &OtherWriterError{msg: fmt.Sprintf("backup destination log closed commit %d made by this server", made)}
			}
		}
		l.proved = opt.Some(made)
	}
	return nil
}

// Check verifies that the last known log item is still present with the same
// ID and, when past item 1, that log item 1 is still present. It writes nothing
// to the destination or the record.
func (l *Ledger) Check(ctx context.Context) error {
	known, ok := l.Item()
	if !ok {
		return errors.New("check backup log: ledger has no known log item")
	}
	return l.checkLog(ctx, known)
}

func (l *Ledger) checkLog(ctx context.Context, known backupfmt.KnownItem) error {
	destID, err := l.destinationID()
	if err != nil {
		return err
	}
	thereOpt, err := ReadItem(ctx, l.store, destID, known.Index)
	if err != nil {
		return err
	}
	there, exists := thereOpt.Get()
	if !exists || there.Item.ItemID() != known.Item.ItemID() {
		return &LostError{msg: fmt.Sprintf("backup destination no longer has log item %d", known.Index)}
	}
	if known.Index > 1 {
		firstOpt, err := ReadFirstItem(ctx, l.store)
		if err != nil {
			return err
		}
		firstItem, ok := firstOpt.Get()
		if !ok || backupfmt.DestinationIDOf(firstItem.Item.ItemID()) != destID {
			return &LostError{msg: "backup destination is missing log item 1"}
		}
	}
	return nil
}

// Close writes a CloseItem advancing the floor when floor strictly advances
// without moving either place or OldestTime back. If another writer writes
// first, Close follows the new log state and re-checks monotonicity before
// retrying or returning without writing. It checks the log before the create,
// so that it writes nothing to a destination that lacks the known item, and
// after it, so that a loss in between is reported.
func (l *Ledger) Close(ctx context.Context, now time.Time, floor backupfmt.Floor, retention backupfmt.DurationNanos) error {
	if !l.Booted() {
		return errors.New("close backup log: ledger has not booted")
	}
	if err := floor.Validate(); err != nil {
		return err
	}
	if retention < 0 {
		return fmt.Errorf("close backup log: retention %d is negative", retention)
	}
	cur, ok := l.cur()
	if !ok {
		return errors.New("close backup log: ledger has no active destination")
	}
	if cur.PendingItem.IsSome() {
		return errors.New("close backup log: start item is still pending")
	}
	own, err := l.identity()
	if err != nil {
		return err
	}
	known, hasKnown := l.Item()
	if !hasKnown {
		return errors.New("close backup log: ledger has no known log item")
	}
	curIndex := known.Item.ItemCurrent().Index
	// floor.Validate ensures Closed is not after Oldest, so checking Oldest
	// bounds both places.
	if floor.Oldest.History > curIndex {
		return fmt.Errorf("close backup log: floor %v is after current history %d", floor, curIndex)
	}
	made, hasMade := l.Made()
	if floor.Oldest.History == curIndex && (!hasMade || floor.Oldest.Seq > made) {
		return fmt.Errorf("close backup log: floor %v is after last made commit %d", floor, made)
	}
	destID, err := l.destinationID()
	if err != nil {
		return err
	}
	for {
		known, hasKnown := l.Item()
		if !hasKnown {
			return errors.New("close backup log: ledger has no known log item")
		}
		noOp := false
		if prev, hasPrev := known.Item.ItemFloor().Get(); hasPrev {
			if floor.Closed.Before(prev.Closed) || floor.Oldest.Before(prev.Oldest) || floor.OldestTime < prev.OldestTime {
				noOp = true
			} else if floor.Closed == prev.Closed && floor.Oldest == prev.Oldest {
				noOp = true
			}
		}
		if err := l.checkLog(ctx, known); err != nil {
			return err
		}
		if noOp {
			return nil
		}
		id, err := backupfmt.NewItemID(rand.Reader)
		if err != nil {
			return err
		}
		next := backupfmt.CloseItem{
			Version:   backupfmt.LogItemVersion,
			ID:        id,
			WrittenAt: backupfmt.UnixNanos(now.UnixNano()),
			Identity:  known.Item.ItemIdentity(),
			Current:   known.Item.ItemCurrent(),
			Floor:     floor,
			Retention: retention,
		}
		err = l.putItem(ctx, known.Index+1, destID, next)
		if err == nil {
			if cerr := l.checkLog(ctx, known); cerr != nil {
				return cerr
			}
			return l.follow(ctx, own)
		}
		if !errors.Is(err, objstore.ErrAlreadyExists) {
			return err
		}
		if cerr := l.checkLog(ctx, known); cerr != nil {
			return cerr
		}
		if err := l.follow(ctx, own); err != nil {
			return err
		}
		updated, hasUpdated := l.Item()
		if !hasUpdated || updated.Index == known.Index {
			return fmt.Errorf("close backup log: item %d reported already existing but is not present: %w", known.Index+1, err)
		}
	}
}

// Proved returns the sequence number of the last proved commit, if any.
func (l *Ledger) Proved() (backupfmt.CommitSeq, bool) { return l.proved.Get() }

// Made returns the sequence number of the last made commit, if any.
func (l *Ledger) Made() (backupfmt.CommitSeq, bool) {
	cur, ok := l.cur()
	if !ok {
		return 0, false
	}
	lc, ok := cur.LastCommit.Get()
	if !ok {
		return 0, false
	}
	return lc.Seq, true
}

// Last returns the last commit without inline WAL frames, or None before the
// first commit.
func (l *Ledger) Last() opt.Val[Commit] { return l.last }

// State returns the newest base state after the last commit. Callers must not
// mutate the returned slices.
func (l *Ledger) State() backupfmt.BaseState { return l.state }

// BootSeq returns the sequence number of this process's proved boot commit, if
// Boot has succeeded.
func (l *Ledger) BootSeq() (backupfmt.CommitSeq, bool) { return l.bootSeq.Get() }

// NewFile returns a unique object key for a base file or manifest of shard.
// Repeated calls with the same digest return distinct keys.
func (l *Ledger) NewFile(shard ids.ShardID, sum [32]byte) (backupfmt.ObjectKey, error) {
	bootSeq, ok := l.bootSeq.Get()
	if !ok {
		return backupfmt.ObjectKey{}, errors.New("allocate backup file key: ledger has not booted")
	}
	hist, err := l.currentHistory()
	if err != nil {
		return backupfmt.ObjectKey{}, err
	}
	destID, err := l.destinationID()
	if err != nil {
		return backupfmt.ObjectKey{}, err
	}
	l.objects++
	return backupfmt.FileKey(destID, hist, bootSeq, shard, l.objects, sum)
}

// NewWAL returns a unique object key for external WAL of the next commit.
// Repeated calls with the same digest return distinct keys.
func (l *Ledger) NewWAL(sum [32]byte) (backupfmt.ObjectKey, error) {
	if !l.Ready() {
		return backupfmt.ObjectKey{}, errors.New("allocate backup WAL key: ledger is not ready")
	}
	bootSeq, _ := l.bootSeq.Get()
	made, _ := l.Made()
	hist, err := l.currentHistory()
	if err != nil {
		return backupfmt.ObjectKey{}, err
	}
	destID, err := l.destinationID()
	if err != nil {
		return backupfmt.ObjectKey{}, err
	}
	l.objects++
	return backupfmt.WALKey(destID, hist, made+1, bootSeq, l.objects, sum)
}

// History returns a History reader anchored at this ledger's current log item
// and last made commit.
func (l *Ledger) History() (*History, error) {
	known, ok := l.Item()
	if !ok {
		return nil, errors.New("backup ledger has no known log item")
	}
	destID, err := l.destinationID()
	if err != nil {
		return nil, err
	}
	made, _ := l.Made()
	hist := known.Item.ItemCurrent()
	return &History{
		store:       l.store,
		Destination: destID,
		Index:       known.Index,
		Item:        known.Item,
		Segments: []Segment{{
			History: hist,
			First:   firstOpen(known.Item, hist.Index),
			End:     made,
		}},
	}, nil
}
