// Package ledger decides what a backup destination holds. It owns the log of
// the destination, the commits, and (through RecordStore) the durable record of
// them in the data directory. Nothing else writes them.
//
// # Invariants
//
//   - An item of the log and a commit are only ever created under a free name
//     with PutExclusive or PutExclusiveOnce. Only the writer that gets the next
//     number goes on.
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
//   - A process sends no object except create-check and log/1 before its first
//     commit, the boot commit (which carries no new files), and no other one
//     before that commit is made and proved. The names of uploaded
//     files and WAL objects carry the boot commit number and an incrementing
//     object counter, so repeated content gets a new name and names order sends.
//   - Check finds a destination without the first open commit of the current
//     history, with which ReadHistory begins. Look and Boot do not read it.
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
//     ids.DatabaseHistory to Boot; Claim either reuses the identity of an open
//     start in the record or generates a new one.
//   - Claim refuses a record that names an earlier database (a KnownLog, a
//     restore source, a takeover, or a superseded mark), and accepts an
//     existing log/1 only when its ID belongs to an open start in the record
//     (from any URL). It never settles the open start; Boot does so after Meta
//     stores the identity. A losing claim removes only its URL's open start and
//     removes the local record file via Local.Remove when nothing remains.
//   - Every name except log/1 and create-check carries the ID of log item 1, the
//     DestinationID.
//     A reader ignores names with another ID, and refuses an object that names
//     one. The record keeps the DestinationID, and Boot, Close, and Check
//     compare it with log/1. Nothing under another DestinationID is touched.
//   - An ID of log/1 that can still arrive was never a DestinationID. Each
//     create of log/1 has a new ID, which is durable in the open start of the
//     record before the create is sent, and it is sent once. So a DestinationID
//     never comes back at a place that was emptied, and a late request with it
//     meets no log. Every other create may be sent any number of times.
//   - log/1 is the own one only when its ID is in an open start of the record.
//     The open start of any URL counts, because one place can have two URLs. It
//     does not count at a URL where the record has a log that is gone. An open
//     start keeps the newest 64 IDs. An older one that arrives is refused. The
//     record has at most one open start for a URL, and a log that becomes known
//     at the URL ends it.
//   - The probe finds out whether the destination refuses to create an object
//     that exists. It uses an object of its own, create-check, which always has
//     the same bytes. It runs before the first create of a process, and after
//     each read that can refuse the start. A process remembers only that the
//     probe passed.
//   - A start that is refused before it sends an ID leaves the record as it
//     was, except that a SupersededError writes a superseded mark (the current
//     identity and the last start number read) into the saved record without
//     persisting items read during the refused start. Boot, Look, Check,
//     CheckSuperseded, and Close persist that mark before returning
//     SupersededError; follow only reports it. A successful Boot removes the
//     mark in one write.
//   - Boot keeps what it reads in memory: the URL, the items of the log, a
//     late commit, and the entry of a new destination. It saves the record only
//     together with an ID that it sends, of log/1 or of a commit (or when
//     recording or clearing the superseded mark), and by then every check
//     passed. The next Boot begins with the saved record, and with the commits
//     that the process itself made. A Look of a Ledger that has not booted
//     saves nothing except a superseded mark.
//   - A Boot that succeeds publishes what it accepted to the RecordStore in
//     memory, without a write, and so does each commit after it. So the next
//     Boot knows every log item and commit that this one accepted.
//   - TakeoverState in BackupRecord is a sealed union (TakeoverNone,
//     TakeoverSending, TakeoverAsked, TakeoverWon). The takeover draft stays
//     outside Histories (which holds at most 8 destinations) until
//     FinishTakeover promotes it on the first start after TakeoverWon.
//   - BackupSource (including any FirstLocalChange timestamp) is written by
//     Restore and RecordStore.MarkLocalChange, and is cleared in one write in
//     exactly two places: FinishTakeover on the first start after a won
//     takeover, and Ledger.save when this data directory confirms its own
//     log/1 at a new empty destination.
//   - TakeoverAsked is the point of no return: from that save on, a takeover
//     never reverts to TakeoverNone except when SettleAsked proves OutcomeLost
//     (atomically writing SupersededMark for an existing directory) or
//     OutcomeClosed. CheckTakeoverAnchor runs before every retry send and after
//     every Step-7 read before trusting the read; once another StartItem passes
//     CheckTakeoverAnchor, any subsequent read or anchor failure returns
//     OutcomeLost with the best history number seen so far.
//
// # Limits
//
//   - The record on the disk holds the newest commit only as a sent ID. When
//     the destination loses that exact commit, a start cannot tell it from one
//     that never arrived, and uses the number again. WAL that is gone by then
//     shows as a gap.
//   - An entry of the record follows the content. When the last known item is
//     found under another URL and the start there is accepted, the entry gets
//     that URL. After a server accepts a copy of a destination and saves a
//     newer log item or a second commit there (the first commit is saved only
//     as a sent ID), it does not go back to the first one; it refuses that one.
//   - Check reads one commit. It does not read the ones after it, the ones of
//     an older history, or the files of a base. A delete in name order removes
//     the files of a base before the commits; if it stops there, Check reports
//     nothing wrong and no restore works until the server writes a new base.
//     Check is no proof that a restore works; stop the server before deleting
//     everything. When a delete of the whole place leaves log/1, that one
//     commit can come back from a repeated create or from a copy of the data
//     directory that starts there, and Check then finds nothing wrong.
//   - Something between this process and the store that repeats a create of
//     log/1 by itself (such as a reverse proxy that forwards a PUT after an
//     error or timeout) breaks the rule that each ID is sent once and can let
//     an earlier log/1 return silently.
//   - Putting the content of an earlier log back at the same place can let a
//     reader or server see that earlier log silently.
//   - Copying a running machine with its memory between saving an ID of log/1
//     and sending its create can send that ID twice silently.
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
	return dberr.Sprintf("backup destination of database %s was taken over by history %d (own history %d)",
		dberr.IdentOf(e.Own.DatabaseID()), e.Found.Number(), e.Own.Number()).String()
}

// OtherBranchError reports that the destination belongs to the same database
// with another history ID at the same or smaller history number.
type OtherBranchError struct {
	Found ids.DatabaseHistory
	Own   ids.DatabaseHistory
}

func (e *OtherBranchError) Error() string {
	return dberr.Sprintf("backup destination of database %s holds another branch or older history %d (own history %d)",
		dberr.IdentOf(e.Own.DatabaseID()), e.Found.Number(), e.Own.Number()).String()
}

// OtherWriterKind classifies why a history conflict occurred.
type OtherWriterKind uint8

const (
	// OtherWriterAdvanced indicates that another writer took a log or commit
	// position ahead of this data directory.
	OtherWriterAdvanced OtherWriterKind = iota
	// OtherWriterClosed indicates that retention closed a commit required by
	// this data directory.
	OtherWriterClosed
)

// OtherWriterError reports that another writer left an unexpected commit or log
// item for this history, or closed a commit made by this process.
type OtherWriterError struct {
	Kind OtherWriterKind
	msg  string
}

func (e *OtherWriterError) Error() string { return e.msg }

// RestoredSourceError reports that a restored data directory started at its
// source backup destination before taking it over, while the destination's
// current history still matches the restored history.
type RestoredSourceError struct {
	DestinationID backupfmt.DestinationID
	DatabaseID    ids.DatabaseID
	History       backupfmt.HistoryRef
}

func (e *RestoredSourceError) Error() string {
	return dberr.Sprintf("restored data directory has not taken over destination database %s history %d",
		dberr.IdentOf(e.DatabaseID), e.History.Index).String()
}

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
// Place, PreviousCommitID, BootSeq, BootID, LastDated, LastRestorable, Bases,
// and Nonce.
type CommitInput struct {
	CutTime    backupfmt.UnixNanos
	CutDate    opt.Val[backupfmt.UnixNanos]
	Restorable bool
	Ends       []backupfmt.ShardEnd
	WAL        []backupfmt.CommitWAL
	NewState   opt.Val[backupfmt.BaseState]
}

// knowledge holds what the process knows about the active destination entry.
// The full backup record lives exclusively in RecordStore.
type knowledge struct {
	entry   opt.Val[backupfmt.LocalHistory]
	bootSeq opt.Val[backupfmt.CommitSeq]
	last    opt.Val[Commit]
	state   backupfmt.BaseState
	// sending holds the encoded payload of the commit without an answer yet.
	sending       opt.Val[[]byte]
	proved        opt.Val[backupfmt.CommitSeq]
	probed        bool
	pendingCloses []backupfmt.CloseItem
	newDest       bool
	startedOwnLog bool
}

func (k *knowledge) cur() (backupfmt.LocalHistory, bool) {
	return k.entry.Get()
}

func (k *knowledge) knownLog() (backupfmt.KnownLog, bool) {
	cur, ok := k.cur()
	if !ok {
		return backupfmt.KnownLog{}, false
	}
	kl, ok := cur.State.(backupfmt.KnownLog)
	return kl, ok
}

func (k *knowledge) setCur(h backupfmt.LocalHistory) {
	k.entry = opt.Some(cloneLocalHistory(h))
}

func sameEntry(prev opt.Val[backupfmt.LocalHistory], next backupfmt.LocalHistory) bool {
	p, ok := prev.Get()
	if !ok {
		return false
	}
	switch ns := next.State.(type) {
	case backupfmt.KnownLog:
		switch ps := p.State.(type) {
		case backupfmt.KnownLog:
			return ps.DestinationID == ns.DestinationID
		case backupfmt.OpenStart:
			return slices.Contains(ps.SentItemIDs, backupfmt.ItemID(ns.DestinationID))
		default:
			return false
		}
	case backupfmt.OpenStart:
		_, ok := p.State.(backupfmt.OpenStart)
		return ok && p.URL == next.URL
	case nil:
		return false
	default:
		panic(fmt.Sprintf("unknown local history state %T", next.State))
	}
}

// Ledger is not safe for concurrent use. It reads and mutates the data
// directory record exclusively through RecordStore, which may be shared with
// concurrent writers.
type Ledger struct {
	store   objstore.Store
	records *RecordStore
	url     string
	own     opt.Val[ids.DatabaseHistory]
	boot    opt.Val[backupfmt.ProcessID]
	objects backupfmt.ObjectSeq
	knowledge
	// saved is the knowledge at the last save. A Boot after a successful one
	// first moves the commits of this process into it, so it can then hold
	// commits that are not on disk. Each Boot begins with it. What a Boot reads
	// is only in knowledge, until it saves the ID that it sends.
	saved   knowledge
	onClose func(backupfmt.CloseItem)
	newDest bool
}

// SetOnClose registers a callback invoked after Boot, Look, or Close succeeds
// and accepted one or more CloseItems from the destination log.
func (l *Ledger) SetOnClose(fn func(backupfmt.CloseItem)) {
	l.onClose = fn
}

func (l *Ledger) flushCloses() {
	closes := l.pendingCloses
	if len(closes) == 0 {
		return
	}
	l.pendingCloses = nil
	l.saved.pendingCloses = nil
	if l.onClose == nil {
		return
	}
	for _, c := range closes {
		l.onClose(c)
	}
}

// publish shows the active entry, which has a known log, to the other users of
// records without writing the file. The next save writes it.
func (l *Ledger) publish() error {
	entry, _ := l.cur()
	kl, _ := l.knownLog()
	return l.records.updateMemory(func(rec *backupfmt.BackupRecord) {
		placeKnownLog(rec, entry, kl)
	})
}

// finishBoot ends a Boot that passed every check. bootSeq is the number of the
// boot commit.
func (l *Ledger) finishBoot(bootSeq backupfmt.CommitSeq) error {
	if err := l.publish(); err != nil {
		return err
	}
	l.bootSeq = opt.Some(bootSeq)
	l.newDest = l.knowledge.newDest
	l.knowledge.newDest = false
	l.saved.newDest = false
	l.flushCloses()
	return nil
}

// TakeNewDestination reports whether Boot completed initializing a new
// destination log (log item 1) after this data directory had previously
// confirmed another destination, and clears the flag.
func (l *Ledger) TakeNewDestination() bool {
	v := l.newDest
	l.newDest = false
	return v
}

// New returns a Ledger for the destination identified by canonical url, backed
// by records as the sole owner of the data directory record.
func New(store objstore.Store, records *RecordStore, url string) *Ledger {
	return &Ledger{store: store, records: records, url: url}
}

// Load ensures the record of the data directory is loaded and reports what
// RecordStore.HasDestination reports.
func (l *Ledger) Load() (bool, error) {
	return l.records.HasDestination()
}

// save makes the active entry of next durable through records, preserving all
// other entries and fields, and goes on with next.
func (l *Ledger) save(next knowledge) error {
	cur, ok := next.cur()
	if !ok {
		return errors.New("save backup ledger: no active destination entry")
	}
	kl, ok := cur.State.(backupfmt.KnownLog)
	if !ok {
		return errors.New("save backup ledger: active destination has no known log item")
	}
	entry := cloneLocalHistory(cur)
	clearSource := next.startedOwnLog
	if err := l.records.Update(func(rec *backupfmt.BackupRecord) error {
		placeKnownLog(rec, entry, kl)
		if clearSource {
			rec.Source = opt.None[backupfmt.BackupSource]()
		}
		return nil
	}); err != nil {
		return err
	}
	next.startedOwnLog = false
	next.setCur(entry)
	l.knowledge, l.saved = next, next
	return nil
}

// Item returns the last item of the log that this data directory knows, and its
// index.
func (l *Ledger) Item() (backupfmt.KnownItem, bool) {
	kl, ok := l.knownLog()
	if !ok {
		return backupfmt.KnownItem{}, false
	}
	return kl.LastItem, true
}

// currentHistory returns the HistoryRef of the active destination entry.
func (l *Ledger) currentHistory() (backupfmt.HistoryRef, error) {
	kl, ok := l.knownLog()
	if !ok {
		return backupfmt.HistoryRef{}, errors.New("backup ledger active destination has no log item")
	}
	return kl.LastItem.Item.ItemCurrent(), nil
}

// Booted reports whether this process has made and proved its boot commit.
func (l *Ledger) Booted() bool { return l.bootSeq.IsSome() }

// Ready reports whether Commit may run. A commit error clears readiness until
// Settle succeeds.
func (l *Ledger) Ready() bool { return l.Booted() && !l.sending.IsSome() }

// Boot makes and proves the first commit of this process for own. It writes
// nothing before it knows that the destination is empty or matches own and this
// data directory's record. It keeps what it reads in memory, and saves the
// record only together with an ID that it sends. After an error, the caller runs
// Boot again, which begins with the saved record.
func (l *Ledger) Boot(ctx context.Context, own ids.DatabaseHistory, now time.Time) error {
	if l.Booted() {
		// The process also knows that its last commit was made.
		l.saved = l.knowledge
	}
	l.saved.bootSeq = opt.None[backupfmt.CommitSeq]()
	l.knowledge = l.saved
	l.newDest = false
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
	if err := l.choose(ctx, own); err != nil {
		return l.handleSuperseded(own, err)
	}
	if err := l.claim(ctx, own, now); err != nil {
		return l.handleSuperseded(own, err)
	}
	if err := l.follow(ctx, own); err != nil {
		return l.handleSuperseded(own, err)
	}
	if err := l.findLast(ctx); err != nil {
		return err
	}
	if err := l.probe(ctx); err != nil {
		return err
	}
	if l.sending.IsSome() {
		if err := l.Settle(ctx); err != nil {
			return err
		}
	}
	if last, ok := l.last.Get(); ok && last.Commit.BootID == bootID {
		if err := l.look(ctx); err != nil {
			return err
		}
		if err := l.clearSuperseded(); err != nil {
			return err
		}
		return l.finishBoot(last.Commit.BootSeq)
	}
	for {
		in := l.bootCommitInput()
		seq, err := l.commit(ctx, in)
		if err != nil {
			return err
		}
		last, _ := l.last.Get()
		if seq == last.Commit.Place.Seq && last.Commit.BootID == bootID {
			if err := l.look(ctx); err != nil {
				return err
			}
			if err := l.clearSuperseded(); err != nil {
				return err
			}
			return l.finishBoot(last.Commit.BootSeq)
		}
		// A late commit from an earlier process arrived first and now counts.
	}
}

var errMarkUnchanged = errors.New("superseded mark unchanged")

// Superseded returns the durable superseded mark when it matches own.
func (l *Ledger) Superseded(own ids.DatabaseHistory) (backupfmt.SupersededMark, bool) {
	rec, err := l.records.Get()
	if err != nil {
		return backupfmt.SupersededMark{}, false
	}
	m, ok := rec.Superseded.Get()
	if !ok || m.Identity != own {
		return backupfmt.SupersededMark{}, false
	}
	return m, true
}

func (l *Ledger) handleSuperseded(own ids.DatabaseHistory, err error) error {
	sup, ok := errors.AsType[*SupersededError](err)
	if !ok {
		return err
	}
	if merr := l.markSuperseded(own, sup.Found.Number()); merr != nil {
		return merr
	}
	return err
}

func (l *Ledger) markSuperseded(own ids.DatabaseHistory, by ids.HistoryNumber) error {
	mark := backupfmt.SupersededMark{Identity: own, ByHistory: by}
	err := l.records.Update(func(rec *backupfmt.BackupRecord) error {
		if cur, has := rec.Superseded.Get(); has && cur == mark {
			return errMarkUnchanged
		}
		rec.Superseded = opt.Some(mark)
		return nil
	})
	if errors.Is(err, errMarkUnchanged) {
		return nil
	}
	return err
}

func (l *Ledger) clearSuperseded() error {
	err := l.records.Update(func(rec *backupfmt.BackupRecord) error {
		if !rec.Superseded.IsSome() {
			return errMarkUnchanged
		}
		rec.Superseded = opt.None[backupfmt.SupersededMark]()
		return nil
	})
	if errors.Is(err, errMarkUnchanged) {
		return nil
	}
	return err
}

func (l *Ledger) bootCommitInput() CommitInput {
	last, ok := l.last.Get()
	if !ok {
		return CommitInput{}
	}
	return CommitInput{
		CutTime:    last.Commit.CutTime,
		CutDate:    last.Commit.CutDate,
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
func (l *Ledger) choose(ctx context.Context, own ids.DatabaseHistory) error {
	rec, err := l.records.Get()
	if err != nil {
		return err
	}
	missingKnown := false
	for _, h := range rec.Histories {
		kl, ok := h.State.(backupfmt.KnownLog)
		if !ok {
			continue
		}
		known, destID := kl.LastItem, kl.DestinationID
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
			return l.classifyDestinationFromFirst(ctx, own)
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
		l.activate(h)
		return nil
	}
	// The log that this data directory had at this URL is not there any more.
	lost := slices.ContainsFunc(rec.Histories, func(h backupfmt.LocalHistory) bool {
		_, isKnown := h.State.(backupfmt.KnownLog)
		return h.URL == l.url && isKnown
	})

	first, err := ReadFirstItem(ctx, l.store)
	if err != nil {
		return err
	}
	if firstItem, exists := first.Get(); exists {
		if missingKnown {
			lastItem, err := lastItemFrom(ctx, l.store, firstItem)
			if err != nil {
				if sup := l.supersededFrom(ctx, firstItem, own); sup != nil {
					return sup
				}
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
		// A late start of this data directory does not replace a lost log.
		if !lost {
			if taken, err := l.takeStart(rec, firstItem, own); taken || err != nil {
				return err
			}
			if src, hasSrc := rec.Source.Get(); hasSrc && backupfmt.DestinationIDOf(firstItem.Item.ItemID()) == src.DestinationID {
				lastItem, lerr := lastItemFrom(ctx, l.store, firstItem)
				if lerr != nil {
					return l.classifyLastItemError(ctx, firstItem, own, lerr)
				}
				if lastItem.Item.ItemIdentity().DatabaseID() == src.DatabaseID && lastItem.Item.ItemCurrent() == src.Current {
					return &RestoredSourceError{
						DestinationID: src.DestinationID,
						DatabaseID:    src.DatabaseID,
						History:       src.Current,
					}
				}
				return classifyIdentityError(lastItem.Item.ItemIdentity(), own)
			}
		}
		return l.classifyDestination(ctx, firstItem, own)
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

	if lost {
		return &LostError{msg: "backup destination has no log, and this data directory wrote to it before"}
	}
	for _, h := range rec.Histories {
		open, ok := h.State.(backupfmt.OpenStart)
		if !ok || h.URL != l.url {
			continue
		}
		if open.Identity != own {
			return classifyIdentityError(open.Identity, own)
		}
		l.activate(h)
		return nil
	}
	l.knowledge = knowledge{entry: opt.Some(backupfmt.LocalHistory{URL: l.url, State: backupfmt.OpenStart{Identity: own}})}
	return nil
}

// activate makes h the active entry for this URL. The process forgets what it
// holds about the destination of another entry.
func (l *Ledger) activate(h backupfmt.LocalHistory) {
	if !sameEntry(l.entry, h) {
		l.knowledge = knowledge{}
	}
	h.URL = l.url
	l.setCur(h)
}

// takeStart takes first, which is log item 1 of the destination, for the own one
// when an open start of the record sent its ID. It looks at the open starts of
// all URLs, because one place can have two. first becomes the last known item of
// that entry, and its ID the DestinationID. takeStart reports false when no open
// start sent the ID.
func (l *Ledger) takeStart(rec backupfmt.BackupRecord, first backupfmt.KnownItem, own ids.DatabaseHistory) (bool, error) {
	i := slices.IndexFunc(rec.Histories, func(h backupfmt.LocalHistory) bool {
		open, ok := h.State.(backupfmt.OpenStart)
		return ok && slices.Contains(open.SentItemIDs, first.Item.ItemID())
	})
	if i < 0 {
		return false, nil
	}
	if found := first.Item.ItemIdentity(); found != own {
		return false, classifyIdentityError(found, own)
	}
	h := cloneLocalHistory(rec.Histories[i])
	h.State = backupfmt.KnownLog{
		DestinationID: backupfmt.DestinationIDOf(first.Item.ItemID()),
		LastItem:      first,
	}
	l.activate(h)
	l.startedOwnLog = true
	if slices.ContainsFunc(rec.Histories, func(other backupfmt.LocalHistory) bool {
		_, isKnown := other.State.(backupfmt.KnownLog)
		return isKnown
	}) {
		l.knowledge.newDest = true
	}
	return true, nil
}

func (l *Ledger) classifyDestinationFromFirst(ctx context.Context, own ids.DatabaseHistory) error {
	firstOpt, err := ReadFirstItem(ctx, l.store)
	if err != nil {
		return err
	}
	first, ok := firstOpt.Get()
	if !ok {
		return &LostError{msg: "backup destination log disappeared during check"}
	}
	return l.classifyDestination(ctx, first, own)
}

func (l *Ledger) classifyDestination(ctx context.Context, first backupfmt.KnownItem, own ids.DatabaseHistory) error {
	lastItem, err := lastItemFrom(ctx, l.store, first)
	if err != nil {
		return l.classifyLastItemError(ctx, first, own, err)
	}
	return classifyIdentityError(lastItem.Item.ItemIdentity(), own)
}

func (l *Ledger) classifyLastItemError(ctx context.Context, first backupfmt.KnownItem, own ids.DatabaseHistory, err error) error {
	if sup := l.supersededFrom(ctx, first, own); sup != nil {
		return sup
	}
	if errors.Is(err, objstore.ErrNotFound) {
		return &LostError{msg: "backup destination log disappeared during check"}
	}
	return err
}

// claim makes log item 1 when the active entry is an open start. After an error
// the caller runs Boot again, which reads log item 1 first, and sends another one
// when none is there.
func (l *Ledger) claim(ctx context.Context, own ids.DatabaseHistory, now time.Time) error {
	cur, ok := l.cur()
	if !ok {
		return nil
	}
	open, isOpen := cur.State.(backupfmt.OpenStart)
	if !isOpen {
		return nil
	}
	if err := l.probe(ctx); err != nil {
		return err
	}
	env, err := l.newStart(open, now)
	if err != nil {
		return err
	}
	sendErr := l.store.PutExclusiveOnce(ctx, backupfmt.FirstItemKey(), env)
	// The item that is there decides, whatever the create answered.
	firstOpt, err := ReadFirstItem(ctx, l.store)
	if err != nil {
		return errors.Join(sendErr, err)
	}
	first, ok := firstOpt.Get()
	if !ok {
		return errors.Join(errors.New("claim backup destination: log item 1 is not present after its create"), sendErr)
	}
	rec, err := l.records.Get()
	if err != nil {
		return err
	}
	if taken, err := l.takeStart(rec, first, own); taken || err != nil {
		return err
	}
	// A takeover can already follow log item 1, so the last item tells why.
	return l.classifyDestination(ctx, first, own)
}

// newStart returns log item 1 for open, the open start of the active entry, with
// a new ID that is durable in the record. The save of the first ID also saves
// the entry. The caller sends the item once.
func (l *Ledger) newStart(open backupfmt.OpenStart, now time.Time) ([]byte, error) {
	_, saved, env, err := appendOpenStart(l.records, l.url, opt.Some(open.Identity), now)
	if err != nil {
		return nil, err
	}
	next := l.knowledge
	next.setCur(saved)
	l.knowledge, l.saved = next, next
	return env, nil
}

// follow makes the last item of the log the last known one. A server that has
// booted follows to the end and saves once, and saves nothing when a later item
// is refused. Before that, the destination can still be refused, so the items
// stay in memory.
func (l *Ledger) follow(ctx context.Context, own ids.DatabaseHistory) error {
	next := l.knowledge
	cur, _ := next.cur()
	kl, ok := cur.State.(backupfmt.KnownLog)
	if !ok {
		return errors.New("follow backup log: ledger has no known log item")
	}
	known := kl.LastItem
	from := known.Index
	var closes []backupfmt.CloseItem
	for {
		itemOpt, err := l.nextItem(ctx, known, own)
		if err != nil {
			if sup, isSup := errors.AsType[*SupersededError](err); isSup {
				return l.lastSupersededAfter(ctx, known.Index+1, own, sup)
			}
			return err
		}
		item, ok := itemOpt.Get()
		if !ok {
			break
		}
		if closeIt, isClose := item.Item.(backupfmt.CloseItem); isClose {
			closes = append(closes, closeIt)
		}
		known = item
	}
	if known.Index == from {
		return nil
	}
	kl.LastItem = known
	cur.State = kl
	next.setCur(cur)
	if len(closes) > 0 {
		next.pendingCloses = append(slices.Clone(next.pendingCloses), closes...)
	}
	if !l.Booted() {
		l.knowledge = next
		return nil
	}
	return l.save(next)
}

// nextItem reads the log item after known, or None when known is the last one. A
// CloseItem for this history is accepted from any writer because it depends only
// on the commits and the writer's retention setting. Any other item is refused.
func (l *Ledger) nextItem(ctx context.Context, known backupfmt.KnownItem, own ids.DatabaseHistory) (opt.Val[backupfmt.KnownItem], error) {
	none := opt.None[backupfmt.KnownItem]()
	destID, err := l.destinationID()
	if err != nil {
		return none, err
	}
	nextOpt, err := ReadItem(ctx, l.store, destID, known.Index+1)
	if err != nil {
		return none, err
	}
	next, ok := nextOpt.Get()
	if !ok {
		return none, nil
	}
	closeIt, ok := asOwnClose(next.Item, known.Item, own)
	if !ok {
		if next.Item.ItemIdentity().DatabaseID() == own.DatabaseID() {
			if _, isStart := next.Item.(backupfmt.StartItem); isStart {
				return none, &SupersededError{Found: next.Item.ItemIdentity(), Own: own}
			}
		}
		return none, classifyIdentityError(next.Item.ItemIdentity(), own)
	}
	if prevFloor, hasPrev := known.Item.ItemFloor().Get(); hasPrev {
		if closeIt.Floor.Closed.Before(prevFloor.Closed) || closeIt.Floor.Oldest.Before(prevFloor.Oldest) || closeIt.Floor.OldestTime < prevFloor.OldestTime {
			return none, fmt.Errorf("follow backup log: item %d moved floor back", next.Index)
		}
	}
	return nextOpt, nil
}

func asOwnClose(next, known backupfmt.Item, own ids.DatabaseHistory) (backupfmt.CloseItem, bool) {
	c, ok := next.(backupfmt.CloseItem)
	if !ok {
		return backupfmt.CloseItem{}, false
	}
	return c, c.Identity == own && c.Current == known.ItemCurrent()
}

func (l *Ledger) destinationID() (backupfmt.DestinationID, error) {
	kl, ok := l.knownLog()
	if !ok {
		return backupfmt.DestinationID{}, errors.New("backup ledger active destination has no destination ID")
	}
	return kl.DestinationID, nil
}

func encodeItem(it backupfmt.Item) ([]byte, error) {
	payload, err := backupfmt.EncodeLogItem(it)
	if err != nil {
		return nil, err
	}
	return backupfmt.EncodeEnvelope(it.ItemIdentity().DatabaseID(), payload)
}

// probeContent is what the object create-check holds, at every destination.
var probeContent = []byte("this object shows whether the destination refuses to create an object that exists\n")

// ProbeConditionalCreate verifies that store refuses to create an object that
// already exists using create-check. Only ErrAlreadyExists confirms support.
// After any other answer the caller probes again, also when both creates made
// the object, because the destination may have been emptied between them.
func ProbeConditionalCreate(ctx context.Context, store objstore.Store) error {
	// The first create can make the object. The second one finds it.
	for range 2 {
		err := store.PutExclusive(ctx, backupfmt.CreateCheckKey(), probeContent)
		if errors.Is(err, objstore.ErrAlreadyExists) {
			return nil
		}
		if err != nil {
			return err
		}
	}
	return objstore.ErrConditionalCreateUnsupported
}

func (l *Ledger) probe(ctx context.Context) error {
	if l.probed {
		return nil
	}
	if err := ProbeConditionalCreate(ctx, l.store); err != nil {
		return err
	}
	l.probed = true
	return nil
}

// findLast settles any late commit sent for the number after LastCommit and
// verifies that LastCommit still exists unchanged and is not closed.
func (l *Ledger) findLast(ctx context.Context) error {
	if kl, _ := l.knownLog(); !kl.LastCommit.IsSome() {
		known := kl.LastItem
		if floor, hasFloor := known.Item.ItemFloor().Get(); hasFloor {
			place := backupfmt.Place{History: known.Item.ItemCurrent().Index, Seq: 1}
			if place.Before(floor.Closed) {
				return &OtherWriterError{Kind: OtherWriterClosed, msg: "backup destination log closed commit 1"}
			}
		}
	}
	for {
		kl, _ := l.knownLog()
		var nextSeq backupfmt.CommitSeq = 1
		if lc, ok := kl.LastCommit.Get(); ok {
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
	kl, _ := l.knownLog()
	lc, hasLast := kl.LastCommit.Get()
	if !hasLast {
		l.last = opt.None[Commit]()
		l.state = backupfmt.BaseState{}
		return nil
	}
	known := kl.LastItem
	if floor, hasFloor := known.Item.ItemFloor().Get(); hasFloor {
		place := backupfmt.Place{History: known.Item.ItemCurrent().Index, Seq: lc.Seq}
		if place.Before(floor.Closed) {
			return &OtherWriterError{Kind: OtherWriterClosed, msg: fmt.Sprintf("backup destination log closed commit %d", lc.Seq)}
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
	kl, _ := cur.State.(backupfmt.KnownLog)
	kl.LastCommit = opt.Some(backupfmt.CommitRef{Seq: c.Commit.Place.Seq, ID: c.ID})
	kl.SentCommitIDs = nil
	cur.State = kl
	l.setCur(cur)
	// During a Boot that has not succeeded, keep the accepted commit only in
	// l.knowledge so a refused start leaves RecordStore untouched.
	if l.Booted() {
		return l.publish()
	}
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
	kl, _ := cur.State.(backupfmt.KnownLog)
	var seq backupfmt.CommitSeq = 1
	var prevID opt.Val[backupfmt.CommitID]
	if lc, hasLast := kl.LastCommit.Get(); hasLast {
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
	var cutDate opt.Val[backupfmt.UnixNanos]
	if d, hasDate := in.CutDate.Get(); hasDate {
		if d > in.CutTime {
			return 0, fmt.Errorf("commit %d to backup destination: cut date %d exceeds cut time %d", seq, d, in.CutTime)
		}
		if d < in.CutTime {
			cutDate = opt.Some(d)
		}
	}
	c := backupfmt.Commit{
		Version:          backupfmt.CommitVersion,
		Place:            backupfmt.Place{History: hist.Index, Seq: seq},
		PreviousCommitID: prevID,
		BootSeq:          bootSeq,
		BootID:           bootID,
		CutTime:          in.CutTime,
		CutDate:          cutDate,
		LastDated:        l.nextLastDated(),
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
		kl.SentCommitIDs = append(slices.Clone(kl.SentCommitIDs), id)
		cur.State = kl
	}
	next := l.knowledge
	next.setCur(cur)
	next.sending = opt.Some(payload)
	if err := l.save(next); err != nil {
		return 0, err
	}
	return seq, l.Settle(ctx)
}

func (l *Ledger) nextLastDated() opt.Val[backupfmt.Place] {
	prev, ok := l.last.Get()
	if !ok {
		return opt.None[backupfmt.Place]()
	}
	if prev.Commit.CutDate.IsSome() {
		return opt.Some(prev.Commit.Place)
	}
	return prev.Commit.LastDated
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
	kl, ok := l.knownLog()
	if !ok {
		return false
	}
	return slices.Contains(kl.SentCommitIDs, id)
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
	kl, _ := l.knownLog()
	var seq backupfmt.CommitSeq = 1
	if lc, hasLast := kl.LastCommit.Get(); hasLast {
		seq = lc.Seq + 1
	}
	destID := kl.DestinationID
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
	if !errors.Is(err, objstore.ErrAlreadyExists) && !errors.Is(err, objstore.ErrConflict) {
		return err
	}
	thereOpt, rerr := l.read(ctx, seq)
	if rerr != nil {
		return errors.Join(rerr, l.look(ctx))
	}
	there, exists := thereOpt.Get()
	if !exists {
		if lerr := l.look(ctx); lerr != nil {
			return lerr
		}
		return fmt.Errorf("backup commit %d was refused but is not present: %w", seq, err)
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
	if cur, ok := l.cur(); ok {
		switch st := cur.State.(type) {
		case backupfmt.KnownLog:
			return st.LastItem.Item.ItemIdentity(), nil
		case backupfmt.OpenStart:
			return st.Identity, nil
		}
	}
	return ids.DatabaseHistory{}, errors.New("backup ledger has no database history identity")
}

// Look verifies that the last known log item is still present and unchanged,
// follows any items after it, and proves all commits made before Look began if
// none of them are closed.
func (l *Ledger) Look(ctx context.Context) error {
	if err := l.look(ctx); err != nil {
		return err
	}
	l.flushCloses()
	return nil
}

func (l *Ledger) look(ctx context.Context) error {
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
		// The loss is certain, so a failure to ask for a newer history does
		// not replace it.
		if sup, serr := l.supersededAtDestination(ctx, own); serr == nil && sup != nil {
			return l.handleSuperseded(own, sup)
		}
		return &LostError{msg: fmt.Sprintf("backup destination no longer has log item %d", known.Index)}
	}
	if err := l.follow(ctx, own); err != nil {
		return l.handleSuperseded(own, err)
	}
	updated, _ := l.Item()
	if hasMade {
		if floor, hasFloor := updated.Item.ItemFloor().Get(); hasFloor {
			place := backupfmt.Place{History: updated.Item.ItemCurrent().Index, Seq: made}
			if place.Before(floor.Closed) {
				return &OtherWriterError{Kind: OtherWriterClosed, msg: fmt.Sprintf("backup destination log closed commit %d made by this server", made)}
			}
		}
		l.proved = opt.Some(made)
	}
	return nil
}

// CheckSuperseded checks whether the destination holds a newer history for own
// without modifying the destination or the record's history entries. When a
// newer history is found, it persists the superseded mark before returning
// *SupersededError. Any other error means that it found none.
func (l *Ledger) CheckSuperseded(ctx context.Context, own ids.DatabaseHistory) error {
	sup, err := l.supersededAtDestination(ctx, own)
	if err != nil {
		return err
	}
	if sup != nil {
		return l.handleSuperseded(own, sup)
	}
	return nil
}

// supersededAtDestination classifies the log that is at the destination, from
// its log item 1. It returns nil and no error when there is no log.
func (l *Ledger) supersededAtDestination(ctx context.Context, own ids.DatabaseHistory) (*SupersededError, error) {
	firstOpt, err := ReadFirstItem(ctx, l.store)
	if err != nil {
		return nil, err
	}
	first, ok := firstOpt.Get()
	if !ok {
		return nil, nil
	}
	err = l.classifyDestination(ctx, first, own)
	if sup, isSup := errors.AsType[*SupersededError](err); isSup {
		return sup, nil
	}
	return nil, err
}

// Check verifies that the last known log item and log item 1 are still present,
// and that the first open commit of the current history is there. ReadHistory
// begins with that commit: without it a reader finds no commit at all, and each
// new commit still succeeds. Check writes nothing to the destination, and
// writes nothing to the record except a superseded mark when it finds a newer
// history. It follows the log only when the commit is missing, because Look
// does that all the time.
func (l *Ledger) Check(ctx context.Context) error {
	known, ok := l.Item()
	if !ok {
		return errors.New("check backup log: ledger has no known log item")
	}
	own, err := l.identity()
	if err != nil {
		return err
	}
	if err := l.checkLog(ctx, known); err != nil {
		return err
	}
	for {
		there, err := l.beginExists(ctx, known)
		if there || err != nil {
			return err
		}
		// Another writer can have deleted the commit, but only after it wrote a
		// Close that is after known.
		nextOpt, err := l.nextItem(ctx, known, own)
		if err != nil {
			if sup, isSup := errors.AsType[*SupersededError](err); isSup {
				return l.handleSuperseded(own, l.lastSupersededAfter(ctx, known.Index+1, own, sup))
			}
			return err
		}
		next, ok := nextOpt.Get()
		if !ok {
			return &LostError{msg: "backup destination is missing the commit with which its current history begins"}
		}
		known = next
	}
}

// supersededFrom returns the last newer start item for own's database readable
// starting from first, stopping at the first read error, missing item, or
// other database.
func (l *Ledger) supersededFrom(ctx context.Context, first backupfmt.KnownItem, own ids.DatabaseHistory) *SupersededError {
	firstID := first.Item.ItemIdentity()
	if firstID.DatabaseID() != own.DatabaseID() {
		return nil
	}
	var seed opt.Val[ids.DatabaseHistory]
	if _, isStart := first.Item.(backupfmt.StartItem); isStart && firstID.Number() > own.Number() {
		seed = opt.Some(firstID)
	}
	destID := backupfmt.DestinationIDOf(first.Item.ItemID())
	return l.lastSupersededFrom(ctx, destID, first.Index+1, own, seed, true)
}

// lastSupersededAfter reads log items after index and returns first updated
// to the last start item for own's database. If a later read fails or sees
// another database, the last start already read counts.
func (l *Ledger) lastSupersededAfter(ctx context.Context, index backupfmt.LogIndex, own ids.DatabaseHistory, first *SupersededError) *SupersededError {
	destID, err := l.destinationID()
	if err != nil {
		return first
	}
	return l.lastSupersededFrom(ctx, destID, index+1, own, opt.Some(first.Found), false)
}

func (l *Ledger) lastSupersededFrom(ctx context.Context, destID backupfmt.DestinationID, startIndex backupfmt.LogIndex, own ids.DatabaseHistory, seed opt.Val[ids.DatabaseHistory], requireNewer bool) *SupersededError {
	best := seed
	for i := startIndex; ; i++ {
		nextOpt, err := ReadItem(ctx, l.store, destID, i)
		if err != nil {
			break
		}
		next, ok := nextOpt.Get()
		if !ok {
			break
		}
		id := next.Item.ItemIdentity()
		if id.DatabaseID() != own.DatabaseID() {
			break
		}
		if _, isStart := next.Item.(backupfmt.StartItem); isStart && (!requireNewer || id.Number() > own.Number()) {
			best = opt.Some(id)
		}
	}
	found, ok := best.Get()
	if !ok {
		return nil
	}
	return &SupersededError{Found: found, Own: own}
}

// beginExists reports whether the first open commit of the current history is
// there, which is where ReadHistory begins, when known is the last item of the
// log. It reports true before the first commit of this data directory.
func (l *Ledger) beginExists(ctx context.Context, known backupfmt.KnownItem) (bool, error) {
	if _, hasMade := l.Made(); !hasMade {
		return true, nil
	}
	destID, err := l.destinationID()
	if err != nil {
		return false, err
	}
	hist := known.Item.ItemCurrent()
	c, err := ReadCommit(ctx, l.store, destID, hist, firstOpen(known.Item, hist.Index))
	return c.IsSome(), err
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
		env, err := encodeItem(next)
		if err != nil {
			return err
		}
		key, err := backupfmt.ItemKey(known.Index+1, destID)
		if err != nil {
			return err
		}
		err = l.store.PutExclusive(ctx, key, env)
		if err == nil {
			if cerr := l.checkLog(ctx, known); cerr != nil {
				return cerr
			}
			if err := l.follow(ctx, own); err != nil {
				return l.handleSuperseded(own, err)
			}
			l.flushCloses()
			return nil
		}
		if !errors.Is(err, objstore.ErrAlreadyExists) && !errors.Is(err, objstore.ErrConflict) {
			return err
		}
		if cerr := l.checkLog(ctx, known); cerr != nil {
			return cerr
		}
		if err := l.follow(ctx, own); err != nil {
			return l.handleSuperseded(own, err)
		}
		updated, hasUpdated := l.Item()
		if !hasUpdated || updated.Index == known.Index {
			return fmt.Errorf("close backup log: item %d was refused but is not present: %w", known.Index+1, err)
		}
	}
}

// Proved returns the sequence number of the last proved commit, if any.
func (l *Ledger) Proved() (backupfmt.CommitSeq, bool) { return l.proved.Get() }

// Made returns the sequence number of the last made commit, if any.
func (l *Ledger) Made() (backupfmt.CommitSeq, bool) {
	kl, ok := l.knownLog()
	if !ok {
		return 0, false
	}
	lc, ok := kl.LastCommit.Get()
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
