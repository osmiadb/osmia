package ledger

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"uuid"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

// TakeoverCutState is the sealed cut outcome of a takeover plan.
//
//sumtype:decl
type TakeoverCutState interface {
	isTakeoverCutState()
}

// TakeoverWithCut carries the validated parent cut commit, state, and parent
// history number for a takeover plan that has a parent cut.
type TakeoverWithCut struct {
	Cut                 backupfmt.Cut
	CutCommit           Commit
	CutState            backupfmt.BaseState
	ParentHistoryNumber ids.HistoryNumber
}

// TakeoverNoCut carries the reason a takeover plan has no parent cut.
type TakeoverNoCut struct {
	Reason backupfmt.TakeoverNoCutReason
}

func (TakeoverWithCut) isTakeoverCutState() {}
func (TakeoverNoCut) isTakeoverCutState()   {}

// TakeoverPlan holds the validated step-1/step-2 state of a takeover attempt.
type TakeoverPlan struct {
	DestinationID         backupfmt.DestinationID
	DestinationDBID       ids.DatabaseID
	LastItem              backupfmt.KnownItem
	PreviousHistoryNumber ids.HistoryNumber
	NewHistoryNumber      ids.HistoryNumber
	SourceKind            backupfmt.TakeoverSourceKind
	CutState              TakeoverCutState
	Head                  opt.Val[Commit]
	DiscardedFrom         opt.Val[backupfmt.UnixNanos]
	DiscardedTo           opt.Val[backupfmt.UnixNanos]
	// Oldest is the oldest restorable place of the log. It is missing when the
	// log has no restorable commit.
	Oldest opt.Val[TakeoverOldest]
}

// TakeoverOldest is the oldest restorable place and the first time that a
// restore maps to it.
type TakeoverOldest struct {
	Place backupfmt.Place
	Time  backupfmt.UnixNanos
}

// TakeoverOutcome is the sealed result of checking the switch item number of
// an asked or won takeover.
type TakeoverOutcome interface {
	isTakeoverOutcome()
}

// OutcomeWon reports that the own start item is at the switch index and no
// later start item follows it.
type OutcomeWon struct {
	Identity ids.DatabaseHistory
}

// OutcomeLost reports that another start item appeared at or after the switch
// index. ByHistory holds the latest newer start's history number for the same
// database, when known.
type OutcomeLost struct {
	ByHistory opt.Val[ids.HistoryNumber]
}

// OutcomeClosed reports that a CloseItem took the switch index and no start
// item follows it.
type OutcomeClosed struct{}

// OutcomeFree reports that the switch item index has no item yet.
type OutcomeFree struct{}

// OutcomeUndecided reports that the switch item outcome could not be decided
// (or a Step 5 integrity check failed).
type OutcomeUndecided struct {
	Err             error
	DestinationLost bool
}

func (OutcomeWon) isTakeoverOutcome()       {}
func (OutcomeLost) isTakeoverOutcome()      {}
func (OutcomeClosed) isTakeoverOutcome()    {}
func (OutcomeFree) isTakeoverOutcome()      {}
func (OutcomeUndecided) isTakeoverOutcome() {}

// TakeoverStep1 follows the destination log, verifies that this directory knows
// the destination and its current history, computes the cut and discarded range,
// and (unless dryRun) persists a superseded mark when a production directory is
// refused because another directory took over.
func TakeoverStep1(
	ctx context.Context,
	store objstore.Reader,
	records *RecordStore,
	localIdentity ids.DatabaseHistory,
	dryRun bool,
) (*TakeoverPlan, error) {
	rec, err := records.Get()
	if err != nil {
		return nil, err
	}
	for {
		plan, retry, err := inspectTakeoverOnce(ctx, store, records, rec, localIdentity, dryRun)
		if err != nil {
			return nil, err
		}
		if retry {
			continue
		}
		return plan, nil
	}
}

func inspectTakeoverOnce(
	ctx context.Context,
	store objstore.Reader,
	records *RecordStore,
	rec backupfmt.BackupRecord,
	localIdentity ids.DatabaseHistory,
	dryRun bool,
) (*TakeoverPlan, bool, error) {
	firstOpt, err := ReadFirstItem(ctx, store)
	if err != nil {
		return nil, false, err
	}
	firstItem, ok := firstOpt.Get()
	if !ok {
		return nil, false, &LostError{msg: "backup destination has no log"}
	}
	lastItem, err := lastItemFrom(ctx, store, firstItem)
	if err != nil {
		return nil, false, err
	}
	destID := backupfmt.DestinationIDOf(firstItem.Item.ItemID())
	lastID := lastItem.Item.ItemIdentity()
	curHist := lastItem.Item.ItemCurrent()
	fl, hasFloor := lastItem.Item.ItemFloor().Get()

	var (
		sourceKind   backupfmt.TakeoverSourceKind
		candidateCut opt.Val[backupfmt.Cut]
		noCutReason  backupfmt.TakeoverNoCutReason
	)
	if src, hasSrc := rec.Source.Get(); hasSrc {
		sourceKind = backupfmt.TakeoverSourceRestored
		if destID != src.DestinationID {
			return nil, false, errors.New("backup destination does not match the destination from which this directory was restored")
		}
		if lastID.DatabaseID() != src.DatabaseID {
			return nil, false, &ForeignDatabaseError{Owner: lastID.DatabaseID()}
		}
		if curHist != src.Current {
			return nil, false, fmt.Errorf("backup destination current history %d (%s) does not match restored history %s (index %d)",
				lastID.Number(), uuid.UUID(curHist.ID.Bytes()).String(), uuid.UUID(src.Current.ID.Bytes()).String(), src.Current.Index)
		}
		candidateCut = opt.Some(src.Cut)
	} else {
		sourceKind = backupfmt.TakeoverSourceExisting
		entryIdx := slices.IndexFunc(rec.Histories, func(h backupfmt.LocalHistory) bool {
			switch st := h.State.(type) {
			case backupfmt.KnownLog:
				return st.DestinationID == destID
			case backupfmt.OpenStart:
				return st.Identity == localIdentity && slices.Contains(st.SentItemIDs, firstItem.Item.ItemID())
			default:
				return false
			}
		})
		if entryIdx < 0 {
			return nil, false, errors.New("this data directory has no record for this backup destination (it never used it, or used eight other destinations since and the entry is gone); start with a new empty --backup-url instead")
		}
		switch st := rec.Histories[entryIdx].State.(type) {
		case backupfmt.KnownLog:
			if lastID != localIdentity {
				if lastID.DatabaseID() == localIdentity.DatabaseID() &&
					(lastID.Number() > localIdentity.Number() || (lastItem.Index > st.LastItem.Index && curHist != st.LastItem.Item.ItemCurrent())) {
					if !dryRun {
						if merr := markSupersededRecord(records, localIdentity, lastID.Number()); merr != nil {
							return nil, false, merr
						}
					}
					return nil, false, &SupersededError{Found: lastID, Own: localIdentity}
				}
				return nil, false, classifyIdentityError(lastID, localIdentity)
			}
			if st.LastItem.Index > lastItem.Index {
				return nil, false, &LostError{msg: fmt.Sprintf("backup destination is missing log item %d that this data directory wrote", st.LastItem.Index)}
			}
			thereOpt, err := ReadItem(ctx, store, destID, st.LastItem.Index)
			if err != nil {
				return nil, false, err
			}
			there, exists := thereOpt.Get()
			if !exists || there.Item.ItemID() != st.LastItem.Item.ItemID() {
				return nil, false, &LostError{msg: fmt.Sprintf("backup destination log item %d differs from what this data directory wrote", st.LastItem.Index)}
			}
			var sentSeq backupfmt.CommitSeq = 1
			if lc, hasLC := st.LastCommit.Get(); hasLC {
				sentSeq = lc.Seq + 1
			}
			sentPlace := backupfmt.Place{History: curHist.Index, Seq: sentSeq}
			if len(st.SentCommitIDs) > 0 && (!hasFloor || !sentPlace.Before(fl.Closed)) {
				cOpt, err := ReadCommit(ctx, store, destID, curHist, sentSeq)
				if err != nil {
					return nil, false, err
				}
				if c, exists := cOpt.Get(); exists && slices.Contains(st.SentCommitIDs, c.ID) {
					candidateCut = opt.Some(backupfmt.Cut{
						History:  curHist,
						Seq:      sentSeq,
						CommitID: c.ID,
						ToTime:   c.Commit.CutTime,
					})
				}
			}
			if !candidateCut.IsSome() {
				if lc, hasLC := st.LastCommit.Get(); hasLC {
					candidateCut = opt.Some(backupfmt.Cut{
						History:  curHist,
						Seq:      lc.Seq,
						CommitID: lc.ID,
					})
				} else {
					noCutReason = backupfmt.TakeoverNoCutNoCommit
				}
			}
		case backupfmt.OpenStart:
			if lastID != localIdentity {
				if lastID.DatabaseID() == localIdentity.DatabaseID() &&
					(lastID.Number() > localIdentity.Number() || (lastItem.Index > firstItem.Index && curHist != firstItem.Item.ItemCurrent())) {
					if !dryRun {
						if merr := markSupersededRecord(records, localIdentity, lastID.Number()); merr != nil {
							return nil, false, merr
						}
					}
					return nil, false, &SupersededError{Found: lastID, Own: localIdentity}
				}
				return nil, false, classifyIdentityError(lastID, localIdentity)
			}
			noCutReason = backupfmt.TakeoverNoCutNoCommit
		}
	}

	firstSeq := firstOpen(lastItem.Item, curHist.Index)
	endSeq, err := lastOf(ctx, store, uint64(firstSeq-1), func(n uint64) (backupfmt.ObjectKey, error) {
		return backupfmt.CommitKey(destID, curHist, backupfmt.CommitSeq(n))
	})
	if err != nil {
		return nil, false, err
	}
	hist := &History{
		store:       store,
		Destination: destID,
		Index:       lastItem.Index,
		Item:        lastItem.Item,
		Segments:    []Segment{{History: curHist, First: firstSeq, End: backupfmt.CommitSeq(endSeq)}},
	}

	var (
		cutState TakeoverCutState
		cutAt    At
	)
	if cand, hasCand := candidateCut.Get(); hasCand {
		candPlace := backupfmt.Place{History: cand.History.Index, Seq: cand.Seq}
		if hasFloor && candPlace.Before(fl.Oldest) {
			cutState = TakeoverNoCut{Reason: backupfmt.TakeoverNoCutClosed}
		} else {
			foundAt, err := hist.Find(ctx, candPlace)
			if err != nil {
				if errors.Is(err, objstore.ErrNotFound) {
					return nil, false, errors.New("backup destination does not hold the expected cut commit on the line of its current history")
				}
				return nil, false, err
			}
			if hist.Segments[foundAt.Segment].History != cand.History {
				return nil, false, errors.New("backup destination cut history does not match expected history")
			}
			if foundAt.Commit.ID != cand.CommitID {
				return nil, false, errors.New("backup destination commit at the cut has a different ID than expected")
			}
			if sourceKind == backupfmt.TakeoverSourceExisting {
				cand.ToTime = foundAt.Commit.Commit.CutTime
			}
			parentOpt, err := ReadItem(ctx, store, destID, cand.History.Index)
			if err != nil {
				return nil, false, err
			}
			parentItem, ok := parentOpt.Get()
			if !ok {
				return nil, false, fmt.Errorf("backup destination is missing start item %d of parent history", cand.History.Index)
			}
			parentStart, isStart := parentItem.Item.(backupfmt.StartItem)
			if !isStart || parentStart.Current != cand.History || parentStart.Identity.DatabaseID() != lastID.DatabaseID() {
				return nil, false, fmt.Errorf("backup destination item %d does not match parent history %d", cand.History.Index, cand.History.Index)
			}
			st, err := hist.State(ctx, foundAt)
			if err != nil {
				return nil, false, err
			}
			cutAt = foundAt
			cutState = TakeoverWithCut{
				Cut:                 cand,
				CutCommit:           foundAt.Commit,
				CutState:            st,
				ParentHistoryNumber: parentStart.Identity.Number(),
			}
		}
	} else {
		cutState = TakeoverNoCut{Reason: noCutReason}
	}

	oldest, err := takeoverOldest(ctx, hist)
	if err != nil {
		return nil, false, err
	}
	var (
		head          opt.Val[Commit]
		discardedFrom opt.Val[backupfmt.UnixNanos]
		discardedTo   opt.Val[backupfmt.UnixNanos]
	)
	if hist.Segments[0].End >= hist.Segments[0].First {
		headAt, err := hist.Head(ctx)
		if err != nil {
			return nil, false, err
		}
		head = opt.Some(headAt.Commit)
		if wc, hasCut := cutState.(TakeoverWithCut); hasCut {
			if wc.Cut.History != curHist || !sameShardEnds(cutAt.Commit.Commit.Ends, headAt.Commit.Commit.Ends) || wc.Cut.ToTime != cutAt.Commit.Commit.CutTime {
				discardedFrom = opt.Some(wc.Cut.ToTime)
				discardedTo = opt.Some(headAt.Commit.Commit.CutTime)
			}
		} else if o, ok := oldest.Get(); ok {
			discardedFrom = opt.Some(o.Time)
			discardedTo = opt.Some(headAt.Commit.Commit.CutTime)
		}
	}

	moved, err := hist.Moved(ctx)
	if err != nil {
		return nil, false, err
	}
	if moved {
		return nil, true, nil
	}

	return &TakeoverPlan{
		DestinationID:         destID,
		DestinationDBID:       lastID.DatabaseID(),
		LastItem:              lastItem,
		PreviousHistoryNumber: lastID.Number(),
		NewHistoryNumber:      lastID.Number() + 1,
		SourceKind:            sourceKind,
		CutState:              cutState,
		Head:                  head,
		DiscardedFrom:         discardedFrom,
		DiscardedTo:           discardedTo,
		Oldest:                oldest,
	}, false, nil
}

func takeoverOldest(ctx context.Context, hist *History) (opt.Val[TakeoverOldest], error) {
	at, ok, err := hist.Oldest(ctx)
	if err != nil || !ok {
		return opt.None[TakeoverOldest](), err
	}
	place := at.Commit.Commit.Place
	if fl, ok := hist.Item.ItemFloor().Get(); ok {
		return opt.Some(TakeoverOldest{Place: place, Time: fl.OldestTime}), nil
	}
	t, err := hist.OldestTime(ctx, opt.None[backupfmt.Place](), at)
	if err != nil {
		return opt.None[TakeoverOldest](), err
	}
	return opt.Some(TakeoverOldest{Place: place, Time: t}), nil
}

func sameShardEnds(a, b []backupfmt.ShardEnd) bool {
	if len(a) != len(b) {
		return false
	}
	am := make(map[ids.ShardID]backupfmt.ShardEnd, len(a))
	for _, e := range a {
		am[e.ShardID] = e
	}
	for _, e := range b {
		got, ok := am[e.ShardID]
		if !ok || got.LSN != e.LSN {
			return false
		}
	}
	return true
}

// CheckTakeoverAnchor verifies that log/1 still carries destID and that
// lastItemIndex still carries lastItemID.
func CheckTakeoverAnchor(
	ctx context.Context,
	store objstore.Reader,
	destID backupfmt.DestinationID,
	lastItemIndex backupfmt.LogIndex,
	lastItemID backupfmt.ItemID,
) error {
	firstOpt, err := ReadFirstItem(ctx, store)
	if err != nil {
		return err
	}
	first, ok := firstOpt.Get()
	if !ok {
		return &LostError{msg: "backup destination is missing log item 1"}
	}
	if backupfmt.DestinationIDOf(first.Item.ItemID()) != destID {
		return &LostError{msg: "backup destination log item 1 changed to another log"}
	}
	if lastItemIndex == 1 {
		if first.Item.ItemID() != lastItemID {
			return &LostError{msg: "backup destination log item 1 changed"}
		}
		return nil
	}
	thereOpt, err := ReadItem(ctx, store, destID, lastItemIndex)
	if err != nil {
		return err
	}
	there, ok := thereOpt.Get()
	if !ok {
		return &LostError{msg: fmt.Sprintf("backup destination is missing log item %d", lastItemIndex)}
	}
	if there.Item.ItemID() != lastItemID {
		return &LostError{msg: fmt.Sprintf("backup destination log item %d changed", lastItemIndex)}
	}
	return nil
}

// CheckTakeoverCommit1 verifies that commit 1 of the draft history exists and
// matches commit1ID.
func CheckTakeoverCommit1(
	ctx context.Context,
	store objstore.Reader,
	destID backupfmt.DestinationID,
	hist backupfmt.HistoryRef,
	commit1ID backupfmt.CommitID,
) error {
	cOpt, err := ReadCommit(ctx, store, destID, hist, 1)
	if err != nil {
		return err
	}
	c, ok := cOpt.Get()
	if !ok {
		return &LostError{msg: "backup destination is missing commit 1 of the takeover draft"}
	}
	if c.ID != commit1ID {
		return fmt.Errorf("backup destination commit 1 of the takeover draft has ID %s, want %s", c.ID, commit1ID)
	}
	return nil
}

// SettleAsked reads the switch item index and every item after it, running
// CheckTakeoverAnchor after every read before trusting any outcome.
func SettleAsked(
	ctx context.Context,
	store objstore.Reader,
	draft backupfmt.TakeoverDraft,
	ownStart backupfmt.StartItem,
) TakeoverOutcome {
	checkAnchor := func() (TakeoverOutcome, bool) {
		if err := CheckTakeoverAnchor(ctx, store, draft.DestinationID, draft.LastItemIndex, draft.LastItemID); err != nil {
			_, isLost := errors.AsType[*LostError](err)
			return OutcomeUndecided{Err: err, DestinationLost: isLost}, false
		}
		return nil, true
	}
	nextIdx := draft.LastItemIndex + 1
	itemOpt, err := ReadItem(ctx, store, draft.DestinationID, nextIdx)
	if err != nil {
		return OutcomeUndecided{Err: err}
	}
	if fail, ok := checkAnchor(); !ok {
		return fail
	}
	first, exists := itemOpt.Get()
	if !exists {
		return OutcomeFree{}
	}
	ownDBID := draft.Summary.DatabaseID
	scanLost := func(startAt backupfmt.LogIndex, seed opt.Val[ids.HistoryNumber]) TakeoverOutcome {
		best := seed
		for idx := startAt; ; idx++ {
			moreOpt, rerr := ReadItem(ctx, store, draft.DestinationID, idx)
			if rerr != nil {
				break
			}
			if _, ok := checkAnchor(); !ok {
				break
			}
			more, ok := moreOpt.Get()
			if !ok {
				break
			}
			id := more.Item.ItemIdentity()
			if id.DatabaseID() != ownDBID {
				break
			}
			if _, isStart := more.Item.(backupfmt.StartItem); isStart {
				best = opt.Some(id.Number())
			}
		}
		return OutcomeLost{ByHistory: best}
	}

	if st, isStart := first.Item.(backupfmt.StartItem); isStart && st.ID != ownStart.ID {
		var seed opt.Val[ids.HistoryNumber]
		if st.Identity.DatabaseID() == ownDBID {
			seed = opt.Some(st.Identity.Number())
		}
		return scanLost(nextIdx+1, seed)
	}

	sawOwnStart := false
	if st, isStart := first.Item.(backupfmt.StartItem); isStart && st.ID == ownStart.ID {
		sawOwnStart = true
	} else if _, isClose := first.Item.(backupfmt.CloseItem); !isClose {
		return OutcomeUndecided{Err: fmt.Errorf("log item %d has unexpected type %T", nextIdx, first.Item)}
	}

	for idx := nextIdx + 1; ; idx++ {
		moreOpt, rerr := ReadItem(ctx, store, draft.DestinationID, idx)
		if rerr != nil {
			return OutcomeUndecided{Err: rerr}
		}
		if fail, ok := checkAnchor(); !ok {
			return fail
		}
		more, ok := moreOpt.Get()
		if !ok {
			break
		}
		if st, isStart := more.Item.(backupfmt.StartItem); isStart {
			var seed opt.Val[ids.HistoryNumber]
			if st.Identity.DatabaseID() == ownDBID {
				seed = opt.Some(st.Identity.Number())
			}
			return scanLost(idx+1, seed)
		}
	}
	if sawOwnStart {
		return OutcomeWon{Identity: ownStart.Identity}
	}
	return OutcomeClosed{}
}

// CheckWon checks whether a won takeover's own start is still present at its
// destination and whether any later start superseded it.
func CheckWon(ctx context.Context, store objstore.Reader, won backupfmt.TakeoverWon, ownStart backupfmt.StartItem) TakeoverOutcome {
	firstOpt, err := ReadFirstItem(ctx, store)
	if err != nil {
		return OutcomeUndecided{Err: err}
	}
	first, ok := firstOpt.Get()
	if !ok || backupfmt.DestinationIDOf(first.Item.ItemID()) != won.Draft.DestinationID {
		return OutcomeUndecided{Err: errors.New("backup destination does not hold the log of this won takeover"), DestinationLost: !ok}
	}
	nextIdx := won.Draft.LastItemIndex + 1
	itemOpt, err := ReadItem(ctx, store, won.Draft.DestinationID, nextIdx)
	if err != nil {
		return OutcomeUndecided{Err: err}
	}
	item, ok := itemOpt.Get()
	if !ok || item.Item.ItemID() != ownStart.ID {
		return OutcomeUndecided{Err: fmt.Errorf("backup destination does not hold this takeover's start item at index %d", nextIdx)}
	}
	ownDBID := won.Identity.DatabaseID()
	var newer opt.Val[ids.HistoryNumber]
	sawLaterStart := false
	for idx := nextIdx + 1; ; idx++ {
		moreOpt, rerr := ReadItem(ctx, store, won.Draft.DestinationID, idx)
		if rerr != nil {
			if sawLaterStart {
				break
			}
			return OutcomeUndecided{Err: rerr}
		}
		more, ok := moreOpt.Get()
		if !ok {
			break
		}
		if _, isStart := more.Item.(backupfmt.StartItem); isStart {
			sawLaterStart = true
			if id := more.Item.ItemIdentity(); id.DatabaseID() == ownDBID {
				newer = opt.Some(id.Number())
			}
		}
	}
	if sawLaterStart {
		return OutcomeLost{ByHistory: newer}
	}
	return OutcomeWon{Identity: won.Identity}
}

func markSupersededRecord(records *RecordStore, own ids.DatabaseHistory, by ids.HistoryNumber) error {
	mark := backupfmt.SupersededMark{Identity: own, ByHistory: by}
	err := records.Update(func(rec *backupfmt.BackupRecord) error {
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

// MarkSuperseded persists a superseded mark for own without changing the
// takeover state.
func MarkSuperseded(records *RecordStore, own ids.DatabaseHistory, by ids.HistoryNumber) error {
	return markSupersededRecord(records, own, by)
}

// BeginTakeoverSending persists TakeoverSending for draft without changing
// Histories, Source, or Superseded.
func BeginTakeoverSending(records *RecordStore, draft backupfmt.TakeoverDraft) error {
	return records.Update(func(rec *backupfmt.BackupRecord) error {
		rec.Takeover = backupfmt.TakeoverSending{Draft: draft}
		return nil
	})
}

// RevertTakeoverSending transitions TakeoverSending back to TakeoverNone. It
// refuses to clear TakeoverAsked or TakeoverWon.
func RevertTakeoverSending(records *RecordStore) error {
	err := records.Update(func(rec *backupfmt.BackupRecord) error {
		switch rec.Takeover.(type) {
		case backupfmt.TakeoverSending:
			rec.Takeover = backupfmt.TakeoverNone{}
			return nil
		case backupfmt.TakeoverNone, nil:
			return errMarkUnchanged
		default:
			return fmt.Errorf("cannot revert takeover from state %T", rec.Takeover)
		}
	})
	if errors.Is(err, errMarkUnchanged) {
		return nil
	}
	return err
}

// SaveTakeoverAsked persists TakeoverAsked with the commit-1 ID and switch
// item envelope bytes. This is the point of no return.
func SaveTakeoverAsked(records *RecordStore, draft backupfmt.TakeoverDraft, commit1ID backupfmt.CommitID, startBytes []byte) error {
	return records.Update(func(rec *backupfmt.BackupRecord) error {
		rec.Takeover = backupfmt.TakeoverAsked{
			Draft:      draft,
			Commit1ID:  commit1ID,
			StartBytes: startBytes,
		}
		return nil
	})
}

// SaveTakeoverWon persists TakeoverWon from an asked takeover.
func SaveTakeoverWon(records *RecordStore, won backupfmt.TakeoverWon) error {
	return records.Update(func(rec *backupfmt.BackupRecord) error {
		rec.Takeover = won
		return nil
	})
}

// SaveTakeoverLost atomically clears the takeover state to TakeoverNone and,
// when writeMark is true and byHistory is set, writes the superseded mark for
// localIdentity.
func SaveTakeoverLost(records *RecordStore, localIdentity ids.DatabaseHistory, byHistory opt.Val[ids.HistoryNumber], writeMark bool) error {
	return records.Update(func(rec *backupfmt.BackupRecord) error {
		rec.Takeover = backupfmt.TakeoverNone{}
		if writeMark {
			if by, ok := byHistory.Get(); ok {
				rec.Superseded = opt.Some(backupfmt.SupersededMark{Identity: localIdentity, ByHistory: by})
			}
		}
		return nil
	})
}

// SaveTakeoverClosed clears TakeoverAsked back to TakeoverNone after a Close
// item decided the switch index with no later start item.
func SaveTakeoverClosed(records *RecordStore) error {
	return records.Update(func(rec *backupfmt.BackupRecord) error {
		rec.Takeover = backupfmt.TakeoverNone{}
		return nil
	})
}

// FinishTakeover atomically promotes a TakeoverWon draft to Histories[0],
// clears Takeover to TakeoverNone, removes Source, drops any superseded mark
// belonging to another identity, and drops any open-start-only history entry
// belonging to another identity.
func FinishTakeover(records *RecordStore) error {
	return records.Update(func(rec *backupfmt.BackupRecord) error {
		won, ok := rec.Takeover.(backupfmt.TakeoverWon)
		if !ok {
			return fmt.Errorf("finish takeover: record takeover state is %T, want TakeoverWon", rec.Takeover)
		}
		_, payload, err := backupfmt.DecodeEnvelope(won.StartBytes)
		if err != nil {
			return fmt.Errorf("finish takeover: decode start envelope: %w", err)
		}
		item, err := backupfmt.DecodeLogItem(payload)
		if err != nil {
			return fmt.Errorf("finish takeover: decode start item: %w", err)
		}
		kl := backupfmt.KnownLog{
			DestinationID: won.Draft.DestinationID,
			LastItem: backupfmt.KnownItem{
				Index: won.Draft.LastItemIndex + 1,
				Item:  item,
			},
			LastCommit: opt.Some(backupfmt.CommitRef{
				Seq: 1,
				ID:  won.Commit1ID,
			}),
		}
		entry := backupfmt.LocalHistory{
			URL:   won.Draft.URL,
			State: kl,
		}
		rec.Histories = removeOpenStartsForOtherIdentity(rec.Histories, won.Identity)
		placeKnownLog(rec, entry, kl)
		rec.Takeover = backupfmt.TakeoverNone{}
		rec.Source = opt.None[backupfmt.BackupSource]()
		if sup, hasSup := rec.Superseded.Get(); hasSup && sup.Identity != won.Identity {
			rec.Superseded = opt.None[backupfmt.SupersededMark]()
		}
		return nil
	})
}

// UnfinishedTakeoverError reports that a data directory is in sending or asked
// takeover state and cannot be opened for normal serving or admin token rotation.
type UnfinishedTakeoverError struct {
	Asked   bool
	Name    string
	URL     string
	DataDir string
}

func (e *UnfinishedTakeoverError) Error() string {
	if e.Asked {
		return fmt.Sprintf("this data directory may have sent the switch of backup destination %q, and does not know the result; the takeover cannot be undone any more To finish it, without another question: osmia takeover --to %s --data-dir %s",
			e.Name, ShellQuote(e.URL), ShellQuote(e.DataDir))
	}
	return fmt.Sprintf("this data directory is in an unfinished takeover of backup destination %q, which has not switched it To undo it, or to begin again: osmia takeover --to %s --data-dir %s",
		e.Name, ShellQuote(e.URL), ShellQuote(e.DataDir))
}

// CheckRecordForOpen refuses to open a data directory whose takeover state is
// sending or asked, formatting the exact recovery command using urlOfName and
// dataDir.
func CheckRecordForOpen(records *RecordStore, dataDir string, urlOfName func(string) (string, bool)) error {
	rec, err := records.Get()
	if err != nil {
		return err
	}
	switch st := rec.Takeover.(type) {
	case backupfmt.TakeoverNone, nil, backupfmt.TakeoverWon:
		return nil
	case backupfmt.TakeoverSending:
		rawURL := st.Draft.URL
		if u, ok := urlOfName(st.Draft.URL); ok {
			rawURL = u
		}
		return &UnfinishedTakeoverError{Asked: false, Name: st.Draft.URL, URL: rawURL, DataDir: dataDir}
	case backupfmt.TakeoverAsked:
		rawURL := st.Draft.URL
		if u, ok := urlOfName(st.Draft.URL); ok {
			rawURL = u
		}
		return &UnfinishedTakeoverError{Asked: true, Name: st.Draft.URL, URL: rawURL, DataDir: dataDir}
	default:
		return fmt.Errorf("unknown takeover state %T", rec.Takeover)
	}
}

// ShellQuote single-quotes s for POSIX shells.
func ShellQuote(s string) string {
	var b []byte
	b = append(b, '\'')
	for i := range len(s) {
		if s[i] == '\'' {
			b = append(b, '\'', '\\', '\'', '\'')
		} else {
			b = append(b, s[i])
		}
	}
	b = append(b, '\'')
	return string(b)
}
