package backup

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"time"

	"github.com/osmiadb/osmia/internal/backup/internal/ledger"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// ErrTakeoverCanceled reports that the operator declined the confirmation
// prompt or sent a stop signal before the switch was committed locally.
var ErrTakeoverCanceled = errors.New("takeover canceled")

const localChangeTimeFormat = "2006-01-02T15:04:05.000Z"

// LocalChangesError reports that a restored data directory was changed by a
// client after the restore and --allow-local-changes was not passed.
type LocalChangesError struct {
	DataDir        string
	DestinationURL string
	FirstChange    time.Time
}

func (e *LocalChangesError) Error() string {
	return fmt.Sprintf("data directory %q was changed by a client after the restore (first change at %s)\n  To take over with these changes:\n    osmia takeover --to %s --data-dir %s --allow-local-changes\n  To take over without them, restore again into a new directory.",
		e.DataDir, e.FirstChange.UTC().Format(localChangeTimeFormat), ledger.ShellQuote(e.DestinationURL), ledger.ShellQuote(e.DataDir))
}

// UnfinishedTakeoverError reports a sending or asked takeover blocking open.
type UnfinishedTakeoverError = ledger.UnfinishedTakeoverError

// CheckRecordForOpen refuses to open a data directory whose takeover state is
// sending or asked.
func CheckRecordForOpen(records *RecordStore, dataDir string) error {
	return ledger.CheckRecordForOpen(records, dataDir, objstore.URLOfName)
}

// FinishTakeover atomically promotes a TakeoverWon draft to Histories[0],
// clears Takeover to TakeoverNone, removes Source, drops any superseded mark
// belonging to another identity, and drops any open-start-only history entry
// belonging to another identity.
func FinishTakeover(records *RecordStore) error {
	return ledger.FinishTakeover(records)
}

// RevertTakeoverSending transitions TakeoverSending back to TakeoverNone. It
// refuses to clear TakeoverAsked or TakeoverWon.
func RevertTakeoverSending(records *RecordStore) error {
	return ledger.RevertTakeoverSending(records)
}

// IsTakeoverSending reports whether records currently holds a TakeoverSending
// state.
func IsTakeoverSending(records *RecordStore) (bool, error) {
	rec, err := records.Get()
	if err != nil {
		return false, err
	}
	_, isSending := rec.Takeover.(backupfmt.TakeoverSending)
	return isSending, nil
}

// PendingWonTakeover carries the identity and provenance needed by the first
// server start after a winning takeover.
type PendingWonTakeover struct {
	Identity ids.DatabaseHistory
	Restored bool
}

// LoadWonTakeover returns the pending TakeoverWon state from records, if any.
func LoadWonTakeover(records *RecordStore) (opt.Val[PendingWonTakeover], error) {
	rec, err := records.Get()
	if err != nil {
		return opt.None[PendingWonTakeover](), err
	}
	won, isWon := rec.Takeover.(backupfmt.TakeoverWon)
	if !isWon {
		return opt.None[PendingWonTakeover](), nil
	}
	return opt.Some(PendingWonTakeover{
		Identity: won.Identity,
		Restored: won.Restored,
	}), nil
}

// TakeoverHost supplies the stopped-node operations needed by Takeover.
type TakeoverHost interface {
	// LocalIdentity returns the DatabaseHistory currently stored in Meta.
	LocalIdentity(ctx context.Context) (ids.DatabaseHistory, error)
	// LocalStateUpTo returns the latest applied entry time across all shards.
	LocalStateUpTo() time.Time
	ShardIDs() []ids.ShardID
	ShardMapEpoch() (ids.ShardMapEpoch, error)
	// PrepareCheckpoint flushes uncheckpointed entries of shardID without
	// triggering compaction or releasing WAL. Never called during --dry-run.
	PrepareCheckpoint(ctx context.Context, shardID ids.ShardID) error
	HoldShardCheckpoint(ctx context.Context, shardID ids.ShardID) (HeldCheckpoint, error)
	// EstimateShardFiles inspects shardID's durable checkpoint files read-only
	// without flushing or modifying the data directory. Used during planning
	// and --dry-run when a shard has uncheckpointed entries.
	EstimateShardFiles(ctx context.Context, shardID ids.ShardID) ([]CheckpointFile, map[string]statemachine.FileSums, error)
	AdvanceWatermarkFloor(t time.Time) error
}

// TakeoverNoCutReason explains why a takeover has no parent cut.
type TakeoverNoCutReason uint8

const (
	TakeoverNoCutClosed TakeoverNoCutReason = iota + 1
	TakeoverNoCutNoCommit
)

// TakeoverParent is the sealed parent of the new history: TakeoverParentCut or
// TakeoverNoParent.
//
//sumtype:decl
type TakeoverParent interface {
	isTakeoverParent()
}

// TakeoverParentCut is the history and time that the new history continues
// from. Restorable is false when the cut lies inside an unrestorable range.
type TakeoverParentCut struct {
	HistoryNumber ids.HistoryNumber
	CutTime       time.Time
	Restorable    bool
}

// TakeoverNoParent reports that the new history has no parent, and why.
type TakeoverNoParent struct {
	Reason TakeoverNoCutReason
}

func (TakeoverParentCut) isTakeoverParent() {}
func (TakeoverNoParent) isTakeoverParent()  {}

func toPublicParent(p backupfmt.TakeoverParent) TakeoverParent {
	switch p := p.(type) {
	case backupfmt.TakeoverParentCut:
		return TakeoverParentCut{
			HistoryNumber: p.HistoryNumber,
			CutTime:       time.Unix(0, int64(p.CutTime)).UTC(),
			Restorable:    p.Restorable,
		}
	case backupfmt.TakeoverNoParent:
		return TakeoverNoParent{Reason: toPublicNoCutReason(p.Reason)}
	default:
		panic(fmt.Sprintf("unknown takeover parent %T", p))
	}
}

func toPublicNoCutReason(r backupfmt.TakeoverNoCutReason) TakeoverNoCutReason {
	switch r {
	case backupfmt.TakeoverNoCutClosed:
		return TakeoverNoCutClosed
	case backupfmt.TakeoverNoCutNoCommit:
		return TakeoverNoCutNoCommit
	default:
		panic(fmt.Sprintf("unknown takeover no-cut reason %d", r))
	}
}

// AskedOutcome reports what --dry-run observed at the switch item index of an
// asked takeover.
type AskedOutcome uint8

const (
	AskedFree AskedOutcome = iota + 1
	AskedOwn
	AskedClosed
	AskedLost
	AskedUnknown
	// AskedNotChecked means the run failed before it asked the destination.
	AskedNotChecked
)

// WonOutcome reports what checking a won takeover observed at the destination.
type WonOutcome uint8

const (
	WonOwn WonOutcome = iota + 1
	WonLost
	WonUnconfirmed
	// WonNotChecked means the run failed before it asked the destination.
	WonNotChecked
)

// TakeoverRunState is the sealed record takeover state observed by --dry-run
// or a resumed takeover invocation.
//
//sumtype:decl
type TakeoverRunState interface {
	isTakeoverRunState()
}

// TakeoverRunNone reports that no takeover is in progress.
type TakeoverRunNone struct{}

// TakeoverRunSending reports that the record holds a sending takeover.
type TakeoverRunSending struct{}

// TakeoverRunAsked reports that the record holds an asked takeover together
// with the outcome observed at the destination.
type TakeoverRunAsked struct {
	Outcome AskedOutcome
}

// TakeoverRunWon reports that the record holds a won takeover together with
// the outcome of checking the destination.
type TakeoverRunWon struct {
	Outcome WonOutcome
}

func (TakeoverRunNone) isTakeoverRunState()    {}
func (TakeoverRunSending) isTakeoverRunState() {}
func (TakeoverRunAsked) isTakeoverRunState()   {}
func (TakeoverRunWon) isTakeoverRunState()     {}

// TakeoverSourceKind identifies whether a takeover runs on a restored or
// existing data directory.
type TakeoverSourceKind uint8

const (
	TakeoverSourceRestored TakeoverSourceKind = iota + 1
	TakeoverSourceExisting
)

// TakeoverSummary holds the display and JSON output fields of a takeover
// without exposing backupfmt types outside internal/backup.
type TakeoverSummary struct {
	DatabaseID            ids.DatabaseID
	PreviousHistoryNumber ids.HistoryNumber
	HistoryNumber         ids.HistoryNumber
	HistoryID             opt.Val[ids.HistoryID]
	Parent                TakeoverParent
	SourceKind            TakeoverSourceKind
	ShardCount            uint64
	DiscardedFrom         opt.Val[time.Time]
	DiscardedTo           opt.Val[time.Time]
	UploadedBytes         uint64
	ReusedBytes           uint64
}

func toPublicSummary(s backupfmt.TakeoverSummary, hasHistoryID bool) TakeoverSummary {
	kind := TakeoverSourceExisting
	if s.SourceKind == backupfmt.TakeoverSourceRestored {
		kind = TakeoverSourceRestored
	}
	var histID opt.Val[ids.HistoryID]
	if hasHistoryID {
		histID = opt.Some(s.HistoryID)
	}
	var discFrom, discTo opt.Val[time.Time]
	if t, ok := s.DiscardedFrom.Get(); ok {
		discFrom = opt.Some(time.Unix(0, int64(t)).UTC())
	}
	if t, ok := s.DiscardedTo.Get(); ok {
		discTo = opt.Some(time.Unix(0, int64(t)).UTC())
	}
	return TakeoverSummary{
		DatabaseID:            s.DatabaseID,
		PreviousHistoryNumber: s.PreviousHistoryNumber,
		HistoryNumber:         s.HistoryNumber,
		HistoryID:             histID,
		Parent:                toPublicParent(s.Parent),
		SourceKind:            kind,
		ShardCount:            s.ShardCount,
		DiscardedFrom:         discFrom,
		DiscardedTo:           discTo,
		UploadedBytes:         s.UploadedBytes,
		ReusedBytes:           s.ReusedBytes,
	}
}

// TakeoverPlan carries everything displayed on both the confirmation prompt and
// --dry-run output.
type TakeoverPlan struct {
	Summary          TakeoverSummary
	LocalStateUpTo   opt.Val[time.Time]
	LocalHistoryNum  ids.HistoryNumber
	FirstLocalChange opt.Val[time.Time]
	RunState         TakeoverRunState
	DestinationURL   string
	DataDir          string
}

// TakeoverOptions configures Takeover.
type TakeoverOptions struct {
	Store             objstore.Store
	DestinationName   string
	DestinationURL    string
	DataDir           string
	Records           *RecordStore
	Host              TakeoverHost
	Clock             clock.Clock
	ExpectedHistory   opt.Val[ids.HistoryNumber]
	AllowLocalChanges bool
	DryRun            bool
	Yes               bool
	// Confirm displays plan and reports whether the operator accepted. When nil
	// and Yes is false (and DryRun is false), Takeover fails.
	Confirm func(plan TakeoverPlan) (bool, error)
	// OnUploadProgress reports shard base upload progress during step 4.
	OnUploadProgress func(uploadedBytes, totalBytes uint64, shardsDone, totalShards int, historyNumber ids.HistoryNumber)
	// OnSwitchStart is called immediately before creating log/<i+1>-<destID>.
	OnSwitchStart func()
	// OnSwitchDone is paired with OnSwitchStart and reports whether the switch
	// won (true) or ended without winning (false). It is never called when
	// OnSwitchStart did not fire.
	OnSwitchDone func(won bool)
	// OnRetry is called when a Close item decides the switch index and the
	// command begins again without re-asking.
	OnRetry func(tryNum int, at time.Time)
	// OnCutClosed is called when a retry discovers that the parent cut moved
	// behind the log floor and proceeds without a parent history.
	OnCutClosed func()
	// Hook fires at test-only fault points (nil in production).
	Hook func(stage TakeoverHookStage)
}

// TakeoverHookStage identifies synchronization and crash-injection points inside
// Takeover.
type TakeoverHookStage uint8

const (
	TakeoverHookAfterSendingSaved TakeoverHookStage = iota + 1
	TakeoverHookAfterProbe
	TakeoverHookAfterCommit1Uploaded
	TakeoverHookAfterAskedSaved
	TakeoverHookBeforeSwitchCreate
	TakeoverHookAfterSwitchCreate
	TakeoverHookAfterClosedSaved
	TakeoverHookBeforeLostSaved
)

func (o TakeoverOptions) fireHook(stage TakeoverHookStage) {
	if o.Hook != nil {
		o.Hook(stage)
	}
}

// TakeoverResult summarizes the completed takeover or --dry-run inspection.
type TakeoverResult struct {
	Plan   TakeoverPlan
	DryRun bool
}

// Takeover executes the 7-step takeover protocol against opts.Store and
// opts.Records while the caller holds the data directory lock.
func Takeover(ctx context.Context, opts TakeoverOptions) (TakeoverResult, error) {
	if opts.Store == nil {
		return TakeoverResult{}, errors.New("takeover: store is nil")
	}
	if opts.DestinationName == "" {
		return TakeoverResult{}, errors.New("takeover: destination name is empty")
	}
	if opts.Records == nil {
		return TakeoverResult{}, errors.New("takeover: records store is nil")
	}
	if opts.Host == nil {
		return TakeoverResult{}, errors.New("takeover: host is nil")
	}
	if opts.Clock == nil {
		opts.Clock = clock.Real{}
	}
	rec, err := opts.Records.Get()
	if err != nil {
		return TakeoverResult{}, err
	}
	firstChange := firstLocalChangeOpt(rec)
	switch st := rec.Takeover.(type) {
	case backupfmt.TakeoverAsked:
		return resumeAsked(ctx, opts, st, firstChange, 1, false)
	case backupfmt.TakeoverWon:
		return checkWonTakeover(ctx, opts, st, firstChange)
	case backupfmt.TakeoverSending:
		if t, hasChange := firstChange.Get(); hasChange && !opts.AllowLocalChanges {
			runState := TakeoverRunState(TakeoverRunSending{})
			if !opts.DryRun {
				if err := ledger.RevertTakeoverSending(opts.Records); err != nil {
					return TakeoverResult{}, err
				}
				runState = TakeoverRunNone{}
			}
			return TakeoverResult{
				Plan:   draftPlan(opts, st.Draft.Summary, firstChange, runState),
				DryRun: opts.DryRun,
			}, &LocalChangesError{
				DataDir:        opts.DataDir,
				DestinationURL: opts.DestinationURL,
				FirstChange:    t,
			}
		}
		if opts.DryRun {
			return runFreshTakeover(ctx, opts, firstChange, TakeoverRunSending{})
		}
		if err := ledger.RevertTakeoverSending(opts.Records); err != nil {
			return TakeoverResult{}, err
		}
		return runFreshTakeover(ctx, opts, firstChange, TakeoverRunNone{})
	case backupfmt.TakeoverNone, nil:
		if t, hasChange := firstChange.Get(); hasChange && !opts.AllowLocalChanges {
			return TakeoverResult{
				Plan: TakeoverPlan{
					FirstLocalChange: firstChange,
					RunState:         TakeoverRunNone{},
					DestinationURL:   opts.DestinationURL,
					DataDir:          opts.DataDir,
				},
				DryRun: opts.DryRun,
			}, &LocalChangesError{
				DataDir:        opts.DataDir,
				DestinationURL: opts.DestinationURL,
				FirstChange:    t,
			}
		}
		return runFreshTakeover(ctx, opts, firstChange, TakeoverRunNone{})
	default:
		return TakeoverResult{}, fmt.Errorf("takeover: unknown state %T", rec.Takeover)
	}
}

func firstLocalChangeOpt(rec backupfmt.BackupRecord) opt.Val[time.Time] {
	src, hasSrc := rec.Source.Get()
	if !hasSrc {
		return opt.None[time.Time]()
	}
	t, hasMark := src.FirstLocalChange.Get()
	if !hasMark {
		return opt.None[time.Time]()
	}
	return opt.Some(time.Unix(0, int64(t)).UTC())
}

func checkExpectedHistory(expected opt.Val[ids.HistoryNumber], actual ids.HistoryNumber) error {
	want, ok := expected.Get()
	if !ok || want == actual {
		return nil
	}
	return fmt.Errorf("expected history %d, but current history is %d", want, actual)
}

func localStateUpToOpt(host TakeoverHost) opt.Val[time.Time] {
	if lt := host.LocalStateUpTo(); !lt.IsZero() {
		return opt.Some(lt.UTC())
	}
	return opt.None[time.Time]()
}

func draftPlan(opts TakeoverOptions, summary backupfmt.TakeoverSummary, firstChange opt.Val[time.Time], runState TakeoverRunState) TakeoverPlan {
	return TakeoverPlan{
		Summary:          toPublicSummary(summary, true),
		LocalStateUpTo:   localStateUpToOpt(opts.Host),
		LocalHistoryNum:  summary.PreviousHistoryNumber,
		FirstLocalChange: firstChange,
		RunState:         runState,
		DestinationURL:   opts.DestinationURL,
		DataDir:          opts.DataDir,
	}
}

func checkWonTakeover(ctx context.Context, opts TakeoverOptions, won backupfmt.TakeoverWon, firstChange opt.Val[time.Time]) (TakeoverResult, error) {
	res := TakeoverResult{
		Plan:   draftPlan(opts, won.Draft.Summary, firstChange, TakeoverRunWon{Outcome: WonNotChecked}),
		DryRun: opts.DryRun,
	}
	if err := checkExpectedHistory(opts.ExpectedHistory, won.Draft.Summary.PreviousHistoryNumber); err != nil {
		return res, err
	}
	ownStart, err := decodeStartEnvelope(won.StartBytes)
	if err != nil {
		return res, fmt.Errorf("takeover: decode won start item: %w", err)
	}
	switch out := ledger.CheckWon(ctx, opts.Store, won, ownStart).(type) {
	case ledger.OutcomeWon:
		res.Plan.RunState = TakeoverRunWon{Outcome: WonOwn}
		return res, nil
	case ledger.OutcomeLost:
		res.Plan.RunState = TakeoverRunWon{Outcome: WonLost}
		if !opts.DryRun {
			if by, ok := out.ByHistory.Get(); ok {
				if merr := ledger.MarkSuperseded(opts.Records, won.Identity, by); merr != nil {
					return res, merr
				}
			}
		}
		return res, fmt.Errorf("takeover already won earlier, but another data directory later started a newer history")
	case ledger.OutcomeUndecided:
		res.Plan.RunState = TakeoverRunWon{Outcome: WonUnconfirmed}
		return res, fmt.Errorf("takeover state is won, but the own start could not be confirmed at the destination: %w", out.Err)
	default:
		return res, fmt.Errorf("takeover: unexpected won check outcome %T", out)
	}
}

func newSwitchGuard(opts TakeoverOptions) (start func(), finish func(won bool)) {
	started := false
	start = func() {
		started = true
		if opts.OnSwitchStart != nil {
			opts.OnSwitchStart()
		}
	}
	finish = func(won bool) {
		if !started {
			return
		}
		started = false
		if opts.OnSwitchDone != nil {
			opts.OnSwitchDone(won)
		}
	}
	return start, finish
}

func resumeAsked(ctx context.Context, opts TakeoverOptions, asked backupfmt.TakeoverAsked, firstChange opt.Val[time.Time], tryNum int, prevHadCut bool) (TakeoverResult, error) {
	baseRes := TakeoverResult{
		Plan:   draftPlan(opts, asked.Draft.Summary, firstChange, TakeoverRunAsked{Outcome: AskedNotChecked}),
		DryRun: opts.DryRun,
	}
	if opts.DestinationName != asked.Draft.URL {
		return baseRes, fmt.Errorf("takeover is waiting for the result at destination %q, not %q; rerun with the same --to destination", asked.Draft.URL, opts.DestinationName)
	}
	if err := checkExpectedHistory(opts.ExpectedHistory, asked.Draft.Summary.PreviousHistoryNumber); err != nil {
		return baseRes, err
	}
	ownStart, err := decodeStartEnvelope(asked.StartBytes)
	if err != nil {
		return baseRes, fmt.Errorf("takeover: decode asked start item: %w", err)
	}
	if err := ledger.CheckTakeoverAnchor(ctx, opts.Store, asked.Draft.DestinationID, asked.Draft.LastItemIndex, asked.Draft.LastItemID); err != nil {
		return baseRes, askedAnchorError(opts.DataDir, err)
	}

	outcome := ledger.SettleAsked(ctx, opts.Store, asked.Draft, ownStart)
	if opts.DryRun {
		res := baseRes
		switch out := outcome.(type) {
		case ledger.OutcomeWon:
			res.Plan.RunState = TakeoverRunAsked{Outcome: AskedOwn}
			return res, nil
		case ledger.OutcomeLost:
			res.Plan.RunState = TakeoverRunAsked{Outcome: AskedLost}
			return res, fmt.Errorf("takeover lost: another start took the switch number or a later number")
		case ledger.OutcomeClosed:
			res.Plan.RunState = TakeoverRunAsked{Outcome: AskedClosed}
			return res, nil
		case ledger.OutcomeFree:
			res.Plan.RunState = TakeoverRunAsked{Outcome: AskedFree}
			return res, nil
		case ledger.OutcomeUndecided:
			res.Plan.RunState = TakeoverRunAsked{Outcome: AskedUnknown}
			if out.DestinationLost {
				return res, askedAnchorError(opts.DataDir, out.Err)
			}
			return res, out.Err
		default:
			return res, fmt.Errorf("takeover: unexpected settle outcome %T", outcome)
		}
	}

	startSwitch, finishSwitch := newSwitchGuard(opts)
	// If the switch number is still free, verify commit 1 exists with the
	// expected ID and re-check Step 5 before resending the switch item.
	if _, isFree := outcome.(ledger.OutcomeFree); isFree {
		if err := ledger.CheckTakeoverCommit1(ctx, opts.Store, asked.Draft.DestinationID, ownStart.Current, asked.Commit1ID); err != nil {
			return baseRes, fmt.Errorf("takeover draft commit 1 is unavailable; staying in asked state: %w", err)
		}
		if err := ledger.CheckTakeoverAnchor(ctx, opts.Store, asked.Draft.DestinationID, asked.Draft.LastItemIndex, asked.Draft.LastItemID); err != nil {
			return baseRes, askedAnchorError(opts.DataDir, err)
		}
		itemKey, err := backupfmt.ItemKey(ownStart.Current.Index, asked.Draft.DestinationID)
		if err != nil {
			return TakeoverResult{}, err
		}
		startSwitch()
		opts.fireHook(TakeoverHookBeforeSwitchCreate)
		sendErr := opts.Store.PutExclusiveOnce(ctx, itemKey, asked.StartBytes)
		opts.fireHook(TakeoverHookAfterSwitchCreate)
		outcome = ledger.SettleAsked(ctx, opts.Store, asked.Draft, ownStart)
		switch und2 := outcome.(type) {
		case ledger.OutcomeFree:
			finishSwitch(false)
			return TakeoverResult{}, errors.Join(sendErr, fmt.Errorf("log item %d is not present after send", ownStart.Current.Index))
		case ledger.OutcomeUndecided:
			finishSwitch(false)
			if und2.DestinationLost {
				return TakeoverResult{}, askedAnchorError(opts.DataDir, errors.Join(sendErr, und2.Err))
			}
			return TakeoverResult{}, errors.Join(sendErr, und2.Err)
		}
	}

	return finishAskedOutcome(ctx, opts, asked, ownStart, firstChange, outcome, tryNum, prevHadCut, finishSwitch)
}

func finishAskedOutcome(
	ctx context.Context,
	opts TakeoverOptions,
	asked backupfmt.TakeoverAsked,
	ownStart backupfmt.StartItem,
	firstChange opt.Val[time.Time],
	outcome ledger.TakeoverOutcome,
	tryNum int,
	prevHadCut bool,
	finishSwitch func(won bool),
) (TakeoverResult, error) {
	switch out := outcome.(type) {
	case ledger.OutcomeWon:
		won := backupfmt.TakeoverWon{
			Draft:      asked.Draft,
			Commit1ID:  asked.Commit1ID,
			StartBytes: asked.StartBytes,
			Identity:   ownStart.Identity,
			Restored:   asked.Draft.Summary.SourceKind == backupfmt.TakeoverSourceRestored,
		}
		if err := ledger.SaveTakeoverWon(opts.Records, won); err != nil {
			finishSwitch(false)
			return TakeoverResult{}, err
		}
		finishSwitch(true)
		plan := draftPlan(opts, asked.Draft.Summary, firstChange, TakeoverRunAsked{Outcome: AskedOwn})
		return TakeoverResult{Plan: plan}, nil

	case ledger.OutcomeLost:
		finishSwitch(false)
		opts.fireHook(TakeoverHookBeforeLostSaved)
		isExisting := asked.Draft.Summary.SourceKind == backupfmt.TakeoverSourceExisting
		var localID ids.DatabaseHistory
		if isExisting {
			var err error
			localID, err = opts.Host.LocalIdentity(ctx)
			if err != nil {
				return TakeoverResult{}, err
			}
		}
		if err := ledger.SaveTakeoverLost(opts.Records, localID, out.ByHistory, isExisting); err != nil {
			return TakeoverResult{}, err
		}
		if by, ok := out.ByHistory.Get(); ok {
			return TakeoverResult{}, fmt.Errorf("takeover lost: another data directory started history %d at the backup destination", by)
		}
		return TakeoverResult{}, errors.New("takeover lost: another start item appeared at the backup destination")

	case ledger.OutcomeClosed:
		finishSwitch(false)
		if err := ledger.SaveTakeoverClosed(opts.Records); err != nil {
			return TakeoverResult{}, err
		}
		opts.fireHook(TakeoverHookAfterClosedSaved)
		nextTry := tryNum + 1
		if opts.OnRetry != nil {
			opts.OnRetry(nextTry, opts.Clock.WallNow().Time())
		}
		_, hadCut := asked.Draft.Summary.Parent.(backupfmt.TakeoverParentCut)
		return runTakeoverLoop(ctx, opts, firstChange, TakeoverRunNone{}, nextTry, true, prevHadCut || hadCut)

	case ledger.OutcomeFree:
		finishSwitch(false)
		return TakeoverResult{}, fmt.Errorf("log item %d is not present yet", ownStart.Current.Index)

	case ledger.OutcomeUndecided:
		finishSwitch(false)
		if out.DestinationLost {
			return TakeoverResult{}, askedAnchorError(opts.DataDir, out.Err)
		}
		return TakeoverResult{}, out.Err

	default:
		finishSwitch(false)
		return TakeoverResult{}, fmt.Errorf("takeover: unexpected outcome %T", outcome)
	}
}

func askedAnchorError(dataDir string, err error) error {
	if _, isLost := errors.AsType[*ledger.LostError](err); isLost {
		return fmt.Errorf("%w; if the destination lost its contents permanently, create a new database from this directory with: osmia clone --from %s", err, ledger.ShellQuote(dataDir))
	}
	return err
}

func runFreshTakeover(ctx context.Context, opts TakeoverOptions, firstChange opt.Val[time.Time], dryRunState TakeoverRunState) (TakeoverResult, error) {
	return runTakeoverLoop(ctx, opts, firstChange, dryRunState, 1, false, false)
}

func runTakeoverLoop(ctx context.Context, opts TakeoverOptions, firstChange opt.Val[time.Time], dryRunState TakeoverRunState, tryNum int, confirmed bool, prevHadCut bool) (TakeoverResult, error) {
	for {
		if err := ctx.Err(); err != nil {
			return TakeoverResult{}, ErrTakeoverCanceled
		}
		localID, err := opts.Host.LocalIdentity(ctx)
		if err != nil {
			return TakeoverResult{}, err
		}
		// Step 1: follow destination log and validate directory knows it.
		plan, err := ledger.TakeoverStep1(ctx, opts.Store, opts.Records, localID, opts.DryRun)
		if err != nil {
			return TakeoverResult{}, err
		}
		if err := checkExpectedHistory(opts.ExpectedHistory, plan.PreviousHistoryNumber); err != nil {
			return TakeoverResult{}, err
		}
		if _, noCut := plan.CutState.(ledger.TakeoverNoCut); noCut && prevHadCut && opts.OnCutClosed != nil {
			opts.OnCutClosed()
		}

		// Step 2: compute reuse & upload estimate, build summary, display & confirm.
		reuseByShard, err := loadCutReuseMap(ctx, opts.Store, plan)
		if err != nil {
			return TakeoverResult{}, err
		}
		shards := opts.Host.ShardIDs()
		uploadedEst, reusedEst, err := estimateTakeoverBytes(ctx, opts.Host, shards, reuseByShard)
		if err != nil {
			return TakeoverResult{}, err
		}
		var newHistID ids.HistoryID
		if !opts.DryRun {
			newHistID, err = ids.NewHistoryID(rand.Reader)
			if err != nil {
				return TakeoverResult{}, fmt.Errorf("takeover: generate history ID: %w", err)
			}
		}
		summary, err := buildTakeoverSummary(plan, newHistID, uint64(len(shards)), uploadedEst, reusedEst)
		if err != nil {
			return TakeoverResult{}, err
		}
		displayPlan := TakeoverPlan{
			Summary:          toPublicSummary(summary, !opts.DryRun),
			LocalStateUpTo:   localStateUpToOpt(opts.Host),
			LocalHistoryNum:  localID.Number(),
			FirstLocalChange: firstChange,
			RunState:         dryRunState,
			DestinationURL:   opts.DestinationURL,
			DataDir:          opts.DataDir,
		}
		if opts.DryRun {
			return TakeoverResult{Plan: displayPlan, DryRun: true}, nil
		}
		if !confirmed {
			if !opts.Yes {
				if opts.Confirm == nil {
					return TakeoverResult{}, errors.New("takeover requires confirmation or --yes")
				}
				ok, err := opts.Confirm(displayPlan)
				if err != nil {
					return TakeoverResult{}, err
				}
				if !ok {
					return TakeoverResult{}, ErrTakeoverCanceled
				}
			}
			confirmed = true
		}

		// Step 3: save "sending" (no file of the directory is cleaned after here).
		draft := backupfmt.TakeoverDraft{
			URL:           opts.DestinationName,
			DestinationID: plan.DestinationID,
			LastItemIndex: plan.LastItem.Index,
			LastItemID:    plan.LastItem.Item.ItemID(),
			HistoryID:     newHistID,
			Summary:       summary,
		}
		asked, err := executeSendingToAsked(ctx, opts, plan, draft, shards, reuseByShard, uploadedEst)
		if err != nil {
			return TakeoverResult{}, err
		}

		// Step 6 & 7: create log/<i+1>-<DestinationID> and settle outcome.
		ownStart, err := decodeStartEnvelope(asked.StartBytes)
		if err != nil {
			return TakeoverResult{}, err
		}
		itemKey, err := backupfmt.ItemKey(ownStart.Current.Index, draft.DestinationID)
		if err != nil {
			return TakeoverResult{}, err
		}
		startSwitch, finishSwitch := newSwitchGuard(opts)
		startSwitch()
		opts.fireHook(TakeoverHookBeforeSwitchCreate)
		sendErr := opts.Store.PutExclusiveOnce(ctx, itemKey, asked.StartBytes)
		opts.fireHook(TakeoverHookAfterSwitchCreate)
		outcome := ledger.SettleAsked(ctx, opts.Store, draft, ownStart)
		switch und := outcome.(type) {
		case ledger.OutcomeFree:
			finishSwitch(false)
			return TakeoverResult{}, errors.Join(sendErr, fmt.Errorf("log item %d is not present after send", ownStart.Current.Index))
		case ledger.OutcomeUndecided:
			finishSwitch(false)
			if und.DestinationLost {
				return TakeoverResult{}, askedAnchorError(opts.DataDir, errors.Join(sendErr, und.Err))
			}
			return TakeoverResult{}, errors.Join(sendErr, und.Err)
		case ledger.OutcomeClosed:
			finishSwitch(false)
			if err := ledger.SaveTakeoverClosed(opts.Records); err != nil {
				return TakeoverResult{}, err
			}
			opts.fireHook(TakeoverHookAfterClosedSaved)
			tryNum++
			_, prevHadCut = plan.CutState.(ledger.TakeoverWithCut)
			if opts.OnRetry != nil {
				opts.OnRetry(tryNum, opts.Clock.WallNow().Time())
			}
			continue
		}
		return finishAskedOutcome(ctx, opts, asked, ownStart, firstChange, outcome, tryNum, prevHadCut, finishSwitch)
	}
}

func executeSendingToAsked(
	ctx context.Context,
	opts TakeoverOptions,
	plan *ledger.TakeoverPlan,
	draft backupfmt.TakeoverDraft,
	shards []ids.ShardID,
	reuseByShard map[ids.ShardID]map[[32]byte]backupfmt.ObjectKey,
	uploadedEst uint64,
) (asked backupfmt.TakeoverAsked, retErr error) {
	if err := ledger.BeginTakeoverSending(opts.Records, draft); err != nil {
		return backupfmt.TakeoverAsked{}, err
	}
	askedSaved := false
	defer func() {
		if !askedSaved {
			retErr = errors.Join(retErr, ledger.RevertTakeoverSending(opts.Records))
		}
	}()
	opts.fireHook(TakeoverHookAfterSendingSaved)

	// Step 4: probe conditional create (#2518 Design 4), then upload bases + commit 1.
	if err := ledger.ProbeConditionalCreate(ctx, opts.Store); err != nil {
		return backupfmt.TakeoverAsked{}, err
	}
	opts.fireHook(TakeoverHookAfterProbe)

	newHist := backupfmt.HistoryRef{Index: plan.LastItem.Index + 1, ID: draft.HistoryID}
	commit1, commit1ID, uploadedBytes, reusedBytes, err := uploadInitialBaseAndCommit1(ctx, opts, plan, newHist, shards, reuseByShard, uploadedEst)
	if err != nil {
		return backupfmt.TakeoverAsked{}, err
	}
	draft.Summary.UploadedBytes = uploadedBytes
	draft.Summary.ReusedBytes = reusedBytes
	opts.fireHook(TakeoverHookAfterCommit1Uploaded)

	// Step 5: build start item after commit 1, verify log/1 and lastItem, save "asked".
	newIdentity, err := ids.NewDatabaseHistory(plan.DestinationDBID, plan.NewHistoryNumber, draft.HistoryID)
	if err != nil {
		return backupfmt.TakeoverAsked{}, err
	}
	startItemID, err := backupfmt.NewItemID(rand.Reader)
	if err != nil {
		return backupfmt.TakeoverAsked{}, fmt.Errorf("takeover: generate start item ID: %w", err)
	}
	startItem := backupfmt.StartItem{
		Version:   backupfmt.LogItemVersion,
		ID:        startItemID,
		WrittenAt: backupfmt.UnixNanos(opts.Clock.WallNow().Time().UnixNano()),
		Identity:  newIdentity,
		Current:   newHist,
	}
	if wc, hasCut := plan.CutState.(ledger.TakeoverWithCut); hasCut {
		startItem.Cut = opt.Some(wc.Cut)
		startItem.Floor = plan.LastItem.Item.ItemFloor()
	} else {
		first := backupfmt.Place{History: newHist.Index, Seq: 1}
		startItem.Floor = opt.Some(backupfmt.Floor{
			Closed:     first,
			Oldest:     first,
			OldestTime: commit1.CutTime,
		})
	}
	startPayload, err := backupfmt.EncodeLogItem(startItem)
	if err != nil {
		return backupfmt.TakeoverAsked{}, err
	}
	startBytes, err := backupfmt.EncodeEnvelope(plan.DestinationDBID, startPayload)
	if err != nil {
		return backupfmt.TakeoverAsked{}, err
	}
	if err := ledger.CheckTakeoverAnchor(ctx, opts.Store, draft.DestinationID, draft.LastItemIndex, draft.LastItemID); err != nil {
		return backupfmt.TakeoverAsked{}, err
	}
	if err := ctx.Err(); err != nil {
		return backupfmt.TakeoverAsked{}, ErrTakeoverCanceled
	}
	if err := ledger.SaveTakeoverAsked(opts.Records, draft, commit1ID, startBytes); err != nil {
		return backupfmt.TakeoverAsked{}, err
	}
	askedSaved = true
	opts.fireHook(TakeoverHookAfterAskedSaved)
	return backupfmt.TakeoverAsked{
		Draft:      draft,
		Commit1ID:  commit1ID,
		StartBytes: startBytes,
	}, nil
}

func buildTakeoverSummary(
	plan *ledger.TakeoverPlan,
	histID ids.HistoryID,
	shardCount, uploadedBytes, reusedBytes uint64,
) (backupfmt.TakeoverSummary, error) {
	s := backupfmt.TakeoverSummary{
		DatabaseID:            plan.DestinationDBID,
		PreviousHistoryNumber: plan.PreviousHistoryNumber,
		HistoryNumber:         plan.NewHistoryNumber,
		HistoryID:             histID,
		SourceKind:            plan.SourceKind,
		ShardCount:            shardCount,
		DiscardedFrom:         plan.DiscardedFrom,
		DiscardedTo:           plan.DiscardedTo,
		UploadedBytes:         uploadedBytes,
		ReusedBytes:           reusedBytes,
	}
	switch cs := plan.CutState.(type) {
	case ledger.TakeoverWithCut:
		s.Parent = backupfmt.TakeoverParentCut{
			HistoryNumber: cs.ParentHistoryNumber,
			CutTime:       cs.Cut.ToTime,
			Restorable:    cs.CutCommit.Commit.Restorable,
		}
	case ledger.TakeoverNoCut:
		s.Parent = backupfmt.TakeoverNoParent{Reason: cs.Reason}
	default:
		return backupfmt.TakeoverSummary{}, fmt.Errorf("takeover: unknown plan cut state %T", plan.CutState)
	}
	return s, nil
}

func loadCutReuseMap(ctx context.Context, store objstore.Reader, plan *ledger.TakeoverPlan) (map[ids.ShardID]map[[32]byte]backupfmt.ObjectKey, error) {
	wc, hasCut := plan.CutState.(ledger.TakeoverWithCut)
	if !hasCut {
		return nil, nil
	}
	out := make(map[ids.ShardID]map[[32]byte]backupfmt.ObjectKey, len(wc.CutState.Bases))
	for _, b := range wc.CutState.Bases {
		mOpt, err := ledger.ReadBaseManifest(ctx, store, plan.DestinationID, b.Manifest)
		if err != nil {
			if _, isFormat := errors.AsType[*ledger.FormatError](err); isFormat {
				continue
			}
			return nil, err
		}
		m, ok := mOpt.Get()
		if !ok {
			continue
		}
		bySum := make(map[[32]byte]backupfmt.ObjectKey, len(m.Files))
		for _, f := range m.Files {
			if key, hasKey := f.Object.Get(); hasKey {
				bySum[f.SHA256] = key
			}
		}
		out[b.ShardID] = bySum
	}
	return out, nil
}

func estimateTakeoverBytes(
	ctx context.Context,
	host TakeoverHost,
	shards []ids.ShardID,
	reuseByShard map[ids.ShardID]map[[32]byte]backupfmt.ObjectKey,
) (uploaded, reused uint64, err error) {
	for _, sid := range shards {
		files, sums, err := host.EstimateShardFiles(ctx, sid)
		if err != nil {
			return 0, 0, err
		}
		reuse := reuseByShard[sid]
		for _, f := range files {
			if fs, ok := sums[f.Path]; ok {
				if _, hit := reuse[fs.SHA256]; hit {
					reused += uint64(f.Size)
					continue
				}
			}
			uploaded += uint64(f.Size)
		}
	}
	return uploaded, reused, nil
}

func uploadInitialBaseAndCommit1(
	ctx context.Context,
	opts TakeoverOptions,
	plan *ledger.TakeoverPlan,
	newHist backupfmt.HistoryRef,
	shards []ids.ShardID,
	reuseByShard map[ids.ShardID]map[[32]byte]backupfmt.ObjectKey,
	uploadedEst uint64,
) (backupfmt.Commit, backupfmt.CommitID, uint64, uint64, error) {
	var (
		objSeq        backupfmt.ObjectSeq
		uploadedTotal uint64
		reusedTotal   uint64
		bases         []backupfmt.ShardBase
		ends          []backupfmt.ShardEnd
		latestCut     backupfmt.UnixNanos
		hasLatestCut  bool
	)
	now := opts.Clock.WallNow().Time()
	if len(shards) == 0 {
		return backupfmt.Commit{}, backupfmt.CommitID{}, 0, 0, errors.New("takeover: data directory has no shards")
	}
	epoch, err := opts.Host.ShardMapEpoch()
	if err != nil {
		return backupfmt.Commit{}, backupfmt.CommitID{}, 0, 0, fmt.Errorf("takeover: read shard map epoch: %w", err)
	}
	nextFileKey := func(shard ids.ShardID, sum [32]byte) (backupfmt.ObjectKey, error) {
		objSeq++
		return backupfmt.FileKey(plan.DestinationID, newHist, 1, shard, objSeq, sum)
	}
	for i, sid := range shards {
		if err := ctx.Err(); err != nil {
			return backupfmt.Commit{}, backupfmt.CommitID{}, 0, 0, err
		}
		if err := opts.Host.PrepareCheckpoint(ctx, sid); err != nil {
			return backupfmt.Commit{}, backupfmt.CommitID{}, 0, 0, err
		}
		held, err := opts.Host.HoldShardCheckpoint(ctx, sid)
		if err != nil {
			return backupfmt.Commit{}, backupfmt.CommitID{}, 0, 0, err
		}
		sb, end, shardUploaded, shardReused, uerr := uploadTakeoverShardBase(ctx, opts.Store, plan.DestinationDBID, newHist, sid, epoch, held, reuseByShard[sid], now, nextFileKey)
		cerr := held.Close()
		if err := errors.Join(uerr, cerr); err != nil {
			return backupfmt.Commit{}, backupfmt.CommitID{}, 0, 0, err
		}
		uploadedTotal += shardUploaded
		reusedTotal += shardReused
		bases = append(bases, sb)
		ends = append(ends, end)
		if !hasLatestCut || sb.CutTime > latestCut {
			latestCut = sb.CutTime
			hasLatestCut = true
		}
		if opts.OnUploadProgress != nil {
			opts.OnUploadProgress(uploadedTotal, max(uploadedTotal, uploadedEst), i+1, len(shards), plan.NewHistoryNumber)
		}
	}

	commit1Cut := latestCut
	var lastDated opt.Val[backupfmt.Place]
	if wc, hasCut := plan.CutState.(ledger.TakeoverWithCut); hasCut {
		if wc.CutCommit.Commit.CutDate.IsSome() {
			lastDated = opt.Some(wc.CutCommit.Commit.Place)
		} else {
			lastDated = wc.CutCommit.Commit.LastDated
		}
		if wc.Cut.ToTime > commit1Cut {
			commit1Cut = wc.Cut.ToTime
		}
		if oldest, ok := plan.Oldest.Get(); ok && commit1Cut <= oldest.Time {
			// Commit 1 owns every time >= commit1Cut. It must come strictly
			// after the oldest time, or a search for that time would no longer
			// reach the oldest commit, with or without a log floor.
			if oldest.Time == math.MaxInt64 {
				return backupfmt.Commit{}, backupfmt.CommitID{}, 0, 0, fmt.Errorf("takeover: oldest time of commit %d of history %d is at maximum int64", oldest.Place.Seq, oldest.Place.History)
			}
			commit1Cut = oldest.Time + 1
		}
	}
	var cutDate opt.Val[backupfmt.UnixNanos]
	if nowNanos := backupfmt.UnixNanos(now.UnixNano()); nowNanos < commit1Cut {
		cutDate = opt.Some(nowNanos)
	}
	// Advance termclock lower limit strictly before commit 1 goes out so the
	// first entry after takeover can never precede the cut time.
	if err := opts.Host.AdvanceWatermarkFloor(time.Unix(0, int64(commit1Cut)).UTC()); err != nil {
		return backupfmt.Commit{}, backupfmt.CommitID{}, 0, 0, err
	}
	bootID, err := backupfmt.NewProcessID(rand.Reader)
	if err != nil {
		return backupfmt.Commit{}, backupfmt.CommitID{}, 0, 0, err
	}
	nonce, err := backupfmt.NewCommitNonce(rand.Reader)
	if err != nil {
		return backupfmt.Commit{}, backupfmt.CommitID{}, 0, 0, err
	}
	commit1 := backupfmt.Commit{
		Version:    backupfmt.CommitVersion,
		Place:      backupfmt.Place{History: newHist.Index, Seq: 1},
		BootSeq:    1,
		BootID:     bootID,
		CutTime:    commit1Cut,
		CutDate:    cutDate,
		LastDated:  lastDated,
		Restorable: true,
		Ends:       ends,
		Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: bases}},
		Nonce:      nonce,
	}
	payload, err := backupfmt.EncodeCommit(commit1)
	if err != nil {
		return backupfmt.Commit{}, backupfmt.CommitID{}, 0, 0, err
	}
	commit1ID := backupfmt.CommitIDOf(payload)
	env, err := backupfmt.EncodeEnvelope(plan.DestinationDBID, payload)
	if err != nil {
		return backupfmt.Commit{}, backupfmt.CommitID{}, 0, 0, err
	}
	key, err := backupfmt.CommitKey(plan.DestinationID, newHist, 1)
	if err != nil {
		return backupfmt.Commit{}, backupfmt.CommitID{}, 0, 0, err
	}
	if err := opts.Store.PutExclusive(ctx, key, env); err != nil && !errors.Is(err, objstore.ErrAlreadyExists) {
		return backupfmt.Commit{}, backupfmt.CommitID{}, 0, 0, err
	}
	return commit1, commit1ID, uploadedTotal, reusedTotal, nil
}

func uploadTakeoverShardBase(
	ctx context.Context,
	store objstore.Store,
	destDBID ids.DatabaseID,
	newHist backupfmt.HistoryRef,
	shard ids.ShardID,
	epoch ids.ShardMapEpoch,
	held HeldCheckpoint,
	reuse map[[32]byte]backupfmt.ObjectKey,
	now time.Time,
	nextFileKey func(ids.ShardID, [32]byte) (backupfmt.ObjectKey, error),
) (backupfmt.ShardBase, backupfmt.ShardEnd, uint64, uint64, error) {
	files := held.Files()
	manifestFiles := make([]backupfmt.BaseFile, 0, len(files))
	var uploaded, reused, live uint64
	hdr, err := backupfmt.EncodeEnvelopeHeader(destDBID)
	if err != nil {
		return backupfmt.ShardBase{}, backupfmt.ShardEnd{}, 0, 0, err
	}
	for _, f := range files {
		sums, err := held.Check(f.Path, ctx.Err)
		if err != nil {
			return backupfmt.ShardBase{}, backupfmt.ShardEnd{}, 0, 0, fmt.Errorf("check held checkpoint file %s: %w", f.Path, err)
		}
		var objKey backupfmt.ObjectKey
		if existing, hit := reuse[sums.SHA256]; hit {
			objKey = existing
			reused += uint64(f.Size)
		} else {
			objKey, err = nextFileKey(shard, sums.SHA256)
			if err != nil {
				return backupfmt.ShardBase{}, backupfmt.ShardEnd{}, 0, 0, err
			}
			totalSize := backupfmt.EnvelopeHeaderSize + f.Size + backupfmt.EnvelopeTrailerSize
			if err := uploadEnvelopedFile(ctx, store, held, f.Path, sums, hdr, totalSize, objKey); err != nil {
				return backupfmt.ShardBase{}, backupfmt.ShardEnd{}, 0, 0, err
			}
			uploaded += uint64(f.Size)
		}
		live += uint64(f.Size)
		manifestFiles = append(manifestFiles, backupfmt.BaseFile{
			Path:   f.Path,
			SHA256: sums.SHA256,
			Size:   uint64(f.Size),
			CRC32C: sums.CRC32C,
			Object: opt.Some(objKey),
		})
	}
	lsn := held.LSN()
	var cutTime time.Time
	if s, ok := held.LeaderTime().Get(); ok && lsn != 0 {
		cutTime = s.Time()
	} else {
		cutTime = now
	}
	manifestPayload, err := backupfmt.EncodeBaseManifest(backupfmt.BaseManifest{
		Version:        backupfmt.ManifestVersion,
		DatabaseID:     destDBID,
		ShardID:        shard,
		CheckpointLSN:  lsn,
		CutTime:        backupfmt.UnixNanos(cutTime.UnixNano()),
		CatalogVersion: ids.CatalogVersion(held.CatalogVersion()),
		ShardMapEpoch:  epoch,
		Files:          manifestFiles,
	})
	if err != nil {
		return backupfmt.ShardBase{}, backupfmt.ShardEnd{}, 0, 0, err
	}
	manifestKey, err := nextFileKey(shard, sha256.Sum256(manifestPayload))
	if err != nil {
		return backupfmt.ShardBase{}, backupfmt.ShardEnd{}, 0, 0, err
	}
	manifestEnv, err := backupfmt.EncodeEnvelope(destDBID, manifestPayload)
	if err != nil {
		return backupfmt.ShardBase{}, backupfmt.ShardEnd{}, 0, 0, err
	}
	if err := store.PutExclusive(ctx, manifestKey, manifestEnv); err != nil && !errors.Is(err, objstore.ErrAlreadyExists) {
		return backupfmt.ShardBase{}, backupfmt.ShardEnd{}, 0, 0, err
	}
	sb := backupfmt.ShardBase{
		ShardID:       shard,
		CheckpointLSN: lsn,
		CutTime:       backupfmt.UnixNanos(cutTime.UnixNano()),
		Manifest:      manifestKey,
		LiveBytes:     live,
		WalFrom:       backupfmt.Place{History: newHist.Index, Seq: 1},
		TakenAt:       backupfmt.UnixNanos(now.UnixNano()),
	}
	end := backupfmt.ShardEnd{
		ShardID: shard,
		LSN:     lsn,
	}
	return sb, end, uploaded, reused, nil
}

func uploadEnvelopedFile(
	ctx context.Context,
	store objstore.Store,
	held HeldCheckpoint,
	path string,
	sums statemachine.FileSums,
	hdr [backupfmt.EnvelopeHeaderSize]byte,
	totalSize int64,
	objKey backupfmt.ObjectKey,
) error {
	payload, err := held.Open(path, sums)
	if err != nil {
		return fmt.Errorf("open held checkpoint file %s: %w", path, err)
	}
	trailer := binary.LittleEndian.AppendUint32(nil, sums.CRC32C)
	r := io.MultiReader(bytes.NewReader(hdr[:]), payload, bytes.NewReader(trailer))
	if totalSize <= objstore.MinMultipartPartSize {
		env := make([]byte, totalSize)
		if _, err := io.ReadFull(r, env); err != nil {
			return fmt.Errorf("read held checkpoint file %s: %w", path, err)
		}
		if err := store.PutExclusive(ctx, objKey, env); err != nil && !errors.Is(err, objstore.ErrAlreadyExists) {
			return err
		}
		return nil
	}
	up, err := store.StartMultipart(ctx, objKey, totalSize)
	if err != nil {
		return err
	}
	var parts []objstore.CompletedPart
	for partNum := int32(1); ; partNum++ {
		off := int64(partNum-1) * up.PartSize
		if off >= totalSize {
			break
		}
		buf := make([]byte, min(up.PartSize, totalSize-off))
		if _, err := io.ReadFull(r, buf); err != nil {
			return fmt.Errorf("read held checkpoint file %s part %d: %w", path, partNum, err)
		}
		cp, err := store.UploadPart(ctx, up, partNum, buf)
		if err != nil {
			return err
		}
		parts = append(parts, cp)
	}
	return store.CompleteMultipart(ctx, up, parts)
}

func decodeStartEnvelope(startBytes []byte) (backupfmt.StartItem, error) {
	_, payload, err := backupfmt.DecodeEnvelope(startBytes)
	if err != nil {
		return backupfmt.StartItem{}, err
	}
	item, err := backupfmt.DecodeLogItem(payload)
	if err != nil {
		return backupfmt.StartItem{}, err
	}
	st, ok := item.(backupfmt.StartItem)
	if !ok {
		return backupfmt.StartItem{}, fmt.Errorf("start bytes hold %T, want StartItem", item)
	}
	return st, nil
}
