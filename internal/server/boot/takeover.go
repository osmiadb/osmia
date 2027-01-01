package boot

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"time"

	"github.com/osmiadb/osmia/internal/backup"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/server"
)

// TakeoverSourceKind identifies whether a takeover runs on a restored or
// existing data directory.
type TakeoverSourceKind uint8

const (
	TakeoverSourceRestored TakeoverSourceKind = iota + 1
	TakeoverSourceExisting
)

// TakeoverNoCutReason explains why a takeover plan has no parent cut.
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

// AskedOutcome reports what --dry-run observed at the switch item index of an
// asked takeover.
type AskedOutcome uint8

const (
	AskedFree AskedOutcome = iota + 1
	AskedOwn
	AskedClosed
	AskedLost
	AskedUnknown
	AskedNotChecked
)

// WonOutcome reports what checking a won takeover observed at the destination.
type WonOutcome uint8

const (
	WonOwn WonOutcome = iota + 1
	WonLost
	WonUnconfirmed
	WonNotChecked
)

// TakeoverRunState is the sealed record takeover state observed during a run.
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

// TakeoverSummary carries display and JSON output fields without exposing
// internal backup formats to callers.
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

// LocalChangesError reports that a restored data directory was changed by a
// client after the restore and --allow-local-changes was not passed.
type LocalChangesError = backup.LocalChangesError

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

// TakeoverResult summarizes a completed takeover or --dry-run inspection.
type TakeoverResult struct {
	Plan   TakeoverPlan
	DryRun bool
}

// TakeoverOptions configures an offline Takeover run.
type TakeoverOptions struct {
	To                string
	DataDir           string
	ExpectedHistory   opt.Val[ids.HistoryNumber]
	AllowLocalChanges bool
	DryRun            bool
	Yes               bool
	LookupEnv         func(string) (string, bool)
	IsolateEnv        bool
	Confirm           func(plan TakeoverPlan) (bool, error)
	OnUploadProgress  func(uploadedBytes, totalBytes uint64, shardsDone, totalShards int, historyNumber ids.HistoryNumber)
	OnSwitchStart     func()
	OnSwitchDone      func(won bool)
	OnRetry           func(tryNum int, at time.Time)
	OnCutClosed       func()
}

// Takeover validates the destination URL and configuration (wrapping
// *objstore.ConfigError in *server.StartupError so callers exit with code 3)
// and executes node.RunTakeover against the OS filesystem and real clock.
func Takeover(ctx context.Context, opts TakeoverOptions) (TakeoverResult, error) {
	urlName, err := objstore.Name(opts.To, opts.LookupEnv)
	if err != nil {
		if _, ok := errors.AsType[*objstore.ConfigError](err); ok {
			return TakeoverResult{}, server.NewStartupError(err)
		}
		return TakeoverResult{}, err
	}
	destURL := opts.To
	if canonical, ok := objstore.URLOfName(urlName); ok {
		destURL = canonical
	}
	absDir, err := filepath.Abs(opts.DataDir)
	if err != nil {
		return TakeoverResult{}, err
	}
	var confirm func(backup.TakeoverPlan) (bool, error)
	if opts.Confirm != nil {
		confirm = func(plan backup.TakeoverPlan) (bool, error) {
			return opts.Confirm(toBootTakeoverPlan(plan))
		}
	}
	res, err := node.RunTakeover(ctx, node.TakeoverOptions{
		FS:            vfs.OS{},
		Dir:           absDir,
		Clock:         clock.Real{},
		RevertSending: !opts.DryRun,
		Run: func(ctx context.Context, host backup.TakeoverHost, records *backup.RecordStore) (r backup.TakeoverResult, retErr error) {
			store, oerr := objstore.Open(ctx, opts.To, objstore.Options{
				FS:         vfs.OS{},
				LookupEnv:  opts.LookupEnv,
				IsolateEnv: opts.IsolateEnv,
			})
			if oerr != nil {
				if _, ok := errors.AsType[*objstore.ConfigError](oerr); ok {
					return backup.TakeoverResult{}, server.NewStartupError(oerr)
				}
				return backup.TakeoverResult{}, oerr
			}
			defer func() {
				retErr = errors.Join(retErr, store.Close())
			}()
			return backup.Takeover(ctx, backup.TakeoverOptions{
				Store:             store,
				DestinationName:   urlName,
				DestinationURL:    destURL,
				DataDir:           absDir,
				Records:           records,
				Host:              host,
				Clock:             clock.Real{},
				ExpectedHistory:   opts.ExpectedHistory,
				AllowLocalChanges: opts.AllowLocalChanges,
				DryRun:            opts.DryRun,
				Yes:               opts.Yes,
				Confirm:           confirm,
				OnUploadProgress:  opts.OnUploadProgress,
				OnSwitchStart:     opts.OnSwitchStart,
				OnSwitchDone:      opts.OnSwitchDone,
				OnRetry:           opts.OnRetry,
				OnCutClosed:       opts.OnCutClosed,
			})
		},
	})
	return toBootTakeoverResult(res), err
}

func toBootSummary(s backup.TakeoverSummary) TakeoverSummary {
	kind := TakeoverSourceExisting
	if s.SourceKind == backup.TakeoverSourceRestored {
		kind = TakeoverSourceRestored
	}
	return TakeoverSummary{
		DatabaseID:            s.DatabaseID,
		PreviousHistoryNumber: s.PreviousHistoryNumber,
		HistoryNumber:         s.HistoryNumber,
		HistoryID:             s.HistoryID,
		Parent:                toBootParent(s.Parent),
		SourceKind:            kind,
		ShardCount:            s.ShardCount,
		DiscardedFrom:         s.DiscardedFrom,
		DiscardedTo:           s.DiscardedTo,
		UploadedBytes:         s.UploadedBytes,
		ReusedBytes:           s.ReusedBytes,
	}
}

func toBootParent(p backup.TakeoverParent) TakeoverParent {
	switch p := p.(type) {
	case nil:
		// A run that failed before it made a plan has none.
		return nil
	case backup.TakeoverParentCut:
		return TakeoverParentCut{HistoryNumber: p.HistoryNumber, CutTime: p.CutTime, Restorable: p.Restorable}
	case backup.TakeoverNoParent:
		return TakeoverNoParent{Reason: toBootNoCutReason(p.Reason)}
	default:
		panic(fmt.Sprintf("unknown backup takeover parent %T", p))
	}
}

func toBootNoCutReason(r backup.TakeoverNoCutReason) TakeoverNoCutReason {
	switch r {
	case backup.TakeoverNoCutClosed:
		return TakeoverNoCutClosed
	case backup.TakeoverNoCutNoCommit:
		return TakeoverNoCutNoCommit
	default:
		panic(fmt.Sprintf("unknown backup takeover no-cut reason %d", r))
	}
}

func toBootRunState(s backup.TakeoverRunState) TakeoverRunState {
	switch st := s.(type) {
	case nil:
		return nil
	case backup.TakeoverRunNone:
		return TakeoverRunNone{}
	case backup.TakeoverRunSending:
		return TakeoverRunSending{}
	case backup.TakeoverRunAsked:
		return TakeoverRunAsked{Outcome: toBootAskedOutcome(st.Outcome)}
	case backup.TakeoverRunWon:
		return TakeoverRunWon{Outcome: toBootWonOutcome(st.Outcome)}
	default:
		panic(fmt.Sprintf("unknown backup takeover run state %T", s))
	}
}

func toBootAskedOutcome(o backup.AskedOutcome) AskedOutcome {
	switch o {
	case backup.AskedFree:
		return AskedFree
	case backup.AskedOwn:
		return AskedOwn
	case backup.AskedClosed:
		return AskedClosed
	case backup.AskedLost:
		return AskedLost
	case backup.AskedUnknown:
		return AskedUnknown
	case backup.AskedNotChecked:
		return AskedNotChecked
	default:
		panic(fmt.Sprintf("unknown backup asked outcome %d", o))
	}
}

func toBootWonOutcome(o backup.WonOutcome) WonOutcome {
	switch o {
	case backup.WonOwn:
		return WonOwn
	case backup.WonLost:
		return WonLost
	case backup.WonUnconfirmed:
		return WonUnconfirmed
	case backup.WonNotChecked:
		return WonNotChecked
	default:
		panic(fmt.Sprintf("unknown backup won outcome %d", o))
	}
}

func toBootTakeoverPlan(p backup.TakeoverPlan) TakeoverPlan {
	return TakeoverPlan{
		Summary:          toBootSummary(p.Summary),
		LocalStateUpTo:   p.LocalStateUpTo,
		LocalHistoryNum:  p.LocalHistoryNum,
		FirstLocalChange: p.FirstLocalChange,
		RunState:         toBootRunState(p.RunState),
		DestinationURL:   p.DestinationURL,
		DataDir:          p.DataDir,
	}
}

func toBootTakeoverResult(res backup.TakeoverResult) TakeoverResult {
	return TakeoverResult{
		Plan:   toBootTakeoverPlan(res.Plan),
		DryRun: res.DryRun,
	}
}
