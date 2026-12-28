package boot

import (
	"context"
	"errors"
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
	TakeoverNoCutNone TakeoverNoCutReason = iota
	TakeoverNoCutClosed
	TakeoverNoCutNoCommit
)

// TakeoverRunState reports the record takeover state observed during a run.
type TakeoverRunState uint8

const (
	TakeoverRunNone TakeoverRunState = iota
	TakeoverRunSending
	TakeoverRunAsked
	TakeoverRunWon
)

// AskedOutcome reports what --dry-run observed at the switch item index of an
// asked takeover.
type AskedOutcome uint8

const (
	AskedFree AskedOutcome = iota
	AskedOwn
	AskedLost
)

// TakeoverSummary carries display and JSON output fields without exposing
// internal backup formats to callers.
type TakeoverSummary struct {
	DatabaseID            ids.DatabaseID
	PreviousHistoryNumber ids.HistoryNumber
	HistoryNumber         ids.HistoryNumber
	HistoryID             ids.HistoryID
	ParentHistoryNumber   opt.Val[ids.HistoryNumber]
	SourceKind            TakeoverSourceKind
	CutTime               opt.Val[time.Time]
	ShardCount            uint64
	DiscardedFrom         opt.Val[time.Time]
	DiscardedTo           opt.Val[time.Time]
	UploadedBytes         uint64
	ReusedBytes           uint64
}

// TakeoverConfirmInfo carries everything displayed on the confirmation prompt
// or --dry-run output.
type TakeoverConfirmInfo struct {
	Summary         TakeoverSummary
	HasHistoryID    bool
	NoCutReason     TakeoverNoCutReason
	LocalStateUpTo  opt.Val[time.Time]
	LocalHistoryNum ids.HistoryNumber
	RunState        TakeoverRunState
	AskedOutcome    AskedOutcome
	DestinationURL  string
	DataDir         string
}

// TakeoverResult summarizes a completed takeover or --dry-run inspection.
type TakeoverResult struct {
	Summary      TakeoverSummary
	HasHistoryID bool
	NoCutReason  TakeoverNoCutReason
	DryRun       bool
	RunState     TakeoverRunState
	AskedOutcome AskedOutcome
}

// TakeoverOptions configures an offline Takeover run.
type TakeoverOptions struct {
	To               string
	DataDir          string
	ExpectedHistory  opt.Val[ids.HistoryNumber]
	DryRun           bool
	Yes              bool
	LookupEnv        func(string) (string, bool)
	IsolateEnv       bool
	Confirm          func(info TakeoverConfirmInfo) (bool, error)
	OnUploadProgress func(uploadedBytes, totalBytes uint64, shardsDone, totalShards int, historyNumber ids.HistoryNumber)
	OnSwitchStart    func()
	OnSwitchDone     func()
	OnRetry          func(tryNum int, at time.Time)
	OnCutClosed      func()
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
	var confirm func(backup.TakeoverConfirmInfo) (bool, error)
	if opts.Confirm != nil {
		confirm = func(info backup.TakeoverConfirmInfo) (bool, error) {
			return opts.Confirm(toBootConfirmInfo(info))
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
				Store:            store,
				DestinationName:  urlName,
				DestinationURL:   destURL,
				DataDir:          absDir,
				Records:          records,
				Host:             host,
				Clock:            clock.Real{},
				ExpectedHistory:  opts.ExpectedHistory,
				DryRun:           opts.DryRun,
				Yes:              opts.Yes,
				Confirm:          confirm,
				OnUploadProgress: opts.OnUploadProgress,
				OnSwitchStart:    opts.OnSwitchStart,
				OnSwitchDone:     opts.OnSwitchDone,
				OnRetry:          opts.OnRetry,
				OnCutClosed:      opts.OnCutClosed,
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
		ParentHistoryNumber:   s.ParentHistoryNumber,
		SourceKind:            kind,
		CutTime:               s.CutTime,
		ShardCount:            s.ShardCount,
		DiscardedFrom:         s.DiscardedFrom,
		DiscardedTo:           s.DiscardedTo,
		UploadedBytes:         s.UploadedBytes,
		ReusedBytes:           s.ReusedBytes,
	}
}

func toBootNoCut(r backup.TakeoverNoCutReason) TakeoverNoCutReason {
	switch r {
	case backup.TakeoverNoCutNone:
		return TakeoverNoCutNone
	case backup.TakeoverNoCutClosed:
		return TakeoverNoCutClosed
	case backup.TakeoverNoCutNoCommit:
		return TakeoverNoCutNoCommit
	default:
		return TakeoverNoCutNone
	}
}

func toBootRunState(s backup.TakeoverRunState) TakeoverRunState {
	switch s {
	case backup.TakeoverRunNone:
		return TakeoverRunNone
	case backup.TakeoverRunSending:
		return TakeoverRunSending
	case backup.TakeoverRunAsked:
		return TakeoverRunAsked
	case backup.TakeoverRunWon:
		return TakeoverRunWon
	default:
		return TakeoverRunNone
	}
}

func toBootAskedOutcome(o backup.AskedOutcome) AskedOutcome {
	switch o {
	case backup.AskedFree:
		return AskedFree
	case backup.AskedOwn:
		return AskedOwn
	case backup.AskedLost:
		return AskedLost
	default:
		return AskedFree
	}
}

func toBootConfirmInfo(info backup.TakeoverConfirmInfo) TakeoverConfirmInfo {
	return TakeoverConfirmInfo{
		Summary:         toBootSummary(info.Summary),
		HasHistoryID:    info.HasHistoryID,
		NoCutReason:     toBootNoCut(info.NoCutReason),
		LocalStateUpTo:  info.LocalStateUpTo,
		LocalHistoryNum: info.LocalHistoryNum,
		RunState:        toBootRunState(info.RunState),
		AskedOutcome:    toBootAskedOutcome(info.AskedOutcome),
		DestinationURL:  info.DestinationURL,
		DataDir:         info.DataDir,
	}
}

func toBootTakeoverResult(res backup.TakeoverResult) TakeoverResult {
	return TakeoverResult{
		Summary:      toBootSummary(res.Summary),
		HasHistoryID: res.HasHistoryID,
		NoCutReason:  toBootNoCut(res.NoCutReason),
		DryRun:       res.DryRun,
		RunState:     toBootRunState(res.RunState),
		AskedOutcome: toBootAskedOutcome(res.AskedOutcome),
	}
}
