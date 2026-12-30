// Command osmia is the single OsmiaDB binary. With a command as its first
// argument, such as "osmia sql", it runs that command of the CLI. Otherwise
// it runs the server.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"golang.org/x/term"

	"github.com/osmiadb/osmia/internal/cli"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/gen/defs/serverexitcodes"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/server"
	"github.com/osmiadb/osmia/internal/server/boot"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// logOutput is where the server writes its log.
var logOutput = os.Stdout

func main() {
	args := os.Args[1:]
	if !cli.IsCommand(args) && config.AsksHelp(args) {
		// The help of the server is the usage of the binary, which osmia
		// help writes. The process reads no setting for it.
		args = []string{clidefs.CommandHelp.Name()}
	}
	if cli.IsCommand(args) {
		os.Exit(cli.Run(context.Background(), args, cli.IO{
			Stdin:            os.Stdin,
			StdinDeadline:    os.Stdin.SetReadDeadline,
			Stdout:           os.Stdout,
			Stderr:           os.Stderr,
			StdinTerminal:    term.IsTerminal(int(os.Stdin.Fd())),
			StdoutTerminal:   term.IsTerminal(int(os.Stdout.Fd())),
			LookupEnv:        os.LookupEnv,
			ReadFile:         os.ReadFile,
			Stat:             os.Stat,
			CreateAdminToken: boot.CreateAdminToken,
			Restore:          runRestore,
			Takeover: func(ctx context.Context, req cli.TakeoverRequest) (cli.TakeoverResult, error) {
				var confirm func(boot.TakeoverPlan) (bool, error)
				if req.Confirm != nil {
					confirm = func(plan boot.TakeoverPlan) (bool, error) {
						return req.Confirm(toCLITakeoverPlan(plan))
					}
				}
				res, err := boot.Takeover(ctx, boot.TakeoverOptions{
					To:                req.To,
					DataDir:           req.DataDir,
					ExpectedHistory:   req.ExpectedHistory,
					AllowLocalChanges: req.AllowLocalChanges,
					DryRun:            req.DryRun,
					Yes:               req.Yes,
					LookupEnv:         os.LookupEnv,
					Confirm:           confirm,
					OnUploadProgress:  req.OnUploadProgress,
					OnSwitchStart:     req.OnSwitchStart,
					OnSwitchDone:      req.OnSwitchDone,
					OnRetry:           req.OnRetry,
					OnCutClosed:       req.OnCutClosed,
				})
				cliRes := toCLITakeoverResult(res)
				if err != nil {
					if _, ok := errors.AsType[*server.StartupError](err); ok {
						return cliRes, cli.NewUsageError(err)
					}
					if _, ok := errors.AsType[*boot.LocalChangesError](err); ok {
						return cliRes, cli.NewLocalChangesError(err)
					}
					return cliRes, err
				}
				return cliRes, nil
			},
			Clone: func(ctx context.Context, req cli.CloneRequest) (cli.CloneResult, error) {
				var (
					res boot.CloneResult
					err error
				)
				switch t := req.Target.(type) {
				case cli.CloneLocalTarget:
					res, err = boot.CloneLocal(ctx, boot.CloneLocalOptions{
						FromDir: t.Dir,
						DataDir: req.DataDir,
					})
				case cli.CloneRemoteTarget:
					res, err = boot.CloneRemote(ctx, boot.CloneRemoteOptions{
						Client:  t.Client,
						DataDir: req.DataDir,
					})
				default:
					return cli.CloneResult{}, errors.New("unknown clone target")
				}
				if err != nil {
					return cli.CloneResult{}, err
				}
				return cli.CloneResult{
					DatabaseID: res.DatabaseHistory.DatabaseID(),
					CutTime:    res.CutTime,
					ShardCount: res.ShardCount,
				}, nil
			},
			NotifyInterrupt: func(ctx context.Context) (context.Context, context.CancelFunc) {
				return signal.NotifyContext(ctx, os.Interrupt)
			},
			NotifyStop: func(ctx context.Context) (context.Context, context.CancelFunc) {
				return signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
			},
		}).Code())
	}
	os.Exit(run().Code())
}

// runRestore restores a data directory from a backup for the CLI.
func runRestore(ctx context.Context, req cli.RestoreRequest) (cli.RestoreResult, error) {
	res, err := boot.Restore(ctx, boot.RestoreOptions{
		From:      req.From,
		DataDir:   req.DataDir,
		ToTime:    req.ToTime,
		Quiesce:   req.Quiesce,
		LookupEnv: os.LookupEnv,
	})
	if err != nil {
		if _, ok := errors.AsType[*server.StartupError](err); ok {
			return cli.RestoreResult{}, cli.NewUsageError(err)
		}
		return cli.RestoreResult{}, err
	}
	return cli.RestoreResult{
		DatabaseID:    res.DatabaseHistory.DatabaseID(),
		CutTime:       res.CutTime,
		ShardCount:    res.ShardCount,
		ClockWentBack: res.ClockWentBack,
	}, nil
}

// run runs the server, and returns the exit code of the process.
func run() serverexitcodes.Item {
	if err := testport.Start(); err != nil {
		// The test that drives the ports reads this line. It is not a log line.
		if _, werr := fmt.Fprintln(os.Stderr, "osmia: "+err.Error()); werr != nil {
			return serverexitcodes.Code1
		}
		return serverexitcodes.Code3
	}
	ctx, stop := untilStopSignal()
	defer stop()

	cfg, err := config.Load(os.Args[1:], os.LookupEnv, os.ReadFile)
	if err != nil {
		return startupFailed(ctx, logging.New(logOutput, slog.LevelInfo), err)
	}
	logger := logging.New(logOutput, cfg.LogLevel)
	// The process decides the memory limit once, and passes it down.
	limit, err := memlimit.Set(os.LookupEnv, os.DirFS("/"))
	if err != nil {
		return startupFailed(ctx, logger, fmt.Errorf("derive the memory limit: %w", err))
	}
	// A failed write of a log line does not change the exit code. The server
	// keeps running when it cannot write a log line, and the logger records
	// the failure.
	halter := halt.New(logger, os.Exit)
	err = boot.Run(ctx, server.Deps{Config: cfg, Logger: logger, Clock: clock.Real{}, Halt: halter, MemoryLimit: limit, LookupEnv: os.LookupEnv})
	if _, ok := errors.AsType[*server.StartupError](err); ok {
		return startupFailed(ctx, logger, err)
	} else if err != nil {
		// The server stopped itself through the halter, which writes the
		// line of the reason once. With os.Exit, the process ends there.
		_ = halter.Stop(ctx, err)
		return serverexitcodes.Code1
	}
	// A stop that began on another goroutine while the server stopped
	// decides the exit code, so the process ends through the halter.
	return halter.End()
}

// stopSignals are the signals that ask the server to stop.
var stopSignals = []os.Signal{syscall.SIGTERM, syscall.SIGINT}

// untilStopSignal returns a context that ends at the first signal of
// stopSignals, and a function that releases it. Before the context ends, the
// process gets back the default behavior of these signals. So a second
// signal during the stop ends the process at once, by that signal. The Go
// runtime keeps its own behavior for the other signals, such as SIGQUIT.
func untilStopSignal() (context.Context, func()) {
	ctx, cancel := context.WithCancel(context.Background())
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, stopSignals...)
	go func() {
		select {
		case <-signals:
			signal.Reset(stopSignals...)
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, func() {
		signal.Stop(signals)
		cancel()
	}
}

// startupFailed writes the line that says that the server did not start
// because of err, and returns the exit code for it.
func startupFailed(ctx context.Context, logger *logging.Logger, err error) serverexitcodes.Item {
	//msgcheck:allow the error of the start names settings and their values, paths, and addresses, which the rule allows, and the errors of the operating system
	logger.Log(ctx, events.StartupFailed(dberr.Sprintf("%s", err.Error())))
	return serverexitcodes.Code3
}

func toCLITakeoverSummary(s boot.TakeoverSummary) cli.TakeoverSummary {
	kind := cli.TakeoverSourceExisting
	if s.SourceKind == boot.TakeoverSourceRestored {
		kind = cli.TakeoverSourceRestored
	}
	return cli.TakeoverSummary{
		DatabaseID:            s.DatabaseID,
		PreviousHistoryNumber: s.PreviousHistoryNumber,
		HistoryNumber:         s.HistoryNumber,
		HistoryID:             s.HistoryID,
		Parent:                toCLITakeoverParent(s.Parent),
		SourceKind:            kind,
		ShardCount:            s.ShardCount,
		DiscardedFrom:         s.DiscardedFrom,
		DiscardedTo:           s.DiscardedTo,
		UploadedBytes:         s.UploadedBytes,
		ReusedBytes:           s.ReusedBytes,
	}
}

func toCLITakeoverParent(p boot.TakeoverParent) cli.TakeoverParent {
	switch p := p.(type) {
	case nil:
		// A run that failed before it made a plan has none.
		return nil
	case boot.TakeoverParentCut:
		return cli.TakeoverParentCut{HistoryNumber: p.HistoryNumber, CutTime: p.CutTime, Restorable: p.Restorable}
	case boot.TakeoverNoParent:
		return cli.TakeoverNoParent{Reason: toCLITakeoverNoCut(p.Reason)}
	default:
		panic(fmt.Sprintf("unknown boot takeover parent %T", p))
	}
}

func toCLITakeoverNoCut(r boot.TakeoverNoCutReason) cli.TakeoverNoCutReason {
	switch r {
	case boot.TakeoverNoCutClosed:
		return cli.TakeoverNoCutClosed
	case boot.TakeoverNoCutNoCommit:
		return cli.TakeoverNoCutNoCommit
	default:
		panic(fmt.Sprintf("unknown boot takeover no-cut reason %d", r))
	}
}

func toCLITakeoverRunState(s boot.TakeoverRunState) cli.TakeoverRunState {
	switch st := s.(type) {
	case nil:
		return nil
	case boot.TakeoverRunNone:
		return cli.TakeoverRunNone{}
	case boot.TakeoverRunSending:
		return cli.TakeoverRunSending{}
	case boot.TakeoverRunAsked:
		return cli.TakeoverRunAsked{Outcome: toCLIAskedOutcome(st.Outcome)}
	case boot.TakeoverRunWon:
		return cli.TakeoverRunWon{Outcome: toCLIWonOutcome(st.Outcome)}
	default:
		panic(fmt.Sprintf("unknown boot takeover run state %T", s))
	}
}

func toCLIAskedOutcome(o boot.AskedOutcome) cli.AskedOutcome {
	switch o {
	case boot.AskedFree:
		return cli.AskedFree
	case boot.AskedOwn:
		return cli.AskedOwn
	case boot.AskedClosed:
		return cli.AskedClosed
	case boot.AskedLost:
		return cli.AskedLost
	case boot.AskedUnknown:
		return cli.AskedUnknown
	case boot.AskedNotChecked:
		return cli.AskedNotChecked
	default:
		panic(fmt.Sprintf("unknown boot asked outcome %d", o))
	}
}

func toCLIWonOutcome(o boot.WonOutcome) cli.WonOutcome {
	switch o {
	case boot.WonOwn:
		return cli.WonOwn
	case boot.WonLost:
		return cli.WonLost
	case boot.WonUnconfirmed:
		return cli.WonUnconfirmed
	case boot.WonNotChecked:
		return cli.WonNotChecked
	default:
		panic(fmt.Sprintf("unknown boot won outcome %d", o))
	}
}

func toCLITakeoverPlan(p boot.TakeoverPlan) cli.TakeoverPlan {
	return cli.TakeoverPlan{
		Summary:          toCLITakeoverSummary(p.Summary),
		LocalStateUpTo:   p.LocalStateUpTo,
		LocalHistoryNum:  p.LocalHistoryNum,
		FirstLocalChange: p.FirstLocalChange,
		RunState:         toCLITakeoverRunState(p.RunState),
		DestinationURL:   p.DestinationURL,
		DataDir:          p.DataDir,
	}
}

func toCLITakeoverResult(res boot.TakeoverResult) cli.TakeoverResult {
	return cli.TakeoverResult{
		Plan:   toCLITakeoverPlan(res.Plan),
		DryRun: res.DryRun,
	}
}
