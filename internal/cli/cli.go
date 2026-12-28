// Package cli runs the commands of the osmia binary other than the server.
// The commands, their common options, and the exit codes come from the
// generated package of the list of the CLI, so a command can use only the
// items of that list.
package cli

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"slices"
	"strings"
	"time"

	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
)

// IO holds what a command reads and writes outside the process.
type IO struct {
	Stdin  io.Reader
	Stdout io.Writer
	Stderr io.Writer
	// StdinTerminal and StdoutTerminal say whether the standard input and
	// the standard output are terminals.
	StdinTerminal  bool
	StdoutTerminal bool
	LookupEnv      func(string) (string, bool)
	ReadFile       func(string) ([]byte, error)
	// NotifyInterrupt returns a context that ends when the process gets an
	// interrupt, and the function that stops the watch. A command that
	// writes in parts watches for an interrupt while it writes, to stop
	// between two parts. Without it, an interrupt ends the process.
	NotifyInterrupt func(context.Context) (context.Context, context.CancelFunc)
	// NotifyStop returns a context that ends when the process gets SIGINT or
	// SIGTERM, and the function that stops the watch.
	NotifyStop func(context.Context) (context.Context, context.CancelFunc)
	// CreateAdminToken rotates the reserved admin token offline in dataDir
	// and returns the path of the written token file without exposing the
	// token value.
	CreateAdminToken func(ctx context.Context, dataDir string) (tokenPath string, err error)
	// Restore restores a database backup offline into a new data directory.
	Restore func(ctx context.Context, req RestoreRequest) (RestoreResult, error)
	// Takeover makes a stopped data directory the current one at its backup
	// destination.
	Takeover func(ctx context.Context, req TakeoverRequest) (TakeoverResult, error)
	// Clone clones a live server or stopped data directory into a new data
	// directory.
	Clone func(ctx context.Context, req CloneRequest) (CloneResult, error)
	// Stat overrides os.Stat for local path classification in tests.
	Stat func(string) (fs.FileInfo, error)
	// StdinDeadline sets a read deadline on Stdin when supported so prompt
	// reads unblock cleanly on cancellation.
	StdinDeadline func(time.Time) error
}

// IsCommand says whether args, the arguments of the process without its
// name, run a command of the CLI rather than the server. The server takes
// only flags, so a first argument that is not a flag names a command.
func IsCommand(args []string) bool {
	return len(args) > 0 && !strings.HasPrefix(args[0], "-")
}

// Run runs the command that args name, and returns the exit code. The
// arguments after the words of a command that the binary does not implement
// can only ask for its help.
func Run(ctx context.Context, args []string, sys IO) clidefs.ExitCode {
	cmd, rest, ok := find(args)
	if !ok {
		return runGroup(args, sys)
	}
	if b, ok := built(cmd); ok {
		return b.run(ctx, rest, sys)
	}
	if asksHelp(optionTakesValue(cmd.Options()), rest) {
		return writeHelp(sys, "osmia "+cmd.Name(), helpOf(cmd))
	}
	return fail(sys, "osmia "+cmd.Name(), usagef("this command is not implemented"))
}

// builtCommand is a command that the binary implements: how it runs, and how
// it writes its help.
type builtCommand struct {
	run  func(ctx context.Context, args []string, sys IO) clidefs.ExitCode
	help func(w io.Writer) error
}

// built returns the implementation of cmd, and false for a command that the
// binary does not implement.
func built(cmd clidefs.Command) (builtCommand, bool) {
	switch cmd.Name() {
	case clidefs.CommandSql.Name():
		return builtCommand{run: runSQL, help: writeSQLHelp}, true
	case clidefs.CommandJobs.Name():
		return builtCommand{run: runJobs, help: writeJobsHelp}, true
	case clidefs.CommandJobsWait.Name():
		return builtCommand{run: runJobsWait, help: writeJobsWaitHelp}, true
	case clidefs.CommandDlqRedrive.Name():
		return dlqCommand(dlqRedrive), true
	case clidefs.CommandDlqDelete.Name():
		return dlqCommand(dlqDelete), true
	case clidefs.CommandRestore.Name():
		return builtCommand{run: runRestore, help: writeRestoreHelp}, true
	case clidefs.CommandTakeover.Name():
		return builtCommand{run: runTakeover, help: writeTakeoverHelp}, true
	case clidefs.CommandClone.Name():
		return builtCommand{run: runClone, help: writeCloneHelp}, true
	case clidefs.CommandCreateAdminToken.Name():
		return builtCommand{run: runCreateAdminToken, help: writeCreateAdminTokenHelp}, true
	case clidefs.CommandReady.Name():
		return builtCommand{run: runReady, help: writeReadyHelp}, true
	case clidefs.CommandAuthKeygen.Name():
		return builtCommand{
			run: func(_ context.Context, args []string, sys IO) clidefs.ExitCode {
				return runAuthKeygen(args, sys, rand.Reader)
			},
			help: writeAuthKeygenHelp,
		}, true
	case clidefs.CommandAuthSync.Name():
		return builtCommand{run: runAuthSync, help: writeAuthSyncHelp}, true
	case clidefs.CommandHelp.Name():
		return builtCommand{
			run:  func(_ context.Context, args []string, sys IO) clidefs.ExitCode { return runHelp(args, sys) },
			help: writeUsage,
		}, true
	}
	return builtCommand{}, false
}

func dlqCommand(action dlqAction) builtCommand {
	return builtCommand{
		run: func(ctx context.Context, args []string, sys IO) clidefs.ExitCode {
			return runDLQ(ctx, action, args, sys)
		},
		help: func(w io.Writer) error { return writeDLQHelp(w, action) },
	}
}

// find returns the command whose words begin args, with the most words, and
// the arguments after the words.
func find(args []string) (clidefs.Command, []string, bool) {
	var best clidefs.Command
	n := 0
	for _, c := range clidefs.Commands() {
		w := c.Words()
		if len(w) > n && len(w) <= len(args) && slices.Equal(w, args[:len(w)]) {
			best, n = c, len(w)
		}
	}
	return best, args[n:], n > 0
}

// fail writes err to the standard error, and returns the exit code for it: 3
// for an error in the command line or the settings, and 1 for another error.
func fail(sys IO, name string, err error) clidefs.ExitCode {
	code := clidefs.ExitCode1
	if _, ok := errors.AsType[*usageError](err); ok {
		code = clidefs.ExitCode3
	}
	if _, werr := fmt.Fprintf(sys.Stderr, "%s: %v\n", name, err); werr != nil {
		return clidefs.ExitCode1
	}
	return code
}
