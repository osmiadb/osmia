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
	"slices"
	"strings"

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
}

// IsCommand says whether args, the arguments of the process without its
// name, run a command of the CLI rather than the server. The server takes
// only flags, so a first argument that is not a flag names a command.
func IsCommand(args []string) bool {
	return len(args) > 0 && !strings.HasPrefix(args[0], "-")
}

// Run runs the command that args name, and returns the exit code.
func Run(ctx context.Context, args []string, sys IO) clidefs.ExitCode {
	cmd, rest, ok := find(args)
	if !ok {
		return fail(sys, "osmia", usagef("%q is not a command", strings.Join(args[:1], " ")))
	}
	switch cmd.Name() {
	case clidefs.CommandSql.Name():
		return runSQL(ctx, rest, sys)
	case clidefs.CommandDlqRedrive.Name():
		return runDLQ(ctx, dlqRedrive, rest, sys)
	case clidefs.CommandDlqDelete.Name():
		return runDLQ(ctx, dlqDelete, rest, sys)
	case clidefs.CommandAuthKeygen.Name():
		return runAuthKeygen(rest, sys, rand.Reader)
	}
	return fail(sys, "osmia "+cmd.Name(), usagef("this command is not implemented"))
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
