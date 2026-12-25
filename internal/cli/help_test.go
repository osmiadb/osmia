package cli

import (
	"bytes"
	"errors"
	"slices"
	"strings"
	"testing"

	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
	"github.com/osmiadb/osmia/internal/gen/defs/serverflags"
)

type helpRun struct {
	code           clidefs.ExitCode
	stdout, stderr string
}

// runArgs runs args with an IO that fails the test when the command reads
// the environment, a file, or the standard input.
func runArgs(t *testing.T, args ...string) helpRun {
	t.Helper()
	return runArgsIn(t, func(name string) (string, bool) {
		t.Errorf("osmia %q read the environment variable %s", args, name)
		return "", false
	}, args...)
}

// runArgsIn runs args in the environment lookupEnv, with an IO that fails
// the test when the command reads a file or the standard input.
func runArgsIn(t *testing.T, lookupEnv func(string) (string, bool), args ...string) helpRun {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := Run(t.Context(), args, IO{
		Stdin:     failReader{t, "the standard input"},
		Stdout:    &stdout,
		Stderr:    &stderr,
		LookupEnv: lookupEnv,
		ReadFile: func(name string) ([]byte, error) {
			t.Errorf("osmia %q read the file %s", args, name)
			return nil, errors.New("no file")
		},
	})
	return helpRun{code: code, stdout: stdout.String(), stderr: stderr.String()}
}

// wantHelp runs args, checks that they write a help to the standard output
// only and exit with 0, and returns the help.
func wantHelp(t *testing.T, args ...string) string {
	t.Helper()
	r := runArgs(t, args...)
	if r.code != clidefs.ExitCode0 || r.stdout == "" || r.stderr != "" {
		t.Fatalf("osmia %q: exit code %d, stdout %q, stderr %q, want a help on the standard output and 0", args, r.code.Code(), r.stdout, r.stderr)
	}
	return r.stdout
}

// groups returns the first words of the commands that have more than one
// word.
func groups() []string {
	var out []string
	for _, c := range clidefs.Commands() {
		if w := c.Words(); len(w) > 1 && !slices.Contains(out, w[0]) {
			out = append(out, w[0])
		}
	}
	return out
}

// osmia help writes the flags of the server and every command. --help and -h
// after help ask for the same usage.
func TestHelpWritesTheFlagsAndTheCommands(t *testing.T) {
	usage := wantHelp(t, "help")
	for _, f := range serverflags.All() {
		if !strings.Contains(usage, "  "+f.Name()+" ") {
			t.Errorf("the usage does not show the flag %s:\n%s", f.Name(), usage)
		}
	}
	for _, c := range clidefs.Commands() {
		if !strings.Contains(usage, "  "+usageOf(c)+"  ") {
			t.Errorf("the usage does not show the command %s:\n%s", c.Name(), usage)
		}
	}
	for _, flag := range []string{"--help", "-h"} {
		if got := wantHelp(t, "help", flag); got != usage {
			t.Errorf("osmia help %s wrote %q, want the usage of osmia help", flag, got)
		}
	}
	if got := wantHelp(t, "help", "help"); got != usage {
		t.Errorf("osmia help help wrote %q, want the usage of osmia help", got)
	}
}

// Every command has a help, and every form that asks for it writes the same
// help: osmia help <command>, osmia <command> --help, and osmia <command> -h.
// The help of a command that the binary does not implement comes from its
// definition.
func TestEveryCommandHasOneHelpInEveryForm(t *testing.T) {
	for _, c := range clidefs.Commands() {
		t.Run(c.Name(), func(t *testing.T) {
			want := wantHelp(t, append([]string{"help"}, c.Words()...)...)
			for _, flag := range []string{"--help", "-h"} {
				if got := wantHelp(t, append(c.Words(), flag)...); got != want {
					t.Errorf("osmia %s %s wrote %q, want %q", c.Name(), flag, got, want)
				}
			}
			if _, ok := built(c); !ok && !strings.HasPrefix(want, "Usage: osmia "+usageOf(c)+" ") {
				t.Errorf("the help of osmia %s is %q, want its usage from its definition", c.Name(), want)
			}
		})
	}
}

// The first word of commands, such as dlq, has a help that shows every
// command that begins with it. Without --help or -h, it is an error.
func TestGroupHelpShowsItsCommands(t *testing.T) {
	gs := groups()
	if len(gs) == 0 {
		t.Fatal("no command has more than one word")
	}
	for _, g := range gs {
		t.Run(g, func(t *testing.T) {
			want := wantHelp(t, "help", g)
			for _, c := range commandsUnder([]string{g}) {
				if !strings.Contains(want, "  "+usageOf(c)+"  ") {
					t.Errorf("the help of %s does not show osmia %s:\n%s", g, c.Name(), want)
				}
			}
			for _, flag := range []string{"--help", "-h"} {
				if got := wantHelp(t, g, flag); got != want {
					t.Errorf("osmia %s %s wrote %q, want %q", g, flag, got, want)
				}
			}
			if _, _, ok := find([]string{g}); !ok {
				if r := runArgs(t, g); r.code != clidefs.ExitCode3 || r.stdout != "" || r.stderr == "" {
					t.Errorf("osmia %s: exit code %d, stdout %q, stderr %q, want an error and 3", g, r.code.Code(), r.stdout, r.stderr)
				}
			}
		})
	}
}

// --help and -h ask for help only in the place of a flag: the argument after
// a flag that takes a value is its value. In the place of a flag, help wins
// over an error in the other arguments.
func TestHelpFlagOnlyInThePlaceOfAFlag(t *testing.T) {
	for _, args := range [][]string{
		{"sql", "--no-such-flag", "--help"},
		{"sql", "a", "b", "-h"},
		{"sql", "--fence-token", "x", "-h"},
		{"auth", "keygen", "--fence", "-h"},
		{"dlq", "delete", "--limit", "1", "--help"},
		{"jobs", "--tenant", "x", "-h"},
		{"jobs", "--insecure", "-h"},
		{"help", "--help", "--no-such-flag"},
		{"help", "--no-such-flag", "--help"},
		{"help", "unknown", "-h"},
	} {
		wantHelp(t, args...)
	}
	for _, args := range [][]string{
		{"sql", "--page-size", "-h"},
		{"sql", "--format", "--help"},
		{"auth", "keygen", "--format", "-h"},
		{"dlq", "delete", "--where", "--help"},
		{"jobs", "--addr", "-h"},
		{"jobs", "--help=true"},
	} {
		if r := runArgsIn(t, noEnv, args...); r.code != clidefs.ExitCode3 || r.stdout != "" {
			t.Errorf("osmia %q: exit code %d, stdout %q, want an error and 3", args, r.code.Code(), r.stdout)
		}
	}
}

// A word that is not a command is an error with the exit code 3, in osmia
// help and after osmia.
func TestHelpRefusesWhatIsNotACommand(t *testing.T) {
	for _, args := range [][]string{
		{"help", "unknown"},
		{"help", "dlq", "unknown"},
		{"help", "sql", "unknown"},
		{"help", "--no-such-flag"},
		{"unknown", "--help"},
		{"dlq", "unknown", "--help"},
		{"finalize"},
	} {
		r := runArgs(t, args...)
		if r.code != clidefs.ExitCode3 || r.stdout != "" || r.stderr == "" {
			t.Errorf("osmia %q: exit code %d, stdout %q, stderr %q, want an error on the standard error and 3", args, r.code.Code(), r.stdout, r.stderr)
		}
	}
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("broken pipe") }

// A help that cannot be written ends with the exit code 1.
func TestHelpFailsWhenItCannotWrite(t *testing.T) {
	for _, args := range [][]string{{"help"}, {"help", "jobs"}, {"dlq", "--help"}, {"sql", "-h"}} {
		var stderr bytes.Buffer
		code := Run(t.Context(), args, IO{Stdout: failingWriter{}, Stderr: &stderr, LookupEnv: noEnv})
		if code != clidefs.ExitCode1 || !strings.Contains(stderr.String(), "broken pipe") {
			t.Errorf("osmia %q to a broken standard output: exit code %d, stderr %q, want the error and 1", args, code.Code(), stderr.String())
		}
	}
}
