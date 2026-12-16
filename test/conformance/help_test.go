package conformance

import (
	"os"
	"strings"
	"testing"
)

// helpEnv is an environment whose settings are all wrong: a server that
// read them would not start, and a command that read them would fail. The
// help reads none of them.
var helpEnv = []string{
	"OSMIA_CONFIG=no-such-file.toml",
	"OSMIA_LISTEN=example.com:7600",
	"OSMIA_IN_MEMORY=yes",
	"OSMIA_ADDR=not an address",
	"OSMIA_FORMAT=yaml",
	"OSMIA_TENANT=x",
}

// osmia help, and --help or -h in the place of a flag, write the usage to the
// standard output, and exit with 0. They read no setting, and touch no
// server and no data directory. The help of a command that the binary does
// not implement is also written, and so is the list of the commands that
// begin with one word.
func TestHelpWritesTheUsage(t *testing.T) {
	parallel(t)
	for _, args := range [][]string{
		{"--help"},
		{"-h"},
		{"--in-memory", "-h"},
		{"--listen", "example.com:7600", "--help"},
		{"--no-such-flag", "--help"},
		{"help"},
		{"help", "--help"},
		{"help", "sql"},
		{"sql", "--help"},
		{"sql", "-h"},
		{"sql", "--no-such-flag", "-h"},
		{"help", "dlq", "redrive"},
		{"dlq", "redrive", "--help"},
		{"auth", "keygen", "-h"},
		{"help", "dlq"},
		{"dlq", "--help"},
		{"migrate", "-h"},
		{"cluster", "--help"},
		{"auth", "-h"},
		{"schema", "--help"},
		{"jobs", "--help"},
		{"help", "jobs", "wait"},
		{"cluster", "add", "-h"},
		{"version", "--help"},
		{"status", "--help"},
	} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			dir := t.TempDir()
			r := runCLIIn(t, dir, args, helpEnv, "")
			r.wantExit(t, 0)
			if r.stdout == "" || r.stderr != "" {
				t.Errorf("osmia %q wrote %q to the standard output and %q to the standard error, want the usage on the standard output only", args, r.stdout, r.stderr)
			}
			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			if len(entries) != 0 {
				t.Errorf("osmia %q made %d entries in its working directory, want none", args, len(entries))
			}
		})
	}
}

// --help and -h ask for the usage only in the place of a flag. The argument
// after a flag that takes a value is the value of that flag.
func TestHelpFlagAfterAFlagIsItsValue(t *testing.T) {
	parallel(t)
	t.Run("server", func(t *testing.T) {
		configRefused(t, []string{"--in-memory", "--listen", listenAnyPort, "--log-level", "-h"}, nil)
	})
	t.Run("sql", func(t *testing.T) {
		r := runCLI(t, []string{"sql", "--page-size", "-h", "-c", "SELECT 1", "--addr", closedAddress}, nil, "")
		r.wantExit(t, 3)
		if r.stdout != "" {
			t.Errorf("osmia sql --page-size -h wrote %q to the standard output, want nothing", r.stdout)
		}
	})
}

// osmia help with a word that is not a command writes an error to the
// standard error, and exits with 3.
func TestHelpRefusesAWordThatIsNotACommand(t *testing.T) {
	parallel(t)
	for _, args := range [][]string{
		{"help", "unknown"},
		{"help", "dlq", "unknown"},
		{"help", "sql", "unknown"},
		{"help", "--no-such-flag"},
	} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			r := runCLI(t, args, nil, "")
			r.wantExit(t, 3)
			if r.stdout != "" || r.stderr == "" {
				t.Errorf("osmia %q wrote %q to the standard output and %q to the standard error, want an error on the standard error only", args, r.stdout, r.stderr)
			}
		})
	}
}
