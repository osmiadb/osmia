package cli

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/fencetoken"
	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
)

// keygenRun is the result of one run of osmia auth keygen, and the names of
// the environment variables that it read.
type keygenRun struct {
	code   clidefs.ExitCode
	stdout string
	stderr string
	read   []string
}

// runKeygen runs osmia auth keygen with args, the environment env, and the
// random bytes random. The standard output is a terminal when terminal is
// true. The run fails the test when it reads a file or the standard input.
func runKeygen(t *testing.T, args []string, env map[string]string, terminal bool, random io.Reader) keygenRun {
	t.Helper()
	var stdout, stderr bytes.Buffer
	var read []string
	code := runAuthKeygen(args, IO{
		Stdin:          failReader{t, "the standard input"},
		Stdout:         &stdout,
		Stderr:         &stderr,
		StdoutTerminal: terminal,
		LookupEnv: func(name string) (string, bool) {
			read = append(read, name)
			v, ok := env[name]
			return v, ok
		},
		ReadFile: func(name string) ([]byte, error) {
			t.Errorf("osmia auth keygen read the file %q", name)
			return nil, errors.New("no file")
		},
	}, random)
	return keygenRun{code: code, stdout: stdout.String(), stderr: stderr.String(), read: read}
}

// failReader fails the test when it is read: osmia auth keygen reads no
// standard input, and no random byte before it checks its arguments.
type failReader struct {
	t    *testing.T
	what string
}

func (r failReader) Read([]byte) (int, error) {
	r.t.Errorf("osmia auth keygen read %s", r.what)
	return 0, io.EOF
}

// zeros returns a source of random bytes that are all b.
func zeros(b byte) io.Reader { return bytes.NewReader(bytes.Repeat([]byte{b}, 64)) }

// osmia auth keygen writes a static token and the SHA-256 digest of its
// text, or a fence token with --fence, made of 32 random bytes: one JSON
// object on one line, or a table of one row. --format takes precedence over
// OSMIA_FORMAT, and without both the format is table on a terminal and json
// otherwise. The only environment variable that it reads is OSMIA_FORMAT,
// and only without --format.
func TestAuthKeygenWritesATokenInEachFormat(t *testing.T) {
	const static = "osmia_tok_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
	sum := sha256.Sum256([]byte(static))
	digest := hex.EncodeToString(sum[:])
	staticJSON := `{"token":"` + static + `","sha256":"` + digest + `"}` + "\n"
	staticTable := "token" + strings.Repeat(" ", len(static)-len("token")) + " | sha256\n" +
		strings.Repeat("-", len(static)) + "-+-" + strings.Repeat("-", 64) + "\n" +
		static + " | " + digest + "\n(1 row)\n"
	fenceJSON := `{"fence_token":"` + testFenceToken + `"}` + "\n"
	fenceTable := "fence_token\n" + strings.Repeat("-", len(testFenceToken)) + "\n" + testFenceToken + "\n(1 row)\n"

	for _, tc := range []struct {
		args     []string
		env      map[string]string
		terminal bool
		want     string
		read     []string
	}{
		{nil, nil, false, staticJSON, []string{"OSMIA_FORMAT"}},
		{nil, nil, true, staticTable, []string{"OSMIA_FORMAT"}},
		{nil, map[string]string{"OSMIA_FORMAT": "table"}, false, staticTable, []string{"OSMIA_FORMAT"}},
		{nil, map[string]string{"OSMIA_FORMAT": "json"}, true, staticJSON, []string{"OSMIA_FORMAT"}},
		{[]string{"--format", "json"}, map[string]string{"OSMIA_FORMAT": "table"}, true, staticJSON, nil},
		{[]string{"--format=table"}, map[string]string{"OSMIA_FORMAT": "xml"}, false, staticTable, nil},
		{[]string{"--fence=false", "--format", "json"}, nil, false, staticJSON, nil},
		{[]string{"--fence"}, nil, false, fenceJSON, []string{"OSMIA_FORMAT"}},
		{[]string{"--fence=true", "--format", "table"}, nil, false, fenceTable, nil},
		{[]string{"--format", "json", "--fence"}, nil, true, fenceJSON, nil},
	} {
		env := map[string]string{"OSMIA_ADDR": "nowhere", "OSMIA_TENANT": "acme", "OSMIA_FENCE_TOKEN": "bad", "OSMIA_TOKEN": "x"}
		for k, v := range tc.env {
			env[k] = v
		}
		r := runKeygen(t, tc.args, env, tc.terminal, zeros(0))
		if r.code != clidefs.ExitCode0 || r.stdout != tc.want || r.stderr != "" {
			t.Errorf("osmia auth keygen %q, terminal %t: exit code %d, stdout\n%s\nstderr %q, want 0 and\n%s", tc.args, tc.terminal, r.code.Code(), r.stdout, r.stderr, tc.want)
		}
		if !slices.Equal(r.read, tc.read) {
			t.Errorf("osmia auth keygen %q read the environment variables %v, want %v", tc.args, r.read, tc.read)
		}
	}
}

// A token is the base64url encoding of its 32 random bytes, whose last
// character has 0 in its 2 unused bits, and the fence token is one that
// the DB takes.
func TestAuthKeygenEncodesTheRandomBytes(t *testing.T) {
	r := runKeygen(t, []string{"--fence", "--format", "json"}, nil, false, zeros(0xff))
	enc := strings.Repeat("_", 42) + "8"
	want := `{"fence_token":"osmia_fence_` + enc + `"}` + "\n"
	if r.code != clidefs.ExitCode0 || r.stdout != want {
		t.Fatalf("osmia auth keygen --fence of 0xff bytes: exit code %d, stdout %q, want %q", r.code.Code(), r.stdout, want)
	}
	if _, err := fencetoken.Parse(strings.TrimSuffix(strings.TrimPrefix(r.stdout, `{"fence_token":"`), "\"}\n")); err != nil {
		t.Fatalf("the fence token is not one: %v", err)
	}
	r = runKeygen(t, []string{"--format", "json"}, nil, false, zeros(0xff))
	if !strings.HasPrefix(r.stdout, `{"token":"osmia_tok_`+enc+`","sha256":"`) {
		t.Fatalf("osmia auth keygen of 0xff bytes wrote %q", r.stdout)
	}
}

// A failure to read the random bytes ends osmia auth keygen with 1, and it
// writes no token.
func TestAuthKeygenFailsWithoutRandomBytes(t *testing.T) {
	for _, args := range [][]string{nil, {"--fence"}} {
		r := runKeygen(t, args, nil, false, bytes.NewReader(make([]byte, 31)))
		if r.code != clidefs.ExitCode1 || r.stdout != "" || !strings.HasPrefix(r.stderr, "osmia auth keygen: ") {
			t.Errorf("osmia auth keygen %q with 31 random bytes: exit code %d, stdout %q, stderr %q, want 1 and an error", args, r.code.Code(), r.stdout, r.stderr)
		}
	}
}

// Any flag other than --fence, --format, and --help, a wrong value of them,
// a flag twice, and an argument that is not a flag end osmia auth keygen
// with 3, before it reads a random byte.
func TestAuthKeygenRefusesWrongArguments(t *testing.T) {
	for _, tc := range []struct {
		args []string
		env  map[string]string
	}{
		{args: []string{"--addr", "127.0.0.1:7600"}},
		{args: []string{"--tenant", "tk:acme"}},
		{args: []string{"--fence-token", testFenceToken}},
		{args: []string{"--token", "x"}},
		{args: []string{"--tag", "x"}},
		{args: []string{"--data-dir", "x"}},
		{args: []string{"--fence=maybe"}},
		{args: []string{"--fence", "--fence"}},
		{args: []string{"--format", "csv"}},
		{args: []string{"--format", ""}},
		{args: []string{"--format"}},
		{args: []string{"--format", "json", "--format", "json"}},
		{args: []string{"extra"}},
		{args: []string{"--fence", "extra"}},
		{env: map[string]string{"OSMIA_FORMAT": "csv"}},
		{env: map[string]string{"OSMIA_FORMAT": ""}},
	} {
		r := runKeygen(t, tc.args, tc.env, false, failReader{t, "random bytes"})
		if r.code != clidefs.ExitCode3 || r.stdout != "" || !strings.HasPrefix(r.stderr, "osmia auth keygen: ") {
			t.Errorf("osmia auth keygen %q, env %v: exit code %d, stdout %q, stderr %q, want 3 and an error", tc.args, tc.env, r.code.Code(), r.stdout, r.stderr)
		}
		if strings.Contains(r.stderr, testFenceToken) {
			t.Errorf("osmia auth keygen %q wrote the fence token to the standard error: %q", tc.args, r.stderr)
		}
	}
}

// --help and -h write the usage, and make no token.
func TestAuthKeygenHelp(t *testing.T) {
	for _, flag := range []string{"--help", "-h"} {
		r := runKeygen(t, []string{flag}, nil, false, failReader{t, "random bytes"})
		if r.code != clidefs.ExitCode0 || r.stderr != "" {
			t.Fatalf("osmia auth keygen %s: exit code %d, stderr %q", flag, r.code.Code(), r.stderr)
		}
		for _, want := range []string{"Usage: osmia auth keygen [flags]", "--fence", "--format", "OSMIA_FORMAT"} {
			if !strings.Contains(r.stdout, want) {
				t.Errorf("osmia auth keygen %s does not show %q:\n%s", flag, want, r.stdout)
			}
		}
	}
}

// Run dispatches auth keygen to the command, with the random bytes of the
// operating system.
func TestRunDispatchesAuthKeygen(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := Run(t.Context(), []string{"auth", "keygen", "--fence", "--format", "json"}, IO{
		Stdout:    &stdout,
		Stderr:    &stderr,
		LookupEnv: func(string) (string, bool) { return "", false },
	})
	if code != clidefs.ExitCode0 || !strings.HasPrefix(stdout.String(), `{"fence_token":"osmia_fence_`) {
		t.Fatalf("osmia auth keygen --fence: exit code %d, stdout %q, stderr %q", code.Code(), stdout.String(), stderr.String())
	}
}
