package conformance

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"strings"
	"testing"
)

// The tests in this file run osmia auth keygen, which needs no server, and
// pass the fence token that it makes to osmia sql and osmia dlq.

// keygenEnv is an environment that names a server, a tenant, a token, and a
// fence token that is not one. osmia auth keygen reads none of them.
var keygenEnv = []string{
	"OSMIA_ADDR=" + closedAddress,
	"OSMIA_TENANT=tk_string:acme",
	"OSMIA_TOKEN=x",
	"OSMIA_FENCE_TOKEN=not_a_fence_token",
	"OSMIA_TAG=x",
}

// keygenCLI runs osmia auth keygen with args in keygenEnv and the more
// variables env.
func keygenCLI(t *testing.T, env []string, args ...string) cliRun {
	t.Helper()
	return runCLI(t, append([]string{"auth", "keygen"}, args...), append(append([]string{}, keygenEnv...), env...), "")
}

// randomPart returns the 32 bytes that the part of a token after prefix
// encodes. It fails the test unless the part is 43 characters of base64url
// without padding, in the canonical encoding: the 2 bits that no byte uses
// are 0.
func randomPart(t *testing.T, token, prefix string) []byte {
	t.Helper()
	part, ok := strings.CutPrefix(token, prefix)
	if !ok || len(part) != 43 {
		t.Fatalf("the token %q is not %s and 43 characters", token, prefix)
	}
	b, err := base64.RawURLEncoding.Strict().DecodeString(part)
	if err != nil || len(b) != 32 {
		t.Fatalf("the token %q does not encode 32 bytes in canonical base64url: %v", token, err)
	}
	return b
}

// keygenJSON runs osmia auth keygen with args, and returns its one JSON
// object. It fails the test unless the run writes exactly one line with
// exactly the members keys.
func keygenJSON(t *testing.T, env []string, keys []string, args ...string) map[string]any {
	t.Helper()
	r := keygenCLI(t, env, args...)
	r.wantExit(t, 0)
	if strings.Count(r.stdout, "\n") != 1 || !strings.HasSuffix(r.stdout, "}\n") {
		t.Fatalf("osmia auth keygen %q wrote %q, want one JSON object on one line", args, r.stdout)
	}
	recs := r.jsonRecords(t)
	if len(recs[0]) != len(keys) {
		t.Fatalf("osmia auth keygen %q wrote %v, want the members %v", args, recs[0], keys)
	}
	for _, k := range keys {
		if _, ok := recs[0][k].(string); !ok {
			t.Fatalf("osmia auth keygen %q wrote %v, want the string member %q", args, recs[0], k)
		}
	}
	return recs[0]
}

// osmia auth keygen writes a static token and the SHA-256 digest of its
// text in 64 lower case hex digits, and osmia auth keygen --fence writes a
// fence token, each made of 32 random bytes. --format json writes one JSON
// object on one line, and --format table a table; OSMIA_FORMAT sets the
// format without --format, and json is the default when the standard output
// is not a terminal. Each run makes a new token. The command touches no
// server, and reads no other environment variable.
func TestAuthKeygenCLIWritesNewTokens(t *testing.T) {
	parallel(t)
	seen := map[string]bool{}
	for _, run := range []struct {
		env  []string
		args []string
	}{
		{nil, nil},
		{nil, []string{"--format", "json"}},
		{[]string{"OSMIA_FORMAT=json"}, nil},
		{[]string{"OSMIA_FORMAT=table"}, []string{"--format=json"}},
	} {
		rec := keygenJSON(t, run.env, []string{"token", "sha256"}, run.args...)
		token, digest := rec["token"].(string), rec["sha256"].(string)
		randomPart(t, token, "osmia_tok_")
		sum := sha256.Sum256([]byte(token))
		if digest != hex.EncodeToString(sum[:]) {
			t.Errorf("the sha256 %q is not the lower case hex SHA-256 digest of the token", digest)
		}
		if seen[token] {
			t.Errorf("osmia auth keygen made the token %q twice", token)
		}
		seen[token] = true

		rec = keygenJSON(t, run.env, []string{"fence_token"}, append([]string{"--fence"}, run.args...)...)
		fence := rec["fence_token"].(string)
		if len(fence) != 55 {
			t.Errorf("the fence token has %d bytes, want 55", len(fence))
		}
		randomPart(t, fence, "osmia_fence_")
		if seen[fence] {
			t.Errorf("osmia auth keygen --fence made the token %q twice", fence)
		}
		seen[fence] = true
	}

	for _, run := range []struct {
		env  []string
		args []string
	}{
		{nil, []string{"--format", "table"}},
		{[]string{"OSMIA_FORMAT=table"}, nil},
		{[]string{"OSMIA_FORMAT=json"}, []string{"--format=table"}},
	} {
		r := keygenCLI(t, run.env, run.args...)
		r.wantExit(t, 0)
		lines := strings.Split(strings.TrimSuffix(r.stdout, "\n"), "\n")
		if len(lines) < 3 || !strings.HasPrefix(lines[0], "token") || !strings.Contains(lines[0], "sha256") {
			t.Fatalf("osmia auth keygen %q in a table wrote %q, want the columns token and sha256", run.args, r.stdout)
		}
		cells := strings.Split(lines[2], " | ")
		if len(cells) != 2 {
			t.Fatalf("the row of the table is %q, want a token and a digest", lines[2])
		}
		token := strings.TrimSpace(cells[0])
		randomPart(t, token, "osmia_tok_")
		if sum := sha256.Sum256([]byte(token)); cells[1] != hex.EncodeToString(sum[:]) {
			t.Errorf("the table row %q does not hold the SHA-256 digest of its token", lines[2])
		}

		r = keygenCLI(t, run.env, append([]string{"--fence"}, run.args...)...)
		r.wantExit(t, 0)
		lines = strings.Split(strings.TrimSuffix(r.stdout, "\n"), "\n")
		if len(lines) < 3 || strings.TrimSpace(lines[0]) != "fence_token" {
			t.Fatalf("osmia auth keygen --fence %q in a table wrote %q, want the column fence_token", run.args, r.stdout)
		}
		randomPart(t, lines[2], "osmia_fence_")
	}
}

// osmia auth keygen takes only --fence, --format, and --help: any other
// flag, including the common options of the remote commands, a wrong value
// of --fence or of --format, and an argument that is not a flag end it with
// 3, and it writes no token.
func TestAuthKeygenCLIRefusesWrongArguments(t *testing.T) {
	parallel(t)
	for _, tc := range []struct {
		env  []string
		args []string
	}{
		{args: []string{"--addr", "127.0.0.1:7600"}},
		{args: []string{"--tenant", "tk_string:acme"}},
		{args: []string{"--fence-token", "x"}},
		{args: []string{"--token", "x"}},
		{args: []string{"--tag", "x"}},
		{args: []string{"--fence=yes"}},
		{args: []string{"--format", "csv"}},
		{args: []string{"--format"}},
		{args: []string{"extra"}},
		{args: []string{"--fence", "extra"}},
		{env: []string{"OSMIA_FORMAT=csv"}},
	} {
		r := keygenCLI(t, tc.env, tc.args...)
		r.wantExit(t, 3)
		if r.stdout != "" || r.stderr == "" {
			t.Errorf("osmia auth keygen %q, env %q wrote %q to the standard output and %q to the standard error, want only an error", tc.args, tc.env, r.stdout, r.stderr)
		}
	}
	for _, flag := range []string{"--help", "-h"} {
		r := keygenCLI(t, nil, flag)
		r.wantExit(t, 0)
		if !strings.Contains(r.stdout, "--fence") || strings.Contains(r.stdout, "osmia_") {
			t.Errorf("osmia auth keygen %s wrote %q, want the usage and no token", flag, r.stdout)
		}
	}
}

// osmia sql takes the fence token that osmia auth keygen --fence makes,
// from --fence-token and from OSMIA_FENCE_TOKEN, and tries to reach the
// server. A value that is not a fence token in its canonical form ends it
// with 3 before it connects, and the error does not show the value. An
// empty --fence-token takes precedence over OSMIA_FENCE_TOKEN.
func TestAuthKeygenCLIFenceTokenGoesToOsmiaSQL(t *testing.T) {
	parallel(t)
	fence := keygenJSON(t, nil, []string{"fence_token"}, "--fence")["fence_token"].(string)
	sql := []string{"sql", "--addr", closedAddress, "--tenant", "tk_string:acme", "-c", "SELECT 1"}
	runCLI(t, append(sql, "--fence-token", fence), nil, "").wantExit(t, 1)
	runCLI(t, sql, []string{"OSMIA_FENCE_TOKEN=" + fence}, "").wantExit(t, 1)

	nonCanonical := fence[:54] + "B"
	if fence[54] == 'B' {
		nonCanonical = fence[:54] + "C"
	}
	for _, bad := range []string{
		"x",
		"osmia_fence_",
		"osmia_tok_" + fence[len("osmia_fence_"):],
		fence + "A",
		nonCanonical,
	} {
		for _, run := range []struct {
			args []string
			env  []string
		}{
			{args: []string{"--fence-token", bad}},
			{env: []string{"OSMIA_FENCE_TOKEN=" + bad}},
		} {
			r := runCLI(t, append(append([]string{}, sql...), run.args...), run.env, "")
			r.wantExit(t, 3)
			if len(bad) > len("osmia_fence_") && strings.Contains(r.stdout+r.stderr, bad) {
				t.Errorf("osmia sql with the fence token %q wrote the value: %q %q", bad, r.stdout, r.stderr)
			}
		}
	}
	runCLI(t, append(append([]string{}, sql...), "--fence-token", ""), []string{"OSMIA_FENCE_TOKEN=x"}, "").wantExit(t, 1)
}
