package cli

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
)

func TestCreateAdminTokenCLI(t *testing.T) {
	var gotDir string
	var stdout, stderr bytes.Buffer
	code := Run(t.Context(), []string{"create-admin-token", "--data-dir", "/var/lib/osmia"}, IO{
		Stdout: &stdout,
		Stderr: &stderr,
		LookupEnv: func(k string) (string, bool) {
			if k == "OSMIA_DATA_DIR" {
				return "/env/dir", true
			}
			return "", false
		},
		CreateAdminToken: func(_ context.Context, dataDir string) (string, error) {
			gotDir = dataDir
			return dataDir + "/admin-token", nil
		},
	})
	if code != clidefs.ExitCode0 || gotDir != "/var/lib/osmia" || stdout.String() != "/var/lib/osmia/admin-token\n" || stderr.Len() != 0 {
		t.Fatalf("flag override = (code=%d, dir=%q, out=%q, err=%q)", code.Code(), gotDir, stdout.String(), stderr.String())
	}

	stdout.Reset()
	stderr.Reset()
	code = Run(t.Context(), []string{"create-admin-token"}, IO{
		Stdout: &stdout,
		Stderr: &stderr,
		LookupEnv: func(k string) (string, bool) {
			if k == "OSMIA_DATA_DIR" {
				return "/env/dir", true
			}
			return "", false
		},
		CreateAdminToken: func(_ context.Context, dataDir string) (string, error) {
			gotDir = dataDir
			return dataDir + "/admin-token", nil
		},
	})
	if code != clidefs.ExitCode0 || gotDir != "/env/dir" || stdout.String() != "/env/dir/admin-token\n" {
		t.Fatalf("env dir = (code=%d, dir=%q, out=%q, err=%q)", code.Code(), gotDir, stdout.String(), stderr.String())
	}

	stdout.Reset()
	stderr.Reset()
	code = Run(t.Context(), []string{"create-admin-token"}, IO{
		Stdout:    &stdout,
		Stderr:    &stderr,
		LookupEnv: noEnv,
		CreateAdminToken: func(context.Context, string) (string, error) {
			return "", errors.New("wal missing")
		},
	})
	if code != clidefs.ExitCode1 || stdout.Len() != 0 || !strings.Contains(stderr.String(), "wal missing") {
		t.Fatalf("error case = (code=%d, out=%q, err=%q)", code.Code(), stdout.String(), stderr.String())
	}

	for _, tc := range []struct {
		args []string
		env  map[string]string
	}{
		{args: []string{"extra"}},
		{args: []string{"--addr", "127.0.0.1:7600"}},
		{args: []string{"--token", "x"}},
		{args: []string{"--format", "json"}},
		{args: []string{"--data-dir", ""}},
		{env: map[string]string{"OSMIA_DATA_DIR": ""}},
	} {
		stdout.Reset()
		stderr.Reset()
		called := false
		code = Run(t.Context(), append([]string{"create-admin-token"}, tc.args...), IO{
			Stdout: &stdout,
			Stderr: &stderr,
			LookupEnv: func(k string) (string, bool) {
				v, ok := tc.env[k]
				return v, ok
			},
			CreateAdminToken: func(context.Context, string) (string, error) {
				called = true
				return "", nil
			},
		})
		if code != clidefs.ExitCode3 || called || stdout.Len() != 0 || stderr.Len() == 0 {
			t.Errorf("create-admin-token %v env %v = (code=%d, called=%t, out=%q, err=%q), want 3 not called", tc.args, tc.env, code.Code(), called, stdout.String(), stderr.String())
		}
	}
}
