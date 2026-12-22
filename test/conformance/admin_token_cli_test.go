package conformance

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestAdminTokenCLIRotationAndGuards(t *testing.T) {
	parallel(t)

	// Extra positional arg -> exit 3.
	r := runCLI(t, []string{"create-admin-token", "extra"}, nil, "")
	r.wantExit(t, 3)

	// Missing data dir -> exit 1 without creating it.
	missingDir := filepath.Join(t.TempDir(), "missing")
	r = runCLI(t, []string{"create-admin-token", "--data-dir", missingDir}, nil, "")
	r.wantExit(t, 1)
	if _, err := os.Stat(missingDir); !os.IsNotExist(err) {
		t.Fatalf("create-admin-token created missing dir %s: %v", missingDir, err)
	}

	// Start a persistent server with --auth to bootstrap the initial admin token.
	dir := filepath.Join(t.TempDir(), "data")
	s := &osmiaServer{p: startOsmia(t, []string{"--data-dir", dir, "--listen", listenAnyPort, "--auth"}, nil)}
	s.addr = s.p.awaitStarted(t)

	// Live server holds LOCK -> exit 1.
	r = runCLI(t, []string{"create-admin-token", "--data-dir", dir}, nil, "")
	r.wantExit(t, 1)

	if code := s.stop(t); code != 0 {
		t.Fatalf("osmia exited with %d, want 0", code)
	}

	tokPath := filepath.Join(dir, "admin-token")
	oldBytes, err := os.ReadFile(tokPath)
	if err != nil {
		t.Fatal(err)
	}
	oldTok := string(oldBytes)

	// Offline rotation succeeds, writes 0600 file, outputs only path (never token).
	r = runCLI(t, []string{"create-admin-token", "--data-dir", dir}, nil, "")
	r.wantExit(t, 0)
	info, err := os.Stat(tokPath)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("admin-token mode = %o, want 0600", info.Mode().Perm())
	}
	newBytes, err := os.ReadFile(tokPath)
	if err != nil {
		t.Fatal(err)
	}
	newTok := string(newBytes)
	if newTok == oldTok {
		t.Fatal("create-admin-token did not rotate the token")
	}
	if strings.Contains(r.stdout+r.stderr, newTok) {
		t.Fatal("create-admin-token printed the raw token")
	}
	if strings.TrimSpace(r.stdout) != tokPath {
		t.Fatalf("create-admin-token stdout = %q, want %q", r.stdout, tokPath)
	}

	// Restart server: old token rejected, new token accepted.
	s2 := &osmiaServer{p: startOsmia(t, []string{"--data-dir", dir, "--listen", listenAnyPort, "--auth"}, nil)}
	s2.addr = s2.p.awaitStarted(t)
	defer func() {
		if code := s2.stop(t); code != 0 {
			t.Fatalf("restarted osmia exited with %d, want 0", code)
		}
	}()
	runCLI(t, []string{"sql", "--addr", s2.addr, "--token", oldTok, "-c", "SELECT 1"}, nil, "").wantExit(t, 1)
	r = runCLI(t, []string{"sql", "--addr", s2.addr, "--token", newTok, "--format", "json", "-c", "SELECT 1 AS ok"}, nil, "")
	r.wantExit(t, 0)
	if recs := r.jsonRecords(t); len(recs) != 1 || recs[0]["ok"] != float64(1) {
		t.Fatalf("sql after rotation records = %v, want [{ok:1}]", recs)
	}
}
