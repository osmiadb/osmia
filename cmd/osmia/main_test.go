package main

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/cli"
	"github.com/osmiadb/osmia/internal/environment/clock"
	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/server"
	"github.com/osmiadb/osmia/internal/server/boot"
)

// aheadClock is the real clock with its wall time moved by ahead.
type aheadClock struct {
	clock.Real
	ahead time.Duration
}

func (c aheadClock) WallNow() clock.Wall { return c.Real.WallNow().Add(c.ahead) }

// stopOnStart is a log output that stops the server when it has started.
type stopOnStart struct {
	log  bytes.Buffer
	stop context.CancelFunc
}

func (w *stopOnStart) Write(p []byte) (int, error) {
	if bytes.Contains(p, []byte(`"server_started"`)) {
		w.stop()
	}
	return w.log.Write(p)
}

// runServerOnce starts a server that backs up to url, and stops it. The stop
// sends the rest of the backup.
func runServerOnce(t *testing.T, dataDir, url string, ahead time.Duration) {
	t.Helper()
	cfg, err := config.Load(
		[]string{"--data-dir", dataDir, "--listen", "127.0.0.1:0", "--backup-url", url},
		func(string) (string, bool) { return "", false },
		os.ReadFile,
	)
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	out := &stopOnStart{stop: stop}
	logger := logging.New(out, slog.LevelInfo)
	err = boot.Run(ctx, server.Deps{
		Config: cfg,
		Logger: logger,
		Clock:  aheadClock{ahead: ahead},
		Halt:   halt.New(logger, func(int) {}),
	})
	if err != nil {
		t.Fatalf("run server: %v\n%s", err, out.log.String())
	}
}

func TestRestoreSaysThatTheClockWentBack(t *testing.T) {
	srcDir := filepath.Join(t.TempDir(), "src")
	url := "file://" + t.TempDir()

	// The first run has a clock one hour ahead. The later runs have the
	// corrected clock, and their stamps stay above those of the first run.
	runServerOnce(t, srcDir, url, time.Hour)
	runServerOnce(t, srcDir, url, 0)
	target := clock.Real{}.WallNow().Time()
	// A later commit, so that the target is inside the restorable range.
	runServerOnce(t, srcDir, url, 0)

	var stdout, stderr bytes.Buffer
	code := cli.Run(t.Context(), []string{
		"restore",
		"--from", url,
		"--data-dir", filepath.Join(t.TempDir(), "restored"),
		"--to-time", target.Format(time.RFC3339Nano),
	}, cli.IO{
		Stdout:    &stdout,
		Stderr:    &stderr,
		LookupEnv: func(string) (string, bool) { return "", false },
		Restore:   runRestore,
	})
	if code != clidefs.ExitCode0 {
		t.Fatalf("restore exit code = %d, stderr = %q", code.Code(), stderr.String())
	}
	want := "warning: the clock went back before " + target.Format(time.RFC3339Nano) + "; restored the later state\n"
	if !strings.Contains(stdout.String(), want) {
		t.Fatalf("restore stdout = %q, want %q", stdout.String(), want)
	}
}
