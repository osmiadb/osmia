package boot

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/backup"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/cli"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/server"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

func TestRestoreErrorClassificationAndSuccess(t *testing.T) {
	t.Run("bad_url_returns_startup_error", func(t *testing.T) {
		_, err := Restore(t.Context(), RestoreOptions{
			From:    "://not-a-url",
			DataDir: filepath.Join(t.TempDir(), "out"),
		})
		if _, ok := errors.AsType[*server.StartupError](err); !ok {
			t.Fatalf("err = %v, want *server.StartupError (exit code 3)", err)
		}
	})

	t.Run("invalid_path_style_returns_startup_error", func(t *testing.T) {
		_, err := Restore(t.Context(), RestoreOptions{
			From:    "s3://example-bucket/prefix",
			DataDir: filepath.Join(t.TempDir(), "out"),
			LookupEnv: func(key string) (string, bool) {
				if key == "AWS_S3_USE_PATH_STYLE" {
					return "not-a-bool", true
				}
				return "", false
			},
		})
		if _, ok := errors.AsType[*server.StartupError](err); !ok {
			t.Fatalf("err = %v, want *server.StartupError (exit code 3)", err)
		}
	})

	t.Run("empty_archive_returns_non_startup_error", func(t *testing.T) {
		bdir := t.TempDir()
		_, err := Restore(t.Context(), RestoreOptions{
			From:    "file://" + bdir,
			DataDir: filepath.Join(t.TempDir(), "out"),
		})
		if err == nil {
			t.Fatal("expected error restoring empty archive")
		}
		if _, ok := errors.AsType[*server.StartupError](err); ok {
			t.Fatalf("err = %v, want non-*server.StartupError (exit code 1)", err)
		}
		if _, ok := errors.AsType[*backup.ArchiveError](err); !ok {
			t.Fatalf("err = %v, want *backup.ArchiveError", err)
		}
	})

	t.Run("success_returns_typed_database_id", func(t *testing.T) {
		bdir := t.TempDir()
		srcDir := filepath.Join(t.TempDir(), "src")
		dstDir := filepath.Join(t.TempDir(), "restored")

		var srcDBID ids.DatabaseID
		synctest.Test(t, func(t *testing.T) {
			ctx := t.Context()
			store, err := objstore.Open(ctx, "file://"+bdir, objstore.Options{FS: vfs.OS{}})
			if err != nil {
				t.Fatal(err)
			}
			clk := clock.NewVirtual(clock.Real{})
			logger := logging.New(&bytes.Buffer{}, slog.LevelInfo)
			h := halt.New(logger, func(int) {})
			ex := backgroundtest.New(t, clk)
			n, err := openNode(ctx, server.Deps{
				Config: config.Config{DataDir: srcDir},
				Logger: logger,
				Clock:  clk,
				Halt:   h,
			}, vfs.OS{}, nil, ex, &backup.Options{Store: store, URL: "file://" + bdir, Retention: time.Hour})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := n.Lead(ctx); err != nil {
				_ = n.Close(ctx, false)
				t.Fatal(err)
			}
			srcHist, ok := n.DatabaseHistory().Get()
			if !ok {
				_ = n.Close(ctx, false)
				t.Fatal("source DatabaseHistory missing after Lead")
			}
			srcDBID = srcHist.DatabaseID()
			synctest.Wait()
			_ = ex.RunUntilQuiet()
			synctest.Wait()
			// Without this, a backup that never ran shows only as a failed
			// restore, far from its cause.
			r, err := backup.OpenSnapshotReader(ctx, store)
			if err != nil {
				_ = n.Close(ctx, false)
				t.Fatalf("no restorable commit before close: %v", err)
			}
			if err := r.Close(); err != nil {
				t.Fatal(err)
			}
			if err := n.Close(ctx, true); err != nil {
				t.Fatal(err)
			}
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
		})

		res, err := Restore(t.Context(), RestoreOptions{
			From:    "file://" + bdir,
			DataDir: dstDir,
			ToTime:  opt.None[time.Time](),
		})
		if err != nil {
			t.Fatalf("Restore: %v", err)
		}
		if err := res.DatabaseHistory.Validate(); err != nil || res.DatabaseHistory.Number() != 1 {
			t.Fatalf("Restore DatabaseHistory = %v (validate=%v), want valid with number 1", res.DatabaseHistory, err)
		}
		if res.DatabaseHistory.DatabaseID() == srcDBID {
			t.Fatalf("Restore DatabaseID %s matches source", srcDBID)
		}
		synctest.Test(t, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewVirtual(clock.Real{})
			logger := logging.New(&bytes.Buffer{}, slog.LevelInfo)
			h := halt.New(logger, func(int) {})
			ex := backgroundtest.New(t, clk)
			n, err := openNode(ctx, server.Deps{
				Config: config.Config{DataDir: dstDir},
				Logger: logger,
				Clock:  clk,
				Halt:   h,
			}, vfs.OS{}, nil, ex, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := n.Lead(ctx); err != nil {
				_ = n.Close(ctx, false)
				t.Fatal(err)
			}
			dstHist, ok := n.DatabaseHistory().Get()
			if !ok || dstHist != res.DatabaseHistory {
				_ = n.Close(ctx, false)
				t.Fatalf("booted restored DatabaseHistory = (%v, %v), want %v", dstHist, ok, res.DatabaseHistory)
			}
			if err := n.Close(ctx, true); err != nil {
				t.Fatal(err)
			}
		})
		if res.CutTime.IsZero() {
			t.Fatal("Restore returned zero CutTime")
		}
		if res.ShardCount < 2 {
			t.Fatalf("ShardCount = %d, want at least 2", res.ShardCount)
		}
		if _, err := os.Stat(filepath.Join(dstDir, "shards", "meta")); err != nil {
			t.Fatalf("restored meta shard dir missing: %v", err)
		}
		if _, err := os.Stat(filepath.Join(dstDir, "wal")); err != nil {
			t.Fatalf("restored wal dir missing: %v", err)
		}
	})

	t.Run("server_refuses_unfinished_restore_mark_with_startup_error", func(t *testing.T) {
		halfDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(halfDir, ".osmia-restore-in-progress"), nil, 0o600); err != nil {
			t.Fatal(err)
		}
		logger := logging.New(&bytes.Buffer{}, slog.LevelInfo)
		h := halt.New(logger, func(int) {})
		err := Run(t.Context(), server.Deps{
			Config: config.Config{DataDir: halfDir, Listen: "127.0.0.1:0"},
			Logger: logger,
			Clock:  clock.Real{},
			Halt:   h,
		})
		if _, ok := errors.AsType[*server.StartupError](err); !ok {
			t.Fatalf("Run err = %v, want *server.StartupError (exit code 3)", err)
		}
	})
}

type bootOffsetClock struct {
	base   clock.Clock
	mu     sync.Mutex
	offset time.Duration
}

func (c *bootOffsetClock) WallNow() clock.Wall {
	c.mu.Lock()
	off := c.offset
	c.mu.Unlock()
	return c.base.WallNow().Add(off)
}

func (c *bootOffsetClock) MonoNow() clock.Mono { return c.base.MonoNow() }

func (c *bootOffsetClock) setOffset(d time.Duration) {
	c.mu.Lock()
	c.offset = d
	c.mu.Unlock()
}

func TestBootRestoreAndCLIClockWentBackNotice(t *testing.T) {
	bdir := t.TempDir()
	srcDir := filepath.Join(t.TempDir(), "src")
	dstDir := filepath.Join(t.TempDir(), "restored")

	var target time.Time
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		store, err := objstore.Open(ctx, "file://"+bdir, objstore.Options{FS: vfs.OS{}})
		if err != nil {
			t.Fatal(err)
		}
		sc := &bootOffsetClock{base: clock.Real{}}
		// Start wall 1h ahead so the first commit's stamp exceeds the later dates.
		sc.setOffset(time.Hour)
		v := clock.NewVirtual(sc)
		logger := logging.New(&bytes.Buffer{}, slog.LevelInfo)
		h := halt.New(logger, func(int) {})
		ex1 := backgroundtest.New(t, v)
		n1, err := openNode(ctx, server.Deps{
			Config: config.Config{DataDir: srcDir},
			Logger: logger,
			Clock:  v,
			Halt:   h,
		}, vfs.OS{}, nil, ex1, &backup.Options{Store: store, URL: "file://" + bdir, Retention: 24 * time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := n1.Lead(ctx); err != nil {
			_ = n1.Close(ctx, false)
			t.Fatal(err)
		}
		synctest.Wait()
		_ = ex1.RunUntilQuiet()
		synctest.Wait()
		r0, err := backup.OpenSnapshotReader(ctx, store)
		if err != nil {
			_ = n1.Close(ctx, false)
			t.Fatalf("no restorable commit while clock is ahead: %v", err)
		}
		if err := r0.Close(); err != nil {
			_ = n1.Close(ctx, false)
			t.Fatal(err)
		}
		if err := n1.Close(ctx, true); err != nil {
			t.Fatal(err)
		}

		// Reopen after stepping wall back by 1h so the watermark floor keeps
		// stamps 1h ahead while the new commits carry wall dates near t0.
		sc.setOffset(0)
		ex2 := backgroundtest.New(t, v)
		n2, err := openNode(ctx, server.Deps{
			Config: config.Config{DataDir: srcDir},
			Logger: logger,
			Clock:  v,
			Halt:   h,
		}, vfs.OS{}, nil, ex2, &backup.Options{Store: store, URL: "file://" + bdir, Retention: 24 * time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := n2.Lead(ctx); err != nil {
			_ = n2.Close(ctx, false)
			t.Fatal(err)
		}
		synctest.Wait()
		_ = ex2.RunUntilQuiet()
		synctest.Wait()
		r1, err := backup.OpenSnapshotReader(ctx, store)
		if err != nil {
			_ = n2.Close(ctx, false)
			t.Fatalf("no restorable commit after stepping clock back: %v", err)
		}
		afterBack := time.Unix(0, int64(r1.Window().TSafe)).UTC()
		if err := r1.Close(); err != nil {
			_ = n2.Close(ctx, false)
			t.Fatal(err)
		}
		target = afterBack.Add(30 * time.Second)
		backgroundtest.RunFor(t, ex2, v, 65*time.Second)
		if err := n2.Close(ctx, true); err != nil {
			t.Fatal(err)
		}
		if err := store.Close(); err != nil {
			t.Fatal(err)
		}
	})

	var stdout, stderr bytes.Buffer
	code := cli.Run(t.Context(), []string{
		"restore",
		"--from", "file://" + bdir,
		"--data-dir", dstDir,
		"--to-time", target.Format(time.RFC3339Nano),
	}, cli.IO{
		Stdout:    &stdout,
		Stderr:    &stderr,
		LookupEnv: func(string) (string, bool) { return "", false },
		Restore: func(ctx context.Context, req cli.RestoreRequest) (cli.RestoreResult, error) {
			res, err := Restore(ctx, RestoreOptions{
				From:    req.From,
				DataDir: req.DataDir,
				ToTime:  req.ToTime,
				Quiesce: req.Quiesce,
			})
			if err != nil {
				return cli.RestoreResult{}, err
			}
			return cli.RestoreResult{
				DatabaseID:    res.DatabaseHistory.DatabaseID(),
				CutTime:       res.CutTime,
				ShardCount:    res.ShardCount,
				ClockWentBack: res.ClockWentBack,
			}, nil
		},
	})
	if code != clidefs.ExitCode0 {
		t.Fatalf("cli restore exit code = %d, stderr = %q", code.Code(), stderr.String())
	}
	wantTarget := target.Format(time.RFC3339Nano)
	if !strings.Contains(stdout.String(), "clock went back") || !strings.Contains(stdout.String(), wantTarget) {
		t.Fatalf("stdout = %q, want clock-went-back notice naming %s", stdout.String(), wantTarget)
	}
}
