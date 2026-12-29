package boot

import (
	"bytes"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/backup"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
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
