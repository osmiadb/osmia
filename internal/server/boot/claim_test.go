package boot

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/backup"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/server"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/s3fake"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

func bootDeps(dataDir, backupURL string, env map[string]string) (server.Deps, *[]int) {
	var codes []int
	logger := logging.New(&bytes.Buffer{}, slog.LevelInfo)
	return server.Deps{
		Config: config.Config{
			Listen:          "127.0.0.1:0",
			DataDir:         dataDir,
			BackupURL:       backupURL,
			BackupRetention: time.Hour,
		},
		Logger:           logger,
		Clock:            clock.Real{},
		Halt:             halt.New(logger, func(c int) { codes = append(codes, c) }),
		IsolateBackupEnv: true,
		LookupEnv: func(k string) (string, bool) {
			v, ok := env[k]
			return v, ok
		},
	}, &codes
}

func TestBootEmptyWALWithoutIdentityRefusesWhenDestinationUnreachable(t *testing.T) {
	srv := s3fake.New(s3fake.Options{Bucket: "empty-wal", ConditionalMode: s3fake.Conditional412})
	defer srv.Close()
	srv.SetFault(func(*http.Request) s3fake.FaultAction {
		return s3fake.FaultAction{Status: http.StatusServiceUnavailable, Code: "SlowDown", Message: "down"}
	})
	env := map[string]string{
		"AWS_REGION":            "us-east-1",
		"AWS_ACCESS_KEY_ID":     "test-ak",
		"AWS_SECRET_ACCESS_KEY": "test-sk",
		"AWS_ENDPOINT_URL_S3":   srv.URL(),
		"AWS_S3_USE_PATH_STYLE": "true",
	}

	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, node.WALDir), 0o700); err != nil {
		t.Fatal(err)
	}
	d, _ := bootDeps(dir, "s3://empty-wal/p", env)
	err := Run(t.Context(), d)
	if _, ok := errors.AsType[*server.StartupError](err); !ok {
		t.Fatalf("boot.Run with empty wal/ and unreachable destination = %v, want *server.StartupError", err)
	}
}

func TestBootAndCreateAdminTokenRefuseOpenStartWithoutBackupURL(t *testing.T) {
	bdir := t.TempDir()
	store, err := objstore.Open(t.Context(), "file://"+bdir, objstore.Options{FS: vfs.OS{}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	dir := t.TempDir()
	urlName := "file://" + bdir
	records := backup.NewRecordStore(backup.NewFileRecord(vfs.OS{}, dir))
	claimed, err := backup.Claim(t.Context(), backup.ClaimConfig{
		Store: store, URL: urlName, Records: records, FS: vfs.OS{}, Dir: dir, Clock: clock.Real{},
	})
	if err != nil {
		t.Fatalf("backup.Claim: %v", err)
	}

	// Start without --backup-url (no wal/ yet) must refuse and leave only backup-state.
	d, _ := bootDeps(dir, "", nil)
	err = Run(t.Context(), d)
	if _, ok := errors.AsType[*server.StartupError](err); !ok || !strings.Contains(err.Error(), "start the server with --backup-url ") {
		t.Fatalf("boot.Run without --backup-url = %v, want *server.StartupError mentioning backup destination", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 || entries[0].Name() != backup.RecordFile {
		t.Fatalf("entries after refused no-backup boot = %v (err=%v), want only %s", entries, err, backup.RecordFile)
	}

	// Offline create-admin-token must also refuse with the same guidance.
	if _, err := CreateAdminToken(t.Context(), dir); err == nil || !strings.Contains(err.Error(), "start the server with --backup-url ") {
		t.Fatalf("CreateAdminToken = %v, want open-start refusal", err)
	}

	// Opening with --backup-url succeeds and persists the claimed identity in Meta.
	d2, _ := bootDeps(dir, urlName, nil)
	ex := backgroundtest.New(t, clock.Real{})
	n, err := openNode(t.Context(), d2, vfs.OS{}, nil, ex, &backup.Options{
		Store: store, URL: urlName, Retention: time.Hour, Records: records,
	})
	if err != nil {
		t.Fatalf("openNode: %v", err)
	}
	if _, err := n.Lead(t.Context()); err != nil {
		_ = n.Close(t.Context(), false)
		t.Fatalf("Lead with --backup-url after open start: %v", err)
	}
	if got, ok := n.DatabaseHistory().Get(); !ok || got != claimed {
		_ = n.Close(t.Context(), false)
		t.Fatalf("DatabaseHistory = (%v, %v), want %s", got, ok, claimed)
	}
	if err := n.Close(t.Context(), true); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestBootRefusesWhenDirectoryClaimLockHeld(t *testing.T) {
	bdir := t.TempDir()
	dir := t.TempDir()
	lk, err := vfs.OS{}.LockDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lk.Close() }()

	d, _ := bootDeps(dir, "file://"+bdir, nil)
	err = Run(t.Context(), d)
	if _, ok := errors.AsType[*server.StartupError](err); !ok || !strings.Contains(err.Error(), "in use") {
		t.Fatalf("boot.Run with held LockDir = %v, want *server.StartupError saying in use", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("entries after locked dir refusal = %v (err=%v), want empty", entries, err)
	}
}

func TestBootLateClaimRefusesWhenDirectoryClaimLockHeld(t *testing.T) {
	bdir := t.TempDir()
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, node.WALDir), 0o700); err != nil {
		t.Fatal(err)
	}
	lk, err := vfs.OS{}.LockDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lk.Close() }()

	d, codes := bootDeps(dir, "file://"+bdir, nil)
	err = Run(t.Context(), d)
	if _, ok := errors.AsType[*server.StartupError](err); !ok || !strings.Contains(err.Error(), "in use") {
		t.Fatalf("boot.Run with wal/ and held LockDir = %v, want *server.StartupError saying in use", err)
	}
	if len(*codes) != 0 {
		t.Fatalf("halt exit codes = %v, want empty", *codes)
	}
}

func TestBootSIGTERMDuringClaimExitsCleanly(t *testing.T) {
	for _, withWAL := range []bool{false, true} {
		name := "early_claim_without_wal"
		if withWAL {
			name = "late_dbid_claim_with_wal"
		}
		t.Run(name, func(t *testing.T) {
			srv := s3fake.New(s3fake.Options{Bucket: "cancel-claim", ConditionalMode: s3fake.Conditional412})
			defer srv.Close()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			srv.SetFault(func(*http.Request) s3fake.FaultAction {
				cancel()
				return s3fake.FaultAction{Status: http.StatusServiceUnavailable, Code: "SlowDown", Message: "stopping"}
			})
			env := map[string]string{
				"AWS_REGION":            "us-east-1",
				"AWS_ACCESS_KEY_ID":     "test-ak",
				"AWS_SECRET_ACCESS_KEY": "test-sk",
				"AWS_ENDPOINT_URL_S3":   srv.URL(),
				"AWS_S3_USE_PATH_STYLE": "true",
			}
			dir := t.TempDir()
			if withWAL {
				if err := os.Mkdir(filepath.Join(dir, node.WALDir), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			d, codes := bootDeps(dir, "s3://cancel-claim/p", env)
			var log bytes.Buffer
			d.Logger = logging.New(&log, slog.LevelInfo)
			err := Run(ctx, d)
			for _, event := range []string{"server_stopping", "server_stopped"} {
				if !strings.Contains(log.String(), event) {
					t.Errorf("no %s in the log: %s", event, log.String())
				}
			}
			if err != nil {
				t.Fatalf("boot.Run canceled during claim = %v, want nil (clean exit 0)", err)
			}
			if len(*codes) != 0 {
				t.Fatalf("halt exit codes = %v, want empty", *codes)
			}
		})
	}
}

func TestBootNoBackupURLFatalErrorOnCorruptOrUnreadableRecord(t *testing.T) {
	t.Run("corrupt_bytes", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, backup.RecordFile), []byte("corrupt-backup-state"), 0o600); err != nil {
			t.Fatal(err)
		}
		d, codes := bootDeps(dir, "", nil)
		err := Run(t.Context(), d)
		if !slices.Equal(*codes, []int{1}) {
			t.Fatalf("halt exit codes = %v (err=%v), want [1]", *codes, err)
		}
		if _, isStartup := errors.AsType[*server.StartupError](err); isStartup {
			t.Fatalf("corrupt backup-state returned *server.StartupError: %v", err)
		}
		if !errors.Is(err, diskerr.ErrDataCorrupted) {
			t.Fatalf("corrupt backup-state err = %v, want ErrDataCorrupted", err)
		}
	})

	t.Run("read_error", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, backup.RecordFile), []byte("present"), 0o600); err != nil {
			t.Fatal(err)
		}
		d, codes := bootDeps(dir, "", nil)
		d.Disk = &vfstest.HookFS{
			Base: vfs.OS{},
			OnOpen: func(base vfs.FS, name string) (vfs.File, error) {
				if filepath.Base(name) == backup.RecordFile {
					return nil, errors.New("injected read failure")
				}
				return base.Open(name)
			},
		}
		err := Run(t.Context(), d)
		if !slices.Equal(*codes, []int{1}) {
			t.Fatalf("halt exit codes = %v (err=%v), want [1]", *codes, err)
		}
		if _, isStartup := errors.AsType[*server.StartupError](err); isStartup {
			t.Fatalf("unreadable backup-state returned *server.StartupError: %v", err)
		}
		if !errors.Is(err, diskerr.ErrDataCorrupted) {
			t.Fatalf("unreadable backup-state err = %v, want ErrDataCorrupted", err)
		}
	})
}

// wal/ appears after boot.Run looked for it and before the early claim looks.
// The test holds the lock of the WAL, so a claim that goes on cannot serve.
func TestBootEarlyClaimRefusesADatabaseThatAppeared(t *testing.T) {
	bdir, dir := t.TempDir(), t.TempDir()
	walDir := filepath.Join(dir, node.WALDir)
	var walLock io.Closer
	d, _ := bootDeps(dir, "file://"+bdir, nil)
	d.Disk = &vfstest.HookFS{Base: vfs.OS{}, OnLockDir: func(base vfs.FS, name string) (io.Closer, error) {
		if name == dir && walLock == nil {
			if err := os.Mkdir(walDir, 0o700); err != nil {
				return nil, err
			}
			lock, err := base.Lock(filepath.Join(walDir, "LOCK"))
			if err != nil {
				return nil, err
			}
			walLock = lock
		}
		return base.LockDir(name)
	}}
	err := Run(t.Context(), d)
	if walLock == nil {
		t.Fatal("boot.Run did not lock the data directory")
	}
	defer func() { _ = walLock.Close() }()
	_, isStartup := errors.AsType[*server.StartupError](err)
	if _, busy := errors.AsType[*backup.DirInUseError](err); !isStartup || !busy {
		t.Fatalf("boot.Run = %v, want *server.StartupError with *backup.DirInUseError", err)
	}
	if entries, err := os.ReadDir(bdir); err != nil || len(entries) != 0 {
		t.Fatalf("destination after the refusal = %v (err=%v), want empty", entries, err)
	}
}

func TestBootWithBackupURLStopsTheProcessOnACorruptRecord(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, backup.RecordFile), []byte("corrupt-backup-state"), 0o600); err != nil {
		t.Fatal(err)
	}
	d, codes := bootDeps(dir, "file://"+t.TempDir(), nil)
	err := Run(t.Context(), d)
	if !slices.Equal(*codes, []int{1}) || !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Fatalf("boot.Run = %v with exit codes %v, want ErrDataCorrupted and [1]", err, *codes)
	}
}

func TestBootWithBackupURLRefusesAnUnfinishedRestoreBeforeClaiming(t *testing.T) {
	dir, bdir := t.TempDir(), t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "lost+found"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ".osmia-restore-in-progress"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	d, _ := bootDeps(dir, "file://"+bdir, nil)
	err := Run(t.Context(), d)
	if _, ok := errors.AsType[*server.StartupError](err); !ok || !strings.Contains(err.Error(), "did not finish; run it again") {
		t.Fatalf("boot.Run = %v, want *server.StartupError of the unfinished restore", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 2 {
		t.Fatalf("data directory after the refusal = %v (err=%v), want only the mark and lost+found", entries, err)
	}
	if entries, err := os.ReadDir(bdir); err != nil || len(entries) != 0 {
		t.Fatalf("destination after the refusal = %v (err=%v), want empty", entries, err)
	}
}
