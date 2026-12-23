package boot

import (
	"bytes"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"

	"connectrpc.com/connect/v2"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/fencetoken"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/server"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

func TestCreateAdminTokenOfflineRotationAndGuards(t *testing.T) {
	missingDir := filepath.Join(t.TempDir(), "missing")
	if _, err := CreateAdminToken(t.Context(), missingDir); err == nil {
		t.Fatal("CreateAdminToken succeeded for missing dir")
	}
	if _, err := os.Stat(missingDir); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("missing dir was created: %v", err)
	}

	dir := filepath.Join(t.TempDir(), "data")
	clk := clock.Real{}
	logger := logging.New(&bytes.Buffer{}, slog.LevelInfo)
	h := halt.New(logger, func(int) {})
	ex := backgroundtest.New(t, clk)
	n, err := openNode(t.Context(), server.Deps{
		Config: config.Config{DataDir: dir, Auth: true},
		Logger: logger,
		Clock:  clk,
		Halt:   h,
	}, vfs.OS{}, nil, ex, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := n.Lead(t.Context()); err != nil {
		_ = n.Close(t.Context(), false)
		t.Fatal(err)
	}
	if err := n.BootstrapAdmin(t.Context(), opt.None[fencetoken.StaticDigest]()); err != nil {
		_ = n.Close(t.Context(), false)
		t.Fatal(err)
	}
	if _, err := CreateAdminToken(t.Context(), dir); err == nil {
		_ = n.Close(t.Context(), false)
		t.Fatal("CreateAdminToken succeeded while node held LOCK")
	}
	if err := n.Close(t.Context(), true); err != nil {
		t.Fatal(err)
	}

	tokPath := filepath.Join(dir, node.AdminTokenFileName)
	oldRaw, err := os.ReadFile(tokPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fencetoken.ParseStaticToken(string(oldRaw)); err != nil {
		t.Fatal(err)
	}

	gotPath, err := CreateAdminToken(t.Context(), dir)
	if err != nil {
		t.Fatalf("CreateAdminToken offline: %v", err)
	}
	if gotPath != tokPath {
		t.Fatalf("CreateAdminToken returned %q, want %q", gotPath, tokPath)
	}
	info, err := os.Stat(tokPath)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("admin-token mode = %o, want 0600", info.Mode().Perm())
	}
	newRaw, err := os.ReadFile(tokPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fencetoken.ParseStaticToken(string(newRaw)); err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(oldRaw, newRaw) {
		t.Fatal("CreateAdminToken did not rotate admin-token")
	}

	// Reopening and bootstrapping keeps the rotated token active and rejects the old one.
	synctest.Test(t, func(t *testing.T) {
		env := startAuthBootEnv(t, opt.None[fencetoken.StaticDigest](), false, dir, nil)
		defer env.stop()
		if _, err := env.dbClient(string(oldRaw)).GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{}); connect.CodeOf(err) != connect.CodeUnauthenticated {
			t.Fatalf("old admin token GetServerInfo = %v, want UNAUTHENTICATED", err)
		}
		if _, err := env.dbClient(string(newRaw)).GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{}); err != nil {
			t.Fatalf("new admin token GetServerInfo = %v", err)
		}
	})
	afterRaw, err := os.ReadFile(tokPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(afterRaw, newRaw) {
		t.Fatal("BootstrapAdmin overwrote the rotated admin-token file")
	}
}
