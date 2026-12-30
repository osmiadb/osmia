//go:build osmiatest

package boot

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/server"
	"github.com/osmiadb/osmia/internal/server/internal/session"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/pipelistener"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

func TestFaultDiskAppliesStartupOverrideAndRuntimeSpaceOps(t *testing.T) {
	dir := t.TempDir()
	preReply, _, err := testport.SetDiskSpace(testport.DiskSpaceCap{
		CapBytes: 32,
		ENOSPC:   true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if preReply.Now.IsZero() {
		t.Fatal("pre-bind SetDiskSpace returned zero Now while os_clock is running")
	}
	fsys, setOnSpace, cleanup, err := faultDisk(vfs.OS{}, dir, clock.Real{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cleanup)
	var notified int
	setOnSpace(func() error {
		notified++
		return nil
	})

	// Startup override is active before any runtime control call.
	ds, err := fsys.Statfs(dir)
	if err != nil {
		t.Fatal(err)
	}
	if ds.Total != 32 || ds.Used != 0 || ds.Avail != 32 {
		t.Fatalf("initial Statfs = %+v, want Total=32 Used=0 Avail=32", ds)
	}
	f, err := fsys.Create(filepath.Join(dir, "f"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(make([]byte, 33)); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("write past startup cap = %v, want ENOSPC", err)
	}
	if _, err := f.Write(make([]byte, 12)); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	reply, gen, err := testport.SetDiskSpace(testport.DiskSpaceAvail{AvailBytes: 512})
	if err != nil {
		t.Fatal(err)
	}
	if reply.AvailBytes != 512 || gen == 0 || reply.Now.IsZero() || notified != 1 {
		t.Fatalf("avail reply = (%+v, gen=%d, notified=%d), want AvailBytes=512 gen>0 non-zero Now notified=1", reply, gen, notified)
	}
	ds, err = fsys.Statfs(dir)
	if err != nil {
		t.Fatal(err)
	}
	if ds.Avail != 512 {
		t.Fatalf("Statfs after avail = %+v, want Avail=512", ds)
	}

	reply, gen2, err := testport.SetDiskSpace(testport.DiskSpaceCap{CapBytes: 64, ENOSPC: true})
	if err != nil {
		t.Fatal(err)
	}
	if reply.UsedBytes != 12 || reply.AvailBytes != 52 || gen2 <= gen {
		t.Fatalf("cap reply = (%+v, gen=%d), want Used=12 Avail=52 gen>%d", reply, gen2, gen)
	}
}

type closeProbeFS struct {
	vfs.FS
	probed            atomic.Bool
	inClose           atomic.Bool
	statfsDuringClose atomic.Int32
	probeErr          error
}

type closeProbeLock struct {
	io.Closer
	fs *closeProbeFS
}

func (l *closeProbeLock) Close() error {
	if l.fs.probed.CompareAndSwap(false, true) {
		l.fs.inClose.Store(true)
		_, _, l.fs.probeErr = testport.SetDiskSpace(testport.DiskSpaceAvail{AvailBytes: 1 << 30})
		l.fs.inClose.Store(false)
	}
	return l.Closer.Close()
}

func (f *closeProbeFS) Statfs(name string) (vfs.DiskSpace, error) {
	if f.inClose.Load() {
		f.statfsDuringClose.Add(1)
	}
	return f.FS.Statfs(name)
}

func (f *closeProbeFS) Lock(name string) (io.Closer, error) {
	c, err := f.FS.Lock(name)
	if err != nil {
		return nil, err
	}
	return &closeProbeLock{Closer: c, fs: f}, nil
}

func TestBootRunClearsOnSpaceWhenBootstrapAdminFails(t *testing.T) {
	t.Cleanup(func() {
		_, _, _ = testport.SetDiskSpace(testport.DiskSpaceClear{})
	})
	dir := filepath.Join(t.TempDir(), "diskdata")
	adminTok, _ := newCanonicalToken(t)
	otherTok, otherHex := newCanonicalToken(t)
	_, backupHex := newCanonicalToken(t)
	clk := clock.NewVirtual(clock.Real{})

	// Seed a persistent data directory with a non-admin token colliding with
	// otherTok and an expiring backup admin so BootstrapAdmin fails on restart.
	{
		logger := logging.New(&bytes.Buffer{}, slog.LevelInfo)
		h := halt.New(logger, func(int) {})
		ex := backgroundtest.New(t, clk)
		d := server.Deps{Config: config.Config{Listen: "127.0.0.1:0", DataDir: dir, Auth: true}, Logger: logger, Clock: clk, Halt: h}
		sessions := session.New(clk)
		d.Sessions = sessions
		ln := pipelistener.New()
		srv := server.New(d, mustMetricsRegistry(t, logger))
		srv.Start(ln)
		ctx, cancel := context.WithCancel(t.Context())
		n, err := openNode(ctx, d, vfs.OS{}, nil, ex, nil)
		if err != nil {
			cancel()
			_ = srv.Close()
			t.Fatal(err)
		}
		n.RegisterCatalogObserver(sessions)
		lead, err := n.Lead(ctx)
		if err != nil {
			cancel()
			_ = n.Close(context.WithoutCancel(ctx), false)
			_ = srv.Close()
			t.Fatal(err)
		}
		if err := n.BootstrapAdmin(ctx, opt.Some(mustParseToken(t, adminTok))); err != nil {
			cancel()
			_ = n.Close(context.WithoutCancel(ctx), false)
			_ = srv.Close()
			t.Fatal(err)
		}
		if snap, ok := n.AuthSnapshot(); ok {
			sessions.SeedSnapshot(snap)
		}
		srv.Attach(lead, n.Delivery(), n, n, nil)
		srv.Serving(ctx, "127.0.0.1:0")
		var h2 http.Protocols
		h2.SetUnencryptedHTTP2(true)
		tr := &http.Transport{Protocols: &h2, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) { return ln.Dial(ctx) }}
		hc := &http.Client{Transport: authHeaderTransport{base: tr, token: adminTok}}
		admin := osmiav1connect.NewDatabaseServiceClient(connect.NewClient(connecthttp.NewTransport(hc, "http://pipe", connecthttp.WithGRPC())))
		expAt := clk.WallNow().Time().Add(time.Minute).UTC().Format(time.RFC3339)
		mustCatalogTx(t, admin,
			"CREATE TOKEN non_admin SET role = 'monitor', sha256 = '"+otherHex+"'",
			"CREATE TOKEN exp_admin SET role = 'admin', sha256 = '"+backupHex+"', expires_at = '"+expAt+"'",
			"DROP TOKEN admin",
		)
		tr.CloseIdleConnections()
		cancel()
		if err := srv.Close(); err != nil {
			t.Fatalf("server close: %v", err)
		}
		if err := n.Close(t.Context(), true); err != nil {
			t.Fatalf("node close: %v", err)
		}
	}
	if _, err := clk.Advance(2 * time.Minute); err != nil {
		t.Fatal(err)
	}

	probe := &closeProbeFS{FS: vfs.OS{}}
	logger := logging.New(&bytes.Buffer{}, slog.LevelInfo)
	h := halt.New(logger, func(int) {})
	err := Run(t.Context(), server.Deps{
		Config: config.Config{
			Listen:     "127.0.0.1:0",
			DataDir:    dir,
			Auth:       true,
			AdminToken: config.NewSecret(otherTok),
		},
		Logger: logger,
		Clock:  clk,
		Halt:   h,
		Disk:   probe,
	})
	if _, ok := errors.AsType[*server.StartupError](err); !ok {
		t.Fatalf("boot.Run collision error = %v, want *server.StartupError", err)
	}
	if !probe.probed.Load() {
		t.Fatal("lock Close probe did not run during node.Close")
	}
	if probe.probeErr != nil {
		t.Fatalf("SetDiskSpace during node.Close: %v", probe.probeErr)
	}
	if got := probe.statfsDuringClose.Load(); got != 1 {
		t.Fatalf("Statfs calls during node.Close probe = %d, want 1 (setOnSpace(nil) must clear n.RefreshDiskSpace)", got)
	}
}

type blockingSyncFS struct {
	vfs.FS
	entered chan struct{}
	release chan struct{}
}

func (f *blockingSyncFS) Create(name string) (vfs.File, error) {
	file, err := f.FS.Create(name)
	if err != nil {
		return nil, err
	}
	return &blockingSyncFile{File: file, entered: f.entered, release: f.release}, nil
}

type blockingSyncFile struct {
	vfs.File
	entered chan struct{}
	release chan struct{}
}

func (f *blockingSyncFile) Sync() error {
	close(f.entered)
	<-f.release
	return nil
}

func TestDiskWatchIgnoresOSClockMoveDuringSync(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var stopped atomic.Bool
		logger := logging.New(&bytes.Buffer{}, slog.LevelInfo)
		h := halt.New(logger, func(int) { stopped.Store(true) })
		fsys := &blockingSyncFS{
			FS:      vfs.NewMem(),
			entered: make(chan struct{}),
			release: make(chan struct{}),
		}
		w, _, cleanup, err := disk(fsys, h, "data", clock.Real{})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			w.Close()
			cleanup()
		}()

		if err := fsys.Mkdir("data"); err != nil {
			t.Fatal(err)
		}
		f, err := w.Create("data/wal")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = f.Close() }()

		done := make(chan error, 1)
		go func() {
			done <- f.Sync()
		}()
		<-fsys.entered

		w0 := clock.Real{}.WallNow().Time()
		defer testport.SetOSClock(w0.Add(24 * time.Hour))()
		restoreAdv, err := testport.AdvanceOSClock(24 * time.Hour)
		if err != nil {
			t.Fatalf("AdvanceOSClock: %v", err)
		}
		defer restoreAdv()

		<-clock.NewElapsedTimer(vfs.StallLimit - time.Second).C()
		synctest.Wait()
		if stopped.Load() {
			t.Fatal("disk watch stopped server after os_clock moved by 24h during sync")
		}
		close(fsys.release)
		if serr := <-done; serr != nil {
			t.Fatalf("Sync: %v", serr)
		}
		if stopped.Load() {
			t.Fatal("disk watch stopped server after sync returned")
		}
	})
}

func TestDiskFullTriggersAfterOSClockStepsBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var avail atomic.Uint64
		avail.Store(1 << 40)
		fsys := &vfstest.HookFS{
			Base: vfs.NewMem(),
			OnStatfs: func(vfs.FS, string) (vfs.DiskSpace, error) {
				return vfs.DiskSpace{Avail: avail.Load(), Total: 1 << 40}, nil
			},
		}
		logger := logging.New(&bytes.Buffer{}, slog.LevelInfo)
		h := halt.New(logger, func(int) {})
		clk := clock.Real{}
		w0 := clk.WallNow().Time().UTC()
		defer testport.SetOSClock(w0)()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		ex := background.New(background.Options{Clock: clk})
		d := server.Deps{
			Config: config.Config{Listen: "127.0.0.1:0", DataDir: "data"},
			Logger: logger,
			Clock:  clk,
			Halt:   h,
		}
		ln := pipelistener.New()
		srv := server.New(d, mustMetricsRegistry(t, logger))
		srv.Start(ln)
		n, err := openNode(ctx, d, fsys, nil, ex, nil)
		if err != nil {
			_ = srv.Close()
			_ = ex.Close()
			t.Fatalf("openNode: %v", err)
		}
		lead, err := n.Lead(ctx)
		if err != nil {
			_ = n.Close(context.WithoutCancel(ctx), false)
			_ = srv.Close()
			_ = ex.Close()
			t.Fatalf("Lead: %v", err)
		}
		srv.Attach(lead, n.Delivery(), n, n, nil)
		srv.Serving(ctx, "127.0.0.1:0")
		var h2 http.Protocols
		h2.SetUnencryptedHTTP2(true)
		tr := &http.Transport{
			Protocols: &h2,
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return ln.Dial(ctx)
			},
		}
		defer func() {
			avail.Store(1 << 40)
			tr.CloseIdleConnections()
			cancel()
			if err := srv.Close(); err != nil {
				t.Errorf("srv.Close: %v", err)
			}
			if err := n.Close(t.Context(), false); err != nil {
				t.Errorf("n.Close: %v", err)
			}
			if err := ex.Close(); err != nil {
				t.Errorf("ex.Close: %v", err)
			}
		}()
		hc := &http.Client{Transport: tr}
		client := osmiav1connect.NewDatabaseServiceClient(connect.NewClient(connecthttp.NewTransport(hc, "http://pipe", connecthttp.WithGRPC())))
		mustCatalogTx(t, client, "CREATE TABLE t (id INT64, PRIMARY KEY (id))")

		// Step wall clock back 1h, then drop free disk space below stop bytes.
		defer testport.SetOSClock(w0.Add(-time.Hour))()
		avail.Store(1)
		// Drive diskmon through one refresh interval (1s) on the real monotonic clock.
		<-clock.NewElapsedTimer(time.Second).C()
		ex.RunUntilQuiet()

		// Writes must now be refused with DISK_FULL within one refresh interval.
		_, err = client.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
			Steps: []*osmiav1.SqlStep{{Sql: "INSERT INTO t (id) VALUES (1)"}},
		})
		if err == nil {
			t.Fatal("ExecuteTx succeeded after free disk fell below limit following -1h os_clock step")
		}
		if got := connectErrorReason(t, err); got != reasons.DiskFull.Reason() {
			t.Fatalf("ExecuteTx reason = %q (err=%v), want %s", got, err, reasons.DiskFull.Reason())
		}
	})
}
