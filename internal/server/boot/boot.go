// Package boot opens a multi-shard node, wires it to internal/server, and
// runs the server lifecycle until shutdown or fatal failure.
//
// It keeps node bootstrap, disk stall watching, and --in-memory clock wiring
// outside internal/server so internal/server never imports internal/node in
// either production or test builds.
package boot

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/backup"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/gen/defs/serverflags"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/server"
	"github.com/osmiadb/osmia/internal/server/internal/session"
	"github.com/osmiadb/osmia/internal/server/internal/tlsreload"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// Run starts the server, and serves until ctx ends. Then it stops the server
// and returns nil. It returns a *server.StartupError when the server does not
// start. When the server finds a case where it stops itself, it stops the
// process through d.Halt. Run returns the error of that stop only when the
// exit function of d.Halt returns.
func Run(ctx context.Context, d server.Deps) (runErr error) {
	d, err := withInMemory(d)
	if err != nil {
		return server.NewStartupError(err)
	}
	allLoopback, err := server.ResolveListenLoopback(ctx, d.Config.Listen, net.DefaultResolver.LookupIPAddr)
	if err != nil {
		return server.NewStartupError(err)
	}
	if !allLoopback && d.Config.TLSCert == "" && !d.Config.Insecure {
		return server.NewStartupError(fmt.Errorf("--listen %s is not a loopback address; set %s and %s, or set %s", d.Config.Listen, serverflags.TlsCert.Name(), serverflags.TlsKey.Name(), serverflags.Insecure.Name()))
	}
	d.Config.Auth = d.Config.Auth || !allLoopback
	var configuredAdmin opt.Val[fencetoken.StaticDigest]
	if raw := d.Config.AdminToken.Value(); raw != "" {
		digest, err := fencetoken.ParseStaticToken(raw)
		if err != nil {
			return server.NewStartupError(fmt.Errorf("parse %s: %w", serverflags.AdminToken.Name(), err))
		}
		configuredAdmin = opt.Some(digest)
	}
	reg, err := metrics.NewRegistry(d.Logger.WriteFailures, d.MemoryLimit)
	if err != nil {
		return d.Halt.Stop(ctx, fmt.Errorf("make the registry of the metrics: %w", err))
	}
	fsys, setOnSpace, stopDisk, err := disk(d.Disk, d.Halt, d.Config.DataDir, d.Clock)
	if err != nil {
		return server.NewStartupError(err)
	}
	defer stopDisk()
	// The node writes nothing after Run returns.
	defer fsys.Close()
	var backupOpts *backup.Options
	if d.Config.BackupURL != "" {
		urlName, err := objstore.Name(d.Config.BackupURL, d.LookupEnv)
		if err != nil {
			return server.NewStartupError(err)
		}
		store, err := objstore.Open(ctx, d.Config.BackupURL, objstore.Options{FS: fsys, LookupEnv: d.LookupEnv, IsolateEnv: d.IsolateBackupEnv})
		if err != nil {
			return server.NewStartupError(err)
		}
		defer func() {
			if cerr := store.Close(); cerr != nil {
				runErr = errors.Join(runErr, cerr)
			}
		}()
		records := backup.NewRecordStore(backup.NewFileRecord(fsys, d.Config.DataDir))
		backupOpts = &backup.Options{Store: store, URL: urlName, DataDir: d.Config.DataDir, Retention: d.Config.BackupRetention, Records: records}
	} else if !d.Config.InMemory {
		hasDB, err := node.HasDatabase(fsys, d.Config.DataDir)
		if err != nil {
			return server.NewStartupError(err)
		}
		if !hasDB {
			records := backup.NewRecordStore(backup.NewFileRecord(fsys, d.Config.DataDir))
			if err := backup.CheckNoOpenStart(records, d.Config.DataDir); err != nil {
				if halt.Fatal(err) {
					return d.Halt.Stop(ctx, err)
				}
				return server.NewStartupError(err)
			}
		}
	}
	var reloader *tlsreload.Reloader
	if d.Config.TLSCert != "" {
		reloader, err = tlsreload.Open(fsys, d.Config.TLSCert, d.Config.TLSKey, d.Logger)
		if err != nil {
			return server.NewStartupError(err)
		}
		d.TLS = reloader
	}
	sessions := session.New(d.Clock)
	d.Sessions = sessions
	// The port opens before the node, so a probe can tell a server that
	// starts from one that does not run, also while the node replays a long
	// WAL.
	ln, err := net.Listen("tcp", d.Config.Listen)
	if err != nil {
		if reloader != nil {
			err = errors.Join(err, reloader.Close())
		}
		return server.NewStartupError(fmt.Errorf("listen on %s: %w", d.Config.Listen, err))
	}
	if backupOpts != nil {
		hasDB, err := node.HasDatabase(fsys, d.Config.DataDir)
		if err != nil {
			if reloader != nil {
				err = errors.Join(err, reloader.Close())
			}
			return server.NewStartupError(errors.Join(err, ln.Close()))
		}
		if !hasDB {
			if _, err := backup.Claim(ctx, backup.ClaimConfig{
				Store:             backupOpts.Store,
				URL:               backupOpts.URL,
				Records:           backupOpts.Records,
				FS:                fsys,
				Dir:               d.Config.DataDir,
				Clock:             d.Clock,
				Logger:            d.Logger,
				RequireNoDatabase: true,
			}); err != nil {
				cerr := ln.Close()
				if reloader != nil {
					cerr = errors.Join(cerr, reloader.Close())
				}
				if halt.Fatal(err) {
					return d.Halt.Stop(ctx, errors.Join(err, cerr))
				}
				if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
					stopCtx := context.WithoutCancel(ctx)
					d.Logger.Log(stopCtx, events.ServerStopping())
					if cerr != nil {
						return server.NewStartupError(cerr)
					}
					d.Logger.Log(stopCtx, events.ServerStopped())
					return nil
				}
				return server.NewStartupError(errors.Join(err, cerr))
			}
		}
	}
	srv := server.New(d, reg)
	if backupOpts != nil {
		backupOpts.LastSend = srv.LastSend
	}
	srv.Start(ln)
	stallStartup()
	ex := background.New(background.Options{Clock: d.Clock})
	stopBg := func(berr error) { _ = d.Halt.Stop(context.Background(), berr) }
	closeBg := func() error {
		var cerr error
		if reloader != nil {
			cerr = errors.Join(cerr, reloader.Close())
		}
		cerr = errors.Join(cerr, sessions.Close())
		return cerr
	}
	if reloader != nil {
		reloader.Start(ex, d.Clock, stopBg)
	}
	sessions.Start(ex, stopBg)
	n, err := openNode(ctx, d, fsys, reg, ex, backupOpts)
	if err != nil {
		if cerr := srv.Close(); cerr != nil {
			err = errors.Join(err, cerr)
		}
		if cerr := closeBg(); cerr != nil {
			err = errors.Join(err, cerr)
		}
		if cerr := ex.Close(); cerr != nil {
			err = errors.Join(err, cerr)
		}
		return err
	}
	setOnSpace(n.RefreshDiskSpace)
	n.RegisterCatalogObserver(sessions)
	cleanupStartup := func(cause error) error {
		setOnSpace(nil)
		if cerr := srv.Close(); cerr != nil {
			cause = errors.Join(cause, cerr)
		}
		if cerr := closeBg(); cerr != nil {
			cause = errors.Join(cause, cerr)
		}
		if cerr := n.Close(context.WithoutCancel(ctx), false); cerr != nil {
			cause = errors.Join(cause, cerr)
		}
		if cerr := ex.Close(); cerr != nil {
			cause = errors.Join(cause, cerr)
		}
		return cause
	}
	removeClonePinned := func() {}
	lead, err := n.Lead(ctx)
	if err == nil {
		if berr := n.BootstrapAdmin(ctx, configuredAdmin); berr != nil {
			if ctx.Err() != nil && errors.Is(berr, ctx.Err()) || halt.Fatal(berr) {
				err = srv.StopStarting(ctx, berr)
			} else {
				return server.NewStartupError(cleanupStartup(berr))
			}
		} else {
			if snap, ok := n.AuthSnapshot(); ok {
				sessions.SeedSnapshot(snap)
			}
			cloneHost := node.CloneHost(n)
			cloner := backup.NewCloner(cloneHost)
			reg.ObserveCloneStreams(cloner.ActiveStreams)
			if testport.Enabled {
				removeClonePinned = testport.OnClonePinnedBytes(cloneHost.PinnedCloneBytes)
			}
			srv.Attach(lead, n.Delivery(), n, n, cloner)
			err = srv.Serve(ctx, n.Failed(), lead.StopWaiting)
		}
	} else if _, isDest := errors.AsType[*backup.DestinationError](err); isDest {
		return server.NewStartupError(cleanupStartup(err))
	} else if _, isBusy := errors.AsType[*backup.DirInUseError](err); isBusy {
		return server.NewStartupError(cleanupStartup(err))
	} else {
		err = srv.StopStarting(ctx, err)
	}
	return srv.Finish(ctx, err, func(ok bool) error {
		setOnSpace(nil)
		removeClonePinned()
		cerr := closeBg()
		cerr = errors.Join(cerr, n.Close(context.WithoutCancel(ctx), ok))
		if xerr := ex.Close(); xerr != nil {
			cerr = errors.Join(cerr, xerr)
		}
		return cerr
	})
}

// openNode opens the node of the settings of d on fsys, which records its
// metrics in reg, and gives its background work to ex. With --in-memory, the
// node keeps its data in memory. Otherwise, it keeps it in the data
// directory, which it makes when it does not exist. The node stops the
// process through d.Halt after a failure. When opening finds such a failure,
// openNode also stops the process. Any other failure to open returns a
// *server.StartupError.
func openNode(ctx context.Context, d server.Deps, fsys vfs.FS, reg *metrics.Registry, ex *background.Executor, backupOpts *backup.Options) (*node.Node, error) {
	opts := node.Options{
		FS: fsys, Dir: d.Config.DataDir, InMemory: d.Config.InMemory,
		Clock: d.Clock, Metrics: reg, Stop: d.Halt.Stop, MemoryBudget: d.MemoryLimit, MemoryLimit: d.MemoryLimit,
		Executor: ex, Logger: d.Logger, AuthEnabled: d.Config.Auth, NodeID: d.Config.NodeID, Quiesce: d.Config.Quiesce,
		Backup: backupOpts,
	}
	if err := applyTestInitialShardMap(&opts, d.LookupEnv); err != nil {
		return nil, server.NewStartupError(err)
	}
	n, err := node.Open(opts)
	if err != nil {
		if halt.Fatal(err) {
			return nil, d.Halt.Stop(ctx, err)
		}
		return nil, server.NewStartupError(err)
	}
	return n, nil
}

// faultStartupStall is the disk fault that makes the server wait before it
// opens the node, as a long replay of the WAL would.
const faultStartupStall = "startup_stall"

// stallStartup waits while the fault faultStartupStall is on.
func stallStartup() {
	if testport.Enabled {
		testport.Stall(testport.Disk, faultStartupStall)
	}
}

// withInMemory returns d for a server that starts with the settings of d.
// When the settings have --in-memory, it gives the server a virtual clock
// that starts at the time of the clock of d. It fails when --in-memory comes
// with a setting that needs data that persists.
func withInMemory(d server.Deps) (server.Deps, error) {
	if !d.Config.InMemory {
		return d, nil
	}
	if d.Config.BackupURL != "" {
		return server.Deps{}, errors.New(serverflags.InMemory.Name() + " cannot be used with " + serverflags.BackupUrl.Name() + ", because a server that does not persist data has no data to back up")
	}
	if d.Config.RaftListen != "" {
		return server.Deps{}, errors.New(serverflags.InMemory.Name() + " cannot be used with " + serverflags.RaftListen.Name() + ", because a node that does not persist data loses the records that Raft needs at each restart")
	}
	d.Clock = clock.NewVirtual(d.Clock)
	return d, nil
}

// faultStallLimit is the clock fault that makes the limit of a write or a
// sync on the disk pass at once.
const faultStallLimit = "disk_stall"

// stallLimit returns how long a write or a sync on the disk may take.
func stallLimit() time.Duration {
	if testport.Enabled && testport.Fault(testport.Clock, faultStallLimit) {
		return 0
	}
	return vfs.StallLimit
}

// disk returns fsys, or the disk of the operating system when fsys is nil,
// in a Watch. A write or a sync on it that does not return within its limit
// stops the process through h. The call has no caller that could get the
// error. The limit is on the time that passes, which clock.Monotonic
// measures, as the sleep of the watchdog does: a move of the clock of the
// operating system is no time that a call waits.
func disk(fsys vfs.FS, h *halt.Halter, dataDir string, clk clock.Clock) (*vfs.Watch, func(func() error), func(), error) {
	if fsys == nil {
		fsys = vfs.OS{}
	}
	inner, setOnSpace, cleanup, err := faultDisk(fsys, dataDir, clk)
	if err != nil {
		return nil, nil, nil, err
	}
	return vfs.NewWatch(inner, stallLimit(), clock.Monotonic, func(err error) {
		_ = h.Stop(context.Background(), err)
	}), setOnSpace, cleanup, nil
}
