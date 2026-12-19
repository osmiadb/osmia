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
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/gen/defs/serverflags"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/server"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// Run starts the server, and serves until ctx ends. Then it stops the server
// and returns nil. It returns a *server.StartupError when the server does not
// start. When the server finds a case where it stops itself, it stops the
// process through d.Halt. Run returns the error of that stop only when the
// exit function of d.Halt returns.
func Run(ctx context.Context, d server.Deps) error {
	d, err := withInMemory(d)
	if err != nil {
		return server.NewStartupError(err)
	}
	if err := server.CheckLoopback(ctx, d.Config.Listen, net.DefaultResolver.LookupIPAddr); err != nil {
		return server.NewStartupError(err)
	}
	reg, err := metrics.NewRegistry(d.Logger.WriteFailures, d.MemoryLimit)
	if err != nil {
		return d.Halt.Stop(ctx, fmt.Errorf("make the registry of the metrics: %w", err))
	}
	// The port opens before the node, so a probe can tell a server that
	// starts from one that does not run, also while the node replays a long
	// WAL.
	ln, err := net.Listen("tcp", d.Config.Listen)
	if err != nil {
		return server.NewStartupError(fmt.Errorf("listen on %s: %w", d.Config.Listen, err))
	}
	srv := server.New(d, reg)
	srv.Start(ln)
	stallStartup()
	fsys := disk(d.Disk, d.Halt)
	// The node writes nothing after Run returns.
	defer fsys.Close()
	ex := background.New(background.Options{Clock: d.Clock})
	n, err := openNode(ctx, d, fsys, reg, ex)
	if err != nil {
		if cerr := srv.Close(); cerr != nil {
			err = errors.Join(err, cerr)
		}
		if cerr := ex.Close(); cerr != nil {
			err = errors.Join(err, cerr)
		}
		return err
	}
	lead, err := n.Lead(ctx)
	if err == nil {
		srv.Attach(lead, n.Delivery(), n)
		err = srv.Serve(ctx, n.Failed(), lead.StopWaiting)
	} else {
		err = srv.StopStarting(ctx, err)
	}
	// Close of the HTTP server ends the requests in progress, and does not
	// wait for their handlers. A handler that still runs ends when its
	// request ends. The node waits for them before its stores close. The
	// node writes out the WAL after the server stopped serving, also when
	// the server stops itself. After a stop that SIGTERM began, it also makes
	// a checkpoint. A server that stops itself makes none, because its state
	// can be wrong. The close of the node ends the handlers of the streams of
	// Consume that still run, and the readers of their credits end after
	// them.
	cerr := n.Close(context.WithoutCancel(ctx), err == nil)
	srv.WaitCreditReaders()
	if xerr := ex.Close(); xerr != nil {
		cerr = errors.Join(cerr, xerr)
	}
	if cerr != nil {
		if err != nil {
			return errors.Join(err, cerr)
		}
		return d.Halt.Stop(ctx, cerr)
	}
	if err != nil {
		return err
	}
	srv.Stopped(context.WithoutCancel(ctx))
	return nil
}

// openNode opens the node of the settings of d on fsys, which records its
// metrics in reg, and gives its background work to ex. With --in-memory, the
// node keeps its data in memory. Otherwise, it keeps it in the data
// directory, which it makes when it does not exist. The node stops the
// process through d.Halt after a failure. When opening finds such a failure,
// openNode also stops the process. Any other failure to open returns a
// *server.StartupError.
func openNode(ctx context.Context, d server.Deps, fsys vfs.FS, reg *metrics.Registry, ex *background.Executor) (*node.Node, error) {
	n, err := node.Open(node.Options{
		FS: fsys, Dir: d.Config.DataDir, InMemory: d.Config.InMemory,
		Clock: d.Clock, Metrics: reg, Stop: d.Halt.Stop, MemoryBudget: d.MemoryLimit, MemoryLimit: d.MemoryLimit,
		Executor: ex, Logger: d.Logger,
	})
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
func disk(fsys vfs.FS, h *halt.Halter) *vfs.Watch {
	if fsys == nil {
		fsys = vfs.OS{}
	}
	return vfs.NewWatch(faultDisk(fsys), stallLimit(), clock.Monotonic, func(err error) {
		_ = h.Stop(context.Background(), err)
	})
}
