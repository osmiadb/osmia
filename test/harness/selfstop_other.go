//go:build !unix

package harness

import (
	"errors"

	"github.com/osmiadb/osmia/internal/process/halt"
)

// errSelfStopSignal says that only a Unix system has the signal that asks
// for a stop by itself.
var errSelfStopSignal = errors.New("a stop by itself at a signal needs a Unix system")

// stopOnSignal fails the process: only a Unix system has SIGUSR1.
func stopOnSignal(*halt.Halter, string) { failChild(errSelfStopSignal) }

// askSelfStop fails: only a Unix system has SIGUSR1.
func (p *serverProcess) askSelfStop() error { return errSelfStopSignal }
