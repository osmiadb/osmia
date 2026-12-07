//go:build unix

package harness

import (
	"os"
	"os/signal"
	"syscall"

	"github.com/osmiadb/osmia/internal/process/halt"
)

// stopOnSignal makes the process stop by itself through h, as stopByItself
// does, when it gets SIGUSR1.
func stopOnSignal(h *halt.Halter, file string) {
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGUSR1)
	//testcheck:allow the process waits for the signal of the harness that asks for its stop by itself
	go func() {
		<-sig
		stopByItself(h, file)
	}()
}

// askSelfStop asks the process for the stop by itself of stopOnSignal.
func (p *serverProcess) askSelfStop() error { return p.signal(syscall.SIGUSR1) }
