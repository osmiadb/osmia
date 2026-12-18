//go:build linux

package harness

import (
	"fmt"
	"os"
	"sync/atomic"
)

// serverHosts counts the server processes that the test binary started.
var serverHosts atomic.Uint32

// serverHost returns the address on which the next server process listens.
// Each server process of the test binary listens on its own address of
// 127.0.0.0/8, which the loopback interface of Linux holds whole. So a
// request of a run whose server process ended cannot reach the server of
// another run, which can take the same port. The first part of the address
// comes from the process ID, so that two test binaries that run at the same
// time use other addresses. It is never 255, so the address is never the
// broadcast address 127.255.255.255.
func serverHost() string {
	n := serverHosts.Add(1)
	return fmt.Sprintf("127.%d.%d.%d", 1+os.Getpid()%254, n>>8&0xff, n&0xff)
}
