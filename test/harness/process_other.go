//go:build !linux

package harness

// serverHost returns the address on which the next server process listens.
// On this operating system, the loopback interface can hold only
// 127.0.0.1.
func serverHost() string { return "127.0.0.1" }
