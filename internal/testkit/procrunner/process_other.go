//go:build !linux

package procrunner

import "os/exec"

// EndsWithTestBinary says that a process of the package ends when the test
// binary ends. This operating system gives the package no way to make it
// so: a test binary that ends without its cleanups leaves its processes.
const EndsWithTestBinary = false

// endWithTestBinary does nothing on this operating system.
func endWithTestBinary(*exec.Cmd) {}

// totalMemory reports that this operating system does not say the memory of
// the machine.
func totalMemory() (uint64, bool) { return 0, false }
