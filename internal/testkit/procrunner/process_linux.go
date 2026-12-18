//go:build linux

package procrunner

import (
	"os/exec"
	"syscall"
)

// EndsWithTestBinary says that a process of the package ends when the test
// binary ends, also without the cleanups of the test binary.
const EndsWithTestBinary = true

// endWithTestBinary makes the kernel kill the process of cmd when the thread
// that starts it ends. A test binary that ends at its time limit, or that a
// signal kills, runs no cleanup. So the caller cannot kill its processes
// then, and without this they run on.
func endWithTestBinary(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
}

// totalMemory returns the memory of the machine in bytes, and true, or false
// when the operating system does not say it.
func totalMemory() (uint64, bool) {
	var info syscall.Sysinfo_t
	if err := syscall.Sysinfo(&info); err != nil {
		return 0, false
	}
	return info.Totalram * uint64(info.Unit), true
}
