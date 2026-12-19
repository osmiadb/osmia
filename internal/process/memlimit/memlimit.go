// Package memlimit sets the memory limit of the Go runtime from the memory
// that the process can use, and splits the working memory budget of a node
// into the pools that its shards share (Budget).
//
// Under a budget of 2 GiB, the memtables take 512 MiB, the column chunks
// 64 MiB, and the caches of the Adjudicators 256 MiB. The 67 storage engines
// of a node could hold 67 × 2 × 16 MiB of memtables, more than 2 GiB, so the
// pool of the memtables makes the engines flush before each fills its own
// active memtable. The floors keep each pool usable under any reservation.
package memlimit

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"path"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
)

// Share is the part of the usable memory that the server gives to the Go
// runtime, in percent. The rest is left for the page cache and for memory
// outside the Go heap.
const Share = 75

// Set sets the memory limit of the Go runtime, and returns the limit that the
// runtime uses after it. When the environment variable GOMEMLIMIT is set, the
// runtime keeps the limit that GOMEMLIMIT gave it. Otherwise, on Linux, the
// limit is Share percent of the memory that Usable finds in fsys, the root of
// the file system. On another operating system, the runtime keeps its
// limit. Set fails, and changes nothing, when Usable fails.
func Set(lookupEnv func(string) (string, bool), fsys fs.FS) (int64, error) {
	if v, ok := lookupEnv("GOMEMLIMIT"); (ok && v != "") || runtime.GOOS != "linux" {
		return debug.SetMemoryLimit(-1), nil
	}
	usable, err := Usable(fsys)
	if err != nil {
		return 0, err
	}
	limit := usable / 100 * Share
	debug.SetMemoryLimit(limit)
	return limit, nil
}

// Usable returns the memory that the process can use: the smallest memory
// limit of the cgroups of the process and of their parents, or the memory of
// the host when it is smaller. fsys is the root of the file system of Linux.
func Usable(fsys fs.FS) (int64, error) {
	host, err := hostMemory(fsys)
	if err != nil {
		return 0, err
	}
	limit, err := cgroupLimit(fsys)
	if err != nil {
		return 0, err
	}
	return min(host, limit), nil
}

// hostMemory returns MemTotal of /proc/meminfo.
func hostMemory(fsys fs.FS) (int64, error) {
	data, err := fs.ReadFile(fsys, "proc/meminfo")
	if err != nil {
		return 0, fmt.Errorf("read the memory of the host: %w", err)
	}
	sc := bufio.NewScanner(bytes.NewReader(data))
	for sc.Scan() {
		rest, ok := strings.CutPrefix(sc.Text(), "MemTotal:")
		if !ok {
			continue
		}
		kb, ok := strings.CutSuffix(strings.TrimSpace(rest), " kB")
		n, err := strconv.ParseInt(kb, 10, 64)
		if !ok || err != nil || n <= 0 || n > math.MaxInt64/1024 {
			return 0, fmt.Errorf("read the memory of the host: /proc/meminfo has MemTotal %q, which is not a size in kB", strings.TrimSpace(rest))
		}
		return n * 1024, nil
	}
	return 0, errors.New("read the memory of the host: /proc/meminfo has no MemTotal")
}

// cgroupLimit returns the smallest memory limit of the cgroups of the
// process and of their parents, or math.MaxInt64 when none has a limit. It
// reads the cgroup of the process from /proc/self/cgroup, for version 2 and
// for the memory controller of version 1. A directory of a cgroup that does
// not exist is skipped: in a container, /proc/self/cgroup can name the path
// on the host, and the container sees its own cgroup at the root.
func cgroupLimit(fsys fs.FS) (int64, error) {
	data, err := fs.ReadFile(fsys, "proc/self/cgroup")
	if errors.Is(err, fs.ErrNotExist) {
		return math.MaxInt64, nil
	}
	if err != nil {
		return 0, fmt.Errorf("read the cgroup of the process: %w", err)
	}
	limit := int64(math.MaxInt64)
	for line := range strings.Lines(string(data)) {
		// A line is "<id>:<controllers>:<path>".
		parts := strings.SplitN(strings.TrimSpace(line), ":", 3)
		if len(parts) != 3 {
			continue
		}
		var root, file, unlimited string
		switch {
		case parts[0] == "0" && parts[1] == "":
			root, file, unlimited = "sys/fs/cgroup", "memory.max", "max"
		case containsWord(parts[1], "memory"):
			root, file = "sys/fs/cgroup/memory", "memory.limit_in_bytes"
		default:
			continue
		}
		for dir := path.Join(root, parts[2]); ; dir = path.Dir(dir) {
			n, err := readLimit(fsys, path.Join(dir, file), unlimited)
			if err != nil {
				return 0, err
			}
			limit = min(limit, n)
			if dir == root {
				break
			}
		}
	}
	return limit, nil
}

// readLimit reads a memory limit of a cgroup from the file p. It returns
// math.MaxInt64 when the file does not exist, or when it holds unlimited.
func readLimit(fsys fs.FS, p, unlimited string) (int64, error) {
	data, err := fs.ReadFile(fsys, p)
	if errors.Is(err, fs.ErrNotExist) {
		return math.MaxInt64, nil
	}
	if err != nil {
		return 0, fmt.Errorf("read the memory limit of the cgroup: %w", err)
	}
	v := strings.TrimSpace(string(data))
	if unlimited != "" && v == unlimited {
		return math.MaxInt64, nil
	}
	// Version 1 gives a very large number for no limit, which is larger than
	// any memory of the host, so min with the host removes it.
	n, perr := strconv.ParseUint(v, 10, 64)
	if perr != nil {
		return 0, fmt.Errorf("read the memory limit of the cgroup: /%s has %q, which is not a size in bytes", p, v)
	}
	if n > math.MaxInt64 {
		return math.MaxInt64, nil
	}
	return int64(n), nil
}

// containsWord reports whether the comma-separated list s has w.
func containsWord(s, w string) bool {
	for part := range strings.SplitSeq(s, ",") {
		if part == w {
			return true
		}
	}
	return false
}
