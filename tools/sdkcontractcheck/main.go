// Command sdkcontractcheck validates the language-neutral SDK contract suite
// directory (default spec/sdk-contract).
//
// Each problem is printed to standard output as "file: message". The exit code
// is 0 when no problem is found, 1 when at least one problem is found, and 2
// when the command cannot run.
//
// Usage:
//
//	go run ./tools/sdkcontractcheck [dir]
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
)

const (
	defaultDir = "spec/sdk-contract"
	exitBroken = 1
	exitError  = 2
)

var errUsage = errors.New("usage: sdkcontractcheck [dir]")

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("sdkcontractcheck", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	if err := fs.Parse(args); err != nil || fs.NArg() > 1 {
		return fail(stderr, errUsage)
	}
	dir := defaultDir
	if fs.NArg() == 1 {
		dir = fs.Arg(0)
	}
	problems, err := checkDir(dir)
	if err != nil {
		return fail(stderr, err)
	}
	for _, p := range problems {
		if _, err := fmt.Fprintf(stdout, "%s: %s\n", p.file, p.msg); err != nil {
			return fail(stderr, err)
		}
	}
	if len(problems) == 0 {
		return 0
	}
	if _, err := fmt.Fprintf(stderr, "sdkcontractcheck: contract problems: %d\n", len(problems)); err != nil {
		return exitError
	}
	return exitBroken
}

func fail(stderr io.Writer, err error) int {
	// The exit code reports the failure even when stderr cannot be written.
	_, _ = fmt.Fprintf(stderr, "sdkcontractcheck: %v\n", err)
	return exitError
}
