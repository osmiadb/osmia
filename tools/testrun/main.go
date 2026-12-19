// Command testrun runs "go test -json", streams failing test output and
// package lines, injects OSMIA_RACE_LDFLAGS when -race is passed and the
// environment variable is set, and exits non-zero when zero tests ran.
//
// Usage:
//
//	go run ./tools/testrun [--] <go test args...>
package main

import (
	"bufio"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
)

const raceLDFlagsEnv = "OSMIA_RACE_LDFLAGS"

type testEvent struct {
	Action  string `json:"Action"`
	Package string `json:"Package"`
	Test    string `json:"Test"`
	Output  string `json:"Output"`
}

type eventKey struct {
	pkg  string
	test string
}

type testOptions struct {
	args    []string
	verbose bool
}

func main() {
	os.Exit(run(os.Args[1:], os.Getenv(raceLDFlagsEnv), os.Stdout, os.Stderr))
}

func run(rawArgs []string, raceLDFlags string, stdout, stderr io.Writer) int {
	opts, err := prepareArgs(rawArgs, raceLDFlags)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "testrun: %v\n", err)
		return 1
	}
	cmd := exec.Command("go", append([]string{"test"}, opts.args...)...)
	cmd.Stderr = stderr
	pipe, err := cmd.StdoutPipe()
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "testrun: open stdout pipe: %v\n", err)
		return 1
	}
	if err := cmd.Start(); err != nil {
		_, _ = fmt.Fprintf(stderr, "testrun: start go test: %v\n", err)
		return 1
	}
	summary, parseErr := consumeEvents(pipe, opts.verbose, stdout, stderr)
	waitErr := cmd.Wait()
	if parseErr != nil {
		_, _ = fmt.Fprintf(stderr, "testrun: %v\n", parseErr)
		return 1
	}
	if waitErr != nil {
		if exitErr, ok := errors.AsType[*exec.ExitError](waitErr); ok {
			return exitErr.ExitCode()
		}
		_, _ = fmt.Fprintf(stderr, "testrun: wait for go test: %v\n", waitErr)
		return 1
	}
	if summary.runs == 0 {
		_, _ = fmt.Fprintln(stderr, "testrun: zero tests ran (check -run filter or package selection)")
		return 1
	}
	return 0
}

func prepareArgs(rawArgs []string, raceLDFlags string) (testOptions, error) {
	args := rawArgs
	if len(args) > 0 && args[0] == "--" {
		args = args[1:]
	}
	if len(args) == 0 {
		return testOptions{}, errors.New("usage: testrun [--] <go test args...>")
	}

	split := len(args)
	var (
		hasJSON    bool
		hasRace    bool
		verbose    bool
		ldFlagIdx  = -1
		ldFlagEq   bool
		ldFlagNext bool
	)
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "-args" || a == "--args" {
			split = i
			break
		}
		if a == "--" {
			break
		}
		if v, ok, err := parseBoolFlag(a, "json"); ok {
			if err != nil {
				return testOptions{}, fmt.Errorf("invalid boolean value for %s: %w", a, err)
			}
			if !v {
				return testOptions{}, errors.New("cannot disable -json under testrun")
			}
			hasJSON = true
			continue
		}
		if v, ok, err := parseBoolFlag(a, "race"); ok {
			if err != nil {
				return testOptions{}, fmt.Errorf("invalid boolean value for %s: %w", a, err)
			}
			hasRace = v
			continue
		}
		if v, ok, err := parseBoolFlag(a, "v"); ok {
			if err != nil {
				// Leave non-boolean values (for example -v=test2json) for go test to handle.
				continue
			}
			verbose = v
			continue
		}
		switch {
		case a == "-ldflags" || a == "--ldflags":
			ldFlagIdx = i
			ldFlagEq = false
			ldFlagNext = false
			if i+1 < len(args) {
				ldFlagNext = true
				i++
			}
		case strings.HasPrefix(a, "-ldflags=") || strings.HasPrefix(a, "--ldflags="):
			ldFlagIdx = i
			ldFlagEq = true
			ldFlagNext = false
		}
	}
	goArgs := slices.Clone(args[:split])
	binArgs := args[split:]

	if hasRace && raceLDFlags != "" {
		switch {
		case ldFlagIdx >= 0 && ldFlagEq:
			k, v, _ := strings.Cut(goArgs[ldFlagIdx], "=")
			if v == "" {
				goArgs[ldFlagIdx] = k + "=" + raceLDFlags
			} else {
				goArgs[ldFlagIdx] = k + "=" + v + " " + raceLDFlags
			}
		case ldFlagIdx >= 0 && ldFlagNext:
			if goArgs[ldFlagIdx+1] == "" {
				goArgs[ldFlagIdx+1] = raceLDFlags
			} else {
				goArgs[ldFlagIdx+1] = goArgs[ldFlagIdx+1] + " " + raceLDFlags
			}
		case ldFlagIdx >= 0:
			// Trailing bare -ldflags has no value; leave it for go test to reject.
		default:
			goArgs = append([]string{"-ldflags=" + raceLDFlags}, goArgs...)
		}
	}
	if !hasJSON {
		goArgs = append([]string{"-json"}, goArgs...)
	}

	out := make([]string, 0, len(goArgs)+len(binArgs))
	out = append(out, goArgs...)
	out = append(out, binArgs...)
	return testOptions{args: out, verbose: verbose}, nil
}

func parseBoolFlag(arg, name string) (val bool, matched bool, err error) {
	rest, ok := strings.CutPrefix(arg, "--")
	if !ok {
		rest, ok = strings.CutPrefix(arg, "-")
		if !ok {
			return false, false, nil
		}
	}
	if rest == name {
		return true, true, nil
	}
	raw, ok := strings.CutPrefix(rest, name+"=")
	if !ok {
		return false, false, nil
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return false, true, err
	}
	return v, true, nil
}

type eventSummary struct {
	runs int
}

func consumeEvents(r io.Reader, verbose bool, stdout, stderr io.Writer) (eventSummary, error) {
	br := bufio.NewReader(r)
	buffers := map[eventKey]*strings.Builder{}
	pkgOrder := map[string][]string{}
	var summary eventSummary

	flushTest := func(k eventKey) error {
		b, ok := buffers[k]
		if !ok {
			return nil
		}
		delete(buffers, k)
		_, err := io.WriteString(stdout, b.String())
		return err
	}
	flushPkg := func(pkg string) error {
		for _, test := range pkgOrder[pkg] {
			if err := flushTest(eventKey{pkg: pkg, test: test}); err != nil {
				return err
			}
		}
		delete(pkgOrder, pkg)
		return nil
	}

	for {
		line, err := br.ReadBytes('\n')
		if len(line) > 0 {
			var ev testEvent
			if uerr := json.Unmarshal(line, &ev); uerr != nil {
				return summary, fmt.Errorf("decode go test -json event %q: %w", strings.TrimSpace(string(line)), uerr)
			}
			switch ev.Action {
			case "run":
				summary.runs++
				if !verbose && ev.Test != "" {
					pkgOrder[ev.Package] = append(pkgOrder[ev.Package], ev.Test)
				}
			case "output":
				if verbose || ev.Test == "" {
					if _, werr := io.WriteString(stdout, ev.Output); werr != nil {
						return summary, werr
					}
				} else {
					k := eventKey{pkg: ev.Package, test: ev.Test}
					b, ok := buffers[k]
					if !ok {
						b = &strings.Builder{}
						buffers[k] = b
					}
					b.WriteString(ev.Output)
				}
			case "build-output":
				if _, werr := io.WriteString(stderr, ev.Output); werr != nil {
					return summary, werr
				}
			case "fail":
				if ev.Test != "" {
					if ferr := flushTest(eventKey{pkg: ev.Package, test: ev.Test}); ferr != nil {
						return summary, ferr
					}
				} else {
					if ferr := flushPkg(ev.Package); ferr != nil {
						return summary, ferr
					}
				}
			case "pass", "skip":
				if ev.Test != "" {
					delete(buffers, eventKey{pkg: ev.Package, test: ev.Test})
				} else {
					delete(pkgOrder, ev.Package)
				}
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return summary, fmt.Errorf("read go test -json stream: %w", err)
		}
	}
	return summary, nil
}
