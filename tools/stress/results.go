package main

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
)

// results are the failures and the times of the tests of every pass.
type results struct {
	failures map[failure]int
	times    map[testName]*testTime
}

// failure is a failure of a test of a package, of a kind.
type failure struct {
	pkg, test, kind string
}

// testName names a test of a package.
type testName struct {
	pkg, test string
}

// testTime is the time of the runs of a test that ended, in seconds.
type testTime struct {
	runs           int
	total, longest float64
}

func newResults() *results {
	return &results{failures: map[failure]int{}, times: map[testName]*testTime{}}
}

// fail counts a failure of kind of the test of pkg.
func (r *results) fail(pkg, test, kind string) {
	r.failures[failure{pkg, test, kind}]++
}

// time counts a run of the test of pkg that ended after elapsed seconds.
func (r *results) time(pkg, test string, elapsed float64) {
	t := r.times[testName{pkg, test}]
	if t == nil {
		t = &testTime{}
		r.times[testName{pkg, test}] = t
	}
	t.runs++
	t.total += elapsed
	t.longest = max(t.longest, elapsed)
}

// write writes the file of the failures at failures, and the file of the
// times at times. It writes no file whose path is "".
func (r *results) write(failures, times string) error {
	var failed, timed []string
	for f, n := range r.failures {
		failed = append(failed, fmt.Sprintf("%s\t%s\t%s\t%d\n", f.pkg, f.test, f.kind, n))
	}
	for name, t := range r.times {
		timed = append(timed, fmt.Sprintf("%s\t%s\t%d\t%.3f\t%.3f\n", name.pkg, name.test, t.runs, t.total, t.longest))
	}
	return errors.Join(writeLines(failures, failed), writeLines(times, timed))
}

// writeLines writes lines, sorted, to path through a sibling temporary file
// and rename, or does nothing when path is "". A tab sorts before every other
// character of a line, so the lines sort by their first field, and then by
// the next.
func writeLines(path string, lines []string) (err error) {
	if path == "" {
		return nil
	}
	slices.Sort(lines)
	tmp, err := os.CreateTemp(filepath.Dir(path), ".stress-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	closed := false
	defer func() {
		if !closed {
			if cerr := tmp.Close(); cerr != nil {
				err = errors.Join(err, cerr)
			}
		}
		if err != nil {
			if rerr := os.Remove(tmpName); rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
				err = errors.Join(err, rerr)
			}
		}
	}()
	w := bufio.NewWriter(tmp)
	for _, line := range lines {
		if _, err = w.WriteString(line); err != nil {
			return err
		}
	}
	if err = w.Flush(); err != nil {
		return err
	}
	closed = true
	if err = tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}
