package halt_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/gen/defs/serverexitcodes"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// exits records the calls of the exit function of a Halter.
type exits struct {
	mu    sync.Mutex
	codes []int
}

func (e *exits) exit(code int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.codes = append(e.codes, code)
}

func (e *exits) got() []int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]int(nil), e.codes...)
}

// line is one log line, decoded.
type line map[string]any

// lines decodes the log lines in b.
func lines(t *testing.T, b *bytes.Buffer) []line {
	t.Helper()
	var out []line
	s := bufio.NewScanner(bytes.NewReader(b.Bytes()))
	for s.Scan() {
		var l line
		if err := json.Unmarshal(s.Bytes(), &l); err != nil {
			t.Fatalf("log line %q is not JSON: %v", s.Text(), err)
		}
		out = append(out, l)
	}
	return out
}

// newHalter returns a Halter that writes to b at the level debug, and the
// record of its exits.
func newHalter(b *bytes.Buffer) (*halt.Halter, *exits) {
	e := &exits{}
	return halt.New(logging.New(b, slog.LevelDebug), e.exit), e
}

// unknownMutation returns the error of an entry with a mutation of a kind that
// this build does not know.
func unknownMutation(t *testing.T) error {
	t.Helper()
	data, err := proto.Marshal(&internalv1.Entry{LeaderTime: timestamppb.Now(), Effects: []*internalv1.Effect{{}}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = logentry.DecodeEntry(1, data)
	if err == nil {
		t.Fatal("DecodeEntry of a mutation with no kind succeeded")
	}
	return fmt.Errorf("pass the entry at LSN 1 to the state machine: %w", err)
}

// canary is a value that a data value of a request could hold. No line of a
// stop holds it.
const canary = "secret_user_payload"

func TestStopWritesTheLineOfTheCaseAndExitsWith1(t *testing.T) {
	syncFailed := diskerr.WriteFailed(fmt.Errorf("sync the WAL segment s: %w", syscall.EIO))
	writeFailed := diskerr.WriteFailed(fmt.Errorf("write a frame: %w", syscall.ENOSPC))
	checksum := diskerr.Corrupted(errors.New("the checksum of the frame payload does not match"))
	readFailed := diskerr.Corrupted(fmt.Errorf("read a frame: %w", syscall.EIO))
	stalled := &vfs.StallError{Op: "sync", Path: "/d/wal/1.wal", Limit: time.Minute}
	mutation := unknownMutation(t)
	defect := dberr.Internal(errors.New("the phase moved back"))
	cases := []struct {
		name  string
		err   error
		event string
		// detail is the field error of the line.
		detail string
	}{{
		name:   "a failed sync",
		err:    fmt.Errorf("close the journal: %w", syncFailed),
		event:  "write_failed",
		detail: syncFailed.Error(),
	}, {
		name:   "a write with an I/O error",
		err:    writeFailed,
		event:  "write_failed",
		detail: writeFailed.Error(),
	}, {
		name:   "a write that did not return",
		err:    stalled,
		event:  "write_stalled",
		detail: "sync /d/wal/1.wal: the call did not return within 1m0s",
	}, {
		name:   "a checksum that does not match",
		err:    fmt.Errorf("open the WAL: %w", checksum),
		event:  "data_corrupted",
		detail: checksum.Error(),
	}, {
		name:   "a read with an I/O error",
		err:    readFailed,
		event:  "data_corrupted",
		detail: readFailed.Error(),
	}, {
		name:   "a mutation of a kind that this build does not know",
		err:    mutation,
		event:  "data_corrupted",
		detail: "decode the entry at LSN 1: mutation 0 of 1 has a kind that this build does not know",
	}, {
		name:   "a defect that dberr reports",
		err:    fmt.Errorf("apply the entry: %w", defect),
		event:  "bug_detected",
		detail: "the phase moved back",
	}, {
		name:   "a defect that a layer that keeps data found",
		err:    fmt.Errorf("flush: %w", diskerr.Defect(errors.New("the step changed a read (SE-3)"))),
		event:  "bug_detected",
		detail: "the step changed a read (SE-3)",
	}, {
		name:   "an error with no type that holds no data",
		err:    fmt.Errorf("apply the value %s: %w", canary, errors.New("bad")),
		event:  "bug_detected",
		detail: "an error of the types *fmt.wrapError, *errors.errorString",
	}, {
		name:   "a mark around an error with data",
		err:    fmt.Errorf("the value %s: %w", canary, writeFailed),
		event:  "write_failed",
		detail: writeFailed.Error(),
	}}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var b bytes.Buffer
			h, e := newHalter(&b)
			err := h.Stop(t.Context(), c.err)
			if got := e.got(); len(got) != 1 || got[0] != 1 {
				t.Fatalf("Stop called exit with %v, want exit(1) once", got)
			}
			if he, ok := errors.AsType[*halt.Error](err); !ok || he.Event != c.event || !errors.Is(err, c.err) {
				t.Errorf("Stop returned %#v, want a *halt.Error of %s that wraps the error", err, c.event)
			}
			ls := lines(t, &b)
			var errorLines []line
			for _, l := range ls {
				if l["level"] == "error" {
					errorLines = append(errorLines, l)
				}
			}
			if len(errorLines) != 1 || errorLines[0]["event"] != c.event {
				t.Fatalf("Stop wrote the error lines %v, want 1 line of %s", errorLines, c.event)
			}
			if last := ls[len(ls)-1]; last["event"] != c.event {
				t.Errorf("the last line is %v, want the line of %s", last, c.event)
			}
			if len(ls) != 1 {
				t.Errorf("Stop wrote %v, want only the line of %s", ls, c.event)
			}
			if errorLines[0]["error"] != c.detail {
				t.Errorf("the line of %s has the error %v, want %q", c.event, errorLines[0]["error"], c.detail)
			}
			if bytes.Contains(b.Bytes(), []byte(canary)) {
				t.Errorf("the line of %s holds %q, which only the text of an error with no type of the list has: %s", c.event, canary, b.Bytes())
			}
		})
	}
}

// TestDetailOfAnErrorWithNoType checks that the detail of an error with no
// type of the list names the types of every error of its tree, also of the
// errors that errors.Join and a format with two %w join, and not their text.
// It names no more than 32 types of a long chain, and it names no type for
// no error.
func TestDetailOfAnErrorWithNoType(t *testing.T) {
	const types = "an error of the types "
	long := errors.New(canary)
	for range 40 {
		long = fmt.Errorf("the value %s: %w", canary, long)
	}
	for _, c := range []struct {
		name string
		err  error
		want string
	}{
		{"no error", nil, "no error"},
		{"a joined error", errors.Join(fmt.Errorf("the value %s: %w", canary, errors.New("bad")), errors.New(canary)),
			types + "*errors.joinError, *fmt.wrapError, *errors.errorString, *errors.errorString"},
		{"a format with two %w", fmt.Errorf("%w: %w", errors.New(canary), fmt.Errorf("the value %s: %w", canary, errors.New("bad"))),
			types + "*fmt.wrapErrors, *errors.errorString, *fmt.wrapError, *errors.errorString"},
		{"a long chain", long, types + strings.Repeat("*fmt.wrapError, ", 32) + "..."},
	} {
		if got := halt.Detail(c.err); got != c.want {
			t.Errorf("%s: Detail = %q, want %q", c.name, got, c.want)
		}
	}
}

// failingWriter is an output whose writes fail.
type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, syscall.EIO }

func TestStopExitsWith4WithoutTheLine(t *testing.T) {
	cause := fmt.Errorf("sync: %w", journal.ErrWriteFailed)
	t.Run("an output that blocks", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			// Nothing reads the pipe, so the write of the line blocks.
			r, w := io.Pipe()
			e := &exits{}
			h := halt.New(logging.New(w, slog.LevelDebug), e.exit)
			start := clock.Real{}.MonoNow()
			err := h.Stop(t.Context(), cause)
			if waited := (clock.Real{}).MonoNow().Sub(start); waited != halt.LineLimit {
				t.Errorf("Stop waited %s for the line, want %s", waited, halt.LineLimit)
			}
			if got := e.got(); len(got) != 1 || got[0] != 4 {
				t.Errorf("Stop called exit with %v, want exit(4) once", got)
			}
			if he, ok := errors.AsType[*halt.Error](err); !ok || he.Event != "write_failed" {
				t.Errorf("Stop returned %v, want the *halt.Error of write_failed", err)
			}
			// The write fails then, and its goroutine ends.
			if err := r.Close(); err != nil {
				t.Fatal(err)
			}
		})
	})
	t.Run("an output that fails", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			e := &exits{}
			h := halt.New(logging.New(failingWriter{}, slog.LevelDebug), e.exit)
			start := clock.Real{}.MonoNow()
			_ = h.Stop(t.Context(), cause)
			if waited := (clock.Real{}).MonoNow().Sub(start); waited != 0 {
				t.Errorf("Stop waited %s after the write of the line failed, want no wait", waited)
			}
			if got := e.got(); len(got) != 1 || got[0] != 4 {
				t.Errorf("Stop called exit with %v, want exit(4) once", got)
			}
		})
	})
}

func TestStopWritesOnlyTheFirstLine(t *testing.T) {
	var b bytes.Buffer
	h, e := newHalter(&b)
	errs := make([]error, 8)
	calls := testworkers.Start(len(errs), func(i int) error {
		errs[i] = h.Stop(t.Context(), fmt.Errorf("read %d: %w", i, journal.ErrDataCorrupted))
		return nil
	})
	if err := calls.Wait(); err != nil {
		t.Fatal(err)
	}
	later := h.Stop(t.Context(), fmt.Errorf("sync: %w", journal.ErrWriteFailed))
	if got := e.got(); len(got) != 1 {
		t.Fatalf("9 calls of Stop called exit %v, want once", got)
	}
	var stopped int
	for _, l := range lines(t, &b) {
		if l["level"] == "error" {
			stopped++
		}
	}
	if stopped != 1 {
		t.Errorf("9 calls of Stop wrote %d error lines, want 1:\n%s", stopped, b.String())
	}
	first, ok := errors.AsType[*halt.Error](later)
	if !ok || first.Event != "data_corrupted" {
		t.Fatalf("a call of Stop after the first stop returned %v, want the *halt.Error of the first stop", later)
	}
	for i, err := range errs {
		if got, ok := errors.AsType[*halt.Error](err); !ok || got != first {
			t.Errorf("call %d of Stop returned %v, want the error of the first stop %v", i, err, first)
		}
	}
}

func TestFatal(t *testing.T) {
	cases := []struct {
		err  error
		want bool
	}{
		{fmt.Errorf("sync: %w", journal.ErrWriteFailed), true},
		{fmt.Errorf("read: %w", journal.ErrDataCorrupted), true},
		{unknownMutation(t), true},
		{journal.ErrClosed, false},
		{context.Canceled, false},
		{errors.New("append an entry of 2000 bytes: the WAL takes entries of at most 1000 bytes"), false},
	}
	for _, c := range cases {
		if got := halt.Fatal(c.err); got != c.want {
			t.Errorf("Fatal(%q) = %t, want %t", c.err, got, c.want)
		}
	}
}

func TestDirectFatal(t *testing.T) {
	writeFailed := diskerr.WriteFailed(errors.New("eio"))
	corrupted := diskerr.Corrupted(errors.New("bad checksum"))
	defect := diskerr.Defect(errors.New("the step changed a read (SE-3)"))
	stalled := &vfs.StallError{Op: "sync", Path: "/d/wal/1.wal", Limit: time.Minute}
	mutation := unknownMutation(t)
	var nilDiskErr *diskerr.Error
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"write_failed_mark", writeFailed, true},
		{"corrupted_mark", corrupted, true},
		{"defect_mark", defect, false},
		{"defect_wrapping_write_failed", diskerr.Defect(writeFailed), false},
		{"nil_diskerr", nilDiskErr, false},
		{"stall_error", stalled, true},
		{"unknown_mutation_wrapped", mutation, false},
		{"unknown_mutation_direct", errors.Unwrap(mutation), true},
		{"write_failed_sentinel", diskerr.ErrWriteFailed, true},
		{"corrupted_sentinel", diskerr.ErrDataCorrupted, true},
		{"defect_sentinel", diskerr.ErrDefect, false},
		{"unknown_mutation_sentinel", logentry.ErrUnknownMutation, true},
		{"stalled_sentinel", vfs.ErrStalled, true},
		{"wrapped_write_failed", fmt.Errorf("wrap: %w", writeFailed), false},
		{"joined_write_failed", errors.Join(writeFailed), false},
		{"nil", nil, false},
	}
	for _, c := range cases {
		if got := halt.DirectFatal(c.err); got != c.want {
			t.Errorf("%s: DirectFatal(%T %v) = %t, want %t", c.name, c.err, c.err, got, c.want)
		}
	}
}

// failFirstWriter fails its first write, and keeps the later lines.
type failFirstWriter struct {
	failed bool
	b      bytes.Buffer
}

func (w *failFirstWriter) Write(p []byte) (int, error) {
	if !w.failed {
		w.failed = true
		return 0, syscall.EIO
	}
	return w.b.Write(p)
}

// TestNoLineFollowsTheLineOfTheStop checks that the line of the stop is the
// last line of the log, also when its write fails. The exit function writes
// a line, as another goroutine does until the exit ends the process.
func TestNoLineFollowsTheLineOfTheStop(t *testing.T) {
	cause := fmt.Errorf("read a block: %w", journal.ErrDataCorrupted)
	cases := []struct {
		name string
		out  *failFirstWriter
		code int
		want []string
	}{
		{"a written line", &failFirstWriter{failed: true}, 1, []string{"data_corrupted"}},
		{"a line whose write failed", &failFirstWriter{}, 4, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			logger := logging.New(c.out, slog.LevelDebug)
			e := &exits{}
			h := halt.New(logger, func(code int) {
				e.exit(code)
				logger.Log(t.Context(), events.ServerStarted(dberr.Sprintf("0.0.0"), dberr.Sprintf("127.0.0.1:1"), nil))
			})
			_ = h.Stop(t.Context(), cause)
			if got := e.got(); len(got) != 1 || got[0] != c.code {
				t.Errorf("Stop called exit with %v, want exit(%d) once", got, c.code)
			}
			var got []string
			for _, l := range lines(t, &c.out.b) {
				got = append(got, fmt.Sprint(l["event"]))
			}
			if !slices.Equal(got, c.want) {
				t.Errorf("the log has the lines of %v, want %v", got, c.want)
			}
		})
	}
}

// A stop that began before End decides the exit code of the process. The
// output of the stop is a pipe that the test reads, so the stop holds the
// Halter in the middle of its line while End comes: the order in which a
// process that ended with no failure would exit with 0 after the line of a
// stop. End waits for the stop, calls no exit of its own, and returns the
// exit code 1 of the stop.
func TestEndWaitsForAStopThatBeganBeforeIt(t *testing.T) {
	r, w := io.Pipe()
	e := &exits{}
	h := halt.New(logging.New(w, slog.LevelDebug), e.exit)
	var stopErr error
	stop := testworkers.Start(1, func(int) error {
		stopErr = h.Stop(t.Context(), fmt.Errorf("read a block: %w", journal.ErrDataCorrupted))
		return nil
	})
	// The logger writes the line in one write, which blocks until the pipe
	// is read whole: the first byte says that the stop holds the Halter.
	first := make([]byte, 1)
	if _, err := io.ReadFull(r, first); err != nil {
		t.Fatal(err)
	}
	var code serverexitcodes.Item
	end := testworkers.Start(1, func(int) error {
		code = h.End()
		return nil
	})
	rest, err := bufio.NewReader(r).ReadBytes('\n')
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(stop.Wait(), end.Wait(), r.Close()); err != nil {
		t.Fatal(err)
	}
	if code != serverexitcodes.Code1 {
		t.Errorf("End during a stop returned the exit code %d, want the exit code 1 of the stop", code.Code())
	}
	if got := e.got(); !slices.Equal(got, []int{1}) {
		t.Errorf("the stop and End called exit with %v, want exit(1) once", got)
	}
	if he, ok := errors.AsType[*halt.Error](stopErr); !ok || he.Event != "data_corrupted" {
		t.Errorf("Stop returned %v, want the *halt.Error of data_corrupted", stopErr)
	}
	if b := append(first, rest...); !bytes.Contains(b, []byte(`"event":"data_corrupted"`)) {
		t.Errorf("the stop wrote %q, want the line of data_corrupted", b)
	}
}

// End ends the process with the exit code 0 when no stop began. A Stop
// after End writes no line, calls no exit, and returns ErrEnded.
func TestAStopAfterEndWritesNoLine(t *testing.T) {
	var b bytes.Buffer
	h, e := newHalter(&b)
	if code := h.End(); code != serverexitcodes.Code0 {
		t.Fatalf("End returned the exit code %d, want 0", code.Code())
	}
	if err := h.Stop(t.Context(), fmt.Errorf("read a block: %w", journal.ErrDataCorrupted)); !errors.Is(err, halt.ErrEnded) {
		t.Errorf("Stop after End = %v, want ErrEnded", err)
	}
	if got := e.got(); !slices.Equal(got, []int{0}) {
		t.Errorf("End and a later Stop called exit with %v, want exit(0) once", got)
	}
	if b.Len() != 0 {
		t.Errorf("a Stop after End wrote %q, want no line", b.String())
	}
}

type testEnded struct {
	msg   string
	event events.Record
}

func (e testEnded) Error() string             { return e.msg }
func (e testEnded) StopRecord() events.Record { return e.event }

func TestStopEndedExitsWith3EvenWithoutTheLine(t *testing.T) {
	ended := testEnded{
		msg:   "superseded",
		event: events.BackupSuperseded(dberr.Sprintf("db1"), 1, 2),
	}
	t.Run("line written", func(t *testing.T) {
		var b bytes.Buffer
		h, e := newHalter(&b)
		err := h.Stop(t.Context(), ended)
		if got := e.got(); !slices.Equal(got, []int{3}) {
			t.Fatalf("Stop(ended) exit = %v, want [3]", got)
		}
		if he, ok := errors.AsType[*halt.Error](err); !ok || he.Event != "backup_superseded" {
			t.Fatalf("Stop(ended) returned %#v, want *halt.Error of backup_superseded", err)
		}
		ls := lines(t, &b)
		if len(ls) != 1 || ls[0]["event"] != "backup_superseded" {
			t.Fatalf("lines = %v, want 1 backup_superseded line", ls)
		}
		if ls[0]["history_number"] != float64(1) || ls[0]["superseded_by_history"] != float64(2) {
			t.Fatalf("fields = %v, want history_number=1 superseded_by_history=2", ls[0])
		}
	})
	t.Run("blocked output", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r, w := io.Pipe()
			e := &exits{}
			h := halt.New(logging.New(w, slog.LevelDebug), e.exit)
			start := clock.Real{}.MonoNow()
			err := h.Stop(t.Context(), ended)
			if waited := (clock.Real{}).MonoNow().Sub(start); waited != halt.LineLimit {
				t.Errorf("Stop(ended) waited %s, want %s", waited, halt.LineLimit)
			}
			if got := e.got(); !slices.Equal(got, []int{3}) {
				t.Fatalf("Stop(ended) on blocked pipe exit = %v, want [3]", got)
			}
			if he, ok := errors.AsType[*halt.Error](err); !ok || he.Event != "backup_superseded" {
				t.Fatalf("Stop(ended) returned %#v, want *halt.Error of backup_superseded", err)
			}
			if err := r.Close(); err != nil {
				t.Fatal(err)
			}
		})
	})
	t.Run("failing writer", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			e := &exits{}
			h := halt.New(logging.New(failingWriter{}, slog.LevelDebug), e.exit)
			_ = h.Stop(t.Context(), ended)
			if got := e.got(); !slices.Equal(got, []int{3}) {
				t.Fatalf("Stop(ended) on failing writer exit = %v, want [3]", got)
			}
		})
	})
	t.Run("End waits for Stop(ended)", func(t *testing.T) {
		r, w := io.Pipe()
		e := &exits{}
		h := halt.New(logging.New(w, slog.LevelDebug), e.exit)
		stop := testworkers.Start(1, func(int) error {
			_ = h.Stop(t.Context(), ended)
			return nil
		})
		first := make([]byte, 1)
		if _, err := io.ReadFull(r, first); err != nil {
			t.Fatal(err)
		}
		var code serverexitcodes.Item
		end := testworkers.Start(1, func(int) error {
			code = h.End()
			return nil
		})
		if _, err := bufio.NewReader(r).ReadBytes('\n'); err != nil {
			t.Fatal(err)
		}
		if err := errors.Join(stop.Wait(), end.Wait(), r.Close()); err != nil {
			t.Fatal(err)
		}
		if code != serverexitcodes.Code3 {
			t.Fatalf("End during Stop(ended) = %d, want 3", code.Code())
		}
		if got := e.got(); !slices.Equal(got, []int{3}) {
			t.Fatalf("exits = %v, want [3]", got)
		}
	})
}
