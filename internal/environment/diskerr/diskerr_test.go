package diskerr_test

import (
	"errors"
	"fmt"
	"io/fs"
	"syscall"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
)

func TestAMarkKeepsTheErrorAndItsCauses(t *testing.T) {
	cause := &fs.PathError{Op: "write", Path: "f", Err: syscall.ENOSPC}
	cases := []struct {
		name      string
		err       error
		mark, not error
	}{
		{"a failed write", diskerr.WriteFailed(cause), diskerr.ErrWriteFailed, diskerr.ErrDataCorrupted},
		{"corrupted data", diskerr.Corrupted(cause), diskerr.ErrDataCorrupted, diskerr.ErrWriteFailed},
		{"a defect", diskerr.Defect(cause), diskerr.ErrDefect, diskerr.ErrDataCorrupted},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			wrapped := fmt.Errorf("flush the store: %w", c.err)
			if !errors.Is(wrapped, c.mark) || errors.Is(wrapped, c.not) {
				t.Errorf("errors.Is(%q) reports the mark %t and the other mark %t, want only the mark", wrapped, errors.Is(wrapped, c.mark), errors.Is(wrapped, c.not))
			}
			if !errors.Is(wrapped, syscall.ENOSPC) {
				t.Errorf("errors.Is(%q, ENOSPC) = false, want the cause", wrapped)
			}
			if pe, ok := errors.AsType[*fs.PathError](wrapped); !ok || pe != cause {
				t.Errorf("errors.AsType(%q) = %v, want the cause", wrapped, pe)
			}
			if c.err.Error() != cause.Error() {
				t.Errorf("the mark has the message %q, want the message of the cause %q", c.err, cause)
			}
		})
	}
}

func TestAMarkOfNoErrorIsNoError(t *testing.T) {
	if err := diskerr.WriteFailed(nil); err != nil {
		t.Errorf("WriteFailed(nil) = %v, want nil", err)
	}
	if err := diskerr.Corrupted(nil); err != nil {
		t.Errorf("Corrupted(nil) = %v, want nil", err)
	}
	if err := diskerr.Defect(nil); err != nil {
		t.Errorf("Defect(nil) = %v, want nil", err)
	}
}

func TestOutsidePutsTheMarkAroundTheWholeError(t *testing.T) {
	cause := errors.New("the block has a bad checksum")
	cases := []struct {
		name string
		err  error
		mark error
	}{
		{"corrupted data", fmt.Errorf("read the file f: %w", diskerr.Corrupted(cause)), diskerr.ErrDataCorrupted},
		{"a failed write", fmt.Errorf("sync the file f: %w", diskerr.WriteFailed(cause)), diskerr.ErrWriteFailed},
		{"a defect", fmt.Errorf("check the file f: %w", diskerr.Defect(cause)), diskerr.ErrDefect},
		{"corrupted data before a failed write", fmt.Errorf("the file f: %w", errors.Join(diskerr.WriteFailed(cause), diskerr.Corrupted(cause))), diskerr.ErrDataCorrupted},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := diskerr.Outside(c.err)
			e, ok := errors.AsType[*diskerr.Error](got)
			if !ok || e.Error() != c.err.Error() || !errors.Is(e, c.mark) || !errors.Is(e, cause) {
				t.Errorf("Outside(%q) = %#v, want a mark of %v with the whole message and the cause", c.err, got, c.mark)
			}
		})
	}
}

func TestOutsideKeepsAnErrorWithNoMark(t *testing.T) {
	plain := fmt.Errorf("read the file f: %w", errors.New("bad"))
	if got := diskerr.Outside(plain); !errors.Is(got, plain) || got.Error() != plain.Error() {
		t.Errorf("Outside(%q) = %q, want the error", plain, got)
	} else if _, ok := errors.AsType[*diskerr.Error](got); ok {
		t.Errorf("Outside(%q) = %#v, want no mark", plain, got)
	}
	if got := diskerr.Outside(nil); got != nil {
		t.Errorf("Outside(nil) = %v, want nil", got)
	}
}
