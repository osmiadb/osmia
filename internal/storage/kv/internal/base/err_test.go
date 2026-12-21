package base

import (
	"errors"
	"fmt"
	"testing"
)

func TestJoinErr(t *testing.T) {
	sticky := errors.New("sticky disk failure")
	other := errors.New("secondary failure")
	wrapped := fmt.Errorf("wrap: %w", sticky)

	// sameErr checks exact identity without triggering errorlint: if got wraps
	// want in a joinError or another wrapper, errors.Is(want, got) is false.
	sameErr := func(got, want error) bool {
		return errors.Is(got, want) && errors.Is(want, got)
	}

	t.Run("same sticky error keeps identity", func(t *testing.T) {
		got := JoinErr(sticky, sticky)
		if !sameErr(got, sticky) {
			t.Fatalf("JoinErr(sticky, sticky) = %#v, want exact %#v", got, sticky)
		}
		if got := JoinErr(wrapped, sticky); !sameErr(got, wrapped) {
			t.Fatalf("JoinErr(wrapped, sticky) = %#v, want exact %#v", got, wrapped)
		}
	})

	t.Run("distinct or wrapped secondary errors are joined", func(t *testing.T) {
		got := JoinErr(sticky, other)
		if !errors.Is(got, sticky) || !errors.Is(got, other) {
			t.Fatalf("JoinErr(sticky, other) = %v, want both %v and %v", got, sticky, other)
		}
		got = JoinErr(sticky, wrapped)
		if !errors.Is(got, sticky) || !errors.Is(got, wrapped) {
			t.Fatalf("JoinErr(sticky, wrapped) = %v, want both %v and %v", got, sticky, wrapped)
		}
	})

	t.Run("nil errors are skipped", func(t *testing.T) {
		if got := JoinErr(nil, other); !sameErr(got, other) {
			t.Fatalf("JoinErr(nil, other) = %#v, want exact %#v", got, other)
		}
		if got := JoinErr(sticky, nil); !sameErr(got, sticky) {
			t.Fatalf("JoinErr(sticky, nil) = %#v, want exact %#v", got, sticky)
		}
		if got := JoinErr(nil, nil); got != nil {
			t.Fatalf("JoinErr(nil, nil) = %#v, want nil", got)
		}
	})
}
