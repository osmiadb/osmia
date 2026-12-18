package closeonce_test

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/closeonce"
)

func TestDoReleasesOnceAndReturnsTheErrorOfThatRelease(t *testing.T) {
	var o closeonce.Once
	calls := 0
	fail := errors.New("release failed")
	release := func() error {
		calls++
		return fail
	}
	if err := o.Do(release); !errors.Is(err, fail) {
		t.Errorf("the first Do = %v; want %v", err, fail)
	}
	for range 3 {
		if err := o.Do(release); err != nil {
			t.Errorf("a later Do = %v; want nil", err)
		}
	}
	if calls != 1 {
		t.Errorf("release ran %d times; want 1", calls)
	}
}

func TestDoMakesNoAllocation(t *testing.T) {
	var o closeonce.Once
	release := func() error { return nil }
	if n := testing.AllocsPerRun(100, func() { _ = o.Do(release) }); n != 0 {
		t.Errorf("Do makes %v allocations; want 0", n)
	}
}
