package harness

import (
	"errors"
	"fmt"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
)

// closeErr is a Machine whose close returns its error.
type closeErr struct{ err error }

func (c closeErr) Close() error { return c.err }

// TestCloseCheckedDropsOnlyTheCorruptionThatTheCheckFound closes a Machine
// whose close returns the stop after a corrupted file, another error, or
// both, after a check of the state that found the corrupted data or did not.
// closeChecked drops the corruption only when the check found it, and keeps
// every other error.
func TestCloseCheckedDropsOnlyTheCorruptionThatTheCheckFound(t *testing.T) {
	stop := fmt.Errorf("the state machine stopped after a broken layer: %w", diskerr.Corrupted(errors.New("the checksum of the chunk does not match")))
	other := errors.New("close the Table / State layer: the file is closed")
	for _, tc := range []struct {
		name          string
		close         error
		corrupted     bool
		want          error
		wantCorrupted bool
	}{
		{"no error", nil, true, nil, false},
		{"the stop that the check found", stop, true, nil, false},
		{"the stop that the check found and another error", errors.Join(stop, other), true, other, false},
		{"another error after a check that found the stop", other, true, other, false},
		{"a corruption that the check did not find", stop, false, stop, true},
		{"a corruption that the check did not find and another error", errors.Join(stop, other), false, other, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := closeChecked(closeErr{tc.close}, tc.corrupted)
			if tc.want == nil {
				if err != nil {
					t.Fatalf("closeChecked returned %v, want nil", err)
				}
				return
			}
			if !errors.Is(err, tc.want) || errors.Is(err, diskerr.ErrDataCorrupted) != tc.wantCorrupted {
				t.Fatalf("closeChecked returned %v, want %v, with data_corrupted %v", err, tc.want, tc.wantCorrupted)
			}
		})
	}
}
