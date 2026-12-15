//go:build osmiatest

package statemachine_test

import (
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/choice"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// TestProjectionModelFindsEachDefect turns on each defect of the Columnar
// Store of the State Machine: the model test must see it, and shrink it to a
// run of a few steps.
func TestProjectionModelFindsEachDefect(t *testing.T) {
	for _, defect := range []string{"cpart_skip_mark_on_write", "cpart_unlinked_while_pinned"} {
		t.Run(defect, func(t *testing.T) {
			testport.SetDefect(defect, true)
			defer testport.SetDefect(defect, false)
			findsAFault(t, func(s *choice.Source) error {
				_, err := runProjectionModel(t, s, 50, smNoFault)
				return err
			})
		})
	}
}
