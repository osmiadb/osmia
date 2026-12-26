//go:build osmiatest

package harness

import (
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func TestDMLAndTableTTLTestportHooks(t *testing.T) {
	defects := []string{
		testport.DefectDMLChunkDropLastRow,
		testport.DefectDMLChunkSkipCursorAdvance,
		testport.DefectDMLChunkCrossTenantBleed,
		testport.DefectDropCascadeSkipPausedDMLKill,
		testport.DefectTableTTLExpireBeforeDeadline,
		testport.DefectTableTTLSkipFenceCheck,
		testport.DefectTableTTLIgnoreBackgroundPaused,
	}
	t.Cleanup(func() {
		for _, name := range defects {
			testport.SetDefect(name, false)
		}
		testport.SetFault(testport.Disk, testport.DMLJobRegisterHold, false)
		testport.SetDMLChunkRows(0)
	})
	for _, name := range defects {
		if testport.Defect(name) {
			t.Fatalf("defect %q initially enabled", name)
		}
		testport.SetDefect(name, true)
		if !testport.Defect(name) {
			t.Fatalf("defect %q did not enable", name)
		}
		testport.SetDefect(name, false)
	}
	testport.SetFault(testport.Disk, testport.DMLJobRegisterHold, true)
	if !testport.Fault(testport.Disk, testport.DMLJobRegisterHold) {
		t.Fatal("DMLJobRegisterHold did not enable")
	}
	testport.SetFault(testport.Disk, testport.DMLJobRegisterHold, false)
	testport.SetDMLChunkRows(3)
	if got := testport.DMLChunkRows(1000, 8); got != 3 {
		t.Fatalf("DMLChunkRows = %d, want 3", got)
	}
	testport.SetDMLChunkRows(0)
}
