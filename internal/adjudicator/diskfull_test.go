package adjudicator

import (
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func TestDiskFullGatePoliciesStrictModeAndDefects(t *testing.T) {
	j := newJournal(0)
	full := true
	a := Start(Config{
		Journal:    j,
		Clock:      fixedClock{},
		IsDiskFull: func() bool { return full },
	})

	// RejectClient fails with DISK_FULL and records the scene.
	rejReq := write(0, "a")
	rejReq.DiskFullPolicy = commitrequest.DiskFullRejectClient
	beforeScene := testport.SceneCount(testport.DiskFullRejected)
	_, err := a.Commit(t.Context(), rejReq)
	wantReason(t, "reject client on full disk", err, reasons.DiskFull)
	if testport.Enabled && testport.SceneCount(testport.DiskFullRejected)-beforeScene != 1 {
		t.Fatalf("disk_full_rejected delta = %d, want 1", testport.SceneCount(testport.DiskFullRejected)-beforeScene)
	}

	// AdmitClient and AllowInternal pass on full disk.
	admitReq := write(j.last, "b")
	admitReq.DiskFullPolicy = commitrequest.DiskFullAdmitClient
	if ans := commit(t, a, admitReq); ans.Kind != Committed {
		t.Fatalf("admit client on full disk = %+v, want Committed", ans)
	}
	intReq := write(j.last, "c")
	intReq.DiskFullPolicy = commitrequest.DiskFullAllowInternal
	if ans := commit(t, a, intReq); ans.Kind != Committed {
		t.Fatalf("allow internal on full disk = %+v, want Committed", ans)
	}

	// Reads pass while full.
	if ans := commit(t, a, Request{Snapshot: j.last, Reads: points("a")}); ans.Kind != Committed {
		t.Fatalf("read-only check on full disk = %+v, want Committed", ans)
	}

	// Unknown policy fails closed even when disk is not full.
	full = false
	badReq := write(j.last, "d")
	badReq.DiskFullPolicy = commitrequest.DiskFullPolicy(99)
	if _, err := a.Commit(t.Context(), badReq); err == nil {
		t.Fatal("unknown DiskFullPolicy succeeded, want error")
	}

	// StrictClientDiskFullPolicy faults unset non-StreamOp writes even when not full.
	strict := Start(Config{
		Journal:                    newJournal(0),
		Clock:                      fixedClock{},
		IsDiskFull:                 func() bool { return false },
		StrictClientDiskFullPolicy: true,
	})
	if _, err := strict.Commit(t.Context(), write(0, "x")); err == nil {
		t.Fatal("unset policy write in strict mode succeeded, want error")
	}

	// Defects break each rule so falsifiable checks detect them.
	if testport.Enabled {
		full = true
		testport.SetDefect(testport.DiskFullAllowsWrites, true)
		if ans := commit(t, a, rejReq); ans.Kind != Committed {
			testport.SetDefect(testport.DiskFullAllowsWrites, false)
			t.Fatalf("with disk_full_allows_writes = %+v, want Committed", ans)
		}
		testport.SetDefect(testport.DiskFullAllowsWrites, false)

		testport.SetDefect(testport.DiskFullBlocksReclaim, true)
		_, err := a.Commit(t.Context(), admitReq)
		testport.SetDefect(testport.DiskFullBlocksReclaim, false)
		wantReason(t, "with disk_full_blocks_reclaim", err, reasons.DiskFull)
	}
}
