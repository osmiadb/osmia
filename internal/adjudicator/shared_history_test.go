package adjudicator

import (
	"fmt"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func TestCommitHistoryBoundsEvictionAndResetFloor(t *testing.T) {
	h := NewCommitHistoryWithBudget(5, 10)
	if got := h.Floor(); got != 5 {
		t.Fatalf("Floor = %d, want 5", got)
	}

	// Snapshot before floor aborts with BeforeFloor.
	if reason, _, aborted := h.Check(4, points("\x01a")); !aborted || reason != commitrequest.BeforeFloor {
		t.Fatalf("Check(4) = (%v, %v), want BeforeFloor", reason, aborted)
	}
	if _, _, aborted := h.Check(5, points("\x01a")); aborted {
		t.Fatalf("Check(5) unexpectedly aborted before any writes")
	}

	// Writes at or below floor are ignored.
	h.Add(5, points("\x01a"))
	if _, _, aborted := h.Check(5, points("\x01a")); aborted {
		t.Fatalf("Check(5) aborted on write at floor")
	}

	// Add entries up to budget (4 + 6 = 10 bytes).
	h.Add(6, points("\x01a", "\x01b"))
	h.Add(7, points("\x01cdefg"))
	if got := h.Size(); got != 10 {
		t.Fatalf("Size = %d, want 10", got)
	}
	if reason, idx, aborted := h.Check(5, points("\x01z", "\x01b")); !aborted || reason != commitrequest.Conflict || idx != 1 {
		t.Fatalf("Check(5, [z, b]) = (%v, %d, %v), want (Conflict, 1, true)", reason, idx, aborted)
	}
	if _, _, aborted := h.Check(6, points("\x01b")); aborted {
		t.Fatalf("Check(6, [b]) unexpectedly aborted at write LSN")
	}

	// Adding 2 more bytes evicts LSN 6 (limited=6).
	h.Add(8, points("\x01g"))
	if reason, _, aborted := h.Check(5, points("\x01z")); !aborted || reason != commitrequest.HistoryLimit {
		t.Fatalf("Check(5, [z]) after eviction = (%v, %v), want HistoryLimit", reason, aborted)
	}
	if _, _, aborted := h.Check(6, points("\x01z")); aborted {
		t.Fatalf("Check(6, [z]) at evicted LSN unexpectedly aborted")
	}

	// Wide range write (TRUNCATE) conflicts with point read inside it.
	h.Add(9, []commitrequest.Range{{Lower: []byte("\x01m"), Upper: []byte("\x01p")}})
	if reason, idx, aborted := h.Check(8, points("\x01n")); !aborted || reason != commitrequest.Conflict || idx != 0 {
		t.Fatalf("Check(8, [n]) against wide range = (%v, %d, %v), want (Conflict, 0, true)", reason, idx, aborted)
	}

	// ResetFloor clears history and raises floor.
	h.ResetFloor(20)
	if got := h.Floor(); got != 20 {
		t.Fatalf("Floor after ResetFloor = %d, want 20", got)
	}
	if got := h.Size(); got != 0 {
		t.Fatalf("Size after ResetFloor = %d, want 0", got)
	}
	if reason, _, aborted := h.Check(19, points("\x01z")); !aborted || reason != commitrequest.BeforeFloor {
		t.Fatalf("Check(19) after ResetFloor(20) = (%v, %v), want BeforeFloor", reason, aborted)
	}
	if _, _, aborted := h.Check(20, points("\x01n")); aborted {
		t.Fatalf("Check(20) after ResetFloor(20) unexpectedly aborted")
	}
}

func TestCommitHistoryConcurrentAccess(t *testing.T) {
	h := NewCommitHistory(0)
	const writers = 1
	const readers = 4
	w := testworkers.Start(writers+readers, func(id int) error {
		if id == 0 {
			for i := 1; i <= 200; i++ {
				h.Add(logentry.LSN(i), points(fmt.Sprintf("\x01k%04d", i)))
			}
			return nil
		}
		for i := range 200 {
			_, _, _ = h.Check(logentry.LSN(i), points(fmt.Sprintf("\x01k%04d", (i%50)+1)))
		}
		return nil
	})
	if err := w.Wait(); err != nil {
		t.Fatalf("concurrent CommitHistory access: %v", err)
	}
}
