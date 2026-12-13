package logentry_test

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/logentry"
)

func TestTicketNamesAnEntryByTermAndLSN(t *testing.T) {
	a := logentry.NewTicket(2, 5)
	if a.Term() != 2 || a.LSN() != 5 {
		t.Fatalf("NewTicket(2, 5) has term %d and LSN %d", a.Term(), a.LSN())
	}
	if a.IsZero() {
		t.Error("NewTicket(2, 5).IsZero() = true")
	}
	if !(logentry.Ticket{}).IsZero() {
		t.Error("the zero Ticket is not zero")
	}
	// Two entries at one LSN in different terms are different entries.
	if a == logentry.NewTicket(3, 5) {
		t.Error("the tickets of LSN 5 in terms 2 and 3 are equal")
	}
	if a != logentry.NewTicket(2, 5) {
		t.Error("two tickets of term 2 and LSN 5 are not equal")
	}
}
