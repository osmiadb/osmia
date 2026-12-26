package commitlog

import (
	"bytes"
	"path/filepath"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
)

type recordingTicketSM struct {
	journaltest.NoSnapshots
	tickets []logentry.Ticket
}

func (m *recordingTicketSM) AppliedLSN() logentry.LSN {
	return logentry.LSN(len(m.tickets))
}

func (m *recordingTicketSM) Apply(ticket logentry.Ticket, _ []byte) error {
	m.tickets = append(m.tickets, ticket)
	return nil
}

func TestShardLogRunUsesTermZeroForRecoveryAndTermOneForLiveAppends(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "wal")
	fs := vfs.OS{}
	shID := ids.ShardID("shard_1")

	cl1, err := Open(fs, dir, Options{Gate: gate.New(gate.Config{})})
	if err != nil {
		t.Fatalf("Open 1: %v", err)
	}
	s1, err := cl1.Shard(shID)
	if err != nil {
		_ = cl1.Close()
		t.Fatalf("Shard 1: %v", err)
	}
	for range 2 {
		tk := journaltest.MustAppend(t, t.Context(), s1, bytes.Repeat([]byte("a"), 8))
		if tk.Term() != 1 {
			t.Fatalf("live append ticket term = %d, want 1", tk.Term())
		}
		if err := s1.WaitCommitted(t.Context(), tk); err != nil {
			t.Fatalf("WaitCommitted: %v", err)
		}
	}
	if err := s1.Close(); err != nil {
		t.Fatalf("Close shard 1: %v", err)
	}
	if err := cl1.Close(); err != nil {
		t.Fatalf("Close log 1: %v", err)
	}

	cl2, err := Open(fs, dir, Options{Gate: gate.New(gate.Config{})})
	if err != nil {
		t.Fatalf("Open 2: %v", err)
	}
	defer func() { _ = cl2.Close() }()
	s2, err := cl2.Shard(shID)
	if err != nil {
		t.Fatalf("Shard 2: %v", err)
	}
	defer func() { _ = s2.Close() }()

	tk3 := journaltest.MustAppend(t, t.Context(), s2, bytes.Repeat([]byte("b"), 8))
	if err := s2.WaitCommitted(t.Context(), tk3); err != nil {
		t.Fatalf("WaitCommitted(3): %v", err)
	}

	rec := &recordingTicketSM{}
	if err := journaltest.RunTo(t.Context(), s2, rec, 3); err != nil {
		t.Fatalf("RunTo(3): %v", err)
	}
	want := []logentry.Ticket{
		logentry.NewTicket(0, 1),
		logentry.NewTicket(0, 2),
		logentry.NewTicket(1, 3),
	}
	if len(rec.tickets) != len(want) {
		t.Fatalf("tickets = %+v, want %+v", rec.tickets, want)
	}
	for i := range want {
		if rec.tickets[i] != want[i] {
			t.Errorf("ticket[%d] = %+v, want %+v", i, rec.tickets[i], want[i])
		}
	}
}
