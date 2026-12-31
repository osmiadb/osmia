package adjudicator

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

func TestCommitPositionLSNMismatchReturnsUnknownInternalWithoutWait(t *testing.T) {
	e := newOutboxEnv("shard_1", 0)
	data, err := logentry.EncodeEntry(logentry.Entry{LeaderTime: ids.StampOf(t0)})
	if err != nil {
		t.Fatal(err)
	}
	e.j.mu.Lock()
	e.j.last++
	e.j.entries[e.j.last] = data
	wantLSN := e.j.last + 1
	e.j.mu.Unlock()

	ans, err := e.a.Commit(t.Context(), commitrequest.Request{
		Writes:    []commitrequest.Range{commitrequest.Point([]byte("k0")), commitrequest.Point([]byte("k"))},
		Mutations: []logentry.Mutation{logentry.TablePut{Key: []byte("k0"), Value: []byte("v0")}},
		Finalize: func(commitrequest.Finalized) ([]logentry.Mutation, error) {
			return []logentry.Mutation{logentry.TablePut{Key: []byte("k"), Value: []byte("v")}}, nil
		},
	})
	if err != nil {
		t.Fatalf("Commit returned outer error %v, want nil with Unknown", err)
	}
	if ans.Kind != commitrequest.Unknown {
		t.Fatalf("answer Kind = %v, want Unknown", ans.Kind)
	}
	if ans.LSN != wantLSN || ans.Ticket.LSN() != wantLSN || ans.Ticket.LSN() == 0 {
		t.Fatalf("answer LSN/Ticket = (%d, %+v), want LSN %d", ans.LSN, ans.Ticket, wantLSN)
	}
	de, ok := errors.AsType[*dberr.Error](ans.Err)
	if !ok || de.Reason() != reasons.Internal || !strings.Contains(de.Detail(), "commit position holds the LSN") {
		t.Fatalf("answer Err = %v, want INTERNAL containing %q", ans.Err, "commit position holds the LSN")
	}
	e.a.appender.waits.mu.Lock()
	left := len(e.a.appender.waits.byTicket)
	e.a.appender.waits.mu.Unlock()
	if left != 0 {
		t.Fatalf("%d waits left after commit-position LSN mismatch, want 0", left)
	}
}

func TestCommitContextEndedBeforeAppendReturnsErrorWithoutEntry(t *testing.T) {
	e := newOutboxEnv("shard_1", 0)
	e.j.mu.Lock()
	before := e.j.last
	e.j.mu.Unlock()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := e.a.Commit(ctx, commitrequest.Request{
		Writes:    []commitrequest.Range{commitrequest.Point([]byte("k"))},
		Mutations: []logentry.Mutation{logentry.TablePut{Key: []byte("k"), Value: []byte("v")}},
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Commit with canceled ctx before append err = %v, want context.Canceled", err)
	}
	e.j.mu.Lock()
	after := e.j.last
	e.j.mu.Unlock()
	if after != before {
		t.Fatalf("journal appended entry on pre-append cancel: %d -> %d", before, after)
	}

	// Ensure unrelated commit after cancellation still works cleanly.
	e.must(t, acme, time.Time{}, e.emitTo(shopT, outboxTarget, 10))
}
