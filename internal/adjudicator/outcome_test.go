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
	"github.com/osmiadb/osmia/internal/opt"
)

func TestCommitPositionLSNMismatchReturnsUnknownInternalWithoutWait(t *testing.T) {
	lsnTmpl := mustTemplate(t, make([]byte, 8), commitrequest.FillSpan{Offset: 0, Len: 8, Value: commitrequest.FillCommitLSNBE64})
	timeTmpl := mustTemplate(t, make([]byte, 8), commitrequest.FillSpan{Offset: 0, Len: 8, Value: commitrequest.FillCommitTimeMicrosLE64})
	bumpJournal := func(t *testing.T, e *outboxEnv) logentry.LSN {
		t.Helper()
		data, err := logentry.EncodeEntry(logentry.Entry{LeaderTime: ids.StampOf(t0)})
		if err != nil {
			t.Fatal(err)
		}
		e.j.mu.Lock()
		e.j.last++
		e.j.entries[e.j.last] = data
		wantLSN := e.j.last + 1
		e.j.mu.Unlock()
		return wantLSN
	}

	cases := []struct {
		name string
		req  func(e *outboxEnv) commitrequest.Request
	}{
		{
			name: "MarkCommitPos",
			req: func(*outboxEnv) commitrequest.Request {
				return commitrequest.Request{
					Writes: []commitrequest.Range{commitrequest.Point([]byte("pos"))},
					Marks:  []commitrequest.Mark{{Key: []byte("pos"), Value: commitrequest.MarkCommitPos}},
				}
			},
		},
		{
			name: "FillCommitLSNBE64",
			req: func(*outboxEnv) commitrequest.Request {
				return commitrequest.Request{
					Writes:      []commitrequest.Range{commitrequest.Point([]byte("lsn"))},
					CommitFills: []commitrequest.CommitFill{{Key: []byte("lsn"), Template: lsnTmpl}},
				}
			},
		},
		{
			name: "EmitCompletion",
			req: func(e *outboxEnv) commitrequest.Request {
				return commitrequest.Request{
					StreamOps:      []commitrequest.StreamOp{e.emit(1, "a", 10, commitrequest.StreamLimits{})},
					EmitCompletion: opt.Some(commitrequest.CompleteEmitResults(func(context.Context, commitrequest.AssignedEmits) error { return nil })),
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newOutboxEnv("shard_1", 0)
			wantLSN := bumpJournal(t, e)
			ans, err := e.a.Commit(t.Context(), tc.req(e))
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
		})
	}

	t.Run("timestamp-only CommitFill commits with actual LSN", func(t *testing.T) {
		e := newOutboxEnv("shard_1", 0)
		wantLSN := bumpJournal(t, e)
		ans, err := e.a.Commit(t.Context(), commitrequest.Request{
			Writes:      []commitrequest.Range{commitrequest.Point([]byte("ts"))},
			CommitFills: []commitrequest.CommitFill{{Key: []byte("ts"), Template: timeTmpl}},
		})
		if err != nil || ans.Kind != commitrequest.Committed || ans.LSN != wantLSN {
			t.Fatalf("timestamp-only CommitFill = (%+v, %v), want Committed at LSN %d", ans, err, wantLSN)
		}
		e.a.Release(ans.Ticket)
	})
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
