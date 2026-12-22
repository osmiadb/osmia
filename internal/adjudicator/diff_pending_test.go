package adjudicator

import (
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

func readDiffPendingState(t *testing.T, e *streamEnv, sid logentry.StreamID) (streamkey.DiffPending, bool) {
	t.Helper()
	raw, ok := e.streamKeys()[string(streamkey.StreamDiffPendingKey(sid))]
	if !ok {
		return streamkey.DiffPending{}, false
	}
	dp, err := streamkey.DecodeDiffPending(raw)
	if err != nil {
		t.Fatal(err)
	}
	return dp, true
}

func TestTruncateAndPurgePreserveDiffPendingCursor(t *testing.T) {
	e := newStreamEnv(0)
	none := commitrequest.StreamLimits{}

	// Truncating a tenant with no events writes no diff_pending key.
	e.mustCommit(t, commitrequest.StreamTruncate{Stream: 1, Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), "empty")})
	if dp, ok := readDiffPendingState(t, e, 1); ok {
		t.Fatalf("diff_pending after empty truncate = (%+v, true), want absent", dp)
	}

	e.mustCommit(t, e.emit(1, "a", 100, none), e.emit(1, "b", 100, none))
	e.mustCommit(t, commitrequest.StreamTruncate{Stream: 1, Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), "a")})
	if dp, ok := readDiffPendingState(t, e, 1); !ok || dp != (streamkey.DiffPending{}) {
		t.Fatalf("diff_pending after truncate = (%+v, %t), want ({0, false}, true)", dp, ok)
	}

	// Simulate an active scattered retirement pass at Cursor > 0.
	dpKey := streamkey.StreamDiffPendingKey(1)
	active := streamkey.DiffPending{Cursor: 70000, NeedsPass: false}
	ans := commit(t, e.a, Request{
		Snapshot: e.j.last,
		Writes:   []Range{Point(dpKey)},
		Mutations: []logentry.Mutation{logentry.TablePut{
			Key:   dpKey,
			Value: streamkey.EncodeDiffPending(active),
		}},
	})
	if ans.Kind != Committed {
		t.Fatalf("seed active diff_pending = %+v, want Committed", ans)
	}
	e.a.Release(ans.Ticket)

	// PURGE TENANT preserves Cursor and sets NeedsPass without resetting Cursor.
	e.mustCommit(t, commitrequest.StreamPurgeTenant{Stream: 1, TenantTypeID: testTenantType, Tenant: "b"})
	want := streamkey.DiffPending{Cursor: 70000, NeedsPass: true}
	if dp, ok := readDiffPendingState(t, e, 1); !ok || dp != want {
		t.Fatalf("diff_pending after purge during active pass = (%+v, %t), want (%+v, true)", dp, ok, want)
	}

	// A subsequent TRUNCATE during the same active pass keeps Cursor and NeedsPass.
	e.mustCommit(t, e.emit(1, "b", 100, none))
	e.mustCommit(t, commitrequest.StreamTruncate{Stream: 1, Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), "b")})
	if dp, ok := readDiffPendingState(t, e, 1); !ok || dp != want {
		t.Fatalf("diff_pending after second truncate during active pass = (%+v, %t), want (%+v, true)", dp, ok, want)
	}
}

func TestDetachMarksDiffPendingOnlyWhenConsumerHoldsPositions(t *testing.T) {
	t.Run("held_count_zero_writes_no_diff_pending", func(t *testing.T) {
		c := fencedConsumer(10)
		e := newConsumerEnv(newTestSet().add(c))
		e.mustCommit(t, e.event(1, "a", ""))
		ds := e.deliver(t, c, 1)
		if len(ds) != 1 {
			t.Fatalf("delivered %d events, want 1", len(ds))
		}
		if err := e.settle(t, c, ds[0], commitrequest.SettleAck, 0, false); err != nil {
			t.Fatal(err)
		}
		span := consumerkey.ConsumerStateGroupSpan(c.ID)
		ans, err := e.a.Commit(t.Context(), Request{
			Snapshot:           e.j.last,
			Mutations:          []logentry.Mutation{logentry.TableDeleteRange{Lower: span.Start, Upper: span.End}},
			BaseCatalogVersion: ids.CatalogVersion(e.a.catalog),
			CatalogChange:      opt.Some(commitrequest.CatalogChange{Target: opt.Some(ids.CatalogVersion(e.a.catalog + 1))}),
		})
		if err != nil || ans.Kind != Committed {
			t.Fatalf("detach consumer without holds = (%+v, %v), want Committed", ans, err)
		}
		e.a.Release(ans.Ticket)
		if dp, ok := readDiffPendingState(t, e.streamEnv, 1); ok {
			t.Fatalf("diff_pending after detaching consumer with HeldCount=0 = (%+v, true), want absent", dp)
		}
	})

	t.Run("held_count_positive_marks_diff_pending", func(t *testing.T) {
		c := fencedConsumer(10)
		e := newConsumerEnv(newTestSet().add(c))
		e.mustCommit(t, e.event(1, "a", ""))
		ds := e.deliver(t, c, 1)
		if len(ds) != 1 {
			t.Fatalf("delivered %d events, want 1", len(ds))
		}
		e.settleAll(t, c, commitrequest.SettleTerm, ds...)

		span := consumerkey.ConsumerStateGroupSpan(c.ID)
		ans, err := e.a.Commit(t.Context(), Request{
			Snapshot:           e.j.last,
			Mutations:          []logentry.Mutation{logentry.TableDeleteRange{Lower: span.Start, Upper: span.End}},
			BaseCatalogVersion: ids.CatalogVersion(e.a.catalog),
			CatalogChange:      opt.Some(commitrequest.CatalogChange{Target: opt.Some(ids.CatalogVersion(e.a.catalog + 1))}),
		})
		if err != nil || ans.Kind != Committed {
			t.Fatalf("detach consumer with DLQ hold = (%+v, %v), want Committed", ans, err)
		}
		e.a.Release(ans.Ticket)
		if dp, ok := readDiffPendingState(t, e.streamEnv, 1); !ok || dp != (streamkey.DiffPending{}) {
			t.Fatalf("diff_pending after detaching consumer with HeldCount>0 = (%+v, %t), want ({0, false}, true)", dp, ok)
		}
	})
}
