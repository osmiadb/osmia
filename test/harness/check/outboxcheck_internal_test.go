package check

import (
	"errors"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/check/streamcheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// storeOf returns the entry of the receiver tenantB on shard_2 that stores
// the event e of EMIT ASYNC INTO in the Stream ev_keep with the record of
// the store, or without it when record is false.
func storeOf(t *testing.T, e logentry.StreamEvent, record bool) streamCommit {
	t.Helper()
	cm := streamCommit{op: -1, shard: "shard_2", events: []streamEventOf{{keepID, e}}}
	if record {
		key, err := outboxkey.InboxDedupEventKey(keyspace.ForTenant(ids.TenantTypeID(sqlmodel.TenantType), tenantB), e.EventID)
		if err != nil {
			t.Fatal(err)
		}
		cm.outbox = []logentry.Mutation{logentry.TablePut{Key: key, Value: outboxkey.EncodeDedupCommittedAt(ids.Stamp(e.VisibleAt))}}
	}
	return cm
}

// The checks of the Streams take the events that the delivery of EMIT ASYNC
// INTO stores, in entries without a batch with the records of the stores,
// and leave them to the checks of the outbox. An entry without a batch that
// appends an event without its record breaks TX-2.
func TestStreamChecksTakeTheStoresOfEmitAsync(t *testing.T) {
	h := goodStreamHistory(t)
	h.commits = append(h.commits, storeOf(t, eventOf(tenantB, 2, 9, 0, 1), true))
	if vs := h.check(); len(vs) != 0 {
		t.Fatalf("the checks of the Streams reported %v for a store of EMIT ASYNC INTO, want none", vs)
	}
	h = goodStreamHistory(t)
	h.commits = append(h.commits, storeOf(t, eventOf(tenantB, 2, 9, 0, 1), false))
	wantStreamViolation(t, h.check(), "TX-2", "has no batch, and appends 1 events, such as e9.0")
}

// A PURGE TENANT of a receiver deletes the records of its stores, so the
// delivery can store an event of EMIT ASYNC INTO again with its event ID:
// EV-1 takes the event ID as new. Without the purge, the second store of
// the event ID breaks EV-1.
func TestStreamChecksTakeAStoreAgainAfterAPurgeOfTheReceiver(t *testing.T) {
	for _, purge := range []bool{true, false} {
		h := &streamHistory{t: t}
		first := eventOf(tenantB, 1, 9, 0, 1)
		again := first
		again.Seq, again.VisibleAt = 2, first.VisibleAt+1000
		h.commits = []streamCommit{storeOf(t, first, true)}
		if purge {
			op := h.addOp(history.MethodExecuteTx, tenantB, history.OK, &history.Response{}, history.Step{SQL: "PURGE TENANT"})
			h.commits = append(h.commits, streamCommit{op: op, shard: "shard_2", more: []logentry.Mutation{purgeRange(t, keepID, tenantB)}})
		}
		h.commits = append(h.commits, storeOf(t, again, true))
		vs := h.check()
		if purge && len(vs) != 0 {
			t.Fatalf("the checks of the Streams reported %v for a store again after a purge of the receiver, want none", vs)
		}
		if !purge {
			wantStreamViolation(t, vs, "EV-1", "has the event ID of the event e9.0")
		}
	}
}

// The checks predict the failures of EMIT ASYNC INTO as of an EMIT, except
// that its receiver is the column of TENANT KEY alone: a statement that
// leaves that column out fails with INVALID_REQUEST, and one that names
// another tenant than its transaction does not fail. A form that the model
// does not run, such as a FROM of a table, gives no prediction.
func TestTheChecksPredictTheFailuresOfEmitAsync(t *testing.T) {
	c := goodStreamHistory(t).checker()
	tenantType := types.NominalOf(types.NominalTarget{ID: ids.ObjectID(sqlmodel.TenantType), Schema: catalog.PublicName, Name: sqlmodel.TenantTypeName, IsTenant: true}, types.Of(types.String))
	cols := append([]catalog.Column{{ID: 9, Name: "g", Type: tenantType}}, workload.EventDecodeColumns...)
	if err := c.streams.Apply(c.streamEnv(), 0, -1, streamcheck.ApplyChanges{StreamNames: map[string]catalog.ObjectID{"ten_ev": 77}, Streams: map[catalog.ObjectID]*catalog.Stream{77: {ID: 77, Schema: catalog.EventSchema{ColumnSchema: catalog.ColumnSchema{Columns: cols, MaxColumnID: 9, TenantColumn: 9, TenantType: ids.TenantTypeID(sqlmodel.TenantType)}}}}}); err != nil {
		t.Fatal(err)
	}
	for _, f := range []struct {
		sql  string
		want sqlmodel.Failures
	}{
		{"EMIT ASYNC INTO ten_ev (type, payload) VALUES ('x', X'00')", sqlmodel.FailInvalid},
		{"EMIT ASYNC INTO ten_ev (g, type, payload) VALUES ('" + tenantB + "', 'x', X'00')", 0},
		{"EMIT ASYNC INTO ten_ev (g, type) VALUES ('" + tenantB + "', 'x')", sqlmodel.FailNotNull},
		{"EMIT ASYNC INTO ten_ev (g, type, payload) VALUES (h.g, 'x', X'00') FROM holders AS h", 0},
	} {
		p, perr := syntax.Parse(f.sql)
		if perr != nil {
			t.Fatal(perr)
		}
		_, err := c.streams.EmitFails(c.modelView(), p.Statement.(*syntax.Emit), nil, tenantA, time.Unix(1, 0))
		var got sqlmodel.Failures
		if fe, ok := errors.AsType[*sqlmodel.FailError](err); ok {
			got = fe.Fails
		} else if err != nil {
			t.Fatalf("emitFails of %q: %v", f.sql, err)
		}
		if got != f.want {
			t.Errorf("emitFails of %q in a batch of %s = %v, want %v", f.sql, tenantA, got, f.want)
		}
	}
}
