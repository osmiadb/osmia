package exec

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// unsettledPageTxn is a pageTestTxn with the state of the Consumer public.w
// of an eventsCatalog, and the bytes of its events by their position.
type unsettledPageTxn struct {
	*pageTestTxn
	events map[uint64][]byte
}

func (m *unsettledPageTxn) StreamEventAt(_ logentry.StreamID, _ []byte, pos uint64) ([]byte, error) {
	return m.events[pos], nil
}

// newUnsettledPageTxn returns a transaction with the events 1 to n of the
// Consumer public.w of c, each in process in the state state(seq) due at
// due(seq), or waiting for a delivery when state(seq) is 0. The column k of
// each event is its seq.
func newUnsettledPageTxn(t *testing.T, c eventsCatalog, n uint64, state func(seq uint64) keyspace.ConsumerDeliveryState, due func(seq uint64) int64) *unsettledPageTxn {
	t.Helper()
	tx := &unsettledPageTxn{pageTestTxn: newPageTestTxn(c), events: map[uint64][]byte{}}
	put := func(key []byte, err error, value []byte) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		tx.Put(key, value)
	}
	id, kt, b := uint64(c.consumer.ID), keyspace.NoTenant(), keyspace.BandInStream
	cols := c.events.(*catalog.Stream).Schema.Columns
	for seq := uint64(1); seq <= n; seq++ {
		payload, err := access.EncodeEventColumns(cols, []types.Value{types.Int64Value(int64(seq)), types.StringValue("x"), types.Null(), types.Int64Value(int64(seq) * 10), types.Null()})
		if err != nil {
			t.Fatal(err)
		}
		eventID := [16]byte{14: byte(seq >> 8), 15: byte(seq)}
		data, err := logentry.EncodeStreamEvent(logentry.StreamEvent{EventID: eventID, Seq: seq, EmittedAt: 1, VisibleAt: 1, Payload: payload})
		if err != nil {
			t.Fatal(err)
		}
		tx.events[seq] = data
		place := keyspace.ConsumerQueuePos{QueuedAt: int64(seq), EnqueueSeq: seq}
		ev := keyspace.ConsumerEvent{StreamEventRef: keyspace.StreamEventRef{Pos: seq, Size: uint32(len(data))}, Seq: seq, EmittedAt: 1, VisibleAt: 1}
		u := keyspace.EncodeConsumerUnsettled(keyspace.ConsumerUnsettled{EventID: eventID, Pos: seq, Place: place})
		key, err := keyspace.ConsumerUnsettledKey(id, kt, b, seq)
		put(key, err, u)
		s := state(seq)
		if s == 0 {
			key, err := keyspace.ConsumerPendingKey(id, kt, b, place, eventID)
			put(key, err, keyspace.EncodeConsumerPending(keyspace.ConsumerPending{Event: ev}))
			continue
		}
		key, err = keyspace.ConsumerActiveKey(id, kt, b, eventID)
		put(key, err, keyspace.EncodeConsumerInflight(keyspace.ConsumerInflight{Event: ev, State: s, DueAt: due(seq), Place: place, DeliveredAt: 1}))
		key, err = keyspace.ConsumerStateDueKey(id, kt, b, s, due(seq), seq)
		put(key, err, u)
	}
	return tx
}

// compileUnsettledPage builds the paginated SELECT sql of a Query on c.
func compileUnsettledPage(t *testing.T, c eventsCatalog, sql string) (plan.Plan, [32]byte) {
	t.Helper()
	parsed, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	bound, err := bind.Bind(parsed, bind.Catalog{Uses: c, Reads: c}, bind.Request{Query: true, Paginated: true, ReadOnly: true})
	if err != nil {
		t.Fatalf("bind %q: %v", sql, err)
	}
	p := plan.Build(bound.Statement)
	if s, ok := p.(*plan.Select); !ok || s.Page == nil || s.Page.Unsettled == nil || s.Page.KeyOrder == plan.NoKeyOrder {
		t.Fatalf("the plan of %q reads no page of the unsettled events in the order of the keys", sql)
	}
	return p, QueryFingerprint(sql, parsed, nil, tenant.Key{})
}

// A page of unsettled_events() in the order of the keys ends at its scan
// bound in a run of events that the range of the read drops, with no row
// and a page token after the last event that it read. The pages go on from
// there forward with next_page_token, and back with prev_page_token, and
// give the rows once each, in order: in the order of _seq over events that
// wait for a delivery, and in the order of _due_at over events before a
// lower bound of _seq.
func TestUnsettledPagesGoOnFromTheLastEventThatTheyRead(t *testing.T) {
	c := newEventsCatalog(t, catalog.KindStream)
	inflight := map[uint64]bool{1: true, 2: true, 150: true, 299: true, 300: true}
	bySeq := newUnsettledPageTxn(t, c, 300, func(seq uint64) keyspace.ConsumerDeliveryState {
		if inflight[seq] {
			return keyspace.StateDelivering
		}
		return 0
	}, func(seq uint64) int64 { return 1000 + int64(seq%7) })
	byDue := newUnsettledPageTxn(t, c, 300, func(uint64) keyspace.ConsumerDeliveryState { return keyspace.StateDeferred }, func(seq uint64) int64 { return 1000 + int64(seq%5) })
	var dueWant, dueBack []int64
	for d := int64(0); d < 5; d++ {
		for seq := int64(290); seq <= 300; seq++ {
			if seq%5 == d {
				dueWant = append(dueWant, seq)
			}
		}
	}
	dueBack = slices.Clone(dueWant)
	slices.Reverse(dueBack)
	for _, q := range []struct {
		tx   *unsettledPageTxn
		sql  string
		want []int64
	}{
		{bySeq, "SELECT k FROM unsettled_events(w) WHERE _state = 'INFLIGHT' ORDER BY _seq", []int64{1, 2, 150, 299, 300}},
		{bySeq, "SELECT k FROM unsettled_events(w) WHERE _state = 'INFLIGHT' ORDER BY _seq DESC", []int64{300, 299, 150, 2, 1}},
		{byDue, "SELECT k FROM unsettled_events(w) WHERE _state = 'DEFERRED' AND _seq >= 290 ORDER BY _due_at", dueWant},
		{byDue, "SELECT k FROM unsettled_events(w) WHERE _state = 'DEFERRED' AND _seq >= 290 ORDER BY _due_at DESC", dueBack},
	} {
		p, fp := compileUnsettledPage(t, c, q.sql)
		// The limits end the pages at many places of the runs.
		for limit := int64(300); limit < 1300; limit += 37 {
			checkUnsettledPages(t, q.tx, p, fp, q.sql, limit, q.want)
		}
	}
}

// checkUnsettledPages walks the pages of the plan p of sql on tx with the
// scan bound limit, forward and then back, and fails the test unless they
// give want, and one of them ends at the bound with no row.
func checkUnsettledPages(t *testing.T, tx *unsettledPageTxn, p plan.Plan, fp [32]byte, sql string, limit int64, want []int64) {
	t.Helper()
	empty := 0
	page := func(tok string) Result {
		t.Helper()
		acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
		res, err := ExecutePage(tx, acct, p, nil, &pageTestLeader{}, PageRequest{Size: 2, Token: tok, Fingerprint: fp, ScanLimit: limit})
		if err != nil {
			t.Fatalf("a page of %s: %v", sql, err)
		}
		if len(res.Rows) == 0 && res.NextPageToken != "" && res.PrevPageToken != "" {
			empty++
		}
		return res
	}
	ks := func(rows [][]types.Value) []int64 {
		var out []int64
		for _, r := range rows {
			out = append(out, r[0].AsInt64())
		}
		return out
	}
	var forward []int64
	var pages []Result
	for tok := ""; ; {
		if len(pages) > 300 {
			t.Fatalf("the pages of %s do not end", sql)
		}
		res := page(tok)
		pages = append(pages, res)
		forward = append(forward, ks(res.Rows)...)
		if tok = res.NextPageToken; tok == "" {
			break
		}
	}
	backward := ks(pages[len(pages)-1].Rows)
	for tok, n := pages[len(pages)-1].PrevPageToken, 0; tok != ""; n++ {
		if n > 300 {
			t.Fatalf("the pages of %s back do not end", sql)
		}
		res := page(tok)
		backward = append(ks(res.Rows), backward...)
		tok = res.PrevPageToken
	}
	if !slices.Equal(forward, want) || !slices.Equal(backward, want) {
		t.Errorf("the pages of %s with the limit %d = %v forward and %v backward, want %v", sql, limit, forward, backward, want)
	}
	if empty == 0 {
		t.Errorf("no page of %s with the limit %d ended at its scan bound with no row", sql, limit)
	}
}
