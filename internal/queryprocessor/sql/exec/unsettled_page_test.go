package exec

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// unsettledPageTxn is a pageTestTxn with the state of the Consumer public.w
// of an eventsCatalog, and the bytes of its events by their position.
type unsettledPageTxn struct {
	*pageTestTxn
	events map[uint64][]byte
}

func (*unsettledPageTxn) Columnar() (txn.Columnar, bool, error) { return nil, false, nil }
func (*unsettledPageTxn) Written([]byte, opt.Val[[]byte], func([]byte, bool) error) (bool, error) {
	return false, nil
}

func (m *unsettledPageTxn) StreamEventAt(_ logentry.StreamID, _ []byte, pos uint64) ([]byte, error) {
	return m.events[pos], nil
}

// newTenantEventsCatalog returns the eventsCatalog of a Stream whose
// events have the column tn of TENANT KEY after their other columns.
func newTenantEventsCatalog(t *testing.T) eventsCatalog {
	t.Helper()
	c := newEventsCatalog(t, catalog.KindStream)
	e := &c.events.(*catalog.Stream).Schema
	e.MaxColumnID++
	e.Columns = append(slices.Clip(e.Columns), catalog.Column{ID: e.MaxColumnID, Name: "tn", Type: typestest.Tenant(types.Of(types.String))})
	e.TenantColumn, e.TenantType = e.MaxColumnID, typestest.TenantTypeID
	return c
}

// newUnsettledPageTxn returns a transaction with the events 1 to n of the
// Consumer public.w of c of the tenant kt, each in process in the state
// state(seq) due at due(seq), or waiting for a delivery when state(seq) is
// 0. The column k of each event is its seq.
func newUnsettledPageTxn(t *testing.T, c eventsCatalog, kt keyspace.Tenant, n uint64, state func(seq uint64) consumerkey.ConsumerDeliveryState, due func(seq uint64) int64) *unsettledPageTxn {
	t.Helper()
	tx := &unsettledPageTxn{pageTestTxn: newPageTestTxn(c), events: map[uint64][]byte{}}
	if id, ok := kt.ID(); ok {
		tn, err := tenant.Parse(kt.TypeID(), id, "the tenant")
		if err != nil {
			t.Fatal(err)
		}
		tx.tenant = tn
	}
	put := func(key []byte, err error, value []byte) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Put(key, value); err != nil {
			t.Fatal(err)
		}
	}
	id, b := c.consumer.ID, consumerkey.BandInStream
	e := c.events.(*catalog.Stream).Schema
	tid, hasTenant := kt.ID()
	for seq := uint64(1); seq <= n; seq++ {
		values := []types.Value{types.Int64Value(int64(seq)), types.StringValue("x"), types.Null(), types.Int64Value(int64(seq) * 10), types.Null()}
		if e.HasTenant() {
			values = append(values, types.StringValue(tid))
		}
		payload, err := codec.EncodeEventColumns(e.Columns, values)
		if err != nil {
			t.Fatal(err)
		}
		eventID := [16]byte{14: byte(seq >> 8), 15: byte(seq)}
		data, err := logentry.EncodeStreamEvent(logentry.StreamEvent{EventID: eventID, Seq: ids.StreamSeq(seq), EmittedAt: 1, VisibleAt: 1, HasTenant: hasTenant, TenantTypeID: kt.TypeID(), Tenant: tid, Payload: logentry.NewEventBytes(payload)})
		if err != nil {
			t.Fatal(err)
		}
		tx.events[seq] = data
		place := consumerkey.ConsumerQueuePos{QueuedAt: ids.EpochMicros(seq), EnqueueSeq: consumerkey.EnqueueSeq(seq)}
		ev := consumerkey.ConsumerEvent{StreamEventRef: streamkey.StreamEventRef{Pos: ids.StreamPos(seq), Size: uint32(len(data))}, Seq: ids.StreamSeq(seq), EmittedAt: 1, VisibleAt: 1}
		u := consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{EventID: eventID, Pos: ids.StreamPos(seq), Place: place})
		key, err := consumerkey.ConsumerUnsettledKey(id, kt, b, ids.StreamSeq(seq))
		put(key, err, u)
		s := state(seq)
		if s == 0 {
			key, err := consumerkey.ConsumerPendingKey(id, kt, b, place, eventID)
			put(key, err, consumerkey.EncodeConsumerPending(consumerkey.ConsumerPending{Event: ev}))
			continue
		}
		key, err = consumerkey.ConsumerActiveKey(id, kt, b, eventID)
		put(key, err, consumerkey.EncodeConsumerInflight(consumerkey.ConsumerInflight{Event: ev, State: s, DueAt: ids.EpochMicros(due(seq)), Place: place, DeliveredAt: 1}))
		key, err = consumerkey.ConsumerStateDueKey(id, kt, b, s, ids.EpochMicros(due(seq)), ids.StreamSeq(seq))
		put(key, err, u)
	}
	return tx
}

// compileUnsettledPage builds the paginated SELECT sql of a Query on c with
// the tenant ID tn.
func compileUnsettledPage(t *testing.T, c eventsCatalog, tn tenant.Key, sql string) (plan.Plan, [32]byte) {
	t.Helper()
	parsed, perr := syntax.ParseCanonical(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	bound, err := bind.Bind(parsed, bind.Catalog{Uses: c, Reads: c}, bind.Request{Scope: bind.ScopeOf(tn), Query: true, Paginated: true, ReadOnly: true})
	if err != nil {
		t.Fatalf("bind %q: %v", sql, err)
	}
	p := plan.Build(bound.Statement)
	if s, ok := p.(*plan.Select); !ok || s.Page == nil || s.Page.Unsettled == nil || s.Page.KeyOrder == plan.NoKeyOrder {
		t.Fatalf("the plan of %q reads no page of the unsettled events in the order of the keys", sql)
	}
	return p, QueryFingerprint(testDatabaseHistory(), parsed, nil, tn)
}

// A page of unsettled_events() in the order of the keys ends at its scan
// bound in a run of events that the range of the read drops, with no row
// and a page token after the last event that it read. The pages go on from
// there forward with next_page_token, and back with prev_page_token, and
// give the rows once each, in order: in the order of _seq over events that
// wait for a delivery, and in the order of _due_at over events before a
// lower bound of _seq. So do the pages of the events of a tenant whose
// ORDER BY has the column of TENANT KEY, whose page token holds its value.
func TestUnsettledPagesGoOnFromTheLastEventThatTheyRead(t *testing.T) {
	inflight := map[uint64]bool{1: true, 2: true, 150: true, 299: true, 300: true}
	byState := func(seq uint64) consumerkey.ConsumerDeliveryState {
		if inflight[seq] {
			return consumerkey.StateDelivering
		}
		return 0
	}
	deferred := func(uint64) consumerkey.ConsumerDeliveryState { return consumerkey.StateDeferred }
	bySeqDue := func(seq uint64) int64 { return 1000 + int64(seq%7) }
	byDueDue := func(seq uint64) int64 { return 1000 + int64(seq%5) }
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
	tn, err := tenant.Parse(typestest.TenantTypeID, "acme", "the tenant")
	if err != nil {
		t.Fatal(err)
	}
	global, tenanted := newEventsCatalog(t, catalog.KindStream), newTenantEventsCatalog(t)
	acme := keyspace.ForTenant(typestest.TenantTypeID, "acme")
	for _, s := range []struct {
		c            eventsCatalog
		tn           tenant.Key
		bySeq, byDue *unsettledPageTxn
		queries      []string
	}{
		{global, tenant.Key{}, newUnsettledPageTxn(t, global, keyspace.NoTenant(), 300, byState, bySeqDue), newUnsettledPageTxn(t, global, keyspace.NoTenant(), 300, deferred, byDueDue), []string{
			"SELECT k FROM unsettled_events(w) WHERE _state = 'INFLIGHT' ORDER BY _seq",
			"SELECT k FROM unsettled_events(w) WHERE _state = 'INFLIGHT' ORDER BY _seq DESC",
			"SELECT k FROM unsettled_events(w) WHERE _state = 'DEFERRED' AND _seq >= 290 ORDER BY _due_at",
			"SELECT k FROM unsettled_events(w) WHERE _state = 'DEFERRED' AND _seq >= 290 ORDER BY _due_at DESC",
		}},
		{tenanted, tn, newUnsettledPageTxn(t, tenanted, acme, 300, byState, bySeqDue), newUnsettledPageTxn(t, tenanted, acme, 300, deferred, byDueDue), []string{
			"SELECT k FROM unsettled_events(w) WHERE _state = 'INFLIGHT' ORDER BY tn, _seq",
			"SELECT k FROM unsettled_events(w) WHERE _state = 'INFLIGHT' ORDER BY tn DESC, _seq DESC",
			"SELECT k FROM unsettled_events(w) WHERE _state = 'DEFERRED' AND _seq >= 290 ORDER BY tn, _due_at",
			"SELECT k FROM unsettled_events(w) WHERE _state = 'DEFERRED' AND _seq >= 290 ORDER BY _due_at DESC, tn DESC",
		}},
	} {
		for i, sql := range s.queries {
			tx, want := s.bySeq, []int64{1, 2, 150, 299, 300}
			switch i {
			case 1:
				want = []int64{300, 299, 150, 2, 1}
			case 2:
				tx, want = s.byDue, dueWant
			case 3:
				tx, want = s.byDue, dueBack
			}
			p, fp := compileUnsettledPage(t, s.c, s.tn, sql)
			// The limits end the pages at many places of the runs.
			for limit := int64(300); limit < 1300; limit += 37 {
				checkUnsettledPages(t, tx, p, fp, s.tn, sql, limit, want)
			}
		}
	}
}

// checkUnsettledPages walks the pages of the plan p of sql with the tenant
// ID tn on tx with the scan bound limit, forward and then back, and fails the test unless they
// give want, and one of them ends at the bound with no row.
func checkUnsettledPages(t *testing.T, tx *unsettledPageTxn, p plan.Plan, fp [32]byte, tn tenant.Key, sql string, limit int64, want []int64) {
	t.Helper()
	empty := 0
	page := func(tok string) Result {
		t.Helper()
		acct := account.NewRequest(t.Context(), tn, account.User).Transaction(func() error { return nil }).Statement()
		res, err := ExecutePage(tx, acct, p, nil, &pageTestLeader{}, PageRequest{Size: 2, Token: tok, Fingerprint: fp, ScanLimit: pageScanLimit(t, limit)})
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
