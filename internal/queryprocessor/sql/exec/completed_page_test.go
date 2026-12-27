package exec

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

func putExecCompleted(t *testing.T, tx *pageTestTxn, objID ids.ObjectID, kt keyspace.Tenant, seq uint64, at ids.EpochMicros, outcome consumerkey.CompletedOutcome, deliverCount uint64, lastErr opt.Val[string]) ([16]byte, uint64) {
	t.Helper()
	eventID := [16]byte{14: byte(seq >> 8), 15: byte(seq)}
	recKey, err := consumerkey.CompletedRecordKey(objID, kt, eventID)
	if err != nil {
		t.Fatal(err)
	}
	recVal, err := consumerkey.EncodeCompletedRecord(consumerkey.CompletedRecord{
		Seq:          ids.StreamSeq(seq),
		CompletedAt:  at,
		Outcome:      outcome,
		DeliverCount: deliverCount,
		LastError:    lastErr,
	})
	if err != nil {
		t.Fatal(err)
	}
	timeKey, err := consumerkey.CompletedByTimeKey(objID, kt, at, eventID)
	if err != nil {
		t.Fatal(err)
	}
	recBytes, err := consumerkey.CompletedRecordBytes(recKey, recVal)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Put(recKey, recVal); err != nil {
		t.Fatal(err)
	}
	if err := tx.Put(timeKey, nil); err != nil {
		t.Fatal(err)
	}
	return eventID, recBytes
}

func compileCompletedPage(t *testing.T, c eventsCatalog, tn tenant.Key, sql string, wantKeyOrder bool) (plan.Plan, [32]byte) {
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
	sel, ok := p.(*plan.Select)
	if !ok || sel.Page == nil || sel.Page.Completed == nil {
		t.Fatalf("plan of %q is not a CompletedPage: %T", sql, p)
	}
	if got := sel.Page.KeyOrder != plan.NoKeyOrder; got != wantKeyOrder {
		t.Fatalf("plan of %q key_ordered = %v, want %v", sql, got, wantKeyOrder)
	}
	return p, QueryFingerprint(testDatabaseHistory(), parsed, nil, tn)
}

func TestCompletedPagesForwardBackwardCutoffAndHeap(t *testing.T) {
	global := newEventsCatalog(t, catalog.KindStream)
	tenanted := newTenantEventsCatalog(t)
	tn, err := tenant.Parse(typestest.TenantTypeID, "acme", "the tenant")
	if err != nil {
		t.Fatal(err)
	}
	acme := keyspace.ForTenant(typestest.TenantTypeID, "acme")

	for _, sc := range []struct {
		name string
		c    eventsCatalog
		tn   tenant.Key
		kt   keyspace.Tenant
		sqls []struct {
			sql      string
			keyOrder bool
			want     []uint64
		}
	}{
		{
			name: "global",
			c:    global,
			kt:   keyspace.NoTenant(),
			sqls: []struct {
				sql      string
				keyOrder bool
				want     []uint64
			}{
				{"SELECT _seq FROM completed_events(w) WHERE _outcome = 'ACK' ORDER BY _completed_at", true, []uint64{1, 3, 7}},
				{"SELECT _seq FROM completed_events(w) WHERE _outcome = 'ACK' ORDER BY _completed_at DESC", true, []uint64{7, 3, 1}},
				{"SELECT _seq FROM completed_events(w) WHERE _outcome = 'TERM' ORDER BY _completed_at", true, []uint64{2, 5, 8}},
				{"SELECT _seq FROM completed_events(w) WHERE _outcome = 'TERM' ORDER BY _completed_at DESC", true, []uint64{8, 5, 2}},
				{"SELECT _seq FROM completed_events(w) ORDER BY _completed_at ASC, _event_id ASC", true, []uint64{1, 2, 3, 4, 5, 6, 7, 8}},
				{"SELECT _seq FROM completed_events(w) ORDER BY _completed_at ASC, _event_id DESC", false, []uint64{1, 2, 4, 3, 5, 6, 7, 8}},
				{"SELECT _seq FROM completed_events(w) ORDER BY _event_id ASC", false, []uint64{1, 2, 3, 4, 5, 6, 7, 8}},
				{"SELECT _seq FROM completed_events(w) ORDER BY _deliver_count DESC, _completed_at ASC", false, []uint64{8, 7, 6, 5, 4, 3, 2, 1}},
			},
		},
		{
			name: "tenanted",
			c:    tenanted,
			tn:   tn,
			kt:   acme,
			sqls: []struct {
				sql      string
				keyOrder bool
				want     []uint64
			}{
				{"SELECT _seq FROM completed_events(w) WHERE _outcome = 'TERM' ORDER BY tn, _completed_at", true, []uint64{2, 5, 8}},
				{"SELECT _seq FROM completed_events(w) WHERE _outcome = 'TERM' ORDER BY tn DESC, _completed_at DESC", true, []uint64{8, 5, 2}},
				{"SELECT _seq FROM completed_events(w) ORDER BY _completed_at DESC, _event_id DESC", true, []uint64{8, 7, 6, 5, 4, 3, 2, 1}},
			},
		},
	} {
		t.Run(sc.name, func(t *testing.T) {
			tx := newPageTestTxn(sc.c)
			tx.tenant = sc.tn
			times := []ids.EpochMicros{100, 200, 300, 300, 400, 500, 600, 700}
			outcomes := []consumerkey.CompletedOutcome{
				consumerkey.CompletedOutcomeAck,
				consumerkey.CompletedOutcomeTerm,
				consumerkey.CompletedOutcomeAck,
				consumerkey.CompletedOutcomeMaxDeliver,
				consumerkey.CompletedOutcomeTerm,
				consumerkey.CompletedOutcomeMaxDefer,
				consumerkey.CompletedOutcomeAck,
				consumerkey.CompletedOutcomeTerm,
			}
			for i := range 8 {
				seq := uint64(i + 1)
				putExecCompleted(t, tx, sc.c.consumer.ID, sc.kt, seq, times[i], outcomes[i], seq, opt.None[string]())
			}
			for _, tc := range sc.sqls {
				p, fp := compileCompletedPage(t, sc.c, sc.tn, tc.sql, tc.keyOrder)
				limit := int64(1 << 20)
				if tc.keyOrder {
					// Tiny cutoff forces empty intermediate pages inside dropped WHERE runs.
					limit = 70
				}
				walkCompleted := func() ([]uint64, []uint64) {
					var fwd []uint64
					var pages []Result
					for tok := ""; ; {
						if len(pages) > 40 {
							t.Fatalf("forward pagination did not terminate for %s", tc.sql)
						}
						acct := account.NewRequest(t.Context(), sc.tn, account.User).Transaction(func() error { return nil }).Statement()
						res, err := ExecutePage(tx, acct, p, nil, &pageTestLeader{}, PageRequest{
							Size: 2, Token: tok, Fingerprint: fp, ScanLimit: pageScanLimit(t, limit),
						})
						if err != nil {
							t.Fatalf("forward %s: %v", tc.sql, err)
						}
						pages = append(pages, res)
						for _, r := range res.Rows {
							fwd = append(fwd, r[0].AsUint64())
						}
						if tok = res.NextPageToken; tok == "" {
							break
						}
					}
					var bwd []uint64
					for _, r := range pages[len(pages)-1].Rows {
						bwd = append(bwd, r[0].AsUint64())
					}
					for tok, n := pages[len(pages)-1].PrevPageToken, 0; tok != ""; n++ {
						if n > 40 {
							t.Fatalf("backward pagination did not terminate for %s", tc.sql)
						}
						acct := account.NewRequest(t.Context(), sc.tn, account.User).Transaction(func() error { return nil }).Statement()
						res, err := ExecutePage(tx, acct, p, nil, &pageTestLeader{}, PageRequest{
							Size: 2, Token: tok, Fingerprint: fp, ScanLimit: pageScanLimit(t, limit),
						})
						if err != nil {
							t.Fatalf("backward %s: %v", tc.sql, err)
						}
						var head []uint64
						for _, r := range res.Rows {
							head = append(head, r[0].AsUint64())
						}
						bwd = append(head, bwd...)
						tok = res.PrevPageToken
					}
					return fwd, bwd
				}
				fwd, bwd := walkCompleted()
				if !slices.Equal(fwd, tc.want) || !slices.Equal(bwd, tc.want) {
					t.Errorf("%s: got fwd=%v bwd=%v, want %v", tc.sql, fwd, bwd, tc.want)
				}
			}
		})
	}
}

func TestCompletedPageScannedBytesAndMidScanError(t *testing.T) {
	cat := newEventsCatalog(t, catalog.KindStream)
	tx := newPageTestTxn(cat)
	kt := keyspace.NoTenant()
	var sizes [5]uint64
	for i := range 5 {
		seq := uint64(i + 1)
		_, sizes[i] = putExecCompleted(t, tx, cat.consumer.ID, kt, seq, ids.EpochMicros(seq*100), consumerkey.CompletedOutcomeAck, seq, opt.Some("err"))
	}
	totalBytes := sizes[0] + sizes[1] + sizes[2] + sizes[3] + sizes[4]
	newAcct := func() *account.Statement {
		return account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	}

	// 1. Key-ordered page matches direct ScanCompleted bytes (2 records with lookahead).
	kp, kfp := compileCompletedPage(t, cat, tenant.Key{}, "SELECT _seq FROM completed_events(w) ORDER BY _completed_at", true)
	kAcct := newAcct()
	if _, err := StreamPage(Transactional(tx), kAcct, kp, bind.Values(), &pageTestLeader{}, PageRequest{Size: 2, Fingerprint: kfp}, &pageStreamSink{}); err != nil {
		t.Fatal(err)
	}
	directAcct := newAcct()
	directRes, err := access.ScanCompleted(source.TransactionalEventScan(tx, tx), directAcct, access.CompletedOwner{ID: cat.consumer.ID, Events: &cat.events.(*catalog.Stream).Schema}, false, kt, access.FencedSet{}, access.CompletedTimeRange{}, access.CompletedPageOptions{Paged: true}, func(vals []types.Value, _ int) (access.PageAction, error) {
		if vals[catalog.SeqColumn].AsUint64() == 2 {
			return access.PageLookahead, nil
		}
		return access.PageContinue, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if kAcct.PageScannedBytes() == 0 || kAcct.PageScannedBytes() != uint64(directRes.ScannedBytes) || kAcct.ScannedBytes() != kAcct.PageScannedBytes() {
		t.Errorf("key-ordered bytes = (page=%d, total=%d), want %d", kAcct.PageScannedBytes(), kAcct.ScannedBytes(), directRes.ScannedBytes)
	}

	// 2. Heap page scans all 5 records and charges exact totalBytes.
	hp, hfp := compileCompletedPage(t, cat, tenant.Key{}, "SELECT _seq FROM completed_events(w) ORDER BY _deliver_count DESC", false)
	hAcct := newAcct()
	if _, err := StreamPage(Transactional(tx), hAcct, hp, bind.Values(), &pageTestLeader{}, PageRequest{Size: 2, Fingerprint: hfp}, &pageStreamSink{}); err != nil {
		t.Fatal(err)
	}
	if hAcct.PageScannedBytes() != totalBytes || hAcct.ScannedBytes() != totalBytes {
		t.Errorf("heap bytes = (page=%d, total=%d), want %d", hAcct.PageScannedBytes(), hAcct.ScannedBytes(), totalBytes)
	}

	// 3. Mid-scan error preserves PageScannedBytes on key-ordered and heap pages.
	for _, tc := range []struct {
		name     string
		sql      string
		keyOrder bool
		want     uint64
	}{
		{"key-order error", "SELECT 100 / (CAST(_deliver_count AS INT64) - 2) AS q, _seq FROM completed_events(w) ORDER BY _completed_at", true, sizes[0] + sizes[1]},
		{"heap error", "SELECT 100 / (CAST(_deliver_count AS INT64) - 2) AS q, _seq FROM completed_events(w) ORDER BY _deliver_count ASC", false, totalBytes},
	} {
		ep, efp := compileCompletedPage(t, cat, tenant.Key{}, tc.sql, tc.keyOrder)
		eAcct := newAcct()
		if _, err := StreamPage(Transactional(tx), eAcct, ep, bind.Values(), &pageTestLeader{}, PageRequest{Size: 3, Fingerprint: efp}, &pageStreamSink{}); err == nil {
			t.Fatalf("expected error for %s", tc.name)
		}
		if eAcct.PageScannedBytes() != tc.want || eAcct.ScannedBytes() != tc.want {
			t.Errorf("%s bytes = (page=%d, total=%d), want %d", tc.name, eAcct.PageScannedBytes(), eAcct.ScannedBytes(), tc.want)
		}
	}
}
