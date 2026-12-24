package queryprocessor

import (
	"crypto/sha256"
	"errors"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func TestTenantStatsQueryPaginatedFullScanAndExclusions(t *testing.T) {
	e := newEnv(t, true)
	spy := &spyStatsRecorder{}
	l := e.startWithStats(t, clock.Real{}, spy)

	batch(t, l, step("CREATE TABLE tsq (id INT64, note STRING, PRIMARY KEY (id))"))
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO tsq (id, note) VALUES (1, 'aaaa'), (2, 'bbbb'), (3, 'cccc'), (4, 'dddd')")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	beforeQ := len(spy.allTenantQueries())
	// Paginated query with PageSize=1: tenant_stats.scan_bytes uses ScannedBytes()
	// (full scan), NOT PageScannedBytes().
	if _, err := l.QueryPage(t.Context(), tenant.Key{}, "SELECT id, note FROM tsq ORDER BY id", nil, 1, "", discardStatsRows{}); err != nil {
		t.Fatal(err)
	}
	qs := spy.allTenantQueries()
	if len(qs) != beforeQ+1 {
		t.Fatalf("tenant queries = %d, want %d", len(qs), beforeQ+1)
	}
	paged := qs[len(qs)-1]
	if paged.ScanBytes == 0 {
		t.Errorf("paginated Query scan_bytes = 0, want > 0")
	}
	stmts := spy.all()
	lastStmt := stmts[len(stmts)-1]
	if paged.ScanBytes < lastStmt.MaxScanBytes {
		t.Errorf("tenant_stats scan_bytes %d < statement_stats PageScannedBytes %d", paged.ScanBytes, lastStmt.MaxScanBytes)
	}

	// System view query records query_count=1 and scan_bytes=0.
	if err := l.Query(t.Context(), tenant.Key{}, "SELECT * FROM system.tables LIMIT 1", nil, discardStatsRows{}); err != nil {
		t.Fatal(err)
	}
	qs = spy.allTenantQueries()
	sv := qs[len(qs)-1]
	if sv.ScanBytes != 0 {
		t.Errorf("system view Query scan_bytes = %d, want 0", sv.ScanBytes)
	}

	// Read-only ExecuteTx counts tx_commit_count=1 and 0 query_count!
	beforeQ, beforeTx := len(spy.allTenantQueries()), len(spy.allTenantTxs())
	if _, _, err := l.ExecuteBatch(t.Context(), Batch{
		ReadOnly: true,
		Steps:    []Step{step("SELECT id FROM tsq")},
		Auth:     DataBatch(internalcap.MintLoopbackDataTx()),
	}); err != nil {
		t.Fatal(err)
	}
	if len(spy.allTenantQueries()) != beforeQ {
		t.Errorf("read-only ExecuteTx incremented query_count")
	}
	txs := spy.allTenantTxs()
	if len(txs) != beforeTx+1 || !txs[len(txs)-1].Committed {
		t.Fatalf("read-only ExecuteTx tenant tx = %+v, want 1 committed", txs[beforeTx:])
	}

	// DryRun records neither query nor tx.
	beforeTx = len(spy.allTenantTxs())
	if _, _, err := l.ExecuteBatch(t.Context(), Batch{
		DryRun: true,
		Steps:  []Step{step("INSERT INTO tsq (id, note) VALUES (99, 'dry')")},
		Auth:   DataBatch(internalcap.MintLoopbackDataTx()),
	}); err != nil {
		t.Fatal(err)
	}
	if len(spy.allTenantTxs()) != beforeTx {
		t.Errorf("DryRun emitted tenant tx: %+v", spy.allTenantTxs()[beforeTx:])
	}
}

func TestTenantStatsTxReplayTruncatePurgeAndConflicts(t *testing.T) {
	e := newEnv(t, true)
	spy := &spyStatsRecorder{}
	l := e.startWithStats(t, clock.Real{}, spy)

	batch(t, l,
		step("CREATE TENANT TYPE tk AS STRING"),
		step("CREATE TABLE ttx (tn tk, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		step("CREATE STREAM ev (tn tk, x INT64) TENANT KEY (tn)"),
	)
	tn := mustResolveTenant(t, l, "public.tk", "alpha")

	// Idempotency replay records 0 new tenant tx!
	hash := sha256.Sum256([]byte("req-1"))
	idem := &Idempotency{
		Key:      "k-1",
		TTL:      time.Hour,
		Hash:     hash,
		Response: func() ([]byte, error) { return []byte("ok"), nil },
		Replay:   func([]byte) error { return nil },
	}
	if _, err := l.ExecuteTx(t.Context(), tn, []Step{step("INSERT INTO ttx (id, v) VALUES (1, 10)")}, nil, idem); err != nil {
		t.Fatal(err)
	}
	beforeReplay := len(spy.allTenantTxs())
	if _, err := l.ExecuteTx(t.Context(), tn, []Step{step("INSERT INTO ttx (id, v) VALUES (1, 10)")}, nil, idem); err != nil {
		t.Fatal(err)
	}
	if len(spy.allTenantTxs()) != beforeReplay {
		t.Errorf("idempotency replay emitted tenant tx: %+v", spy.allTenantTxs()[beforeReplay:])
	}

	// TRUNCATE TABLE commits with write_bytes=0.
	beforeTrunc := len(spy.allTenantTxs())
	if _, err := l.ExecuteTx(t.Context(), tn, []Step{step("TRUNCATE TABLE ttx")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	txs := spy.allTenantTxs()
	if len(txs) != beforeTrunc+1 || !txs[len(txs)-1].Committed || txs[len(txs)-1].WriteBytes != 0 {
		t.Fatalf("TRUNCATE tenant tx = %+v, want committed with write_bytes=0", txs[beforeTrunc:])
	}

	// Committed PURGE TENANT skips itself!
	beforePurge := len(spy.allTenantTxs())
	if _, err := l.ExecuteTx(t.Context(), tn, []Step{step("PURGE TENANT FORCE")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if len(spy.allTenantTxs()) != beforePurge {
		t.Errorf("committed PURGE TENANT emitted tenant tx: %+v", spy.allTenantTxs()[beforePurge:])
	}

	// Pre-execution conflict / step error records aborted tx.
	beforeAbort := len(spy.allTenantTxs())
	if err := l.Transaction(t.Context(), Begin{Tenant: tn, Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
		if _, err := it.Execute(step("INSERT INTO ttx (id, v) VALUES (2, 20)")); err != nil {
			return Rollback, err
		}
		return Rollback, nil
	}); err != nil {
		t.Fatal(err)
	}
	txs = spy.allTenantTxs()
	if len(txs) != beforeAbort+1 || txs[len(txs)-1].Committed || txs[len(txs)-1].WriteBytes != 0 {
		t.Fatalf("rolled back interactive tx = %+v, want aborted with write_bytes=0", txs[beforeAbort:])
	}

	// StreamOpStats visitor counts EMIT, EMIT ASYNC, ACK/NAK/DEFER/TERM (not Extend), and Purge.
	em, st, purged := streamOpStats([]commitrequest.StreamOp{
		commitrequest.StreamEmit{},
		commitrequest.OutboxEmit{},
		commitrequest.ConsumerInsertDLQ{},
		commitrequest.ConsumerSettle{Action: commitrequest.SettleAck},
		commitrequest.ConsumerSettle{Action: commitrequest.SettleNak},
		commitrequest.ConsumerSettle{Action: commitrequest.SettleDefer},
		commitrequest.ConsumerSettle{Action: commitrequest.SettleTerm},
		commitrequest.ConsumerSettle{Action: commitrequest.SettleExtend},
	})
	if em != 2 || st != 4 || purged {
		t.Fatalf("streamOpStats = (emitted=%d, settled=%d, purged=%v), want (2, 4, false)", em, st, purged)
	}
	_, _, purged = streamOpStats([]commitrequest.StreamOp{commitrequest.TenantPurge{}})
	if !purged {
		t.Fatal("streamOpStats(TenantPurge) purged = false, want true")
	}

	// Sanity check dberr conflict path doesn't leak into Query count.
	beforeQ := len(spy.allTenantQueries())
	err := l.Query(t.Context(), tn, "SELECT * FROM nonexistent_tbl", nil, discardStatsRows{})
	var de *dberr.Error
	if !errors.As(err, &de) || de.Reason() != reasons.ObjectNotFound {
		t.Fatalf("expected OBJECT_NOT_FOUND, got %v", err)
	}
	if len(spy.allTenantQueries()) != beforeQ+1 {
		t.Errorf("post-snapshot bind error Query count = %d, want %d", len(spy.allTenantQueries())-beforeQ, 1)
	}
}

func mustResolveTenant(t *testing.T, l *Processor, typ, id string) tenant.Key {
	t.Helper()
	k, err := l.ResolveTenant(t.Context(), typ, id, dberr.Sprintf("tenant"))
	if err != nil {
		t.Fatal(err)
	}
	return k
}
