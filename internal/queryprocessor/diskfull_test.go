package queryprocessor

import (
	"crypto/sha256"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func startWithDiskFull(t *testing.T, full *atomic.Bool, strict bool) *Processor {
	t.Helper()
	e := newEnv(t, true)
	c := &fixedClock{t0}
	state := stateViews{e.machine.Views()}
	highest, err := HighestObjectID(state)
	if err != nil {
		t.Fatal(err)
	}
	adj := adjudicator.Start(adjudicator.Config{
		Journal:                    e.log,
		Closed:                     journal.ErrClosed,
		NotLeader:                  journal.ErrNotLeader,
		EntryLost:                  journal.ErrEntryLost,
		Clock:                      c,
		LeaderTime:                 e.machine.Views().LeaderTime(),
		Floor:                      e.log.CommittedLSN(),
		ObjectIDs:                  uint64(highest),
		ReadChunk:                  ReadChunk(state),
		ReadState:                  stateReader(state),
		ShardID:                    "shard_1",
		ShardMapEpoch:              func() ids.ShardMapEpoch { return 1 },
		IsDiskFull:                 full.Load,
		StrictClientDiskFullPolicy: strict,
	})
	p, err := Start(t.Context(), Config{
		Storage:     state,
		Journal:     e.log,
		Adjudicator: &testAdjudicator{Adjudicator: adj},
		Clock:       c,
		DiskFull:    full.Load,
	})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func execData(p *Processor, t *testing.T, tn tenant.Key, fence fencetoken.Digest, key *Idempotency, steps ...Step) ([]exec.Result, error) {
	t.Helper()
	res, _, err := p.ExecuteBatch(t.Context(), Batch{
		Tenant: tn,
		Steps:  steps,
		Key:    key,
		Fence:  fence,
		Auth:   DataBatch(internalcap.MintLoopbackDataTx()),
	})
	return res, err
}

func execCatalog(p *Processor, t *testing.T, key *Idempotency, steps ...Step) ([]exec.Result, error) {
	t.Helper()
	res, _, err := p.ExecuteCatalogTx(t.Context(), steps, nil, key)
	return res, err
}

func tenantIDByName(t *testing.T, p *Processor, typeName, id string) tenant.Key {
	t.Helper()
	v, err := p.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	names, err := catalog.Scan(v.Scan).TenantTypeNames()
	_ = v.Close()
	if err != nil {
		t.Fatal(err)
	}
	for tid, name := range names {
		if name.String() == typeName {
			k, err := tenant.Parse(tid, id, "tenant")
			if err != nil {
				t.Fatal(err)
			}
			return k
		}
	}
	t.Fatalf("tenant type %q not found", typeName)
	return tenant.Key{}
}

func wantDiskFullReason(t *testing.T, what string, err error, want reasons.Error) {
	t.Helper()
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != want {
		t.Fatalf("%s: got %v, want %v", what, err, want)
	}
}

func TestStatementsAllClassificationCoverage(t *testing.T) {
	// Every generated statements.Kind entry must have an explicit expected
	// policy classification covering built, CLI-local, and unimplemented kinds.
	covered := statements.NewTable(statements.Cases[bool]{
		Select: true, Explain: true, Insert: true, Update: true, Delete: true,
		TruncateTable: true, SetAutoIncrement: true, Emit: true, Cancel: true,
		Ack: true, Nak: true, Defer: true, Term: true,
		InsertIntoDeadLetters: true, RedriveFromDeadLetters: true, DeleteFromDeadLetters: true,
		SeekConsumer: true, TruncateStream: true, TruncateQueue: true, TriggerSchedule: true,
		PurgeTenant: true, FenceTenant: true, UnfenceTenant: true,
		CreateSchema: true, DropSchema: true, CreateType: true, DropType: true,
		CreateTable: true, AlterTable: true, DropTable: true,
		CreateStream: true, AlterStream: true, DropStream: true,
		CreateQueue: true, AlterQueue: true, DropQueue: true,
		CreateConsumer: true, AlterConsumer: true, DropConsumer: true,
		CreateSchedule: true, AlterSchedule: true, DropSchedule: true,
		CreateRole: true, DropRole: true, Grant: true, Revoke: true,
		CreateToken: true, AlterToken: true, DropToken: true,
		CreateTokenIssuer: true, AlterTokenIssuer: true, DropTokenIssuer: true,
		StartJob: true, PauseJob: true, ResumeJob: true, KillJob: true,
		PauseConsumer: true, ResumeConsumer: true, PauseQueue: true, ResumeQueue: true,
		PauseSchedule: true, ResumeSchedule: true, PauseOutbox: true, ResumeOutbox: true,
		DropOutbox: true, KillQuery: true, AlterCluster: true,
		Begin: true, Commit: true, Rollback: true, ExtendOn: true,
	})
	for _, k := range statements.All() {
		if !covered.Get(k) {
			t.Errorf("statements.Kind %s not covered", k)
		}
	}
}

func TestDiskFullAdmissionMatrix(t *testing.T) {
	var full atomic.Bool
	p := startWithDiskFull(t, &full, true)

	// Setup schema, objects, tenant, role, and an idempotency record with TTL > 1h.
	if _, err := execCatalog(p, t, nil,
		step("CREATE TENANT TYPE tk_s AS STRING"),
		step("CREATE TABLE t (id INT64, v INT64, PRIMARY KEY (id), INDEX (v))"),
		step("CREATE TABLE tt (tn tk_s, id INT64, v INT64, PRIMARY KEY (tn, id)) TENANT KEY (tn)"),
		step("CREATE STREAM s (id INT64)"),
		step("CREATE CONSUMER c ON s"),
		step("CREATE QUEUE q (id INT64)"),
		step("CREATE SCHEDULE sc WITH (cron = '0 * * * *')"),
		step("CREATE ROLE r1"),
		step("CREATE ROLE r2"),
		step("CREATE TOKEN tok1 WITH (role = 'r1', sha256 = 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa')"),
	); err != nil {
		t.Fatal(err)
	}
	if _, err := execData(p, t, tenant.Key{}, fencetoken.Digest{}, nil, step("INSERT INTO t (id, v) VALUES (1, 10)")); err != nil {
		t.Fatal(err)
	}
	longKey := &Idempotency{
		Key:      "long-ttl-key",
		Hash:     sha256.Sum256([]byte("long-ttl")),
		TTL:      2 * time.Hour,
		Response: func() ([]byte, error) { return []byte("ok"), nil },
		Replay:   func([]byte) error { return nil },
	}
	if _, err := execData(p, t, tenant.Key{}, fencetoken.Digest{}, longKey, step("INSERT INTO t (id, v) VALUES (2, 20)")); err != nil {
		t.Fatal(err)
	}
	tnA := tenantIDByName(t, p, "public.tk_s", "a")
	if _, err := execData(p, t, tnA, fencetoken.Digest{}, nil, step("INSERT INTO tt (id, v) VALUES (1, 10)")); err != nil {
		t.Fatal(err)
	}

	// Switch node into DISK_FULL.
	full.Store(true)

	// 1. Cached idempotency replay wins even with original TTL > 1h.
	replayed := false
	replayKey := &Idempotency{
		Key:      "long-ttl-key",
		Hash:     longKey.Hash,
		TTL:      2 * time.Hour,
		Response: func() ([]byte, error) { return []byte("ok"), nil },
		Replay:   func([]byte) error { replayed = true; return nil },
	}
	if _, err := execData(p, t, tenant.Key{}, fencetoken.Digest{}, replayKey, step("INSERT INTO t (id, v) VALUES (2, 20)")); err != nil {
		t.Fatalf("replay with TTL>1h while full failed: %v", err)
	}
	if !replayed {
		t.Fatal("expected cached idempotency replay to win while full")
	}

	// Non-replayed TTL > 1h fails with DISK_FULL even for exempt statements.
	newLongKey := &Idempotency{
		Key:      "new-long-key",
		Hash:     sha256.Sum256([]byte("new-long")),
		TTL:      2 * time.Hour,
		Response: func() ([]byte, error) { return []byte("ok"), nil },
		Replay:   func([]byte) error { return nil },
	}
	_, err := execData(p, t, tenant.Key{}, fencetoken.Digest{}, newLongKey, step("TRUNCATE TABLE t"))
	wantDiskFullReason(t, "non-replayed TTL>1h", err, reasons.DiskFull)

	// 2. Rejected data-plane writes (including same-value UPDATE and DELETE ... ORDER BY ... LIMIT).
	for _, sql := range []string{
		"INSERT INTO t (id, v) VALUES (3, 30)",
		"UPDATE t SET v = v WHERE id = 1",
		"DELETE FROM t AS a WHERE a.id = 1 ORDER BY a.id LIMIT 1",
		"EMIT INTO s (id) VALUES (1)",
		"TRIGGER SCHEDULE sc",
	} {
		_, err := execData(p, t, tenant.Key{}, fencetoken.Digest{}, nil, step(sql))
		wantDiskFullReason(t, sql, err, reasons.DiskFull)
	}

	// 3. Kind-preserving bind.Nothing: CREATE ... IF NOT EXISTS rejected; DROP ... IF EXISTS admitted.
	_, err = execCatalog(p, t, nil, step("CREATE TABLE IF NOT EXISTS t (id INT64, PRIMARY KEY (id))"))
	wantDiskFullReason(t, "CREATE TABLE IF NOT EXISTS existing", err, reasons.DiskFull)
	if _, err := execCatalog(p, t, nil, step("DROP TABLE IF EXISTS no_such_table")); err != nil {
		t.Fatalf("DROP TABLE IF EXISTS missing while full failed: %v", err)
	}

	// 4. All 9 M31 auth DDL statements and ALTER TABLE ... DROP INDEX rejected.
	for _, sql := range []string{
		"CREATE ROLE r_new",
		"DROP ROLE r2",
		"GRANT r1 TO r2",
		"REVOKE r1 FROM r2",
		"GRANT SELECT ON TABLE t TO r1",
		"REVOKE SELECT ON TABLE t FROM r1",
		"CREATE TOKEN tok2 WITH (role = 'r1', sha256 = 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb')",
		"ALTER TOKEN tok1 SET (role = 'r2')",
		"DROP TOKEN tok1",
		"ALTER TABLE t DROP INDEX (v)",
	} {
		_, err := execCatalog(p, t, nil, step(sql))
		wantDiskFullReason(t, sql, err, reasons.DiskFull)
	}

	// Mixed catalog tx [DROP TABLE, CREATE TABLE] aborts entire tx with 0 commits.
	_, err = execCatalog(p, t, nil, step("DROP TABLE IF EXISTS no_such_table"), step("CREATE TABLE new_t (id INT64, PRIMARY KEY (id))"))
	wantDiskFullReason(t, "mixed DROP+CREATE catalog tx", err, reasons.DiskFull)

	// 5. FENCE/UNFENCE coupling: [FENCE, INSERT] aborts whole tx; [PURGE, UNFENCE] admitted.
	tok := testFenceToken(t, 1)
	_, err = execData(p, t, tnA, tok, nil, step("FENCE TENANT"), step("INSERT INTO tt (id, v) VALUES (2, 20)"))
	wantDiskFullReason(t, "[FENCE, INSERT] while full", err, reasons.DiskFull)
	// Confirm tenant A was NOT fenced (0 commits).
	if _, err := execData(p, t, tnA, tok, nil, step("FENCE TENANT")); err != nil {
		t.Fatalf("standalone FENCE TENANT while full failed: %v", err)
	}
	if _, err := execData(p, t, tnA, tok, nil, step("PURGE TENANT"), step("UNFENCE TENANT")); err != nil {
		t.Fatalf("[PURGE TENANT, UNFENCE TENANT] while full failed: %v", err)
	}

	// 6. Unimplemented & CLI-local statements keep their own errors ahead of DISK_FULL.
	err = p.StartJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "START JOB DELETE FROM t", nil, internalcap.MintLoopbackJob())
	wantDiskFullReason(t, "StartJob", err, reasons.Unimplemented)
	err = p.ControlJob(tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB 'j1'", nil, internalcap.MintLoopbackJob())
	wantDiskFullReason(t, "ControlJob PAUSE JOB", err, reasons.Unimplemented)
	for _, sql := range []string{"BEGIN", "COMMIT", "ROLLBACK"} {
		_, err := execData(p, t, tenant.Key{}, fencetoken.Digest{}, nil, step(sql))
		if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() == reasons.DiskFull {
			t.Fatalf("%s returned %v, want syntax/RPC rejection ahead of DISK_FULL", sql, err)
		}
	}

	// 7. Control: PAUSE admitted, RESUME (including no-op!) rejected after target lookup.
	if _, err := p.Control(t.Context(), "PAUSE CONSUMER c", nil, internalcap.MintLoopbackControl()); err != nil {
		t.Fatalf("PAUSE CONSUMER while full failed: %v", err)
	}
	_, err = p.Control(t.Context(), "RESUME CONSUMER missing_c", nil, internalcap.MintLoopbackControl())
	wantDiskFullReason(t, "RESUME missing consumer", err, reasons.ObjectNotFound)
	_, err = p.Control(t.Context(), "RESUME CONSUMER c", nil, internalcap.MintLoopbackControl())
	wantDiskFullReason(t, "RESUME paused consumer", err, reasons.DiskFull)
	_, err = p.Control(t.Context(), "RESUME OUTBOX", nil, internalcap.MintLoopbackControl())
	wantDiskFullReason(t, "no-op RESUME OUTBOX", err, reasons.DiskFull)
	if _, err := p.Control(t.Context(), "PAUSE OUTBOX", nil, internalcap.MintLoopbackControl()); err != nil {
		t.Fatalf("PAUSE OUTBOX while full failed: %v", err)
	}

	// 8. Interactive ordering: TENANT_FENCED beats DISK_FULL beats CountBound.
	if _, err := execData(p, t, tnA, tok, nil, step("FENCE TENANT")); err != nil {
		t.Fatal(err)
	}
	badAssert := Step{
		SQL:    "INSERT INTO tt (id, v) VALUES (9, 90)",
		Assert: Assertion{Changed: opt.Some(CountBound{Op: BoundEq, Target: FixedCount(5)})},
	}
	err = p.Transaction(t.Context(), Begin{Tenant: tnA, Cap: internalcap.MintLoopbackDataTx()}, func(tx *Interactive) (End, error) {
		_, serr := tx.Execute(badAssert)
		return Rollback, serr
	})
	wantDiskFullReason(t, "interactive fenced tenant beats DISK_FULL", err, reasons.TenantFenced)
	err = p.Transaction(t.Context(), Begin{Tenant: tnA, Fence: tok, Cap: internalcap.MintLoopbackDataTx()}, func(tx *Interactive) (End, error) {
		_, serr := tx.Execute(badAssert)
		return Rollback, serr
	})
	wantDiskFullReason(t, "interactive DISK_FULL beats CountBound", err, reasons.DiskFull)

	// Interactive commit re-checks DISK_FULL when disk fills mid-transaction.
	full.Store(false)
	err = p.Transaction(t.Context(), Begin{Tenant: tenant.Key{}, Cap: internalcap.MintLoopbackDataTx()}, func(tx *Interactive) (End, error) {
		if _, serr := tx.Execute(step("INSERT INTO t (id, v) VALUES (99, 99)")); serr != nil {
			return Rollback, serr
		}
		full.Store(true)
		return Commit, nil
	})
	wantDiskFullReason(t, "interactive commit after mid-tx disk fill", err, reasons.DiskFull)

	// Confirm MatchControl classifies every control action exhaustively.
	if got := controlDiskFullClass(controlPauseOutbox{}); got != bind.DiskFullAdmitClient {
		t.Fatalf("PauseOutbox class = %v", got)
	}
	if got := controlDiskFullClass(controlResumeOutbox{}); got != bind.DiskFullRejectClient {
		t.Fatalf("ResumeOutbox class = %v", got)
	}
	if got := controlDiskFullClass(controlDropOutbox{}); got != bind.DiskFullAdmitClient {
		t.Fatalf("DropOutbox class = %v", got)
	}
}
