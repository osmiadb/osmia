package queryprocessor

import (
	"context"
	"crypto/sha256"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

type commitHookAdjudicator struct {
	*testAdjudicator
	beforeCommit func()
}

func (a *commitHookAdjudicator) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	if a.beforeCommit != nil {
		a.beforeCommit()
	}
	return a.testAdjudicator.Commit(ctx, req)
}

type recordingDropRouter struct {
	ShardRouter
	got []OutboxDrop
}

func (r *recordingDropRouter) DropOutbox(_ context.Context, d OutboxDrop) ([]ShardDiscardCount, error) {
	r.got = append(r.got, d)
	return []ShardDiscardCount{{ShardID: "global", Count: 1}}, nil
}

func startWithDiskFull(t *testing.T, full *atomic.Bool, strict bool) (*Processor, *commitHookAdjudicator) {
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
		DeletableUpTo:              func() ids.EpochMicros { return ids.EpochMicrosOf(c.WallNow().Time()) },
	})
	hookAdj := &commitHookAdjudicator{testAdjudicator: &testAdjudicator{Adjudicator: adj}}
	p, err := Start(t.Context(), Config{
		Storage:       state,
		Journal:       e.log,
		Adjudicator:   hookAdj,
		Clock:         c,
		DiskFull:      full.Load,
		PendingAudits: NewPendingAudits(),
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(c.WallNow().Time()) },
	})
	if err != nil {
		t.Fatal(err)
	}
	return p, hookAdj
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
	var full atomic.Bool
	p, _ := startWithDiskFull(t, &full, true)
	if _, err := execCatalog(p, t, nil,
		step("CREATE SCHEMA s_ex"),
		step("CREATE TENANT TYPE tk_s AS STRING"),
		step("CREATE TYPE ty_ex AS INT64"),
		step("CREATE TABLE t (id INT64, v INT64, PRIMARY KEY (id), INDEX (v))"),
		step("CREATE TABLE counted (id INT64 AUTO_INCREMENT, PRIMARY KEY (id))"),
		step("CREATE EVENT ev_ex (id INT64)"),
		step("CREATE STREAM s (id INT64)"),
		step("CREATE CONSUMER c ON s"),
		step("CREATE QUEUE q (id INT64)"),
		step("CREATE SCHEDULE sc SET cron = '0 * * * *'"),
		step("CREATE ROLE r1"),
		step("CREATE ROLE r2"),
		step("CREATE TOKEN tok1 SET role = 'r1', sha256 = 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'"),
	); err != nil {
		t.Fatal(err)
	}
	tnA := tenantIDByName(t, p, "public.tk_s", "a")

	v, err := p.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cerr := v.Close(); cerr != nil {
			t.Error(cerr)
		}
	}()
	catVer := p.catalogs.Take(v.CatalogVersion())
	defer p.catalogs.Release(catVer)
	catReader := catVer.Reader(v.Get)
	bc := bind.Catalog{Uses: catReader, Reads: catalog.Get(v.Get), Snapshot: catReader}

	type stmtMode uint8
	const (
		modeBind stmtMode = iota + 1
		modeControl
		modeUnimplemented
		modeRejectRPC
	)
	type stmtCase struct {
		mode   stmtMode
		sql    string
		tenant bool
		want   bind.DiskFullClass
		action ControlAction
	}

	cases := statements.NewTable(statements.Cases[stmtCase]{
		Select:                 stmtCase{mode: modeBind, sql: "SELECT id FROM t", want: bind.DiskFullAdmitClient},
		Explain:                stmtCase{mode: modeBind, sql: "EXPLAIN SELECT id FROM t", want: bind.DiskFullAdmitClient},
		Insert:                 stmtCase{mode: modeBind, sql: "INSERT INTO t (id, v) VALUES (1, 10)", want: bind.DiskFullRejectClient},
		Update:                 stmtCase{mode: modeBind, sql: "UPDATE t SET v = 1 WHERE id = 1", want: bind.DiskFullRejectClient},
		Delete:                 stmtCase{mode: modeBind, sql: "DELETE FROM t WHERE id = 1", want: bind.DiskFullRejectClient},
		TruncateTable:          stmtCase{mode: modeBind, sql: "TRUNCATE TABLE t", want: bind.DiskFullAdmitClient},
		SetAutoIncrement:       stmtCase{mode: modeBind, sql: "SET AUTO_INCREMENT ON counted (id) = 10", want: bind.DiskFullRejectClient},
		Emit:                   stmtCase{mode: modeBind, sql: "EMIT INTO s (id) VALUES (1)", want: bind.DiskFullRejectClient},
		Cancel:                 stmtCase{mode: modeBind, sql: "CANCEL ON s NAMED 'r'", want: bind.DiskFullAdmitClient},
		Ack:                    stmtCase{mode: modeBind, sql: "ACK ON c 'r'", want: bind.DiskFullAdmitClient},
		Nak:                    stmtCase{mode: modeBind, sql: "NAK ON c 'r'", want: bind.DiskFullAdmitClient},
		Defer:                  stmtCase{mode: modeBind, sql: "DEFER ON c 'r' DELAY 5s", want: bind.DiskFullAdmitClient},
		Term:                   stmtCase{mode: modeBind, sql: "TERM ON c 'r'", want: bind.DiskFullAdmitClient},
		InsertIntoDeadLetters:  stmtCase{mode: modeBind, sql: "INSERT INTO dead_letters(c) (id, _deliver_count) VALUES (1, 1)", want: bind.DiskFullRejectClient},
		RedriveFromDeadLetters: stmtCase{mode: modeBind, sql: "REDRIVE FROM dead_letters(c) LIMIT 1", want: bind.DiskFullRejectClient},
		DeleteFromDeadLetters:  stmtCase{mode: modeBind, sql: "DELETE FROM dead_letters(c) LIMIT 1", want: bind.DiskFullRejectClient},
		TruncateEvent:          stmtCase{mode: modeBind, sql: "TRUNCATE EVENT ev_ex", want: bind.DiskFullAdmitClient},
		TruncateStream:         stmtCase{mode: modeBind, sql: "TRUNCATE STREAM s", want: bind.DiskFullAdmitClient},
		TruncateQueue:          stmtCase{mode: modeBind, sql: "TRUNCATE QUEUE q", want: bind.DiskFullAdmitClient},
		TriggerSchedule:        stmtCase{mode: modeBind, sql: "TRIGGER SCHEDULE sc", want: bind.DiskFullRejectClient},
		PurgeTenant:            stmtCase{mode: modeBind, sql: "PURGE TENANT", tenant: true, want: bind.DiskFullAdmitPurge},
		FenceTenant:            stmtCase{mode: modeBind, sql: "FENCE TENANT", tenant: true, want: bind.DiskFullAdmitFence},
		UnfenceTenant:          stmtCase{mode: modeBind, sql: "UNFENCE TENANT", tenant: true, want: bind.DiskFullAdmitUnfence},
		CreateSchema:           stmtCase{mode: modeBind, sql: "CREATE SCHEMA s_new", want: bind.DiskFullRejectClient},
		DropSchema:             stmtCase{mode: modeBind, sql: "DROP SCHEMA s_ex", want: bind.DiskFullAdmitCatalogDrop},
		CreateType:             stmtCase{mode: modeBind, sql: "CREATE TYPE ty_new AS INT64", want: bind.DiskFullRejectClient},
		DropType:               stmtCase{mode: modeBind, sql: "DROP TYPE ty_ex", want: bind.DiskFullAdmitCatalogDrop},
		CreateTable:            stmtCase{mode: modeBind, sql: "CREATE TABLE t_new (id INT64, PRIMARY KEY (id))", want: bind.DiskFullRejectClient},
		AlterTable:             stmtCase{mode: modeBind, sql: "ALTER TABLE t DROP INDEX (v)", want: bind.DiskFullRejectClient},
		DropTable:              stmtCase{mode: modeBind, sql: "DROP TABLE t", want: bind.DiskFullAdmitCatalogDrop},
		CreateEvent:            stmtCase{mode: modeBind, sql: "CREATE EVENT ev_new (id INT64)", want: bind.DiskFullRejectClient},
		AlterEvent:             stmtCase{mode: modeBind, sql: "ALTER EVENT ev_ex SET max_age = 10s", want: bind.DiskFullRejectClient},
		DropEvent:              stmtCase{mode: modeBind, sql: "DROP EVENT ev_ex", want: bind.DiskFullAdmitCatalogDrop},
		CreateStream:           stmtCase{mode: modeBind, sql: "CREATE STREAM s_new (id INT64)", want: bind.DiskFullRejectClient},
		AlterStream:            stmtCase{mode: modeBind, sql: "ALTER STREAM s SET max_age = 10s", want: bind.DiskFullRejectClient},
		DropStream:             stmtCase{mode: modeBind, sql: "DROP STREAM s", want: bind.DiskFullAdmitCatalogDrop},
		CreateQueue:            stmtCase{mode: modeBind, sql: "CREATE QUEUE q_new (id INT64)", want: bind.DiskFullRejectClient},
		AlterQueue:             stmtCase{mode: modeBind, sql: "ALTER QUEUE q SET max_deliver = 7", want: bind.DiskFullRejectClient},
		DropQueue:              stmtCase{mode: modeBind, sql: "DROP QUEUE q", want: bind.DiskFullAdmitCatalogDrop},
		CreateConsumer:         stmtCase{mode: modeBind, sql: "CREATE CONSUMER c_new ON s", want: bind.DiskFullRejectClient},
		AlterConsumer:          stmtCase{mode: modeBind, sql: "ALTER CONSUMER c SET max_deliver = 7", want: bind.DiskFullRejectClient},
		DropConsumer:           stmtCase{mode: modeBind, sql: "DROP CONSUMER c", want: bind.DiskFullAdmitCatalogDrop},
		CreateSchedule:         stmtCase{mode: modeBind, sql: "CREATE SCHEDULE sc_new SET cron = '0 * * * *'", want: bind.DiskFullRejectClient},
		AlterSchedule:          stmtCase{mode: modeBind, sql: "ALTER SCHEDULE sc SET max_deliver = 7", want: bind.DiskFullRejectClient},
		DropSchedule:           stmtCase{mode: modeBind, sql: "DROP SCHEDULE sc", want: bind.DiskFullAdmitCatalogDrop},
		CreateRole:             stmtCase{mode: modeBind, sql: "CREATE ROLE r_new", want: bind.DiskFullRejectClient},
		DropRole:               stmtCase{mode: modeBind, sql: "DROP ROLE r2", want: bind.DiskFullRejectClient},
		Grant:                  stmtCase{mode: modeBind, sql: "GRANT r1 TO r2", want: bind.DiskFullRejectClient},
		Revoke:                 stmtCase{mode: modeBind, sql: "REVOKE r1 FROM r2", want: bind.DiskFullRejectClient},
		CreateToken:            stmtCase{mode: modeBind, sql: "CREATE TOKEN tok2 SET role = 'r1', sha256 = 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb'", want: bind.DiskFullRejectClient},
		AlterToken:             stmtCase{mode: modeBind, sql: "ALTER TOKEN tok1 SET role = 'r2'", want: bind.DiskFullRejectClient},
		DropToken:              stmtCase{mode: modeBind, sql: "DROP TOKEN tok1", want: bind.DiskFullRejectClient},
		CreateTokenIssuer:      stmtCase{mode: modeBind, sql: "CREATE TOKEN ISSUER iss2 FOR 'https://auth.example.com' SET jwks_url = 'https://auth.example.com/jwks', audience = 'osmia', roles = ARRAY['r1']", want: bind.DiskFullRejectClient},
		AlterTokenIssuer:       stmtCase{mode: modeBind, sql: "ALTER TOKEN ISSUER iss1 SET audience = 'osmia2'", want: bind.DiskFullRejectClient},
		DropTokenIssuer:        stmtCase{mode: modeBind, sql: "DROP TOKEN ISSUER iss1", want: bind.DiskFullRejectClient},
		StartJob:               stmtCase{mode: modeUnimplemented},
		PauseJob:               stmtCase{mode: modeUnimplemented},
		ResumeJob:              stmtCase{mode: modeUnimplemented},
		KillJob:                stmtCase{mode: modeUnimplemented},
		PauseConsumer:          stmtCase{mode: modeControl, action: controlPauseTarget{object: syntax.ControlConsumer}, want: bind.DiskFullAdmitClient},
		ResumeConsumer:         stmtCase{mode: modeControl, action: controlResumeTarget{object: syntax.ControlConsumer}, want: bind.DiskFullRejectClient},
		PauseQueue:             stmtCase{mode: modeControl, action: controlPauseTarget{object: syntax.ControlQueue}, want: bind.DiskFullAdmitClient},
		ResumeQueue:            stmtCase{mode: modeControl, action: controlResumeTarget{object: syntax.ControlQueue}, want: bind.DiskFullRejectClient},
		PauseSchedule:          stmtCase{mode: modeControl, action: controlPauseTarget{object: syntax.ControlSchedule}, want: bind.DiskFullAdmitClient},
		ResumeSchedule:         stmtCase{mode: modeControl, action: controlResumeTarget{object: syntax.ControlSchedule}, want: bind.DiskFullRejectClient},
		PauseOutbox:            stmtCase{mode: modeControl, action: controlPauseOutbox{}, want: bind.DiskFullAdmitClient},
		ResumeOutbox:           stmtCase{mode: modeControl, action: controlResumeOutbox{}, want: bind.DiskFullRejectClient},
		PauseBackground:        stmtCase{mode: modeControl, action: controlPauseBackground{}, want: bind.DiskFullAdmitClient},
		ResumeBackground:       stmtCase{mode: modeControl, action: controlResumeBackground{}, want: bind.DiskFullRejectClient},
		DropOutbox:             stmtCase{mode: modeControl, action: controlDropOutbox{}, want: bind.DiskFullAdmitClient},
		KillQuery:              stmtCase{mode: modeControl, action: controlKillQuery{}, want: bind.DiskFullAdmitClient},
		KillWatch:              stmtCase{mode: modeControl, action: controlKillWatch{}, want: bind.DiskFullAdmitClient},
		AlterCluster:           stmtCase{mode: modeUnimplemented},
		Begin:                  stmtCase{mode: modeRejectRPC, sql: "BEGIN"},
		Commit:                 stmtCase{mode: modeRejectRPC, sql: "COMMIT"},
		Rollback:               stmtCase{mode: modeRejectRPC, sql: "ROLLBACK"},
	})

	for _, k := range statements.All() {
		tc := cases.Get(k)
		switch tc.mode {
		case modeBind:
			parsed, perr := syntax.Parse(tc.sql)
			if perr != nil {
				t.Fatalf("%s: parse %q: %v", k, tc.sql, perr.DBError())
			}
			if parsed.Statement.Kind() != k {
				t.Fatalf("%s: parsed kind = %s for %q", k, parsed.Statement.Kind(), tc.sql)
			}
			var tn tenant.Key
			if tc.tenant {
				tn = tnA
			}
			bound, berr := bind.Bind(parsed, bc, bind.Request{Scope: bind.ScopeOf(tn)})
			if berr != nil {
				t.Fatalf("%s: bind %q: %v", k, tc.sql, berr)
			}
			if got := bind.ClassifyStatement(bound.Statement); got != tc.want {
				t.Errorf("%s (%q): ClassifyStatement = %v, want %v", k, tc.sql, got, tc.want)
			}
		case modeControl:
			if got := controlDiskFullClass(tc.action); got != tc.want {
				t.Errorf("%s: controlDiskFullClass = %v, want %v", k, got, tc.want)
			}
		case modeUnimplemented:
			if tc.sql != "" {
				t.Fatalf("%s: unexpected SQL for unimplemented case", k)
			}
		case modeRejectRPC:
			parsed, perr := syntax.Parse(tc.sql)
			if perr != nil {
				t.Fatalf("%s: parse %q: %v", k, tc.sql, perr.DBError())
			}
			err := exec.Check(parsed, statements.RpcExecuteTx, tenant.Key{})
			if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() == reasons.DiskFull {
				t.Errorf("%s (%q): exec.Check = %v, want non-DISK_FULL error", k, tc.sql, err)
			}
		default:
			t.Fatalf("%s: unhandled stmtMode %d", k, tc.mode)
		}
	}

	// Verify IF [NOT] EXISTS bind.Nothing classification across ALL 7 object kinds.
	for _, tc := range []struct {
		sql  string
		want bind.DiskFullClass
	}{
		{"CREATE SCHEMA IF NOT EXISTS s_ex", bind.DiskFullRejectClient},
		{"CREATE TYPE IF NOT EXISTS ty_ex AS INT64", bind.DiskFullRejectClient},
		{"CREATE TABLE IF NOT EXISTS t (id INT64, PRIMARY KEY (id))", bind.DiskFullRejectClient},
		{"CREATE STREAM IF NOT EXISTS s (id INT64)", bind.DiskFullRejectClient},
		{"CREATE QUEUE IF NOT EXISTS q (id INT64)", bind.DiskFullRejectClient},
		{"CREATE CONSUMER IF NOT EXISTS c ON s", bind.DiskFullRejectClient},
		{"CREATE SCHEDULE IF NOT EXISTS sc SET cron = '0 * * * *'", bind.DiskFullRejectClient},
		{"DROP SCHEMA IF EXISTS no_such_schema", bind.DiskFullAdmitCatalogDrop},
		{"DROP TYPE IF EXISTS no_such_type", bind.DiskFullAdmitCatalogDrop},
		{"DROP TABLE IF EXISTS no_such_table", bind.DiskFullAdmitCatalogDrop},
		{"DROP STREAM IF EXISTS no_such_stream", bind.DiskFullAdmitCatalogDrop},
		{"DROP QUEUE IF EXISTS no_such_queue", bind.DiskFullAdmitCatalogDrop},
		{"DROP CONSUMER IF EXISTS no_such_consumer", bind.DiskFullAdmitCatalogDrop},
		{"DROP SCHEDULE IF EXISTS no_such_schedule", bind.DiskFullAdmitCatalogDrop},
	} {
		parsed, perr := syntax.Parse(tc.sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", tc.sql, perr.DBError())
		}
		bound, berr := bind.Bind(parsed, bc, bind.Request{})
		if berr != nil {
			t.Fatalf("bind %q: %v", tc.sql, berr)
		}
		if _, ok := bound.Statement.(*bind.Nothing); !ok {
			t.Fatalf("%q bound to %T, want *bind.Nothing", tc.sql, bound.Statement)
		}
		if got := bind.ClassifyStatement(bound.Statement); got != tc.want {
			t.Errorf("IF [NOT] EXISTS %q: ClassifyStatement = %v, want %v", tc.sql, got, tc.want)
		}
	}
}

func TestDiskFullAdmissionMatrix(t *testing.T) {
	var full atomic.Bool
	p, hookAdj := startWithDiskFull(t, &full, true)

	// Setup schema, objects, tenant, role, and an idempotency record with TTL > 1h.
	if _, err := execCatalog(p, t, nil,
		step("CREATE TENANT TYPE tk_s AS STRING"),
		step("CREATE TABLE t (id INT64, v INT64, PRIMARY KEY (id), INDEX (v))"),
		step("CREATE TABLE tt (tn tk_s, id INT64, v INT64, PRIMARY KEY (tn, id)) TENANT KEY (tn)"),
		step("CREATE STREAM s (id INT64)"),
		step("CREATE CONSUMER c ON s"),
		step("CREATE QUEUE q (id INT64)"),
		step("CREATE SCHEDULE sc SET cron = '0 * * * *'"),
		step("CREATE ROLE r1"),
		step("CREATE ROLE r2"),
		step("CREATE TOKEN tok1 SET role = 'r1', sha256 = 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'"),
	); err != nil {
		t.Fatal(err)
	}
	batch(t, p, step("CREATE TABLE df_job (id INT64, PRIMARY KEY (id))"))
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
	longInteractiveHash := sha256.Sum256([]byte("long-interactive-ttl"))
	if err := p.Transaction(t.Context(), Begin{
		Tenant: tenant.Key{},
		Key: &InteractiveKey{
			Key:      "long-interactive-key",
			Hash:     longInteractiveHash,
			TTL:      2 * time.Hour,
			Response: func() ([]byte, error) { return []byte("ok"), nil },
			Replay:   func([]byte, logentry.LSN) error { return nil },
		},
		Cap: internalcap.MintLoopbackDataTx(),
	}, func(tx *Interactive) (End, error) {
		if _, serr := tx.Execute(step("INSERT INTO t (id, v) VALUES (4, 40)")); serr != nil {
			return Rollback, serr
		}
		return Commit, nil
	}); err != nil {
		t.Fatalf("seed interactive TTL>1h tx: %v", err)
	}
	tnA := tenantIDByName(t, p, "public.tk_s", "a")
	if _, err := execData(p, t, tnA, fencetoken.Digest{}, nil, step("INSERT INTO tt (id, v) VALUES (1, 10)")); err != nil {
		t.Fatal(err)
	}

	// Switch node into DISK_FULL.
	full.Store(true)

	// 1. Cached idempotency replay wins even with original TTL > 1h (batch and interactive).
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

	intReplayed := false
	if err := p.Transaction(t.Context(), Begin{
		Tenant: tenant.Key{},
		Key: &InteractiveKey{
			Key:      "long-interactive-key",
			Hash:     longInteractiveHash,
			TTL:      2 * time.Hour,
			Response: func() ([]byte, error) { return []byte("ok"), nil },
			Replay:   func([]byte, logentry.LSN) error { intReplayed = true; return nil },
		},
		Cap: internalcap.MintLoopbackDataTx(),
	}, func(*Interactive) (End, error) {
		t.Fatal("interactive replay should not invoke body")
		return Rollback, nil
	}); err != nil {
		t.Fatalf("interactive replay with TTL>1h while full failed: %v", err)
	}
	if !intReplayed {
		t.Fatal("expected cached interactive idempotency replay to win while full")
	}

	// Non-replayed TTL > 1h fails with DISK_FULL even for exempt statements (batch and interactive).
	newLongKey := &Idempotency{
		Key:      "new-long-key",
		Hash:     sha256.Sum256([]byte("new-long")),
		TTL:      2 * time.Hour,
		Response: func() ([]byte, error) { return []byte("ok"), nil },
		Replay:   func([]byte) error { return nil },
	}
	_, err := execData(p, t, tenant.Key{}, fencetoken.Digest{}, newLongKey, step("TRUNCATE TABLE t"))
	wantDiskFullReason(t, "non-replayed TTL>1h", err, reasons.DiskFull)
	err = p.Transaction(t.Context(), Begin{
		Tenant: tenant.Key{},
		Key: &InteractiveKey{
			Key:      "new-long-interactive-key",
			Hash:     sha256.Sum256([]byte("new-long-interactive")),
			TTL:      2 * time.Hour,
			Response: func() ([]byte, error) { return []byte("ok"), nil },
			Replay:   func([]byte, logentry.LSN) error { return nil },
		},
		Cap: internalcap.MintLoopbackDataTx(),
	}, func(tx *Interactive) (End, error) {
		_, serr := tx.Execute(step("TRUNCATE TABLE t"))
		return Commit, serr
	})
	wantDiskFullReason(t, "interactive non-replayed TTL>1h", err, reasons.DiskFull)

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
		"CREATE TOKEN tok2 SET role = 'r1', sha256 = 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb'",
		"ALTER TOKEN tok1 SET role = 'r2'",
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
	if _, err := execData(p, t, tnA, tok, nil, step("FENCE TENANT")); err != nil {
		t.Fatalf("standalone FENCE TENANT while full failed: %v", err)
	}
	if _, err := execData(p, t, tnA, tok, nil, step("PURGE TENANT"), step("UNFENCE TENANT")); err != nil {
		t.Fatalf("[PURGE TENANT, UNFENCE TENANT] while full failed: %v", err)
	}

	// 6. Supported single-partition DML StartJob is rejected with DISK_FULL,
	// while ControlJob and CLI-local statements keep their own errors ahead of
	// DISK_FULL.
	_, _, err = p.StartJob(t.Context(), StartJobRequest{Tenant: tenant.Key{}, Fence: fencetoken.Digest{}, SQL: "START JOB DELETE FROM df_job", Cap: internalcap.MintLoopbackJob()}, nil)
	wantDiskFullReason(t, "StartJob df_job", err, reasons.DiskFull)
	_, _, err = p.StartJob(t.Context(), StartJobRequest{Tenant: tenant.Key{}, Fence: fencetoken.Digest{}, SQL: "START JOB DELETE FROM t", Cap: internalcap.MintLoopbackJob()}, nil)
	wantDiskFullReason(t, "StartJob single-partition", err, reasons.DiskFull)
	_, err = p.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'", nil, internalcap.MintLoopbackJob())
	wantDiskFullReason(t, "ControlJob PAUSE JOB missing", err, reasons.ObjectNotFound)
	for _, sql := range []string{"BEGIN", "COMMIT", "ROLLBACK"} {
		_, err := execData(p, t, tenant.Key{}, fencetoken.Digest{}, nil, step(sql))
		if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() == reasons.DiskFull {
			t.Fatalf("%s returned %v, want syntax/RPC rejection ahead of DISK_FULL", sql, err)
		}
	}

	// 7. Control: active (no-op) RESUME rejected with object kind and name; PAUSE admitted; paused RESUME rejected.
	for _, tc := range []struct {
		sql      string
		wantText string
	}{
		{"RESUME CONSUMER c", "RESUME CONSUMER public.c"},
		{"RESUME QUEUE q", "RESUME QUEUE public.q"},
		{"RESUME SCHEDULE sc", "RESUME SCHEDULE public.sc"},
	} {
		_, err := p.Control(t.Context(), tc.sql, nil, internalcap.MintLoopbackControl())
		wantDiskFullReason(t, "no-op "+tc.sql, err, reasons.DiskFull)
		if !strings.Contains(err.Error(), tc.wantText) {
			t.Errorf("%s error = %q, want substring %q", tc.sql, err.Error(), tc.wantText)
		}
	}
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

	// Control threads MatchControl's DiskFullPolicy into DropOutbox.
	recRouter := &recordingDropRouter{ShardRouter: p.router}
	origRouter := p.router
	p.router = recRouter
	_, err = p.Control(t.Context(), "DROP OUTBOX FROM GLOBAL", nil, internalcap.MintLoopbackControl())
	p.router = origRouter
	if err != nil {
		t.Fatalf("DROP OUTBOX FROM GLOBAL while full failed: %v", err)
	}
	if len(recRouter.got) != 1 || recRouter.got[0].DiskFullPolicy != commitrequest.DiskFullAdmitClient {
		t.Fatalf("DROP OUTBOX stamped policies = %+v, want [admit_client]", recRouter.got)
	}

	// 8. Interactive ordering: TENANT_FENCED beats DISK_FULL beats Assert.resolve.
	if _, err := execData(p, t, tnA, tok, nil, step("FENCE TENANT")); err != nil {
		t.Fatal(err)
	}
	// Missing parameter name fails inside Assert.resolve (INVALID_REQUEST), not resolved.check.
	badResolveAssert := Step{
		SQL:    "INSERT INTO tt (id, v) VALUES (9, 90)",
		Assert: Assertion{Changed: opt.Some(CountBound{Op: BoundEq, Target: ParamCount("missing_param")})},
	}
	err = p.Transaction(t.Context(), Begin{Tenant: tnA, Cap: internalcap.MintLoopbackDataTx()}, func(tx *Interactive) (End, error) {
		_, serr := tx.Execute(badResolveAssert)
		return Rollback, serr
	})
	wantDiskFullReason(t, "interactive fenced tenant beats DISK_FULL", err, reasons.TenantFenced)
	err = p.Transaction(t.Context(), Begin{Tenant: tnA, Fence: tok, Cap: internalcap.MintLoopbackDataTx()}, func(tx *Interactive) (End, error) {
		_, serr := tx.Execute(badResolveAssert)
		return Rollback, serr
	})
	wantDiskFullReason(t, "interactive DISK_FULL beats Assert.resolve", err, reasons.DiskFull)

	// Batch commit re-checks DISK_FULL when disk fills after step execution and before commit.
	full.Store(false)
	hookAdj.beforeCommit = func() { full.Store(true) }
	_, err = execData(p, t, tenant.Key{}, fencetoken.Digest{}, nil, step("INSERT INTO t (id, v) VALUES (98, 98)"))
	hookAdj.beforeCommit = nil
	wantDiskFullReason(t, "batch commit after mid-batch disk fill", err, reasons.DiskFull)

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

	// ExecuteCatalogTx: PERMISSION_DENIED beats DISK_FULL idempotency_ttl > 1h.
	full.Store(false)
	_, noPrivLP := mintNamedToken(t, p, "r1", "tok_no_ddl", 71)
	catCap, err := auth.AuthorizeCatalogTx(noPrivLP)
	if err != nil {
		t.Fatal(err)
	}
	full.Store(true)
	_, _, err = p.ExecuteBatch(t.Context(), Batch{
		Steps: []Step{step("CREATE TABLE denied_tbl (id INT64, PRIMARY KEY (id))")},
		Key: &Idempotency{
			Key:      "cat-denied-long-ttl",
			Hash:     sha256.Sum256([]byte("cat-denied-long-ttl")),
			TTL:      2 * time.Hour,
			Response: func() ([]byte, error) { return []byte("ok"), nil },
			Replay:   func([]byte) error { return nil },
		},
		Auth: CatalogBatch(catCap),
	})
	wantDiskFullReason(t, "ExecuteCatalogTx PERMISSION_DENIED beats DISK_FULL TTL>1h", err, reasons.PermissionDenied)

	// Interactive Stage 7 TTL check:
	// (a) unauthorized first statement (INSERT by reader) with TTL > 1h returns PERMISSION_DENIED.
	full.Store(false)
	if _, err := execCatalog(p, t, nil,
		step("CREATE ROLE r_reader"),
		step("GRANT SELECT ON TABLE t TO r_reader"),
	); err != nil {
		t.Fatal(err)
	}
	_, readerLP := mintNamedToken(t, p, "r_reader", "tok_reader_ttl", 72)
	readerCap, err := auth.AuthorizeDataTx(readerLP, tenant.Key{})
	if err != nil {
		t.Fatal(err)
	}
	full.Store(true)
	err = p.Transaction(t.Context(), Begin{
		Tenant: tenant.Key{},
		Key: &InteractiveKey{
			Key:      "interactive-denied-long-ttl",
			Hash:     sha256.Sum256([]byte("interactive-denied-long-ttl")),
			TTL:      2 * time.Hour,
			Response: func() ([]byte, error) { return []byte("ok"), nil },
			Replay:   func([]byte, logentry.LSN) error { return nil },
		},
		Cap: readerCap,
	}, func(tx *Interactive) (End, error) {
		_, serr := tx.Execute(step("INSERT INTO t (id, v) VALUES (95, 95)"))
		return Commit, serr
	})
	wantDiskFullReason(t, "interactive PERMISSION_DENIED beats DISK_FULL TTL>1h", err, reasons.PermissionDenied)

	// (b) fence take-over (FENCE TENANT FORCE) with bad Assert.resolve and TTL > 1h returns DISK_FULL.
	tok2 := testFenceToken(t, 2)
	badFenceAssert := Step{
		SQL:    "FENCE TENANT FORCE",
		Assert: Assertion{Changed: opt.Some(CountBound{Op: BoundEq, Target: ParamCount("missing_param")})},
	}
	err = p.Transaction(t.Context(), Begin{
		Tenant: tnA,
		Fence:  tok2,
		Key: &InteractiveKey{
			Key:      "interactive-takeover-long-ttl",
			Hash:     sha256.Sum256([]byte("interactive-takeover-long-ttl")),
			TTL:      2 * time.Hour,
			Response: func() ([]byte, error) { return []byte("ok"), nil },
			Replay:   func([]byte, logentry.LSN) error { return nil },
		},
		Cap: internalcap.MintLoopbackDataTx(),
	}, func(tx *Interactive) (End, error) {
		_, serr := tx.Execute(badFenceAssert)
		return Commit, serr
	})
	wantDiskFullReason(t, "interactive takeover DISK_FULL TTL>1h beats Assert.resolve", err, reasons.DiskFull)

	// (c) fence take-over with a recorded key and TTL > 1h under DISK_FULL:
	// admitted take-over returns IDEMPOTENCY_KEY_REUSED ahead of DISK_FULL,
	// while non-admitted fence statements return TENANT_FENCED.
	full.Store(false)
	recordedHash := sha256.Sum256([]byte("fenced-takeover-recorded"))
	if _, err := execData(p, t, tnA, tok, &Idempotency{
		Key:      "fenced-takeover-recorded-key",
		Hash:     recordedHash,
		TTL:      2 * time.Hour,
		Response: func() ([]byte, error) { return []byte("ok"), nil },
		Replay:   func([]byte) error { return nil },
	}, step("INSERT INTO tt (id, v) VALUES (10, 100)")); err != nil {
		t.Fatalf("seed fenced recorded key: %v", err)
	}
	fenceRows := query(t, p, "CROSS TENANT SELECT fence_id FROM system.tenant_fences")
	if len(fenceRows.Rows) != 1 {
		t.Fatalf("system.tenant_fences rows = %d, want 1", len(fenceRows.Rows))
	}
	matchingFenceID := fenceRows.Rows[0][0]
	full.Store(true)

	runTakeover := func(fence fencetoken.Digest, key string, hash [sha256.Size]byte, s Step) error {
		return p.Transaction(t.Context(), Begin{
			Tenant: tnA,
			Fence:  fence,
			Key: &InteractiveKey{
				Key:      key,
				Hash:     hash,
				TTL:      2 * time.Hour,
				Response: func() ([]byte, error) { return []byte("ok"), nil },
				Replay:   func([]byte, logentry.LSN) error { t.Fatal("interactive takeover must not replay"); return nil },
			},
			Cap: internalcap.MintLoopbackDataTx(),
		}, func(tx *Interactive) (End, error) {
			_, serr := tx.Execute(s)
			return Commit, serr
		})
	}
	otherHash := sha256.Sum256([]byte("other-takeover-request"))
	wantDiskFullReason(t, "interactive FENCE TENANT FORCE recorded key (other hash) beats DISK_FULL",
		runTakeover(tok2, "fenced-takeover-recorded-key", otherHash, step("FENCE TENANT FORCE")),
		reasons.IdempotencyKeyReused)
	wantDiskFullReason(t, "interactive FENCE TENANT FORCE recorded key (same hash) beats DISK_FULL",
		runTakeover(tok2, "fenced-takeover-recorded-key", recordedHash, step("FENCE TENANT FORCE")),
		reasons.IdempotencyKeyReused)
	wantDiskFullReason(t, "interactive plain FENCE TENANT recorded key returns TENANT_FENCED",
		runTakeover(tok2, "fenced-takeover-recorded-key", otherHash, step("FENCE TENANT")),
		reasons.TenantFenced)
	wantDiskFullReason(t, "interactive plain FENCE TENANT fresh key TTL>1h returns TENANT_FENCED",
		runTakeover(tok2, "fenced-plain-fresh-key", otherHash, step("FENCE TENANT")),
		reasons.TenantFenced)
	wantDiskFullReason(t, "interactive FENCE TENANT REPLACE wrong id recorded key returns TENANT_FENCED",
		runTakeover(tok2, "fenced-takeover-recorded-key", otherHash, step("FENCE TENANT REPLACE CAST('ffffffff-ffff-7fff-bfff-ffffffffffff' AS UUID)")),
		reasons.TenantFenced)
	wantDiskFullReason(t, "interactive FENCE TENANT REPLACE matching id recorded key beats DISK_FULL",
		runTakeover(tok2, "fenced-takeover-recorded-key", otherHash, step("FENCE TENANT REPLACE $p1", matchingFenceID)),
		reasons.IdempotencyKeyReused)
	wantDiskFullReason(t, "interactive UNFENCE TENANT FORCE no token recorded key beats DISK_FULL",
		runTakeover(fencetoken.Digest{}, "fenced-takeover-recorded-key", otherHash, step("UNFENCE TENANT FORCE")),
		reasons.IdempotencyKeyReused)
	wantDiskFullReason(t, "interactive UNFENCE TENANT FORCE wrong token recorded key returns TENANT_FENCED",
		runTakeover(tok2, "fenced-takeover-recorded-key", otherHash, step("UNFENCE TENANT FORCE")),
		reasons.TenantFenced)
	// Deferred FENCE TENANT REPLACE with matching fence ID and fresh key must
	// fail inside Execute itself (checked via After before Rollback, so
	// AdmitInteractiveCommit cannot mask a missing After TTL check).
	var replaceExecErr error
	var replaceExecRan bool
	txErr := p.Transaction(t.Context(), Begin{
		Tenant: tnA,
		Fence:  tok2,
		Key: &InteractiveKey{
			Key:      "fenced-replace-fresh-key",
			Hash:     otherHash,
			TTL:      2 * time.Hour,
			Response: func() ([]byte, error) { return []byte("ok"), nil },
			Replay:   func([]byte, logentry.LSN) error { t.Fatal("interactive takeover must not replay"); return nil },
		},
		Cap: internalcap.MintLoopbackDataTx(),
	}, func(tx *Interactive) (End, error) {
		replaceExecRan = true
		_, replaceExecErr = tx.Execute(step("FENCE TENANT REPLACE $p1", matchingFenceID))
		return Rollback, replaceExecErr
	})
	if !replaceExecRan {
		t.Fatal("interactive FENCE TENANT REPLACE fresh key body did not run")
	}
	wantDiskFullReason(t, "interactive FENCE TENANT REPLACE matching id fresh key Execute",
		replaceExecErr, reasons.DiskFull)
	wantDiskFullReason(t, "interactive FENCE TENANT REPLACE matching id fresh key tx",
		txErr, reasons.DiskFull)
}

// TestDiskFullRejectionRecordsSceneOnce is not parallel, so the delta of the
// process-wide scene count is the one of the request under test.
func TestDiskFullRejectionRecordsSceneOnce(t *testing.T) {
	var full atomic.Bool
	p, _ := startWithDiskFull(t, &full, true)
	if _, err := execCatalog(p, t, nil,
		step("CREATE TABLE t (id INT64, PRIMARY KEY (id))"),
		step("CREATE STREAM s (id INT64)"),
		step("CREATE CONSUMER c ON s"),
	); err != nil {
		t.Fatal(err)
	}
	full.Store(true)

	control := func(sql string) func() error {
		return func() error {
			_, err := p.Control(t.Context(), sql, nil, internalcap.MintLoopbackControl())
			return err
		}
	}
	for _, tc := range []struct {
		name string
		run  func() error
	}{
		{"ExecuteTx", func() error {
			_, err := execData(p, t, tenant.Key{}, fencetoken.Digest{}, nil, step("INSERT INTO t (id) VALUES (1)"))
			return err
		}},
		{"ExecuteCatalogTx", func() error {
			_, err := execCatalog(p, t, nil, step("CREATE TABLE u (id INT64, PRIMARY KEY (id))"))
			return err
		}},
		{"RESUME CONSUMER", control("RESUME CONSUMER c")},
		{"RESUME OUTBOX", control("RESUME OUTBOX")},
		{"Transaction step", func() error {
			return p.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(tx *Interactive) (End, error) {
				_, err := tx.Execute(step("INSERT INTO t (id) VALUES (2)"))
				return Rollback, err
			})
		}},
		{"Transaction idempotency_ttl", func() error {
			return p.Transaction(t.Context(), Begin{
				Key: &InteractiveKey{
					Key:      "scene-long-ttl",
					Hash:     sha256.Sum256([]byte("scene-long-ttl")),
					TTL:      2 * time.Hour,
					Response: func() ([]byte, error) { return []byte("ok"), nil },
					Replay:   func([]byte, logentry.LSN) error { return nil },
				},
				Cap: internalcap.MintLoopbackDataTx(),
			}, func(tx *Interactive) (End, error) {
				_, err := tx.Execute(step("TRUNCATE TABLE t"))
				return Rollback, err
			})
		}},
		{"Transaction commit", func() error {
			full.Store(false)
			return p.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(tx *Interactive) (End, error) {
				if _, err := tx.Execute(step("INSERT INTO t (id) VALUES (3)")); err != nil {
					return Rollback, err
				}
				full.Store(true)
				return Commit, nil
			})
		}},
	} {
		before := testport.SceneCount(testport.DiskFullRejected)
		wantDiskFullReason(t, tc.name, tc.run(), reasons.DiskFull)
		if got := testport.SceneCount(testport.DiskFullRejected) - before; testport.Enabled && got != 1 {
			t.Errorf("%s: disk_full_rejected delta = %d, want 1", tc.name, got)
		}
	}
}

func TestSetPausedDirectionIndependentOfDiskFullClass(t *testing.T) {
	var full atomic.Bool
	p, _ := startWithDiskFull(t, &full, true)
	if _, err := execCatalog(p, t, nil,
		step("CREATE STREAM s (id INT64)"),
		step("CREATE CONSUMER c ON s"),
	); err != nil {
		t.Fatal(err)
	}
	parsed, perr := syntax.Parse("RESUME CONSUMER c")
	if perr != nil {
		t.Fatal(perr.DBError())
	}
	resumeStmt, ok := parsed.Statement.(*syntax.ResumeTarget)
	if !ok {
		t.Fatalf("parsed statement = %T, want *syntax.ResumeTarget", parsed.Statement)
	}
	consumerPaused := func() bool {
		t.Helper()
		v, err := p.storage.View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if cerr := v.Close(); cerr != nil {
				t.Error(cerr)
			}
		}()
		d, _, err := controlTarget(catalog.Get(v.Get), pauseTarget{object: syntax.ControlConsumer, name: resumeStmt.Name, pause: false})
		if err != nil {
			t.Fatal(err)
		}
		return d.(*catalog.Consumer).PausedAt.IsSome()
	}

	// Active consumer with pause=false and DiskFullAdmitClient must stay active (Changed=false, PausedAt=None).
	pauseParsed, perr := syntax.Parse("PAUSE CONSUMER c")
	if perr != nil {
		t.Fatal(perr.DBError())
	}
	pauseOutboxParsed, perr := syntax.Parse("RESUME OUTBOX")
	if perr != nil {
		t.Fatal(perr.DBError())
	}
	full.Store(true)
	res, err := p.setPaused(t.Context(), pauseTarget{object: syntax.ControlConsumer, name: resumeStmt.Name, pause: false}, bind.DiskFullAdmitClient, internalcap.MintLoopbackControl(), parsed)
	if err != nil {
		t.Fatalf("setPaused(pause=false, DiskFullAdmitClient) on active consumer failed: %v", err)
	}
	if res.Changed || consumerPaused() {
		t.Fatalf("setPaused(pause=false, DiskFullAdmitClient) on active consumer = (changed=%v, paused=%v), want (false, false)", res.Changed, consumerPaused())
	}

	// Paused consumer with pause=false and DiskFullAdmitClient resumes it.
	if _, err := p.setPaused(t.Context(), pauseTarget{object: syntax.ControlConsumer, name: resumeStmt.Name, pause: true}, bind.DiskFullAdmitClient, internalcap.MintLoopbackControl(), pauseParsed); err != nil {
		t.Fatal(err)
	}
	if !consumerPaused() {
		t.Fatal("expected consumer to be paused")
	}
	res, err = p.setPaused(t.Context(), pauseTarget{object: syntax.ControlConsumer, name: resumeStmt.Name, pause: false}, bind.DiskFullAdmitClient, internalcap.MintLoopbackControl(), parsed)
	if err != nil {
		t.Fatalf("setPaused(pause=false, DiskFullAdmitClient) on paused consumer failed: %v", err)
	}
	if !res.Changed || consumerPaused() {
		t.Fatalf("setPaused(pause=false, DiskFullAdmitClient) on paused consumer = (changed=%v, paused=%v), want (true, false)", res.Changed, consumerPaused())
	}

	// Active outbox with pause=false and DiskFullAdmitClient must stay active.
	res, err = p.setOutboxPaused(t.Context(), false, bind.DiskFullAdmitClient, internalcap.MintLoopbackControl(), pauseOutboxParsed)
	if err != nil {
		t.Fatalf("setOutboxPaused(pause=false, DiskFullAdmitClient) failed: %v", err)
	}
	if res.Changed {
		t.Fatalf("setOutboxPaused(pause=false, DiskFullAdmitClient) changed=%v, want false", res.Changed)
	}
	v, err := p.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	state, err := catalog.Get(v.Get).ControlState()
	err = errors.Join(err, v.Close())
	if err != nil {
		t.Fatal(err)
	}
	if state.OutboxPaused {
		t.Fatal("setOutboxPaused(pause=false, DiskFullAdmitClient) paused the outbox")
	}
}
