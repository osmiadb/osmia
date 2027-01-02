package queryprocessor

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/admission"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/interactive"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/plancache"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func decodeJSONLines(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var lines []map[string]any
	for line := range strings.Lines(buf.String()) {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("decode audit line %q: %v", line, err)
		}
		lines = append(lines, m)
	}
	return lines
}

func TestCommitCatalogBuildAgainRechecksLiveAuth(t *testing.T) {
	cases := []struct {
		name      string
		mutateSQL string
		want      reasons.Error
	}{
		{
			name:      "revoke_between_retries",
			mutateSQL: "REVOKE INSERT ON TABLE public.r FROM app",
			want:      reasons.PermissionDenied,
		},
		{
			name:      "alter_token_role_between_retries",
			mutateSQL: "ALTER TOKEN tok_app SET role = 'reader'",
			want:      reasons.Unauthenticated,
		},
		{
			name:      "drop_token_between_retries",
			mutateSQL: "DROP TOKEN tok_app",
			want:      reasons.Unauthenticated,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFenceTest(t)
			batch(t, f.l,
				step("CREATE ROLE app"),
				step("CREATE ROLE reader"),
				step("GRANT ANY TENANT ON TENANT TYPE tk_string TO app"),
				step("GRANT INSERT ON TABLE public.r TO app"),
				step("GRANT ANY TENANT ON TENANT TYPE tk_string TO reader"),
				step("GRANT SELECT ON TABLE public.r TO reader"),
			)
			_, appLP := mintNamedToken(t, f.l, "app", "tok_app", 41)
			rTarget, found, err := catalog.Get(lastStateOf(t, f.l).Get).Name(catalog.PublicID, "r")
			if err != nil || !found {
				t.Fatalf("lookup r = (%+v, %t, %v)", rTarget, found, err)
			}
			privs := []idempotency.PrivilegeEntry{
				idempotency.ObjectPrivilege(idempotency.PrivTargetTable, authz.PrivInsert, catalog.PublicID, rTarget.ID),
				idempotency.TenantTypePrivilege(authz.PrivAnyTenant, f.tn.TypeID()),
			}
			tx := beginForTenant(t, f.l, f.tn)
			if err := tx.Put([]byte("row-write"), []byte("1")); err != nil {
				t.Fatal(err)
			}
			ca := &commitAuth{
				principal:    appLP.Principal(),
				tenant:       f.tn,
				isCatalog:    false,
				privileges:   privs,
				nonLifecycle: true,
			}
			calls := 0
			retrySend := func(ctx context.Context, _ commitrequest.Request) (commitrequest.Answer, error) {
				calls++
				if calls > 1 {
					t.Fatalf("send called %d times after %s revoked authorization", calls, tc.mutateSQL)
				}
				batch(t, f.l, step(tc.mutateSQL))
				ver := lastStateOf(t, f.l).CatalogVersion()
				return commitrequest.Answer{Kind: commitrequest.BuildAgain, Catalog: ver}, nil
			}
			_, err = f.l.commitCatalog(t.Context(), tx, retrySend, commitrequest.DiskFullRejectClient, ca, commitEffects{})
			wantReason(t, tc.name, err, tc.want)
			if calls != 1 {
				t.Fatalf("send calls = %d, want 1", calls)
			}
		})
	}
}

func beginForTenant(t testing.TB, l *Processor, tn tenant.Key) *txn.Tx {
	t.Helper()
	s, err := l.snapshot(t.Context(), mustReadLSN(t, l.journal), false)
	if err != nil {
		t.Fatal(err)
	}
	tx := l.newTxWithShared(s, nil, newRequest(t.Context(), tn))
	t.Cleanup(func() {
		if err := tx.Close(); err != nil {
			t.Error(err)
		}
	})
	return tx
}

func lastStateOf(t *testing.T, l *Processor) View {
	t.Helper()
	v, err := l.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cerr := v.Close(); cerr != nil {
			t.Error(cerr)
		}
	})
	return v
}

func TestCommitCatalogBuildAgainRechecksLiveAuthClean(t *testing.T) {
	f := newFenceTest(t)
	batch(t, f.l,
		step("CREATE ROLE app"),
		step("GRANT ANY TENANT ON TENANT TYPE tk_string TO app"),
		step("GRANT INSERT ON TABLE public.r TO app"),
	)
	_, appLP := mintNamedToken(t, f.l, "app", "tok_app", 42)
	rTarget, found, err := catalog.Get(lastStateOf(t, f.l).Get).Name(catalog.PublicID, "r")
	if err != nil || !found {
		t.Fatalf("lookup r = (%+v, %t, %v)", rTarget, found, err)
	}
	privs := []idempotency.PrivilegeEntry{
		idempotency.ObjectPrivilege(idempotency.PrivTargetTable, authz.PrivInsert, catalog.PublicID, rTarget.ID),
		idempotency.TenantTypePrivilege(authz.PrivAnyTenant, f.tn.TypeID()),
	}
	var auditBuf bytes.Buffer
	f.l.logger = logging.New(&auditBuf, slog.LevelError)
	parsed, perr := syntax.Parse("CREATE ROLE audited_role")
	if perr != nil {
		t.Fatal(perr.DBError())
	}
	entry, ok := buildAuditEntry(parsed, tenant.Key{}, opt.None[dberr.Ident]())
	if !ok {
		t.Fatal("expected audit entry for CREATE ROLE")
	}
	tx := beginForTenant(t, f.l, f.tn)
	if err := tx.Put([]byte("row-write"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	ca := &commitAuth{
		principal:    appLP.Principal(),
		tenant:       f.tn,
		isCatalog:    false,
		privileges:   privs,
		nonLifecycle: true,
		audits:       []interactive.AuditEntry{entry},
	}
	calls := 0
	realSend := f.l.adj.Commit
	send := func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
		calls++
		if calls == 1 {
			batch(t, f.l, step("CREATE TABLE other (id INT64, PRIMARY KEY (id))"))
			return commitrequest.Answer{Kind: commitrequest.BuildAgain, Catalog: lastStateOf(t, f.l).CatalogVersion()}, nil
		}
		return realSend(ctx, req)
	}
	cr, err := f.l.commitCatalog(t.Context(), tx, send, commitrequest.DiskFullRejectClient, ca, commitEffects{})
	if err != nil || !cr.committed || calls != 2 {
		t.Fatalf("commitCatalog = (%v, %v, calls=%d), want committed after 2 calls", cr.committed, err, calls)
	}
	lines := decodeJSONLines(t, &auditBuf)
	if len(lines) != 2 || lines[1]["event"] != "audit" || lines[1]["statement"] != "CREATE ROLE audited_role" {
		t.Fatalf("audit lines = %v, want audit line for CREATE ROLE audited_role after retry", lines)
	}
}

func TestLegacyRecordWithoutPrivilegeBitFailsClosedToUnscopedAdmin(t *testing.T) {
	f := newFenceTest(t)
	batch(t, f.l,
		step("CREATE ROLE app"),
		step("GRANT SELECT, INSERT ON TABLE public.r TO app"),
		step("GRANT ANY TENANT ON TENANT TYPE tk_string TO app"),
	)
	_, appLP := mintNamedToken(t, f.l, "app", "tok_app", 51)
	_, adminLP := mintNamedToken(t, f.l, "admin", "tok_admin", 52)
	_, scopedAdminLP := mintNamedToken(t, f.l, "admin", "tok_scoped_admin", 53)
	tokID, hasID := scopedAdminLP.Principal().TokenID().Get()
	tokName, hasName := scopedAdminLP.Principal().TokenName().Get()
	tokGen, hasGen := scopedAdminLP.Principal().TokenGeneration().Get()
	if !hasID || !hasName || !hasGen {
		t.Fatalf("scoped admin token metadata missing: id=%v name=%v gen=%v", hasID, hasName, hasGen)
	}
	cred, err := authz.NewStaticTokenCredential(tokID, tokName, tokGen)
	if err != nil {
		t.Fatal(err)
	}
	scopedPrincipal, err := authz.NewPrincipal(authz.PrincipalSpec{
		Credential: opt.Some(cred),
		Scope:      authz.TenantScope(f.tn),
		Roles:      []authz.RoleName{authz.RoleAdmin()},
	})
	if err != nil {
		t.Fatal(err)
	}
	legacy := idempotency.Record{Kind: idempotency.RecordOfExecuteTx, Privileges: idempotency.LegacyPrivileges()}
	assertDenied := func(label string, out admission.ReplayAuthOutcome, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s returned unexpected error: %v", label, err)
		}
		got := admission.MatchReplayAuth(out, admission.ReplayAuthCases[error]{
			Allowed: func() error { return nil },
			Unauth:  func(e error) error { return e },
			Denied:  func(e error) error { return e },
		})
		wantReason(t, label, got, reasons.PermissionDenied)
	}
	out, err := f.l.auth.checkReplayAuth(t.Context(), appLP.Principal(), f.tn, false, 0, legacy)
	assertDenied("non-admin legacy replay", out, err)
	out, err = f.l.auth.checkReplayAuth(t.Context(), scopedPrincipal, f.tn, false, 0, legacy)
	assertDenied("tenant-scoped admin legacy replay", out, err)
	out, err = f.l.auth.checkReplayAuth(t.Context(), adminLP.Principal(), f.tn, false, 0, legacy)
	if err != nil {
		t.Fatalf("unscoped admin legacy replay err = %v", err)
	}
	if !admission.MatchReplayAuth(out, admission.ReplayAuthCases[bool]{
		Allowed: func() bool { return true },
		Unauth:  func(error) bool { return false },
		Denied:  func(error) bool { return false },
	}) {
		t.Fatalf("unscoped admin legacy replay = %T, want allowed", out)
	}
}

func TestAnyTenantPersistedDeniesLifecycleOnlyReplay(t *testing.T) {
	f := newFenceTest(t)
	batch(t, f.l,
		step("CREATE ROLE app"),
		step("GRANT ANY TENANT ON TENANT TYPE tk_string TO app"),
		step("GRANT INSERT ON TABLE public.r TO app"),
		step("CREATE ROLE fencer"),
		step("GRANT FENCE ON TENANT TYPE tk_string TO fencer"),
		step("GRANT INSERT ON TABLE public.r TO fencer"),
	)
	_, appLP := mintNamedToken(t, f.l, "app", "tok_app", 61)
	_, fencerLP := mintNamedToken(t, f.l, "fencer", "tok_fencer", 62)
	appCap, err := auth.AuthorizeDataTx(appLP, f.tn)
	if err != nil {
		t.Fatal(err)
	}
	fencerCap, err := auth.AuthorizeDataTx(fencerLP, f.tn)
	if err != nil {
		t.Fatal(err)
	}
	key := &Idempotency{
		Key:      "insert-key",
		TTL:      time.Hour,
		Hash:     [sha256.Size]byte{9},
		Response: func() ([]byte, error) { return []byte("ok"), nil },
		Replay:   func([]byte) error { return nil },
	}
	if _, _, err := f.l.ExecuteBatch(t.Context(), Batch{
		Tenant: f.tn,
		Steps:  []Step{step("INSERT INTO r (k) VALUES (1)")},
		Key:    key,
		Auth:   DataBatch(appCap),
	}); err != nil {
		t.Fatal(err)
	}
	// Lifecycle-only caller cannot replay a non-lifecycle INSERT key.
	_, _, err = f.l.ExecuteBatch(t.Context(), Batch{
		Tenant: f.tn,
		Steps:  []Step{step("INSERT INTO r (k) VALUES (1)")},
		Key:    key,
		Auth:   DataBatch(fencerCap),
	})
	wantReason(t, "lifecycle-only replay of INSERT", err, reasons.PermissionDenied)
	// Lifecycle-only caller can commit and replay a FENCE TENANT key.
	ta := testFenceToken(t, 1)
	fenceKey := &Idempotency{
		Key:      "fence-key",
		TTL:      time.Hour,
		Hash:     [sha256.Size]byte{10},
		Response: func() ([]byte, error) { return []byte("fenced"), nil },
		Replay:   func([]byte) error { return nil },
	}
	if _, _, err := f.l.ExecuteBatch(t.Context(), Batch{
		Tenant: f.tn,
		Steps:  []Step{step("FENCE TENANT")},
		Fence:  ta,
		Key:    fenceKey,
		Auth:   DataBatch(fencerCap),
	}); err != nil {
		t.Fatal(err)
	}
	replayed := false
	fenceKey.Replay = func(b []byte) error { replayed = string(b) == "fenced"; return nil }
	if _, _, err := f.l.ExecuteBatch(t.Context(), Batch{
		Tenant: f.tn,
		Steps:  []Step{step("FENCE TENANT")},
		Fence:  ta,
		Key:    fenceKey,
		Auth:   DataBatch(fencerCap),
	}); err != nil || !replayed {
		t.Fatalf("lifecycle-only FENCE replay = (replayed=%v, err=%v), want (true, nil)", replayed, err)
	}
}

type neverWaitStorage struct {
	Storage
	ch chan struct{}
}

func (s neverWaitStorage) Wait(logentry.LSN) <-chan struct{} { return s.ch }

func TestCommitCatalogEmitsAuditWhenAppliedReturnsCanceled(t *testing.T) {
	f := newFenceTest(t)
	var auditBuf bytes.Buffer
	f.l.logger = logging.New(&auditBuf, slog.LevelError)
	parsed, perr := syntax.Parse("CREATE ROLE r_canceled")
	if perr != nil {
		t.Fatal(perr.DBError())
	}
	entry, ok := buildAuditEntry(parsed, tenant.Key{}, opt.None[dberr.Ident]())
	if !ok {
		t.Fatal("expected audit entry")
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	realSend := f.l.adj.Commit
	send := func(sctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
		ans, err := realSend(sctx, req)
		cancel()
		return ans, err
	}
	tx := begin(t, f.l)
	if err := tx.Put([]byte("row-write"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	f.l.storage = neverWaitStorage{Storage: f.l.storage, ch: make(chan struct{})}
	ca := &commitAuth{
		principal: internalcap.MintLoopbackCatalogTx().Principal(),
		isCatalog: true,
		audits:    []interactive.AuditEntry{entry},
	}
	_, err := f.l.commitCatalog(ctx, tx, send, commitrequest.DiskFullRejectClient, ca, commitEffects{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("commitCatalog err = %v, want context.Canceled", err)
	}
	lines := decodeJSONLines(t, &auditBuf)
	if len(lines) != 1 || lines[0]["event"] != "audit" || lines[0]["statement"] != "CREATE ROLE r_canceled" {
		t.Fatalf("audit lines = %v, want 1 audit line emitted despite canceled applied wait", lines)
	}
}

func TestDropOutboxEmitsAggregatedPerShardAuditIncludingPartialFailure(t *testing.T) {
	e := newMultiEnv(t)
	e.ddl(step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"))
	var auditBuf bytes.Buffer
	e.query.logger = logging.New(&auditBuf, slog.LevelError)
	e.router.dropped = []ShardDiscardCount{
		{ShardID: "shard_1", Count: 2},
		{ShardID: "global", Count: 0},
		{ShardID: "shard_1", Count: 3},
		{ShardID: "shard_2", Count: 1},
	}
	e.router.dropErr = errors.New("shard_3 unavailable")
	_, err := e.query.Control(t.Context(), "DROP OUTBOX TO TENANT tk_string 'acme'", nil, internalcap.MintLoopbackControl())
	if err == nil {
		t.Fatal("expected partial failure error from DropOutbox")
	}
	lines := decodeJSONLines(t, &auditBuf)
	if len(lines) != 2 {
		t.Fatalf("got %d audit lines %v, want 2 (one per non-zero shard)", len(lines), lines)
	}
	wantByShard := map[string]float64{"shard_1": 5, "shard_2": 1}
	for _, l := range lines {
		if l["event"] != "audit" || l["category"] != "audit" {
			t.Fatalf("unexpected event line: %v", l)
		}
		if l["tenant_type"] != "public.tk_string" || l["tenant"] != "acme" {
			t.Fatalf("tenant fields = (%v, %v), want (public.tk_string, acme)", l["tenant_type"], l["tenant"])
		}
		if gotStmt, _ := l["statement"].(string); !strings.Contains(gotStmt, "?") || strings.Contains(gotStmt, "acme") {
			t.Fatalf("statement %q must redact tenant literal", gotStmt)
		}
		sid, _ := l["shard_id"].(string)
		if got, _ := l["count"].(float64); got != wantByShard[sid] {
			t.Fatalf("shard %q count = %v, want %v", sid, got, wantByShard[sid])
		}
		delete(wantByShard, sid)
	}
	if len(wantByShard) != 0 {
		t.Fatalf("missing shards in audit output: %v", wantByShard)
	}
}

func TestNonAdminDropSchemaAndPostDropReplay(t *testing.T) {
	f := newFenceTest(t)
	batch(t, f.l,
		step("CREATE SCHEMA s1"),
		step("CREATE SCHEMA s2"),
		step("CREATE TABLE s2.t (id INT64, PRIMARY KEY (id))"),
		step("CREATE ROLE dropper"),
		step("GRANT DROP ON SCHEMA s1 TO dropper"),
		step("GRANT DROP ON SCHEMA s2 TO dropper"),
		step("CREATE ROLE creator"),
		step("GRANT CREATE SCHEMA TO creator"),
	)
	_, dropperLP := mintNamedToken(t, f.l, "dropper", "tok_dropper", 81)
	_, creatorLP := mintNamedToken(t, f.l, "creator", "tok_creator", 82)
	dropperCap, err := auth.AuthorizeCatalogTx(dropperLP)
	if err != nil {
		t.Fatal(err)
	}
	creatorCap, err := auth.AuthorizeCatalogTx(creatorLP)
	if err != nil {
		t.Fatal(err)
	}

	// Non-admin holding only DROP ON SCHEMA s1 can DROP SCHEMA s1.
	key1 := &Idempotency{
		Key:      "drop-s1",
		TTL:      time.Hour,
		Hash:     [sha256.Size]byte{21},
		Response: func() ([]byte, error) { return []byte("dropped-s1"), nil },
		Replay:   func([]byte) error { return nil },
	}
	if _, _, err := f.l.ExecuteBatch(t.Context(), Batch{
		Steps: []Step{step("DROP SCHEMA s1")},
		Key:   key1,
		Auth:  CatalogBatch(dropperCap),
	}); err != nil {
		t.Fatalf("non-admin DROP SCHEMA s1 failed: %v", err)
	}
	// DROP TABLE + DROP SCHEMA in one batch succeeds for DROP-only role.
	if _, _, err := f.l.ExecuteBatch(t.Context(), Batch{
		Steps: []Step{step("DROP TABLE s2.t"), step("DROP SCHEMA s2")},
		Auth:  CatalogBatch(dropperCap),
	}); err != nil {
		t.Fatalf("non-admin DROP TABLE + DROP SCHEMA failed: %v", err)
	}
	// Post-drop replay falls back to CREATE SCHEMA: dropper is denied, creator replays.
	replayed := false
	key1.Replay = func(b []byte) error { replayed = string(b) == "dropped-s1"; return nil }
	_, _, err = f.l.ExecuteBatch(t.Context(), Batch{
		Steps: []Step{step("DROP SCHEMA s1")},
		Key:   key1,
		Auth:  CatalogBatch(dropperCap),
	})
	wantReason(t, "dropper replay after DROP SCHEMA", err, reasons.PermissionDenied)
	if replayed {
		t.Fatal("dropper replayed after DROP SCHEMA without CREATE SCHEMA")
	}
	if _, _, err := f.l.ExecuteBatch(t.Context(), Batch{
		Steps: []Step{step("DROP SCHEMA s1")},
		Key:   key1,
		Auth:  CatalogBatch(creatorCap),
	}); err != nil || !replayed {
		t.Fatalf("creator replay after DROP SCHEMA = (replayed=%v, err=%v), want (true, nil)", replayed, err)
	}
}

type gatedWaitStorage struct {
	Storage
	ch chan struct{}
}

func (s gatedWaitStorage) Wait(logentry.LSN) <-chan struct{} { return s.ch }

func TestCommitCatalogEmitsAuditOnUnknownThatApplies(t *testing.T) {
	f := newFenceTest(t)
	var auditBuf bytes.Buffer
	f.l.logger = logging.New(&auditBuf, slog.LevelError)
	parsed, perr := syntax.Parse("CREATE ROLE r_unknown_applied")
	if perr != nil {
		t.Fatal(perr.DBError())
	}
	entry, ok := buildAuditEntry(parsed, tenant.Key{}, opt.None[dberr.Ident]())
	if !ok {
		t.Fatal("expected audit entry")
	}
	tx := begin(t, f.l)
	if err := tx.Put([]byte("row-write"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	applyCh := make(chan struct{})
	f.l.storage = gatedWaitStorage{Storage: f.l.storage, ch: applyCh}
	var appliedLSN logentry.LSN
	realSend := f.l.adj.Commit
	send := func(sctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
		ans, err := realSend(sctx, req)
		if err != nil {
			return ans, err
		}
		appliedLSN = ans.Ticket.LSN()
		// Simulate client cancellation inside Adjudicator.awaitEntry:
		// entry is committed (ticket non-zero) while caller receives Unknown.
		f.l.adj.Release(ans.Ticket)
		return commitrequest.Answer{
			Kind:   commitrequest.Unknown,
			LSN:    ans.LSN,
			Ticket: ans.Ticket,
			Err:    context.Canceled,
		}, nil
	}
	ca := &commitAuth{
		principal: internalcap.MintLoopbackCatalogTx().Principal(),
		isCatalog: true,
		audits:    []interactive.AuditEntry{entry},
	}
	_, err := f.l.commitCatalog(t.Context(), tx, send, commitrequest.DiskFullRejectClient, ca, commitEffects{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("commitCatalog err = %v, want context.Canceled", err)
	}
	if auditBuf.Len() != 0 {
		t.Fatalf("audit emitted before apply confirmation: %q", auditBuf.String())
	}
	// A later apply confirmation flushes the pending audit exactly once.
	close(applyCh)
	f.l.pendingAudits.Flush(appliedLSN)
	f.l.pendingAudits.Flush(appliedLSN)
	lines := decodeJSONLines(t, &auditBuf)
	if len(lines) != 1 || lines[0]["event"] != "audit" || lines[0]["statement"] != "CREATE ROLE r_unknown_applied" {
		t.Fatalf("audit lines = %v, want 1 audit line for CREATE ROLE r_unknown_applied", lines)
	}
	// A pending entry whose Adjudicator stopped before apply is discarded.
	stopped := make(chan struct{})
	emittedAfterStop := false
	f.l.pendingAudits.Add(appliedLSN+1, stopped, func(applied bool) {
		if applied {
			emittedAfterStop = true
		}
	})
	close(stopped)
	f.l.pendingAudits.Flush(appliedLSN + 1)
	if emittedAfterStop {
		t.Fatal("pending audit emitted after term stopped")
	}
}

func TestInteractiveFencedTakeoverAndPostUnfenceZeroStepPrecedence(t *testing.T) {
	f := newFenceTest(t)
	batch(t, f.l,
		step("CREATE ROLE writer"),
		step("GRANT ANY TENANT ON TENANT TYPE tk_string TO writer"),
		step("GRANT FENCE ON TENANT TYPE tk_string TO writer"),
		step("GRANT INSERT ON TABLE public.r TO writer"),
		step("CREATE ROLE other"),
		step("GRANT ANY TENANT ON TENANT TYPE tk_string TO other"),
		step("CREATE TABLE public.other_tbl (tn tk_string, id INT64, PRIMARY KEY (tn, id)) TENANT KEY (tn)"),
		step("GRANT INSERT ON TABLE public.other_tbl TO other"),
	)
	_, writerLP := mintNamedToken(t, f.l, "writer", "tok_writer", 85)
	_, otherLP := mintNamedToken(t, f.l, "other", "tok_other", 86)
	writerCap, err := auth.AuthorizeDataTx(writerLP, f.tn)
	if err != nil {
		t.Fatal(err)
	}
	otherCap, err := auth.AuthorizeDataTx(otherLP, f.tn)
	if err != nil {
		t.Fatal(err)
	}
	ta := testFenceToken(t, 1)
	tb := testFenceToken(t, 2)

	// Path 1: tenant fenced with ta; valid recorded key owned by writer;
	// unauthorized other probe returns probe's error, authorized other probe
	// returns TENANT_FENCED before recorded-key PERMISSION_DENIED.
	kFenced := &Idempotency{
		Key:      "k-itx-fenced",
		TTL:      time.Hour,
		Hash:     [sha256.Size]byte{31},
		Response: func() ([]byte, error) { return []byte("ok"), nil },
		Replay:   func([]byte) error { return nil },
	}
	if _, _, err := f.l.ExecuteBatch(t.Context(), Batch{
		Tenant: f.tn,
		Steps:  []Step{step("FENCE TENANT"), step("INSERT INTO r (k) VALUES (1)")},
		Fence:  ta,
		Key:    kFenced,
		Auth:   DataBatch(writerCap),
	}); err != nil {
		t.Fatalf("seed fenced key: %v", err)
	}
	// Unauthorized probe on fenced takeover Step 0 returns the probe's own
	// authorization error before the recorded-key denial or TENANT_FENCED.
	err = f.l.Transaction(t.Context(), Begin{
		Tenant: f.tn,
		Fence:  tb,
		Cap:    otherCap,
		Key: &InteractiveKey{
			Key:      "k-itx-fenced",
			TTL:      time.Hour,
			Hash:     [sha256.Size]byte{32},
			Response: func() ([]byte, error) { return nil, nil },
			Replay:   func([]byte, logentry.LSN) error { return nil },
		},
	}, func(it *Interactive) (End, error) {
		_, serr := it.Execute(step("DELETE FROM other_tbl WHERE id = 1"))
		return Rollback, serr
	})
	wantReason(t, "fenced takeover step 0 unauthorized probe", err, reasons.PermissionDenied)
	if !strings.Contains(err.Error(), "public.other_tbl") {
		t.Fatalf("unauthorized probe error = %q, want probe error naming public.other_tbl", err.Error())
	}

	err = f.l.Transaction(t.Context(), Begin{
		Tenant: f.tn,
		Fence:  tb,
		Cap:    otherCap,
		Key: &InteractiveKey{
			Key:      "k-itx-fenced",
			TTL:      time.Hour,
			Hash:     [sha256.Size]byte{32},
			Response: func() ([]byte, error) { return nil, nil },
			Replay:   func([]byte, logentry.LSN) error { return nil },
		},
	}, func(it *Interactive) (End, error) {
		_, serr := it.Execute(step("INSERT INTO other_tbl (id) VALUES (1)"))
		return Rollback, serr
	})
	wantReason(t, "fenced takeover step 0 fence beats denied recorded key", err, reasons.TenantFenced)

	// Path 2: post-UNFENCE non-matching token with denied recorded key;
	// 0-step BeginTx -> CommitTx returns TENANT_FENCED before recorded-key PERMISSION_DENIED.
	if _, _, err := f.l.ExecuteBatch(t.Context(), Batch{
		Tenant: f.tn,
		Steps:  []Step{step("UNFENCE TENANT")},
		Fence:  ta,
		Auth:   DataBatch(writerCap),
	}); err != nil {
		t.Fatalf("unfence: %v", err)
	}
	err = f.l.Transaction(t.Context(), Begin{
		Tenant: f.tn,
		Fence:  ta,
		Cap:    otherCap,
		Key: &InteractiveKey{
			Key:      "k-itx-fenced",
			TTL:      time.Hour,
			Hash:     [sha256.Size]byte{31},
			Response: func() ([]byte, error) { return nil, nil },
			Replay:   func([]byte, logentry.LSN) error { return nil },
		},
	}, func(*Interactive) (End, error) {
		return Commit, nil
	})
	wantReason(t, "post-UNFENCE 0-step commit fence beats denied recorded key", err, reasons.TenantFenced)
}

func TestLoopbackFenceBatchPersistsFencePrivilege(t *testing.T) {
	f := newFenceTest(t)
	ta := testFenceToken(t, 3)
	key := &Idempotency{
		Key:      "loopback-fence",
		TTL:      time.Hour,
		Hash:     [sha256.Size]byte{41},
		Response: func() ([]byte, error) { return []byte("fenced"), nil },
		Replay:   func([]byte) error { return nil },
	}
	if _, _, err := f.l.ExecuteBatch(t.Context(), Batch{
		Tenant: f.tn,
		Steps:  []Step{step("FENCE TENANT")},
		Fence:  ta,
		Key:    key,
		Auth:   DataBatch(internalcap.MintLoopbackDataTx()),
	}); err != nil {
		t.Fatalf("loopback FENCE TENANT: %v", err)
	}
	rk, err := idempotency.RecordKey(f.tn, "loopback-fence")
	if err != nil {
		t.Fatal(err)
	}
	val, found, err := lastStateOf(t, f.l).Get(rk)
	if err != nil || !found {
		t.Fatalf("record lookup = (found=%v, err=%v)", found, err)
	}
	rec, err := idempotency.DecodeRecord(val)
	if err != nil {
		t.Fatal(err)
	}
	privs, recorded := rec.Privileges.Get()
	if !recorded || len(privs) == 0 {
		t.Fatalf("loopback FENCE TENANT persisted Privileges = (recorded=%v, entries=%v), want FENCE entry", recorded, privs)
	}
	hasFence := false
	for _, pe := range privs {
		pe.Match(idempotency.PrivilegeTargetCases[struct{}]{
			Admin:    func() struct{} { return struct{}{} },
			Instance: func(authz.Privilege) struct{} { return struct{}{} },
			Schema:   func(authz.Privilege, ids.ObjectID) struct{} { return struct{}{} },
			TenantType: func(p authz.Privilege, tt ids.TenantTypeID) struct{} {
				if p == authz.PrivFence && tt == f.tn.TypeID() {
					hasFence = true
				}
				return struct{}{}
			},
			Object: func(idempotency.PrivilegeTargetKind, authz.Privilege, ids.ObjectID, ids.ObjectID) struct{} {
				return struct{}{}
			},
			SystemView: func(systemviews.View) struct{} { return struct{}{} },
		})
	}
	if !hasFence {
		t.Fatalf("loopback FENCE TENANT record missing TenantType(FENCE, %d): %+v", f.tn.TypeID(), privs)
	}
}

func TestAuditRoleNamesDirectLiveForCommitAndDropOutbox(t *testing.T) {
	e := newMultiEnv(t)
	e.ddl(
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE ROLE base_role"),
		step("CREATE ROLE app_role"),
		step("GRANT base_role TO app_role"),
		step("GRANT ANY TENANT ON TENANT TYPE tk_string TO base_role"),
		step("GRANT PURGE ON TENANT TYPE tk_string TO base_role"),
		step("GRANT CREATE SCHEMA TO base_role"),
	)
	_, appLP := mintNamedToken(t, e.query, "app_role", "tok_app", 91)
	catCap, err := auth.AuthorizeCatalogTx(appLP)
	if err != nil {
		t.Fatal(err)
	}
	ctrlCap, err := auth.AuthorizeControl(appLP)
	if err != nil {
		t.Fatal(err)
	}
	var auditBuf bytes.Buffer
	e.query.logger = logging.New(&auditBuf, slog.LevelError)
	if _, _, err := e.query.ExecuteBatch(t.Context(), Batch{
		Steps: []Step{step("CREATE SCHEMA direct_role_s")},
		Auth:  CatalogBatch(catCap),
	}); err != nil {
		t.Fatalf("ExecuteBatch CREATE SCHEMA: %v", err)
	}
	e.router.dropped = []ShardDiscardCount{{ShardID: "shard_1", Count: 2}}
	e.router.dropErr = nil
	if _, err := e.query.Control(t.Context(), "DROP OUTBOX TO TENANT tk_string 'acme'", nil, ctrlCap); err != nil {
		t.Fatalf("Control DROP OUTBOX: %v", err)
	}
	lines := decodeJSONLines(t, &auditBuf)
	if len(lines) != 2 {
		t.Fatalf("got %d audit lines %v, want 2 (commit + DROP OUTBOX)", len(lines), lines)
	}
	for i, l := range lines {
		roles, ok := l["role_names"].([]any)
		if !ok || len(roles) != 1 || roles[0] != "app_role" {
			t.Fatalf("audit line %d role_names = %#v, want [\"app_role\"]", i, l["role_names"])
		}
	}
}

func TestStartRequiresPendingAudits(t *testing.T) {
	f := newFenceTest(t)
	_, err := Start(t.Context(), Config{
		Storage:       f.l.storage,
		Journal:       f.l.journal,
		Adjudicator:   f.l.adj,
		Clock:         &fixedClock{now: t0},
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(t0) },
	})
	if err == nil || !strings.Contains(err.Error(), "PendingAudits") {
		t.Fatalf("Start with nil PendingAudits err = %v, want error naming PendingAudits", err)
	}
}

func seedEventDescriptor(t *testing.T, p *Processor, evID ids.ObjectID, name string) {
	t.Helper()
	ev := catalog.NewEvent(evID)
	ev.MaxColumnID = 1
	ev.Columns = []catalog.Column{{ID: 1, Name: "amount", Type: types.Of(types.Int64), Stage: catalog.StagePublic}}
	rawDesc, err := catalog.EncodeDescriptor(ev)
	if err != nil {
		t.Fatal(err)
	}
	rawName, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindEvent, ID: evID})
	if err != nil {
		t.Fatal(err)
	}
	tx := begin(t, p)
	if err := tx.Put(catalog.DescriptorKey(evID), rawDesc); err != nil {
		t.Fatal(err)
	}
	if err := tx.Put(catalog.NameKey(catalog.PublicID, name), rawName); err != nil {
		t.Fatal(err)
	}
	ca := &commitAuth{
		principal: internalcap.MintLoopbackCatalogTx().Principal(),
		isCatalog: true,
	}
	if _, err := p.commitCatalog(t.Context(), tx, p.adj.Commit, commitrequest.DiskFullRejectClient, ca, commitEffects{}); err != nil {
		t.Fatalf("seedEventDescriptor(%s): %v", name, err)
	}
}

func setEventSelectGrant(t *testing.T, p *Processor, roleName, schemaName, eventName string, grant bool) {
	t.Helper()
	role, err := authz.ParseRoleName(roleName)
	if err != nil {
		t.Fatal(err)
	}
	sn, err := types.ParseName("schema", schemaName)
	if err != nil {
		t.Fatal(err)
	}
	en, err := types.ParseName("event", eventName)
	if err != nil {
		t.Fatal(err)
	}
	rec := catalog.GrantRecord{
		Role:      role,
		Privilege: authz.PrivSelect,
		Target:    catalog.EventGrantTarget(sn, en),
	}
	key, err := catalog.GrantKey(rec)
	if err != nil {
		t.Fatal(err)
	}
	tx := begin(t, p)
	if grant {
		val, err := catalog.EncodeGrantRecord(rec)
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Put(key, val); err != nil {
			t.Fatal(err)
		}
	} else {
		if err := tx.Delete(key); err != nil {
			t.Fatal(err)
		}
	}
	ca := &commitAuth{
		principal: internalcap.MintLoopbackCatalogTx().Principal(),
		isCatalog: true,
	}
	if _, err := p.commitCatalog(t.Context(), tx, p.adj.Commit, commitrequest.DiskFullRejectClient, ca, commitEffects{}); err != nil {
		t.Fatalf("setEventSelectGrant(%s, %s.%s, %v): %v", roleName, schemaName, eventName, grant, err)
	}
}

func TestPrivTargetEventReplayRoundTrip(t *testing.T) {
	f := newFenceTest(t)
	const evID ids.ObjectID = 900
	seedEventDescriptor(t, f.l, evID, "audit_ev")
	batch(t, f.l, step("CREATE ROLE ev_reader"))
	setEventSelectGrant(t, f.l, "ev_reader", catalog.PublicName, "audit_ev", true)
	_, lp := mintNamedToken(t, f.l, "ev_reader", "tok_ev", 95)
	pubName, err := types.ParseName("schema", catalog.PublicName)
	if err != nil {
		t.Fatal(err)
	}
	evName, err := types.ParseName("event", "audit_ev")
	if err != nil {
		t.Fatal(err)
	}
	bound := &plancache.Bound{
		Privileges: []authz.RequiredPrivilege{{
			Privilege: authz.PrivSelect,
			Target:    authz.EventTarget(pubName, evName),
		}},
	}
	entries, _, err := resolvePrivilegeEntries(catalog.Get(lastStateOf(t, f.l).Get), tenant.Key{}, false, bound, statements.Select)
	if err != nil {
		t.Fatalf("resolvePrivilegeEntries(Event): %v", err)
	}
	if len(entries) != 1 || !entries[0].Valid() {
		t.Fatalf("entries = %+v, want 1 valid PrivTargetEvent entry", entries)
	}
	if _, err := idempotency.EncodePrivileges(entries); err != nil {
		t.Fatalf("EncodePrivileges: %v", err)
	}
	var gotKind idempotency.PrivilegeTargetKind
	var gotObj ids.ObjectID
	entries[0].Match(idempotency.PrivilegeTargetCases[struct{}]{
		Admin:      func() struct{} { return struct{}{} },
		Instance:   func(authz.Privilege) struct{} { return struct{}{} },
		Schema:     func(authz.Privilege, ids.ObjectID) struct{} { return struct{}{} },
		TenantType: func(authz.Privilege, ids.TenantTypeID) struct{} { return struct{}{} },
		Object: func(k idempotency.PrivilegeTargetKind, _ authz.Privilege, _, oid ids.ObjectID) struct{} {
			gotKind, gotObj = k, oid
			return struct{}{}
		},
		SystemView: func(systemviews.View) struct{} { return struct{}{} },
	})
	if gotKind != idempotency.PrivTargetEvent || gotObj != evID {
		t.Fatalf("resolved privilege entry = (kind=%v, obj=%d), want (PrivTargetEvent, %d)", gotKind, gotObj, evID)
	}
	decoded := idempotency.Record{Kind: idempotency.RecordOfExecuteTx, Privileges: idempotency.RecordedPrivileges(entries)}
	check := func() error {
		out, err := f.l.auth.checkReplayAuth(t.Context(), lp.Principal(), tenant.Key{}, false, 0, decoded)
		if err != nil {
			return err
		}
		return admission.MatchReplayAuth(out, admission.ReplayAuthCases[error]{
			Allowed: func() error { return nil },
			Unauth:  func(e error) error { return e },
			Denied:  func(e error) error { return e },
		})
	}
	if err := check(); err != nil {
		t.Fatalf("checkReplayAuth before revoke failed: %v", err)
	}
	setEventSelectGrant(t, f.l, "ev_reader", catalog.PublicName, "audit_ev", false)
	wantReason(t, "checkReplayAuth after revoke", check(), reasons.PermissionDenied)
	setEventSelectGrant(t, f.l, "ev_reader", catalog.PublicName, "audit_ev", true)
	if err := check(); err != nil {
		t.Fatalf("checkReplayAuth after re-grant failed: %v", err)
	}
}

func TestCommitCatalogUnknownAfterTermStopEmitsZeroAudits(t *testing.T) {
	f := newFenceTest(t)
	var auditBuf bytes.Buffer
	f.l.logger = logging.New(&auditBuf, slog.LevelError)
	ps, perr := syntax.Parse("CREATE ROLE r_lost_entry")
	if perr != nil {
		t.Fatal(perr.DBError())
	}
	entry, ok := buildAuditEntry(ps, tenant.Key{}, opt.None[dberr.Ident]())
	if !ok {
		t.Fatal("buildAuditEntry returned ok=false")
	}
	tx := begin(t, f.l)
	if err := tx.Put([]byte("row-lost"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	// Wait(lsn) is already closed (simulating LSN reuse by a later term), while
	// StopWaiting closes p.adj.Stopped() before commitCatalog handles Unknown.
	applyCh := make(chan struct{})
	close(applyCh)
	f.l.storage = gatedWaitStorage{Storage: f.l.storage, ch: applyCh}
	realAdj := f.l.adj.(*testAdjudicator)
	send := func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
		realAdj.StopWaiting()
		return commitrequest.Answer{
			Kind:   commitrequest.Unknown,
			LSN:    42,
			Ticket: logentry.NewTicket(1, 42),
			Err:    context.Canceled,
		}, nil
	}
	ca := &commitAuth{
		principal: internalcap.MintLoopbackCatalogTx().Principal(),
		isCatalog: true,
		audits:    []interactive.AuditEntry{entry},
	}
	_, err := f.l.commitCatalog(t.Context(), tx, send, commitrequest.DiskFullRejectClient, ca, commitEffects{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("commitCatalog err = %v, want context.Canceled", err)
	}
	if auditBuf.Len() != 0 {
		t.Fatalf("commitCatalog falsely emitted audit after StopWaiting with closed Wait(lsn): %s", auditBuf.String())
	}
}

type rotatingTermWaiter struct {
	Adjudicator
	mu      sync.Mutex
	stopped map[logentry.Term]chan struct{}
	current logentry.Term
}

func (w *rotatingTermWaiter) Stopped() <-chan struct{} {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.stopped[w.current]
}

func (w *rotatingTermWaiter) StoppedFor(term logentry.Term) <-chan struct{} {
	w.mu.Lock()
	defer w.mu.Unlock()
	ch, ok := w.stopped[term]
	if !ok {
		closed := make(chan struct{})
		close(closed)
		return closed
	}
	return ch
}

func TestCommitCatalogUnknownTermRotationEmitsZeroAudits(t *testing.T) {
	f := newFenceTest(t)
	var auditBuf bytes.Buffer
	f.l.logger = logging.New(&auditBuf, slog.LevelError)
	ps, perr := syntax.Parse("CREATE ROLE r_lost_term1")
	if perr != nil {
		t.Fatal(perr.DBError())
	}
	entry, ok := buildAuditEntry(ps, tenant.Key{}, opt.None[dberr.Ident]())
	if !ok {
		t.Fatal("buildAuditEntry returned ok=false")
	}
	tx := begin(t, f.l)
	if err := tx.Put([]byte("row-term1-lost"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	term1Ch := make(chan struct{})
	term2Ch := make(chan struct{})
	rot := &rotatingTermWaiter{
		Adjudicator: f.l.adj,
		stopped: map[logentry.Term]chan struct{}{
			1: term1Ch,
			2: term2Ch,
		},
		current: 1,
	}
	f.l.adj = rot
	send := func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
		// Term 1 ends, Term 2 starts (with an open Stopped() channel), and
		// Term 2 flushes the same LSN before commitCatalog registers the
		// deferred audit for Term 1's ticket.
		close(term1Ch)
		f.l.pendingAudits.Discard()
		rot.mu.Lock()
		rot.current = 2
		rot.mu.Unlock()
		f.l.pendingAudits.Flush(42)
		return commitrequest.Answer{
			Kind:   commitrequest.Unknown,
			LSN:    42,
			Ticket: logentry.NewTicket(1, 42),
			Err:    context.Canceled,
		}, nil
	}
	ca := &commitAuth{
		principal: internalcap.MintLoopbackCatalogTx().Principal(),
		isCatalog: true,
		audits:    []interactive.AuditEntry{entry},
	}
	_, err := f.l.commitCatalog(t.Context(), tx, send, commitrequest.DiskFullRejectClient, ca, commitEffects{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("commitCatalog err = %v, want context.Canceled", err)
	}
	if auditBuf.Len() != 0 {
		t.Fatalf("commitCatalog falsely emitted audit for Term 1 after Term 2 rotated and flushed LSN 42: %s", auditBuf.String())
	}
}

func TestInteractiveUnfencedNonMatchingTokenPrecedence(t *testing.T) {
	f := newFenceTest(t)
	batch(t, f.l,
		step("CREATE ROLE writer"),
		step("GRANT ANY TENANT ON TENANT TYPE tk_string TO writer"),
		step("GRANT FENCE ON TENANT TYPE tk_string TO writer"),
		step("GRANT INSERT ON TABLE public.r TO writer"),
		step("CREATE ROLE other"),
		step("GRANT ANY TENANT ON TENANT TYPE tk_string TO other"),
		step("CREATE TABLE public.other_tbl (tn tk_string, id INT64, PRIMARY KEY (tn, id)) TENANT KEY (tn)"),
		step("GRANT INSERT ON TABLE public.other_tbl TO other"),
	)
	_, writerLP := mintNamedToken(t, f.l, "writer", "tok_writer_u", 95)
	_, otherLP := mintNamedToken(t, f.l, "other", "tok_other_u", 96)
	writerCap, err := auth.AuthorizeDataTx(writerLP, f.tn)
	if err != nil {
		t.Fatal(err)
	}
	otherCap, err := auth.AuthorizeDataTx(otherLP, f.tn)
	if err != nil {
		t.Fatal(err)
	}
	ta := testFenceToken(t, 11)
	tb := testFenceToken(t, 12)

	// Seed a key while fenced with ta, then UNFENCE so the tenant is unfenced
	// while the recorded key remains fenced with ta (so !r.FencedBy(tb)).
	k := &Idempotency{
		Key:      "k-itx-unfenced-mismatch",
		TTL:      time.Hour,
		Hash:     [sha256.Size]byte{61},
		Response: func() ([]byte, error) { return []byte("first"), nil },
		Replay:   func([]byte) error { return nil },
	}
	if _, _, err := f.l.ExecuteBatch(t.Context(), Batch{
		Tenant: f.tn,
		Steps:  []Step{step("FENCE TENANT"), step("INSERT INTO r (k) VALUES (1)")},
		Fence:  ta,
		Key:    k,
		Auth:   DataBatch(writerCap),
	}); err != nil {
		t.Fatalf("seed fenced key: %v", err)
	}
	if _, _, err := f.l.ExecuteBatch(t.Context(), Batch{
		Tenant: f.tn,
		Steps:  []Step{step("UNFENCE TENANT")},
		Fence:  ta,
		Auth:   DataBatch(writerCap),
	}); err != nil {
		t.Fatalf("unfence: %v", err)
	}
	mkKey := func() *InteractiveKey {
		return &InteractiveKey{
			Key:      "k-itx-unfenced-mismatch",
			TTL:      time.Hour,
			Hash:     [sha256.Size]byte{62},
			Response: func() ([]byte, error) { return []byte("second"), nil },
			Replay:   func([]byte, logentry.LSN) error { return nil },
		}
	}

	// (a) Unauthorized Step 0 probe returns probe's PERMISSION_DENIED (NOT TENANT_FENCED).
	err = f.l.Transaction(t.Context(), Begin{Tenant: f.tn, Fence: tb, Cap: otherCap, Key: mkKey()}, func(it *Interactive) (End, error) {
		_, serr := it.Execute(step("DELETE FROM other_tbl WHERE id = 1"))
		return Rollback, serr
	})
	wantReason(t, "unfenced non-matching token unauthorized step 0", err, reasons.PermissionDenied)
	if !strings.Contains(err.Error(), "public.other_tbl") {
		t.Fatalf("step 0 error = %q, want public.other_tbl", err.Error())
	}

	// (b) Unauthorized 0-step CommitTx returns TENANT_FENCED before recorded-key PERMISSION_DENIED.
	err = f.l.Transaction(t.Context(), Begin{Tenant: f.tn, Fence: tb, Cap: otherCap, Key: mkKey()}, func(*Interactive) (End, error) {
		return Commit, nil
	})
	wantReason(t, "unfenced non-matching token 0-step commit", err, reasons.TenantFenced)

	// (c) Dropped token with non-matching fence_token fails at BeginTx with UNAUTHENTICATED.
	batch(t, f.l, step("DROP TOKEN tok_other_u"))
	callbackRan := false
	err = f.l.Transaction(t.Context(), Begin{Tenant: f.tn, Fence: tb, Cap: otherCap, Key: mkKey()}, func(*Interactive) (End, error) {
		callbackRan = true
		return Commit, nil
	})
	wantReason(t, "unfenced non-matching token dropped token", err, reasons.Unauthenticated)
	if callbackRan {
		t.Fatal("session callback ran for dropped token with non-matching fence_token")
	}
}

func TestInteractiveZeroStepCommitAfterTakeoverPreservesRecord(t *testing.T) {
	f := newFenceTest(t)
	batch(t, f.l,
		step("CREATE ROLE writer"),
		step("GRANT ANY TENANT ON TENANT TYPE tk_string TO writer"),
		step("GRANT FENCE ON TENANT TYPE tk_string TO writer"),
		step("GRANT INSERT ON TABLE public.r TO writer"),
	)
	_, writerLP := mintNamedToken(t, f.l, "writer", "tok_writer_to", 97)
	writerCap, err := auth.AuthorizeDataTx(writerLP, f.tn)
	if err != nil {
		t.Fatal(err)
	}
	ta := testFenceToken(t, 21)
	firstHash := [sha256.Size]byte{71}
	secondHash := [sha256.Size]byte{72}
	if _, _, err := f.l.ExecuteBatch(t.Context(), Batch{
		Tenant: f.tn,
		Steps:  []Step{step("FENCE TENANT"), step("INSERT INTO r (k) VALUES (1)")},
		Fence:  ta,
		Key: &Idempotency{
			Key:      "k-itx-takeover-zero",
			TTL:      time.Hour,
			Hash:     firstHash,
			Response: func() ([]byte, error) { return []byte("first"), nil },
			Replay:   func([]byte) error { return nil },
		},
		Auth: DataBatch(writerCap),
	}); err != nil {
		t.Fatalf("seed fenced key: %v", err)
	}

	// Begin with empty fence token while tenant is fenced -> admitTakeOver.
	// Another request unfences before the 0-step commit so checkFence passes.
	err = f.l.Transaction(t.Context(), Begin{
		Tenant: f.tn,
		Fence:  fencetoken.Digest{},
		Cap:    writerCap,
		Key: &InteractiveKey{
			Key:      "k-itx-takeover-zero",
			TTL:      time.Hour,
			Hash:     secondHash,
			Response: func() ([]byte, error) { return []byte("SECOND"), nil },
			Replay:   func([]byte, logentry.LSN) error { return nil },
		},
	}, func(*Interactive) (End, error) {
		if _, _, uerr := f.l.ExecuteBatch(t.Context(), Batch{
			Tenant: f.tn,
			Steps:  []Step{step("UNFENCE TENANT")},
			Fence:  ta,
			Auth:   DataBatch(writerCap),
		}); uerr != nil {
			return Rollback, uerr
		}
		return Commit, nil
	})
	wantReason(t, "0-step commit after takeover", err, reasons.IdempotencyKeyReused)

	rk, err := idempotency.RecordKey(f.tn, "k-itx-takeover-zero")
	if err != nil {
		t.Fatal(err)
	}
	val, found, err := lastStateOf(t, f.l).Get(rk)
	if err != nil || !found {
		t.Fatalf("record lookup = (found=%v, err=%v)", found, err)
	}
	rec, err := idempotency.DecodeRecord(val)
	if err != nil {
		t.Fatal(err)
	}
	if string(rec.Response) != "first" || rec.Hash != firstHash {
		t.Fatalf("stored record overwritten: response=%q hash=%x, want %q / %x", rec.Response, rec.Hash, "first", firstHash)
	}
}

func TestTenantScopeReplayOfPrivAnyTenantRegression(t *testing.T) {
	f := newFenceTest(t)
	otherTn, err := tkString(f.l, "other")
	if err != nil {
		t.Fatal(err)
	}
	batch(t, f.l,
		step("CREATE ROLE writer"),
		step("GRANT ANY TENANT ON TENANT TYPE tk_string TO writer"),
		step("GRANT INSERT ON TABLE public.r TO writer"),
		step("CREATE ROLE tenant_writer"),
		step("GRANT INSERT ON TABLE public.r TO tenant_writer"),
		step("CREATE ROLE tenant_reader"),
		step("GRANT SELECT ON TABLE public.r TO tenant_reader"),
		step("CREATE TOKEN ISSUER idp FOR 'https://idp.example' SET jwks_url = 'https://idp.example/jwks', audience = 'osmia', roles = ARRAY['tenant_writer', 'tenant_reader'], tenant_type = 'tk_string', tenant_claim = 'tn'"),
	)
	_, unboundLP := mintNamedToken(t, f.l, "writer", "tok_unbound_writer", 99)
	unboundCap, err := auth.AuthorizeDataTx(unboundLP, f.tn)
	if err != nil {
		t.Fatal(err)
	}
	// Record an ExecuteTx key under an unbound credential carrying PrivAnyTenant + PrivInsert on public.r.
	key := &Idempotency{
		Key:      "k-0x05-cross-cred",
		TTL:      time.Hour,
		Hash:     [sha256.Size]byte{88},
		Response: func() ([]byte, error) { return []byte("inserted"), nil },
		Replay:   func([]byte) error { return nil },
	}
	if _, _, err := f.l.ExecuteBatch(t.Context(), Batch{
		Tenant: f.tn,
		Steps:  []Step{step("INSERT INTO r (k) VALUES (1)")},
		Key:    key,
		Auth:   DataBatch(unboundCap),
	}); err != nil {
		t.Fatalf("seed ExecuteBatch: %v", err)
	}
	// Look up persisted issuer ID for a live JWT principal.
	cv, err := f.l.confirmedSnapshot(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	authSnap, err := cv.Catalog().Auth(cv.Scan)
	if cerr := cv.Close(); cerr != nil {
		t.Fatal(cerr)
	}
	if err != nil {
		t.Fatal(err)
	}
	issList := authSnap.IssuersByClaim("https://idp.example")
	if len(issList) != 1 {
		t.Fatalf("expected 1 issuer, got %d", len(issList))
	}
	iss := issList[0]
	makeJWT := func(roleName string, boundTn tenant.Key, subject string) authz.Principal {
		t.Helper()
		sub, serr := authz.ParseSubject(subject)
		if serr != nil {
			t.Fatal(serr)
		}
		rn, rerr := authz.ParseRoleName(roleName)
		if rerr != nil {
			t.Fatal(rerr)
		}
		cred, cerr := authz.NewJWTCredential(iss.ID, iss.Name, iss.Generation, sub)
		if cerr != nil {
			t.Fatal(cerr)
		}
		p, perr := authz.NewPrincipal(authz.PrincipalSpec{
			Credential: opt.Some(cred),
			Scope:      authz.TenantScope(boundTn),
			Roles:      []authz.RoleName{rn},
			ExpiresAt:  opt.Some(t0.Add(time.Hour)),
		})
		if perr != nil {
			t.Fatal(perr)
		}
		return p
	}
	rk, err := idempotency.RecordKey(f.tn, "k-0x05-cross-cred")
	if err != nil {
		t.Fatal(err)
	}
	rawRec, found, err := lastStateOf(t, f.l).Get(rk)
	if err != nil || !found {
		t.Fatalf("record lookup = (found=%v, err=%v)", found, err)
	}
	rec, err := idempotency.DecodeRecord(rawRec)
	if err != nil {
		t.Fatal(err)
	}
	check := func(label string, p authz.Principal, wantAllowed bool, wantReason reasons.Error) {
		t.Helper()
		out, err := f.l.auth.checkReplayAuth(t.Context(), p, f.tn, false, 0, rec)
		if err != nil {
			t.Fatalf("%s error: %v", label, err)
		}
		if wantAllowed {
			ok := admission.MatchReplayAuth(out, admission.ReplayAuthCases[bool]{
				Allowed: func() bool { return true },
				Unauth:  func(error) bool { return false },
				Denied:  func(error) bool { return false },
			})
			if !ok {
				t.Fatalf("%s denied, want allowed", label)
			}
			return
		}
		got := admission.MatchReplayAuth(out, admission.ReplayAuthCases[error]{
			Allowed: func() error { return nil },
			Unauth:  func(e error) error { return e },
			Denied:  func(e error) error { return e },
		})
		wantReasonFn(t, label, got, wantReason)
	}
	check("matching tenant JWT with INSERT replays PrivAnyTenant", makeJWT("tenant_writer", f.tn, "u-1"), true, reasons.Error{})
	check("matching tenant JWT missing INSERT denied", makeJWT("tenant_reader", f.tn, "u-2"), false, reasons.PermissionDenied)
	check("different tenant JWT denied", makeJWT("tenant_writer", otherTn, "u-3"), false, reasons.PermissionDenied)
}

func wantReasonFn(t *testing.T, label string, err error, want reasons.Error) {
	t.Helper()
	wantReason(t, label, err, want)
}
