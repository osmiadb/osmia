package queryprocessor

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/interactive"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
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
			mutateSQL: "ALTER TOKEN tok_app SET (role = 'reader')",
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
			_, _, err = f.l.commitCatalog(t.Context(), tx, retrySend, commitrequest.DiskFullRejectClient, ca)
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
	_, committed, err := f.l.commitCatalog(t.Context(), tx, send, commitrequest.DiskFullRejectClient, ca)
	if err != nil || !committed || calls != 2 {
		t.Fatalf("commitCatalog = (%v, %v, calls=%d), want committed after 2 calls", committed, err, calls)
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
	legacy := idempotency.Record{Kind: idempotency.RecordOfExecuteTx, HasPrivileges: false}
	_, denyErr := f.l.auth.checkReplayAuth(t.Context(), appLP.Principal(), f.tn, false, 0, legacy)
	wantReason(t, "non-admin legacy replay", denyErr, reasons.PermissionDenied)
	_, denyErr = f.l.auth.checkReplayAuth(t.Context(), scopedPrincipal, f.tn, false, 0, legacy)
	wantReason(t, "tenant-scoped admin legacy replay", denyErr, reasons.PermissionDenied)
	authErr, denyErr := f.l.auth.checkReplayAuth(t.Context(), adminLP.Principal(), f.tn, false, 0, legacy)
	if authErr != nil || denyErr != nil {
		t.Fatalf("unscoped admin legacy replay = (%v, %v), want (nil, nil)", authErr, denyErr)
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
	_, _, err := f.l.commitCatalog(ctx, tx, send, commitrequest.DiskFullRejectClient, ca)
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
