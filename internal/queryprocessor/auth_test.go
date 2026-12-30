package queryprocessor

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/interactive"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func mintNamedToken(t *testing.T, l *Processor, role string, name string, seed byte) (raw string, lp auth.LivePrincipal) {
	t.Helper()
	var buf [32]byte
	buf[0] = seed
	raw = "osmia_tok_" + base64.RawURLEncoding.EncodeToString(buf[:])
	sum := sha256.Sum256([]byte(raw))
	batch(t, l, step("CREATE TOKEN "+name+" SET role = '"+role+"', sha256 = '"+hex.EncodeToString(sum[:])+"'"))
	s, err := l.confirmedSnapshot(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	snap, err := s.Catalog().Auth(s.Scan)
	if cerr := s.Close(); cerr != nil {
		t.Fatal(cerr)
	}
	if err != nil {
		t.Fatal(err)
	}
	snap = snap.WithAuthEnabled(true)
	p, af := auth.AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(raw), clock.WallOf(t0), snap, nil)
	if af != nil {
		t.Fatal(af)
	}
	lp, af = auth.VerifyLiveCredential(p, clock.WallOf(t0), snap)
	if af != nil {
		t.Fatal(af)
	}
	return raw, lp
}

func TestCapabilityTenantBindingAndLifecycleOnly(t *testing.T) {
	f := newFenceTest(t)
	otherTn, err := tkString(f.l, "other")
	if err != nil {
		t.Fatal(err)
	}
	batch(t, f.l,
		step("CREATE ROLE fencer"),
		step("GRANT FENCE ON TENANT TYPE tk_string TO fencer"),
	)
	_, fencerLP := mintNamedToken(t, f.l, "fencer", "tok_fencer", 21)
	dc, err := auth.AuthorizeDataTx(fencerLP, f.tn)
	if err != nil {
		t.Fatal(err)
	}
	if !dc.LifecycleOnly() {
		t.Fatal("fencer DataTxCap should be lifecycle-only")
	}
	// Passing DataTxCap minted for f.tn to otherTn fails with INTERNAL.
	_, _, err = f.l.ExecuteBatch(t.Context(), Batch{Tenant: otherTn, Steps: []Step{step("FENCE TENANT")}, Fence: testFenceToken(t, 1), Auth: DataBatch(dc)})
	wantReason(t, "DataTxCap tenant mismatch", err, reasons.Internal)

	// Lifecycle-only DataTxCap refuses non-lifecycle SQL even before TENANT_FENCED.
	ta := testFenceToken(t, 1)
	f.ok("fence tenant", ta, step("FENCE TENANT"))
	_, _, err = f.l.ExecuteBatch(t.Context(), Batch{Tenant: f.tn, Steps: []Step{step("INSERT INTO r (k) VALUES (1)")}, Auth: DataBatch(dc)})
	wantReason(t, "lifecycle-only rejects non-lifecycle before fence", err, reasons.PermissionDenied)
	// And succeeds on UNFENCE TENANT FORCE!
	_, _, err = f.l.ExecuteBatch(t.Context(), Batch{Tenant: f.tn, Steps: []Step{step("UNFENCE TENANT FORCE")}, Auth: DataBatch(dc)})
	if err != nil {
		t.Fatalf("lifecycle-only UNFENCE TENANT FORCE = %v, want nil", err)
	}
}

func TestStage3To6PermissionDeniedPrecedesFenceAndUnimplemented(t *testing.T) {
	f := newFenceTest(t)
	ta := testFenceToken(t, 1)
	batch(t, f.l,
		step("CREATE ROLE app"),
		step("GRANT ANY TENANT ON TENANT TYPE tk_string TO app"),
		step("GRANT FENCE ON TENANT TYPE tk_string TO app"),
		step("GRANT SELECT ON TABLE public.r TO app"),
		step("CREATE ROLE reader"),
		step("GRANT read_all TO reader"),
		step("GRANT ANY TENANT ON TENANT TYPE tk_string TO reader"),
	)
	_, appLP := mintNamedToken(t, f.l, "app", "tok_app", 31)
	_, readerLP := mintNamedToken(t, f.l, "reader", "tok_reader", 32)
	appDataCap, err := auth.AuthorizeDataTx(appLP, f.tn)
	if err != nil {
		t.Fatal(err)
	}
	appJobCap, err := auth.AuthorizeJob(appLP, f.tn)
	if err != nil {
		t.Fatal(err)
	}
	readerQueryCap, err := auth.AuthorizeQuery(readerLP, tenant.Key{})
	if err != nil {
		t.Fatal(err)
	}

	// Batch: step 1 missing INSERT prevents leading FENCE TENANT on step 0 from executing.
	_, _, err = f.l.ExecuteBatch(t.Context(), Batch{
		Tenant: f.tn,
		Steps:  []Step{step("FENCE TENANT"), step("INSERT INTO r (k) VALUES (1)")},
		Fence:  ta,
		Auth:   DataBatch(appDataCap),
	})
	wantReason(t, "PERMISSION_DENIED before leading FENCE", err, reasons.PermissionDenied)
	if rows := f.fences(); len(rows) != 0 {
		t.Fatalf("leading FENCE ran despite unauthorized step 1: %v", rows)
	}

	// Fence tenant for subsequent precedence checks.
	f.ok("fence tenant", ta, step("FENCE TENANT"))

	// ExecuteTx: PERMISSION_DENIED beats TENANT_FENCED.
	_, _, err = f.l.ExecuteBatch(t.Context(), Batch{
		Tenant: f.tn,
		Steps:  []Step{step("INSERT INTO r (k) VALUES (2)")},
		Auth:   DataBatch(appDataCap),
	})
	wantReason(t, "ExecuteTx PERMISSION_DENIED beats TENANT_FENCED", err, reasons.PermissionDenied)

	// Interactive Transaction: PERMISSION_DENIED beats TENANT_FENCED inside execute().
	err = f.l.Transaction(t.Context(), Begin{Tenant: f.tn, Cap: appDataCap}, func(it *Interactive) (End, error) {
		_, err := it.Execute(step("INSERT INTO r (k) VALUES (3)"))
		return Rollback, err
	})
	wantReason(t, "Interactive PERMISSION_DENIED beats TENANT_FENCED", err, reasons.PermissionDenied)

	// StartJob: PERMISSION_DENIED beats TENANT_FENCED. ControlJob: app passes
	// tenant entry scope (ANY TENANT) and hits fence / existence-hiding.
	_, _, err = f.l.StartJob(t.Context(), StartJobRequest{Tenant: f.tn, Fence: fencetoken.Digest{}, SQL: "START JOB DELETE FROM r", Cap: appJobCap}, nil)
	wantReason(t, "StartJob PERMISSION_DENIED beats TENANT_FENCED", err, reasons.PermissionDenied)
	_, err = f.l.ControlJob(t.Context(), f.tn, fencetoken.Digest{}, "RESUME JOB '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'", nil, appJobCap)
	wantReason(t, "ControlJob RESUME without token fenced", err, reasons.TenantFenced)
	_, err = f.l.ControlJob(t.Context(), f.tn, ta, "PAUSE JOB '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'", nil, appJobCap)
	wantReason(t, "ControlJob PAUSE missing UUID hidden", err, reasons.ObjectNotFound)

	// Mode 3 system view requires monitor or admin (read_all rejected).
	err = queryWithCap(t, f.l, readerQueryCap, "CROSS TENANT SELECT fence_id FROM system.tenant_fences")
	wantReason(t, "read_all on Mode 3 system.tenant_fences", err, reasons.PermissionDenied)

	// Post-UNFENCE replay runs before fence rejection on a cached 0x05 record.
	batch(t, f.l, step("GRANT INSERT ON TABLE public.r TO app"))
	_, appLP2 := mintNamedToken(t, f.l, "app", "tok_app_2", 33)
	appDataCap2, err := auth.AuthorizeDataTx(appLP2, f.tn)
	if err != nil {
		t.Fatal(err)
	}
	var replayed []byte
	k := &Idempotency{
		Key:      "fence-replay-k",
		TTL:      time.Hour,
		Hash:     [sha256.Size]byte{7},
		Response: func() ([]byte, error) { return []byte("cached"), nil },
		Replay:   func(r []byte) error { replayed = r; return nil },
	}
	_, _, err = f.l.ExecuteBatch(t.Context(), Batch{
		Tenant: f.tn,
		Steps:  []Step{step("INSERT INTO r (k) VALUES (9)")},
		Key:    k,
		Fence:  ta,
		Auth:   DataBatch(appDataCap2),
	})
	if err != nil {
		t.Fatal(err)
	}
	f.ok("unfence", ta, step("UNFENCE TENANT"))
	// Retry after UNFENCE with the same idempotency key and old fence token:
	// replay path runs before fence rejection and returns the cached response.
	_, _, err = f.l.ExecuteBatch(t.Context(), Batch{
		Tenant: f.tn,
		Steps:  []Step{step("INSERT INTO r (k) VALUES (9)")},
		Key:    k,
		Fence:  ta,
		Auth:   DataBatch(appDataCap2),
	})
	if err != nil || string(replayed) != "cached" {
		t.Fatalf("post-UNFENCE replay = (%q, %v), want (cached, nil)", replayed, err)
	}
	// Non-replayed request after REVOKE fails with PERMISSION_DENIED.
	batch(t, f.l, step("REVOKE INSERT ON TABLE public.r FROM app"))
	_, _, err = f.l.ExecuteBatch(t.Context(), Batch{
		Tenant: f.tn,
		Steps:  []Step{step("INSERT INTO r (k) VALUES (10)")},
		Auth:   DataBatch(appDataCap2),
	})
	wantReason(t, "non-replayed after REVOKE", err, reasons.PermissionDenied)

	batch(t, f.l, step("DROP TOKEN tok_app_2"))
}

func TestInteractiveTransactionRevokeTakesEffectOnNextStatement(t *testing.T) {
	f := newFenceTest(t)
	batch(t, f.l,
		step("CREATE ROLE writer"),
		step("GRANT ANY TENANT ON TENANT TYPE tk_string TO writer"),
		step("GRANT INSERT ON TABLE public.r TO writer"),
	)
	_, writerLP := mintNamedToken(t, f.l, "writer", "tok_writer", 41)
	dc, err := auth.AuthorizeDataTx(writerLP, f.tn)
	if err != nil {
		t.Fatal(err)
	}
	err = f.l.Transaction(t.Context(), Begin{Tenant: f.tn, Cap: dc}, func(it *Interactive) (End, error) {
		if _, err := it.Execute(step("INSERT INTO r (k) VALUES (1)")); err != nil {
			t.Fatalf("first INSERT failed: %v", err)
		}
		batch(t, f.l, step("REVOKE INSERT ON TABLE public.r FROM writer"))
		_, err := it.Execute(step("INSERT INTO r (k) VALUES (2)"))
		return Rollback, err
	})
	wantReason(t, "INSERT #2 after REVOKE in open interactive transaction", err, reasons.PermissionDenied)
}

func TestControlJobAllowsJobAndSchemaAlterAndRejectsUnauthorized(t *testing.T) {
	f := newFenceTest(t)
	ta := testFenceToken(t, 1)
	batch(t, f.l,
		step("CREATE ROLE job_user"),
		step("GRANT ANY TENANT ON TENANT TYPE tk_string TO job_user"),
		step("GRANT JOB ON TABLE public.r TO job_user"),
		step("CREATE ROLE alter_user"),
		step("GRANT ANY TENANT ON TENANT TYPE tk_string TO alter_user"),
		step("GRANT ALTER ON SCHEMA public TO alter_user"),
		step("CREATE ROLE viewer"),
		step("GRANT ANY TENANT ON TENANT TYPE tk_string TO viewer"),
		step("GRANT SELECT ON TABLE public.r TO viewer"),
	)
	_, jobLP := mintNamedToken(t, f.l, "job_user", "tok_job", 51)
	_, alterLP := mintNamedToken(t, f.l, "alter_user", "tok_alter", 52)
	_, viewerLP := mintNamedToken(t, f.l, "viewer", "tok_viewer", 53)
	jobCap, err := auth.AuthorizeJob(jobLP, f.tn)
	if err != nil {
		t.Fatal(err)
	}
	alterCap, err := auth.AuthorizeJob(alterLP, f.tn)
	if err != nil {
		t.Fatal(err)
	}
	viewerCap, err := auth.AuthorizeJob(viewerLP, f.tn)
	if err != nil {
		t.Fatal(err)
	}

	f.ok("fence tenant", ta, step("FENCE TENANT"))

	// Viewer passes tenant entry scope, fails fence on RESUME without token, and gets INVALID_VALUE on malformed ID.
	_, err = f.l.ControlJob(t.Context(), f.tn, fencetoken.Digest{}, "RESUME JOB 'j'", nil, viewerCap)
	wantReason(t, "viewer RESUME JOB without token", err, reasons.TenantFenced)
	_, err = f.l.ControlJob(t.Context(), f.tn, ta, "PAUSE JOB '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'", nil, viewerCap)
	wantReason(t, "viewer PAUSE JOB missing UUID", err, reasons.ObjectNotFound)

	// Non-admin JOB holder and schema ALTER holder pass auth and reach fence / OBJECT_NOT_FOUND.
	_, err = f.l.ControlJob(t.Context(), f.tn, fencetoken.Digest{}, "RESUME JOB 'j'", nil, jobCap)
	wantReason(t, "job holder RESUME JOB without token", err, reasons.TenantFenced)
	_, err = f.l.ControlJob(t.Context(), f.tn, fencetoken.Digest{}, "PAUSE JOB '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'", nil, jobCap)
	wantReason(t, "job holder PAUSE JOB missing UUID", err, reasons.ObjectNotFound)
	_, err = f.l.ControlJob(t.Context(), f.tn, fencetoken.Digest{}, "PAUSE JOB '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'", nil, alterCap)
	wantReason(t, "alter holder PAUSE JOB missing UUID", err, reasons.ObjectNotFound)
}

func TestPermissionDeniedMessageIncludesPrivilegeObjectAndLinkPath(t *testing.T) {
	l := startLeader(t, newEnv(t, true))
	batch(t, l,
		step("CREATE SCHEMA other"),
		step("CREATE TABLE other.parent (id INT64, label STRING, PRIMARY KEY (id))"),
		step("CREATE TABLE public.child (id INT64, pid INT64, LINK p (pid) TO other.parent, PRIMARY KEY (id))"),
		step("CREATE ROLE app"),
		step("GRANT SELECT ON TABLE public.child TO app"),
	)
	_, appLP := mintNamedToken(t, l, "app", "tok_link_app", 61)
	qc, err := auth.AuthorizeQuery(appLP, tenant.Key{})
	if err != nil {
		t.Fatal(err)
	}
	err = queryWithCap(t, l, qc, "SELECT c.p.label FROM public.child AS c")
	wantReason(t, "LINK target SELECT denied", err, reasons.PermissionDenied)
	msg := err.Error()
	for _, want := range []string{"SELECT", "other.parent", "c.p"} {
		if !strings.Contains(msg, want) {
			t.Fatalf("PERMISSION_DENIED message %q missing %q", msg, want)
		}
	}
}

func queryWithCap(t *testing.T, l *Processor, qc auth.QueryCap, sql string) error {
	t.Helper()
	rows := &queryRows{}
	_, err := l.FencedQueryPage(t.Context(), tenant.Key{}, fencetoken.Digest{}, sql, nil, 0, "", rows, qc)
	return err
}

func TestEmitAuditLinesIncludesIssuerAndSubject(t *testing.T) {
	issName, err := authz.ParseIssuerName("idp_audit")
	if err != nil {
		t.Fatal(err)
	}
	sub, err := authz.ParseSubject("user-audit-42")
	if err != nil {
		t.Fatal(err)
	}
	cred, err := authz.NewJWTCredential(ids.ObjectID(9), issName, authz.IssuerGeneration(1), sub)
	if err != nil {
		t.Fatal(err)
	}
	p, err := authz.NewPrincipal(authz.PrincipalSpec{
		Credential: opt.Some(cred),
		Scope:      authz.UnboundScope(),
		Roles:      []authz.RoleName{authz.RoleAdmin()},
	})
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	logger := logging.New(&buf, slog.LevelError)
	emitAuditLines(t.Context(), logger, p, p.Roles(), []interactive.AuditEntry{
		{Statement: dberr.Const("CREATE ROLE r_jwt")},
	})
	lines := decodeJSONLines(t, &buf)
	if len(lines) != 1 {
		t.Fatalf("got %d audit lines, want 1: %v", len(lines), lines)
	}
	if lines[0]["token_issuer_name"] != "idp_audit" {
		t.Fatalf("token_issuer_name = %v, want idp_audit", lines[0]["token_issuer_name"])
	}
	if lines[0]["subject"] != "user-audit-42" {
		t.Fatalf("subject = %v, want user-audit-42", lines[0]["subject"])
	}
	if _, hasTok := lines[0]["token_name"]; hasTok {
		t.Fatalf("JWT audit line unexpectedly included token_name: %v", lines[0])
	}
}
