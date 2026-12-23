//go:build osmiatest

package queryprocessor

import (
	"crypto/sha256"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func TestAuthReplaySkipsPrivilegeDefect(t *testing.T) {
	f := newFenceTest(t)
	batch(t, f.l,
		step("CREATE ROLE app"),
		step("GRANT ANY TENANT ON TENANT TYPE tk_string TO app"),
		step("GRANT INSERT ON TABLE public.r TO app"),
	)
	_, appLP := mintNamedToken(t, f.l, "app", "tok_app", 71)
	appCap, err := auth.AuthorizeDataTx(appLP, f.tn)
	if err != nil {
		t.Fatal(err)
	}
	key := &Idempotency{
		Key:      "defect-replay",
		TTL:      time.Hour,
		Hash:     [sha256.Size]byte{3},
		Response: func() ([]byte, error) { return []byte("cached"), nil },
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
	batch(t, f.l, step("REVOKE INSERT ON TABLE public.r FROM app"))

	// Without defect: revoked caller is denied with PERMISSION_DENIED.
	_, _, err = f.l.ExecuteBatch(t.Context(), Batch{
		Tenant: f.tn,
		Steps:  []Step{step("INSERT INTO r (k) VALUES (1)")},
		Key:    key,
		Auth:   DataBatch(appCap),
	})
	wantReason(t, "revoked replay without defect", err, reasons.PermissionDenied)

	// With defect enabled: revoked caller skips privilege check and replays cached bytes,
	// while a dropped token STILL fails with UNAUTHENTICATED.
	testport.SetDefect(testport.AuthReplaySkipsPrivilege, true)
	t.Cleanup(func() { testport.SetDefect(testport.AuthReplaySkipsPrivilege, false) })
	replayed := false
	key.Replay = func(b []byte) error { replayed = string(b) == "cached"; return nil }
	if _, _, err := f.l.ExecuteBatch(t.Context(), Batch{
		Tenant: f.tn,
		Steps:  []Step{step("INSERT INTO r (k) VALUES (1)")},
		Key:    key,
		Auth:   DataBatch(appCap),
	}); err != nil || !replayed {
		t.Fatalf("with %s enabled: replayed=%v err=%v, want (true, nil)", testport.AuthReplaySkipsPrivilege, replayed, err)
	}
	batch(t, f.l, step("DROP TOKEN tok_app"))
	replayed = false
	_, _, err = f.l.ExecuteBatch(t.Context(), Batch{
		Tenant: f.tn,
		Steps:  []Step{step("INSERT INTO r (k) VALUES (1)")},
		Key:    key,
		Auth:   DataBatch(appCap),
	})
	wantReason(t, "dropped token with AuthReplaySkipsPrivilege", err, reasons.Unauthenticated)
	if replayed {
		t.Fatal("dropped token replayed cached bytes under AuthReplaySkipsPrivilege")
	}
}
