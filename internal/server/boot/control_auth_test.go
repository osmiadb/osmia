package boot

import (
	"path/filepath"
	"testing"
	"testing/synctest"

	"connectrpc.com/connect/v2"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"

	"github.com/osmiadb/osmia/internal/opt"
)

func TestControlAuthorizationAndRevocation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		adminTok, _ := newCanonicalToken(t)
		pauserTok, pauserHex := newCanonicalToken(t)
		anyOnlyTok, anyOnlyHex := newCanonicalToken(t)
		purgeOnlyTok, purgeOnlyHex := newCanonicalToken(t)
		dropTok, dropHex := newCanonicalToken(t)
		dropBTok, dropBHex := newCanonicalToken(t)

		dir := filepath.Join(t.TempDir(), "control-auth")
		env := startAuthBootEnv(t, opt.Some(mustParseToken(t, adminTok)), true, dir, nil)
		defer env.stop()

		admin := env.dbClient(adminTok)
		mustCatalogTx(t, admin,
			"CREATE TENANT TYPE tk_a AS STRING",
			"CREATE TENANT TYPE tk_b AS STRING",
			"CREATE STREAM s (kind STRING)",
			"CREATE CONSUMER c ON s",
			"CREATE ROLE r_pause",
			"GRANT PAUSE ON CONSUMER public.c TO r_pause",
			"CREATE ROLE r_any",
			"GRANT ANY TENANT ON TENANT TYPE tk_a TO r_any",
			"CREATE ROLE r_purge",
			"GRANT PURGE ON TENANT TYPE tk_a TO r_purge",
			"CREATE ROLE r_drop",
			"GRANT ANY TENANT, PURGE ON TENANT TYPE tk_a TO r_drop",
			"CREATE ROLE r_drop_b",
			"GRANT ANY TENANT, PURGE ON TENANT TYPE tk_b TO r_drop_b",
			"CREATE TOKEN t_pause WITH (role = 'r_pause', sha256 = '"+pauserHex+"')",
			"CREATE TOKEN t_any WITH (role = 'r_any', sha256 = '"+anyOnlyHex+"')",
			"CREATE TOKEN t_purge WITH (role = 'r_purge', sha256 = '"+purgeOnlyHex+"')",
			"CREATE TOKEN t_drop WITH (role = 'r_drop', sha256 = '"+dropHex+"')",
			"CREATE TOKEN t_drop_b WITH (role = 'r_drop_b', sha256 = '"+dropBHex+"')",
		)

		pauser := env.dbClient(pauserTok)
		anyOnly := env.dbClient(anyOnlyTok)
		purgeOnly := env.dbClient(purgeOnlyTok)
		dropper := env.dbClient(dropTok)
		dropperB := env.dbClient(dropBTok)

		for _, sql := range []string{"PAUSE OUTBOX", "RESUME OUTBOX", "DROP OUTBOX FROM GLOBAL", "DROP OUTBOX TO GLOBAL"} {
			if _, err := pauser.Control(t.Context(), &osmiav1.ControlRequest{Sql: sql}); connect.CodeOf(err) != connect.CodePermissionDenied {
				t.Errorf("pauser %s = %v, want PERMISSION_DENIED", sql, err)
			}
			if _, err := dropper.Control(t.Context(), &osmiav1.ControlRequest{Sql: sql}); connect.CodeOf(err) != connect.CodePermissionDenied {
				t.Errorf("dropper %s = %v, want PERMISSION_DENIED", sql, err)
			}
			if _, err := admin.Control(t.Context(), &osmiav1.ControlRequest{Sql: sql}); err != nil {
				t.Errorf("admin %s: %v", sql, err)
			}
		}

		for _, sql := range []string{"DROP OUTBOX FROM TENANT tk_a 'x'", "DROP OUTBOX TO TENANT tk_a 'x'"} {
			if _, err := anyOnly.Control(t.Context(), &osmiav1.ControlRequest{Sql: sql}); connect.CodeOf(err) != connect.CodePermissionDenied {
				t.Errorf("anyOnly %s = %v, want PERMISSION_DENIED", sql, err)
			}
			if _, err := purgeOnly.Control(t.Context(), &osmiav1.ControlRequest{Sql: sql}); connect.CodeOf(err) != connect.CodePermissionDenied {
				t.Errorf("purgeOnly %s = %v, want PERMISSION_DENIED", sql, err)
			}
			if _, err := dropperB.Control(t.Context(), &osmiav1.ControlRequest{Sql: sql}); connect.CodeOf(err) != connect.CodePermissionDenied {
				t.Errorf("dropperB %s = %v, want PERMISSION_DENIED", sql, err)
			}
			if _, err := dropper.Control(t.Context(), &osmiav1.ControlRequest{Sql: sql}); err != nil {
				t.Errorf("dropper %s: %v", sql, err)
			}
		}

		if _, err := anyOnly.Control(t.Context(), &osmiav1.ControlRequest{Sql: "PAUSE CONSUMER c"}); connect.CodeOf(err) != connect.CodePermissionDenied {
			t.Fatalf("anyOnly PAUSE CONSUMER c = %v, want PERMISSION_DENIED", err)
		}
		if _, err := pauser.Control(t.Context(), &osmiav1.ControlRequest{Sql: "PAUSE CONSUMER c"}); err != nil {
			t.Fatalf("pauser PAUSE CONSUMER c: %v", err)
		}
		if _, err := anyOnly.Control(t.Context(), &osmiav1.ControlRequest{Sql: "RESUME CONSUMER c"}); connect.CodeOf(err) != connect.CodePermissionDenied {
			t.Fatalf("anyOnly RESUME CONSUMER c = %v, want PERMISSION_DENIED", err)
		}
		if _, err := pauser.Control(t.Context(), &osmiav1.ControlRequest{Sql: "RESUME CONSUMER c"}); err != nil {
			t.Fatalf("pauser RESUME CONSUMER c: %v", err)
		}

		// Dropping the token causes UNAUTHENTICATED on subsequent Control calls.
		mustCatalogTx(t, admin, "DROP TOKEN t_pause")
		if _, err := pauser.Control(t.Context(), &osmiav1.ControlRequest{Sql: "PAUSE CONSUMER c"}); connect.CodeOf(err) != connect.CodeUnauthenticated {
			t.Fatalf("dropped token Control = %v, want UNAUTHENTICATED", err)
		}
	})
}
