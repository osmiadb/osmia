package node

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type recordingObserver struct {
	mu       sync.Mutex
	versions []ids.CatalogVersion
}

func (o *recordingObserver) OnAuthCatalogChanged(v ids.CatalogVersion) {
	o.mu.Lock()
	o.versions = append(o.versions, v)
	o.mu.Unlock()
}

func (o *recordingObserver) snapshot() []ids.CatalogVersion {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := make([]ids.CatalogVersion, len(o.versions))
	copy(out, o.versions)
	return out
}

func TestAuthDDLEndToEndLastAdminObserverAndTokenUsage(t *testing.T) {
	n, lead := openLead(t)
	obs := &recordingObserver{}
	n.RegisterCatalogObserver(obs)

	sum1 := sha256.Sum256([]byte("osmia_tok_1111111111111111111111111111111111111111111"))
	sum2 := sha256.Sum256([]byte("osmia_tok_2222222222222222222222222222222222222222222"))
	hex1 := hex.EncodeToString(sum1[:])
	hex2 := hex.EncodeToString(sum2[:])

	// Secret-safe error: accidentally pasting plaintext token into sha256 never echoes it.
	err := runSQL(t, lead, "CREATE TOKEN bad WITH (role = 'admin', sha256 = 'osmia_tok_SECRETVALUE12345678901234567890123456')")
	assertNodeReason(t, "bad sha256", err, reasons.InvalidValue)
	if strings.Contains(err.Error(), "osmia_tok_") {
		t.Fatalf("error message leaked secret prefix: %q", err.Error())
	}

	if err := runSQL(t, lead,
		"CREATE TABLE invoices (id INT64, PRIMARY KEY (id))",
		"CREATE ROLE ops",
		"GRANT admin TO ops",
		"GRANT SELECT ON TABLE public.invoices TO ops",
		"CREATE TOKEN t1 WITH (role = 'ops', sha256 = '"+hex1+"')",
	); err != nil {
		t.Fatalf("auth setup: %v", err)
	}

	// Dropping the last valid unbound admin token fails with INVALID_STATE.
	assertNodeReason(t, "DROP last admin token", runSQL(t, lead, "DROP TOKEN t1"), reasons.InvalidState)
	// Revoking admin from ops while t1 is the only admin token fails with INVALID_STATE.
	assertNodeReason(t, "REVOKE last admin inheritance", runSQL(t, lead, "REVOKE admin FROM ops"), reasons.InvalidState)
	// Altering the last admin token to a non-admin role fails with INVALID_STATE.
	assertNodeReason(t, "ALTER last admin token role", runSQL(t, lead, "ALTER TOKEN t1 SET (role = 'read_all')"), reasons.InvalidState)
	// Replacing the last admin token atomically in the same transaction succeeds.
	if err := runSQL(t, lead,
		"DROP TOKEN t1",
		"CREATE TOKEN t2 WITH (role = 'admin', sha256 = '"+hex2+"')",
	); err != nil {
		t.Fatalf("atomic replace admin token: %v", err)
	}

	// Record token usage for t2 and confirm it appears in system.tokens.
	mv, err := n.meta.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	var t2ID ids.ObjectID
	span := catalog.TokenSpan()
	if err := mv.Scan(span.Start, span.End, func(key, value []byte) error {
		id, err := catalog.DecodeTokenKey(key)
		if err != nil {
			return err
		}
		rec, err := catalog.DecodeTokenRecord(value)
		if err != nil {
			return err
		}
		if rec.Name.String() == "t2" {
			t2ID = id
		}
		return nil
	}); err != nil {
		_ = mv.Close()
		t.Fatal(err)
	}
	if err := mv.Close(); err != nil {
		t.Fatal(err)
	}
	if t2ID == 0 {
		t.Fatal("expected token t2 in catalog")
	}
	usedAt := time.Date(2026, 12, 1, 9, 30, 0, 0, time.UTC)
	n.TokenUsage().RecordTokenUse(t2ID, usedAt)

	query := func(sql string) [][]string {
		t.Helper()
		var collected collectRows
		if err := lead.Query(t.Context(), tenant.Key{}, sql, nil, &collected); err != nil {
			t.Fatalf("Query(%q): %v", sql, err)
		}
		rows := make([][]string, len(collected.rows))
		for i, vals := range collected.rows {
			row := make([]string, len(vals))
			for j, v := range vals {
				switch {
				case v.Kind() == 0:
					row[j] = "NULL"
				case v.Kind() == types.String:
					row[j] = v.AsString()
				default:
					row[j] = "NON_NULL"
				}
			}
			rows[i] = row
		}
		return rows
	}

	tokRows := query("SELECT name, role_name, sha256, last_used_at FROM system.tokens")
	if len(tokRows) != 1 || tokRows[0][0] != "t2" || tokRows[0][1] != "admin" || tokRows[0][2] != hex2 {
		t.Fatalf("system.tokens = %v", tokRows)
	}
	if tokRows[0][3] == "NULL" {
		t.Fatalf("expected non-NULL last_used_at in system.tokens, got %v", tokRows)
	}
	roleRows := query("SELECT name, built_in FROM system.roles ORDER BY name")
	if len(roleRows) != 4 {
		t.Fatalf("system.roles = %v, want 4 roles", roleRows)
	}
	grantRows := query("SELECT role_name, privilege, object_type, schema_name, object_name FROM system.grants")
	if len(grantRows) != 1 || grantRows[0][0] != "ops" || grantRows[0][1] != "SELECT" {
		t.Fatalf("system.grants = %v", grantRows)
	}
	// Dropping public.invoices automatically deletes its grant.
	if err := runSQL(t, lead, "DROP TABLE public.invoices"); err != nil {
		t.Fatal(err)
	}
	if after := query("SELECT role_name FROM system.grants"); len(after) != 0 {
		t.Fatalf("expected grants cleaned up after DROP TABLE, got %v", after)
	}
	// Observer received strictly increasing catalog versions.
	versions := obs.snapshot()
	if len(versions) == 0 {
		t.Fatal("expected catalog observer notifications")
	}
	for i := 1; i < len(versions); i++ {
		if versions[i] <= versions[i-1] {
			t.Fatalf("non-monotonic observer versions: %v", versions)
		}
	}
}

func assertNodeReason(t *testing.T, what string, err error, want reasons.Error) {
	t.Helper()
	if got := reasonOf(err); got != want {
		t.Fatalf("%s = %v, want %v", what, err, want)
	}
}
