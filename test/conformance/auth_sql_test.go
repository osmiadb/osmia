package conformance

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
)

func authRPCClient(addr, token string) osmiav1connect.DatabaseServiceClient {
	hc := &http.Client{Transport: headerTransport{
		base:   http.DefaultTransport,
		header: http.Header{"Authorization": {"Bearer " + token}},
	}}
	return osmiav1connect.NewDatabaseServiceClient(connect.NewClient(connecthttp.NewTransport(hc, "http://"+addr, connecthttp.WithGRPC())))
}

func makeBearerToken(t *testing.T) (raw, shaHex string) {
	t.Helper()
	var buf [32]byte
	if _, err := rand.Read(buf[:]); err != nil {
		t.Fatal(err)
	}
	raw = "osmia_tok_" + base64.RawURLEncoding.EncodeToString(buf[:])
	sum := sha256.Sum256([]byte(raw))
	return raw, hex.EncodeToString(sum[:])
}

func TestAuthSQLPrivilegesAndSysviews(t *testing.T) {
	parallel(t)
	dir := filepath.Join(t.TempDir(), "data")
	s := &osmiaServer{p: startOsmia(t, []string{"--in-memory", "--data-dir", dir, "--listen", listenAnyPort, "--auth"}, nil)}
	s.addr = s.p.awaitStarted(t)
	defer func() {
		if code := s.stop(t); code != 0 {
			t.Fatalf("osmia exited with %d, want 0", code)
		}
	}()
	rawAdmin, err := os.ReadFile(filepath.Join(dir, "admin-token"))
	if err != nil {
		t.Fatal(err)
	}
	admin := authRPCClient(s.addr, string(rawAdmin))
	appTok, appSum := makeBearerToken(t)
	readTok, readSum := makeBearerToken(t)
	monTok, monSum := makeBearerToken(t)

	_, err = admin.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{
			{Sql: "CREATE SCHEMA app"},
			{Sql: "CREATE SCHEMA other"},
			{Sql: "CREATE TABLE other.parent (id INT64, label STRING, PRIMARY KEY (id))"},
			{Sql: "CREATE TABLE app.child (id INT64, pid INT64, val INT64, LINK p (pid) TO other.parent, PRIMARY KEY (id))"},
			{Sql: "CREATE ROLE writer"},
			{Sql: "GRANT INSERT, UPDATE ON TABLE app.child TO writer"},
			{Sql: "GRANT CREATE ON SCHEMA app TO writer"},
			{Sql: "CREATE TOKEN w_tok WITH (role = 'writer', sha256 = '" + appSum + "')"},
			{Sql: "CREATE TOKEN r_tok WITH (role = 'read_all', sha256 = '" + readSum + "')"},
			{Sql: "CREATE TOKEN m_tok WITH (role = 'monitor', sha256 = '" + monSum + "')"},
		},
	})
	if err != nil {
		t.Fatalf("admin setup ExecuteCatalogTx: %v", err)
	}
	writer := authRPCClient(s.addr, appTok)
	reader := authRPCClient(s.addr, readTok)
	monitor := authRPCClient(s.addr, monTok)

	// Pre-existence DDL: DROP TABLE IF EXISTS missing in schema without DROP fails PERMISSION_DENIED.
	_, err = writer.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{{Sql: "DROP TABLE IF EXISTS other.missing"}},
	})
	if connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("DROP TABLE IF EXISTS without DROP = %v, want PermissionDenied", err)
	}

	// CREATE TABLE with LINK to other.parent without ALTER on other fails PERMISSION_DENIED.
	_, err = writer.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{{Sql: "CREATE TABLE app.x (id INT64, pid INT64, LINK p (pid) TO other.parent, PRIMARY KEY (id))"}},
	})
	if connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("CREATE TABLE with cross-schema LINK without ALTER = %v, want PermissionDenied", err)
	}

	// Constant UPDATE without SELECT succeeds; UPDATE reading target column fails PERMISSION_DENIED.
	if _, err := writer.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{
			{Sql: "INSERT INTO app.child (id, pid, val) VALUES (1, 10, 5)"},
			{Sql: "UPDATE app.child SET val = 6"},
		},
	}); err != nil {
		t.Fatalf("constant INSERT + UPDATE without SELECT: %v", err)
	}
	_, err = writer.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{{Sql: "UPDATE app.child SET val = val + 1"}},
	})
	if connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("UPDATE reading target column without SELECT = %v, want PermissionDenied", err)
	}

	// read_all reads Category 1A system.tables, rejected on Category 1B system.roles and Mode 3 system.tenant_fences.
	drainQuery := func(cl osmiav1connect.DatabaseServiceClient, sql string) error {
		st, err := cl.Query(t.Context(), &osmiav1.QueryRequest{Sql: sql})
		if err != nil {
			return err
		}
		for {
			_, rerr := st.Receive()
			if errors.Is(rerr, io.EOF) {
				return nil
			}
			if rerr != nil {
				return rerr
			}
		}
	}
	if err := drainQuery(reader, "SELECT * FROM system.tables"); err != nil {
		t.Fatalf("read_all system.tables = %v, want nil", err)
	}
	if err := drainQuery(reader, "SELECT * FROM system.roles"); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("read_all system.roles = %v, want PermissionDenied", err)
	}
	if err := drainQuery(reader, "CROSS TENANT SELECT fence_id FROM system.tenant_fences"); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("read_all Mode 3 system.tenant_fences = %v, want PermissionDenied", err)
	}
	if err := drainQuery(monitor, "CROSS TENANT SELECT fence_id FROM system.tenant_fences"); err != nil {
		t.Fatalf("monitor Mode 3 system.tenant_fences = %v, want nil", err)
	}

	// ControlJob without system.jobs SELECT hides job existence with NOT_FOUND.
	if _, err := writer.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: "PAUSE JOB '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'"}); connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("writer ControlJob = %v, want NotFound", err)
	}
}
