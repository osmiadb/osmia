package conformance

import (
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
)

type authMatrixStmtSpec struct {
	built bool
	group string
}

var authMatrixStatements = map[statements.Kind]authMatrixStmtSpec{
	statements.Select:                 {built: true, group: "dml"},
	statements.Explain:                {built: true, group: "dml"},
	statements.Insert:                 {built: true, group: "dml"},
	statements.Update:                 {built: true, group: "dml"},
	statements.Delete:                 {built: true, group: "dml"},
	statements.TruncateTable:          {built: true, group: "dml"},
	statements.SetAutoIncrement:       {built: true, group: "dml"},
	statements.Emit:                   {built: true, group: "events"},
	statements.Cancel:                 {built: true, group: "events"},
	statements.Ack:                    {built: true, group: "events"},
	statements.Nak:                    {built: true, group: "events"},
	statements.Defer:                  {built: true, group: "events"},
	statements.Term:                   {built: true, group: "events"},
	statements.InsertIntoDeadLetters:  {built: true, group: "events"},
	statements.RedriveFromDeadLetters: {built: true, group: "events"},
	statements.DeleteFromDeadLetters:  {built: true, group: "events"},
	statements.SeekConsumer:           {built: true, group: "events"},
	statements.TruncateStream:         {built: true, group: "events"},
	statements.TruncateQueue:          {built: true, group: "events"},
	statements.TriggerSchedule:        {built: true, group: "events"},
	statements.PurgeTenant:            {built: true, group: "dml"},
	statements.FenceTenant:            {built: true, group: "dml"},
	statements.UnfenceTenant:          {built: true, group: "dml"},
	statements.CreateSchema:           {built: true, group: "catalog"},
	statements.DropSchema:             {built: true, group: "catalog"},
	statements.CreateType:             {built: true, group: "catalog"},
	statements.DropType:               {built: true, group: "catalog"},
	statements.CreateTable:            {built: true, group: "catalog"},
	statements.AlterTable:             {built: true, group: "catalog"},
	statements.DropTable:              {built: true, group: "catalog"},
	statements.CreateStream:           {built: true, group: "catalog"},
	statements.AlterStream:            {built: true, group: "catalog"},
	statements.DropStream:             {built: true, group: "catalog"},
	statements.CreateQueue:            {built: true, group: "catalog"},
	statements.AlterQueue:             {built: true, group: "catalog"},
	statements.DropQueue:              {built: true, group: "catalog"},
	statements.CreateConsumer:         {built: true, group: "catalog"},
	statements.AlterConsumer:          {built: true, group: "catalog"},
	statements.DropConsumer:           {built: true, group: "catalog"},
	statements.CreateSchedule:         {built: true, group: "catalog"},
	statements.AlterSchedule:          {built: true, group: "catalog"},
	statements.DropSchedule:           {built: true, group: "catalog"},
	statements.CreateRole:             {built: true, group: "catalog"},
	statements.DropRole:               {built: true, group: "catalog"},
	statements.Grant:                  {built: true, group: "catalog"},
	statements.Revoke:                 {built: true, group: "catalog"},
	statements.CreateToken:            {built: true, group: "catalog"},
	statements.AlterToken:             {built: true, group: "catalog"},
	statements.DropToken:              {built: true, group: "catalog"},
	statements.CreateTokenIssuer:      {built: false, group: "catalog"},
	statements.AlterTokenIssuer:       {built: false, group: "catalog"},
	statements.DropTokenIssuer:        {built: false, group: "catalog"},
	statements.StartJob:               {built: false, group: "rpc"},
	statements.PauseJob:               {built: false, group: "rpc"},
	statements.ResumeJob:              {built: false, group: "rpc"},
	statements.KillJob:                {built: false, group: "rpc"},
	statements.PauseConsumer:          {built: true, group: "events"},
	statements.ResumeConsumer:         {built: true, group: "events"},
	statements.PauseQueue:             {built: true, group: "events"},
	statements.ResumeQueue:            {built: true, group: "events"},
	statements.PauseSchedule:          {built: true, group: "events"},
	statements.ResumeSchedule:         {built: true, group: "events"},
	statements.PauseOutbox:            {built: true, group: "events"},
	statements.ResumeOutbox:           {built: true, group: "events"},
	statements.DropOutbox:             {built: true, group: "events"},
	statements.KillQuery:              {built: false, group: "dml"},
	statements.AlterCluster:           {built: false, group: "dml"},
	statements.Begin:                  {built: true, group: "rpc"},
	statements.Commit:                 {built: true, group: "rpc"},
	statements.Rollback:               {built: true, group: "rpc"},
	statements.ExtendOn:               {built: true, group: "events"},
}

type authMatrixViewSpec struct {
	built    bool
	category string
	mode1    bool
	mode2    bool
	mode3    bool
}

var authMatrixViews = map[systemviews.View]authMatrixViewSpec{
	systemviews.Server:          {built: true, category: "2", mode2: true},
	systemviews.Cluster:         {built: false, category: "2", mode2: true},
	systemviews.Shards:          {built: false, category: "2", mode2: true},
	systemviews.Settings:        {built: false, category: "2", mode2: true},
	systemviews.Schemas:         {built: true, category: "1A", mode2: true},
	systemviews.Types:           {built: true, category: "1A", mode2: true},
	systemviews.Tables:          {built: true, category: "1A", mode2: true},
	systemviews.TableStats:      {built: true, category: "2", mode2: true},
	systemviews.TableTenants:    {built: true, category: "3A", mode1: true, mode3: true},
	systemviews.TenantFences:    {built: true, category: "3B", mode3: true},
	systemviews.Columns:         {built: true, category: "1A", mode2: true},
	systemviews.AutoIncrements:  {built: true, category: "4", mode1: true, mode2: true, mode3: true},
	systemviews.Indexes:         {built: true, category: "1A", mode2: true},
	systemviews.Links:           {built: true, category: "1A", mode2: true},
	systemviews.Constraints:     {built: true, category: "1A", mode2: true},
	systemviews.Streams:         {built: true, category: "1A", mode2: true},
	systemviews.StreamStats:     {built: true, category: "2", mode2: true},
	systemviews.StreamTenants:   {built: true, category: "3A", mode1: true, mode3: true},
	systemviews.Queues:          {built: true, category: "1A", mode2: true},
	systemviews.QueueStats:      {built: true, category: "2", mode2: true},
	systemviews.QueueTenants:    {built: true, category: "3A", mode1: true, mode3: true},
	systemviews.Consumers:       {built: true, category: "1A", mode2: true},
	systemviews.ConsumerStats:   {built: true, category: "2", mode2: true},
	systemviews.ConsumerTenants: {built: true, category: "3A", mode1: true, mode3: true},
	systemviews.Outbox:          {built: true, category: "3B", mode3: true},
	systemviews.Schedules:       {built: true, category: "1A", mode2: true},
	systemviews.ScheduleStats:   {built: true, category: "2", mode2: true},
	systemviews.Jobs:            {built: false, category: "4", mode1: true, mode2: true, mode3: true},
	systemviews.Queries:         {built: false, category: "2", mode2: true},
	systemviews.StatementStats:  {built: false, category: "2", mode2: true},
	systemviews.Tokens:          {built: true, category: "1B", mode2: true},
	systemviews.TokenIssuers:    {built: false, category: "1B", mode2: true},
	systemviews.Roles:           {built: true, category: "1B", mode2: true},
	systemviews.Grants:          {built: true, category: "1B", mode2: true},
}

var authMatrixEndpoints = []string{
	"ExecuteCatalogTx",
	"ExecuteTx",
	"Transaction",
	"Query",
	"StartJob",
	"ControlJob",
	"Consume",
	"Extend",
	"Control",
	"GetServerInfo",
	"TestService",
	"/metrics",
	"/healthz",
	"/readyz",
}

func startAuthMatrixServer(t *testing.T, controlled bool) (*osmiaServer, *client, string, func(string)) {
	t.Helper()
	dir := t.TempDir()
	var (
		s       *osmiaServer
		control func(string)
	)
	if controlled {
		recordServerConfig(t, configSingleNode)
		p, ctl := startControlled(t, []string{"--listen", listenAnyPort, "--data-dir", dir, "--auth"})
		ctl(`{"op":"clock","name":"` + faultOSClock + `","set":"` + clockStart + `"}`)
		ctl(`{"op":"resume"}`)
		s = awaitServer(t, p)
		control = ctl
	} else {
		dataDir := filepath.Join(dir, "data")
		dir = dataDir
		s = &osmiaServer{p: startOsmia(t, []string{"--in-memory", "--data-dir", dataDir, "--listen", listenAnyPort, "--auth"}, nil)}
		s.addr = s.p.awaitStarted(t)
		control = func(string) {}
	}
	t.Cleanup(func() {
		if code := s.stop(t); code != 0 {
			t.Errorf("auth matrix server exited with %d, want 0", code)
		}
	})
	rawAdmin, err := os.ReadFile(filepath.Join(dir, "admin-token"))
	if err != nil {
		t.Fatal(err)
	}
	adminTok := string(rawAdmin)
	return s, newBearerClient(t, s, adminTok), adminTok, control
}

type authMatrixClient struct {
	*client
	token string
	test  osmiav1connect.TestServiceClient
}

func newAuthMatrixClient(t *testing.T, s *osmiaServer, token string) authMatrixClient {
	t.Helper()
	var protocols http.Protocols
	protocols.SetUnencryptedHTTP2(true)
	tr := &http.Transport{Protocols: &protocols}
	t.Cleanup(tr.CloseIdleConnections)
	hc := &http.Client{Transport: headerTransport{
		base:   tr,
		header: http.Header{"Authorization": {"Bearer " + token}},
	}}
	cc := connect.NewClient(connecthttp.NewTransport(hc, s.baseURL(), connecthttp.WithGRPC(), connecthttp.WithReadMaxBytes(clientReadMaxBytes)))
	return authMatrixClient{
		client: &client{db: osmiav1connect.NewDatabaseServiceClient(cc), srv: s, mode: sendBatch},
		token:  token,
		test:   osmiav1connect.NewTestServiceClient(cc),
	}
}

func createRoleWithToken(t *testing.T, s *osmiaServer, admin *client, role, tokName string, grants ...string) *client {
	t.Helper()
	mc := createRoleMatrixClient(t, s, admin, role, tokName, grants...)
	return mc.client
}

func createRoleMatrixClient(t *testing.T, s *osmiaServer, admin *client, role, tokName string, grants ...string) authMatrixClient {
	t.Helper()
	rawTok, shaHex := makeBearerToken(t)
	stmts := []*osmiav1.SqlStep{sqlStep("CREATE ROLE " + role)}
	for _, g := range grants {
		stmts = append(stmts, sqlStep(g))
	}
	stmts = append(stmts, sqlStep("CREATE TOKEN "+tokName+" WITH (role = '"+role+"', sha256 = '"+shaHex+"')"))
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{Statements: stmts}); err != nil {
		t.Fatalf("createRoleWithToken(%s): %v", role, err)
	}
	return newAuthMatrixClient(t, s, rawTok)
}

func execCatalogErr(t *testing.T, c *client, stmts ...string) error {
	t.Helper()
	steps := make([]*osmiav1.SqlStep, len(stmts))
	for i, s := range stmts {
		steps[i] = sqlStep(s)
	}
	_, err := c.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{Statements: steps})
	return err
}

func drainQueryErr(t *testing.T, c *client, req *osmiav1.QueryRequest) error {
	t.Helper()
	st, err := c.db.Query(t.Context(), req)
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

func httpStatusUnauth(t *testing.T, s *osmiaServer, path string) int {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, s.baseURL()+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", path, err)
	}
	_ = res.Body.Close()
	return res.StatusCode
}

func assertPermDenied(t *testing.T, label string, err error) {
	t.Helper()
	if connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Errorf("%s = %v (code %s), want PermissionDenied", label, err, connect.CodeOf(err))
	}
}

func assertOK(t *testing.T, label string, err error) {
	t.Helper()
	if err != nil {
		t.Errorf("%s failed: %v", label, err)
	}
}

func TestAuthPrivilegeMatrixCompleteness(t *testing.T) {
	parallel(t)
	allStmts := statements.All()
	if len(allStmts) != 71 {
		t.Fatalf("statements.All() returned %d kinds, want 71; update authMatrixStatements", len(allStmts))
	}
	for _, k := range allStmts {
		if _, ok := authMatrixStatements[k]; !ok {
			t.Errorf("statement kind %s missing from authMatrixStatements", k.Name())
		}
	}
	if len(authMatrixStatements) != len(allStmts) {
		t.Errorf("authMatrixStatements has %d entries, want %d", len(authMatrixStatements), len(allStmts))
	}
	allViews := systemviews.All()
	if len(allViews) != 34 {
		t.Fatalf("systemviews.All() returned %d views, want 34; update authMatrixViews", len(allViews))
	}
	builtCount := 0
	for _, v := range allViews {
		spec, ok := authMatrixViews[v]
		if !ok {
			t.Errorf("system view %s missing from authMatrixViews", v.String())
			continue
		}
		if spec.built {
			builtCount++
		}
	}
	if builtCount != 27 {
		t.Errorf("authMatrixViews reports %d built views, want 27", builtCount)
	}
	if len(authMatrixEndpoints) != 14 {
		t.Errorf("authMatrixEndpoints has %d entries, want 14 (11 RPCs + 3 HTTP)", len(authMatrixEndpoints))
	}
}

func TestAuthPrivilegeMatrixCatalogAndAuthDDL(t *testing.T) {
	parallel(t)
	s, admin, _, _ := startAuthMatrixServer(t, false)
	if err := execCatalogErr(t, admin,
		"CREATE SCHEMA s1",
		"CREATE SCHEMA s2",
		"CREATE TABLE s2.parent (id INT64, label STRING, PRIMARY KEY (id))",
		"CREATE TABLE s1.pop (id INT64, PRIMARY KEY (id))",
		"CREATE STREAM s1.ev (kind STRING)",
		"CREATE STREAM s2.ev2 (kind STRING)",
		"CREATE QUEUE s1.q1 (kind STRING)",
		"CREATE CONSUMER s1.c1 ON s1.ev",
		"CREATE SCHEDULE s1.sc1 WITH (cron = '0 * * * *')",
		"CREATE TYPE s1.my_num AS INT64",
	); err != nil {
		t.Fatalf("setup catalog: %v", err)
	}
	admin.batch(t, sqlStep("INSERT INTO s1.pop (id) VALUES (1)"))

	noPriv := createRoleWithToken(t, s, admin, "r_nopriv", "t_nopriv")
	schemaCreator := createRoleWithToken(t, s, admin, "r_cr_schema", "t_cr_schema", "GRANT CREATE SCHEMA TO r_cr_schema")
	s1Creator := createRoleWithToken(t, s, admin, "r_s1_create", "t_s1_create", "GRANT CREATE ON SCHEMA s1 TO r_s1_create")
	s1Alter := createRoleWithToken(t, s, admin, "r_s1_alter", "t_s1_alter", "GRANT ALTER ON SCHEMA s1 TO r_s1_alter")
	s1Drop := createRoleWithToken(t, s, admin, "r_s1_drop", "t_s1_drop", "GRANT DROP ON SCHEMA s1 TO r_s1_drop")
	s1CreateAndS2Alter := createRoleWithToken(t, s, admin, "r_link_ddl", "t_link_ddl",
		"GRANT CREATE ON SCHEMA s1 TO r_link_ddl",
		"GRANT ALTER ON SCHEMA s2 TO r_link_ddl",
	)
	s1CreateSub := createRoleWithToken(t, s, admin, "r_cons_ddl", "t_cons_ddl",
		"GRANT CREATE ON SCHEMA s1 TO r_cons_ddl",
		"GRANT SUBSCRIBE ON STREAM s2.ev2 TO r_cons_ddl",
	)
	s1CreateOnlySub := createRoleWithToken(t, s, admin, "r_sub_only", "t_sub_only",
		"GRANT SUBSCRIBE ON STREAM s2.ev2 TO r_sub_only",
	)

	// Auth DDL (admin-only, including unbuilt TOKEN ISSUER statements).
	_, sampleHex := makeBearerToken(t)
	for _, stmt := range []string{
		"CREATE ROLE r_tmp",
		"DROP ROLE r_nopriv",
		"GRANT CREATE ON SCHEMA s1 TO r_nopriv",
		"REVOKE CREATE ON SCHEMA s1 FROM r_s1_create",
		"CREATE TOKEN t_tmp WITH (role = 'r_nopriv', sha256 = '" + sampleHex + "')",
		"ALTER TOKEN t_nopriv SET (sha256 = '" + sampleHex + "')",
		"DROP TOKEN t_nopriv",
		"CREATE TOKEN ISSUER iss1 WITH (jwks_url = 'https://example.invalid/jwks')",
		"ALTER TOKEN ISSUER iss1 SET (jwks_url = 'https://example.invalid/jwks2')",
		"DROP TOKEN ISSUER iss1",
	} {
		assertPermDenied(t, "non-admin "+stmt, execCatalogErr(t, s1Creator, stmt))
	}
	assertOK(t, "admin CREATE ROLE", execCatalogErr(t, admin, "CREATE ROLE r_adm_ok"))
	assertOK(t, "admin DROP ROLE", execCatalogErr(t, admin, "DROP ROLE r_adm_ok"))

	// Schema creation / drop.
	assertPermDenied(t, "CREATE SCHEMA without priv", execCatalogErr(t, noPriv, "CREATE SCHEMA s_denied"))
	assertOK(t, "CREATE SCHEMA with priv", execCatalogErr(t, schemaCreator, "CREATE SCHEMA s_ok"))

	// Object creation in s1.
	for _, stmt := range []string{
		"CREATE TYPE s1.t_new AS INT64",
		"CREATE TABLE s1.t_plain (id INT64, PRIMARY KEY (id))",
		"CREATE STREAM s1.st_new (kind STRING)",
		"CREATE QUEUE s1.q_new (kind STRING)",
		"CREATE SCHEDULE s1.sc_new WITH (cron = '0 * * * *')",
	} {
		assertPermDenied(t, "noPriv "+stmt, execCatalogErr(t, noPriv, stmt))
		assertOK(t, "s1Creator "+stmt, execCatalogErr(t, s1Creator, stmt))
	}

	// Inline LINK requires CREATE on s1 + ALTER on target schema s2.
	linkDDL := "CREATE TABLE s1.child (id INT64, pid INT64, LINK p (pid) TO s2.parent, PRIMARY KEY (id))"
	assertPermDenied(t, "CREATE TABLE LINK missing ALTER on s2", execCatalogErr(t, s1Creator, linkDDL))
	assertOK(t, "CREATE TABLE LINK with CREATE+ALTER", execCatalogErr(t, s1CreateAndS2Alter, linkDDL))

	// TTL referencing LINK requires SELECT on target table in addition to CREATE+ALTER.
	ttlLinkDDL := "CREATE TABLE s1.child_ttl (id INT64, pid INT64, LINK p (pid) TO s2.parent, PRIMARY KEY (id), TTL (p.label))"
	assertPermDenied(t, "CREATE TABLE TTL LINK missing SELECT on s2.parent", execCatalogErr(t, s1CreateAndS2Alter, ttlLinkDDL))

	// CREATE CONSUMER requires CREATE on consumer schema + SUBSCRIBE on stream.
	consDDL := "CREATE CONSUMER s1.c_cross ON s2.ev2"
	assertPermDenied(t, "CREATE CONSUMER missing SUBSCRIBE", execCatalogErr(t, s1Creator, consDDL))
	assertPermDenied(t, "CREATE CONSUMER missing CREATE", execCatalogErr(t, s1CreateOnlySub, consDDL))
	assertOK(t, "CREATE CONSUMER with CREATE+SUBSCRIBE", execCatalogErr(t, s1CreateSub, consDDL))

	// ALTER statements require ALTER on schema.
	for _, stmt := range []string{
		"ALTER TABLE s1.pop ADD COLUMN extra Nullable(INT64)",
		"ALTER STREAM s1.ev SET (max_age = '1 hour')",
		"ALTER QUEUE s1.q1 SET (max_deliver = 4)",
		"ALTER CONSUMER s1.c1 SET (max_deliver = 4)",
		"ALTER SCHEDULE s1.sc1 SET (cron = '30 * * * *')",
	} {
		assertPermDenied(t, "noPriv "+stmt, execCatalogErr(t, noPriv, stmt))
		assertOK(t, "s1Alter "+stmt, execCatalogErr(t, s1Alter, stmt))
	}

	// Data-existence independence: DROP ... IF EXISTS missing fails PERMISSION_DENIED without DROP.
	for _, stmt := range []string{
		"DROP SCHEMA IF EXISTS s_missing",
		"DROP TYPE IF EXISTS s1.missing",
		"DROP TABLE IF EXISTS s1.missing",
		"DROP STREAM IF EXISTS s1.missing",
		"DROP QUEUE IF EXISTS s1.missing",
		"DROP CONSUMER IF EXISTS s1.missing",
		"DROP SCHEDULE IF EXISTS s1.missing",
	} {
		assertPermDenied(t, "noPriv "+stmt, execCatalogErr(t, noPriv, stmt))
	}

	// DROP existing empty and populated objects succeeds with DROP on schema.
	for _, stmt := range []string{
		"DROP CONSUMER s1.c1",
		"DROP SCHEDULE s1.sc1",
		"DROP QUEUE s1.q1",
		"DROP STREAM s1.ev",
		"DROP TABLE s1.pop",
		"DROP TYPE s1.my_num",
	} {
		assertPermDenied(t, "noPriv "+stmt, execCatalogErr(t, noPriv, stmt))
		assertOK(t, "s1Drop "+stmt, execCatalogErr(t, s1Drop, stmt))
	}
	assertPermDenied(t, "noPriv DROP SCHEMA s_ok", execCatalogErr(t, noPriv, "DROP SCHEMA s_ok"))
	assertOK(t, "admin DROP SCHEMA s_ok", execCatalogErr(t, admin, "DROP SCHEMA s_ok"))
}

func TestAuthPrivilegeMatrixTableDMLAndLinks(t *testing.T) {
	parallel(t)
	s, admin, _, _ := startAuthMatrixServer(t, false)
	if err := execCatalogErr(t, admin,
		"CREATE TENANT TYPE tk_string AS STRING",
		"CREATE TABLE grand (id INT64, label STRING, PRIMARY KEY (id))",
		"CREATE TABLE parent (id INT64, gid INT64, INDEX (gid), LINK g (gid) TO grand ENFORCED, PRIMARY KEY (id))",
		"CREATE TABLE orders (id INT64, pid INT64, val INT64, seq INT64 AUTO_INCREMENT, INDEX (pid), LINK p (pid) TO parent ENFORCED, PRIMARY KEY (id))",
		"CREATE TABLE empty_t (id INT64, val INT64, PRIMARY KEY (id))",
		"CREATE TABLE ten_t (tn tk_string, id INT64, PRIMARY KEY (tn, id)) TENANT KEY (tn)",
	); err != nil {
		t.Fatalf("setup tables: %v", err)
	}
	admin.batch(t,
		sqlStep("INSERT INTO grand (id, label) VALUES (100, 'g100')"),
		sqlStep("INSERT INTO parent (id, gid) VALUES (10, 100)"),
		sqlStep("INSERT INTO orders (id, pid, val) VALUES (1, 10, 5)"),
	)

	insOnly := createRoleWithToken(t, s, admin, "r_ins", "t_ins", "GRANT INSERT ON TABLE public.orders TO r_ins", "GRANT INSERT ON TABLE public.empty_t TO r_ins")
	insUpd := createRoleWithToken(t, s, admin, "r_ins_upd", "t_ins_upd", "GRANT INSERT, UPDATE ON TABLE public.orders TO r_ins_upd")
	insUpdSel := createRoleWithToken(t, s, admin, "r_ius", "t_ius", "GRANT INSERT, UPDATE, SELECT ON TABLE public.orders TO r_ius")
	updOnly := createRoleWithToken(t, s, admin, "r_upd", "t_upd", "GRANT UPDATE ON TABLE public.orders TO r_upd", "GRANT UPDATE ON TABLE public.empty_t TO r_upd")
	delOnly := createRoleWithToken(t, s, admin, "r_del", "t_del", "GRANT DELETE ON TABLE public.orders TO r_del", "GRANT DELETE ON TABLE public.empty_t TO r_del")
	truncOnly := createRoleWithToken(t, s, admin, "r_trunc", "t_trunc", "GRANT TRUNCATE ON TABLE public.empty_t TO r_trunc")
	ordOnly := createRoleWithToken(t, s, admin, "r_ord", "t_ord", "GRANT SELECT ON TABLE public.orders TO r_ord")
	ordParent := createRoleWithToken(t, s, admin, "r_ord_par", "t_ord_par", "GRANT SELECT ON TABLE public.orders TO r_ord_par", "GRANT SELECT ON TABLE public.parent TO r_ord_par")
	ordAll := createRoleWithToken(t, s, admin, "r_ord_all", "t_ord_all", "GRANT SELECT ON TABLE public.orders TO r_ord_all", "GRANT SELECT ON TABLE public.parent TO r_ord_all", "GRANT SELECT ON TABLE public.grand TO r_ord_all")
	fenceOnly := createRoleWithToken(t, s, admin, "r_fence", "t_fence", "GRANT FENCE ON TENANT TYPE tk_string TO r_fence")
	purgeOnly := createRoleWithToken(t, s, admin, "r_purge", "t_purge", "GRANT PURGE ON TENANT TYPE tk_string TO r_purge")

	// Plain INSERT + RETURNING (empty and populated) succeeds without SELECT; SET AUTO_INCREMENT requires INSERT.
	assertPermDenied(t, "updOnly INSERT", execTxErr(t, updOnly, "INSERT INTO orders (id, pid, val) VALUES (2, 10, 1)"))
	assertOK(t, "insOnly INSERT populated", execTxErr(t, insOnly, "INSERT INTO orders (id, pid, val) VALUES (2, 10, 1)"))
	assertOK(t, "insOnly INSERT empty RETURNING", execTxErr(t, insOnly, "INSERT INTO empty_t (id, val) VALUES (1, 1) RETURNING id"))
	assertOK(t, "insOnly SET AUTO_INCREMENT", execTxErr(t, insOnly, "SET AUTO_INCREMENT ON orders (seq) = 100"))
	assertPermDenied(t, "updOnly SET AUTO_INCREMENT", execTxErr(t, updOnly, "SET AUTO_INCREMENT ON orders (seq) = 200"))

	// Owner Decision #2: excluded.* and constant SET need INSERT+UPDATE only; target-column refs need SELECT.
	assertPermDenied(t, "insOnly upsert constant", execTxErr(t, insOnly, "INSERT INTO orders (id, pid, val) VALUES (2, 10, 7) ON CONFLICT (id) DO UPDATE SET val = 7"))
	assertOK(t, "insUpd upsert constant", execTxErr(t, insUpd, "INSERT INTO orders (id, pid, val) VALUES (2, 10, 7) ON CONFLICT (id) DO UPDATE SET val = 7"))
	assertOK(t, "insUpd upsert excluded", execTxErr(t, insUpd, "INSERT INTO orders (id, pid, val) VALUES (2, 10, 8) ON CONFLICT (id) DO UPDATE SET val = excluded.val"))
	assertPermDenied(t, "insUpd upsert target SET", execTxErr(t, insUpd, "INSERT INTO orders (id, pid, val) VALUES (2, 10, 8) ON CONFLICT (id) DO UPDATE SET val = orders.val + 1"))
	assertPermDenied(t, "insUpd upsert target WHERE", execTxErr(t, insUpd, "INSERT INTO orders (id, pid, val) VALUES (2, 10, 8) ON CONFLICT (id) DO UPDATE SET val = 9 WHERE orders.val > 0"))
	assertPermDenied(t, "insUpd upsert RETURNING", execTxErr(t, insUpd, "INSERT INTO orders (id, pid, val) VALUES (2, 10, 8) ON CONFLICT (id) DO UPDATE SET val = 9 RETURNING val"))
	assertOK(t, "insUpdSel upsert target SET", execTxErr(t, insUpdSel, "INSERT INTO orders (id, pid, val) VALUES (2, 10, 8) ON CONFLICT (id) DO UPDATE SET val = orders.val + 1"))

	// UPDATE / DELETE constant vs target-column references (empty and populated).
	assertOK(t, "updOnly UPDATE empty", execTxErr(t, updOnly, "UPDATE empty_t SET val = 2"))
	assertPermDenied(t, "updOnly UPDATE WHERE empty", execTxErr(t, updOnly, "UPDATE empty_t SET val = 2 WHERE id = 1"))
	assertOK(t, "updOnly UPDATE populated", execTxErr(t, updOnly, "UPDATE orders SET val = 10"))
	assertPermDenied(t, "updOnly UPDATE target expr", execTxErr(t, updOnly, "UPDATE orders SET val = val + 1"))
	assertPermDenied(t, "updOnly UPDATE RETURNING", execTxErr(t, updOnly, "UPDATE orders SET val = 11 RETURNING val"))
	assertOK(t, "delOnly DELETE empty", execTxErr(t, delOnly, "DELETE FROM empty_t"))
	assertPermDenied(t, "delOnly DELETE WHERE empty", execTxErr(t, delOnly, "DELETE FROM empty_t WHERE id = 1"))
	assertPermDenied(t, "delOnly DELETE RETURNING", execTxErr(t, delOnly, "DELETE FROM orders RETURNING id"))
	assertPermDenied(t, "delOnly TRUNCATE", execTxErr(t, delOnly, "TRUNCATE TABLE empty_t"))
	assertOK(t, "truncOnly TRUNCATE", execTxErr(t, truncOnly, "TRUNCATE TABLE empty_t"))

	// EXPLAIN requires underlying statement privileges.
	assertPermDenied(t, "updOnly EXPLAIN SELECT", drainQueryErr(t, updOnly, &osmiav1.QueryRequest{Sql: "EXPLAIN SELECT id FROM orders"}))
	assertOK(t, "ordOnly EXPLAIN SELECT", drainQueryErr(t, ordOnly, &osmiav1.QueryRequest{Sql: "EXPLAIN SELECT id FROM orders"}))

	// ENFORCED LINK PK-shortcut and multi-hop links require SELECT on every hop.
	assertPermDenied(t, "ordOnly PK-shortcut o.p.id", drainQueryErr(t, ordOnly, &osmiav1.QueryRequest{Sql: "SELECT o.p.id FROM orders AS o"}))
	assertOK(t, "ordParent PK-shortcut o.p.id", drainQueryErr(t, ordParent, &osmiav1.QueryRequest{Sql: "SELECT o.p.id FROM orders AS o"}))
	assertPermDenied(t, "ordParent multi-hop o.p.g.id", drainQueryErr(t, ordParent, &osmiav1.QueryRequest{Sql: "SELECT o.p.g.id FROM orders AS o"}))
	assertOK(t, "ordAll multi-hop o.p.g.id", drainQueryErr(t, ordAll, &osmiav1.QueryRequest{Sql: "SELECT o.p.g.id FROM orders AS o"}))
	assertOK(t, "ordAll projection o.p.(g.(id))", drainQueryErr(t, ordAll, &osmiav1.QueryRequest{Sql: "SELECT o.p.(g.(id)) FROM orders AS o"}))

	// Tenant lifecycle: FENCE/UNFENCE require FENCE; PURGE requires PURGE.
	ft := fenceToken("m-t1")
	assertPermDenied(t, "purgeOnly FENCE TENANT", execTxErrTenant(t, purgeOnly, tenantKey("m-t1"), ft, "FENCE TENANT"))
	assertOK(t, "fenceOnly FENCE TENANT", execTxErrTenant(t, fenceOnly, tenantKey("m-t1"), ft, "FENCE TENANT"))
	assertPermDenied(t, "purgeOnly UNFENCE TENANT", execTxErrTenant(t, purgeOnly, tenantKey("m-t1"), ft, "UNFENCE TENANT"))
	assertOK(t, "fenceOnly UNFENCE TENANT", execTxErrTenant(t, fenceOnly, tenantKey("m-t1"), ft, "UNFENCE TENANT"))
	assertPermDenied(t, "fenceOnly PURGE TENANT", execTxErrTenant(t, fenceOnly, tenantKey("m-t1"), "", "PURGE TENANT"))
	assertOK(t, "purgeOnly PURGE TENANT", execTxErrTenant(t, purgeOnly, tenantKey("m-t1"), "", "PURGE TENANT"))

	// Unbuilt KILL QUERY / ALTER CLUSTER deny non-admin before UNIMPLEMENTED.
	_, kqErr := ordAll.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "KILL QUERY 'q1'"})
	assertPermDenied(t, "ordAll KILL QUERY", kqErr)
	if _, err := admin.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "KILL QUERY 'q1'"}); connect.CodeOf(err) != connect.CodeUnimplemented {
		t.Errorf("admin KILL QUERY = %v, want Unimplemented", err)
	}
	_, acErr := ordAll.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "ALTER CLUSTER SET (min_version = '0.1.0')"})
	assertPermDenied(t, "ordAll ALTER CLUSTER", acErr)
	if _, err := admin.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "ALTER CLUSTER SET (min_version = '0.1.0')"}); connect.CodeOf(err) != connect.CodeUnimplemented {
		t.Errorf("admin ALTER CLUSTER = %v, want Unimplemented", err)
	}
}

func execTxErr(t *testing.T, c *client, stmts ...string) error {
	t.Helper()
	return execTxErrTenant(t, c, nil, "", stmts...)
}

func execTxErrTenant(t *testing.T, c *client, tn *osmiav1.TenantKey, fence string, stmts ...string) error {
	t.Helper()
	steps := make([]*osmiav1.SqlStep, len(stmts))
	for i, s := range stmts {
		steps[i] = sqlStep(s)
	}
	_, err := c.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{Tenant: tn, FenceToken: fence, Steps: steps})
	return err
}

func TestAuthPrivilegeMatrixStreamsConsumersSchedules(t *testing.T) {
	parallel(t)
	s, admin, _, _ := startAuthMatrixServer(t, false)
	if err := execCatalogErr(t, admin,
		"CREATE TENANT TYPE tk_string AS STRING",
		"CREATE STREAM s (kind STRING, payload BYTES)",
		"CREATE QUEUE q (kind STRING, payload BYTES) WITH (ack_wait = '10 seconds', max_deliver = 3)",
		"CREATE CONSUMER c ON s WITH (ack_wait = '10 seconds', max_deliver = 3)",
		"CREATE SCHEDULE sc WITH (cron = '0 * * * *', ack_wait = '10 seconds', max_deliver = 3)",
		"CREATE STREAM ts (tn tk_string, kind STRING, payload BYTES) TENANT KEY (tn)",
		"CREATE CONSUMER tc ON ts WITH (ack_wait = '10 seconds', max_deliver = 3)",
	); err != nil {
		t.Fatalf("setup events: %v", err)
	}

	emitter := createRoleWithToken(t, s, admin, "r_emit", "t_emit", "GRANT EMIT ON STREAM public.s TO r_emit", "GRANT EMIT ON QUEUE public.q TO r_emit")
	asyncEmit := createRoleWithToken(t, s, admin, "r_async", "t_async", "GRANT EMIT ASYNC ON STREAM public.ts TO r_async", "GRANT ANY TENANT ON TENANT TYPE tk_string TO r_async")
	consumer := createRoleWithToken(t, s, admin, "r_cons", "t_cons", "GRANT CONSUME ON CONSUMER public.c TO r_cons", "GRANT CONSUME ON QUEUE public.q TO r_cons", "GRANT CONSUME ON SCHEDULE public.sc TO r_cons")
	seeker := createRoleWithToken(t, s, admin, "r_seek", "t_seek", "GRANT SEEK ON CONSUMER public.c TO r_seek")
	trunc := createRoleWithToken(t, s, admin, "r_ev_trunc", "t_ev_trunc", "GRANT TRUNCATE ON STREAM public.s TO r_ev_trunc", "GRANT TRUNCATE ON QUEUE public.q TO r_ev_trunc")
	trigger := createRoleWithToken(t, s, admin, "r_trig", "t_trig", "GRANT TRIGGER ON SCHEDULE public.sc TO r_trig")
	dlqIns := createRoleWithToken(t, s, admin, "r_dlq_ins", "t_dlq_ins", "GRANT INSERT ON CONSUMER public.c TO r_dlq_ins")
	dlqRedrive := createRoleWithToken(t, s, admin, "r_dlq_red", "t_dlq_red", "GRANT REDRIVE ON CONSUMER public.c TO r_dlq_red")
	dlqDel := createRoleWithToken(t, s, admin, "r_dlq_del", "t_dlq_del", "GRANT DELETE ON CONSUMER public.c TO r_dlq_del")
	pauser := createRoleWithToken(t, s, admin, "r_pause", "t_pause", "GRANT PAUSE ON CONSUMER public.c TO r_pause", "GRANT PAUSE ON QUEUE public.q TO r_pause", "GRANT PAUSE ON SCHEDULE public.sc TO r_pause")
	dropOutbox := createRoleWithToken(t, s, admin, "r_drop_ob", "t_drop_ob", "GRANT ANY TENANT, PURGE ON TENANT TYPE tk_string TO r_drop_ob")
	noPriv := createRoleWithToken(t, s, admin, "r_none", "t_none")

	// EMIT, EMIT ASYNC, CANCEL, TRIGGER, SEEK, TRUNCATE.
	assertPermDenied(t, "consumer EMIT", execTxErr(t, consumer, "EMIT INTO s (kind, payload) VALUES ('a', X'01')"))
	res := emitter.batch(t,
		sqlStep("EMIT INTO s (kind, payload) VALUES ('a', X'01')"),
		sqlStep("EMIT INTO s (kind, payload) VALUES ('later', X'02') VISIBLE AFTER INTERVAL '1 hour' RETURNING _receipt"),
		sqlStep("EMIT INTO q (kind, payload) VALUES ('qa', X'03')"),
	)
	schedRec := receiptOf(t, res[1]).GetStringValue()
	assertPermDenied(t, "consumer CANCEL", execTxErr(t, consumer, "CANCEL ON s RECEIPT '"+schedRec+"'"))
	assertOK(t, "emitter Extend scheduled", func() error {
		_, err := emitter.db.Extend(t.Context(), &osmiav1.ExtendRequest{Receipt: schedRec, Target: &osmiav1.ExtendRequest_Scheduled{Scheduled: "s"}})
		return err
	}())
	assertPermDenied(t, "consumer Extend scheduled", func() error {
		_, err := consumer.db.Extend(t.Context(), &osmiav1.ExtendRequest{Receipt: schedRec, Target: &osmiav1.ExtendRequest_Scheduled{Scheduled: "s"}})
		return err
	}())
	assertOK(t, "emitter CANCEL", execTxErr(t, emitter, "CANCEL ON s RECEIPT '"+schedRec+"'"))

	assertPermDenied(t, "emitter EMIT ASYNC", execTxErrTenant(t, emitter, tenantKey("t1"), "", "EMIT ASYNC INTO ts (tn, kind, payload) VALUES ('t2', 'x', X'01')"))
	assertOK(t, "asyncEmit EMIT ASYNC", execTxErrTenant(t, asyncEmit, tenantKey("t1"), "", "EMIT ASYNC INTO ts (tn, kind, payload) VALUES ('t2', 'x', X'01')"))

	assertPermDenied(t, "emitter TRIGGER SCHEDULE", execTxErr(t, emitter, "TRIGGER SCHEDULE sc"))
	assertOK(t, "trigger TRIGGER SCHEDULE", execTxErr(t, trigger, "TRIGGER SCHEDULE sc"))

	// Consume authorized SubscribeResult vs unauthorized zero-frame rejection.
	unauthSub := emitter.consume(t, "c")
	if err := unauthSub.end(t); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Errorf("unauthorized Consume(c) = %v, want PermissionDenied", err)
	}
	csC := consumer.consume(t, "c")
	csC.awaitSubscribed(t)
	csC.credit(t, 1)
	deliv := csC.next(t)
	rec := deliv.GetReceipt()

	assertPermDenied(t, "emitter Extend delivery", func() error {
		_, err := emitter.db.Extend(t.Context(), &osmiav1.ExtendRequest{Receipt: rec, Target: &osmiav1.ExtendRequest_Delivery{Delivery: "c"}})
		return err
	}())
	assertOK(t, "consumer Extend delivery", func() error {
		_, err := consumer.db.Extend(t.Context(), &osmiav1.ExtendRequest{Receipt: rec, Target: &osmiav1.ExtendRequest_Delivery{Delivery: "c"}})
		return err
	}())

	// Settlement statements require CONSUME.
	for _, stmt := range []string{
		"NAK ON c '" + rec + "'",
		"DEFER ON c '" + rec + "' DELAY INTERVAL '1 second'",
		"TERM ON c '" + rec + "'",
		"ACK ON c '" + rec + "'",
	} {
		assertPermDenied(t, "emitter "+stmt, execTxErr(t, emitter, stmt))
	}
	assertOK(t, "consumer ACK", execTxErr(t, consumer, "ACK ON c '"+rec+"'"))

	// Dead-letter operations.
	assertPermDenied(t, "noPriv INSERT dead_letters", execTxErr(t, noPriv, "INSERT INTO dead_letters(c) (kind, payload) VALUES ('d', X'01')"))
	assertOK(t, "dlqIns INSERT dead_letters", execTxErr(t, dlqIns, "INSERT INTO dead_letters(c) (kind, payload) VALUES ('d', X'01')"))
	assertPermDenied(t, "dlqIns REDRIVE dead_letters", execTxErr(t, dlqIns, "REDRIVE FROM dead_letters(c)"))
	assertOK(t, "dlqRedrive REDRIVE dead_letters", execTxErr(t, dlqRedrive, "REDRIVE FROM dead_letters(c)"))
	assertPermDenied(t, "dlqRedrive DELETE dead_letters", execTxErr(t, dlqRedrive, "DELETE FROM dead_letters(c)"))
	assertOK(t, "dlqDel DELETE dead_letters", execTxErr(t, dlqDel, "DELETE FROM dead_letters(c)"))

	// SEEK and TRUNCATE.
	assertPermDenied(t, "consumer SEEK", execTxErr(t, consumer, "SEEK CONSUMER c TO EARLIEST"))
	assertOK(t, "seeker SEEK", execTxErr(t, seeker, "SEEK CONSUMER c TO EARLIEST"))
	assertPermDenied(t, "emitter TRUNCATE STREAM", execTxErr(t, emitter, "TRUNCATE STREAM s"))
	assertOK(t, "trunc TRUNCATE STREAM", execTxErr(t, trunc, "TRUNCATE STREAM s"))
	assertPermDenied(t, "emitter TRUNCATE QUEUE", execTxErr(t, emitter, "TRUNCATE QUEUE q"))
	assertOK(t, "trunc TRUNCATE QUEUE", execTxErr(t, trunc, "TRUNCATE QUEUE q"))

	// Control statements.
	for _, stmt := range []string{"PAUSE CONSUMER c", "RESUME CONSUMER c", "PAUSE QUEUE q", "RESUME QUEUE q", "PAUSE SCHEDULE sc", "RESUME SCHEDULE sc"} {
		_, dErr := consumer.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: stmt})
		assertPermDenied(t, "consumer Control("+stmt+")", dErr)
		_, okErr := pauser.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: stmt})
		assertOK(t, "pauser Control("+stmt+")", okErr)
	}
	for _, stmt := range []string{"PAUSE OUTBOX", "RESUME OUTBOX", "DROP OUTBOX FROM GLOBAL"} {
		_, dErr := dropOutbox.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: stmt})
		assertPermDenied(t, "non-admin Control("+stmt+")", dErr)
		_, okErr := admin.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: stmt})
		assertOK(t, "admin Control("+stmt+")", okErr)
	}
	_, dropErr := dropOutbox.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "DROP OUTBOX TO TENANT tk_string 't2'"})
	assertOK(t, "dropOutbox tenant Control", dropErr)
}

func TestAuthPrivilegeMatrixSystemViewsTN3(t *testing.T) {
	parallel(t)
	s, admin, _, _ := startAuthMatrixServer(t, false)
	if err := execCatalogErr(t, admin, "CREATE TENANT TYPE tk_string AS STRING"); err != nil {
		t.Fatal(err)
	}
	emptyRole := createRoleWithToken(t, s, admin, "r_empty", "t_empty")
	readAll := createRoleWithToken(t, s, admin, "r_read_all", "t_read_all", "GRANT read_all TO r_read_all")
	monitor := createRoleWithToken(t, s, admin, "r_monitor", "t_monitor", "GRANT monitor TO r_monitor")
	tenRole := createRoleWithToken(t, s, admin, "r_ten_sv", "t_ten_sv",
		"GRANT ANY TENANT ON TENANT TYPE tk_string TO r_ten_sv",
		"GRANT SELECT ON TABLE system.table_tenants TO r_ten_sv",
		"GRANT SELECT ON TABLE system.stream_tenants TO r_ten_sv",
		"GRANT SELECT ON TABLE system.queue_tenants TO r_ten_sv",
		"GRANT SELECT ON TABLE system.consumer_tenants TO r_ten_sv",
		"GRANT SELECT ON TABLE system.auto_increments TO r_ten_sv",
	)

	for _, v := range systemviews.All() {
		spec := authMatrixViews[v]
		name := v.String()
		t.Run(v.Name(), func(t *testing.T) {
			if !spec.built {
				// Unbuilt views reject unauthorized roles before UNIMPLEMENTED.
				sql := "SELECT * FROM " + name
				if spec.mode3 && !spec.mode2 {
					sql = "CROSS TENANT " + sql
				}
				assertPermDenied(t, "empty "+sql, drainQueryErr(t, emptyRole, &osmiav1.QueryRequest{Sql: sql}))
				if err := drainQueryErr(t, admin, &osmiav1.QueryRequest{Sql: sql}); connect.CodeOf(err) != connect.CodeUnimplemented {
					t.Errorf("admin unbuilt %s = %v, want Unimplemented", sql, err)
				}
				return
			}
			if spec.mode2 {
				req := &osmiav1.QueryRequest{Sql: "SELECT * FROM " + name}
				assertPermDenied(t, "empty mode2 "+name, drainQueryErr(t, emptyRole, req))
				assertOK(t, "admin mode2 "+name, drainQueryErr(t, admin, req))
				switch spec.category {
				case "1A":
					assertOK(t, "read_all mode2 "+name, drainQueryErr(t, readAll, req))
				case "1B":
					assertPermDenied(t, "read_all mode2 "+name, drainQueryErr(t, readAll, req))
					assertOK(t, "monitor mode2 "+name, drainQueryErr(t, monitor, req))
				case "2", "4":
					assertPermDenied(t, "read_all mode2 "+name, drainQueryErr(t, readAll, req))
					assertOK(t, "monitor mode2 "+name, drainQueryErr(t, monitor, req))
				}
			}
			if spec.mode1 {
				req := &osmiav1.QueryRequest{Tenant: tenantKey("sv-t1"), Sql: "SELECT * FROM " + name}
				assertPermDenied(t, "empty mode1 "+name, drainQueryErr(t, emptyRole, req))
				assertOK(t, "tenRole mode1 "+name, drainQueryErr(t, tenRole, req))
			}
			if spec.mode3 {
				req := &osmiav1.QueryRequest{Sql: "CROSS TENANT SELECT * FROM " + name}
				assertPermDenied(t, "empty mode3 "+name, drainQueryErr(t, emptyRole, req))
				assertPermDenied(t, "read_all mode3 "+name, drainQueryErr(t, readAll, req))
				assertOK(t, "monitor mode3 "+name, drainQueryErr(t, monitor, req))
				assertOK(t, "admin mode3 "+name, drainQueryErr(t, admin, req))
			}
		})
	}
}

func TestAuthPrivilegeMatrixRPCsJobsAndReplayConfidentiality(t *testing.T) {
	parallel(t)
	s, admin, adminTok, _ := startAuthMatrixServer(t, false)
	adminMatrix := newAuthMatrixClient(t, s, adminTok)
	if err := execCatalogErr(t, admin,
		"CREATE TENANT TYPE tk_string AS STRING",
		"CREATE SCHEMA s1",
		"CREATE TABLE s1.secret_tbl (tn tk_string, id INT64, PRIMARY KEY (tn, id)) TENANT KEY (tn)",
		"CREATE SCHEMA s2",
		"CREATE TABLE s2.other_tbl (tn tk_string, id INT64, PRIMARY KEY (tn, id)) TENANT KEY (tn)",
	); err != nil {
		t.Fatal(err)
	}
	app := createRoleMatrixClient(t, s, admin, "r_app", "t_app",
		"GRANT ANY TENANT ON TENANT TYPE tk_string TO r_app",
		"GRANT SELECT, INSERT ON TABLE s1.secret_tbl TO r_app",
	)
	other := createRoleMatrixClient(t, s, admin, "r_other", "t_other",
		"GRANT ANY TENANT ON TENANT TYPE tk_string TO r_other",
	)
	otherWithS2 := createRoleMatrixClient(t, s, admin, "r_other_s2", "t_other_s2",
		"GRANT ANY TENANT ON TENANT TYPE tk_string TO r_other_s2",
		"GRANT INSERT ON TABLE s2.other_tbl TO r_other_s2",
	)
	monitor := createRoleMatrixClient(t, s, admin, "r_mon", "t_mon", "GRANT monitor TO r_mon")

	// HTTP endpoints: /metrics (401/403/200), /healthz (200), /readyz (200).
	if got := httpStatusUnauth(t, s, "/metrics"); got != http.StatusUnauthorized {
		t.Errorf("unauth /metrics = %d, want 401", got)
	}
	if got := metricsStatusWithBearer(t, s, app.token); got != http.StatusForbidden {
		t.Errorf("app /metrics = %d, want 403", got)
	}
	if got := metricsStatusWithBearer(t, s, monitor.token); got != http.StatusOK {
		t.Errorf("monitor /metrics = %d, want 200", got)
	}
	if got := metricsStatusWithBearer(t, s, adminTok); got != http.StatusOK {
		t.Errorf("admin /metrics = %d, want 200", got)
	}
	if got := httpStatusUnauth(t, s, "/healthz"); got != http.StatusOK {
		t.Errorf("/healthz = %d, want 200", got)
	}
	if got := httpStatusUnauth(t, s, "/readyz"); got != http.StatusOK {
		t.Errorf("/readyz = %d, want 200", got)
	}

	// GetServerInfo, TestService, StartJob, ControlJob.
	unauth := newAuthMatrixClient(t, s, "")
	if _, err := unauth.db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{}); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Errorf("unauth GetServerInfo = %v, want Unauthenticated", err)
	}
	if _, err := app.db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{}); err != nil {
		t.Errorf("app GetServerInfo = %v", err)
	}
	if _, err := app.test.GetClock(t.Context(), &osmiav1.GetClockRequest{}); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Errorf("app TestService.GetClock = %v, want PermissionDenied", err)
	}
	if _, err := adminMatrix.test.GetClock(t.Context(), &osmiav1.GetClockRequest{}); err != nil {
		t.Errorf("admin TestService.GetClock = %v", err)
	}
	if _, err := other.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Tenant: tenantKey("t1"), Sql: "START JOB INSERT INTO s1.secret_tbl (id) VALUES (1)"}); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Errorf("other StartJob = %v, want PermissionDenied", err)
	}
	if _, err := other.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: "PAUSE JOB 'j1'"}); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Errorf("other ControlJob = %v, want PermissionDenied", err)
	}
	if _, err := admin.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: "PAUSE JOB 'j1'"}); connect.CodeOf(err) != connect.CodeUnimplemented {
		t.Errorf("admin ControlJob = %v, want Unimplemented", err)
	}

	// Seed recorded keys for 2x2 confidentiality matrix.
	seedKey := "k-conf-batch"
	if out := app.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:         tenantKey("t1"),
		IdempotencyKey: seedKey,
		IdempotencyTtl: durationpb.New(time.Hour),
		Steps:          []*osmiav1.SqlStep{sqlStep("INSERT INTO s1.secret_tbl (id) VALUES (1)")},
	}); out.code != 0 {
		t.Fatalf("seed ExecuteTx: %s", out)
	}
	assertIdentical2x2 := func(label string, probe func(key, sql string) outcome, sameSQL, mutatedSQL, key string, forbidden []string) {
		t.Helper()
		cells := []struct {
			name string
			out  outcome
		}{
			{"key+same", probe(key, sameSQL)},
			{"key+mutated", probe(key, mutatedSQL)},
			{"nokey+same", probe("", sameSQL)},
			{"nokey+mutated", probe("", mutatedSQL)},
		}
		base := cells[0].out
		for _, cell := range cells {
			if cell.out.code != connect.CodePermissionDenied {
				t.Errorf("%s [%s] code = %s, want PermissionDenied (%s)", label, cell.name, cell.out.code, cell.out)
			}
			if cell.out.code != base.code || cell.out.reason != base.reason || !maps.Equal(cell.out.metadata, base.metadata) {
				t.Errorf("%s [%s] = (code=%s reason=%q meta=%v), want identical to [key+same] (code=%s reason=%q meta=%v)",
					label, cell.name, cell.out.code, cell.out.reason, cell.out.metadata, base.code, base.reason, base.metadata)
			}
			if cell.out.reason == "IDEMPOTENCY_KEY_REUSED" {
				t.Errorf("%s [%s] leaked IDEMPOTENCY_KEY_REUSED", label, cell.name)
			}
			for _, bad := range forbidden {
				if strings.Contains(cell.out.message, bad) || strings.Contains(cell.out.response, bad) {
					t.Errorf("%s [%s] leaked %q", label, cell.name, bad)
				}
			}
		}
	}
	assertIdentical2x2("ExecuteTx unauthorized", func(k, sql string) outcome {
		req := &osmiav1.ExecuteTxRequest{
			Tenant:         tenantKey("t1"),
			IdempotencyKey: k,
			Steps:          []*osmiav1.SqlStep{sqlStep(sql)},
		}
		if k != "" {
			req.IdempotencyTtl = durationpb.New(time.Hour)
		}
		return other.executeTx(t, req)
	}, "INSERT INTO s2.other_tbl (id) VALUES (1)", "INSERT INTO s2.other_tbl (id) VALUES (999)", seedKey, []string{"secret_tbl", "s1", seedKey})
	// Distinct-table probe by caller authorized on s2.other_tbl still hides s1.secret_tbl and seedKey.
	if out := otherWithS2.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:         tenantKey("t1"),
		IdempotencyKey: seedKey,
		IdempotencyTtl: durationpb.New(time.Hour),
		Steps:          []*osmiav1.SqlStep{sqlStep("INSERT INTO s2.other_tbl (id) VALUES (5)")},
	}); out.code != connect.CodePermissionDenied || out.reason == "IDEMPOTENCY_KEY_REUSED" || strings.Contains(out.message, "secret_tbl") || strings.Contains(out.message, seedKey) {
		t.Errorf("authorized distinct-table probe = %s, want generic PermissionDenied without leakage", out)
	}

	// Repeat 2x2 confidentiality matrix on ExecuteCatalogTx.
	catKey := "k-conf-cat"
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		IdempotencyKey: catKey,
		IdempotencyTtl: durationpb.New(time.Hour),
		Statements:     []*osmiav1.SqlStep{sqlStep("CREATE TABLE s1.cat_secret (id INT64, PRIMARY KEY (id))")},
	}); err != nil {
		t.Fatal(err)
	}
	assertIdentical2x2("ExecuteCatalogTx unauthorized", func(k, sql string) outcome {
		req := &osmiav1.ExecuteCatalogTxRequest{
			IdempotencyKey: k,
			Statements:     []*osmiav1.SqlStep{sqlStep(sql)},
		}
		if k != "" {
			req.IdempotencyTtl = durationpb.New(time.Hour)
		}
		res, err := other.db.ExecuteCatalogTx(t.Context(), req)
		return outcomeOf(t, "ExecuteCatalogTx", res, err)
	}, "CREATE TABLE s2.cat_other (id INT64, PRIMARY KEY (id))", "CREATE TABLE s2.cat_other2 (id INT64, PRIMARY KEY (id))", catKey, []string{"cat_secret", "s1", catKey})

	// Repeat 2x2 confidentiality matrix on Transaction after REVOKE INSERT.
	txKey := "k-conf-tx"
	txSeed := app.begin(t, &osmiav1.BeginTx{
		Tenant:         tenantKey("t1"),
		IdempotencyKey: txKey,
		IdempotencyTtl: durationpb.New(time.Hour),
	})
	if out, _ := txSeed.call(t, "Execute", executeMessage(sqlStep("INSERT INTO s1.secret_tbl (id) VALUES (2)"))); out.code != 0 {
		t.Fatalf("seed interactive tx: %s", out)
	}
	if out, _ := txSeed.call(t, "Commit", commitMessage); out.code != 0 {
		t.Fatalf("commit interactive tx: %s", out)
	}
	if err := execCatalogErr(t, admin, "REVOKE INSERT ON TABLE s1.secret_tbl FROM r_app"); err != nil {
		t.Fatal(err)
	}
	assertIdentical2x2("Transaction revoked replay", func(k, sql string) outcome {
		b := &osmiav1.BeginTx{Tenant: tenantKey("t1"), IdempotencyKey: k}
		if k != "" {
			b.IdempotencyTtl = durationpb.New(time.Hour)
		}
		st := app.transaction(t)
		out, _ := st.call(t, "BeginTx", beginMessage(b))
		if out.code != 0 {
			return out
		}
		out, _ = st.call(t, "Execute", executeMessage(sqlStep(sql)))
		return out
	}, "INSERT INTO s1.secret_tbl (id) VALUES (2)", "INSERT INTO s1.secret_tbl (id) VALUES (888)", txKey, []string{txKey})
}

func TestAuthPrivilegeMatrixCombined9StagePrecedence(t *testing.T) {
	parallel(t)
	s, admin, adminTok, control := startAuthMatrixServer(t, true)
	if err := execCatalogErr(t, admin,
		"CREATE TENANT TYPE tk_string AS STRING",
		"CREATE TABLE t (tn tk_string, id INT64, PRIMARY KEY (tn, id)) TENANT KEY (tn)",
		"CREATE STREAM st (tn tk_string, kind STRING) TENANT KEY (tn)",
		"CREATE CONSUMER c ON st",
		"CREATE TABLE drop_me (id INT64, PRIMARY KEY (id))",
	); err != nil {
		t.Fatal(err)
	}
	app := createRoleWithToken(t, s, admin, "r_prec_app", "t_prec_app",
		"GRANT ANY TENANT ON TENANT TYPE tk_string TO r_prec_app",
		"GRANT INSERT ON TABLE public.t TO r_prec_app",
	)
	noPriv := createRoleWithToken(t, s, admin, "r_prec_none", "t_prec_none")
	unauth := newBearerClient(t, s, "")

	// Fence tenant f1 and activate DISK_FULL simultaneously.
	ft := fenceToken("f1")
	admin.fenceOf(t, "FENCE TENANT", "f1", ft, sqlStep("FENCE TENANT"))
	stopBytes := diskStopBytesWithBearer(t, s, adminTok)
	control(fmt.Sprintf(`{"op":"space","name":"disk_space","mode":"avail","avail_bytes":%d}`, stopBytes/2))
	defer control(`{"op":"space","name":"disk_space","mode":"clear"}`)

	// Stage 1-2: UNAUTHENTICATED beats PERMISSION_DENIED, TENANT_FENCED, and DISK_FULL.
	if out := unauth.executeTx(t, &osmiav1.ExecuteTxRequest{Tenant: tenantKey("f1"), Steps: []*osmiav1.SqlStep{sqlStep("INSERT INTO t (id) VALUES (1)")}}); out.code != connect.CodeUnauthenticated {
		t.Errorf("unauth ExecuteTx = %s, want Unauthenticated", out)
	}
	if _, err := unauth.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{Statements: []*osmiav1.SqlStep{sqlStep("CREATE TABLE nope (id INT64, PRIMARY KEY (id))")}}); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Errorf("unauth ExecuteCatalogTx = %v, want Unauthenticated", err)
	}
	if _, err := unauth.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "PAUSE CONSUMER c"}); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Errorf("unauth Control = %v, want Unauthenticated", err)
	}

	// Stage 3-5: PERMISSION_DENIED beats TENANT_FENCED and DISK_FULL across RPCs.
	if out := noPriv.executeTx(t, &osmiav1.ExecuteTxRequest{Tenant: tenantKey("f1"), Steps: []*osmiav1.SqlStep{sqlStep("INSERT INTO t (id) VALUES (1)")}}); out.code != connect.CodePermissionDenied {
		t.Errorf("noPriv ExecuteTx fenced+diskfull = %s, want PermissionDenied", out)
	}
	if _, err := noPriv.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{Statements: []*osmiav1.SqlStep{sqlStep("CREATE TABLE nope (id INT64, PRIMARY KEY (id))")}}); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Errorf("noPriv ExecuteCatalogTx diskfull = %v, want PermissionDenied", err)
	}
	if _, err := noPriv.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "RESUME CONSUMER c"}); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Errorf("noPriv Control diskfull = %v, want PermissionDenied", err)
	}
	if err := noPriv.consume(t, "c").end(t); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Errorf("noPriv Consume diskfull = %v, want PermissionDenied", err)
	}
	if _, err := noPriv.db.Extend(t.Context(), &osmiav1.ExtendRequest{Tenant: tenantKey("f1"), Receipt: "bad", Target: &osmiav1.ExtendRequest_Delivery{Delivery: "c"}}); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Errorf("noPriv Extend diskfull = %v, want PermissionDenied", err)
	}
	if _, err := noPriv.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Tenant: tenantKey("f1"), Sql: "START JOB INSERT INTO t (id) VALUES (1)"}); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Errorf("noPriv StartJob fenced+diskfull = %v, want PermissionDenied", err)
	}
	if _, err := noPriv.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: "PAUSE JOB 'j'"}); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Errorf("noPriv ControlJob diskfull = %v, want PermissionDenied", err)
	}

	// Stage 6-7: Authorized caller on fenced tenant under DISK_FULL gets TENANT_FENCED before DISK_FULL.
	if out := app.executeTx(t, &osmiav1.ExecuteTxRequest{Tenant: tenantKey("f1"), Steps: []*osmiav1.SqlStep{sqlStep("INSERT INTO t (id) VALUES (1)")}}); out.reason != "TENANT_FENCED" {
		t.Errorf("app ExecuteTx fenced+diskfull = %s, want TENANT_FENCED", out)
	}
	txFenced := app.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("f1")})
	if out, _ := txFenced.call(t, "Execute", executeMessage(sqlStep("INSERT INTO t (id) VALUES (1)"))); out.reason != "TENANT_FENCED" {
		t.Errorf("app Transaction fenced+diskfull = %s, want TENANT_FENCED", out)
	}

	// Stage 8+: Authorized caller on unfenced tenant under DISK_FULL gets DISK_FULL (before step_params error).
	if out := app.executeTx(t, &osmiav1.ExecuteTxRequest{Tenant: tenantKey("ok1"), Steps: []*osmiav1.SqlStep{sqlStep("INSERT INTO t (id) VALUES ($missing)")}}); out.reason != "DISK_FULL" {
		t.Errorf("app ExecuteTx unfenced+diskfull+missing-param = %s, want DISK_FULL", out)
	}
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{Statements: []*osmiav1.SqlStep{sqlStep("CREATE TABLE nope2 (id INT64, PRIMARY KEY (id))")}}); connect.CodeOf(err) != connect.CodeResourceExhausted {
		t.Errorf("admin ExecuteCatalogTx diskfull = %v, want ResourceExhausted", err)
	}
	// Exempt reclaim succeeds for authorized admin under DISK_FULL.
	assertOK(t, "admin DROP TABLE under DISK_FULL", execCatalogErr(t, admin, "DROP TABLE drop_me"))
	_, pErr := admin.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "PAUSE CONSUMER c"})
	assertOK(t, "admin PAUSE CONSUMER under DISK_FULL", pErr)
}
