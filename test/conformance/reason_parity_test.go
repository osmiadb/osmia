package conformance

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
)

const parityJobID = "019512ef-0000-7000-8000-000000000077"

var (
	parityLocalNonRPC = map[string]bool{
		clidefs.CommandHelp.Name():             true,
		clidefs.CommandCreateAdminToken.Name(): true,
		clidefs.CommandRestore.Name():          true,
		clidefs.CommandTakeover.Name():         true,
		clidefs.CommandAuthKeygen.Name():       true,
		clidefs.CommandReady.Name():            true,
	}

	parityUnbuilt = map[string]bool{
		clidefs.CommandMigrateUp.Name():             true,
		clidefs.CommandMigrateStatus.Name():         true,
		clidefs.CommandMigrateDiff.Name():           true,
		clidefs.CommandMigrateNew.Name():            true,
		clidefs.CommandMigrateRebase.Name():         true,
		clidefs.CommandMigrateValidate.Name():       true,
		clidefs.CommandSchemaInspect.Name():         true,
		clidefs.CommandClusterAdd.Name():            true,
		clidefs.CommandClusterRemove.Name():         true,
		clidefs.CommandClusterTransferLeader.Name(): true,
		clidefs.CommandClusterPinTenant.Name():      true,
		clidefs.CommandClusterUnpinTenant.Name():    true,
		clidefs.CommandClusterAddLearner.Name():     true,
		clidefs.CommandClusterRemoveLearner.Name():  true,
		clidefs.CommandFinalize.Name():              true,
		clidefs.CommandStatus.Name():                true,
		clidefs.CommandUpgradeCheck.Name():          true,
		clidefs.CommandVersion.Name():               true,
	}

	parityRemoteBuilt = map[string]bool{
		clidefs.CommandSql.Name():        true,
		clidefs.CommandJobs.Name():       true,
		clidefs.CommandJobsWait.Name():   true,
		clidefs.CommandDlqRedrive.Name(): true,
		clidefs.CommandDlqDelete.Name():  true,
		clidefs.CommandAuthSync.Name():   true,
		clidefs.CommandClone.Name():      true,
	}
)

// TestSameFailureShowsSameReasonAcrossAllEntryPoints checks two promises:
//  1. Every command in clidefs.Commands() belongs to exactly one of three
//     disjoint sets: built local/non-RPC commands (executed and verified to
//     exit 0), commands that the binary does not implement (executed to
//     assert exit 3 and "this command is not implemented"), or built remote
//     RPC commands covered by the parity helper.
//  2. Every built remote RPC command displays the same reason and message (and
//     message with no reason on code-only errors) as gRPC and HTTP/JSON
//     Connect, including ON ROW ERROR SKIP StepResult.row_errors.
func TestSameFailureShowsSameReasonAcrossAllEntryPoints(t *testing.T) {
	parallel(t)

	t.Run("command partition", func(t *testing.T) {
		cmds := clidefs.Commands()
		checkCLICommandPartition(t, cmds, parityLocalNonRPC, parityUnbuilt, parityRemoteBuilt)

		admission.AdmitWeight(t, serverWeight(false))
		for _, cmd := range cmds {
			if !parityUnbuilt[cmd.Name()] {
				continue
			}
			r := runCLIProc(t, cmd.Words(), nil)
			r.wantExit(t, 3)
			if r.stdout != "" || !strings.Contains(r.stderr, "this command is not implemented") {
				t.Errorf("osmia %v = (stdout=%q stderr=%q), want empty stdout and \"this command is not implemented\"", cmd.Words(), r.stdout, r.stderr)
			}
		}

		executedLocal := make(map[string]bool, len(parityLocalNonRPC))
		checkLocal := func(t *testing.T, cmd clidefs.Command, args []string) {
			t.Helper()
			if !parityLocalNonRPC[cmd.Name()] {
				t.Errorf("checkLocal called for command %q not in parityLocalNonRPC", cmd.Name())
				return
			}
			argv := append(cmd.Words(), args...)
			r := runCLIProc(t, argv, nil)
			if r.code != 0 {
				t.Errorf("osmia %v = exit %d (stdout=%q stderr=%q), want exit 0", argv, r.code, r.stdout, r.stderr)
				return
			}
			executedLocal[cmd.Name()] = true
		}

		// Start one persistent auth+backup server to probe ready while live,
		// then advance its clock past the base checkpoint and stop it so
		// create-admin-token and restore execute offline.
		t0, err := time.Parse(time.RFC3339, clockStart)
		if err != nil {
			t.Fatal(err)
		}
		bdir := t.TempDir()
		srcDir := t.TempDir()
		s, ask := startBackupServer(t, srcDir, "file://"+bdir, []string{"--auth"}, nil, true)
		clk := &outboxClock{control: func(r string) { ask(r) }, ask: ask, t0: t0, now: t0}
		checkLocal(t, clidefs.CommandReady, []string{"--addr", s.addr})
		adminTok, err := os.ReadFile(filepath.Join(srcDir, "admin-token"))
		if err != nil {
			t.Fatal(err)
		}
		pcl := newBearerClient(t, s, string(adminTok))
		waitBackupReady(t, pcl)
		clk.step(time.Minute + time.Second)
		waitRestorablePast(t, pcl, t0)
		if code := s.stop(t); code != 0 {
			t.Fatalf("backup fixture server exit = %d, want 0", code)
		}

		checkLocal(t, clidefs.CommandHelp, nil)
		checkLocal(t, clidefs.CommandAuthKeygen, nil)
		checkLocal(t, clidefs.CommandCreateAdminToken, []string{"--data-dir", srcDir})
		restoredDir := filepath.Join(t.TempDir(), "restored")
		checkLocal(t, clidefs.CommandRestore, []string{"--from", "file://" + bdir, "--data-dir", restoredDir})
		checkLocal(t, clidefs.CommandTakeover, []string{"--to", "file://" + bdir, "--data-dir", restoredDir, "--dry-run"})

		for name := range parityLocalNonRPC {
			if !executedLocal[name] {
				t.Errorf("local/non-RPC command %q had no executed verification", name)
			}
		}
	})

	t.Run("parity", func(t *testing.T) {
		runScenario(t, scenario{
			entry:  AllEntryPoints(),
			config: AllConfigs(),
			send:   BatchOnly("CLI commands send standalone RPCs or batch ExecuteTx statements, not interactive Transaction streams"),
			run: func(t *testing.T, c combination) {
				s, bootstrapAdminTok := startParityAuthServer(t, c.configuration)
				readerTok, readerSHA := makeBearerToken(t)
				admin2Tok, admin2SHA := makeBearerToken(t)
				bootstrapAdmin := newAuthClientFor(t, s, c.entryPoint, bootstrapAdminTok)
				admin := newAuthClientFor(t, s, c.entryPoint, admin2Tok)
				reader := newAuthClientFor(t, s, c.entryPoint, readerTok)
				anon := newAuthClientFor(t, s, c.entryPoint, "")

				setupParitySchema(t, s, bootstrapAdmin, admin, readerSHA, admin2SHA)

				emptyAuth := writeAuthFile(t, t.TempDir(), "empty.toml", []byte("version = 1\n"))
				adminEnv := []string{"OSMIA_TOKEN=" + admin2Tok}
				readerEnv := []string{"OSMIA_TOKEN=" + readerTok}

				executedRemote := make(map[string]bool, len(parityRemoteBuilt))
				checkRemote := func(t *testing.T, tc parityCase) {
					t.Helper()
					if !parityRemoteBuilt[tc.cmd.Name()] {
						t.Errorf("checkRemote called for command %q not in parityRemoteBuilt", tc.cmd.Name())
						return
					}
					argv := append(tc.cmd.Words(), tc.args...)
					res := runCLIProc(t, argv, tc.env)
					if assertCLIErrorParity(t, tc.label, tc.rpc, res, tc.wantCode, tc.wantReason) {
						executedRemote[tc.cmd.Name()] = true
					}
				}

				// osmia sql: top-level reason-bearing error, code-only errors, and ON ROW ERROR SKIP row_errors.
				missingColSQL := "SELECT nope FROM parity_t"
				sqlMissing, _ := admin.query(t, &osmiav1.QueryRequest{Sql: missingColSQL})
				for _, format := range []string{"json", "table"} {
					checkRemote(t, parityCase{
						label:      "sql " + format + " OBJECT_NOT_FOUND",
						cmd:        clidefs.CommandSql,
						args:       []string{"--addr", s.addr, "--format", format, "-c", missingColSQL},
						env:        adminEnv,
						rpc:        sqlMissing,
						wantCode:   connect.CodeNotFound,
						wantReason: "OBJECT_NOT_FOUND",
					})
				}

				sqlUnauth, _ := anon.query(t, &osmiav1.QueryRequest{Sql: "SELECT 1"})
				for _, format := range []string{"json", "table"} {
					checkRemote(t, parityCase{
						label:    "sql " + format + " UNAUTHENTICATED",
						cmd:      clidefs.CommandSql,
						args:     []string{"--addr", s.addr, "--format", format, "-c", "SELECT 1"},
						rpc:      sqlUnauth,
						wantCode: connect.CodeUnauthenticated,
					})
				}

				deniedSQL := "SELECT id FROM parity_secret"
				sqlDenied, _ := reader.query(t, &osmiav1.QueryRequest{Sql: deniedSQL})
				for _, format := range []string{"json", "table"} {
					checkRemote(t, parityCase{
						label:    "sql " + format + " PERMISSION_DENIED",
						cmd:      clidefs.CommandSql,
						args:     []string{"--addr", s.addr, "--format", format, "-c", deniedSQL},
						env:      readerEnv,
						rpc:      sqlDenied,
						wantCode: connect.CodePermissionDenied,
					})
				}

				rowSkipSQL := func(validID int) string {
					return fmt.Sprintf("INSERT INTO parity_t (id, n) VALUES (%d, 1), (%d, -1), (%d, 1 / 0) ON ROW ERROR SKIP", validID, validID+1, validID+2)
				}
				skipOutcome, skipRes := admin.executeTxResponse(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{sqlStep(rowSkipSQL(100))}})
				if skipOutcome.code != 0 || len(skipRes.GetResults()) != 1 {
					t.Fatalf("ExecuteTx ON ROW ERROR SKIP = %v, want 1 result", skipOutcome)
				}
				rpcRowErrors := skipRes.GetResults()[0].GetRowErrors()
				if len(rpcRowErrors) != 2 {
					t.Fatalf("RPC StepResult.row_errors count = %d, want 2 (%v)", len(rpcRowErrors), rpcRowErrors)
				}
				skipJSON := runCLIProc(t, append(clidefs.CommandSql.Words(), "--addr", s.addr, "--format", "json", "-c", rowSkipSQL(200)), adminEnv)
				skipJSON.wantExit(t, 0)
				assertJSONRowErrors(t, skipJSON.stderr, rpcRowErrors)
				skipTable := runCLIProc(t, append(clidefs.CommandSql.Words(), "--addr", s.addr, "--format", "table", "-c", rowSkipSQL(300)), adminEnv)
				skipTable.wantExit(t, 0)
				assertTableRowErrors(t, skipTable, rpcRowErrors)

				// osmia dlq redrive & osmia dlq delete: TENANT_FENCED, UNAUTHENTICATED, PERMISSION_DENIED.
				// TENANT_FENCED carries a per-server random fenceId in metadata, so queryOutcomeUnrecorded
				// checks (code, reason) parity across gRPC, HTTP/JSON, and CLI without failing cross-server
				// verbatim metadata comparison.
				dlqFencedReq := &osmiav1.QueryRequest{
					Sql:    "SELECT _dead_letter_reason, count(*), max(_dead_lettered_at) FROM dead_letters(parity_q) GROUP BY _dead_letter_reason ORDER BY _dead_letter_reason",
					Tenant: tenantKey("t1"),
				}
				dlqFenced := queryOutcomeUnrecorded(t, admin, dlqFencedReq)
				dlqUnauth, _ := anon.query(t, dlqFencedReq)
				dlqDenied, _ := reader.query(t, dlqFencedReq)
				for _, cmd := range []clidefs.Command{clidefs.CommandDlqRedrive, clidefs.CommandDlqDelete} {
					args := []string{"parity_q", "--yes", "--tenant", "tk_string:t1", "--addr", s.addr}
					checkRemote(t, parityCase{label: cmd.Name() + " TENANT_FENCED", cmd: cmd, args: args, env: adminEnv, rpc: dlqFenced, wantCode: connect.CodeFailedPrecondition, wantReason: "TENANT_FENCED"})
					checkRemote(t, parityCase{label: cmd.Name() + " UNAUTHENTICATED", cmd: cmd, args: args, rpc: dlqUnauth, wantCode: connect.CodeUnauthenticated})
					checkRemote(t, parityCase{label: cmd.Name() + " PERMISSION_DENIED", cmd: cmd, args: args, env: readerEnv, rpc: dlqDenied, wantCode: connect.CodePermissionDenied})
				}

				// osmia auth sync: INVALID_STATE (dropping last admin token), UNAUTHENTICATED, PERMISSION_DENIED.
				dropAdminRes, dropAdminErr := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
					Statements: []*osmiav1.SqlStep{sqlStep("DROP TOKEN admin2")},
				})
				authSyncInvalid := record(t, "ExecuteCatalogTx", dropAdminRes, dropAdminErr)
				authTokensReq := &osmiav1.QueryRequest{Sql: "SELECT name, role_name, sha256, expires_at FROM system.tokens"}
				authSyncUnauth, _ := anon.query(t, authTokensReq)
				authSyncDenied, _ := reader.query(t, authTokensReq)
				authSyncArgs := []string{"--addr", s.addr, "--auth", emptyAuth}
				checkRemote(t, parityCase{label: "auth sync INVALID_STATE", cmd: clidefs.CommandAuthSync, args: authSyncArgs, env: adminEnv, rpc: authSyncInvalid, wantCode: connect.CodeFailedPrecondition, wantReason: "INVALID_STATE"})
				checkRemote(t, parityCase{label: "auth sync UNAUTHENTICATED", cmd: clidefs.CommandAuthSync, args: authSyncArgs, rpc: authSyncUnauth, wantCode: connect.CodeUnauthenticated})
				checkRemote(t, parityCase{label: "auth sync PERMISSION_DENIED", cmd: clidefs.CommandAuthSync, args: authSyncArgs, env: readerEnv, rpc: authSyncDenied, wantCode: connect.CodePermissionDenied})

				// osmia jobs & osmia jobs wait: RPC failures only (TENANT_FENCED, UNAUTHENTICATED, PERMISSION_DENIED).
				jobsFencedReq := &osmiav1.QueryRequest{Sql: "SELECT * FROM system.jobs", Tenant: tenantKey("t1")}
				jobsFenced := queryOutcomeUnrecorded(t, admin, jobsFencedReq)
				jobsUnauth, _ := anon.query(t, jobsFencedReq)
				jobsDenied, _ := reader.query(t, jobsFencedReq)
				jobsArgs := []string{"--addr", s.addr, "--tenant", "tk_string:t1"}
				checkRemote(t, parityCase{label: "jobs TENANT_FENCED", cmd: clidefs.CommandJobs, args: jobsArgs, env: adminEnv, rpc: jobsFenced, wantCode: connect.CodeFailedPrecondition, wantReason: "TENANT_FENCED"})
				checkRemote(t, parityCase{label: "jobs UNAUTHENTICATED", cmd: clidefs.CommandJobs, args: jobsArgs, rpc: jobsUnauth, wantCode: connect.CodeUnauthenticated})
				checkRemote(t, parityCase{label: "jobs PERMISSION_DENIED", cmd: clidefs.CommandJobs, args: jobsArgs, env: readerEnv, rpc: jobsDenied, wantCode: connect.CodePermissionDenied})

				waitFencedReq := &osmiav1.QueryRequest{
					Sql:    "SELECT * FROM system.jobs WHERE id = $id",
					Params: map[string]*osmiav1.Value{"id": {Kind: &osmiav1.Value_UuidValue{UuidValue: parityJobID}}},
					Tenant: tenantKey("t1"),
				}
				waitFenced := queryOutcomeUnrecorded(t, admin, waitFencedReq)
				waitUnauth, _ := anon.query(t, waitFencedReq)
				waitDenied, _ := reader.query(t, waitFencedReq)
				waitArgs := []string{"--addr", s.addr, "--tenant", "tk_string:t1", parityJobID}
				checkRemote(t, parityCase{label: "jobs wait TENANT_FENCED", cmd: clidefs.CommandJobsWait, args: waitArgs, env: adminEnv, rpc: waitFenced, wantCode: connect.CodeFailedPrecondition, wantReason: "TENANT_FENCED"})
				checkRemote(t, parityCase{label: "jobs wait UNAUTHENTICATED", cmd: clidefs.CommandJobsWait, args: waitArgs, rpc: waitUnauth, wantCode: connect.CodeUnauthenticated})
				checkRemote(t, parityCase{label: "jobs wait PERMISSION_DENIED", cmd: clidefs.CommandJobsWait, args: waitArgs, env: readerEnv, rpc: waitDenied, wantCode: connect.CodePermissionDenied})

				// osmia clone --from <host>:<port>: UNAUTHENTICATED, PERMISSION_DENIED, SERVER_BUSY.
				cloneUnauth := cloneOutcome(t, anon)
				cloneDenied := cloneOutcome(t, reader)
				checkRemote(t, parityCase{label: "clone UNAUTHENTICATED", cmd: clidefs.CommandClone, args: []string{"--from", s.addr, "--data-dir", filepath.Join(t.TempDir(), "unauth")}, rpc: cloneUnauth, wantCode: connect.CodeUnauthenticated})
				checkRemote(t, parityCase{label: "clone PERMISSION_DENIED", cmd: clidefs.CommandClone, args: []string{"--from", s.addr, "--data-dir", filepath.Join(t.TempDir(), "denied"), "--token", readerTok}, rpc: cloneDenied, wantCode: connect.CodePermissionDenied})

				func() {
					// Seed >8 MiB of incompressible bytes and hold the blocker Clone stream
					// over HTTP/2 (gRPC) without reading past CloneHeader so flow control
					// keeps StreamClone pinned for both the entry-point RPC and CLI clone.
					seedCloneBlockerData(t, admin)
					holder := newBearerClient(t, s, admin2Tok)
					ctxHold, cancelHold := context.WithCancel(t.Context())
					defer cancelHold()
					st, err := holder.db.Clone(ctxHold, &osmiav1.CloneRequest{})
					if err != nil {
						t.Fatalf("open held Clone stream: %v", err)
					}
					defer func() {
						cancelHold()
						_ = st.Close()
						waitCloneStreamsActive(t, s, admin2Tok, 0)
					}()
					if _, err := st.Receive(); err != nil {
						t.Fatalf("receive held Clone header: %v", err)
					}
					waitCloneStreamsActive(t, s, admin2Tok, 1)
					cloneBusy := cloneOutcome(t, admin)
					checkRemote(t, parityCase{label: "clone SERVER_BUSY", cmd: clidefs.CommandClone, args: []string{"--from", s.addr, "--data-dir", filepath.Join(t.TempDir(), "busy"), "--token", admin2Tok}, rpc: cloneBusy, wantCode: connect.CodeResourceExhausted, wantReason: "SERVER_BUSY"})
					waitCloneStreamsActive(t, s, admin2Tok, 1)
				}()

				for name := range parityRemoteBuilt {
					if !executedRemote[name] {
						t.Errorf("built remote command %q had no executed parity case", name)
					}
				}
			},
		})
	})
}

type parityCase struct {
	label      string
	cmd        clidefs.Command
	args       []string
	env        []string
	rpc        outcome
	wantCode   connect.Code
	wantReason string
}

func checkCLICommandPartition(t *testing.T, cmds []clidefs.Command, localNonRPC, unbuilt, remoteBuilt map[string]bool) {
	t.Helper()
	known := make(map[string]bool, len(cmds))
	for _, cmd := range cmds {
		name := cmd.Name()
		known[name] = true
		var hits []string
		if localNonRPC[name] {
			hits = append(hits, "localNonRPC")
		}
		if unbuilt[name] {
			hits = append(hits, "unbuilt")
		}
		if remoteBuilt[name] {
			hits = append(hits, "remoteBuilt")
		}
		if len(hits) != 1 {
			t.Errorf("command %q belongs to %d partition sets (%v), want exactly 1", name, len(hits), hits)
		}
	}
	for label, set := range map[string]map[string]bool{
		"localNonRPC": localNonRPC,
		"unbuilt":     unbuilt,
		"remoteBuilt": remoteBuilt,
	} {
		for name := range set {
			if !known[name] {
				t.Errorf("partition set %s names unknown command %q not in clidefs.Commands()", label, name)
			}
		}
	}
}

func startParityAuthServer(t *testing.T, cf configuration) (*osmiaServer, string) {
	t.Helper()
	var s *osmiaServer
	var dataDir string
	switch cf {
	case configInMemory:
		dataDir = filepath.Join(t.TempDir(), "data")
		s = startInWithEnv(t, cf, nil, "--data-dir", dataDir, "--auth")
	case configSingleNode:
		s = startInWithEnv(t, cf, nil, "--auth")
		dataDir = s.dataDir
	case configHighAvailability:
		t.Fatalf("startParityAuthServer has no server for the configuration %q", cf)
	}
	raw, err := os.ReadFile(filepath.Join(dataDir, "admin-token"))
	if err != nil {
		t.Fatalf("read admin-token: %v", err)
	}
	return s, string(raw)
}

func newAuthClientFor(t *testing.T, s *osmiaServer, e entryPoint, token string) *client {
	t.Helper()
	var protocols http.Protocols
	opts := []connecthttp.Option{connecthttp.WithReadMaxBytes(clientReadMaxBytes)}
	switch e {
	case entryGRPC:
		protocols.SetUnencryptedHTTP2(true)
		opts = append(opts, connecthttp.WithGRPC())
	case entryHTTPJSON:
		protocols.SetHTTP1(true)
		opts = append(opts, connecthttp.WithProtoJSON())
	default:
		t.Fatalf("no client for the entry point %q", e)
	}
	tr := &http.Transport{Protocols: &protocols}
	t.Cleanup(tr.CloseIdleConnections)
	var rt http.RoundTripper = tr
	if token != "" {
		rt = headerTransport{
			base:   tr,
			header: http.Header{"Authorization": {"Bearer " + token}},
		}
	}
	cc := newConnectClientWith(t, connecthttp.NewTransport(&http.Client{Transport: rt}, s.baseURL(), opts...), auditInterceptor(t, e, true))
	return &client{db: osmiav1connect.NewDatabaseServiceClient(cc), srv: s, mode: sendBatch}
}

func setupParitySchema(t *testing.T, s *osmiaServer, bootstrapAdmin, admin *client, readerSHA, admin2SHA string) {
	t.Helper()
	if _, err := bootstrapAdmin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{
			sqlStep(createTKString),
			sqlStep("CREATE TABLE parity_t (id INT64, n INT64, CHECK (n >= 0), PRIMARY KEY (id))"),
			sqlStep("CREATE TABLE parity_secret (id INT64, PRIMARY KEY (id))"),
			sqlStep("CREATE TABLE parity_blob (id INT64, payload BYTES, PRIMARY KEY (id))"),
			sqlStep("CREATE QUEUE parity_q (ws tk_string, type Nullable(STRING)) TENANT KEY (ws)"),
			sqlStep("CREATE ROLE r_parity_reader"),
			sqlStep("GRANT SELECT ON TABLE public.parity_t TO r_parity_reader"),
			sqlStep("CREATE TOKEN parity_reader_tok WITH (role = 'r_parity_reader', sha256 = '" + readerSHA + "')"),
			sqlStep("CREATE TOKEN admin2 WITH (role = 'admin', sha256 = '" + admin2SHA + "')"),
		},
	}); err != nil {
		t.Fatalf("setup parity schema: %v", err)
	}
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{sqlStep("DROP TOKEN admin")},
	}); err != nil {
		t.Fatalf("drop reserved admin token: %v", err)
	}
	tokRun := runCLIProc(t, []string{"auth", "keygen", "--fence", "--format", "json"}, nil)
	tokRun.wantExit(t, 0)
	var tokObj struct {
		FenceToken string `json:"fence_token"`
	}
	if err := json.Unmarshal([]byte(tokRun.stdout), &tokObj); err != nil || tokObj.FenceToken == "" {
		t.Fatalf("parse fence token %q: %v", tokRun.stdout, err)
	}
	if _, err := admin.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Tenant:     tenantKey("t1"),
		FenceToken: tokObj.FenceToken,
		Steps:      []*osmiav1.SqlStep{sqlStep("FENCE TENANT")},
	}); err != nil {
		t.Fatalf("fence tenant t1 on %s: %v", s.addr, err)
	}
}

func queryOutcomeUnrecorded(t *testing.T, cl *client, req *osmiav1.QueryRequest) outcome {
	t.Helper()
	st, err := cl.db.Query(t.Context(), req)
	if err != nil {
		return outcomeOf(t, "Query", nil, err)
	}
	_, rerr := st.Receive()
	return outcomeOf(t, "Query", nil, errors.Join(rerr, st.Close()))
}

func seedCloneBlockerData(t *testing.T, admin *client) {
	t.Helper()
	rng := rand.New(rand.NewPCG(42, 0x9e3779b97f4a7c15))
	for batch := range 2 {
		steps := make([]*osmiav1.SqlStep, 5)
		for i := range steps {
			buf := make([]byte, 1<<20)
			for j := 0; j < len(buf); j += 8 {
				v := rng.Uint64()
				buf[j] = byte(v)
				buf[j+1] = byte(v >> 8)
				buf[j+2] = byte(v >> 16)
				buf[j+3] = byte(v >> 24)
				buf[j+4] = byte(v >> 32)
				buf[j+5] = byte(v >> 40)
				buf[j+6] = byte(v >> 48)
				buf[j+7] = byte(v >> 56)
			}
			id := int64(batch*5 + i)
			steps[i] = sqlStep("INSERT INTO parity_blob (id, payload) VALUES ($p1, $p2)", int64Value(id), &osmiav1.Value{Kind: &osmiav1.Value_BytesValue{BytesValue: buf}})
		}
		if _, err := admin.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{Steps: steps}); err != nil {
			t.Fatalf("seed parity_blob batch %d: %v", batch, err)
		}
	}
}

func cloneOutcome(t *testing.T, cl *client) outcome {
	t.Helper()
	st, err := cl.db.Clone(t.Context(), &osmiav1.CloneRequest{})
	if err != nil {
		return record(t, "Clone", (*osmiav1.CloneResponse)(nil), err)
	}
	_, rerr := st.Receive()
	return record(t, "Clone", (*osmiav1.CloneResponse)(nil), errors.Join(rerr, st.Close()))
}

func runCLIProc(t *testing.T, args, env []string) cliRun {
	t.Helper()
	p := startProgram(t, osmiaPath(t), args, osmiaEnv(env))
	code := p.wait(t)
	return cliRun{
		code:   code,
		stdout: joinOutputLines(p.stdoutLines()),
		stderr: joinOutputLines(p.stderrLines()),
	}
}

func joinOutputLines(lines []outputLine) string {
	if len(lines) == 0 {
		return ""
	}
	var b strings.Builder
	for _, l := range lines {
		b.WriteString(l.text)
		b.WriteByte('\n')
	}
	return b.String()
}

func assertCLIErrorParity(t *testing.T, label string, rpc outcome, cli cliRun, wantCode connect.Code, wantReason string) bool {
	t.Helper()
	ok := true
	if rpc.code != wantCode || rpc.reason != wantReason {
		t.Errorf("%s: RPC outcome = (code=%s reason=%q), want (code=%s reason=%q)", label, rpc.code, rpc.reason, wantCode, wantReason)
		ok = false
	}
	if rpc.message == "" {
		t.Errorf("%s: RPC outcome has empty message", label)
		ok = false
	}
	if cli.code != 1 {
		t.Errorf("%s: CLI exit = %d, want 1 (stdout=%q stderr=%q)", label, cli.code, cli.stdout, cli.stderr)
		ok = false
	}
	if rpc.message != "" && !strings.Contains(cli.stderr, rpc.message) {
		t.Errorf("%s: CLI stderr = %q, want message %q", label, cli.stderr, rpc.message)
		ok = false
	}
	if rpc.reason != "" {
		if !strings.Contains(cli.stderr, rpc.reason) {
			t.Errorf("%s: CLI stderr = %q, want reason %q", label, cli.stderr, rpc.reason)
			ok = false
		}
		return ok
	}
	for _, known := range reasons.All() {
		name := known.Reason()
		if name == "" {
			continue
		}
		if strings.Contains(cli.stderr, name) {
			t.Errorf("%s: CLI stderr = %q unexpectedly contains reason %q for code-only error", label, cli.stderr, name)
			ok = false
		}
	}
	return ok
}

func assertJSONRowErrors(t *testing.T, stderr string, want []*osmiav1.RowError) {
	t.Helper()
	type rowErrorJSON struct {
		RowIndex uint32            `json:"row_index"`
		Reason   string            `json:"reason"`
		Message  string            `json:"message"`
		Metadata map[string]string `json:"metadata"`
	}
	var got []rowErrorJSON
	for line := range strings.Lines(stderr) {
		i := strings.Index(line, `{"row_index"`)
		if i < 0 {
			continue
		}
		var re rowErrorJSON
		if err := json.Unmarshal([]byte(line[i:]), &re); err != nil {
			t.Fatalf("decode JSON RowError %q: %v", line, err)
		}
		got = append(got, re)
	}
	wantPairs := make([]string, len(want))
	for i, re := range want {
		wantPairs[i] = fmt.Sprintf("%d %s", re.GetRowIndex(), re.GetReason())
	}
	if gotPairs := rowErrorLines(t, stderr); !slices.Equal(gotPairs, wantPairs) {
		t.Errorf("sql --format json row_errors = %v, want %v (stderr=%q)", gotPairs, wantPairs, stderr)
	}
	if len(got) != len(want) {
		t.Errorf("sql --format json decoded %d row_errors, want %d (stderr=%q)", len(got), len(want), stderr)
		return
	}
	for i, re := range want {
		if re.GetMessage() == "" {
			t.Errorf("RPC RowError[%d] has empty message", i)
			continue
		}
		if got[i].Message != re.GetMessage() {
			t.Errorf("sql --format json row_errors[%d].message = %q, want %q", i, got[i].Message, re.GetMessage())
		}
	}
}

func assertTableRowErrors(t *testing.T, r cliRun, want []*osmiav1.RowError) {
	t.Helper()
	pos := 0
	for i, re := range want {
		reason := re.GetReason()
		msg := re.GetMessage()
		if reason == "" || msg == "" {
			t.Errorf("RPC RowError[%d] = (reason=%q message=%q), want both non-empty", i, reason, msg)
			return
		}
		ridx := strings.Index(r.stderr[pos:], reason)
		if ridx < 0 {
			t.Errorf("sql --format table stderr missing reason %q in order:\n%s", reason, r.stderr)
			return
		}
		pos += ridx + len(reason)
		midx := strings.Index(r.stderr[pos:], msg)
		if midx < 0 {
			t.Errorf("sql --format table stderr missing message %q after reason %q:\n%s", msg, reason, r.stderr)
			return
		}
		pos += midx + len(msg)
		if strings.Contains(r.stdout, reason) {
			t.Errorf("sql --format table stdout unexpectedly contains RowError reason %q:\n%s", reason, r.stdout)
		}
	}
}
