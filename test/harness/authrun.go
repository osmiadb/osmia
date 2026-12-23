package harness

import (
	"context"
	"encoding/binary"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"connectrpc.com/connect/v2"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/authcheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/opt"
)

const (
	authRunMarkers    = sqlSkipCLIMarkers + 1<<20
	authSmokeRole     = "auth_smoke_role"
	authFencedTenant  = "auth-fenced-0"
	authAdminRoleName = "admin"
	authAdminTokName  = "admin"
)

// authIdentity holds the caller credential and non-secret metadata recorded in
// history. Zero value represents an unauthenticated client.
type authIdentity struct {
	token     opt.Val[fencetoken.BearerSecret]
	tokenName opt.Val[string]
	tokenGen  opt.Val[history.TokenGeneration]
	roleNames []string
}

func (a authIdentity) header() string {
	tok, ok := a.token.Get()
	if !ok {
		return ""
	}
	return "Bearer " + tok.Raw()
}

func (a authIdentity) bearerRaw() (string, bool) {
	tok, ok := a.token.Get()
	if !ok {
		return "", false
	}
	return tok.Raw(), true
}

func (a authIdentity) applyHeader(h http.Header) {
	if hdr := a.header(); hdr != "" {
		h.Set("Authorization", hdr)
	}
}

func (a authIdentity) applyRequest(req *history.Request) {
	req.TokenName = a.tokenName
	req.TokenGen = a.tokenGen
	if len(a.roleNames) > 0 {
		req.RoleNames = slices.Clone(a.roleNames)
		return
	}
	req.RoleNames = nil
}

func (a authIdentity) applyConsume(rc history.ConsumeRecord) history.ConsumeRecord {
	rc.TokenName = a.tokenName
	if len(a.roleNames) > 0 {
		rc.RoleNames = slices.Clone(a.roleNames)
		return rc
	}
	rc.RoleNames = nil
	return rc
}

// pcgReader adapts a deterministic math/rand/v2 PCG source to io.Reader for
// repeatable token derivation inside test processes.
type pcgReader struct {
	r   *rand.PCG
	buf [8]byte
	off int
}

func (p *pcgReader) Read(dst []byte) (int, error) {
	n := 0
	for n < len(dst) {
		if p.off == len(p.buf) {
			binary.LittleEndian.PutUint64(p.buf[:], p.r.Uint64())
			p.off = 0
		}
		copied := copy(dst[n:], p.buf[p.off:])
		p.off += copied
		n += copied
	}
	return n, nil
}

// deriveBootstrapAdminToken deterministically regenerates the bootstrap admin
// credential for seed entirely in memory so no raw secret touches server specs
// or history files on disk.
func deriveBootstrapAdminToken(seed uint64) (fencetoken.BearerSecret, string, error) {
	rng := &pcgReader{r: rand.NewPCG(seed, workload.StreamAuthAdminToken), off: 8}
	tok, shaHex, err := fencetoken.GenerateStaticToken(rng)
	if err != nil {
		return fencetoken.BearerSecret{}, "", err
	}
	return fencetoken.NewBearerSecret(tok), shaHex, nil
}

func bootstrapAdminIdentity(seed uint64) (authIdentity, error) {
	tok, _, err := deriveBootstrapAdminToken(seed)
	if err != nil {
		return authIdentity{}, err
	}
	return authIdentity{
		token:     opt.Some(tok),
		tokenName: opt.Some(authAdminTokName),
		roleNames: []string{authAdminRoleName},
	}, nil
}

func checkMetricsRequiresAuth(ctx context.Context, addr string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/metrics", nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("unauthenticated /metrics probe: %w", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	if err := resp.Body.Close(); err != nil {
		return err
	}
	if resp.StatusCode != http.StatusUnauthorized {
		return fmt.Errorf("unauthenticated /metrics returned HTTP %d, want %d", resp.StatusCode, http.StatusUnauthorized)
	}
	return nil
}

func authFenceOp(seed Seed) (workload.TxOp, error) {
	rng := &pcgReader{r: rand.NewPCG(uint64(seed), workload.StreamAuth^1), off: 8}
	fenceTok, err := fencetoken.GenerateFenceToken(rng)
	if err != nil {
		return workload.TxOp{}, fmt.Errorf("generate auth smoke fence token: %w", err)
	}
	fenceOp := workload.ExecuteTxOp(
		authFencedTenant,
		history.Step{SQL: "FENCE TENANT FORCE"},
		workload.MarkerStepIn(authFencedTenant, authRunMarkers+3),
	)
	fenceOp.FenceToken = fenceTok
	return fenceOp, nil
}

// authSmokeRun builds a clean-stop authenticated mixed-tenant run suitable for
// serial equivalence verification. Fencing happens on life 2 after life 1's
// CROSS TENANT CLI checks so dlqCLI sees no fenced tenant while the live 0x1e
// fence still persists at final stop for CheckSerialState.
func authSmokeRun(seed Seed, defects []string) (serverRun, error) {
	layout := sqlmodel.AuthTenantLayout()
	plan := workload.NewTxLoad(uint64(seed), layout)
	fenceOp, err := authFenceOp(seed)
	if err != nil {
		return serverRun{}, err
	}
	readsCall := 0
	return serverRun{
		seed:     seed,
		defects:  defects,
		serial:   true,
		authSeed: opt.Some(uint64(seed)),
		waits:    true,
		lives: []serverLife{
			{load: true, small: true},
			{dlqCLI: true, sqlSkipCLI: true, sqlCLIPagination: true},
			{},
		},
		restart: func(ctx context.Context, s scriptServer, life int) error {
			if life != 1 {
				return nil
			}
			if err := checkMetricsRequiresAuth(ctx, s.addr); err != nil {
				s.violate(history.Violation{Check: history.CheckNameHistory, Invariant: "AU-1", Message: err.Error()})
				return nil
			}
			if _, err := readMetrics(ctx, s.addr, s.auth); err != nil {
				return fmt.Errorf("authorized /metrics scrape in auth run: %w", err)
			}
			ops := []workload.TxOp{
				{
					Tenant:           "",
					FenceToken:       "",
					MinLatestCatalog: false,
					Planned:          false,
					Body: workload.ExecuteTxBody{
						Mode:        workload.BatchReadWrite(),
						Steps:       []history.Step{{SQL: "CREATE ROLE " + authSmokeRole}},
						Emits:       nil,
						Settlements: nil,
						Idempotency: opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(authRunMarkers + 1), TTLSeconds: 0}),
						Limit:       0,
						Cut:         opt.None[workload.BatchCut](),
						Sched:       opt.None[workload.SchedFill](),
					},
				},
				{
					Tenant:           "",
					FenceToken:       "",
					MinLatestCatalog: false,
					Planned:          false,
					Body: workload.ExecuteTxBody{
						Mode: workload.BatchReadWrite(),
						Steps: []history.Step{
							{SQL: "GRANT SELECT ON TABLE " + plan.TenantTables[0] + " TO " + authSmokeRole},
							{SQL: "GRANT CREATE ON SCHEMA public TO " + authSmokeRole},
						},
						Emits:       nil,
						Settlements: nil,
						Idempotency: opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(authRunMarkers + 2), TTLSeconds: 0}),
						Limit:       0,
						Cut:         opt.None[workload.BatchCut](),
						Sched:       opt.None[workload.SchedFill](),
					},
				},
			}
			return sendAll(ctx, s.addr, history.EntryGRPC, s.auth, life, s.worker, ops, s.rec)
		},
		reads: func() []workload.TxOp {
			readsCall++
			if readsCall != 2 {
				return nil
			}
			return []workload.TxOp{
				fenceOp,
				workload.QueryStepOp("", history.Step{
					SQL: "CROSS TENANT SELECT tenant_type, tenant, token_name FROM system.tenant_fences WHERE tenant = '" + authFencedTenant + "'",
				}),
			}
		},
	}, nil
}

// authKillReplayRun builds an authenticated mixed-tenant run that kills life 0
// with SIGKILL mid-load and verifies WAL replay on life 1.
func authKillReplayRun(seed Seed, defects []string) serverRun {
	layout := sqlmodel.AuthTenantLayout()
	plan := workload.NewTxLoad(uint64(seed), layout)
	total := txLoadEvents(plan)
	setupEvents := 2 * len(plan.Setup)
	killAt := setupEvents + max(20, (total-setupEvents)/2)
	return serverRun{
		seed:     seed,
		defects:  defects,
		serial:   false,
		authSeed: opt.Some(uint64(seed)),
		waits:    true,
		lives: []serverLife{
			{load: true, small: true, kill: &serverKill{Events: killAt}},
			{dlqCLI: true, sqlSkipCLI: true, sqlCLIPagination: true},
		},
	}
}

// runAuthRun runs a deterministic multi-role authload scenario against a real
// bootstrapped server process, exercising all six auth scenes, ENFORCED LINK
// PK-shortcut queries, Mode 3 system views, concurrent revocations, token
// rotation/expiry, DROP OUTBOX audit verification, and (on odd runIndex)
// pre-SIGKILL scene snapshot transport plus WAL replay.
func runAuthRun(ctx context.Context, root string, seed Seed, runIndex int, defects []string) (*Result, error) {
	res, _, err := runAuthLoadRun(ctx, root, seed, runIndex, defects)
	return res, err
}

func deriveNamedToken(seed uint64, stream uint64) (fencetoken.BearerSecret, string, error) {
	rng := &pcgReader{r: rand.NewPCG(seed, stream), off: 8}
	tok, shaHex, err := fencetoken.GenerateStaticToken(rng)
	if err != nil {
		return fencetoken.BearerSecret{}, "", err
	}
	return fencetoken.NewBearerSecret(tok), shaHex, nil
}

type authSubHandle struct {
	stream interface {
		Receive() (*osmiav1.ConsumeResponse, error)
		Close() error
	}
}

func openSubscribedConsume(ctx context.Context, c *serverClient, target, tn string) (*authSubHandle, error) {
	st, err := c.db.Consume(ctx)
	if err != nil {
		return nil, err
	}
	initMsg := &osmiav1.SubscribeInit{Target: target}
	if tn != "" {
		initMsg.Tenant = check.RequestTenant(tn)
	}
	if err := st.Send(&osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: initMsg}}); err != nil {
		_ = st.Close()
		return nil, err
	}
	msg, err := st.Receive()
	if err != nil {
		_ = st.Close()
		return nil, err
	}
	if msg.GetSubscribed() == nil {
		_ = st.Close()
		return nil, fmt.Errorf("Consume(%q) first frame was %T, want SubscribeResult", target, msg.GetResult())
	}
	return &authSubHandle{stream: st}, nil
}

func (h *authSubHandle) awaitEnd() error {
	defer func() { _ = h.stream.Close() }()
	for {
		_, err := h.stream.Receive()
		if err != nil {
			return err
		}
	}
}

func recordAuthConsumeEnd(rec *recorder, worker, life int, target, oneTenant string, auth authIdentity) {
	rc := auth.applyConsume(history.ConsumeRecord{
		Worker:    worker,
		Life:      life,
		Kind:      history.ConsumeDisconnect,
		Consumer:  target,
		OneTenant: oneTenant,
	})
	rec.consume(rc)
}

func runAuthLoadTxMidRevoke(ctx context.Context, txClient, adminClient *serverClient, rec *recorder, life, worker int) error {
	steps := workload.AuthMidTxInsertSteps()
	hreq := history.Request{
		Life: life,
		Body: history.TransactionRequest{
			Steps: steps,
		},
	}
	txClient.auth.applyRequest(&hreq)
	opID, err := rec.request(worker, hreq)
	if err != nil {
		return err
	}
	st, err := txClient.db.Transaction(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()
	if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{}}}); err != nil {
		return err
	}
	if msg, err := st.Receive(); err != nil || msg.GetBegun() == nil {
		return fmt.Errorf("mid-tx BeginTx: msg=%v err=%w", msg, err)
	}
	for _, s := range steps {
		ps, err := protoStep(s)
		if err != nil {
			return err
		}
		if err := rec.step(opID, worker, s); err != nil {
			return err
		}
		if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Execute{Execute: ps}}); err != nil {
			return err
		}
		msg, err := st.Receive()
		if err != nil || msg.GetStep() == nil {
			return fmt.Errorf("mid-tx Execute(%q): msg=%v err=%w", s.SQL, msg, err)
		}
	}
	if _, _, _, err := adminClient.sendOp(ctx, life, worker+10, workload.AuthRevokeInsertOp(), "", rec); err != nil {
		return err
	}
	if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Commit{Commit: &osmiav1.CommitTx{}}}); err != nil {
		return err
	}
	_, cerr := st.Receive()
	o, code, reason, oerr := outcomeOf(cerr)
	if oerr != nil {
		return oerr
	}
	end := history.EndRequestEvent{
		Outcome: o,
		Finish:  opt.Some(history.FinishCommit),
	}
	if code != "" {
		end.Code = opt.Some(code)
	}
	if reason != "" {
		end.Reason = opt.Some(reason)
	}
	if cerr != nil {
		end.Error = opt.Some(cerr.Error())
	}
	rec.answer(opID, worker, end)
	if connect.CodeOf(cerr) != connect.CodePermissionDenied {
		return fmt.Errorf("mid-tx CommitTx after REVOKE INSERT = %w, want PermissionDenied", cerr)
	}
	return nil
}

func checkDropOutboxAuditLines(lines []check.LogLine) bool {
	for _, l := range lines {
		if l.Event != "audit" {
			continue
		}
		var doc struct {
			TenantType string  `json:"tenant_type"`
			Tenant     string  `json:"tenant"`
			ShardID    string  `json:"shard_id"`
			Count      *uint64 `json:"count"`
		}
		if json.Unmarshal([]byte(l.Text), &doc) != nil {
			continue
		}
		if doc.TenantType == "public."+workload.AuthTenantType &&
			doc.Tenant == workload.AuthDstTenant &&
			doc.ShardID != "" &&
			doc.Count != nil && *doc.Count == 1 {
			return true
		}
	}
	return false
}

func runAuthDiskFullHeldStreamRevoke(ctx context.Context, p0 *serverProcess, newClient func(authIdentity) (*serverClient, error), adminClient *serverClient, diskID authIdentity, rec *recorder) error {
	dfClient, err := newClient(diskID)
	if err != nil {
		return err
	}
	defer dfClient.close()
	subDF, err := openSubscribedConsume(ctx, dfClient, workload.AuthConsumer, workload.AuthDiskTenant)
	if err != nil {
		return fmt.Errorf("open held consume for DISK_FULL REVOKE: %w", err)
	}
	var streamEnded atomic.Bool
	var streamErr atomic.Pointer[error]
	reader := testworkers.Start(1, func(int) error {
		e := subDF.awaitEnd()
		streamErr.Store(&e)
		streamEnded.Store(true)
		return nil
	})
	stopBytes, merr := readDiskWriteStopBytes(ctx, p0.addr, adminClient.auth)
	if merr != nil {
		_ = subDF.stream.Close()
		_ = reader.Wait()
		return merr
	}
	duringMarker, afterMarker := workload.AuthDiskFullRevokeMarkers()
	var dc diskSpaceController
	winIdx, ferr := dc.setFull(p0.control, rec, 0, stopBytes/2, stopBytes)
	if ferr != nil {
		_ = subDF.stream.Close()
		_ = reader.Wait()
		return ferr
	}
	dEnd, _, derr := adminClient.sendOpEnd(ctx, 0, 0, workload.AuthDiskFullRevokeOp(duringMarker), "", rec)
	stillAliveDuringFull := !streamEnded.Load()
	cerr := dc.clearToHigh(p0.control, rec, winIdx, stopBytes)
	if err := errors.Join(derr, cerr); err != nil {
		_ = subDF.stream.Close()
		_ = reader.Wait()
		return err
	}
	dReason, _ := dEnd.Reason.Get()
	if dEnd.Outcome != history.Fail || dReason != "DISK_FULL" {
		_ = subDF.stream.Close()
		_ = reader.Wait()
		return fmt.Errorf("REVOKE under DISK_FULL got outcome=%s reason=%q, want Fail DISK_FULL", dEnd.Outcome, dReason)
	}
	if !stillAliveDuringFull {
		_ = reader.Wait()
		return errors.New("held Consume stream ended during DISK_FULL before REVOKE succeeded")
	}
	aOut, _, _, aerr := adminClient.sendOp(ctx, 0, 0, workload.AuthDiskFullRevokeOp(afterMarker), "", rec)
	if aerr != nil {
		_ = subDF.stream.Close()
		_ = reader.Wait()
		return aerr
	}
	if aOut != history.OK {
		_ = subDF.stream.Close()
		_ = reader.Wait()
		return fmt.Errorf("REVOKE after DISK_FULL restore got outcome=%s, want OK", aOut)
	}
	if werr := reader.Wait(); werr != nil {
		return werr
	}
	recordAuthConsumeEnd(rec, 0, 0, workload.AuthConsumer, workload.AuthDiskTenant, diskID)
	var evErr error
	if p := streamErr.Load(); p != nil {
		evErr = *p
	}
	if connect.CodeOf(evErr) != connect.CodePermissionDenied {
		return fmt.Errorf("held Consume stream after post-restore REVOKE = %w, want PermissionDenied", evErr)
	}
	return nil
}

type dynTokenState struct {
	mu    sync.Mutex
	cur   []authIdentity
	stale []opt.Val[authIdentity]
}

func (s *dynTokenState) get(slot int, wantStale bool) authIdentity {
	s.mu.Lock()
	defer s.mu.Unlock()
	if wantStale {
		if prev, ok := s.stale[slot].Get(); ok {
			return prev
		}
	}
	return s.cur[slot]
}

func (s *dynTokenState) replace(slot int, next authIdentity) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stale[slot] = opt.Some(s.cur[slot])
	s.cur[slot] = next
}

func runAuthLoadRun(ctx context.Context, root string, seed Seed, runIndex int, defects []string) (*Result, int, error) {
	if err := checkDefects(defects); err != nil {
		return nil, 0, err
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, 0, fmt.Errorf("make the directory of the runs: %w", err)
	}
	dir, err := os.MkdirTemp(root, fmt.Sprintf("%s-auth-seed-%s-", ServerLogLayer, seed))
	if err != nil {
		return nil, 0, fmt.Errorf("make the directory of the run: %w", err)
	}
	res := &Result{Seed: seed, LogLayer: ServerLogLayer, Scenes: check.Scenes{}}
	keepErr := func(err error) (*Result, int, error) {
		res.Kept = dir
		if kerr := res.Keep(dir); kerr != nil {
			err = errors.Join(err, kerr)
		}
		return nil, 0, fmt.Errorf("run auth seed %s, kept in %s: %w", seed, dir, err)
	}
	dataDir := filepath.Join(dir, "data")
	removedDir := filepath.Join(dir, removedWALDir)
	if err := os.MkdirAll(removedDir, 0o755); err != nil {
		return keepErr(err)
	}
	adminAuth, err := bootstrapAdminIdentity(uint64(seed))
	if err != nil {
		return keepErr(err)
	}
	plan := workload.NewAuthLoad(uint64(seed), runIndex)
	ids := make(map[string]authIdentity, len(plan.TokenSpecs))
	shaByName := make(map[string]string, len(plan.TokenSpecs))
	for i, spec := range plan.TokenSpecs {
		tok, sha, derr := deriveNamedToken(uint64(seed), workload.StreamAuth+uint64(100+i))
		if derr != nil {
			return keepErr(derr)
		}
		shaByName[spec.Name] = sha
		ids[spec.Name] = authIdentity{
			token:     opt.Some(tok),
			tokenName: opt.Some(spec.Name),
			tokenGen:  opt.Some(history.TokenGeneration(1)),
			roleNames: []string{spec.Role},
		}
	}
	dynRoles := workload.AuthDynRoles()
	dynTokens := &dynTokenState{
		cur:   make([]authIdentity, len(dynRoles)),
		stale: make([]opt.Val[authIdentity], len(dynRoles)),
	}
	for slot := range dynRoles {
		dynTokens.cur[slot] = ids[workload.AuthDynTokenName(slot)]
	}
	rotTok, rotNewSHA, err := deriveNamedToken(uint64(seed), workload.StreamAuth+900)
	if err != nil {
		return keepErr(err)
	}
	rotNewAuth := authIdentity{
		token:     opt.Some(rotTok),
		tokenName: opt.Some(workload.AuthTokRotate),
		tokenGen:  opt.Some(history.TokenGeneration(2)),
		roleNames: []string{workload.AuthRoleRotateBase},
	}
	_, chgNewSHA, err := deriveNamedToken(uint64(seed), workload.StreamAuth+901)
	if err != nil {
		return keepErr(err)
	}
	rec := &recorder{}
	var (
		lifeScenes   lifeSceneSnapshots
		logLines     []check.LogLine
		ends         workload.LifeEnds
		clean        bool
		killedMidRun atomic.Bool
		stop0Mid     check.Stop
	)
	startLife := func(life int, useClock bool) (*serverProcess, *controlSocket, string, error) {
		scenesPath := filepath.Join(dir, fmt.Sprintf("life-%d.scenes", life))
		spec := serverSpec{
			Args:              append(serverArgs(dataDir), "--auth"),
			KeepWAL:           removedDir,
			SmallThresholds:   true,
			AuthBootstrapSeed: opt.Some(uint64(seed)),
			Defects:           defects,
			Scenes:            scenesPath,
		}
		var ctl *controlSocket
		var initReqs []controlRequest
		if useClock && testport.Enabled {
			var cerr error
			if ctl, cerr = listenControl(); cerr != nil {
				return nil, nil, "", cerr
			}
			initReqs = append(initReqs, controlRequest{Op: "clock", Name: testport.OsClock, Set: workload.AuthClockStart})
		}
		p, serr := startServer(ctx, dir, fmt.Sprintf("life-%d.spec.json", life), spec, ctl, initReqs...)
		if serr != nil {
			if ctl != nil {
				_ = ctl.close()
			}
			return nil, nil, "", serr
		}
		return p, ctl, scenesPath, nil
	}

	p0, ctl0, scenes0, err := startLife(0, true)
	if err != nil {
		return keepErr(err)
	}
	defer func() {
		if ctl0 != nil {
			_ = ctl0.close()
		}
	}()
	if p0.addr == "" {
		stop, _, _ := endServer(p0, dir, 0, syscall.SIGTERM)
		res.Stop = stop
		return keepErr(errors.New("auth server life 0 exited before server_started"))
	}
	if startAt, perr := time.Parse(time.RFC3339, workload.AuthClockStart); perr == nil {
		ends.Starts = append(ends.Starts, startAt)
	}
	newClient := func(a authIdentity) (*serverClient, error) {
		return newServerClient(p0.addr, history.EntryGRPC, a)
	}
	driveErr := func() error {
		adminClient, err := newClient(adminAuth)
		if err != nil {
			return err
		}
		defer adminClient.close()
		// Setup schema, roles, tokens, and seed rows.
		setupOps := slices.Concat(
			workload.AuthSchemaSetupOps(plan),
			[]workload.TxOp{workload.AuthCreateTokensOp(plan, shaByName)},
			workload.AuthSeedDataOps(),
		)
		for _, op := range setupOps {
			if _, _, _, err := adminClient.sendOp(ctx, 0, 0, op, "", rec); err != nil {
				return err
			}
		}
		if plan.CheckDiskFull && p0.control != nil {
			if err := runAuthDiskFullHeldStreamRevoke(ctx, p0, newClient, adminClient, ids[workload.AuthTokDiskFull], rec); err != nil {
				return err
			}
		}

		// Phase 1: three concurrent multi-role workers (no raw goroutines).
		// Worker 0: ENFORCED LINK PK-shortcut, Mode 3 views, held-stream FENCE + REVOKE.
		// Worker 1: ALTER/DROP TOKEN stream eviction.
		// Worker 2: mid-Transaction REVOKE, idempotency replay revoke, token rotation replay.
		wErr := testworkers.EachOn(3, 3, func(w int) error {
			switch w {
			case 0:
				okClient, err := newClient(ids[workload.AuthTokLinkOK])
				if err != nil {
					return err
				}
				defer okClient.close()
				noTgtClient, err := newClient(ids[workload.AuthTokLinkNoTgt])
				if err != nil {
					return err
				}
				defer noTgtClient.close()
				monClient, err := newClient(ids[workload.AuthTokMonitor])
				if err != nil {
					return err
				}
				defer monClient.close()
				readClient, err := newClient(ids[workload.AuthTokReadAll])
				if err != nil {
					return err
				}
				defer readClient.close()
				consClient, err := newClient(ids[workload.AuthTokConsume])
				if err != nil {
					return err
				}
				defer consClient.close()
				consDirClient, err := newClient(ids[workload.AuthTokConsumeDirect])
				if err != nil {
					return err
				}
				defer consDirClient.close()
				admW, err := newClient(adminAuth)
				if err != nil {
					return err
				}
				defer admW.close()
				for _, pair := range []struct {
					label  string
					c      *serverClient
					op     workload.TxOp
					mustOK bool
				}{
					{"okClient LINK PK-shortcut", okClient, workload.AuthLinkPKShortcutQuery(), true},
					{"noTgtClient LINK PK-shortcut", noTgtClient, workload.AuthLinkPKShortcutQuery(), false},
					{"monClient Mode 3 tenant_fences", monClient, workload.AuthMode3FenceQuery(), true},
					{"readClient Mode 3 tenant_fences", readClient, workload.AuthMode3FenceQuery(), false},
					{"monClient Mode 3 outbox", monClient, workload.AuthMode3OutboxQuery(), true},
				} {
					out, _, res, err := pair.c.sendOp(ctx, 0, 1, pair.op, "", rec)
					if err != nil {
						return err
					}
					if pair.mustOK && out != history.OK {
						return fmt.Errorf("%s failed: outcome=%s res=%+v, want OK", pair.label, out, res)
					}
				}
				subDirect, err := openSubscribedConsume(ctx, consDirClient, workload.AuthConsumer, workload.AuthConsTenant)
				if err != nil {
					return fmt.Errorf("open consume for revoke: %w", err)
				}
				if _, _, _, err := admW.sendOp(ctx, 0, 11, workload.AuthRevokeConsumeOp(), "", rec); err != nil {
					_ = subDirect.stream.Close()
					return err
				}
				evErr := subDirect.awaitEnd()
				recordAuthConsumeEnd(rec, 1, 0, workload.AuthConsumer, workload.AuthConsTenant, ids[workload.AuthTokConsumeDirect])
				if connect.CodeOf(evErr) != connect.CodePermissionDenied {
					return fmt.Errorf("consume after REVOKE CONSUME = %w, want PermissionDenied", evErr)
				}
				if plan.CheckFenceHeld {
					subTen, err := openSubscribedConsume(ctx, consClient, workload.AuthTenConsumer, workload.AuthFencedTenant)
					if err != nil {
						return fmt.Errorf("open tenanted consume for fence revoke: %w", err)
					}
					fOp, ferr := authFenceOp(seed)
					if ferr != nil {
						_ = subTen.stream.Close()
						return ferr
					}
					if _, _, _, err := admW.sendOp(ctx, 0, 11, fOp, "", rec); err != nil {
						_ = subTen.stream.Close()
						return err
					}
					if _, _, _, err := admW.sendOp(ctx, 0, 11, workload.AuthRevokeAnyTenantOp(), "", rec); err != nil {
						_ = subTen.stream.Close()
						return err
					}
					tenErr := subTen.awaitEnd()
					recordAuthConsumeEnd(rec, 1, 0, workload.AuthTenConsumer, workload.AuthFencedTenant, ids[workload.AuthTokConsume])
					if connect.CodeOf(tenErr) != connect.CodePermissionDenied {
						return fmt.Errorf("fenced Consume after REVOKE ANY TENANT = %w, want PermissionDenied", tenErr)
					}
				}
				return nil
			case 1:
				chgClient, err := newClient(ids[workload.AuthTokChange])
				if err != nil {
					return err
				}
				defer chgClient.close()
				admW, err := newClient(adminAuth)
				if err != nil {
					return err
				}
				defer admW.close()
				sub, err := openSubscribedConsume(ctx, chgClient, workload.AuthConsumer, workload.AuthChgTenant)
				if err != nil {
					return fmt.Errorf("open consume for token change: %w", err)
				}
				if _, _, _, err := admW.sendOp(ctx, 0, 21, workload.AuthTokenChangeOp(plan, chgNewSHA), "", rec); err != nil {
					_ = sub.stream.Close()
					return err
				}
				evErr := sub.awaitEnd()
				recordAuthConsumeEnd(rec, 2, 0, workload.AuthConsumer, workload.AuthChgTenant, ids[workload.AuthTokChange])
				if connect.CodeOf(evErr) != connect.CodeUnauthenticated {
					return fmt.Errorf("consume after token change = %w, want Unauthenticated", evErr)
				}
				return nil
			default:
				txClient, err := newClient(ids[workload.AuthTokTxRevoke])
				if err != nil {
					return err
				}
				defer txClient.close()
				rotClient, err := newClient(ids[workload.AuthTokRotate])
				if err != nil {
					return err
				}
				defer rotClient.close()
				rotNewClient, err := newClient(rotNewAuth)
				if err != nil {
					return err
				}
				defer rotNewClient.close()
				admW, err := newClient(adminAuth)
				if err != nil {
					return err
				}
				defer admW.close()
				replayOp := workload.AuthReplaySeedOp()
				if _, _, _, err := txClient.sendOp(ctx, 0, 3, replayOp, "", rec); err != nil {
					return err
				}
				if err := runAuthLoadTxMidRevoke(ctx, txClient, admW, rec, 0, 3); err != nil {
					return err
				}
				if _, _, _, err := txClient.sendOp(ctx, 0, 3, replayOp, "", rec); err != nil {
					return err
				}
				rotSeedOp := workload.AuthRotateSeedOp()
				if _, _, _, err := rotClient.sendOp(ctx, 0, 3, rotSeedOp, "", rec); err != nil {
					return err
				}
				if _, _, _, err := admW.sendOp(ctx, 0, 31, workload.AuthRotateTokenOp(rotNewSHA), "", rec); err != nil {
					return err
				}
				if _, _, _, err := rotClient.sendOp(ctx, 0, 3, rotSeedOp, "", rec); err != nil {
					return err
				}
				if _, _, _, err := rotNewClient.sendOp(ctx, 0, 3, rotSeedOp, "", rec); err != nil {
					return err
				}
				return nil
			}
		})
		if wErr != nil {
			return wErr
		}

		// Phase 2: virtual-clock token expiry eviction and DROP OUTBOX audit.
		if testport.Enabled && p0.control != nil {
			expClient, err := newClient(ids[workload.AuthTokExpiry])
			if err != nil {
				return err
			}
			defer expClient.close()
			subExp, err := openSubscribedConsume(ctx, expClient, workload.AuthConsumer, workload.AuthExpTenant)
			if err != nil {
				return fmt.Errorf("open consume for expiry: %w", err)
			}
			if _, err := p0.control.do(controlRequest{Op: "clock", Name: testport.OsClock, Set: workload.AuthTokenExpiry}); err != nil {
				_ = subExp.stream.Close()
				return err
			}
			expErr := subExp.awaitEnd()
			recordAuthConsumeEnd(rec, 4, 0, workload.AuthConsumer, workload.AuthExpTenant, ids[workload.AuthTokExpiry])
			if connect.CodeOf(expErr) != connect.CodeUnauthenticated {
				return fmt.Errorf("consume after clock expiry = %w, want Unauthenticated", expErr)
			}
		}
		if _, err := sendControlSQL(ctx, adminClient.db, rec, 0, 0, check.ActionPauseOutbox, workload.KindOutbox, "", "PAUSE OUTBOX"); err != nil {
			return err
		}
		if _, _, _, err := adminClient.sendOp(ctx, 0, 0, workload.AuthAsyncEmitOp(), "", rec); err != nil {
			return err
		}
		dropRec, err := sendControlSQL(ctx, adminClient.db, rec, 0, 0, check.ActionDropOutbox, workload.KindOutbox, "", workload.AuthDropOutboxSQL())
		if err != nil {
			return err
		}
		if dropRec.Outcome != history.OK || dropRec.Count != 1 || !dropRec.Changed {
			return fmt.Errorf("DROP OUTBOX got outcome=%s count=%d changed=%t, want OK count=1 changed=true", dropRec.Outcome, dropRec.Count, dropRec.Changed)
		}
		if _, err := sendControlSQL(ctx, adminClient.db, rec, 0, 0, check.ActionResumeOutbox, workload.KindOutbox, "", "RESUME OUTBOX"); err != nil {
			return err
		}

		// Phase 3: seed-driven unplanned multi-role concurrent phase.
		// Odd runs trigger the pre-kill snapshot + SIGKILL mid-phase so the
		// server dies while concurrent multi-role operations are in flight.
		var (
			doneOps  atomic.Int64
			killOnce sync.Once
			killErr  error
			snapErr  error
		)
		w3Err := testworkers.EachOn(workload.AuthUnplannedWorkers, workload.AuthUnplannedWorkers, func(w int) error {
			ops := workload.AuthUnplannedOpsForWorker(plan, w)
			admW, err := newClient(adminAuth)
			if err != nil {
				if killedMidRun.Load() {
					return nil
				}
				return err
			}
			defer admW.close()
			sendUnplanned := func(id authIdentity, workerID int, op workload.TxOp) error {
				cl, cerr := newClient(id)
				if cerr != nil {
					if killedMidRun.Load() {
						return nil
					}
					return cerr
				}
				defer cl.close()
				if _, _, _, serr := cl.sendOp(ctx, 0, workerID, op, "", rec); serr != nil {
					if killedMidRun.Load() {
						return nil
					}
					return serr
				}
				return nil
			}
			for _, op := range ops {
				if killedMidRun.Load() {
					return nil
				}
				switch op.Kind {
				case workload.AuthOpGrant, workload.AuthOpRevoke:
					if _, _, _, err := admW.sendOp(ctx, 0, 50+w, workload.AuthUnplannedDDLOp(op), "", rec); err != nil && !killedMidRun.Load() {
						return err
					}
				case workload.AuthOpAlterToken:
					cur := dynTokens.get(op.TokenSlot, false)
					tokName, _ := cur.tokenName.Get()
					curGen, _ := cur.tokenGen.Get()
					newTok, newSHA, derr := deriveNamedToken(uint64(seed), workload.StreamAuth+uint64(2000+op.Marker-100000))
					if derr != nil {
						return derr
					}
					ddl := workload.AuthDDLOp(op.Marker, fmt.Sprintf("ALTER TOKEN %s SET (sha256 = '%s')", tokName, newSHA))
					out, _, _, err := admW.sendOp(ctx, 0, 50+w, ddl, "", rec)
					if err != nil {
						if killedMidRun.Load() {
							return nil
						}
						return err
					}
					if out == history.OK {
						dynTokens.replace(op.TokenSlot, authIdentity{
							token:     opt.Some(newTok),
							tokenName: opt.Some(tokName),
							tokenGen:  opt.Some(curGen + 1),
							roleNames: []string{dynRoles[op.RoleSlot]},
						})
					}
				case workload.AuthOpDropCreateToken:
					cur := dynTokens.get(op.TokenSlot, false)
					oldName, _ := cur.tokenName.Get()
					freshName := fmt.Sprintf("t_dyn_%d_%d", op.TokenSlot, op.Seq+1)
					newTok, newSHA, derr := deriveNamedToken(uint64(seed), workload.StreamAuth+uint64(3000+op.Marker-100000))
					if derr != nil {
						return derr
					}
					ddl := workload.AuthDDLOp(op.Marker,
						"DROP TOKEN "+oldName,
						fmt.Sprintf("CREATE TOKEN %s WITH (role = '%s', sha256 = '%s')", freshName, dynRoles[op.RoleSlot], newSHA),
					)
					out, _, _, err := admW.sendOp(ctx, 0, 50+w, ddl, "", rec)
					if err != nil {
						if killedMidRun.Load() {
							return nil
						}
						return err
					}
					if out == history.OK {
						dynTokens.replace(op.TokenSlot, authIdentity{
							token:     opt.Some(newTok),
							tokenName: opt.Some(freshName),
							tokenGen:  opt.Some(history.TokenGeneration(1)),
							roleNames: []string{dynRoles[op.RoleSlot]},
						})
					}
				case workload.AuthOpRead:
					id := dynTokens.get(op.TokenSlot, op.StaleToken)
					if op.UseReadAll {
						id = ids[workload.AuthTokReadAll]
					} else if op.UseMonitor {
						id = ids[workload.AuthTokMonitor]
					}
					if err := sendUnplanned(id, 40+w, workload.AuthUnplannedReadOp(op)); err != nil {
						return err
					}
				case workload.AuthOpWrite:
					id := dynTokens.get(op.TokenSlot, op.StaleToken)
					if err := sendUnplanned(id, 40+w, workload.AuthUnplannedWriteOp(op)); err != nil {
						return err
					}
				case workload.AuthOpReplay:
					id := dynTokens.get(op.TokenSlot, op.StaleToken)
					srcOp := plan.Unplanned[op.ReplayOf]
					if err := sendUnplanned(id, 40+w, workload.AuthUnplannedWriteOp(srcOp)); err != nil {
						return err
					}
				case workload.AuthOpStreamOpenClose:
					id := dynTokens.get(op.TokenSlot, false)
					cl, cerr := newClient(id)
					if cerr != nil {
						if killedMidRun.Load() {
							return nil
						}
						return cerr
					}
					sub, serr := openSubscribedConsume(ctx, cl, workload.AuthConsumer, fmt.Sprintf("auth-dyn-%d-%d", w, op.Seq))
					if serr == nil {
						_ = sub.stream.Close()
						recordAuthConsumeEnd(rec, 40+w, 0, workload.AuthConsumer, fmt.Sprintf("auth-dyn-%d-%d", w, op.Seq), id)
					}
					cl.close()
				}
				if plan.KillLife0 && int(doneOps.Add(1)) >= plan.KillAfterOps {
					killOnce.Do(func() {
						if p0.control != nil && !p0.hasExited() {
							snap, ok, serr := snapshotControlScenes(p0.control)
							if ok {
								lifeScenes.record(0, snap)
							} else if serr != nil {
								snapErr = serr
							}
						}
						killedMidRun.Store(true)
						s0, _, kerr := endServer(p0, dir, 0, syscall.SIGKILL)
						stop0Mid = s0
						killErr = kerr
					})
					return nil
				}
			}
			return nil
		})
		return errors.Join(w3Err, snapErr, killErr)
	}()
	if driveErr != nil {
		if !killedMidRun.Load() {
			var snapErr error
			if p0.control != nil {
				if snap, ok, serr := snapshotControlScenes(p0.control); ok {
					lifeScenes.record(0, snap)
				} else if serr != nil {
					snapErr = serr
				}
			}
			_, _, stopErr := endServer(p0, dir, 0, syscall.SIGKILL)
			return keepErr(errors.Join(driveErr, snapErr, stopErr))
		}
		return keepErr(driveErr)
	}
	if plan.KillLife0 {
		stop0 := stop0Mid
		if !killedMidRun.Load() {
			if p0.control != nil && !p0.hasExited() {
				snap, ok, serr := snapshotControlScenes(p0.control)
				if ok {
					lifeScenes.record(0, snap)
				}
				if serr != nil {
					_, _, _ = endServer(p0, dir, 0, syscall.SIGKILL)
					return keepErr(serr)
				}
			}
			var kerr error
			stop0, _, kerr = endServer(p0, dir, 0, syscall.SIGKILL)
			if kerr != nil {
				return keepErr(kerr)
			}
		}
		logLines = append(logLines, stop0.Lines...)
		res.Killed++
		ends.Killed = append(ends.Killed, 0)
		p1, ctl1, scenes1, err := startLife(1, true)
		if err != nil {
			return keepErr(err)
		}
		defer func() {
			if ctl1 != nil {
				_ = ctl1.close()
			}
		}()
		if p1.addr == "" {
			stop1, _, _ := endServer(p1, dir, 1, syscall.SIGTERM)
			res.Stop = stop1
			return keepErr(errors.New("auth server life 1 exited before server_started"))
		}
		if err := sendAll(ctx, p1.addr, history.EntryGRPC, adminAuth, 1, 0, []workload.TxOp{workload.AuthFinalReadOp()}, rec); err != nil {
			_, _, _ = endServer(p1, dir, 1, syscall.SIGKILL)
			return keepErr(err)
		}
		stop1, _, err := endServer(p1, dir, 1, syscall.SIGTERM)
		if err != nil {
			return keepErr(err)
		}
		logLines = append(logLines, stop1.Lines...)
		counted1, err := readScenes(scenes1)
		if err != nil {
			return keepErr(err)
		}
		lifeScenes.record(1, counted1)
		res.Stop = stop1
		clean = !stop1.Stopped && !stop1.Killed
	} else {
		stop0, _, err := endServer(p0, dir, 0, syscall.SIGTERM)
		if err != nil {
			return keepErr(err)
		}
		logLines = append(logLines, stop0.Lines...)
		counted0, err := readScenes(scenes0)
		if err != nil {
			return keepErr(err)
		}
		lifeScenes.record(0, counted0)
		res.Stop = stop0
		clean = !stop0.Stopped && !stop0.Killed
	}
	res.History = rec.history()
	res.Consumes = rec.consumeHistory()
	res.SpaceWindows = rec.diskSpaceWindows()
	lifeScenes.mergeInto(res.Scenes)
	if !checkDropOutboxAuditLines(logLines) {
		res.Violations = append(res.Violations, history.Violation{
			Check:     history.CheckNameHistory,
			Invariant: "AU-1",
			Message:   "DROP OUTBOX did not emit the expected structured audit event",
		})
	}
	if err := checkServerRun(ctx, dir, dataDir, res, clean, false, ends, logLines, opt.Some(uint64(seed)), adminAuth, sqlmodel.AuthTenantLayout()); err != nil {
		return keepErr(err)
	}
	if res.Scenes[authcheck.SceneLinkPKShortcutReadOK] == 0 {
		res.Violations = append(res.Violations, history.Violation{
			Check:     history.CheckNameHistory,
			Invariant: "AU-1",
			Message:   "auth load recorded 0 successful ENFORCED LINK PK-shortcut reads",
		})
	}
	if res.Scenes[authcheck.SceneMode3SysviewReadOK] == 0 {
		res.Violations = append(res.Violations, history.Violation{
			Check:     history.CheckNameHistory,
			Invariant: "AU-1",
			Message:   "auth load recorded 0 successful Mode 3 system view reads",
		})
	}
	if len(res.Violations) == 0 {
		if err := os.RemoveAll(dir); err != nil {
			return nil, 0, fmt.Errorf("remove auth run dir: %w", err)
		}
		return res, 1, nil
	}
	res.Kept = dir
	if err := res.Keep(dir); err != nil {
		return nil, 0, fmt.Errorf("keep auth run of seed %s in %s: %w", seed, dir, err)
	}
	return res, 1, nil
}
