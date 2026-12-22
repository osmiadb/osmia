package harness

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"slices"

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
// fence still persists at final stop for CheckSerialStateFor.
func authSmokeRun(seed Seed, defects []string) (serverRun, error) {
	layout := sqlmodel.AuthTenantLayout()
	plan := workload.NewTxLoadFor(uint64(seed), layout)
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
			if _, err := readMetricsWithAuth(ctx, s.addr, s.auth); err != nil {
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
			return sendAllWithAuth(ctx, s.addr, history.EntryGRPC, s.auth, life, s.worker, ops, s.rec)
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
	plan := workload.NewTxLoadFor(uint64(seed), layout)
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

// runAuthRun runs an authenticated bootstrapped mixed-tenant server run with
// post-bootstrap tenant types and tables, role and grant DDL, a live tenant
// fence, CLI commands, /metrics scrapes (authorized and unauthorized), and
// serial equivalence verification.
func runAuthRun(ctx context.Context, root string, seed Seed, defects []string) (*Result, error) {
	run, err := authSmokeRun(seed, defects)
	if err != nil {
		return nil, err
	}
	res, _, err := runServerFault(ctx, root, run)
	return res, err
}
