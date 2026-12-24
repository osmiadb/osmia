package harness

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/jose"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/testkit/jwkstest"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

const (
	jwksFaultClockStart = "2100-03-01T00:00:00Z"
	jwksFaultTenantType = "h_tenant"
	jwksFaultTable      = "jwks_items"
	jwksFaultRole       = "r_jwks"
	jwksFaultAudV1      = "osmia-jwks-v1"
	jwksFaultAudV2      = "osmia-jwks-v2"
	jwksFaultRoleClaim  = "osmia_roles"
	jwksFaultTenantClm  = "tenant_id"
	jwksFaultTenant0    = "jwks-t0"
	jwksFaultTenant1    = "jwks-t1"
	jwksFaultKid1       = "jwks-k1"
	jwksFaultKid2       = "jwks-k2"
	jwksFaultMarkerBase = int64(350000)
	jwksFaultRefreshGap = 10*time.Minute + time.Second
	jwksFaultCooldown   = 11 * time.Second
	jwksFaultWaitLimit  = 15 * time.Second
)

type jwksFaultDriver func(ctx context.Context, dir string, s Seed, defects []string, res *Result) (int, error)

func runJWKSFaultVariant(driver jwksFaultDriver) func(context.Context, string, Seed, []string) (*Result, int, error) {
	return func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		if !testport.Enabled {
			return nil, 0, errors.New("a JWKS fault run needs the test-only build; run the tests with -tags osmiatest")
		}
		if err := checkDefects(defects); err != nil {
			return nil, 0, err
		}
		if err := os.MkdirAll(root, 0o755); err != nil {
			return nil, 0, fmt.Errorf("create JWKS fault root %s: %w", root, err)
		}
		dir, err := os.MkdirTemp(root, fmt.Sprintf("jwks-fault-seed-%s-", s))
		if err != nil {
			return nil, 0, fmt.Errorf("create JWKS fault dir: %w", err)
		}
		res := &Result{Seed: s, LogLayer: ServerLogLayer, Scenes: check.Scenes{}}
		injected, rerr := driver(ctx, dir, s, defects, res)
		if rerr != nil {
			res.Kept = dir
			if kerr := res.Keep(dir); kerr != nil {
				rerr = errors.Join(rerr, kerr)
			}
			return nil, 0, fmt.Errorf("run JWKS fault seed %s kept in %s: %w", s, dir, rerr)
		}
		if len(res.Violations) == 0 {
			if err := os.RemoveAll(dir); err != nil {
				return nil, 0, fmt.Errorf("remove JWKS fault dir %s: %w", dir, err)
			}
			return res, injected, nil
		}
		res.Kept = dir
		if err := res.Keep(dir); err != nil {
			return nil, 0, fmt.Errorf("keep JWKS fault seed %s in %s: %w", s, dir, err)
		}
		return res, injected, nil
	}
}

type jwksIssuerDef struct {
	name      string
	issuer    string
	audience  string
	roles     []string
	roleClaim string
	bound     bool
}

type jwksSecretRecorder struct {
	mu       sync.Mutex
	rawJWTs  []string
	subjects []string
}

func (r *jwksSecretRecorder) record(raw, sub string) {
	r.mu.Lock()
	r.rawJWTs = append(r.rawJWTs, raw)
	r.subjects = append(r.subjects, sub)
	r.mu.Unlock()
}

func (r *jwksSecretRecorder) watch() check.SecretWatch {
	r.mu.Lock()
	defer r.mu.Unlock()
	return check.SecretWatch{
		RawJWTs:  slices.Clone(r.rawJWTs),
		Subjects: slices.Clone(r.subjects),
	}
}

type jwksMintParams struct {
	key        jwkstest.SigningKey
	kid        string
	issuer     jwksIssuerDef
	issuerID   uint64
	generation uint64
	audience   string
	subject    string
	expiresAt  time.Time
	roles      []string
	tenantID   string
}

func (r *jwksSecretRecorder) mint(p jwksMintParams) (authIdentity, error) {
	aud := p.audience
	if aud == "" {
		aud = p.issuer.audience
	}
	claims := map[string]any{
		"iss": p.issuer.issuer,
		"aud": aud,
		"sub": p.subject,
		"exp": p.expiresAt.Unix(),
	}
	var roleClaim opt.Val[history.RoleClaimValue]
	if p.issuer.roleClaim != "" && len(p.roles) > 0 {
		claims[p.issuer.roleClaim] = p.roles
		roleClaim = opt.Some(history.RoleClaimValue{
			Key:    p.issuer.roleClaim,
			Values: slices.Clone(p.roles),
		})
	}
	var (
		bound       opt.Val[history.TenantRef]
		tenantClaim opt.Val[history.TenantClaimValue]
	)
	if p.issuer.bound && p.tenantID != "" {
		claims[jwksFaultTenantClm] = p.tenantID
		tenantClaim = opt.Some(history.TenantClaimValue{Key: jwksFaultTenantClm, ID: p.tenantID})
		bound = opt.Some(history.TenantRef{Type: "public." + jwksFaultTenantType, ID: p.tenantID})
	}
	raw, err := jwkstest.MintJWT(p.key, "ES256", opt.Some(p.kid), claims)
	if err != nil {
		return authIdentity{}, err
	}
	r.record(raw, p.subject)
	cred := history.JWTCredential{
		IssuerGeneration: opt.Some(p.generation),
		TokenIssuerName:  opt.Some(p.issuer.name),
		IssuerClaim:      opt.Some(p.issuer.issuer),
		Audience:         opt.Some(aud),
		Subject:          opt.Some(p.subject),
		BoundTenant:      bound,
		TenantClaim:      tenantClaim,
		RoleClaim:        roleClaim,
		ExpiresAtMicros:  opt.Some(p.expiresAt.UnixMicro()),
		KeyID:            opt.Some(p.kid),
	}
	if p.issuerID != 0 {
		cred.TokenIssuerID = opt.Some(p.issuerID)
	}
	return authIdentity{
		token:     opt.Some(fencetoken.NewBearerSecret(raw)),
		roleNames: slices.Clone(p.roles),
		jwt:       cred,
	}, nil
}

type jwksFaultEnv struct {
	dir        string
	dataDir    string
	removedDir string
	seed       Seed
	defects    []string
	adminAuth  authIdentity
	rec        *recorder
	secrets    *jwksSecretRecorder
	lifeScenes lifeSceneSnapshots
	logLines   []check.LogLine
	ends       workload.LifeEnds
	res        *Result
	clockMu    sync.Mutex
	curClock   time.Time
	seq        int
	nextMarker int64
}

func newJWKSFaultEnv(dir string, seed Seed, defects []string, res *Result) (*jwksFaultEnv, error) {
	dataDir := filepath.Join(dir, "data")
	removedDir := filepath.Join(dir, removedWALDir)
	if err := os.MkdirAll(removedDir, 0o755); err != nil {
		return nil, err
	}
	adminAuth, err := bootstrapAdminIdentity(uint64(seed))
	if err != nil {
		return nil, err
	}
	startTime, err := time.Parse(time.RFC3339, jwksFaultClockStart)
	if err != nil {
		return nil, err
	}
	return &jwksFaultEnv{
		dir:        dir,
		dataDir:    dataDir,
		removedDir: removedDir,
		seed:       seed,
		defects:    defects,
		adminAuth:  adminAuth,
		rec:        &recorder{},
		secrets:    &jwksSecretRecorder{},
		res:        res,
		curClock:   startTime,
		nextMarker: jwksFaultMarkerBase + 100,
	}, nil
}

func (e *jwksFaultEnv) marker() int64 {
	e.clockMu.Lock()
	defer e.clockMu.Unlock()
	m := e.nextMarker
	e.nextMarker++
	return m
}

func (e *jwksFaultEnv) issuerBase() string {
	rng := rand.New(rand.NewPCG(uint64(e.seed), workload.StreamAuth^0x6a776b))
	return fmt.Sprintf("https://jwks-fault-%08x.example", rng.Uint32())
}

func (e *jwksFaultEnv) startLife(ctx context.Context, life int) (*serverProcess, *controlSocket, string, error) {
	e.clockMu.Lock()
	setAt := e.curClock.UTC().Format(time.RFC3339)
	e.clockMu.Unlock()
	scenesPath := filepath.Join(e.dir, fmt.Sprintf("life-%d.scenes", life))
	ctl, err := listenControl()
	if err != nil {
		return nil, nil, "", err
	}
	spec := serverSpec{
		Args:              append(serverArgs(e.dataDir), "--auth"),
		KeepWAL:           e.removedDir,
		SmallThresholds:   true,
		AuthBootstrapSeed: opt.Some(uint64(e.seed)),
		Defects:           e.defects,
		Scenes:            scenesPath,
	}
	initReqs := []controlRequest{{Op: "clock", Name: testport.OsClock, Set: setAt}}
	p, serr := startServer(ctx, e.dir, fmt.Sprintf("life-%d.spec.json", life), spec, ctl, initReqs...)
	if serr != nil {
		_ = ctl.close()
		return nil, nil, "", serr
	}
	if p.addr == "" {
		stop, _, _ := endServer(p, e.dir, life, syscall.SIGTERM)
		e.res.Stop = stop
		_ = ctl.close()
		return nil, nil, "", fmt.Errorf("jwks server life %d exited before server_started", life)
	}
	e.clockMu.Lock()
	e.ends.Starts = append(e.ends.Starts, e.curClock)
	e.clockMu.Unlock()
	return p, ctl, scenesPath, nil
}

func (e *jwksFaultEnv) advanceClock(ctl *control, d time.Duration) (time.Time, error) {
	e.clockMu.Lock()
	defer e.clockMu.Unlock()
	next := e.curClock.Add(d)
	if _, err := ctl.do(controlRequest{Op: "clock", Name: testport.OsClock, Set: next.UTC().Format(time.RFC3339)}); err != nil {
		return time.Time{}, err
	}
	e.curClock = next
	return next, nil
}

func (e *jwksFaultEnv) stopClean(life int, p *serverProcess, scenesPath string) (bool, error) {
	stop, _, err := endServer(p, e.dir, life, syscall.SIGTERM)
	if err != nil {
		return false, err
	}
	e.logLines = append(e.logLines, stop.Lines...)
	counted, rerr := readScenes(scenesPath)
	if rerr != nil {
		return false, rerr
	}
	e.lifeScenes.record(life, counted)
	e.res.Stop = stop
	return !stop.Stopped && !stop.Killed, nil
}

func (e *jwksFaultEnv) killLife(life int, p *serverProcess) error {
	var snapErr error
	if p.control != nil && !p.hasExited() {
		snap, ok, serr := snapshotControlScenes(p.control)
		if ok {
			e.lifeScenes.record(life, snap)
		} else if serr != nil {
			snapErr = serr
		}
	}
	stop, _, kerr := endServer(p, e.dir, life, syscall.SIGKILL)
	e.logLines = append(e.logLines, stop.Lines...)
	e.res.Killed++
	e.ends.Killed = append(e.ends.Killed, life)
	return errors.Join(snapErr, kerr)
}

func (e *jwksFaultEnv) finalize(ctx context.Context, clean bool) error {
	e.res.History = e.rec.history()
	e.res.Consumes = e.rec.consumeHistory()
	e.lifeScenes.mergeInto(e.res.Scenes)
	return checkServerRunWithSecrets(
		ctx,
		e.dir,
		e.dataDir,
		e.res,
		clean,
		false,
		e.ends,
		e.logLines,
		opt.Some(uint64(e.seed)),
		e.adminAuth,
		sqlmodel.AuthTenantLayout(),
		e.secrets.watch(),
	)
}

func (e *jwksFaultEnv) lookupIssuerIDs(ctx context.Context) (map[string]uint64, error) {
	e.seq++
	return readIssuerIDs(ctx, e.dir, e.dataDir, e.removedDir, e.seq)
}

func readIssuerIDs(ctx context.Context, dir, dataDir, removedDir string, seq int) (map[string]uint64, error) {
	into := filepath.Join(dir, fmt.Sprintf("issuer-readback-%d", seq))
	defer func() { _ = os.RemoveAll(into) }()
	frames, err := readLiveCommitLogFrames(ctx, filepath.Join(dataDir, serverWALDir), removedDir, into)
	if err != nil {
		return nil, err
	}
	byID := map[uint64]string{}
	out := map[string]uint64{}
	want := logentry.LSN(1)
	metaFrames := 0
	for _, fe := range frames {
		if fe.ShardID != shardmap.MetaID {
			continue
		}
		if fe.LSN != want {
			return nil, fmt.Errorf("shard %q frame has LSN %d, want contiguous LSN %d", fe.ShardID, fe.LSN, want)
		}
		want++
		metaFrames++
		entry, err := logentry.DecodeEntry(fe.LSN, fe.Data)
		if err != nil {
			return nil, fmt.Errorf("decode Meta entry at LSN %d: %w", fe.LSN, err)
		}
		for _, m := range entry.Mutations {
			switch mut := m.(type) {
			case logentry.TablePut:
				if !bytes.HasPrefix(mut.Key, keys.Issuer.Tag()) {
					continue
				}
				id, err := catalog.DecodeIssuerKey(mut.Key)
				if err != nil {
					return nil, err
				}
				rec, err := catalog.DecodeTokenIssuerRecord(mut.Value)
				if err != nil {
					return nil, err
				}
				if prev, ok := byID[uint64(id)]; ok && prev != rec.Name.String() && out[prev] == uint64(id) {
					delete(out, prev)
				}
				byID[uint64(id)] = rec.Name.String()
				out[rec.Name.String()] = uint64(id)
			case logentry.TableDelete:
				if !bytes.HasPrefix(mut.Key, keys.Issuer.Tag()) {
					continue
				}
				id, err := catalog.DecodeIssuerKey(mut.Key)
				if err != nil {
					return nil, err
				}
				if prev, ok := byID[uint64(id)]; ok {
					if out[prev] == uint64(id) {
						delete(out, prev)
					}
					delete(byID, uint64(id))
				}
			}
		}
	}
	if metaFrames == 0 {
		return nil, errors.New("meta shard missing from WAL readback")
	}
	return out, nil
}

func jwksDDLOp(marker int64, sqls ...string) workload.TxOp {
	steps := make([]history.Step, len(sqls))
	for i, s := range sqls {
		steps[i] = history.Step{SQL: s}
	}
	return workload.TxOp{
		Body: workload.ExecuteTxBody{
			Mode:        workload.BatchReadWrite(),
			Steps:       steps,
			Emits:       nil,
			Settlements: nil,
			Idempotency: opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(marker), TTLSeconds: 0}),
			Limit:       0,
			Cut:         opt.None[workload.BatchCut](),
			Sched:       opt.None[workload.SchedFill](),
		},
	}
}

func createIssuerSQL(iss jwksIssuerDef, jwksURL string) string {
	quoted := make([]string, len(iss.roles))
	for i, r := range iss.roles {
		quoted[i] = "'" + r + "'"
	}
	var opts []string
	opts = append(opts, "jwks_url = '"+jwksURL+"'")
	opts = append(opts, "audience = '"+iss.audience+"'")
	opts = append(opts, "roles = ARRAY["+joinComma(quoted)+"]")
	if iss.roleClaim != "" {
		opts = append(opts, "role_claim = '"+iss.roleClaim+"'")
	}
	if iss.bound {
		opts = append(opts, "tenant_type = '"+jwksFaultTenantType+"'", "tenant_claim = '"+jwksFaultTenantClm+"'")
	}
	return fmt.Sprintf("CREATE TOKEN ISSUER %s FOR '%s' WITH (%s)", iss.name, iss.issuer, joinComma(opts))
}

func joinComma(items []string) string {
	var b bytes.Buffer
	for i, item := range items {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(item)
	}
	return b.String()
}

func startJWKSFake(keys ...jwkstest.JWK) (*jwkstest.Server, error) {
	doc, err := jwkstest.EncodeJWKS(keys...)
	if err != nil {
		return nil, err
	}
	return jwkstest.NewServer(doc)
}

func awaitIssuerFetchStat(ctx context.Context, admin *serverClient, issName string, wantFailing, wantFetched bool) error {
	sql := fmt.Sprintf("SELECT jwks_fetch_failing, jwks_fetched_at IS NOT NULL AS has_fetch FROM system.token_issuer_stats WHERE name = '%s'", issName)
	var lastErr error
	ok := procrunner.Until(jwksFaultWaitLimit, func() bool {
		if ctx.Err() != nil {
			lastErr = ctx.Err()
			return false
		}
		st, err := admin.db.Query(ctx, &osmiav1.QueryRequest{Sql: sql})
		if err != nil {
			lastErr = err
			return false
		}
		var failing, hasFetch, found bool
		for {
			resp, rerr := st.Receive()
			if rerr != nil {
				if !errors.Is(rerr, io.EOF) {
					lastErr = rerr
				}
				break
			}
			for _, row := range resp.GetRows() {
				vs := row.GetValues()
				if len(vs) >= 2 {
					failing, hasFetch, found = vs[0].GetBoolValue(), vs[1].GetBoolValue(), true
				}
			}
		}
		_ = st.Close()
		return found && failing == wantFailing && hasFetch == wantFetched
	})
	if ok {
		return nil
	}
	if lastErr != nil {
		return fmt.Errorf("timeout waiting for token_issuer_stats(%s) failing=%t hasFetch=%t: %w", issName, wantFailing, wantFetched, lastErr)
	}
	return fmt.Errorf("timeout waiting for token_issuer_stats(%s) failing=%t hasFetch=%t", issName, wantFailing, wantFetched)
}

func waitServerCounter(ctx context.Context, label string, read func() int64, wantGreaterThan int64) error {
	ok := procrunner.Until(jwksFaultWaitLimit, func() bool {
		return ctx.Err() == nil && read() > wantGreaterThan
	})
	if !ok {
		return fmt.Errorf("timeout waiting for %s > %d (got %d)", label, wantGreaterThan, read())
	}
	return nil
}

func hasLogEvent(lines []check.LogLine, event string) bool {
	return slices.ContainsFunc(lines, func(l check.LogLine) bool {
		return l.Event == event
	})
}

func jwksSetupBaseOps(issuers []jwksIssuerDef, jwksURL string, withStream, withFence, withAnyTenant bool) []workload.TxOp {
	schemaSQL := []string{
		"CREATE TENANT TYPE " + jwksFaultTenantType + " AS STRING",
		workload.CreateTenantMarkerTable,
		"CREATE TABLE " + jwksFaultTable + " (tn " + jwksFaultTenantType + ", id INT64, val INT64, PRIMARY KEY (tn, id)) TENANT KEY (tn)",
		"CREATE ROLE " + jwksFaultRole,
		"GRANT INSERT ON TABLE " + workload.TenantMarkerTable + " TO " + jwksFaultRole,
		"GRANT SELECT, INSERT ON TABLE public." + jwksFaultTable + " TO " + jwksFaultRole,
	}
	if withAnyTenant {
		schemaSQL = append(schemaSQL, "GRANT ANY TENANT ON TENANT TYPE "+jwksFaultTenantType+" TO "+jwksFaultRole)
	}
	if withFence {
		schemaSQL = append(schemaSQL, "GRANT FENCE ON TENANT TYPE "+jwksFaultTenantType+" TO "+jwksFaultRole)
	}
	if withStream {
		schemaSQL = append(schemaSQL,
			workload.ConsumerStreams[0].Create(),
			workload.ConsumerSpecs[0].Create(),
			"GRANT CONSUME ON CONSUMER public."+workload.CwWorkName+" TO "+jwksFaultRole,
			"GRANT EMIT ON STREAM public."+workload.CwWorkStream+" TO "+jwksFaultRole,
		)
	}
	issSQL := make([]string, len(issuers))
	for i, iss := range issuers {
		issSQL[i] = createIssuerSQL(iss, jwksURL)
	}
	return []workload.TxOp{
		jwksDDLOp(jwksFaultMarkerBase+1, schemaSQL...),
		jwksDDLOp(jwksFaultMarkerBase+2, issSQL...),
	}
}

func (e *jwksFaultEnv) insertOp(tn string, id, val int64) workload.TxOp {
	return workload.ExecuteTxOp(
		tn,
		history.Step{SQL: fmt.Sprintf("INSERT INTO %s (id, val) VALUES (%d, %d)", jwksFaultTable, id, val)},
		workload.MarkerStepIn(tn, e.marker()),
	)
}

func jwksSelectOp(tn string, id int64) workload.TxOp {
	return workload.QueryStepOp(tn, history.Step{
		SQL: fmt.Sprintf("SELECT val FROM %s WHERE id = %d", jwksFaultTable, id),
	})
}

// jwksInitialUnavailableRun verifies Variant 0: jwkstest starts with HTTP 503,
// Stage 9 returns UNAVAILABLE ISSUER_KEYS_UNAVAILABLE quickly (< 10s), then
// jwkstest flips to OK and retries succeed across a clean child restart.
func jwksInitialUnavailableRun(ctx context.Context, dir string, s Seed, defects []string, res *Result) (injected int, err error) {
	key := jwkstest.P256().WithKID(jwksFaultKid1).WithAlg("ES256")
	srv, err := startJWKSFake(key.PublicJWK())
	if err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, srv.Close()) }()
	srv.SetFault(jwkstest.Status(http.StatusServiceUnavailable))

	env, err := newJWKSFaultEnv(dir, s, defects, res)
	if err != nil {
		return 0, err
	}
	iss := jwksIssuerDef{
		name:      "iss_init",
		issuer:    env.issuerBase() + "/init",
		audience:  jwksFaultAudV1,
		roles:     []string{jwksFaultRole},
		roleClaim: jwksFaultRoleClaim,
		bound:     true,
	}

	p0, ctl0, scenes0, err := env.startLife(ctx, 0)
	if err != nil {
		return 0, err
	}
	defer func() { _ = ctl0.close() }()

	drive0 := func() error {
		admin, err := newServerClient(p0.addr, history.EntryGRPC, env.adminAuth)
		if err != nil {
			return err
		}
		defer admin.close()
		for _, op := range jwksSetupBaseOps([]jwksIssuerDef{iss}, srv.URL(), false, false, false) {
			end, _, err := admin.sendOpEnd(ctx, 0, 0, op, "", env.rec)
			if err != nil {
				return err
			}
			if end.Outcome != history.OK {
				return fmt.Errorf("setup op failed: %+v", end)
			}
		}
		if err := awaitIssuerFetchStat(ctx, admin, iss.name, true, false); err != nil {
			return err
		}
		if err := waitServerCounter(ctx, "jwkstest witnessed faults", srv.WitnessedFaults, 0); err != nil {
			return err
		}
		issIDs, err := env.lookupIssuerIDs(ctx)
		if err != nil {
			return err
		}
		callerID, err := env.secrets.mint(jwksMintParams{
			key:        key,
			kid:        jwksFaultKid1,
			issuer:     iss,
			issuerID:   issIDs[iss.name],
			generation: 1,
			subject:    "jwks-v0-sub-1",
			expiresAt:  env.curClock.Add(2 * time.Hour),
			roles:      []string{jwksFaultRole},
			tenantID:   jwksFaultTenant0,
		})
		if err != nil {
			return err
		}
		jwtClient, err := newServerClient(p0.addr, history.EntryGRPC, callerID)
		if err != nil {
			return err
		}
		defer jwtClient.close()

		mBefore, err := readMetrics(ctx, p0.addr, env.adminAuth)
		if err != nil {
			return err
		}
		beforeUnavail := mBefore.sum("osmia_auth_failures_total", map[string]string{"cause": "issuer_keys_unavailable"})

		startWall := (clock.Real{}).Now()
		end, _, err := jwtClient.sendOpEnd(ctx, 0, 1, jwksSelectOp(jwksFaultTenant0, 1), "", env.rec)
		elapsed := (clock.Real{}).Now().Sub(startWall)
		if err != nil {
			return err
		}
		gotReason, _ := end.Reason.Get()
		if end.Outcome != history.Fail || gotReason != "ISSUER_KEYS_UNAVAILABLE" {
			return fmt.Errorf("stage 9 request got outcome=%s reason=%q, want Fail ISSUER_KEYS_UNAVAILABLE", end.Outcome, gotReason)
		}
		if elapsed >= 10*time.Second {
			return fmt.Errorf("stage 9 fast-fail took %s, want < 10s", elapsed)
		}
		mAfter, err := readMetrics(ctx, p0.addr, env.adminAuth)
		if err != nil {
			return err
		}
		afterUnavail := mAfter.sum("osmia_auth_failures_total", map[string]string{"cause": "issuer_keys_unavailable"})
		if afterUnavail < beforeUnavail+1 {
			return fmt.Errorf("osmia_auth_failures_total{cause=issuer_keys_unavailable}: before=%v after=%v", beforeUnavail, afterUnavail)
		}

		srv.SetFault(jwkstest.OK())
		if _, err := env.advanceClock(p0.control, jwksFaultCooldown); err != nil {
			return err
		}
		if end, _, err := jwtClient.sendOpEnd(ctx, 0, 1, env.insertOp(jwksFaultTenant0, 1, 101), "", env.rec); err != nil {
			return err
		} else if end.Outcome != history.OK {
			return fmt.Errorf("post-recovery INSERT got %+v, want OK", end)
		}
		if err := awaitIssuerFetchStat(ctx, admin, iss.name, false, true); err != nil {
			return err
		}
		return nil
	}()
	clean0, stopErr0 := env.stopClean(0, p0, scenes0)
	if err := errors.Join(drive0, stopErr0); err != nil {
		return 0, err
	}

	p1, ctl1, scenes1, err := env.startLife(ctx, 1)
	if err != nil {
		return 0, err
	}
	defer func() { _ = ctl1.close() }()

	drive1 := func() error {
		admin, err := newServerClient(p1.addr, history.EntryGRPC, env.adminAuth)
		if err != nil {
			return err
		}
		defer admin.close()
		if err := awaitIssuerFetchStat(ctx, admin, iss.name, false, true); err != nil {
			return err
		}
		issIDs, err := env.lookupIssuerIDs(ctx)
		if err != nil {
			return err
		}
		callerID, err := env.secrets.mint(jwksMintParams{
			key:        key,
			kid:        jwksFaultKid1,
			issuer:     iss,
			issuerID:   issIDs[iss.name],
			generation: 1,
			subject:    "jwks-v0-sub-2",
			expiresAt:  env.curClock.Add(2 * time.Hour),
			roles:      []string{jwksFaultRole},
			tenantID:   jwksFaultTenant0,
		})
		if err != nil {
			return err
		}
		jwtClient, err := newServerClient(p1.addr, history.EntryGRPC, callerID)
		if err != nil {
			return err
		}
		defer jwtClient.close()
		end, _, err := jwtClient.sendOpEnd(ctx, 1, 1, jwksSelectOp(jwksFaultTenant0, 1), "", env.rec)
		if err != nil {
			return err
		}
		if end.Outcome != history.OK {
			return fmt.Errorf("life 1 retry SELECT got %+v, want OK", end)
		}
		return nil
	}()
	clean1, stopErr1 := env.stopClean(1, p1, scenes1)
	if err := errors.Join(drive1, stopErr1); err != nil {
		return 0, err
	}
	if !hasLogEvent(env.logLines, "jwks_fetch_failing") || !hasLogEvent(env.logLines, "jwks_fetch_recovered") {
		return 0, errors.New("variant 0 did not log both jwks_fetch_failing and jwks_fetch_recovered")
	}
	if err := env.finalize(ctx, clean0 && clean1); err != nil {
		return 0, err
	}
	if srv.WitnessedFaults() > 0 {
		return 1, nil
	}
	return 0, nil
}

// jwksRefreshFailureCachedRun verifies Variant 1: after an initial fetch,
// HTTP 500, Redirect, DisconnectMidBody, OversizeBody, and corrupt JSON fail
// refreshes across +10m clock steps while cached keys keep authenticating,
// then recover and survive child SIGKILL.
func jwksRefreshFailureCachedRun(ctx context.Context, dir string, s Seed, defects []string, res *Result) (injected int, err error) {
	key := jwkstest.P256().WithKID(jwksFaultKid1).WithAlg("ES256")
	srv, err := startJWKSFake(key.PublicJWK())
	if err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, srv.Close()) }()

	env, err := newJWKSFaultEnv(dir, s, defects, res)
	if err != nil {
		return 0, err
	}
	iss := jwksIssuerDef{
		name:      "iss_cache",
		issuer:    env.issuerBase() + "/cache",
		audience:  jwksFaultAudV1,
		roles:     []string{jwksFaultRole},
		roleClaim: jwksFaultRoleClaim,
		bound:     true,
	}

	p0, ctl0, scenes0, err := env.startLife(ctx, 0)
	if err != nil {
		return 0, err
	}
	defer func() { _ = ctl0.close() }()

	var (
		callerID authIdentity
		issID    uint64
		killed   bool
	)
	drive0 := func() error {
		admin, err := newServerClient(p0.addr, history.EntryGRPC, env.adminAuth)
		if err != nil {
			return err
		}
		defer admin.close()
		for _, op := range jwksSetupBaseOps([]jwksIssuerDef{iss}, srv.URL(), false, false, false) {
			end, _, err := admin.sendOpEnd(ctx, 0, 0, op, "", env.rec)
			if err != nil {
				return err
			}
			if end.Outcome != history.OK {
				return fmt.Errorf("setup op failed: %+v", end)
			}
		}
		if err := awaitIssuerFetchStat(ctx, admin, iss.name, false, true); err != nil {
			return err
		}
		issIDs, err := env.lookupIssuerIDs(ctx)
		if err != nil {
			return err
		}
		issID = issIDs[iss.name]
		callerID, err = env.secrets.mint(jwksMintParams{
			key:        key,
			kid:        jwksFaultKid1,
			issuer:     iss,
			issuerID:   issID,
			generation: 1,
			subject:    "jwks-v1-sub-1",
			expiresAt:  env.curClock.Add(6 * time.Hour),
			roles:      []string{jwksFaultRole},
			tenantID:   jwksFaultTenant0,
		})
		if err != nil {
			return err
		}
		jwtClient, err := newServerClient(p0.addr, history.EntryGRPC, callerID)
		if err != nil {
			return err
		}
		defer jwtClient.close()
		if end, _, err := jwtClient.sendOpEnd(ctx, 0, 1, env.insertOp(jwksFaultTenant0, 1, 201), "", env.rec); err != nil {
			return err
		} else if end.Outcome != history.OK {
			return fmt.Errorf("initial cached INSERT got %+v, want OK", end)
		}

		faults := []struct {
			label string
			fault jwkstest.Fault
		}{
			{"status_500", jwkstest.Status(http.StatusInternalServerError)},
			{"redirect", jwkstest.Redirect(srv.URL() + "/redirected")},
			{"disconnect_mid_body", jwkstest.DisconnectMidBody()},
			{"oversize_body", jwkstest.OversizeBody(jose.MaxJWKSBodyBytes + 1024)},
			{"corrupt_json", jwkstest.RawBody([]byte("{not-json"))},
		}
		for _, fc := range faults {
			beforeFaults := srv.WitnessedFaults()
			srv.SetFault(fc.fault)
			if _, err := env.advanceClock(p0.control, jwksFaultRefreshGap); err != nil {
				return err
			}
			if err := waitServerCounter(ctx, fc.label+" witnessed", srv.WitnessedFaults, beforeFaults); err != nil {
				return err
			}
			if err := awaitIssuerFetchStat(ctx, admin, iss.name, true, true); err != nil {
				return err
			}
			end, _, err := jwtClient.sendOpEnd(ctx, 0, 1, jwksSelectOp(jwksFaultTenant0, 1), "", env.rec)
			if err != nil {
				return err
			}
			if len(defects) == 0 && end.Outcome != history.OK {
				return fmt.Errorf("cached JWT under %s got %+v, want OK", fc.label, end)
			}
			// Recover between faults so each step commits failing=true->false
			// before the next periodic clock jump.
			beforeOK := srv.Requests()
			srv.SetFault(jwkstest.OK())
			if _, err := env.advanceClock(p0.control, jwksFaultRefreshGap); err != nil {
				return err
			}
			if err := waitServerCounter(ctx, fc.label+" recovery fetch", srv.Requests, beforeOK); err != nil {
				return err
			}
			if err := awaitIssuerFetchStat(ctx, admin, iss.name, false, true); err != nil {
				return err
			}
		}

		// Re-enter refresh failure and SIGKILL life 0 while failing.
		beforeKillFault := srv.WitnessedFaults()
		srv.SetFault(jwkstest.Status(http.StatusInternalServerError))
		if _, err := env.advanceClock(p0.control, jwksFaultRefreshGap); err != nil {
			return err
		}
		if err := waitServerCounter(ctx, "pre-kill 500 witnessed", srv.WitnessedFaults, beforeKillFault); err != nil {
			return err
		}
		if err := awaitIssuerFetchStat(ctx, admin, iss.name, true, true); err != nil {
			return err
		}
		if _, _, err := jwtClient.sendOpEnd(ctx, 0, 1, jwksSelectOp(jwksFaultTenant0, 1), "", env.rec); err != nil {
			return err
		}
		killed = true
		return env.killLife(0, p0)
	}()
	if drive0 != nil {
		if !killed {
			_ = env.killLife(0, p0)
			_ = scenes0
		}
		return 0, drive0
	}

	srv.SetFault(jwkstest.OK())
	p1, ctl1, scenes1, err := env.startLife(ctx, 1)
	if err != nil {
		return 0, err
	}
	defer func() { _ = ctl1.close() }()

	drive1 := func() error {
		admin, err := newServerClient(p1.addr, history.EntryGRPC, env.adminAuth)
		if err != nil {
			return err
		}
		defer admin.close()
		if err := awaitIssuerFetchStat(ctx, admin, iss.name, false, true); err != nil {
			return err
		}
		jwtClient, err := newServerClient(p1.addr, history.EntryGRPC, callerID)
		if err != nil {
			return err
		}
		defer jwtClient.close()
		end, _, err := jwtClient.sendOpEnd(ctx, 1, 1, jwksSelectOp(jwksFaultTenant0, 1), "", env.rec)
		if err != nil {
			return err
		}
		if end.Outcome != history.OK {
			return fmt.Errorf("life 1 SELECT after SIGKILL got %+v, want OK", end)
		}
		return nil
	}()
	clean1, stopErr1 := env.stopClean(1, p1, scenes1)
	if err := errors.Join(drive1, stopErr1); err != nil {
		return 0, err
	}
	if !hasLogEvent(env.logLines, "jwks_fetch_failing") || !hasLogEvent(env.logLines, "jwks_fetch_recovered") {
		return 0, errors.New("variant 1 did not log both jwks_fetch_failing and jwks_fetch_recovered")
	}
	if err := env.finalize(ctx, clean1); err != nil {
		return 0, err
	}
	if srv.WitnessedFaults() > 0 {
		return 1, nil
	}
	return 0, nil
}
