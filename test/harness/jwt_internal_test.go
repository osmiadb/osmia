package harness

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/testkit/jwkstest"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

type recordingJWTMinter struct {
	key      jwkstest.SigningKey
	mu       sync.Mutex
	rawJWTs  []string
	subjects []string
}

func (m *recordingJWTMinter) Mint(req workload.JWTMintRequest) (string, error) {
	claims := map[string]any{
		"iss": req.Issuer,
		"aud": req.Audience,
		"sub": req.Subject,
		"exp": req.ExpiresAt,
	}
	if req.RoleClaim != "" && len(req.Roles) > 0 {
		claims[req.RoleClaim] = req.Roles
	}
	if req.TenantClaim != "" && req.TenantID != "" {
		claims[req.TenantClaim] = req.TenantID
	}
	var kid opt.Val[string]
	if req.KeyID != "" {
		kid = opt.Some(req.KeyID)
	}
	tok, err := jwkstest.MintJWT(m.key, "ES256", kid, claims)
	if err != nil {
		return "", err
	}
	m.mu.Lock()
	m.rawJWTs = append(m.rawJWTs, tok)
	m.subjects = append(m.subjects, req.Subject)
	m.mu.Unlock()
	return tok, nil
}

func (m *recordingJWTMinter) watch() check.SecretWatch {
	m.mu.Lock()
	defer m.mu.Unlock()
	return check.SecretWatch{
		RawJWTs:  append([]string(nil), m.rawJWTs...),
		Subjects: append([]string(nil), m.subjects...),
	}
}

func jwtAuthIdentity(spec workload.JWTCallerSpec) authIdentity {
	return authIdentity{
		token:     opt.Some(fencetoken.NewBearerSecret(spec.Bearer)),
		roleNames: spec.RoleNames,
		jwt:       spec.Credential,
	}
}

func readIssuerIDs(ctx context.Context, dir, dataDir, removedDir string, seq int) (map[string]uint64, error) {
	into := filepath.Join(dir, fmt.Sprintf("issuer-readback-%d", seq))
	defer func() { _ = os.RemoveAll(into) }()
	mr, err := readMultiCommits(ctx, filepath.Join(dataDir, serverWALDir), removedDir, into)
	if err != nil {
		return nil, err
	}
	meta := mr.byShard[shardmap.MetaID]
	if meta == nil {
		return nil, errors.New("Meta shard missing from WAL readback")
	}
	byID := map[uint64]string{}
	out := map[string]uint64{}
	for _, cm := range meta.commits {
		e, err := logentry.DecodeEntry(cm.LSN, cm.Data)
		if err != nil {
			return nil, fmt.Errorf("decode Meta entry at LSN %d: %w", cm.LSN, err)
		}
		for _, m := range e.Mutations {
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
	return out, nil
}

func openRecordedConsume(ctx context.Context, rec *recorder, worker, life, conn int, c *serverClient, target, tn string, auth authIdentity) (*authSubHandle, error) {
	invoked := rec.position()
	rec.consume(auth.applyConsume(history.ConsumeRecord{
		Worker:    worker,
		Life:      life,
		Kind:      history.ConsumeSubscribeIntent,
		Consumer:  target,
		Conn:      conn,
		OneTenant: tn,
		SubscribeIntent: &history.SubscribeIntentRecord{
			Invoked: invoked,
		},
	}))
	sub, subRes, serr := openSubscribedConsume(ctx, c, target, tn)
	if serr == nil {
		rec.consume(auth.applyConsume(history.ConsumeRecord{
			Worker:    worker,
			Life:      life,
			Kind:      history.ConsumeSubscribed,
			Consumer:  target,
			Conn:      conn,
			OneTenant: tn,
			Subscribed: &history.SubscribeRecord{
				SubscribedTarget:     subRes.GetTarget(),
				SubscribedMaxDeliver: subRes.GetMaxDeliver(),
				Invoked:              invoked,
			},
		}))
		return sub, nil
	}
	_, code, reason, oerr := outcomeOf(serr)
	if oerr != nil {
		return nil, oerr
	}
	rec.consume(auth.applyConsume(history.ConsumeRecord{
		Worker:    worker,
		Life:      life,
		Kind:      history.ConsumeSubscribeFailed,
		Consumer:  target,
		Conn:      conn,
		OneTenant: tn,
		SubscribeFailure: &history.SubscribeFailureRecord{
			Invoked: invoked,
			Code:    code,
			Reason:  reason,
			Error:   serr.Error(),
		},
	}))
	return nil, serr
}

func recordAuthConsumeEndConn(rec *recorder, worker, life, conn int, target, oneTenant string, auth authIdentity) {
	rec.consume(auth.applyConsume(history.ConsumeRecord{
		Worker:    worker,
		Life:      life,
		Kind:      history.ConsumeDisconnect,
		Consumer:  target,
		Conn:      conn,
		OneTenant: oneTenant,
	}))
}

func awaitJWTIssuerStat(ctx context.Context, admin *serverClient, issName string, wantFailing, wantFetched bool) error {
	sql := fmt.Sprintf("SELECT jwks_fetch_failing, jwks_fetched_at IS NOT NULL AS has_fetch FROM system.token_issuer_stats WHERE name = '%s'", issName)
	for range 400 {
		st, err := admin.db.Query(ctx, &osmiav1.QueryRequest{Sql: sql})
		if err != nil {
			return err
		}
		var failing, hasFetch, found bool
		for {
			resp, rerr := st.Receive()
			if rerr != nil {
				if !errors.Is(rerr, io.EOF) {
					_ = st.Close()
					return rerr
				}
				break
			}
			for _, row := range resp.GetRows() {
				vs := row.GetValues()
				failing, hasFetch, found = vs[0].GetBoolValue(), vs[1].GetBoolValue(), true
			}
		}
		_ = st.Close()
		if found && failing == wantFailing && hasFetch == wantFetched {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return fmt.Errorf("timeout waiting for token_issuer_stats(%s) failing=%t hasFetch=%t", issName, wantFailing, wantFetched)
}

func TestJWTRun(t *testing.T) {
	if !*processesFlag {
		t.Skip("pass -processes to run standalone multi-issuer JWT smoke test")
	}
	seed, err := ResolveDefectSeed(*SeedFlag, NewSeed)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "data")
	removedDir := filepath.Join(dir, removedWALDir)
	if err := os.MkdirAll(removedDir, 0o755); err != nil {
		t.Fatal(err)
	}

	key := jwkstest.P256().WithKID(workload.JWTKeyID).WithAlg("ES256")
	jwksDoc, err := jwkstest.EncodeJWKS(key.PublicJWK())
	if err != nil {
		t.Fatal(err)
	}
	jwksSrv, err := jwkstest.NewServer(jwksDoc)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cerr := jwksSrv.Close(); cerr != nil {
			t.Errorf("jwkstest Close: %v", cerr)
		}
	})
	minter := &recordingJWTMinter{key: key}
	plan := workload.NewJWTLoad(uint64(seed))

	adminAuth, err := bootstrapAdminIdentity(uint64(seed))
	if err != nil {
		t.Fatal(err)
	}
	anyTok, anySHA, err := deriveNamedToken(uint64(seed), workload.StreamAuth+501)
	if err != nil {
		t.Fatal(err)
	}
	noAnyTok, noAnySHA, err := deriveNamedToken(uint64(seed), workload.StreamAuth+502)
	if err != nil {
		t.Fatal(err)
	}
	staticAnyAuth := authIdentity{
		token:     opt.Some(anyTok),
		tokenName: opt.Some(workload.JWTStaticAny),
		tokenGen:  opt.Some(history.TokenGeneration(1)),
		roleNames: []string{workload.JWTRoleStaticA},
	}
	staticNoAnyAuth := authIdentity{
		token:     opt.Some(noAnyTok),
		tokenName: opt.Some(workload.JWTStaticNoAny),
		tokenGen:  opt.Some(history.TokenGeneration(1)),
		roleNames: []string{workload.JWTRoleStaticN},
	}

	var ctl *controlSocket
	var initReqs []controlRequest
	if testport.Enabled {
		ctl, err = listenControl()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ctl.close() })
		initReqs = append(initReqs, controlRequest{Op: "clock", Name: testport.OsClock, Set: workload.JWTClockStart})
	}
	spec := serverSpec{
		Args:              append(serverArgs(dataDir), "--auth"),
		KeepWAL:           removedDir,
		SmallThresholds:   true,
		AuthBootstrapSeed: opt.Some(uint64(seed)),
	}
	ctx := t.Context()
	p0, err := startServer(ctx, dir, "life-0.spec.json", spec, ctl, initReqs...)
	if err != nil {
		t.Fatal(err)
	}
	if p0.addr == "" {
		_, _, _ = endServer(p0, dir, 0, syscall.SIGTERM)
		t.Fatal("JWT server exited before server_started")
	}

	rec := &recorder{}
	newClient := func(a authIdentity) (*serverClient, error) {
		return newServerClient(p0.addr, history.EntryGRPC, a)
	}
	var jwksOutageErr error
	drive := func() error {
		adminClient, err := newClient(adminAuth)
		if err != nil {
			return err
		}
		defer adminClient.close()
		for _, op := range plan.SetupOps(jwksSrv.URL(), anySHA, noAnySHA) {
			if _, _, _, err := adminClient.sendOp(ctx, 0, 0, op, "", rec); err != nil {
				return err
			}
		}
		for _, iss := range plan.Issuers {
			if err := awaitJWTIssuerStat(ctx, adminClient, iss.Name, false, true); err != nil {
				return err
			}
		}
		issuerIDs, err := readIssuerIDs(ctx, dir, dataDir, removedDir, 1)
		if err != nil {
			return fmt.Errorf("read initial issuer ObjectIDs: %w", err)
		}
		for _, iss := range plan.Issuers {
			if issuerIDs[iss.Name] == 0 {
				return fmt.Errorf("missing ObjectID for issuer %q in Meta WAL", iss.Name)
			}
		}

		// Mint multi-issuer callers across UnboundScope + all 4 tenant types.
		unboundSpec, err := plan.MintCaller(minter, workload.JWTIssUnbound, issuerIDs[workload.JWTIssUnbound], "", 1, "jwt-unbound-sub", "", []string{workload.JWTRoleUnbound, "admin"}, []string{workload.JWTRoleUnbound})
		if err != nil {
			return err
		}
		strAppSpec, err := plan.MintCaller(minter, workload.JWTIssStr, issuerIDs[workload.JWTIssStr], "", 1, "jwt-str-app-sub", workload.JWTStrTenant0, []string{workload.JWTRoleApp}, []string{workload.JWTRoleApp})
		if err != nil {
			return err
		}
		strFenceSpec, err := plan.MintCaller(minter, workload.JWTIssStr, issuerIDs[workload.JWTIssStr], "", 1, "jwt-str-fence-sub", workload.JWTStrTenant0, []string{workload.JWTRoleFence}, []string{workload.JWTRoleFence})
		if err != nil {
			return err
		}
		strConsSpec, err := plan.MintCaller(minter, workload.JWTIssStr, issuerIDs[workload.JWTIssStr], "", 1, "jwt-str-cons-sub", workload.JWTStrTenant0, []string{workload.JWTRoleConsume}, []string{workload.JWTRoleConsume})
		if err != nil {
			return err
		}
		uuidSpec, err := plan.MintCaller(minter, workload.JWTIssUUID, issuerIDs[workload.JWTIssUUID], "", 1, "jwt-uuid-sub", workload.JWTUUIDTenant0, nil, []string{workload.JWTRoleApp})
		if err != nil {
			return err
		}
		intSpec, err := plan.MintCaller(minter, workload.JWTIssInt, issuerIDs[workload.JWTIssInt], "", 1, "jwt-int-sub", workload.JWTIntTenant0, nil, []string{workload.JWTRoleApp})
		if err != nil {
			return err
		}
		uintSpec, err := plan.MintCaller(minter, workload.JWTIssUint, issuerIDs[workload.JWTIssUint], "", 1, "jwt-uint-sub", workload.JWTUintTenant0, nil, []string{workload.JWTRoleApp})
		if err != nil {
			return err
		}
		dropOldID := issuerIDs[workload.JWTIssDrop]
		dropSpec, err := plan.MintCaller(minter, workload.JWTIssDrop, dropOldID, "", 1, "jwt-drop-sub", workload.JWTStrTenant0, nil, []string{workload.JWTRoleConsume})
		if err != nil {
			return err
		}

		// Verify minted tokens carry JWTHeaderCanary.
		if !strings.HasPrefix(strAppSpec.Bearer, check.JWTHeaderCanary) {
			return fmt.Errorf("minted JWT does not start with canary %q", check.JWTHeaderCanary)
		}

		makeC := func(sp workload.JWTCallerSpec) (*serverClient, error) { return newClient(jwtAuthIdentity(sp)) }
		cUnbound, err := makeC(unboundSpec)
		if err != nil {
			return err
		}
		defer cUnbound.close()
		cStrApp, err := makeC(strAppSpec)
		if err != nil {
			return err
		}
		defer cStrApp.close()
		cStrFence, err := makeC(strFenceSpec)
		if err != nil {
			return err
		}
		defer cStrFence.close()
		cStrCons, err := makeC(strConsSpec)
		if err != nil {
			return err
		}
		defer cStrCons.close()
		cUUID, err := makeC(uuidSpec)
		if err != nil {
			return err
		}
		defer cUUID.close()
		cInt, err := makeC(intSpec)
		if err != nil {
			return err
		}
		defer cInt.close()
		cUint, err := makeC(uintSpec)
		if err != nil {
			return err
		}
		defer cUint.close()
		cDrop, err := makeC(dropSpec)
		if err != nil {
			return err
		}
		defer cDrop.close()
		cStaticAny, err := newClient(staticAnyAuth)
		if err != nil {
			return err
		}
		defer cStaticAny.close()
		cStaticNoAny, err := newClient(staticNoAnyAuth)
		if err != nil {
			return err
		}
		defer cStaticNoAny.close()

		// 1. UnboundScope JWT with extra 'admin' claim gets intersection (jwt_r_unbound only).
		if out, _, _, err := cUnbound.sendOp(ctx, 0, 1, workload.MarkerInsertOp(workload.JWTStrTenant0, workload.JWTTableStr, workload.JWTMarkerBase+100, 1, "unbound", ""), "", rec); err != nil {
			return fmt.Errorf("unbound JWT insert: %w", err)
		} else if out != history.OK {
			return fmt.Errorf("unbound JWT insert = %s, want OK", out)
		}
		if out, _, _, err := cUnbound.sendOp(ctx, 0, 1, workload.ExecuteTxOp("", history.Step{SQL: "CREATE ROLE escalated"}), "", rec); err != nil {
			return fmt.Errorf("unbound JWT CREATE ROLE: %w", err)
		} else if out != history.Fail {
			return fmt.Errorf("unbound JWT CREATE ROLE = %s, want Fail PERMISSION_DENIED", out)
		}

		// 2. Multi-tenant TenantScope across STRING, UUID, INT64, UINT64.
		for _, tc := range []struct {
			name   string
			c      *serverClient
			tenant string
			table  string
			marker int64
			rowID  int64
		}{
			{"STRING", cStrApp, workload.JWTStrTenant0, workload.JWTTableStr, workload.JWTMarkerBase + 101, 2},
			{"UUID", cUUID, "h_dev/" + workload.JWTUUIDTenant0, workload.JWTTableUUID, workload.JWTMarkerBase + 102, 1},
			{"INT64", cInt, "h_acct/" + workload.JWTIntTenant0, workload.JWTTableInt, workload.JWTMarkerBase + 103, 1},
			{"UINT64", cUint, "h_member/" + workload.JWTUintTenant0, workload.JWTTableUint, workload.JWTMarkerBase + 104, 1},
		} {
			if out, _, _, err := tc.c.sendOp(ctx, 0, 2, workload.MarkerInsertOp(tc.tenant, tc.table, tc.marker, tc.rowID, tc.name, ""), "", rec); err != nil {
				return fmt.Errorf("%s JWT insert: %w", tc.name, err)
			} else if out != history.OK {
				return fmt.Errorf("%s JWT insert = %s, want OK", tc.name, out)
			}
			if out, _, _, err := tc.c.sendOp(ctx, 0, 2, workload.QueryStepOp(tc.tenant, history.Step{SQL: "SELECT id FROM " + tc.table}), "", rec); err != nil {
				return fmt.Errorf("%s JWT select: %w", tc.name, err)
			} else if out != history.OK {
				return fmt.Errorf("%s JWT select = %s, want OK", tc.name, out)
			}
		}

		// 3. Bound JWT denied on foreign tenant and omitted tenant.
		if out, _, _, err := cStrApp.sendOp(ctx, 0, 2, workload.QueryStepOp(workload.JWTStrTenant1, history.Step{SQL: "SELECT id FROM " + workload.JWTTableStr}), "", rec); err != nil {
			return fmt.Errorf("bound JWT foreign tenant: %w", err)
		} else if out != history.Fail {
			return fmt.Errorf("bound JWT foreign tenant = %s, want Fail", out)
		}
		if out, _, _, err := cStrApp.sendOp(ctx, 0, 2, workload.QueryStepOp("", history.Step{SQL: "SELECT id FROM " + workload.JWTTableStr}), "", rec); err != nil {
			return fmt.Errorf("bound JWT omitted tenant: %w", err)
		} else if out != history.Fail {
			return fmt.Errorf("bound JWT omitted tenant = %s, want Fail", out)
		}

		// 4. Bidirectional 0x05 idempotency_key replay.
		s2j := workload.MarkerInsertOp(workload.JWTStrTenant0, workload.JWTTableStr, workload.JWTMarkerBase+105, 10, "s2j", workload.JWTReplayKeyS2J)
		if out, _, _, err := cStaticAny.sendOp(ctx, 0, 3, s2j, "", rec); err != nil {
			return fmt.Errorf("static write s2j: %w", err)
		} else if out != history.OK {
			return fmt.Errorf("static write s2j = %s, want OK", out)
		}
		if out, _, resp, err := cStrApp.sendOp(ctx, 0, 3, s2j, "", rec); err != nil {
			return fmt.Errorf("JWT replay s2j: %w", err)
		} else if out != history.OK || resp == nil || !resp.Replayed {
			return fmt.Errorf("JWT replay s2j = (%s, %+v), want OK replayed=true", out, resp)
		}
		j2s := workload.MarkerInsertOp(workload.JWTStrTenant0, workload.JWTTableStr, workload.JWTMarkerBase+106, 11, "j2s", workload.JWTReplayKeyJ2S)
		if out, _, _, err := cStrApp.sendOp(ctx, 0, 3, j2s, "", rec); err != nil {
			return fmt.Errorf("JWT write j2s: %w", err)
		} else if out != history.OK {
			return fmt.Errorf("JWT write j2s = %s, want OK", out)
		}
		if out, _, _, err := cStaticNoAny.sendOp(ctx, 0, 3, j2s, "", rec); err != nil {
			return fmt.Errorf("static no-ANY replay j2s: %w", err)
		} else if out != history.Fail {
			return fmt.Errorf("static no-ANY replay j2s = %s, want Fail", out)
		}
		if out, _, resp, err := cStaticAny.sendOp(ctx, 0, 3, j2s, "", rec); err != nil {
			return fmt.Errorf("static ANY replay j2s: %w", err)
		} else if out != history.OK || resp == nil || !resp.Replayed {
			return fmt.Errorf("static ANY replay j2s = (%s, %+v), want OK replayed=true", out, resp)
		}

		// 5. FENCE TENANT + UNFENCE TENANT by bound JWT verifying 0x1e (issuer_name, subject).
		ft, err := workloadFenceToken(uint64(seed))
		if err != nil {
			return err
		}
		fOp := workload.ExecuteTxOp(workload.JWTStrTenant0, history.Step{SQL: "FENCE TENANT FORCE"}, workload.MarkerStepIn(workload.JWTStrTenant0, workload.JWTMarkerBase+107))
		fOp.FenceToken = ft
		if out, _, _, err := cStrFence.sendOp(ctx, 0, 4, fOp, "", rec); err != nil {
			return fmt.Errorf("bound JWT FENCE TENANT: %w", err)
		} else if out != history.OK {
			return fmt.Errorf("bound JWT FENCE TENANT = %s, want OK", out)
		}
		uOp := workload.ExecuteTxOp(workload.JWTStrTenant0, workload.MarkerStepIn(workload.JWTStrTenant0, workload.JWTMarkerBase+108), history.Step{SQL: "UNFENCE TENANT"})
		uOp.FenceToken = ft
		if out, _, _, err := cStrFence.sendOp(ctx, 0, 4, uOp, "", rec); err != nil {
			return fmt.Errorf("bound JWT UNFENCE TENANT: %w", err)
		} else if out != history.OK {
			return fmt.Errorf("bound JWT UNFENCE TENANT = %s, want OK", out)
		}

		// 6. Consume with SubscribeInit.tenant = JWTStrTenant0, recorded
		// subscribe intent/subscribed/failed/disconnect, DROP TOKEN ISSUER
		// eviction, and same-name recreate (new ObjectID, generation reset to 1).
		strConsID := jwtAuthIdentity(strConsSpec)
		sub, err := openRecordedConsume(ctx, rec, 5, 0, 1, cStrCons, workload.JWTConsumerStr, workload.JWTStrTenant0, strConsID)
		if err != nil {
			return fmt.Errorf("bound JWT Consume subscribe: %w", err)
		}
		if out, _, _, err := cStrCons.sendOp(ctx, 0, 5, workload.EmitStrOp(workload.JWTMarkerBase+109), "", rec); err != nil {
			_ = sub.stream.Close()
			return fmt.Errorf("bound JWT EMIT: %w", err)
		} else if out != history.OK {
			_ = sub.stream.Close()
			return fmt.Errorf("bound JWT EMIT = %s, want OK", out)
		}
		_ = sub.stream.Close()
		recordAuthConsumeEndConn(rec, 5, 0, 1, workload.JWTConsumerStr, workload.JWTStrTenant0, strConsID)

		// Record an unauthorized ConsumeSubscribeFailed for cStrApp (lacks CONSUME).
		if deniedSub, err := openRecordedConsume(ctx, rec, 5, 0, 2, cStrApp, workload.JWTConsumerStr, workload.JWTStrTenant0, jwtAuthIdentity(strAppSpec)); err == nil {
			_ = deniedSub.stream.Close()
			return errors.New("cStrApp without CONSUME unexpectedly subscribed")
		} else if connect.CodeOf(err) != connect.CodePermissionDenied {
			return fmt.Errorf("cStrApp Consume = %w, want PermissionDenied", err)
		}

		dropID := jwtAuthIdentity(dropSpec)
		dropSub, err := openRecordedConsume(ctx, rec, 5, 0, 3, cDrop, workload.JWTConsumerStr, workload.JWTStrTenant0, dropID)
		if err != nil {
			return fmt.Errorf("drop issuer Consume subscribe: %w", err)
		}
		if out, _, _, err := adminClient.sendOp(ctx, 0, 0, workload.DropIssuerOp(), "", rec); err != nil {
			_ = dropSub.stream.Close()
			return fmt.Errorf("DROP TOKEN ISSUER: %w", err)
		} else if out != history.OK {
			_ = dropSub.stream.Close()
			return fmt.Errorf("DROP TOKEN ISSUER = %s, want OK", out)
		}
		evErr := dropSub.awaitEnd()
		recordAuthConsumeEndConn(rec, 5, 0, 3, workload.JWTConsumerStr, workload.JWTStrTenant0, dropID)
		if connect.CodeOf(evErr) != connect.CodeUnauthenticated {
			return fmt.Errorf("DROP TOKEN ISSUER Consume ended with %w, want Unauthenticated", evErr)
		}
		if out, _, _, err := adminClient.sendOp(ctx, 0, 0, plan.RecreateDropIssuerOp(jwksSrv.URL(), workload.JWTAudienceV2), "", rec); err != nil {
			return fmt.Errorf("recreate DROP TOKEN ISSUER: %w", err)
		} else if out != history.OK {
			return fmt.Errorf("recreate DROP TOKEN ISSUER = %s, want OK", out)
		}
		if err := awaitJWTIssuerStat(ctx, adminClient, workload.JWTIssDrop, false, true); err != nil {
			return err
		}
		recreatedIDs, err := readIssuerIDs(ctx, dir, dataDir, removedDir, 2)
		if err != nil {
			return fmt.Errorf("read recreated issuer ObjectIDs: %w", err)
		}
		dropNewID := recreatedIDs[workload.JWTIssDrop]
		if dropNewID == 0 || dropNewID == dropOldID {
			return fmt.Errorf("recreated issuer %q ObjectID = %d, want non-zero != old %d", workload.JWTIssDrop, dropNewID, dropOldID)
		}
		if oldSub, err := openRecordedConsume(ctx, rec, 5, 0, 4, cDrop, workload.JWTConsumerStr, workload.JWTStrTenant0, dropID); err == nil {
			_ = oldSub.stream.Close()
			return errors.New("dropped issuer Consume unexpectedly succeeded after same-name recreate")
		} else if connect.CodeOf(err) != connect.CodeUnauthenticated {
			return fmt.Errorf("dropped issuer Consume after recreate = %w, want Unauthenticated", err)
		}
		dropV2Spec, err := plan.MintCaller(minter, workload.JWTIssDrop, dropNewID, workload.JWTAudienceV2, 1, "jwt-drop-sub-v2", workload.JWTStrTenant0, nil, []string{workload.JWTRoleConsume})
		if err != nil {
			return err
		}
		cDropV2, err := makeC(dropV2Spec)
		if err != nil {
			return err
		}
		defer cDropV2.close()
		dropV2ID := jwtAuthIdentity(dropV2Spec)
		dropV2Sub, err := openRecordedConsume(ctx, rec, 5, 0, 5, cDropV2, workload.JWTConsumerStr, workload.JWTStrTenant0, dropV2ID)
		if err != nil {
			return fmt.Errorf("recreated issuer Consume subscribe: %w", err)
		}
		_ = dropV2Sub.stream.Close()
		recordAuthConsumeEndConn(rec, 5, 0, 5, workload.JWTConsumerStr, workload.JWTStrTenant0, dropV2ID)

		// 7. ALTER TOKEN ISSUER keeping jwks_url unchanged (bumps generation 1 -> 2).
		if out, _, _, err := adminClient.sendOp(ctx, 0, 0, workload.AlterStrIssuerOp(), "", rec); err != nil {
			return fmt.Errorf("ALTER TOKEN ISSUER: %w", err)
		} else if out != history.OK {
			return fmt.Errorf("ALTER TOKEN ISSUER = %s, want OK", out)
		}
		if out, _, _, err := cStrApp.sendOp(ctx, 0, 2, workload.QueryStepOp(workload.JWTStrTenant0, history.Step{SQL: "SELECT id FROM " + workload.JWTTableStr}), "", rec); err != nil {
			return fmt.Errorf("stale v1 JWT after ALTER: %w", err)
		} else if out != history.Fail {
			return fmt.Errorf("stale v1 JWT after ALTER = %s, want Fail", out)
		}
		strAppV2Spec, err := plan.MintCaller(minter, workload.JWTIssStr, issuerIDs[workload.JWTIssStr], workload.JWTAudienceV2, 2, "jwt-str-app-sub", workload.JWTStrTenant0, []string{workload.JWTRoleApp}, []string{workload.JWTRoleApp})
		if err != nil {
			return err
		}
		cStrAppV2, err := makeC(strAppV2Spec)
		if err != nil {
			return err
		}
		defer cStrAppV2.close()
		if out, _, _, err := cStrAppV2.sendOp(ctx, 0, 2, workload.QueryStepOp(workload.JWTStrTenant0, history.Step{SQL: "SELECT id FROM " + workload.JWTTableStr}), "", rec); err != nil {
			return fmt.Errorf("v2 JWT after ALTER: %w", err)
		} else if out != history.OK {
			return fmt.Errorf("v2 JWT after ALTER = %s, want OK", out)
		}

		// 8. JWKS outage with cached keys (JWKS-CACHE-1). Record any non-OK
		// outcome without aborting drive so checkServerRunWithSecrets runs and
		// reports the JWKS-CACHE-1 oracle violation.
		if p0.control != nil {
			jwksSrv.SetFault(jwkstest.Status(http.StatusInternalServerError))
			nextTime := plan.StartTime.Add(11 * time.Minute).UTC().Format(time.RFC3339)
			if _, err := p0.control.do(controlRequest{Op: "clock", Name: testport.OsClock, Set: nextTime}); err != nil {
				return err
			}
			if err := awaitJWTIssuerStat(ctx, adminClient, workload.JWTIssStr, true, true); err != nil {
				return err
			}
			if out, _, _, err := cStrAppV2.sendOp(ctx, 0, 2, workload.QueryStepOp(workload.JWTStrTenant0, history.Step{SQL: "SELECT id FROM " + workload.JWTTableStr}), "", rec); err != nil {
				return fmt.Errorf("cached-key JWT during JWKS 500: %w", err)
			} else if out != history.OK {
				jwksOutageErr = fmt.Errorf("cached-key JWT during JWKS 500 = %s, want OK", out)
			}
		}
		return nil
	}()
	stop, _, stopErr := endServer(p0, dir, 0, syscall.SIGTERM)
	if drive != nil {
		t.Fatalf("TestJWTRun failed: %v (stopErr=%v)", drive, stopErr)
	}
	if stopErr != nil {
		t.Fatalf("stop server: %v", stopErr)
	}
	res := &Result{
		Seed:     seed,
		LogLayer: ServerLogLayer,
		Scenes:   check.Scenes{},
		History:  rec.history(),
		Consumes: rec.consumeHistory(),
		Stop:     stop,
	}
	watch := minter.watch()
	if err := checkServerRunWithSecrets(ctx, dir, dataDir, res, !stop.Stopped && !stop.Killed, true, workload.LifeEnds{}, stop.Lines, opt.Some(uint64(seed)), adminAuth, sqlmodel.AuthTenantLayout(), watch); err != nil {
		t.Fatalf("checkServerRunWithSecrets: %v", err)
	}
	if len(res.Violations) > 0 {
		t.Fatalf("TestJWTRun produced %d violations: %+v", len(res.Violations), res.Violations)
	}
	if jwksOutageErr != nil {
		t.Fatal(jwksOutageErr)
	}

	// Verify every InvokeRequestEvent round-trips cleanly and contains zero raw JWT strings.
	for _, ev := range res.History {
		inv, ok := ev.Kind.(history.InvokeRequestEvent)
		if !ok {
			continue
		}
		b, err := json.Marshal(inv.Request)
		if err != nil {
			t.Fatalf("Marshal request %d: %v", ev.Index, err)
		}
		if bytes.Contains(b, []byte(check.JWTHeaderCanary)) {
			t.Fatalf("history request %d leaked JWS header canary", ev.Index)
		}
		var rt history.Request
		if err := json.Unmarshal(b, &rt); err != nil {
			t.Fatalf("Unmarshal request %d: %v", ev.Index, err)
		}
		if !reflect.DeepEqual(rt, inv.Request) {
			t.Fatalf("history request %d round-trip mismatch:\ngot:  %+v\nwant: %+v", ev.Index, rt, inv.Request)
		}
	}
}

func workloadFenceToken(seed uint64) (string, error) {
	op, err := authFenceOp(Seed(seed))
	if err != nil {
		return "", err
	}
	return op.FenceToken, nil
}
