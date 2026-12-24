package harness

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/osmiadb/osmia/internal/fencetoken"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/testkit/jwkstest"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// jwksTimeoutAndKeyRotationRun verifies Variant 2: HangUntilCancel triggers
// the 10s fetch timeout, key rotation (kid_1 -> kid_2) triggers an unknown-kid
// refresh after cooldown, and a tenant-bound JWT commits FENCE TENANT.
func jwksTimeoutAndKeyRotationRun(ctx context.Context, dir string, s Seed, defects []string, res *Result) (injected int, err error) {
	k1 := jwkstest.P256().WithKID(jwksFaultKid1).WithAlg("ES256")
	k2 := jwkstest.P256Alt().WithKID(jwksFaultKid2).WithAlg("ES256")
	srv, err := startJWKSFake(k1.PublicJWK())
	if err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, srv.Close()) }()

	env, err := newJWKSFaultEnv(dir, s, defects, res)
	if err != nil {
		return 0, err
	}
	iss := jwksIssuerDef{
		name:      "iss_rot",
		issuer:    env.issuerBase() + "/rot",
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
		for _, op := range jwksSetupBaseOps([]jwksIssuerDef{iss}, srv.URL(), false, true, false) {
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
		issID := issIDs[iss.name]
		id1, err := env.secrets.mint(jwksMintParams{
			key:        k1,
			kid:        jwksFaultKid1,
			issuer:     iss,
			issuerID:   issID,
			generation: 1,
			subject:    "jwks-v2-sub-k1",
			expiresAt:  env.curClock.Add(6 * time.Hour),
			roles:      []string{jwksFaultRole},
			tenantID:   jwksFaultTenant0,
		})
		if err != nil {
			return err
		}
		c1, err := newServerClient(p0.addr, history.EntryGRPC, id1)
		if err != nil {
			return err
		}
		defer c1.close()
		if end, _, err := c1.sendOpEnd(ctx, 0, 1, env.insertOp(jwksFaultTenant0, 1, 301), "", env.rec); err != nil {
			return err
		} else if end.Outcome != history.OK {
			return fmt.Errorf("k1 INSERT got %+v, want OK", end)
		}

		// Hang periodic refresh and fire the 10s FetchTimeout through OsClock.
		beforeHang := srv.WitnessedFaults()
		srv.SetFault(jwkstest.HangUntilCancel())
		if _, err := env.advanceClock(p0.control, jwksFaultRefreshGap); err != nil {
			return err
		}
		if err := waitServerCounter(ctx, "HangUntilCancel witnessed", srv.WitnessedFaults, beforeHang); err != nil {
			return err
		}
		if _, err := env.advanceClock(p0.control, jwksFaultCooldown); err != nil {
			return err
		}
		if err := awaitIssuerFetchStat(ctx, admin, iss.name, true, true); err != nil {
			return err
		}

		// Rotate signing keys and pass the 10s FailureCooldown before presenting kid_2.
		rotatedDoc, err := jwkstest.EncodeJWKS(k1.PublicJWK(), k2.PublicJWK())
		if err != nil {
			return err
		}
		srv.SetJWKS(rotatedDoc)
		srv.SetFault(jwkstest.OK())
		if _, err := env.advanceClock(p0.control, jwksFaultCooldown); err != nil {
			return err
		}
		id2, err := env.secrets.mint(jwksMintParams{
			key:        k2,
			kid:        jwksFaultKid2,
			issuer:     iss,
			issuerID:   issID,
			generation: 1,
			subject:    "jwks-v2-sub-k2",
			expiresAt:  env.curClock.Add(6 * time.Hour),
			roles:      []string{jwksFaultRole},
			tenantID:   jwksFaultTenant0,
		})
		if err != nil {
			return err
		}
		c2, err := newServerClient(p0.addr, history.EntryGRPC, id2)
		if err != nil {
			return err
		}
		defer c2.close()
		if end, _, err := c2.sendOpEnd(ctx, 0, 1, env.insertOp(jwksFaultTenant0, 2, 302), "", env.rec); err != nil {
			return err
		} else if end.Outcome != history.OK {
			return fmt.Errorf("k2 rotated INSERT got %+v, want OK", end)
		}

		// Commit FENCE TENANT and UNFENCE TENANT using the tenant-bound JWT.
		fenceRng := &pcgReader{r: rand.NewPCG(uint64(s), workload.StreamAuth^0xfe4ce), off: 8}
		fenceTok, err := fencetoken.GenerateFenceToken(fenceRng)
		if err != nil {
			return err
		}
		fenceOp := workload.ExecuteTxOp(jwksFaultTenant0, history.Step{SQL: "FENCE TENANT"}, workload.MarkerStepIn(jwksFaultTenant0, env.marker()))
		fenceOp.FenceToken = fenceTok
		if end, _, err := c2.sendOpEnd(ctx, 0, 1, fenceOp, "", env.rec); err != nil {
			return err
		} else if end.Outcome != history.OK {
			return fmt.Errorf("tenant-bound JWT FENCE TENANT got %+v, want OK", end)
		}
		unfenceOp := workload.ExecuteTxOp(jwksFaultTenant0, workload.MarkerStepIn(jwksFaultTenant0, env.marker()), history.Step{SQL: "UNFENCE TENANT"})
		unfenceOp.FenceToken = fenceTok
		if end, _, err := c2.sendOpEnd(ctx, 0, 1, unfenceOp, "", env.rec); err != nil {
			return err
		} else if end.Outcome != history.OK {
			return fmt.Errorf("tenant-bound JWT UNFENCE TENANT got %+v, want OK", end)
		}
		return nil
	}()
	clean0, stopErr0 := env.stopClean(0, p0, scenes0)
	if err := errors.Join(drive0, stopErr0); err != nil {
		return 0, err
	}
	if err := env.finalize(ctx, clean0); err != nil {
		return 0, err
	}
	if srv.WitnessedFaults() > 0 {
		return 1, nil
	}
	return 0, nil
}

// jwksFlappingWithIssuerDDLRun verifies Variant 3: flapping 503 / corrupt-JSON
// / OK JWKS responses interleave with ALTER/DROP TOKEN ISSUER stream eviction
// (Transaction and Consume), refused queries, client disconnect, and SIGKILL.
func jwksFlappingWithIssuerDDLRun(ctx context.Context, dir string, s Seed, defects []string, res *Result) (injected int, err error) {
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
	base := env.issuerBase()
	issAlt := jwksIssuerDef{
		name:      "iss_alt",
		issuer:    base + "/alt",
		audience:  jwksFaultAudV1,
		roles:     []string{jwksFaultRole},
		roleClaim: jwksFaultRoleClaim,
		bound:     false,
	}
	issDrop := jwksIssuerDef{
		name:      "iss_drop",
		issuer:    base + "/drop",
		audience:  jwksFaultAudV1,
		roles:     []string{jwksFaultRole},
		roleClaim: jwksFaultRoleClaim,
		bound:     false,
	}

	p0, ctl0, scenes0, err := env.startLife(ctx, 0)
	if err != nil {
		return 0, err
	}
	defer func() { _ = ctl0.close() }()

	var (
		altID     uint64
		dropID    uint64
		dropOldID authIdentity
		killed    bool
	)
	drive0 := func() error {
		admin, err := newServerClient(p0.addr, history.EntryGRPC, env.adminAuth)
		if err != nil {
			return err
		}
		defer admin.close()
		for _, op := range jwksSetupBaseOps([]jwksIssuerDef{issAlt, issDrop}, srv.URL(), true, false, true) {
			end, _, err := admin.sendOpEnd(ctx, 0, 0, op, "", env.rec)
			if err != nil {
				return err
			}
			if end.Outcome != history.OK {
				return fmt.Errorf("setup op failed: %+v", end)
			}
		}
		if err := awaitIssuerFetchStat(ctx, admin, issAlt.name, false, true); err != nil {
			return err
		}
		if err := awaitIssuerFetchStat(ctx, admin, issDrop.name, false, true); err != nil {
			return err
		}
		issIDs, err := env.lookupIssuerIDs(ctx)
		if err != nil {
			return err
		}
		altID, dropID = issIDs[issAlt.name], issIDs[issDrop.name]
		exp := env.curClock.Add(6 * time.Hour)
		altOldID, err := env.secrets.mint(jwksMintParams{
			key:        key,
			kid:        jwksFaultKid1,
			issuer:     issAlt,
			issuerID:   altID,
			generation: 1,
			audience:   jwksFaultAudV1,
			subject:    "jwks-v3-alt-v1",
			expiresAt:  exp,
			roles:      []string{jwksFaultRole},
		})
		if err != nil {
			return err
		}
		dropOldID, err = env.secrets.mint(jwksMintParams{
			key:        key,
			kid:        jwksFaultKid1,
			issuer:     issDrop,
			issuerID:   dropID,
			generation: 1,
			audience:   jwksFaultAudV1,
			subject:    "jwks-v3-drop",
			expiresAt:  exp,
			roles:      []string{jwksFaultRole},
		})
		if err != nil {
			return err
		}

		cAltOld, err := newServerClient(p0.addr, history.EntryGRPC, altOldID)
		if err != nil {
			return err
		}
		defer cAltOld.close()
		cDrop, err := newServerClient(p0.addr, history.EntryGRPC, dropOldID)
		if err != nil {
			return err
		}
		defer cDrop.close()

		// Flap 503 -> OK -> corrupt before opening streams so no open snapshot
		// crosses a +10m clock jump past the 5m snapshot-hold limit.
		for _, step := range []struct {
			label   string
			fault   jwkstest.Fault
			recover bool
		}{
			{"flap 503", jwkstest.Status(http.StatusServiceUnavailable), true},
			{"flap corrupt", jwkstest.RawBody([]byte("{corrupt")), false},
		} {
			before := srv.WitnessedFaults()
			srv.SetFault(step.fault)
			if _, err := env.advanceClock(p0.control, jwksFaultRefreshGap); err != nil {
				return err
			}
			if err := waitServerCounter(ctx, step.label, srv.WitnessedFaults, before); err != nil {
				return err
			}
			if err := awaitIssuerFetchStat(ctx, admin, issAlt.name, true, true); err != nil {
				return err
			}
			if step.recover {
				srv.SetFault(jwkstest.OK())
				if _, err := env.advanceClock(p0.control, jwksFaultRefreshGap); err != nil {
					return err
				}
				if err := awaitIssuerFetchStat(ctx, admin, issAlt.name, false, true); err != nil {
					return err
				}
			}
		}

		// Open active Transaction (iss_alt) and Consume (iss_drop) streams
		// using cached keys while JWKS stays failing.
		txAlt, err := cAltOld.db.Transaction(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = txAlt.Close() }()
		if err := txAlt.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{}}}); err != nil {
			return err
		}
		if msg, err := txAlt.Receive(); err != nil || msg.GetBegun() == nil {
			return fmt.Errorf("alt BeginTx: msg=%v err=%w", msg, err)
		}
		subDrop, _, err := openSubscribedConsume(ctx, cDrop, workload.CwWorkName, jwksFaultTenant0)
		if err != nil {
			return fmt.Errorf("open drop Consume: %w", err)
		}

		wErr := testworkers.EachOn(3, 3, func(w int) error {
			switch w {
			case 0:
				admDDL, err := newServerClient(p0.addr, history.EntryGRPC, env.adminAuth)
				if err != nil {
					_ = txAlt.Close()
					_ = subDrop.stream.Close()
					return err
				}
				defer admDDL.close()
				op := jwksDDLOp(
					jwksFaultMarkerBase+3,
					"ALTER TOKEN ISSUER "+issAlt.name+" SET (audience = '"+jwksFaultAudV2+"')",
					"DROP TOKEN ISSUER "+issDrop.name,
				)
				end, _, derr := admDDL.sendOpEnd(ctx, 0, 10, op, "", env.rec)
				if derr != nil || end.Outcome != history.OK {
					_ = txAlt.Close()
					_ = subDrop.stream.Close()
					if derr != nil {
						return derr
					}
					return fmt.Errorf("issuer DDL got %+v, want OK", end)
				}
				return nil
			case 1:
				_, rxErr := txAlt.Receive()
				evErr := subDrop.awaitEnd()
				recordAuthConsumeEnd(env.rec, 11, 0, workload.CwWorkName, jwksFaultTenant0, dropOldID)
				if connect.CodeOf(rxErr) != connect.CodeUnauthenticated {
					return fmt.Errorf("ALTER TOKEN ISSUER Transaction = %w, want Unauthenticated", rxErr)
				}
				if connect.CodeOf(evErr) != connect.CodeUnauthenticated {
					return fmt.Errorf("DROP TOKEN ISSUER Consume = %w, want Unauthenticated", evErr)
				}
				return nil
			default:
				cAltProbe, err := newServerClient(p0.addr, history.EntryGRPC, altOldID)
				if err != nil {
					return err
				}
				defer cAltProbe.close()
				if _, _, err := cAltProbe.sendOpEnd(ctx, 0, 12, jwksSelectOp(jwksFaultTenant0, 1), "", env.rec); err != nil {
					return err
				}
				return nil
			}
		})
		if wErr != nil {
			return wErr
		}

		srv.SetFault(jwkstest.OK())
		if _, err := env.advanceClock(p0.control, jwksFaultRefreshGap); err != nil {
			return err
		}
		if err := awaitIssuerFetchStat(ctx, admin, issAlt.name, false, true); err != nil {
			return err
		}

		// Refused query from dropped issuer + abrupt client disconnect on a Transaction stream.
		refusedEnd, _, err := cDrop.sendOpEnd(ctx, 0, 12, jwksSelectOp(jwksFaultTenant0, 1), "", env.rec)
		if err != nil {
			return err
		}
		if refusedEnd.Outcome != history.Fail {
			return fmt.Errorf("dropped issuer SELECT got %+v, want Fail", refusedEnd)
		}
		altV2ID, err := env.secrets.mint(jwksMintParams{
			key:        key,
			kid:        jwksFaultKid1,
			issuer:     issAlt,
			issuerID:   altID,
			generation: 2,
			audience:   jwksFaultAudV2,
			subject:    "jwks-v3-alt-v2-disc",
			expiresAt:  exp,
			roles:      []string{jwksFaultRole},
		})
		if err != nil {
			return err
		}
		cAltV2, err := newServerClient(p0.addr, history.EntryGRPC, altV2ID)
		if err != nil {
			return err
		}
		defer cAltV2.close()
		if txDisc, derr := cAltV2.db.Transaction(ctx); derr == nil {
			_ = txDisc.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{}}})
			_, _ = txDisc.Receive()
			_ = txDisc.Close()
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
		if err := awaitIssuerFetchStat(ctx, admin, issAlt.name, false, true); err != nil {
			return err
		}
		altV2ID, err := env.secrets.mint(jwksMintParams{
			key:        key,
			kid:        jwksFaultKid1,
			issuer:     issAlt,
			issuerID:   altID,
			generation: 2,
			audience:   jwksFaultAudV2,
			subject:    "jwks-v3-alt-v2-life1",
			expiresAt:  env.curClock.Add(2 * time.Hour),
			roles:      []string{jwksFaultRole},
		})
		if err != nil {
			return err
		}
		cAltV2, err := newServerClient(p1.addr, history.EntryGRPC, altV2ID)
		if err != nil {
			return err
		}
		defer cAltV2.close()
		if end, _, err := cAltV2.sendOpEnd(ctx, 1, 1, env.insertOp(jwksFaultTenant0, 1, 401), "", env.rec); err != nil {
			return err
		} else if end.Outcome != history.OK {
			return fmt.Errorf("life 1 alt v2 INSERT got %+v, want OK", end)
		}
		cDrop, err := newServerClient(p1.addr, history.EntryGRPC, dropOldID)
		if err != nil {
			return err
		}
		defer cDrop.close()
		if end, _, err := cDrop.sendOpEnd(ctx, 1, 1, jwksSelectOp(jwksFaultTenant0, 1), "", env.rec); err != nil {
			return err
		} else if end.Outcome != history.Fail {
			return fmt.Errorf("life 1 dropped issuer SELECT got %+v, want Fail", end)
		}
		return nil
	}()
	clean1, stopErr1 := env.stopClean(1, p1, scenes1)
	if err := errors.Join(drive1, stopErr1); err != nil {
		return 0, err
	}
	if err := env.finalize(ctx, clean1); err != nil {
		return 0, err
	}
	if srv.WitnessedFaults() > 0 {
		return 1, nil
	}
	return 0, nil
}
