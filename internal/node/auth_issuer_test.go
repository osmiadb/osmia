//go:build osmiatest

package node

import (
	"context"
	"crypto/sha256"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

func TestBootstrapAdminSkipsWhenUnscopedAdminIssuerExists(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, lead, codes, _ := openMemNodeOn(t, vfs.NewMem(), manualExecutor)
		defer func() {
			if err := n.Close(context.Background(), false); err != nil {
				t.Errorf("Close: %v", err)
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected halt codes: %v", *codes)
			}
		}()

		// Register an unscoped admin issuer via ExecuteCatalogTx.
		if _, _, err := lead.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{{
			SQL: "CREATE TOKEN ISSUER adm_iss FOR 'https://adm.example' SET jwks_url = 'https://adm.example/jwks', audience = 'osmia', roles = ARRAY['admin']",
		}}, nil, nil); err != nil {
			t.Fatalf("CREATE TOKEN ISSUER: %v", err)
		}

		// BootstrapAdmin must NOT create a static admin token when an unscoped admin issuer exists.
		if err := n.BootstrapAdmin(t.Context(), opt.None[fencetoken.StaticDigest]()); err != nil {
			t.Fatalf("BootstrapAdmin: %v", err)
		}
		snap, ok := n.AuthSnapshot()
		if !ok {
			t.Fatal("AuthSnapshot missing after BootstrapAdmin")
		}
		adminName, err := authz.ParseTokenName("admin")
		if err != nil {
			t.Fatal(err)
		}
		v, err := n.meta.machine.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = v.Close() }()
		foundAdmin := false
		tspan := catalog.TokenSpan()
		if err := v.Scan(tspan.Start, tspan.End, func(_, val []byte) error {
			rec, derr := catalog.DecodeTokenRecord(val)
			if derr != nil {
				return derr
			}
			if rec.Name == adminName {
				foundAdmin = true
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if foundAdmin {
			t.Fatal("BootstrapAdmin created static admin token despite active unscoped admin issuer")
		}
		if len(snap.IssuersByClaim("https://adm.example")) != 1 {
			t.Fatalf("expected 1 issuer in snapshot, got %d", len(snap.IssuersByClaim("https://adm.example")))
		}
	})
}

func TestCommitAdminTokenReadsIssuerSpanForOCC(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, _, codes, _ := openMemNodeOn(t, vfs.NewMem(), manualExecutor)
		defer func() {
			if err := n.Close(context.Background(), false); err != nil {
				t.Errorf("Close: %v", err)
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected halt codes: %v", *codes)
			}
		}()

		adj, err := n.meta.leading()
		if err != nil {
			t.Fatal(err)
		}
		issName, err := authz.ParseIssuerName("occ_adm")
		if err != nil {
			t.Fatal(err)
		}
		issClaim, err := authz.ParseIssuerClaim("https://occ.example")
		if err != nil {
			t.Fatal(err)
		}
		jwksURL, err := authz.ParseJWKSURL("https://occ.example/jwks")
		if err != nil {
			t.Fatal(err)
		}
		aud, err := authz.ParseAudience("osmia")
		if err != nil {
			t.Fatal(err)
		}
		encoded, err := catalog.EncodeTokenIssuerRecord(catalog.TokenIssuerRecord{
			Name:       issName,
			Issuer:     issClaim,
			JWKSURL:    jwksURL,
			Audience:   aud,
			Roles:      []authz.RoleName{authz.RoleAdmin()},
			Generation: 1,
		})
		if err != nil {
			t.Fatal(err)
		}

		injected := false
		_, err = n.commitAdminToken(t.Context(), authz.NewTokenDigest(sha256.Sum256([]byte("test-admin"))), n.o.Clock.WallNow(), adminBootstrap, func(req *commitrequest.Request) {
			if injected {
				return
			}
			injected = true
			issKey := catalog.IssuerKey(ids.ObjectID(999))
			ans, cerr := adj.Commit(t.Context(), commitrequest.Request{
				Snapshot:           req.Snapshot,
				Writes:             []commitrequest.Range{commitrequest.Point(issKey)},
				Mutations:          []logentry.Mutation{logentry.TablePut{Key: issKey, Value: encoded}},
				BaseCatalogVersion: req.BaseCatalogVersion,
				CatalogChange:      opt.None[commitrequest.CatalogChange](),
				DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
			})
			if cerr != nil || ans.Kind != commitrequest.Committed {
				t.Errorf("concurrent issuer commit = (%v, %v), want Committed", ans.Kind, cerr)
				return
			}
			// Wait until Meta's State Machine applies the concurrent issuer so the
			// retry Build observes it in the view.
			if werr := n.waitShardAppliedLSN(t.Context(), n.meta, ans.LSN); werr != nil {
				t.Errorf("waitShardAppliedLSN: %v", werr)
			}
		})
		if !injected {
			t.Fatal("beforeCommit hook did not run")
		}
		if !errors.Is(err, errAdminAlreadyActive) {
			t.Fatalf("commitAdminToken err = %v, want errAdminAlreadyActive (missing IssuerSpan OCC read?)", err)
		}
	})
}
