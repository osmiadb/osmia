package node

import (
	"testing"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/testkit/jwkstest"
)

type nodeIssuerSnap struct {
	issuers []authz.IssuerEntry
}

func (nodeIssuerSnap) AuthEnabled() bool { return true }
func (nodeIssuerSnap) LookupTokenByDigest(authz.TokenDigest) (authz.TokenEntry, bool) {
	return authz.TokenEntry{}, false
}
func (nodeIssuerSnap) TokenByID(ids.ObjectID) (authz.TokenEntry, bool) {
	return authz.TokenEntry{}, false
}
func (s nodeIssuerSnap) IssuerByID(id ids.ObjectID) (authz.IssuerEntry, bool) {
	for _, e := range s.issuers {
		if e.ID == id {
			return e, true
		}
	}
	return authz.IssuerEntry{}, false
}
func (s nodeIssuerSnap) IssuersByClaim(iss string) []authz.IssuerEntry {
	var out []authz.IssuerEntry
	for _, e := range s.issuers {
		if e.Issuer.String() == iss {
			out = append(out, e)
		}
	}
	return out
}
func (s nodeIssuerSnap) Issuers() []authz.IssuerEntry                       { return s.issuers }
func (nodeIssuerSnap) ExpandRoles(direct []authz.RoleName) []authz.RoleName { return direct }
func (nodeIssuerSnap) HasPrivilege([]authz.RoleName, authz.RequiredPrivilege) bool {
	return false
}
func (nodeIssuerSnap) SchemaTargetByID(ids.ObjectID) (authz.PrivilegeTarget, bool) {
	return authz.PrivilegeTarget{}, false
}
func (nodeIssuerSnap) ObjectIdentityByID(ids.ObjectID) (authz.CatalogObjectIdentity, bool) {
	return authz.CatalogObjectIdentity{}, false
}

func TestNodeJWKSRegisteredAndWiredToSysview(t *testing.T) {
	jwksBody, err := jwkstest.EncodeJWKS(jwkstest.P256().WithKID("k1").WithAlg("ES256").PublicJWK())
	if err != nil {
		t.Fatalf("EncodeJWKS: %v", err)
	}
	srv, err := jwkstest.NewServer(jwksBody)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer func() {
		if cerr := srv.Close(); cerr != nil {
			t.Errorf("srv.Close: %v", cerr)
		}
	}()
	name, err := authz.ParseIssuerName("idp_a")
	if err != nil {
		t.Fatal(err)
	}
	iss, err := authz.ParseIssuerClaim("https://idp.example")
	if err != nil {
		t.Fatal(err)
	}
	u, err := authz.ParseJWKSURL(srv.URL())
	if err != nil {
		t.Fatal(err)
	}
	aud, err := authz.ParseAudience("osmia")
	if err != nil {
		t.Fatal(err)
	}
	entry := authz.IssuerEntry{
		ID:         42,
		Name:       name,
		Issuer:     iss,
		JWKSURL:    u,
		Audience:   aud,
		Roles:      []authz.RoleName{authz.RoleReadAll()},
		Generation: 1,
	}

	for _, tc := range []struct {
		name   string
		nodeID string
		wantID string
	}{
		{"default single-node local", "", "local"},
		{"explicit node id", "node-7", "node-7"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vclk := clock.NewVirtual(clock.Real{})
			vclk.Freeze()
			ex := background.New(background.Options{Clock: vclk, Stepped: true})
			h, _, _ := testHalter()
			n, err := Open(Options{
				FS:          vfs.NewMem(),
				InMemory:    true,
				Clock:       vclk,
				Executor:    ex,
				Stop:        h.Stop,
				AuthEnabled: true,
				NodeID:      tc.nodeID,
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			// Registered before Lead: notifying ver 1 triggers fetch on executor step.
			n.notifyAuthObservers(nodeIssuerSnap{issuers: []authz.IssuerEntry{entry}}, 1, vclk.WallNow())
			ex.RunUntilQuiet()
			stats := n.server().TokenIssuerStats()
			if len(stats) != 1 || stats[0].Name != "idp_a" || stats[0].NodeID != tc.wantID || stats[0].JwksFetchFailing {
				t.Fatalf("TokenIssuerStats = %+v, want idp_a/%s healthy", stats, tc.wantID)
			}
			if at, ok := stats[0].JwksFetchedAt.Get(); !ok || !at.Equal(vclk.WallNow().Time()) {
				t.Fatalf("JwksFetchedAt = (%v, %v), want %v", at, ok, vclk.WallNow().Time())
			}
			// Close tears down manager cleanly.
			if err := n.Close(t.Context(), false); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if err := ex.Close(); err != nil {
				t.Fatalf("ex.Close: %v", err)
			}
		})
	}
}
