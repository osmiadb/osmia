// Package internalcap owns internal and loopback principal/capability minting.
// Only node, queryprocessor, server, and delivery tests, plus test/harness,
// may import it.
package internalcap

import (
	"errors"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

const internalMinted uint8 = 1

// InternalCap marks a trusted in-process caller. Its zero value fails Check.
type InternalCap struct {
	minted uint8
}

// Mint returns a valid InternalCap.
func Mint() InternalCap { return InternalCap{minted: internalMinted} }

// Valid reports whether c was returned by Mint.
func (c InternalCap) Valid() bool { return c.minted == internalMinted }

// Check fails when c is zero-valued.
func (c InternalCap) Check() error {
	if !c.Valid() {
		return dberr.Internal(errors.New("unminted InternalCap"))
	}
	return nil
}

type loopbackSnapshot struct{}

func (loopbackSnapshot) AuthEnabled() bool { return false }
func (loopbackSnapshot) LookupTokenByDigest(authz.TokenDigest) (authz.TokenEntry, bool) {
	return authz.TokenEntry{}, false
}
func (loopbackSnapshot) TokenByID(ids.ObjectID) (authz.TokenEntry, bool) {
	return authz.TokenEntry{}, false
}
func (loopbackSnapshot) IssuerByID(ids.ObjectID) (authz.IssuerEntry, bool) {
	return authz.IssuerEntry{}, false
}
func (loopbackSnapshot) IssuersByClaim(string) []authz.IssuerEntry            { return nil }
func (loopbackSnapshot) Issuers() []authz.IssuerEntry                         { return nil }
func (loopbackSnapshot) ExpandRoles(direct []authz.RoleName) []authz.RoleName { return direct }
func (loopbackSnapshot) HasPrivilege(roles []authz.RoleName, _ authz.RequiredPrivilege) bool {
	return slices.Contains(roles, authz.RoleAdmin())
}
func (loopbackSnapshot) SchemaTargetByID(ids.ObjectID) (authz.PrivilegeTarget, bool) {
	return authz.PrivilegeTarget{}, false
}
func (loopbackSnapshot) ObjectIdentityByID(ids.ObjectID) (authz.CatalogObjectIdentity, bool) {
	return authz.CatalogObjectIdentity{}, false
}

// LoopbackPrincipal returns an unbound admin principal for unauthenticated
// loopback and internal execution paths.
func LoopbackPrincipal() authz.Principal {
	p, err := authz.NewPrincipal(authz.PrincipalSpec{
		Scope: authz.UnboundScope(),
		Roles: []authz.RoleName{authz.RoleAdmin()},
	})
	if err != nil {
		panic(err)
	}
	return p
}

func loopbackLivePrincipal() auth.LivePrincipal {
	lp, af := auth.VerifyLiveCredential(LoopbackPrincipal(), time.Time{}, loopbackSnapshot{})
	if af != nil {
		panic(af)
	}
	return lp
}

func mustCap[T any](cap T, err error) T {
	if err != nil {
		panic(err)
	}
	return cap
}

// MintLoopbackCatalogTx mints a CatalogTxCap for the loopback admin principal.
func MintLoopbackCatalogTx() auth.CatalogTxCap {
	return mustCap(auth.AuthorizeCatalogTx(loopbackLivePrincipal()))
}

// MintLoopbackDataTx mints a DataTxCap for the loopback admin principal.
func MintLoopbackDataTx() auth.DataTxCap {
	return mustCap(auth.AuthorizeDataTx(loopbackLivePrincipal(), tenant.Key{}))
}

// MintLoopbackQuery mints a QueryCap for the loopback admin principal.
func MintLoopbackQuery() auth.QueryCap {
	return mustCap(auth.AuthorizeQuery(loopbackLivePrincipal(), tenant.Key{}))
}

// MintLoopbackConsume mints a ConsumeCap for the loopback admin principal.
func MintLoopbackConsume() auth.ConsumeCap {
	return mustCap(auth.AuthorizeConsume(loopbackLivePrincipal(), tenant.Key{}))
}

// MintLoopbackExtend mints an ExtendCap for the loopback admin principal.
func MintLoopbackExtend() auth.ExtendCap {
	return mustCap(auth.AuthorizeExtend(loopbackLivePrincipal(), tenant.Key{}))
}

// MintLoopbackControl mints a ControlCap for the loopback admin principal.
func MintLoopbackControl() auth.ControlCap {
	return mustCap(auth.AuthorizeControl(loopbackLivePrincipal()))
}

// MintLoopbackJob mints a JobCap for the loopback admin principal.
func MintLoopbackJob() auth.JobCap {
	return mustCap(auth.AuthorizeJob(loopbackLivePrincipal(), tenant.Key{}))
}

// MintLoopbackMetrics mints a MetricsCap for the loopback admin principal.
func MintLoopbackMetrics() auth.MetricsCap {
	return mustCap(auth.AuthorizeMetrics(loopbackLivePrincipal()))
}

// MintLoopbackClone mints a CloneCap for the loopback admin principal.
func MintLoopbackClone() auth.CloneCap {
	return mustCap(auth.AuthorizeClone(loopbackLivePrincipal()))
}

// MintLoopbackTestService mints a TestServiceCap for the loopback admin principal.
func MintLoopbackTestService() auth.TestServiceCap {
	return mustCap(auth.AuthorizeTestService(loopbackLivePrincipal()))
}
