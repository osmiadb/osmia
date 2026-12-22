// Package internalcap owns internal and loopback principal/capability minting.
// Only node, queryprocessor, server, and delivery tests may import it.
package internalcap

import (
	"errors"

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
func (loopbackSnapshot) ExpandRoles(direct []authz.RoleName) []authz.RoleName { return direct }
func (loopbackSnapshot) HasPrivilege(roles []authz.RoleName, _ authz.RequiredPrivilege) bool {
	for _, r := range roles {
		if r == authz.RoleAdmin() {
			return true
		}
	}
	return false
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

func mustCap[T any](cap T, err error) T {
	if err != nil {
		panic(err)
	}
	return cap
}

// MintLoopbackCatalogTx mints a CatalogTxCap for the loopback admin principal.
func MintLoopbackCatalogTx() auth.CatalogTxCap {
	return mustCap(auth.AuthorizeCatalogTx(LoopbackPrincipal(), loopbackSnapshot{}))
}

// MintLoopbackDataTx mints a DataTxCap for the loopback admin principal.
func MintLoopbackDataTx() auth.DataTxCap {
	return mustCap(auth.AuthorizeDataTx(LoopbackPrincipal(), tenant.Key{}, loopbackSnapshot{}))
}

// MintLoopbackQuery mints a QueryCap for the loopback admin principal.
func MintLoopbackQuery() auth.QueryCap {
	return mustCap(auth.AuthorizeQuery(LoopbackPrincipal(), tenant.Key{}, loopbackSnapshot{}))
}

// MintLoopbackConsume mints a ConsumeCap for the loopback admin principal.
func MintLoopbackConsume() auth.ConsumeCap {
	return mustCap(auth.AuthorizeConsume(LoopbackPrincipal(), tenant.Key{}, loopbackSnapshot{}))
}

// MintLoopbackExtend mints an ExtendCap for the loopback admin principal.
func MintLoopbackExtend() auth.ExtendCap {
	return mustCap(auth.AuthorizeExtend(LoopbackPrincipal(), tenant.Key{}, loopbackSnapshot{}))
}

// MintLoopbackControl mints a ControlCap for the loopback admin principal.
func MintLoopbackControl() auth.ControlCap {
	return mustCap(auth.AuthorizeControl(LoopbackPrincipal(), loopbackSnapshot{}))
}

// MintLoopbackJob mints a JobCap for the loopback admin principal.
func MintLoopbackJob() auth.JobCap {
	return mustCap(auth.AuthorizeJob(LoopbackPrincipal(), tenant.Key{}, loopbackSnapshot{}))
}

// MintLoopbackMetrics mints a MetricsCap for the loopback admin principal.
func MintLoopbackMetrics() auth.MetricsCap {
	return mustCap(auth.AuthorizeMetrics(LoopbackPrincipal(), loopbackSnapshot{}))
}

// MintLoopbackTestService mints a TestServiceCap for the loopback admin principal.
func MintLoopbackTestService() auth.TestServiceCap {
	return mustCap(auth.AuthorizeTestService(LoopbackPrincipal(), loopbackSnapshot{}))
}
