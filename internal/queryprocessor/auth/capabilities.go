package auth

import (
	"errors"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
)

const capMinted uint8 = 1

func checkCap(minted uint8, p authz.Principal, errMsg error) error {
	if minted != capMinted || !p.Valid() {
		return dberr.Internal(errMsg)
	}
	return nil
}

// CatalogTxCap authorizes an ExecuteCatalogTx request.
type CatalogTxCap struct {
	minted    uint8
	principal authz.Principal
}

func (c CatalogTxCap) Valid() bool                { return c.minted == capMinted && c.principal.Valid() }
func (c CatalogTxCap) Principal() authz.Principal { return c.principal }
func (c CatalogTxCap) Check() error {
	return checkCap(c.minted, c.principal, errors.New("unminted CatalogTxCap capability"))
}

// DataTxCap authorizes an ExecuteTx or Transaction request.
type DataTxCap struct {
	minted    uint8
	principal authz.Principal
}

func (c DataTxCap) Valid() bool                { return c.minted == capMinted && c.principal.Valid() }
func (c DataTxCap) Principal() authz.Principal { return c.principal }
func (c DataTxCap) Check() error {
	return checkCap(c.minted, c.principal, errors.New("unminted DataTxCap capability"))
}

// QueryCap authorizes a Query request.
type QueryCap struct {
	minted    uint8
	principal authz.Principal
}

func (c QueryCap) Valid() bool                { return c.minted == capMinted && c.principal.Valid() }
func (c QueryCap) Principal() authz.Principal { return c.principal }
func (c QueryCap) Check() error {
	return checkCap(c.minted, c.principal, errors.New("unminted QueryCap capability"))
}

// ConsumeCap authorizes a Consume stream request.
type ConsumeCap struct {
	minted    uint8
	principal authz.Principal
}

func (c ConsumeCap) Valid() bool                { return c.minted == capMinted && c.principal.Valid() }
func (c ConsumeCap) Principal() authz.Principal { return c.principal }
func (c ConsumeCap) Check() error {
	return checkCap(c.minted, c.principal, errors.New("unminted ConsumeCap capability"))
}

// ExtendCap authorizes an Extend request.
type ExtendCap struct {
	minted    uint8
	principal authz.Principal
}

func (c ExtendCap) Valid() bool                { return c.minted == capMinted && c.principal.Valid() }
func (c ExtendCap) Principal() authz.Principal { return c.principal }
func (c ExtendCap) Check() error {
	return checkCap(c.minted, c.principal, errors.New("unminted ExtendCap capability"))
}

// ControlCap authorizes a Control RPC request.
type ControlCap struct {
	minted    uint8
	principal authz.Principal
}

func (c ControlCap) Valid() bool                { return c.minted == capMinted && c.principal.Valid() }
func (c ControlCap) Principal() authz.Principal { return c.principal }
func (c ControlCap) Check() error {
	return checkCap(c.minted, c.principal, errors.New("unminted ControlCap capability"))
}

// JobCap authorizes a StartJob or ControlJob request.
type JobCap struct {
	minted    uint8
	principal authz.Principal
}

func (c JobCap) Valid() bool                { return c.minted == capMinted && c.principal.Valid() }
func (c JobCap) Principal() authz.Principal { return c.principal }
func (c JobCap) Check() error {
	return checkCap(c.minted, c.principal, errors.New("unminted JobCap capability"))
}

// MetricsCap authorizes access to /metrics.
type MetricsCap struct {
	minted    uint8
	principal authz.Principal
}

func (c MetricsCap) Valid() bool                { return c.minted == capMinted && c.principal.Valid() }
func (c MetricsCap) Principal() authz.Principal { return c.principal }
func (c MetricsCap) Check() error {
	return checkCap(c.minted, c.principal, errors.New("unminted MetricsCap capability"))
}

// TestServiceCap authorizes a TestService RPC request.
type TestServiceCap struct {
	minted    uint8
	principal authz.Principal
}

func (c TestServiceCap) Valid() bool                { return c.minted == capMinted && c.principal.Valid() }
func (c TestServiceCap) Principal() authz.Principal { return c.principal }
func (c TestServiceCap) Check() error {
	return checkCap(c.minted, c.principal, errors.New("unminted TestServiceCap capability"))
}

// AuthorizeUnscopedAdmin requires lp to be a live, unbound principal whose
// effective role closure includes admin.
func AuthorizeUnscopedAdmin(lp LivePrincipal) error {
	if err := checkLivePrincipal(lp); err != nil {
		return err
	}
	if err := checkUnbound(lp.p); err != nil {
		return err
	}
	if !slices.Contains(lp.expanded, authz.RoleAdmin()) {
		return denied("this RPC requires the admin role")
	}
	return nil
}
