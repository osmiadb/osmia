package auth

import (
	"errors"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

const capMinted uint8 = 1

func checkCap(minted uint8, p authz.Principal, errMsg error) error {
	if minted != capMinted || !p.Valid() {
		return dberr.Internal(errMsg)
	}
	return nil
}

func checkCapTenant(minted uint8, p authz.Principal, bound, got tenant.Key, unminted, mismatch error) error {
	if err := checkCap(minted, p, unminted); err != nil {
		return err
	}
	if p.IsLoopback() {
		return nil
	}
	if bound != got {
		return dberr.Internal(mismatch)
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

// DataTxCap authorizes an ExecuteTx or Transaction request for Tenant.
// When LifecycleOnly is true, the principal was admitted solely via FENCE or
// PURGE on the tenant type and may execute only lifecycle statements.
type DataTxCap struct {
	minted        uint8
	principal     authz.Principal
	tenant        tenant.Key
	lifecycleOnly bool
}

func (c DataTxCap) Valid() bool                { return c.minted == capMinted && c.principal.Valid() }
func (c DataTxCap) Principal() authz.Principal { return c.principal }
func (c DataTxCap) Tenant() tenant.Key         { return c.tenant }
func (c DataTxCap) LifecycleOnly() bool        { return c.lifecycleOnly }
func (c DataTxCap) Check() error {
	return checkCap(c.minted, c.principal, errors.New("unminted DataTxCap capability"))
}
func (c DataTxCap) CheckTenant(tn tenant.Key) error {
	return checkCapTenant(c.minted, c.principal, c.tenant, tn,
		errors.New("unminted DataTxCap capability"),
		errors.New("DataTxCap tenant does not match request tenant"))
}

// QueryCap authorizes a Query request for Tenant.
type QueryCap struct {
	minted    uint8
	principal authz.Principal
	tenant    tenant.Key
}

func (c QueryCap) Valid() bool                { return c.minted == capMinted && c.principal.Valid() }
func (c QueryCap) Principal() authz.Principal { return c.principal }
func (c QueryCap) Tenant() tenant.Key         { return c.tenant }
func (c QueryCap) Check() error {
	return checkCap(c.minted, c.principal, errors.New("unminted QueryCap capability"))
}
func (c QueryCap) CheckTenant(tn tenant.Key) error {
	return checkCapTenant(c.minted, c.principal, c.tenant, tn,
		errors.New("unminted QueryCap capability"),
		errors.New("QueryCap tenant does not match request tenant"))
}

// ConsumeCap authorizes a Consume stream request for Tenant.
type ConsumeCap struct {
	minted    uint8
	principal authz.Principal
	tenant    tenant.Key
}

func (c ConsumeCap) Valid() bool                { return c.minted == capMinted && c.principal.Valid() }
func (c ConsumeCap) Principal() authz.Principal { return c.principal }
func (c ConsumeCap) Tenant() tenant.Key         { return c.tenant }
func (c ConsumeCap) Check() error {
	return checkCap(c.minted, c.principal, errors.New("unminted ConsumeCap capability"))
}
func (c ConsumeCap) CheckTenant(tn tenant.Key) error {
	return checkCapTenant(c.minted, c.principal, c.tenant, tn,
		errors.New("unminted ConsumeCap capability"),
		errors.New("ConsumeCap tenant does not match request tenant"))
}

// ExtendCap authorizes an Extend request for Tenant.
type ExtendCap struct {
	minted    uint8
	principal authz.Principal
	tenant    tenant.Key
}

func (c ExtendCap) Valid() bool                { return c.minted == capMinted && c.principal.Valid() }
func (c ExtendCap) Principal() authz.Principal { return c.principal }
func (c ExtendCap) Tenant() tenant.Key         { return c.tenant }
func (c ExtendCap) Check() error {
	return checkCap(c.minted, c.principal, errors.New("unminted ExtendCap capability"))
}
func (c ExtendCap) CheckTenant(tn tenant.Key) error {
	return checkCapTenant(c.minted, c.principal, c.tenant, tn,
		errors.New("unminted ExtendCap capability"),
		errors.New("ExtendCap tenant does not match request tenant"))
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

// JobCap authorizes a StartJob or ControlJob request for Tenant.
type JobCap struct {
	minted    uint8
	principal authz.Principal
	tenant    tenant.Key
}

func (c JobCap) Valid() bool                { return c.minted == capMinted && c.principal.Valid() }
func (c JobCap) Principal() authz.Principal { return c.principal }
func (c JobCap) Tenant() tenant.Key         { return c.tenant }
func (c JobCap) Check() error {
	return checkCap(c.minted, c.principal, errors.New("unminted JobCap capability"))
}
func (c JobCap) CheckTenant(tn tenant.Key) error {
	return checkCapTenant(c.minted, c.principal, c.tenant, tn,
		errors.New("unminted JobCap capability"),
		errors.New("JobCap tenant does not match request tenant"))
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

// CloneCap authorizes an online Clone RPC stream.
type CloneCap struct {
	minted    uint8
	principal authz.Principal
}

func (c CloneCap) Valid() bool                { return c.minted == capMinted && c.principal.Valid() }
func (c CloneCap) Principal() authz.Principal { return c.principal }
func (c CloneCap) Check() error {
	return checkCap(c.minted, c.principal, errors.New("unminted CloneCap capability"))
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
