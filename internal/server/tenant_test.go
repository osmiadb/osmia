package server

import (
	"errors"
	"testing"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// tenantKey returns the tenant of a request with the tenant ID id of the
// bootstrap tenant type, or nil for an empty id.
func tenantKey(id string) *osmiav1.TenantKey {
	if id == "" {
		return nil
	}
	return &osmiav1.TenantKey{Type: tenant.BootstrapTypeName, Id: id}
}

// The tenant of a request is the pair of its type and its id. A request that
// sets neither has no tenant, and one that sets one alone fails with
// INVALID_REQUEST. A type without a namespace is in public, a type that no
// tenant type has fails with OBJECT_NOT_FOUND, and an id that breaks the
// rule of tenant IDs fails with INVALID_VALUE.
func TestRequestTenantChecksTheTypeAndTheID(t *testing.T) {
	for _, k := range []*osmiav1.TenantKey{nil, {}} {
		if tn, err := requestTenant(k, "ExecuteTxRequest"); err != nil || tn != (tenant.Key{}) {
			t.Errorf("requestTenant(%v) = %+v, %v, want no tenant", k, tn, err)
		}
	}
	want, err := tenant.ForBootstrap("acme")
	if err != nil {
		t.Fatal(err)
	}
	for _, typ := range []string{tenant.BootstrapTypeName, "_bootstrap_tenant"} {
		if tn, err := requestTenant(&osmiav1.TenantKey{Type: typ, Id: "acme"}, "ExecuteTxRequest"); err != nil || tn != want {
			t.Errorf("requestTenant(%q, acme) = %+v, %v, want %+v", typ, tn, err, want)
		}
	}
	for _, c := range []struct {
		key  *osmiav1.TenantKey
		want reasons.Error
	}{
		{&osmiav1.TenantKey{Id: "acme"}, reasons.InvalidRequest},
		{&osmiav1.TenantKey{Type: tenant.BootstrapTypeName}, reasons.InvalidRequest},
		{&osmiav1.TenantKey{Type: "org", Id: "acme"}, reasons.ObjectNotFound},
		{&osmiav1.TenantKey{Type: "billing._bootstrap_tenant", Id: "acme"}, reasons.ObjectNotFound},
		{&osmiav1.TenantKey{Type: tenant.BootstrapTypeName, Id: "a b"}, reasons.InvalidValue},
	} {
		_, err := requestTenant(c.key, "ExecuteTxRequest")
		if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != c.want {
			t.Errorf("requestTenant(%v) = %v, want %v", c.key, err, c.want)
		}
	}
}
