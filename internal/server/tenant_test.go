package server

import (
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// tenantKey returns the tenant of a request with the tenant ID id of the
// tenant type tk_string, or nil for an empty id.
func tenantKey(id string) *osmiav1.TenantKey {
	if id == "" {
		return nil
	}
	return &osmiav1.TenantKey{Type: "tk_string", Id: id}
}
