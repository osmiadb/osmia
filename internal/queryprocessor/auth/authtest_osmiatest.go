//go:build osmiatest

package auth

import (
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
)

// TestSnapshot is an in-memory authz.Snapshot helper for osmiatest builds.
type TestSnapshot struct {
	Enabled bool
	Tokens  []authz.TokenEntry
	Grants  map[authz.RoleName][]authz.RequiredPrivilege
	Inherit map[authz.RoleName][]authz.RoleName
}

func (s TestSnapshot) AuthEnabled() bool { return s.Enabled }

func (s TestSnapshot) LookupTokenByDigest(digest authz.TokenDigest) (authz.TokenEntry, bool) {
	for _, tok := range s.Tokens {
		if tok.Digest == digest {
			return tok, true
		}
	}
	return authz.TokenEntry{}, false
}

func (s TestSnapshot) LookupTokenByName(name authz.TokenName) (authz.TokenEntry, bool) {
	for _, tok := range s.Tokens {
		if tok.Name == name {
			return tok, true
		}
	}
	return authz.TokenEntry{}, false
}

func (s TestSnapshot) ExpandRoles(direct []authz.RoleName) []authz.RoleName {
	seen := map[authz.RoleName]bool{}
	var out []authz.RoleName
	var visit func(authz.RoleName)
	visit = func(r authz.RoleName) {
		if seen[r] {
			return
		}
		seen[r] = true
		out = append(out, r)
		for _, parent := range s.Inherit[r] {
			visit(parent)
		}
	}
	for _, r := range direct {
		visit(r)
	}
	return out
}

func (s TestSnapshot) HasPrivilege(roles []authz.RoleName, req authz.RequiredPrivilege) bool {
	for _, r := range s.ExpandRoles(roles) {
		if r == authz.RoleAdmin() {
			return true
		}
		if slices.Contains(s.Grants[r], req) {
			return true
		}
	}
	return false
}
