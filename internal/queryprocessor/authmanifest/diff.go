package authmanifest

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/ddlsettings"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// LiveToken is one token row read from system.tokens.
type LiveToken struct {
	Name      authz.TokenName
	Role      authz.RoleName
	Digest    authz.TokenDigest
	ExpiresAt opt.Val[timeval.Timestamp]
}

// LiveTokenIssuer is one issuer row read from system.token_issuers.
type LiveTokenIssuer struct {
	Name      authz.IssuerName
	Issuer    authz.IssuerClaim
	JWKSURL   authz.JWKSURL
	Audience  authz.Audience
	Subject   opt.Val[authz.Subject]
	Roles     []authz.RoleName
	RoleClaim opt.Val[authz.ClaimKey]
	Tenant    opt.Val[TenantBinding]
}

// ParseLiveToken parses one system.tokens row into a LiveToken without echoing
// digest bytes in any error.
func ParseLiveToken(name, role, sha256Hex string, expiresAt opt.Val[time.Time]) (LiveToken, error) {
	tn, err := authz.ParseTokenName(name)
	if err != nil {
		return LiveToken{}, errors.New("system.tokens row has an invalid token name")
	}
	rn, err := authz.ParseRoleName(role)
	if err != nil {
		return LiveToken{}, errors.New("system.tokens row has an invalid role name")
	}
	digest, err := ddlsettings.ParseTokenDigest(sha256Hex)
	if err != nil {
		return LiveToken{}, errors.New("system.tokens row has an invalid sha256 digest")
	}
	var exp opt.Val[timeval.Timestamp]
	if t, ok := expiresAt.Get(); ok {
		ts, err := timeval.TimestampFromUnix(t.Unix(), int32(t.Nanosecond()))
		if err != nil {
			return LiveToken{}, errors.New("system.tokens row has an invalid expires_at timestamp")
		}
		exp = opt.Some(ts)
	}
	return LiveToken{Name: tn, Role: rn, Digest: digest, ExpiresAt: exp}, nil
}

// ParseLiveTokenIssuer parses one system.token_issuers row into a normalized
// LiveTokenIssuer without echoing field values in any error.
func ParseLiveTokenIssuer(
	name, issuer, jwksURL, audience string,
	subject opt.Val[string],
	roles []string,
	roleClaim, tenantType, tenantClaim opt.Val[string],
) (LiveTokenIssuer, error) {
	in, err := authz.ParseIssuerName(name)
	if err != nil {
		return LiveTokenIssuer{}, errors.New("system.token_issuers row has an invalid issuer name")
	}
	ic, err := authz.ParseIssuerClaim(issuer)
	if err != nil {
		return LiveTokenIssuer{}, errors.New("system.token_issuers row has an invalid issuer claim")
	}
	u, err := authz.ParseJWKSURL(jwksURL)
	if err != nil {
		return LiveTokenIssuer{}, errors.New("system.token_issuers row has an invalid jwks_url")
	}
	aud, err := authz.ParseAudience(audience)
	if err != nil {
		return LiveTokenIssuer{}, errors.New("system.token_issuers row has an invalid audience")
	}
	var subOpt opt.Val[authz.Subject]
	if s, ok := subject.Get(); ok {
		sub, err := authz.ParseSubject(s)
		if err != nil {
			return LiveTokenIssuer{}, errors.New("system.token_issuers row has an invalid subject")
		}
		subOpt = opt.Some(sub)
	}
	if len(roles) == 0 {
		return LiveTokenIssuer{}, errors.New("system.token_issuers row has no roles")
	}
	parsedRoles := make([]authz.RoleName, 0, len(roles))
	for _, r := range roles {
		rn, err := authz.ParseRoleName(r)
		if err != nil {
			return LiveTokenIssuer{}, errors.New("system.token_issuers row has an invalid role name")
		}
		parsedRoles = append(parsedRoles, rn)
	}
	var rcOpt opt.Val[authz.ClaimKey]
	if rc, ok := roleClaim.Get(); ok {
		k, err := authz.ParseClaimKey(rc)
		if err != nil {
			return LiveTokenIssuer{}, errors.New("system.token_issuers row has an invalid role_claim")
		}
		rcOpt = opt.Some(k)
	}
	if tenantType.IsSome() != tenantClaim.IsSome() {
		return LiveTokenIssuer{}, errors.New("system.token_issuers row has asymmetric tenant_type and tenant_claim")
	}
	var tenOpt opt.Val[TenantBinding]
	if ttRaw, ok := tenantType.Get(); ok {
		tcRaw, _ := tenantClaim.Get()
		tt, err := ParseTenantTypeName(ttRaw)
		if err != nil {
			return LiveTokenIssuer{}, errors.New("system.token_issuers row has an invalid tenant_type")
		}
		tc, err := authz.ParseClaimKey(tcRaw)
		if err != nil {
			return LiveTokenIssuer{}, errors.New("system.token_issuers row has an invalid tenant_claim")
		}
		tenOpt = opt.Some(TenantBinding{Type: tt, Claim: tc})
	}
	return LiveTokenIssuer{
		Name:      in,
		Issuer:    ic,
		JWKSURL:   u,
		Audience:  aud,
		Subject:   subOpt,
		Roles:     normalizeRoles(parsedRoles),
		RoleClaim: rcOpt,
		Tenant:    tenOpt,
	}, nil
}

// DiffSummary holds the sorted object names in each convergence bucket.
// Slices are always non-nil so JSON output emits [] rather than null.
type DiffSummary struct {
	Created   []string `json:"created"`
	Updated   []string `json:"updated"`
	Dropped   []string `json:"dropped"`
	Unchanged []string `json:"unchanged"`
}

func newDiffSummary() DiffSummary {
	return DiffSummary{
		Created:   []string{},
		Updated:   []string{},
		Dropped:   []string{},
		Unchanged: []string{},
	}
}

func (s *DiffSummary) sort() {
	slices.Sort(s.Created)
	slices.Sort(s.Updated)
	slices.Sort(s.Dropped)
	slices.Sort(s.Unchanged)
}

// SyncPlan holds the convergence summary and ordered SQL statements for one
// ExecuteCatalogTx. When len(Statements) == 0, callers must send zero
// ExecuteCatalogTx RPCs.
type SyncPlan struct {
	Tokens       DiffSummary
	TokenIssuers DiffSummary
	Statements   []SecretText
}

type tokenUpdate struct {
	name string
	live LiveToken
	dst  ResolvedToken
}

type issuerUpdate struct {
	name string
	live LiveTokenIssuer
	dst  ResolvedTokenIssuer
}

// PlanSync computes the declarative diff from liveTokens/liveIssuers to target
// and emits SQL statements ordered as:
//  1. All DROP TOKEN and DROP TOKEN ISSUER statements (including FOR-changed issuers).
//  2. All ALTER TOKEN and ALTER TOKEN ISSUER statements with topological
//     ordering and deterministic two-step parking ALTER cycle breaking.
//  3. All CREATE TOKEN and CREATE TOKEN ISSUER statements (including FOR-changed issuers).
//
// The reserved "admin" token is excluded from managed buckets while its sha256
// digest is reserved so parking ALTER statements never collide with it.
func PlanSync(target ResolvedManifest, liveTokens []LiveToken, liveIssuers []LiveTokenIssuer) SyncPlan {
	plan := SyncPlan{
		Tokens:       newDiffSummary(),
		TokenIssuers: newDiffSummary(),
	}

	forbiddenDigests := map[authz.TokenDigest]struct{}{}
	liveTokByName := make(map[string]LiveToken, len(liveTokens))
	for _, lt := range liveTokens {
		forbiddenDigests[lt.Digest] = struct{}{}
		if lt.Name.IsReservedAdmin() {
			continue
		}
		liveTokByName[lt.Name.String()] = lt
	}

	targetTokByName := make(map[string]ResolvedToken, len(target.Tokens))
	for _, tt := range target.Tokens {
		forbiddenDigests[tt.Digest] = struct{}{}
		targetTokByName[tt.Name.String()] = tt
	}

	var (
		dropTokens   []string
		alterTokens  []tokenUpdate
		createTokens []ResolvedToken
	)
	for name, lt := range liveTokByName {
		tt, ok := targetTokByName[name]
		if !ok {
			plan.Tokens.Dropped = append(plan.Tokens.Dropped, name)
			dropTokens = append(dropTokens, name)
			continue
		}
		if tokensEqual(lt, tt) {
			plan.Tokens.Unchanged = append(plan.Tokens.Unchanged, name)
			continue
		}
		plan.Tokens.Updated = append(plan.Tokens.Updated, name)
		alterTokens = append(alterTokens, tokenUpdate{name: name, live: lt, dst: tt})
	}
	for name, tt := range targetTokByName {
		if _, ok := liveTokByName[name]; !ok {
			plan.Tokens.Created = append(plan.Tokens.Created, name)
			createTokens = append(createTokens, tt)
		}
	}

	forbiddenAudiences := map[string]struct{}{}
	liveIssByName := make(map[string]LiveTokenIssuer, len(liveIssuers))
	for _, li := range liveIssuers {
		forbiddenAudiences[li.Audience.String()] = struct{}{}
		norm := li
		norm.Roles = normalizeRoles(li.Roles)
		liveIssByName[li.Name.String()] = norm
	}

	targetIssByName := make(map[string]ResolvedTokenIssuer, len(target.TokenIssuers))
	for _, ti := range target.TokenIssuers {
		forbiddenAudiences[ti.Audience.String()] = struct{}{}
		norm := ti
		norm.Roles = normalizeRoles(ti.Roles)
		targetIssByName[ti.Name.String()] = norm
	}

	var (
		dropIssuers   []string
		alterIssuers  []issuerUpdate
		createIssuers []ResolvedTokenIssuer
	)
	for name, li := range liveIssByName {
		ti, ok := targetIssByName[name]
		if !ok {
			plan.TokenIssuers.Dropped = append(plan.TokenIssuers.Dropped, name)
			dropIssuers = append(dropIssuers, name)
			continue
		}
		if issuersEqual(li, ti) {
			plan.TokenIssuers.Unchanged = append(plan.TokenIssuers.Unchanged, name)
			continue
		}
		plan.TokenIssuers.Updated = append(plan.TokenIssuers.Updated, name)
		if li.Issuer != ti.Issuer {
			dropIssuers = append(dropIssuers, name)
			createIssuers = append(createIssuers, ti)
			continue
		}
		alterIssuers = append(alterIssuers, issuerUpdate{name: name, live: li, dst: ti})
	}
	for name, ti := range targetIssByName {
		if _, ok := liveIssByName[name]; !ok {
			plan.TokenIssuers.Created = append(plan.TokenIssuers.Created, name)
			createIssuers = append(createIssuers, ti)
		}
	}

	plan.Tokens.sort()
	plan.TokenIssuers.sort()
	slices.Sort(dropTokens)
	slices.Sort(dropIssuers)
	slices.SortFunc(alterTokens, func(a, b tokenUpdate) int { return cmp.Compare(a.name, b.name) })
	slices.SortFunc(alterIssuers, func(a, b issuerUpdate) int { return cmp.Compare(a.name, b.name) })
	slices.SortFunc(createTokens, func(a, b ResolvedToken) int { return cmp.Compare(a.Name.String(), b.Name.String()) })
	slices.SortFunc(createIssuers, func(a, b ResolvedTokenIssuer) int { return cmp.Compare(a.Name.String(), b.Name.String()) })

	// Phase 1: all DROPs (including FOR-changed issuers).
	for _, name := range dropTokens {
		plan.Statements = append(plan.Statements, NewSecretText("DROP TOKEN "+quoteSQLIdent(name)))
	}
	for _, name := range dropIssuers {
		plan.Statements = append(plan.Statements, NewSecretText("DROP TOKEN ISSUER "+quoteSQLIdent(name)))
	}

	// Phase 2: ALTERs ordered topologically with cycle-anchor parking.
	plan.Statements = append(plan.Statements, emitTokenAlters(alterTokens, forbiddenDigests)...)
	plan.Statements = append(plan.Statements, emitIssuerAlters(alterIssuers, forbiddenAudiences)...)

	// Phase 3: all CREATEs (including FOR-changed issuers).
	for _, tt := range createTokens {
		plan.Statements = append(plan.Statements, formatCreateToken(tt))
	}
	for _, ti := range createIssuers {
		plan.Statements = append(plan.Statements, formatCreateTokenIssuer(ti))
	}
	return plan
}

func normalizeRoles(roles []authz.RoleName) []authz.RoleName {
	out := slices.Clone(roles)
	slices.SortFunc(out, func(a, b authz.RoleName) int { return cmp.Compare(a.String(), b.String()) })
	return slices.Compact(out)
}

func timestampsEqual(a, b opt.Val[timeval.Timestamp]) bool {
	av, aok := a.Get()
	bv, bok := b.Get()
	if aok != bok {
		return false
	}
	return !aok || av.Micros() == bv.Micros()
}

func tokensEqual(live LiveToken, dst ResolvedToken) bool {
	return live.Role == dst.Role && live.Digest == dst.Digest && timestampsEqual(live.ExpiresAt, dst.ExpiresAt)
}

func issuersEqual(live LiveTokenIssuer, dst ResolvedTokenIssuer) bool {
	return live.Issuer == dst.Issuer &&
		live.JWKSURL == dst.JWKSURL &&
		live.Audience == dst.Audience &&
		live.Subject == dst.Subject &&
		slices.Equal(live.Roles, dst.Roles) &&
		live.RoleClaim == dst.RoleClaim &&
		live.Tenant == dst.Tenant
}

func emitTokenAlters(updates []tokenUpdate, forbidden map[authz.TokenDigest]struct{}) []SecretText {
	var (
		stmts     []SecretText
		remaining []tokenUpdate
	)
	for _, u := range updates {
		if u.live.Digest == u.dst.Digest {
			stmts = append(stmts, formatAlterToken(u.name, u.live, u.dst, false))
			continue
		}
		remaining = append(remaining, u)
	}
	parkSeq := 0
	nextPark := func() authz.TokenDigest {
		for {
			sum := sha256.Sum256(fmt.Appendf(nil, "osmia-auth-sync-park-token:%d", parkSeq))
			parkSeq++
			d := authz.NewTokenDigest(sum)
			if _, used := forbidden[d]; !used {
				forbidden[d] = struct{}{}
				return d
			}
		}
	}
	return scheduleUpdates(
		stmts,
		remaining,
		func(u tokenUpdate) string { return u.name },
		func(u, v tokenUpdate) bool { return u.dst.Digest == v.live.Digest },
		func(u tokenUpdate) SecretText { return formatAlterToken(u.name, u.live, u.dst, false) },
		func(u tokenUpdate) SecretText {
			p := nextPark()
			return NewSecretText("ALTER TOKEN " + quoteSQLIdent(u.name) + " SET (sha256 = " + quoteSQLString(digestHex(p)) + ")")
		},
		func(u tokenUpdate) SecretText { return formatAlterToken(u.name, u.live, u.dst, true) },
	)
}

func emitIssuerAlters(updates []issuerUpdate, forbidden map[string]struct{}) []SecretText {
	var (
		stmts     []SecretText
		remaining []issuerUpdate
	)
	for _, u := range updates {
		if u.live.Audience == u.dst.Audience && u.live.Subject == u.dst.Subject {
			stmts = append(stmts, formatAlterTokenIssuer(u.name, u.live, u.dst, false))
			continue
		}
		remaining = append(remaining, u)
	}
	parkSeq := 0
	nextPark := func() string {
		for {
			cand := "osmia-auth-sync-park-aud:" + strconv.Itoa(parkSeq)
			parkSeq++
			if _, used := forbidden[cand]; !used {
				forbidden[cand] = struct{}{}
				return cand
			}
		}
	}
	return scheduleUpdates(
		stmts,
		remaining,
		func(u issuerUpdate) string { return u.name },
		func(u, v issuerUpdate) bool { return issuerBlocks(u, v) },
		func(u issuerUpdate) SecretText { return formatAlterTokenIssuer(u.name, u.live, u.dst, false) },
		func(u issuerUpdate) SecretText {
			p := nextPark()
			return NewSecretText("ALTER TOKEN ISSUER " + quoteSQLIdent(u.name) + " SET (audience = " + quoteSQLString(p) + ")")
		},
		func(u issuerUpdate) SecretText { return formatAlterTokenIssuer(u.name, u.live, u.dst, true) },
	)
}

// issuerBlocks reports whether moving u to its target (audience, subject)
// conflicts with v sitting at its live (audience, subject) under the same
// issuer claim.
func issuerBlocks(u, v issuerUpdate) bool {
	if u.dst.Issuer != v.live.Issuer || u.dst.Audience != v.live.Audience {
		return false
	}
	uSub, uPinned := u.dst.Subject.Get()
	vSub, vPinned := v.live.Subject.Get()
	return !uPinned || !vPinned || uSub == vSub
}

// scheduleUpdates orders updates topologically so blocking live slots vacate
// before occupying ALTER statements run. When every remaining update is
// blocked, it selects the lexicographically smallest member of a directed
// cycle, parks it at a fresh unused value, continues releasing dependents, and
// finally unparks all parked entries in sorted order.
func scheduleUpdates[T any](
	stmts []SecretText,
	remaining []T,
	nameOf func(T) string,
	blocks func(u, v T) bool,
	emitMove func(T) SecretText,
	emitPark func(T) SecretText,
	emitUnpark func(T) SecretText,
) []SecretText {
	var parked []T
	for len(remaining) > 0 {
		moved := -1
		for i, u := range remaining {
			blocked := false
			for j, v := range remaining {
				if i != j && blocks(u, v) {
					blocked = true
					break
				}
			}
			if !blocked {
				moved = i
				break
			}
		}
		if moved >= 0 {
			stmts = append(stmts, emitMove(remaining[moved]))
			remaining = slices.Delete(remaining, moved, moved+1)
			continue
		}
		anchor := findCycleAnchor(remaining, nameOf, blocks)
		stmts = append(stmts, emitPark(remaining[anchor]))
		parked = append(parked, remaining[anchor])
		remaining = slices.Delete(remaining, anchor, anchor+1)
	}
	slices.SortFunc(parked, func(a, b T) int { return cmp.Compare(nameOf(a), nameOf(b)) })
	for _, p := range parked {
		stmts = append(stmts, emitUnpark(p))
	}
	return stmts
}

func findCycleAnchor[T any](remaining []T, nameOf func(T) string, blocks func(u, v T) bool) int {
	pos := make([]int, len(remaining))
	var stack []int
	cur := 0
	for {
		pos[cur] = len(stack) + 1
		stack = append(stack, cur)
		next := -1
		for j := range remaining {
			if cur != j && blocks(remaining[cur], remaining[j]) {
				next = j
				break
			}
		}
		if next < 0 {
			return 0
		}
		if pos[next] > 0 {
			cycle := stack[pos[next]-1:]
			anchor := cycle[0]
			for _, idx := range cycle[1:] {
				if nameOf(remaining[idx]) < nameOf(remaining[anchor]) {
					anchor = idx
				}
			}
			return anchor
		}
		cur = next
	}
}

func formatCreateToken(t ResolvedToken) SecretText {
	settings := []string{
		"role = " + quoteSQLString(t.Role.String()),
		"sha256 = " + quoteSQLString(digestHex(t.Digest)),
	}
	if exp, ok := t.ExpiresAt.Get(); ok {
		settings = append(settings, "expires_at = "+quoteSQLString(exp.Format()))
	}
	return NewSecretText("CREATE TOKEN " + quoteSQLIdent(t.Name.String()) + " WITH (" + strings.Join(settings, ", ") + ")")
}

func formatAlterToken(name string, live LiveToken, dst ResolvedToken, forceDigest bool) SecretText {
	var settings []string
	if live.Role != dst.Role {
		settings = append(settings, "role = "+quoteSQLString(dst.Role.String()))
	}
	if forceDigest || live.Digest != dst.Digest {
		settings = append(settings, "sha256 = "+quoteSQLString(digestHex(dst.Digest)))
	}
	if !timestampsEqual(live.ExpiresAt, dst.ExpiresAt) {
		if exp, ok := dst.ExpiresAt.Get(); ok {
			settings = append(settings, "expires_at = "+quoteSQLString(exp.Format()))
		} else {
			settings = append(settings, "expires_at = NULL")
		}
	}
	return NewSecretText("ALTER TOKEN " + quoteSQLIdent(name) + " SET (" + strings.Join(settings, ", ") + ")")
}

func formatCreateTokenIssuer(ti ResolvedTokenIssuer) SecretText {
	settings := []string{
		"jwks_url = " + quoteSQLString(ti.JWKSURL.String()),
		"audience = " + quoteSQLString(ti.Audience.String()),
		"roles = " + formatRoleArray(ti.Roles),
	}
	if sub, ok := ti.Subject.Get(); ok {
		settings = append(settings, "subject = "+quoteSQLString(sub.CatalogText()))
	}
	if rc, ok := ti.RoleClaim.Get(); ok {
		settings = append(settings, "role_claim = "+quoteSQLString(rc.String()))
	}
	if ten, ok := ti.Tenant.Get(); ok {
		settings = append(settings, "tenant_type = "+quoteSQLString(ten.Type.QualifiedName()))
		settings = append(settings, "tenant_claim = "+quoteSQLString(ten.Claim.String()))
	}
	return NewSecretText("CREATE TOKEN ISSUER " + quoteSQLIdent(ti.Name.String()) +
		" FOR " + quoteSQLString(ti.Issuer.String()) +
		" WITH (" + strings.Join(settings, ", ") + ")")
}

func formatAlterTokenIssuer(name string, live LiveTokenIssuer, dst ResolvedTokenIssuer, forceAudience bool) SecretText {
	var settings []string
	if live.JWKSURL != dst.JWKSURL {
		settings = append(settings, "jwks_url = "+quoteSQLString(dst.JWKSURL.String()))
	}
	if forceAudience || live.Audience != dst.Audience {
		settings = append(settings, "audience = "+quoteSQLString(dst.Audience.String()))
	}
	if !slices.Equal(live.Roles, dst.Roles) {
		settings = append(settings, "roles = "+formatRoleArray(dst.Roles))
	}
	if live.Subject != dst.Subject {
		if sub, ok := dst.Subject.Get(); ok {
			settings = append(settings, "subject = "+quoteSQLString(sub.CatalogText()))
		} else {
			settings = append(settings, "subject = NULL")
		}
	}
	if live.RoleClaim != dst.RoleClaim {
		if rc, ok := dst.RoleClaim.Get(); ok {
			settings = append(settings, "role_claim = "+quoteSQLString(rc.String()))
		} else {
			settings = append(settings, "role_claim = NULL")
		}
	}
	if live.Tenant != dst.Tenant {
		dstTen, dstOK := dst.Tenant.Get()
		liveTen, liveOK := live.Tenant.Get()
		if !dstOK {
			settings = append(settings, "tenant_type = NULL", "tenant_claim = NULL")
		} else {
			if !liveOK || liveTen.Type != dstTen.Type {
				settings = append(settings, "tenant_type = "+quoteSQLString(dstTen.Type.QualifiedName()))
			}
			if !liveOK || liveTen.Claim != dstTen.Claim {
				settings = append(settings, "tenant_claim = "+quoteSQLString(dstTen.Claim.String()))
			}
		}
	}
	return NewSecretText("ALTER TOKEN ISSUER " + quoteSQLIdent(name) + " SET (" + strings.Join(settings, ", ") + ")")
}

func formatRoleArray(roles []authz.RoleName) string {
	var b strings.Builder
	b.WriteString("ARRAY[")
	for i, r := range roles {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(quoteSQLString(r.String()))
	}
	b.WriteByte(']')
	return b.String()
}

func digestHex(d authz.TokenDigest) string {
	sum := d.Sum()
	return hex.EncodeToString(sum[:])
}

func quoteSQLIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

func quoteSQLString(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}
