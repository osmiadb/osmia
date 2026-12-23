package txmodel

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

type authIssuerState struct {
	id  tokenIdentity
	rec catalog.TokenIssuerRecord
}

func (e *authExpect) applyIssuerWrite(aw AuthWrite) {
	id, err := catalog.DecodeIssuerKey(aw.Key)
	if err != nil {
		return
	}
	if aw.Deleted {
		if prev, ok := e.model.issuers[id]; ok {
			if e.model.issuerIDs[prev.Name.String()] == id {
				delete(e.model.issuerIDs, prev.Name.String())
			}
			delete(e.model.issuers, id)
		}
		return
	}
	rec, err := catalog.DecodeTokenIssuerRecord(aw.Value)
	if err != nil {
		return
	}
	if prev, ok := e.model.issuers[id]; ok && prev.Name != rec.Name && e.model.issuerIDs[prev.Name.String()] == id {
		delete(e.model.issuerIDs, prev.Name.String())
	}
	e.model.issuers[id] = rec
	e.model.issuerIDs[rec.Name.String()] = id
}

func (e *authExpect) initIssuers() {
	if e.model == nil || len(e.model.issuerIDs) == 0 {
		return
	}
	e.issuers = make(map[string]authIssuerState, len(e.model.issuerIDs))
	for _, name := range slices.Sorted(maps.Keys(e.model.issuerIDs)) {
		id := e.model.issuerIDs[name]
		rec := e.model.issuers[id]
		rec.Roles = slices.Clone(rec.Roles)
		e.issuers[name] = authIssuerState{id: committedToken(id), rec: rec}
	}
}

func (e *authExpect) hasIssuerUsingRole(role authz.RoleName) (string, bool) {
	for _, name := range slices.Sorted(maps.Keys(e.issuers)) {
		if slices.Contains(e.issuers[name].rec.Roles, role) {
			return name, true
		}
	}
	return "", false
}

func (e *authExpect) putIssuerWrite(tid tokenIdentity, rec catalog.TokenIssuerRecord) {
	rec.Roles = slices.Clone(rec.Roles)
	switch id := tid.id.(type) {
	case committedTokenID:
		if e.committedIssuerWrites == nil {
			e.committedIssuerWrites = map[ids.ObjectID]opt.Val[catalog.TokenIssuerRecord]{}
		}
		e.committedIssuerWrites[ids.ObjectID(id)] = opt.Some(rec)
	case freshTokenID:
		if e.freshIssuerWrites == nil {
			e.freshIssuerWrites = map[uint64]opt.Val[catalog.TokenIssuerRecord]{}
		}
		e.freshIssuerWrites[uint64(id)] = opt.Some(rec)
	}
}

func (e *authExpect) delIssuerWrite(tid tokenIdentity) {
	switch id := tid.id.(type) {
	case committedTokenID:
		if e.committedIssuerWrites == nil {
			e.committedIssuerWrites = map[ids.ObjectID]opt.Val[catalog.TokenIssuerRecord]{}
		}
		e.committedIssuerWrites[ids.ObjectID(id)] = opt.None[catalog.TokenIssuerRecord]()
	case freshTokenID:
		if e.freshIssuerWrites == nil {
			e.freshIssuerWrites = map[uint64]opt.Val[catalog.TokenIssuerRecord]{}
		}
		e.freshIssuerWrites[uint64(id)] = opt.None[catalog.TokenIssuerRecord]()
	}
}

type parsedIssuerSettings struct {
	jwksURL     opt.Val[authz.JWKSURL]
	audience    opt.Val[authz.Audience]
	subject     catalog.IssuerOptionalUpdate[authz.Subject]
	roles       opt.Val[[]authz.RoleName]
	roleClaim   catalog.IssuerOptionalUpdate[authz.ClaimKey]
	tenantType  catalog.IssuerOptionalUpdate[catalog.IssuerTenantTypeName]
	tenantClaim catalog.IssuerOptionalUpdate[authz.ClaimKey]
}

func parseIssuerSettings(list []*syntax.Setting, create bool) (parsedIssuerSettings, error) {
	out := parsedIssuerSettings{
		subject:     catalog.IssuerKeep[authz.Subject]{},
		roleClaim:   catalog.IssuerKeep[authz.ClaimKey]{},
		tenantType:  catalog.IssuerKeep[catalog.IssuerTenantTypeName]{},
		tenantClaim: catalog.IssuerKeep[authz.ClaimKey]{},
	}
	if !create && len(list) == 0 {
		return out, errors.New("ALTER TOKEN ISSUER requires at least one setting")
	}
	seen := make(map[string]bool, len(list))
	for _, st := range list {
		if st.Name == nil {
			return out, errors.New("token issuer setting has no name")
		}
		name := st.Name.Name
		if !st.Name.Quoted {
			name = strings.ToLower(name)
		}
		if seen[name] {
			return out, fmt.Errorf("duplicate token issuer setting %q", name)
		}
		seen[name] = true
		switch name {
		case "jwks_url":
			lit, ok := st.Value.(*syntax.Literal)
			if !ok || lit.Kind != syntax.LiteralString {
				return out, errors.New("token issuer setting jwks_url must be a string literal")
			}
			u, err := authz.ParseJWKSURL(lit.Text.Raw())
			if err != nil {
				return out, err
			}
			out.jwksURL = opt.Some(u)
		case "audience":
			lit, ok := st.Value.(*syntax.Literal)
			if !ok || lit.Kind != syntax.LiteralString {
				return out, errors.New("token issuer setting audience must be a string literal")
			}
			aud, err := authz.ParseAudience(lit.Text.Raw())
			if err != nil {
				return out, err
			}
			out.audience = opt.Some(aud)
		case "subject":
			upd, err := parseOptionalSetting(st.Value, "subject", authz.ParseSubject)
			if err != nil {
				return out, err
			}
			out.subject = upd
		case "roles":
			roles, err := parseIssuerRolesExpr(st.Value)
			if err != nil {
				return out, err
			}
			out.roles = opt.Some(roles)
		case "role_claim":
			upd, err := parseOptionalSetting(st.Value, "role_claim", authz.ParseClaimKey)
			if err != nil {
				return out, err
			}
			out.roleClaim = upd
		case "tenant_type":
			upd, err := parseOptionalSetting(st.Value, "tenant_type", catalog.ParseIssuerTenantTypeName)
			if err != nil {
				return out, err
			}
			out.tenantType = upd
		case "tenant_claim":
			upd, err := parseOptionalSetting(st.Value, "tenant_claim", authz.ParseClaimKey)
			if err != nil {
				return out, err
			}
			out.tenantClaim = upd
		default:
			return out, fmt.Errorf("unknown token issuer setting %q", name)
		}
	}
	if create {
		if !out.jwksURL.IsSome() {
			return out, errors.New("CREATE TOKEN ISSUER requires jwks_url setting")
		}
		if !out.audience.IsSome() {
			return out, errors.New("CREATE TOKEN ISSUER requires audience setting")
		}
		if !out.roles.IsSome() {
			return out, errors.New("CREATE TOKEN ISSUER requires roles setting")
		}
	}
	return out, nil
}

func parseOptionalSetting[T any](expr syntax.Expr, field string, parse func(string) (T, error)) (catalog.IssuerOptionalUpdate[T], error) {
	lit, ok := expr.(*syntax.Literal)
	if !ok {
		return nil, fmt.Errorf("token issuer setting %s must be a string literal or NULL", field)
	}
	if lit.Kind == syntax.LiteralNull {
		return catalog.IssuerClear[T]{}, nil
	}
	if lit.Kind != syntax.LiteralString {
		return nil, fmt.Errorf("token issuer setting %s must be a string literal or NULL", field)
	}
	v, err := parse(lit.Text.Raw())
	if err != nil {
		return nil, err
	}
	return catalog.IssuerSet[T]{Value: v}, nil
}

func parseIssuerRolesExpr(expr syntax.Expr) ([]authz.RoleName, error) {
	arr, ok := expr.(*syntax.ArrayLit)
	if !ok || len(arr.Elems) == 0 {
		return nil, errors.New("token issuer setting roles must be a non-empty ARRAY of string literals")
	}
	roles := make([]authz.RoleName, 0, len(arr.Elems))
	for _, elem := range arr.Elems {
		lit, ok := elem.(*syntax.Literal)
		if !ok || lit.Kind != syntax.LiteralString {
			return nil, errors.New("token issuer setting roles elements must be string literals")
		}
		rn, err := authz.ParseRoleName(lit.Text.Raw())
		if err != nil {
			return nil, err
		}
		roles = append(roles, rn)
	}
	slices.SortFunc(roles, func(a, b authz.RoleName) int {
		return cmp.Compare(a.String(), b.String())
	})
	for i := 1; i < len(roles); i++ {
		if roles[i-1] == roles[i] {
			return nil, fmt.Errorf("token issuer setting roles repeats role %q", roles[i].String())
		}
	}
	return roles, nil
}

func applyOptionalIssuerUpdate[T any](cur opt.Val[T], upd catalog.IssuerOptionalUpdate[T]) opt.Val[T] {
	switch u := upd.(type) {
	case catalog.IssuerClear[T]:
		return opt.None[T]()
	case catalog.IssuerSet[T]:
		return opt.Some(u.Value)
	default:
		return cur
	}
}

func (e *authExpect) checkIssuerExclusivity(selfName string, rec catalog.TokenIssuerRecord) error {
	for _, name := range slices.Sorted(maps.Keys(e.issuers)) {
		if name == selfName {
			continue
		}
		other := e.issuers[name].rec
		if other.Issuer != rec.Issuer || other.Audience != rec.Audience {
			continue
		}
		otherSub, otherPinned := other.Subject.Get()
		recSub, recPinned := rec.Subject.Get()
		if !otherPinned || !recPinned {
			return fmt.Errorf("token issuer %q conflicts with %q for the same issuer and audience", rec.Name.String(), name)
		}
		if otherSub == recSub {
			return fmt.Errorf("token issuer %q conflicts with %q for the same issuer, audience, and subject", rec.Name.String(), name)
		}
	}
	return nil
}

func (e *authExpect) createTokenIssuer(s *syntax.CreateTokenIssuer) error {
	name, err := authz.ParseIssuerName(s.Name.Name)
	if err != nil {
		return err
	}
	issClaim, err := authz.ParseIssuerClaim(s.Issuer)
	if err != nil {
		return err
	}
	ps, err := parseIssuerSettings(s.Settings, true)
	if err != nil {
		return err
	}
	e.sawCreateToken = true
	if _, exists := e.issuers[name.String()]; exists {
		if s.IfNotExists {
			return nil
		}
		return fmt.Errorf("the token issuer %q already exists", name.String())
	}
	roles, _ := ps.roles.Get()
	for _, role := range roles {
		if !e.hasRole(role) {
			return fmt.Errorf("the role %q does not exist", role.String())
		}
	}
	jwksURL, _ := ps.jwksURL.Get()
	aud, _ := ps.audience.Get()
	sub := applyOptionalIssuerUpdate(opt.None[authz.Subject](), ps.subject)
	rc := applyOptionalIssuerUpdate(opt.None[authz.ClaimKey](), ps.roleClaim)
	tt := applyOptionalIssuerUpdate(opt.None[catalog.IssuerTenantTypeName](), ps.tenantType)
	tc := applyOptionalIssuerUpdate(opt.None[authz.ClaimKey](), ps.tenantClaim)
	if tt.IsSome() != tc.IsSome() {
		return errors.New("tenant_type and tenant_claim must both be set or both be NULL")
	}
	var ten opt.Val[catalog.IssuerTenantSpec]
	if tn, ok := tt.Get(); ok {
		claim, _ := tc.Get()
		ten = opt.Some(catalog.IssuerTenantSpec{TypeName: tn, Claim: claim})
	}
	rec := catalog.TokenIssuerRecord{
		Name:       name,
		Issuer:     issClaim,
		JWKSURL:    jwksURL,
		Audience:   aud,
		Subject:    sub,
		Roles:      roles,
		RoleClaim:  rc,
		Tenant:     ten,
		Generation: authz.IssuerGeneration(1),
	}
	if err := e.checkIssuerExclusivity("", rec); err != nil {
		return err
	}
	seq := e.nextFreshID
	e.nextFreshID++
	id := freshToken(seq)
	if e.issuers == nil {
		e.issuers = map[string]authIssuerState{}
	}
	e.issuers[name.String()] = authIssuerState{id: id, rec: rec}
	e.putIssuerWrite(id, rec)
	return nil
}

func (e *authExpect) alterTokenIssuer(s *syntax.AlterTokenIssuer) error {
	name, err := authz.ParseIssuerName(s.Name.Name)
	if err != nil {
		return err
	}
	ps, err := parseIssuerSettings(s.Settings, false)
	if err != nil {
		return err
	}
	st, ok := e.issuers[name.String()]
	if !ok {
		return fmt.Errorf("the token issuer %q does not exist", name.String())
	}
	rec := st.rec
	if u, has := ps.jwksURL.Get(); has {
		rec.JWKSURL = u
	}
	if aud, has := ps.audience.Get(); has {
		rec.Audience = aud
	}
	rec.Subject = applyOptionalIssuerUpdate(rec.Subject, ps.subject)
	if roles, has := ps.roles.Get(); has {
		for _, role := range roles {
			if !e.hasRole(role) {
				return fmt.Errorf("the role %q does not exist", role.String())
			}
		}
		rec.Roles = slices.Clone(roles)
	}
	rec.RoleClaim = applyOptionalIssuerUpdate(rec.RoleClaim, ps.roleClaim)
	var (
		curTT opt.Val[catalog.IssuerTenantTypeName]
		curTC opt.Val[authz.ClaimKey]
	)
	if ten, has := rec.Tenant.Get(); has {
		curTT = opt.Some(ten.TypeName)
		curTC = opt.Some(ten.Claim)
	}
	nextTT := applyOptionalIssuerUpdate(curTT, ps.tenantType)
	nextTC := applyOptionalIssuerUpdate(curTC, ps.tenantClaim)
	if nextTT.IsSome() != nextTC.IsSome() {
		return errors.New("tenant_type and tenant_claim must both be set or both be NULL")
	}
	if tn, has := nextTT.Get(); has {
		claim, _ := nextTC.Get()
		rec.Tenant = opt.Some(catalog.IssuerTenantSpec{TypeName: tn, Claim: claim})
	} else {
		rec.Tenant = opt.None[catalog.IssuerTenantSpec]()
	}
	if err := e.checkIssuerExclusivity(name.String(), rec); err != nil {
		return err
	}
	rec.Generation++
	e.issuers[name.String()] = authIssuerState{id: st.id, rec: rec}
	e.putIssuerWrite(st.id, rec)
	return nil
}

func (e *authExpect) dropTokenIssuer(s *syntax.DropTokenIssuer) error {
	name, err := authz.ParseIssuerName(s.Name.Name)
	if err != nil {
		return err
	}
	st, ok := e.issuers[name.String()]
	if !ok {
		if s.IfExists {
			return nil
		}
		return fmt.Errorf("the token issuer %q does not exist", name.String())
	}
	e.delIssuerWrite(st.id)
	delete(e.issuers, name.String())
	return nil
}

func sameIssuerRecord(got, want catalog.TokenIssuerRecord) bool {
	if got.Name != want.Name ||
		got.Issuer != want.Issuer ||
		got.JWKSURL != want.JWKSURL ||
		got.Audience != want.Audience ||
		got.RoleClaim != want.RoleClaim ||
		got.Tenant != want.Tenant ||
		got.Generation != want.Generation ||
		!slices.Equal(got.Roles, want.Roles) {
		return false
	}
	gotSub, gotHasSub := got.Subject.Get()
	wantSub, wantHasSub := want.Subject.Get()
	if gotHasSub != wantHasSub {
		return false
	}
	if gotHasSub && !gotSub.EqualString(wantSub.CatalogText()) {
		return false
	}
	return true
}

func (e *authExpect) checkIssuers(
	puts map[ids.ObjectID]catalog.TokenIssuerRecord,
	dels map[ids.ObjectID]bool,
	raw map[ids.ObjectID]AuthWrite,
	add func(invariant, format string, args ...any),
) {
	type freshSlot struct {
		seq uint64
		rec catalog.TokenIssuerRecord
	}
	freshByName := map[string]freshSlot{}
	expectedFreshDels := 0
	for _, seq := range slices.Sorted(maps.Keys(e.freshIssuerWrites)) {
		rec, isPut := e.freshIssuerWrites[seq].Get()
		if !isPut {
			expectedFreshDels++
			continue
		}
		freshByName[rec.Name.String()] = freshSlot{seq: seq, rec: rec}
	}

	freshIDOf := map[uint64]ids.ObjectID{}
	for _, id := range slices.Sorted(maps.Keys(puts)) {
		rec := puts[id]
		if wantOpt, inCommitted := e.committedIssuerWrites[id]; inCommitted {
			want, isPut := wantOpt.Get()
			if !isPut || !sameIssuerRecord(rec, want) {
				reportAuth(add, raw[id])
			}
			continue
		}
		if e.model != nil {
			if _, exists := e.model.issuers[id]; exists {
				reportAuth(add, raw[id])
				continue
			}
		}
		slot, ok := freshByName[rec.Name.String()]
		if !ok {
			reportAuth(add, raw[id])
			continue
		}
		if _, alreadyBound := freshIDOf[slot.seq]; alreadyBound {
			reportAuth(add, raw[id])
			continue
		}
		freshIDOf[slot.seq] = id
		if !sameIssuerRecord(rec, slot.rec) {
			reportAuth(add, raw[id])
		}
	}
	for _, id := range slices.Sorted(maps.Keys(e.committedIssuerWrites)) {
		if e.committedIssuerWrites[id].IsSome() {
			if _, ok := puts[id]; !ok {
				if _, badVal := raw[id]; !badVal || dels[id] {
					reportMissingAuth(add, false, "the auth token issuer %d", id)
				}
			}
			continue
		}
		if !dels[id] {
			reportMissingAuth(add, true, "the auth token issuer %d", id)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(freshByName)) {
		slot := freshByName[name]
		if _, ok := freshIDOf[slot.seq]; !ok {
			reportMissingAuth(add, false, "the auth token issuer %s", name)
		}
	}
	var freshDelIDs []ids.ObjectID
	for _, id := range slices.Sorted(maps.Keys(dels)) {
		if wantOpt, inCommitted := e.committedIssuerWrites[id]; inCommitted {
			if wantOpt.IsSome() {
				reportAuth(add, raw[id])
			}
			continue
		}
		if e.model != nil {
			if _, exists := e.model.issuers[id]; exists {
				reportAuth(add, raw[id])
				continue
			}
		}
		freshDelIDs = append(freshDelIDs, id)
	}
	if len(freshDelIDs) > expectedFreshDels {
		for _, id := range freshDelIDs[expectedFreshDels:] {
			reportAuth(add, raw[id])
		}
	} else if len(freshDelIDs) < expectedFreshDels {
		for range expectedFreshDels - len(freshDelIDs) {
			reportMissingAuth(add, true, "a created auth token issuer")
		}
	}
}
