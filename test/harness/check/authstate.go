package check

import (
	"bytes"
	"cmp"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/txmodel"
	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// authSnapshot holds the validated canonical auth catalog state decoded from
// 0x0d..0x11 records using sorted slices so check keeps no map fields.
type authSnapshot struct {
	roles      []string
	grants     []string
	userTokens []authUserToken
	issuers    []authIssuer
}

type authIssuer struct {
	name        string
	issuer      string
	jwksURL     string
	audience    string
	subject     opt.Val[string]
	roles       []string
	roleClaim   opt.Val[string]
	tenantType  opt.Val[string]
	tenantClaim opt.Val[string]
}

type authUserToken struct {
	name      string
	role      string
	digestHex string
	expiresAt opt.Val[time.Time]
}

// isBootstrapAdminAuth reports whether writes is the single bootstrap admin
// entry: one Token put for the reserved unscoped admin role and its matching
// TokenHash put, with no deletes or other auth records.
func isBootstrapAdminAuth(writes []txmodel.AuthWrite) bool {
	if len(writes) != 2 || writes[0].Deleted || writes[1].Deleted {
		return false
	}
	var (
		hasTok, hasHash bool
		tokID           ids.ObjectID
		tokRec          catalog.TokenRecord
		hashDigest      [32]byte
		hashRec         catalog.TokenHashRecord
	)
	for _, w := range writes {
		switch {
		case bytes.HasPrefix(w.Key, keys.Token.Tag()):
			if hasTok {
				return false
			}
			id, err := catalog.DecodeTokenKey(w.Key)
			if err != nil {
				return false
			}
			rec, err := catalog.DecodeTokenRecord(w.Value)
			if err != nil || !rec.Name.IsReservedAdmin() || rec.Role.String() != "admin" || rec.ExpiresAt.IsSome() {
				return false
			}
			tokID, tokRec, hasTok = id, rec, true
		case bytes.HasPrefix(w.Key, keys.TokenHash.Tag()):
			if hasHash {
				return false
			}
			dg, err := catalog.DecodeTokenHashKey(w.Key)
			if err != nil {
				return false
			}
			hr, err := catalog.DecodeTokenHashRecord(w.Value)
			if err != nil {
				return false
			}
			hashDigest, hashRec, hasHash = dg.Sum(), hr, true
		default:
			return false
		}
	}
	return hasTok && hasHash && hashRec.TokenID == tokID && hashDigest == tokRec.Digest.Sum()
}

func optTimeEqual(a, b opt.Val[time.Time]) bool {
	ta, okA := a.Get()
	tb, okB := b.Get()
	return okA == okB && (!okA || ta.Equal(tb))
}

type grantObjectKey struct {
	kind   catalog.GrantTargetKind
	schema string
	object string
}

type authDescriptorInfo struct {
	kind     catalog.ObjectKind
	isTenant bool
}

func isAuthKey(key []byte) bool { return checkcore.IsAuthKey(key) }

// decodeAuthState validates every 0x0d..0x11 record in m and verifies the exact
// 0x0f <-> 0x11 bijection across all tokens (including reserved admin) before
// stripping the reserved bootstrap admin token for cross-run comparison.
func decodeAuthState(m history.Model, violate func(string, ...any) history.Violation) (authSnapshot, []history.Violation) {
	var vs []history.Violation
	add := func(format string, args ...any) {
		vs = append(vs, violate(format, args...))
	}

	descriptors := map[catalog.ObjectID]authDescriptorInfo{}
	namespaces := map[catalog.ObjectID]string{}
	nsByName := map[string]catalog.ObjectID{}
	objects := map[grantObjectKey]catalog.ObjectID{}

	sortedKeys := slices.Sorted(maps.Keys(m.Tables))
	for _, key := range sortedKeys {
		kb, raw := []byte(key), []byte(m.Tables[key])
		switch {
		case bytes.HasPrefix(kb, keys.Descriptor.Tag()):
			id, err := catalog.DecodeDescriptorKey(kb)
			if err != nil {
				continue
			}
			d, err := catalog.DecodeDescriptor(id, raw)
			if err != nil {
				continue
			}
			switch d := d.(type) {
			case *catalog.Namespace:
				descriptors[id] = authDescriptorInfo{kind: catalog.KindNamespace}
			case *catalog.NominalType:
				descriptors[id] = authDescriptorInfo{kind: catalog.KindType, isTenant: d.IsTenant}
			case *catalog.Table:
				descriptors[id] = authDescriptorInfo{kind: catalog.KindTable}
			case *catalog.Stream:
				descriptors[id] = authDescriptorInfo{kind: catalog.KindStream}
			case *catalog.Queue:
				descriptors[id] = authDescriptorInfo{kind: catalog.KindQueue}
			case *catalog.Consumer:
				descriptors[id] = authDescriptorInfo{kind: catalog.KindConsumer}
			case *catalog.Schedule:
				descriptors[id] = authDescriptorInfo{kind: catalog.KindSchedule}
			case *catalog.Event:
				descriptors[id] = authDescriptorInfo{kind: catalog.KindEvent}
			}
		case bytes.HasPrefix(kb, keys.Name.Tag()):
			ns, name, err := catalog.DecodeNameKey(kb)
			if err != nil {
				continue
			}
			target, err := catalog.DecodeNameTarget(raw)
			if err != nil {
				continue
			}
			if ns == catalog.NoNamespace && target.Kind == catalog.KindNamespace {
				namespaces[target.ID] = name
				nsByName[name] = target.ID
			}
		}
	}
	for _, key := range sortedKeys {
		kb, raw := []byte(key), []byte(m.Tables[key])
		if !bytes.HasPrefix(kb, keys.Name.Tag()) {
			continue
		}
		ns, name, err := catalog.DecodeNameKey(kb)
		if err != nil || ns == catalog.NoNamespace {
			continue
		}
		schemaName, ok := namespaces[ns]
		if !ok {
			continue
		}
		target, err := catalog.DecodeNameTarget(raw)
		if err != nil {
			continue
		}
		if gk, ok := catalog.GrantTargetKindOf(target.Kind); ok && gk != catalog.GrantTargetSchema {
			objects[grantObjectKey{kind: gk, schema: schemaName, object: name}] = target.ID
		}
	}

	var (
		snap          authSnapshot
		tokensByID    = map[ids.ObjectID]catalog.TokenRecord{}
		tokenIDsByNm  = map[string]ids.ObjectID{}
		tokenIDsByDg  = map[[32]byte]ids.ObjectID{}
		hashToID      = map[[32]byte]ids.ObjectID{}
		hashIDToDg    = map[ids.ObjectID][32]byte{}
		issuersByID   = map[ids.ObjectID]catalog.TokenIssuerRecord{}
		issuerIDsByNm = map[string]ids.ObjectID{}
		roleNames     = map[string]bool{}
		roleIDs       = map[ids.ObjectID]string{}
		adminID       ids.ObjectID
		hasAdmin      bool
	)

	for _, key := range sortedKeys {
		kb, raw := []byte(key), []byte(m.Tables[key])
		switch {
		case bytes.HasPrefix(kb, keys.Role.Tag()):
			keyRole, err := catalog.DecodeRoleKey(kb)
			if err != nil {
				add("the role key %x does not decode: %v", kb, err)
				continue
			}
			rec, err := catalog.DecodeRoleRecord(raw)
			if err != nil {
				add("the role record for %q does not decode: %v", keyRole.String(), err)
				continue
			}
			if rec.Name != keyRole {
				add("the role key %q holds a record for role %q", keyRole.String(), rec.Name.String())
				continue
			}
			if rid, ok := rec.RoleID.Get(); ok {
				if prev, dup := roleIDs[rid]; dup {
					add("the role %q shares role_id %d with role %q", rec.Name.String(), rid, prev)
					continue
				}
				roleIDs[rid] = rec.Name.String()
			}
			roleNames[rec.Name.String()] = true
			snap.roles = append(snap.roles, formatRoleRecord(rec))

		case bytes.HasPrefix(kb, keys.Grant.Tag()):
			keyGrant, err := catalog.DecodeGrantKey(kb)
			if err != nil {
				add("the grant key %x does not decode: %v", kb, err)
				continue
			}
			rec, err := catalog.DecodeGrantRecord(raw)
			if err != nil {
				add("the grant record at key %x does not decode: %v", kb, err)
				continue
			}
			if keyGrant.Role != rec.Role || keyGrant.Privilege != rec.Privilege ||
				keyGrant.Target.Kind() != rec.Target.Kind() || keyGrant.Target.Locator() != rec.Target.Locator() {
				add("the grant key %q/%s/%s does not match its value %q/%s/%s",
					keyGrant.Role.String(), keyGrant.Target.Kind(), keyGrant.Target.Locator(),
					rec.Role.String(), rec.Target.Kind(), rec.Target.Locator())
				continue
			}
			if msg := checkGrantTargetCatalog(rec.Target, descriptors, nsByName, objects); msg != "" {
				add("the grant for role %q on %s %q %s", rec.Role.String(), rec.Target.Kind(), rec.Target.Locator(), msg)
			}
			snap.grants = append(snap.grants, formatGrantRecord(rec))

		case bytes.HasPrefix(kb, keys.Token.Tag()):
			id, err := catalog.DecodeTokenKey(kb)
			if err != nil {
				add("the token key %x does not decode: %v", kb, err)
				continue
			}
			rec, err := catalog.DecodeTokenRecord(raw)
			if err != nil {
				add("the token record for object %d does not decode: %v", id, err)
				continue
			}
			name := rec.Name.String()
			if prev, dup := tokenIDsByNm[name]; dup {
				add("the token name %q appears on both object %d and object %d", name, prev, id)
				continue
			}
			tokenIDsByNm[name] = id
			sum := rec.Digest.Sum()
			if prev, dup := tokenIDsByDg[sum]; dup {
				add("the token %q (object %d) shares a digest with object %d", name, id, prev)
				continue
			}
			tokenIDsByDg[sum] = id
			if rec.Name.IsReservedAdmin() {
				if hasAdmin {
					add("the reserved admin token appears on both object %d and object %d", adminID, id)
					continue
				}
				if rec.Role.String() != "admin" {
					add("the reserved admin token (object %d) has role %q, want %q", id, rec.Role.String(), "admin")
					continue
				}
				adminID = id
				hasAdmin = true
			}
			tokensByID[id] = rec

		case bytes.HasPrefix(kb, keys.Issuer.Tag()):
			id, err := catalog.DecodeIssuerKey(kb)
			if err != nil {
				add("the issuer key %x does not decode: %v", kb, err)
				continue
			}
			rec, err := catalog.DecodeTokenIssuerRecord(raw)
			if err != nil {
				add("the issuer record for object %d does not decode: %v", id, err)
				continue
			}
			name := rec.Name.String()
			if prev, dup := issuerIDsByNm[name]; dup {
				add("the token issuer name %q appears on both object %d and object %d", name, prev, id)
				continue
			}
			issuerIDsByNm[name] = id
			issuersByID[id] = rec

		case bytes.HasPrefix(kb, keys.TokenHash.Tag()):
			digest, err := catalog.DecodeTokenHashKey(kb)
			if err != nil {
				add("the token_hash key %x does not decode: %v", kb, err)
				continue
			}
			rec, err := catalog.DecodeTokenHashRecord(raw)
			if err != nil {
				add("the token_hash record at key %x does not decode: %v", kb, err)
				continue
			}
			sum := digest.Sum()
			if _, dup := hashIDToDg[rec.TokenID]; dup {
				add("more than one token_hash record points to token object %d", rec.TokenID)
				continue
			}
			hashToID[sum] = rec.TokenID
			hashIDToDg[rec.TokenID] = sum
		}
	}

	// Verify exact 0x0f <-> 0x11 bijection across every token (including the
	// reserved bootstrap admin token) before stripping bootstrap admin.
	for _, id := range slices.Sorted(maps.Keys(tokensByID)) {
		rec := tokensByID[id]
		sum := rec.Digest.Sum()
		gotID, ok := hashToID[sum]
		switch {
		case !ok:
			add("the token %q (object %d) has no matching token_hash record", rec.Name.String(), id)
		case gotID != id:
			add("the token_hash record for token %q (object %d) points to object %d", rec.Name.String(), id, gotID)
		}
	}
	for _, sum := range slices.SortedFunc(maps.Keys(hashToID), func(a, b [32]byte) int { return bytes.Compare(a[:], b[:]) }) {
		tid := hashToID[sum]
		rec, ok := tokensByID[tid]
		switch {
		case !ok:
			add("a token_hash record points to missing token object %d", tid)
		case rec.Digest.Sum() != sum:
			add("a token_hash record points to token %q (object %d) with a different digest", rec.Name.String(), tid)
		}
	}

	// Verify 0x10 issuer invariants: count limit, (issuer, audience) subject
	// exclusivity, role existence, and tenant_type referential integrity.
	if len(issuersByID) > catalog.MaxTokenIssuers {
		add("the state has %d token issuers, more than the limit of %d", len(issuersByID), catalog.MaxTokenIssuers)
	}
	issuerIDs := slices.Sorted(maps.Keys(issuersByID))
	type issAudKey struct {
		issuer   string
		audience string
	}
	unpinnedByIA := map[issAudKey]ids.ObjectID{}
	pinnedByIA := map[issAudKey]map[string]ids.ObjectID{}
	for _, id := range issuerIDs {
		rec := issuersByID[id]
		name := rec.Name.String()
		ia := issAudKey{issuer: rec.Issuer.String(), audience: rec.Audience.String()}
		if sub, pinned := rec.Subject.Get(); pinned {
			if prev, conflict := unpinnedByIA[ia]; conflict {
				add("the pinned token issuer %q (object %d) shares (issuer, audience) with unpinned issuer object %d", name, id, prev)
			}
			subText := sub.CatalogText()
			if pinnedByIA[ia] == nil {
				pinnedByIA[ia] = map[string]ids.ObjectID{}
			}
			if prev, dup := pinnedByIA[ia][subText]; dup {
				add("the token issuer %q (object %d) shares (issuer, audience, subject) with issuer object %d", name, id, prev)
			} else {
				pinnedByIA[ia][subText] = id
			}
		} else {
			if prev, dup := unpinnedByIA[ia]; dup {
				add("the unpinned token issuer %q (object %d) shares (issuer, audience) with unpinned issuer object %d", name, id, prev)
			} else {
				unpinnedByIA[ia] = id
			}
			if len(pinnedByIA[ia]) > 0 {
				add("the unpinned token issuer %q (object %d) shares (issuer, audience) with a pinned issuer", name, id)
			}
		}
		for _, rn := range rec.Roles {
			if !rn.IsBuiltin() && !roleNames[rn.String()] {
				add("the token issuer %q (object %d) references missing role %q", name, id, rn.String())
			}
		}
		if ten, ok := rec.Tenant.Get(); ok {
			qn := ten.TypeName.QualifiedName()
			objID, found := objects[grantObjectKey{
				kind:   catalog.GrantTargetTenantType,
				schema: ten.TypeName.Schema.String(),
				object: ten.TypeName.Type.String(),
			}]
			switch {
			case !found:
				add("the token issuer %q (object %d) references missing tenant type %q", name, id, qn)
			default:
				info, hasDesc := descriptors[objID]
				if !hasDesc {
					add("the token issuer %q (object %d) references tenant type %q (object %d), which has no descriptor", name, id, qn, objID)
				} else if info.kind != catalog.KindType || !info.isTenant {
					add("the token issuer %q (object %d) references %q (object %d), which is not a tenant type", name, id, qn, objID)
				}
			}
		}
		var subOpt, rcOpt, ttOpt, tcOpt opt.Val[string]
		if sub, ok := rec.Subject.Get(); ok {
			subOpt = opt.Some(sub.CatalogText())
		}
		if rc, ok := rec.RoleClaim.Get(); ok {
			rcOpt = opt.Some(rc.String())
		}
		if ten, ok := rec.Tenant.Get(); ok {
			ttOpt = opt.Some(ten.TypeName.QualifiedName())
			tcOpt = opt.Some(ten.Claim.String())
		}
		roles := make([]string, len(rec.Roles))
		for i, rn := range rec.Roles {
			roles[i] = rn.String()
		}
		snap.issuers = append(snap.issuers, authIssuer{
			name:        name,
			issuer:      rec.Issuer.String(),
			jwksURL:     rec.JWKSURL.String(),
			audience:    rec.Audience.String(),
			subject:     subOpt,
			roles:       roles,
			roleClaim:   rcOpt,
			tenantType:  ttOpt,
			tenantClaim: tcOpt,
		})
	}

	for _, id := range slices.Sorted(maps.Keys(tokensByID)) {
		if hasAdmin && id == adminID {
			continue
		}
		rec := tokensByID[id]
		sum := rec.Digest.Sum()
		snap.userTokens = append(snap.userTokens, authUserToken{
			name:      rec.Name.String(),
			role:      rec.Role.String(),
			digestHex: hex.EncodeToString(sum[:]),
			expiresAt: rec.ExpiresAt,
		})
	}
	slices.Sort(snap.roles)
	slices.Sort(snap.grants)
	slices.SortFunc(snap.userTokens, func(a, b authUserToken) int {
		return cmp.Compare(a.name, b.name)
	})
	slices.SortFunc(snap.issuers, func(a, b authIssuer) int {
		return cmp.Compare(a.name, b.name)
	})
	return snap, vs
}

func formatRoleRecord(rec catalog.RoleRecord) string {
	members := make([]string, len(rec.MemberOf))
	for i, m := range rec.MemberOf {
		members[i] = m.String()
	}
	return fmt.Sprintf("%s|builtin=%t|member_of=%s", rec.Name.String(), rec.BuiltIn, strings.Join(members, ","))
}

func formatGrantRecord(rec catalog.GrantRecord) string {
	priv, ok := catalog.PrivilegeName(rec.Privilege)
	if !ok {
		priv = fmt.Sprintf("priv(%d)", uint8(rec.Privilege))
	}
	return fmt.Sprintf("%s|%s|%s|%s", rec.Role.String(), priv, rec.Target.Kind(), rec.Target.Locator())
}

func checkGrantTargetCatalog(
	target catalog.GrantTarget,
	descriptors map[catalog.ObjectID]authDescriptorInfo,
	nsByName map[string]catalog.ObjectID,
	objects map[grantObjectKey]catalog.ObjectID,
) string {
	checkObj := func(kind catalog.GrantTargetKind, wantKind catalog.ObjectKind, requireTenant bool) func(s, o types.ValidName) string {
		return func(s, o types.ValidName) string {
			if s.String() == catalog.SystemName {
				return ""
			}
			id, ok := objects[grantObjectKey{kind: kind, schema: s.String(), object: o.String()}]
			if !ok {
				return "does not resolve in the catalog"
			}
			info, ok := descriptors[id]
			if !ok {
				return fmt.Sprintf("resolves to object %d, which has no descriptor", id)
			}
			if info.kind != wantKind {
				return fmt.Sprintf("resolves to object %d of kind %d, want %d", id, info.kind, wantKind)
			}
			if requireTenant && !info.isTenant {
				return fmt.Sprintf("resolves to nominal type %d, which is not a tenant type", id)
			}
			return ""
		}
	}
	return target.Match(catalog.GrantTargetCases[string]{
		Instance: func() string { return "" },
		Schema: func(s types.ValidName) string {
			if s.String() == catalog.SystemName {
				return ""
			}
			id, ok := nsByName[s.String()]
			if !ok {
				return "does not resolve in the catalog"
			}
			info, ok := descriptors[id]
			if !ok || info.kind != catalog.KindNamespace {
				return fmt.Sprintf("resolves to object %d without a namespace descriptor", id)
			}
			return ""
		},
		TenantType: checkObj(catalog.GrantTargetTenantType, catalog.KindType, true),
		Table:      checkObj(catalog.GrantTargetTable, catalog.KindTable, false),
		Stream:     checkObj(catalog.GrantTargetStream, catalog.KindStream, false),
		Queue:      checkObj(catalog.GrantTargetQueue, catalog.KindQueue, false),
		Consumer:   checkObj(catalog.GrantTargetConsumer, catalog.KindConsumer, false),
		Schedule:   checkObj(catalog.GrantTargetSchedule, catalog.KindSchedule, false),
		Event:      checkObj(catalog.GrantTargetEvent, catalog.KindEvent, false),
	})
}

func compareAuthSnapshots(a, b authSnapshot) []history.Violation {
	var vs []history.Violation
	if !slices.Equal(a.roles, b.roles) {
		vs = append(vs, SerialViolation("the roles differ between the state of the run and the state after the serial run: %s", describeRowDiff("the run", a.roles, "the serial run", b.roles)))
	}
	if !slices.Equal(a.grants, b.grants) {
		vs = append(vs, SerialViolation("the grants differ between the state of the run and the state after the serial run: %s", describeRowDiff("the run", a.grants, "the serial run", b.grants)))
	}
	byNameA := make(map[string]authUserToken, len(a.userTokens))
	for _, tok := range a.userTokens {
		byNameA[tok.name] = tok
	}
	byNameB := make(map[string]authUserToken, len(b.userTokens))
	for _, tok := range b.userTokens {
		byNameB[tok.name] = tok
	}
	for _, name := range unionKeys(byNameA, byNameB) {
		ta, inA := byNameA[name]
		tb, inB := byNameB[name]
		switch {
		case !inB:
			vs = append(vs, SerialViolation("the state of the run has user token %q, and the state after the serial run does not", name))
		case !inA:
			vs = append(vs, SerialViolation("the state after the serial run has user token %q, and the state of the run does not", name))
		case ta.role != tb.role:
			vs = append(vs, SerialViolation("the user token %q has role %q in the state of the run, and %q in the state after the serial run", name, ta.role, tb.role))
		case ta.digestHex != tb.digestHex:
			vs = append(vs, SerialViolation("the user token %q has a different digest in the state of the run than in the state after the serial run", name))
		case !optTimeEqual(ta.expiresAt, tb.expiresAt):
			vs = append(vs, SerialViolation("the user token %q has a different expires_at in the state of the run than in the state after the serial run", name))
		}
	}
	issByNameA := make(map[string]authIssuer, len(a.issuers))
	for _, iss := range a.issuers {
		issByNameA[iss.name] = iss
	}
	issByNameB := make(map[string]authIssuer, len(b.issuers))
	for _, iss := range b.issuers {
		issByNameB[iss.name] = iss
	}
	for _, name := range unionKeys(issByNameA, issByNameB) {
		ia, inA := issByNameA[name]
		ib, inB := issByNameB[name]
		switch {
		case !inB:
			vs = append(vs, SerialViolation("the state of the run has token issuer %q, and the state after the serial run does not", name))
		case !inA:
			vs = append(vs, SerialViolation("the state after the serial run has token issuer %q, and the state of the run does not", name))
		case ia.issuer != ib.issuer:
			vs = append(vs, SerialViolation("the token issuer %q has issuer %q in the state of the run, and %q in the state after the serial run", name, ia.issuer, ib.issuer))
		case ia.jwksURL != ib.jwksURL:
			vs = append(vs, SerialViolation("the token issuer %q has jwks_url %q in the state of the run, and %q in the state after the serial run", name, ia.jwksURL, ib.jwksURL))
		case ia.audience != ib.audience:
			vs = append(vs, SerialViolation("the token issuer %q has audience %q in the state of the run, and %q in the state after the serial run", name, ia.audience, ib.audience))
		case ia.subject != ib.subject:
			vs = append(vs, SerialViolation("the token issuer %q has a different subject in the state of the run than in the state after the serial run", name))
		case !slices.Equal(ia.roles, ib.roles):
			vs = append(vs, SerialViolation("the token issuer %q has roles %v in the state of the run, and %v in the state after the serial run", name, ia.roles, ib.roles))
		case ia.roleClaim != ib.roleClaim:
			vs = append(vs, SerialViolation("the token issuer %q has role_claim %s in the state of the run, and %s in the state after the serial run", name, formatOptName(ia.roleClaim), formatOptName(ib.roleClaim)))
		case ia.tenantType != ib.tenantType:
			vs = append(vs, SerialViolation("the token issuer %q has tenant_type %s in the state of the run, and %s in the state after the serial run", name, formatOptName(ia.tenantType), formatOptName(ib.tenantType)))
		case ia.tenantClaim != ib.tenantClaim:
			vs = append(vs, SerialViolation("the token issuer %q has tenant_claim %s in the state of the run, and %s in the state after the serial run", name, formatOptName(ia.tenantClaim), formatOptName(ib.tenantClaim)))
		}
	}
	return vs
}
