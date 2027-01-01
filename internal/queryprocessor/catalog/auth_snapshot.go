package catalog

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// EventPrivilegeTarget validates schema and object names and returns the
// corresponding authz.PrivilegeTarget for a Consumer, Queue, Schedule, or
// Stream.
func EventPrivilegeTarget(kind ObjectKind, schema, object string) (authz.PrivilegeTarget, error) {
	sn, err := types.ParseName("schema", schema)
	if err != nil {
		return authz.PrivilegeTarget{}, err
	}
	on, err := types.ParseName("object", object)
	if err != nil {
		return authz.PrivilegeTarget{}, err
	}
	switch kind {
	case KindConsumer:
		return authz.ConsumerTarget(sn, on), nil
	case KindQueue:
		return authz.QueueTarget(sn, on), nil
	case KindSchedule:
		return authz.ScheduleTarget(sn, on), nil
	case KindStream:
		return authz.StreamTarget(sn, on), nil
	case KindNamespace, KindTable, KindType, KindEvent:
		return authz.PrivilegeTarget{}, fmt.Errorf("unexpected event target kind %d", kind)
	default:
		return authz.PrivilegeTarget{}, fmt.Errorf("unexpected event target kind %d", kind)
	}
}

// LoadRoles returns all roles (built-in roles plus stored 0x0d records) keyed
// by role name.
func LoadRoles(scan Scan) (map[authz.RoleName]RoleRecord, error) {
	roles := make(map[authz.RoleName]RoleRecord, len(BuiltinRoles()))
	for _, r := range BuiltinRoles() {
		roles[r] = RoleRecord{Name: r, BuiltIn: true}
	}
	span := RoleSpan()
	err := scan(span.Start, span.End, func(key, value []byte) error {
		keyRole, err := DecodeRoleKey(key)
		if err != nil {
			return err
		}
		rec, err := DecodeRoleRecord(value)
		if err != nil {
			return err
		}
		if rec.Name != keyRole {
			return fmt.Errorf("role key %q holds record for role %q", keyRole, rec.Name)
		}
		roles[rec.Name] = rec
		return nil
	})
	if err != nil {
		return nil, err
	}
	return roles, nil
}

// SortedRoles returns all roles in sorted name order.
func SortedRoles(roles map[authz.RoleName]RoleRecord) []RoleRecord {
	names := slices.SortedFunc(maps.Keys(roles), func(a, b authz.RoleName) int {
		return cmp.Compare(a.String(), b.String())
	})
	out := make([]RoleRecord, len(names))
	for i, n := range names {
		out[i] = roles[n]
	}
	return out
}

// ExpandRoleClosure returns the sorted deduplicated closure of direct roles
// existing in roles (or built-in roles). Cycles terminate safely via visited.
func ExpandRoleClosure(roles map[authz.RoleName]RoleRecord, direct []authz.RoleName) []authz.RoleName {
	seen := make(map[authz.RoleName]struct{}, len(direct))
	stack := make([]authz.RoleName, 0, len(direct))
	for _, r := range direct {
		if _, exists := roles[r]; !exists && !r.IsBuiltin() {
			continue
		}
		if _, ok := seen[r]; ok {
			continue
		}
		seen[r] = struct{}{}
		stack = append(stack, r)
	}
	for len(stack) > 0 {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		rec, ok := roles[cur]
		if !ok {
			continue
		}
		for _, parent := range rec.MemberOf {
			if _, exists := roles[parent]; !exists && !parent.IsBuiltin() {
				continue
			}
			if _, dup := seen[parent]; dup {
				continue
			}
			seen[parent] = struct{}{}
			stack = append(stack, parent)
		}
	}
	return slices.SortedFunc(maps.Keys(seen), func(a, b authz.RoleName) int {
		return cmp.Compare(a.String(), b.String())
	})
}

// RoleGraphMaxDepth returns the maximum number of roles along any inheritance
// chain in roles (a standalone role has depth 1; an empty map has depth 0). It
// returns ok=false when any cycle exists.
func RoleGraphMaxDepth(roles map[authz.RoleName]RoleRecord) (depth int, ok bool) {
	// 0=unvisited, 1=visiting, 2=visited
	state := make(map[authz.RoleName]uint8, len(roles))
	memo := make(map[authz.RoleName]int, len(roles))
	var visit func(r authz.RoleName) (int, bool)
	visit = func(r authz.RoleName) (int, bool) {
		switch state[r] {
		case 1:
			return 0, false
		case 2:
			return memo[r], true
		}
		state[r] = 1
		rec, exists := roles[r]
		maxD := 1
		if exists {
			for _, parent := range rec.MemberOf {
				pd, valid := visit(parent)
				if !valid {
					return 0, false
				}
				maxD = max(maxD, pd+1)
			}
		}
		state[r] = 2
		memo[r] = maxD
		return maxD, true
	}
	maxAll := 0
	for name := range roles {
		d, valid := visit(name)
		if !valid {
			return 0, false
		}
		maxAll = max(maxAll, d)
	}
	return maxAll, true
}

type grantLookupKey struct {
	role   authz.RoleName
	priv   authz.Privilege
	target GrantTarget
}

type grantTenantName struct {
	schema types.ValidName
	object types.ValidName
}

func targetKindOf(k ObjectKind) (authz.TargetKind, bool) {
	switch k {
	case KindTable:
		return authz.TargetKindTable, true
	case KindStream:
		return authz.TargetKindStream, true
	case KindQueue:
		return authz.TargetKindQueue, true
	case KindConsumer:
		return authz.TargetKindConsumer, true
	case KindSchedule:
		return authz.TargetKindSchedule, true
	case KindEvent:
		return authz.TargetKindEvent, true
	case KindNamespace, KindType:
		return authz.TargetKindUnspecified, false
	}
	return authz.TargetKindUnspecified, false
}

// AuthSnapshot is an immutable point-in-time auth catalog snapshot loaded from
// keys 0x0d..0x11 and the namespace name index (0x09). It implements
// authz.Snapshot on value receivers.
type AuthSnapshot struct {
	authEnabled      bool
	roles            map[authz.RoleName]RoleRecord
	grants           map[grantLookupKey]struct{}
	tokensByID       map[ids.ObjectID]authz.TokenEntry
	tokenIDByHash    map[authz.TokenDigest]ids.ObjectID
	issuersByID      map[ids.ObjectID]authz.IssuerEntry
	issuersByClaim   map[string][]authz.IssuerEntry
	issuers          []authz.IssuerEntry
	tenantTypeNames  map[ids.TenantTypeID]grantTenantName
	schemaNames      map[ids.ObjectID]types.ValidName
	objectIdentities map[ids.ObjectID]authz.CatalogObjectIdentity
}

// WithAuthEnabled returns a shallow copy of s whose AuthEnabled reports enabled.
func (s AuthSnapshot) WithAuthEnabled(enabled bool) AuthSnapshot {
	s.authEnabled = enabled
	return s
}

// LoadAuthSnapshot scans keys 0x0d through 0x11 and the name index (0x09) to
// build an immutable AuthSnapshot.
func LoadAuthSnapshot(scan Scan) (AuthSnapshot, error) {
	roles, err := LoadRoles(scan)
	if err != nil {
		return AuthSnapshot{}, err
	}
	grants := map[grantLookupKey]struct{}{}
	hasTenantTypeGrant := false
	gspan := GrantSpan()
	if err := scan(gspan.Start, gspan.End, func(key, value []byte) error {
		keyGrant, err := DecodeGrantKey(key)
		if err != nil {
			return err
		}
		rec, err := DecodeGrantRecord(value)
		if err != nil {
			return err
		}
		if rec != keyGrant {
			return errors.New("grant key disagrees with grant record value")
		}
		if rec.Target.Kind() == GrantTargetTenantType {
			hasTenantTypeGrant = true
		}
		grants[grantLookupKey{
			role:   rec.Role,
			priv:   rec.Privilege,
			target: rec.Target,
		}] = struct{}{}
		return nil
	}); err != nil {
		return AuthSnapshot{}, err
	}

	tokensByID := map[ids.ObjectID]authz.TokenEntry{}
	tspan := TokenSpan()
	if err := scan(tspan.Start, tspan.End, func(key, value []byte) error {
		id, err := DecodeTokenKey(key)
		if err != nil {
			return err
		}
		rec, err := DecodeTokenRecord(value)
		if err != nil {
			return err
		}
		tokensByID[id] = authz.TokenEntry{
			ID:         id,
			Name:       rec.Name,
			Role:       rec.Role,
			Digest:     rec.Digest,
			Generation: rec.Generation,
			CreatedAt:  rec.CreatedAt,
			ExpiresAt:  rec.ExpiresAt,
			LastUsedAt: opt.None[time.Time](),
		}
		return nil
	}); err != nil {
		return AuthSnapshot{}, err
	}

	tokenIDByHash := map[authz.TokenDigest]ids.ObjectID{}
	hspan := TokenHashSpan()
	if err := scan(hspan.Start, hspan.End, func(key, value []byte) error {
		digest, err := DecodeTokenHashKey(key)
		if err != nil {
			return err
		}
		rec, err := DecodeTokenHashRecord(value)
		if err != nil {
			return err
		}
		if _, ok := tokensByID[rec.TokenID]; !ok {
			return fmt.Errorf("token_hash references missing token ID %d", rec.TokenID)
		}
		tokenIDByHash[digest] = rec.TokenID
		return nil
	}); err != nil {
		return AuthSnapshot{}, err
	}

	type rawIssuer struct {
		id  ids.ObjectID
		rec TokenIssuerRecord
	}
	var rawIssuers []rawIssuer
	hasTenantTypeIssuer := false
	ispan := IssuerSpan()
	if err := scan(ispan.Start, ispan.End, func(key, value []byte) error {
		id, err := DecodeIssuerKey(key)
		if err != nil {
			return err
		}
		rec, err := DecodeTokenIssuerRecord(value)
		if err != nil {
			return err
		}
		if rec.Tenant.IsSome() {
			hasTenantTypeIssuer = true
		}
		rawIssuers = append(rawIssuers, rawIssuer{id: id, rec: rec})
		return nil
	}); err != nil {
		return AuthSnapshot{}, err
	}

	var (
		tenantNames  map[ids.TenantTypeID]grantTenantName
		tenantByName map[grantTenantName]ids.TenantTypeID
		baseKinds    map[ids.TenantTypeID]types.Kind
		wanted       map[ObjectID]bool
	)
	if hasTenantTypeGrant || hasTenantTypeIssuer {
		wanted = map[ObjectID]bool{}
		if hasTenantTypeIssuer {
			baseKinds = map[ids.TenantTypeID]types.Kind{}
			dspan := keyspace.DescriptorSpan()
			if err := scan(dspan.Start, dspan.End, func(key, value []byte) error {
				isTenant, err := IsTenantTypeDescriptor(value)
				if err != nil || !isTenant {
					return err
				}
				id, err := DecodeDescriptorKey(key)
				if err != nil {
					return err
				}
				desc, err := DecodeDescriptor(id, value)
				if err != nil {
					return err
				}
				nt, ok := desc.(*NominalType)
				if !ok || !nt.IsTenant {
					return fmt.Errorf("descriptor %d flagged as tenant type is %T", id, desc)
				}
				wanted[id] = true
				baseKinds[ids.TenantTypeID(id)] = nt.Base.Kind()
				return nil
			}); err != nil {
				return AuthSnapshot{}, err
			}
		} else {
			typeIDs, err := scan.TenantTypeIDs()
			if err != nil {
				return AuthSnapshot{}, err
			}
			for _, id := range typeIDs {
				wanted[id] = true
			}
		}
		tenantNames = make(map[ids.TenantTypeID]grantTenantName, len(wanted))
		if hasTenantTypeIssuer {
			tenantByName = make(map[grantTenantName]ids.TenantTypeID, len(wanted))
		}
	}
	schemaNames := map[ids.ObjectID]types.ValidName{}
	objectIdentities := map[ids.ObjectID]authz.CatalogObjectIdentity{}
	if err := scan.Names(NoNamespace, func(ns string, target NameTarget) error {
		if target.Kind != KindNamespace {
			return nil
		}
		sn, err := types.ParseName("schema", ns)
		if err != nil {
			return err
		}
		schemaNames[target.ID] = sn
		return scan.Names(target.ID, func(name string, t NameTarget) error {
			if t.Kind == KindType {
				if wanted[t.ID] {
					on, err := types.ParseName("object", name)
					if err != nil {
						return err
					}
					gn := grantTenantName{schema: sn, object: on}
					ttID := ids.TenantTypeID(t.ID)
					tenantNames[ttID] = gn
					if hasTenantTypeIssuer {
						tenantByName[gn] = ttID
					}
				}
				return nil
			}
			tk, ok := targetKindOf(t.Kind)
			if !ok {
				return nil
			}
			on, err := types.ParseName("object", name)
			if err != nil {
				return err
			}
			objectIdentities[t.ID] = authz.CatalogObjectIdentity{
				SchemaID: target.ID,
				Schema:   sn,
				Name:     on,
				Kind:     tk,
			}
			return nil
		})
	}); err != nil {
		return AuthSnapshot{}, err
	}

	slices.SortFunc(rawIssuers, func(a, b rawIssuer) int {
		return cmp.Compare(a.id, b.id)
	})
	var (
		issuersByID    map[ids.ObjectID]authz.IssuerEntry
		issuersByClaim map[string][]authz.IssuerEntry
		issuers        []authz.IssuerEntry
	)
	if len(rawIssuers) > 0 {
		issuersByID = make(map[ids.ObjectID]authz.IssuerEntry, len(rawIssuers))
		issuersByClaim = make(map[string][]authz.IssuerEntry)
		issuers = make([]authz.IssuerEntry, 0, len(rawIssuers))
		for _, ir := range rawIssuers {
			var binding opt.Val[authz.IssuerTenantBinding]
			if ten, ok := ir.rec.Tenant.Get(); ok {
				gn := grantTenantName{schema: ten.TypeName.Schema, object: ten.TypeName.Type}
				ttID, found := tenantByName[gn]
				if !found {
					return AuthSnapshot{}, fmt.Errorf("token issuer %q references missing tenant type %s", ir.rec.Name, ten.TypeName.QualifiedName())
				}
				binding = opt.Some(authz.IssuerTenantBinding{
					TypeID:   ttID,
					TypeName: ten.TypeName.QualifiedName(),
					BaseKind: baseKinds[ttID],
					Claim:    ten.Claim,
				})
			}
			entry := authz.IssuerEntry{
				ID:            ir.id,
				Name:          ir.rec.Name,
				Issuer:        ir.rec.Issuer,
				JWKSURL:       ir.rec.JWKSURL,
				Audience:      ir.rec.Audience,
				Subject:       ir.rec.Subject,
				Roles:         slices.Clone(ir.rec.Roles),
				RoleClaim:     ir.rec.RoleClaim,
				TenantBinding: binding,
				Generation:    ir.rec.Generation,
			}
			issuersByID[ir.id] = entry
			issuersByClaim[ir.rec.Issuer.String()] = append(issuersByClaim[ir.rec.Issuer.String()], entry)
			issuers = append(issuers, entry)
		}
	}

	return AuthSnapshot{
		roles:            roles,
		grants:           grants,
		tokensByID:       tokensByID,
		tokenIDByHash:    tokenIDByHash,
		issuersByID:      issuersByID,
		issuersByClaim:   issuersByClaim,
		issuers:          issuers,
		tenantTypeNames:  tenantNames,
		schemaNames:      schemaNames,
		objectIdentities: objectIdentities,
	}, nil
}

// AuthEnabled reports whether authentication is enabled on this snapshot.
func (s AuthSnapshot) AuthEnabled() bool { return s.authEnabled }

// LookupTokenByDigest looks up a static token by its SHA-256 digest.
func (s AuthSnapshot) LookupTokenByDigest(digest authz.TokenDigest) (authz.TokenEntry, bool) {
	id, ok := s.tokenIDByHash[digest]
	if !ok {
		return authz.TokenEntry{}, false
	}
	entry, ok := s.tokensByID[id]
	return entry, ok
}

// TokenByID looks up a static token by its catalog ids.ObjectID.
func (s AuthSnapshot) TokenByID(id ids.ObjectID) (authz.TokenEntry, bool) {
	entry, ok := s.tokensByID[id]
	return entry, ok
}

func cloneIssuerEntry(e authz.IssuerEntry) authz.IssuerEntry {
	e.Roles = slices.Clone(e.Roles)
	return e
}

func cloneIssuerEntries(src []authz.IssuerEntry) []authz.IssuerEntry {
	if len(src) == 0 {
		return nil
	}
	out := make([]authz.IssuerEntry, len(src))
	for i, e := range src {
		out[i] = cloneIssuerEntry(e)
	}
	return out
}

// IssuerByID looks up an external JWT token issuer by its catalog ids.ObjectID.
func (s AuthSnapshot) IssuerByID(id ids.ObjectID) (authz.IssuerEntry, bool) {
	entry, ok := s.issuersByID[id]
	if !ok {
		return authz.IssuerEntry{}, false
	}
	return cloneIssuerEntry(entry), true
}

// IssuersByClaim returns the external JWT token issuers matching iss, sorted
// by catalog ID.
func (s AuthSnapshot) IssuersByClaim(iss string) []authz.IssuerEntry {
	return cloneIssuerEntries(s.issuersByClaim[iss])
}

// Issuers returns all registered external JWT token issuers sorted by catalog
// ID.
func (s AuthSnapshot) Issuers() []authz.IssuerEntry {
	return cloneIssuerEntries(s.issuers)
}

// SchemaTargetByID returns the PrivilegeTarget for namespace id in this
// snapshot.
func (s AuthSnapshot) SchemaTargetByID(id ids.ObjectID) (authz.PrivilegeTarget, bool) {
	name, ok := s.schemaNames[id]
	if !ok {
		return authz.PrivilegeTarget{}, false
	}
	return authz.SchemaTarget(name), true
}

// ObjectIdentityByID returns the current schema, name, and kind of catalog
// object id in this snapshot.
func (s AuthSnapshot) ObjectIdentityByID(id ids.ObjectID) (authz.CatalogObjectIdentity, bool) {
	ident, ok := s.objectIdentities[id]
	return ident, ok
}

// ExpandRoles returns the sorted deduplicated effective role closure for direct.
func (s AuthSnapshot) ExpandRoles(direct []authz.RoleName) []authz.RoleName {
	return ExpandRoleClosure(s.roles, direct)
}

var systemSchemaName = func() types.ValidName {
	vn, err := types.ParseName("schema", SystemName)
	if err != nil {
		panic("catalog: invalid system schema name: " + err.Error()) // unreachable: SystemName is valid constant
	}
	return vn
}()

// HasPrivilege reports whether the pre-expanded roles hold req.
func (s AuthSnapshot) HasPrivilege(roles []authz.RoleName, req authz.RequiredPrivilege) bool {
	if !req.Privilege.Valid() || !req.Target.Valid() || len(roles) == 0 {
		return false
	}
	if slices.Contains(roles, authz.RoleAdmin()) {
		return true
	}
	if slices.Contains(roles, authz.RoleReadAll()) {
		if req.Privilege == authz.PrivSelect && req.Target.Match(authz.PrivilegeTargetCases[bool]{
			Instance:   func() bool { return false },
			Schema:     func(types.ValidName) bool { return false },
			TenantType: func(ids.TenantTypeID) bool { return false },
			Table:      func(schema, _ types.ValidName) bool { return schema != systemSchemaName },
			Stream:     func(types.ValidName, types.ValidName) bool { return true },
			Queue:      func(types.ValidName, types.ValidName) bool { return true },
			Consumer:   func(types.ValidName, types.ValidName) bool { return true },
			Schedule:   func(types.ValidName, types.ValidName) bool { return true },
			Event:      func(types.ValidName, types.ValidName) bool { return true },
			SystemView: func(types.ValidName) bool { return false },
		}) {
			return true
		}
		if req.Privilege == authz.PrivCrossTenantSelect && req.Target.Match(authz.PrivilegeTargetCases[bool]{
			Instance:   func() bool { return false },
			Schema:     func(types.ValidName) bool { return false },
			TenantType: func(ids.TenantTypeID) bool { return true },
			Table:      func(types.ValidName, types.ValidName) bool { return false },
			Stream:     func(types.ValidName, types.ValidName) bool { return false },
			Queue:      func(types.ValidName, types.ValidName) bool { return false },
			Consumer:   func(types.ValidName, types.ValidName) bool { return false },
			Schedule:   func(types.ValidName, types.ValidName) bool { return false },
			Event:      func(types.ValidName, types.ValidName) bool { return false },
			SystemView: func(types.ValidName) bool { return false },
		}) {
			return true
		}
	}
	type resolved struct {
		target   GrantTarget
		schema   types.ValidName
		allowAll bool
		ok       bool
	}
	res := req.Target.Match(authz.PrivilegeTargetCases[resolved]{
		Instance: func() resolved {
			return resolved{target: InstanceGrantTarget(), ok: true}
		},
		Schema: func(schema types.ValidName) resolved {
			return resolved{target: SchemaGrantTarget(schema), schema: schema, allowAll: true, ok: true}
		},
		TenantType: func(id ids.TenantTypeID) resolved {
			tn, found := s.tenantTypeNames[id]
			if !found {
				return resolved{}
			}
			return resolved{target: TenantTypeGrantTarget(tn.schema, tn.object), ok: true}
		},
		Table: func(schema, name types.ValidName) resolved {
			return resolved{target: TableGrantTarget(schema, name), schema: schema, allowAll: true, ok: true}
		},
		Stream: func(schema, name types.ValidName) resolved {
			return resolved{target: StreamGrantTarget(schema, name), schema: schema, allowAll: true, ok: true}
		},
		Queue: func(schema, name types.ValidName) resolved {
			return resolved{target: QueueGrantTarget(schema, name), schema: schema, allowAll: true, ok: true}
		},
		Consumer: func(schema, name types.ValidName) resolved {
			return resolved{target: ConsumerGrantTarget(schema, name), schema: schema, allowAll: true, ok: true}
		},
		Schedule: func(schema, name types.ValidName) resolved {
			return resolved{target: ScheduleGrantTarget(schema, name), schema: schema, allowAll: true, ok: true}
		},
		Event: func(schema, name types.ValidName) resolved {
			return resolved{target: EventGrantTarget(schema, name), schema: schema, allowAll: true, ok: true}
		},
		SystemView: func(view types.ValidName) resolved {
			if req.Privilege != authz.PrivSelect {
				return resolved{}
			}
			return resolved{target: TableGrantTarget(systemSchemaName, view), ok: true}
		},
	})
	if !res.ok || !PrivilegeAllowedOn(req.Privilege, res.target.Kind()) {
		return false
	}
	for _, r := range roles {
		if _, found := s.grants[grantLookupKey{
			role:   r,
			priv:   req.Privilege,
			target: res.target,
		}]; found {
			return true
		}
		if res.allowAll {
			if _, found := s.grants[grantLookupKey{
				role:   r,
				priv:   authz.PrivAll,
				target: SchemaGrantTarget(res.schema),
			}]; found {
				return true
			}
		}
	}
	return false
}

// RoleIdentity identifies a role captured with its monotonic RoleID (None for
// built-in roles, Some(id > 0) for user-defined roles).
type RoleIdentity struct {
	Name   authz.RoleName
	RoleID opt.Val[ids.ObjectID]
}

// HasRolesPrivilege reports whether the roles identified by roles hold req
// against the live role graph of s. A user-defined role whose RoleID disagrees
// with the live RoleRecord (for example after DROP ROLE and CREATE ROLE with
// the same name) is ignored and grants no privilege.
func (s AuthSnapshot) HasRolesPrivilege(roles []RoleIdentity, req authz.RequiredPrivilege) bool {
	if len(roles) == 0 || !req.Privilege.Valid() || !req.Target.Valid() {
		return false
	}
	direct := make([]authz.RoleName, 0, len(roles))
	for _, ri := range roles {
		if ri.Name == (authz.RoleName{}) {
			continue
		}
		rec, exists := s.roles[ri.Name]
		if !exists {
			continue
		}
		if rec.BuiltIn {
			if ri.RoleID.IsSome() {
				continue
			}
		} else {
			wantID, ok := ri.RoleID.Get()
			gotID, hasGot := rec.RoleID.Get()
			if !ok || !hasGot || wantID == 0 || wantID != gotID {
				continue
			}
		}
		direct = append(direct, ri.Name)
	}
	if len(direct) == 0 {
		return false
	}
	return s.HasPrivilege(s.ExpandRoles(direct), req)
}

// CanSelectSystemJobs reports whether the pre-expanded roles may SELECT
// system.jobs (admin, monitor, or explicit GRANT SELECT ON TABLE system.jobs).
func (s AuthSnapshot) CanSelectSystemJobs(roles []authz.RoleName) bool {
	if slices.Contains(roles, authz.RoleAdmin()) || slices.Contains(roles, authz.RoleMonitor()) {
		return true
	}
	jobsName, err := types.ParseName("view", "jobs")
	if err != nil {
		return false
	}
	return s.HasPrivilege(roles, authz.RequiredPrivilege{
		Privilege: authz.PrivSelect,
		Target:    authz.SystemViewTarget(jobsName),
	})
}

// HasActiveUnscopedAdmin reports whether s contains at least one unexpired
// static token or unscoped TOKEN ISSUER whose effective role closure includes
// admin at now.
func (s AuthSnapshot) HasActiveUnscopedAdmin(now clock.Wall) bool {
	for _, entry := range s.tokensByID {
		if exp, ok := entry.ExpiresAt.Get(); ok && !now.Before(clock.WallOf(exp)) {
			continue
		}
		if slices.Contains(s.ExpandRoles([]authz.RoleName{entry.Role}), authz.RoleAdmin()) {
			return true
		}
	}
	for _, entry := range s.issuers {
		if entry.TenantBinding.IsSome() {
			continue
		}
		if slices.Contains(s.ExpandRoles(entry.Roles), authz.RoleAdmin()) {
			return true
		}
	}
	return false
}

// CountUnboundAdminCredentials returns the number of unexpired static tokens
// plus unscoped TOKEN ISSUERs whose effective role closure includes admin.
func CountUnboundAdminCredentials(scan Scan, now clock.Wall) (int, error) {
	roles, err := LoadRoles(scan)
	if err != nil {
		return 0, err
	}
	count := 0
	span := TokenSpan()
	if err := scan(span.Start, span.End, func(key, value []byte) error {
		if _, err := DecodeTokenKey(key); err != nil {
			return err
		}
		rec, err := DecodeTokenRecord(value)
		if err != nil {
			return err
		}
		if exp, ok := rec.ExpiresAt.Get(); ok && !now.Before(clock.WallOf(exp)) {
			return nil
		}
		if slices.Contains(ExpandRoleClosure(roles, []authz.RoleName{rec.Role}), authz.RoleAdmin()) {
			count++
		}
		return nil
	}); err != nil {
		return 0, err
	}
	ispan := IssuerSpan()
	if err := scan(ispan.Start, ispan.End, func(key, value []byte) error {
		if _, err := DecodeIssuerKey(key); err != nil {
			return err
		}
		rec, err := DecodeTokenIssuerRecord(value)
		if err != nil {
			return err
		}
		if rec.Tenant.IsSome() {
			return nil
		}
		if slices.Contains(ExpandRoleClosure(roles, rec.Roles), authz.RoleAdmin()) {
			count++
		}
		return nil
	}); err != nil {
		return 0, err
	}
	return count, nil
}

var _ authz.Snapshot = AuthSnapshot{}
