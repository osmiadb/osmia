package txmodel

import (
	"cmp"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// authGrantTarget identifies the target of a 0x0e grant record by kind,
// schema, and object name (empty for instance and schema targets).
type authGrantTarget struct {
	kind   catalog.GrantTargetKind
	schema string
	object string
}

type authGrantEntry struct {
	role      string
	privilege authz.Privilege
	target    authGrantTarget
}

// authExpect tracks the exact set of 0x0d..0x11 auth catalog mutations
// explained by the statements that a BatchRun has executed.
type authExpect struct {
	rolePuts            map[string]bool
	roleDeletes         map[string]bool
	grantRoleDeletes    map[string]bool
	grantPuts           map[authGrantEntry]bool
	grantDeletes        map[authGrantEntry]bool
	droppedOrigins      map[authGrantTarget]bool
	consumerGrantDelete bool
	// origin maps a live object target name to its pre-batch target name
	// across RENAME statements. fresh marks targets created in this batch
	// that have no pre-batch grants.
	origin      map[authGrantTarget]authGrantTarget
	fresh       map[authGrantTarget]bool
	tokenPuts   map[string]bool
	tokenAlters map[string]bool
	tokenDelete bool
}

func schemaOf(name *syntax.ObjectName) string {
	if name != nil && name.Schema != nil {
		return name.Schema.Name
	}
	return catalog.PublicName
}

func (e *authExpect) originOf(t authGrantTarget) (orig authGrantTarget, isFresh bool) {
	if e.fresh[t] {
		return authGrantTarget{}, true
	}
	if prev, ok := e.origin[t]; ok {
		return prev, false
	}
	return t, false
}

func (e *authExpect) recordAuthStmt(s syntax.Statement) error {
	switch s := s.(type) {
	case *syntax.CreateRole:
		e.expectRolePut(s.Name.Name)
	case *syntax.DropRole:
		e.expectRoleDelete(s.Name.Name)
	case *syntax.Grant:
		return e.expectGrant(s.Spec, false)
	case *syntax.Revoke:
		return e.expectGrant(s.Spec, true)
	case *syntax.CreateToken:
		if e.tokenPuts == nil {
			e.tokenPuts = map[string]bool{}
		}
		e.tokenPuts[s.Name.Name] = true
	case *syntax.AlterToken:
		if e.tokenAlters == nil {
			e.tokenAlters = map[string]bool{}
		}
		e.tokenAlters[s.Name.Name] = true
	case *syntax.DropToken:
		e.tokenDelete = true
	default:
		return fmt.Errorf("unexpected auth statement %T", s)
	}
	return nil
}

func (e *authExpect) expectRolePut(name string) {
	if e.rolePuts == nil {
		e.rolePuts = map[string]bool{}
	}
	e.rolePuts[name] = true
}

func (e *authExpect) expectRoleDelete(name string) {
	if e.roleDeletes == nil {
		e.roleDeletes = map[string]bool{}
	}
	if e.grantRoleDeletes == nil {
		e.grantRoleDeletes = map[string]bool{}
	}
	e.roleDeletes[name] = true
	e.grantRoleDeletes[name] = true
}

func (e *authExpect) expectGrant(spec syntax.GrantSpec, revoke bool) error {
	switch spec := spec.(type) {
	case *syntax.RoleGrantSpec:
		e.expectRolePut(spec.Role.Name)
		return nil
	case *syntax.PrivilegeGrantSpec:
		target, err := grantTargetFromSyntax(spec.Target)
		if err != nil {
			return err
		}
		for _, rawPriv := range spec.Privileges {
			priv, ok := catalog.ParsePrivilege(rawPriv)
			if !ok {
				return fmt.Errorf("unknown privilege %q in GRANT or REVOKE", rawPriv)
			}
			entry := authGrantEntry{role: spec.Role.Name, privilege: priv, target: target}
			if revoke {
				delete(e.grantPuts, entry)
				orig, isFresh := e.originOf(target)
				if !isFresh {
					if e.grantDeletes == nil {
						e.grantDeletes = map[authGrantEntry]bool{}
					}
					e.grantDeletes[authGrantEntry{role: entry.role, privilege: entry.privilege, target: orig}] = true
				}
			} else {
				if e.grantPuts == nil {
					e.grantPuts = map[authGrantEntry]bool{}
				}
				e.grantPuts[entry] = true
			}
		}
		return nil
	default:
		return fmt.Errorf("unexpected grant spec %T", spec)
	}
}

func (e *authExpect) expectFreshObject(kind catalog.GrantTargetKind, schema, name string) {
	t := authGrantTarget{kind: kind, schema: schema, object: name}
	delete(e.origin, t)
	if e.fresh == nil {
		e.fresh = map[authGrantTarget]bool{}
	}
	e.fresh[t] = true
}

func compareGrantEntry(a, b authGrantEntry) int {
	return cmp.Or(cmp.Compare(a.role, b.role), cmp.Compare(a.privilege, b.privilege), compareGrantTarget(a.target, b.target))
}

func (e *authExpect) expectObjectGrantDelete(kind catalog.GrantTargetKind, schema, name string) {
	t := authGrantTarget{kind: kind, schema: schema, object: name}
	orig, isFresh := e.originOf(t)
	if !isFresh {
		if e.droppedOrigins == nil {
			e.droppedOrigins = map[authGrantTarget]bool{}
		}
		e.droppedOrigins[orig] = true
	}
	delete(e.origin, t)
	delete(e.fresh, t)
	for _, g := range slices.SortedFunc(maps.Keys(e.grantPuts), compareGrantEntry) {
		if g.target == t {
			delete(e.grantPuts, g)
		}
	}
}

func (e *authExpect) expectConsumerGrantDelete() {
	e.consumerGrantDelete = true
}

func (e *authExpect) expectGrantRename(kind catalog.GrantTargetKind, schema, from, to string) {
	fromT := authGrantTarget{kind: kind, schema: schema, object: from}
	toT := authGrantTarget{kind: kind, schema: schema, object: to}
	if fromT == toT {
		return
	}
	orig, isFresh := e.originOf(fromT)
	var moved []authGrantEntry
	for _, g := range slices.SortedFunc(maps.Keys(e.grantPuts), compareGrantEntry) {
		if g.target == fromT {
			moved = append(moved, g)
		}
	}
	for _, g := range moved {
		delete(e.grantPuts, g)
		g.target = toT
		e.grantPuts[g] = true
	}
	delete(e.origin, fromT)
	delete(e.fresh, fromT)
	if isFresh {
		delete(e.origin, toT)
		if e.fresh == nil {
			e.fresh = map[authGrantTarget]bool{}
		}
		e.fresh[toT] = true
	} else {
		delete(e.fresh, toT)
		if e.origin == nil {
			e.origin = map[authGrantTarget]authGrantTarget{}
		}
		e.origin[toT] = orig
	}
}

func grantTargetFromSyntax(t syntax.GrantTarget) (authGrantTarget, error) {
	switch t := t.(type) {
	case syntax.InstanceGrantTarget:
		return authGrantTarget{kind: catalog.GrantTargetInstance}, nil
	case syntax.SchemaGrantTarget:
		return authGrantTarget{kind: catalog.GrantTargetSchema, schema: t.Name.Name}, nil
	case syntax.TenantTypeGrantTarget:
		return authGrantTarget{kind: catalog.GrantTargetTenantType, schema: schemaOf(t.Name), object: t.Name.Name.Name}, nil
	case syntax.TableGrantTarget:
		return authGrantTarget{kind: catalog.GrantTargetTable, schema: schemaOf(t.Name), object: t.Name.Name.Name}, nil
	case syntax.StreamGrantTarget:
		return authGrantTarget{kind: catalog.GrantTargetStream, schema: schemaOf(t.Name), object: t.Name.Name.Name}, nil
	case syntax.QueueGrantTarget:
		return authGrantTarget{kind: catalog.GrantTargetQueue, schema: schemaOf(t.Name), object: t.Name.Name.Name}, nil
	case syntax.ConsumerGrantTarget:
		return authGrantTarget{kind: catalog.GrantTargetConsumer, schema: schemaOf(t.Name), object: t.Name.Name.Name}, nil
	case syntax.ScheduleGrantTarget:
		return authGrantTarget{kind: catalog.GrantTargetSchedule, schema: schemaOf(t.Name), object: t.Name.Name.Name}, nil
	default:
		return authGrantTarget{}, fmt.Errorf("unexpected grant target %T", t)
	}
}

func grantTargetFromCatalog(t catalog.GrantTarget) authGrantTarget {
	return t.Match(catalog.GrantTargetCases[authGrantTarget]{
		Instance: func() authGrantTarget {
			return authGrantTarget{kind: catalog.GrantTargetInstance}
		},
		Schema: func(s types.ValidName) authGrantTarget {
			return authGrantTarget{kind: catalog.GrantTargetSchema, schema: s.String()}
		},
		TenantType: func(s, o types.ValidName) authGrantTarget {
			return authGrantTarget{kind: catalog.GrantTargetTenantType, schema: s.String(), object: o.String()}
		},
		Table: func(s, o types.ValidName) authGrantTarget {
			return authGrantTarget{kind: catalog.GrantTargetTable, schema: s.String(), object: o.String()}
		},
		Stream: func(s, o types.ValidName) authGrantTarget {
			return authGrantTarget{kind: catalog.GrantTargetStream, schema: s.String(), object: o.String()}
		},
		Queue: func(s, o types.ValidName) authGrantTarget {
			return authGrantTarget{kind: catalog.GrantTargetQueue, schema: s.String(), object: o.String()}
		},
		Consumer: func(s, o types.ValidName) authGrantTarget {
			return authGrantTarget{kind: catalog.GrantTargetConsumer, schema: s.String(), object: o.String()}
		},
		Schedule: func(s, o types.ValidName) authGrantTarget {
			return authGrantTarget{kind: catalog.GrantTargetSchedule, schema: s.String(), object: o.String()}
		},
	})
}

func reportAuth(add func(invariant, format string, args ...any), aw AuthWrite) {
	if aw.Deleted {
		add("TX-2", "deletes the auth key %x, which no statement of the batch deletes", aw.Key)
		return
	}
	add("TX-2", "writes the auth key %x, which no statement of the batch writes", aw.Key)
}

type authKeyKind uint8

const (
	authKeyOther authKeyKind = iota
	authKeyRole
	authKeyGrant
	authKeyToken
	authKeyIssuer
	authKeyTokenHash
)

var authKeyKinds = keys.NewTable(keys.Cases[authKeyKind]{
	TableRow:          authKeyOther,
	IndexEntry:        authKeyOther,
	UniqueEntry:       authKeyOther,
	AutoIncrement:     authKeyOther,
	IdempotencyKey:    authKeyOther,
	Job:               authKeyOther,
	StatementStats:    authKeyOther,
	Descriptor:        authKeyOther,
	Name:              authKeyOther,
	IdCounter:         authKeyOther,
	ConsumerState:     authKeyOther,
	Role:              authKeyRole,
	Grant:             authKeyGrant,
	Token:             authKeyToken,
	Issuer:            authKeyIssuer,
	TokenHash:         authKeyTokenHash,
	ClusterState:      authKeyOther,
	StreamEnd:         authKeyOther,
	ColumnarPart:      authKeyOther,
	ColumnarWatermark: authKeyOther,
	ShardMap:          authKeyOther,
	RowIdCounter:      authKeyOther,
	RowIdMap:          authKeyOther,
	ColumnarMark:      authKeyOther,
	StreamEvent:       authKeyOther,
	StreamMeta:        authKeyOther,
	ScheduleState:     authKeyOther,
	TenantFence:       authKeyOther,
	OutboxMeta:        authKeyOther,
	OutboxPayload:     authKeyOther,
	InboxDedup:        authKeyOther,
	RetiredDedup:      authKeyOther,
	ControlState:      authKeyOther,
})

func classifyAuthKey(key []byte) authKeyKind {
	k, ok := keys.KindOf(key)
	if !ok {
		return authKeyOther
	}
	return authKeyKinds.Get(k)
}

func (e *authExpect) tokenAllowed(name string) bool {
	return e.tokenPuts[name] || e.tokenAlters[name]
}

// check verifies every auth catalog write and delete in writes against the
// expectations recorded on e.
func (e *authExpect) check(writes []AuthWrite, add func(invariant, format string, args ...any)) {
	if len(writes) == 0 {
		return
	}
	liveMoves := map[authGrantTarget]authGrantTarget{}
	liveMoveDests := map[authGrantTarget]authGrantTarget{}
	for _, cur := range slices.SortedFunc(maps.Keys(e.origin), compareGrantTarget) {
		orig := e.origin[cur]
		if cur != orig {
			liveMoves[orig] = cur
			liveMoveDests[cur] = orig
		}
	}

	tokPutByID := map[ids.ObjectID]catalog.TokenRecord{}
	grantPuts := map[authGrantEntry]bool{}
	grantDeletes := map[authGrantEntry]bool{}
	hashPuts := map[ids.ObjectID][][32]byte{}
	var hashDeleteCount int

	for _, aw := range writes {
		switch classifyAuthKey(aw.Key) {
		case authKeyToken:
			if aw.Deleted {
				continue
			}
			id, err := catalog.DecodeTokenKey(aw.Key)
			if err != nil {
				continue
			}
			rec, err := catalog.DecodeTokenRecord(aw.Value)
			if err != nil {
				continue
			}
			tokPutByID[id] = rec
		case authKeyTokenHash:
			if aw.Deleted {
				hashDeleteCount++
				continue
			}
			dg, err := catalog.DecodeTokenHashKey(aw.Key)
			if err != nil {
				continue
			}
			hr, err := catalog.DecodeTokenHashRecord(aw.Value)
			if err != nil {
				continue
			}
			hashPuts[hr.TokenID] = append(hashPuts[hr.TokenID], dg.Sum())
		case authKeyGrant:
			g, err := catalog.DecodeGrantKey(aw.Key)
			if err != nil {
				continue
			}
			ge := authGrantEntry{role: g.Role.String(), privilege: g.Privilege, target: grantTargetFromCatalog(g.Target)}
			if aw.Deleted {
				grantDeletes[ge] = true
			} else {
				grantPuts[ge] = true
			}
		case authKeyRole, authKeyIssuer, authKeyOther:
		}
	}

	alteredHashReplaced := false
	for _, id := range slices.Sorted(maps.Keys(tokPutByID)) {
		rec := tokPutByID[id]
		if !e.tokenAlters[rec.Name.String()] {
			continue
		}
		if slices.Contains(hashPuts[id], rec.Digest.Sum()) {
			alteredHashReplaced = true
			break
		}
	}
	allowAlterHashDelete := alteredHashReplaced && hashDeleteCount <= len(e.tokenAlters)

	for _, aw := range writes {
		switch classifyAuthKey(aw.Key) {
		case authKeyRole:
			role, err := catalog.DecodeRoleKey(aw.Key)
			if err != nil {
				reportAuth(add, aw)
				continue
			}
			if aw.Deleted {
				if !e.roleDeletes[role.String()] {
					reportAuth(add, aw)
				}
			} else if !e.rolePuts[role.String()] {
				reportAuth(add, aw)
			}
		case authKeyGrant:
			g, err := catalog.DecodeGrantKey(aw.Key)
			if err != nil {
				reportAuth(add, aw)
				continue
			}
			ge := authGrantEntry{role: g.Role.String(), privilege: g.Privilege, target: grantTargetFromCatalog(g.Target)}
			if aw.Deleted {
				if !e.allowGrantDelete(ge, liveMoves, grantPuts) {
					reportAuth(add, aw)
				}
			} else if !e.allowGrantPut(ge, liveMoveDests, grantDeletes) {
				reportAuth(add, aw)
			}
		case authKeyToken:
			if _, err := catalog.DecodeTokenKey(aw.Key); err != nil {
				reportAuth(add, aw)
				continue
			}
			if aw.Deleted {
				if !e.tokenDelete {
					reportAuth(add, aw)
				}
				continue
			}
			rec, err := catalog.DecodeTokenRecord(aw.Value)
			if err != nil || !e.tokenAllowed(rec.Name.String()) {
				reportAuth(add, aw)
			}
		case authKeyTokenHash:
			dg, err := catalog.DecodeTokenHashKey(aw.Key)
			if err != nil {
				reportAuth(add, aw)
				continue
			}
			if aw.Deleted {
				if !e.tokenDelete && !allowAlterHashDelete {
					reportAuth(add, aw)
				}
				continue
			}
			hr, err := catalog.DecodeTokenHashRecord(aw.Value)
			if err != nil {
				reportAuth(add, aw)
				continue
			}
			rec, found := tokPutByID[hr.TokenID]
			if !found || rec.Digest.Sum() != dg.Sum() || !e.tokenAllowed(rec.Name.String()) {
				reportAuth(add, aw)
			}
		case authKeyIssuer, authKeyOther:
			reportAuth(add, aw)
		}
	}
}

func (e *authExpect) allowGrantDelete(ge authGrantEntry, liveMoves map[authGrantTarget]authGrantTarget, grantPuts map[authGrantEntry]bool) bool {
	if e.grantDeletes[ge] || e.grantRoleDeletes[ge.role] || e.droppedOrigins[ge.target] {
		return true
	}
	if e.consumerGrantDelete && ge.target.kind == catalog.GrantTargetConsumer {
		return true
	}
	if dst, moved := liveMoves[ge.target]; moved {
		dstEntry := authGrantEntry{role: ge.role, privilege: ge.privilege, target: dst}
		if grantPuts[dstEntry] {
			return true
		}
	}
	return false
}

func (e *authExpect) allowGrantPut(ge authGrantEntry, liveMoveDests map[authGrantTarget]authGrantTarget, grantDeletes map[authGrantEntry]bool) bool {
	if e.grantPuts[ge] {
		return true
	}
	if orig, moved := liveMoveDests[ge.target]; moved {
		origEntry := authGrantEntry{role: ge.role, privilege: ge.privilege, target: orig}
		if grantDeletes[origEntry] || e.grantPuts[origEntry] {
			return true
		}
		if _, overwritten := liveMoveDests[orig]; overwritten {
			return true
		}
	}
	return false
}

func compareGrantTarget(a, b authGrantTarget) int {
	return cmp.Or(cmp.Compare(a.kind, b.kind), cmp.Compare(a.schema, b.schema), cmp.Compare(a.object, b.object))
}
