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

type rolePriv struct {
	role string
	priv authz.Privilege
}

// grantChain records the rename path of a pre-batch grant target across RENAME,
// DROP, and REVOKE statements in one batch so intermediate write-buffer delete
// tombstones are accepted only when the chain accounts for them.
type grantChain struct {
	orig          authGrantTarget
	intermediates map[authGrantTarget]bool
	current       authGrantTarget
	dropped       bool
	revoked       map[rolePriv]bool
}

// authExpect tracks the exact set of 0x0d..0x11 auth catalog mutations
// explained by the statements that a BatchRun has executed, mirroring the
// last-write-wins tombstone semantics of the transaction write buffer.
type authExpect struct {
	rolePuts         map[string]bool
	roleDeletes      map[string]bool
	grantRoleDeletes map[string]bool
	grantPuts        map[authGrantEntry]bool
	grantDeletes     map[authGrantEntry]bool
	// droppedTargets records pre-batch object targets dropped directly without
	// a preceding rename chain in this batch.
	droppedTargets map[authGrantTarget]bool
	// chains holds rename histories for pre-batch object targets in statement
	// order; liveChain indexes non-dropped chains by their current live name.
	chains    []*grantChain
	liveChain map[authGrantTarget]*grantChain
	// fresh marks targets created in this batch that have no pre-batch grants.
	fresh                map[authGrantTarget]bool
	tokenPuts            map[string]bool
	tokenAlters          map[string]bool
	tokenAlterRotations  map[string]int
	rotatedDropCount     int
	droppedTokenIDs      map[ids.ObjectID]bool
	droppedTokenDigests  map[[32]byte]bool
	unresolvedTokenDrops map[string]bool
}

func schemaOf(name *syntax.ObjectName) string {
	if name != nil && name.Schema != nil {
		return name.Schema.Name
	}
	return catalog.PublicName
}

func (e *authExpect) recordAuthStmt(s syntax.Statement, m *Model) error {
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
		e.expectTokenAlter(s)
	case *syntax.DropToken:
		e.expectTokenDelete(s, m)
	default:
		return fmt.Errorf("unexpected auth statement %T", s)
	}
	return nil
}

func (e *authExpect) expectTokenAlter(s *syntax.AlterToken) {
	name := s.Name.Name
	if e.tokenAlters == nil {
		e.tokenAlters = map[string]bool{}
	}
	e.tokenAlters[name] = true
	for _, st := range s.Settings {
		if st.Name != nil && st.Name.Name == "sha256" {
			if e.tokenAlterRotations == nil {
				e.tokenAlterRotations = map[string]int{}
			}
			e.tokenAlterRotations[name]++
		}
	}
}

func (e *authExpect) expectTokenDelete(s *syntax.DropToken, m *Model) {
	name := s.Name.Name
	wasCreated := e.tokenPuts[name]
	delete(e.tokenPuts, name)
	delete(e.tokenAlters, name)
	e.rotatedDropCount += e.tokenAlterRotations[name]
	delete(e.tokenAlterRotations, name)
	if !wasCreated && m != nil {
		if id, ok := m.tokenIDs[name]; ok {
			rec := m.tokens[id]
			if e.droppedTokenIDs == nil {
				e.droppedTokenIDs = map[ids.ObjectID]bool{}
			}
			if e.droppedTokenDigests == nil {
				e.droppedTokenDigests = map[[32]byte]bool{}
			}
			e.droppedTokenIDs[id] = true
			e.droppedTokenDigests[rec.Digest.Sum()] = true
			return
		}
		if s.IfExists && m.authTokensSeen {
			return
		}
	}
	if e.unresolvedTokenDrops == nil {
		e.unresolvedTokenDrops = map[string]bool{}
	}
	e.unresolvedTokenDrops[name] = true
}

func (e *authExpect) expectRolePut(name string) {
	if e.rolePuts == nil {
		e.rolePuts = map[string]bool{}
	}
	e.rolePuts[name] = true
	delete(e.roleDeletes, name)
}

func (e *authExpect) expectRoleDelete(name string) {
	delete(e.rolePuts, name)
	if e.roleDeletes == nil {
		e.roleDeletes = map[string]bool{}
	}
	if e.grantRoleDeletes == nil {
		e.grantRoleDeletes = map[string]bool{}
	}
	e.roleDeletes[name] = true
	e.grantRoleDeletes[name] = true
	for _, g := range slices.SortedFunc(maps.Keys(e.grantPuts), compareGrantEntry) {
		if g.role == name {
			delete(e.grantPuts, g)
			e.addGrantDelete(g)
		}
	}
}

func (e *authExpect) addGrantDelete(entry authGrantEntry) {
	if e.grantDeletes == nil {
		e.grantDeletes = map[authGrantEntry]bool{}
	}
	e.grantDeletes[entry] = true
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
			rp := rolePriv{role: entry.role, priv: entry.privilege}
			if revoke {
				delete(e.grantPuts, entry)
				e.addGrantDelete(entry)
				if c := e.liveChain[target]; c != nil {
					if c.revoked == nil {
						c.revoked = map[rolePriv]bool{}
					}
					c.revoked[rp] = true
					e.addGrantDelete(authGrantEntry{role: entry.role, privilege: entry.privilege, target: c.orig})
					for _, mi := range slices.SortedFunc(maps.Keys(c.intermediates), compareGrantTarget) {
						e.addGrantDelete(authGrantEntry{role: entry.role, privilege: entry.privilege, target: mi})
					}
				}
			} else {
				if e.grantPuts == nil {
					e.grantPuts = map[authGrantEntry]bool{}
				}
				e.grantPuts[entry] = true
				delete(e.grantDeletes, entry)
				if c := e.liveChain[target]; c != nil {
					delete(c.revoked, rp)
				}
			}
		}
		return nil
	default:
		return fmt.Errorf("unexpected grant spec %T", spec)
	}
}

func (e *authExpect) expectFreshObject(kind catalog.GrantTargetKind, schema, name string) {
	t := authGrantTarget{kind: kind, schema: schema, object: name}
	delete(e.liveChain, t)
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
	for _, g := range slices.SortedFunc(maps.Keys(e.grantPuts), compareGrantEntry) {
		if g.target == t {
			delete(e.grantPuts, g)
			e.addGrantDelete(g)
		}
	}
	if c := e.liveChain[t]; c != nil {
		c.dropped = true
		if t != c.orig {
			if c.intermediates == nil {
				c.intermediates = map[authGrantTarget]bool{}
			}
			c.intermediates[t] = true
		}
		delete(e.liveChain, t)
	} else if !e.fresh[t] {
		if e.droppedTargets == nil {
			e.droppedTargets = map[authGrantTarget]bool{}
		}
		e.droppedTargets[t] = true
	}
	delete(e.fresh, t)
}

func (e *authExpect) expectStreamCascadeGrantDelete(id catalog.ObjectID, streamName string, m *Model, createdConsumers map[string]*syntax.CreateConsumer) {
	if st := m.streamDefs[id]; st != nil {
		for _, a := range st.Consumers {
			e.expectObjectGrantDelete(catalog.GrantTargetConsumer, a.Schema, a.Name)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(createdConsumers)) {
		c := createdConsumers[name]
		if c.Stream != nil && c.Stream.Name.Name == streamName {
			e.expectObjectGrantDelete(catalog.GrantTargetConsumer, schemaOf(c.Name), name)
		}
	}
}

func (e *authExpect) expectGrantRename(kind catalog.GrantTargetKind, schema, from, to string) {
	fromT := authGrantTarget{kind: kind, schema: schema, object: from}
	toT := authGrantTarget{kind: kind, schema: schema, object: to}
	if fromT == toT {
		return
	}
	var moved []authGrantEntry
	for _, g := range slices.SortedFunc(maps.Keys(e.grantPuts), compareGrantEntry) {
		if g.target == fromT {
			moved = append(moved, g)
		}
	}
	for _, g := range moved {
		delete(e.grantPuts, g)
		e.addGrantDelete(g)
		g.target = toT
		e.grantPuts[g] = true
		delete(e.grantDeletes, g)
	}
	if c := e.liveChain[fromT]; c != nil {
		delete(e.liveChain, fromT)
		if fromT != c.orig {
			if c.intermediates == nil {
				c.intermediates = map[authGrantTarget]bool{}
			}
			c.intermediates[fromT] = true
		}
		c.current = toT
		if e.liveChain == nil {
			e.liveChain = map[authGrantTarget]*grantChain{}
		}
		e.liveChain[toT] = c
		return
	}
	if e.fresh[fromT] {
		delete(e.fresh, fromT)
		if e.fresh == nil {
			e.fresh = map[authGrantTarget]bool{}
		}
		e.fresh[toT] = true
		return
	}
	c := &grantChain{orig: fromT, current: toT}
	e.chains = append(e.chains, c)
	if e.liveChain == nil {
		e.liveChain = map[authGrantTarget]*grantChain{}
	}
	e.liveChain[toT] = c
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

	tokPutByID := map[ids.ObjectID]catalog.TokenRecord{}
	grantPuts := map[authGrantEntry]bool{}
	grantDeletes := map[authGrantEntry]bool{}
	hashPuts := map[ids.ObjectID][][32]byte{}
	var unresolvedTokDeletes, unresolvedHashDeletes int

	for _, aw := range writes {
		switch classifyAuthKey(aw.Key) {
		case authKeyToken:
			id, err := catalog.DecodeTokenKey(aw.Key)
			if err != nil {
				continue
			}
			if aw.Deleted {
				if !e.droppedTokenIDs[id] {
					unresolvedTokDeletes++
				}
				continue
			}
			rec, err := catalog.DecodeTokenRecord(aw.Value)
			if err != nil {
				continue
			}
			tokPutByID[id] = rec
		case authKeyTokenHash:
			dg, err := catalog.DecodeTokenHashKey(aw.Key)
			if err != nil {
				continue
			}
			if aw.Deleted {
				if !e.droppedTokenDigests[dg.Sum()] {
					unresolvedHashDeletes++
				}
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

	alterHashBudget := e.rotatedDropCount
	seenRotated := map[string]bool{}
	for _, id := range slices.Sorted(maps.Keys(tokPutByID)) {
		rec := tokPutByID[id]
		name := rec.Name.String()
		if !e.tokenAlters[name] || seenRotated[name] {
			continue
		}
		if slices.Contains(hashPuts[id], rec.Digest.Sum()) {
			seenRotated[name] = true
			alterHashBudget += e.tokenAlterRotations[name]
		}
	}
	dropCap := len(e.unresolvedTokenDrops)
	tokDeletesBad := unresolvedTokDeletes > dropCap || unresolvedHashDeletes < unresolvedTokDeletes
	hashDeletesBad := unresolvedHashDeletes < unresolvedTokDeletes ||
		unresolvedHashDeletes-unresolvedTokDeletes > alterHashBudget ||
		unresolvedTokDeletes > dropCap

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
				if !e.allowGrantDelete(ge, grantPuts, grantDeletes) {
					reportAuth(add, aw)
				}
			} else if !e.allowGrantPut(ge, grantPuts, grantDeletes) {
				reportAuth(add, aw)
			}
		case authKeyToken:
			id, err := catalog.DecodeTokenKey(aw.Key)
			if err != nil {
				reportAuth(add, aw)
				continue
			}
			if aw.Deleted {
				if _, alsoPut := tokPutByID[id]; alsoPut || (!e.droppedTokenIDs[id] && tokDeletesBad) {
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
				if !e.droppedTokenDigests[dg.Sum()] && hashDeletesBad {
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

func (e *authExpect) allowGrantDelete(ge authGrantEntry, grantPuts, grantDeletes map[authGrantEntry]bool) bool {
	if e.grantPuts[ge] {
		return false
	}
	if e.grantDeletes[ge] || e.grantRoleDeletes[ge.role] || e.droppedTargets[ge.target] {
		return true
	}
	rp := rolePriv{role: ge.role, priv: ge.privilege}
	for _, c := range e.chains {
		if c.dropped {
			if ge.target == c.orig || c.intermediates[ge.target] {
				return true
			}
			continue
		}
		if c.revoked[rp] || e.grantRoleDeletes[ge.role] {
			continue
		}
		inSource := (c.current != c.orig && ge.target == c.orig) || c.intermediates[ge.target]
		if !inSource {
			continue
		}
		dstEntry := authGrantEntry{role: ge.role, privilege: ge.privilege, target: c.current}
		if grantPuts[dstEntry] && e.grantPutJustified(c, rp, grantPuts, grantDeletes, nil) {
			return true
		}
	}
	return false
}

func (e *authExpect) allowGrantPut(ge authGrantEntry, grantPuts, grantDeletes map[authGrantEntry]bool) bool {
	if e.grantPuts[ge] {
		return true
	}
	rp := rolePriv{role: ge.role, priv: ge.privilege}
	for _, c := range e.chains {
		if !c.dropped && c.current == ge.target && e.grantPutJustified(c, rp, grantPuts, grantDeletes, nil) {
			return true
		}
	}
	return false
}

func (e *authExpect) grantPutJustified(c *grantChain, rp rolePriv, grantPuts, grantDeletes map[authGrantEntry]bool, visited []*grantChain) bool {
	if c.dropped || c.revoked[rp] || e.grantRoleDeletes[rp.role] {
		return false
	}
	if slices.Contains(visited, c) {
		return false
	}
	if c.current == c.orig {
		for _, mi := range slices.SortedFunc(maps.Keys(c.intermediates), compareGrantTarget) {
			if grantDeletes[authGrantEntry{role: rp.role, privilege: rp.priv, target: mi}] {
				return true
			}
		}
		return false
	}
	origEntry := authGrantEntry{role: rp.role, privilege: rp.priv, target: c.orig}
	if grantDeletes[origEntry] {
		return true
	}
	nextVisited := append(visited, c)
	for _, c2 := range e.chains {
		if !c2.dropped && c2.current == c.orig && grantPuts[origEntry] && e.grantPutJustified(c2, rp, grantPuts, grantDeletes, nextVisited) {
			return true
		}
	}
	return false
}

func compareGrantTarget(a, b authGrantTarget) int {
	return cmp.Or(cmp.Compare(a.kind, b.kind), cmp.Compare(a.schema, b.schema), cmp.Compare(a.object, b.object))
}
