package txmodel

import (
	"cmp"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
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

// tokenIdentity is a comparable value wrapping a sealed reference to either a
// committed token (known ObjectID in Model) or a token created within the
// current batch (whose ObjectID is allocated by the server's id_counter).
type tokenIdentity struct {
	id tokenID
}

type tokenID interface {
	tokenID()
}

type committedTokenID ids.ObjectID
type freshTokenID uint64

func (committedTokenID) tokenID() {}
func (freshTokenID) tokenID()     {}

func committedToken(id ids.ObjectID) tokenIdentity { return tokenIdentity{id: committedTokenID(id)} }
func freshToken(seq uint64) tokenIdentity          { return tokenIdentity{id: freshTokenID(seq)} }

type tokenSpec struct {
	name       authz.TokenName
	role       authz.RoleName
	digest     authz.TokenDigest
	createdAt  opt.Val[time.Time]
	expiresAt  opt.Val[time.Time]
	generation authz.TokenGeneration
}

type authTokenState struct {
	id   tokenIdentity
	spec tokenSpec
}

// authExpect maintains an exact in-batch overlay on top of Model's committed
// auth catalog state (0x0d..0x11) and tracks the last-write-wins write buffer
// matching internal/queryprocessor/ddl/auth.go and txn/buffer.go.
//
// Each *Writes map records a key touched in the batch: Some(v) is a Put and
// None() is a Delete tombstone. For grantWrites, true is a Put and false is a
// Delete tombstone.
type authExpect struct {
	model       *Model
	initialized bool
	nextFreshID uint64

	sawCreateToken bool
	sawCreateRole  bool

	roles   map[string]catalog.RoleRecord
	grants  map[authGrantEntry]bool
	tokens  map[string]authTokenState
	hashes  map[[32]byte]tokenIdentity
	issuers map[string]authIssuerState

	roleWrites            map[string]opt.Val[catalog.RoleRecord]
	grantWrites           map[authGrantEntry]bool
	committedTokenWrites  map[ids.ObjectID]opt.Val[tokenSpec]
	freshTokenWrites      map[uint64]opt.Val[tokenSpec]
	hashWrites            map[[32]byte]opt.Val[tokenIdentity]
	committedIssuerWrites map[ids.ObjectID]opt.Val[catalog.TokenIssuerRecord]
	freshIssuerWrites     map[uint64]opt.Val[catalog.TokenIssuerRecord]
}

func newAuthExpect(m *Model) authExpect {
	return authExpect{
		model:       m,
		nextFreshID: 1,
	}
}

// HasCreatedToken reports whether any CREATE TOKEN statement ran in the batch,
// including IF NOT EXISTS no-ops, because execution allocates an ObjectID
// before checking whether the token name already exists.
func (e *authExpect) HasCreatedToken() bool { return e.sawCreateToken }

// HasCreatedRole reports whether any CREATE ROLE statement created a new role
// in the batch, excluding IF NOT EXISTS no-ops because ddl.CreateRole checks
// existence before calling NewObjectID.
func (e *authExpect) HasCreatedRole() bool { return e.sawCreateRole }

func (e *authExpect) ensureInit() {
	if e.initialized {
		return
	}
	e.initialized = true
	if e.model == nil {
		return
	}
	if len(e.model.roles) > 0 {
		e.roles = maps.Clone(e.model.roles)
	}
	if len(e.model.grants) > 0 {
		e.grants = maps.Clone(e.model.grants)
	}
	if len(e.model.tokenIDs) > 0 {
		e.tokens = make(map[string]authTokenState, len(e.model.tokenIDs))
		for _, name := range slices.Sorted(maps.Keys(e.model.tokenIDs)) {
			id := e.model.tokenIDs[name]
			rec := e.model.tokens[id]
			e.tokens[name] = authTokenState{
				id: committedToken(id),
				spec: tokenSpec{
					name:       rec.Name,
					role:       rec.Role,
					digest:     rec.Digest,
					createdAt:  opt.Some(rec.CreatedAt),
					expiresAt:  rec.ExpiresAt,
					generation: rec.Generation,
				},
			}
		}
	}
	if len(e.model.tokenHashes) > 0 {
		e.hashes = make(map[[32]byte]tokenIdentity, len(e.model.tokenHashes))
		for _, sum := range slices.SortedFunc(maps.Keys(e.model.tokenHashes), compareDigest) {
			e.hashes[sum] = committedToken(e.model.tokenHashes[sum])
		}
	}
	e.initIssuers()
}

// applyAuthWrite applies one committed 0x0d..0x11 write or delete to m.
func (m *Model) applyAuthWrite(aw AuthWrite) {
	switch classifyAuthKey(aw.Key) {
	case authKeyRole:
		role, err := catalog.DecodeRoleKey(aw.Key)
		if err != nil {
			return
		}
		if aw.Deleted {
			delete(m.roles, role.String())
			return
		}
		rec, err := catalog.DecodeRoleRecord(aw.Value)
		if err != nil {
			return
		}
		m.roles[role.String()] = rec
	case authKeyGrant:
		g, err := catalog.DecodeGrantKey(aw.Key)
		if err != nil {
			return
		}
		ge := authGrantEntry{role: g.Role.String(), privilege: g.Privilege, target: grantTargetFromCatalog(g.Target)}
		if aw.Deleted {
			delete(m.grants, ge)
			return
		}
		m.grants[ge] = true
	case authKeyToken:
		id, err := catalog.DecodeTokenKey(aw.Key)
		if err != nil {
			return
		}
		if aw.Deleted {
			if prev, ok := m.tokens[id]; ok {
				if m.tokenIDs[prev.Name.String()] == id {
					delete(m.tokenIDs, prev.Name.String())
				}
				delete(m.tokens, id)
			}
			return
		}
		rec, err := catalog.DecodeTokenRecord(aw.Value)
		if err != nil {
			return
		}
		if prev, ok := m.tokens[id]; ok && prev.Name != rec.Name && m.tokenIDs[prev.Name.String()] == id {
			delete(m.tokenIDs, prev.Name.String())
		}
		m.tokens[id] = rec
		m.tokenIDs[rec.Name.String()] = id
	case authKeyTokenHash:
		dg, err := catalog.DecodeTokenHashKey(aw.Key)
		if err != nil {
			return
		}
		if aw.Deleted {
			delete(m.tokenHashes, dg.Sum())
			return
		}
		hr, err := catalog.DecodeTokenHashRecord(aw.Value)
		if err != nil {
			return
		}
		m.tokenHashes[dg.Sum()] = hr.TokenID
	case authKeyIssuer:
		(&authExpect{model: m}).applyIssuerWrite(aw)
	case authKeyOther:
	}
}

func schemaOf(name *syntax.ObjectName) string {
	if name != nil && name.Schema != nil {
		return name.Schema.Name
	}
	return catalog.PublicName
}

func (e *authExpect) hasRole(role authz.RoleName) bool {
	if role.IsBuiltin() {
		return true
	}
	_, ok := e.roles[role.String()]
	return ok
}

func (e *authExpect) putRole(rec catalog.RoleRecord) {
	if e.roles == nil {
		e.roles = map[string]catalog.RoleRecord{}
	}
	if e.roleWrites == nil {
		e.roleWrites = map[string]opt.Val[catalog.RoleRecord]{}
	}
	name := rec.Name.String()
	e.roles[name] = rec
	e.roleWrites[name] = opt.Some(rec)
}

func (e *authExpect) delRole(role authz.RoleName) {
	if e.roleWrites == nil {
		e.roleWrites = map[string]opt.Val[catalog.RoleRecord]{}
	}
	name := role.String()
	delete(e.roles, name)
	e.roleWrites[name] = opt.None[catalog.RoleRecord]()
}

func (e *authExpect) putGrant(ge authGrantEntry) {
	if e.grants == nil {
		e.grants = map[authGrantEntry]bool{}
	}
	if e.grantWrites == nil {
		e.grantWrites = map[authGrantEntry]bool{}
	}
	e.grants[ge] = true
	e.grantWrites[ge] = true
}

func (e *authExpect) delGrant(ge authGrantEntry) {
	if e.grantWrites == nil {
		e.grantWrites = map[authGrantEntry]bool{}
	}
	delete(e.grants, ge)
	e.grantWrites[ge] = false
}

func (e *authExpect) putTokenWrite(tid tokenIdentity, spec tokenSpec) {
	switch id := tid.id.(type) {
	case committedTokenID:
		if e.committedTokenWrites == nil {
			e.committedTokenWrites = map[ids.ObjectID]opt.Val[tokenSpec]{}
		}
		e.committedTokenWrites[ids.ObjectID(id)] = opt.Some(spec)
	case freshTokenID:
		if e.freshTokenWrites == nil {
			e.freshTokenWrites = map[uint64]opt.Val[tokenSpec]{}
		}
		e.freshTokenWrites[uint64(id)] = opt.Some(spec)
	}
}

func (e *authExpect) delTokenWrite(tid tokenIdentity) {
	switch id := tid.id.(type) {
	case committedTokenID:
		if e.committedTokenWrites == nil {
			e.committedTokenWrites = map[ids.ObjectID]opt.Val[tokenSpec]{}
		}
		e.committedTokenWrites[ids.ObjectID(id)] = opt.None[tokenSpec]()
	case freshTokenID:
		if e.freshTokenWrites == nil {
			e.freshTokenWrites = map[uint64]opt.Val[tokenSpec]{}
		}
		e.freshTokenWrites[uint64(id)] = opt.None[tokenSpec]()
	}
}

func (e *authExpect) putHash(sum [32]byte, id tokenIdentity) {
	if e.hashes == nil {
		e.hashes = map[[32]byte]tokenIdentity{}
	}
	if e.hashWrites == nil {
		e.hashWrites = map[[32]byte]opt.Val[tokenIdentity]{}
	}
	e.hashes[sum] = id
	e.hashWrites[sum] = opt.Some(id)
}

func (e *authExpect) delHash(sum [32]byte) {
	if e.hashWrites == nil {
		e.hashWrites = map[[32]byte]opt.Val[tokenIdentity]{}
	}
	delete(e.hashes, sum)
	e.hashWrites[sum] = opt.None[tokenIdentity]()
}

func (e *authExpect) recordAuthStmt(s syntax.Statement) error {
	e.ensureInit()
	switch s := s.(type) {
	case *syntax.CreateRole:
		return e.createRole(s)
	case *syntax.DropRole:
		return e.dropRole(s)
	case *syntax.Grant:
		return e.applyGrantSpec(s.Spec, false)
	case *syntax.Revoke:
		return e.applyGrantSpec(s.Spec, true)
	case *syntax.CreateToken:
		return e.createToken(s)
	case *syntax.AlterToken:
		return e.alterToken(s)
	case *syntax.DropToken:
		return e.dropToken(s)
	case *syntax.CreateTokenIssuer:
		return e.createTokenIssuer(s)
	case *syntax.AlterTokenIssuer:
		return e.alterTokenIssuer(s)
	case *syntax.DropTokenIssuer:
		return e.dropTokenIssuer(s)
	default:
		return fmt.Errorf("unexpected auth statement %T", s)
	}
}

func (e *authExpect) createRole(s *syntax.CreateRole) error {
	role, err := authz.ParseRoleName(s.Name.Name)
	if err != nil {
		return err
	}
	if e.hasRole(role) {
		if s.IfNotExists {
			return nil
		}
		return fmt.Errorf("the role %q already exists", role.String())
	}
	e.sawCreateRole = true
	e.putRole(catalog.RoleRecord{Name: role, BuiltIn: false, MemberOf: nil})
	return nil
}

func (e *authExpect) dropRole(s *syntax.DropRole) error {
	role, err := authz.ParseRoleName(s.Name.Name)
	if err != nil {
		return err
	}
	if role.IsBuiltin() {
		return fmt.Errorf("the built-in role %q cannot be dropped", role.String())
	}
	if !e.hasRole(role) {
		if s.IfExists {
			return nil
		}
		return fmt.Errorf("the role %q does not exist", role.String())
	}
	for _, name := range slices.Sorted(maps.Keys(e.roles)) {
		if slices.Contains(e.roles[name].MemberOf, role) {
			return fmt.Errorf("the role %q is granted to role %q", role.String(), name)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(e.tokens)) {
		if e.tokens[name].spec.role == role {
			return fmt.Errorf("the role %q is used by token %q", role.String(), name)
		}
	}
	if issName, used := e.hasIssuerUsingRole(role); used {
		return fmt.Errorf("the role %q is used by token issuer %q", role.String(), issName)
	}
	for _, g := range slices.SortedFunc(maps.Keys(e.grants), compareGrantEntry) {
		if g.role == role.String() {
			e.delGrant(g)
		}
	}
	e.delRole(role)
	return nil
}

func (e *authExpect) applyGrantSpec(spec syntax.GrantSpec, revoke bool) error {
	switch spec := spec.(type) {
	case *syntax.RoleGrantSpec:
		member, err := authz.ParseRoleName(spec.Member.Name)
		if err != nil {
			return err
		}
		target, err := authz.ParseRoleName(spec.Role.Name)
		if err != nil {
			return err
		}
		if revoke {
			return e.revokeRole(member, target)
		}
		return e.grantRole(member, target)
	case *syntax.PrivilegeGrantSpec:
		role, err := authz.ParseRoleName(spec.Role.Name)
		if err != nil {
			return err
		}
		if role.IsBuiltin() {
			return fmt.Errorf("the built-in role %q cannot be modified", role.String())
		}
		if !e.hasRole(role) {
			return fmt.Errorf("the role %q does not exist", role.String())
		}
		target, err := grantTargetFromSyntax(spec.Target)
		if err != nil {
			return err
		}
		for _, rawPriv := range spec.Privileges {
			priv, ok := catalog.ParsePrivilege(rawPriv)
			if !ok {
				return fmt.Errorf("unknown privilege %q in GRANT or REVOKE", rawPriv)
			}
			if !catalog.PrivilegeAllowedOn(priv, target.kind) {
				return fmt.Errorf("privilege %q is not valid on %s", rawPriv, target.kind)
			}
			ge := authGrantEntry{role: role.String(), privilege: priv, target: target}
			if revoke {
				e.delGrant(ge)
			} else {
				e.putGrant(ge)
			}
		}
		return nil
	default:
		return fmt.Errorf("unexpected grant spec %T", spec)
	}
}

func (e *authExpect) grantRole(member, to authz.RoleName) error {
	if to.IsBuiltin() {
		return fmt.Errorf("the built-in role %q cannot be modified", to.String())
	}
	if !e.hasRole(member) {
		return fmt.Errorf("the role %q does not exist", member.String())
	}
	rec, ok := e.roles[to.String()]
	if !ok {
		return fmt.Errorf("the role %q does not exist", to.String())
	}
	if slices.Contains(rec.MemberOf, member) {
		return nil
	}
	rec.MemberOf = append(slices.Clone(rec.MemberOf), member)
	slices.SortFunc(rec.MemberOf, func(a, b authz.RoleName) int {
		return cmp.Compare(a.String(), b.String())
	})
	graph := make(map[authz.RoleName]catalog.RoleRecord, len(e.roles)+3)
	for _, b := range catalog.BuiltinRoles() {
		graph[b] = catalog.RoleRecord{Name: b, BuiltIn: true, MemberOf: nil}
	}
	for _, name := range slices.Sorted(maps.Keys(e.roles)) {
		r := e.roles[name]
		graph[r.Name] = r
	}
	graph[to] = rec
	depth, acyclic := catalog.RoleGraphMaxDepth(graph)
	if !acyclic {
		return fmt.Errorf("granting role %q to %q creates a cycle", member.String(), to.String())
	}
	if depth > catalog.RoleNestingMaxDepth {
		return fmt.Errorf("role nesting depth %d exceeds limit %d", depth, catalog.RoleNestingMaxDepth)
	}
	e.putRole(rec)
	return nil
}

func (e *authExpect) revokeRole(member, from authz.RoleName) error {
	if from.IsBuiltin() {
		return fmt.Errorf("the built-in role %q cannot be modified", from.String())
	}
	if !e.hasRole(member) {
		return fmt.Errorf("the role %q does not exist", member.String())
	}
	rec, ok := e.roles[from.String()]
	if !ok {
		return fmt.Errorf("the role %q does not exist", from.String())
	}
	idx := slices.Index(rec.MemberOf, member)
	if idx < 0 {
		return nil
	}
	rec.MemberOf = slices.Delete(slices.Clone(rec.MemberOf), idx, idx+1)
	e.putRole(rec)
	return nil
}

type parsedTokenSettings struct {
	role      opt.Val[authz.RoleName]
	digest    opt.Val[authz.TokenDigest]
	hasExpiry bool
	expiresAt opt.Val[time.Time]
}

func parseTokenDigest(raw string) (authz.TokenDigest, error) {
	const hexLen = 64
	if len(raw) != hexLen {
		return authz.TokenDigest{}, fmt.Errorf("sha256 digest has %d characters, want %d", len(raw), hexLen)
	}
	for i := range len(raw) {
		c := raw[i]
		if ('0' <= c && c <= '9') || ('a' <= c && c <= 'f') {
			continue
		}
		return authz.TokenDigest{}, fmt.Errorf("sha256 digest has invalid character at offset %d", i)
	}
	var sum [32]byte
	if _, err := hex.Decode(sum[:], []byte(raw)); err != nil {
		return authz.TokenDigest{}, err
	}
	return authz.NewTokenDigest(sum), nil
}

func parseTokenSettings(list []*syntax.Setting, create bool) (parsedTokenSettings, error) {
	var out parsedTokenSettings
	if !create && len(list) == 0 {
		return out, errors.New("ALTER TOKEN requires at least one setting")
	}
	seen := make(map[string]bool, len(list))
	for _, st := range list {
		if st.Name == nil {
			return out, errors.New("token setting has no name")
		}
		name := st.Name.Name
		if !st.Name.Quoted {
			name = strings.ToLower(name)
		}
		if seen[name] {
			return out, fmt.Errorf("duplicate token setting %q", name)
		}
		seen[name] = true
		lit, ok := st.Value.(*syntax.Literal)
		if !ok {
			return out, fmt.Errorf("token setting %q must be a literal", name)
		}
		switch name {
		case "role":
			if lit.Kind != syntax.LiteralString {
				return out, errors.New("token setting role must be a string literal")
			}
			rn, err := authz.ParseRoleName(lit.Text.Raw())
			if err != nil {
				return out, err
			}
			out.role = opt.Some(rn)
		case "sha256":
			if lit.Kind != syntax.LiteralString {
				return out, errors.New("token setting sha256 must be a string literal")
			}
			dg, err := parseTokenDigest(lit.Text.Raw())
			if err != nil {
				return out, err
			}
			out.digest = opt.Some(dg)
		case "expires_at":
			out.hasExpiry = true
			if lit.Kind == syntax.LiteralNull {
				out.expiresAt = opt.None[time.Time]()
				continue
			}
			if lit.Kind != syntax.LiteralString {
				return out, errors.New("token setting expires_at must be a timestamp string or NULL")
			}
			ts, err := timeval.ParseTimestamp(lit.Text.Raw())
			if err != nil {
				return out, err
			}
			out.expiresAt = opt.Some(ids.EpochMicros(ts.Micros()).Time())
		default:
			return out, fmt.Errorf("unknown token setting %q", name)
		}
	}
	if create {
		if !out.role.IsSome() {
			return out, errors.New("CREATE TOKEN requires role setting")
		}
		if !out.digest.IsSome() {
			return out, errors.New("CREATE TOKEN requires sha256 setting")
		}
	}
	return out, nil
}

func (e *authExpect) createToken(s *syntax.CreateToken) error {
	name, err := authz.ParseTokenName(s.Name.Name)
	if err != nil {
		return err
	}
	if name.IsReservedAdmin() {
		return fmt.Errorf("the token name %q is reserved", name.String())
	}
	ps, err := parseTokenSettings(s.Settings, true)
	if err != nil {
		return err
	}
	e.sawCreateToken = true
	if _, exists := e.tokens[name.String()]; exists {
		if s.IfNotExists {
			return nil
		}
		return fmt.Errorf("the token %q already exists", name.String())
	}
	role, _ := ps.role.Get()
	if !e.hasRole(role) {
		return fmt.Errorf("the role %q does not exist", role.String())
	}
	digest, _ := ps.digest.Get()
	if _, dup := e.hashes[digest.Sum()]; dup {
		return errors.New("another token already uses the same sha256 digest")
	}
	seq := e.nextFreshID
	e.nextFreshID++
	id := freshToken(seq)
	spec := tokenSpec{
		name:       name,
		role:       role,
		digest:     digest,
		createdAt:  opt.None[time.Time](),
		expiresAt:  ps.expiresAt,
		generation: authz.TokenGeneration(1),
	}
	if e.tokens == nil {
		e.tokens = map[string]authTokenState{}
	}
	e.tokens[name.String()] = authTokenState{id: id, spec: spec}
	e.putTokenWrite(id, spec)
	e.putHash(digest.Sum(), id)
	return nil
}

func (e *authExpect) alterToken(s *syntax.AlterToken) error {
	name, err := authz.ParseTokenName(s.Name.Name)
	if err != nil {
		return err
	}
	if name.IsReservedAdmin() {
		return fmt.Errorf("the token name %q is reserved and cannot be altered", name.String())
	}
	ps, err := parseTokenSettings(s.Settings, false)
	if err != nil {
		return err
	}
	tok, ok := e.tokens[name.String()]
	if !ok {
		return fmt.Errorf("the token %q does not exist", name.String())
	}
	if role, hasRole := ps.role.Get(); hasRole {
		if !e.hasRole(role) {
			return fmt.Errorf("the role %q does not exist", role.String())
		}
		tok.spec.role = role
	}
	if newDigest, hasDigest := ps.digest.Get(); hasDigest && newDigest != tok.spec.digest {
		if _, dup := e.hashes[newDigest.Sum()]; dup {
			return errors.New("another token already uses the same sha256 digest")
		}
		e.delHash(tok.spec.digest.Sum())
		e.putHash(newDigest.Sum(), tok.id)
		tok.spec.digest = newDigest
	}
	if ps.hasExpiry {
		tok.spec.expiresAt = ps.expiresAt
	}
	tok.spec.generation++
	e.tokens[name.String()] = tok
	e.putTokenWrite(tok.id, tok.spec)
	return nil
}

func (e *authExpect) dropToken(s *syntax.DropToken) error {
	name, err := authz.ParseTokenName(s.Name.Name)
	if err != nil {
		return err
	}
	tok, ok := e.tokens[name.String()]
	if !ok {
		if s.IfExists {
			return nil
		}
		return fmt.Errorf("the token %q does not exist", name.String())
	}
	e.delHash(tok.spec.digest.Sum())
	e.delTokenWrite(tok.id)
	delete(e.tokens, name.String())
	return nil
}

func (e *authExpect) expectObjectGrantDelete(kind catalog.GrantTargetKind, schema, name string) {
	e.ensureInit()
	object := name
	if kind == catalog.GrantTargetSchema {
		object = ""
	}
	target := authGrantTarget{kind: kind, schema: schema, object: object}
	for _, g := range slices.SortedFunc(maps.Keys(e.grants), compareGrantEntry) {
		if g.target == target {
			e.delGrant(g)
		}
	}
}

func (e *authExpect) expectStreamCascadeGrantDelete(id catalog.ObjectID, streamName string, createdConsumers map[string]*syntax.CreateConsumer) {
	e.ensureInit()
	if e.model != nil {
		if st := e.model.streamDefs[id]; st != nil {
			for _, a := range st.Consumers {
				e.expectObjectGrantDelete(catalog.GrantTargetConsumer, a.Schema, a.Name)
			}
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
	e.ensureInit()
	if kind == catalog.GrantTargetSchema || from == to {
		return
	}
	fromT := authGrantTarget{kind: kind, schema: schema, object: from}
	toT := authGrantTarget{kind: kind, schema: schema, object: to}
	var moved []authGrantEntry
	for _, g := range slices.SortedFunc(maps.Keys(e.grants), compareGrantEntry) {
		if g.target == fromT {
			moved = append(moved, g)
		}
	}
	for _, g := range moved {
		e.delGrant(g)
		g.target = toT
		e.putGrant(g)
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
		Event: func(s, o types.ValidName) authGrantTarget {
			return authGrantTarget{kind: catalog.GrantTargetEvent, schema: s.String(), object: o.String()}
		},
	})
}
