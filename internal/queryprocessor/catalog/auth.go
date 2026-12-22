package catalog

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// RoleNestingMaxDepth is the maximum number of inheritance hops between roles.
const RoleNestingMaxDepth = 32

// AuthValueMaxBytes is the maximum encoded byte size of one auth catalog value
// record (role, grant, token, or token_hash).
const AuthValueMaxBytes = DefinitionMaxBytes

// SizeSpans returns the key spans whose value byte sizes count toward
// CatalogMaxBytes: object descriptors (0x08) and auth catalog records
// (0x0d..0x11).
func SizeSpans() []keyspace.Span {
	return []keyspace.Span{
		keyspace.DescriptorSpan(),
		RoleSpan(),
		GrantSpan(),
		TokenSpan(),
		IssuerSpan(),
		TokenHashSpan(),
	}
}

// RoleSpan returns the span of all role keys (0x0d).
func RoleSpan() keyspace.Span {
	return keyspace.Span{Start: keys.Role.Tag(), End: keys.Role.End()}
}

// GrantSpan returns the span of all grant keys (0x0e).
func GrantSpan() keyspace.Span {
	return keyspace.Span{Start: keys.Grant.Tag(), End: keys.Grant.End()}
}

// TokenSpan returns the span of all token keys (0x0f).
func TokenSpan() keyspace.Span {
	return keyspace.Span{Start: keys.Token.Tag(), End: keys.Token.End()}
}

// IssuerSpan returns the span of all issuer keys (0x10).
func IssuerSpan() keyspace.Span {
	return keyspace.Span{Start: keys.Issuer.Tag(), End: keys.Issuer.End()}
}

// TokenHashSpan returns the span of all token_hash keys (0x11).
func TokenHashSpan() keyspace.Span {
	return keyspace.Span{Start: keys.TokenHash.Tag(), End: keys.TokenHash.End()}
}

// BuiltinRoles returns the built-in role names in sorted order.
func BuiltinRoles() []authz.RoleName {
	return []authz.RoleName{authz.RoleAdmin(), authz.RoleMonitor(), authz.RoleReadAll()}
}

// RoleRecord is the value of a role key (0x0d).
type RoleRecord struct {
	Name     authz.RoleName
	BuiltIn  bool
	MemberOf []authz.RoleName
}

func (r RoleRecord) validate() error {
	if r.Name == (authz.RoleName{}) {
		return errors.New("role record has an empty name")
	}
	if r.Name.IsBuiltin() != r.BuiltIn {
		return fmt.Errorf("role record %q has built_in=%t, which disagrees with built-in role set", r.Name, r.BuiltIn)
	}
	if r.BuiltIn && len(r.MemberOf) > 0 {
		return fmt.Errorf("built-in role %q cannot inherit from other roles", r.Name)
	}
	for i, m := range r.MemberOf {
		if m == (authz.RoleName{}) {
			return fmt.Errorf("role %q has an empty member_of entry", r.Name)
		}
		if m == r.Name {
			return fmt.Errorf("role %q cannot inherit from itself", r.Name)
		}
		if i > 0 && r.MemberOf[i-1].String() >= m.String() {
			return fmt.Errorf("role %q member_of entries are not strictly sorted", r.Name)
		}
	}
	return nil
}

// GrantTargetKind identifies the target shape of a grant record. Its numeric
// values match internal.v1.GrantTargetKind.
type GrantTargetKind uint8

const (
	GrantTargetUnspecified GrantTargetKind = iota
	GrantTargetInstance
	GrantTargetSchema
	GrantTargetTenantType
	GrantTargetTable
	GrantTargetStream
	GrantTargetQueue
	GrantTargetConsumer
	GrantTargetSchedule
)

// Valid reports whether k is a defined grant target kind.
func (k GrantTargetKind) Valid() bool {
	return k >= GrantTargetInstance && k <= GrantTargetSchedule
}

// String returns the SQL keyword form of k.
func (k GrantTargetKind) String() string {
	switch k {
	case GrantTargetInstance:
		return "INSTANCE"
	case GrantTargetSchema:
		return "SCHEMA"
	case GrantTargetTenantType:
		return "TENANT TYPE"
	case GrantTargetTable:
		return "TABLE"
	case GrantTargetStream:
		return "STREAM"
	case GrantTargetQueue:
		return "QUEUE"
	case GrantTargetConsumer:
		return "CONSUMER"
	case GrantTargetSchedule:
		return "SCHEDULE"
	case GrantTargetUnspecified:
	}
	return fmt.Sprintf("GrantTargetKind(%d)", uint8(k))
}

// SysviewType returns the object_type string shown in system.grants. It
// returns "" for GrantTargetInstance and invalid values.
func (k GrantTargetKind) SysviewType() string {
	switch k {
	case GrantTargetSchema:
		return "SCHEMA"
	case GrantTargetTenantType:
		return "TYPE"
	case GrantTargetTable:
		return "TABLE"
	case GrantTargetStream:
		return "STREAM"
	case GrantTargetQueue:
		return "QUEUE"
	case GrantTargetConsumer:
		return "CONSUMER"
	case GrantTargetSchedule:
		return "SCHEDULE"
	case GrantTargetUnspecified, GrantTargetInstance:
	}
	return ""
}

// GrantTargetKindOf maps each droppable ObjectKind to its GrantTargetKind.
func GrantTargetKindOf(k ObjectKind) (GrantTargetKind, bool) {
	switch k {
	case KindNamespace:
		return GrantTargetSchema, true
	case KindType:
		return GrantTargetTenantType, true
	case KindTable:
		return GrantTargetTable, true
	case KindStream:
		return GrantTargetStream, true
	case KindQueue:
		return GrantTargetQueue, true
	case KindConsumer:
		return GrantTargetConsumer, true
	case KindSchedule:
		return GrantTargetSchedule, true
	}
	return GrantTargetUnspecified, false
}

// grantTargetKindMessage converts k to its protobuf enum value.
func grantTargetKindMessage(k GrantTargetKind) internalv1.GrantTargetKind {
	switch k {
	case GrantTargetInstance:
		return internalv1.GrantTargetKind_GRANT_TARGET_KIND_INSTANCE
	case GrantTargetSchema:
		return internalv1.GrantTargetKind_GRANT_TARGET_KIND_SCHEMA
	case GrantTargetTenantType:
		return internalv1.GrantTargetKind_GRANT_TARGET_KIND_TENANT_TYPE
	case GrantTargetTable:
		return internalv1.GrantTargetKind_GRANT_TARGET_KIND_TABLE
	case GrantTargetStream:
		return internalv1.GrantTargetKind_GRANT_TARGET_KIND_STREAM
	case GrantTargetQueue:
		return internalv1.GrantTargetKind_GRANT_TARGET_KIND_QUEUE
	case GrantTargetConsumer:
		return internalv1.GrantTargetKind_GRANT_TARGET_KIND_CONSUMER
	case GrantTargetSchedule:
		return internalv1.GrantTargetKind_GRANT_TARGET_KIND_SCHEDULE
	case GrantTargetUnspecified:
	}
	return internalv1.GrantTargetKind_GRANT_TARGET_KIND_UNSPECIFIED
}

// grantTargetKindFromMessage converts a protobuf enum value to GrantTargetKind.
func grantTargetKindFromMessage(m internalv1.GrantTargetKind) GrantTargetKind {
	switch m {
	case internalv1.GrantTargetKind_GRANT_TARGET_KIND_INSTANCE:
		return GrantTargetInstance
	case internalv1.GrantTargetKind_GRANT_TARGET_KIND_SCHEMA:
		return GrantTargetSchema
	case internalv1.GrantTargetKind_GRANT_TARGET_KIND_TENANT_TYPE:
		return GrantTargetTenantType
	case internalv1.GrantTargetKind_GRANT_TARGET_KIND_TABLE:
		return GrantTargetTable
	case internalv1.GrantTargetKind_GRANT_TARGET_KIND_STREAM:
		return GrantTargetStream
	case internalv1.GrantTargetKind_GRANT_TARGET_KIND_QUEUE:
		return GrantTargetQueue
	case internalv1.GrantTargetKind_GRANT_TARGET_KIND_CONSUMER:
		return GrantTargetConsumer
	case internalv1.GrantTargetKind_GRANT_TARGET_KIND_SCHEDULE:
		return GrantTargetSchedule
	case internalv1.GrantTargetKind_GRANT_TARGET_KIND_UNSPECIFIED:
	}
	return GrantTargetUnspecified
}

// GrantTarget identifies the target of a privilege grant.
type GrantTarget struct {
	Kind   GrantTargetKind
	Schema types.ValidName
	Object types.ValidName
}

// Locator returns the canonical target locator string: empty for instance,
// schema name for schema, and schema.object for schema-scoped objects.
func (t GrantTarget) Locator() string {
	switch t.Kind {
	case GrantTargetInstance:
		return ""
	case GrantTargetSchema:
		return t.Schema.String()
	case GrantTargetTenantType, GrantTargetTable, GrantTargetStream, GrantTargetQueue, GrantTargetConsumer, GrantTargetSchedule:
		return t.Schema.String() + "." + t.Object.String()
	case GrantTargetUnspecified:
	}
	return ""
}

func (t GrantTarget) validate() error {
	switch t.Kind {
	case GrantTargetInstance:
		if t.Schema != (types.ValidName{}) || t.Object != (types.ValidName{}) {
			return errors.New("instance grant target must not carry schema or object name")
		}
		return nil
	case GrantTargetSchema:
		if t.Schema == (types.ValidName{}) || t.Object != (types.ValidName{}) {
			return errors.New("schema grant target requires a schema name and no object name")
		}
		if err := types.CheckName("schema", t.Schema.String()); err != nil {
			return err
		}
		return nil
	case GrantTargetTenantType, GrantTargetTable, GrantTargetStream, GrantTargetQueue, GrantTargetConsumer, GrantTargetSchedule:
		if t.Schema == (types.ValidName{}) || t.Object == (types.ValidName{}) {
			return fmt.Errorf("%s grant target requires schema and object names", t.Kind)
		}
		if err := types.CheckName("schema", t.Schema.String()); err != nil {
			return err
		}
		if err := types.CheckName("object", t.Object.String()); err != nil {
			return err
		}
		return nil
	case GrantTargetUnspecified:
	}
	return fmt.Errorf("unknown grant target kind %d", uint8(t.Kind))
}

// Ident returns a validated dberr.Ident for t.
func (t GrantTarget) Ident() dberr.Ident {
	switch t.Kind {
	case GrantTargetInstance:
		return dberr.Ident{}
	case GrantTargetSchema:
		return dberr.IdentOf(t.Schema)
	case GrantTargetTenantType, GrantTargetTable, GrantTargetStream, GrantTargetQueue, GrantTargetConsumer, GrantTargetSchedule:
		return dberr.Qualified(dberr.IdentOf(t.Schema), dberr.IdentOf(t.Object))
	case GrantTargetUnspecified:
	}
	return dberr.Ident{}
}

// GrantRecord is the value of a grant key (0x0e).
type GrantRecord struct {
	Role      authz.RoleName
	Privilege authz.Privilege
	Target    GrantTarget
}

func (g GrantRecord) validate() error {
	if g.Role == (authz.RoleName{}) {
		return errors.New("grant record has an empty role name")
	}
	if !g.Privilege.Valid() {
		return fmt.Errorf("grant record has unknown privilege %d", uint8(g.Privilege))
	}
	if err := g.Target.validate(); err != nil {
		return err
	}
	if !PrivilegeAllowedOn(g.Privilege, g.Target.Kind) {
		name, _ := PrivilegeName(g.Privilege)
		return fmt.Errorf("privilege %s is not valid on %s", name, g.Target.Kind)
	}
	return nil
}

// TokenRecord is the value of a token key (0x0f).
type TokenRecord struct {
	Name       authz.TokenName
	Role       authz.RoleName
	Digest     authz.TokenDigest
	CreatedAt  time.Time
	ExpiresAt  opt.Val[time.Time]
	Generation authz.TokenGeneration
}

func (t TokenRecord) validate() error {
	if t.Name == (authz.TokenName{}) {
		return errors.New("token record has an empty name")
	}
	if t.Role == (authz.RoleName{}) {
		return errors.New("token record has an empty role name")
	}
	if t.Generation == 0 {
		return errors.New("token record has generation 0")
	}
	return nil
}

// TokenHashRecord is the value of a token_hash key (0x11).
type TokenHashRecord struct {
	TokenID ids.ObjectID
}

func (h TokenHashRecord) validate() error {
	if h.TokenID == 0 {
		return errors.New("token_hash record has token_id 0")
	}
	return nil
}

type privilegeSpec struct {
	priv    authz.Privilege
	name    string
	targets uint16 // bitmask of 1 << GrantTargetKind
}

func targetMask(ks ...GrantTargetKind) uint16 {
	var m uint16
	for _, k := range ks {
		m |= 1 << uint16(k)
	}
	return m
}

var privilegeSpecs = []privilegeSpec{
	{authz.PrivCreateSchema, "CREATE SCHEMA", targetMask(GrantTargetInstance)},
	{authz.PrivCreate, "CREATE", targetMask(GrantTargetSchema)},
	{authz.PrivAlter, "ALTER", targetMask(GrantTargetSchema)},
	{authz.PrivDrop, "DROP", targetMask(GrantTargetSchema)},
	{authz.PrivAll, "ALL", targetMask(GrantTargetSchema)},
	{authz.PrivAnyTenant, "ANY TENANT", targetMask(GrantTargetTenantType)},
	{authz.PrivCrossTenantSelect, "CROSS TENANT SELECT", targetMask(GrantTargetTenantType)},
	{authz.PrivFence, "FENCE", targetMask(GrantTargetTenantType)},
	{authz.PrivPurge, "PURGE", targetMask(GrantTargetTenantType)},
	{authz.PrivSelect, "SELECT", targetMask(GrantTargetTable, GrantTargetStream, GrantTargetQueue, GrantTargetConsumer, GrantTargetSchedule)},
	{authz.PrivInsert, "INSERT", targetMask(GrantTargetTable, GrantTargetQueue, GrantTargetConsumer)},
	{authz.PrivUpdate, "UPDATE", targetMask(GrantTargetTable)},
	{authz.PrivDelete, "DELETE", targetMask(GrantTargetTable, GrantTargetQueue, GrantTargetConsumer, GrantTargetSchedule)},
	{authz.PrivTruncate, "TRUNCATE", targetMask(GrantTargetTable, GrantTargetStream, GrantTargetQueue)},
	{authz.PrivJob, "JOB", targetMask(GrantTargetTable)},
	{authz.PrivEmit, "EMIT", targetMask(GrantTargetStream, GrantTargetQueue)},
	{authz.PrivEmitAsync, "EMIT ASYNC", targetMask(GrantTargetStream, GrantTargetQueue)},
	{authz.PrivSubscribe, "SUBSCRIBE", targetMask(GrantTargetStream)},
	{authz.PrivConsume, "CONSUME", targetMask(GrantTargetQueue, GrantTargetConsumer, GrantTargetSchedule)},
	{authz.PrivSeek, "SEEK", targetMask(GrantTargetConsumer)},
	{authz.PrivRedrive, "REDRIVE", targetMask(GrantTargetQueue, GrantTargetConsumer, GrantTargetSchedule)},
	{authz.PrivPause, "PAUSE", targetMask(GrantTargetQueue, GrantTargetConsumer, GrantTargetSchedule)},
	{authz.PrivTrigger, "TRIGGER", targetMask(GrantTargetSchedule)},
}

var (
	privByEnum = func() map[authz.Privilege]privilegeSpec {
		m := make(map[authz.Privilege]privilegeSpec, len(privilegeSpecs))
		for _, sp := range privilegeSpecs {
			m[sp.priv] = sp
		}
		return m
	}()
	privByName = func() map[string]privilegeSpec {
		m := make(map[string]privilegeSpec, len(privilegeSpecs))
		for _, sp := range privilegeSpecs {
			m[sp.name] = sp
		}
		return m
	}()
)

// PrivilegeName returns the canonical SQL text of p.
func PrivilegeName(p authz.Privilege) (string, bool) {
	sp, ok := privByEnum[p]
	return sp.name, ok
}

// ParsePrivilege maps canonical SQL privilege text to authz.Privilege.
func ParsePrivilege(name string) (authz.Privilege, bool) {
	sp, ok := privByName[name]
	return sp.priv, ok
}

// PrivilegeAllowedOn reports whether p can be granted on target kind k.
func PrivilegeAllowedOn(p authz.Privilege, k GrantTargetKind) bool {
	if !k.Valid() {
		return false
	}
	sp, ok := privByEnum[p]
	return ok && sp.targets&(1<<uint16(k)) != 0
}

// RoleKey returns the key (0x0d || role_name) for role.
func RoleKey(role authz.RoleName) []byte {
	tag := keys.Role.Tag()
	out := make([]byte, 0, len(tag)+len(role.String()))
	out = append(out, tag...)
	return append(out, role.String()...)
}

// DecodeRoleKey parses a role key (0x0d || role_name).
func DecodeRoleKey(key []byte) (authz.RoleName, error) {
	tag := keys.Role.Tag()
	rest, ok := bytes.CutPrefix(key, tag)
	if !ok {
		return authz.RoleName{}, errors.New("decode a role key: wrong key tag")
	}
	r, err := authz.ParseRoleName(string(rest))
	if err != nil {
		return authz.RoleName{}, fmt.Errorf("decode a role key: %w", err)
	}
	return r, nil
}

// GrantKey returns the key (0x0e || role || 0x00 || kind || locator || 0x00 || priv)
// for g.
func GrantKey(g GrantRecord) []byte {
	priv, _ := PrivilegeName(g.Privilege)
	locator := g.Target.Locator()
	tag := keys.Grant.Tag()
	out := make([]byte, 0, len(tag)+len(g.Role.String())+1+1+len(locator)+1+len(priv))
	out = append(out, tag...)
	out = append(out, g.Role.String()...)
	out = append(out, 0)
	out = append(out, byte(g.Target.Kind))
	out = append(out, locator...)
	out = append(out, 0)
	return append(out, priv...)
}

// GrantRoleSpan returns the key span covering all grants held directly by role.
func GrantRoleSpan(role authz.RoleName) keyspace.Span {
	tag := keys.Grant.Tag()
	prefix := make([]byte, 0, len(tag)+len(role.String())+1)
	prefix = append(prefix, tag...)
	prefix = append(prefix, role.String()...)
	prefix = append(prefix, 0)
	return keyspace.Span{Start: prefix, End: prefixEnd(prefix)}
}

func prefixEnd(prefix []byte) []byte {
	for i := len(prefix) - 1; i >= 0; i-- {
		if prefix[i] != 0xff {
			end := bytes.Clone(prefix[:i+1])
			end[i]++
			return end
		}
	}
	return nil
}

// DecodeGrantKey parses a grant key (0x0e || role || 0x00 || kind || locator || 0x00 || priv).
func DecodeGrantKey(key []byte) (GrantRecord, error) {
	tag := keys.Grant.Tag()
	rest, ok := bytes.CutPrefix(key, tag)
	if !ok {
		return GrantRecord{}, errors.New("decode a grant key: wrong key tag")
	}
	roleRaw, rest, ok := bytes.Cut(rest, []byte{0})
	if !ok {
		return GrantRecord{}, errors.New("decode a grant key: missing role separator")
	}
	role, err := authz.ParseRoleName(string(roleRaw))
	if err != nil {
		return GrantRecord{}, fmt.Errorf("decode a grant key: %w", err)
	}
	if len(rest) < 1 {
		return GrantRecord{}, errors.New("decode a grant key: missing target kind")
	}
	kind := GrantTargetKind(rest[0])
	locatorRaw, privRaw, ok := bytes.Cut(rest[1:], []byte{0})
	if !ok {
		return GrantRecord{}, errors.New("decode a grant key: missing privilege separator")
	}
	target, err := parseGrantTarget(kind, string(locatorRaw))
	if err != nil {
		return GrantRecord{}, fmt.Errorf("decode a grant key: %w", err)
	}
	priv, ok := ParsePrivilege(string(privRaw))
	if !ok {
		return GrantRecord{}, errors.New("decode a grant key: unknown privilege")
	}
	g := GrantRecord{Role: role, Privilege: priv, Target: target}
	if err := g.validate(); err != nil {
		return GrantRecord{}, fmt.Errorf("decode a grant key: %w", err)
	}
	return g, nil
}

func parseGrantTarget(kind GrantTargetKind, locator string) (GrantTarget, error) {
	switch kind {
	case GrantTargetInstance:
		if locator != "" {
			return GrantTarget{}, errors.New("instance grant target must have empty locator")
		}
		return GrantTarget{Kind: GrantTargetInstance}, nil
	case GrantTargetSchema:
		sn, err := types.ParseName("schema", locator)
		if err != nil {
			return GrantTarget{}, err
		}
		return GrantTarget{Kind: GrantTargetSchema, Schema: sn}, nil
	case GrantTargetTenantType, GrantTargetTable, GrantTargetStream, GrantTargetQueue, GrantTargetConsumer, GrantTargetSchedule:
		s, o, ok := strings.Cut(locator, ".")
		if !ok {
			return GrantTarget{}, fmt.Errorf("%s grant target locator lacks '.'", kind)
		}
		sn, err := types.ParseName("schema", s)
		if err != nil {
			return GrantTarget{}, err
		}
		on, err := types.ParseName("object", o)
		if err != nil {
			return GrantTarget{}, err
		}
		return GrantTarget{Kind: kind, Schema: sn, Object: on}, nil
	case GrantTargetUnspecified:
	}
	return GrantTarget{}, fmt.Errorf("unknown grant target kind %d", uint8(kind))
}

// TokenKey returns the key (0x0f || id) for a static token using the generated
// keyspace encoder.
func TokenKey(id ids.ObjectID) []byte { return keyspace.TokenKey(id) }

// DecodeTokenKey parses a static token key (0x0f || id).
func DecodeTokenKey(key []byte) (ids.ObjectID, error) { return keyspace.DecodeTokenKey(key) }

// TokenHashKey returns the key (0x11 || sha256) for digest.
func TokenHashKey(digest authz.TokenDigest) []byte {
	sum := digest.Sum()
	tag := keys.TokenHash.Tag()
	out := make([]byte, 0, len(tag)+len(sum))
	out = append(out, tag...)
	return append(out, sum[:]...)
}

// DecodeTokenHashKey parses a token_hash key (0x11 || sha256).
func DecodeTokenHashKey(key []byte) (authz.TokenDigest, error) {
	tag := keys.TokenHash.Tag()
	rest, ok := bytes.CutPrefix(key, tag)
	if !ok {
		return authz.TokenDigest{}, errors.New("decode a token_hash key: wrong key tag")
	}
	if len(rest) != sha256.Size {
		return authz.TokenDigest{}, fmt.Errorf("decode a token_hash key: got %d bytes, want %d", len(rest), sha256.Size)
	}
	return authz.NewTokenDigest([sha256.Size]byte(rest)), nil
}

// EncodeRoleRecord encodes r into a deterministic RoleRecord protobuf value.
func EncodeRoleRecord(r RoleRecord) ([]byte, error) {
	if err := r.validate(); err != nil {
		return nil, fmt.Errorf("encode role record: %w", err)
	}
	members := make([]string, len(r.MemberOf))
	for i, m := range r.MemberOf {
		members[i] = m.String()
	}
	b, err := marshal(&internalv1.RoleRecord{
		Name:     r.Name.String(),
		BuiltIn:  r.BuiltIn,
		MemberOf: members,
	})
	if err != nil {
		return nil, fmt.Errorf("encode role record: %w", err)
	}
	if len(b) > AuthValueMaxBytes {
		return nil, fmt.Errorf("encode role record: %d bytes exceeds limit %d", len(b), AuthValueMaxBytes)
	}
	return b, nil
}

// DecodeRoleRecord decodes a RoleRecord protobuf value with DiscardUnknown and
// an upfront AuthValueMaxBytes guard.
func DecodeRoleRecord(value []byte) (RoleRecord, error) {
	if len(value) > AuthValueMaxBytes {
		return RoleRecord{}, fmt.Errorf("decode role record: %d bytes exceeds limit %d", len(value), AuthValueMaxBytes)
	}
	var msg internalv1.RoleRecord
	if err := unmarshal(value, &msg); err != nil {
		return RoleRecord{}, fmt.Errorf("decode role record: %w", err)
	}
	name, err := authz.ParseRoleName(msg.GetName())
	if err != nil {
		return RoleRecord{}, fmt.Errorf("decode role record: %w", err)
	}
	rawMembers := msg.GetMemberOf()
	var members []authz.RoleName
	if len(rawMembers) > 0 {
		members = make([]authz.RoleName, 0, len(rawMembers))
		for _, m := range rawMembers {
			rn, err := authz.ParseRoleName(m)
			if err != nil {
				return RoleRecord{}, fmt.Errorf("decode role record member_of: %w", err)
			}
			members = append(members, rn)
		}
	}
	r := RoleRecord{Name: name, BuiltIn: msg.GetBuiltIn(), MemberOf: members}
	if err := r.validate(); err != nil {
		return RoleRecord{}, fmt.Errorf("decode role record: %w", err)
	}
	return r, nil
}

// EncodeGrantRecord encodes g into a deterministic GrantRecord protobuf value.
func EncodeGrantRecord(g GrantRecord) ([]byte, error) {
	if err := g.validate(); err != nil {
		return nil, fmt.Errorf("encode grant record: %w", err)
	}
	priv, _ := PrivilegeName(g.Privilege)
	b, err := marshal(&internalv1.GrantRecord{
		RoleName:   g.Role.String(),
		Privilege:  priv,
		TargetKind: grantTargetKindMessage(g.Target.Kind),
		SchemaName: g.Target.Schema.String(),
		ObjectName: g.Target.Object.String(),
	})
	if err != nil {
		return nil, fmt.Errorf("encode grant record: %w", err)
	}
	if len(b) > AuthValueMaxBytes {
		return nil, fmt.Errorf("encode grant record: %d bytes exceeds limit %d", len(b), AuthValueMaxBytes)
	}
	return b, nil
}

// DecodeGrantRecord decodes a GrantRecord protobuf value with DiscardUnknown
// and an upfront AuthValueMaxBytes guard.
func DecodeGrantRecord(value []byte) (GrantRecord, error) {
	if len(value) > AuthValueMaxBytes {
		return GrantRecord{}, fmt.Errorf("decode grant record: %d bytes exceeds limit %d", len(value), AuthValueMaxBytes)
	}
	var msg internalv1.GrantRecord
	if err := unmarshal(value, &msg); err != nil {
		return GrantRecord{}, fmt.Errorf("decode grant record: %w", err)
	}
	role, err := authz.ParseRoleName(msg.GetRoleName())
	if err != nil {
		return GrantRecord{}, fmt.Errorf("decode grant record: %w", err)
	}
	priv, ok := ParsePrivilege(msg.GetPrivilege())
	if !ok {
		return GrantRecord{}, errors.New("decode grant record: unknown privilege")
	}
	kind := grantTargetKindFromMessage(msg.GetTargetKind())
	var schema, object types.ValidName
	if s := msg.GetSchemaName(); s != "" {
		schema, err = types.ParseName("schema", s)
		if err != nil {
			return GrantRecord{}, fmt.Errorf("decode grant record: %w", err)
		}
	}
	if o := msg.GetObjectName(); o != "" {
		object, err = types.ParseName("object", o)
		if err != nil {
			return GrantRecord{}, fmt.Errorf("decode grant record: %w", err)
		}
	}
	g := GrantRecord{
		Role:      role,
		Privilege: priv,
		Target:    GrantTarget{Kind: kind, Schema: schema, Object: object},
	}
	if err := g.validate(); err != nil {
		return GrantRecord{}, fmt.Errorf("decode grant record: %w", err)
	}
	return g, nil
}

// EncodeTokenRecord encodes t into a deterministic TokenRecord protobuf value.
func EncodeTokenRecord(t TokenRecord) ([]byte, error) {
	if err := t.validate(); err != nil {
		return nil, fmt.Errorf("encode token record: %w", err)
	}
	sum := t.Digest.Sum()
	msg := &internalv1.TokenRecord{
		Name:            t.Name.String(),
		RoleName:        t.Role.String(),
		Sha256:          sum[:],
		CreatedAtMicros: int64(ids.EpochMicrosOf(t.CreatedAt)),
		Generation:      uint64(t.Generation),
	}
	if exp, ok := t.ExpiresAt.Get(); ok {
		msg.HasExpiresAt = true
		msg.ExpiresAtMicros = int64(ids.EpochMicrosOf(exp))
	}
	b, err := marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("encode token record: %w", err)
	}
	if len(b) > AuthValueMaxBytes {
		return nil, fmt.Errorf("encode token record: %d bytes exceeds limit %d", len(b), AuthValueMaxBytes)
	}
	return b, nil
}

// DecodeTokenRecord decodes a TokenRecord protobuf value with DiscardUnknown
// and an upfront AuthValueMaxBytes guard.
func DecodeTokenRecord(value []byte) (TokenRecord, error) {
	if len(value) > AuthValueMaxBytes {
		return TokenRecord{}, fmt.Errorf("decode token record: %d bytes exceeds limit %d", len(value), AuthValueMaxBytes)
	}
	var msg internalv1.TokenRecord
	if err := unmarshal(value, &msg); err != nil {
		return TokenRecord{}, fmt.Errorf("decode token record: %w", err)
	}
	name, err := authz.ParseTokenName(msg.GetName())
	if err != nil {
		return TokenRecord{}, fmt.Errorf("decode token record: %w", err)
	}
	role, err := authz.ParseRoleName(msg.GetRoleName())
	if err != nil {
		return TokenRecord{}, fmt.Errorf("decode token record: %w", err)
	}
	rawDigest := msg.GetSha256()
	if len(rawDigest) != sha256.Size {
		return TokenRecord{}, fmt.Errorf("decode token record: sha256 has %d bytes, want %d", len(rawDigest), sha256.Size)
	}
	var expires opt.Val[time.Time]
	if msg.GetHasExpiresAt() {
		expires = opt.Some(ids.EpochMicros(msg.GetExpiresAtMicros()).Time())
	} else if msg.GetExpiresAtMicros() != 0 {
		return TokenRecord{}, errors.New("decode token record: expires_at_micros set while has_expires_at is false")
	}
	rec := TokenRecord{
		Name:       name,
		Role:       role,
		Digest:     authz.NewTokenDigest([sha256.Size]byte(rawDigest)),
		CreatedAt:  ids.EpochMicros(msg.GetCreatedAtMicros()).Time(),
		ExpiresAt:  expires,
		Generation: authz.TokenGeneration(msg.GetGeneration()),
	}
	if err := rec.validate(); err != nil {
		return TokenRecord{}, fmt.Errorf("decode token record: %w", err)
	}
	return rec, nil
}

// EncodeTokenHashRecord encodes h into a deterministic TokenHashRecord protobuf value.
func EncodeTokenHashRecord(h TokenHashRecord) ([]byte, error) {
	if err := h.validate(); err != nil {
		return nil, fmt.Errorf("encode token_hash record: %w", err)
	}
	b, err := marshal(&internalv1.TokenHashRecord{TokenId: uint64(h.TokenID)})
	if err != nil {
		return nil, fmt.Errorf("encode token_hash record: %w", err)
	}
	if len(b) > AuthValueMaxBytes {
		return nil, fmt.Errorf("encode token_hash record: %d bytes exceeds limit %d", len(b), AuthValueMaxBytes)
	}
	return b, nil
}

// DecodeTokenHashRecord decodes a TokenHashRecord protobuf value with
// DiscardUnknown and an upfront AuthValueMaxBytes guard.
func DecodeTokenHashRecord(value []byte) (TokenHashRecord, error) {
	if len(value) > AuthValueMaxBytes {
		return TokenHashRecord{}, fmt.Errorf("decode token_hash record: %d bytes exceeds limit %d", len(value), AuthValueMaxBytes)
	}
	var msg internalv1.TokenHashRecord
	if err := unmarshal(value, &msg); err != nil {
		return TokenHashRecord{}, fmt.Errorf("decode token_hash record: %w", err)
	}
	rec := TokenHashRecord{TokenID: ids.ObjectID(msg.GetTokenId())}
	if err := rec.validate(); err != nil {
		return TokenHashRecord{}, fmt.Errorf("decode token_hash record: %w", err)
	}
	return rec, nil
}
