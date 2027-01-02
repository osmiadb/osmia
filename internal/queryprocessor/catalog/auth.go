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

// RoleNestingMaxDepth is the maximum number of roles in an inheritance chain.
// A role with no parent has depth 1.
const RoleNestingMaxDepth = 32

// AuthValueMaxBytes is the maximum encoded byte size of one auth catalog value
// record (role, grant, token, or token_hash).
const AuthValueMaxBytes = DefinitionMaxBytes

// exhaustruct in golangci-lint (not the Go compiler) checks keys.Cases.
var countsTowardCatalogMaxBytes = keys.NewTable(keys.Cases[bool]{
	Descriptor:        true,
	Role:              true,
	Grant:             true,
	Token:             true,
	Issuer:            true,
	TokenHash:         true,
	Name:              false,
	IdCounter:         false,
	ControlState:      false,
	TableRow:          false,
	IndexEntry:        false,
	UniqueEntry:       false,
	AutoIncrement:     false,
	IdempotencyKey:    false,
	Job:               false,
	StatementStats:    false,
	ConsumerState:     false,
	ClusterState:      false,
	StreamEnd:         false,
	ColumnarPart:      false,
	ColumnarWatermark: false,
	ShardMap:          false,
	RowIdCounter:      false,
	RowIdMap:          false,
	ColumnarMark:      false,
	StreamEvent:       false,
	StreamMeta:        false,
	ScheduleState:     false,
	TenantFence:       false,
	OutboxMeta:        false,
	OutboxPayload:     false,
	InboxDedup:        false,
	RetiredDedup:      false,
	DatabaseId:        false,
	TenantStats:       false,
	JobProgress:       false,
	TenantJob:         false,
	TableJobLease:     false,
	ActiveDmlJob:      false,
	JobData:           false,
	RowCell:           false,
	StampSigningKey:   false,
	EventEntry:        false,
	EventMeta:         false,
})

// SizeSpans returns the key spans whose value byte sizes count toward
// CatalogMaxBytes: object descriptors (0x08) and auth catalog records
// (0x0d..0x11), in key-list order.
func SizeSpans() []keyspace.Span {
	var spans []keyspace.Span
	for _, k := range keys.Kinds() {
		if countsTowardCatalogMaxBytes.Get(k) {
			spans = append(spans, keyspace.Span{Start: k.Tag(), End: k.End()})
		}
	}
	return spans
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
	// RoleID is None for built-in roles and Some(id > 0) for user-defined roles.
	RoleID opt.Val[ids.ObjectID]
}

func (r RoleRecord) validate() error {
	if r.Name == (authz.RoleName{}) {
		return errors.New("role record has an empty name")
	}
	if r.Name.IsBuiltin() != r.BuiltIn {
		return fmt.Errorf("role record %q has built_in=%t, which disagrees with built-in role set", r.Name, r.BuiltIn)
	}
	if r.BuiltIn {
		if r.RoleID.IsSome() {
			return fmt.Errorf("built-in role %q cannot have a role_id", r.Name)
		}
		if len(r.MemberOf) > 0 {
			return fmt.Errorf("built-in role %q cannot inherit from other roles", r.Name)
		}
	} else {
		id, ok := r.RoleID.Get()
		if !ok {
			return fmt.Errorf("role %q is missing role_id", r.Name)
		}
		if id == 0 {
			return fmt.Errorf("role %q has role_id 0", r.Name)
		}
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
	GrantTargetEvent
)

// Valid reports whether k is a defined grant target kind.
func (k GrantTargetKind) Valid() bool {
	return k >= GrantTargetInstance && k <= GrantTargetEvent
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
	case GrantTargetEvent:
		return "EVENT"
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
	case GrantTargetEvent:
		return "EVENT"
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
	case KindEvent:
		return GrantTargetEvent, true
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
	case GrantTargetEvent:
		return internalv1.GrantTargetKind_GRANT_TARGET_KIND_EVENT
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
	case internalv1.GrantTargetKind_GRANT_TARGET_KIND_EVENT:
		return GrantTargetEvent
	case internalv1.GrantTargetKind_GRANT_TARGET_KIND_UNSPECIFIED:
	}
	return GrantTargetUnspecified
}

// GrantTarget is a sealed, comparable value identifying the target of a
// privilege grant. Its zero value is invalid (Valid reports false).
type GrantTarget struct {
	impl grantTargetImpl
}

//sumtype:decl
type grantTargetImpl interface {
	acceptGrantTarget(grantTargetVisitor)
}

type grantTargetVisitor interface {
	instance()
	schema(schema types.ValidName)
	tenantType(schema, object types.ValidName)
	table(schema, object types.ValidName)
	stream(schema, object types.ValidName)
	queue(schema, object types.ValidName)
	consumer(schema, object types.ValidName)
	schedule(schema, object types.ValidName)
	event(schema, object types.ValidName)
}

type instanceGrantTarget struct{}
type schemaGrantTarget struct{ schema types.ValidName }
type tenantTypeGrantTarget struct{ schema, object types.ValidName }
type tableGrantTarget struct{ schema, object types.ValidName }
type streamGrantTarget struct{ schema, object types.ValidName }
type queueGrantTarget struct{ schema, object types.ValidName }
type consumerGrantTarget struct{ schema, object types.ValidName }
type scheduleGrantTarget struct{ schema, object types.ValidName }
type eventGrantTarget struct{ schema, object types.ValidName }

func (instanceGrantTarget) acceptGrantTarget(v grantTargetVisitor) { v.instance() }
func (t schemaGrantTarget) acceptGrantTarget(v grantTargetVisitor) { v.schema(t.schema) }
func (t tenantTypeGrantTarget) acceptGrantTarget(v grantTargetVisitor) {
	v.tenantType(t.schema, t.object)
}
func (t tableGrantTarget) acceptGrantTarget(v grantTargetVisitor)    { v.table(t.schema, t.object) }
func (t streamGrantTarget) acceptGrantTarget(v grantTargetVisitor)   { v.stream(t.schema, t.object) }
func (t queueGrantTarget) acceptGrantTarget(v grantTargetVisitor)    { v.queue(t.schema, t.object) }
func (t consumerGrantTarget) acceptGrantTarget(v grantTargetVisitor) { v.consumer(t.schema, t.object) }
func (t scheduleGrantTarget) acceptGrantTarget(v grantTargetVisitor) { v.schedule(t.schema, t.object) }
func (t eventGrantTarget) acceptGrantTarget(v grantTargetVisitor)    { v.event(t.schema, t.object) }

// GrantTargetCases handles every GrantTarget variant.
//
//exhaustruct:enforce
type GrantTargetCases[R any] struct {
	Instance   func() R
	Schema     func(schema types.ValidName) R
	TenantType func(schema, object types.ValidName) R
	Table      func(schema, object types.ValidName) R
	Stream     func(schema, object types.ValidName) R
	Queue      func(schema, object types.ValidName) R
	Consumer   func(schema, object types.ValidName) R
	Schedule   func(schema, object types.ValidName) R
	Event      func(schema, object types.ValidName) R
}

type grantTargetMatcher[R any] struct {
	cases GrantTargetCases[R]
	out   R
}

func (m *grantTargetMatcher[R]) instance()                       { m.out = m.cases.Instance() }
func (m *grantTargetMatcher[R]) schema(s types.ValidName)        { m.out = m.cases.Schema(s) }
func (m *grantTargetMatcher[R]) tenantType(s, o types.ValidName) { m.out = m.cases.TenantType(s, o) }
func (m *grantTargetMatcher[R]) table(s, o types.ValidName)      { m.out = m.cases.Table(s, o) }
func (m *grantTargetMatcher[R]) stream(s, o types.ValidName)     { m.out = m.cases.Stream(s, o) }
func (m *grantTargetMatcher[R]) queue(s, o types.ValidName)      { m.out = m.cases.Queue(s, o) }
func (m *grantTargetMatcher[R]) consumer(s, o types.ValidName)   { m.out = m.cases.Consumer(s, o) }
func (m *grantTargetMatcher[R]) schedule(s, o types.ValidName)   { m.out = m.cases.Schedule(s, o) }
func (m *grantTargetMatcher[R]) event(s, o types.ValidName)      { m.out = m.cases.Event(s, o) }

func validGrantSchema(schema types.ValidName) bool {
	return schema != (types.ValidName{}) && types.CheckName("schema", schema.String()) == nil
}

func validGrantObject(schema, object types.ValidName) bool {
	return validGrantSchema(schema) && object != (types.ValidName{}) && types.CheckName("object", object.String()) == nil
}

// InstanceGrantTarget returns the instance-wide GrantTarget.
func InstanceGrantTarget() GrantTarget { return GrantTarget{impl: instanceGrantTarget{}} }

// SchemaGrantTarget returns a GrantTarget for schema, or zero if invalid.
func SchemaGrantTarget(schema types.ValidName) GrantTarget {
	if !validGrantSchema(schema) {
		return GrantTarget{}
	}
	return GrantTarget{impl: schemaGrantTarget{schema: schema}}
}

// TenantTypeGrantTarget returns a GrantTarget for tenant type schema.object, or zero if invalid.
func TenantTypeGrantTarget(schema, object types.ValidName) GrantTarget {
	if !validGrantObject(schema, object) {
		return GrantTarget{}
	}
	return GrantTarget{impl: tenantTypeGrantTarget{schema: schema, object: object}}
}

// TableGrantTarget returns a GrantTarget for table schema.object, or zero if invalid.
func TableGrantTarget(schema, object types.ValidName) GrantTarget {
	if !validGrantObject(schema, object) {
		return GrantTarget{}
	}
	return GrantTarget{impl: tableGrantTarget{schema: schema, object: object}}
}

// StreamGrantTarget returns a GrantTarget for stream schema.object, or zero if invalid.
func StreamGrantTarget(schema, object types.ValidName) GrantTarget {
	if !validGrantObject(schema, object) {
		return GrantTarget{}
	}
	return GrantTarget{impl: streamGrantTarget{schema: schema, object: object}}
}

// QueueGrantTarget returns a GrantTarget for queue schema.object, or zero if invalid.
func QueueGrantTarget(schema, object types.ValidName) GrantTarget {
	if !validGrantObject(schema, object) {
		return GrantTarget{}
	}
	return GrantTarget{impl: queueGrantTarget{schema: schema, object: object}}
}

// ConsumerGrantTarget returns a GrantTarget for consumer schema.object, or zero if invalid.
func ConsumerGrantTarget(schema, object types.ValidName) GrantTarget {
	if !validGrantObject(schema, object) {
		return GrantTarget{}
	}
	return GrantTarget{impl: consumerGrantTarget{schema: schema, object: object}}
}

// ScheduleGrantTarget returns a GrantTarget for schedule schema.object, or zero if invalid.
func ScheduleGrantTarget(schema, object types.ValidName) GrantTarget {
	if !validGrantObject(schema, object) {
		return GrantTarget{}
	}
	return GrantTarget{impl: scheduleGrantTarget{schema: schema, object: object}}
}

// EventGrantTarget returns a GrantTarget for event schema.object, or zero if invalid.
func EventGrantTarget(schema, object types.ValidName) GrantTarget {
	if !validGrantObject(schema, object) {
		return GrantTarget{}
	}
	return GrantTarget{impl: eventGrantTarget{schema: schema, object: object}}
}

// ObjectGrantTarget builds the GrantTarget for a schema-scoped object kind.
func ObjectGrantTarget(kind GrantTargetKind, schema, object types.ValidName) (GrantTarget, bool) {
	var t GrantTarget
	switch kind {
	case GrantTargetTenantType:
		t = TenantTypeGrantTarget(schema, object)
	case GrantTargetTable:
		t = TableGrantTarget(schema, object)
	case GrantTargetStream:
		t = StreamGrantTarget(schema, object)
	case GrantTargetQueue:
		t = QueueGrantTarget(schema, object)
	case GrantTargetConsumer:
		t = ConsumerGrantTarget(schema, object)
	case GrantTargetSchedule:
		t = ScheduleGrantTarget(schema, object)
	case GrantTargetEvent:
		t = EventGrantTarget(schema, object)
	case GrantTargetUnspecified, GrantTargetInstance, GrantTargetSchema:
		return GrantTarget{}, false
	}
	return t, t.Valid()
}

// Valid reports whether t is a constructed GrantTarget.
func (t GrantTarget) Valid() bool { return t.impl != nil }

// Match dispatches exhaustively over t. Calling Match on a zero GrantTarget panics.
func (t GrantTarget) Match[R any](cases GrantTargetCases[R]) R {
	m := &grantTargetMatcher[R]{cases: cases}
	t.impl.acceptGrantTarget(m)
	return m.out
}

// Kind returns the GrantTargetKind of t, or GrantTargetUnspecified if invalid.
func (t GrantTarget) Kind() GrantTargetKind {
	if !t.Valid() {
		return GrantTargetUnspecified
	}
	return t.Match(GrantTargetCases[GrantTargetKind]{
		Instance:   func() GrantTargetKind { return GrantTargetInstance },
		Schema:     func(types.ValidName) GrantTargetKind { return GrantTargetSchema },
		TenantType: func(types.ValidName, types.ValidName) GrantTargetKind { return GrantTargetTenantType },
		Table:      func(types.ValidName, types.ValidName) GrantTargetKind { return GrantTargetTable },
		Stream:     func(types.ValidName, types.ValidName) GrantTargetKind { return GrantTargetStream },
		Queue:      func(types.ValidName, types.ValidName) GrantTargetKind { return GrantTargetQueue },
		Consumer:   func(types.ValidName, types.ValidName) GrantTargetKind { return GrantTargetConsumer },
		Schedule:   func(types.ValidName, types.ValidName) GrantTargetKind { return GrantTargetSchedule },
		Event:      func(types.ValidName, types.ValidName) GrantTargetKind { return GrantTargetEvent },
	})
}

// Locator returns the canonical target locator string: empty for instance,
// schema name for schema, and schema.object for schema-scoped objects.
func (t GrantTarget) Locator() string {
	if !t.Valid() {
		return ""
	}
	obj := func(s, o types.ValidName) string { return s.String() + "." + o.String() }
	return t.Match(GrantTargetCases[string]{
		Instance:   func() string { return "" },
		Schema:     func(s types.ValidName) string { return s.String() },
		TenantType: obj,
		Table:      obj,
		Stream:     obj,
		Queue:      obj,
		Consumer:   obj,
		Schedule:   obj,
		Event:      obj,
	})
}

// Ident returns a validated dberr.Ident for t.
func (t GrantTarget) Ident() dberr.Ident {
	if !t.Valid() {
		return dberr.Ident{}
	}
	obj := func(s, o types.ValidName) dberr.Ident {
		return dberr.Qualified(dberr.IdentOf(s), dberr.IdentOf(o))
	}
	return t.Match(GrantTargetCases[dberr.Ident]{
		Instance:   func() dberr.Ident { return dberr.Ident{} },
		Schema:     func(s types.ValidName) dberr.Ident { return dberr.IdentOf(s) },
		TenantType: obj,
		Table:      obj,
		Stream:     obj,
		Queue:      obj,
		Consumer:   obj,
		Schedule:   obj,
		Event:      obj,
	})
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
	if !g.Target.Valid() {
		return errors.New("grant record has invalid target")
	}
	kind := g.Target.Kind()
	if !PrivilegeAllowedOn(g.Privilege, kind) {
		name, _ := PrivilegeName(g.Privilege)
		return fmt.Errorf("privilege %s is not valid on %s", name, kind)
	}
	return nil
}

// TokenExpiry is the sealed set of updates ALTER TOKEN may apply to
// expires_at.
//
//sumtype:decl
type TokenExpiry interface {
	tokenExpiry()
}

// TokenExpiryKeep leaves expires_at unmodified.
type TokenExpiryKeep struct{}

// TokenExpiryClear clears expires_at to NULL.
type TokenExpiryClear struct{}

// TokenExpirySet updates expires_at to At.
type TokenExpirySet struct{ At time.Time }

func (TokenExpiryKeep) tokenExpiry()  {}
func (TokenExpiryClear) tokenExpiry() {}
func (TokenExpirySet) tokenExpiry()   {}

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
	{authz.PrivCreateSchema, targetMask(GrantTargetInstance)},
	{authz.PrivCreate, targetMask(GrantTargetSchema)},
	{authz.PrivAlter, targetMask(GrantTargetSchema)},
	{authz.PrivDrop, targetMask(GrantTargetSchema)},
	{authz.PrivAll, targetMask(GrantTargetSchema)},
	{authz.PrivAnyTenant, targetMask(GrantTargetTenantType)},
	{authz.PrivCrossTenantSelect, targetMask(GrantTargetTenantType)},
	{authz.PrivFence, targetMask(GrantTargetTenantType)},
	{authz.PrivPurge, targetMask(GrantTargetTenantType)},
	{authz.PrivSelect, targetMask(GrantTargetTable, GrantTargetStream, GrantTargetQueue, GrantTargetConsumer, GrantTargetSchedule, GrantTargetEvent)},
	{authz.PrivInsert, targetMask(GrantTargetTable, GrantTargetQueue, GrantTargetConsumer)},
	{authz.PrivUpdate, targetMask(GrantTargetTable)},
	{authz.PrivDelete, targetMask(GrantTargetTable, GrantTargetQueue, GrantTargetConsumer, GrantTargetSchedule)},
	{authz.PrivTruncate, targetMask(GrantTargetTable, GrantTargetStream, GrantTargetQueue, GrantTargetEvent)},
	{authz.PrivJob, targetMask(GrantTargetTable)},
	{authz.PrivEmit, targetMask(GrantTargetStream, GrantTargetQueue, GrantTargetEvent)},
	{authz.PrivEmitAsync, targetMask(GrantTargetStream, GrantTargetQueue)},
	{authz.PrivSubscribe, targetMask(GrantTargetStream)},
	{authz.PrivConsume, targetMask(GrantTargetQueue, GrantTargetConsumer, GrantTargetSchedule)},
	{authz.PrivRedrive, targetMask(GrantTargetQueue, GrantTargetConsumer, GrantTargetSchedule)},
	{authz.PrivPause, targetMask(GrantTargetQueue, GrantTargetConsumer, GrantTargetSchedule)},
	{authz.PrivTrigger, targetMask(GrantTargetSchedule)},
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
			m[sp.priv.String()] = sp
		}
		return m
	}()
)

// PrivilegeName returns the canonical SQL text of p.
func PrivilegeName(p authz.Privilege) (string, bool) {
	if _, ok := privByEnum[p]; !ok {
		return "", false
	}
	return p.String(), true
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
// for g. It returns an error when g is invalid.
func GrantKey(g GrantRecord) ([]byte, error) {
	if err := g.validate(); err != nil {
		return nil, fmt.Errorf("build grant key: %w", err)
	}
	priv, ok := PrivilegeName(g.Privilege)
	if !ok {
		return nil, fmt.Errorf("build grant key: unknown privilege %d", uint8(g.Privilege))
	}
	locator := g.Target.Locator()
	tag := keys.Grant.Tag()
	out := make([]byte, 0, len(tag)+len(g.Role.String())+1+1+len(locator)+1+len(priv))
	out = append(out, tag...)
	out = append(out, g.Role.String()...)
	out = append(out, 0)
	out = append(out, byte(g.Target.Kind()))
	out = append(out, locator...)
	out = append(out, 0)
	return append(out, priv...), nil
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
		return InstanceGrantTarget(), nil
	case GrantTargetSchema:
		sn, err := types.ParseName("schema", locator)
		if err != nil {
			return GrantTarget{}, err
		}
		return SchemaGrantTarget(sn), nil
	case GrantTargetTenantType, GrantTargetTable, GrantTargetStream, GrantTargetQueue, GrantTargetConsumer, GrantTargetSchedule, GrantTargetEvent:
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
		target, ok := ObjectGrantTarget(kind, sn, on)
		if !ok {
			return GrantTarget{}, fmt.Errorf("invalid %s grant target", kind)
		}
		return target, nil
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
	var wireRoleID uint64
	if id, ok := r.RoleID.Get(); ok {
		wireRoleID = uint64(id)
	}
	b, err := marshal(&internalv1.RoleRecord{
		Name:     r.Name.String(),
		BuiltIn:  r.BuiltIn,
		MemberOf: members,
		RoleId:   wireRoleID,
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
	var roleID opt.Val[ids.ObjectID]
	if rawID := msg.GetRoleId(); rawID != 0 {
		roleID = opt.Some(ids.ObjectID(rawID))
	}
	r := RoleRecord{Name: name, BuiltIn: msg.GetBuiltIn(), MemberOf: members, RoleID: roleID}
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
	priv, ok := PrivilegeName(g.Privilege)
	if !ok {
		return nil, fmt.Errorf("encode grant record: unknown privilege %d", uint8(g.Privilege))
	}
	type wireTarget struct {
		kind           GrantTargetKind
		schema, object string
	}
	obj := func(k GrantTargetKind) func(s, o types.ValidName) wireTarget {
		return func(s, o types.ValidName) wireTarget {
			return wireTarget{kind: k, schema: s.String(), object: o.String()}
		}
	}
	wt := g.Target.Match(GrantTargetCases[wireTarget]{
		Instance:   func() wireTarget { return wireTarget{kind: GrantTargetInstance} },
		Schema:     func(s types.ValidName) wireTarget { return wireTarget{kind: GrantTargetSchema, schema: s.String()} },
		TenantType: obj(GrantTargetTenantType),
		Table:      obj(GrantTargetTable),
		Stream:     obj(GrantTargetStream),
		Queue:      obj(GrantTargetQueue),
		Consumer:   obj(GrantTargetConsumer),
		Schedule:   obj(GrantTargetSchedule),
		Event:      obj(GrantTargetEvent),
	})
	b, err := marshal(&internalv1.GrantRecord{
		RoleName:   g.Role.String(),
		Privilege:  priv,
		TargetKind: grantTargetKindMessage(wt.kind),
		SchemaName: wt.schema,
		ObjectName: wt.object,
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
	rawSchema, rawObject := msg.GetSchemaName(), msg.GetObjectName()
	var target GrantTarget
	switch kind {
	case GrantTargetInstance:
		if rawSchema != "" || rawObject != "" {
			return GrantRecord{}, errors.New("decode grant record: instance grant target must not carry schema or object name")
		}
		target = InstanceGrantTarget()
	case GrantTargetSchema:
		if rawObject != "" {
			return GrantRecord{}, errors.New("decode grant record: schema grant target must not carry object name")
		}
		schema, err := types.ParseName("schema", rawSchema)
		if err != nil {
			return GrantRecord{}, fmt.Errorf("decode grant record: %w", err)
		}
		target = SchemaGrantTarget(schema)
	case GrantTargetTenantType, GrantTargetTable, GrantTargetStream, GrantTargetQueue, GrantTargetConsumer, GrantTargetSchedule, GrantTargetEvent:
		schema, err := types.ParseName("schema", rawSchema)
		if err != nil {
			return GrantRecord{}, fmt.Errorf("decode grant record: %w", err)
		}
		object, err := types.ParseName("object", rawObject)
		if err != nil {
			return GrantRecord{}, fmt.Errorf("decode grant record: %w", err)
		}
		target, ok = ObjectGrantTarget(kind, schema, object)
		if !ok {
			return GrantRecord{}, fmt.Errorf("decode grant record: invalid %s grant target", kind)
		}
	case GrantTargetUnspecified:
		return GrantRecord{}, fmt.Errorf("decode grant record: unknown grant target kind %d", uint8(kind))
	}
	g := GrantRecord{
		Role:      role,
		Privilege: priv,
		Target:    target,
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
