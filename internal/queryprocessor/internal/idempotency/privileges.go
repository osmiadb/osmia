package idempotency

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
)

// recordPrivilegesBit marks a 0x05 idempotency record that carries an encoded
// required-privilege list immediately after the leader time fields. Every new
// record sets this bit (encoding uvarint(0) when zero privileges are required).
const recordPrivilegesBit byte = 0x40

// maxDecodePrivilegeListBytes is an internal corruption bound on the decoded
// privilege list section of a 0x05 record (including its leading count varint).
// Encoding relies on the transaction write size limit via RecordSize.
const maxDecodePrivilegeListBytes = 1 << 20

// PrivilegeTargetKind identifies the target shape of one persisted privilege.
type PrivilegeTargetKind uint8

const (
	PrivTargetAdmin      PrivilegeTargetKind = 1
	PrivTargetInstance   PrivilegeTargetKind = 2
	PrivTargetSchema     PrivilegeTargetKind = 3
	PrivTargetTenantType PrivilegeTargetKind = 4
	PrivTargetTable      PrivilegeTargetKind = 5
	PrivTargetStream     PrivilegeTargetKind = 6
	PrivTargetQueue      PrivilegeTargetKind = 7
	PrivTargetConsumer   PrivilegeTargetKind = 8
	PrivTargetSchedule   PrivilegeTargetKind = 9
	PrivTargetSystemView PrivilegeTargetKind = 10
	PrivTargetEvent      PrivilegeTargetKind = 11
)

// PrivilegeEntry holds one persisted authorization requirement recorded in a
// 0x05 idempotency record. Its target is a sealed union so target-specific IDs
// cannot be omitted or combined across kinds.
type PrivilegeEntry struct {
	priv   authz.Privilege
	target privTarget
}

//sumtype:decl
type privTarget interface {
	acceptPrivTarget(privTargetVisitor)
}

type privTargetVisitor interface {
	admin()
	instance()
	schema(ids.ObjectID)
	tenantType(ids.TenantTypeID)
	object(PrivilegeTargetKind, ids.ObjectID, ids.ObjectID)
	systemView(systemviews.View)
}

type (
	privAdminTarget      struct{}
	privInstanceTarget   struct{}
	privSchemaTarget     struct{ schemaID ids.ObjectID }
	privTenantTypeTarget struct{ tenantTypeID ids.TenantTypeID }
	privObjectTarget     struct {
		kind     PrivilegeTargetKind
		schemaID ids.ObjectID
		objectID ids.ObjectID
	}
	privSystemViewTarget struct{ view systemviews.View }
)

func (privAdminTarget) acceptPrivTarget(v privTargetVisitor)        { v.admin() }
func (privInstanceTarget) acceptPrivTarget(v privTargetVisitor)     { v.instance() }
func (t privSchemaTarget) acceptPrivTarget(v privTargetVisitor)     { v.schema(t.schemaID) }
func (t privTenantTypeTarget) acceptPrivTarget(v privTargetVisitor) { v.tenantType(t.tenantTypeID) }
func (t privObjectTarget) acceptPrivTarget(v privTargetVisitor) {
	v.object(t.kind, t.schemaID, t.objectID)
}
func (t privSystemViewTarget) acceptPrivTarget(v privTargetVisitor) { v.systemView(t.view) }

// PrivilegeTargetCases handles every PrivilegeEntry target variant.
//
//exhaustruct:enforce
type PrivilegeTargetCases[R any] struct {
	Admin      func() R
	Instance   func(authz.Privilege) R
	Schema     func(authz.Privilege, ids.ObjectID) R
	TenantType func(authz.Privilege, ids.TenantTypeID) R
	Object     func(PrivilegeTargetKind, authz.Privilege, ids.ObjectID, ids.ObjectID) R
	SystemView func(systemviews.View) R
}

type privTargetMatcher[R any] struct {
	priv  authz.Privilege
	cases PrivilegeTargetCases[R]
	out   R
}

func (m *privTargetMatcher[R]) admin()                 { m.out = m.cases.Admin() }
func (m *privTargetMatcher[R]) instance()              { m.out = m.cases.Instance(m.priv) }
func (m *privTargetMatcher[R]) schema(id ids.ObjectID) { m.out = m.cases.Schema(m.priv, id) }
func (m *privTargetMatcher[R]) tenantType(id ids.TenantTypeID) {
	m.out = m.cases.TenantType(m.priv, id)
}
func (m *privTargetMatcher[R]) object(k PrivilegeTargetKind, schemaID, objectID ids.ObjectID) {
	m.out = m.cases.Object(k, m.priv, schemaID, objectID)
}
func (m *privTargetMatcher[R]) systemView(v systemviews.View) { m.out = m.cases.SystemView(v) }

// Match dispatches exhaustively over e. Calling Match on a zero entry panics.
func (e PrivilegeEntry) Match[R any](cases PrivilegeTargetCases[R]) R {
	m := &privTargetMatcher[R]{priv: e.priv, cases: cases}
	e.target.acceptPrivTarget(m)
	return m.out
}

// Valid reports whether e is a constructed, valid PrivilegeEntry.
func (e PrivilegeEntry) Valid() bool {
	if e.target == nil {
		return false
	}
	return e.Match(PrivilegeTargetCases[bool]{
		Admin:    func() bool { return e.priv == authz.PrivUnspecified },
		Instance: func(p authz.Privilege) bool { return p.Valid() },
		Schema:   func(p authz.Privilege, id ids.ObjectID) bool { return p.Valid() && id != 0 },
		TenantType: func(p authz.Privilege, id ids.TenantTypeID) bool {
			return p.Valid() && id != 0
		},
		Object: func(k PrivilegeTargetKind, p authz.Privilege, schemaID, objectID ids.ObjectID) bool {
			return isObjectTargetKind(k) && p.Valid() && schemaID != 0 && objectID != 0
		},
		SystemView: func(v systemviews.View) bool {
			return e.priv == authz.PrivSelect && v != (systemviews.View{})
		},
	})
}

func isObjectTargetKind(k PrivilegeTargetKind) bool {
	switch k {
	case PrivTargetTable, PrivTargetStream, PrivTargetQueue, PrivTargetConsumer, PrivTargetSchedule, PrivTargetEvent:
		return true
	case PrivTargetAdmin, PrivTargetInstance, PrivTargetSchema, PrivTargetTenantType, PrivTargetSystemView:
		return false
	default:
		return false
	}
}

// AdminPrivilege returns a PrivilegeEntry requiring the admin role.
func AdminPrivilege() PrivilegeEntry {
	return PrivilegeEntry{target: privAdminTarget{}}
}

// InstancePrivilege returns an instance-wide PrivilegeEntry.
func InstancePrivilege(priv authz.Privilege) PrivilegeEntry {
	return PrivilegeEntry{priv: priv, target: privInstanceTarget{}}
}

// SchemaPrivilege returns a schema-scoped PrivilegeEntry for schemaID.
func SchemaPrivilege(priv authz.Privilege, schemaID ids.ObjectID) PrivilegeEntry {
	return PrivilegeEntry{priv: priv, target: privSchemaTarget{schemaID: schemaID}}
}

// TenantTypePrivilege returns a tenant-type-scoped PrivilegeEntry.
func TenantTypePrivilege(priv authz.Privilege, tenantTypeID ids.TenantTypeID) PrivilegeEntry {
	return PrivilegeEntry{priv: priv, target: privTenantTypeTarget{tenantTypeID: tenantTypeID}}
}

// ObjectPrivilege returns an object-scoped PrivilegeEntry for kind, schemaID, and objectID.
func ObjectPrivilege(kind PrivilegeTargetKind, priv authz.Privilege, schemaID, objectID ids.ObjectID) PrivilegeEntry {
	if !isObjectTargetKind(kind) {
		return PrivilegeEntry{}
	}
	return PrivilegeEntry{
		priv:   priv,
		target: privObjectTarget{kind: kind, schemaID: schemaID, objectID: objectID},
	}
}

// SystemViewPrivilege returns a SELECT PrivilegeEntry for system view v.
func SystemViewPrivilege(v systemviews.View) PrivilegeEntry {
	return PrivilegeEntry{priv: authz.PrivSelect, target: privSystemViewTarget{view: v}}
}

var allSystemViews = systemviews.All()

func lookupSystemViewBytes(name []byte) (systemviews.View, bool) {
	if !utf8.Valid(name) {
		return systemviews.View{}, false
	}
	for _, v := range allSystemViews {
		if v.Name() == string(name) {
			return v, true
		}
	}
	return systemviews.View{}, false
}

func appendPrivilegeEntry(dst []byte, e PrivilegeEntry) []byte {
	return e.Match(PrivilegeTargetCases[[]byte]{
		Admin: func() []byte {
			return append(dst, byte(PrivTargetAdmin), 0)
		},
		Instance: func(p authz.Privilege) []byte {
			return append(dst, byte(PrivTargetInstance), byte(p))
		},
		Schema: func(p authz.Privilege, schemaID ids.ObjectID) []byte {
			dst = append(dst, byte(PrivTargetSchema), byte(p))
			return binary.AppendUvarint(dst, uint64(schemaID))
		},
		TenantType: func(p authz.Privilege, tenantTypeID ids.TenantTypeID) []byte {
			dst = append(dst, byte(PrivTargetTenantType), byte(p))
			return binary.AppendUvarint(dst, uint64(tenantTypeID))
		},
		Object: func(k PrivilegeTargetKind, p authz.Privilege, schemaID, objectID ids.ObjectID) []byte {
			dst = append(dst, byte(k), byte(p))
			dst = binary.AppendUvarint(dst, uint64(schemaID))
			return binary.AppendUvarint(dst, uint64(objectID))
		},
		SystemView: func(v systemviews.View) []byte {
			name := v.Name()
			dst = append(dst, byte(PrivTargetSystemView), byte(authz.PrivSelect))
			dst = binary.AppendUvarint(dst, uint64(len(name)))
			return append(dst, name...)
		},
	})
}

// CanonicalKey returns the canonical encoded bytes of a valid PrivilegeEntry
// suitable for deduplicating entries in a set.
func (e PrivilegeEntry) CanonicalKey() (string, error) {
	if !e.Valid() {
		return "", errors.New("encode idempotency privilege entry: invalid entry")
	}
	return string(appendPrivilegeEntry(nil, e)), nil
}

// EncodePrivileges validates, sorts in canonical byte order, deduplicates, and
// encodes entries with a leading canonical uvarint count. An empty slice
// encodes as []byte{0}. Record write size limits are enforced by the
// transaction write account via RecordSize.
func EncodePrivileges(entries []PrivilegeEntry) ([]byte, error) {
	if len(entries) == 0 {
		return []byte{0}, nil
	}
	raw := make([][]byte, 0, len(entries))
	for i, e := range entries {
		if !e.Valid() {
			return nil, fmt.Errorf("encode idempotency privilege entry %d: invalid entry", i)
		}
		raw = append(raw, appendPrivilegeEntry(nil, e))
	}
	slices.SortFunc(raw, bytes.Compare)
	raw = slices.CompactFunc(raw, bytes.Equal)
	total := uvarintLen(uint64(len(raw)))
	for _, b := range raw {
		total += len(b)
	}
	out := make([]byte, 0, total)
	out = binary.AppendUvarint(out, uint64(len(raw)))
	for _, b := range raw {
		out = append(out, b...)
	}
	return out, nil
}

func uvarintLen(v uint64) int {
	var buf [binary.MaxVarintLen64]byte
	return binary.PutUvarint(buf[:], v)
}

func decodeCanonicalUvarint(b []byte) (uint64, int, error) {
	v, n := binary.Uvarint(b)
	if n == 0 {
		return 0, 0, errors.New("decode the privileges of an idempotency key: truncated varint")
	}
	if n < 0 {
		return 0, 0, errors.New("decode the privileges of an idempotency key: varint overflows uint64")
	}
	if n > 1 && b[n-1] == 0 {
		return 0, 0, errors.New("decode the privileges of an idempotency key: non-canonical varint")
	}
	return v, n, nil
}

func decodePrivileges(b []byte) ([]PrivilegeEntry, int, error) {
	count, n, err := decodeCanonicalUvarint(b)
	if err != nil {
		return nil, 0, err
	}
	at := n
	if at > maxDecodePrivilegeListBytes {
		return nil, 0, fmt.Errorf("decode the privileges of an idempotency key: encoded list exceeds %d bytes", maxDecodePrivilegeListBytes)
	}
	if count == 0 {
		return nil, at, nil
	}
	// Each entry occupies at least 2 bytes (target kind + privilege).
	remaining := min(len(b), maxDecodePrivilegeListBytes) - at
	if count > uint64(remaining)/2 {
		return nil, 0, fmt.Errorf("decode the privileges of an idempotency key: count %d exceeds remaining %d bytes", count, remaining)
	}
	entries := make([]PrivilegeEntry, 0, int(count))
	var prev []byte
	for i := range count {
		entryStart := at
		if len(b)-at < 2 {
			return nil, 0, fmt.Errorf("decode the privileges of an idempotency key: entry %d is truncated", i)
		}
		kind := PrivilegeTargetKind(b[at])
		priv := authz.Privilege(b[at+1])
		at += 2
		var entry PrivilegeEntry
		switch kind {
		case PrivTargetAdmin:
			if priv != authz.PrivUnspecified {
				return nil, 0, fmt.Errorf("decode the privileges of an idempotency key: admin entry %d has privilege %d, want 0", i, priv)
			}
			entry = AdminPrivilege()
		case PrivTargetInstance:
			if !priv.Valid() {
				return nil, 0, fmt.Errorf("decode the privileges of an idempotency key: instance entry %d has invalid privilege %d", i, priv)
			}
			entry = InstancePrivilege(priv)
		case PrivTargetSchema:
			if !priv.Valid() {
				return nil, 0, fmt.Errorf("decode the privileges of an idempotency key: schema entry %d has invalid privilege %d", i, priv)
			}
			id, vn, verr := decodeCanonicalUvarint(b[at:])
			if verr != nil {
				return nil, 0, verr
			}
			if id == 0 {
				return nil, 0, fmt.Errorf("decode the privileges of an idempotency key: schema entry %d has zero schema ID", i)
			}
			at += vn
			entry = SchemaPrivilege(priv, ids.ObjectID(id))
		case PrivTargetTenantType:
			if !priv.Valid() {
				return nil, 0, fmt.Errorf("decode the privileges of an idempotency key: tenant type entry %d has invalid privilege %d", i, priv)
			}
			id, vn, verr := decodeCanonicalUvarint(b[at:])
			if verr != nil {
				return nil, 0, verr
			}
			if id == 0 {
				return nil, 0, fmt.Errorf("decode the privileges of an idempotency key: tenant type entry %d has zero tenant type ID", i)
			}
			at += vn
			entry = TenantTypePrivilege(priv, ids.TenantTypeID(id))
		case PrivTargetTable, PrivTargetStream, PrivTargetQueue, PrivTargetConsumer, PrivTargetSchedule, PrivTargetEvent:
			if !priv.Valid() {
				return nil, 0, fmt.Errorf("decode the privileges of an idempotency key: object entry %d has invalid privilege %d", i, priv)
			}
			schemaID, vn, verr := decodeCanonicalUvarint(b[at:])
			if verr != nil {
				return nil, 0, verr
			}
			if schemaID == 0 {
				return nil, 0, fmt.Errorf("decode the privileges of an idempotency key: object entry %d has zero schema ID", i)
			}
			at += vn
			objID, vn, verr := decodeCanonicalUvarint(b[at:])
			if verr != nil {
				return nil, 0, verr
			}
			if objID == 0 {
				return nil, 0, fmt.Errorf("decode the privileges of an idempotency key: object entry %d has zero object ID", i)
			}
			at += vn
			entry = ObjectPrivilege(kind, priv, ids.ObjectID(schemaID), ids.ObjectID(objID))
		case PrivTargetSystemView:
			if priv != authz.PrivSelect {
				return nil, 0, fmt.Errorf("decode the privileges of an idempotency key: system view entry %d has privilege %d, want SELECT", i, priv)
			}
			nameLen, vn, verr := decodeCanonicalUvarint(b[at:])
			if verr != nil {
				return nil, 0, verr
			}
			at += vn
			if nameLen > uint64(len(b)-at) {
				return nil, 0, fmt.Errorf("decode the privileges of an idempotency key: system view entry %d name length %d exceeds %d remaining bytes", i, nameLen, len(b)-at)
			}
			view, ok := lookupSystemViewBytes(b[at : at+int(nameLen)])
			if !ok {
				return nil, 0, fmt.Errorf("decode the privileges of an idempotency key: system view entry %d names an unknown system view", i)
			}
			at += int(nameLen)
			entry = SystemViewPrivilege(view)
		default:
			return nil, 0, fmt.Errorf("decode the privileges of an idempotency key: entry %d has invalid target kind %d", i, kind)
		}
		if at > maxDecodePrivilegeListBytes {
			return nil, 0, fmt.Errorf("decode the privileges of an idempotency key: encoded list exceeds %d bytes", maxDecodePrivilegeListBytes)
		}
		cur := b[entryStart:at]
		if i > 0 {
			switch bytes.Compare(prev, cur) {
			case 0:
				return nil, 0, fmt.Errorf("decode the privileges of an idempotency key: duplicate privilege entry at index %d", i)
			case 1:
				return nil, 0, fmt.Errorf("decode the privileges of an idempotency key: privilege entries are not strictly sorted at index %d", i)
			}
		}
		prev = cur
		entries = append(entries, entry)
	}
	return entries, at, nil
}
