package catalog

import (
	"fmt"
	"math"

	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// Descriptor is the definition of one object: a *Namespace, a *NominalType, a
// *Table, a *Stream, or a *Consumer.
type Descriptor interface {
	// Object returns the kind and the ID of the object.
	Object() NameTarget
	validate() error
}

// Namespace is the definition of a namespace.
type Namespace struct {
	// ID is the object ID of the namespace. It is the part of the descriptor
	// key, and not a part of the value.
	ID ObjectID
}

// Object returns the kind and the ID of the namespace.
func (n *Namespace) Object() NameTarget { return NameTarget{Kind: KindNamespace, ID: n.ID} }

func (n *Namespace) validate() error {
	if n.ID == 0 {
		return fmt.Errorf("the namespace has the object ID 0")
	}
	return nil
}

// ColumnID is the ID of a column in its table. The table gives the IDs from
// 1 up, and never gives an ID twice, also after the column is dropped. A row
// holds the value of a column under its ID.
type ColumnID uint32

// IndexID is the ID of an index in its table, given like a ColumnID.
type IndexID uint32

// ConstraintID is the ID of a constraint in its table, given like a
// ColumnID. The primary key is a constraint.
type ConstraintID uint32

// LinkID is the ID of a table-level LINK in its table, given like a ColumnID.
type LinkID uint32

// KeyVersion is a version of the encoding of keys: of the keys of the rows
// of a table, or of the keys of the entries of an index or of a unique
// constraint. A table, an index, and a unique constraint each keep the
// version that they have when they are created.
type KeyVersion uint32

// KeyVersion1 is the first version of the encoding of the keys.
//
// After the tag and the table ID, the key of a row of a table with a tenant
// column has the tenant ID of the row. Then the key has the value of each
// column of the primary key, in the order of the key, each in the encoding
// that internal/format/keyspace gives to its kind.
//
// After the tag, the table ID, and the ID of the index or of the
// constraint, the key of an entry has the tenant ID of the row when the
// table has a tenant column. Then it has the value of each column of the
// entry in the order of the key, each with a mark of NULL, and inverted for
// a column in descending order. Then it has the values of the primary key
// of the row, as the key of the row has them. Package
// internal/format/keyspace gives the encoding of the values of an entry.
const KeyVersion1 KeyVersion = 1

// NewTableKeyVersion is the version of the encoding of the keys of the rows
// that a new table gets.
const NewTableKeyVersion = KeyVersion1

// Table is the definition of a table.
type Table struct {
	// ID is the object ID of the table. It is the part of the descriptor key,
	// and not a part of the value.
	ID ObjectID
	// Columns are the columns of the table, in the order of the table.
	Columns []Column
	// PrimaryKey is the primary key of the table.
	PrimaryKey PrimaryKey
	// KeyVersion is the version of the encoding of the keys of the rows.
	KeyVersion KeyVersion
	// MaxColumnID, MaxIndexID, and MaxConstraintID are the highest IDs that
	// the table gave to a column, to an index, and to a constraint. They only
	// grow. 0 is the value before the table gives the first ID.
	MaxColumnID     ColumnID
	MaxIndexID      IndexID
	MaxConstraintID ConstraintID
	// TenantColumn is the ID of the tenant column: the column of TENANT KEY.
	// It is 0 when the table has no TENANT KEY. The tenant column decides the
	// tenant of each row, and the table never changes it.
	TenantColumn ColumnID
	// Indexes are the secondary indexes, Uniques the unique constraints, and
	// Checks the CHECK constraints of the table, each in the order of their
	// IDs. The primary key is not among them.
	Indexes []Index
	Uniques []Unique
	Checks  []Check
	// RefKeys are the keys of the REF columns whose values the primary key
	// does not begin with, in the order of their IDs: one for each such
	// column. IncomingLinks are the REF columns of the tables that point to
	// t, in the order of their tables and their columns.
	RefKeys       []RefKey
	IncomingLinks []IncomingLink
	// AppendOnly is true for an Append-Only table. Its rows are in the
	// Columnar Store, so it has no primary key, no unique constraint, no REF
	// column, and no AUTO_INCREMENT column, and no table points to it. Its
	// indexes have no entries in the KV Store, so they have the key version
	// 0.
	AppendOnly bool
	// TimeIndexColumn is the ID of the column of TIME INDEX of an
	// Append-Only table, or 0 for another table. The column is a TIMESTAMP
	// that does not allow NULL and is not generated.
	TimeIndexColumn ColumnID
	// TTLInterval is the length of the TTL of an Append-Only table, at least
	// AppendOnlyTTLMinMicros, or the zero Interval when the table has no TTL.
	TTLInterval timeval.Interval
	// Shared is true for a SHARED standard table readable from tenanted
	// requests on Shard 0. A table cannot declare both Shared and TenantColumn,
	// nor Shared and AppendOnly.
	Shared bool
	// MaxLinkID is the highest ID that the table gave to a table-level LINK.
	// It only grows. 0 is the value before the table gives the first ID.
	MaxLinkID LinkID
	// Links are the table-level LINK definitions of the table, in the order of
	// their IDs. IncomingTableLinks are the table-level LINKs of tables that
	// point to t, in the order of their tables and then link IDs.
	Links              []Link
	IncomingTableLinks []IncomingTableLink
}

// Column is the definition of one column of a table.
type Column struct {
	ID   ColumnID
	Name string
	// Type is the type of the column. Each field of a Struct in it has an
	// ID from 1 to MaxFieldID, and no two have the same ID.
	Type types.Type
	// MaxFieldID is the highest ID that the column gave to a field of a
	// Struct in its type. It only grows, so that an ID that the column gave
	// once goes to no other field. 0 is the value before the column gives
	// the first ID.
	MaxFieldID types.FieldID
	// Default is the expression of DEFAULT, which an INSERT evaluates for
	// the column when it does not name it, or nil. Generated is the
	// expression of AS (...) STORED, from which each write computes the
	// value of the column, or nil. AutoIncrement is true for an
	// AUTO_INCREMENT column. A column has at most one of the three.
	Default, Generated *Expression
	AutoIncrement      bool
	// HasOriginDefault is true for a column that ALTER TABLE ... ADD COLUMN
	// added, and false for a column of CREATE TABLE. OriginDefault is then
	// the value of the column in the rows that were there when the column
	// was added: a row with no field of the column has it. OriginDefault is
	// empty for NULL. For another value, it holds the bytes of the field of
	// the value in a row after the column ID: the unsigned varint of the
	// size of the payload plus 1, and then the payload. No statement changes
	// OriginDefault after ADD COLUMN.
	HasOriginDefault bool
	OriginDefault    []byte
}

// PrimaryKey is the primary key of a table.
type PrimaryKey struct {
	// ID is the ID of the constraint.
	ID   ConstraintID
	Name string
	// Columns are the IDs of the columns of the key, in the order of the key.
	Columns []ColumnID
}

// NewTable returns the definition of a new table with the object ID id, with
// no column and no primary key.
func NewTable(id ObjectID) *Table {
	return &Table{ID: id, KeyVersion: NewTableKeyVersion}
}

// Object returns the kind and the ID of the table.
func (t *Table) Object() NameTarget { return NameTarget{Kind: KindTable, ID: t.ID} }

// AddColumn adds a column with the name and the type to the end of the
// columns of t. The column gets the ID after t.MaxColumnID, and each field
// of a Struct in typ gets an ID of the column, from 1 up. AddColumn fails
// when t has given the highest ColumnID.
func (t *Table) AddColumn(name string, typ types.Type) (ColumnID, error) {
	if t.MaxColumnID == math.MaxUint32 {
		return 0, fmt.Errorf("add the column %q to the table %d: the table has given every column ID up to %d", name, t.ID, t.MaxColumnID)
	}
	typ, maxField, err := typ.GiveFieldIDs(0)
	if err != nil {
		return 0, fmt.Errorf("add the column %q to the table %d: %w", name, t.ID, err)
	}
	t.MaxColumnID++
	t.Columns = append(t.Columns, Column{ID: t.MaxColumnID, Name: name, Type: typ, MaxFieldID: maxField})
	return t.MaxColumnID, nil
}

// SetPrimaryKey makes the columns columns, in that order, the primary key of
// t, with the name name. The key gets the constraint ID after
// t.MaxConstraintID. SetPrimaryKey fails when t has a primary key, or when t
// has given the highest ConstraintID. EncodeDescriptor checks the columns.
func (t *Table) SetPrimaryKey(name string, columns []ColumnID) error {
	if t.PrimaryKey.ID != 0 {
		return fmt.Errorf("set the primary key %q of the table %d: the table has the primary key %q", name, t.ID, t.PrimaryKey.Name)
	}
	if t.MaxConstraintID == math.MaxUint32 {
		return fmt.Errorf("set the primary key %q of the table %d: the table has given every constraint ID up to %d", name, t.ID, t.MaxConstraintID)
	}
	t.MaxConstraintID++
	t.PrimaryKey = PrimaryKey{ID: t.MaxConstraintID, Name: name, Columns: append([]ColumnID{}, columns...)}
	return nil
}

// HasTenant reports whether t has a tenant column. The keys of the rows of
// such a table have a tenant ID.
func (t *Table) HasTenant() bool { return t.TenantColumn != 0 }

// ColumnIndex returns the position of the column id in t.Columns. found is
// false when t has no such column.
func (t *Table) ColumnIndex(id ColumnID) (i int, found bool) {
	for i, c := range t.Columns {
		if c.ID == id {
			return i, true
		}
	}
	return 0, false
}

// ColumnIndexByName returns the position of the column name in t.Columns. found
// is false when t has no such column.
func (t *Table) ColumnIndexByName(name string) (i int, found bool) {
	for i, c := range t.Columns {
		if c.Name == name {
			return i, true
		}
	}
	return 0, false
}

// validate checks that t is a definition that a build can read and write:
// each ID is given and unique, each name is set and unique, each type and
// the key version are known, the primary key of a table that is not
// Append-Only has at least one column, each a column of t of a type with an
// order that does not allow NULL, and the tenant column, when t has one, is
// a column of t of a kind that a tenant column can have, which does not
// allow NULL. An Append-Only table meets the rules of validateAppendOnly,
// and another table has no TIME INDEX and no TTL. The columns, the indexes,
// and the constraints also meet the rules of validateColumn,
// validateIndexes, and validateConstraints.
func (t *Table) validate() error {
	if t.ID == 0 {
		return fmt.Errorf("the table has the object ID 0")
	}
	if t.KeyVersion != KeyVersion1 {
		return fmt.Errorf("the table %d has the key version %d, which this build does not know", t.ID, t.KeyVersion)
	}
	for i, c := range t.Columns {
		switch {
		case c.ID == 0 || c.ID > t.MaxColumnID:
			return fmt.Errorf("the column %q of the table %d has the ID %d, which is not from 1 to the highest column ID %d", c.Name, t.ID, c.ID, t.MaxColumnID)
		case c.Name == "":
			return fmt.Errorf("the column %d of the table %d has no name", c.ID, t.ID)
		case !c.Type.Complete():
			return fmt.Errorf("the column %q of the table %d has no type", c.Name, t.ID)
		}
		if err := checkFieldIDs(c.Type, c.MaxFieldID, map[types.FieldID]bool{}); err != nil {
			return fmt.Errorf("the column %q of the table %d: %w", c.Name, t.ID, err)
		}
		if err := t.validateColumn(c); err != nil {
			return err
		}
		for _, d := range t.Columns[:i] {
			if d.ID == c.ID {
				return fmt.Errorf("the table %d has two columns with the ID %d", t.ID, c.ID)
			}
			if d.Name == c.Name {
				return fmt.Errorf("the table %d has two columns with the name %q", t.ID, c.Name)
			}
		}
	}
	if t.AppendOnly {
		if err := t.validateAppendOnly(); err != nil {
			return err
		}
	} else {
		if t.TimeIndexColumn != 0 || t.TTLInterval != (timeval.Interval{}) {
			return fmt.Errorf("the table %d is not an Append-Only table, and has a TIME INDEX or a TTL", t.ID)
		}
		if err := t.validatePrimaryKey(); err != nil {
			return err
		}
	}
	if t.HasTenant() {
		if t.Shared {
			return fmt.Errorf("the table %d declares both TENANT KEY and SHARED", t.ID)
		}
		c, found := t.ColumnIndex(t.TenantColumn)
		switch {
		case !found:
			return fmt.Errorf("the table %d has the tenant column ID %d, which is no column of the table", t.ID, t.TenantColumn)
		case !tenant.ColumnKind(t.Columns[c].Type.ValueType().Kind()):
			return fmt.Errorf("the tenant column %q of the table %d has the type %s, which a tenant column does not have", t.Columns[c].Name, t.ID, t.Columns[c].Type)
		case t.Columns[c].Type.Nullable():
			return fmt.Errorf("the tenant column %q of the table %d allows NULL", t.Columns[c].Name, t.ID)
		}
	}
	if err := t.validateIndexes(); err != nil {
		return err
	}
	if err := t.validateLinks(); err != nil {
		return err
	}
	return t.validateConstraints()
}

// validatePrimaryKey checks the primary key of t, which is not an
// Append-Only table: it has a constraint ID and a name, and at least one
// column, each a column of t once, of a type with an order that does not
// allow NULL.
func (t *Table) validatePrimaryKey() error {
	pk := t.PrimaryKey
	switch {
	case pk.ID == 0 || pk.ID > t.MaxConstraintID:
		return fmt.Errorf("the primary key %q of the table %d has the constraint ID %d, which is not from 1 to the highest constraint ID %d", pk.Name, t.ID, pk.ID, t.MaxConstraintID)
	case pk.Name == "":
		return fmt.Errorf("the primary key of the table %d has no name", t.ID)
	case len(pk.Columns) == 0:
		return fmt.Errorf("the primary key %q of the table %d has no column", pk.Name, t.ID)
	}
	for i, id := range pk.Columns {
		c, found := t.ColumnIndex(id)
		switch {
		case !found:
			return fmt.Errorf("the primary key %q of the table %d has the column ID %d, which is no column of the table", pk.Name, t.ID, id)
		case t.Columns[c].Type.Nullable():
			return fmt.Errorf("the primary key %q of the table %d has the column %q, which allows NULL", pk.Name, t.ID, t.Columns[c].Name)
		case !t.Columns[c].Type.Keyable():
			return fmt.Errorf("the primary key %q of the table %d has the column %q of the type %s, which a primary key does not have", pk.Name, t.ID, t.Columns[c].Name, t.Columns[c].Type)
		}
		for _, other := range pk.Columns[:i] {
			if other == id {
				return fmt.Errorf("the primary key %q of the table %d has the column %q twice", pk.Name, t.ID, t.Columns[c].Name)
			}
		}
	}
	return nil
}

// validateAppendOnly checks the rules of t, an Append-Only table: it has no
// primary key, no unique constraint, no REF column and no key of one, no
// AUTO_INCREMENT column, and no table points to it. Its TIME INDEX is a
// TIMESTAMP column of t that does not allow NULL and is not generated, and
// its TTL, when it has one, is at least AppendOnlyTTLMinMicros.
func (t *Table) validateAppendOnly() error {
	switch {
	case t.PrimaryKey.ID != 0 || t.PrimaryKey.Name != "" || len(t.PrimaryKey.Columns) > 0:
		return fmt.Errorf("the Append-Only table %d has a primary key", t.ID)
	case len(t.Uniques) > 0:
		return fmt.Errorf("the Append-Only table %d has %d unique constraints", t.ID, len(t.Uniques))
	case len(t.RefKeys) > 0 || len(t.IncomingLinks) > 0:
		return fmt.Errorf("the Append-Only table %d has %d keys of REF columns and %d links that point to it", t.ID, len(t.RefKeys), len(t.IncomingLinks))
	case t.Shared:
		return fmt.Errorf("the Append-Only table %d declares SHARED", t.ID)
	case len(t.Links) > 0 || len(t.IncomingTableLinks) > 0:
		return fmt.Errorf("the Append-Only table %d has %d links and %d incoming links", t.ID, len(t.Links), len(t.IncomingTableLinks))
	}
	for _, c := range t.Columns {
		switch {
		case c.AutoIncrement:
			return fmt.Errorf("the Append-Only table %d has the AUTO_INCREMENT column %q", t.ID, c.Name)
		case c.IsLink():
			return fmt.Errorf("the Append-Only table %d has the REF column %q", t.ID, c.Name)
		}
	}
	i, found := t.ColumnIndex(t.TimeIndexColumn)
	switch {
	case !found:
		return fmt.Errorf("the Append-Only table %d has the TIME INDEX column ID %d, which is no column of the table", t.ID, t.TimeIndexColumn)
	case t.Columns[i].Type.ValueType().Kind() != types.Timestamp || t.Columns[i].Type.Nullable():
		return fmt.Errorf("the TIME INDEX column %q of the Append-Only table %d has the type %s, and a TIME INDEX column is TIMESTAMP without NULL", t.Columns[i].Name, t.ID, t.Columns[i].Type)
	case t.Columns[i].Generated != nil:
		return fmt.Errorf("the TIME INDEX column %q of the Append-Only table %d is generated", t.Columns[i].Name, t.ID)
	}
	if ttl := t.TTLInterval.Micros(); ttl != 0 && ttl < AppendOnlyTTLMinMicros {
		return fmt.Errorf("the Append-Only table %d has a TTL of %d microseconds, shorter than the shortest TTL of %d microseconds", t.ID, ttl, AppendOnlyTTLMinMicros)
	}
	return nil
}

// checkFieldIDs checks the IDs of the fields of each Struct in typ, the
// type of a column whose highest field ID is maxID: each ID is from 1 to
// maxID, seen has no ID twice, and the IDs of the fields of a Struct grow
// in the order of the fields, which is the order of their values in a row. seen holds the IDs of the column that
// the check has met.
func checkFieldIDs(typ types.Type, maxID types.FieldID, seen map[types.FieldID]bool) error {
	// The other kinds hold no Struct.
	//exhaustive:ignore
	switch typ.Kind() {
	case types.Array:
		return checkFieldIDs(typ.Elem(), maxID, seen)
	case types.Map:
		return checkFieldIDs(typ.Value(), maxID, seen)
	case types.Struct:
		var last types.FieldID
		for _, f := range typ.Fields() {
			switch {
			case f.ID == 0 || f.ID > maxID:
				return fmt.Errorf("the field %q has the ID %d, which is not from 1 to the highest field ID %d", f.Name, f.ID, maxID)
			case seen[f.ID]:
				return fmt.Errorf("two fields have the ID %d", f.ID)
			case f.ID < last:
				return fmt.Errorf("the field %q has the ID %d, after a field with the ID %d", f.Name, f.ID, last)
			}
			last = f.ID
			seen[f.ID] = true
			if err := checkFieldIDs(f.Type, maxID, seen); err != nil {
				return err
			}
		}
	}
	return nil
}

// EncodeDescriptor returns the value of the descriptor key of d. It fails
// when d is not a definition that a build can read and write.
func EncodeDescriptor(d Descriptor) ([]byte, error) {
	if d == nil {
		return nil, fmt.Errorf("encode a descriptor: the descriptor is nil")
	}
	if err := d.validate(); err != nil {
		return nil, fmt.Errorf("encode a descriptor: %w", err)
	}
	var msg internalv1.Descriptor
	switch d := d.(type) {
	case *Namespace:
		msg.Kind = &internalv1.Descriptor_Namespace{Namespace: &internalv1.NamespaceDescriptor{}}
	case *Table:
		msg.Kind = &internalv1.Descriptor_Table{Table: tableMessage(d)}
	case *Stream:
		msg.Kind = &internalv1.Descriptor_Stream{Stream: streamMessage(d)}
	case *Consumer:
		msg.Kind = &internalv1.Descriptor_Consumer{Consumer: consumerMessage(d)}
	case *NominalType:
		msg.Kind = &internalv1.Descriptor_NominalType{NominalType: nominalTypeMessage(d)}
	default:
		return nil, fmt.Errorf("encode a descriptor: the descriptor has the type %T, and the descriptors are the types *Namespace, *NominalType, *Table, *Stream, and *Consumer", d)
	}
	value, err := marshal(&msg)
	if err != nil {
		return nil, fmt.Errorf("encode the descriptor of the %s %d: %w", d.Object().Kind, d.Object().ID, err)
	}
	return value, nil
}

// tableMessage returns the message of the definition t.
func tableMessage(t *Table) *internalv1.TableDescriptor {
	msg := &internalv1.TableDescriptor{
		Columns: make([]*internalv1.ColumnDescriptor, len(t.Columns)),
		PrimaryKey: &internalv1.PrimaryKeyDescriptor{
			ConstraintId: uint32(t.PrimaryKey.ID),
			Name:         t.PrimaryKey.Name,
		},
		KeyVersion:        uint32(t.KeyVersion),
		MaxColumnId:       uint32(t.MaxColumnID),
		MaxIndexId:        uint32(t.MaxIndexID),
		MaxConstraintId:   uint32(t.MaxConstraintID),
		TenantColumnId:    uint32(t.TenantColumn),
		AppendOnly:        t.AppendOnly,
		TimeIndexColumnId: uint32(t.TimeIndexColumn),
		TtlIntervalMicros: t.TTLInterval.Micros(),
		IsShared:          t.Shared,
		MaxLinkId:         uint32(t.MaxLinkID),
	}
	for i, c := range t.Columns {
		msg.Columns[i] = &internalv1.ColumnDescriptor{
			Id:            uint32(c.ID),
			Name:          c.Name,
			Type:          typeMessage(c.Type),
			MaxFieldId:    uint32(c.MaxFieldID),
			DefaultValue:  expressionMessage(c.Default),
			Generated:     expressionMessage(c.Generated),
			AutoIncrement: c.AutoIncrement,

			HasOriginDefault:     c.HasOriginDefault,
			OriginDefaultPayload: c.OriginDefault,
		}
	}
	msg.PrimaryKey.ColumnIds = columnIDs(t.PrimaryKey.Columns)
	for _, ix := range t.Indexes {
		msg.Indexes = append(msg.Indexes, &internalv1.IndexDescriptor{
			IndexId:    uint32(ix.ID),
			ColumnId:   uint32(ix.Column),
			KeyVersion: uint32(ix.KeyVersion),
			IsExplicit: ix.Explicit,
		})
	}
	for _, u := range t.Uniques {
		msg.Uniques = append(msg.Uniques, &internalv1.UniqueDescriptor{ConstraintId: uint32(u.ID), Name: u.Name, ColumnIds: columnIDs(u.Columns), KeyVersion: uint32(u.KeyVersion)})
	}
	for _, c := range t.Checks {
		msg.Checks = append(msg.Checks, &internalv1.CheckDescriptor{ConstraintId: uint32(c.ID), Name: c.Name, Condition: expressionMessage(&c.Condition)})
	}
	for _, k := range t.RefKeys {
		msg.RefKeys = append(msg.RefKeys, &internalv1.RefKeyDescriptor{IndexId: uint32(k.ID), ColumnId: uint32(k.Column), KeyVersion: uint32(k.KeyVersion)})
	}
	for _, l := range t.IncomingLinks {
		msg.IncomingLinks = append(msg.IncomingLinks, &internalv1.IncomingLink{TableId: uint64(l.Table), ColumnId: uint32(l.Column), TableName: l.TableName})
	}
	for _, l := range t.Links {
		msg.Links = append(msg.Links, &internalv1.LinkDescriptor{
			Id:            uint32(l.ID),
			Name:          l.Name,
			ColumnIds:     columnIDs(l.Columns),
			TargetTableId: uint64(l.TargetTable),
			TargetSchema:  l.TargetSchema,
			TargetName:    l.TargetName,
		})
	}
	for _, l := range t.IncomingTableLinks {
		msg.IncomingTableLinks = append(msg.IncomingTableLinks, &internalv1.IncomingTableLink{
			TableId:   uint64(l.Table),
			LinkId:    uint32(l.Link),
			TableName: l.TableName,
			LinkName:  l.LinkName,
		})
	}
	return msg
}

// columnIDs returns ids as the IDs of a message.
func columnIDs(ids []ColumnID) []uint32 {
	out := make([]uint32, len(ids))
	for i, id := range ids {
		out[i] = uint32(id)
	}
	return out
}

// expressionMessage returns the message of the expression x, or nil when x
// is nil.
func expressionMessage(x *Expression) *internalv1.Expression {
	if x == nil {
		return nil
	}
	return &internalv1.Expression{Sql: x.SQL}
}

// expression returns the expression of the message msg, or nil when msg is
// nil.
func expression(msg *internalv1.Expression) *Expression {
	if msg == nil {
		return nil
	}
	return &Expression{SQL: msg.GetSql()}
}

// columnIDsOf returns the IDs of a message as column IDs, or nil when the
// message has none.
func columnIDsOf(ids []uint32) []ColumnID {
	if len(ids) == 0 {
		return nil
	}
	out := make([]ColumnID, len(ids))
	for i, id := range ids {
		out[i] = ColumnID(id)
	}
	return out
}

// typeKinds holds the kind of the message of each kind.
var typeKinds = map[types.Kind]internalv1.TypeKind{
	types.Int64:     internalv1.TypeKind_TYPE_KIND_INT64,
	types.String:    internalv1.TypeKind_TYPE_KIND_STRING,
	types.Bool:      internalv1.TypeKind_TYPE_KIND_BOOL,
	types.Uint64:    internalv1.TypeKind_TYPE_KIND_UINT64,
	types.Float64:   internalv1.TypeKind_TYPE_KIND_FLOAT64,
	types.Decimal:   internalv1.TypeKind_TYPE_KIND_DECIMAL,
	types.Bytes:     internalv1.TypeKind_TYPE_KIND_BYTES,
	types.UUID:      internalv1.TypeKind_TYPE_KIND_UUID,
	types.Timestamp: internalv1.TypeKind_TYPE_KIND_TIMESTAMP,
	types.Date:      internalv1.TypeKind_TYPE_KIND_DATE,
	types.Interval:  internalv1.TypeKind_TYPE_KIND_INTERVAL,
	types.JSON:      internalv1.TypeKind_TYPE_KIND_JSON,
	types.Array:     internalv1.TypeKind_TYPE_KIND_ARRAY,
	types.Struct:    internalv1.TypeKind_TYPE_KIND_STRUCT,
	types.Map:       internalv1.TypeKind_TYPE_KIND_MAP,
	types.Ref:       internalv1.TypeKind_TYPE_KIND_REF,
	types.Nominal:   internalv1.TypeKind_TYPE_KIND_NOMINAL,
}

// ColumnKind returns the kind of the type t as the internal encoding of the
// catalog numbers it: the kind of a column that the Columnar Store stores.
func ColumnKind(t types.Type) uint8 { return uint8(typeKinds[t.ValueType().Kind()]) }

// kindsOfMessages holds the kind of each kind of a message.
var kindsOfMessages = func() map[internalv1.TypeKind]types.Kind {
	m := make(map[internalv1.TypeKind]types.Kind, len(typeKinds))
	for k, mk := range typeKinds {
		m[mk] = k
	}
	return m
}()

// typeMessage returns the message of the type t, which is complete.
func typeMessage(t types.Type) *internalv1.ColumnType {
	msg := &internalv1.ColumnType{Kind: typeKinds[t.Kind()], Nullable: t.Nullable()}
	// The other kinds have no argument and no part.
	//exhaustive:ignore
	switch t.Kind() {
	case types.Decimal:
		msg.Precision, msg.Scale = uint32(t.Precision()), uint32(t.Scale())
	case types.Timestamp:
		msg.TimeZone, _ = t.Zone().Name()
	case types.Array:
		msg.Element = typeMessage(t.Elem())
	case types.Map:
		msg.Key, msg.Element = typeMessage(t.Key()), typeMessage(t.Value())
	case types.Struct:
		for _, f := range t.Fields() {
			msg.Fields = append(msg.Fields, &internalv1.StructField{Id: uint32(f.ID), Name: f.Name, Type: typeMessage(f.Type)})
		}
	case types.Ref:
		target := t.Target()
		msg.RefTableId, msg.RefTableName, msg.Element = target.ID, target.Name, typeMessage(t.KeyType())
	case types.Nominal:
		target := t.NominalTarget()
		base, ok := t.BaseType()
		if !ok {
			panic("catalog: encode unresolved nominal type " + t.String())
		}
		msg.NominalTypeId = target.ID
		msg.NominalSchemaName = target.Schema
		msg.NominalTypeName = target.Name
		msg.Element = typeMessage(base)
	}
	return msg
}

// columnType returns the type of the message msg. It fails when msg has a
// kind that this build does not know, or is not a type of the DB. The error
// of a type that breaks a rule has the reason of that rule.
func columnType(msg *internalv1.ColumnType) (types.Type, error) {
	kind, ok := kindsOfMessages[msg.GetKind()]
	if !ok {
		return types.Type{}, fmt.Errorf("the type has a kind that this build does not know")
	}
	var t types.Type
	var err error
	// The other kinds have no argument and no part: Of builds them.
	//exhaustive:ignore
	switch kind {
	case types.Decimal:
		t, err = types.DecimalOf(int(msg.GetPrecision()), int(msg.GetScale()))
	case types.Timestamp:
		var z timeval.Zone
		if name := msg.GetTimeZone(); name != "" {
			if z, err = timeval.LoadZone(name); err != nil {
				return types.Type{}, fmt.Errorf("the type has the time zone %q: %w", name, err)
			}
		}
		t = types.TimestampIn(z)
	case types.Array:
		var elem types.Type
		if elem, err = part(msg.GetElement(), "the elements of an Array"); err == nil {
			t, err = types.ArrayOf(elem)
		}
	case types.Map:
		var key, value types.Type
		if key, err = part(msg.GetKey(), "the keys of a Map"); err != nil {
			return types.Type{}, err
		}
		if value, err = part(msg.GetElement(), "the values of a Map"); err == nil {
			t, err = types.MapOf(key, value)
		}
	case types.Struct:
		fields := make([]types.Field, len(msg.GetFields()))
		for i, f := range msg.GetFields() {
			fields[i] = types.Field{Name: f.GetName(), ID: types.FieldID(f.GetId())}
			if fields[i].Type, err = part(f.GetType(), "the field "+f.GetName()); err != nil {
				return types.Type{}, err
			}
		}
		t, err = types.StructOf(fields)
	case types.Ref:
		t, err = refType(msg)
	case types.Nominal:
		t, err = nominalColumnType(msg)
	default:
		t = types.Of(kind)
	}
	if err != nil {
		return types.Type{}, err
	}
	if msg.GetNullable() {
		return types.NullableOf(t)
	}
	return t, nil
}

// nominalColumnType returns the Nominal type of the message msg. It fails when
// the nominal type has no identity or an invalid base scalar type.
func nominalColumnType(msg *internalv1.ColumnType) (types.Type, error) {
	target := types.NominalTarget{
		ID:     msg.GetNominalTypeId(),
		Schema: msg.GetNominalSchemaName(),
		Name:   msg.GetNominalTypeName(),
	}
	if target.ID == 0 || target.Schema == "" || target.Name == "" {
		return types.Type{}, fmt.Errorf("the nominal type has no ID, schema, or name")
	}
	base, err := part(msg.GetElement(), "the base type of a nominal type")
	if err != nil {
		return types.Type{}, err
	}
	if base.Nullable() || base.Kind() == types.Nominal || !base.Kind().Ordered() {
		return types.Type{}, fmt.Errorf("the nominal type %s has the base type %s, which is not a built-in ordered scalar type", target.FullName(), base)
	}
	return types.NominalOf(target, base), nil
}

// refType returns the REF of the message msg. It fails when the REF has no
// table, or a key of a type that a primary key does not have.
func refType(msg *internalv1.ColumnType) (types.Type, error) {
	target := types.RefTarget{ID: msg.GetRefTableId(), Name: msg.GetRefTableName()}
	if target.ID == 0 || target.Name == "" {
		return types.Type{}, fmt.Errorf("the REF has no table")
	}
	key, err := part(msg.GetElement(), "the keys of a REF")
	if err != nil {
		return types.Type{}, err
	}
	if key.Nullable() || !key.Kind().Ordered() {
		return types.Type{}, fmt.Errorf("the REF to %s has the key type %s, which a primary key does not have", target.Name, key)
	}
	return types.RefOf(target, key), nil
}

// part returns the type of the message msg of a part of a type, which what
// names. It fails when the part has no type.
func part(msg *internalv1.ColumnType, what string) (types.Type, error) {
	if msg == nil {
		return types.Type{}, fmt.Errorf("%s have no type", what)
	}
	return columnType(msg)
}

// DecodeDescriptor decodes the value of the descriptor key of the object id.
// It fails when the value is not the definition of an object that this build
// can read and write.
func DecodeDescriptor(id ObjectID, value []byte) (Descriptor, error) {
	var msg internalv1.Descriptor
	if err := unmarshal(value, &msg); err != nil {
		return nil, fmt.Errorf("decode the descriptor of the object %d: %w", id, err)
	}
	var d Descriptor
	switch kind := msg.GetKind().(type) {
	case *internalv1.Descriptor_Namespace:
		d = &Namespace{ID: id}
	case *internalv1.Descriptor_Table:
		t, err := table(id, kind.Table)
		if err != nil {
			return nil, fmt.Errorf("decode the descriptor of the object %d: %w", id, err)
		}
		d = t
	case *internalv1.Descriptor_Stream:
		d = stream(id, kind.Stream)
	case *internalv1.Descriptor_Consumer:
		d = consumer(id, kind.Consumer)
	case *internalv1.Descriptor_NominalType:
		nt, err := nominalType(id, kind.NominalType)
		if err != nil {
			return nil, fmt.Errorf("decode the descriptor of the object %d: %w", id, err)
		}
		d = nt
	default:
		return nil, fmt.Errorf("decode the descriptor of the object %d: the descriptor has a kind that this build does not know", id)
	}
	if err := d.validate(); err != nil {
		return nil, fmt.Errorf("decode the descriptor of the object %d: %w", id, err)
	}
	return d, nil
}

// table returns the definition of the table id in msg. It fails when a
// column has a type that this build does not know, and when the TTL is
// outside the range of INTERVAL.
func table(id ObjectID, msg *internalv1.TableDescriptor) (*Table, error) {
	ttl, ok := timeval.IntervalFromMicros(msg.GetTtlIntervalMicros())
	if !ok {
		return nil, fmt.Errorf("the table %d has a TTL of %d microseconds, outside the range of INTERVAL", id, msg.GetTtlIntervalMicros())
	}
	t := &Table{
		ID:              id,
		KeyVersion:      KeyVersion(msg.GetKeyVersion()),
		MaxColumnID:     ColumnID(msg.GetMaxColumnId()),
		MaxIndexID:      IndexID(msg.GetMaxIndexId()),
		MaxConstraintID: ConstraintID(msg.GetMaxConstraintId()),
		TenantColumn:    ColumnID(msg.GetTenantColumnId()),
		AppendOnly:      msg.GetAppendOnly(),
		TimeIndexColumn: ColumnID(msg.GetTimeIndexColumnId()),
		TTLInterval:     ttl,
		Shared:          msg.GetIsShared(),
		MaxLinkID:       LinkID(msg.GetMaxLinkId()),
	}
	if cols := msg.GetColumns(); len(cols) > 0 {
		t.Columns = make([]Column, len(cols))
		for i, c := range cols {
			if c.GetType() == nil {
				return nil, fmt.Errorf("the column %q of the table %d has no type", c.GetName(), id)
			}
			typ, err := columnType(c.GetType())
			if err != nil {
				// The functions that build a type fail with the reasons of a
				// request, such as INVALID_VALUE. A type that a descriptor
				// holds is broken data, a defect, so the error keeps the
				// message and drops the reason.
				return nil, fmt.Errorf("the column %q of the table %d: %s", c.GetName(), id, err.Error())
			}
			t.Columns[i] = Column{
				ID:            ColumnID(c.GetId()),
				Name:          c.GetName(),
				Type:          typ,
				MaxFieldID:    types.FieldID(c.GetMaxFieldId()),
				Default:       expression(c.GetDefaultValue()),
				Generated:     expression(c.GetGenerated()),
				AutoIncrement: c.GetAutoIncrement(),

				HasOriginDefault: c.GetHasOriginDefault(),
				OriginDefault:    c.GetOriginDefaultPayload(),
			}
		}
	}
	pk := msg.GetPrimaryKey()
	t.PrimaryKey = PrimaryKey{ID: ConstraintID(pk.GetConstraintId()), Name: pk.GetName(), Columns: columnIDsOf(pk.GetColumnIds())}
	for _, m := range msg.GetLinks() {
		t.Links = append(t.Links, Link{
			ID:           LinkID(m.GetId()),
			Name:         m.GetName(),
			Columns:      columnIDsOf(m.GetColumnIds()),
			TargetTable:  ObjectID(m.GetTargetTableId()),
			TargetSchema: m.GetTargetSchema(),
			TargetName:   m.GetTargetName(),
		})
	}
	for _, m := range msg.GetIncomingTableLinks() {
		t.IncomingTableLinks = append(t.IncomingTableLinks, IncomingTableLink{
			Table:     ObjectID(m.GetTableId()),
			Link:      LinkID(m.GetLinkId()),
			TableName: m.GetTableName(),
			LinkName:  m.GetLinkName(),
		})
	}
	for _, m := range msg.GetIndexes() {
		col := ColumnID(m.GetColumnId())
		// Legacy descriptors encoded before is_explicit existed leave
		// is_explicit false on explicit indexes that are not link auto-indexes.
		explicit := m.GetIsExplicit() || !t.IsLinkAutoIndex(col)
		t.Indexes = append(t.Indexes, Index{
			ID:         IndexID(m.GetIndexId()),
			Column:     col,
			KeyVersion: KeyVersion(m.GetKeyVersion()),
			Explicit:   explicit,
		})
	}
	for _, m := range msg.GetUniques() {
		t.Uniques = append(t.Uniques, Unique{ID: ConstraintID(m.GetConstraintId()), Name: m.GetName(), Columns: columnIDsOf(m.GetColumnIds()), KeyVersion: KeyVersion(m.GetKeyVersion())})
	}
	for _, m := range msg.GetChecks() {
		c := Check{ID: ConstraintID(m.GetConstraintId()), Name: m.GetName()}
		if x := expression(m.GetCondition()); x != nil {
			c.Condition = *x
		}
		t.Checks = append(t.Checks, c)
	}
	for _, m := range msg.GetRefKeys() {
		t.RefKeys = append(t.RefKeys, RefKey{ID: IndexID(m.GetIndexId()), Column: ColumnID(m.GetColumnId()), KeyVersion: KeyVersion(m.GetKeyVersion())})
	}
	for _, m := range msg.GetIncomingLinks() {
		t.IncomingLinks = append(t.IncomingLinks, IncomingLink{Table: ObjectID(m.GetTableId()), Column: ColumnID(m.GetColumnId()), TableName: m.GetTableName()})
	}
	return t, nil
}
