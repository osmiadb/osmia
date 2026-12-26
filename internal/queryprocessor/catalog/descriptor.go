package catalog

import (
	"fmt"
	"math"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// Descriptor is the definition of one object: a *Namespace, a *NominalType, a
// *Table, a *Stream, a *Queue, a *Consumer, or a *Schedule. The set is
// closed: only these types implement it, and MatchDescriptor takes a case for
// each of them.
type Descriptor interface {
	// Object returns the kind and the ID of the object.
	Object() NameTarget
	validate() error
	// accept calls the method of v for the type of the descriptor.
	accept(v descriptorVisitor)
}

// DescriptorCases holds one function for each type of Descriptor. exhaustruct
// fails on a literal of it that leaves out a type, so a new type of
// definition does not compile until each MatchDescriptor gives its case.
//
//exhaustruct:enforce
type DescriptorCases[R any] struct {
	Namespace   func(*Namespace) R
	NominalType func(*NominalType) R
	Table       func(*Table) R
	Stream      func(*Stream) R
	Queue       func(*Queue) R
	Consumer    func(*Consumer) R
	Schedule    func(*Schedule) R
}

// MatchDescriptor returns the result of the function of c for the type of d,
// which is not nil.
func MatchDescriptor[R any](d Descriptor, c DescriptorCases[R]) R {
	m := &matcher[R]{cases: c}
	d.accept(m)
	return m.out
}

// descriptorVisitor has one method for each type of Descriptor.
type descriptorVisitor interface {
	namespace(*Namespace)
	nominalType(*NominalType)
	table(*Table)
	stream(*Stream)
	queue(*Queue)
	consumer(*Consumer)
	schedule(*Schedule)
}

// matcher is the descriptorVisitor of MatchDescriptor: it keeps the result
// of the case of the descriptor that accepts it.
type matcher[R any] struct {
	cases DescriptorCases[R]
	out   R
}

func (m *matcher[R]) namespace(d *Namespace)     { m.out = m.cases.Namespace(d) }
func (m *matcher[R]) nominalType(d *NominalType) { m.out = m.cases.NominalType(d) }
func (m *matcher[R]) table(d *Table)             { m.out = m.cases.Table(d) }
func (m *matcher[R]) stream(d *Stream)           { m.out = m.cases.Stream(d) }
func (m *matcher[R]) queue(d *Queue)             { m.out = m.cases.Queue(d) }
func (m *matcher[R]) consumer(d *Consumer)       { m.out = m.cases.Consumer(d) }
func (m *matcher[R]) schedule(d *Schedule)       { m.out = m.cases.Schedule(d) }

func (n *Namespace) accept(v descriptorVisitor)   { v.namespace(n) }
func (n *NominalType) accept(v descriptorVisitor) { v.nominalType(n) }
func (t *Table) accept(v descriptorVisitor)       { v.table(t) }
func (s *Stream) accept(v descriptorVisitor)      { v.stream(s) }
func (q *Queue) accept(v descriptorVisitor)       { v.queue(q) }
func (c *Consumer) accept(v descriptorVisitor)    { v.consumer(c) }
func (s *Schedule) accept(v descriptorVisitor)    { v.schedule(s) }

// EventsOf returns the definition of the events of d, a Stream or a Queue.
// It returns false for another object.
func EventsOf(d Descriptor) (*EventSchema, bool) {
	e := MatchDescriptor(d, DescriptorCases[*EventSchema]{
		Namespace:   func(*Namespace) *EventSchema { return nil },
		NominalType: func(*NominalType) *EventSchema { return nil },
		Table:       func(*Table) *EventSchema { return nil },
		Stream:      func(s *Stream) *EventSchema { return &s.Schema },
		Queue:       func(q *Queue) *EventSchema { return &q.Schema },
		Consumer:    func(*Consumer) *EventSchema { return nil },
		Schedule:    func(*Schedule) *EventSchema { return nil },
	})
	return e, e != nil
}

// ColumnSchemaOf returns the columns, the CHECK constraints, the LINKs, and
// TENANT KEY of d, a table, a Stream, or a Queue. It returns false for
// another object.
func ColumnSchemaOf(d Descriptor) (*ColumnSchema, bool) {
	s := MatchDescriptor(d, DescriptorCases[*ColumnSchema]{
		Namespace:   func(*Namespace) *ColumnSchema { return nil },
		NominalType: func(*NominalType) *ColumnSchema { return nil },
		Table:       func(t *Table) *ColumnSchema { return &t.ColumnSchema },
		Stream:      func(s *Stream) *ColumnSchema { return &s.Schema.ColumnSchema },
		Queue:       func(q *Queue) *ColumnSchema { return &q.Schema.ColumnSchema },
		Consumer:    func(*Consumer) *ColumnSchema { return nil },
		Schedule:    func(*Schedule) *ColumnSchema { return nil },
	})
	return s, s != nil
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

// The IDs of the parts of a table, as ids defines them.
type (
	ColumnID     = ids.ColumnID
	IndexID      = ids.IndexID
	ConstraintID = ids.ConstraintID
	LinkID       = ids.LinkID
)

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

// Table is the definition of a table. The embedded ColumnSchema holds its
// columns, CHECK constraints, LINKs, and TENANT KEY.
type Table struct {
	// ID is the object ID of the table. It is the part of the descriptor key,
	// and not a part of the value.
	ID ObjectID
	ColumnSchema
	// PrimaryKey is the primary key of the table.
	PrimaryKey PrimaryKey
	// KeyVersion is the version of the encoding of the keys of the rows.
	KeyVersion KeyVersion
	// MaxIndexID is the highest ID that the table gave to an index. It only
	// grows. 0 is the value before the table gives the first ID.
	MaxIndexID IndexID
	// Indexes are the secondary indexes and Uniques the unique constraints of
	// the table, each in the order of their IDs. The primary key is not
	// among them.
	Indexes []Index
	Uniques []Unique
	// Shared is true for a SHARED standard table readable from tenanted
	// requests. A table cannot declare both Shared and TenantColumn. Scope
	// gives the scope of the table from the two.
	Shared bool
	// IncomingTableLinks are the table-level LINKs of tables that point to
	// t, in the order of their tables and then link IDs.
	IncomingTableLinks []IncomingTableLink
	// PendingDDL holds active staged ALTER TABLE operations attached to t.
	PendingDDL []PendingDDL
	// RowTTL holds the row-level TTL specification of t, when declared.
	RowTTL opt.Val[TableTTLSpec]
	// MaxDeleteHookID is the highest ID that the table gave to a delete hook.
	// It only grows. 0 is the value before the table gives the first ID.
	MaxDeleteHookID ids.DeleteHookID
	// OnDeleteEmits holds ID-only ON DELETE EMIT INTO hooks declared on t.
	OnDeleteEmits []OnDeleteEmit
	// DMLReservation holds an active Meta-owned DML job slot reservation on t.
	DMLReservation opt.Val[DMLSlotReservation]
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
	// HasOriginDefault is true while a column added by ALTER TABLE ... ADD
	// COLUMN may be absent from stored rows or .cpart files, in which case
	// reads supply OriginDefault. It is false for CREATE TABLE columns and
	// for backfilled online ADD COLUMN columns once finalized with every live
	// row written. OriginDefault is empty for NULL. For another value, it
	// holds the bytes of the field of the value in a row after the column ID:
	// the unsigned varint of the size of the payload plus 1, and then the
	// payload. No statement changes OriginDefault after ADD COLUMN.
	HasOriginDefault bool
	OriginDefault    []byte
	// Stage is the online schema transition stage of the column. Its zero
	// value is StagePublic.
	Stage SchemaStage
	// TTL holds the column-level TTL specification, when declared.
	TTL opt.Val[ColumnTTLSpec]
}

// NewColumn returns a Column with ID id, validated name, and type typ.
func NewColumn(id ColumnID, name types.ValidName, typ types.Type) Column {
	return Column{ID: id, Name: name.String(), Type: typ}
}

// IdentName returns the name of the column.
// An error or a log line names the column with it.
func (c Column) IdentName() string { return c.Name }

// PrimaryKey is the primary key of a table.
type PrimaryKey struct {
	// ID is the ID of the constraint.
	ID   ConstraintID
	Name string
	// Columns are the IDs of the columns of the key, in the order of the key.
	Columns []ColumnID
}

// NewPrimaryKey returns a PrimaryKey over columns with no constraint ID or name.
func NewPrimaryKey(columns []ColumnID) PrimaryKey {
	return PrimaryKey{Columns: columns}
}

// IdentName returns the name of the primary key constraint.
// An error or a log line names the constraint with it.
func (p PrimaryKey) IdentName() string { return p.Name }

// NewTable returns the definition of a new table with the object ID id, with
// no column and no primary key.
func NewTable(id ObjectID) *Table {
	return &Table{ID: id, KeyVersion: NewTableKeyVersion}
}

// Object returns the kind and the ID of the table.
func (t *Table) Object() NameTarget { return NameTarget{Kind: KindTable, ID: t.ID} }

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

// TableScope is the scope of a table: where its rows are, and which
// requests read them.
type TableScope uint8

// The scopes of a table.
const (
	// ScopeGlobal is a table with neither TENANT KEY nor SHARED: only a
	// request without a tenant reads and writes it.
	ScopeGlobal TableScope = iota
	// ScopeTenant is a table with TENANT KEY: each row is in the tenant of
	// its tenant column.
	ScopeTenant
	// ScopeShared is a table with SHARED: a request without a tenant writes
	// it, and every request reads it.
	ScopeShared
)

// Scope returns the scope of t.
func (t *Table) Scope() TableScope {
	switch {
	case t.TenantColumn != 0:
		return ScopeTenant
	case t.Shared:
		return ScopeShared
	}
	return ScopeGlobal
}

// validateTenant checks the tenant column and the tenant type of t, and
// that t does not declare both TENANT KEY and SHARED.
func (t *Table) validateTenant() error {
	if t.HasTenant() && t.Shared {
		return fmt.Errorf("the table %d declares both TENANT KEY and SHARED", t.ID)
	}
	return t.ColumnSchema.validateTenant(fmt.Sprintf("the table %d", t.ID))
}

// validate checks that t is a definition that a build can read and write:
// each ID is given and unique, each name is set and unique, each type and
// the key version are known, the primary key has at least one column, each a
// column of t of a type with an order that does not allow NULL, and the
// tenant column, when t has one, is a column of t of a kind that a tenant
// column can have, which does not allow NULL. The columns, the indexes,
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
		if err := types.CheckStoredColumnType(c.Type); err != nil {
			// A descriptor with such a column is broken data, a defect, so
			// the error keeps the message and drops the reason.
			return fmt.Errorf("the column %q of the table %d: %s", c.Name, t.ID, err.Error())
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
	if err := t.validatePrimaryKey(); err != nil {
		return err
	}
	if err := t.validateTenant(); err != nil {
		return err
	}
	own, err := validatePendingDDL(t)
	if err != nil {
		return err
	}
	if err := t.validateIndexes(own.rebuildIndexes); err != nil {
		return err
	}
	if err := t.validateLinks(); err != nil {
		return err
	}
	if err := t.validateTTLAndHooks(); err != nil {
		return err
	}
	return t.validateConstraints(own.rebuildUniques)
}

// validatePrimaryKey checks the primary key of t: it has a constraint ID and
// a name, and at least one column, each a column of t once, of a type with
// an order that does not allow NULL.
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

// checkFieldIDs checks the IDs of the fields of each Struct in typ, the
// type of a column whose highest field ID is maxID: each ID is from 1 to
// maxID, seen has no ID twice, and the IDs of the fields of a Struct grow
// in the order of the fields, which is the order of their values in a row. seen holds the IDs of the column that
// the check has met.
func checkFieldIDs(typ types.Type, maxID types.FieldID, seen map[types.FieldID]bool) error {
	// The other kinds hold no Struct.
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
	case types.Bool, types.Int64, types.Uint64, types.Decimal, types.Float64,
		types.String, types.Bytes, types.UUID, types.Timestamp, types.Date,
		types.Interval, types.JSON, types.Nominal:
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
	var encErr error
	msg := MatchDescriptor(d, DescriptorCases[*internalv1.Descriptor]{
		Namespace: func(*Namespace) *internalv1.Descriptor {
			return &internalv1.Descriptor{Kind: &internalv1.Descriptor_Namespace{Namespace: &internalv1.NamespaceDescriptor{}}}
		},
		NominalType: func(n *NominalType) *internalv1.Descriptor {
			m, err := nominalTypeMessage(n)
			if err != nil {
				encErr = err
				return nil
			}
			return &internalv1.Descriptor{Kind: &internalv1.Descriptor_NominalType{NominalType: m}}
		},
		Table: func(t *Table) *internalv1.Descriptor {
			m, err := tableMessage(t)
			if err != nil {
				encErr = err
				return nil
			}
			return &internalv1.Descriptor{Kind: &internalv1.Descriptor_Table{Table: m}}
		},
		Stream: func(s *Stream) *internalv1.Descriptor {
			m, err := streamMessage(s)
			if err != nil {
				encErr = err
				return nil
			}
			return &internalv1.Descriptor{Kind: &internalv1.Descriptor_Stream{Stream: m}}
		},
		Queue: func(q *Queue) *internalv1.Descriptor {
			m, err := queueMessage(q)
			if err != nil {
				encErr = err
				return nil
			}
			return &internalv1.Descriptor{Kind: &internalv1.Descriptor_Queue{Queue: m}}
		},
		Consumer: func(c *Consumer) *internalv1.Descriptor {
			return &internalv1.Descriptor{Kind: &internalv1.Descriptor_Consumer{Consumer: consumerMessage(c)}}
		},
		Schedule: func(s *Schedule) *internalv1.Descriptor {
			return &internalv1.Descriptor{Kind: &internalv1.Descriptor_Schedule{Schedule: scheduleMessage(s)}}
		},
	})
	if encErr != nil {
		return nil, fmt.Errorf("encode the descriptor of the %s %d: %w", d.Object().Kind, d.Object().ID, encErr)
	}
	value, err := marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("encode the descriptor of the %s %d: %w", d.Object().Kind, d.Object().ID, err)
	}
	return value, nil
}

// tableMessage returns the message of the definition t.
func tableMessage(t *Table) (*internalv1.TableDescriptor, error) {
	cols, err := columnMessages(t.Columns)
	if err != nil {
		return nil, err
	}
	msg := &internalv1.TableDescriptor{
		Columns: cols,
		PrimaryKey: &internalv1.PrimaryKeyDescriptor{
			ConstraintId: uint32(t.PrimaryKey.ID),
			Name:         t.PrimaryKey.Name,
		},
		KeyVersion:      uint32(t.KeyVersion),
		MaxColumnId:     uint32(t.MaxColumnID),
		MaxIndexId:      uint32(t.MaxIndexID),
		MaxConstraintId: uint32(t.MaxConstraintID),
		TenantColumnId:  uint32(t.TenantColumn),
		TenantTypeId:    uint64(t.TenantType),
		IsShared:        t.Shared,
		MaxLinkId:       uint32(t.MaxLinkID),
	}
	msg.PrimaryKey.ColumnIds = columnIDs(t.PrimaryKey.Columns)
	for _, ix := range t.Indexes {
		msg.Indexes = append(msg.Indexes, &internalv1.IndexDescriptor{
			IndexId:    uint32(ix.ID),
			ColumnId:   uint32(ix.Column),
			KeyVersion: uint32(ix.KeyVersion),
			IsExplicit: true,
			Stage:      schemaStageMessage(ix.Stage),
		})
	}
	for _, u := range t.Uniques {
		msg.Uniques = append(msg.Uniques, &internalv1.UniqueDescriptor{
			ConstraintId: uint32(u.ID),
			Name:         u.Name,
			ColumnIds:    columnIDs(u.Columns),
			KeyVersion:   uint32(u.KeyVersion),
			Stage:        schemaStageMessage(u.Stage),
		})
	}
	msg.Checks = checkMessages(t.Checks)
	msg.Links = linkMessages(t.Links)
	for _, l := range t.IncomingTableLinks {
		msg.IncomingTableLinks = append(msg.IncomingTableLinks, &internalv1.IncomingTableLink{
			ChildKind:      objectKindMessage(l.ChildKind),
			TableId:        uint64(l.Table),
			LinkId:         uint32(l.Link),
			TableName:      l.TableName,
			LinkName:       l.LinkName,
			Enforced:       l.Enforced,
			TargetUniqueId: uint32(l.TargetUnique),
			Stage:          schemaStageMessage(l.Stage),
		})
	}
	pending, err := pendingDDLMessages(t.PendingDDL)
	if err != nil {
		return nil, err
	}
	msg.PendingDdl = pending
	msg.RowTtl = tableTTLMessage(t.RowTTL)
	emits, err := onDeleteEmitMessages(t.OnDeleteEmits)
	if err != nil {
		return nil, err
	}
	msg.MaxDeleteHookId = uint32(t.MaxDeleteHookID)
	msg.OnDeleteEmits = emits
	msg.DmlReservation = dmlReservationMessage(t.DMLReservation)
	return msg, nil
}

// columnMessages returns the messages of the columns cols.
func columnMessages(cols []Column) ([]*internalv1.ColumnDescriptor, error) {
	if len(cols) == 0 {
		return nil, nil
	}
	out := make([]*internalv1.ColumnDescriptor, len(cols))
	for i, c := range cols {
		typ, err := typeMessage(c.Type)
		if err != nil {
			return nil, fmt.Errorf("column %q: %w", c.Name, err)
		}
		out[i] = &internalv1.ColumnDescriptor{
			Id:            uint32(c.ID),
			Name:          c.Name,
			Type:          typ,
			MaxFieldId:    uint32(c.MaxFieldID),
			DefaultValue:  expressionMessage(c.Default),
			Generated:     expressionMessage(c.Generated),
			AutoIncrement: c.AutoIncrement,

			HasOriginDefault:     c.HasOriginDefault,
			OriginDefaultPayload: c.OriginDefault,
			Stage:                schemaStageMessage(c.Stage),
			Ttl:                  columnTTLMessage(c.TTL),
		}
	}
	return out, nil
}

// checkMessages returns the messages of the CHECK constraints checks.
func checkMessages(checks []Check) []*internalv1.CheckDescriptor {
	var out []*internalv1.CheckDescriptor
	for _, c := range checks {
		out = append(out, &internalv1.CheckDescriptor{
			ConstraintId: uint32(c.ID),
			Name:         c.Name,
			Condition:    expressionMessage(&c.Condition),
			Stage:        schemaStageMessage(c.Stage),
		})
	}
	return out
}

// linkMessages returns the messages of the links links.
func linkMessages(links []Link) []*internalv1.LinkDescriptor {
	var out []*internalv1.LinkDescriptor
	for _, l := range links {
		out = append(out, &internalv1.LinkDescriptor{
			Id:             uint32(l.ID),
			Name:           l.Name,
			ColumnIds:      columnIDs(l.Columns),
			TargetTableId:  uint64(l.TargetTable),
			TargetSchema:   l.TargetSchema,
			TargetName:     l.TargetName,
			Enforced:       l.Enforced,
			TargetUniqueId: uint32(l.TargetUnique),
			Stage:          schemaStageMessage(l.Stage),
		})
	}
	return out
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
	types.Nominal:   internalv1.TypeKind_TYPE_KIND_NOMINAL,
}

// kindsOfMessages holds the kind of each kind of a message.
var kindsOfMessages = func() map[internalv1.TypeKind]types.Kind {
	m := make(map[internalv1.TypeKind]types.Kind, len(typeKinds))
	for k, mk := range typeKinds {
		m[mk] = k
	}
	return m
}()

// typeMessage returns the message of the type t, which is complete. It fails
// when t contains an unresolved nominal type.
func typeMessage(t types.Type) (*internalv1.ColumnType, error) {
	msg := &internalv1.ColumnType{Kind: typeKinds[t.Kind()], Nullable: t.Nullable()}
	// The other kinds have no argument and no part.
	switch t.Kind() {
	case types.Decimal:
		msg.Precision, msg.Scale = uint32(t.Precision()), uint32(t.Scale())
	case types.Array:
		elem, err := typeMessage(t.Elem())
		if err != nil {
			return nil, err
		}
		msg.Element = elem
	case types.Map:
		key, err := typeMessage(t.Key())
		if err != nil {
			return nil, err
		}
		elem, err := typeMessage(t.Value())
		if err != nil {
			return nil, err
		}
		msg.Key, msg.Element = key, elem
	case types.Struct:
		for _, f := range t.Fields() {
			ft, err := typeMessage(f.Type)
			if err != nil {
				return nil, err
			}
			msg.Fields = append(msg.Fields, &internalv1.StructField{Id: uint32(f.ID), Name: f.Name, Type: ft})
		}
	case types.Nominal:
		target := t.NominalTarget()
		base, ok := t.BaseType()
		if !ok {
			return nil, fmt.Errorf("encode unresolved nominal type %s", t)
		}
		elem, err := typeMessage(base)
		if err != nil {
			return nil, err
		}
		msg.NominalTypeId = uint64(target.ID)
		msg.NominalSchemaName = target.Schema
		msg.NominalTypeName = target.Name
		msg.NominalIsTenant = target.IsTenant
		msg.Element = elem
	case types.Bool, types.Int64, types.Uint64, types.Float64, types.String,
		types.Bytes, types.UUID, types.Timestamp, types.Date, types.Interval, types.JSON:
	}
	return msg, nil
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
	switch kind {
	case types.Decimal:
		t, err = types.DecimalOf(int(msg.GetPrecision()), int(msg.GetScale()))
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
	case types.Nominal:
		t, err = nominalColumnType(msg)
	case types.Bool, types.Int64, types.Uint64, types.Float64, types.String,
		types.Bytes, types.UUID, types.Timestamp, types.Date, types.Interval, types.JSON:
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
		ID:       ObjectID(msg.GetNominalTypeId()),
		Schema:   msg.GetNominalSchemaName(),
		Name:     msg.GetNominalTypeName(),
		IsTenant: msg.GetNominalIsTenant(),
	}
	if target.ID == 0 || target.Schema == "" || target.Name == "" {
		return types.Type{}, fmt.Errorf("the nominal type has no ID, schema, or name")
	}
	if err := types.CheckName("schema", target.Schema); err != nil {
		return types.Type{}, fmt.Errorf("the nominal type has an invalid schema name: %w", err)
	}
	if err := types.CheckName("type", target.Name); err != nil {
		return types.Type{}, fmt.Errorf("the nominal type has an invalid name: %w", err)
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
		s, err := stream(id, kind.Stream)
		if err != nil {
			return nil, fmt.Errorf("decode the descriptor of the object %d: %w", id, err)
		}
		d = s
	case *internalv1.Descriptor_Queue:
		q, err := queue(id, kind.Queue)
		if err != nil {
			return nil, fmt.Errorf("decode the descriptor of the object %d: %w", id, err)
		}
		d = q
	case *internalv1.Descriptor_Consumer:
		c, err := consumer(id, kind.Consumer)
		if err != nil {
			return nil, fmt.Errorf("decode the descriptor of the object %d: %w", id, err)
		}
		d = c
	case *internalv1.Descriptor_Schedule:
		s, err := schedule(id, kind.Schedule)
		if err != nil {
			return nil, fmt.Errorf("decode the descriptor of the object %d: %w", id, err)
		}
		d = s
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
// column has a type that this build does not know.
func table(id ObjectID, msg *internalv1.TableDescriptor) (*Table, error) {
	t := &Table{
		ID: id,
		ColumnSchema: ColumnSchema{
			MaxColumnID:     ColumnID(msg.GetMaxColumnId()),
			MaxConstraintID: ConstraintID(msg.GetMaxConstraintId()),
			MaxLinkID:       LinkID(msg.GetMaxLinkId()),
			TenantColumn:    ColumnID(msg.GetTenantColumnId()),
			TenantType:      ids.TenantTypeID(msg.GetTenantTypeId()),
		},
		KeyVersion: KeyVersion(msg.GetKeyVersion()),
		MaxIndexID: IndexID(msg.GetMaxIndexId()),
		Shared:     msg.GetIsShared(),
	}
	var err error
	if t.Columns, err = columnsOf(fmt.Sprintf("the table %d", id), msg.GetColumns()); err != nil {
		return nil, err
	}
	pk := msg.GetPrimaryKey()
	t.PrimaryKey = PrimaryKey{ID: ConstraintID(pk.GetConstraintId()), Name: pk.GetName(), Columns: columnIDsOf(pk.GetColumnIds())}
	if t.Links, err = linksOf(msg.GetLinks()); err != nil {
		return nil, err
	}
	for _, m := range msg.GetIncomingTableLinks() {
		stage, err := memberStageOf(m.GetStage(), "incoming table link")
		if err != nil {
			return nil, err
		}
		t.IncomingTableLinks = append(t.IncomingTableLinks, IncomingTableLink{
			ChildKind:    childKind(m.GetChildKind()),
			Table:        ObjectID(m.GetTableId()),
			Link:         LinkID(m.GetLinkId()),
			TableName:    m.GetTableName(),
			LinkName:     m.GetLinkName(),
			Enforced:     m.GetEnforced(),
			TargetUnique: ConstraintID(m.GetTargetUniqueId()),
			Stage:        stage,
		})
	}
	for _, m := range msg.GetIndexes() {
		stage, err := memberStageOf(m.GetStage(), "index")
		if err != nil {
			return nil, err
		}
		t.Indexes = append(t.Indexes, Index{
			ID:         IndexID(m.GetIndexId()),
			Column:     ColumnID(m.GetColumnId()),
			KeyVersion: KeyVersion(m.GetKeyVersion()),
			Stage:      stage,
		})
	}
	for _, m := range msg.GetUniques() {
		stage, err := memberStageOf(m.GetStage(), "unique constraint")
		if err != nil {
			return nil, err
		}
		t.Uniques = append(t.Uniques, Unique{
			ID:         ConstraintID(m.GetConstraintId()),
			Name:       m.GetName(),
			Columns:    columnIDsOf(m.GetColumnIds()),
			KeyVersion: KeyVersion(m.GetKeyVersion()),
			Stage:      stage,
		})
	}
	if t.Checks, err = checksOf(msg.GetChecks()); err != nil {
		return nil, err
	}
	if t.PendingDDL, err = pendingDDLsOf(msg.GetPendingDdl()); err != nil {
		return nil, err
	}
	if t.RowTTL, err = tableTTLOf(msg.GetRowTtl()); err != nil {
		return nil, err
	}
	t.MaxDeleteHookID = ids.DeleteHookID(msg.GetMaxDeleteHookId())
	if t.OnDeleteEmits, err = onDeleteEmitsOf(msg.GetOnDeleteEmits()); err != nil {
		return nil, err
	}
	if t.DMLReservation, err = dmlReservationOf(msg.GetDmlReservation()); err != nil {
		return nil, err
	}
	return t, nil
}

// columnsOf returns the columns of the messages msgs of the columns of the
// object that owner names, such as "the table 7". It fails when a column has
// no type or a type that this build does not know.
func columnsOf(owner string, msgs []*internalv1.ColumnDescriptor) ([]Column, error) {
	if len(msgs) == 0 {
		return nil, nil
	}
	out := make([]Column, len(msgs))
	for i, c := range msgs {
		if c.GetType() == nil {
			return nil, fmt.Errorf("the column %q of %s has no type", c.GetName(), owner)
		}
		typ, err := columnType(c.GetType())
		if err != nil {
			// The functions that build a type fail with the reasons of a
			// request, such as INVALID_VALUE. A type that a descriptor
			// holds is broken data, a defect, so the error keeps the
			// message and drops the reason.
			return nil, fmt.Errorf("the column %q of %s: %s", c.GetName(), owner, err.Error())
		}
		stage, err := memberStageOf(c.GetStage(), "column")
		if err != nil {
			return nil, fmt.Errorf("the column %q of %s: %w", c.GetName(), owner, err)
		}
		colTTL, err := columnTTLOf(c.GetTtl())
		if err != nil {
			return nil, fmt.Errorf("the column %q of %s: %w", c.GetName(), owner, err)
		}
		out[i] = Column{
			ID:               ColumnID(c.GetId()),
			Name:             c.GetName(),
			Type:             typ,
			MaxFieldID:       types.FieldID(c.GetMaxFieldId()),
			Default:          expression(c.GetDefaultValue()),
			Generated:        expression(c.GetGenerated()),
			AutoIncrement:    c.GetAutoIncrement(),
			HasOriginDefault: c.GetHasOriginDefault(),
			OriginDefault:    c.GetOriginDefaultPayload(),
			Stage:            stage,
			TTL:              colTTL,
		}
	}
	return out, nil
}

// checksOf returns the CHECK constraints of the messages msgs.
func checksOf(msgs []*internalv1.CheckDescriptor) ([]Check, error) {
	var out []Check
	for _, m := range msgs {
		stage, err := memberStageOf(m.GetStage(), "CHECK constraint")
		if err != nil {
			return nil, err
		}
		c := Check{ID: ConstraintID(m.GetConstraintId()), Name: m.GetName(), Stage: stage}
		if x := expression(m.GetCondition()); x != nil {
			c.Condition = *x
		}
		out = append(out, c)
	}
	return out, nil
}

// linksOf returns the links of the messages msgs.
func linksOf(msgs []*internalv1.LinkDescriptor) ([]Link, error) {
	var out []Link
	for _, m := range msgs {
		stage, err := memberStageOf(m.GetStage(), "link")
		if err != nil {
			return nil, err
		}
		out = append(out, Link{
			ID:           LinkID(m.GetId()),
			Name:         m.GetName(),
			Columns:      columnIDsOf(m.GetColumnIds()),
			TargetTable:  ObjectID(m.GetTargetTableId()),
			TargetSchema: m.GetTargetSchema(),
			TargetName:   m.GetTargetName(),
			Enforced:     m.GetEnforced(),
			TargetUnique: ConstraintID(m.GetTargetUniqueId()),
			Stage:        stage,
		})
	}
	return out, nil
}
