package catalog

import (
	"cmp"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// NominalType is the definition of a nominal scalar type.
type NominalType struct {
	// ID is the object ID of the nominal type. It is the part of the descriptor
	// key, and not a part of the value.
	ID ObjectID
	// Base is the underlying built-in ordered scalar type (never Nullable,
	// never Nominal).
	Base types.Type
	// IsTenant is true for a tenant type, which CREATE TENANT TYPE defines.
	// A tenant type is over STRING, UUID, INT64, or UINT64, and only a column
	// of a tenant type can be the column of TENANT KEY. A type never changes
	// between a tenant type and another nominal type.
	IsTenant bool
	// Users are the columns of tables, Streams, Queues, and Events that use
	// this nominal type (including inside Nullable, Array, Struct, or Map), in
	// the order of the kinds of their objects, then their objects, and then
	// their columns.
	Users []TypeUser
}

// TypeUser is a column of a table, a Stream, a Queue, or an Event that uses a
// nominal type. UserKind is the kind of the object: KindTable, KindStream,
// KindQueue, or KindEvent. Table is the object ID and TableName the name of
// the object with its namespace.
type TypeUser struct {
	UserKind  ObjectKind
	Table     ObjectID
	Column    ColumnID
	TableName string
}

// Object returns the kind and the ID of the nominal type.
func (n *NominalType) Object() NameTarget { return NameTarget{Kind: KindType, ID: n.ID} }

// Clone returns a copy of n whose Users slice can be modified without changing n.
func (n *NominalType) Clone() *NominalType {
	c := *n
	c.Users = slices.Clone(n.Users)
	return &c
}

// AddUser adds u to Users in sorted (UserKind, Table, Column) order. If an
// entry with the same (UserKind, Table, Column) already exists, it updates
// TableName in place.
func (n *NominalType) AddUser(u TypeUser) {
	i, found := slices.BinarySearchFunc(n.Users, u, compareTypeUsers)
	if found {
		n.Users[i].TableName = u.TableName
		return
	}
	n.Users = slices.Insert(n.Users, i, u)
}

// RemoveUser removes the column col of the object table from Users.
func (n *NominalType) RemoveUser(table ObjectID, col ColumnID) {
	n.Users = slices.DeleteFunc(n.Users, func(u TypeUser) bool { return u.Table == table && u.Column == col })
}

// RemoveTableUsers removes every column of the object table from Users.
func (n *NominalType) RemoveTableUsers(table ObjectID) {
	n.Users = slices.DeleteFunc(n.Users, func(u TypeUser) bool { return u.Table == table })
}

func compareTypeUsers(a, b TypeUser) int {
	return cmp.Or(cmp.Compare(a.UserKind, b.UserKind), cmp.Compare(a.Table, b.Table), cmp.Compare(a.Column, b.Column))
}

func (n *NominalType) validate() error {
	if n.ID == 0 {
		return fmt.Errorf("the nominal type has the object ID 0")
	}
	if !n.Base.Complete() || n.Base.Nullable() || n.Base.Kind() == types.Nominal || !n.Base.Kind().Ordered() {
		return fmt.Errorf("the nominal type %d has the base type %s, which is not a built-in ordered scalar type", n.ID, n.Base)
	}
	if n.IsTenant && !tenant.ColumnKind(n.Base.Kind()) {
		return fmt.Errorf("the tenant type %d has the base type %s, and a tenant type is over STRING, UUID, INT64, or UINT64", n.ID, n.Base)
	}
	for i, u := range n.Users {
		switch {
		case !columnOwnerKind(u.UserKind):
			return fmt.Errorf("a user of the nominal type %d is a %s, and a user is a table, a stream, a queue, or an event", n.ID, u.UserKind)
		case u.Table == 0 || u.Column == 0 || u.TableName == "":
			return fmt.Errorf("a user of the nominal type %d has no object, no column, or no name of its object", n.ID)
		case i > 0 && compareTypeUsers(n.Users[i-1], u) >= 0:
			return fmt.Errorf("the users of the nominal type %d are not in their order, or one is there twice", n.ID)
		}
	}
	return nil
}

func nominalTypeMessage(n *NominalType) (*internalv1.TypeDescriptor, error) {
	base, err := typeMessage(n.Base)
	if err != nil {
		return nil, err
	}
	msg := &internalv1.TypeDescriptor{
		BaseType: base,
		IsTenant: n.IsTenant,
	}
	for _, u := range n.Users {
		msg.Users = append(msg.Users, &internalv1.TypeUser{
			UserKind:  objectKindMessage(u.UserKind),
			TableId:   uint64(u.Table),
			ColumnId:  uint32(u.Column),
			TableName: u.TableName,
		})
	}
	return msg, nil
}

func nominalType(id ObjectID, msg *internalv1.TypeDescriptor) (*NominalType, error) {
	if msg.GetBaseType() == nil {
		return nil, fmt.Errorf("the nominal type %d has no base type", id)
	}
	base, err := columnType(msg.GetBaseType())
	if err != nil {
		return nil, fmt.Errorf("the nominal type %d: %s", id, err.Error())
	}
	n := &NominalType{ID: id, Base: base, IsTenant: msg.GetIsTenant()}
	for _, u := range msg.GetUsers() {
		n.Users = append(n.Users, TypeUser{
			UserKind:  childKind(u.GetUserKind()),
			Table:     ObjectID(u.GetTableId()),
			Column:    ColumnID(u.GetColumnId()),
			TableName: u.GetTableName(),
		})
	}
	return n, nil
}
