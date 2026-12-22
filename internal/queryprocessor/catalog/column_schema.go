package catalog

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// ColPos is the 0-based position of a column in a table's Columns slice.
type ColPos int

// ColumnSchema is the part of a definition that a table and the events of a
// Stream or a Queue share: the typed columns, the CHECK constraints, the
// LINKs, and TENANT KEY. Table and EventSchema embed it, and a statement that
// changes only these parts binds against it alone.
type ColumnSchema struct {
	// Columns are the columns, in the order of their definition.
	Columns []Column
	// MaxColumnID, MaxConstraintID, and MaxLinkID are the highest IDs that
	// the definition gave to a column, to a constraint, and to a LINK. They
	// only grow. 0 is the value before the definition gives the first ID.
	MaxColumnID     ColumnID
	MaxConstraintID ConstraintID
	MaxLinkID       LinkID
	// TenantColumn is the ID of the column of TENANT KEY, or 0 without TENANT
	// KEY. TenantType is the tenant type of the column, or
	// ids.NoTenantType. The tenant column decides the tenant of each row or
	// event, and the definition never changes it. It is of the tenant type,
	// does not allow NULL, and has no DEFAULT, no AUTO_INCREMENT, and no
	// generated expression.
	TenantColumn ColumnID
	TenantType   ids.TenantTypeID
	// Checks are the CHECK constraints, and Links the LINKs, each in the
	// order of their IDs.
	Checks []Check
	Links  []Link
}

// TenantKeySpec is the TENANT KEY of a ColumnSchema: its column and the
// tenant type of the column.
type TenantKeySpec struct {
	Column ColumnID
	Type   ids.TenantTypeID
}

// TenantSpec returns the TENANT KEY of s. It returns false when s has no
// TENANT KEY.
func (s *ColumnSchema) TenantSpec() (TenantKeySpec, bool) {
	if s.TenantColumn == 0 {
		return TenantKeySpec{}, false
	}
	return TenantKeySpec{Column: s.TenantColumn, Type: s.TenantType}, true
}

// HasTenant reports whether s has a tenant column. The keys of the rows of
// a table with one, and the events of a Stream or a Queue with one, have a
// tenant ID.
func (s *ColumnSchema) HasTenant() bool {
	_, has := s.TenantSpec()
	return has
}

// TenantTypeID returns the tenant type ID that the keys of the rows or
// events of s have: TenantType, the tenant type of the tenant column, or 0
// when s has no tenant column.
func (s *ColumnSchema) TenantTypeID() ids.TenantTypeID { return s.TenantType }

// ColumnIndex returns the position of the column id in s.Columns. found is
// false when s has no such column.
func (s *ColumnSchema) ColumnIndex(id ColumnID) (i ColPos, found bool) {
	idx := slices.IndexFunc(s.Columns, func(c Column) bool { return c.ID == id })
	return ColPos(idx), idx >= 0
}

// ColumnIndexByName returns the position of the column name in s.Columns.
// found is false when s has no such column.
func (s *ColumnSchema) ColumnIndexByName(name string) (i ColPos, found bool) {
	idx := slices.IndexFunc(s.Columns, func(c Column) bool { return c.Name == name })
	return ColPos(idx), idx >= 0
}

// RenameColumn changes the name of the column at pos to to.
func (s *ColumnSchema) RenameColumn(pos ColPos, to types.ValidName) {
	s.Columns[pos].Name = to.String()
}

// Clone returns a copy of s whose lists a change can edit while s stays as
// it is.
func (s ColumnSchema) Clone() ColumnSchema {
	s.Columns = slices.Clone(s.Columns)
	s.Checks = slices.Clone(s.Checks)
	s.Links = slices.Clone(s.Links)
	return s
}

// validateTenant checks the tenant column and the tenant type of s, the
// columns of the object that owner names.
func (s *ColumnSchema) validateTenant(owner string) error {
	spec, has := s.TenantSpec()
	if !has {
		if s.TenantType != ids.NoTenantType {
			return fmt.Errorf("%s has the tenant type %d and no tenant column", owner, s.TenantType)
		}
		return nil
	}
	pos, found := s.ColumnIndex(spec.Column)
	if !found {
		return fmt.Errorf("%s has the tenant column ID %d, which is none of its columns", owner, spec.Column)
	}
	c := s.Columns[pos]
	var gotType ids.TenantTypeID
	var isTenant bool
	if c.Type.Kind() == types.Nominal {
		gotType, isTenant = c.Type.NominalTarget().TenantType()
	}
	switch {
	case !isTenant:
		return fmt.Errorf("the tenant column %q of %s has the type %s, which is no tenant type", c.Name, owner, c.Type)
	case gotType != spec.Type:
		return fmt.Errorf("the tenant column %q of %s has the type %s, and the tenant type %d", c.Name, owner, c.Type, spec.Type)
	case c.Type.Nullable():
		return fmt.Errorf("the tenant column %q of %s allows NULL", c.Name, owner)
	case c.Default != nil || c.Generated != nil || c.AutoIncrement:
		return fmt.Errorf("the tenant column %q of %s has DEFAULT, AUTO_INCREMENT, or a generated expression", c.Name, owner)
	}
	return nil
}

// AddColumn adds a column with the name and the type to the end of the
// columns of s. The column gets the ID after s.MaxColumnID, and each field
// of a Struct in typ gets an ID of the column, from 1 up. AddColumn fails
// when s has given the highest ColumnID.
func (s *ColumnSchema) AddColumn(name string, typ types.Type) (ColumnID, error) {
	if s.MaxColumnID == math.MaxUint32 {
		return 0, fmt.Errorf("add the column %q: the definition has given every column ID up to %d", name, s.MaxColumnID)
	}
	typ, maxField, err := typ.GiveFieldIDs(0)
	if err != nil {
		return 0, fmt.Errorf("add the column %q: %w", name, err)
	}
	s.MaxColumnID++
	s.Columns = append(s.Columns, Column{ID: s.MaxColumnID, Name: name, Type: typ, MaxFieldID: maxField})
	return s.MaxColumnID, nil
}

// AddLink adds the LINK l to s with the next LinkID, and returns that ID.
// It ignores l.ID.
func (s *ColumnSchema) AddLink(l Link) (LinkID, error) {
	if s.MaxLinkID == math.MaxUint32 {
		return 0, fmt.Errorf("add the link %q: the definition has given every link ID up to %d", l.Name, s.MaxLinkID)
	}
	s.MaxLinkID++
	l.ID = s.MaxLinkID
	l.Columns = slices.Clone(l.Columns)
	s.Links = append(s.Links, l)
	return s.MaxLinkID, nil
}

// LinkByName returns the LINK with the name name, and true, or false when
// s has no such link.
func (s *ColumnSchema) LinkByName(name string) (Link, bool) {
	for _, l := range s.Links {
		if l.Name == name {
			return l, true
		}
	}
	return Link{}, false
}

// LinkByID returns the LINK with the ID id, and true, or false when s has
// no such link.
func (s *ColumnSchema) LinkByID(id LinkID) (Link, bool) {
	for _, l := range s.Links {
		if l.ID == id {
			return l, true
		}
	}
	return Link{}, false
}

// HasLink reports whether s has a LINK with the name name.
func (s *ColumnSchema) HasLink(name string) bool {
	_, ok := s.LinkByName(name)
	return ok
}

// AddCheck adds a CHECK constraint with the name name and the condition
// condition to s. The constraint gets the ID after s.MaxConstraintID. It
// fails when s has given the highest ConstraintID. EncodeDescriptor checks
// the name.
func (s *ColumnSchema) AddCheck(name string, condition Expression) (ConstraintID, error) {
	id, err := s.nextConstraintID(name)
	if err != nil {
		return 0, err
	}
	s.Checks = append(s.Checks, Check{ID: id, Name: name, Condition: condition})
	return id, nil
}

// nextConstraintID gives the constraint ID after s.MaxConstraintID to the
// constraint name. It fails when s has given the highest ConstraintID.
func (s *ColumnSchema) nextConstraintID(name string) (ConstraintID, error) {
	if s.MaxConstraintID == math.MaxUint32 {
		return 0, fmt.Errorf("add the constraint %q: the definition has given every constraint ID up to %d", name, s.MaxConstraintID)
	}
	s.MaxConstraintID++
	return s.MaxConstraintID, nil
}

// GiveConstraintName returns the name that a definition gives to a new
// constraint that the statement does not name: "_", each name of columns
// followed by "_", and then suffix, such as "_email_key" for the columns
// email and the suffix "key". taken reports whether the definition has a
// constraint with a name. When it has one with that name, the name gets the
// lowest number from 1 up that makes it the name of no constraint, such as
// "_email_key1". The names that begin with "_" are free for it, because a
// statement does not give such a name to a constraint.
func GiveConstraintName(columns []string, suffix string, taken func(string) bool) string {
	var b strings.Builder
	b.WriteByte('_')
	for _, c := range columns {
		b.WriteString(c)
		b.WriteByte('_')
	}
	b.WriteString(suffix)
	name := b.String()
	if !taken(name) {
		return name
	}
	for n := 1; ; n++ {
		if next := name + strconv.Itoa(n); !taken(next) {
			return next
		}
	}
}

// HasCheck reports whether s has a CHECK constraint with the name name.
func (s *ColumnSchema) HasCheck(name string) bool {
	return slices.ContainsFunc(s.Checks, func(c Check) bool { return c.Name == name })
}
