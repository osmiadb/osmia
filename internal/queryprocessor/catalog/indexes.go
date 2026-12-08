package catalog

import (
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// Index is a single-column secondary bitmap index of a table. An index on an
// Array(T) column is multi-valued: it indexes each distinct element of the
// array.
type Index struct {
	ID IndexID
	// Column is the ID of the indexed column.
	Column ColumnID
	// KeyVersion is the version of the encoding of the keys of the entries.
	KeyVersion KeyVersion
	// Explicit is true when an explicit INDEX (<column>) was declared. A shared
	// index can have both Explicit == true and Table.IsLinkAutoIndex(Column) == true.
	Explicit bool
}

// MultiValued reports whether ix is a multi-valued index on an Array(T) column
// of t.
func (ix Index) MultiValued(t *Table) bool {
	pos, found := t.ColumnIndex(ix.Column)
	return found && t.Columns[pos].Type.Kind() == types.Array
}

// Unique is a unique constraint of a table. Like an index, it has an entry
// for each row of the table: the values of its columns in the row, and the
// primary key of the row.
type Unique struct {
	ID   ConstraintID
	Name string
	// Columns are the IDs of the columns, in the order of the key of the
	// entries.
	Columns []ColumnID
	// KeyVersion is the version of the encoding of the keys of the entries.
	KeyVersion KeyVersion
}

// Check is a CHECK constraint of a table: a condition that each row meets.
type Check struct {
	ID        ConstraintID
	Name      string
	Condition Expression
}

// Expression is an expression of the definition of a table: a DEFAULT, the
// expression of a generated column, or the condition of a CHECK constraint.
// It holds the text of the expression in SQL, as the statement that defined
// it wrote it. The text names the columns of the table by their names, so
// the bind of the text with the columns of the table gives the same
// expression at each use.
type Expression struct {
	SQL string
}

// NewEntryKeyVersion is the version of the encoding of the keys of the
// entries that a new index or a new unique constraint gets.
const NewEntryKeyVersion = KeyVersion1

// AddIndex adds a single-column secondary index on column col to t. The index
// gets the ID after t.MaxIndexID, and the key version of a new index, or 0
// when t is an Append-Only table. AddIndex fails when t has given the
// highest IndexID. EncodeDescriptor checks the column.
func (t *Table) AddIndex(col ColumnID) (IndexID, error) {
	if t.MaxIndexID == math.MaxUint32 {
		return 0, fmt.Errorf("add the index on column %d to the table %d: the table has given every index ID up to %d", col, t.ID, t.MaxIndexID)
	}
	keyVersion := NewEntryKeyVersion
	if t.AppendOnly {
		keyVersion = 0
	}
	t.MaxIndexID++
	t.Indexes = append(t.Indexes, Index{ID: t.MaxIndexID, Column: col, KeyVersion: keyVersion, Explicit: true})
	return t.MaxIndexID, nil
}

// AddLinkAutoIndex adds an automatic single-column secondary bitmap index for
// a non-PK-prefix LINK on column col to t.
func (t *Table) AddLinkAutoIndex(col ColumnID) (IndexID, error) {
	if t.MaxIndexID == math.MaxUint32 {
		return 0, fmt.Errorf("add the link auto-index on column %d to the table %d: the table has given every index ID up to %d", col, t.ID, t.MaxIndexID)
	}
	t.MaxIndexID++
	t.Indexes = append(t.Indexes, Index{ID: t.MaxIndexID, Column: col, KeyVersion: NewEntryKeyVersion, Explicit: false})
	return t.MaxIndexID, nil
}

// AddUnique adds a unique constraint with the name name and the columns
// columns to t. The constraint gets the ID after t.MaxConstraintID, and the
// key version of a new constraint. It fails as AddCheck does.
func (t *Table) AddUnique(name string, columns []ColumnID) (ConstraintID, error) {
	id, err := t.nextConstraintID(name)
	if err != nil {
		return 0, err
	}
	t.Uniques = append(t.Uniques, Unique{ID: id, Name: name, Columns: slices.Clone(columns), KeyVersion: NewEntryKeyVersion})
	return id, nil
}

// AddCheck adds a CHECK constraint with the name name and the condition
// condition to t. The constraint gets the ID after t.MaxConstraintID. It
// fails when t has given the highest ConstraintID. EncodeDescriptor checks
// the name.
func (t *Table) AddCheck(name string, condition Expression) (ConstraintID, error) {
	id, err := t.nextConstraintID(name)
	if err != nil {
		return 0, err
	}
	t.Checks = append(t.Checks, Check{ID: id, Name: name, Condition: condition})
	return id, nil
}

// nextConstraintID gives the constraint ID after t.MaxConstraintID to the
// constraint name. It fails when t has given the highest ConstraintID.
func (t *Table) nextConstraintID(name string) (ConstraintID, error) {
	if t.MaxConstraintID == math.MaxUint32 {
		return 0, fmt.Errorf("add the constraint %q to the table %d: the table has given every constraint ID up to %d", name, t.ID, t.MaxConstraintID)
	}
	t.MaxConstraintID++
	return t.MaxConstraintID, nil
}

// IndexOf returns the secondary index of t on column id. found is false when
// t has no such index.
func (t *Table) IndexOf(id ColumnID) (ix Index, found bool) {
	for _, ix := range t.Indexes {
		if ix.Column == id {
			return ix, true
		}
	}
	return Index{}, false
}

// HasConstraint reports whether t has a constraint with the name name: its
// primary key, a unique constraint, or a CHECK constraint. The constraints
// of a table share one set of names, and the columns have their own.
func (t *Table) HasConstraint(name string) bool {
	return t.PrimaryKey.Name == name ||
		slices.ContainsFunc(t.Uniques, func(u Unique) bool { return u.Name == name }) ||
		slices.ContainsFunc(t.Checks, func(c Check) bool { return c.Name == name })
}

// GiveConstraintName returns the name that t gives to a new constraint that
// the statement does not name: "_", each name of columns followed by "_",
// and then suffix, such as "_email_key" for the columns email and the
// suffix "key". When t has a constraint with that name, the name gets the
// lowest number from 1 up that makes it the name of no constraint of t,
// such as "_email_key1". The names that begin with "_" are free for it,
// because a statement does not give such a name to a constraint.
func (t *Table) GiveConstraintName(columns []string, suffix string) string {
	var b strings.Builder
	b.WriteByte('_')
	for _, c := range columns {
		b.WriteString(c)
		b.WriteByte('_')
	}
	b.WriteString(suffix)
	name := b.String()
	if !t.HasConstraint(name) {
		return name
	}
	for n := 1; ; n++ {
		if next := name + strconv.Itoa(n); !t.HasConstraint(next) {
			return next
		}
	}
}

// Clone returns a copy of t whose columns, indexes, constraints, and links a
// method of the copy can add to, while t stays as it is. The copy shares
// the parts of them that no method changes, such as the columns of an
// index.
func (t *Table) Clone() *Table {
	c := *t
	c.Columns = slices.Clone(t.Columns)
	c.Indexes = slices.Clone(t.Indexes)
	c.Uniques = slices.Clone(t.Uniques)
	c.Checks = slices.Clone(t.Checks)
	c.RefKeys = slices.Clone(t.RefKeys)
	c.IncomingLinks = slices.Clone(t.IncomingLinks)
	c.Links = slices.Clone(t.Links)
	c.IncomingTableLinks = slices.Clone(t.IncomingTableLinks)
	return &c
}

// validateColumn checks the rules of the column c of t that do not depend
// on the other columns: it has at most one of a DEFAULT, a generated
// expression, and AUTO_INCREMENT, each expression has a text, an
// AUTO_INCREMENT column is INT64 or UINT64 and does not allow NULL, and the
// value of the rows before a column, which only a column that ADD COLUMN
// added has, is empty or a header with a payload of its size.
func (t *Table) validateColumn(c Column) error {
	n := 0
	for _, x := range []*Expression{c.Default, c.Generated} {
		if x == nil {
			continue
		}
		n++
		if x.SQL == "" {
			return fmt.Errorf("the column %q of the table %d has an expression with no text", c.Name, t.ID)
		}
	}
	if c.AutoIncrement {
		n++
		if k := c.Type.ValueType().Kind(); (k != types.Int64 && k != types.Uint64) || c.Type.Nullable() {
			return fmt.Errorf("the AUTO_INCREMENT column %q of the table %d has the type %s, and an AUTO_INCREMENT column is INT64 or UINT64 without NULL", c.Name, t.ID, c.Type)
		}
	}
	if n > 1 {
		return fmt.Errorf("the column %q of the table %d has more than one of DEFAULT, AS (...) STORED, and AUTO_INCREMENT", c.Name, t.ID)
	}
	if c.Generated != nil && inKeyOf(t, c.ID) {
		return fmt.Errorf("the generated column %q of the table %d is in the primary key or is the tenant column", c.Name, t.ID)
	}
	if !c.HasOriginDefault && len(c.OriginDefault) > 0 {
		return fmt.Errorf("the column %q of the table %d has the value of the rows before it, and was not added by ADD COLUMN", c.Name, t.ID)
	}
	if b := c.OriginDefault; len(b) > 0 {
		header, n := binary.Uvarint(b)
		if n <= 0 || header == 0 || header-1 != uint64(len(b)-n) {
			return fmt.Errorf("the value of the rows before the column %q of the table %d is not the header and the payload of a field", c.Name, t.ID)
		}
	}
	return nil
}

// inKeyOf reports whether the column id is in the primary key of t, or is
// its tenant column.
func inKeyOf(t *Table, id ColumnID) bool {
	return slices.Contains(t.PrimaryKey.Columns, id) || id == t.TenantColumn
}

// validateIndexes checks the single-column secondary indexes of t: each ID is
// from 1 to t.MaxIndexID and unique, the key version is known, each column
// exists in t at most once among Indexes, has an indexable type, is not the
// sole column of a single-column primary key, and is not a REF column that
// owns an automatic RefKey. An index of an Append-Only table has the key
// version 0, and its column is a scalar of a type with an order other than
// BOOL, and is not the TIME INDEX column.
func (t *Table) validateIndexes() error {
	keyVersion, takes := KeyVersion1, func(c Column) bool {
		if c.Type.Kind() == types.Array {
			return c.Type.Elem().Kind().Ordered()
		}
		return c.Type.Keyable()
	}
	if t.AppendOnly {
		keyVersion, takes = 0, func(c Column) bool {
			k := c.Type.ValueType().Kind()
			return k != types.Bool && c.Type.Kind() != types.Array && c.Type.Keyable() && c.ID != t.TimeIndexColumn
		}
	}
	for i, ix := range t.Indexes {
		what := fmt.Sprintf("the index %d of the table %d", ix.ID, t.ID)
		switch {
		case ix.ID == 0 || ix.ID > t.MaxIndexID:
			return fmt.Errorf("%s has the ID %d, which is not from 1 to the highest index ID %d", what, ix.ID, t.MaxIndexID)
		case ix.KeyVersion != keyVersion:
			return fmt.Errorf("%s has the key version %d, and the indexes of the table have the key version %d", what, ix.KeyVersion, keyVersion)
		case !ix.Explicit && !t.IsLinkAutoIndex(ix.Column):
			return fmt.Errorf("%s on column %d is neither explicit nor maintained by a link", what, ix.Column)
		}
		for _, other := range t.Indexes[:i] {
			if other.ID == ix.ID {
				return fmt.Errorf("the table %d has two indexes with the ID %d", t.ID, ix.ID)
			}
			if other.Column == ix.Column {
				return fmt.Errorf("the table %d has two indexes on the column %d", t.ID, ix.Column)
			}
		}
		if err := t.checkKeyColumns(what, []ColumnID{ix.Column}, takes); err != nil {
			return err
		}
		if len(t.PrimaryKey.Columns) == 1 && t.PrimaryKey.Columns[0] == ix.Column {
			return fmt.Errorf("%s indexes the sole column %d of the single-column primary key", what, ix.Column)
		}
		if _, hasRefKey := t.RefKeyOf(ix.Column); hasRefKey {
			return fmt.Errorf("%s indexes the REF column %d that already owns an automatic key", what, ix.Column)
		}
	}
	return nil
}

// validateConstraints checks the unique constraints and the CHECK
// constraints of t: each ID is from 1 to t.MaxConstraintID and is the ID
// of no other constraint, the primary key included, and each name is set
// and is the name of no other constraint. A unique constraint has a known
// key version, and at least one column, each a column of t at most once, of
// a type with an order. A CHECK constraint has the text of its condition.
func (t *Table) validateConstraints() error {
	type constraint struct {
		id   ConstraintID
		name string
	}
	seen := []constraint{{t.PrimaryKey.ID, t.PrimaryKey.Name}}
	add := func(id ConstraintID, name string) error {
		switch {
		case id == 0 || id > t.MaxConstraintID:
			return fmt.Errorf("the constraint %q of the table %d has the ID %d, which is not from 1 to the highest constraint ID %d", name, t.ID, id, t.MaxConstraintID)
		case name == "":
			return fmt.Errorf("the constraint %d of the table %d has no name", id, t.ID)
		}
		for _, c := range seen {
			if c.id == id {
				return fmt.Errorf("the table %d has two constraints with the ID %d", t.ID, id)
			}
			if c.name == name {
				return fmt.Errorf("the table %d has two constraints with the name %q", t.ID, name)
			}
		}
		seen = append(seen, constraint{id, name})
		return nil
	}
	for _, u := range t.Uniques {
		if err := add(u.ID, u.Name); err != nil {
			return err
		}
		what := fmt.Sprintf("the unique constraint %q of the table %d", u.Name, t.ID)
		switch {
		case u.KeyVersion != KeyVersion1:
			return fmt.Errorf("%s has the key version %d, which this build does not know", what, u.KeyVersion)
		case len(u.Columns) == 0:
			return fmt.Errorf("%s has no column", what)
		}
		if err := t.checkKeyColumns(what, u.Columns, func(c Column) bool { return c.Type.Keyable() }); err != nil {
			return err
		}
	}
	for _, c := range t.Checks {
		if err := add(c.ID, c.Name); err != nil {
			return err
		}
		if c.Condition.SQL == "" {
			return fmt.Errorf("the CHECK constraint %q of the table %d has no condition", c.Name, t.ID)
		}
	}
	return nil
}

// checkKeyColumns checks that each of ids is a column of t at most once,
// for which takes is true. what names the index or the constraint.
func (t *Table) checkKeyColumns(what string, ids []ColumnID, takes func(Column) bool) error {
	for i, id := range ids {
		pos, found := t.ColumnIndex(id)
		switch {
		case !found:
			return fmt.Errorf("%s has the column ID %d, which is no column of the table", what, id)
		case slices.Contains(ids[:i], id):
			return fmt.Errorf("%s has the column %q twice", what, t.Columns[pos].Name)
		case !takes(t.Columns[pos]):
			return fmt.Errorf("%s has the column %q of the type %s, which it does not take", what, t.Columns[pos].Name, t.Columns[pos].Type)
		}
	}
	return nil
}
