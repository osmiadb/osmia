package bind

import (
	"errors"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// defaultPrimaryKeyName is the name of a primary key that the statement does
// not name with CONSTRAINT.
const defaultPrimaryKeyName = "_pkey"

// reservedPrefix begins the names of the constraints that the DB gives and
// of the columns that the DB keeps for its own use. A name of a column or of
// a constraint that the statement gives does not begin with it.
const reservedPrefix = "_"

// bindCreateTable binds CREATE TABLE [IF NOT EXISTS] <table> (<column>
// <type>, ..., [CONSTRAINT <name>] PRIMARY KEY (<column>, ...)) [TENANT KEY
// (<column>) | SHARED]. It reads the names of the namespace and of the table through
// Reads, so the transaction reads that the name is not used. With IF NOT
// EXISTS, a name that an object already has binds to Nothing, and the
// statement does not check its definition.
func (b ddlBinder) bindCreateTable(s *syntax.CreateTable) (Statement, error) {
	if err := b.s.out.recordSchemaPriv(authz.PrivCreate, schemaNameOf(s.Name)); err != nil {
		return nil, err
	}
	if err := b.recordLinkSchemas(s.Links); err != nil {
		return nil, err
	}
	if err := recordCreateTableTTLSelects(b.s.out, b.s.cfg.catalog.Uses, s); err != nil {
		return nil, err
	}
	if err := recordOnDeleteEmitPriv(b.s.out, b.s.cfg.catalog.Uses, s.OnDeleteEmits...); err != nil {
		return nil, err
	}
	ns, nsName, err := namespace(s.Name.Schema, b.s.cfg.catalog.Reads)
	if err != nil {
		return nil, err
	}
	name := s.Name.Name.Name
	full := nsName + "." + name
	_, found, err := b.s.cfg.catalog.Reads.Name(ns, name)
	if err != nil {
		return nil, err
	}
	if found {
		if s.IfNotExists {
			return &Nothing{Kind: statements.CreateTable}, nil
		}
		fullID := dberr.Qualified(schemaIdent(s.Name.Schema), dberr.IdentOf(s.Name.Name))
		return nil, dberr.NewMsg(reasons.ObjectAlreadyExists, dberr.Sprintf("the namespace %s already has an object with the name of the table %s", schemaIdent(s.Name.Schema), fullID),
			dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable),
			dberr.FieldIdent(reasons.MetadataObjectName, fullID))
	}
	t, err := b.tableDefinition(s, full)
	if err != nil {
		return nil, err
	}
	return &CreateTable{Namespace: ns, Name: name, Full: full, Def: t}, nil
}

// bindDropTable binds DROP TABLE [IF EXISTS] <table> [CASCADE]. It reads the
// names of the namespace and of the table, and the definition of the table,
// through Reads, so the transaction reads the definition that it changes. No
// object depends on a table, so CASCADE binds to the same. With IF EXISTS, a
// table that does not exist binds to Nothing.
func (b ddlBinder) bindDropTable(s *syntax.DropTable) (Statement, error) {
	if err := b.s.out.recordSchemaPriv(authz.PrivDrop, schemaNameOf(s.Name)); err != nil {
		return nil, err
	}
	t, _, err := table(s.Name, b.s.cfg.catalog.Reads)
	if err != nil {
		if e, ok := errors.AsType[*dberr.Error](err); ok && s.IfExists && e.Reason() == reasons.ObjectNotFound {
			return &Nothing{Kind: statements.DropTable}, nil
		}
		return nil, err
	}
	ns, nsName, err := namespace(s.Name.Schema, b.s.cfg.catalog.Uses)
	if err != nil {
		return nil, err
	}
	return &DropTable{Namespace: ns, Name: s.Name.Name.Name, Full: nsName + "." + s.Name.Name.Name, ID: t.ID, Cascade: s.Cascade}, nil
}

// tableDefinition returns the definition of the table that the statement s
// creates, with the object ID 0. full is the name of the table, with its
// namespace.
//
// The names of the table, of its columns, and of its primary key follow the
// rule of the names of objects. Two columns with one name give
// OBJECT_ALREADY_EXISTS, as the name of an object that exists does.
//
// It binds the columns, the primary key, and TENANT KEY, and then passes the
// definition to each step of tableSteps, in order.
func (b ddlBinder) tableDefinition(s *syntax.CreateTable, full string) (*catalog.Table, error) {
	short := s.Name.Name.Name
	if err := types.CheckName("table", short); err != nil {
		return nil, err
	}
	t := catalog.NewTable(0)
	if err := checkTenantKeyColumnDef(s.Columns, s.TenantKey, full); err != nil {
		return nil, err
	}
	if !b.s.cfg.allowTTLDDL {
		if err := checkUnbuilt(s); err != nil {
			return nil, err
		}
	}
	if len(s.OnDeleteEmits) > 0 && hasDeclaredTTL(s) {
		return nil, notBuilt(dberr.Sprintf("this server does not build a table with both TTL and ON DELETE EMIT INTO delete hooks"))
	}
	t.Shared = s.Scope == syntax.ScopeShared
	if err := b.declaredColumns(&t.ColumnSchema, s.Columns, full); err != nil {
		return nil, err
	}
	var pk *syntax.Constraint
	for _, c := range s.Constraints {
		if c.Kind != syntax.ConstraintPrimaryKey {
			continue
		}
		if pk != nil {
			return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the table %s has two primary keys; a table has one", qualifiedIdent(full)))
		}
		pk = c
	}
	if pk == nil {
		return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the table %s has no primary key; a table has one", qualifiedIdent(full)))
	}
	pkName, err := constraintName(tableDef{t}, pk.Name, defaultPrimaryKeyName, full)
	if err != nil {
		return nil, err
	}
	ids := make([]catalog.ColumnID, len(pk.Columns))
	for i, c := range pk.Columns {
		pos, ok := t.ColumnIndexByName(c.Name)
		if !ok {
			return nil, notFoundIdent(catalog.ObjectColumn, dberr.Qualified(qualifiedIdent(full), dberr.IdentOf(c)))
		}
		col := t.Columns[pos]
		switch {
		case col.Type.Nullable():
			return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the primary key of the table %s has the column %s, which allows NULL; a column of a primary key does not allow NULL", qualifiedIdent(full), dberr.IdentOf(col)))
		case !col.Type.Keyable():
			return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the primary key of the table %s has the column %s of the type %s; a column of a primary key does not have the type JSON, Array, Struct, or Map", qualifiedIdent(full), dberr.IdentOf(col), dberr.IdentOf(col.Type)))
		case slices.Contains(ids[:i], col.ID):
			return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the primary key of the table %s has the column %s twice", qualifiedIdent(full), dberr.IdentOf(col)))
		}
		ids[i] = col.ID
	}
	if err := t.SetPrimaryKey(pkName, ids); err != nil {
		return nil, err
	}
	if err := tenantKey(t, s, full); err != nil {
		return nil, err
	}
	for _, step := range b.tableSteps() {
		if err := step(t, s, full); err != nil {
			return nil, err
		}
	}
	return t, nil
}

// declaredColumns adds the columns cols of a statement that creates t to
// t, in their order, each with its name and its type, which follow the
// rules of a column. full is the name of the object of t with its
// namespace.
func (b ddlBinder) declaredColumns(t *catalog.ColumnSchema, cols []*syntax.ColumnDef, full string) error {
	for _, c := range cols {
		if err := checkColumnName(c.Name.Name); err != nil {
			return err
		}
		typ, err := b.bindColumnType(c.Type)
		if err != nil {
			return err
		}
		if err := types.CheckStoredColumnType(typ); err != nil {
			return err
		}
		if _, dup := t.ColumnIndexByName(c.Name.Name); dup {
			fullID := qualifiedIdent(full)
			colID := dberr.IdentOf(c.Name)
			return dberr.NewMsg(reasons.ObjectAlreadyExists, dberr.Sprintf("%s has two columns with the name %s", fullID, colID),
				dberr.Field(reasons.MetadataObjectType, catalog.ObjectColumn),
				dberr.FieldIdent(reasons.MetadataObjectName, dberr.Qualified(fullID, colID)))
		}
		if _, err := t.AddColumn(c.Name.Name, typ); err != nil {
			return err
		}
	}
	return nil
}

// tenantKey makes the column of the TENANT KEY of the statement s, when it
// has one, the tenant column of t. full is the name of the table with its
// namespace.
func tenantKey(t *catalog.Table, s *syntax.CreateTable, full string) error {
	if s.Scope != syntax.ScopeTenant {
		return nil
	}
	return setTenantColumn(&t.ColumnSchema, s.TenantKey, full)
}

// checkTenantKeyColumnDef fails with INVALID_REQUEST when the column key of
// TENANT KEY, among the columns cols of a statement, has DEFAULT,
// AUTO_INCREMENT, a generated expression, or a TTL: each would give the
// column a value that the statement that writes the row does not name, and
// the column decides the tenant of the row. key is nil for a statement
// without TENANT KEY. full is the name of the object with its namespace.
func checkTenantKeyColumnDef(cols []*syntax.ColumnDef, key *syntax.Ident, full string) error {
	if key == nil {
		return nil
	}
	for _, c := range cols {
		if c.Name.Name != key.Name {
			continue
		}
		if c.Default != nil || c.AutoIncrement || c.Generated != nil || c.TTL != nil {
			return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the column %s of TENANT KEY of the table %s has DEFAULT, AUTO_INCREMENT, a generated expression, or a TTL; the column of TENANT KEY has none of them", dberr.IdentOf(c.Name), qualifiedIdent(full)))
		}
	}
	return nil
}

func hasDeclaredTTL(s *syntax.CreateTable) bool {
	return len(s.InTupleTTLs) > 0 || slices.ContainsFunc(s.Columns, func(c *syntax.ColumnDef) bool { return c.TTL != nil })
}

// checkUnbuilt fails with UNIMPLEMENTED when the statement s declares what
// this server does not build: the TTL of the table or of its columns.
func checkUnbuilt(s *syntax.CreateTable) error {
	if len(s.InTupleTTLs) > 0 {
		return notBuilt(dberr.Sprintf("this server does not build in-tuple TTL clauses"))
	}
	if slices.ContainsFunc(s.Columns, func(c *syntax.ColumnDef) bool { return c.TTL != nil }) {
		return notBuilt(dberr.Sprintf("this server does not build the TTL of a standard table and of its columns"))
	}
	return nil
}

// tableStep binds a part of the definition of the table that the statement
// s creates into t, which has the columns, the primary key, and the tenant
// column of the statement. full is the name of the table, with its
// namespace.
type tableStep func(t *catalog.Table, s *syntax.CreateTable, full string) error

// tableSteps returns the steps of the bind of CREATE TABLE after its
// columns, its primary key, and TENANT KEY, in their order. Each step is in
// the file of its area. The links come after the unique constraints, as a
// link of the table to itself can name one, and before the expressions,
// which a link fails.
func (b ddlBinder) tableSteps() []tableStep {
	expressions := func(t *catalog.Table, s *syntax.CreateTable, full string) error {
		return b.columnExpressions(tableDef{t}, s.Columns, full)
	}
	checks := func(t *catalog.Table, s *syntax.CreateTable, full string) error {
		return b.checkConstraints(tableDef{t}, s.Constraints, full)
	}
	steps := []tableStep{uniqueConstraints, b.links, expressions, autoIncrementColumns, indexes, linkIndexes, checks}
	if b.s.cfg.allowTTLDDL {
		steps = append(steps, func(t *catalog.Table, s *syntax.CreateTable, full string) error {
			return bindCreateTableTTL(b, t, s, full)
		})
	}
	steps = append(steps, func(t *catalog.Table, s *syntax.CreateTable, full string) error {
		return bindCreateTableOnDeleteEmits(b, t, s, full)
	})
	return steps
}

// maxEntrySets is the limit of the indexes and unique constraints of a table,
// counted together: each has an entry for each row, so a write of a row writes
// one entry for each. The primary key is the key of the row, and is not
// counted.
const maxEntrySets = 64

// checkEntrySets fails with INVALID_VALUE when the table t, whose name with
// its namespace is full, has more indexes and unique constraints together than
// maxEntrySets.
func checkEntrySets(t *catalog.Table, full string) error {
	if n := len(t.Indexes) + len(t.Uniques); n > maxEntrySets {
		return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the table %s would have %d indexes and unique constraints, more than the limit of %d of a table", qualifiedIdent(full), n, maxEntrySets))
	}
	return nil
}

// checkColumnName returns INVALID_VALUE when name, the name that a statement
// gives to a new column, breaks the rule of the names of objects or begins
// with reservedPrefix, which the DB keeps for the columns of its own use.
// Each statement that names a new column checks the name here.
func checkColumnName(name string) error {
	vn, err := types.ParseName("column", name)
	if err != nil {
		return err
	}
	if strings.HasPrefix(name, reservedPrefix) {
		return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the name of the column %s begins with %q, which the DB keeps for the columns of its own use", dberr.IdentOf(vn), reservedPrefix))
	}
	return nil
}

// constraintName returns the name of a new constraint of d: name, which
// CONSTRAINT gives, or given when name is nil. full is the name of d with
// its namespace. A name that the statement gives follows the rule of the
// names of objects, does not begin with "_", which the DB keeps for the
// names that it gives, and is the name of no constraint of d, or else gives
// OBJECT_ALREADY_EXISTS. A name that
// the DB gives and that is longer than the limit of a name gives
// INVALID_VALUE: the DB does not shorten it, because a shortened name could
// be the name of another constraint.
func constraintName(d schemaDef, name *syntax.Ident, given, full string) (string, error) {
	fullID := qualifiedIdent(full)
	if name == nil {
		if len(given) > types.NameMaxBytes {
			return "", dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the name that the DB gives to a constraint of the table %s, which begins with %q, has %d bytes, more than the limit of %d bytes of a name; name the constraint with CONSTRAINT", fullID, nameIdent("constraint", given[:types.NameMaxBytes]), len(given), types.NameMaxBytes))
		}
		return given, nil
	}
	n := name.Name
	vn, err := types.ParseName("constraint", n)
	if err != nil {
		return "", err
	}
	nID := dberr.IdentOf(vn)
	if strings.HasPrefix(n, reservedPrefix) {
		return "", dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the name of the constraint %s begins with %q, which the DB keeps for the names that it gives", nID, reservedPrefix))
	}
	if d.hasConstraint(n) {
		return "", dberr.NewMsg(reasons.ObjectAlreadyExists, dberr.Sprintf("the table %s has two constraints with the name %s", fullID, nID),
			dberr.Field(reasons.MetadataObjectType, catalog.ObjectConstraint),
			dberr.FieldIdent(reasons.MetadataObjectName, dberr.Qualified(fullID, nID)))
	}
	return n, nil
}

// setTenantColumn makes the column name the tenant column of t: the column
// of TENANT KEY. The column is of a tenant type, which CREATE TENANT TYPE
// defines, and does not allow NULL. The column can also be a column of the
// primary key of a table. full is the name of the object with its
// namespace.
func setTenantColumn(t *catalog.ColumnSchema, name *syntax.Ident, full string) error {
	pos, ok := t.ColumnIndexByName(name.Name)
	if !ok {
		return notFoundIdent(catalog.ObjectColumn, dberr.Qualified(qualifiedIdent(full), dberr.IdentOf(name)))
	}
	col := t.Columns[pos]
	nominal := col.Type.NonNull()
	var tenantType ids.TenantTypeID
	var isTenant bool
	if nominal.Kind() == types.Nominal {
		tenantType, isTenant = nominal.NominalTarget().TenantType()
	}
	switch {
	case !isTenant:
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the column %s of TENANT KEY of the table %s has the type %s; the column of TENANT KEY has a tenant type, which CREATE TENANT TYPE defines", dberr.IdentOf(col), qualifiedIdent(full), dberr.IdentOf(col.Type)))
	case col.Type.Nullable():
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the column %s of TENANT KEY of the table %s allows NULL; the column of TENANT KEY does not allow NULL", dberr.IdentOf(col), qualifiedIdent(full)))
	}
	t.TenantColumn = col.ID
	t.TenantType = tenantType
	return nil
}
