package bind

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// defaultPrimaryKeyName is the name of a primary key that the statement does
// not name with CONSTRAINT.
const defaultPrimaryKeyName = "_pkey"

// reservedPrefix begins the names of the constraints that the DB gives and
// of the columns that the DB keeps for its own use. A name of a column or of
// a constraint that the statement gives does not begin with it.
const reservedPrefix = "_"

// bindCreateTable binds CREATE TABLE [IF NOT EXISTS] <table> (<column>
// <type>, ..., [TENANT KEY (<column>),] [CONSTRAINT <name>] PRIMARY KEY
// (<column>, ...)). It reads the names of the namespace and of the table through
// Reads, so the transaction reads that the name is not used. With IF NOT
// EXISTS, a name that an object already has binds to Nothing, and the
// statement does not check its definition.
func (b *binder) bindCreateTable(s *syntax.CreateTable) (Statement, error) {
	if s.Trail {
		return nil, notBuilt("this server does not build CREATE TRAIL")
	}
	ns, nsName, err := namespace(s.Name.Schema, b.catalog.Reads)
	if err != nil {
		return nil, err
	}
	name := s.Name.Name.Name
	full := nsName + "." + name
	_, found, err := b.catalog.Reads.Name(ns, name)
	if err != nil {
		return nil, err
	}
	if found {
		if s.IfNotExists {
			return &Nothing{}, nil
		}
		//msgcheck:allow the message and the metadata hold the type and the name of an object, which the rule allows
		return nil, dberr.New(reasons.ObjectAlreadyExists, fmt.Sprintf("the namespace %s already has an object with the name of the table %s", nsName, full),
			dberr.Field(reasons.MetadataObjectType, "table"),
			//msgcheck:allow the name of an object is allowed in an error
			dberr.Field(reasons.MetadataObjectName, full))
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
func (b *binder) bindDropTable(s *syntax.DropTable) (Statement, error) {
	if s.Trail {
		return nil, notBuilt("this server does not build DROP TRAIL")
	}
	t, _, err := table(s.Name, b.catalog.Reads)
	if err != nil {
		if e, ok := errors.AsType[*dberr.Error](err); ok && s.IfExists && e.Reason() == reasons.ObjectNotFound {
			return &Nothing{}, nil
		}
		return nil, err
	}
	ns, nsName, err := namespace(s.Name.Schema, b.catalog.Uses)
	if err != nil {
		return nil, err
	}
	return &DropTable{Namespace: ns, Name: s.Name.Name.Name, Full: nsName + "." + s.Name.Name.Name, ID: t.ID}, nil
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
func (b *binder) tableDefinition(s *syntax.CreateTable, full string) (*catalog.Table, error) {
	short := s.Name.Name.Name
	if err := types.CheckName("table", short); err != nil {
		return nil, err
	}
	t := catalog.NewTable(0)
	t.AppendOnly = s.AppendOnly
	if err := checkTableKind(s, full); err != nil {
		return nil, err
	}
	if err := bindSharedTable(t, s, full); err != nil {
		return nil, err
	}
	for _, c := range s.Columns {
		if err := checkColumnName(c.Name.Name); err != nil {
			return nil, err
		}
		typ, err := b.bindColumnType(c.Type)
		if err != nil {
			return nil, err
		}
		if _, dup := t.ColumnIndexByName(c.Name.Name); dup {
			column := short + "." + c.Name.Name
			//msgcheck:allow the message and the metadata hold the names of a column and a table, which the rule allows
			return nil, dberr.New(reasons.ObjectAlreadyExists, fmt.Sprintf("the table %s has two columns with the name %s", full, c.Name.Name),
				dberr.Field(reasons.MetadataObjectType, "column"),
				//msgcheck:allow the name of an object is allowed in an error
				dberr.Field(reasons.MetadataObjectName, column))
		}
		if _, err := t.AddColumn(c.Name.Name, typ); err != nil {
			return nil, err
		}
	}
	if s.AppendOnly {
		return b.appendOnlyDefinition(t, s, full)
	}
	var pk *syntax.Constraint
	for _, c := range s.Constraints {
		if c.Kind != syntax.ConstraintPrimaryKey {
			continue
		}
		if pk != nil {
			//msgcheck:allow the name of a table is allowed in an error
			return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the table %s has two primary keys; a table has one", full))
		}
		pk = c
	}
	if pk == nil {
		//msgcheck:allow the name of a table is allowed in an error
		return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the table %s has no primary key; a table has one", full))
	}
	pkName, err := constraintName(t, pk.Name, defaultPrimaryKeyName, short, full)
	if err != nil {
		return nil, err
	}
	ids := make([]catalog.ColumnID, len(pk.Columns))
	for i, c := range pk.Columns {
		pos, ok := t.ColumnIndexByName(c.Name)
		if !ok {
			return nil, notFound("column", short+"."+c.Name)
		}
		col := t.Columns[pos]
		switch {
		case col.Type.Nullable():
			//msgcheck:allow the names of a column and a table are allowed in an error
			return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the primary key of the table %s has the column %s, which allows NULL; a column of a primary key does not allow NULL", full, col.Name))
		case !col.Type.Keyable():
			//msgcheck:allow the message holds the names of a column, a table, and a type, which the rule allows
			return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the primary key of the table %s has the column %s of the type %s; a column of a primary key does not have the type JSON, Array, Struct, or Map", full, col.Name, col.Type))
		case slices.Contains(ids[:i], col.ID):
			//msgcheck:allow the names of a column and a table are allowed in an error
			return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the primary key of the table %s has the column %s twice", full, col.Name))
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

// tenantKey makes the column of the TENANT KEY of the statement s, when it
// has one, the tenant column of t. full is the name of the table with its
// namespace. A table has at most one TENANT KEY.
func tenantKey(t *catalog.Table, s *syntax.CreateTable, full string) error {
	switch len(s.TenantKeys) {
	case 0:
		return nil
	case 1:
		return setTenantColumn(t, s.TenantKeys[0].Name, s.Name.Name.Name, full)
	}
	//msgcheck:allow the name of a table is allowed in an error
	return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the table %s has two tenant keys; a table has one", full))
}

// checkTableKind fails when the statement s declares what its kind of table
// does not have, or what this server does not build. The TTL of a standard
// table and of its columns fails with UNIMPLEMENTED. A standard table has no
// TIME INDEX, which fails with INVALID_REQUEST. An Append-Only table has no
// LINK, no TTL of a column, which replaces a value that the table never
// updates, and no AUTO_INCREMENT column, which fail with INVALID_REQUEST.
func checkTableKind(s *syntax.CreateTable, full string) error {
	if s.TrailingScope {
		return notBuilt("this server does not build trailing TENANT KEY or SHARED clauses")
	}
	if len(s.InTupleTTLs) > 0 {
		return notBuilt("this server does not build in-tuple TTL clauses")
	}
	if len(s.Settings) > 0 {
		return notBuilt("this server does not build WITH settings on CREATE APPEND ONLY TABLE")
	}
	if len(s.TimeKeys) > 0 || len(s.DedupKeys) > 0 || len(s.SubjectKeys) > 0 {
		return notBuilt("this server does not build TIME KEY, DEDUP KEY, or SUBJECT KEY")
	}
	if slices.ContainsFunc(s.Links, func(l *syntax.LinkDef) bool { return l.Enforced }) {
		return notBuilt("this server does not build ENFORCED links")
	}
	if !s.AppendOnly {
		if len(s.TimeIndexes) > 0 {
			//msgcheck:allow the name of a table is allowed in an error
			return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the table %s declares TIME INDEX, which only an Append-Only table has; create it with CREATE APPEND ONLY TABLE", full))
		}
		if s.TTL != nil || slices.ContainsFunc(s.Columns, func(c *syntax.ColumnDef) bool { return c.TTL != nil }) {
			return notBuilt("this server does not build the TTL of a standard table and of its columns")
		}
		return nil
	}
	if len(s.Links) > 0 {
		//msgcheck:allow the name of a table is allowed in an error
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the Append-Only table %s declares LINK, which an Append-Only table does not have", full))
	}
	for _, c := range s.Columns {
		switch {
		case c.TTL != nil:
			//msgcheck:allow the names of a column and a table are allowed in an error
			return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the column %s of the Append-Only table %s declares TTL ... SET; an Append-Only table updates no value, and has the TTL of the table alone", c.Name.Name, full))
		case c.AutoIncrement:
			//msgcheck:allow the names of a column and a table are allowed in an error
			return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the column %s of the Append-Only table %s is AUTO_INCREMENT, which an Append-Only table does not have", c.Name.Name, full))
		}
	}
	return nil
}

// appendOnlyDefinition binds the rest of the definition of the Append-Only
// table t that the statement s creates, whose columns are bound: it has no
// primary key and no unique constraint, which fail with INVALID_REQUEST. It
// binds TENANT KEY, TIME INDEX, the DEFAULT and the AS (...) STORED of the
// columns, the indexes, the CHECK constraints, and the TTL. full is the
// name of the table with its namespace.
func (b *binder) appendOnlyDefinition(t *catalog.Table, s *syntax.CreateTable, full string) (*catalog.Table, error) {
	for _, c := range s.Constraints {
		if c.Kind != syntax.ConstraintCheck {
			//msgcheck:allow the name of a table is allowed in an error
			return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the Append-Only table %s declares a primary key or a unique constraint, which an Append-Only table does not have", full))
		}
	}
	if err := tenantKey(t, s, full); err != nil {
		return nil, err
	}
	if err := timeIndex(t, s, full); err != nil {
		return nil, err
	}
	for _, step := range []tableStep{b.columnExpressions, b.indexes, b.checkConstraints, b.appendOnlyTTL} {
		if err := step(t, s, full); err != nil {
			return nil, err
		}
	}
	return t, nil
}

// timeIndex makes the column of the TIME INDEX of the statement s the TIME
// INDEX of the Append-Only table t. The statement declares exactly one, of a
// TIMESTAMP column that does not allow NULL and is not generated, or fails
// with INVALID_REQUEST. full is the name of the table with its namespace.
func timeIndex(t *catalog.Table, s *syntax.CreateTable, full string) error {
	if n := len(s.TimeIndexes); n != 1 {
		//msgcheck:allow the message holds the name of a table and a count, which the rule allows
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the Append-Only table %s declares TIME INDEX %d times; it declares TIME INDEX (<column>) once", full, n))
	}
	name := s.TimeIndexes[0].Name
	pos, ok := t.ColumnIndexByName(name)
	if !ok {
		return notFound("column", s.Name.Name.Name+"."+name)
	}
	col := t.Columns[pos]
	switch {
	case col.Type.ValueType().Kind() != types.Timestamp || col.Type.Nullable():
		//msgcheck:allow the message holds the names of a column, a table, and a type, which the rule allows
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the TIME INDEX column %s of the Append-Only table %s has the type %s; the column of TIME INDEX is a TIMESTAMP that does not allow NULL", col.Name, full, col.Type))
	case s.Columns[pos].Generated != nil:
		//msgcheck:allow the names of a column and a table are allowed in an error
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the TIME INDEX column %s of the Append-Only table %s is a generated column; the column of TIME INDEX is not generated", col.Name, full))
	}
	t.TimeIndexColumn = col.ID
	return nil
}

// appendOnlyTTL binds the TTL of the statement s, a step of CREATE APPEND
// ONLY TABLE, into the Append-Only table t, whose TIME INDEX is bound. The
// TTL is a TIMESTAMP, or fails with TYPE_MISMATCH. It has the form <the
// column of TIME INDEX> + <INTERVAL literal>, or fails with INVALID_REQUEST.
// The interval is at least catalog.AppendOnlyTTLMinMicros, or fails with
// INVALID_VALUE. full is the name of the table with its namespace.
func (b *binder) appendOnlyTTL(t *catalog.Table, s *syntax.CreateTable, full string) error {
	if s.TTL == nil {
		return nil
	}
	short := s.Name.Name.Name
	rule := &exprRule{what: "the TTL of the table " + short, table: t, deterministic: true}
	pos, _ := t.ColumnIndex(t.TimeIndexColumn)
	f, ok := s.TTL.(*syntax.Fold)
	var lit *syntax.TypedLiteral
	if ok && len(f.Steps) == 1 && f.Steps[0].Op == syntax.OpAdd {
		lit, _ = f.Steps[0].Y.(*syntax.TypedLiteral)
	}
	if lit == nil || lit.Type != syntax.TypeInterval || !namesColumn(f.First, t.Columns[pos].Name) {
		x, err := b.kept(rule, short, func(sc *scope) (*Expr, error) { return b.compile(s.TTL, sc) })
		if err != nil {
			return err
		}
		if k := x.Type().ValueType().Kind(); k != types.Timestamp {
			//msgcheck:allow the message holds the name of a table and a type, which the rule allows
			return dberr.New(reasons.TypeMismatch, fmt.Sprintf("the TTL of the Append-Only table %s has the type %s; a TTL is a TIMESTAMP", full, x.Type()))
		}
		//msgcheck:allow the message holds the names of a table and a column, which the rule allows
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the TTL of the Append-Only table %s is not %s + INTERVAL '<period>'; a TTL adds an INTERVAL literal to the column of TIME INDEX", full, t.Columns[pos].Name))
	}
	iv, err := b.kept(rule, short, func(sc *scope) (*Expr, error) { return b.compile(lit, sc) })
	if err != nil {
		return err
	}
	v, err := iv.Eval(nil, &Env{})
	if err != nil {
		return err
	}
	if micros := v.AsInterval().Micros(); micros < catalog.AppendOnlyTTLMinMicros {
		//msgcheck:allow the message holds the name of a table and a period, which the rule allows
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the TTL of the Append-Only table %s adds %s, shorter than the shortest TTL of 1 day", full, v.AsInterval().Format()))
	}
	t.TTLInterval = v.AsInterval()
	return nil
}

// namesColumn reports whether e is the column name alone.
func namesColumn(e syntax.Expr, name string) bool {
	c, ok := e.(*syntax.ColumnRef)
	return ok && len(c.Parts) == 1 && c.Parts[0].Name == name
}

// tableStep binds a part of the definition of the table that the statement
// s creates into t, which has the columns, the primary key, and the tenant
// column of the statement. full is the name of the table, with its
// namespace.
type tableStep func(t *catalog.Table, s *syntax.CreateTable, full string) error

// tableSteps returns the steps of the bind of CREATE TABLE after its
// columns, its primary key, and TENANT KEY, in their order. Each step is in
// the file of its area.
func (b *binder) tableSteps() []tableStep {
	return []tableStep{b.links, b.columnExpressions, b.autoIncrementColumns, b.uniqueConstraints, b.indexes, b.checkConstraints}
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
		//msgcheck:allow the message holds the name of a table and counts, which the rule allows
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the table %s would have %d indexes and unique constraints, more than the limit of %d of a table", full, n, maxEntrySets))
	}
	return nil
}

// checkColumnName returns INVALID_VALUE when name, the name that a statement
// gives to a new column, breaks the rule of the names of objects or begins
// with reservedPrefix, which the DB keeps for the columns of its own use.
// Each statement that names a new column checks the name here.
func checkColumnName(name string) error {
	if err := types.CheckName("column", name); err != nil {
		return err
	}
	if strings.HasPrefix(name, reservedPrefix) {
		//msgcheck:allow the name of a column is allowed in an error
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the name of the column %s begins with %q, which the DB keeps for the columns of its own use", name, reservedPrefix))
	}
	return nil
}

// constraintName returns the name of a new constraint of the table t: name,
// which CONSTRAINT gives, or given when name is nil. short and full are the
// name of the table without and with its namespace. A name that the
// statement gives follows the rule of the names of objects, does not begin
// with "_", which the DB keeps for the names that it gives, and is the name
// of no constraint of t, or else gives OBJECT_ALREADY_EXISTS. A name that
// the DB gives and that is longer than the limit of a name gives
// INVALID_VALUE: the DB does not shorten it, because a shortened name could
// be the name of another constraint.
func constraintName(t *catalog.Table, name *syntax.Ident, given, short, full string) (string, error) {
	if name == nil {
		if len(given) > types.NameMaxBytes {
			//msgcheck:allow the message holds the name of a table and the start of the name of a constraint, which the rule allows; the names of columns, which are lowercase letters, digits, and _, make the name, so its start is whole characters
			return "", dberr.New(reasons.InvalidValue, fmt.Sprintf("the name that the DB gives to a constraint of the table %s, which begins with %q, has %d bytes, more than the limit of %d bytes of a name; name the constraint with CONSTRAINT", full, given[:types.NameMaxBytes], len(given), types.NameMaxBytes))
		}
		return given, nil
	}
	n := name.Name
	if err := types.CheckName("constraint", n); err != nil {
		return "", err
	}
	if strings.HasPrefix(n, reservedPrefix) {
		//msgcheck:allow the name of a constraint is allowed in an error
		return "", dberr.New(reasons.InvalidValue, fmt.Sprintf("the name of the constraint %s begins with %q, which the DB keeps for the names that it gives", n, reservedPrefix))
	}
	if t.HasConstraint(n) {
		//msgcheck:allow the message and the metadata hold the names of a constraint and a table, which the rule allows
		return "", dberr.New(reasons.ObjectAlreadyExists, fmt.Sprintf("the table %s has two constraints with the name %s", full, n),
			dberr.Field(reasons.MetadataObjectType, "constraint"),
			//msgcheck:allow the name of an object is allowed in an error
			dberr.Field(reasons.MetadataObjectName, short+"."+n))
	}
	return n, nil
}

// setTenantColumn makes the column name the tenant column of t: the column
// of TENANT KEY. The column is STRING, UUID, INT64, or UINT64, and does not allow NULL. The
// column can also be a column of the primary key. short and full are the
// name of the table without and with its namespace.
func setTenantColumn(t *catalog.Table, name, short, full string) error {
	pos, ok := t.ColumnIndexByName(name)
	if !ok {
		return notFound("column", short+"."+name)
	}
	col := t.Columns[pos]
	switch {
	case !tenant.ColumnKind(col.Type.ValueType().Kind()):
		//msgcheck:allow the message holds the names of a column, a table, and a type, which the rule allows
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the column %s of TENANT KEY of the table %s has the type %s; the column of TENANT KEY has the type STRING, UUID, INT64, or UINT64", col.Name, full, col.Type))
	case col.Type.Nullable():
		//msgcheck:allow the names of a column and a table are allowed in an error
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the column %s of TENANT KEY of the table %s allows NULL; the column of TENANT KEY does not allow NULL", col.Name, full))
	}
	t.TenantColumn = col.ID
	return nil
}
