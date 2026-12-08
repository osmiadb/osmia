package bind

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/functions"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// The actions of ALTER TABLE on the type of a column change the definition
// alone: SET DATA TYPE, DROP EXPRESSION, and ADD, RENAME, and DROP FIELD.
// A change of a type ends at once when the stored values keep their bytes:
// the type allows NULL, a DECIMAL gets more digits with the same scale, a
// TIMESTAMP gets another time zone, or a REF turns into the type of its key.
// A change that needs the rows checked, a type that stops allowing NULL or
// the type of a key that turns into a REF, runs in the background on a
// table that exists, and at once on a table of the same transaction
// (alter_same_tx.go).
//
// After a change, each expression that the table keeps binds again with the
// new definition, or the statement fails with DEPENDENTS_EXIST that names
// the first that does not. The changes keep the order of the values of a
// type, so an index and a unique constraint keep taking their columns. A
// change of the time zone also fails with DEPENDENTS_EXIST when a generated
// column or a CHECK constraint reads the time zone of the column
// (checkZoneUses).

// alterTypes binds the actions of ALTER TABLE on the types and the fields of
// the columns, and the actions that add or rebuild an index or a
// constraint, into a: SET DATA TYPE, DROP EXPRESSION, ADD FIELD, RENAME
// FIELD, and DROP FIELD here, and ADD INDEX, REBUILD INDEX, ADD CONSTRAINT,
// and REBUILD CONSTRAINT in alter_same_tx.go.
func (b *binder) alterTypes(s *syntax.AlterTable, a *AlterTable) error {
	//exhaustive:ignore
	switch s.Action {
	case syntax.AlterSetDataType:
		return b.setDataType(s, a)
	case syntax.AlterDropExpression:
		return b.dropExpression(s, a)
	case syntax.AlterAddField, syntax.AlterRenameField, syntax.AlterDropField:
		return b.alterField(s, a)
	}
	return b.addOrRebuild(s, a)
}

// alteredColumn returns the position in a.Def of the column that the action
// of s names. A column that the table does not have fails with
// OBJECT_NOT_FOUND.
func alteredColumn(s *syntax.AlterTable, a *AlterTable) (int, error) {
	pos, ok := a.Def.ColumnIndexByName(s.Column.Name)
	if !ok {
		return 0, notFound("column", s.Name.Name.Name+"."+s.Column.Name)
	}
	return pos, nil
}

// typeChange is a change of the type of a column that SET DATA TYPE makes.
type typeChange struct {
	// to is the type of the column after the change. A change that keeps
	// the kind and the arguments of the type keeps its parts, with the IDs
	// of the fields of its Structs.
	to types.Type
	// allowsNull is true when the change makes the column allow NULL, and
	// refusesNull when it makes the column stop allowing it.
	allowsNull, refusesNull bool
	// fromRef is true when a REF turns into the type of its key, and toRef
	// when the type of a key turns into a REF.
	fromRef, toRef bool
	// nominalSwitch is true when switching between a nominal type M and its
	// exact base scalar type B without changing Nullable.
	nominalSwitch bool
	// zone is true when a TIMESTAMP gets another time zone.
	zone bool
}

// class returns the class of the change: a change that needs the rows
// checked runs in the background.
func (c typeChange) class() alterClass {
	if c.refusesNull || c.toRef {
		return background
	}
	return immediate
}

// changeOf returns the change of the type of the column col, of the table
// whose name with its namespace is full, to the type to. Another change
// than those that typeChange holds fails with INVALID_REQUEST: the values
// would need a conversion, which a generated column makes.
func changeOf(col catalog.Column, to types.Type, full string) (typeChange, error) {
	from := col.Type
	f, t := from.NonNull(), to.NonNull()
	c := typeChange{allowsNull: !from.Nullable() && to.Nullable(), refusesNull: from.Nullable() && !to.Nullable()}
	base := f
	switch {
	case sameType(f, t):
	case f.Kind() == types.Decimal && t.Kind() == types.Decimal:
		if t.Scale() != f.Scale() || t.Precision() < f.Precision() {
			//msgcheck:allow the message holds the names of a column and a table, and types, which the rule allows
			return typeChange{}, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the column %s of the table %s has the type %s, and SET DATA TYPE %s gives it fewer digits or another scale; a DECIMAL gets more digits with the same scale", col.Name, full, from, to))
		}
		base = t
	case f.Kind() == types.Timestamp && t.Kind() == types.Timestamp:
		base, c.zone = t, true
	case f.Kind() == types.Ref && t.Kind() != types.Ref && sameType(f.KeyType(), t):
		base, c.fromRef = t, true
	case t.Kind() == types.Ref && f.Kind() != types.Ref && sameType(f, t.KeyType()):
		base, c.toRef = t, true
	case f.Kind() == types.Nominal && t.Kind() != types.Nominal && sameType(f.ValueType(), t):
		if from.Nullable() != to.Nullable() {
			//msgcheck:allow the message holds the names of a column and a table, and types, which the rule allows
			return typeChange{}, dberr.New(reasons.InvalidRequest, fmt.Sprintf("SET DATA TYPE changes both nullability and nominal type of the column %s of the table %s from %s to %s; switch between a nominal type and its base type without changing Nullable", col.Name, full, from, to))
		}
		base, c.nominalSwitch = t, true
	case t.Kind() == types.Nominal && f.Kind() != types.Nominal && sameType(f, t.ValueType()):
		if from.Nullable() != to.Nullable() {
			//msgcheck:allow the message holds the names of a column and a table, and types, which the rule allows
			return typeChange{}, dberr.New(reasons.InvalidRequest, fmt.Sprintf("SET DATA TYPE changes both nullability and nominal type of the column %s of the table %s from %s to %s; switch between a nominal type and its base type without changing Nullable", col.Name, full, from, to))
		}
		base, c.nominalSwitch = t, true
	default:
		//msgcheck:allow the message holds the names of a column and a table, and types, which the rule allows
		return typeChange{}, dberr.New(reasons.InvalidRequest, fmt.Sprintf("SET DATA TYPE changes the type %s of the column %s of the table %s to %s, which needs a conversion of the values; add a column AS (CAST(...)) STORED, and swap the columns after it is filled", from, col.Name, full, to))
	}
	c.to = base
	if to.Nullable() {
		var err error
		if c.to, err = types.NullableOf(base); err != nil {
			return typeChange{}, err
		}
	}
	return c, nil
}

// sameType reports whether a and b are the same type, as types.Equal says,
// with the same time zone in each TIMESTAMP.
func sameType(a, b types.Type) bool { return a.Equal(b) && !zonesDiffer(a, b) }

// zonesDiffer reports whether a TIMESTAMP in a has another time zone than
// the TIMESTAMP at its place in b, or a part of a has another kind than its
// place in b.
func zonesDiffer(a, b types.Type) bool {
	a, b = a.NonNull(), b.NonNull()
	if a.Kind() != b.Kind() {
		return true
	}
	// The other kinds have no time zone and no part.
	//exhaustive:ignore
	switch a.Kind() {
	case types.Timestamp:
		return a.Zone() != b.Zone()
	case types.Array:
		return zonesDiffer(a.Elem(), b.Elem())
	case types.Map:
		return zonesDiffer(a.Key(), b.Key()) || zonesDiffer(a.Value(), b.Value())
	case types.Struct:
		fa, fb := a.Fields(), b.Fields()
		if len(fa) != len(fb) {
			return true
		}
		for i := range fa {
			if zonesDiffer(fa[i].Type, fb[i].Type) {
				return true
			}
		}
	}
	return false
}

// setDataType binds ALTER COLUMN <column> SET DATA TYPE <type>. The change
// of the type is one of typeChange, of its class. A column of the primary
// key, of TENANT KEY, of TIME INDEX, or with AUTO_INCREMENT does not come
// to allow NULL, which fails with INVALID_REQUEST. The type of the column
// of the primary key that a REF points to does not change, which fails with
// DEPENDENTS_EXIST. A REF that turns into the type of its key loses its key
// and its place among the links that point to its target. A REF that stops
// allowing NULL closes no cycle of such links (alter_same_tx.go).
func (b *binder) setDataType(s *syntax.AlterTable, a *AlterTable) error {
	pos, err := alteredColumn(s, a)
	if err != nil {
		return err
	}
	col := a.Def.Columns[pos]
	to, err := b.bindColumnType(s.Type, b.alterRefType)
	if err != nil {
		return err
	}
	if err := checkLinkType(to, col.Name, a.Full); err != nil {
		return err
	}
	c, err := changeOf(col, to, a.Full)
	if err != nil {
		return err
	}
	if a.Def.AppendOnly && col.ID == a.Def.TimeIndexColumn && !c.nominalSwitch {
		//msgcheck:allow the message holds the names of a table and a column, which the rule allows
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("ALTER TABLE ... %s of the Append-Only table %s: the column %s is the column of TIME INDEX, which orders the rows and does not change", s.Action, a.Full, col.Name))
	}
	if err := b.checkAlterClass(s, a, c.class()); err != nil {
		return err
	}
	if c.allowsNull {
		if err := keepsNotNull(a.Def, col, a.Full); err != nil {
			return err
		}
	}
	short := s.Name.Name.Name
	if err := b.checkLinkedKey(a.Def, col, c.to, c.nominalSwitch, short); err != nil {
		return err
	}
	if c.nominalSwitch {
		a.CheckLinks = true
	}
	a.Def.Columns[pos].Type = c.to
	switch {
	case c.fromRef:
		if err := b.unlink(a, col); err != nil {
			return err
		}
	case c.toRef:
		if err := b.link(a, a.Def.Columns[pos]); err != nil {
			return err
		}
	case c.refusesNull && c.to.Kind() == types.Ref:
		if err := b.checkNotNullLink(a, a.Def.Columns[pos]); err != nil {
			return err
		}
	case c.refusesNull:
		if err := b.checkNotNullTableLinks(a, col.ID); err != nil {
			return err
		}
	}
	if err := b.checkDependents(a, short, col.Name); err != nil {
		return err
	}
	if c.zone {
		return b.checkZoneUses(a.Def, short, pos)
	}
	return nil
}

// keepsNotNull fails with INVALID_REQUEST when col, a column of t, which
// is the table full, is a column that never holds NULL: a column of the
// primary key, of TENANT KEY, or of TIME INDEX, or an AUTO_INCREMENT
// column.
func keepsNotNull(t *catalog.Table, col catalog.Column, full string) error {
	var what string
	switch {
	case slices.Contains(t.PrimaryKey.Columns, col.ID):
		what = "a column of the primary key"
	case col.ID == t.TenantColumn:
		what = "the column of TENANT KEY"
	case col.ID == t.TimeIndexColumn:
		what = "the column of TIME INDEX"
	case col.AutoIncrement:
		what = "an AUTO_INCREMENT column"
	default:
		return nil
	}
	//msgcheck:allow the message holds the names of a column and a table, which the rule allows; what is a constant
	return dberr.New(reasons.InvalidRequest, fmt.Sprintf("SET DATA TYPE makes the column %s of the table %s allow NULL, and it is %s, which does not allow NULL", col.Name, full, what))
}

// checkLinkedKey fails with DEPENDENTS_EXIST when SET DATA TYPE changes the
// type of a column referenced by a REF or a table-level LINK. For nominal-to-
// base switches (nominalSwitch == true), table-level LINK agreement is checked
// at the end of the DDL ExecuteTx instead of immediately.
func (b *binder) checkLinkedKey(t *catalog.Table, col catalog.Column, to types.Type, nominalSwitch bool, short string) error {
	isPK := slices.Contains(t.PrimaryKey.Columns, col.ID)
	if len(t.IncomingLinks) > 0 && isPK && !sameType(col.Type, to) {
		l := t.IncomingLinks[0]
		from := t
		if l.Table != t.ID {
			var err error
			if from, err = b.readTable(l.Table); err != nil {
				return err
			}
		}
		pos, found := from.ColumnIndex(l.Column)
		if !found {
			return fmt.Errorf("the link %d of the table %d, which points to the table %d, is no column of the table", l.Column, l.Table, t.ID)
		}
		column := from.Columns[pos].Name
		//msgcheck:allow the message and the metadata hold the names of tables and of columns, which the rule allows
		return dberr.New(reasons.DependentsExist, fmt.Sprintf("SET DATA TYPE changes the type of the primary key column %s, and the column %s of the table %s points to its rows; drop that column or change its type first", col.Name, column, l.TableName),
			dberr.Field(reasons.MetadataObjectType, "column"),
			//msgcheck:allow the name of an object is allowed in an error
			dberr.Field(reasons.MetadataObjectName, access.LinkName(l.TableName, column)))
	}
	if nominalSwitch || sameType(col.Type.NonNull(), to.NonNull()) {
		return nil
	}
	if isPK && len(t.IncomingTableLinks) > 0 {
		l := t.IncomingTableLinks[0]
		//msgcheck:allow the message and the metadata hold the names of tables, a column, and a link, which the rule allows
		return dberr.New(reasons.DependentsExist, fmt.Sprintf("SET DATA TYPE changes the type of the primary key column %s, and the link %s of the table %s points to its rows; drop that link first", col.Name, l.LinkName, l.TableName),
			dberr.Field(reasons.MetadataObjectType, "link"),
			//msgcheck:allow the name of an object is allowed in an error
			dberr.Field(reasons.MetadataObjectName, access.LinkName(l.TableName, l.LinkName)))
	}
	for _, l := range t.Links {
		if slices.Contains(l.Columns, col.ID) {
			//msgcheck:allow the message and the metadata hold the names of a column and a link, which the rule allows
			return dberr.New(reasons.DependentsExist, fmt.Sprintf("SET DATA TYPE changes the type of the column %s, which the link %s uses; drop that link first", col.Name, l.Name),
				dberr.Field(reasons.MetadataObjectType, "link"),
				//msgcheck:allow the name of an object is allowed in an error
				dberr.Field(reasons.MetadataObjectName, short+"."+l.Name))
		}
	}
	return nil
}

// checkNotNullTableLinks checks that making colID non-Nullable on a.Def does
// not close a cycle of mandatory table-level LINKs.
func (b *binder) checkNotNullTableLinks(a *AlterTable, colID catalog.ColumnID) error {
	def, full := a.Def, a.Full
	for _, l := range def.Links {
		if !slices.Contains(l.Columns, colID) || !isMandatoryLink(def, l) {
			continue
		}
		if l.TargetTable == def.ID {
			//msgcheck:allow the names of a link and a table are allowed in an error
			return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the link %s of the table %s points to its own table with no Nullable column, so no row could be inserted first; keep at least one constituent column Nullable", l.Name, full))
		}
		closes, err := b.reaches(l.TargetTable, def.ID)
		if err != nil {
			return err
		}
		if closes {
			targetFull := l.TargetSchema + "." + l.TargetName
			//msgcheck:allow the names of a link and tables are allowed in an error
			return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the link %s of the table %s to %s closes a cycle of non-Nullable links, so no row could be inserted first; keep at least one constituent column Nullable", l.Name, full, targetFull))
		}
	}
	return nil
}

// alterRefType returns the type REF(<table>) that st writes in ALTER TABLE:
// a table that exists, or that the transaction created, whose name and
// definition it reads through Reads, as a REF of CREATE TABLE does.
func (b *binder) alterRefType(st *syntax.Type) (types.Type, error) {
	def, nsName, err := table(st.Target, b.catalog.Reads)
	if err != nil {
		return types.Type{}, err
	}
	name := nsName + "." + st.Target.Name.Name
	key, err := linkKey(def, name)
	if err != nil {
		return types.Type{}, err
	}
	return types.RefOf(types.RefTarget{ID: uint64(def.ID), Name: name}, key), nil
}

// unlink removes the link of the column col, a REF that turns into the type
// of its key: its key, and its place among the links that point to its
// target.
func (b *binder) unlink(a *AlterTable, col catalog.Column) error {
	a.Def.RefKeys = slices.DeleteFunc(a.Def.RefKeys, func(k catalog.RefKey) bool { return k.Column == col.ID })
	target := col.Type.Target()
	def, err := b.peer(a, catalog.ObjectID(target.ID), target.Name)
	if err != nil {
		return err
	}
	def.RemoveIncomingLink(a.Def.ID, col.ID)
	return nil
}

// checkDependents binds each expression that the table of a keeps again
// with a.Def: each DEFAULT, each generated column, and each CHECK
// constraint. The first that does not bind fails the statement, which
// changes the column column, with DEPENDENTS_EXIST. short is the name of
// the table without its namespace.
func (b *binder) checkDependents(a *AlterTable, short, column string) error {
	t := a.Def
	for _, c := range t.Columns {
		if c.Default != nil {
			x, err := b.keptAgain(t, short, c, c.Default, b.columnDefault)
			if err == nil && isNull(x.typ) && !c.Type.Nullable() {
				//msgcheck:allow the name of a column is allowed in an error
				err = dberr.New(reasons.InvalidRequest, fmt.Sprintf("the DEFAULT is NULL, and the column %s does not allow NULL", c.Name))
			}
			if err != nil {
				return dependent(err, "column", short+"."+c.Name, "the DEFAULT of the column "+c.Name, column, a.Full)
			}
		}
		if c.Generated != nil {
			if _, err := b.keptAgain(t, short, c, c.Generated, b.generatedValue); err != nil {
				return dependent(err, "column", short+"."+c.Name, "the generated column "+c.Name, column, a.Full)
			}
		}
	}
	tbl := Table{Table: access.Table{Def: t, Name: a.Full}, Schema: strings.TrimSuffix(a.Full, "."+short), Object: short, As: short}
	for _, ck := range t.Checks {
		e, err := parseKept(t, ck.Condition.SQL)
		if err != nil {
			return err
		}
		if _, err := b.checkCondition(e, tbl, nil); err != nil {
			return dependent(err, "constraint", short+"."+ck.Name, "the CHECK constraint "+ck.Name, column, a.Full)
		}
	}
	return nil
}

// keptAgain binds the text of the expression x that the definition t keeps
// for the column col, as check binds it. A text that does not parse is a
// defect, which fails with INTERNAL. An error of the bind is the error of
// check.
func (b *binder) keptAgain(t *catalog.Table, short string, col catalog.Column, x *catalog.Expression, check func(*catalog.Table, string, catalog.Column, syntax.Expr) (*Expr, error)) (*Expr, error) {
	e, err := parseKept(t, x.SQL)
	if err != nil {
		return nil, err
	}
	return check(t, short, col, e)
}

// dependent returns the DEPENDENTS_EXIST error of a change of the column
// column of the table full, after which what, the object of the type
// objectType with the name name, fails with cause. An error that reports
// no broken rule of the statement, such as a defect, is returned as it
// is.
func dependent(cause error, objectType, name, what, column, full string) error {
	e, ok := errors.AsType[*dberr.Error](cause)
	if !ok || e.Reason() == reasons.Internal {
		return cause
	}
	//msgcheck:allow the message holds the names of objects and the message of the error of a bind, which the rule allows; what is built from constants and names
	return dberr.New(reasons.DependentsExist, fmt.Sprintf("after the change of the column %s of the table %s, %s fails: %s; drop it first, and add it again after the change", column, full, what, e.Error()),
		//msgcheck:allow the type of an object is a constant of the callers
		dberr.Field(reasons.MetadataObjectType, objectType),
		//msgcheck:allow the name of an object is allowed in an error
		dberr.Field(reasons.MetadataObjectName, name))
}

// dropExpression binds ALTER COLUMN <column> DROP EXPRESSION: the generated
// column becomes a column that a statement writes, with no DEFAULT. The
// stored values stay. A column that is not generated fails with
// INVALID_REQUEST.
func (b *binder) dropExpression(s *syntax.AlterTable, a *AlterTable) error {
	pos, err := alteredColumn(s, a)
	if err != nil {
		return err
	}
	col := &a.Def.Columns[pos]
	if col.Generated == nil {
		//msgcheck:allow the names of a column and a table are allowed in an error
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the column %s of the table %s is not a generated column; DROP EXPRESSION turns a generated column into a column that a statement writes", col.Name, a.Full))
	}
	col.Generated = nil
	return nil
}

// alterField binds ALTER COLUMN <column> ADD FIELD, RENAME FIELD, and DROP
// FIELD, with the functions of package types that change the fields of a
// Struct in the type of a column. A new field gets an ID that the column
// never gave, and a renamed field keeps its ID, so the stored values keep
// their bytes. RENAME FIELD also renames the field in each expression of
// the table that reads it. Then the expressions bind again, as after SET
// DATA TYPE.
func (b *binder) alterField(s *syntax.AlterTable, a *AlterTable) error {
	pos, err := alteredColumn(s, a)
	if err != nil {
		return err
	}
	col := &a.Def.Columns[pos]
	path := make([]string, len(s.Field))
	for i, f := range s.Field {
		path[i] = f.Name
	}
	short := s.Name.Name.Name
	//exhaustive:ignore
	switch s.Action {
	case syntax.AlterAddField:
		typ, err := b.bindColumnType(s.Type, b.alterRefType)
		if err != nil {
			return err
		}
		to, last, err := col.Type.AddStructField(path, typ, col.MaxFieldID)
		if err != nil {
			return err
		}
		if err := checkLinkType(to, col.Name, a.Full); err != nil {
			return err
		}
		col.Type, col.MaxFieldID = to, last
	case syntax.AlterRenameField:
		to, err := col.Type.RenameStructField(path, s.NewName.Name)
		if err != nil {
			return err
		}
		if err := renameField(a.Def, short, *col, path, s.NewName.Name); err != nil {
			return err
		}
		col.Type = to
	case syntax.AlterDropField:
		to, err := col.Type.DropStructField(path)
		if err != nil {
			return err
		}
		col.Type = to
	}
	return b.checkDependents(a, short, col.Name)
}

// renameField renames the field at path of the column col to name in the
// texts of the generated columns and of the CHECK constraints of t, whose
// name without its namespace is short: each name that selects the field.
// A DEFAULT reads no column, so it selects no field. col has the type
// before the change.
func renameField(t *catalog.Table, short string, col catalog.Column, path []string, name string) error {
	rename := func(x catalog.Expression) (catalog.Expression, error) {
		e, err := parseKept(t, x.SQL)
		if err != nil {
			return catalog.Expression{}, err
		}
		names := fieldNames(e, short, col, path)
		if len(names) == 0 {
			return x, nil
		}
		return catalog.Expression{SQL: replaceNames(x.SQL, names, name)}, nil
	}
	for i, c := range t.Columns {
		if c.Generated == nil {
			continue
		}
		x, err := rename(*c.Generated)
		if err != nil {
			return err
		}
		t.Columns[i].Generated = &x
	}
	for i, ck := range t.Checks {
		x, err := rename(ck.Condition)
		if err != nil {
			return err
		}
		t.Checks[i].Condition = x
	}
	return nil
}

// fieldNames returns the names in e, a kept expression of the table short,
// that select the field at path of the column col, each once: after the
// name of the column, alone or after the name of the table, each name after
// '.' selects a field of the Struct of the value before it, and '[...]'
// selects an element of an Array or a value of a Map, as path passes
// through them. A Fold that begins with the column follows the names of the
// column again, so a name can come twice.
func fieldNames(e syntax.Expr, short string, col catalog.Column, path []string) []*syntax.Ident {
	var out []*syntax.Ident
	// follow selects the field name of the value of the type typ at the
	// path at of the column, and records name when it is the field of path.
	follow := func(typ types.Type, at []string, name *syntax.Ident) (types.Type, []string, bool) {
		t := typ.NonNull()
		if t.Kind() != types.Struct {
			return types.Type{}, nil, false
		}
		i := slices.IndexFunc(t.Fields(), func(f types.Field) bool { return f.Name == name.Name })
		if i < 0 {
			return types.Type{}, nil, false
		}
		at = append(slices.Clone(at), name.Name)
		if slices.Equal(at, path) && !slices.Contains(out, name) {
			out = append(out, name)
		}
		return t.Fields()[i].Type, at, true
	}
	// column returns the type and the path at the end of ref, when ref
	// names the column.
	column := func(ref *syntax.ColumnRef) (types.Type, []string, bool) {
		parts := ref.Parts
		switch {
		case parts[0].Name == col.Name:
			parts = parts[1:]
		case len(parts) > 1 && parts[0].Name == short && parts[1].Name == col.Name:
			parts = parts[2:]
		default:
			return types.Type{}, nil, false
		}
		typ, at, ok := col.Type, []string{}, true
		for _, p := range parts {
			if typ, at, ok = follow(typ, at, p); !ok {
				break
			}
		}
		return typ, at, ok
	}
	eachExpr(e, func(n syntax.Expr) {
		switch n := n.(type) {
		case *syntax.ColumnRef:
			column(n)
		case *syntax.Fold:
			ref, isRef := n.First.(*syntax.ColumnRef)
			if !isRef {
				return
			}
			typ, at, ok := column(ref)
			for _, st := range n.Steps {
				if !ok {
					return
				}
				//exhaustive:ignore
				switch st.Op {
				case syntax.OpField:
					typ, at, ok = follow(typ, at, st.Name)
				case syntax.OpIndex:
					// The other kinds have no element and no value.
					//exhaustive:ignore
					switch t := typ.NonNull(); t.Kind() {
					case types.Array:
						typ = t.Elem()
					case types.Map:
						typ = t.Value()
					default:
						ok = false
					}
				default:
					ok = false
				}
			}
		}
	})
	return out
}

// replaceNames returns the text sql with each name of names replaced by the
// name name, as quoteName writes it.
func replaceNames(sql string, names []*syntax.Ident, name string) string {
	sorted := slices.SortedFunc(slices.Values(names), func(x, y *syntax.Ident) int { return y.At - x.At })
	for _, n := range sorted {
		sql = sql[:n.At] + quoteName(name) + sql[identEnd(sql, n):]
	}
	return sql
}

// eachExpr calls fn with e and with each expression inside it, parents
// before their parts. It does not enter the queries of subqueries, which
// an expression that a table keeps does not have.
func eachExpr(e syntax.Expr, fn func(syntax.Expr)) {
	if e == nil {
		return
	}
	fn(e)
	var parts []syntax.Expr
	switch e := e.(type) {
	case *syntax.Unary:
		parts = []syntax.Expr{e.X}
	case *syntax.Binary:
		parts = []syntax.Expr{e.L, e.R}
	case *syntax.Chain:
		parts = e.Terms
	case *syntax.Fold:
		parts = []syntax.Expr{e.First}
		for _, st := range e.Steps {
			parts = append(parts, st.Y)
		}
	case *syntax.IsNull:
		parts = []syntax.Expr{e.X}
	case *syntax.Between:
		parts = []syntax.Expr{e.X, e.Low, e.High}
	case *syntax.In:
		parts = append([]syntax.Expr{e.X}, e.List...)
	case *syntax.Like:
		parts = []syntax.Expr{e.X, e.Pattern, e.Escape}
	case *syntax.Case:
		parts = []syntax.Expr{e.Operand, e.Else}
		for _, w := range e.Whens {
			parts = append(parts, w.Cond, w.Then)
		}
	case *syntax.Cast:
		parts = []syntax.Expr{e.X}
	case *syntax.Call:
		parts = e.Args
	case *syntax.ArrayLit:
		parts = e.Elems
	case *syntax.StructLit:
		for _, f := range e.Fields {
			parts = append(parts, f.X)
		}
	case *syntax.MapLit:
		parts = append(slices.Clone(e.Keys), e.Values...)
	}
	for _, p := range parts {
		eachExpr(p, fn)
	}
}

// The time zone of a TIMESTAMP column decides the values of three kinds of
// operations: the conversion to a string, to JSON, or to a DATE, and the
// reading of a text without an offset. A generated column or a CHECK
// constraint that applies one to the value of the column, or to a value
// that takes its time zone from it, reads the time zone, and SET DATA TYPE
// does not change it: the stored values and the checked rows depend on it.
//
// zoneProbe finds the readers by the types and the values that the binder
// gives, with no rule of its own for each form of expression. It binds an
// expression twice, with the column in two zones of fixed offsets, and
// takes the expression that the binder checked in the place of each part.
// A part reads the zone when it can have another value in the two binds:
//
//   - a constant whose value differs, such as a text without an offset that
//     takes the type of the column in a comparison or as an element of the
//     first argument of has(): the binder reads the text in the zone of
//     its place;
//   - a conversion whose operand has a TIMESTAMP with another zone in the
//     two binds, to a value of another kind (zoneLost):
//     a CAST, the argument of a function that turns a value into JSON,
//     whose result has none, and the TIMESTAMP of date_trunc and date_part
//     without the argument of the zone, which take the zone of their
//     argument.
//
// The other operations, such as a comparison and INTERVAL, read the
// instants alone, whatever the types of their operands.

// zoneProbeNames are the zones of the two binds of zoneProbe: fixed offsets
// as far apart as the database has, which no time skips, so that a time
// without an offset is another instant in each.
var zoneProbeNames = [2]string{"Etc/GMT-14", "Etc/GMT+12"}

// zoneProbe binds the expressions of a table with the column at pos in each
// of the zones of zoneProbeNames.
type zoneProbe struct {
	b      *binder
	short  string
	tables [2]*catalog.Table
}

// probeBind is an expression of a table bound in each of the two binds of
// a zoneProbe: the expression that the binder checked in the place of each
// part of it.
type probeBind [2]map[syntax.Expr]*Expr

// checkZoneUses fails with DEPENDENTS_EXIST when a generated column or a
// CHECK constraint of t reads the time zone of the TIMESTAMP column at pos.
// short is the name of t without its namespace.
func (b *binder) checkZoneUses(t *catalog.Table, short string, pos int) error {
	p := zoneProbe{b: b, short: short}
	for i, name := range zoneProbeNames {
		z, err := timeval.LoadZone(name)
		if err != nil {
			return dberr.Internal(fmt.Errorf("load the time zone %s of the probes of a time zone: %w", name, err))
		}
		p.tables[i] = t.Clone()
		typ := types.TimestampIn(z)
		if t.Columns[pos].Type.Nullable() {
			typ, _ = types.NullableOf(typ)
		}
		p.tables[i].Columns[pos].Type = typ
	}
	col := t.Columns[pos]
	use := func(x catalog.Expression, generated int, objectType, name, what string) error {
		e, err := parseKept(t, x.SQL)
		if err != nil {
			return err
		}
		if !p.reads(e, generated) {
			return nil
		}
		//msgcheck:allow the message and the metadata hold the names of objects, which the rule allows; what is built from constants and names
		return dberr.New(reasons.DependentsExist, fmt.Sprintf("%s reads the time zone of the column %s of the table %s, and SET DATA TYPE changes it; drop it first, and add it again after the change", what, col.Name, short),
			//msgcheck:allow the type of an object is a constant of the callers
			dberr.Field(reasons.MetadataObjectType, objectType),
			//msgcheck:allow the name of an object is allowed in an error
			dberr.Field(reasons.MetadataObjectName, name))
	}
	for i, c := range t.Columns {
		if c.Generated != nil {
			if err := use(*c.Generated, i, "column", short+"."+c.Name, "the generated column "+c.Name); err != nil {
				return err
			}
		}
	}
	for _, ck := range t.Checks {
		if err := use(ck.Condition, -1, "constraint", short+"."+ck.Name, "the CHECK constraint "+ck.Name); err != nil {
			return err
		}
	}
	return nil
}

// reads reports whether the expression e reads the time zone of the
// column: the expression of the generated column at the position
// generated, whose value takes the type of the column, or a condition for
// -1. An expression that fails to bind in a zone of the probe reads the
// zone too: a text without an offset near an end of the range of
// TIMESTAMP is outside the range in one of them.
func (p zoneProbe) reads(e syntax.Expr, generated int) bool {
	var bound probeBind
	for i, t := range p.tables {
		seen := map[syntax.Expr]*Expr{}
		b := &binder{catalog: p.b.catalog, tenant: p.b.tenant, observe: func(e syntax.Expr, x *Expr) { seen[e] = x }}
		sc := rowScope(t, p.short, nil)
		var err error
		if generated >= 0 {
			_, err = b.assigned(e, t.Columns[generated], sc)
		} else {
			_, err = b.compile(e, sc)
		}
		if err != nil {
			return true
		}
		bound[i] = seen
	}
	found := false
	eachExpr(e, func(n syntax.Expr) {
		found = found || bound.readsAt(n)
	})
	return found
}

// readsAt reports whether the part n of the expression reads the time zone
// of the column itself: as a constant with another value in the two binds,
// or as a conversion of a value with a TIMESTAMP whose zone differs.
func (pb probeBind) readsAt(n syntax.Expr) bool {
	x0, x1 := pb[0][n], pb[1][n]
	if x0 == nil || x1 == nil {
		return false
	}
	if fixed(x0) && fixed(x1) {
		return !sameConstant(x0, x1)
	}
	switch n := n.(type) {
	case *syntax.Cast:
		return pb.lost(n.X, x0.typ)
	case *syntax.Call:
		name := strings.ToLower(n.Name.Name)
		if name == "date_trunc" || name == "date_part" {
			return len(n.Args) == 2 && pb.zoned(n.Args[1])
		}
		if f, ok := functions.Lookup(name); ok && takesRule(f, sqltypes.ArgRuleJsonValue) {
			return slices.ContainsFunc(n.Args, func(arg syntax.Expr) bool { return pb.lost(arg, x0.typ) })
		}
	}
	return false
}

// lost reports whether the operand e of a conversion to the type to loses
// the zone of the column, as zoneLost says.
func (pb probeBind) lost(e syntax.Expr, to types.Type) bool {
	x0, x1 := pb[0][e], pb[1][e]
	return x0 != nil && x1 != nil && zoneLost(x0.typ, x1.typ, to)
}

// zoned reports whether the type of e has a TIMESTAMP whose zone differs in
// the two binds: e takes the zone of the column.
func (pb probeBind) zoned(e syntax.Expr) bool {
	x0, x1 := pb[0][e], pb[1][e]
	return x0 != nil && x1 != nil && zonesDiffer(x0.typ, x1.typ)
}

// fixed reports whether x has one value for a run of a statement: it
// reads no column, calls no volatile function, and reads no row.
func fixed(x *Expr) bool { return x.Deps.None() && !x.Volatile && !x.Queries }

// sameConstant reports whether the constants x0 and x1 have the same
// value, or fail with the same reason. A definition bounds the work of its
// constants, so their evaluation counts none.
func sameConstant(x0, x1 *Expr) bool {
	env := &Env{Work: definitionWork{}}
	v0, err0 := x0.Eval(nil, env)
	v1, err1 := x1.Eval(nil, env)
	if err0 != nil || err1 != nil {
		e0, _ := errors.AsType[*dberr.Error](err0)
		e1, _ := errors.AsType[*dberr.Error](err1)
		return e0 != nil && e1 != nil && e0.Reason() == e1.Reason()
	}
	return types.Identical(v0, v1)
}

// definitionWork is the Work of an evaluation of a constant of a
// definition, which counts nothing: the limit of the size of a definition
// bounds it.
type definitionWork struct{}

// Pass counts nothing.
func (definitionWork) Pass(int) error { return nil }

// takesRule reports whether a signature of the function f has an argument
// whose type the rule r gives.
func takesRule(f functions.Function, r sqltypes.ArgRule) bool {
	for _, form := range f.Forms() {
		for _, s := range form.Signatures() {
			for _, arg := range s.Args() {
				if got, ok := arg.Rule(); ok && got == r {
					return true
				}
			}
		}
	}
	return false
}

// zoneLost reports whether a conversion of a value of the type from0 in
// the first bind and from1 in the second to the type to reads the zone of
// the column: the value holds a TIMESTAMP whose zone differs in the binds,
// and the conversion gives a value of another kind, such as a STRING, a
// DATE, or a JSON, which holds the text of the time in the zone. A
// conversion to the same kind keeps each TIMESTAMP an instant: a CAST of a
// TIMESTAMP to another zone, and a CAST of an Array, a Struct, or a Map,
// which takes the same type alone.
func zoneLost(from0, from1, to types.Type) bool {
	return from0.NonNull().Kind() != to.NonNull().Kind() && zonesDiffer(from0, from1)
}
