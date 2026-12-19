package bind

import (
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// The actions of ALTER TABLE on the type of a column change the definition
// alone: SET DATA TYPE, DROP EXPRESSION, and ADD, RENAME, and DROP FIELD.
// A change of a type ends at once when the stored values keep their bytes:
// the type allows NULL, a DECIMAL gets more digits with the same scale, or
// a column switches between a nominal type and its base type.
// A change that needs the rows checked, a type that stops allowing NULL or
// the type of a key that turns into a REF, runs in the background on a
// table that exists, and at once on a table of the same transaction
// (alter_same_tx.go).
//
// After a change, each expression that the table keeps binds again with the
// new definition, or the statement fails with DEPENDENTS_EXIST that names
// the first that does not. The changes keep the order of the values of a
// type, so an index and a unique constraint keep taking their columns.

// alterTypes binds the actions of ALTER TABLE on the types and the fields of
// the columns, and the actions that add or rebuild an index or a
// constraint, into a: SET DATA TYPE, DROP EXPRESSION, ADD FIELD, RENAME
// FIELD, and DROP FIELD here, and ADD INDEX, REBUILD INDEX, ADD CONSTRAINT,
// and REBUILD CONSTRAINT in alter_same_tx.go.
func (b binder) alterTypes(s *syntax.SchemaAlteration, a *alteration) error {
	switch s.Action {
	case syntax.AlterSetDataType:
		return b.setDataType(s, a)
	case syntax.AlterDropExpression:
		return b.dropExpression(s, a)
	case syntax.AlterAddField, syntax.AlterRenameField, syntax.AlterDropField:
		return b.alterField(s, a)
	case syntax.AlterAddIndex, syntax.AlterRebuildIndex,
		syntax.AlterAddConstraint, syntax.AlterRebuildConstraint, syntax.AlterAddLink:
		return b.addOrRebuild(s, a)
	case syntax.AlterAddColumn, syntax.AlterDropColumn, syntax.AlterRenameTable, syntax.AlterRenameColumn,
		syntax.AlterSetDefault, syntax.AlterDropDefault, syntax.AlterSetColumnTTL, syntax.AlterDropColumnTTL,
		syntax.AlterDropIndex, syntax.AlterDropConstraint, syntax.AlterSetTTL, syntax.AlterDropTTL, syntax.AlterDropLink:
		panic(fmt.Sprintf("bind: unexpected alter action %s in alterTypes", s.Action))
	}
	panic(fmt.Sprintf("bind: unknown alter action %d", s.Action))
}

// alteredColumn returns the position in the definition of a of the column
// that the action of s names. A column that the object does not have fails
// with OBJECT_NOT_FOUND.
func alteredColumn(s *syntax.SchemaAlteration, a *alteration) (int, error) {
	return columnOf(a.def.columns(), s.Column.Name, a.full)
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
	// nominalSwitch is true when switching between a nominal type M and its
	// exact base scalar type B without changing Nullable.
	nominalSwitch bool
	// addsTenantRule is true when the change makes a STRING column a column
	// of a tenant type over STRING, whose values follow the rule of tenant
	// IDs.
	addsTenantRule bool
}

// class returns the class of the change: a change that needs the rows
// checked runs in the background.
func (c typeChange) class() alterClass {
	if c.refusesNull || c.addsTenantRule {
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
	case f.Equal(t):
	case f.Kind() == types.Decimal && t.Kind() == types.Decimal:
		if t.Scale() != f.Scale() || t.Precision() < f.Precision() {
			//msgcheck:allow the message holds the names of a column and a table, and types, which the rule allows
			return typeChange{}, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the column %s of the table %s has the type %s, and SET DATA TYPE %s gives it fewer digits or another scale; a DECIMAL gets more digits with the same scale", col.Name, full, from, to))
		}
		base = t
	case f.Kind() == types.Nominal && t.Kind() != types.Nominal && f.ValueType().Equal(t):
		if from.Nullable() != to.Nullable() {
			//msgcheck:allow the message holds the names of a column and a table, and types, which the rule allows
			return typeChange{}, dberr.New(reasons.InvalidRequest, fmt.Sprintf("SET DATA TYPE changes both nullability and nominal type of the column %s of the table %s from %s to %s; switch between a nominal type and its base type without changing Nullable", col.Name, full, from, to))
		}
		base, c.nominalSwitch = t, true
	case t.Kind() == types.Nominal && f.Kind() != types.Nominal && f.Equal(t.ValueType()):
		if from.Nullable() != to.Nullable() {
			//msgcheck:allow the message holds the names of a column and a table, and types, which the rule allows
			return typeChange{}, dberr.New(reasons.InvalidRequest, fmt.Sprintf("SET DATA TYPE changes both nullability and nominal type of the column %s of the table %s from %s to %s; switch between a nominal type and its base type without changing Nullable", col.Name, full, from, to))
		}
		base, c.nominalSwitch = t, true
		c.addsTenantRule = t.NominalTarget().IsTenant && f.Kind() == types.String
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

// setDataType binds ALTER COLUMN <column> SET DATA TYPE <type>. The change
// of the type is one of typeChange, of its class. The type of the column of
// TENANT KEY does not change, and a column of the primary key or with
// AUTO_INCREMENT does not come to allow NULL, which fail with
// INVALID_REQUEST. The type of the column
// of the primary key that a REF points to does not change, which fails with
// DEPENDENTS_EXIST. A REF that turns into the type of its key loses its key
// and its place among the links that point to its target. A REF that stops
// allowing NULL closes no cycle of such links (alter_same_tx.go).
func (b binder) setDataType(s *syntax.SchemaAlteration, a *alteration) error {
	pos, err := alteredColumn(s, a)
	if err != nil {
		return err
	}
	def := a.def.columns()
	col := def.Columns[pos]
	if col.ID == def.TenantColumn {
		//msgcheck:allow the names of a column and a table are allowed in an error
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the column %s of the table %s is the column of its TENANT KEY, whose type cannot change", col.Name, a.full))
	}
	to, err := b.bindColumnType(s.Type)
	if err != nil {
		return err
	}
	if err := types.CheckStoredColumnType(to); err != nil {
		return err
	}
	c, err := changeOf(col, to, a.full)
	if err != nil {
		return err
	}
	if err := b.checkAlterClass(s, a, c.class()); err != nil {
		return err
	}
	if c.allowsNull {
		if err := keepsNotNull(a.def, col, a.full); err != nil {
			return err
		}
	}
	if err := b.checkLinkedKey(a.def, col, c.to, c.nominalSwitch, a.full); err != nil {
		return err
	}
	if c.nominalSwitch {
		a.checkLinks = true
	}
	def.Columns[pos].Type = c.to
	if c.refusesNull {
		if err := b.checkNotNullTableLinks(a, col.ID); err != nil {
			return err
		}
	}
	return b.checkDependents(a, col.Name)
}

// keepsNotNull fails with INVALID_REQUEST when col, a column of d, which
// is the object full, is a column that never holds NULL: a column of the
// primary key of a table, or an AUTO_INCREMENT column. The type of the
// column of TENANT KEY never changes.
func keepsNotNull(d schemaDef, col catalog.Column, full string) error {
	var what string
	t, isTable := d.table()
	switch {
	case isTable && slices.Contains(t.PrimaryKey.Columns, col.ID):
		what = "a column of the primary key"
	case col.AutoIncrement:
		what = "an AUTO_INCREMENT column"
	default:
		return nil
	}
	//msgcheck:allow the message holds the names of a column and a table, which the rule allows; what is a constant
	return dberr.New(reasons.InvalidRequest, fmt.Sprintf("SET DATA TYPE makes the column %s of the table %s allow NULL, and it is %s, which does not allow NULL", col.Name, full, what))
}

// checkLinkedKey fails with DEPENDENTS_EXIST when SET DATA TYPE changes the
// type of a column referenced by a LINK: a constituent column of a link of
// d, or a column of the key of a table d that a link names. For
// nominal-to-base switches (nominalSwitch == true), LINK agreement is
// checked at the end of the DDL ExecuteTx instead of immediately.
func (b binder) checkLinkedKey(d schemaDef, col catalog.Column, to types.Type, nominalSwitch bool, full string) error {
	if nominalSwitch || col.Type.NonNull().Equal(to.NonNull()) {
		return nil
	}
	if err := checkLinkedTarget(d, col); err != nil {
		return err
	}
	for _, l := range d.columns().Links {
		if slices.Contains(l.Columns, col.ID) {
			//msgcheck:allow the message and the metadata hold the names of a column and a link, which the rule allows
			return dberr.New(reasons.DependentsExist, fmt.Sprintf("SET DATA TYPE changes the type of the column %s, which the link %s uses; drop that link first", col.Name, l.Name),
				dberr.Field(reasons.MetadataObjectType, catalog.ObjectLink),
				//msgcheck:allow the name of an object is allowed in an error
				dberr.Field(reasons.MetadataObjectName, full+"."+l.Name))
		}
	}
	return nil
}

// checkLinkedTarget fails with DEPENDENTS_EXIST when col is a column of the
// key of the table d that a link names. Nothing links to the events of a
// Stream or a Queue.
func checkLinkedTarget(d schemaDef, col catalog.Column) error {
	t, isTable := d.table()
	if !isTable {
		return nil
	}
	if i := slices.IndexFunc(t.IncomingTableLinks, func(l catalog.IncomingTableLink) bool {
		key, _ := t.TargetKey(l.TargetUnique)
		return slices.Contains(key, col.ID)
	}); i >= 0 {
		l := t.IncomingTableLinks[i]
		//msgcheck:allow the message and the metadata hold the names of objects, a column, and a link, and the kind of an object, which the rule allows
		return dberr.New(reasons.DependentsExist, fmt.Sprintf("SET DATA TYPE changes the type of the key column %s, and the link %s of the %s %s points to its rows; drop that link first", col.Name, l.LinkName, l.ChildKind, l.TableName),
			dberr.Field(reasons.MetadataObjectType, catalog.ObjectLink),
			//msgcheck:allow the name of an object is allowed in an error
			dberr.Field(reasons.MetadataObjectName, catalog.LinkName(l.TableName, l.LinkName)))
	}
	return nil
}

// checkNotNullTableLinks checks that making colID non-Nullable on the
// definition of a does not close a cycle of mandatory LINKs.
func (b binder) checkNotNullTableLinks(a *alteration, colID catalog.ColumnID) error {
	def, full, id := a.def.columns(), a.full, a.def.objectID()
	for _, l := range def.Links {
		if !slices.Contains(l.Columns, colID) || !isMandatoryLink(def, l) {
			continue
		}
		if l.TargetTable == id {
			//msgcheck:allow the names of a link and a table are allowed in an error
			return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the link %s of the table %s points to its own table with no Nullable column, so no row could be inserted first; keep at least one constituent column Nullable", l.Name, full))
		}
		closes, err := b.reaches(l.TargetTable, id)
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

// checkDependents binds each expression that the object of a keeps again
// with the definition after the change: each DEFAULT, each generated
// column, and each CHECK constraint. The first that does not bind fails the
// statement, which changes the column column, with DEPENDENTS_EXIST.
func (b binder) checkDependents(a *alteration, column string) error {
	t := a.def.columns()
	for _, c := range t.Columns {
		if c.Default != nil {
			x, err := b.keptAgain(a.def, a.full, c, c.Default, b.columnDefault)
			if err == nil && isNull(x.typ) && !c.Type.Nullable() {
				//msgcheck:allow the name of a column is allowed in an error
				err = dberr.New(reasons.InvalidRequest, fmt.Sprintf("the DEFAULT is NULL, and the column %s does not allow NULL", c.Name))
			}
			if err != nil {
				return dependent(err, catalog.ObjectColumn, a.full+"."+c.Name, "the DEFAULT of the column "+c.Name, column, a.full)
			}
		}
		if c.Generated != nil {
			if _, err := b.keptAgain(a.def, a.full, c, c.Generated, b.generatedValue); err != nil {
				return dependent(err, catalog.ObjectColumn, a.full+"."+c.Name, "the generated column "+c.Name, column, a.full)
			}
		}
	}
	for _, ck := range t.Checks {
		e, err := parseKept(a.def, ck.Condition.SQL)
		if err != nil {
			return err
		}
		if _, err := b.checkCondition(e, defRow(a.def, a.full), nil); err != nil {
			return dependent(err, catalog.ObjectConstraint, a.full+"."+ck.Name, "the CHECK constraint "+ck.Name, column, a.full)
		}
	}
	return nil
}

// keptAgain binds the text of the expression x that the definition d keeps
// for the column col, as check binds it. A text that does not parse is a
// defect, which fails with INTERNAL. An error of the bind is the error of
// check.
func (b binder) keptAgain(d schemaDef, full string, col catalog.Column, x *catalog.Expression, check func(schemaDef, string, catalog.Column, syntax.Expr) (*Expr, error)) (*Expr, error) {
	e, err := parseKept(d, x.SQL)
	if err != nil {
		return nil, err
	}
	return check(d, full, col, e)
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
func (b binder) dropExpression(s *syntax.SchemaAlteration, a *alteration) error {
	pos, err := alteredColumn(s, a)
	if err != nil {
		return err
	}
	col := &a.def.columns().Columns[pos]
	if col.Generated == nil {
		//msgcheck:allow the names of a column and a table are allowed in an error
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the column %s of the table %s is not a generated column; DROP EXPRESSION turns a generated column into a column that a statement writes", col.Name, a.full))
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
func (b binder) alterField(s *syntax.SchemaAlteration, a *alteration) error {
	pos, err := alteredColumn(s, a)
	if err != nil {
		return err
	}
	col := &a.def.columns().Columns[pos]
	path := make([]string, len(s.Field))
	for i, f := range s.Field {
		path[i] = f.Name
	}
	short := a.name.Name.Name
	switch s.Action {
	case syntax.AlterAddField:
		typ, err := b.bindColumnType(s.Type)
		if err != nil {
			return err
		}
		if err := types.CheckStoredColumnType(typ); err != nil {
			return err
		}
		to, last, err := col.Type.AddStructField(path, typ, col.MaxFieldID)
		if err != nil {
			return err
		}
		col.Type, col.MaxFieldID = to, last
	case syntax.AlterRenameField:
		to, err := col.Type.RenameStructField(path, s.NewName.Name)
		if err != nil {
			return err
		}
		if err := renameField(a.def, short, *col, path, s.NewName.Name); err != nil {
			return err
		}
		col.Type = to
	case syntax.AlterDropField:
		to, err := col.Type.DropStructField(path)
		if err != nil {
			return err
		}
		col.Type = to
	case syntax.AlterAddColumn, syntax.AlterDropColumn, syntax.AlterRenameTable, syntax.AlterRenameColumn,
		syntax.AlterSetDefault, syntax.AlterDropDefault, syntax.AlterSetDataType, syntax.AlterDropExpression,
		syntax.AlterSetColumnTTL, syntax.AlterDropColumnTTL,
		syntax.AlterAddIndex, syntax.AlterDropIndex, syntax.AlterRebuildIndex,
		syntax.AlterAddConstraint, syntax.AlterDropConstraint, syntax.AlterRebuildConstraint,
		syntax.AlterSetTTL, syntax.AlterDropTTL, syntax.AlterAddLink, syntax.AlterDropLink:
		panic(fmt.Sprintf("bind: unexpected alter action %s in alterField", s.Action))
	}
	return b.checkDependents(a, col.Name)
}

// renameField renames the field at path of the column col to name in the
// texts of the generated columns and of the CHECK constraints of d, whose
// name without its namespace is short: each name that selects the field.
// A DEFAULT reads no column, so it selects no field. col has the type
// before the change.
func renameField(d schemaDef, short string, col catalog.Column, path []string, name string) error {
	t := d.columns()
	rename := func(x catalog.Expression) (catalog.Expression, error) {
		e, err := parseKept(d, x.SQL)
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
	syntax.Walk(e, func(n syntax.Node) syntax.WalkAction {
		switch n := n.(type) {
		case *syntax.Query:
			return syntax.WalkSkip
		case *syntax.ColumnRef:
			column(n)
		case *syntax.Fold:
			ref, isRef := n.First.(*syntax.ColumnRef)
			if !isRef {
				return syntax.WalkContinue
			}
			typ, at, ok := column(ref)
			for _, st := range n.Steps {
				if !ok {
					return syntax.WalkContinue
				}
				switch st.Op {
				case syntax.OpField:
					typ, at, ok = follow(typ, at, st.Name)
				case syntax.OpIndex:
					switch t := typ.NonNull(); t.Kind() {
					case types.Array:
						typ = t.Elem()
					case types.Map:
						typ = t.Value()
					case types.Bool, types.Int64, types.Uint64, types.Decimal, types.Float64,
						types.String, types.Bytes, types.UUID, types.Timestamp, types.Date,
						types.Interval, types.JSON, types.Struct, types.Nominal:
						ok = false
					}
				case syntax.OpAdd, syntax.OpSub, syntax.OpMul, syntax.OpDiv, syntax.OpMod,
					syntax.OpEq, syntax.OpNe, syntax.OpLt, syntax.OpLe, syntax.OpGt, syntax.OpGe,
					syntax.OpDistinct, syntax.OpNotDistinct, syntax.OpJSON, syntax.OpJSONText, syntax.OpProject:
					ok = false
				}
			}
		}
		return syntax.WalkContinue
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
