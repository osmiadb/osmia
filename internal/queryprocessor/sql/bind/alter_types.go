package bind

import (
	"errors"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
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

// The functions in this file bind the actions of ALTER TABLE on the types and
// the fields of the columns into a: SET DATA TYPE, DROP EXPRESSION, ADD FIELD,
// RENAME FIELD, and DROP FIELD.

// alteredColumn returns the position in the definition of a of the StagePublic
// column that the action of s names. On a table, a non-StagePublic column
// owned by an active PendingDDL job fails with JOB_IN_PROGRESS; any other
// missing or non-StagePublic column fails with OBJECT_NOT_FOUND.
func alteredColumn(s *syntax.SchemaAlteration, a *alteration, what dberr.Msg) (catalog.ColPos, error) {
	return alterColumnOf(a, s.Column, what)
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
	fullID := qualifiedIdent(full)
	colID := dberr.IdentOf(col)
	fromID := dberr.IdentOf(from)
	toID := dberr.IdentOf(to)
	switch {
	case f.Equal(t):
	case f.Kind() == types.Decimal && t.Kind() == types.Decimal:
		if t.Scale() != f.Scale() || t.Precision() < f.Precision() {
			return typeChange{}, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the column %s of the table %s has the type %s, and SET DATA TYPE %s gives it fewer digits or another scale; a DECIMAL gets more digits with the same scale", colID, fullID, fromID, toID))
		}
		base = t
	case f.Kind() == types.Nominal && t.Kind() != types.Nominal && f.ValueType().Equal(t):
		if from.Nullable() != to.Nullable() {
			return typeChange{}, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("SET DATA TYPE changes both nullability and nominal type of the column %s of the table %s from %s to %s; switch between a nominal type and its base type without changing Nullable", colID, fullID, fromID, toID))
		}
		base, c.nominalSwitch = t, true
	case t.Kind() == types.Nominal && f.Kind() != types.Nominal && f.Equal(t.ValueType()):
		addsTenant := t.NominalTarget().IsTenant && f.Kind() == types.String
		if from.Nullable() != to.Nullable() && !addsTenant {
			return typeChange{}, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("SET DATA TYPE changes both nullability and nominal type of the column %s of the table %s from %s to %s; switch between a nominal type and its base type without changing Nullable", colID, fullID, fromID, toID))
		}
		base, c.nominalSwitch = t, true
		c.addsTenantRule = addsTenant
	default:
		return typeChange{}, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("SET DATA TYPE changes the type %s of the column %s of the table %s to %s, which needs a conversion of the values; add a column AS (CAST(...)) STORED, and swap the columns after it is filled", fromID, colID, fullID, toID))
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
func (b alterBinder) setDataType(s *syntax.SchemaAlteration, a *alteration) (Statement, error) {
	pos, err := alteredColumn(s, a, dberr.Sprintf("SET DATA TYPE on column %s", dberr.IdentOf(s.Column)))
	if err != nil {
		return nil, err
	}
	def := a.def.columns()
	col := def.Columns[pos]
	if col.ID == def.TenantColumn {
		return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the column %s of the table %s is the column of its TENANT KEY, whose type cannot change", dberr.IdentOf(col), qualifiedIdent(a.full)))
	}
	if t, isTable := a.old.table(); isTable {
		if err := checkPendingColumnAlter(t, a.full, col.ID, dberr.Sprintf("SET DATA TYPE on column %s", dberr.IdentOf(col))); err != nil {
			return nil, err
		}
	}
	to, err := ddlBinder(b).bindColumnType(s.Type)
	if err != nil {
		return nil, err
	}
	if err := types.CheckStoredColumnType(to); err != nil {
		return nil, err
	}
	c, err := changeOf(col, to, a.full)
	if err != nil {
		return nil, err
	}
	if err := b.checkAlterClass(s, a, c.class()); err != nil {
		return nil, err
	}
	if b.s.ec.job && c.addsTenantRule {
		if oldTbl, isTable := a.old.table(); isTable {
			if err := checkNoWriteOnlyIncomingOnCol(oldTbl, col.ID); err != nil {
				return nil, err
			}
		}
	}
	if c.allowsNull {
		if err := keepsNotNull(a.def, col, a.full); err != nil {
			return nil, err
		}
	}
	if b.s.ec.job && c.refusesNull && !c.nominalSwitch && !col.Type.NonNull().Equal(c.to.NonNull()) {
		return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("SET DATA TYPE changes both nullability and type of the column %s of the table %s from %s to %s; widen the DECIMAL type first, then remove Nullable", dberr.IdentOf(col), qualifiedIdent(a.full), dberr.IdentOf(col.Type), dberr.IdentOf(c.to)))
	}
	checkNominalSwitch := c.nominalSwitch && !b.s.ec.job
	if err := checkLinkedKey(a.def, col, c.to, checkNominalSwitch, a.full); err != nil {
		return nil, err
	}
	if checkNominalSwitch {
		a.checkLinks = true
	}
	def.Columns[pos].Type = c.to
	if c.refusesNull {
		if err := b.checkNotNullTableLinks(a, col.ID); err != nil {
			return nil, err
		}
	}
	if err := b.checkDependents(a, col); err != nil {
		return nil, err
	}
	if b.s.ec.job {
		return bindStartJobSetDataType(b, a, col, c)
	}
	return nil, nil
}

// keepsNotNull fails with INVALID_REQUEST when col, a column of d, which
// is the object full, is a column that never holds NULL: a column of the
// primary key of a table, or an AUTO_INCREMENT column. The type of the
// column of TENANT KEY never changes.
func keepsNotNull(d schemaDef, col catalog.Column, full string) error {
	var what dberr.Msg
	t, isTable := d.table()
	switch {
	case isTable && slices.Contains(t.PrimaryKey.Columns, col.ID):
		what = dberr.Sprintf("a column of the primary key")
	case col.AutoIncrement:
		what = dberr.Sprintf("an AUTO_INCREMENT column")
	default:
		return nil
	}
	return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("SET DATA TYPE makes the column %s of the table %s allow NULL, and it is %s, which does not allow NULL", dberr.IdentOf(col), qualifiedIdent(full), what))
}

// checkLinkedKey fails with DEPENDENTS_EXIST when SET DATA TYPE changes the
// type of a column referenced by a LINK: a constituent column of a link of
// d, or a column of the key of a table d that a link names. For
// nominal-to-base switches (nominalSwitch == true), LINK agreement is
// checked at the end of the DDL ExecuteTx instead of immediately.
func checkLinkedKey(d schemaDef, col catalog.Column, to types.Type, nominalSwitch bool, full string) error {
	if nominalSwitch || col.Type.NonNull().Equal(to.NonNull()) {
		return nil
	}
	if err := checkLinkedTarget(d, col); err != nil {
		return err
	}
	for _, l := range d.columns().Links {
		if slices.Contains(l.Columns, col.ID) {
			linkID := dberr.IdentOf(l)
			return dberr.NewMsg(reasons.DependentsExist, dberr.Sprintf("SET DATA TYPE changes the type of the column %s, which the link %s uses; drop that link first", dberr.IdentOf(col), linkID),
				dberr.Field(reasons.MetadataObjectType, catalog.ObjectLink),
				dberr.FieldIdent(reasons.MetadataObjectName, dberr.Qualified(qualifiedIdent(full), linkID)))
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
		tblID := qualifiedIdent(l.TableName)
		lnkID := nameIdent("link", l.LinkName)
		return dberr.NewMsg(reasons.DependentsExist, dberr.Sprintf("SET DATA TYPE changes the type of the key column %s, and the link %s of the %s %s points to its rows; drop that link first", dberr.IdentOf(col), lnkID, objectKindWord(l.ChildKind), tblID),
			dberr.Field(reasons.MetadataObjectType, catalog.ObjectLink),
			dberr.FieldIdent(reasons.MetadataObjectName, dberr.Qualified(tblID, lnkID)))
	}
	return nil
}

// checkNotNullTableLinks checks that making colID non-Nullable on the
// definition of a does not close a cycle of mandatory LINKs.
func (b alterBinder) checkNotNullTableLinks(a *alteration, colID catalog.ColumnID) error {
	tbl, isTable := a.def.table()
	if !isTable {
		return nil
	}
	full, id := a.full, a.def.objectID()
	for _, l := range tbl.Links {
		if !slices.Contains(l.Columns, colID) {
			continue
		}
		mand, err := isMandatoryLink(tbl, l)
		if err != nil {
			return err
		}
		if !mand {
			continue
		}
		if l.TargetTable == id {
			return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the link %s of the table %s points to its own table with no Nullable column, so no row could be inserted first; keep at least one constituent column Nullable", dberr.IdentOf(l), qualifiedIdent(full)))
		}
		closes, err := b.reaches(l.TargetTable, id)
		if err != nil {
			return err
		}
		if closes {
			targetFull := dberr.Qualified(nameIdent("schema", l.TargetSchema), nameIdent("table", l.TargetName))
			return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the link %s of the table %s to %s closes a cycle of non-Nullable links, so no row could be inserted first; keep at least one constituent column Nullable", dberr.IdentOf(l), qualifiedIdent(full), targetFull))
		}
	}
	return nil
}

// checkDependents binds each expression that the object of a keeps again
// with the definition after the change: each DEFAULT, each generated
// column, each CHECK constraint, each row or column TTL expression
// (including cross-table TTLs referencing changedCol, which report
// objectType = "TABLE"), and each ON DELETE EMIT INTO delete hook (on a source
// table or targeting a Stream or Queue). The first that does not bind fails
// the statement, which changes the column column, with DEPENDENTS_EXIST.
func (b alterBinder) checkDependents(a *alteration, changedCol catalog.Column) error {
	column := dberr.IdentOf(changedCol)
	t := a.def.columns()
	fullID := qualifiedIdent(a.full)
	for _, c := range t.Columns {
		cID := dberr.IdentOf(c)
		if c.Default != nil {
			x, err := keptAgain(a.def, a.full, c, c.Default, ddlBinder(b).columnDefault)
			if err == nil && typerule.IsNull(x.typ) && !c.Type.Nullable() {
				err = dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the DEFAULT is NULL, and the column %s does not allow NULL", cID))
			}
			if err != nil {
				return dependent(err, objColumn, dberr.Qualified(fullID, cID), dberr.Sprintf("the DEFAULT of the column %s", cID), column, fullID)
			}
		}
		if c.Generated != nil {
			if _, err := keptAgain(a.def, a.full, c, c.Generated, ddlBinder(b).generatedValue); err != nil {
				return dependent(err, objColumn, dberr.Qualified(fullID, cID), dberr.Sprintf("the generated column %s", cID), column, fullID)
			}
		}
	}
	for _, ck := range t.Checks {
		e, err := parseKept(a.def, ck.Condition.SQL)
		if err != nil {
			return err
		}
		if _, err := ddlBinder(b).checkCondition(e, defRow(a.def, a.full), nil); err != nil {
			ckID := dberr.IdentOf(ck)
			return dependent(err, objConstraint, dberr.Qualified(fullID, ckID), dberr.Sprintf("the CHECK constraint %s", ckID), column, fullID)
		}
	}
	if err := checkTTLAfterColumnChange(b, a, changedCol); err != nil {
		return err
	}
	if _, isTable := a.def.table(); isTable {
		return checkDeleteHooksAfterColumnChange(b, a, changedCol)
	}
	return checkTargetDeleteHooksAfterChange(b, a, changedCol.ID, dberr.Sprintf("altering the column %s of the %s %s", column, objectKindWord(a.kind), fullID))
}

// keptAgain binds the text of the expression x that the definition d keeps
// for the column col, as check binds it. A text that does not parse is a
// defect, which fails with INTERNAL. An error of the bind is the error of
// check.
func keptAgain(d schemaDef, full string, col catalog.Column, x *catalog.Expression, check func(schemaDef, string, catalog.Column, syntax.Expr) (*Expr, error)) (*Expr, error) {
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
func dependent(cause error, objectType bindObjectType, name dberr.Ident, what dberr.Msg, column, full dberr.Ident) error {
	e, ok := errors.AsType[*dberr.Error](cause)
	if !ok || e.Reason() == reasons.Internal {
		return cause
	}
	return dberr.NewMsg(reasons.DependentsExist, dberr.Sprintf("after the change of the column %s of the table %s, %s fails: %s; drop it first, and add it again after the change", column, full, what, e.Msg()),
		objectType.field(),
		dberr.FieldIdent(reasons.MetadataObjectName, name))
}

// dropExpression binds ALTER COLUMN <column> DROP EXPRESSION: the generated
// column becomes a column that a statement writes, with no DEFAULT. The
// stored values stay. A column that is not generated fails with
// INVALID_REQUEST.
func (b alterBinder) dropExpression(s *syntax.SchemaAlteration, a *alteration) error {
	pos, err := alteredColumn(s, a, dberr.Sprintf("DROP EXPRESSION on column %s", dberr.IdentOf(s.Column)))
	if err != nil {
		return err
	}
	col := &a.def.columns().Columns[pos]
	if col.Generated == nil {
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the column %s of the table %s is not a generated column; DROP EXPRESSION turns a generated column into a column that a statement writes", dberr.IdentOf(*col), qualifiedIdent(a.full)))
	}
	col.Generated = nil
	if _, isTable := a.def.table(); !isTable {
		return checkTargetDeleteHooksAfterChange(b, a, col.ID, dberr.Sprintf("DROP EXPRESSION on column %s of the %s %s", dberr.IdentOf(*col), objectKindWord(a.kind), qualifiedIdent(a.full)))
	}
	return nil
}

// addField binds ALTER COLUMN <column> ADD FIELD <field> <type>.
func (b alterBinder) addField(s *syntax.SchemaAlteration, a *alteration) error {
	return b.alterField(s, a, func(col *catalog.Column, path []string, _ string) error {
		typ, err := ddlBinder(b).bindColumnType(s.Type)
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
		return nil
	})
}

// renameFieldAction binds ALTER COLUMN <column> RENAME FIELD <field> TO <name>.
func (b alterBinder) renameFieldAction(s *syntax.SchemaAlteration, a *alteration) error {
	return b.alterField(s, a, func(col *catalog.Column, path []string, short string) error {
		to, err := col.Type.RenameStructField(path, s.NewName.Name)
		if err != nil {
			return err
		}
		if err := renameField(a.def, short, *col, path, s.NewName.Name); err != nil {
			return err
		}
		if err := renameFieldInTTLs(b, a, *col, path, s.NewName.Name); err != nil {
			return err
		}
		if err := renameFieldInDeleteHooks(b, a, *col, path, s.NewName.Name); err != nil {
			return err
		}
		col.Type = to
		return nil
	})
}

// dropField binds ALTER COLUMN <column> DROP FIELD <field>.
func (b alterBinder) dropField(s *syntax.SchemaAlteration, a *alteration) error {
	return b.alterField(s, a, func(col *catalog.Column, path []string, _ string) error {
		to, err := col.Type.DropStructField(path)
		if err != nil {
			return err
		}
		col.Type = to
		return nil
	})
}

// alterField runs apply on the target column and field path of s, then binds
// dependent expressions again. A new field gets an ID that the column never
// gave, and a renamed field keeps its ID, so the stored values keep their
// bytes. RENAME FIELD also renames the field in each expression of the table
// that reads it.
func (b alterBinder) alterField(s *syntax.SchemaAlteration, a *alteration, apply func(col *catalog.Column, path []string, short string) error) error {
	pos, err := alteredColumn(s, a, dberr.Sprintf("%s on column %s", alterActionMsg(s.Action), dberr.IdentOf(s.Column)))
	if err != nil {
		return err
	}
	col := &a.def.columns().Columns[pos]
	path := make([]string, len(s.Field))
	for i, f := range s.Field {
		path[i] = f.Name
	}
	if err := apply(col, path, a.name.Name.Name); err != nil {
		return err
	}
	return b.checkDependents(a, *col)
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
		names, err := walkFieldNames(e, path, func(ref *syntax.ColumnRef, follow fieldFollow) (types.Type, []string, bool, error) {
			parts := ref.Parts
			switch {
			case parts[0].Name == col.Name:
				parts = parts[1:]
			case len(parts) > 1 && parts[0].Name == short && parts[1].Name == col.Name:
				parts = parts[2:]
			default:
				return types.Type{}, nil, false, nil
			}
			typ, at, ok := col.Type, []string{}, true
			for _, p := range parts {
				if typ, at, ok = follow(typ, at, p); !ok {
					break
				}
			}
			return typ, at, ok, nil
		})
		if err != nil {
			return catalog.Expression{}, err
		}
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

type fieldFollow func(typ types.Type, at []string, name *syntax.Ident) (types.Type, []string, bool)
type fieldRoot func(ref *syntax.ColumnRef, follow fieldFollow) (types.Type, []string, bool, error)

// walkFieldNames returns the names in e that select the field at path, each
// once. root resolves the leading ColumnRef to its type and current field path
// using follow; each subsequent '.' selects a Struct field and '[...]' selects
// an Array element or Map value, as path passes through them.
func walkFieldNames(e syntax.Expr, path []string, root fieldRoot) ([]*syntax.Ident, error) {
	var out []*syntax.Ident
	var walkErr error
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
	syntax.Walk(e, func(n syntax.Node) syntax.WalkAction {
		if walkErr != nil {
			return syntax.WalkStop
		}
		switch n := n.(type) {
		case *syntax.Query:
			return syntax.WalkSkip
		case *syntax.ColumnRef:
			if _, _, _, err := root(n, follow); err != nil {
				walkErr = err
				return syntax.WalkStop
			}
		case *syntax.Fold:
			ref, isRef := n.First.(*syntax.ColumnRef)
			if !isRef {
				return syntax.WalkContinue
			}
			typ, at, ok, err := root(ref, follow)
			if err != nil {
				walkErr = err
				return syntax.WalkStop
			}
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
	if walkErr != nil {
		return nil, walkErr
	}
	return out, nil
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
