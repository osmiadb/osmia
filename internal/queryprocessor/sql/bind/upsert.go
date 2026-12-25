package bind

import (
	"slices"
	"sync"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// OnConflict is ON CONFLICT of an INSERT: what the statement does with a
// row that it would insert, when a row of the table has the values of that
// row in the columns of one of Keys.
type OnConflict struct {
	// Keys holds the keys on which a row conflicts: the primary key or the
	// unique constraint whose columns ON CONFLICT names, or, when it names
	// none, the primary key and then each unique constraint.
	Keys []catalog.Key
	// Update is DO UPDATE, or nil for DO NOTHING.
	Update *ConflictUpdate
}

// ConflictUpdate is DO UPDATE SET ... [WHERE ...]. Its expressions read a
// row with the columns of the table twice: the values of the row of the
// table, and then the values of the row that the statement would insert,
// which they name excluded.
type ConflictUpdate struct {
	// Targets holds the position of each column of SET, and Values its
	// expression.
	Targets []int
	Values  []EvalExpr
	// Optional holds the OPTIONAL item of each assignment of SET, or None for
	// an assignment without OPTIONAL.
	Optional []opt.Val[OptionalID]
	// AutoIncrement holds the AUTO_INCREMENT columns that SET writes.
	AutoIncrement []AutoColumn
	// WriteOnlyDefaults holds the DEFAULT of each StageWriteOnly column so
	// DO UPDATE populates only rows that omit the column from their payload.
	WriteOnlyDefaults []ColumnExpr
	// Where is the condition of WHERE, or None.
	Where opt.Val[EvalExpr]
}

// excluded is the name by which DO UPDATE reads the row that the statement
// would insert.
const excluded = "excluded"

// onConflict binds ON CONFLICT [(<column>, ...)] DO NOTHING, or ON CONFLICT
// (<column>, ...) DO UPDATE SET ... [WHERE ...], of an INSERT into the table
// t. DO UPDATE names its columns, so that the row it changes is the row of
// one key. Its SET follows the rules of the SET of UPDATE. Its expressions
// name the row of the table by the name of the table, and the row that the
// statement would insert by excluded. A column that both have needs one of
// the names in front of it, as a column of two items of FROM does. So a
// table with the name excluded cannot have DO UPDATE.
func (b dmlBinder) onConflict(c *syntax.OnConflict, t Table) (*OnConflict, error) {
	keys, err := conflictKeys(c.Columns, t)
	if err != nil {
		return nil, err
	}
	out := &OnConflict{Keys: keys}
	if c.DoNothing {
		return out, nil
	}
	if c.Columns == nil {
		return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("ON CONFLICT DO UPDATE of the table %s names no columns; name the columns of the primary key or of a unique constraint, as in ON CONFLICT (id)", qualifiedIdent(t.Name)))
	}
	if t.Object == excluded {
		return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the table %s has the name excluded, which DO UPDATE gives to the row that the statement would insert, so its INSERT cannot have DO UPDATE", qualifiedIdent(t.Name)))
	}
	if err := b.s.out.recordTablePriv(authz.PrivUpdate, t.Schema, t.Object); err != nil {
		return nil, err
	}
	sc := tableReadScope(t, nil, b.s.out)
	sc.put(tableRelation(t, excludedIdent()))
	u := &ConflictUpdate{}
	var values []*Expr
	if u.Targets, values, u.Optional, err = b.assignments(c.Set, t, sc); err != nil {
		return nil, err
	}
	u.Values = AsEvalSlice(values)
	u.AutoIncrement = setAutoColumns(t, u.Targets)
	if u.WriteOnlyDefaults, err = b.writeOnlyDefaults(t.row()); err != nil {
		return nil, err
	}
	if c.Where != nil {
		w, err := exprBinder(b).condition(c.Where, sc, "WHERE")
		if err != nil {
			return nil, err
		}
		u.Where = w.AsOptEval()
	}
	out.Update = u
	return out, nil
}

// conflictKeys returns the keys of the table t that ON CONFLICT with the
// columns names names. names names the columns of the primary key or of a
// unique constraint, in any order. In a table with TENANT KEY, each key
// holds in each tenant, so the tenant column does not count, whether names
// or the key has it. Without names, conflictKeys returns the primary key
// and each unique constraint. It fails with INVALID_REQUEST when no key has
// the columns.
func conflictKeys(names []*syntax.Ident, t Table) ([]catalog.Key, error) {
	def := t.Def
	if names == nil {
		keys := []catalog.Key{catalog.PKKey()}
		for _, u := range def.Uniques {
			if u.Stage != catalog.StagePublic {
				continue
			}
			keys = append(keys, catalog.UniqueKey(u.ID))
		}
		return keys, nil
	}
	ids := make([]catalog.ColumnID, 0, len(names))
	for _, n := range names {
		pos, ok := def.ColumnIndexByName(n.Name)
		if !ok || def.Columns[pos].Stage != catalog.StagePublic {
			return nil, notFoundIdent(catalog.ObjectColumn, dberr.Qualified(t.NameIdent, dberr.IdentOf(n)))
		}
		id := def.Columns[pos].ID
		if slices.Contains(ids, id) {
			return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("ON CONFLICT names the column %s twice", dberr.IdentOf(n)))
		}
		ids = append(ids, id)
	}
	// keyed returns the columns of cols but the tenant column, in order.
	keyed := func(cols []catalog.ColumnID) []catalog.ColumnID {
		out := slices.DeleteFunc(slices.Clone(cols), func(id catalog.ColumnID) bool { return def.HasTenant() && id == def.TenantColumn })
		slices.Sort(out)
		return out
	}
	want := keyed(ids)
	if slices.Equal(keyed(def.PrimaryKey.Columns), want) {
		return []catalog.Key{catalog.PKKey()}, nil
	}
	for _, u := range def.Uniques {
		if u.Stage != catalog.StagePublic {
			continue
		}
		if slices.Equal(keyed(u.Columns), want) {
			return []catalog.Key{catalog.UniqueKey(u.ID)}, nil
		}
	}
	list := dberr.Sprintf("%s", dberr.IdentOf(names[0]))
	for _, n := range names[1:] {
		list = dberr.Sprintf("%s, %s", list, dberr.IdentOf(n))
	}
	return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("no primary key or unique constraint of the table %s has the columns %s; ON CONFLICT names the columns of one of them", qualifiedIdent(t.Name), list))
}

var excludedIdent = sync.OnceValue(func() *syntax.Ident {
	obj, err := syntax.ParseObjectName(excluded)
	if err != nil {
		panic(err) // unreachable: excluded is a valid constant identifier
	}
	return obj.Name
})
