package exec

import (
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// checkRow fails with CHECK_VIOLATION when the row row, which a statement
// writes to the table t, breaks a CHECK constraint of t: its condition is
// FALSE. The statement calls it on the row as the table stores it, with
// every value of the row known, so each constraint reads the values that
// the row has after the write. An error of the evaluation of a condition
// keeps its reason and its metadata, and its message names the
// constraint.
func checkRow(t bind.Table, row []types.Value, env *bind.Env) error {
	for _, c := range t.Checks {
		ok, err := c.Holds(row, env)
		if err != nil {
			var e *dberr.Error
			if !errors.As(err, &e) {
				return fmt.Errorf("evaluate the CHECK constraint %q of the table %d: %w", c.Name, t.Def.ID, err)
			}
			// The offsets of the message are in the text of the condition,
			// which the message names.
			//msgcheck:allow the message holds the names of a constraint and a table, which the rule allows
			return e.Within(fmt.Sprintf("the condition of the CHECK constraint %s of the table %s", c.Name, t.Name))
		}
		if !ok {
			//msgcheck:allow the message and the metadata hold the names of a table and of a constraint, which the rule allows
			return dberr.New(reasons.CheckViolation, fmt.Sprintf("a row of the table %s breaks the CHECK constraint %s", t.Name, c.Name),
				//msgcheck:allow the name of a table is allowed in an error
				dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable), dberr.Field(reasons.MetadataObjectName, t.Name),
				//msgcheck:allow the name of a constraint is allowed in an error
				dberr.Field(reasons.MetadataConstraint, c.Name))
		}
	}
	return nil
}
