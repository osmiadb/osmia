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
			return e.WithinMsg(dberr.Sprintf("the condition of the CHECK constraint %s of the table %s", c.NameIdent, t.NameIdent))
		}
		if !ok {
			return dberr.NewMsg(reasons.CheckViolation, dberr.Sprintf("a row of the table %s breaks the CHECK constraint %s", t.NameIdent, c.NameIdent),
				dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable), dberr.FieldIdent(reasons.MetadataObjectName, t.NameIdent),
				dberr.FieldIdent(reasons.MetadataConstraint, c.NameIdent))
		}
	}
	return nil
}
