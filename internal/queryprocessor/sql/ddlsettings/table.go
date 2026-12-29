package ddlsettings

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

var tableSettingSpecs = systemviews.TablesSettings[Setting]{
	Ttl: Setting{Name: "ttl", Kind: TableTTL, Nullable: true, Mutable: true, Default: Value{Null: true}},
}

// Table is the settings schema for SET of CREATE TABLE and ALTER TABLE.
var Table = Schema{
	Object:   "table",
	Settings: []Setting{tableSettingSpecs.Ttl},
}

// CheckTable validates the SET clause of CREATE TABLE or ALTER TABLE.
func CheckTable(op Op, list []*syntax.Setting, form syntax.SettingsForm) (map[string]Value, error) {
	if form == syntax.SettingsClauseLegacyParen {
		return nil, dberr.New(reasons.InvalidRequest, "a table accepts settings only in a SET clause")
	}
	return Table.Check(op, list, form)
}
