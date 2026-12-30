package ddlsettings

import (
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
func CheckTable(op Op, list []*syntax.Setting) (map[string]Value, error) {
	return Table.Check(op, list)
}
