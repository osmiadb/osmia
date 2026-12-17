package ddlsettings

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// The bounds of the settings of a Stream.
const (
	// minMaxAge is one second, in microseconds.
	minMaxAge = 1_000_000
	// minMaxSize is one MiB: an event of the largest size fits in it.
	minMaxSize = 1 << 20
)

// Stream is the settings of a Stream that WITH (...) of CREATE STREAM and
// SET (...) of ALTER STREAM write.
var Stream = Schema{
	Object: "stream",
	Settings: []Setting{
		{Name: "max_age", Kind: Interval, Nullable: true, Mutable: true, Min: minMaxAge, Default: Value{Null: true}},
		{Name: "max_size", Kind: Size, Nullable: true, Mutable: true, Min: minMaxSize, Default: Value{Null: true}},
		{Name: "max_size_per_tenant", Kind: Size, Nullable: true, Mutable: true, Min: minMaxSize, Default: Value{Null: true}},
		{Name: "on_full", Kind: Enum, Mutable: true, Choices: []string{"REJECT", "DROP_OLDEST"}, Default: Value{Enum: "REJECT"}},
	},
}

// CheckPerTenant fails with INVALID_REQUEST when values, the settings of a
// Stream, of a Queue, or of a Consumer that the object, such as "stream",
// names, give max_size_per_tenant or dead_letter_max_size_per_tenant a value
// that is not NULL and the events of the object have no TENANT KEY: they
// have no tenant.
func CheckPerTenant(object string, values map[string]Value, tenant bool) error {
	if tenant {
		return nil
	}
	for _, name := range []string{"max_size_per_tenant", "dead_letter_max_size_per_tenant"} {
		if v, written := values[name]; written && !v.Null {
			//msgcheck:allow the message holds the kind of an object and the name of a setting, which name no data
			return dberr.New(reasons.InvalidRequest, "a "+object+" without TENANT KEY has no tenant, and takes no "+name+" but NULL")
		}
	}
	return nil
}

// written reports whether list writes the setting name of the schema s.
func (s *Schema) written(list []*syntax.Setting, name string) bool {
	for _, w := range list {
		if st := s.lookup(w.Name); st != nil && st.Name == name {
			return true
		}
	}
	return false
}
