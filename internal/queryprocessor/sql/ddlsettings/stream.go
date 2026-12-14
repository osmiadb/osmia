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

// UntypedStream is the settings of the untyped form CREATE STREAM <stream>
// (<setting> = <value>, ...): the settings of Stream and retention, which
// does not change after CREATE STREAM.
var UntypedStream = Schema{
	Object: "stream",
	Settings: append([]Setting{
		{Name: "retention", Kind: Enum, Choices: []string{"LIMITS", "WORKQUEUE"}, Default: Value{Enum: "LIMITS"}},
	}, Stream.Settings...),
}

// CheckPerTenant fails with INVALID_REQUEST when values, the settings of a
// Stream or of a Queue that the object, such as "stream", names, give
// max_size_per_tenant a value that is not NULL and the object has no TENANT
// KEY: its events have no tenant.
func CheckPerTenant(object string, values map[string]Value, tenant bool) error {
	v, written := values["max_size_per_tenant"]
	if tenant || !written || v.Null {
		return nil
	}
	//msgcheck:allow the message holds the kind of an object, which names no data
	return dberr.New(reasons.InvalidRequest, "a "+object+" without TENANT KEY has no tenant, and takes no max_size_per_tenant but NULL")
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
