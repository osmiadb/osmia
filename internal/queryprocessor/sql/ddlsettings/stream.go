package ddlsettings

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// The bounds of the settings of a Stream.
const (
	// minMaxAge is one second, in microseconds.
	minMaxAge = 1_000_000
	// minMaxBytes is one MiB: an event of the largest size fits in it.
	minMaxBytes = 1 << 20
)

var streamSettingSpecs = systemviews.StreamsSettings[Setting]{
	MaxAge:            Setting{Name: "max_age", Kind: Interval, Nullable: true, Mutable: true, Min: minMaxAge, Default: Value{Null: true}},
	MaxBytes:          Setting{Name: "max_bytes", Kind: ByteSize, Nullable: true, Mutable: true, Min: minMaxBytes, Default: Value{Null: true}},
	MaxBytesPerTenant: Setting{Name: "max_bytes_per_tenant", Kind: ByteSize, Nullable: true, Mutable: true, Min: minMaxBytes, Default: Value{Null: true}},
	OnFull:            Setting{Name: "on_full", Kind: Enum, Mutable: true, Choices: []string{"REJECT", "DROP_OLDEST"}, Default: Value{Enum: "REJECT"}},
}

// Stream is the settings of a Stream written by CREATE STREAM and ALTER STREAM.
var Stream = Schema{
	Object: "stream",
	Settings: []Setting{
		streamSettingSpecs.MaxAge,
		streamSettingSpecs.MaxBytes,
		streamSettingSpecs.MaxBytesPerTenant,
		streamSettingSpecs.OnFull,
	},
}

// CheckPerTenant fails with INVALID_REQUEST when values, the settings of a
// Stream, of a Queue, or of a Consumer that object names, give
// max_bytes_per_tenant or dead_letter_max_bytes_per_tenant a non-NULL value
// and the events of the object have no TENANT KEY.
func CheckPerTenant(object string, values map[string]Value, tenant bool) error {
	if tenant {
		return nil
	}
	for _, name := range []string{"max_bytes_per_tenant", "dead_letter_max_bytes_per_tenant"} {
		if v, written := values[name]; written && !v.Null {
			return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("a %s without TENANT KEY has no tenant, and takes no %s but NULL", objectMsg(object), settingMsg(name)))
		}
	}
	return nil
}

// written reports whether list (in form) writes the unified setting name of s.
func (s *Schema) written(list []*syntax.Setting, form syntax.SettingsForm, name string) bool {
	for _, w := range list {
		if st, _ := s.lookupForForm(w.Name, form); st != nil && st.Name == name {
			return true
		}
	}
	return false
}
