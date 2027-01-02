package ddlsettings

import "github.com/osmiadb/osmia/internal/gen/defs/systemviews"

var eventSettingSpecs = systemviews.EventsSettings[Setting]{
	MaxAge:            Setting{Name: "max_age", Kind: Interval, Nullable: true, Mutable: true, Min: minMaxAge, Default: Value{Null: true}},
	MaxBytes:          Setting{Name: "max_bytes", Kind: ByteSize, Nullable: true, Mutable: true, Min: minMaxBytes, Default: Value{Null: true}},
	MaxBytesPerTenant: Setting{Name: "max_bytes_per_tenant", Kind: ByteSize, Nullable: true, Mutable: true, Min: minMaxBytes, Default: Value{Null: true}},
}

// Event is the settings of an Event written by CREATE EVENT and ALTER EVENT.
// Events never accept on_full or DROP_OLDEST.
var Event = Schema{
	Object: "event",
	Settings: []Setting{
		eventSettingSpecs.MaxAge,
		eventSettingSpecs.MaxBytes,
		eventSettingSpecs.MaxBytesPerTenant,
	},
}
