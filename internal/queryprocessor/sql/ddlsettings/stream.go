package ddlsettings

// The bounds of the settings of a Stream.
const (
	// minMaxAge is one second, in microseconds.
	minMaxAge = 1_000_000
	// minMaxSize is one MiB: an event of the largest size fits in it.
	minMaxSize = 1 << 20
)

// Stream is the settings of a Stream, which CREATE STREAM and ALTER STREAM
// write.
var Stream = Schema{
	Object: "stream",
	Settings: []Setting{
		{Name: "retention", Kind: Enum, Choices: []string{"LIMITS", "WORKQUEUE"}, Default: Value{Enum: "LIMITS"}},
		{Name: "max_age", Kind: Interval, Nullable: true, Mutable: true, Min: minMaxAge, Default: Value{Null: true}},
		{Name: "max_size", Kind: Size, Nullable: true, Mutable: true, Min: minMaxSize, Default: Value{Null: true}},
		{Name: "max_size_per_tenant", Kind: Size, Nullable: true, Mutable: true, Min: minMaxSize, Default: Value{Null: true}},
		{Name: "on_full", Kind: Enum, Mutable: true, Choices: []string{"REJECT", "DROP_OLDEST"}, Default: Value{Enum: "REJECT"}},
	},
}
