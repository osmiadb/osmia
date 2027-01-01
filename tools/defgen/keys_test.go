package main

import (
	"strings"
	"testing"
)

const keysPath = "defs/keys.txtpb"

func TestGeneratesTheTagAndTheEndOfEachKind(t *testing.T) {
	t.Parallel()
	dir := sourceTree(t)
	replace(t, dir, keysPath, `tag: "02"`, `tag: "02ff"`)
	want, err := listOutputsOf(t, dir)
	if err != nil {
		t.Fatalf("defgen refused the sources: %v", err)
	}
	src := string(want["internal/gen/defs/keys/zz_generated.go"])
	for _, line := range []string{
		`{name: "table_row", tag: "\x01", end: "\x02", catalog: false},`,
		`{name: "index_entry", tag: "\x02\xff", end: "\x03", catalog: false},`,
		`{name: "descriptor", tag: "\b", end: "\t", catalog: true},`,
		"var kinds = []Kind{TableRow, IndexEntry, UniqueEntry, AutoIncrement, IdempotencyKey, Job, StatementStats, Descriptor, Name, IdCounter, ConsumerState, Role, Grant, Token, Issuer, TokenHash, ClusterState, StreamEnd, ColumnarPart, ColumnarWatermark, ShardMap, RowIdCounter, RowIdMap, ColumnarMark, StreamEvent, StreamMeta, ScheduleState, TenantFence, OutboxMeta, OutboxPayload, InboxDedup, RetiredDedup, ControlState, DatabaseId, TenantStats, JobProgress, TenantJob, TableJobLease, ActiveDmlJob, JobData, RowCell, StampSigningKey, EventEntry, EventMeta}",
	} {
		if !strings.Contains(src, line) {
			t.Errorf("the generated Go code does not contain %q:\n%s", line, src)
		}
	}
}

func TestAcceptsTagsThatBeginWithTheSameByte(t *testing.T) {
	t.Parallel()
	dir := sourceTree(t)
	replace(t, dir, keysPath, `tag: "01"`, `tag: "7f01"`)
	replace(t, dir, keysPath, `tag: "02"`, `tag: "7f02"`)
	if _, err := listOutputsOf(t, dir); err != nil {
		t.Errorf("defgen refused two tags where neither begins the other: %v", err)
	}
}

func TestRejectsABrokenListOfKeys(t *testing.T) {
	t.Parallel()
	edit := func(old, new string) func(t *testing.T, dir string) {
		return func(t *testing.T, dir string) { replace(t, dir, keysPath, old, new) }
	}
	// Each needle is the first one in the file.
	tests := []struct {
		name string
		edit func(t *testing.T, dir string)
		want string
	}{
		{
			name: "a tag that begins another tag",
			edit: edit(`tag: "02"`, `tag: "0102"`),
			want: `defs/keys.txtpb: item 2: the kind "index_entry" has the tag 0102, and the kind "table_row" of item 1 has the tag 01; one tag begins the other, so the two kinds can have the same key`,
		},
		{
			name: "a tag that another tag begins",
			edit: edit(`tag: "01"`, `tag: "0201"`),
			want: `defs/keys.txtpb: item 2: the kind "index_entry" has the tag 02, and the kind "table_row" of item 1 has the tag 0201; one tag begins the other, so the two kinds can have the same key`,
		},
		{
			name: "two kinds with the same tag",
			edit: edit(`tag: "02"`, `tag: "01"`),
			want: `defs/keys.txtpb: item 2: the kind "index_entry" has the tag 01, and the kind "table_row" of item 1 has the tag 01; one tag begins the other, so the two kinds can have the same key`,
		},
		{
			name: "a tag with only the byte ff",
			edit: edit(`tag: "01"`, `tag: "ffff"`),
			want: `defs/keys.txtpb: item 1: the tag ffff has only the byte ff, so a scan of the kind "table_row" has no upper bound; give the tag a byte other than ff`,
		},
		{
			name: "an empty tag",
			edit: edit(`tag: "01"`, `tag: ""`),
			want: `defs/keys.txtpb: item 1: the tag "" must be two lowercase hexadecimal digits for each byte, with at least one byte`,
		},
		{
			name: "a tag with an odd number of digits",
			edit: edit(`tag: "01"`, `tag: "010"`),
			want: `defs/keys.txtpb: item 1: the tag "010" must be two lowercase hexadecimal digits for each byte, with at least one byte`,
		},
		{
			name: "a tag with uppercase digits",
			edit: edit(`tag: "01"`, `tag: "0A"`),
			want: `defs/keys.txtpb: item 1: the tag "0A" must be two lowercase hexadecimal digits for each byte, with at least one byte`,
		},
		{
			name: "a kind with no value",
			edit: edit(`value: "The row"`, `value: ""`),
			want: "defs/keys.txtpb: item 1: the field value is empty",
		},
		{
			name: "a kind with no description",
			edit: edit(`description: "One row of a table"`, `description: ""`),
			want: "defs/keys.txtpb: item 1: the field description is empty",
		},
		{
			name: "a kind that gives the identifier of the function KindOf",
			edit: edit(`name: "index_entry"`, `name: "kind_of"`),
			want: `defs/keys.txtpb: item 2: the name "kind_of" gives the Go identifier KindOf, which the function KindOf also gives`,
		},
		{
			name: "a part with no encoding",
			edit: edit("  encodings: \"opaque\"\n", ""),
			want: `defs/keys.txtpb: item 1: the kind "table_row" has 3 parts and 2 encodings; give each part one encoding`,
		},
		{
			name: "an encoding that the list of the encodings does not have",
			edit: edit(`encodings: "uint"`, `encodings: "int"`),
			want: `defs/keys.txtpb: item 1: the part "table ID" of the kind "table_row" has the encoding "int", which is none of uint, uint16, uuid, string, tenant, table_tenant, and opaque`,
		},
		{
			name: "a uint16 part whose name gives no Go type",
			edit: edit(`parts: "bucket ID"`, `parts: "slot ID"`),
			want: `defs/keys.txtpb: item 36: the part "slot ID" of the kind "job_progress" has the encoding uint16, and its name gives no Go type; name a field that the generator knows, or add the name to the generator`,
		},
		{
			name: "a uuid part whose name gives no Go type",
			edit: edit(`parts: "job ID"`, `parts: "task ID"`),
			want: `defs/keys.txtpb: item 6: the part "task ID" of the kind "job" has the encoding uuid, and its name gives no Go type; name a UUID ID of a kind that the generator knows, or add the name to the generator`,
		},
		{
			name: "a described part after a part that the list does not describe",
			edit: edit("  encodings: \"table_tenant\"\n  encodings: \"opaque\"\n", "  encodings: \"opaque\"\n  encodings: \"uint\"\n"),
			want: `defs/keys.txtpb: item 1: the part "primary key" of the kind "table_row" comes after a part with the encoding opaque; put the parts with that encoding last`,
		},
		{
			name: "an unsigned part whose name gives no Go type",
			edit: edit(`parts: "table ID"`, `parts: "table number"`),
			want: `defs/keys.txtpb: item 1: the part "table number" of the kind "table_row" has the encoding uint, and its name gives no Go type; name an ID of a kind that the generator knows, or add the name to the generator`,
		},
		{
			name: "a kind with two tenant IDs",
			edit: edit(`encodings: "uint"`, `encodings: "tenant"`),
			want: `defs/keys.txtpb: item 1: the part "tenant ID" of the kind "table_row" gives the Go name "tenant", which is empty or the name of another part of the kind`,
		},
		{
			name: "an item with another field",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "proto/osmia/defs/v1/keys.proto", "  string description = 5;\n", "  string description = 5;\n  string note = 8;\n")
			},
			want: "defs/keys.txtpb: an item has the fields name string, tag string, parts repeated string, value string, description string, note string, encodings repeated string, class enum, but an item of this list must have the fields name string, tag string, parts repeated string, value string, description string, encodings repeated string, class enum",
		},
		{
			name: "a kind with no package of codecs",
			edit: edit(`name: "control_state"`, `name: "control_other"`),
			want: "defs/keys.txtpb: the kind control_other has no package of codecs in tools/defgen",
		},
		{
			name: "a package of codecs for a kind that the list does not have",
			edit: edit("kinds {\n  name: \"control_state\"\n  tag: \"23\"\n  value: \"The state of the operational controls of the instance, such as whether `PAUSE OUTBOX` paused the delivery of the events of `EMIT ASYNC INTO`\"\n  description: \"The state of the operational controls of the instance. The instance has at most one key of this kind. No key means that no control is set\"\n  class: KEY_CLASS_CATALOG\n}\n", ""),
			want: "defs/keys.txtpb: tools/defgen gives a package of codecs to the kind control_state, which the list does not have",
		},
		{
			name: "a kind with no class",
			edit: edit("  class: KEY_CLASS_DATA\n", ""),
			want: "defs/keys.txtpb: item 1: the field class is not set, or has the zero value of the enum osmia.defs.v1.KeyClass; set one of the other values",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dir := sourceTree(t)
			tt.edit(t, dir)
			wantRefused(t, dir, tt.want)
		})
	}
}

func TestGeneratesTheCodecsOfEachKind(t *testing.T) {
	t.Parallel()
	want, err := listOutputsOf(t, sourceTree(t))
	if err != nil {
		t.Fatalf("defgen refused the sources: %v", err)
	}
	for file, lines := range map[string][]string{
		"internal/format/keyspace/zz_generated.go": {
			// A kind that the list describes in full gives the whole key.
			"func NameKey(namespaceID ids.ObjectID, name string) []byte {",
			"func DecodeNameKey(key []byte) (namespaceID ids.ObjectID, name string, err error) {",
			"func JobKey(jobID ids.JobID) []byte {",
			"func DecodeJobKey(key []byte) (jobID ids.JobID, err error) {",
			"func JobProgressKey(tenantTypeID ids.TenantTypeID, bucketID uint16, jobID ids.JobID) []byte {",
			"func DecodeJobProgressKey(key []byte) (tenantTypeID ids.TenantTypeID, bucketID uint16, jobID ids.JobID, err error) {",
			"func IdCounterKey() []byte {",
			// A kind that always has a tenant ID has no flag for it.
			"func DecodeIdempotencyKeyPrefix(key []byte) (tenant Tenant, rest []byte, err error) {",
			// Group reads the first part of a key of every kind, also of the
			// kinds of the other packages.
			"func Group(key []byte) int {",
			"\tcase keys.IdempotencyKey, keys.TenantFence, keys.OutboxMeta, keys.InboxDedup, keys.TenantStats, keys.TenantJob, keys.ActiveDmlJob, keys.JobData:\n\t\t_, rest, err = keyenc.DecodeTenant(key[tag:])",
			// A bucket range of a kind that always has a tenant part is in one
			// tenant type.
			"\tspan, err := keyenc.ScopeSpan(key, scope, false)\n\tif err != nil {\n\t\treturn Span{}, fmt.Errorf(\"encode a key of the kind idempotency_key: %w\", err)",
		},
		"internal/format/keyspace/tablekey/zz_generated.go": {
			// A kind whose table can have a tenant column takes a Tenant.
			"package tablekey\n",
			"func TableRowPrefix(tableID ids.ObjectID, tenant keyspace.Tenant) ([]byte, error) {",
			"func DecodeTableRowPrefix(key []byte, tenantTypeID ids.TenantTypeID) (tableID ids.ObjectID, tenant keyspace.Tenant, rest []byte, err error) {",
			"func TableRowSpan(tableID ids.ObjectID, scope keyspace.Scope) (keyspace.Span, error) {",
			"func TableRowGroupSpan(tableID ids.ObjectID) keyspace.Span {",
			// A row ID counter and a row ID map key have a tenant ID only in a
			// table with a tenant column, and a row ID map key ends with a row
			// ID.
			"func RowIdCounterKey(tableID ids.ObjectID, tenant keyspace.Tenant) ([]byte, error) {",
			"func DecodeRowIdCounterKey(key []byte, tenantTypeID ids.TenantTypeID) (tableID ids.ObjectID, tenant keyspace.Tenant, err error) {",
			"func RowIdCounterGroupSpan(tableID ids.ObjectID) keyspace.Span {",
			"func RowIdMapKey(tableID ids.ObjectID, tenant keyspace.Tenant, rowID ids.RowID) ([]byte, error) {",
			"func DecodeRowIdMapKey(key []byte, tenantTypeID ids.TenantTypeID) (tableID ids.ObjectID, tenant keyspace.Tenant, rowID ids.RowID, err error) {",
			// A bucket range of a kind of a table is in the type of the table,
			// which the key does not hold.
			"\tspan, err := keyenc.ScopeSpan(key, scope, true)\n\tif err != nil {\n\t\treturn keyspace.Span{}, fmt.Errorf(\"encode a key of the kind table_row: %w\", err)",
			"\ttenant, rest, err = keyenc.DecodeTableTenant(rest, tenantTypeID)\n",
			// A part names the Go type of its ID, and a 32-bit ID decodes with
			// a bound on its value.
			"func IndexEntryPrefix(tableID ids.ObjectID, indexID ids.IndexID, tenant keyspace.Tenant) ([]byte, error) {",
			"\tindexID, rest, err = keyenc.DecodeIndexID(rest)\n",
			"\ttableID, rest, err = keyenc.DecodeObjectID(rest)\n",
		},
		"internal/format/keyspace/streamkey/zz_generated.go": {
			// The parts of a stream_meta key are opaque after the stream ID. A
			// stream_event key always has a tenant part.
			"package streamkey\n",
			"func StreamMetaPrefix(streamID ids.ObjectID) []byte {",
			"func DecodeStreamMetaPrefix(key []byte) (streamID ids.ObjectID, rest []byte, err error) {",
			"func StreamEventPrefix(streamID ids.ObjectID, tenant keyspace.Tenant) ([]byte, error) {",
		},
		"internal/format/keyspace/consumerkey/zz_generated.go": {
			"package consumerkey\n",
			"func ConsumerStatePrefix(consumerID ids.ObjectID, tenant keyspace.Tenant) ([]byte, error) {",
		},
		"internal/format/keyspace/outboxkey/zz_generated.go": {
			"package outboxkey\n",
			"func OutboxPayloadPrefix(emitHour uint64, tenant keyspace.Tenant) ([]byte, error) {",
		},
		"internal/format/keyspace/eventkey/zz_generated.go": {
			"package eventkey\n",
			"func EventEntryPrefix(eventID ids.ObjectID, tenant keyspace.Tenant) ([]byte, error) {",
			"func DecodeEventEntryPrefix(key []byte) (eventID ids.ObjectID, tenant keyspace.Tenant, rest []byte, err error) {",
			"func EventMetaPrefix(eventID ids.ObjectID) []byte {",
			"func DecodeEventMetaPrefix(key []byte) (eventID ids.ObjectID, rest []byte, err error) {",
		},
	} {
		src, ok := want[file]
		if !ok {
			t.Errorf("defgen makes no %s", file)
			continue
		}
		for _, line := range lines {
			if !strings.Contains(string(src), line) {
				t.Errorf("%s does not contain %q", file, line)
			}
		}
	}
}
