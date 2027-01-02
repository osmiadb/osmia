package main

import (
	"strings"
	"testing"
)

const systemViewsPath = "defs/systemviews.txtpb"

// A view that the list adds gives a method of the interface of the handlers
// and a row type.
func TestGeneratesAHandlerAndARowForEachView(t *testing.T) {
	t.Parallel()
	dir := sourceTree(t)
	replace(t, dir, systemViewsPath, "views {\n  name: \"statement_stats\"", `views {
  name: "sessions"
  columns { name: "id" type: "UUID" description: "The ID of the session" }
  columns { name: "role_names" type: "Array" element: "STRING" description: "The roles of the credential" }
  columns { name: "ended_at" type: "TIMESTAMP" nullable: true description: "The time at which it ended" }
}
views {
  name: "statement_stats"`)
	want, err := listOutputsOf(t, dir)
	if err != nil {
		t.Fatalf("defgen refused the sources: %v", err)
	}
	src := string(want["internal/gen/defs/systemviews/zz_generated.go"])
	for _, line := range []string{
		"\t// Sessions returns what reads system.sessions.\n\tSessions(v View) Reader[C, SessionsRow[V]]\n",
		"\tt.r[32] = values(impl.Sessions(Sessions))\n\tt.r[33] = values(impl.StatementStats(StatementStats))\n",
		"= View{32} // system.sessions\n",
		"//exhaustruct:enforce\ntype SessionsRow[V any] struct {\n\tId        V // id UUID\n\tRoleNames V // role_names Array(STRING)\n\tEndedAt   V // ended_at Nullable(TIMESTAMP)\n}\n",
		"return []V{r.Id, r.RoleNames, r.EndedAt}",
		"\t{name: \"sessions\", columns: []Column{\n",
		"{name: \"role_names\", typeName: \"Array(STRING)\", typ: sqltypes.Array, element: sqltypes.String, description: \"The roles of the credential\"},\n",
		"{name: \"ended_at\", typeName: \"Nullable(TIMESTAMP)\", typ: sqltypes.Timestamp, nullable: true, description: \"The time at which it ended\"},\n",
		"type SettingGroup int32\n",
		"\tSettingGroupNone SettingGroup = 0\n",
		"\tSettingGroupRate SettingGroup = 1\n",
		"\tSettingGroupRetention SettingGroup = 2\n",
		"\tSettingGroupFiring SettingGroup = 3\n",
		"\tSettingGroupCapacity SettingGroup = 4\n",
		"\tSettingGroupDelivery SettingGroup = 5\n",
		"\tSettingGroupRetry SettingGroup = 6\n",
		"\tSettingGroupDeadLetter SettingGroup = 7\n",
		"func SettingGroupByName(col string) (SettingGroup, bool) {\n",
		"func IsByteSizeSetting(v View, col string) bool {\n",
		"//exhaustruct:enforce\ntype TablesSettings[V any] struct {\n\tTtl V // ttl Nullable(STRING)\n}\n",
		"//exhaustruct:enforce\ntype EventsSettings[V any] struct {\n",
		"//exhaustruct:enforce\ntype StreamsSettings[V any] struct {\n",
		"//exhaustruct:enforce\ntype QueuesSettings[V any] struct {\n",
		"//exhaustruct:enforce\ntype ConsumersSettings[V any] struct {\n",
		"//exhaustruct:enforce\ntype TokensSettings[V any] struct {\n",
		"//exhaustruct:enforce\ntype TokenIssuersSettings[V any] struct {\n",
		"\tcase \"max_age\":\n\t\treturn SettingGroupCapacity, true\n",
		"{name: \"max_age\", typeName: \"Nullable(INTERVAL)\", typ: sqltypes.Interval, nullable: true, settingGroup: SettingGroupCapacity, description: \"The setting `max_age`. `NULL` when there is no limit\"},\n",
		"{name: \"max_bytes\", typeName: \"Nullable(UINT64)\", typ: sqltypes.Uint64, nullable: true, settingGroup: SettingGroupCapacity, byteSize: true, description: \"The setting `max_bytes`, in bytes. `NULL` when there is no limit\"},\n",
	} {
		if !strings.Contains(src, line) {
			t.Errorf("the generated Go code does not contain %q", line)
		}
	}
	for _, absent := range []string{
		"type TableStatsSettings[",
		"type RolesSettings[",
		"type SessionsSettings[",
		"\tcase \"created_at\":",
	} {
		if strings.Contains(src, absent) {
			t.Errorf("the generated Go code must not contain %q", absent)
		}
	}
}

func TestRejectsABrokenListOfSystemViews(t *testing.T) {
	t.Parallel()
	const (
		roles     = "  name: \"roles\"\n"
		builtIn   = `name: "built_in" type: "BOOL" description: "Whether it is a built-in role"`
		memberOf  = `name: "member_of" type: "Array" element: "STRING"`
		inherited = `name: "inherited_roles" type: "Array" element: "STRING" description: "Every role that ` + "`member_of`" + ` reaches"`
		explain   = "statements {\n  name: \"EXPLAIN\"\n"
	)
	wantRefusals(t, []refusal{
		{
			name: "a view whose name is not lower case",
			edit: edit(systemViewsPath, "views {\n"+roles, "views {\n  name: \"Roles\"\n"),
			want: `defs/systemviews.txtpb: view 37: the name "Roles" must be lower case letters and digits`,
		},
		{
			name: "a view whose name is not unique",
			edit: edit(systemViewsPath, "views {\n"+roles, "views {\n  name: \"tokens\"\n"),
			want: `defs/systemviews.txtpb: view 37: the name "tokens" is not unique`,
		},
		{
			name: "a view with no column",
			edit: edit(systemViewsPath, "views {\n"+roles, "views {\n  name: \"empty\"\n}\nviews {\n"+roles),
			want: "defs/systemviews.txtpb: view 37: system.empty: it has no column",
		},
		{
			name: "a column whose name is not lower case",
			edit: edit(systemViewsPath, `name: "member_of"`, `name: "memberOf"`),
			want: `defs/systemviews.txtpb: view 37: system.roles: column 3: the name "memberOf" must be lower case letters and digits`,
		},
		{
			name: "a column whose name is not unique",
			edit: edit(systemViewsPath, `name: "inherited_roles"`, `name: "member_of"`),
			want: `defs/systemviews.txtpb: view 37: system.roles: column 4: the name "member_of" is not unique`,
		},
		{
			name: "two columns that give one Go identifier",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, systemViewsPath, `name: "member_of"`, `name: "a_1b"`)
				replace(t, dir, systemViewsPath, `name: "inherited_roles"`, `name: "a1b"`)
			},
			want: "defs/systemviews.txtpb: view 37: system.roles: column 4: the column a1b gives the Go identifier A1b, which the column a_1b also gives",
		},
		{
			name: "a column that gives the identifier of the method of a row",
			edit: edit(systemViewsPath, `name: "inherited_roles"`, `name: "values"`),
			want: "defs/systemviews.txtpb: view 37: system.roles: column 4: the column values gives the Go identifier Values",
		},
		{
			name: "a column of a type that is not in the list of the types",
			edit: edit(systemViewsPath, builtIn, `name: "built_in" type: "BOOLEAN" description: "Whether it is a built-in role"`),
			want: `defs/systemviews.txtpb: view 37: system.roles: column 2: built_in has the type "BOOLEAN", which is not a type of the list defs/sqltypes.txtpb`,
		},
		{
			name: "a column of a type that SQL writes with arguments",
			edit: edit(systemViewsPath, builtIn, `name: "built_in" type: "DECIMAL" description: "Whether it is a built-in role"`),
			want: "defs/systemviews.txtpb: view 37: system.roles: column 2: built_in has the type DECIMAL, which SQL cannot write without arguments",
		},
		{
			name: "an Array with no element",
			edit: edit(systemViewsPath, memberOf, `name: "member_of" type: "Array"`),
			want: "defs/systemviews.txtpb: view 37: system.roles: column 3: member_of is an Array with no element",
		},
		{
			name: "an element that is not in the list of the types",
			edit: edit(systemViewsPath, memberOf, `name: "member_of" type: "Array" element: "TEXT"`),
			want: `defs/systemviews.txtpb: view 37: system.roles: column 3: member_of has the element "TEXT", which is not a type of the list defs/sqltypes.txtpb`,
		},
		{
			name: "an element that an Array cannot hold",
			edit: edit(systemViewsPath, memberOf, `name: "member_of" type: "Array" element: "JSON"`),
			want: "defs/systemviews.txtpb: view 37: system.roles: column 3: member_of has the element JSON, which an Array of a column cannot hold",
		},
		{
			name: "an element that SQL writes with arguments",
			edit: edit(systemViewsPath, memberOf, `name: "member_of" type: "Array" element: "DECIMAL"`),
			want: "defs/systemviews.txtpb: view 37: system.roles: column 3: member_of has the element DECIMAL, which an Array of a column cannot hold",
		},
		{
			name: "an element of a column that is not an Array",
			edit: edit(systemViewsPath, builtIn, `name: "built_in" type: "BOOL" element: "STRING" description: "Whether it is a built-in role"`),
			want: `defs/systemviews.txtpb: view 37: system.roles: column 2: built_in has the element "STRING", but only an Array has an element`,
		},
		{
			name: "a Nullable column of a type that Nullable cannot hold",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, sqlTypesPath, "  index_note: \"multi-valued\"\n  nullable: true\n", "  index_note: \"multi-valued\"\n")
				replace(t, dir, systemViewsPath, memberOf, memberOf+` nullable: true`)
			},
			want: "defs/systemviews.txtpb: view 37: system.roles: column 3: member_of is a Nullable Array, but Nullable cannot hold Array",
		},
		{
			name: "a column with no description",
			edit: edit(systemViewsPath, inherited, `name: "inherited_roles" type: "Array" element: "STRING" description: ""`),
			want: "defs/systemviews.txtpb: view 37: system.roles: column 4: inherited_roles has no description",
		},
		{
			name: "a description with a link",
			edit: edit(systemViewsPath, inherited, `name: "inherited_roles" type: "Array" element: "STRING" description: "Every [role](a.md)"`),
			want: "defs/systemviews.txtpb: view 37: system.roles: column 4: a text of inherited_roles has a Markdown link",
		},
		{
			name: "a column with a retired name",
			edit: edit(systemViewsPath, explain, "retired: \"roles.member_of\"\n"+explain),
			want: "defs/systemviews.txtpb: view 37: system.roles: the column member_of is retired",
		},
		{
			name: "a view that gives an identifier of the Go code",
			edit: edit(systemViewsPath, "views {\n"+roles, "views {\n  name: \"table\"\n"),
			want: "defs/systemviews.txtpb: the view system.table gives the Go identifier Table, which the Go code of the list also gives",
		},
		{
			name: "a statement that is not in the list of the statements",
			edit: edit(systemViewsPath, explain, "statements {\n  name: \"EXPLAIN ALL\"\n"),
			want: `defs/systemviews.txtpb: statement 1: "EXPLAIN ALL" is not a statement of the list defs/statements.txtpb`,
		},
		{
			name: "a statement that is not unique",
			edit: edit(systemViewsPath, explain, explain+"  columns { name: \"x\" type: \"STRING\" description: \"X\" }\n}\n"+explain),
			want: `defs/systemviews.txtpb: statement 2: the name "EXPLAIN" is not unique`,
		},
		{
			name: "a statement row column with setting_group",
			edit: edit(systemViewsPath,
				`  columns { name: "object_type" type: "STRING" description: "The kind of the object that it reads: `,
				`  columns { name: "object_type" type: "STRING" setting_group: SETTING_GROUP_CAPACITY description: "The kind of the object that it reads: `),
			want: "defs/systemviews.txtpb: statement 1: EXPLAIN: column 1: object_type sets setting_group or byte_size, which statement rows do not allow",
		},
		{
			name: "a statement row column with byte_size",
			edit: edit(systemViewsPath,
				`  columns { name: "object_type" type: "STRING" description: "The kind of the object that it reads: `,
				`  columns { name: "object_type" type: "STRING" byte_size: true description: "The kind of the object that it reads: `),
			want: "defs/systemviews.txtpb: statement 1: EXPLAIN: column 1: object_type sets setting_group or byte_size, which statement rows do not allow",
		},
		{
			name: "an unknown setting_group enum value",
			edit: edit(systemViewsPath, `setting_group: SETTING_GROUP_RETENTION`, `setting_group: 99`),
			want: "defs/systemviews.txtpb: view 7: system.tables: column 6: ttl has unknown setting_group 99",
		},
		{
			name: "byte_size without setting_group",
			edit: edit(systemViewsPath,
				`  columns { name: "built_in" type: "BOOL" description: "Whether it is a built-in role" }`,
				`  columns { name: "built_in" type: "UINT64" byte_size: true description: "Whether it is a built-in role" }`),
			want: "defs/systemviews.txtpb: view 37: system.roles: column 2: built_in has byte_size true, but only a setting column with a setting_group can set byte_size",
		},
		{
			name: "byte_size on a non-UINT64 setting column",
			edit: edit(systemViewsPath,
				`  columns { name: "ttl" type: "STRING" nullable: true description: "The row `+"`TTL`"+` expression. `+"`NULL`"+` when no row `+"`TTL`"+` is declared" setting_group: SETTING_GROUP_RETENTION }`,
				`  columns { name: "ttl" type: "STRING" nullable: true description: "The row `+"`TTL`"+` expression. `+"`NULL`"+` when no row `+"`TTL`"+` is declared" setting_group: SETTING_GROUP_RETENTION byte_size: true }`),
			want: "defs/systemviews.txtpb: view 7: system.tables: column 6: ttl has byte_size true with type STRING, but a byte_size setting must have type UINT64",
		},
		{
			name: "non-monotonic setting_group order within a view",
			edit: edit(systemViewsPath,
				`  columns { name: "on_full" type: "STRING" description: "`+"`'REJECT'` or `'DROP_OLDEST'`"+`" setting_group: SETTING_GROUP_CAPACITY }`,
				`  columns { name: "on_full" type: "STRING" description: "`+"`'REJECT'` or `'DROP_OLDEST'`"+`" setting_group: SETTING_GROUP_RETENTION }`),
			want: "defs/systemviews.txtpb: view 19: system.streams: column 9 (on_full) has setting_group SETTING_GROUP_RETENTION (2) after SETTING_GROUP_CAPACITY (4)",
		},
		{
			name: "non-monotonic setting_group order skipping a NONE column",
			edit: edit(systemViewsPath,
				`  columns { name: "expires_at" type: "TIMESTAMP" nullable: true description: "The time at which it expires" setting_group: SETTING_GROUP_RETENTION }`,
				`  columns { name: "expires_at" type: "TIMESTAMP" nullable: true description: "The time at which it expires" setting_group: SETTING_GROUP_RATE }`),
			want: "defs/systemviews.txtpb: view 34: system.tokens: column 5 (expires_at) has setting_group SETTING_GROUP_RATE (1) after SETTING_GROUP_RETENTION (2)",
		},
		{
			name: "shared non-auth setting column disagrees on byte_size",
			edit: edit(systemViewsPath,
				`  columns { name: "max_bytes" type: "UINT64" nullable: true description: "The setting `+"`max_bytes`"+`, in bytes. `+"`NULL`"+` when there is no limit" setting_group: SETTING_GROUP_CAPACITY byte_size: true }`,
				`  columns { name: "max_bytes" type: "UINT64" nullable: true description: "The setting `+"`max_bytes`"+`, in bytes. `+"`NULL`"+` when there is no limit" setting_group: SETTING_GROUP_CAPACITY }`),
			want: "setting column max_bytes disagrees between system.events (UINT64, SETTING_GROUP_CAPACITY, byte_size=false) and system.streams (UINT64, SETTING_GROUP_CAPACITY, byte_size=true)",
		},
		{
			name: "shared non-auth setting column disagrees on type",
			edit: edit(systemViewsPath,
				`  columns { name: "max_bytes" type: "UINT64" nullable: true description: "The setting `+"`max_bytes`"+`, in bytes. `+"`NULL`"+` when there is no limit" setting_group: SETTING_GROUP_CAPACITY byte_size: true }`,
				`  columns { name: "max_bytes" type: "INT64" nullable: true description: "The setting `+"`max_bytes`"+`, in bytes. `+"`NULL`"+` when there is no limit" setting_group: SETTING_GROUP_CAPACITY }`),
			want: "setting column max_bytes disagrees between system.events (INT64, SETTING_GROUP_CAPACITY, byte_size=false) and system.streams (UINT64, SETTING_GROUP_CAPACITY, byte_size=true)",
		},
		{
			name: "shared non-auth Array setting column disagrees on element type",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, systemViewsPath,
					`  columns { name: "on_full" type: "STRING" description: "`+"`'REJECT'` or `'DROP_OLDEST'`"+`" setting_group: SETTING_GROUP_CAPACITY }`,
					`  columns { name: "on_full" type: "STRING" description: "`+"`'REJECT'` or `'DROP_OLDEST'`"+`" setting_group: SETTING_GROUP_CAPACITY }`+"\n"+
						`  columns { name: "allowed_tags" type: "Array" element: "STRING" description: "Allowed tags" setting_group: SETTING_GROUP_CAPACITY }`)
				replace(t, dir, systemViewsPath,
					`  columns { name: "max_bytes_per_tenant" type: "UINT64" nullable: true description: "The setting `+"`max_bytes_per_tenant`"+`, in bytes. `+"`NULL`"+` when there is no limit" setting_group: SETTING_GROUP_CAPACITY byte_size: true }`+"\n"+
						`  columns { name: "max_delivering_per_tenant"`,
					`  columns { name: "max_bytes_per_tenant" type: "UINT64" nullable: true description: "The setting `+"`max_bytes_per_tenant`"+`, in bytes. `+"`NULL`"+` when there is no limit" setting_group: SETTING_GROUP_CAPACITY byte_size: true }`+"\n"+
						`  columns { name: "allowed_tags" type: "Array" element: "INT64" description: "Allowed tags" setting_group: SETTING_GROUP_CAPACITY }`+"\n"+
						`  columns { name: "max_delivering_per_tenant"`)
			},
			want: "setting column allowed_tags disagrees between system.streams (Array(STRING), SETTING_GROUP_CAPACITY, byte_size=false) and system.queues (Array(INT64), SETTING_GROUP_CAPACITY, byte_size=false)",
		},
		{
			name: "shared setting column between auth and non-auth disagrees on setting_group",
			edit: edit(systemViewsPath,
				`  columns { name: "role" type: "STRING" description: "The role that it is bound to" setting_group: SETTING_GROUP_RETENTION }`,
				"  columns { name: \"role\" type: \"STRING\" description: \"The role that it is bound to\" setting_group: SETTING_GROUP_RATE }\n  columns { name: \"on_full\" type: \"STRING\" description: \"The policy\" setting_group: SETTING_GROUP_RATE }"),
			want: "setting column on_full has setting_group SETTING_GROUP_CAPACITY in system.streams and SETTING_GROUP_RATE in system.tokens",
		},
		{
			name: "a view that gives a reserved setting helper identifier",
			edit: edit(systemViewsPath, "views {\n"+roles, "views {\n  name: \"setting_group\"\n"),
			want: "defs/systemviews.txtpb: the view system.setting_group gives the Go identifier SettingGroup, which the Go code of the list also gives",
		},
		{
			name: "a view that collides with a generated Settings struct",
			edit: edit(systemViewsPath, "views {\n"+roles, "views {\n  name: \"streams_settings\"\n"),
			want: "defs/systemviews.txtpb: the view system.streams_settings gives the Go identifier StreamsSettings, which the view system.streams also gives",
		},
		{
			name: "a retired renamed column rejected",
			edit: edit(systemViewsPath, `  columns { name: "ttl" type: "STRING"`, `  columns { name: "ttl_expr" type: "STRING"`),
			want: "defs/systemviews.txtpb: view 7: system.tables: the column ttl_expr is retired",
		},
	})
}
