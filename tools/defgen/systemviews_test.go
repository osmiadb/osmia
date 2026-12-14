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
  access: "owner"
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
		"\tt.r[25] = values(impl.Sessions(Sessions))\n\tt.r[26] = values(impl.StatementStats(StatementStats))\n",
		"= View{25} // system.sessions\n",
		"//exhaustruct:enforce\ntype SessionsRow[V any] struct {\n\tId        V // id UUID\n\tRoleNames V // role_names Array(STRING)\n\tEndedAt   V // ended_at Nullable(TIMESTAMP)\n}\n",
		"return []V{r.Id, r.RoleNames, r.EndedAt}",
		"\t{name: \"sessions\", access: AccessOwner, columns: []Column{\n",
		"{name: \"role_names\", typeName: \"Array(STRING)\", typ: sqltypes.Array, element: sqltypes.String, description: \"The roles of the credential\"},\n",
		"{name: \"ended_at\", typeName: \"Nullable(TIMESTAMP)\", typ: sqltypes.Timestamp, nullable: true, description: \"The time at which it ended\"},\n",
	} {
		if !strings.Contains(src, line) {
			t.Errorf("the generated Go code does not contain %q", line)
		}
	}
}

func TestRejectsABrokenListOfSystemViews(t *testing.T) {
	t.Parallel()
	const (
		roles      = "  name: \"roles\"\n  access: \"operator\"\n"
		builtIn    = `name: "built_in" type: "BOOL" description: "Whether it is a built-in role"`
		memberOf   = `name: "member_of" type: "Array" element: "STRING"`
		inherited  = `name: "inherited_roles" type: "Array" element: "STRING" description: "Every role that ` + "`member_of`" + ` reaches"`
		explain    = "statements {\n  name: \"EXPLAIN\"\n"
		tenantView = `columns { name: "tenant" type: "STRING" description: "The tenant ID" }`
	)
	wantRefusals(t, []refusal{
		{
			name: "an access whose name is in upper case",
			edit: edit(systemViewsPath, `name: "owner"`, `name: "Owner"`),
			want: `defs/systemviews.txtpb: access 3: the name "Owner" must be lower case letters and digits`,
		},
		{
			name: "an access whose name is not unique",
			edit: edit(systemViewsPath, `name: "owner"`, `name: "tenant"`),
			want: `defs/systemviews.txtpb: access 3: the name "tenant" is not unique`,
		},
		{
			name: "an access with no title",
			edit: edit(systemViewsPath, "  title: \"Per tenant\"\n", ""),
			want: "defs/systemviews.txtpb: access 2: tenant has no title",
		},
		{
			name: "an access with no description",
			edit: edit(systemViewsPath, "description: \"Only `admin` and `monitor` can read it\"", `description: ""`),
			want: "defs/systemviews.txtpb: access 4: operator has no description",
		},
		{
			name: "an access with a link",
			edit: edit(systemViewsPath, `title: "Per tenant"`, `title: "[Per tenant](a.md)"`),
			want: "defs/systemviews.txtpb: access 2: a text of tenant has a Markdown link",
		},
		{
			name: "an access with no view",
			edit: edit(systemViewsPath, "views {\n  name: \"server\"", "accesses {\n  name: \"other\"\n  title: \"Other\"\n  description: \"Nobody\"\n}\nviews {\n  name: \"server\""),
			want: "defs/systemviews.txtpb: the access other has no view",
		},
		{
			name: "a view whose name is not lower case",
			edit: edit(systemViewsPath, `name: "roles"`, `name: "Roles"`),
			want: `defs/systemviews.txtpb: view 28: the name "Roles" must be lower case letters and digits`,
		},
		{
			name: "a view whose name is not unique",
			edit: edit(systemViewsPath, `name: "roles"`, `name: "tokens"`),
			want: `defs/systemviews.txtpb: view 28: the name "tokens" is not unique`,
		},
		{
			name: "a view of an access that is not in the list",
			edit: edit(systemViewsPath, roles, "  name: \"roles\"\n  access: \"admin\"\n"),
			want: `defs/systemviews.txtpb: view 28: system.roles has the access "admin", which is not an access of the list`,
		},
		{
			name: "a view with no column",
			edit: edit(systemViewsPath, "views {\n"+roles, "views {\n  name: \"empty\"\n  access: \"operator\"\n}\nviews {\n"+roles),
			want: "defs/systemviews.txtpb: view 28: system.empty: it has no column",
		},
		{
			name: "a view of the access tenant with no column tenant",
			edit: edit(systemViewsPath, tenantView, `columns { name: "tenant_id" type: "STRING" description: "The tenant ID" }`),
			want: "defs/systemviews.txtpb: view 9: system.table_tenants has the access tenant, but no column tenant",
		},
		{
			name: "a column whose name is not lower case",
			edit: edit(systemViewsPath, `name: "member_of"`, `name: "memberOf"`),
			want: `defs/systemviews.txtpb: view 28: system.roles: column 3: the name "memberOf" must be lower case letters and digits`,
		},
		{
			name: "a column whose name is not unique",
			edit: edit(systemViewsPath, `name: "inherited_roles"`, `name: "member_of"`),
			want: `defs/systemviews.txtpb: view 28: system.roles: column 4: the name "member_of" is not unique`,
		},
		{
			name: "two columns that give one Go identifier",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, systemViewsPath, `name: "member_of"`, `name: "a_1b"`)
				replace(t, dir, systemViewsPath, `name: "inherited_roles"`, `name: "a1b"`)
			},
			want: "defs/systemviews.txtpb: view 28: system.roles: column 4: the column a1b gives the Go identifier A1b, which the column a_1b also gives",
		},
		{
			name: "a column that gives the identifier of the method of a row",
			edit: edit(systemViewsPath, `name: "inherited_roles"`, `name: "values"`),
			want: "defs/systemviews.txtpb: view 28: system.roles: column 4: the column values gives the Go identifier Values",
		},
		{
			name: "a column of a type that is not in the list of the types",
			edit: edit(systemViewsPath, builtIn, `name: "built_in" type: "BOOLEAN" description: "Whether it is a built-in role"`),
			want: `defs/systemviews.txtpb: view 28: system.roles: column 2: built_in has the type "BOOLEAN", which is not a type of the list defs/sqltypes.txtpb`,
		},
		{
			name: "a column of a type that SQL writes with arguments",
			edit: edit(systemViewsPath, builtIn, `name: "built_in" type: "DECIMAL" description: "Whether it is a built-in role"`),
			want: "defs/systemviews.txtpb: view 28: system.roles: column 2: built_in has the type DECIMAL, which SQL cannot write without arguments",
		},
		{
			name: "an Array with no element",
			edit: edit(systemViewsPath, memberOf, `name: "member_of" type: "Array"`),
			want: "defs/systemviews.txtpb: view 28: system.roles: column 3: member_of is an Array with no element",
		},
		{
			name: "an element that is not in the list of the types",
			edit: edit(systemViewsPath, memberOf, `name: "member_of" type: "Array" element: "TEXT"`),
			want: `defs/systemviews.txtpb: view 28: system.roles: column 3: member_of has the element "TEXT", which is not a type of the list defs/sqltypes.txtpb`,
		},
		{
			name: "an element that an Array cannot hold",
			edit: edit(systemViewsPath, memberOf, `name: "member_of" type: "Array" element: "JSON"`),
			want: "defs/systemviews.txtpb: view 28: system.roles: column 3: member_of has the element JSON, which an Array of a column cannot hold",
		},
		{
			name: "an element that SQL writes with arguments",
			edit: edit(systemViewsPath, memberOf, `name: "member_of" type: "Array" element: "DECIMAL"`),
			want: "defs/systemviews.txtpb: view 28: system.roles: column 3: member_of has the element DECIMAL, which an Array of a column cannot hold",
		},
		{
			name: "an element of a column that is not an Array",
			edit: edit(systemViewsPath, builtIn, `name: "built_in" type: "BOOL" element: "STRING" description: "Whether it is a built-in role"`),
			want: `defs/systemviews.txtpb: view 28: system.roles: column 2: built_in has the element "STRING", but only an Array has an element`,
		},
		{
			name: "a Nullable column of a type that Nullable cannot hold",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, sqlTypesPath, "  index_note: \"multi-valued\"\n  nullable: true\n", "  index_note: \"multi-valued\"\n")
				replace(t, dir, systemViewsPath, memberOf, memberOf+` nullable: true`)
			},
			want: "defs/systemviews.txtpb: view 28: system.roles: column 3: member_of is a Nullable Array, but Nullable cannot hold Array",
		},
		{
			name: "a column with no description",
			edit: edit(systemViewsPath, inherited, `name: "inherited_roles" type: "Array" element: "STRING" description: ""`),
			want: "defs/systemviews.txtpb: view 28: system.roles: column 4: inherited_roles has no description",
		},
		{
			name: "a description with a link",
			edit: edit(systemViewsPath, inherited, `name: "inherited_roles" type: "Array" element: "STRING" description: "Every [role](a.md)"`),
			want: "defs/systemviews.txtpb: view 28: system.roles: column 4: a text of inherited_roles has a Markdown link",
		},
		{
			name: "a column with a retired name",
			edit: edit(systemViewsPath, explain, "retired: \"roles.member_of\"\n"+explain),
			want: "defs/systemviews.txtpb: view 28: system.roles: the column member_of is retired",
		},
		{
			name: "a view that gives an identifier of the Go code",
			edit: edit(systemViewsPath, `name: "roles"`, `name: "table"`),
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
	})
}
