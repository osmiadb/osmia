package main

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/tools/defgen/internal/model"
)

const (
	sqlTypesPath       = model.SQLTypesPath
	sqlTypesSchemaFile = "proto/osmia/defs/v1/sqltypes.proto"
)

// edit returns an edit of a tree that replaces old with new in the file
// name. old is the first match in the file.
func edit(name, old, new string) func(t *testing.T, dir string) {
	return func(t *testing.T, dir string) { replace(t, dir, name, old, new) }
}

// refusal is a change to the sources that defgen refuses, and a part of the
// error that it gives.
type refusal struct {
	name string
	edit func(t *testing.T, dir string)
	want string
}

// wantRefusals runs each refusal on a new tree of the sources.
func wantRefusals(t *testing.T, tests []refusal) {
	t.Helper()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dir := sourceTree(t)
			tt.edit(t, dir)
			wantRefused(t, dir, tt.want)
		})
	}
}

func TestGeneratesTheCapabilitiesOfTheTypes(t *testing.T) {
	t.Parallel()
	dir := sourceTree(t)
	replace(t, dir, sqlTypesPath, "  name: \"JSON\"\n  forms: \"JSON\"\n  description: \"A valid JSON document\"\n  equality: true\n", "  name: \"JSON\"\n  forms: \"JSON\"\n  description: \"A valid JSON document\"\n  equality: true\n  order: true\n")
	want, err := listOutputsOf(t, dir)
	if err != nil {
		t.Fatalf("defgen refused the sources: %v", err)
	}
	src := string(want["internal/gen/defs/sqltypes/zz_generated.go"])
	for _, line := range []string{
		`{name: "JSON", equality: true, order: true, key: false, index: false, nullable: true},`,
		"ArgRuleOrder ArgRule = 3\n",
	} {
		if !strings.Contains(src, line) {
			t.Errorf("the generated Go code does not contain %q", line)
		}
	}
}

func TestRejectsABrokenListOfTypes(t *testing.T) {
	t.Parallel()
	wantRefusals(t, []refusal{
		{
			name: "a name that is not a name of SQL",
			edit: edit(sqlTypesPath, `name: "BOOL"`, `name: "BO OL"`),
			want: `defs/sqltypes.txtpb: type 1: the name "BO OL" must be letters and digits`,
		},
		{
			name: "a name that is not unique",
			edit: edit(sqlTypesPath, "name: \"INT64\"\n  forms: \"INT64\"", "name: \"BOOL\"\n  forms: \"BOOL\""),
			want: `defs/sqltypes.txtpb: type 2: the name "BOOL" is not unique`,
		},
		{
			name: "a type with no form",
			edit: edit(sqlTypesPath, "  forms: \"BOOL\"\n", ""),
			want: "defs/sqltypes.txtpb: type 1: the type BOOL has no form",
		},
		{
			name: "a form of another name",
			edit: edit(sqlTypesPath, `forms: "DECIMAL(p, s)"`, `forms: "NUMERIC(p, s)"`),
			want: `defs/sqltypes.txtpb: type 4: the form "NUMERIC(p, s)" of DECIMAL must be DECIMAL, or DECIMAL and its arguments in parentheses`,
		},
		{
			name: "a form that is not unique",
			edit: edit(sqlTypesPath, "  forms: \"BOOL\"\n", "  forms: \"BOOL\"\n  forms: \"BOOL\"\n"),
			want: `defs/sqltypes.txtpb: type 1: the form "BOOL" of BOOL is not unique`,
		},
		{
			name: "a type with no literal",
			edit: edit(sqlTypesPath, "  literals: \"TRUE\"\n", ""),
			want: "defs/sqltypes.txtpb: type 1: the type BOOL has no literal",
		},
		{
			name: "a literal with a backtick",
			edit: edit(sqlTypesPath, `literals: "TRUE"`, "literals: \"`TRUE`\""),
			want: "defs/sqltypes.txtpb: type 1: a form or a literal of BOOL is empty or has \"`\"",
		},
		{
			name: "a type with no description",
			edit: edit(sqlTypesPath, "  description: \"A truth value (`TRUE` / `FALSE`)\"\n", ""),
			want: "defs/sqltypes.txtpb: type 1: the field description of BOOL is empty",
		},
		{
			name: "a note on a capability that the type does not have",
			edit: edit(sqlTypesPath, "  equality_note: \"by the content\"\n", "  equality_note: \"by the content\"\n  order_note: \"none\"\n"),
			want: "defs/sqltypes.txtpb: type 12: JSON has the field order_note, but the type does not have what the note is about",
		},
		{
			name: "a description with a line break",
			edit: edit(sqlTypesPath, `"A valid UTF-8 string"`, `"A valid\nUTF-8 string"`),
			want: "defs/sqltypes.txtpb: type 6: a text of STRING has a line break",
		},
		{
			name: "a description with a link",
			edit: edit(sqlTypesPath, `"A valid UTF-8 string"`, `"A valid [UTF-8](a.md) string"`),
			want: "defs/sqltypes.txtpb: type 6: a text of STRING has a Markdown link",
		},
		{
			name: "a field of Value that does not exist",
			edit: edit(sqlTypesPath, `value_field: "bool_value"`, `value_field: "boolean_value"`),
			want: `defs/sqltypes.txtpb: type 1: the value_field "boolean_value" of BOOL is not a field of a oneof of osmia.v1.Value`,
		},
		{
			name: "a type with neither a field of Value nor a note on the field",
			edit: edit(sqlTypesPath, "  value_field: \"bool_value\"\n", ""),
			want: "defs/sqltypes.txtpb: type 1: the type BOOL has neither a value_field nor a value_note",
		},
		{
			name: "a field of Value that holds two types",
			edit: edit(sqlTypesPath, `value_field: "int64_value"`, `value_field: "bool_value"`),
			want: `defs/sqltypes.txtpb: type 2: the value_field "bool_value" of INT64 is also the value_field of BOOL`,
		},
		{
			name: "a name that gives an identifier of the Go code",
			edit: edit(sqlTypesPath, "name: \"BOOL\"\n  forms: \"BOOL\"", "name: \"Lookup\"\n  forms: \"Lookup\""),
			want: "defs/sqltypes.txtpb: the type Lookup gives the Go identifier Lookup, which the Go code of the list also gives",
		},
		{
			name: "a retired name",
			edit: edit(sqlTypesPath, "\ntypes {", "\nretired: \"BOOL\"\ntypes {"),
			want: `defs/sqltypes.txtpb: item 1 of types: the name "BOOL" is retired`,
		},
		{
			name: "a rule with no comment",
			edit: edit(sqlTypesSchemaFile, "  // every type\n  ARG_RULE_ANY = 1;", "  ARG_RULE_ANY = 1;"),
			want: "the value osmia.defs.v1.ARG_RULE_ANY must have a leading comment whose first line is the text of the tables",
		},
		{
			name: "a rule with a link",
			edit: edit(sqlTypesSchemaFile, "  // every type\n  ARG_RULE_ANY = 1;", "  // every [type](a.md)\n  ARG_RULE_ANY = 1;"),
			want: "the text of the value osmia.defs.v1.ARG_RULE_ANY has a Markdown link",
		},
		{
			name: "a schema without the types of the arguments",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, sqlTypesSchemaFile, "message ArgType {", "message ArgumentType {")
				replace(t, dir, "proto/osmia/defs/v1/functions.proto", "repeated ArgType args", "repeated ArgumentType args")
			},
			want: "the file osmia/defs/v1/sqltypes.proto must have the messages ArgType and ResultType",
		},
		{
			name: "a type and a rule of an argument in two oneofs",
			edit: edit(sqlTypesSchemaFile, "    string type = 1;\n    // A rule that words give, and not one type.\n", "    string type = 1;\n  }\n  oneof of2 {\n    // A rule that words give, and not one type.\n"),
			want: "the fields osmia.defs.v1.ArgType.type and osmia.defs.v1.ArgType.rule must be in one oneof",
		},
		{
			name: "a type with another field",
			edit: edit(sqlTypesSchemaFile, "  string value_note = 14;\n", "  string value_note = 14;\n  string note = 15;\n"),
			want: "defs/sqltypes.txtpb: the message osmia.defs.v1.SqlType must have exactly these fields, in this order",
		},
	})
}
