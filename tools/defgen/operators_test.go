package main

import (
	"strings"
	"testing"
)

const (
	operatorsPath       = "defs/operators.txtpb"
	operatorsSchemaFile = "proto/osmia/defs/v1/operators.proto"
)

// Each form of an operator gives a method of the interface of the kernels.
func TestGeneratesAKernelForEachForm(t *testing.T) {
	t.Parallel()
	dir := sourceTree(t)
	want, err := listOutputsOf(t, dir)
	if err != nil {
		t.Fatalf("defgen refused the sources: %v", err)
	}
	src := string(want["internal/gen/defs/operators/zz_generated.go"])
	for _, line := range []string{
		"\t// AddInt64Int64 returns the kernel of INT64 + INT64.\n\tAddInt64Int64(f Form) K\n",
		"\t// MultiplyInt64Interval returns the kernel of INT64 * INTERVAL.\n\tMultiplyInt64Interval(f Form) K\n",
		"\t// NegateInterval returns the kernel of -INTERVAL.\n\tNegateInterval(f Form) K\n",
		"\t// NotBool returns the kernel of NOT BOOL.\n",
		"\tks.k[1] = impl.AddInt64Int64(Form{1})\n",
		"{operator: Subtract, operands: []sqltypes.Type{sqltypes.Date, sqltypes.Date}, result: sqltypes.ResultOf(sqltypes.Int64, false)},",
	} {
		if !strings.Contains(src, line) {
			t.Errorf("the generated Go code does not contain %q", line)
		}
	}
}

// A level that the list moves changes the precedence that the Go code gives
// to each level.
func TestGeneratesThePrecedenceOfTheLevels(t *testing.T) {
	t.Parallel()
	dir := sourceTree(t)
	replace(t, dir, operatorsPath, "levels {\n  name: \"or\"\n  associativity: ASSOCIATIVITY_LEFT\n}\n", "")
	replace(t, dir, operatorsPath, "levels {\n  name: \"postfix\"", "levels {\n  name: \"or\"\n  associativity: ASSOCIATIVITY_LEFT\n}\nlevels {\n  name: \"postfix\"")
	want, err := listOutputsOf(t, dir)
	if err != nil {
		t.Fatalf("defgen refused the sources: %v", err)
	}
	src := string(want["internal/gen/defs/operators/zz_generated.go"])
	for _, line := range []string{
		"func Levels() []Level {\n\treturn []Level{LevelOr, LevelPostfix,",
		"{name: \"or\", associativity: AssociativityLeft, operators: []Operator{Or}},\n",
		"{name: \"less\", syntax: []string{\"<\"}, fixity: FixityInfix, level: LevelComparison, operandRule: sqltypes.ArgRuleOrder},\n",
	} {
		if !strings.Contains(src, line) {
			t.Errorf("the generated Go code does not contain %q", line)
		}
	}
}

func TestRejectsABrokenListOfOperators(t *testing.T) {
	t.Parallel()
	wantRefusals(t, []refusal{
		{
			name: "a name in upper case",
			edit: edit(operatorsPath, `name: "add"`, `name: "Add"`),
			want: `defs/operators.txtpb: operator 1: the name "Add" must be lower case letters and digits`,
		},
		{
			name: "a name that is not unique",
			edit: edit(operatorsPath, `name: "subtract"`, `name: "add"`),
			want: `defs/operators.txtpb: operator 2: the name "add" is not unique`,
		},
		{
			name: "an operator with no syntax",
			edit: edit(operatorsPath, "  syntax: \"+\"\n", ""),
			want: "defs/operators.txtpb: operator 1: add has no syntax",
		},
		{
			name: "a syntax that is not unique",
			edit: edit(operatorsPath, `syntax: "<>"`, `syntax: "!="`),
			want: `defs/operators.txtpb: operator 8: the syntax "!=" of not_equal must not be empty, must have no "` + "`" + `", and must be unique`,
		},
		{
			name: "an operator with no fixity",
			edit: edit(operatorsPath, "  fixity: FIXITY_INFIX\n", ""),
			want: "defs/operators.txtpb: operator 1: add has no fixity",
		},
		{
			name: "a level that is not in the list",
			edit: edit(operatorsPath, `level: "additive"`, `level: "sum"`),
			want: `defs/operators.txtpb: operator 1: the level "sum" of add is not a level of the list`,
		},
		{
			name: "an operator with no group",
			edit: edit(operatorsPath, "  group: OPERATOR_GROUP_ARITHMETIC\n", ""),
			want: "defs/operators.txtpb: operator 1: add has no group",
		},
		{
			name: "a usage with a backtick",
			edit: edit(operatorsPath, `usage: "doc->'k'"`, "usage: \"`doc->'k'`\""),
			want: "the usage \"`doc->'k'`\" of json_get has \"`\"",
		},
		{
			name: "a description with a link",
			edit: edit(operatorsPath, "Three-valued logic", "[Three-valued logic](a.md)"),
			want: "defs/operators.txtpb: operator 17: a text of and has a Markdown link",
		},
		{
			name: "a form of an operator that is not in the list",
			edit: edit(operatorsPath, `operator: "add"`, `operator: "plus"`),
			want: `defs/operators.txtpb: form 1: the operator "plus" is not an operator of the list`,
		},
		{
			name: "a form with no table",
			edit: edit(operatorsPath, "  table: FORM_TABLE_OPERATORS\n", ""),
			want: "defs/operators.txtpb: form 1: a form of add has no table",
		},
		{
			name: "a form of an operator with an operand rule",
			edit: edit(operatorsPath, "  group: OPERATOR_GROUP_ARITHMETIC\n", "  group: OPERATOR_GROUP_ARITHMETIC\n  operand_rule: ARG_RULE_ANY\n"),
			want: "defs/operators.txtpb: form 1: the operator add has forms, so it must have no operand_rule and no result",
		},
		{
			name: "an operand rule that is not a rule",
			edit: edit(operatorsPath, "operand_rule: ARG_RULE_EQUALITY", "operand_rule: 99"),
			want: "defs/operators.txtpb: operator 7: equal: the operand_rule must be a value of osmia.defs.v1.ArgRule other than the zero value",
		},
		{
			name: "a form with another number of operands",
			edit: edit(operatorsPath, "  operator: \"add\"\n  operands: \"INT64\"\n", "  operator: \"add\"\n"),
			want: "defs/operators.txtpb: form 1: a form of add has 1 operands, but a infix operator has 2",
		},
		{
			name: "an operand of a type that is not in the list",
			edit: edit(operatorsPath, `operands: "INT64"`, `operands: "INTEGER"`),
			want: `defs/operators.txtpb: form 1: a form of add: the type "INTEGER" is not a type of the list defs/sqltypes.txtpb`,
		},
		{
			name: "two forms with the same operands",
			edit: edit(operatorsPath, "  operator: \"add\"\n  operands: \"UINT64\"\n  operands: \"UINT64\"\n", "  operator: \"add\"\n  operands: \"INT64\"\n  operands: \"INT64\"\n"),
			want: "defs/operators.txtpb: form 2: add has two forms with the operands INT64 + INT64",
		},
		{
			name: "a form with no result",
			edit: edit(operatorsPath, "  result { type: \"INT64\" }\n  table: FORM_TABLE_OPERATORS\n", "  table: FORM_TABLE_OPERATORS\n"),
			want: "defs/operators.txtpb: form 1: the form INT64 + INT64 has no result",
		},
		{
			name: "a form with a result of a type that has arguments",
			edit: edit(operatorsPath, "  result { type: \"INT64\" }\n  table: FORM_TABLE_OPERATORS\n", "  result { type: \"DECIMAL\" }\n  table: FORM_TABLE_OPERATORS\n"),
			want: "defs/operators.txtpb: form 1: the form INT64 + INT64: the result: the result is the type DECIMAL, which SQL cannot write without arguments",
		},
		{
			name: "a form description with a link",
			edit: edit(operatorsPath, "Returns the difference between the two instants", "Returns the [difference](a.md)"),
			want: "defs/operators.txtpb: form 24: a text of subtract has a Markdown link",
		},
		{
			name: "two forms that give one method",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, operatorsPath, "  name: \"not\"\n  syntax", "  name: \"and_bool\"\n  syntax")
				replace(t, dir, operatorsPath, `operator: "not"`, `operator: "and_bool"`)
			},
			want: "defs/operators.txtpb: the form NOT BOOL gives the method AndBoolBool, which the form BOOL AND BOOL also gives",
		},
		{
			name: "a result of a type that has arguments",
			edit: edit(operatorsPath, `result { type: "JSON" nullable: true }`, `result { type: "Map" }`),
			want: "json_get: the result: the result is the type Map, which SQL cannot write without arguments",
		},
		{
			name: "a group with no operator",
			edit: edit(operatorsSchemaFile, "  OPERATOR_GROUP_ACCESS = 10;\n", "  OPERATOR_GROUP_ACCESS = 10;\n  // Bits\n  OPERATOR_GROUP_BITS = 11;\n"),
			want: "defs/operators.txtpb: the group OPERATOR_GROUP_BITS has no operator",
		},
		{
			name: "an operator of the table of the operators with no types",
			edit: edit(operatorsPath, "  group: OPERATOR_GROUP_EQUALITY\n  operand_rule: ARG_RULE_EQUALITY\n", "  group: OPERATOR_GROUP_EQUALITY\n"),
			want: "defs/operators.txtpb: the operator equal has no forms and no operand_rule, but the table of its group shows the types of its operands",
		},
		{
			name: "an operator of the table of strings with no types",
			edit: func(t *testing.T, dir string) {
				for range 2 {
					replace(t, dir, operatorsPath, `operator: "concat"`, `operator: "add"`)
				}
				replace(t, dir, operatorsPath, "  operands: \"STRING\"\n  operands: \"STRING\"\n  result { type: \"STRING\" }", "  operands: \"STRING\"\n  operands: \"BOOL\"\n  result { type: \"STRING\" }")
			},
			want: "defs/operators.txtpb: the operator concat has no forms and no operand_rule, but the table of its group shows the types of its operands",
		},
		{
			name: "an operator of the table of JSON with no usage",
			edit: edit(operatorsPath, "  usage: \"doc->'k'\"\n", ""),
			want: "defs/operators.txtpb: the operator json_get has no usage or no result, but the table of its group shows them",
		},
		{
			name: "a level with no operator",
			edit: edit(operatorsPath, "\nlevels {", "\nlevels {\n  name: \"exponent\"\n  associativity: ASSOCIATIVITY_RIGHT\n}\nlevels {"),
			want: "defs/operators.txtpb: the level exponent has no operator",
		},
		{
			name: "a level whose name is not unique",
			edit: edit(operatorsPath, "  name: \"unary\"\n  associativity", "  name: \"postfix\"\n  associativity"),
			want: `defs/operators.txtpb: level 2: the name "postfix" is not unique`,
		},
		{
			name: "a level with a name in upper case",
			edit: edit(operatorsPath, "  name: \"or\"\n  associativity", "  name: \"OR\"\n  associativity"),
			want: `defs/operators.txtpb: level 11: the name "OR" must be lower case letters and digits`,
		},
		{
			name: "a level with no associativity",
			edit: edit(operatorsPath, "  name: \"postfix\"\n  associativity: ASSOCIATIVITY_LEFT\n", "  name: \"postfix\"\n"),
			want: "defs/operators.txtpb: level 1: postfix has no associativity",
		},
		{
			name: "a name that gives an identifier of the Go code",
			edit: edit(operatorsPath, `name: "equal"`, `name: "levels"`),
			want: "defs/operators.txtpb: the operator levels gives the Go identifier Levels, which the Go code of the list also gives",
		},
		{
			name: "a name that gives the identifier of a level",
			edit: edit(operatorsPath, `name: "equal"`, `name: "level_or"`),
			want: "defs/operators.txtpb: the level or gives the Go identifier LevelOr, which the operator level_or also gives",
		},
		{
			name: "a retired name",
			edit: edit(operatorsPath, "\noperators {", "\nretired: \"add\"\noperators {"),
			want: `defs/operators.txtpb: item 1 of operators: the name "add" is retired`,
		},
		{
			name: "a result of a form of another message",
			edit: edit(operatorsSchemaFile, "  ResultType result = 3;", "  Level result = 3;"),
			want: "defs/operators.txtpb: the field osmia.defs.v1.OperatorForm.result must be a osmia.defs.v1.ResultType",
		},
		{
			name: "a level with another field",
			edit: edit(operatorsSchemaFile, "  Associativity associativity = 2;\n", "  Associativity associativity = 2;\n  string note = 3;\n"),
			want: "defs/operators.txtpb: the message osmia.defs.v1.Level must have exactly these fields, in this order",
		},
	})
}
