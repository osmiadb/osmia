package main

import (
	"strings"
	"testing"
)

const (
	functionsPath       = "defs/functions.txtpb"
	functionsSchemaFile = "proto/osmia/defs/v1/functions.proto"
)

// The Go code of the functions has a method of an interface for each
// signature of each function of a kind, and calls it for the signature.
func TestGeneratesAKernelForEachSignature(t *testing.T) {
	t.Parallel()
	dir := sourceTree(t)
	replace(t, dir, functionsPath, "    signatures {\n      args { type: \"BYTES\" }\n      result { type: \"INT64\" }\n    }\n",
		"    signatures {\n      args { type: \"BYTES\" }\n      result { type: \"INT64\" }\n    }\n    signatures {\n      args { type: \"UUID\" }\n      result { type: \"INT64\" }\n    }\n")
	want, err := listOutputsOf(t, dir)
	if err != nil {
		t.Fatalf("defgen refused the sources: %v", err)
	}
	src := string(want["internal/gen/defs/functions/zz_generated.go"])
	for _, line := range []string{
		"\t// ByteLengthUuid returns the kernel of byte_length(UUID).\n\tByteLengthUuid(s Signature) K\n",
		"\tks.k[5] = impl.ByteLengthString(Signature{5})\n\tks.k[6] = impl.ByteLengthBytes(Signature{6})\n\tks.k[7] = impl.ByteLengthUuid(Signature{7})\n",
		"{form: Form{5}, args: []sqltypes.Arg{sqltypes.ArgOf(sqltypes.Uuid)}, result: sqltypes.ResultOf(sqltypes.Int64, false), hasResult: true},",
		// A function with one signature gives its own name. The signature of
		// * gives "Star", and a rule gives its name.
		"\t// Lower returns the kernel of lower(STRING).\n\tLower(s Signature) K\n",
		"\t// CountStar returns the kernel of count(*).\n\tCountStar(s Signature) K\n\t// CountAny returns the kernel of count(any).\n\tCountAny(s Signature) K\n",
	} {
		if !strings.Contains(src, line) {
			t.Errorf("the generated Go code does not contain %q", line)
		}
	}
}

func TestRejectsABrokenListOfFunctions(t *testing.T) {
	t.Parallel()
	// A function before the first one of the list, with no form.
	const formless = "\nfunctions {\n  name: \"nothing\"\n  kind: FUNCTION_KIND_SCALAR\n  group: FUNCTION_GROUP_STRING\n  dependence: DEPENDENCE_ARGUMENTS\n}\nfunctions {\n  name: \"lower\""
	wantRefusals(t, []refusal{
		{
			name: "a name in upper case",
			edit: edit(functionsPath, `name: "lower"`, `name: "Lower"`),
			want: `defs/functions.txtpb: function 2: the name "Lower" must be lower case letters and digits`,
		},
		{
			name: "a name that is not unique",
			edit: edit(functionsPath, `name: "upper"`, `name: "lower"`),
			want: `defs/functions.txtpb: function 3: the name "lower" is not unique`,
		},
		{
			name: "a function with no kind",
			edit: edit(functionsPath, "  kind: FUNCTION_KIND_SCALAR\n", ""),
			want: "defs/functions.txtpb: function 1: non_null has no kind",
		},
		{
			name: "a function with no dependence",
			edit: edit(functionsPath, "  dependence: DEPENDENCE_ARGUMENTS\n", ""),
			want: "defs/functions.txtpb: function 1: non_null has no dependence",
		},
		{
			name: "a scalar function with no group",
			edit: edit(functionsPath, "  group: FUNCTION_GROUP_STRING\n", ""),
			want: "defs/functions.txtpb: function 2: lower is a scalar function, so it must have a group",
		},
		{
			name: "an aggregate function with a group",
			edit: edit(functionsPath, "  kind: FUNCTION_KIND_AGGREGATE\n", "  kind: FUNCTION_KIND_AGGREGATE\n  group: FUNCTION_GROUP_NUMERIC\n"),
			want: "count is not a scalar function, so it must have no group",
		},
		{
			name: "a function with no form",
			edit: edit(functionsPath, "\nfunctions {\n  name: \"lower\"", formless),
			want: "defs/functions.txtpb: function 2: nothing has no form",
		},
		{
			name: "a scalar function with *",
			edit: edit(functionsPath, "    params { name: \"s\" }\n", "    star: true\n"),
			want: "defs/functions.txtpb: function 2: lower: form 1: only an aggregate function takes * and DISTINCT",
		},
		{
			name: "a scalar function with DISTINCT",
			edit: edit(functionsPath, "    params { name: \"s\" }\n", "    params { name: \"s\" }\n    distinct: true\n"),
			want: "defs/functions.txtpb: function 2: lower: form 1: only an aggregate function takes * and DISTINCT",
		},
		{
			name: "an aggregate function with no result over no rows",
			edit: edit(functionsPath, "    empty: EMPTY_RESULT_ZERO\n", ""),
			want: "count: form 1: an aggregate function must have the field empty",
		},
		{
			name: "a scalar function with a result over no rows",
			edit: edit(functionsPath, "    params { name: \"s\" }\n", "    params { name: \"s\" }\n    empty: EMPTY_RESULT_NULL\n"),
			want: "defs/functions.txtpb: function 2: lower: form 1: only an aggregate function has the field empty",
		},
		{
			name: "a form with no description",
			edit: edit(functionsPath, "    description: \"Converts each character to lower case by the simple case mapping of Unicode. Uses no special rule of a language\"\n", ""),
			want: "defs/functions.txtpb: function 2: lower: form 1: the field description is empty",
		},
		{
			name: "a description with a link",
			edit: edit(functionsPath, "Uses no special rule of a language", "Uses the [data](a.md)"),
			want: "defs/functions.txtpb: function 2: lower: form 1: a text of lower has a Markdown link",
		},
		{
			name: "a parameter whose name has a comma",
			edit: edit(functionsPath, `params { name: "s" }`, `params { name: "s, t" }`),
			want: `defs/functions.txtpb: function 2: lower: form 1: the name "s, t" of parameter 1 must not be empty`,
		},
		{
			name: "a parameter whose name is not unique",
			edit: edit(functionsPath, `params { name: "start" }`, `params { name: "s" }`),
			want: `substring: form 1: the name "s" of parameter 2 is not unique`,
		},
		{
			name: "a parameter that is optional and repeats",
			edit: edit(functionsPath, `params { name: "chars" optional: true }`, `params { name: "chars" optional: true variadic: true }`),
			want: "trim: form 1: parameter chars is optional and repeats",
		},
		{
			name: "a parameter after an optional parameter",
			edit: edit(functionsPath, "    params { name: \"s\" }\n    params { name: \"start\" }", "    params { name: \"s\" optional: true }\n    params { name: \"start\" }"),
			want: "substring: form 1: parameter start comes after a parameter that is optional or repeats",
		},
		{
			name: "two optional parameters",
			edit: edit(functionsPath, `params { name: "start" }`, `params { name: "start" optional: true }`),
			want: "substring: form 1: the form has 2 optional parameters; it can have one",
		},
		{
			name: "a parameter that repeats and one that is optional",
			edit: edit(functionsPath, "    params { name: \"s\" }\n    params { name: \"chars\" optional: true }", "    params { name: \"s\" variadic: true }\n    params { name: \"chars\" optional: true }"),
			want: "trim: form 1: the form has a parameter that is optional and one that repeats",
		},
		{
			name: "a form with * and a parameter",
			edit: edit(functionsPath, "    star: true\n", "    star: true\n    params { name: \"x\" }\n"),
			want: "count: form 1: a form with * has no parameter",
		},
		{
			name: "a form with no signature",
			edit: edit(functionsPath, "    signatures {\n      result { type: \"TIMESTAMP\" }\n    }\n", ""),
			want: "now: form 1: the form has no signature",
		},
		{
			name: "a signature with another number of arguments",
			edit: edit(functionsPath, "      args { type: \"STRING\" }\n", "      args { type: \"STRING\" }\n      args { type: \"STRING\" }\n"),
			want: "lower: form 1: signature 1: the signature has 2 arguments, but the form has 1 parameters",
		},
		{
			name: "an argument of a type that is not in the list",
			edit: edit(functionsPath, `args { type: "STRING" }`, `args { type: "TEXT" }`),
			want: `lower: form 1: signature 1: argument 1: the type "TEXT" is not a type of the list defs/sqltypes.txtpb`,
		},
		{
			name: "an argument with no type and no rule",
			edit: edit(functionsPath, `args { type: "STRING" }`, `args { form: "STRING" }`),
			want: "lower: form 1: signature 1: argument 1: a type of an argument has neither a type nor a rule",
		},
		{
			name: "an argument with the zero rule",
			edit: edit(functionsPath, `args { type: "STRING" }`, `args { rule: ARG_RULE_UNSPECIFIED }`),
			want: "lower: form 1: signature 1: argument 1: the rule must be a value of osmia.defs.v1.ArgRule other than the zero value",
		},
		{
			name: "a rule with a form",
			edit: edit(functionsPath, `args { rule: ARG_RULE_INTEGER_LITERAL }`, `args { rule: ARG_RULE_INTEGER_LITERAL form: "INT64(1)" }`),
			want: `round: form 1: signature 1: argument 2: the rule ARG_RULE_INTEGER_LITERAL has the form "INT64(1)", but only a type of the list has a form`,
		},
		{
			name: "a form of another type",
			edit: edit(functionsPath, `form: "DECIMAL(p, s0)"`, `form: "NUMERIC(p, s0)"`),
			want: `round: form 1: signature 1: argument 1: the form "NUMERIC(p, s0)" of the type DECIMAL must be DECIMAL and its arguments in parentheses`,
		},
		{
			name: "a table function with a result",
			edit: edit(functionsPath, "      args { type: \"Array\" }\n    }\n    description: \"Turns", "      args { type: \"Array\" }\n      result { type: \"INT64\" }\n    }\n    description: \"Turns"),
			want: "unnest: form 1: signature 1: a table function has no result type",
		},
		{
			name: "a scalar function with no result",
			edit: edit(functionsPath, "      args { type: \"STRING\" }\n      result { type: \"STRING\" }\n", "      args { type: \"STRING\" }\n"),
			want: "lower: form 1: signature 1: the signature has no result",
		},
		{
			name: "a result of a type that has arguments",
			edit: edit(functionsPath, `result { type: "INT64" }`, `result { type: "DECIMAL" }`),
			want: "char_length: form 1: signature 1: the result: the result is the type DECIMAL, which SQL cannot write without arguments",
		},
		{
			name: "a Nullable result of a type that Nullable cannot hold",
			edit: edit(sqlTypesPath, "  nullable: true\n  literals: \"'hello'\"", "  literals: \"'hello'\""),
			want: "json_value: form 1: signature 1: the result: the result is a Nullable STRING, but Nullable cannot hold STRING",
		},
		{
			name: "a result with no type and no rule",
			edit: edit(functionsPath, `result { type: "STRING" }`, `result { nullable: true }`),
			want: "lower: form 1: signature 1: the result: a type of a result has neither a type nor a rule",
		},
		{
			name: "a result with the zero rule",
			edit: edit(functionsPath, `result { type: "STRING" }`, `result { rule: RESULT_RULE_UNSPECIFIED }`),
			want: "lower: form 1: signature 1: the result: the rule must be a value of osmia.defs.v1.ResultRule other than the zero value",
		},
		{
			name: "two signatures that take the same types",
			edit: edit(functionsPath, `args { type: "BYTES" }`, `args { type: "STRING" }`),
			want: "byte_length: signatures 1 and 2 take the same types",
		},
		{
			name: "a name that gives an identifier of the Go code",
			edit: edit(functionsPath, `name: "lower"`, `name: "lookup"`),
			want: "defs/functions.txtpb: the function lookup gives the Go identifier Lookup, which the Go code of the list also gives",
		},
		{
			name: "two signatures that give one method",
			edit: edit(functionsPath, `name: "lower"`, `name: "byte_length_string"`),
			want: "defs/functions.txtpb: a signature of byte_length gives the method ByteLengthString, which a signature of byte_length_string also gives",
		},
		{
			name: "a name that gives the identifier of a kind",
			edit: edit(functionsPath, `name: "lower"`, `name: "kind_scalar"`),
			want: "the function kind_scalar gives the Go identifier KindScalar, which the value FUNCTION_KIND_SCALAR also gives",
		},
		{
			name: "a retired name",
			edit: edit(functionsPath, "\nfunctions {", "\nretired: \"lower\"\nfunctions {"),
			want: `defs/functions.txtpb: item 2 of functions: the name "lower" is retired`,
		},
		{
			name: "a kind that defgen does not know",
			edit: edit(functionsSchemaFile, "  FUNCTION_KIND_TABLE = 3;\n", "  FUNCTION_KIND_TABLE = 3;\n  // One value for each row of a window.\n  FUNCTION_KIND_WINDOW = 4;\n"),
			want: "defs/functions.txtpb: the kind FUNCTION_KIND_WINDOW is not one that defgen knows",
		},
		{
			name: "arguments of another message",
			edit: edit(functionsSchemaFile, "  repeated ArgType args = 1;", "  repeated Param args = 1;"),
			want: "defs/functions.txtpb: the field osmia.defs.v1.Signature.args must be a osmia.defs.v1.ArgType",
		},
		{
			name: "a function with another field",
			edit: edit(functionsSchemaFile, "  repeated Form forms = 5;\n", "  repeated Form forms = 5;\n  string note = 6;\n"),
			want: "defs/functions.txtpb: the message osmia.defs.v1.Function must have exactly these fields, in this order",
		},
	})
}
