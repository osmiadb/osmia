package main

import (
	"regexp"
	"strings"
	"testing"
)

// Each list of tokens gives the number of its items, the struct Cases that
// exhaustruct makes each literal fill, the table from a token to a value,
// Match, and IdentName, under the names of its package.
func TestGeneratesTheTableOfEachListOfTokens(t *testing.T) {
	t.Parallel()
	want, err := listOutputsOf(t, sourceTree(t))
	if err != nil {
		t.Fatalf("defgen refused the sources: %v", err)
	}
	for _, c := range []struct {
		pkg      string
		lines    []string
		patterns []string
	}{
		{"keys", []string{
			"const Count = 41\n",
			"var _ *[Count + 1]kindEntry = &kindTable\n",
			"func (k Kind) IdentName() string { return kindTable[k.i].name }\n",
			"//exhaustruct:enforce\ntype Cases[V any] struct {\n\tTableRow          V\n",
			"func NewTable[V any](c Cases[V]) Table[V] {\n\treturn Table[V]{v: [Count + 1]V{\n\t\t1:  c.TableRow,\n",
			"func (tb Table[V]) Get(k Kind) V { return tb.v[k.i] }\n",
			"func (k Kind) Match[R any](c Cases[R]) R {\n\tswitch k.i {\n\tcase 1:\n\t\treturn c.TableRow\n",
		}, nil},
		{"sqltypes", []string{
			"const Count = 15\n",
			"func (t Type) IdentName() string { return typeTable[t.i].name }\n",
			"\t\t15: c.Map,\n\t}}\n",
			"\tcase 15:\n\t\treturn c.Map\n\t}\n\tvar zero R\n\treturn zero\n}\n",
		}, nil},
		{"reasons", []string{
			"const Count = 41\n",
			"func All() []Error {",
			"func Parse(reason string) (Error, bool) {",
			"func (e Error) IdentName() string { return errorTable[e.i].name }\n",
		}, []string{
			`\tname: +"TX_CONFLICT",\n\t\treason: +"TX_CONFLICT",\n`,
			`\tname: +"DEADLINE_EXCEEDED",\n\t\treason: +"",\n`,
		}},
		{"operators", []string{
			"func (o Operator) IdentName() string { return operatorTable[o.i].name }\n",
			"func (o Operator) Match[R any](c Cases[R]) R {\n",
		}, nil},
		{"functions", []string{
			"const FunctionCount = 47\n",
			"var _ *[FunctionCount + 1]functionEntry = &functionTable\n",
			"func (f Function) IdentName() string { return functionTable[f.i].name }\n",
			"func NewFunctionTable[V any](c Cases[V]) FunctionTable[V] {\n",
			"func (tb FunctionTable[V]) Get(f Function) V { return tb.v[f.i] }\n",
			"type Table[K any] interface {\n",
		}, nil},
		{"statements", []string{
			"func (k Kind) IdentName() string { return kindTable[k.i].name }\n",
			"func (tb Table[V]) Get(k Kind) V { return tb.v[k.i] }\n",
		}, nil},
		{"systemviews", []string{
			"func (v View) IdentName() string { return viewTable[v.i].name }\n",
			"func (tb Table[V]) Get(v View) V { return tb.v[v.i] }\n",
			"func NewReaders[C, V any](impl Handlers[C, V]) Readers[C, V] {\n",
		}, nil},
	} {
		src := string(want["internal/gen/defs/"+c.pkg+"/zz_generated.go"])
		for _, line := range c.lines {
			if !strings.Contains(src, line) {
				t.Errorf("the generated Go code of %s does not contain %q", c.pkg, line)
			}
		}
		for _, pat := range c.patterns {
			if !regexp.MustCompile(pat).MatchString(src) {
				t.Errorf("the generated Go code of %s does not match %q", c.pkg, pat)
			}
		}
	}
}

func TestRejectsAnItemThatGivesAnIdentifierOfTheTableOfTokens(t *testing.T) {
	t.Parallel()
	wantRefusals(t, []refusal{
		{
			name: "a kind of keys that gives Count",
			edit: edit(keysPath, `name: "index_entry"`, `name: "count"`),
			want: `defs/keys.txtpb: item 2: the name "count" gives the Go identifier Count, which the Go code of the list also gives`,
		},
		{
			name: "a type that gives Cases",
			edit: edit(sqlTypesPath, "name: \"BOOL\"\n  forms: \"BOOL\"", "name: \"Cases\"\n  forms: \"Cases\""),
			want: "defs/sqltypes.txtpb: the type Cases gives the Go identifier Cases, which the Go code of the list also gives",
		},
		{
			name: "a reason that gives Table",
			edit: edit(reasonsPath, `name: "WATERMARK_INVALID"`, `name: "TABLE"`),
			want: "defs/reasons.txtpb: the reason TABLE gives the Go identifier Table, which the Go code of the list also gives",
		},
		{
			name: "an operator that gives NewTable",
			edit: edit(operatorsPath, `name: "equal"`, `name: "new_table"`),
			want: "defs/operators.txtpb: the operator new_table gives the Go identifier NewTable, which the Go code of the list also gives",
		},
		{
			name: "a function that gives FunctionCount",
			edit: edit(functionsPath, `name: "lower"`, `name: "function_count"`),
			want: "defs/functions.txtpb: the function function_count gives the Go identifier FunctionCount, which the Go code of the list also gives",
		},
		{
			name: "a statement that gives Count",
			edit: edit(statementsPath, `name: "PAUSE JOB"`, `name: "COUNT"`),
			want: "defs/statements.txtpb: the statement COUNT gives the Go identifier Count, which the Go code of the list also gives",
		},
		{
			name: "a view that gives Cases",
			edit: edit(systemViewsPath, "views {\n  name: \"roles\"\n", "views {\n  name: \"cases\"\n"),
			want: "defs/systemviews.txtpb: the view system.cases gives the Go identifier Cases, which the Go code of the list also gives",
		},
	})
}
