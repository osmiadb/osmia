package main

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/tools/defgen/internal/model"
)

const statementsPath = model.StatementsPath

// A statement that the list adds gives a field of Cases, an entry of the
// table, and a case of Match.
func TestGeneratesACaseForEachStatement(t *testing.T) {
	t.Parallel()
	dir := sourceTree(t)
	replace(t, dir, statementsPath, "statements {\n  name: \"BEGIN\"", "statements {\n  name: \"KILL SESSION\"\n  class: \"control\"\n  result {}\n}\nstatements {\n  name: \"BEGIN\"")
	want, err := listOutputsOf(t, dir)
	if err != nil {
		t.Fatalf("defgen refused the sources: %v", err)
	}
	src := string(want["internal/gen/defs/statements/zz_generated.go"])
	for _, line := range []string{
		"const Count = 72\n",
		"\tKillSession            V\n\tBegin                  V\n",
		"\t\t68: c.KillSession,\n\t\t69: c.Begin,\n",
		"\tcase 68:\n\t\treturn c.KillSession\n\tcase 69:\n\t\treturn c.Begin\n",
		"= Kind{68} // KILL SESSION\n",
		"\t{name: \"KILL SESSION\", class: Class{9}, hasMatchedCount: false, hasChangedCount: false, hasControlCount: false},\n",
		"\t{name: \"INSERT\", class: Class{2}, hasMatchedCount: true, hasChangedCount: true, hasControlCount: false},\n",
		"\t{name: \"SELECT\", class: Class{1}, hasMatchedCount: true, hasChangedCount: false, hasControlCount: false},\n",
		"\t{name: \"EMIT\", class: Class{3}, hasMatchedCount: false, hasChangedCount: true, hasControlCount: false},\n",
		"\t{name: \"DROP OUTBOX\", class: Class{9}, hasMatchedCount: false, hasChangedCount: false, hasControlCount: true},\n",
		"\t{name: \"PURGE TENANT\", class: Class{4}, hasMatchedCount: false, hasChangedCount: false, hasControlCount: false},\n",
		"\t{title: \"Query\", rpcs: []Rpc{RpcQuery, RpcExecuteTx, RpcTransaction}, tenantID: true, explain: true},",
		"\t{title: \"Transaction control\", rpcs: []Rpc{}, tenantID: false, explain: false},",
	} {
		if !strings.Contains(src, line) {
			t.Errorf("the generated Go code does not contain %q", line)
		}
	}
}

func TestRejectsABrokenListOfStatements(t *testing.T) {
	t.Parallel()
	wantRefusals(t, []refusal{
		{
			name: "a class whose name is in upper case",
			edit: edit(statementsPath, `name: "ddl"`, `name: "Ddl"`),
			want: `defs/statements.txtpb: class 5: the name "Ddl" must be lower case letters and digits`,
		},
		{
			name: "a class whose name is not unique",
			edit: edit(statementsPath, `name: "auth"`, `name: "ddl"`),
			want: `defs/statements.txtpb: class 6: the name "ddl" is not unique`,
		},
		{
			name: "a class with no title",
			edit: edit(statementsPath, "  title: \"DDL\"\n", ""),
			want: "defs/statements.txtpb: class 5: ddl has no title",
		},
		{
			name: "a title with a link",
			edit: edit(statementsPath, `title: "DDL"`, `title: "[DDL](a.md)"`),
			want: "defs/statements.txtpb: class 5: a text of ddl has a Markdown link",
		},
		{
			name: "an RPC with the zero value",
			edit: edit(statementsPath, "  rpcs: RPC_CONTROL\n", "  rpcs: RPC_UNSPECIFIED\n"),
			want: "defs/statements.txtpb: class 9: control: RPC 1 is not set, or has the zero value of the enum osmia.defs.v1.Rpc",
		},
		{
			name: "an RPC that is not unique",
			edit: edit(statementsPath, "  rpcs: RPC_CONTROL\n", "  rpcs: RPC_CONTROL\n  rpcs: RPC_CONTROL\n"),
			want: "defs/statements.txtpb: class 9: control: the RPC RPC_CONTROL is not unique",
		},
		{
			name: "a class with no statement",
			edit: edit(statementsPath, "classes {\n  name: \"tx_control\"", "classes {\n  name: \"other\"\n  title: \"Other\"\n}\nclasses {\n  name: \"tx_control\""),
			want: "defs/statements.txtpb: the class other has no statement",
		},
		{
			name: "a statement whose name is in lower case",
			edit: edit(statementsPath, `name: "PAUSE JOB"`, `name: "pause job"`),
			want: `defs/statements.txtpb: statement 54: the name "pause job" must be keywords in upper case`,
		},
		{
			name: "a statement whose name has two spaces",
			edit: edit(statementsPath, `name: "PAUSE JOB"`, `name: "PAUSE  JOB"`),
			want: `defs/statements.txtpb: statement 54: the name "PAUSE  JOB" must be keywords in upper case`,
		},
		{
			name: "a statement whose name is not unique",
			edit: edit(statementsPath, `name: "RESUME JOB"`, `name: "PAUSE JOB"`),
			want: `defs/statements.txtpb: statement 55: the name "PAUSE JOB" is not unique`,
		},
		{
			name: "a statement of a class that is not in the list",
			edit: edit(statementsPath, "  name: \"PAUSE JOB\"\n  class: \"job_control\"", "  name: \"PAUSE JOB\"\n  class: \"jobs\""),
			want: `defs/statements.txtpb: statement 54: PAUSE JOB has the class "jobs", which is not a class of the list`,
		},
		{
			name: "a statement with no result",
			edit: edit(statementsPath, "  name: \"PAUSE JOB\"\n  class: \"job_control\"\n  result {}\n", "  name: \"PAUSE JOB\"\n  class: \"job_control\"\n"),
			want: `defs/statements.txtpb: statement 54: PAUSE JOB has no result; give what it returns, or "result {}"`,
		},
		{
			name: "a matched_count with a link",
			edit: edit(statementsPath, `matched_count: "The number of the rows that it removed"`, `matched_count: "The [rows](a.md) that it removed"`),
			want: "defs/statements.txtpb: statement 5: a text of DELETE has a Markdown link",
		},
		{
			name: "control_count on a statement that is not control",
			edit: edit(statementsPath, "  name: \"PAUSE JOB\"\n  class: \"job_control\"\n  result {}\n", "  name: \"PAUSE JOB\"\n  class: \"job_control\"\n  result {\n    control_count: \"Items\"\n  }\n"),
			want: "defs/statements.txtpb: statement 54: PAUSE JOB has control_count, which only statements of the class control can have",
		},
		{
			name: "matched_count on a statement class that does not return StepResult",
			edit: edit(statementsPath, "  name: \"PAUSE JOB\"\n  class: \"job_control\"\n  result {}\n", "  name: \"PAUSE JOB\"\n  class: \"job_control\"\n  result {\n    matched_count: \"Items\"\n  }\n"),
			want: "defs/statements.txtpb: statement 54: PAUSE JOB has matched_count or changed_count, which only statements of classes that return StepResult can have",
		},
		{
			name: "a statement that gives an identifier of the Go code",
			edit: edit(statementsPath, `name: "PAUSE JOB"`, `name: "TABLE"`),
			want: "defs/statements.txtpb: the statement TABLE gives the Go identifier Table, which the Go code of the list also gives",
		},
		{
			name: "two statements that give one Go identifier",
			edit: edit(statementsPath, `name: "PAUSE JOB"`, `name: "DELETE FROM DEAD LETTERS"`),
			want: "defs/statements.txtpb: the statement DELETE FROM DEAD LETTERS gives the Go identifier DeleteFromDeadLetters, which the statement DELETE FROM dead_letters() also gives",
		},
	})
}
