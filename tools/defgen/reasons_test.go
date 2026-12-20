package main

import (
	"bytes"
	"os"
	"testing"

	"github.com/osmiadb/osmia/tools/defgen/internal/emitspec"
	"google.golang.org/protobuf/reflect/protoregistry"
)

const (
	reasonsPath       = "defs/reasons.txtpb"
	reasonsSchemaFile = "proto/osmia/defs/v1/reasons.proto"
)

func TestChangeInTheListOfErrors(t *testing.T) {
	t.Parallel()
	dir := generatedTree(t)
	before, err := exportOutputs(os.DirFS(dir), func() (*protoregistry.Files, error) {
		files, _ := schemasOf(t, dir)
		return files, nil
	})
	if err != nil {
		t.Fatalf("exportOutputs before edit: %v", err)
	}
	replace(t, dir, reasonsPath, "retry: RETRY_IF_IDEMPOTENCY_KEY", "retry: RETRY_NEVER")
	after, err := exportOutputs(os.DirFS(dir), func() (*protoregistry.Files, error) {
		files, _ := schemasOf(t, dir)
		return files, nil
	})
	if err != nil {
		t.Fatalf("exportOutputs after retry edit: %v", err)
	}
	if bytes.Equal(before[emitspec.FileName], after[emitspec.FileName]) {
		t.Errorf("%s did not change after a retry change in %s", emitspec.FileName, reasonsPath)
	}

	replace(t, dir, reasonsPath, "code: ABORTED", "code: UNAVAILABLE")
	code, out := check(t, dir)
	want := "defgen: internal/gen/defs/reasons/zz_generated.go differs from a fresh generation\n" +
		"defgen: run \"go run ./tools/defgen\" to regenerate the outputs\n"
	if code != exitFailure || out != want {
		t.Errorf("the check gave the exit code %d:\n%s\nwant:\n%s", code, out, want)
	}
}

func TestRejectsABrokenListOfErrors(t *testing.T) {
	t.Parallel()
	edit := func(name, old, new string) func(t *testing.T, dir string) {
		return func(t *testing.T, dir string) { replace(t, dir, name, old, new) }
	}
	// Each needle is the first one in the file.
	tests := []struct {
		name string
		edit func(t *testing.T, dir string)
		want string
	}{
		{
			name: "an error with no gRPC code",
			edit: edit(reasonsPath, "  code: ABORTED\n", ""),
			want: "defs/reasons.txtpb: error 1: the field code must be a gRPC code other than OK",
		},
		{
			name: "an error with the gRPC code OK",
			edit: edit(reasonsPath, "code: ABORTED", "code: OK"),
			want: "defs/reasons.txtpb: error 1: the field code must be a gRPC code other than OK",
		},
		{
			name: "an error with no retry",
			edit: edit(reasonsPath, "  retry: RETRY_ALWAYS\n", ""),
			want: "defs/reasons.txtpb: error 1: the field retry must be a value of osmia.defs.v1.Retry other than the zero value",
		},
		{
			name: "an error with no situation",
			edit: edit(reasonsPath, `situation: "The server is starting or stopping, or there is no leader"`, `situation: ""`),
			want: "defs/reasons.txtpb: error 2: the field situation is empty",
		},
		{
			name: "an error with a line break in the situation",
			edit: edit(reasonsPath, "The server is starting or stopping", `The server is\nstarting or stopping`),
			want: "defs/reasons.txtpb: error 2: the field situation has a line break, but an item must fit in one row of a table",
		},
		{
			name: "an error with a name that is not valid",
			edit: edit(reasonsPath, `name: "LEADER_UNAVAILABLE"`, `name: "LEADER UNAVAILABLE"`),
			want: `defs/reasons.txtpb: error 2: the name "LEADER UNAVAILABLE" must be letters and digits`,
		},
		{
			name: "a reason with two gRPC codes",
			edit: edit(reasonsPath, `name: "LEADER_UNAVAILABLE"`+"\n  code: UNAVAILABLE", `name: "TX_CONFLICT"`+"\n  code: UNAVAILABLE"),
			want: "defs/reasons.txtpb: error 2: the reason TX_CONFLICT has the gRPC code UNAVAILABLE, but error 1 gives it the gRPC code ABORTED; one reason always has the same gRPC code",
		},
		{
			name: "a reason that is not unique",
			edit: edit(reasonsPath, `name: "ISSUER_KEYS_UNAVAILABLE"`, `name: "LEADER_UNAVAILABLE"`),
			want: "defs/reasons.txtpb: error 3: the reason LEADER_UNAVAILABLE is not unique; error 2 has it",
		},
		{
			name: "two errors with no reason and one gRPC code",
			edit: edit(reasonsPath, "code: PERMISSION_DENIED", "code: CANCELLED"),
			want: "defs/reasons.txtpb: error 37: the gRPC code CANCELLED has two errors with no reason; error 36 is the other",
		},
		{
			name: "a reason that gives an identifier of the Go code",
			edit: edit(reasonsPath, `name: "DIVISION_BY_ZERO"`, `name: "ERROR"`),
			want: "defs/reasons.txtpb: the reason ERROR gives the Go identifier Error, which the Go code of the list also gives",
		},
		{
			name: "a reason that gives the identifier of an error with no reason",
			edit: edit(reasonsPath, `name: "DIVISION_BY_ZERO"`, `name: "INTERNAL"`),
			want: "defs/reasons.txtpb: the error with the gRPC code INTERNAL and no reason gives the Go identifier Internal, which the reason INTERNAL also gives",
		},
		{
			name: "a metadata field with a reason that no error has",
			edit: edit(reasonsPath, `reasons: "JOB_IN_PROGRESS"`, `reasons: "NO_SUCH_REASON"`),
			want: "defs/reasons.txtpb: metadata field 9: the reason NO_SUCH_REASON of jobId is not the reason of an error in the list",
		},
		{
			name: "a metadata field with the same reason twice",
			edit: edit(reasonsPath, `reasons: "JOB_IN_PROGRESS"`, `reasons: "JOB_IN_PROGRESS"`+"\n  reasons: \"JOB_IN_PROGRESS\""),
			want: "defs/reasons.txtpb: metadata field 9: the reason JOB_IN_PROGRESS is in the reasons of jobId twice",
		},
		{
			name: "a metadata field with both reasons and errors in words",
			edit: edit(reasonsPath, `reasons: "JOB_IN_PROGRESS"`, `reasons: "JOB_IN_PROGRESS"`+"\n  errors_with_field: \"Errors of a job\""),
			want: "defs/reasons.txtpb: metadata field 9: the field jobId must have either reasons or errors_with_field, and not both",
		},
		{
			name: "a metadata field with neither reasons nor errors in words",
			edit: edit(reasonsPath, "  reasons: \"JOB_IN_PROGRESS\"\n", ""),
			want: "defs/reasons.txtpb: metadata field 9: the field jobId must have either reasons or errors_with_field, and not both",
		},
		{
			name: "a metadata field with no description",
			edit: edit(reasonsPath, `description: "The ID of the job that holds the slot"`, `description: ""`),
			want: "defs/reasons.txtpb: metadata field 9: the field description of jobId is empty",
		},
		{
			name: "a metadata field with a line break",
			edit: edit(reasonsPath, "The ID of the job", `The ID\nof the job`),
			want: "defs/reasons.txtpb: metadata field 9: a field of jobId has a line break, but an item must fit in one row of a table",
		},
		{
			name: "a metadata field with a name that is not valid",
			edit: edit(reasonsPath, `name: "jobId"`, `name: "job id"`),
			want: `defs/reasons.txtpb: metadata field 9: the name "job id" must be letters and digits`,
		},
		{
			name: "a metadata field with a name that is not unique",
			edit: edit(reasonsPath, `name: "jobId"`, `name: "column"`),
			want: `defs/reasons.txtpb: metadata field 9: the name "column" is not unique; metadata field 6 has it`,
		},
		{
			name: "a metadata field with a value that is not unique",
			edit: edit(reasonsPath, `values: "request"`, `values: "row"`),
			want: `defs/reasons.txtpb: metadata field 8: the value "row" of limit is not unique`,
		},
		{
			name: "a metadata field with a value that cannot be in a code span",
			edit: edit(reasonsPath, `values: "request"`, "values: \"`request`\""),
			want: "defs/reasons.txtpb: metadata field 8: the value \"`request`\" of limit must not be empty, and must have no \"`\" and no line break, because it is in a code span",
		},
		{
			name: "a metadata field that gives the identifier of another field",
			edit: edit(reasonsPath, `name: "sqlOffset"`, `name: "job_id"`),
			want: "defs/reasons.txtpb: the metadata field job_id gives the Go identifier MetadataJobId, which the metadata field jobId also gives",
		},
		{
			name: "a value of Retry with no comment",
			edit: edit(reasonsSchemaFile, "  // Does not retry\n", ""),
			want: "defs/reasons.txtpb: the value osmia.defs.v1.RETRY_NEVER must have a leading comment of one line, because the comment is the text of the table",
		},
		{
			name: "a value of Retry with a comment of two lines",
			edit: edit(reasonsSchemaFile, "  // Does not retry\n", "  // Does not\n  // retry\n"),
			want: "defs/reasons.txtpb: the value osmia.defs.v1.RETRY_NEVER must have a leading comment of one line",
		},
		{
			name: "a schema without a value of Retry that the retry for a gRPC code alone uses",
			edit: edit(reasonsSchemaFile, "RETRY_IF_IDEMPOTENCY_KEY = 2;", "RETRY_IF_KEY = 2;"),
			want: "defs/reasons.txtpb: the retry RETRY_IF_IDEMPOTENCY_KEY for a gRPC code alone is not a value of the enum Retry other than the zero value",
		},
		{
			name: "a schema without the value of Retry for the other gRPC codes",
			edit: edit(reasonsSchemaFile, "RETRY_NEVER = 4;", "RETRY_NO = 4;"),
			want: "defs/reasons.txtpb: the retry RETRY_NEVER for a gRPC code alone is not a value of the enum Retry other than the zero value",
		},
		{
			name: "a schema with no field for the situation",
			edit: edit(reasonsSchemaFile, "string situation = 3;", "string when = 3;"),
			want: "defs/reasons.txtpb: the message osmia.defs.v1.Reason must have the field situation, a string",
		},
		{
			name: "a schema whose gRPC code is not google.rpc.Code",
			edit: edit(reasonsSchemaFile, "google.rpc.Code code = 2;", "Retry code = 2;"),
			want: "defs/reasons.txtpb: the field osmia.defs.v1.Reason.code must be a google.rpc.Code, not a osmia.defs.v1.Retry",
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
