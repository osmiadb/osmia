package main

import (
	"bytes"
	"os"
	"testing"

	"github.com/osmiadb/osmia/internal/version"
	"github.com/osmiadb/osmia/tools/defgen/internal/emitspec"
)

const (
	reasonsPath       = "defs/reasons.txtpb"
	reasonsSchemaFile = "proto/osmia/defs/v1/reasons.proto"
)

func TestChangeInTheListOfErrors(t *testing.T) {
	t.Parallel()
	dir := generatedTree(t)
	files, _ := schemasOf(t, dir)
	_, before, err := emitBundle(os.DirFS(dir), files, version.String())
	if err != nil {
		t.Fatalf("emitBundle before edit: %v", err)
	}
	replace(t, dir, reasonsPath, "retry: RETRY_IF_IDEMPOTENCY_KEY", "retry: RETRY_NEVER")
	files, _ = schemasOf(t, dir)
	_, after, err := emitBundle(os.DirFS(dir), files, version.String())
	if err != nil {
		t.Fatalf("emitBundle after retry edit: %v", err)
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
			name: "an error with RETRY_SAFE_OR_IDEMPOTENT",
			edit: edit(reasonsPath, "  retry: RETRY_ALWAYS\n", "  retry: RETRY_SAFE_OR_IDEMPOTENT\n"),
			want: "defs/reasons.txtpb: error 1: the field retry must be RETRY_ALWAYS, RETRY_IF_IDEMPOTENCY_KEY, RETRY_WITH_NEW_TOKEN, or RETRY_NEVER, not RETRY_SAFE_OR_IDEMPOTENT",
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
			want: "defs/reasons.txtpb: error 38: the gRPC code CANCELLED has two errors with no reason; error 37 is the other",
		},
		{
			name: "a reason that gives an identifier of the Go code",
			edit: edit(reasonsPath, `name: "WATERMARK_INVALID"`, `name: "ERROR"`),
			want: "defs/reasons.txtpb: the reason ERROR gives the Go identifier Error, which the Go code of the list also gives",
		},
		{
			name: "a reason that gives an identifier of the fallback API",
			edit: edit(reasonsPath, `name: "WATERMARK_INVALID"`, `name: "CODE_FALLBACK"`),
			want: "defs/reasons.txtpb: the reason CODE_FALLBACK gives the Go identifier CodeFallback, which the Go code of the list also gives",
		},
		{
			name: "a reason that gives the CodeFallbacks identifier of the fallback API",
			edit: edit(reasonsPath, `name: "WATERMARK_INVALID"`, `name: "CODE_FALLBACKS"`),
			want: "defs/reasons.txtpb: the reason CODE_FALLBACKS gives the Go identifier CodeFallbacks, which the Go code of the list also gives",
		},
		{
			name: "a reason that gives the OtherCodeFallback identifier of the fallback API",
			edit: edit(reasonsPath, `name: "WATERMARK_INVALID"`, `name: "OTHER_CODE_FALLBACK"`),
			want: "defs/reasons.txtpb: the reason OTHER_CODE_FALLBACK gives the Go identifier OtherCodeFallback, which the Go code of the list also gives",
		},
		{
			name: "a reason that gives the identifier of an error with no reason",
			edit: edit(reasonsPath, `name: "WATERMARK_INVALID"`, `name: "INTERNAL"`),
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
			name: "a missing other_code_fallback",
			edit: edit(reasonsPath, "other_code_fallback: RETRY_NEVER\n", ""),
			want: "defs/reasons.txtpb: the field other_code_fallback must be a value of osmia.defs.v1.Retry other than the zero value",
		},
		{
			name: "other_code_fallback with RETRY_WITH_NEW_TOKEN",
			edit: edit(reasonsPath, "other_code_fallback: RETRY_NEVER", "other_code_fallback: RETRY_WITH_NEW_TOKEN"),
			want: "defs/reasons.txtpb: the field other_code_fallback must be RETRY_ALWAYS, RETRY_SAFE_OR_IDEMPOTENT, RETRY_IF_IDEMPOTENCY_KEY, or RETRY_NEVER, not RETRY_WITH_NEW_TOKEN",
		},
		{
			name: "empty code_fallbacks",
			edit: edit(reasonsPath, "code_fallbacks {\n  code: ABORTED\n  retry: RETRY_ALWAYS\n}\ncode_fallbacks {\n  code: UNAVAILABLE\n  retry: RETRY_SAFE_OR_IDEMPOTENT\n}\ncode_fallbacks {\n  code: UNKNOWN\n  retry: RETRY_IF_IDEMPOTENCY_KEY\n}\ncode_fallbacks {\n  code: DEADLINE_EXCEEDED\n  retry: RETRY_IF_IDEMPOTENCY_KEY\n}\n", ""),
			want: "defs/reasons.txtpb: the field code_fallbacks is empty",
		},
		{
			name: "a code fallback with the gRPC code OK",
			edit: edit(reasonsPath, "code_fallbacks {\n  code: ABORTED\n", "code_fallbacks {\n  code: OK\n"),
			want: "defs/reasons.txtpb: code fallback 1: the field code must be a gRPC code other than OK",
		},
		{
			name: "a code fallback with an undefined gRPC code",
			edit: edit(reasonsPath, "code_fallbacks {\n  code: ABORTED\n", "code_fallbacks {\n  code: 99\n"),
			want: "defs/reasons.txtpb: code fallback 1: the field code must be a gRPC code other than OK",
		},
		{
			name: "a code fallback with a duplicate gRPC code",
			edit: edit(reasonsPath, "code_fallbacks {\n  code: UNKNOWN\n", "code_fallbacks {\n  code: ABORTED\n"),
			want: "defs/reasons.txtpb: code fallback 3: the gRPC code ABORTED is not unique; code fallback 1 has it",
		},
		{
			name: "a code fallback with no retry",
			edit: edit(reasonsPath, "code_fallbacks {\n  code: ABORTED\n  retry: RETRY_ALWAYS\n}", "code_fallbacks {\n  code: ABORTED\n}"),
			want: "defs/reasons.txtpb: code fallback 1: the field retry must be a value of osmia.defs.v1.Retry other than the zero value",
		},
		{
			name: "a code fallback with RETRY_WITH_NEW_TOKEN",
			edit: edit(reasonsPath, "code_fallbacks {\n  code: UNAVAILABLE\n  retry: RETRY_SAFE_OR_IDEMPOTENT\n}", "code_fallbacks {\n  code: UNAVAILABLE\n  retry: RETRY_WITH_NEW_TOKEN\n}"),
			want: "defs/reasons.txtpb: code fallback 2: the field retry must be RETRY_ALWAYS, RETRY_SAFE_OR_IDEMPOTENT, RETRY_IF_IDEMPOTENCY_KEY, or RETRY_NEVER, not RETRY_WITH_NEW_TOKEN",
		},
		{
			name: "a schema with no field for code_fallbacks",
			edit: edit(reasonsSchemaFile, "repeated CodeFallback code_fallbacks = 4;", "repeated CodeFallback fallbacks = 4;"),
			want: "defs/reasons.txtpb: the message osmia.defs.v1.ReasonList must have the field code_fallbacks, a repeated message",
		},
		{
			name: "a schema with no field for other_code_fallback",
			edit: edit(reasonsSchemaFile, "Retry other_code_fallback = 5;", "Retry fallback_other = 5;"),
			want: "defs/reasons.txtpb: the message osmia.defs.v1.ReasonList must have the field other_code_fallback, a enum",
		},
		{
			name: "a schema whose code fallback code is not google.rpc.Code",
			edit: edit(reasonsSchemaFile, "message CodeFallback {\n  // The gRPC code. It must not be OK, and must be unique in code_fallbacks.\n  google.rpc.Code code = 1;", "message CodeFallback {\n  // The gRPC code. It must not be OK, and must be unique in code_fallbacks.\n  Retry code = 1;"),
			want: "defs/reasons.txtpb: the field osmia.defs.v1.CodeFallback.code must be a google.rpc.Code, not a osmia.defs.v1.Retry",
		},
		{
			name: "a schema whose code fallback retry is not osmia.defs.v1.Retry",
			edit: edit(reasonsSchemaFile, "message CodeFallback {\n  // The gRPC code. It must not be OK, and must be unique in code_fallbacks.\n  google.rpc.Code code = 1;\n  // When the official SDK sends the request again.\n  Retry retry = 2;", "message CodeFallback {\n  // The gRPC code. It must not be OK, and must be unique in code_fallbacks.\n  google.rpc.Code code = 1;\n  // When the official SDK sends the request again.\n  google.rpc.Code retry = 2;"),
			want: "defs/reasons.txtpb: the field osmia.defs.v1.CodeFallback.retry must be a osmia.defs.v1.Retry, not a google.rpc.Code",
		},
		{
			name: "a schema whose other_code_fallback is not osmia.defs.v1.Retry",
			edit: edit(reasonsSchemaFile, "Retry other_code_fallback = 5;", "google.rpc.Code other_code_fallback = 5;"),
			want: "defs/reasons.txtpb: the field osmia.defs.v1.ReasonList.other_code_fallback must be a osmia.defs.v1.Retry, not a google.rpc.Code",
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
