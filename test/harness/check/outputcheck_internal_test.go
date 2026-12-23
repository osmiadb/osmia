package check

import (
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// EL-1 finds a value of the load in the message and in the metadata of a
// RowError of a result, and nothing in a RowError without one.
func TestCheckOutputLeaksReportsARowError(t *testing.T) {
	ops := func(re history.RowError) []history.Op {
		return []history.Op{{ID: 4, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK, Response: &history.Response{Results: []history.StepResult{{ChangedCount: 1}, {RowErrors: []history.RowError{{RowIndex: 0, Reason: "CHECK_VIOLATION", Message: "the row breaks c"}, re}}}}}}
	}
	clean := history.RowError{RowIndex: 3, Reason: "UNIQUE_VIOLATION", Message: "the row breaks the UNIQUE constraint u", Metadata: map[string]string{"constraint": "u"}}
	if vs := CheckOutputLeaks(ops(clean), nil, nil); len(vs) > 0 {
		t.Fatalf("a RowError without a value of the load reported %v, want none", vs)
	}
	for _, re := range []history.RowError{
		{RowIndex: 3, Reason: "UNIQUE_VIOLATION", Message: "the name " + workload.MarkerEventName + "-7 is taken"},
		{RowIndex: 3, Reason: "UNIQUE_VIOLATION", Message: "m", Metadata: map[string]string{"constraint": "u", "objectName": workload.MarkerReceipt + "x"}},
	} {
		vs := CheckOutputLeaks(ops(re), nil, nil)
		if len(vs) != 1 || vs[0].Invariant != "EL-1" || !strings.Contains(vs[0].Message, "input row 3 of the statement 1 of operation 4") {
			t.Errorf("a RowError %+v reported %v, want 1 EL-1 violation on the input row 3 of the statement 1 of operation 4", re, vs)
		}
	}
}

func TestCheckOutputLeaksScansResultCellsAndColumnsForStaticToken(t *testing.T) {
	tok := "osmia_tok_SECRET123"
	tokHex := hex.EncodeToString([]byte(tok))
	ops := []history.Op{{
		ID:      7,
		Request: &history.Request{Body: history.QueryRequest{}},
		Outcome: history.OK,
		Response: &history.Response{Results: []history.StepResult{{
			Columns: []history.Column{{Name: "col_" + tok}},
			Rows:    [][]history.Value{{{String: &tok}, {Bytes: &tokHex}}},
		}}},
	}}
	vs := CheckOutputLeaks(ops, nil, nil)
	if len(vs) != 3 {
		t.Fatalf("got %d violations %v, want 3 (column, string cell, hex bytes cell)", len(vs), vs)
	}
	for _, v := range vs {
		if v.Invariant != "EL-1" {
			t.Errorf("invariant = %q, want EL-1", v.Invariant)
		}
	}
}

func TestCheckTokenLeaksAllSurfaces(t *testing.T) {
	tok := []byte("prefix osmia_tok_LEAK suffix")
	clean := []byte("no secrets here")
	if vs := CheckTokenLeaks(TokenLeakSurfaces{
		Logs:     []LogLine{{Event: "audit", Text: "clean"}},
		History:  []NamedBytes{{Name: "h", Data: clean}},
		Consumes: []NamedBytes{{Name: "cn", Data: clean}},
		Commits:  []NamedBytes{{Name: "cm", Data: clean}},
	}); len(vs) != 0 {
		t.Fatalf("clean surfaces reported %v, want none", vs)
	}
	vs := CheckTokenLeaks(TokenLeakSurfaces{
		Logs:     []LogLine{{Event: "audit", Text: string(tok)}},
		History:  []NamedBytes{{Name: "h", Data: tok}},
		Consumes: []NamedBytes{{Name: "cn", Data: tok}},
		Commits:  []NamedBytes{{Name: "cm", Data: tok}},
	})
	if len(vs) != 4 {
		t.Fatalf("got %d violations %v, want 4 (one per surface)", len(vs), vs)
	}
}

func TestScanDirForTokenLeaksChunkBoundaryAndExclusion(t *testing.T) {
	dir := t.TempDir()
	// Place osmia_tok_ across the 32 KiB chunk boundary.
	data := make([]byte, 32*1024-4)
	data = append(data, []byte("osmia_tok_SPLIT")...)
	if err := os.WriteFile(filepath.Join(dir, "wal.seg"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "admin-token"), []byte("osmia_tok_ADMIN"), 0o600); err != nil {
		t.Fatal(err)
	}
	vs, err := ScanDirForTokenLeaks(dir, "admin-token")
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) != 1 || vs[0].Invariant != "EL-1" || !strings.Contains(vs[0].Message, "wal.seg") {
		t.Fatalf("ScanDirForTokenLeaks = %v, want 1 EL-1 violation for wal.seg only", vs)
	}
}

func TestOutputLeaksRawJWTCanaryAndNonAuditSubject(t *testing.T) {
	// Custom header ordering that does not start with JWTHeaderCanary still triggers on raw JWT match.
	customJWT := "eyJraWQiOiJrMSIsImFsZyI6IkVTMjU2In0.eyJzdWIiOiJzZWNyZXQifQ.sigbytes"
	canaryJWT := JWTHeaderCanary + "JFUzI1NiJ9.eyJzdWIiOiJhIn0.sig"
	subject := "alice-subject-canary-9876"
	watch := SecretWatch{RawJWTs: []string{customJWT}, Subjects: []string{subject}}

	auditLine := LogLine{Event: "audit", Text: `{"level":"info","category":"audit","event":"audit","subject":"` + subject + `"}`}
	nonAuditSub := LogLine{Event: "query", Text: `{"level":"error","category":"runtime","event":"query","msg":"` + subject + `"}`}
	noCategorySub := LogLine{Event: "query", Text: `{"level":"info","event":"query","msg":"` + subject + `"}`}
	// Even if Event says "audit", a JSON line whose category != "audit" must be flagged!
	badCategorySub := LogLine{Event: "audit", Text: `{"level":"info","category":"auth","event":"audit","subject":"` + subject + `"}`}
	rawJWTLog := LogLine{Event: "auth", Text: `{"level":"error","msg":"bad token ` + customJWT + `"}`}
	canaryLog := LogLine{Event: "auth", Text: `{"level":"error","msg":"hdr ` + canaryJWT + `"}`}

	ops := []history.Op{{
		ID: 1,
		Request: &history.Request{
			JWTCredential: history.JWTCredential{Subject: opt.Some(subject)},
			Body:          history.QueryRequest{},
		},
		Outcome: history.OK,
		Response: &history.Response{Results: []history.StepResult{{
			Rows: [][]history.Value{{{String: new("ok")}}},
		}}},
	}}

	if vs := CheckOutputLeaksWithSecrets(ops, nil, []LogLine{auditLine}, watch); len(vs) != 0 {
		t.Fatalf("clean audit line reported %v, want none", vs)
	}
	for _, tc := range []struct {
		name string
		line LogLine
		want string
	}{
		{"non-audit category subject", nonAuditSub, "JWT subject"},
		{"missing category subject", noCategorySub, "JWT subject"},
		{"mismatched json category subject", badCategorySub, "JWT subject"},
		{"raw JWT in log", rawJWTLog, "raw JWT"},
		{"canary JWS header in log", canaryLog, "JWS header canary"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vs := CheckOutputLeaksWithSecrets(ops, nil, []LogLine{tc.line}, watch)
			if len(vs) != 1 || vs[0].Invariant != "EL-1" || !strings.Contains(vs[0].Message, tc.want) {
				t.Fatalf("got %+v, want 1 EL-1 containing %q", vs, tc.want)
			}
			if strings.Contains(vs[0].Message, subject) || strings.Contains(vs[0].Message, customJWT) {
				t.Fatalf("violation message leaked secret/subject: %q", vs[0].Message)
			}
		})
	}

	// Verify subject collected from history.Request alone (even with empty watch) flags non-audit log.
	if vs := CheckOutputLeaks(ops, nil, []LogLine{nonAuditSub}); len(vs) != 1 || vs[0].Invariant != "EL-1" {
		t.Fatalf("CheckOutputLeaks missed request subject in non-audit log: %+v", vs)
	}

	// Verify result cell, TokenLeakSurfaces, and disk chunk boundary scan catch raw JWT and canary.
	cellOps := []history.Op{{
		ID:      2,
		Request: &history.Request{Body: history.QueryRequest{}},
		Outcome: history.OK,
		Response: &history.Response{Results: []history.StepResult{{
			Rows: [][]history.Value{{{String: &customJWT}, {String: &canaryJWT}}},
		}}},
	}}
	if vs := CheckOutputLeaksWithSecrets(cellOps, nil, nil, watch); len(vs) != 2 {
		t.Fatalf("result cell scan got %+v, want 2 EL-1 violations", vs)
	}
	if vs := CheckTokenLeaksWithSecrets(TokenLeakSurfaces{
		Logs:     []LogLine{auditLine, nonAuditSub},
		History:  []NamedBytes{{Name: "h", Data: []byte(customJWT)}},
		Consumes: []NamedBytes{{Name: "c", Data: []byte(canaryJWT)}},
		Commits:  []NamedBytes{{Name: "cm", Data: []byte(customJWT)}},
	}, watch); len(vs) != 4 {
		t.Fatalf("CheckTokenLeaksWithSecrets got %+v, want 4 EL-1 violations", vs)
	}

	dir := t.TempDir()
	split := make([]byte, 32*1024-5)
	split = append(split, []byte(customJWT)...)
	if err := os.WriteFile(filepath.Join(dir, "wal.bin"), split, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "canary.bin"), []byte("x"+canaryJWT), 0o600); err != nil {
		t.Fatal(err)
	}
	dvs, err := ScanDirForTokenLeaksWithSecrets(dir, watch)
	if err != nil {
		t.Fatal(err)
	}
	if len(dvs) != 2 {
		t.Fatalf("ScanDirForTokenLeaksWithSecrets got %+v, want 2 EL-1 violations", dvs)
	}
}

func TestOutputLeaksJSONEscapedSubjectsAndRejectsNonJSONAuditExemption(t *testing.T) {
	quoteSub := `alice"quote-sub`
	slashSub := `corp\bob-sub`
	watch := SecretWatch{Subjects: []string{quoteSub, slashSub}}

	cleanAuditQuote := LogLine{Event: "audit", Text: `{"level":"info","category":"audit","event":"audit","subject":"alice\"quote-sub"}`}
	cleanAuditSlash := LogLine{Event: "audit", Text: `{"level":"info","category":"audit","event":"audit","subject":"corp\\bob-sub"}`}
	if vs := CheckOutputLeaksWithSecrets(nil, nil, []LogLine{cleanAuditQuote, cleanAuditSlash}, watch); len(vs) != 0 {
		t.Fatalf("clean audit lines with escaped subjects reported %+v, want none", vs)
	}

	cases := []struct {
		name string
		line LogLine
	}{
		{"escaped quote in non-audit string value", LogLine{Event: "query", Text: `{"level":"error","category":"runtime","msg":"failed for alice\"quote-sub"}`}},
		{"escaped backslash in nested slice", LogLine{Event: "query", Text: `{"level":"error","category":"runtime","items":["ok","corp\\bob-sub"]}`}},
		{"escaped backslash in json key", LogLine{Event: "query", Text: `{"level":"error","category":"runtime","corp\\bob-sub":1}`}},
		{"non-JSON line claiming event audit", LogLine{Event: "audit", Text: `plain non-json log containing ` + quoteSub}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			vs := CheckOutputLeaksWithSecrets(nil, nil, []LogLine{tc.line}, watch)
			if len(vs) != 1 || vs[0].Invariant != "EL-1" || !strings.Contains(vs[0].Message, "JWT subject") {
				t.Fatalf("got %+v, want 1 EL-1 violation for JWT subject", vs)
			}
			if strings.Contains(vs[0].Message, quoteSub) || strings.Contains(vs[0].Message, slashSub) {
				t.Fatalf("violation message leaked subject: %q", vs[0].Message)
			}
		})
	}
}
