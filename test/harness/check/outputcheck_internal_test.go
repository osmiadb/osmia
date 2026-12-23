package check

import (
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"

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
		WireFrames:    []NamedBytes{{Name: "w", Data: clean}},
		ErrorMetadata: []NamedBytes{{Name: "m", Data: clean}},
		Logs:          []LogLine{{Event: "audit", Text: "clean"}},
		SystemViews:   []NamedBytes{{Name: "sv", Data: clean}},
		HistoryFiles:  []NamedBytes{{Name: "h", Data: clean}},
		IdemRecords:   []NamedBytes{{Name: "r", Data: clean}},
		WALFiles:      []NamedBytes{{Name: "wal", Data: clean}},
		DiskFiles:     []NamedBytes{{Name: "d", Data: clean}},
	}); len(vs) != 0 {
		t.Fatalf("clean surfaces reported %v, want none", vs)
	}
	vs := CheckTokenLeaks(TokenLeakSurfaces{
		WireFrames:    []NamedBytes{{Name: "w", Data: tok}},
		ErrorMetadata: []NamedBytes{{Name: "m", Data: tok}},
		Logs:          []LogLine{{Event: "audit", Text: string(tok)}},
		SystemViews:   []NamedBytes{{Name: "sv", Data: tok}},
		HistoryFiles:  []NamedBytes{{Name: "h", Data: tok}},
		IdemRecords:   []NamedBytes{{Name: "r", Data: tok}},
		WALFiles:      []NamedBytes{{Name: "wal", Data: tok}},
		DiskFiles:     []NamedBytes{{Name: "d", Data: tok}},
	})
	if len(vs) != 8 {
		t.Fatalf("got %d violations %v, want 8 (one per surface)", len(vs), vs)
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
