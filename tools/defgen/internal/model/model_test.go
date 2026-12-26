package model

import (
	"bytes"
	"os"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func TestMain(m *testing.M) {
	os.Exit(leakcheck.Run(m))
}

func TestParamName(t *testing.T) {
	tests := []struct{ field, want string }{
		{"node_id", "nodeID"},
		{"disk_free_bytes", "diskFreeBytes"},
		{"type", "type_"},
		{"error", "error_"},
		{"string", "string_"},
		{"r", "r_"},
		{"dberr", "dberr_"},
		{"msg_strings", "msgStrings_"},
	}
	for _, tt := range tests {
		if got := ParamName(tt.field); got != tt.want {
			t.Errorf("ParamName(%q) = %q, want %q", tt.field, got, tt.want)
		}
	}
}

func TestParseInterval(t *testing.T) {
	cases := []struct {
		in   string
		want time.Duration
	}{
		{"14 days", 14 * 24 * time.Hour},
		{"1 day", 24 * time.Hour},
		{"30 minutes", 30 * time.Minute},
		{"1 day 2 hours 30 seconds", 26*time.Hour + 30*time.Second},
		{"1.5 seconds", 1500 * time.Millisecond},
		{"-1 hour -30 minutes", -90 * time.Minute},
		{"2 milliseconds 3 microseconds", 2003 * time.Microsecond},
	}
	for _, c := range cases {
		got, err := ParseInterval(c.in)
		if err != nil || got != c.want {
			t.Errorf("ParseInterval(%q) = %v, %v; want %v", c.in, got, err, c.want)
		}
	}
	for in, want := range map[string]string{
		"":                             "an interval is terms",
		"14":                           "an interval is terms",
		"14  days":                     "an interval is terms",
		"1.5 microseconds":             "finer than a microsecond",
		"1 Day":                        "is not a decimal number and one of the units",
		"x days":                       "is not a decimal number and one of the units",
		"99999999999999999999 s":       "is not a decimal number and one of the units",
		"99999999999999999999 seconds": "value out of range",
	} {
		if _, err := ParseInterval(in); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("ParseInterval(%q) error = %v, want %q", in, err, want)
		}
	}
}

func TestParsePeers(t *testing.T) {
	if err := ParsePeers("n1=10.0.0.11:7601,n2=10.0.0.12:7601"); err != nil {
		t.Error(err)
	}
	for in, want := range map[string]string{
		"=10.0.0.11:7601": `the peer "=10.0.0.11:7601" is not`,
		"n1=10.0.0.11":    `the peer "n1=10.0.0.11": `,
	} {
		if err := ParsePeers(in); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("ParsePeers(%q) error = %v, want %q", in, err, want)
		}
	}
}

func TestParseURL(t *testing.T) {
	if err := ParseURL("s3://bucket/path"); err != nil {
		t.Error(err)
	}
	if err := ParseURL("://x"); err == nil {
		t.Error("ParseURL accepts a URL that does not parse")
	}
}

func TestTagEnd(t *testing.T) {
	tests := []struct{ tag, want []byte }{
		{[]byte{0x00}, []byte{0x01}},
		{[]byte{0x01, 0x02}, []byte{0x01, 0x03}},
		{[]byte{0x01, 0xff}, []byte{0x02}},
		{[]byte{0x01, 0xff, 0xff}, []byte{0x02}},
		{[]byte{0xfe}, []byte{0xff}},
		{[]byte{0xff}, nil},
		{[]byte{0xff, 0xff}, nil},
	}
	for _, tt := range tests {
		tag := bytes.Clone(tt.tag)
		if got := TagEnd(tag); !bytes.Equal(got, tt.want) || (got == nil) != (tt.want == nil) {
			t.Errorf("TagEnd(%x) = %x, want %x", tt.tag, got, tt.want)
		}
		if !bytes.Equal(tag, tt.tag) {
			t.Errorf("TagEnd(%x) changed its argument to %x", tt.tag, tag)
		}
	}
}

func TestLoadEmptyDefs(t *testing.T) {
	b, err := Load(fstest.MapFS{}, nil)
	if err != nil {
		t.Fatalf("Load empty fs: %v", err)
	}
	if len(b.Docs()) != 0 || len(b.Generic()) != 0 || b.HasSchemas() {
		t.Errorf("unexpected non-empty bundle: docs=%d generic=%d hasSchemas=%v", len(b.Docs()), len(b.Generic()), b.HasSchemas())
	}
	b.RangeFilesByPackage("osmia.v1", func(_ protoreflect.FileDescriptor) bool {
		t.Error("RangeFilesByPackage called callback on bundle with no schemas")
		return false
	})
}

func TestRetrySubsetsAreDisjointWhereRequired(t *testing.T) {
	cases := []struct {
		name     string
		wantErr  bool
		wantFall bool
	}{
		{"RETRY_UNSPECIFIED", false, false},
		{"RETRY_ALWAYS", true, true},
		{"RETRY_IF_IDEMPOTENCY_KEY", true, true},
		{"RETRY_WITH_NEW_TOKEN", true, false},
		{"RETRY_NEVER", true, true},
		{"RETRY_SAFE_OR_IDEMPOTENT", false, true},
	}
	for _, tc := range cases {
		if got := isErrorRetry(tc.name); got != tc.wantErr {
			t.Errorf("isErrorRetry(%q) = %v, want %v", tc.name, got, tc.wantErr)
		}
		if got := isFallbackRetry(tc.name); got != tc.wantFall {
			t.Errorf("isFallbackRetry(%q) = %v, want %v", tc.name, got, tc.wantFall)
		}
	}
}

func TestTokenTableNamesAreCopies(t *testing.T) {
	def := DefaultTokenNames()
	if def.Count() != "Count" || def.NewTable() != "NewTable" || def.Table() != "Table" {
		t.Errorf("unexpected DefaultTokenNames: %+v", def)
	}
	res := def.Reserved()
	res[0] = "Mutated"
	if got := DefaultTokenNames().Reserved()[0]; got != "Count" {
		t.Errorf("mutating DefaultTokenNames().Reserved() changed result to %q", got)
	}
	fn := FunctionTokenNames()
	if fn.Count() != "FunctionCount" || fn.NewTable() != "NewFunctionTable" || fn.Table() != "FunctionTable" {
		t.Errorf("unexpected FunctionTokenNames: %+v", fn)
	}
}

func TestLoadMissingFilesWithDefs(t *testing.T) {
	fsys := fstest.MapFS{
		"defs/sample.txtpb": &fstest.MapFile{Data: []byte("")},
	}
	if _, err := Load(fsys, nil); err == nil || !strings.Contains(err.Error(), "missing compiled protobuf schemas") {
		t.Errorf("Load with nil files: err = %v, want missing compiled protobuf schemas", err)
	}
}
