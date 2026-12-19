package syntax

import (
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// wireMetadata returns the code and the metadata that the server sends for
// the error.
func wireMetadata(t *testing.T, e *dberr.Error) (connect.Code, string, map[string]string) {
	t.Helper()
	ce := e.Wire("trace")
	if len(ce.Details()) != 1 {
		t.Fatalf("the error has %d details, want 1", len(ce.Details()))
	}
	m, err := connectproto.UnmarshalErrorDetail(ce.Details()[0])
	if err != nil {
		t.Fatal(err)
	}
	info := m.(*errdetails.ErrorInfo)
	return ce.Code(), info.GetReason(), info.GetMetadata()
}

func TestDBErrorHasTheOffset(t *testing.T) {
	_, err := Parse("SELECT 'secret' FROM")
	if err == nil {
		t.Fatal("Parse succeeded")
	}
	code, reason, md := wireMetadata(t, err.DBError(dberr.Field(reasons.MetadataStepIndex, "2")))
	if code != connect.CodeInvalidArgument || reason != "SQL_SYNTAX" || md["sqlOffset"] != "20" || md["stepIndex"] != "2" || len(md) != 2 {
		t.Errorf("the error is %v %s with %v, want INVALID_ARGUMENT SQL_SYNTAX with sqlOffset 20 and stepIndex 2", code, reason, md)
	}
	if err.Error() != "expected the name of a table, found the end of the statement" {
		t.Errorf("the message is %q", err.Error())
	}
}

func TestDBErrorWithoutOffset(t *testing.T) {
	e := &Error{reason: reasons.InvalidValue, offset: -1, message: dberr.Sprintf("m")}
	if _, ok := e.Offset(); ok {
		t.Error("Offset says that the error has a position")
	}
	code, reason, md := wireMetadata(t, e.DBError())
	if code != connect.CodeInvalidArgument || reason != "INVALID_VALUE" || len(md) != 0 {
		t.Errorf("the error is %v %s with %v, want INVALID_ARGUMENT INVALID_VALUE with no metadata", code, reason, md)
	}
}

// TestMessagesHoldNoText checks that an error names the kind of a token and
// not its text, because the text can be a data value.
func TestMessagesHoldNoText(t *testing.T) {
	for _, sql := range []string{
		"SELECT 'secret_value' 'x'",
		"SELECT secret_value secret_value",
		"SELECT 123456789 123456789",
		`SELECT "secret_value" "secret_value"`,
		"SELECT X'5ec7e7' X'5ec7e7'",
		"CREATE TABLE t (a secret_value(1))",
		"secret_value",
	} {
		_, err := Parse(sql)
		if err == nil {
			t.Errorf("Parse(%q) succeeded", sql)
			continue
		}
		for _, text := range []string{"secret", "123456789", "5ec7e7"} {
			if strings.Contains(err.Error(), text) {
				t.Errorf("Parse(%q) fails with %q, which holds text of the statement", sql, err.Error())
			}
		}
	}
}

func TestParsePercentTokenMessage(t *testing.T) {
	for _, sql := range []string{"%", "INSERT INTO t %"} {
		_, err := Parse(sql)
		if err == nil {
			t.Fatalf("Parse(%q) succeeded, want SQL_SYNTAX", sql)
		}
		if !strings.Contains(err.Error(), "found '%'") {
			t.Errorf("Parse(%q) = %q, want substring \"found '%%'\"", sql, err.Error())
		}
	}
}
