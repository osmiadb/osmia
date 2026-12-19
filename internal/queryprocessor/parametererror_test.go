package queryprocessor

import (
	"errors"
	"maps"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/dberr/dberrtest"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// The error of the value of a parameter puts the name of the parameter in
// front of the message, and keeps the reason and the metadata of the error.
func TestTheErrorOfAParameterKeepsTheMetadata(t *testing.T) {
	inner := dberr.New(reasons.SizeLimitExceeded, "the value is too large", dberr.Field(reasons.MetadataLimit, "request"))
	body, perr := types.ParseName("parameter", "body")
	if perr != nil {
		t.Fatal(perr)
	}
	err := withinParameter(inner, dberr.IdentOf(body))
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.SizeLimitExceeded || err.Error() != "the parameter $body: the value is too large" {
		t.Errorf("withinParameter = %q, want SIZE_LIMIT_EXCEEDED with the parameter $body in front", err)
	}
	if got := dberrtest.Metadata(t, err); !maps.Equal(got, map[string]string{"limit": "request"}) {
		t.Errorf("withinParameter has the metadata %v, want limit=request", got)
	}
}
