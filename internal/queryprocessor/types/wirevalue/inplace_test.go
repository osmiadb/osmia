package wirevalue

import (
	"maps"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/dberr/dberrtest"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// The error of a part of a value puts the part in front of the message,
// and keeps the metadata of the error.
func TestThePlaceOfAnErrorKeepsItsMetadata(t *testing.T) {
	inner := dberr.New(reasons.SizeLimitExceeded, "the value is too large", dberr.Field(reasons.MetadataLimit, "computed_value"))
	err := inPlace(inner, dberr.Sprintf("the element 2"))
	if err.Error() != "the element 2: the value is too large" {
		t.Errorf("inPlace = %q, want the place in front of the message", err)
	}
	if got := dberrtest.Metadata(t, err); !maps.Equal(got, map[string]string{"limit": "computed_value"}) {
		t.Errorf("inPlace has the metadata %v, want limit=computed_value", got)
	}
}
