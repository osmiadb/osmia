package access

import (
	"errors"
	"maps"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/dberr/dberrtest"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// The error of the check of the value of a column names the column and the
// table, and keeps the reason and the metadata of the check.
func TestTheErrorOfAColumnKeepsTheMetadataOfTheCheck(t *testing.T) {
	inner := dberr.New(reasons.SizeLimitExceeded, "the value is too large", dberr.Field(reasons.MetadataLimit, "row"))
	err := columnError(inner, Table{TableRef: catalog.TableRef{Def: catalog.NewTable(1), Name: "public.t", NameIdent: identOf("public", "t")}}, catalog.Column{Name: "c", Type: types.Of(types.String)})
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.SizeLimitExceeded || !strings.HasPrefix(err.Error(), "the value of the column c of the table public.t: ") {
		t.Errorf("columnError = %q, want SIZE_LIMIT_EXCEEDED with the column and the table in front", err)
	}
	if got := dberrtest.Metadata(t, err); !maps.Equal(got, map[string]string{"limit": "row"}) {
		t.Errorf("columnError has the metadata %v, want limit=row", got)
	}
}
