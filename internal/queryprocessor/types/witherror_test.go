package types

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
	err := within(inner, dberr.Sprintf("the element 2"))
	if err.Error() != "the element 2: the value is too large" {
		t.Errorf("within = %q, want the place in front of the message", err)
	}
	if got := dberrtest.Metadata(t, err); !maps.Equal(got, map[string]string{"limit": "computed_value"}) {
		t.Errorf("within has the metadata %v, want limit=computed_value", got)
	}
}

func TestCheckTenantValueNullableUsesNominalIdent(t *testing.T) {
	nom := NominalOf(NominalTarget{ID: 1, Schema: "public", Name: "org", IsTenant: true}, Of(String))
	nullNom, err := NullableOf(nom)
	if err != nil {
		t.Fatal(err)
	}
	err = CheckTenantValue(nullNom, StringValue("bad tenant"))
	if err == nil {
		t.Fatal("CheckTenantValue returned nil for invalid tenant ID")
	}
	want := "a value of the tenant type public.org has a byte at the position 3"
	if got := err.Error(); len(got) < len(want) || got[:len(want)] != want {
		t.Errorf("CheckTenantValue error = %q, want prefix %q", got, want)
	}
}
