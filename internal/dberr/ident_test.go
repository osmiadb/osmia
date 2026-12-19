package dberr

import (
	"log/slog"
	"testing"

	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// tableName is a Named for the tests.
type tableName struct{ name string }

func (t tableName) IdentName() string { return t.name }

func TestIdentOfAndQualifiedGiveTheName(t *testing.T) {
	id := Qualified(IdentOf(tableName{"app"}), IdentOf(tableName{"users"}))
	if id.String() != "app.users" {
		t.Errorf("Qualified gives %q, want %q", id.String(), "app.users")
	}
	if v := id.LogValue(); v.Kind() != slog.KindString || v.String() != "app.users" {
		t.Errorf("LogValue gives %v, want the string app.users", v)
	}
	if (Ident{}).String() != "" {
		t.Errorf("the zero Ident is %q, want the empty name", Ident{}.String())
	}
}

func TestProtoIdentFindsOnlyTheNamesOfTheSchemaOfTheAPI(t *testing.T) {
	for _, name := range []string{"osmia.v1.DatabaseService.GetServerInfo", "osmia.v1.GetServerInfoRequest", "osmia.v1.TestService"} {
		id, ok := ProtoIdent(protoreflect.FullName(name))
		if !ok || id.String() != name {
			t.Errorf("ProtoIdent(%q) = %q, %v, want the name", name, id.String(), ok)
		}
	}
	// google.rpc.ErrorInfo is in the registry of the process, but not in the
	// schema of the API.
	for _, name := range []string{"osmia.v1.NoSuchMessage", "google.rpc.ErrorInfo", ""} {
		if id, ok := ProtoIdent(protoreflect.FullName(name)); ok {
			t.Errorf("ProtoIdent(%q) = %q, true, want no identifier", name, id.String())
		}
	}
}

func TestSprintfFormatsTheArguments(t *testing.T) {
	m := Sprintf("table %s has %d rows", IdentOf(tableName{"users"}), 3)
	if m.String() != "table users has 3 rows" {
		t.Errorf("Sprintf gives %q", m.String())
	}
	if v := m.LogValue(); v.Kind() != slog.KindString || v.String() != m.String() {
		t.Errorf("LogValue gives %v, want the string %q", v, m.String())
	}
	if e := NewMsg(reasons.InvalidRequest, m); e.Msg().String() != m.String() {
		t.Errorf("Error.Msg gives %q, want %q", e.Msg().String(), m.String())
	}
}

func TestTypedFieldsGiveTheValueOfTheMetadata(t *testing.T) {
	e := New(reasons.ObjectNotFound, "x",
		FieldIdent(reasons.MetadataObjectName, Qualified(IdentOf(tableName{"app"}), IdentOf(tableName{"users"}))),
		FieldInt(reasons.MetadataStepIndex, -2),
		FieldUint(reasons.MetadataRowIndex, 18446744073709551615),
	)
	for _, c := range []struct {
		f    reasons.MetadataField
		want string
	}{
		{reasons.MetadataObjectName, "app.users"},
		{reasons.MetadataStepIndex, "-2"},
		{reasons.MetadataRowIndex, "18446744073709551615"},
	} {
		if v, ok := e.Value(c.f); !ok || v != c.want {
			t.Errorf("the field %s is %q, %v, want %q", c.f.Name(), v, ok, c.want)
		}
	}
}
