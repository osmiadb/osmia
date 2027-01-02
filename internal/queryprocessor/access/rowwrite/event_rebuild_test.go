package rowwrite

import (
	"errors"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// rebuiltEvents returns the events of a Stream whose columns are k INT64, d
// Nullable(INT64), and s Nullable(Struct(a INT64, b Nullable(STRING))), and
// the events after DROP COLUMN d, DROP FIELD b of s, and ADD COLUMN x of the
// type typ with the value origin of the events before it, and a DEFAULT.
func rebuiltEvents(t *testing.T, typ types.Type, origin types.Value) (old, def *catalog.EventSchema) {
	t.Helper()
	nullString := typestest.Nullable(types.Of(types.String))
	shape, maxField, err := typestest.Nullable(typestest.Must(types.StructOf([]types.Field{{Name: "a", Type: types.Of(types.Int64)}, {Name: "b", Type: nullString}}))).GiveFieldIDs(0)
	if err != nil {
		t.Fatal(err)
	}
	old = &catalog.EventSchema{
		ColumnSchema: catalog.ColumnSchema{
			MaxColumnID: 3,
			Columns: []catalog.Column{
				{ID: 1, Name: "k", Type: types.Of(types.Int64)},
				{ID: 2, Name: "d", Type: typestest.Nullable(types.Of(types.Int64))},
				{ID: 3, Name: "s", Type: shape, MaxFieldID: maxField},
			},
		},
	}
	e := old.Clone()
	e.Columns = slices.Delete(e.Columns, 1, 2)
	if e.Columns[1].Type, err = e.Columns[1].Type.DropStructField([]string{"b"}); err != nil {
		t.Fatal(err)
	}
	x := catalog.Column{ID: 4, Name: "x", Type: typ, Default: &catalog.Expression{SQL: "'default'"}, HasOriginDefault: true}
	x.OriginDefault = originOf(t, x, origin)
	e.Columns = append(e.Columns, x)
	e.MaxColumnID = 4
	return old, &e
}

// The commit builds an event again with the definition of the events of the
// commit: the event keeps the values of its columns by their IDs, loses
// the value of a dropped column and of a dropped field of a Struct, and has
// the DEFAULT of an added column, which Default gives, in place of the
// value of the events before the column. The other parts of the event stay.
func TestBuilderBuildsAnEventWithTheDefinitionOfTheCommit(t *testing.T) {
	old, def := rebuiltEvents(t, types.Of(types.String), types.StringValue("origin"))
	shape := types.StructValue([]types.Value{types.Int64Value(4), types.StringValue("b")})
	payload, err := codec.EncodeEventColumns(old.Columns, []types.Value{types.Int64Value(3), types.Int64Value(5), shape})
	if err != nil {
		t.Fatal(err)
	}
	e := logentry.StreamEvent{EventID: [16]byte{9}, HasName: true, Name: logentry.NewEventText("n"), Headers: []logentry.StreamHeader{{Name: "h", Value: logentry.NewEventText("v")}}, Payload: logentry.NewEventBytes(payload)}
	var defaults []string
	b := Builder{Default: func(d *catalog.Table, c catalog.Column) (types.Value, error) {
		if d.ID != 7 || len(d.Columns) != len(def.Columns) {
			t.Errorf("Default of the column %s takes the table %d of %d columns, want the events of the Stream 7", c.Name, d.ID, len(d.Columns))
		}
		defaults = append(defaults, c.Name)
		return types.StringValue("at the transaction time"), nil
	}}
	got, err := b.Event(old, catalog.StreamRef{Kind: catalog.KindStream, ID: 7, Events: def, Name: "public.ev"}, e)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(defaults, []string{"x"}) {
		t.Errorf("Default gave the columns %v, want x alone", defaults)
	}
	values := decodeAll(t, def.Columns, got.Payload.Bytes())
	wantShape := types.StructValue([]types.Value{types.Int64Value(4)})
	want := []types.Value{types.Int64Value(3), wantShape, types.StringValue("at the transaction time")}
	for i, v := range values {
		if !types.Identical(v, want[i]) {
			t.Errorf("the column %s of the event built again = %v, want %v", def.Columns[i].Name, v, want[i])
		}
	}
	if err := codec.DecodeEventColumnsInto(old.Columns, nil, got.Payload.Bytes(), make([]types.Value, len(old.Columns))); err == nil {
		t.Error("the event built again still has a field of the dropped column d")
	}
	got.Payload, e.Payload = logentry.EventBytes{}, logentry.EventBytes{}
	if got.EventID != e.EventID || got.Name != e.Name || !slices.Equal(got.Headers, e.Headers) {
		t.Errorf("the event built again is %+v, want the parts of %+v", got, e)
	}
}

// A CHECK constraint of the definition of the commit that the definition
// that built the event does not have fails the build with txn.ErrNewRule:
// the commit evaluates no condition. A constraint that both have does not.
// An event that grows over the limit of an event fails with
// SIZE_LIMIT_EXCEEDED.
func TestBuilderRefusesAnEventThatANewRuleOrTheLimitWouldCheck(t *testing.T) {
	old, def := rebuiltEvents(t, types.Of(types.String), types.StringValue("origin"))
	payload, err := codec.EncodeEventColumns(old.Columns, []types.Value{types.Int64Value(3), types.Null(), types.Null()})
	if err != nil {
		t.Fatal(err)
	}
	s := catalog.StreamRef{Kind: catalog.KindQueue, ID: 7, Events: def, Name: "public.ev"}
	b := Builder{Default: func(*catalog.Table, catalog.Column) (types.Value, error) { return types.StringValue("v"), nil }}
	kept := catalog.Check{ID: 1, Name: "kept", Condition: catalog.Expression{SQL: "k > 0"}}
	old.Checks, def.Checks = []catalog.Check{kept}, []catalog.Check{kept}
	if _, err := b.Event(old, s, logentry.StreamEvent{Payload: logentry.NewEventBytes(payload)}); err != nil {
		t.Errorf("Event with the CHECK constraint that built it: %v", err)
	}
	def.Checks = append(def.Checks, catalog.Check{ID: 2, Name: "x_ok", Condition: catalog.Expression{SQL: "x <> ''"}})
	if _, err := b.Event(old, s, logentry.StreamEvent{Payload: logentry.NewEventBytes(payload)}); !errors.Is(err, txn.ErrNewRule) {
		t.Errorf("Event with a new CHECK constraint = %v, want txn.ErrNewRule", err)
	}
	def.Checks = def.Checks[:1]
	big := Builder{Default: func(*catalog.Table, catalog.Column) (types.Value, error) {
		return types.StringValue(strings.Repeat("x", 1<<20)), nil
	}}
	_, err = big.Event(old, s, logentry.StreamEvent{Payload: logentry.NewEventBytes(payload)})
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.SizeLimitExceeded {
		t.Errorf("Event over the limit of an event = %v, want SIZE_LIMIT_EXCEEDED", err)
	}
}

// The values of an event built again follow NOT NULL and the rules of their
// types, as the values of an EMIT do. An added column that does not allow
// NULL and whose DEFAULT the definition of the commit dropped fails with
// NOT_NULL_VIOLATION, which names the column and the object, and a DEFAULT
// whose value does not fit the type of its column fails with the reason of
// the type.
func TestBuilderChecksTheValuesOfAnEventBuiltAgain(t *testing.T) {
	cases := []struct {
		name   string
		typ    types.Type
		value  types.Value
		reason reasons.Error
	}{
		{"NULL in a column without NULL", types.Of(types.Int64), types.Null(), reasons.NotNullViolation},
		{"a DECIMAL that does not fit its column", decimalOf(3, 0), decOf(t, "12345"), reasons.ValueOutOfRange},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			old, def := rebuiltEvents(t, c.typ, types.Null())
			def.Columns[len(def.Columns)-1].Default = nil
			payload, err := codec.EncodeEventColumns(old.Columns, []types.Value{types.Int64Value(3), types.Null(), types.Null()})
			if err != nil {
				t.Fatal(err)
			}
			b := Builder{Default: func(*catalog.Table, catalog.Column) (types.Value, error) { return c.value, nil }}
			_, err = b.Event(old, catalog.StreamRef{Kind: catalog.KindQueue, ID: 7, Events: def, Name: "public.ev", NameIdent: identOf("public", "ev")}, logentry.StreamEvent{Payload: logentry.NewEventBytes(payload)})
			e, ok := errors.AsType[*dberr.Error](err)
			if !ok || e.Reason() != c.reason {
				t.Fatalf("Event = %v, want %s", err, c.reason.Reason())
			}
			if c.reason != reasons.NotNullViolation {
				return
			}
			md := errMetadata(t, e)
			if md[reasons.MetadataObjectType.Name()] != catalog.ObjectQueue || md[reasons.MetadataObjectName.Name()] != "public.ev" || md[reasons.MetadataColumn.Name()] != "x" {
				t.Errorf("the metadata of NOT_NULL_VIOLATION = %v, want the column x of the QUEUE public.ev", md)
			}
		})
	}
}

func TestBuilderEventLogRebuildsWithoutStreamRef(t *testing.T) {
	oldSchema, defSchema := rebuiltEvents(t, types.Of(types.String), types.StringValue("origin"))
	oldEv := &catalog.Event{ID: 7, Columns: oldSchema.Columns, MaxColumnID: oldSchema.MaxColumnID, Checks: oldSchema.Checks}
	defEv := &catalog.Event{ID: 7, Columns: defSchema.Columns, MaxColumnID: defSchema.MaxColumnID, Checks: defSchema.Checks}
	payload, err := codec.EncodeEventColumns(oldEv.Columns, []types.Value{types.Int64Value(3), types.Null(), types.Null()})
	if err != nil {
		t.Fatal(err)
	}
	ref := catalog.EventRef{ID: 7, Def: defEv, Name: "public.ev", NameIdent: identOf("public", "ev")}
	b := Builder{Default: func(*catalog.Table, catalog.Column) (types.Value, error) { return types.StringValue("v"), nil }}

	got, err := b.EventLog(oldEv, ref, logentry.StreamEvent{Headers: []logentry.StreamHeader{{Name: "x-trace", Value: logentry.NewEventText("1")}}, Payload: logentry.NewEventBytes(payload)})
	if err != nil {
		t.Fatalf("EventLog valid: %v", err)
	}
	vals := decodeAll(t, defEv.Columns, got.Payload.Bytes())
	if vals[0].AsInt64() != 3 || vals[2].AsString() != "v" {
		t.Fatalf("EventLog values = %v, want [3 NULL v]", vals)
	}

	// Rejects non-[a-z0-9_-] header key with INVALID_VALUE via codec.CheckHeaders.
	_, err = b.EventLog(oldEv, ref, logentry.StreamEvent{Headers: []logentry.StreamHeader{{Name: "X-Trace.ID", Value: logentry.NewEventText("1")}}, Payload: logentry.NewEventBytes(payload)})
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.InvalidValue {
		t.Fatalf("EventLog invalid header key = %v, want INVALID_VALUE", err)
	}

	// Rejects new CHECK constraint with txn.ErrNewRule.
	defWithCheck := defEv.Clone()
	defWithCheck.Checks = append(defWithCheck.Checks, catalog.Check{ID: 1, Name: "x_ok", Condition: catalog.Expression{SQL: "x <> ''"}})
	refCheck := ref
	refCheck.Def = defWithCheck
	if _, err := b.EventLog(oldEv, refCheck, logentry.StreamEvent{Payload: logentry.NewEventBytes(payload)}); !errors.Is(err, txn.ErrNewRule) {
		t.Fatalf("EventLog new CHECK = %v, want txn.ErrNewRule", err)
	}

	// Attributes NOT_NULL_VIOLATION to objectType EVENT.
	defNoDef := defEv.Clone()
	defNoDef.Columns = slices.Clone(defNoDef.Columns)
	defNoDef.Columns[len(defNoDef.Columns)-1].Default = nil
	refNoDef := ref
	refNoDef.Def = defNoDef
	nullB := Builder{Default: func(*catalog.Table, catalog.Column) (types.Value, error) { return types.Null(), nil }}
	_, err = nullB.EventLog(oldEv, refNoDef, logentry.StreamEvent{Payload: logentry.NewEventBytes(payload)})
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() != reasons.NotNullViolation {
		t.Fatalf("EventLog NULL without default = %v, want NOT_NULL_VIOLATION", err)
	}
	md := errMetadata(t, e)
	if md[reasons.MetadataObjectType.Name()] != catalog.ObjectEvent || md[reasons.MetadataObjectName.Name()] != "public.ev" || md[reasons.MetadataColumn.Name()] != "x" {
		t.Errorf("EventLog NOT_NULL_VIOLATION metadata = %v, want EVENT public.ev x", md)
	}
}
