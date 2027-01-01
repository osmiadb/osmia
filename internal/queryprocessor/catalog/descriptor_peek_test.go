package catalog

import (
	"fmt"
	"math"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

func TestPeekDescriptorFieldNumbersMatchProto(t *testing.T) {
	desc := (&internalv1.Descriptor{}).ProtoReflect().Descriptor()
	oneof := desc.Oneofs().ByName("kind")
	if oneof == nil {
		t.Fatal("Descriptor has no oneof named kind")
	}
	wantKinds := map[protoreflect.Name]ObjectKind{
		"namespace":    KindNamespace,
		"table":        KindTable,
		"stream":       KindStream,
		"consumer":     KindConsumer,
		"nominal_type": KindType,
		"queue":        KindQueue,
		"schedule":     KindSchedule,
		"event":        KindEvent,
	}
	fields := oneof.Fields()
	if fields.Len() != len(wantKinds) {
		t.Fatalf("Descriptor oneof kind has %d fields, want %d", fields.Len(), len(wantKinds))
	}
	for i := range fields.Len() {
		fd := fields.Get(i)
		wantKind, ok := wantKinds[fd.Name()]
		if !ok {
			t.Fatalf("unexpected Descriptor oneof field %q (number %d)", fd.Name(), fd.Number())
		}
		if fd.Kind() != protoreflect.MessageKind {
			t.Fatalf("Descriptor field %q has kind %v, want MessageKind", fd.Name(), fd.Kind())
		}
		gotKind, known := descriptorKindForField(fd.Number())
		if !known || gotKind != wantKind {
			t.Errorf("descriptorKindForField(%d) = (%v, %v), want (%v, true) for %q", fd.Number(), gotKind, known, wantKind, fd.Name())
		}
	}

	tblDesc := (&internalv1.TableDescriptor{}).ProtoReflect().Descriptor()
	sharedField := tblDesc.Fields().ByName("is_shared")
	if sharedField == nil || sharedField.Number() != tableDescriptorFieldIsShared || sharedField.Kind() != protoreflect.BoolKind {
		t.Fatalf("TableDescriptor.is_shared mismatch: field=%v want number=%d BoolKind", sharedField, tableDescriptorFieldIsShared)
	}

	typeDesc := (&internalv1.TypeDescriptor{}).ProtoReflect().Descriptor()
	tenantField := typeDesc.Fields().ByName("is_tenant")
	if tenantField == nil || tenantField.Number() != typeDescriptorFieldIsTenant || tenantField.Kind() != protoreflect.BoolKind {
		t.Fatalf("TypeDescriptor.is_tenant mismatch: field=%v want number=%d BoolKind", tenantField, typeDescriptorFieldIsTenant)
	}
}

func appendMsgField(b []byte, num protowire.Number, payload []byte) []byte {
	b = protowire.AppendTag(b, num, protowire.BytesType)
	return protowire.AppendBytes(b, payload)
}

func appendVarintField(b []byte, num protowire.Number, v uint64) []byte {
	b = protowire.AppendTag(b, num, protowire.VarintType)
	return protowire.AppendVarint(b, v)
}

func appendGroupField(b []byte, num protowire.Number, inner []byte) []byte {
	b = protowire.AppendTag(b, num, protowire.StartGroupType)
	return protowire.AppendGroup(b, num, inner)
}

func allKindsDescriptors(t testing.TB) []Descriptor {
	t.Helper()
	shared := accounts(t, 20)
	shared.Shared = true
	ntRegular := &NominalType{ID: 30, Base: types.Of(types.UUID), Users: []TypeUser{{UserKind: KindTable, Table: 5, Column: 1, TableName: "public.accounts"}}}
	ntTenant := &NominalType{ID: 31, Base: types.Of(types.String), IsTenant: true}
	return append(someDescriptors(t),
		shared,
		ntRegular,
		ntTenant,
		NewStream(40),
		newQueue(41),
		newConsumer(42),
		newSchedule(43),
		NewEvent(44),
	)
}

func TestPeekDescriptorParityAcrossKindsAndWireShapes(t *testing.T) {
	for _, d := range allKindsDescriptors(t) {
		raw, err := EncodeDescriptor(d)
		if err != nil {
			t.Fatalf("EncodeDescriptor(%T): %v", d, err)
		}
		wantKind := d.Object().Kind
		tbl, isTbl := d.(*Table)
		wantShared := isTbl && tbl.Shared
		nt, isNT := d.(*NominalType)
		wantTenant := isNT && nt.IsTenant

		gotKind, err := PeekDescriptorKind(raw)
		if err != nil || gotKind != wantKind {
			t.Errorf("%T: PeekDescriptorKind = (%v, %v), want (%v, nil)", d, gotKind, err, wantKind)
		}
		gotShared, err := IsSharedTableDescriptor(raw)
		if err != nil || gotShared != wantShared {
			t.Errorf("%T: IsSharedTableDescriptor = (%v, %v), want (%v, nil)", d, gotShared, err, wantShared)
		}
		gotTenant, err := IsTenantTypeDescriptor(raw)
		if err != nil || gotTenant != wantTenant {
			t.Errorf("%T: IsTenantTypeDescriptor = (%v, %v), want (%v, nil)", d, gotTenant, err, wantTenant)
		}
	}

	unknownOuter := func() []byte {
		var b []byte
		b = appendVarintField(b, 900, 12345)
		b = protowire.AppendFixed32(protowire.AppendTag(b, 901, protowire.Fixed32Type), 0xdeadbeef)
		b = protowire.AppendFixed64(protowire.AppendTag(b, 902, protowire.Fixed64Type), 0x0102030405060708)
		b = appendMsgField(b, 903, []byte("future-ext"))
		b = appendGroupField(b, 904, appendVarintField(nil, 1, 7))
		return b
	}()
	tableShared := appendVarintField(nil, tableDescriptorFieldIsShared, 1)
	tableUnshared := appendVarintField(nil, tableDescriptorFieldIsShared, 0)
	typeTenant := appendVarintField(nil, typeDescriptorFieldIsTenant, 1)
	typeNonTenant := appendVarintField(nil, typeDescriptorFieldIsTenant, 0)

	wireCases := map[string][]byte{
		"unknown fields around shared table": func() []byte {
			var b []byte
			b = append(b, unknownOuter...)
			b = appendMsgField(b, descriptorFieldTable, append(append([]byte(nil), unknownOuter...), tableShared...))
			b = append(b, unknownOuter...)
			return b
		}(),
		"last-wins table then stream": func() []byte {
			var b []byte
			b = appendMsgField(b, descriptorFieldTable, tableShared)
			b = appendMsgField(b, descriptorFieldStream, nil)
			return b
		}(),
		"last-wins tenant type then unshared table": func() []byte {
			var b []byte
			b = appendMsgField(b, descriptorFieldNominalType, typeTenant)
			b = appendMsgField(b, descriptorFieldTable, tableUnshared)
			return b
		}(),
		"table shared reset by intervening stream then empty table": func() []byte {
			var b []byte
			b = appendMsgField(b, descriptorFieldTable, tableShared)
			b = appendMsgField(b, descriptorFieldStream, nil)
			b = appendMsgField(b, descriptorFieldTable, nil)
			return b
		}(),
		"type tenant reset by intervening namespace then empty type": func() []byte {
			var b []byte
			b = appendMsgField(b, descriptorFieldNominalType, typeTenant)
			b = appendMsgField(b, descriptorFieldNamespace, nil)
			b = appendMsgField(b, descriptorFieldNominalType, nil)
			return b
		}(),
		"merged table keeps is_shared true when repeated omits flag": func() []byte {
			var b []byte
			b = appendMsgField(b, descriptorFieldTable, tableShared)
			b = appendMsgField(b, descriptorFieldTable, appendVarintField(nil, 3, 1))
			return b
		}(),
		"merged table overrides is_shared to false when repeated sets 0": func() []byte {
			var b []byte
			b = appendMsgField(b, descriptorFieldTable, tableShared)
			b = appendMsgField(b, descriptorFieldTable, tableUnshared)
			return b
		}(),
		"merged table sets is_shared true on second occurrence": func() []byte {
			var b []byte
			b = appendMsgField(b, descriptorFieldTable, nil)
			b = appendMsgField(b, descriptorFieldTable, tableShared)
			return b
		}(),
		"merged type keeps is_tenant true when repeated omits flag": func() []byte {
			var b []byte
			b = appendMsgField(b, descriptorFieldNominalType, typeTenant)
			b = appendMsgField(b, descriptorFieldNominalType, nil)
			return b
		}(),
		"merged type overrides is_tenant to false when repeated sets 0": func() []byte {
			var b []byte
			b = appendMsgField(b, descriptorFieldNominalType, typeTenant)
			b = appendMsgField(b, descriptorFieldNominalType, typeNonTenant)
			return b
		}(),
		"repeated is_shared inside same table last-wins false": func() []byte {
			var inner []byte
			inner = appendVarintField(inner, tableDescriptorFieldIsShared, 1)
			inner = appendVarintField(inner, tableDescriptorFieldIsShared, 0)
			return appendMsgField(nil, descriptorFieldTable, inner)
		}(),
		"repeated is_shared inside same table last-wins true": func() []byte {
			var inner []byte
			inner = appendVarintField(inner, tableDescriptorFieldIsShared, 0)
			inner = appendVarintField(inner, tableDescriptorFieldIsShared, 2)
			return appendMsgField(nil, descriptorFieldTable, inner)
		}(),
		"non-canonical bool varint MaxUint64 for is_tenant": func() []byte {
			return appendMsgField(nil, descriptorFieldNominalType, appendVarintField(nil, typeDescriptorFieldIsTenant, math.MaxUint64))
		}(),
		"table with unknown nested group field before is_shared": func() []byte {
			var inner []byte
			inner = appendGroupField(inner, 905, appendVarintField(nil, 1, 9))
			inner = appendVarintField(inner, tableDescriptorFieldIsShared, 1)
			return appendMsgField(nil, descriptorFieldTable, inner)
		}(),
		"type with unknown nested group field before is_tenant": func() []byte {
			var inner []byte
			inner = appendGroupField(inner, 905, appendVarintField(nil, 1, 9))
			inner = appendVarintField(inner, typeDescriptorFieldIsTenant, 1)
			return appendMsgField(nil, descriptorFieldNominalType, inner)
		}(),
	}

	for name, raw := range wireCases {
		var msg internalv1.Descriptor
		if err := unmarshal(raw, &msg); err != nil {
			t.Fatalf("%s: unmarshal: %v", name, err)
		}
		wantKind, ok := protoDescriptorKind(&msg)
		if !ok {
			t.Fatalf("%s: unmarshal produced no kind", name)
		}
		wantShared := msg.GetTable().GetIsShared()
		wantTenant := msg.GetNominalType().GetIsTenant()

		gotKind, err := PeekDescriptorKind(raw)
		if err != nil || gotKind != wantKind {
			t.Errorf("%s: PeekDescriptorKind = (%v, %v), want (%v, nil)", name, gotKind, err, wantKind)
		}
		gotShared, err := IsSharedTableDescriptor(raw)
		if err != nil || gotShared != wantShared {
			t.Errorf("%s: IsSharedTableDescriptor = (%v, %v), want (%v, nil)", name, gotShared, err, wantShared)
		}
		gotTenant, err := IsTenantTypeDescriptor(raw)
		if err != nil || gotTenant != wantTenant {
			t.Errorf("%s: IsTenantTypeDescriptor = (%v, %v), want (%v, nil)", name, gotTenant, err, wantTenant)
		}
	}
}

func protoDescriptorKind(msg *internalv1.Descriptor) (ObjectKind, bool) {
	switch msg.GetKind().(type) {
	case *internalv1.Descriptor_Namespace:
		return KindNamespace, true
	case *internalv1.Descriptor_Table:
		return KindTable, true
	case *internalv1.Descriptor_Stream:
		return KindStream, true
	case *internalv1.Descriptor_Consumer:
		return KindConsumer, true
	case *internalv1.Descriptor_NominalType:
		return KindType, true
	case *internalv1.Descriptor_Queue:
		return KindQueue, true
	case *internalv1.Descriptor_Schedule:
		return KindSchedule, true
	case *internalv1.Descriptor_Event:
		return KindEvent, true
	default:
		return 0, false
	}
}

func TestPeekDescriptorRejectsCorruptAndMalformedWireBytes(t *testing.T) {
	allPeekFns := map[string]func([]byte) error{
		"PeekDescriptorKind":      func(b []byte) error { _, err := PeekDescriptorKind(b); return err },
		"IsSharedTableDescriptor": func(b []byte) error { _, err := IsSharedTableDescriptor(b); return err },
		"IsTenantTypeDescriptor":  func(b []byte) error { _, err := IsTenantTypeDescriptor(b); return err },
	}

	missingKind := map[string][]byte{
		"nil":                nil,
		"empty":              {},
		"unknown field only": appendVarintField(nil, 99, 1),
		"unknown bytes only": appendMsgField(nil, 1000, make([]byte, 8)),
	}
	for caseName, raw := range missingKind {
		if got, err := PeekDescriptorKind(raw); err == nil {
			t.Errorf("PeekDescriptorKind(%s) = (%v, nil), want error", caseName, got)
		}
		if got, err := IsSharedTableDescriptor(raw); err != nil || got {
			t.Errorf("IsSharedTableDescriptor(%s) = (%v, %v), want (false, nil)", caseName, got, err)
		}
		if got, err := IsTenantTypeDescriptor(raw); err != nil || got {
			t.Errorf("IsTenantTypeDescriptor(%s) = (%v, %v), want (false, nil)", caseName, got, err)
		}
	}

	outerCorrupt := map[string][]byte{
		"truncated tag varint":     {0xff},
		"field number 0":           {0x00, 0x00},
		"overflow tag varint":      {0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02},
		"truncated known payload":  {0x12, 0x05, 0x01, 0x02},
		"truncated unknown bytes":  protowire.AppendVarint(protowire.AppendTag(nil, 99, protowire.BytesType), 10),
		"truncated unknown varint": {0xf8, 0x06, 0x80},
		"truncated fixed32":        append(protowire.AppendTag(nil, 99, protowire.Fixed32Type), 1, 2),
		"truncated fixed64":        append(protowire.AppendTag(nil, 99, protowire.Fixed64Type), 1, 2, 3, 4),
		"unclosed unknown group":   protowire.AppendTag(nil, 99, protowire.StartGroupType),
		"mismatched end group":     protowire.AppendTag(protowire.AppendTag(nil, 99, protowire.StartGroupType), 98, protowire.EndGroupType),
		"stray end group":          protowire.AppendTag(nil, 99, protowire.EndGroupType),
		"reserved wire type 6":     protowire.AppendTag(nil, 99, 6),
		"reserved wire type 7":     protowire.AppendTag(nil, 99, 7),
		"deeply nested groups": func() []byte {
			var b []byte
			for range protowire.DefaultRecursionLimit + 2 {
				b = protowire.AppendTag(b, 99, protowire.StartGroupType)
			}
			for range protowire.DefaultRecursionLimit + 2 {
				b = protowire.AppendTag(b, 99, protowire.EndGroupType)
			}
			return b
		}(),
	}
	for num := descriptorFieldNamespace; num <= descriptorFieldSchedule; num++ {
		for _, typ := range []protowire.Type{protowire.VarintType, protowire.Fixed32Type, protowire.Fixed64Type, protowire.StartGroupType} {
			name := fmt.Sprintf("field %d wrong wire type %d", num, typ)
			var b []byte
			switch typ {
			case protowire.VarintType:
				b = appendVarintField(nil, num, 1)
			case protowire.Fixed32Type:
				b = protowire.AppendFixed32(protowire.AppendTag(nil, num, typ), 1)
			case protowire.Fixed64Type:
				b = protowire.AppendFixed64(protowire.AppendTag(nil, num, typ), 1)
			case protowire.StartGroupType:
				b = appendGroupField(nil, num, nil)
			case protowire.BytesType, protowire.EndGroupType:
			}
			outerCorrupt[name] = b
		}
		// Valid table followed by a known kind field with wrong wire type must also error.
		var trailing []byte
		trailing = appendMsgField(trailing, descriptorFieldTable, nil)
		trailing = appendVarintField(trailing, num, 1)
		outerCorrupt[fmt.Sprintf("valid table then field %d varint", num)] = trailing
	}

	for caseName, raw := range outerCorrupt {
		for fnName, fn := range allPeekFns {
			if err := fn(raw); err == nil {
				t.Errorf("%s(%s) returned nil, want error", fnName, caseName)
			}
		}
	}

	// Wrong wire type or truncation inside submessage payloads.
	tableCorrupt := map[string][]byte{
		"corrupt table followed by valid stream": appendMsgField(appendMsgField(nil, descriptorFieldTable, []byte{0xff}), descriptorFieldStream, nil),
		"truncated is_shared varint":             appendMsgField(nil, descriptorFieldTable, append(protowire.AppendTag(nil, tableDescriptorFieldIsShared, protowire.VarintType), 0x80)),
		"is_shared as bytes":                     appendMsgField(nil, descriptorFieldTable, appendMsgField(nil, tableDescriptorFieldIsShared, []byte{1})),
		"is_shared as fixed32":                   appendMsgField(nil, descriptorFieldTable, protowire.AppendFixed32(protowire.AppendTag(nil, tableDescriptorFieldIsShared, protowire.Fixed32Type), 1)),
		"is_shared as fixed64":                   appendMsgField(nil, descriptorFieldTable, protowire.AppendFixed64(protowire.AppendTag(nil, tableDescriptorFieldIsShared, protowire.Fixed64Type), 1)),
		"is_shared as group":                     appendMsgField(nil, descriptorFieldTable, appendGroupField(nil, tableDescriptorFieldIsShared, nil)),
	}
	for name, raw := range tableCorrupt {
		if _, err := IsSharedTableDescriptor(raw); err == nil {
			t.Errorf("IsSharedTableDescriptor(%s) returned nil, want error", name)
		}
	}

	typeCorrupt := map[string][]byte{
		"corrupt type followed by valid table": appendMsgField(appendMsgField(nil, descriptorFieldNominalType, []byte{0xff}), descriptorFieldTable, nil),
		"truncated is_tenant varint":           appendMsgField(nil, descriptorFieldNominalType, append(protowire.AppendTag(nil, typeDescriptorFieldIsTenant, protowire.VarintType), 0x80)),
		"is_tenant as bytes":                   appendMsgField(nil, descriptorFieldNominalType, appendMsgField(nil, typeDescriptorFieldIsTenant, []byte{1})),
		"is_tenant as fixed32":                 appendMsgField(nil, descriptorFieldNominalType, protowire.AppendFixed32(protowire.AppendTag(nil, typeDescriptorFieldIsTenant, protowire.Fixed32Type), 1)),
		"is_tenant as fixed64":                 appendMsgField(nil, descriptorFieldNominalType, protowire.AppendFixed64(protowire.AppendTag(nil, typeDescriptorFieldIsTenant, protowire.Fixed64Type), 1)),
		"is_tenant as group":                   appendMsgField(nil, descriptorFieldNominalType, appendGroupField(nil, typeDescriptorFieldIsTenant, nil)),
	}
	for name, raw := range typeCorrupt {
		if _, err := IsTenantTypeDescriptor(raw); err == nil {
			t.Errorf("IsTenantTypeDescriptor(%s) returned nil, want error", name)
		}
	}

	// PeekDescriptorKind intentionally skips the inner payload without inspecting it.
	validOuterCorruptInner := appendMsgField(nil, descriptorFieldTable, []byte{0xff})
	if got, err := PeekDescriptorKind(validOuterCorruptInner); err != nil || got != KindTable {
		t.Errorf("PeekDescriptorKind(valid outer, corrupt inner) = (%v, %v), want (%v, nil)", got, err, KindTable)
	}
}

func TestPeekDescriptorZeroAllocs(t *testing.T) {
	structType := typestest.Must(types.StructOf([]types.Field{
		{Name: "a", ID: 0, Type: int64Type},
		{Name: "b", ID: 0, Type: stringType},
		{Name: "c", ID: 0, Type: boolType},
		{Name: "d", ID: 0, Type: typestest.Must(types.NullableOf(stringType))},
	}))
	tbl := NewTable(100)
	if _, err := tbl.AddColumn("id", int64Type); err != nil {
		t.Fatal(err)
	}
	for i := range 64 {
		if _, err := tbl.AddColumn(fmt.Sprintf("c%d", i), structType); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("pk", []ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	tbl.Shared = true
	tableRaw, err := EncodeDescriptor(tbl)
	if err != nil {
		t.Fatal(err)
	}
	tenantRaw, err := EncodeDescriptor(&NominalType{ID: 101, Base: types.Of(types.String), IsTenant: true})
	if err != nil {
		t.Fatal(err)
	}
	schedRaw, err := EncodeDescriptor(newSchedule(102))
	if err != nil {
		t.Fatal(err)
	}

	for _, c := range []struct {
		name string
		raw  []byte
		fn   func([]byte) error
	}{
		{"PeekDescriptorKind(table)", tableRaw, func(b []byte) error {
			k, err := PeekDescriptorKind(b)
			if err != nil || k != KindTable {
				t.Fatalf("got (%v, %v)", k, err)
			}
			return nil
		}},
		{"IsSharedTableDescriptor(table)", tableRaw, func(b []byte) error {
			s, err := IsSharedTableDescriptor(b)
			if err != nil || !s {
				t.Fatalf("got (%v, %v)", s, err)
			}
			return nil
		}},
		{"IsTenantTypeDescriptor(table)", tableRaw, func(b []byte) error {
			tn, err := IsTenantTypeDescriptor(b)
			if err != nil || tn {
				t.Fatalf("got (%v, %v)", tn, err)
			}
			return nil
		}},
		{"IsTenantTypeDescriptor(tenantType)", tenantRaw, func(b []byte) error {
			tn, err := IsTenantTypeDescriptor(b)
			if err != nil || !tn {
				t.Fatalf("got (%v, %v)", tn, err)
			}
			return nil
		}},
		{"PeekDescriptorKind(schedule)", schedRaw, func(b []byte) error {
			k, err := PeekDescriptorKind(b)
			if err != nil || k != KindSchedule {
				t.Fatalf("got (%v, %v)", k, err)
			}
			return nil
		}},
	} {
		allocs := testing.AllocsPerRun(100, func() {
			_ = c.fn(c.raw)
		})
		if allocs != 0 {
			t.Errorf("%s allocated %v allocs/op, want 0", c.name, allocs)
		}
	}
}

// hasWrongKnownWireType reports whether raw has a wire-type mismatch on any
// top-level Descriptor kind field or on TableDescriptor.is_shared /
// TypeDescriptor.is_tenant.
func hasWrongKnownWireType(raw []byte) bool {
	b := raw
	for len(b) > 0 {
		num, typ, tagLen := protowire.ConsumeTag(b)
		if tagLen < 0 {
			return false
		}
		b = b[tagLen:]
		k, known := descriptorKindForField(num)
		if !known {
			valLen := protowire.ConsumeFieldValue(num, typ, b)
			if valLen < 0 {
				return false
			}
			b = b[valLen:]
			continue
		}
		if typ != protowire.BytesType {
			return true
		}
		payload, valLen := protowire.ConsumeBytes(b)
		if valLen < 0 {
			return false
		}
		switch k {
		case KindTable:
			if hasWrongBoolWireType(payload, tableDescriptorFieldIsShared) {
				return true
			}
		case KindType:
			if hasWrongBoolWireType(payload, typeDescriptorFieldIsTenant) {
				return true
			}
		case KindNamespace, KindStream, KindConsumer, KindQueue, KindSchedule, KindEvent:
		}
		b = b[valLen:]
	}
	return false
}

func hasWrongBoolWireType(payload []byte, target protowire.Number) bool {
	b := payload
	for len(b) > 0 {
		num, typ, tagLen := protowire.ConsumeTag(b)
		if tagLen < 0 {
			return false
		}
		b = b[tagLen:]
		if num == target && typ != protowire.VarintType {
			return true
		}
		valLen := protowire.ConsumeFieldValue(num, typ, b)
		if valLen < 0 {
			return false
		}
		b = b[valLen:]
	}
	return false
}

func FuzzPeekDescriptor(f *testing.F) {
	for _, d := range allKindsDescriptors(f) {
		raw, err := EncodeDescriptor(d)
		if err != nil {
			f.Fatalf("EncodeDescriptor: %v", err)
		}
		f.Add(raw)
	}
	// Seed merged repeated oneof submessages, unknown fields, and missing-kind inputs.
	f.Add(appendMsgField(appendMsgField(nil, descriptorFieldTable, appendVarintField(nil, tableDescriptorFieldIsShared, 1)), descriptorFieldTable, nil))
	f.Add(appendMsgField(appendMsgField(nil, descriptorFieldNominalType, appendVarintField(nil, typeDescriptorFieldIsTenant, 1)), descriptorFieldTable, nil))
	f.Add(appendMsgField(nil, 1000, make([]byte, 8)))
	f.Add([]byte{})
	f.Add([]byte{0xff})

	f.Fuzz(func(t *testing.T, raw []byte) {
		gotKind, kindErr := PeekDescriptorKind(raw)
		gotShared, sharedErr := IsSharedTableDescriptor(raw)
		gotTenant, tenantErr := IsTenantTypeDescriptor(raw)

		if kindErr == nil && (gotKind < KindNamespace || gotKind > KindEvent) {
			t.Errorf("PeekDescriptorKind returned out-of-range kind %v", gotKind)
		}
		if sharedErr == nil && gotShared && (kindErr != nil || gotKind != KindTable) {
			t.Errorf("IsSharedTableDescriptor returned true for kind=(%v, %v)", gotKind, kindErr)
		}
		if tenantErr == nil && gotTenant && (kindErr != nil || gotKind != KindType) {
			t.Errorf("IsTenantTypeDescriptor returned true for kind=(%v, %v)", gotKind, kindErr)
		}

		var msg internalv1.Descriptor
		unmarshalErr := proto.UnmarshalOptions{DiscardUnknown: true}.Unmarshal(raw, &msg)
		if unmarshalErr != nil {
			// peekBoolField intentionally skips nested submessages (such as
			// columns or indexes), so proto.Unmarshal can reject bytes inside
			// a skipped submessage while outer framing and flag fields remain
			// valid.
			return
		}
		if hasWrongKnownWireType(raw) {
			if kindErr == nil && sharedErr == nil && tenantErr == nil {
				t.Errorf("wrong wire type on known field accepted without error")
			}
			return
		}
		wantKind, hasKind := protoDescriptorKind(&msg)
		if !hasKind {
			if kindErr == nil {
				t.Errorf("PeekDescriptorKind accepted missing kind: got %v", gotKind)
			}
			if sharedErr != nil || gotShared {
				t.Errorf("IsSharedTableDescriptor on missing kind = (%v, %v), want (false, nil)", gotShared, sharedErr)
			}
			if tenantErr != nil || gotTenant {
				t.Errorf("IsTenantTypeDescriptor on missing kind = (%v, %v), want (false, nil)", gotTenant, tenantErr)
			}
			return
		}
		if kindErr != nil || gotKind != wantKind {
			t.Errorf("PeekDescriptorKind = (%v, %v), want (%v, nil)", gotKind, kindErr, wantKind)
		}
		wantShared := msg.GetTable().GetIsShared()
		if sharedErr != nil || gotShared != wantShared {
			t.Errorf("IsSharedTableDescriptor = (%v, %v), want (%v, nil)", gotShared, sharedErr, wantShared)
		}
		wantTenant := msg.GetNominalType().GetIsTenant()
		if tenantErr != nil || gotTenant != wantTenant {
			t.Errorf("IsTenantTypeDescriptor = (%v, %v), want (%v, nil)", gotTenant, tenantErr, wantTenant)
		}
	})
}
