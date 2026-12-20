// Package emitspec renders the language-neutral osmia-spec.json specification
// bundle from an immutable validated model.Bundle.
//
// Invariants:
//   - Emit performs no filesystem reads and mutates no state in Bundle.
//   - Retired names and the test-only service proto are excluded from the output.
//   - Lists, enums, API files, and nested members are emitted in deterministic order.
package emitspec

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/tools/defgen/internal/model"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// FileName is the output file name of the generated JSON specification bundle.
const FileName = "osmia-spec.json"

const (
	publicAPIPackage = "osmia.v1"
	testServiceProto = "osmia/v1/test_service.proto"
)

// SpecExport is the top-level osmia-spec.json structure.
type SpecExport struct {
	Lists map[string]any `json:"lists"`
	Enums []EnumExport   `json:"enums"`
	API   APIExport      `json:"api"`
}

// APIExport describes the public osmia.v1 protobuf contract.
type APIExport struct {
	Package  string          `json:"package"`
	Services []ServiceExport `json:"services"`
	Messages []MessageExport `json:"messages"`
	Enums    []EnumExport    `json:"enums,omitempty"`
}

// ServiceExport describes one RPC service.
type ServiceExport struct {
	Name        string         `json:"name"`
	FullName    string         `json:"full_name"`
	Description string         `json:"description,omitempty"`
	Methods     []MethodExport `json:"methods"`
}

// MethodExport describes one RPC method.
type MethodExport struct {
	Name            string `json:"name"`
	RequestType     string `json:"request_type"`
	ResponseType    string `json:"response_type"`
	ClientStreaming bool   `json:"client_streaming,omitempty"`
	ServerStreaming bool   `json:"server_streaming,omitempty"`
	Description     string `json:"description,omitempty"`
}

// MessageExport describes one protobuf message.
type MessageExport struct {
	Name        string          `json:"name"`
	FullName    string          `json:"full_name"`
	Description string          `json:"description,omitempty"`
	Oneofs      []OneofExport   `json:"oneofs,omitempty"`
	Fields      []FieldExport   `json:"fields,omitempty"`
	Messages    []MessageExport `json:"messages,omitempty"`
	Enums       []EnumExport    `json:"enums,omitempty"`
}

// OneofExport describes one non-synthetic protobuf oneof.
type OneofExport struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
}

// FieldExport describes one protobuf message field.
type FieldExport struct {
	Name        string `json:"name"`
	Number      int32  `json:"number"`
	Type        string `json:"type"`
	Repeated    bool   `json:"repeated,omitempty"`
	Oneof       string `json:"oneof,omitempty"`
	Description string `json:"description,omitempty"`
}

// EnumExport describes one protobuf enum.
type EnumExport struct {
	Name        string            `json:"name"`
	FullName    string            `json:"full_name"`
	Description string            `json:"description,omitempty"`
	Values      []EnumValueExport `json:"values"`
}

// CodeFallbackExport pairs a gRPC code name with its fallback retry policy.
type CodeFallbackExport struct {
	Code  string `json:"code"`
	Retry string `json:"retry"`
}

// EnumValueExport describes one protobuf enum value.
type EnumValueExport struct {
	Name        string `json:"name"`
	Number      int32  `json:"number"`
	Text        string `json:"text,omitempty"`
	Description string `json:"description,omitempty"`
}

// Emit builds osmia-spec.json bytes from b.
func Emit(b *model.Bundle) ([]byte, error) {
	files := b.Files()
	if files == nil {
		return nil, fmt.Errorf("missing compiled protobuf schemas for %s", FileName)
	}
	texts := map[protoreflect.FullName]map[string]model.EnumText{}
	for _, v := range b.TextEnums() {
		if texts[v.Enum()] == nil {
			texts[v.Enum()] = map[string]model.EnumText{}
		}
		texts[v.Enum()][v.Name()] = v
	}

	exportedLists := map[string]any{}
	enums := map[protoreflect.FullName]protoreflect.EnumDescriptor{}
	for _, doc := range b.Docs() {
		md := doc.Descriptor()
		collectListEnums(md, md.ParentFile().Package(), enums, map[protoreflect.FullName]bool{})
		msg := doc.CloneMessage()
		if rf := md.Fields().ByName(model.RetiredField); rf != nil {
			msg.Clear(rf)
		}
		rawBytes, err := (protojson.MarshalOptions{UseProtoNames: true}).Marshal(msg.Interface())
		if err != nil {
			return nil, fmt.Errorf("%s: marshal json: %w", doc.Path(), err)
		}
		var val any
		if err := json.Unmarshal(rawBytes, &val); err != nil {
			return nil, fmt.Errorf("%s: decode json: %w", doc.Path(), err)
		}
		if doc.Name() == "reasons" {
			r := b.Reasons()
			if r != nil {
				m, ok := val.(map[string]any)
				if !ok {
					return nil, fmt.Errorf("%s: decoded json is %T, want object", doc.Path(), val)
				}
				fallbacks := r.Fallbacks()
				fbs := make([]CodeFallbackExport, 0, len(fallbacks))
				for _, fb := range fallbacks {
					fbs = append(fbs, CodeFallbackExport{Code: fb.Code(), Retry: fb.Retry().Name()})
				}
				m["code_fallbacks"] = fbs
				m["other_code_fallback"] = r.FallbackOther().Name()
			}
		}
		exportedLists[doc.Name()] = val
	}

	api, err := extractPublicAPI(files)
	if err != nil {
		return nil, err
	}

	exportedEnums := make([]EnumExport, 0, len(enums))
	for _, name := range slices.Sorted(maps.Keys(enums)) {
		e, err := ExportListEnum(enums[name], texts[name])
		if err != nil {
			return nil, err
		}
		exportedEnums = append(exportedEnums, e)
	}

	out, err := json.MarshalIndent(SpecExport{
		Lists: exportedLists,
		Enums: exportedEnums,
		API:   api,
	}, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(out, '\n'), nil
}

func collectListEnums(md protoreflect.MessageDescriptor, pkg protoreflect.FullName, out map[protoreflect.FullName]protoreflect.EnumDescriptor, seen map[protoreflect.FullName]bool) {
	if seen[md.FullName()] {
		return
	}
	seen[md.FullName()] = true
	fields := md.Fields()
	for i := range fields.Len() {
		f := fields.Get(i)
		if e := f.Enum(); e != nil && e.ParentFile().Package() == pkg {
			out[e.FullName()] = e
		}
		if m := f.Message(); m != nil && m.ParentFile().Package() == pkg {
			collectListEnums(m, pkg, out, seen)
		}
	}
}

// ExportListEnum exports a list enum without its zero value. When texts is
// non-nil, every non-zero enum value must have a matching entry in texts.
func ExportListEnum(ed protoreflect.EnumDescriptor, texts map[string]model.EnumText) (EnumExport, error) {
	fd := ed.ParentFile()
	values := model.EnumValues(ed)
	out := make([]EnumValueExport, 0, len(values))
	for _, v := range values {
		e := EnumValueExport{Name: string(v.Name()), Number: int32(v.Number())}
		switch t, ok := texts[e.Name]; {
		case ok:
			e.Text, e.Description = t.Text(), strings.Join(t.Doc(), "\n")
		case texts != nil:
			return EnumExport{}, fmt.Errorf("the value %s has no text, but the other values of its enum have one", v.FullName())
		default:
			e.Text, e.Description = model.ShortName(v), DescriptorComment(fd, v)
		}
		out = append(out, e)
	}
	return EnumExport{
		Name:        string(ed.Name()),
		FullName:    string(ed.FullName()),
		Description: DescriptorComment(fd, ed),
		Values:      out,
	}, nil
}

func extractPublicAPI(files *protoregistry.Files) (APIExport, error) {
	var apiFiles []protoreflect.FileDescriptor
	files.RangeFilesByPackage(publicAPIPackage, func(fd protoreflect.FileDescriptor) bool {
		if fd.Path() != testServiceProto {
			apiFiles = append(apiFiles, fd)
		}
		return true
	})
	if len(apiFiles) == 0 {
		return APIExport{}, fmt.Errorf("no public Protobuf file found in package %s", publicAPIPackage)
	}
	slices.SortFunc(apiFiles, func(a, b protoreflect.FileDescriptor) int {
		return strings.Compare(a.Path(), b.Path())
	})

	api := APIExport{Package: publicAPIPackage}
	for _, fd := range apiFiles {
		svcs := fd.Services()
		for i := range svcs.Len() {
			api.Services = append(api.Services, exportService(fd, svcs.Get(i)))
		}
		msgs := fd.Messages()
		for i := range msgs.Len() {
			api.Messages = append(api.Messages, exportMessage(fd, msgs.Get(i)))
		}
		enums := fd.Enums()
		for i := range enums.Len() {
			api.Enums = append(api.Enums, exportEnum(fd, enums.Get(i)))
		}
	}
	return api, nil
}

func exportService(fd protoreflect.FileDescriptor, sd protoreflect.ServiceDescriptor) ServiceExport {
	methods := sd.Methods()
	outMethods := make([]MethodExport, 0, methods.Len())
	for i := range methods.Len() {
		m := methods.Get(i)
		outMethods = append(outMethods, MethodExport{
			Name:            string(m.Name()),
			RequestType:     shortAPITypeName(m.Input().FullName()),
			ResponseType:    shortAPITypeName(m.Output().FullName()),
			ClientStreaming: m.IsStreamingClient(),
			ServerStreaming: m.IsStreamingServer(),
			Description:     DescriptorComment(fd, m),
		})
	}
	return ServiceExport{
		Name:        string(sd.Name()),
		FullName:    string(sd.FullName()),
		Description: DescriptorComment(fd, sd),
		Methods:     outMethods,
	}
}

func exportMessage(fd protoreflect.FileDescriptor, md protoreflect.MessageDescriptor) MessageExport {
	out := MessageExport{
		Name:        string(md.Name()),
		FullName:    string(md.FullName()),
		Description: DescriptorComment(fd, md),
	}
	oneofs := md.Oneofs()
	for i := range oneofs.Len() {
		od := oneofs.Get(i)
		if od.IsSynthetic() {
			continue
		}
		out.Oneofs = append(out.Oneofs, OneofExport{
			Name:        string(od.Name()),
			Description: DescriptorComment(fd, od),
		})
	}
	fields := md.Fields()
	for i := range fields.Len() {
		f := fields.Get(i)
		fe := FieldExport{
			Name:        string(f.Name()),
			Number:      int32(f.Number()),
			Type:        protoFieldType(f),
			Repeated:    f.IsList(),
			Description: DescriptorComment(fd, f),
		}
		if od := f.ContainingOneof(); od != nil && !od.IsSynthetic() {
			fe.Oneof = string(od.Name())
		}
		out.Fields = append(out.Fields, fe)
	}
	nestedMsgs := md.Messages()
	for i := range nestedMsgs.Len() {
		nm := nestedMsgs.Get(i)
		if nm.IsMapEntry() {
			continue
		}
		out.Messages = append(out.Messages, exportMessage(fd, nm))
	}
	nestedEnums := md.Enums()
	for i := range nestedEnums.Len() {
		out.Enums = append(out.Enums, exportEnum(fd, nestedEnums.Get(i)))
	}
	return out
}

func exportEnum(fd protoreflect.FileDescriptor, ed protoreflect.EnumDescriptor) EnumExport {
	vals := ed.Values()
	outVals := make([]EnumValueExport, 0, vals.Len())
	for i := range vals.Len() {
		v := vals.Get(i)
		outVals = append(outVals, EnumValueExport{
			Name:        string(v.Name()),
			Number:      int32(v.Number()),
			Description: DescriptorComment(fd, v),
		})
	}
	return EnumExport{
		Name:        string(ed.Name()),
		FullName:    string(ed.FullName()),
		Description: DescriptorComment(fd, ed),
		Values:      outVals,
	}
}

func protoFieldType(f protoreflect.FieldDescriptor) string {
	if f.IsMap() {
		return fmt.Sprintf("map<%s, %s>", protoSingularType(f.MapKey()), protoSingularType(f.MapValue()))
	}
	return protoSingularType(f)
}

func protoSingularType(f protoreflect.FieldDescriptor) string {
	switch f.Kind() {
	case protoreflect.BoolKind:
		return "bool"
	case protoreflect.EnumKind:
		return shortAPITypeName(f.Enum().FullName())
	case protoreflect.Int32Kind:
		return "int32"
	case protoreflect.Sint32Kind:
		return "sint32"
	case protoreflect.Uint32Kind:
		return "uint32"
	case protoreflect.Int64Kind:
		return "int64"
	case protoreflect.Sint64Kind:
		return "sint64"
	case protoreflect.Uint64Kind:
		return "uint64"
	case protoreflect.Sfixed32Kind:
		return "sfixed32"
	case protoreflect.Fixed32Kind:
		return "fixed32"
	case protoreflect.FloatKind:
		return "float"
	case protoreflect.Sfixed64Kind:
		return "sfixed64"
	case protoreflect.Fixed64Kind:
		return "fixed64"
	case protoreflect.DoubleKind:
		return "double"
	case protoreflect.StringKind:
		return "string"
	case protoreflect.BytesKind:
		return "bytes"
	case protoreflect.MessageKind, protoreflect.GroupKind:
		return shortAPITypeName(f.Message().FullName())
	}
	return f.Kind().String()
}

func shortAPITypeName(full protoreflect.FullName) string {
	return strings.TrimPrefix(string(full), publicAPIPackage+".")
}

// DescriptorComment returns the cleaned leading and trailing comments for d in fd.
func DescriptorComment(fd protoreflect.FileDescriptor, d protoreflect.Descriptor) string {
	loc := fd.SourceLocations().ByDescriptor(d)
	var parts []string
	if c := cleanProtoComment(loc.LeadingComments); c != "" {
		parts = append(parts, c)
	}
	if c := cleanProtoComment(loc.TrailingComments); c != "" {
		parts = append(parts, c)
	}
	return strings.Join(parts, "\n")
}

func cleanProtoComment(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	var lines []string
	for line := range strings.SplitSeq(raw, "\n") {
		line = strings.TrimRight(line, " \t\r")
		line = strings.TrimPrefix(line, " ")
		lines = append(lines, line)
	}
	return strings.TrimSpace(strings.Join(lines, "\n"))
}
