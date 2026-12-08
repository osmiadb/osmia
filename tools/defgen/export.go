package main

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// specJSONFile is the file name of the generated JSON specification bundle.
const specJSONFile = "osmia-spec.json"

const (
	publicAPIPackage = "osmia.v1"
	testPortsPath    = "defs/testports.txtpb"
	testServiceProto = "osmia/v1/test_service.proto"
)

type specExport struct {
	Lists map[string]any `json:"lists"`
	API   apiExport      `json:"api"`
}

type apiExport struct {
	Package  string          `json:"package"`
	Services []serviceExport `json:"services"`
	Messages []messageExport `json:"messages"`
	Enums    []enumExport    `json:"enums,omitempty"`
}

type serviceExport struct {
	Name        string         `json:"name"`
	FullName    string         `json:"full_name"`
	Description string         `json:"description,omitempty"`
	Methods     []methodExport `json:"methods"`
}

type methodExport struct {
	Name            string `json:"name"`
	RequestType     string `json:"request_type"`
	ResponseType    string `json:"response_type"`
	ClientStreaming bool   `json:"client_streaming,omitempty"`
	ServerStreaming bool   `json:"server_streaming,omitempty"`
	Description     string `json:"description,omitempty"`
}

type messageExport struct {
	Name        string          `json:"name"`
	FullName    string          `json:"full_name"`
	Description string          `json:"description,omitempty"`
	Oneofs      []oneofExport   `json:"oneofs,omitempty"`
	Fields      []fieldExport   `json:"fields,omitempty"`
	Messages    []messageExport `json:"messages,omitempty"`
	Enums       []enumExport    `json:"enums,omitempty"`
}

type oneofExport struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
}

type fieldExport struct {
	Name        string `json:"name"`
	Number      int32  `json:"number"`
	Type        string `json:"type"`
	Repeated    bool   `json:"repeated,omitempty"`
	Oneof       string `json:"oneof,omitempty"`
	Description string `json:"description,omitempty"`
}

type enumExport struct {
	Name        string            `json:"name"`
	FullName    string            `json:"full_name"`
	Description string            `json:"description,omitempty"`
	Values      []enumValueExport `json:"values"`
}

type enumValueExport struct {
	Name        string `json:"name"`
	Number      int32  `json:"number"`
	Description string `json:"description,omitempty"`
}

// writeExport validates all sources in the current repository directory and
// writes osmia-sql.tmLanguage.json and osmia-spec.json into dir.
func writeExport(dir string, out *strings.Builder) (err error) {
	tmp, err := os.MkdirTemp("", "defgen-export-")
	if err != nil {
		return err
	}
	defer func() {
		if rerr := os.RemoveAll(tmp); rerr != nil && err == nil {
			err = rerr
		}
	}()

	root := os.DirFS(".")
	files, err := exportOutputs(root, func() (*protoregistry.Files, error) { return buildSchemas(tmp) })
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	for _, name := range slices.Sorted(maps.Keys(files)) {
		dst := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.WriteFile(dst, files[name], 0o644); err != nil {
			return err
		}
		_, _ = fmt.Fprintf(out, "defgen: wrote %s\n", filepath.ToSlash(dst))
	}
	return nil
}

// exportOutputs reads and validates every list and Protobuf schema of root,
// and returns the exported JSON files keyed by their base file names.
func exportOutputs(root fs.FS, schemas func() (*protoregistry.Files, error)) (outputs, error) {
	files, err := schemas()
	if err != nil {
		return nil, err
	}
	lists, err := readLists(root, func() (*protoregistry.Files, error) { return files, nil })
	if err != nil {
		return nil, err
	}
	return exportFromValidated(root, lists, files)
}

func exportFromValidated(root fs.FS, lists map[string]source, files *protoregistry.Files) (outputs, error) {
	tmData, err := buildTextMateGrammar(lists)
	if err != nil {
		return nil, err
	}
	specData, err := buildSpecJSON(root, lists, files)
	if err != nil {
		return nil, err
	}
	return outputs{
		tmLanguageFile: tmData,
		specJSONFile:   specData,
	}, nil
}

func buildSpecJSON(root fs.FS, lists map[string]source, files *protoregistry.Files) ([]byte, error) {
	exportedLists := map[string]any{}
	for _, p := range slices.Sorted(maps.Keys(lists)) {
		if p == testPortsPath {
			continue
		}
		data, md, err := readSource(root, p, files)
		if err != nil {
			return nil, err
		}
		msg, err := unmarshal(p, md, data)
		if err != nil {
			return nil, err
		}
		if rf := md.Fields().ByName(retiredField); rf != nil {
			msg.Clear(rf)
		}
		rawBytes, err := (protojson.MarshalOptions{UseProtoNames: true}).Marshal(msg.Interface())
		if err != nil {
			return nil, fmt.Errorf("%s: marshal json: %w", p, err)
		}
		var val any
		if err := json.Unmarshal(rawBytes, &val); err != nil {
			return nil, fmt.Errorf("%s: decode json: %w", p, err)
		}
		name := strings.TrimSuffix(path.Base(p), ".txtpb")
		exportedLists[name] = val
	}

	api, err := extractPublicAPI(files)
	if err != nil {
		return nil, err
	}

	out, err := json.MarshalIndent(specExport{
		Lists: exportedLists,
		API:   api,
	}, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(out, '\n'), nil
}

func extractPublicAPI(files *protoregistry.Files) (apiExport, error) {
	var apiFiles []protoreflect.FileDescriptor
	files.RangeFilesByPackage(publicAPIPackage, func(fd protoreflect.FileDescriptor) bool {
		if fd.Path() != testServiceProto {
			apiFiles = append(apiFiles, fd)
		}
		return true
	})
	if len(apiFiles) == 0 {
		return apiExport{}, fmt.Errorf("no public Protobuf file found in package %s", publicAPIPackage)
	}
	slices.SortFunc(apiFiles, func(a, b protoreflect.FileDescriptor) int {
		return strings.Compare(a.Path(), b.Path())
	})

	api := apiExport{Package: publicAPIPackage}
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

func exportService(fd protoreflect.FileDescriptor, sd protoreflect.ServiceDescriptor) serviceExport {
	methods := sd.Methods()
	outMethods := make([]methodExport, 0, methods.Len())
	for i := range methods.Len() {
		m := methods.Get(i)
		outMethods = append(outMethods, methodExport{
			Name:            string(m.Name()),
			RequestType:     shortAPITypeName(m.Input().FullName()),
			ResponseType:    shortAPITypeName(m.Output().FullName()),
			ClientStreaming: m.IsStreamingClient(),
			ServerStreaming: m.IsStreamingServer(),
			Description:     descriptorComment(fd, m),
		})
	}
	return serviceExport{
		Name:        string(sd.Name()),
		FullName:    string(sd.FullName()),
		Description: descriptorComment(fd, sd),
		Methods:     outMethods,
	}
}

func exportMessage(fd protoreflect.FileDescriptor, md protoreflect.MessageDescriptor) messageExport {
	out := messageExport{
		Name:        string(md.Name()),
		FullName:    string(md.FullName()),
		Description: descriptorComment(fd, md),
	}
	oneofs := md.Oneofs()
	for i := range oneofs.Len() {
		od := oneofs.Get(i)
		if od.IsSynthetic() {
			continue
		}
		out.Oneofs = append(out.Oneofs, oneofExport{
			Name:        string(od.Name()),
			Description: descriptorComment(fd, od),
		})
	}
	fields := md.Fields()
	for i := range fields.Len() {
		f := fields.Get(i)
		fe := fieldExport{
			Name:        string(f.Name()),
			Number:      int32(f.Number()),
			Type:        protoFieldType(f),
			Repeated:    f.IsList(),
			Description: descriptorComment(fd, f),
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

func exportEnum(fd protoreflect.FileDescriptor, ed protoreflect.EnumDescriptor) enumExport {
	vals := ed.Values()
	outVals := make([]enumValueExport, 0, vals.Len())
	for i := range vals.Len() {
		v := vals.Get(i)
		outVals = append(outVals, enumValueExport{
			Name:        string(v.Name()),
			Number:      int32(v.Number()),
			Description: descriptorComment(fd, v),
		})
	}
	return enumExport{
		Name:        string(ed.Name()),
		FullName:    string(ed.FullName()),
		Description: descriptorComment(fd, ed),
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
	const prefix = publicAPIPackage + "."
	s := string(full)
	return strings.TrimPrefix(s, prefix)
}

func descriptorComment(fd protoreflect.FileDescriptor, d protoreflect.Descriptor) string {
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
