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
	testServiceProto = "osmia/v1/test_service.proto"
)

type specExport struct {
	Lists map[string]any `json:"lists"`
	// Enums are the enums that the fields of the lists use. A list holds the
	// names of their values, and a table shows the text of each value.
	Enums []enumExport `json:"enums"`
	API   apiExport    `json:"api"`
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

type codeFallbackExport struct {
	Code  string `json:"code"`
	Retry string `json:"retry"`
}

type enumValueExport struct {
	Name   string `json:"name"`
	Number int32  `json:"number"`
	// Text is what a table shows for a value of an enum of the lists. It is
	// empty for an enum of the public API.
	Text        string `json:"text,omitempty"`
	Description string `json:"description,omitempty"`
}

// textEnumSource is a list with enums whose schema says that the comment of
// each value is the text of the tables. It returns the values of those enums.
// A table shows the value of any other enum by its short name.
type textEnumSource interface {
	enumTexts() []*enumText
}

func (l *functionList) enumTexts() []*enumText {
	return l.empties
}

func (l *operatorList) enumTexts() []*enumText {
	return l.assocs
}

// enumTexts returns the RPCs, whose text is their name in the messages.
func (l *statementList) enumTexts() []*enumText {
	return l.rpcs
}

func (l *sqlTypeList) enumTexts() []*enumText {
	return slices.Concat(l.patterns.argRules, l.patterns.resultRules)
}

func (r *reasons) enumTexts() []*enumText {
	out := make([]*enumText, 0, len(r.retries))
	for _, v := range r.retries {
		out = append(out, &enumText{enum: r.retryEnum, name: v.name, number: v.number, text: v.text, ident: v.ident})
	}
	return out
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
	enums := map[protoreflect.FullName]protoreflect.EnumDescriptor{}
	texts := map[protoreflect.FullName]map[string]*enumText{}
	for _, p := range slices.Sorted(maps.Keys(lists)) {
		if s, ok := lists[p].(textEnumSource); ok {
			for _, v := range s.enumTexts() {
				if texts[v.enum] == nil {
					texts[v.enum] = map[string]*enumText{}
				}
				texts[v.enum][v.name] = v
			}
		}
		data, md, err := readSource(root, p, files)
		if err != nil {
			return nil, err
		}
		collectListEnums(md, md.ParentFile().Package(), enums, map[protoreflect.FullName]bool{})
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
		if r, ok := lists[p].(*reasons); ok {
			m, ok := val.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("%s: decoded json is %T, want object", p, val)
			}
			fbs := make([]codeFallbackExport, 0, len(r.fallbacks))
			for _, fb := range r.fallbacks {
				fbs = append(fbs, codeFallbackExport{Code: fb.code, Retry: fb.retry.name})
			}
			m["code_fallbacks"] = fbs
			m["other_code_fallback"] = r.fallbackOther.name
		}
		name := strings.TrimSuffix(path.Base(p), ".txtpb")
		exportedLists[name] = val
	}

	api, err := extractPublicAPI(files)
	if err != nil {
		return nil, err
	}

	exportedEnums := make([]enumExport, 0, len(enums))
	for _, name := range slices.Sorted(maps.Keys(enums)) {
		e, err := exportListEnum(enums[name], texts[name])
		if err != nil {
			return nil, err
		}
		exportedEnums = append(exportedEnums, e)
	}

	out, err := json.MarshalIndent(specExport{
		Lists: exportedLists,
		Enums: exportedEnums,
		API:   api,
	}, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(out, '\n'), nil
}

// collectListEnums adds to out the enums of pkg that the fields of md and of
// its messages in pkg use. An enum of another package, such as
// google.rpc.Code, is not added: a list holds its names, which need no text.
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

// exportListEnum exports an enum of the lists without its zero value, which
// is the value of no item. When texts has the values of the enum, a value has
// the text of its comment, and the lines after the text as its description.
// Otherwise, a value has its short name as its text, and its whole comment as
// its description.
func exportListEnum(ed protoreflect.EnumDescriptor, texts map[string]*enumText) (enumExport, error) {
	fd := ed.ParentFile()
	values := enumValues(ed)
	out := make([]enumValueExport, 0, len(values))
	for _, v := range values {
		e := enumValueExport{Name: string(v.Name()), Number: int32(v.Number())}
		switch t, ok := texts[e.Name]; {
		case ok:
			e.Text, e.Description = t.text, strings.Join(t.doc, "\n")
		case texts != nil:
			return enumExport{}, fmt.Errorf("the value %s has no text, but the other values of its enum have one", v.FullName())
		default:
			e.Text, e.Description = shortName(v), descriptorComment(fd, v)
		}
		out = append(out, e)
	}
	return enumExport{
		Name:        string(ed.Name()),
		FullName:    string(ed.FullName()),
		Description: descriptorComment(fd, ed),
		Values:      out,
	}, nil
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
