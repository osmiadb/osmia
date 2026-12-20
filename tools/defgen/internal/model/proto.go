package model

import (
	"errors"
	"fmt"
	"io/fs"
	"path"
	"regexp"
	"strconv"
	"strings"

	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/dynamicpb"
)

// RetiredField is the protobuf field on every list message that holds retired
// item names.
const RetiredField = "retired"

// retiredSpec is the field RetiredField, for checkFields.
var retiredSpec = fieldSpec{"repeated string " + RetiredField, RetiredField, protoreflect.StringKind, true}

var (
	// listNameRE matches the name of a list. The name is also the name of a
	// Go package.
	listNameRE = regexp.MustCompile(`^[a-z][a-z0-9]*$`)
	// itemNameRE matches the name of an item. Each part between the
	// separators becomes one word of a Go identifier.
	itemNameRE = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9]*([._-][A-Za-z0-9]+)*$`)
	// functionNameRE matches lowercase snake_case identifiers shared by
	// functions, operators, levels, accesses, views, and columns.
	functionNameRE = regexp.MustCompile(`^[a-z][a-z0-9]*(_[a-z0-9]+)*$`)
	// linkRE matches a Markdown link. The text of a definition file goes to the
	// output of programs, so it must not link to the specification.
	linkRE = regexp.MustCompile(`\]\(`)
)

// fieldSpec is a field that a message of a schema must have.
type fieldSpec struct {
	decl string
	name string
	kind protoreflect.Kind
	list bool
}

// checkFields checks that md has exactly the fields of specs, in this order.
func checkFields(md protoreflect.MessageDescriptor, specs ...fieldSpec) ([]protoreflect.FieldDescriptor, error) {
	fields := md.Fields()
	ok := fields.Len() == len(specs)
	var out []protoreflect.FieldDescriptor
	for i := 0; ok && i < len(specs); i++ {
		f := fields.Get(i)
		ok = string(f.Name()) == specs[i].name && f.Kind() == specs[i].kind && f.IsList() == specs[i].list
		out = append(out, f)
	}
	if !ok {
		decls := make([]string, len(specs))
		for i, s := range specs {
			decls[i] = s.decl
		}
		return nil, fmt.Errorf("the message %s must have exactly these fields, in this order: %s", md.FullName(), strings.Join(decls, "; "))
	}
	return out, nil
}

// readSource reads the .txtpb file at p of root, and returns its content and
// the message descriptor named by its header comments.
func readSource(root fs.FS, p string, files *protoregistry.Files) ([]byte, protoreflect.MessageDescriptor, error) {
	if name := strings.TrimSuffix(path.Base(p), ".txtpb"); !listNameRE.MatchString(name) {
		return nil, nil, fmt.Errorf("%s: the name of a list must be lowercase letters and digits, because it is the name of a Go package", p)
	}
	data, err := fs.ReadFile(root, p)
	if err != nil {
		return nil, nil, err
	}
	md, err := schema(p, data, files)
	if err != nil {
		return nil, nil, err
	}
	return data, md, nil
}

// schema returns the message that the header comments of a .txtpb file name.
func schema(p string, data []byte, files *protoregistry.Files) (protoreflect.MessageDescriptor, error) {
	var file, message string
	for line := range strings.Lines(string(data)) {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "#") {
			break
		}
		if v, ok := strings.CutPrefix(line, "# proto-file:"); ok {
			file = strings.TrimSpace(v)
		}
		if v, ok := strings.CutPrefix(line, "# proto-message:"); ok {
			message = strings.TrimSpace(v)
		}
	}
	if file == "" || message == "" {
		return nil, fmt.Errorf("%s: the file must begin with the comments \"# proto-file: <file>\" and \"# proto-message: <message>\"", p)
	}
	d, err := files.FindDescriptorByName(protoreflect.FullName(message))
	md, ok := d.(protoreflect.MessageDescriptor)
	if err != nil || !ok || md.ParentFile().Path() != file {
		return nil, fmt.Errorf("%s: the schema file %s has no message %s", p, file, message)
	}
	return md, nil
}

// unmarshal reads data as a message of md.
func unmarshal(p string, md protoreflect.MessageDescriptor, data []byte) (protoreflect.Message, error) {
	msg := dynamicpb.NewMessage(md)
	if err := (prototext.UnmarshalOptions{}).Unmarshal(data, msg); err != nil {
		return nil, fmt.Errorf("%s: %w", p, err)
	}
	return msg, nil
}

func makeSourceDoc(p string, md protoreflect.MessageDescriptor, msg protoreflect.Message) SourceDoc {
	return SourceDoc{
		name: strings.TrimSuffix(path.Base(p), ".txtpb"),
		path: p,
		desc: md,
		msg:  msg,
	}
}

// stringValues returns the values of a repeated string field.
func stringValues(l protoreflect.List) []string {
	var out []string
	for i := range l.Len() {
		out = append(out, l.Get(i).String())
	}
	return out
}

// enumName returns the name of the value of the enum field f of m, or "" when
// the enum has no value with that number.
func enumName(f protoreflect.FieldDescriptor, m protoreflect.Message) string {
	v := f.Enum().Values().ByNumber(m.Get(f).Enum())
	if v == nil {
		return ""
	}
	return string(v.Name())
}

// oneLine fails when text has a line break, because each text fills one cell
// of a table.
func oneLine(s string) error {
	if strings.ContainsAny(s, "\r\n") {
		return errors.New("has a line break, but an item must fit in one row of a table")
	}
	return nil
}

// checkText checks a text of item i: it fits in one cell of a table, and it
// does not link to the specification, because programs show it.
func checkText(p string, i int, field, text string) error {
	if err := oneLine(text); err != nil {
		return fmt.Errorf("%s: item %d: the field %s %w", p, i+1, field, err)
	}
	if linkRE.MatchString(text) {
		return fmt.Errorf("%s: item %d: the field %s has a Markdown link, but the text of a definition file must not link to the specification", p, i+1, field)
	}
	return nil
}

// checkTexts fails when any text of item has a line break or a Markdown link.
func checkTexts(item string, texts ...string) error {
	for _, s := range texts {
		if err := oneLine(s); err != nil {
			return fmt.Errorf("a text of %s %w", item, err)
		}
		if linkRE.MatchString(s) {
			return fmt.Errorf("a text of %s has a Markdown link, but the text of a definition file must not link to the specification", item)
		}
	}
	return nil
}

// checkRetired checks that no item of the already-unmarshaled list message at
// p uses a retired name. The name of an item is its first field.
func checkRetired(p string, md protoreflect.MessageDescriptor, msg protoreflect.Message) error {
	rf := md.Fields().ByName(RetiredField)
	if rf == nil || rf.Kind() != protoreflect.StringKind || !rf.IsList() {
		return fmt.Errorf("%s: the message %s must have the field %q, which holds the names that no item can take again", p, md.FullName(), retiredSpec.decl)
	}
	retired := map[string]bool{}
	names := msg.Get(rf).List()
	for i := range names.Len() {
		name := names.Get(i).String()
		if retired[name] {
			return fmt.Errorf("%s: the retired name %q is not unique", p, name)
		}
		retired[name] = true
	}
	fields := md.Fields()
	for i := range fields.Len() {
		f := fields.Get(i)
		if !f.IsList() || f.Kind() != protoreflect.MessageKind {
			continue
		}
		items := msg.Get(f).List()
		for j := range items.Len() {
			item := items.Get(j).Message()
			name := itemName(item.Get(f.Message().Fields().Get(0)))
			if retired[name] {
				return fmt.Errorf("%s: item %d of %s: the name %q is retired; give the item another name, because an old program would read it with the meaning of the item that had the name before", p, j+1, f.Name(), name)
			}
		}
	}
	return nil
}

// itemName returns the text of the first field of an item: a string, or a
// number in decimal.
func itemName(v protoreflect.Value) string {
	switch x := v.Interface().(type) {
	case string:
		return x
	case uint32:
		return strconv.FormatUint(uint64(x), 10)
	case int32:
		return strconv.FormatInt(int64(x), 10)
	case uint64:
		return strconv.FormatUint(x, 10)
	case int64:
		return strconv.FormatInt(x, 10)
	}
	return v.String()
}
