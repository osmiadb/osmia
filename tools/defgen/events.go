package main

import (
	"bytes"
	"fmt"
	"go/token"
	"go/types"
	"io/fs"
	"path"
	"regexp"
	"strconv"
	"strings"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// eventList is the list of log events.
type eventList struct {
	path string
	code []byte // the Go code of the package, before gofmt
}

func (l *eventList) goFiles() (outputs, error) {
	src, err := formatGo(l.path, l.code)
	if err != nil {
		return nil, err
	}
	return outputs{path.Join(listGoDir, "events", "zz_generated.go"): src}, nil
}

// event is one item of the list of log events.
type event struct {
	name        string
	level       string // the name of the value of the enum, such as "LEVEL_INFO"
	message     string
	description string
	fields      []eventField
}

// eventField is one field of the line of an event.
type eventField struct {
	name     string
	note     string
	typ      string // the name of the value of the enum, such as "TYPE_STRING"
	optional bool
}

// fieldType is a JSON type that the value of a field can have.
type fieldType struct {
	cell   string // the name of the type in Go comments
	goType string // the Go type of the parameter
	value  string // the Go expression of the slog.Value, with %s for the parameter
}

// fieldTypes holds the types that a field can have. A text has the type
// dberr.Msg, so that the code that builds a line passes no raw string to it:
// tools/msgcheck checks each call of dberr.Sprintf, which makes a dberr.Msg.
var fieldTypes = map[string]fieldType{
	"TYPE_STRING":           {cell: "string", goType: "dberr.Msg", value: "slog.StringValue(dberr.Msg.String(%s))"},
	"TYPE_UNSIGNED_INTEGER": {cell: "unsigned integer", goType: "uint64", value: "slog.Uint64Value(%s)"},
	"TYPE_OBJECT":           {cell: "object", goType: "[]slog.Attr", value: "slog.GroupValue(%s...)"},
	"TYPE_STRING_ARRAY":     {cell: "string array", goType: "[]dberr.Msg", value: "slog.AnyValue(msgStrings(%s))"},
}

// eventLevel is a level that an event can have.
type eventLevel struct {
	cell string // the name of the level in Go comments
	code string // the Go expression of the level
}

// eventLevels holds the levels that an event can have. The list holds only the
// events at the level info or higher.
var eventLevels = map[string]eventLevel{
	"LEVEL_INFO":  {cell: "info", code: "slog.LevelInfo"},
	"LEVEL_WARN":  {cell: "warn", code: "slog.LevelWarn"},
	"LEVEL_ERROR": {cell: "error", code: "slog.LevelError"},
}

// auditEvent is the event of an audit line. An audit line is a line at the
// level info.
const auditEvent = "audit"

// fieldNameRE matches the name of a field of a line. The name is lowercase
// letters and "_". Each part between the "_" becomes one word of the name of a
// Go parameter.
var fieldNameRE = regexp.MustCompile(`^[a-z]+(_[a-z]+)*$`)

// fieldSpec is a field that a message of a schema must have.
type fieldSpec struct {
	decl string // the declaration of the field, such as "string name"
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

// readEvents reads the list of log events. Its Go package has one function
// for each event, whose parameters are the fields of the event.
func readEvents(root fs.FS, p string, files *protoregistry.Files) (source, error) {
	data, md, err := readSource(root, p, files)
	if err != nil {
		return nil, err
	}
	listFields, err := checkFields(md, fieldSpec{"repeated Event events", "events", protoreflect.MessageKind, true}, retiredSpec)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", p, err)
	}
	eventFields, err := checkFields(listFields[0].Message(),
		fieldSpec{"string name", "name", protoreflect.StringKind, false},
		fieldSpec{"Level level", "level", protoreflect.EnumKind, false},
		fieldSpec{"string message", "message", protoreflect.StringKind, false},
		fieldSpec{"string description", "description", protoreflect.StringKind, false},
		fieldSpec{"repeated Field fields", "fields", protoreflect.MessageKind, true},
	)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", p, err)
	}
	fieldFields, err := checkFields(eventFields[4].Message(),
		fieldSpec{"string name", "name", protoreflect.StringKind, false},
		fieldSpec{"string note", "note", protoreflect.StringKind, false},
		fieldSpec{"Type type", "type", protoreflect.EnumKind, false},
		fieldSpec{"bool optional", "optional", protoreflect.BoolKind, false},
	)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", p, err)
	}
	msg, err := unmarshal(p, md, data)
	if err != nil {
		return nil, err
	}

	var events []event
	values := msg.Get(listFields[0]).List()
	for i := range values.Len() {
		m := values.Get(i).Message()
		e := event{
			name:        m.Get(eventFields[0]).String(),
			message:     m.Get(eventFields[2]).String(),
			description: m.Get(eventFields[3]).String(),
		}
		e.level = enumName(eventFields[1], m)
		fs := m.Get(eventFields[4]).List()
		for j := range fs.Len() {
			f := fs.Get(j).Message()
			e.fields = append(e.fields, eventField{
				name:     f.Get(fieldFields[0]).String(),
				note:     f.Get(fieldFields[1]).String(),
				typ:      enumName(fieldFields[2], f),
				optional: f.Get(fieldFields[3]).Bool(),
			})
		}
		events = append(events, e)
	}
	if err := checkEvents(p, events); err != nil {
		return nil, err
	}

	return &eventList{path: p, code: eventsCode(p, events)}, nil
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

// checkEvents checks the rules that every event of the list must follow.
func checkEvents(p string, events []event) error {
	names := make([]string, len(events))
	for i, e := range events {
		names[i] = e.name
	}
	if err := checkItemNames(p, names, map[string]string{"Record": "the type Record"}); err != nil {
		return err
	}
	audit := false
	for i, e := range events {
		if _, ok := eventLevels[e.level]; !ok {
			return fmt.Errorf("%s: item %d: the event %q has the level %q, but the level of an event must be LEVEL_INFO, LEVEL_WARN, or LEVEL_ERROR", p, i+1, e.name, e.level)
		}
		if err := checkMessage(p, i, e); err != nil {
			return err
		}
		if e.description == "" {
			return fmt.Errorf("%s: item %d: the event %q has no description", p, i+1, e.name)
		}
		if err := checkText(p, i, "description", e.description); err != nil {
			return err
		}
		seen := map[string]bool{}
		params := map[string]string{}
		for _, f := range e.fields {
			if !fieldNameRE.MatchString(f.name) {
				return fmt.Errorf("%s: item %d: the field %q of the event %q must be lowercase letters, with one \"_\" between them", p, i+1, f.name, e.name)
			}
			if seen[f.name] {
				return fmt.Errorf("%s: item %d: the event %q has the field %q twice", p, i+1, e.name, f.name)
			}
			seen[f.name] = true
			param := paramName(f.name)
			if other, ok := params[param]; ok {
				return fmt.Errorf("%s: item %d: the fields %q and %q of the event %q give the same Go parameter %s", p, i+1, other, f.name, e.name, param)
			}
			params[param] = f.name
			if _, ok := fieldTypes[f.typ]; !ok {
				return fmt.Errorf("%s: item %d: the field %q of the event %q has the type %q, but the type of a field must be TYPE_STRING, TYPE_UNSIGNED_INTEGER, TYPE_OBJECT, or TYPE_STRING_ARRAY", p, i+1, f.name, e.name, f.typ)
			}
			if f.optional && f.note == "" {
				return fmt.Errorf("%s: item %d: the field %q of the event %q is optional, but it has no note that says when the line does not have it", p, i+1, f.name, e.name)
			}
			if err := checkText(p, i, "note of the field "+f.name, f.note); err != nil {
				return err
			}
		}
		if e.name == auditEvent {
			audit = true
			if e.level != "LEVEL_INFO" {
				return fmt.Errorf("%s: item %d: the event %q has the level %s, but an audit line is at the level LEVEL_INFO", p, i+1, e.name, e.level)
			}
		}
	}
	if !audit {
		return fmt.Errorf("%s: the list has no event %q, but an audit line has this event", p, auditEvent)
	}
	return nil
}

// checkMessage checks the message of event e, item i. A line shows the message
// as it is, so the message follows the style of the message of an error: it
// starts with a lowercase letter and does not end with a period.
func checkMessage(p string, i int, e event) error {
	if e.message == "" {
		return fmt.Errorf("%s: item %d: the event %q has no message", p, i+1, e.name)
	}
	if err := checkText(p, i, "message", e.message); err != nil {
		return err
	}
	if c := e.message[0]; c < 'a' || c > 'z' {
		return fmt.Errorf("%s: item %d: the message %q of the event %q must start with a lowercase letter", p, i+1, e.message, e.name)
	}
	if strings.HasSuffix(e.message, ".") {
		return fmt.Errorf("%s: item %d: the message %q of the event %q must not end with a period", p, i+1, e.message, e.name)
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

// paramName returns the name of the Go parameter for a field. The name of a
// field is lowercase words with "_" between them. Each word after the first
// starts with an uppercase letter, and the word "id" after the first is "ID".
// A name that is a Go keyword or a predeclared identifier, or that hides a
// name that the body of the function uses, gets "_" at the end.
func paramName(field string) string {
	parts := strings.Split(field, "_")
	for i := 1; i < len(parts); i++ {
		if parts[i] == "id" {
			parts[i] = "ID"
		} else {
			parts[i] = strings.ToUpper(parts[i][:1]) + parts[i][1:]
		}
	}
	name := strings.Join(parts, "")
	if token.IsKeyword(name) || types.Universe.Lookup(name) != nil || bodyNames[name] {
		name += "_"
	}
	return name
}

// bodyNames are the names that the body of a generated function uses, other
// than its parameters.
var bodyNames = map[string]bool{"slog": true, "slices": true, "dberr": true, "msgStrings": true, "r": true}

// eventsCode returns the Go code of the package of the list of log events.
// Code outside the package cannot make a Record other than the zero value, so
// it can make a record only of an event of the list, with the fields of that
// event.
func eventsCode(p string, events []event) []byte {
	usesMsg, usesMsgs := false, false
	for _, e := range events {
		for _, f := range e.fields {
			usesMsg = usesMsg || strings.Contains(fieldTypes[f.typ].goType, "dberr.")
			usesMsgs = usesMsgs || f.typ == "TYPE_STRING_ARRAY"
		}
	}
	dberrImport := ""
	if usesMsg {
		dberrImport = "\n\t\"github.com/osmiadb/osmia/internal/dberr\"\n"
	}
	var b bytes.Buffer
	fmt.Fprintf(&b, "// Code generated by tools/defgen from %s. DO NOT EDIT.\n\n", p)
	fmt.Fprintf(&b, `// Package events holds the log events. A line at the level info or higher
// has one of these events. Each event has one function, whose parameters are
// the fields of the event, in the order of the list.
package events

import (
	"log/slog"
	"slices"
%s)

// Record is the content of one line of a log event: the event, its level,
// its message, and the values of its fields. Code outside this package can
// make only the zero value, which has no event.
type Record struct {
	event   string
	level   slog.Level
	message string
	fields  []slog.Attr
}

// Event returns the name of the event. It is "" for the zero value.
func (r Record) Event() string { return r.event }

// Level returns the level of the line.
func (r Record) Level() slog.Level { return r.level }

// Message returns the fixed text of the key "message" of the line. It is ""
// for the zero value.
func (r Record) Message() string { return r.message }

// Fields returns the fields of the line, in the order of the list. It does
// not have an optional field that the record leaves out.
func (r Record) Fields() []slog.Attr { return slices.Clone(r.fields) }
`, dberrImport)
	if usesMsgs {
		b.WriteString(`
// msgStrings returns the texts of ms, and nil for nil.
func msgStrings(ms []dberr.Msg) []string {
	if ms == nil {
		return nil
	}
	s := make([]string, len(ms))
	for i, m := range ms {
		s[i] = m.String()
	}
	return s
}
`)
	}
	for _, e := range events {
		level := eventLevels[e.level]
		fmt.Fprintf(&b, "\n// %s returns a record of the event %s, at the level %s.\n//\n// When: %s.\n//\n// Message: %q.\n", goName(e.name), e.name, level.cell, e.description, e.message)
		var params, types []string
		optional := false
		for _, f := range e.fields {
			t := fieldTypes[f.typ]
			fmt.Fprintf(&b, "//\n// Field %s (%s)", f.name, t.cell)
			if f.note != "" {
				fmt.Fprintf(&b, ": %s", f.note)
			}
			b.WriteString(".")
			goType := t.goType
			if f.optional {
				goType = "*" + goType
				optional = true
				b.WriteString(" A nil value leaves the field out of the line.")
			}
			b.WriteString("\n")
			// Consecutive parameters of one type share the type.
			if n := len(params); n > 0 && types[n-1] == goType {
				params[n-1] = strings.TrimSuffix(params[n-1], " "+goType) + ", " + paramName(f.name) + " " + goType
				continue
			}
			params = append(params, paramName(f.name)+" "+goType)
			types = append(types, goType)
		}
		fmt.Fprintf(&b, "func %s(%s) Record {\n", goName(e.name), strings.Join(params, ", "))
		head := fmt.Sprintf("Record{event: %s, level: %s, message: %s", strconv.Quote(e.name), level.code, strconv.Quote(e.message))
		if !optional {
			var attrs []string
			for _, f := range e.fields {
				attrs = append(attrs, strings.TrimPrefix(fieldAttr(f, paramName(f.name)), "slog.Attr"))
			}
			if len(attrs) > 0 {
				head += fmt.Sprintf(", fields: []slog.Attr{%s}", strings.Join(attrs, ", "))
			}
			fmt.Fprintf(&b, "\treturn %s}\n}\n", head)
			continue
		}
		fmt.Fprintf(&b, "\tr := %s}\n", head)
		for _, f := range e.fields {
			param := paramName(f.name)
			if f.optional {
				fmt.Fprintf(&b, "\tif %s != nil {\n\t\tr.fields = append(r.fields, %s)\n\t}\n", param, fieldAttr(f, "*"+param))
			} else {
				fmt.Fprintf(&b, "\tr.fields = append(r.fields, %s)\n", fieldAttr(f, param))
			}
		}
		b.WriteString("\treturn r\n}\n")
	}
	return b.Bytes()
}

// fieldAttr returns the Go expression of the slog.Attr of a field, whose value
// is the Go expression v.
func fieldAttr(f eventField, v string) string {
	return fmt.Sprintf("slog.Attr{Key: %s, Value: %s}", strconv.Quote(f.name), fmt.Sprintf(fieldTypes[f.typ].value, v))
}
