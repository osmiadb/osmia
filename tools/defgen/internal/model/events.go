package model

import (
	"fmt"
	"io/fs"
	"regexp"
	"slices"
	"strings"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

const auditEvent = "audit"

var fieldNameRE = regexp.MustCompile(`^[a-z]+(_[a-z]+)*$`)

// EventLevel classifies the severity level of a log event.
type EventLevel int

const (
	// EventLevelInfo is the info log level.
	EventLevelInfo EventLevel = iota + 1
	// EventLevelWarn is the warn log level.
	EventLevelWarn
	// EventLevelError is the error log level.
	EventLevelError
)

// Cell returns the lowercase level name used in docs and comments.
func (l EventLevel) Cell() string {
	switch l {
	case EventLevelInfo:
		return "info"
	case EventLevelWarn:
		return "warn"
	case EventLevelError:
		return "error"
	}
	return ""
}

func parseEventLevel(name string) (EventLevel, bool) {
	switch name {
	case "LEVEL_INFO":
		return EventLevelInfo, true
	case "LEVEL_WARN":
		return EventLevelWarn, true
	case "LEVEL_ERROR":
		return EventLevelError, true
	}
	return 0, false
}

// EventFieldType classifies the JSON/Go type of a log event field.
type EventFieldType int

const (
	// EventFieldString is a typed dberr.Msg string field.
	EventFieldString EventFieldType = iota + 1
	// EventFieldUint is a uint64 field.
	EventFieldUint
	// EventFieldObject is a []slog.Attr object field.
	EventFieldObject
	// EventFieldStringArray is a []dberr.Msg string array field.
	EventFieldStringArray
)

func parseEventFieldType(name string) (EventFieldType, bool) {
	switch name {
	case "TYPE_STRING":
		return EventFieldString, true
	case "TYPE_UNSIGNED_INTEGER":
		return EventFieldUint, true
	case "TYPE_OBJECT":
		return EventFieldObject, true
	case "TYPE_STRING_ARRAY":
		return EventFieldStringArray, true
	}
	return 0, false
}

// EventField is one validated field on a log event.
type EventField struct {
	name     string
	note     string
	typ      EventFieldType
	optional bool
}

// Name returns the snake_case field key.
func (f EventField) Name() string { return f.name }

// Note returns the field note.
func (f EventField) Note() string { return f.note }

// Type returns the field type.
func (f EventField) Type() EventFieldType { return f.typ }

// Optional reports whether the field may be omitted.
func (f EventField) Optional() bool { return f.optional }

// EventDef is one validated log event definition.
type EventDef struct {
	name        string
	ident       string
	level       EventLevel
	message     string
	description string
	fields      []EventField
}

// Name returns the event name.
func (e EventDef) Name() string { return e.name }

// Ident returns the generated Go constructor function name.
func (e EventDef) Ident() string { return e.ident }

// Level returns the event severity level.
func (e EventDef) Level() EventLevel { return e.level }

// Message returns the fixed message text.
func (e EventDef) Message() string { return e.message }

// Description returns when the event is emitted.
func (e EventDef) Description() string { return e.description }

// Fields returns a copy of the event fields in list order.
func (e EventDef) Fields() []EventField { return slices.Clone(e.fields) }

// EventList is the validated list of log events.
type EventList struct {
	path   string
	events []EventDef
}

// Path returns the slash-separated path of defs/events.txtpb.
func (l *EventList) Path() string { return l.path }

// Events returns a copy of the validated events in list order.
func (l *EventList) Events() []EventDef {
	out := make([]EventDef, len(l.events))
	for i, e := range l.events {
		e.fields = slices.Clone(e.fields)
		out[i] = e
	}
	return out
}

type rawEvent struct {
	name        string
	level       string
	message     string
	description string
	fields      []rawEventField
}

type rawEventField struct {
	name     string
	note     string
	typ      string
	optional bool
}

func readEvents(root fs.FS, p string, files *protoregistry.Files) (*EventList, SourceDoc, error) {
	data, md, err := readSource(root, p, files)
	if err != nil {
		return nil, SourceDoc{}, err
	}
	listFields, err := checkFields(md, fieldSpec{"repeated Event events", "events", protoreflect.MessageKind, true}, retiredSpec)
	if err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	eventFields, err := checkFields(listFields[0].Message(),
		fieldSpec{"string name", "name", protoreflect.StringKind, false},
		fieldSpec{"Level level", "level", protoreflect.EnumKind, false},
		fieldSpec{"string message", "message", protoreflect.StringKind, false},
		fieldSpec{"string description", "description", protoreflect.StringKind, false},
		fieldSpec{"repeated Field fields", "fields", protoreflect.MessageKind, true},
	)
	if err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	fieldFields, err := checkFields(eventFields[4].Message(),
		fieldSpec{"string name", "name", protoreflect.StringKind, false},
		fieldSpec{"string note", "note", protoreflect.StringKind, false},
		fieldSpec{"Type type", "type", protoreflect.EnumKind, false},
		fieldSpec{"bool optional", "optional", protoreflect.BoolKind, false},
	)
	if err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	msg, err := unmarshal(p, md, data)
	if err != nil {
		return nil, SourceDoc{}, err
	}

	var raws []rawEvent
	values := msg.Get(listFields[0]).List()
	for i := range values.Len() {
		m := values.Get(i).Message()
		re := rawEvent{
			name:        m.Get(eventFields[0]).String(),
			level:       enumName(eventFields[1], m),
			message:     m.Get(eventFields[2]).String(),
			description: m.Get(eventFields[3]).String(),
		}
		fs := m.Get(eventFields[4]).List()
		for j := range fs.Len() {
			f := fs.Get(j).Message()
			re.fields = append(re.fields, rawEventField{
				name:     f.Get(fieldFields[0]).String(),
				note:     f.Get(fieldFields[1]).String(),
				typ:      enumName(fieldFields[2], f),
				optional: f.Get(fieldFields[3]).Bool(),
			})
		}
		raws = append(raws, re)
	}
	events, err := validateEvents(p, raws)
	if err != nil {
		return nil, SourceDoc{}, err
	}
	return &EventList{path: p, events: events}, makeSourceDoc(p, md, msg), nil
}

func validateEvents(p string, raws []rawEvent) ([]EventDef, error) {
	names := make([]string, len(raws))
	for i, e := range raws {
		names[i] = e.name
	}
	if err := checkItemNames(p, names, map[string]string{"Record": "the type Record"}); err != nil {
		return nil, err
	}
	audit := false
	out := make([]EventDef, 0, len(raws))
	for i, e := range raws {
		level, ok := parseEventLevel(e.level)
		if !ok {
			return nil, fmt.Errorf("%s: item %d: the event %q has the level %q, but the level of an event must be LEVEL_INFO, LEVEL_WARN, or LEVEL_ERROR", p, i+1, e.name, e.level)
		}
		if err := checkEventMessage(p, i, e); err != nil {
			return nil, err
		}
		if e.description == "" {
			return nil, fmt.Errorf("%s: item %d: the event %q has no description", p, i+1, e.name)
		}
		if err := checkText(p, i, "description", e.description); err != nil {
			return nil, err
		}
		seen := map[string]bool{}
		params := map[string]string{}
		fields := make([]EventField, 0, len(e.fields))
		for _, f := range e.fields {
			if !fieldNameRE.MatchString(f.name) {
				return nil, fmt.Errorf("%s: item %d: the field %q of the event %q must be lowercase letters, with one \"_\" between them", p, i+1, f.name, e.name)
			}
			if seen[f.name] {
				return nil, fmt.Errorf("%s: item %d: the event %q has the field %q twice", p, i+1, e.name, f.name)
			}
			seen[f.name] = true
			param := ParamName(f.name)
			if other, ok := params[param]; ok {
				return nil, fmt.Errorf("%s: item %d: the fields %q and %q of the event %q give the same Go parameter %s", p, i+1, other, f.name, e.name, param)
			}
			params[param] = f.name
			ft, ok := parseEventFieldType(f.typ)
			if !ok {
				return nil, fmt.Errorf("%s: item %d: the field %q of the event %q has the type %q, but the type of a field must be TYPE_STRING, TYPE_UNSIGNED_INTEGER, TYPE_OBJECT, or TYPE_STRING_ARRAY", p, i+1, f.name, e.name, f.typ)
			}
			if f.optional && f.note == "" {
				return nil, fmt.Errorf("%s: item %d: the field %q of the event %q is optional, but it has no note that says when the line does not have it", p, i+1, f.name, e.name)
			}
			if err := checkText(p, i, "note of the field "+f.name, f.note); err != nil {
				return nil, err
			}
			fields = append(fields, EventField{name: f.name, note: f.note, typ: ft, optional: f.optional})
		}
		if e.name == auditEvent {
			audit = true
			if level != EventLevelInfo {
				return nil, fmt.Errorf("%s: item %d: the event %q has the level %s, but an audit line is at the level LEVEL_INFO", p, i+1, e.name, e.level)
			}
		}
		out = append(out, EventDef{
			name:        e.name,
			ident:       GoName(e.name),
			level:       level,
			message:     e.message,
			description: e.description,
			fields:      fields,
		})
	}
	if !audit {
		return nil, fmt.Errorf("%s: the list has no event %q, but an audit line has this event", p, auditEvent)
	}
	return out, nil
}

func checkEventMessage(p string, i int, e rawEvent) error {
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
