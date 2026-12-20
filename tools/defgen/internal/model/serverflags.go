package model

import (
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// FlagKind classifies the value type of a server flag.
type FlagKind int

const (
	// FlagString takes an arbitrary string.
	FlagString FlagKind = iota + 1
	// FlagPath takes a filesystem path.
	FlagPath
	// FlagAddress takes a host:port address.
	FlagAddress
	// FlagBool takes "true" or "false".
	FlagBool
	// FlagLogLevel takes debug, info, warn, or error.
	FlagLogLevel
	// FlagURL takes a URL with a scheme.
	FlagURL
	// FlagInterval takes an INTERVAL literal.
	FlagInterval
	// FlagPeers takes comma-separated node-id=address pairs.
	FlagPeers
)

// AllFlagKinds returns the server flag kinds in declaration order.
func AllFlagKinds() []FlagKind {
	return []FlagKind{FlagString, FlagPath, FlagAddress, FlagBool, FlagLogLevel, FlagURL, FlagInterval, FlagPeers}
}

// ProtoName returns the protobuf enum value name.
func (k FlagKind) ProtoName() string {
	switch k {
	case FlagString:
		return "KIND_STRING"
	case FlagPath:
		return "KIND_PATH"
	case FlagAddress:
		return "KIND_ADDRESS"
	case FlagBool:
		return "KIND_BOOL"
	case FlagLogLevel:
		return "KIND_LOG_LEVEL"
	case FlagURL:
		return "KIND_URL"
	case FlagInterval:
		return "KIND_INTERVAL"
	case FlagPeers:
		return "KIND_PEERS"
	}
	return ""
}

// Cell returns the display name of the kind.
func (k FlagKind) Cell() string {
	switch k {
	case FlagString:
		return "string"
	case FlagPath:
		return "path"
	case FlagAddress:
		return "address"
	case FlagBool:
		return "bool"
	case FlagLogLevel:
		return "log level"
	case FlagURL:
		return "URL"
	case FlagInterval:
		return "interval"
	case FlagPeers:
		return "peers"
	}
	return ""
}

// Ident returns the generated Go constant name.
func (k FlagKind) Ident() string {
	return "Kind" + GoName(strings.TrimPrefix(k.ProtoName(), "KIND_"))
}

// Validate checks that v is a valid value for k.
func (k FlagKind) Validate(v string) error {
	switch k {
	case FlagString, FlagPath:
		return nil
	case FlagAddress:
		return ParseAddress(v)
	case FlagBool:
		_, err := ParseBool(v)
		return err
	case FlagLogLevel:
		return ParseLogLevel(v)
	case FlagURL:
		return ParseURL(v)
	case FlagInterval:
		_, err := ParseInterval(v)
		return err
	case FlagPeers:
		return ParsePeers(v)
	}
	return fmt.Errorf("unknown flag kind %d", k)
}

func parseFlagKind(name string) (FlagKind, bool) {
	for _, k := range AllFlagKinds() {
		if k.ProtoName() == name {
			return k, true
		}
	}
	return 0, false
}

var serverFlagRE = regexp.MustCompile(`^--[a-z][a-z0-9]*(-[a-z0-9]+)*$`)

// ServerFlag is one validated server flag definition.
type ServerFlag struct {
	name        string
	ident       string
	kind        FlagKind
	def         opt.Val[string]
	sameAs      opt.Val[string]
	sameAsIdent string
	description string
	boolValue   bool
	duration    time.Duration
}

// Name returns the flag name with leading "--".
func (f ServerFlag) Name() string { return f.name }

// Ident returns the generated Go variable identifier.
func (f ServerFlag) Ident() string { return f.ident }

// Kind returns the flag value kind.
func (f ServerFlag) Kind() FlagKind { return f.kind }

// Default returns the default value string, if set.
func (f ServerFlag) Default() (string, bool) { return f.def.Get() }

// SameAs returns the target flag name and its Go identifier when the default
// inherits from another flag.
func (f ServerFlag) SameAs() (name, ident string, ok bool) {
	name, ok = f.sameAs.Get()
	if !ok {
		return "", "", false
	}
	return name, f.sameAsIdent, true
}

// Description returns the flag description.
func (f ServerFlag) Description() string { return f.description }

// BoolValue returns the parsed boolean default value.
func (f ServerFlag) BoolValue() bool { return f.boolValue }

// Duration returns the parsed interval default value.
func (f ServerFlag) Duration() time.Duration { return f.duration }

// ServerFlagList is the validated list of server flags.
type ServerFlagList struct {
	path  string
	flags []ServerFlag
}

// Path returns the slash-separated path of defs/serverflags.txtpb.
func (l *ServerFlagList) Path() string { return l.path }

// Flags returns a copy of the validated server flags.
func (l *ServerFlagList) Flags() []ServerFlag { return slices.Clone(l.flags) }

type rawServerFlag struct {
	name        string
	kind        string
	def         string
	sameAs      string
	description string
}

func readServerFlags(root fs.FS, p string, files *protoregistry.Files) (*ServerFlagList, SourceDoc, error) {
	data, md, err := readSource(root, p, files)
	if err != nil {
		return nil, SourceDoc{}, err
	}
	listFields, err := checkFields(md, fieldSpec{"repeated ServerFlag flags", "flags", protoreflect.MessageKind, true}, retiredSpec)
	if err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	ff, err := checkFields(listFields[0].Message(),
		fieldSpec{"string name", "name", protoreflect.StringKind, false},
		fieldSpec{"Kind kind", "kind", protoreflect.EnumKind, false},
		fieldSpec{"string default_value", "default_value", protoreflect.StringKind, false},
		fieldSpec{"string default_same_as", "default_same_as", protoreflect.StringKind, false},
		fieldSpec{"string description", "description", protoreflect.StringKind, false},
	)
	if err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	msg, err := unmarshal(p, md, data)
	if err != nil {
		return nil, SourceDoc{}, err
	}
	var raws []rawServerFlag
	values := msg.Get(listFields[0]).List()
	for i := range values.Len() {
		m := values.Get(i).Message()
		raws = append(raws, rawServerFlag{
			name:        m.Get(ff[0]).String(),
			kind:        enumName(ff[1], m),
			def:         m.Get(ff[2]).String(),
			sameAs:      m.Get(ff[3]).String(),
			description: m.Get(ff[4]).String(),
		})
	}
	flags, err := validateServerFlags(p, raws)
	if err != nil {
		return nil, SourceDoc{}, err
	}
	return &ServerFlagList{path: p, flags: flags}, makeSourceDoc(p, md, msg), nil
}

func flagIdent(name string) string { return GoName(strings.TrimPrefix(name, "--")) }

func validateServerFlags(p string, raws []rawServerFlag) ([]ServerFlag, error) {
	names := make([]string, len(raws))
	byName := map[string]rawServerFlag{}
	for i, f := range raws {
		names[i] = strings.TrimPrefix(f.name, "--")
		byName[f.name] = f
	}
	out := make([]ServerFlag, 0, len(raws))
	for i, rf := range raws {
		if !serverFlagRE.MatchString(rf.name) {
			return nil, fmt.Errorf("%s: item %d: the flag %q must be \"--\" and then lowercase words joined by \"-\"", p, i+1, rf.name)
		}
		kind, ok := parseFlagKind(rf.kind)
		if !ok {
			return nil, fmt.Errorf("%s: item %d: the flag %q has the kind %q, but a flag must have one of the kinds of the enum other than KIND_UNSPECIFIED", p, i+1, rf.name, rf.kind)
		}
		if err := checkText(p, i, "description", rf.description); err != nil {
			return nil, err
		}
		if err := checkText(p, i, "default_value", rf.def); err != nil {
			return nil, err
		}
		if rf.description == "" {
			return nil, fmt.Errorf("%s: item %d: the flag %q has no description; --help shows it", p, i+1, rf.name)
		}
		sf := ServerFlag{
			name:        rf.name,
			ident:       flagIdent(rf.name),
			kind:        kind,
			description: rf.description,
		}
		if rf.sameAs != "" {
			other, ok := byName[rf.sameAs]
			switch {
			case rf.def != "":
				return nil, fmt.Errorf("%s: item %d: the flag %q has both default_value and default_same_as; give one of them", p, i+1, rf.name)
			case !ok || rf.sameAs == rf.name:
				return nil, fmt.Errorf("%s: item %d: the default of the flag %q is the value of %q, which is not another flag of the list", p, i+1, rf.name, rf.sameAs)
			case other.kind != rf.kind:
				return nil, fmt.Errorf("%s: item %d: the default of the flag %q is the value of %q, which has the kind %s, but the flag has the kind %s", p, i+1, rf.name, rf.sameAs, other.kind, rf.kind)
			case other.sameAs != "":
				return nil, fmt.Errorf("%s: item %d: the default of the flag %q is the value of %q, whose default is the value of another flag; name that flag", p, i+1, rf.name, rf.sameAs)
			}
			sf.sameAs = opt.Some(rf.sameAs)
			sf.sameAsIdent = flagIdent(rf.sameAs)
		}
		if rf.def != "" {
			if err := kind.Validate(rf.def); err != nil {
				return nil, fmt.Errorf("%s: item %d: the default value %q of the flag %q is not a value of the kind %s: %w", p, i+1, rf.def, rf.name, rf.kind, err)
			}
			sf.def = opt.Some(rf.def)
			switch kind {
			case FlagBool:
				sf.boolValue, _ = ParseBool(rf.def)
			case FlagInterval:
				sf.duration, _ = ParseInterval(rf.def)
			case FlagString, FlagPath, FlagAddress, FlagLogLevel, FlagURL, FlagPeers:
			}
		}
		out = append(out, sf)
	}
	if err := checkItemNames(p, names, map[string]string{"Item": "the type Item", "All": "the function All"}); err != nil {
		return nil, err
	}
	return out, nil
}

// ParseBool parses a boolean flag value ("true" or "false").
func ParseBool(v string) (bool, error) {
	switch v {
	case "true":
		return true, nil
	case "false":
		return false, nil
	}
	return false, errors.New(`a bool is "true" or "false"`)
}

// ParseLogLevel validates a log level flag value.
func ParseLogLevel(v string) error {
	switch v {
	case "debug", "info", "warn", "error":
		return nil
	}
	return errors.New(`a log level is "debug", "info", "warn", or "error"`)
}

// ParseAddress validates a host:port address with port in [1, 65535].
func ParseAddress(v string) error {
	host, port, err := net.SplitHostPort(v)
	if err != nil {
		return err
	}
	if n, err := strconv.ParseUint(port, 10, 16); host == "" || err != nil || n == 0 {
		return errors.New("an address is a host and a port from 1 to 65535")
	}
	return nil
}

// ParseURL validates a URL with a non-empty scheme.
func ParseURL(v string) error {
	u, err := url.Parse(v)
	if err != nil {
		return err
	}
	if u.Scheme == "" {
		return errors.New("a URL must have a scheme")
	}
	return nil
}

// ParsePeers validates comma-separated "<node-id>=<address>" peer entries.
func ParsePeers(v string) error {
	for peer := range strings.SplitSeq(v, ",") {
		id, addr, ok := strings.Cut(peer, "=")
		if !ok || id == "" {
			return fmt.Errorf("the peer %q is not \"<node-id>=<address>\"", peer)
		}
		if err := ParseAddress(addr); err != nil {
			return fmt.Errorf("the peer %q: %w", peer, err)
		}
	}
	return nil
}

var intervalUnits = map[string]time.Duration{
	"day": 24 * time.Hour, "hour": time.Hour, "minute": time.Minute,
	"second": time.Second, "millisecond": time.Millisecond, "microsecond": time.Microsecond,
}

var intervalNumberRE = regexp.MustCompile(`^-?[0-9]+(\.[0-9]+)?$`)

// ParseInterval reads an INTERVAL literal with microsecond precision.
func ParseInterval(v string) (time.Duration, error) {
	words := strings.Fields(v)
	if len(words) == 0 || len(words)%2 != 0 || strings.Join(words, " ") != v {
		return 0, errors.New("an interval is terms \"<number> <unit>\" separated by one space")
	}
	var total time.Duration
	for i := 0; i < len(words); i += 2 {
		num, unit := words[i], strings.TrimSuffix(words[i+1], "s")
		size, ok := intervalUnits[unit]
		if !ok || !intervalNumberRE.MatchString(num) {
			return 0, fmt.Errorf("the term %q is not a decimal number and one of the units day, hour, minute, second, millisecond, and microsecond", num+" "+words[i+1])
		}
		whole, frac, _ := strings.Cut(strings.TrimPrefix(num, "-"), ".")
		n, err := strconv.ParseInt(whole, 10, 64)
		if err != nil {
			return 0, err
		}
		d := time.Duration(n) * size
		for _, c := range frac {
			size /= 10
			if size == 0 || size%time.Microsecond != 0 {
				return 0, fmt.Errorf("the term %q is finer than a microsecond", num+" "+words[i+1])
			}
			d += time.Duration(c-'0') * size
		}
		if strings.HasPrefix(num, "-") {
			d = -d
		}
		total += d
	}
	return total, nil
}
