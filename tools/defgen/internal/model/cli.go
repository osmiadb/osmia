package model

import (
	"fmt"
	"io/fs"
	"regexp"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/opt"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// CLICommandKind classifies what a CLI command touches.
type CLICommandKind int

const (
	// CLICommandRemote talks to a running server over RPC.
	CLICommandRemote CLICommandKind = iota + 1
	// CLICommandLocal operates on local server files or state.
	CLICommandLocal
	// CLICommandFiles operates on standalone files.
	CLICommandFiles
	// CLICommandBinary inspects or reports binary metadata.
	CLICommandBinary
)

// AllCLICommandKinds returns the command kinds in enum declaration order.
func AllCLICommandKinds() []CLICommandKind {
	return []CLICommandKind{CLICommandRemote, CLICommandLocal, CLICommandFiles, CLICommandBinary}
}

// Ident returns the generated Go constant identifier.
func (k CLICommandKind) Ident() string {
	switch k {
	case CLICommandRemote:
		return "CommandKindRemote"
	case CLICommandLocal:
		return "CommandKindLocal"
	case CLICommandFiles:
		return "CommandKindFiles"
	case CLICommandBinary:
		return "CommandKindBinary"
	}
	return ""
}

// Cell returns the lowercase string returned by String() in generated code.
func (k CLICommandKind) Cell() string {
	switch k {
	case CLICommandRemote:
		return "remote"
	case CLICommandLocal:
		return "local"
	case CLICommandFiles:
		return "files"
	case CLICommandBinary:
		return "binary"
	}
	return ""
}

// ProtoName returns the protobuf enum value name.
func (k CLICommandKind) ProtoName() string {
	switch k {
	case CLICommandRemote:
		return "KIND_REMOTE"
	case CLICommandLocal:
		return "KIND_LOCAL"
	case CLICommandFiles:
		return "KIND_FILES"
	case CLICommandBinary:
		return "KIND_BINARY"
	}
	return ""
}

func parseCLICommandKind(v string) (CLICommandKind, bool) {
	for _, k := range AllCLICommandKinds() {
		if k.ProtoName() == v {
			return k, true
		}
	}
	return 0, false
}

// CLIOptionScope classifies which CLI commands accept a common option.
type CLIOptionScope int

const (
	// CLIOptionScopeRemote applies to remote commands.
	CLIOptionScopeRemote CLIOptionScope = iota + 1
	// CLIOptionScopeLocal applies to local commands.
	CLIOptionScopeLocal
)

// AllCLIOptionScopes returns the option scopes in enum declaration order.
func AllCLIOptionScopes() []CLIOptionScope {
	return []CLIOptionScope{CLIOptionScopeRemote, CLIOptionScopeLocal}
}

// Ident returns the generated Go constant identifier.
func (s CLIOptionScope) Ident() string {
	switch s {
	case CLIOptionScopeRemote:
		return "OptionScopeRemote"
	case CLIOptionScopeLocal:
		return "OptionScopeLocal"
	}
	return ""
}

// Cell returns the lowercase string returned by String() in generated code.
func (s CLIOptionScope) Cell() string {
	switch s {
	case CLIOptionScopeRemote:
		return "remote"
	case CLIOptionScopeLocal:
		return "local"
	}
	return ""
}

// ProtoName returns the protobuf enum value name.
func (s CLIOptionScope) ProtoName() string {
	switch s {
	case CLIOptionScopeRemote:
		return "SCOPE_REMOTE"
	case CLIOptionScopeLocal:
		return "SCOPE_LOCAL"
	}
	return ""
}

func parseCLIOptionScope(v string) (CLIOptionScope, bool) {
	for _, s := range AllCLIOptionScopes() {
		if s.ProtoName() == v {
			return s, true
		}
	}
	return 0, false
}

// CLIOptionKind classifies the value type of a common CLI option.
type CLIOptionKind int

const (
	// CLIOptionKindString takes a string value.
	CLIOptionKindString CLIOptionKind = iota + 1
	// CLIOptionKindPath takes a filesystem path.
	CLIOptionKindPath
	// CLIOptionKindAddress takes a host:port address.
	CLIOptionKindAddress
	// CLIOptionKindBool takes "true" or "false".
	CLIOptionKindBool
)

// AllCLIOptionKinds returns the option kinds in enum declaration order.
func AllCLIOptionKinds() []CLIOptionKind {
	return []CLIOptionKind{CLIOptionKindString, CLIOptionKindPath, CLIOptionKindAddress, CLIOptionKindBool}
}

// Ident returns the generated Go constant identifier.
func (k CLIOptionKind) Ident() string {
	switch k {
	case CLIOptionKindString:
		return "OptionKindString"
	case CLIOptionKindPath:
		return "OptionKindPath"
	case CLIOptionKindAddress:
		return "OptionKindAddress"
	case CLIOptionKindBool:
		return "OptionKindBool"
	}
	return ""
}

// Cell returns the lowercase string returned by String() in generated code.
func (k CLIOptionKind) Cell() string {
	switch k {
	case CLIOptionKindString:
		return "string"
	case CLIOptionKindPath:
		return "path"
	case CLIOptionKindAddress:
		return "address"
	case CLIOptionKindBool:
		return "bool"
	}
	return ""
}

// ProtoName returns the protobuf enum value name.
func (k CLIOptionKind) ProtoName() string {
	switch k {
	case CLIOptionKindString:
		return "KIND_STRING"
	case CLIOptionKindPath:
		return "KIND_PATH"
	case CLIOptionKindAddress:
		return "KIND_ADDRESS"
	case CLIOptionKindBool:
		return "KIND_BOOL"
	}
	return ""
}

func (k CLIOptionKind) flagKind() FlagKind {
	switch k {
	case CLIOptionKindString:
		return FlagString
	case CLIOptionKindPath:
		return FlagPath
	case CLIOptionKindAddress:
		return FlagAddress
	case CLIOptionKindBool:
		return FlagBool
	}
	return 0
}

func parseCLIOptionKind(v string) (CLIOptionKind, bool) {
	for _, k := range AllCLIOptionKinds() {
		if k.ProtoName() == v {
			return k, true
		}
	}
	return 0, false
}

var (
	cliCommandRE  = regexp.MustCompile(`^[a-z][a-z0-9]*(-[a-z0-9]+)*( [a-z][a-z0-9]*(-[a-z0-9]+)*)*$`)
	cliArgumentRE = regexp.MustCompile(`^<[a-z][a-z0-9]*(-[a-z0-9]+)*>(\.\.\.)?$`)
	cliEnvRE      = regexp.MustCompile(`^OSMIA_[A-Z][A-Z0-9]*(_[A-Z0-9]+)*$`)
)

// CLICommand is one validated CLI command.
type CLICommand struct {
	name            string
	ident           string
	arguments       []string
	kind            CLICommandKind
	serverState     string
	description     string
	noCommonOptions bool
}

// Name returns the command words joined by one space.
func (c CLICommand) Name() string { return c.name }

// Ident returns the generated Go variable identifier.
func (c CLICommand) Ident() string { return c.ident }

// Arguments returns a copy of the positional arguments.
func (c CLICommand) Arguments() []string { return slices.Clone(c.arguments) }

// Kind returns the command kind.
func (c CLICommand) Kind() CLICommandKind { return c.kind }

// ServerState returns the required server state for local commands, or "".
func (c CLICommand) ServerState() string { return c.serverState }

// Description returns the command description.
func (c CLICommand) Description() string { return c.description }

// NoCommonOptions reports whether the command accepts no common options.
func (c CLICommand) NoCommonOptions() bool { return c.noCommonOptions }

// CLIOption is one validated common CLI option.
type CLIOption struct {
	name        string
	ident       string
	env         string
	scope       CLIOptionScope
	kind        CLIOptionKind
	def         opt.Val[string]
	defText     string
	description string
}

// Name returns the flag name with leading "--".
func (o CLIOption) Name() string { return o.name }

// Ident returns the generated Go variable identifier.
func (o CLIOption) Ident() string { return o.ident }

// Env returns the environment variable name.
func (o CLIOption) Env() string { return o.env }

// Scope returns the command scope taking this option.
func (o CLIOption) Scope() CLIOptionScope { return o.scope }

// Kind returns the option value kind.
func (o CLIOption) Kind() CLIOptionKind { return o.kind }

// Default returns the fixed default value, if set.
func (o CLIOption) Default() (string, bool) { return o.def.Get() }

// DefaultText returns the prose default description, or "".
func (o CLIOption) DefaultText() string { return o.defText }

// Description returns the option description.
func (o CLIOption) Description() string { return o.description }

// CLIExitCode is one validated CLI exit code.
type CLIExitCode struct {
	code      uint64
	meaning   string
	goRuntime bool
}

// Code returns the numeric exit code.
func (c CLIExitCode) Code() uint64 { return c.code }

// Meaning returns when the CLI exits with this code.
func (c CLIExitCode) Meaning() string { return c.meaning }

// GoRuntime reports whether the exit code belongs only to the Go runtime.
func (c CLIExitCode) GoRuntime() bool { return c.goRuntime }

// CLIList is the validated CLI commands, common options, and exit codes list.
type CLIList struct {
	path      string
	commands  []CLICommand
	options   []CLIOption
	exitCodes []CLIExitCode
}

// Path returns the slash-separated path of defs/cli.txtpb.
func (l CLIList) Path() string { return l.path }

// Commands returns a copy of the validated commands.
func (l CLIList) Commands() []CLICommand {
	out := make([]CLICommand, len(l.commands))
	for i, c := range l.commands {
		c.arguments = slices.Clone(c.arguments)
		out[i] = c
	}
	return out
}

// Options returns a copy of the validated options.
func (l CLIList) Options() []CLIOption { return slices.Clone(l.options) }

// ExitCodes returns a copy of the validated exit codes.
func (l CLIList) ExitCodes() []CLIExitCode { return slices.Clone(l.exitCodes) }

func cliCommandIdent(name string) string {
	return "Command" + GoName(strings.ReplaceAll(name, " ", "-"))
}

func cliOptionIdent(name string) string {
	return "Option" + GoName(strings.TrimPrefix(name, "--"))
}

type rawCLICommand struct {
	name            string
	arguments       []string
	kind            string
	serverState     string
	description     string
	noCommonOptions bool
}

type rawCLIOption struct {
	name        string
	env         string
	scope       string
	kind        string
	def         string
	defText     string
	description string
}

func readCLI(root fs.FS, p string, files *protoregistry.Files) (*CLIList, SourceDoc, error) {
	data, md, err := readSource(root, p, files)
	if err != nil {
		return nil, SourceDoc{}, err
	}
	lf, err := checkFields(md,
		fieldSpec{"repeated CliCommand commands", "commands", protoreflect.MessageKind, true},
		fieldSpec{"repeated CliOption options", "options", protoreflect.MessageKind, true},
		fieldSpec{"repeated CliExitCode exit_codes", "exit_codes", protoreflect.MessageKind, true},
		retiredSpec,
	)
	if err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	cf, err := checkFields(lf[0].Message(),
		fieldSpec{"string name", "name", protoreflect.StringKind, false},
		fieldSpec{"repeated string arguments", "arguments", protoreflect.StringKind, true},
		fieldSpec{"Kind kind", "kind", protoreflect.EnumKind, false},
		fieldSpec{"string server_state", "server_state", protoreflect.StringKind, false},
		fieldSpec{"string description", "description", protoreflect.StringKind, false},
		fieldSpec{"bool no_common_options", "no_common_options", protoreflect.BoolKind, false},
	)
	if err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	of, err := checkFields(lf[1].Message(),
		fieldSpec{"string name", "name", protoreflect.StringKind, false},
		fieldSpec{"string env", "env", protoreflect.StringKind, false},
		fieldSpec{"Scope scope", "scope", protoreflect.EnumKind, false},
		fieldSpec{"Kind kind", "kind", protoreflect.EnumKind, false},
		fieldSpec{"string default_value", "default_value", protoreflect.StringKind, false},
		fieldSpec{"string default_text", "default_text", protoreflect.StringKind, false},
		fieldSpec{"string description", "description", protoreflect.StringKind, false},
	)
	if err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	ef, err := checkFields(lf[2].Message(),
		fieldSpec{"uint32 code", "code", protoreflect.Uint32Kind, false},
		fieldSpec{"string meaning", "meaning", protoreflect.StringKind, false},
		fieldSpec{"bool go_runtime", "go_runtime", protoreflect.BoolKind, false},
	)
	if err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	msg, err := unmarshal(p, md, data)
	if err != nil {
		return nil, SourceDoc{}, err
	}

	var rawCmds []rawCLICommand
	commands := msg.Get(lf[0]).List()
	for i := range commands.Len() {
		m := commands.Get(i).Message()
		rawCmds = append(rawCmds, rawCLICommand{
			name:            m.Get(cf[0]).String(),
			arguments:       stringValues(m.Get(cf[1]).List()),
			kind:            enumName(cf[2], m),
			serverState:     m.Get(cf[3]).String(),
			description:     m.Get(cf[4]).String(),
			noCommonOptions: m.Get(cf[5]).Bool(),
		})
	}
	var rawOpts []rawCLIOption
	options := msg.Get(lf[1]).List()
	for i := range options.Len() {
		m := options.Get(i).Message()
		rawOpts = append(rawOpts, rawCLIOption{
			name:        m.Get(of[0]).String(),
			env:         m.Get(of[1]).String(),
			scope:       enumName(of[2], m),
			kind:        enumName(of[3], m),
			def:         m.Get(of[4]).String(),
			defText:     m.Get(of[5]).String(),
			description: m.Get(of[6]).String(),
		})
	}
	var exitCodes []CLIExitCode
	codes := msg.Get(lf[2]).List()
	for i := range codes.Len() {
		m := codes.Get(i).Message()
		exitCodes = append(exitCodes, CLIExitCode{
			code:      m.Get(ef[0]).Uint(),
			meaning:   m.Get(ef[1]).String(),
			goRuntime: m.Get(ef[2]).Bool(),
		})
	}

	l, err := validateCLI(p, rawCmds, rawOpts, exitCodes)
	if err != nil {
		return nil, SourceDoc{}, err
	}
	return l, makeSourceDoc(p, md, msg), nil
}

func validateCLI(p string, rawCmds []rawCLICommand, rawOpts []rawCLIOption, exitCodes []CLIExitCode) (*CLIList, error) {
	idents := map[string]string{
		"Command": "the type Command", "Commands": "the function Commands", "CommandKind": "the type CommandKind",
		"Option": "the type Option", "Options": "the function Options", "OptionScope": "the type OptionScope",
		"OptionKind": "the type OptionKind", "ExitCode": "the type ExitCode",
	}
	for _, k := range AllCLICommandKinds() {
		idents[k.Ident()] = "the kind " + k.ProtoName()
	}
	for _, s := range AllCLIOptionScopes() {
		idents[s.Ident()] = "the scope " + s.ProtoName()
	}
	for _, k := range AllCLIOptionKinds() {
		idents[k.Ident()] = "the kind " + k.ProtoName()
	}
	addIdent := func(id, what string) error {
		if other, ok := idents[id]; ok {
			return fmt.Errorf("%s: %s gives the Go identifier %s, which %s also gives", p, what, id, other)
		}
		idents[id] = what
		return nil
	}

	l := &CLIList{path: p}
	var err error
	if l.commands, err = validateCLICommands(p, rawCmds, addIdent); err != nil {
		return nil, err
	}
	if l.options, err = validateCLIOptions(p, rawOpts, addIdent); err != nil {
		return nil, err
	}
	if err := validateCLIExitCodes(p, exitCodes); err != nil {
		return nil, err
	}
	l.exitCodes = exitCodes
	return l, nil
}

func validateCLICommands(p string, rawCmds []rawCLICommand, addIdent func(id, what string) error) ([]CLICommand, error) {
	byName := map[string]CLICommand{}
	out := make([]CLICommand, 0, len(rawCmds))
	for i, c := range rawCmds {
		item := fmt.Sprintf("item %d of commands", i+1)
		if !cliCommandRE.MatchString(c.name) {
			return nil, fmt.Errorf("%s: %s: the command %q must be words of lowercase letters and digits joined by \"-\", separated by one space", p, item, c.name)
		}
		if _, ok := byName[c.name]; ok {
			return nil, fmt.Errorf("%s: %s: the command %q is not unique", p, item, c.name)
		}
		id := cliCommandIdent(c.name)
		if err := addIdent(id, fmt.Sprintf("the command %q", c.name)); err != nil {
			return nil, err
		}
		for j, a := range c.arguments {
			if !cliArgumentRE.MatchString(a) {
				return nil, fmt.Errorf("%s: %s: the argument %q of the command %q must be \"<\", lowercase words joined by \"-\", and \">\", with \"...\" at the end when it can repeat", p, item, a, c.name)
			}
			if strings.HasSuffix(a, "...") && j != len(c.arguments)-1 {
				return nil, fmt.Errorf("%s: %s: the argument %q of the command %q repeats, but it is not the last argument", p, item, a, c.name)
			}
		}
		kind, ok := parseCLICommandKind(c.kind)
		if !ok {
			return nil, fmt.Errorf("%s: %s: the command %q has the kind %q, but a command must have one of the kinds of the enum other than KIND_UNSPECIFIED", p, item, c.name, c.kind)
		}
		switch {
		case kind == CLICommandLocal && c.serverState == "":
			return nil, fmt.Errorf("%s: %s: the command %q of KIND_LOCAL has no server_state", p, item, c.name)
		case kind != CLICommandLocal && c.serverState != "":
			return nil, fmt.Errorf("%s: %s: the command %q has a server_state, but only a command of KIND_LOCAL has one", p, item, c.name)
		case c.description == "":
			return nil, fmt.Errorf("%s: %s: the command %q has no description", p, item, c.name)
		}
		for _, pair := range []struct{ field, text string }{
			{"server_state", c.serverState},
			{"description", c.description},
		} {
			if err := checkText(p, i, pair.field, pair.text); err != nil {
				return nil, err
			}
		}
		cmd := CLICommand{
			name:            c.name,
			ident:           id,
			arguments:       c.arguments,
			kind:            kind,
			serverState:     c.serverState,
			description:     c.description,
			noCommonOptions: c.noCommonOptions,
		}
		byName[c.name] = cmd
		out = append(out, cmd)
	}
	for _, c := range out {
		words := strings.Fields(c.name)
		for n := 1; n < len(words); n++ {
			if prefix, ok := byName[strings.Join(words[:n], " ")]; ok && len(prefix.arguments) > 0 {
				return nil, fmt.Errorf("%s: the command %q takes arguments, but its words begin the command %q, so an argument could be a word of the other command", p, prefix.name, c.name)
			}
		}
	}
	return out, nil
}

func validateCLIOptions(p string, rawOpts []rawCLIOption, addIdent func(id, what string) error) ([]CLIOption, error) {
	names := map[string]bool{}
	envs := map[string]bool{}
	out := make([]CLIOption, 0, len(rawOpts))
	for i, o := range rawOpts {
		item := fmt.Sprintf("item %d of options", i+1)
		if !serverFlagRE.MatchString(o.name) {
			return nil, fmt.Errorf("%s: %s: the option %q must be \"--\" and then lowercase words joined by \"-\"", p, item, o.name)
		}
		if names[o.name] {
			return nil, fmt.Errorf("%s: %s: the option %q is not unique", p, item, o.name)
		}
		names[o.name] = true
		id := cliOptionIdent(o.name)
		if err := addIdent(id, fmt.Sprintf("the option %q", o.name)); err != nil {
			return nil, err
		}
		if !cliEnvRE.MatchString(o.env) {
			return nil, fmt.Errorf("%s: %s: the environment variable %q of the option %q must be \"OSMIA_\" and then uppercase words joined by \"_\"", p, item, o.env, o.name)
		}
		if envs[o.env] {
			return nil, fmt.Errorf("%s: %s: the environment variable %q of the option %q is not unique", p, item, o.env, o.name)
		}
		envs[o.env] = true
		scope, ok := parseCLIOptionScope(o.scope)
		if !ok {
			return nil, fmt.Errorf("%s: %s: the option %q has the scope %q, but an option must have one of the scopes of the enum other than SCOPE_UNSPECIFIED", p, item, o.name, o.scope)
		}
		kind, ok := parseCLIOptionKind(o.kind)
		if !ok {
			return nil, fmt.Errorf("%s: %s: the option %q has the kind %q, but an option must have one of the kinds of the enum other than KIND_UNSPECIFIED", p, item, o.name, o.kind)
		}
		switch {
		case o.description == "":
			return nil, fmt.Errorf("%s: %s: the option %q has no description", p, item, o.name)
		case o.def != "" && o.defText != "":
			return nil, fmt.Errorf("%s: %s: the option %q has both default_value and default_text; give one of them", p, item, o.name)
		}
		for _, pair := range []struct{ field, text string }{
			{"default_value", o.def},
			{"default_text", o.defText},
			{"description", o.description},
		} {
			if err := checkText(p, i, pair.field, pair.text); err != nil {
				return nil, err
			}
		}
		var def opt.Val[string]
		if o.def != "" {
			if err := kind.flagKind().Validate(o.def); err != nil {
				return nil, fmt.Errorf("%s: %s: the default value %q of the option %q is not a value of the kind %s: %w", p, item, o.def, o.name, o.kind, err)
			}
			def = opt.Some(o.def)
		}
		out = append(out, CLIOption{
			name:        o.name,
			ident:       id,
			env:         o.env,
			scope:       scope,
			kind:        kind,
			def:         def,
			defText:     o.defText,
			description: o.description,
		})
	}
	return out, nil
}

func validateCLIExitCodes(p string, exitCodes []CLIExitCode) error {
	seen := map[uint64]bool{}
	for i, c := range exitCodes {
		item := fmt.Sprintf("item %d of exit_codes", i+1)
		switch {
		case c.code > MaxExitCode:
			return fmt.Errorf("%s: %s: the exit code %d is larger than %d, the largest exit code that a process can report", p, item, c.code, MaxExitCode)
		case seen[c.code]:
			return fmt.Errorf("%s: %s: the exit code %d is not unique", p, item, c.code)
		case c.meaning == "":
			return fmt.Errorf("%s: %s: the exit code %d has no meaning", p, item, c.code)
		}
		if err := checkText(p, i, "meaning", c.meaning); err != nil {
			return err
		}
		seen[c.code] = true
	}
	return nil
}
