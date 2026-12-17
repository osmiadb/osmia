package cli

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"strings"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/fencetoken"
	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// usageError is an error in the command line or the settings. The command
// exits with the exit code of such errors.
type usageError struct{ msg string }

func (e *usageError) Error() string { return e.msg }

func usagef(format string, args ...any) error {
	return &usageError{msg: fmt.Sprintf(format, args...)}
}

// builtOptions are the common options that the commands take. A command
// refuses to start when one of the other common options is given, with a
// flag or with its environment variable.
var builtOptions = []clidefs.Option{clidefs.OptionAddr, clidefs.OptionTenant, clidefs.OptionFenceToken, clidefs.OptionFormat}

// Output formats of the option --format.
const (
	formatTable = "table"
	formatJSON  = "json"
)

// remoteOptions are the values of the common options of a remote command.
type remoteOptions struct {
	addr string
	// tenant is the tenant of --tenant, with the full name of its type, or
	// nil without --tenant.
	tenant *osmiav1.TenantKey
	// fenceToken is the fence token of --fence-token, in its canonical
	// form, or "" without one.
	fenceToken string
	format     string
}

// commandFlag is a flag that one command takes, besides the common options.
// It has no environment variable. A boolean flag takes no value after it: it
// is "true" alone, and takes another value only after "=". A flag with list
// can be given more than once, and each value goes at the end of list. Two
// flags can share one list.
type commandFlag struct {
	name    string // with the leading "-" or "--"
	value   *string
	set     *bool
	list    *[]string
	boolean bool
}

// errHelp is returned by parseRemote when the arguments ask for help. Help
// wins over an error in the other arguments.
var errHelp = errors.New("help")

// parseRemote reads the arguments of a command: its own flags, the common
// options of the command, from the flags and then from the environment, and
// the arguments that are not flags. A command of the binary has no common
// option, so it reads no environment variable for one. The command takes
// exactly the arguments that are not flags that its definition names, in
// their order. stdoutTerminal decides the default of --format.
func parseRemote(cmd clidefs.Command, args []string, own []commandFlag, lookupEnv func(string) (string, bool), stdoutTerminal bool) (remoteOptions, []string, error) {
	options := cmd.Options()
	if asksHelp(func(name string) bool {
		if f := findFlag(own, name); f != nil {
			return !f.boolean
		}
		return optionTakesValue(options)(name)
	}, args) {
		return remoteOptions{}, nil, errHelp
	}
	given := map[string]string{}
	var positional []string
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if !strings.HasPrefix(arg, "-") {
			positional = append(positional, arg)
			continue
		}
		name, value, hasValue := strings.Cut(arg, "=")
		if f := findFlag(own, name); f != nil {
			if f.list == nil && *f.set {
				return remoteOptions{}, nil, usagef("the flag %s is given more than once", f.name)
			}
			switch {
			case f.boolean && !hasValue:
				value = "true"
			case f.boolean:
				if err := checkBool(f.name, value); err != nil {
					return remoteOptions{}, nil, usagef("the flag %s: %v", f.name, err)
				}
			case !hasValue:
				if i+1 >= len(args) {
					return remoteOptions{}, nil, usagef("the flag %s needs a value", f.name)
				}
				i++
				value = args[i]
			}
			if f.list != nil {
				*f.list = append(*f.list, value)
				continue
			}
			*f.value, *f.set = value, true
			continue
		}
		o, ok := findOption(options, name)
		if !ok {
			return remoteOptions{}, nil, usagef("osmia %s has no flag %s", cmd.Name(), name)
		}
		if _, dup := given[o.Name()]; dup {
			return remoteOptions{}, nil, usagef("the flag %s is given more than once", o.Name())
		}
		switch {
		case o.Kind() == clidefs.OptionKindBool && !hasValue:
			value = "true"
		case !hasValue:
			if i+1 >= len(args) {
				return remoteOptions{}, nil, usagef("the flag %s needs a value", o.Name())
			}
			i++
			value = args[i]
		}
		given[o.Name()] = value
	}
	values := map[string]string{}
	for _, o := range options {
		v, ok := given[o.Name()]
		source := "the flag " + o.Name()
		if !ok {
			v, ok = lookupEnv(o.Env())
			source = "the environment variable " + o.Env()
		}
		if !ok {
			continue
		}
		if !isBuilt(o) {
			if _, flag := given[o.Name()]; flag {
				return remoteOptions{}, nil, usagef("the flag %s is not implemented", o.Name())
			}
			return remoteOptions{}, nil, usagef("%s sets %s, which is not implemented", source, o.Name())
		}
		if err := checkValue(o, v); err != nil {
			return remoteOptions{}, nil, usagef("%s: %v", source, err)
		}
		values[o.Name()] = v
	}
	if want := cmd.Arguments(); len(positional) != len(want) {
		if len(want) == 0 {
			return remoteOptions{}, nil, usagef("osmia %s takes no argument that is not a flag, but got %q", cmd.Name(), positional[0])
		}
		if len(positional) < len(want) {
			return remoteOptions{}, nil, usagef("osmia %s needs the argument %s", cmd.Name(), want[len(positional)])
		}
		return remoteOptions{}, nil, usagef("osmia %s takes %d arguments that are not flags, but got %d", cmd.Name(), len(want), len(positional))
	}
	opts := remoteOptions{
		addr:       valueOr(values, clidefs.OptionAddr),
		fenceToken: values[clidefs.OptionFenceToken.Name()],
		format:     values[clidefs.OptionFormat.Name()],
	}
	if v, ok := values[clidefs.OptionTenant.Name()]; ok {
		tn, err := parseTenant(v)
		if err != nil {
			return remoteOptions{}, nil, err
		}
		opts.tenant = tn
	}
	if _, ok := values[clidefs.OptionFormat.Name()]; !ok {
		opts.format = formatJSON
		if stdoutTerminal {
			opts.format = formatTable
		}
	}
	return opts, positional, nil
}

// findFlag returns the flag of own with the name, or nil.
func findFlag(own []commandFlag, name string) *commandFlag {
	for i := range own {
		if own[i].name == name {
			return &own[i]
		}
	}
	return nil
}

// findOption returns the option of options with the name.
func findOption(options []clidefs.Option, name string) (clidefs.Option, bool) {
	for _, o := range options {
		if o.Name() == name {
			return o, true
		}
	}
	return clidefs.Option{}, false
}

func isBuilt(o clidefs.Option) bool {
	for _, b := range builtOptions {
		if b == o {
			return true
		}
	}
	return false
}

// valueOr returns the value of the option o, or its default value.
func valueOr(values map[string]string, o clidefs.Option) string {
	if v, ok := values[o.Name()]; ok {
		return v
	}
	v, _ := o.Default()
	return v
}

// checkValue checks a value of the option o. The error of a fence token
// does not hold the value, which is a secret.
func checkValue(o clidefs.Option, v string) error {
	switch {
	case o == clidefs.OptionAddr:
		return checkAddr(v)
	case o == clidefs.OptionFenceToken:
		_, err := fencetoken.Parse(v)
		return err
	case o == clidefs.OptionFormat:
		if v != formatTable && v != formatJSON {
			return fmt.Errorf("the format %q is not %q or %q", v, formatTable, formatJSON)
		}
	case o.Kind() == clidefs.OptionKindBool:
		return checkBool(o.Name(), v)
	}
	return nil
}

// checkBool checks a value of the boolean flag name.
func checkBool(name, v string) error {
	if v != "true" && v != "false" {
		return fmt.Errorf("%s takes \"true\" or \"false\"", name)
	}
	return nil
}

// checkAddr checks the address of the server. The CLI connects without TLS,
// so it connects only to localhost or a loopback address.
func checkAddr(v string) error {
	host, port, err := net.SplitHostPort(v)
	if err != nil {
		return fmt.Errorf("the address %q is not a host and a port", v)
	}
	if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 {
		return fmt.Errorf("the port of the address %q is not from 1 to 65535", v)
	}
	if host == "localhost" {
		return nil
	}
	ip, err := netip.ParseAddr(host)
	if err != nil || !ip.IsLoopback() {
		return errors.New("the address " + strconv.Quote(v) + " is not localhost or a loopback address, and a connection to another address needs TLS, which is not implemented")
	}
	return nil
}

// writeCommonOptions writes the common options of cmd for its help.
func writeCommonOptions(b *strings.Builder, cmd clidefs.Command) {
	b.WriteString("\nCommon options:\n")
	for _, o := range cmd.Options() {
		fmt.Fprintf(b, "  %-21s %s", o.Name(), o.Description())
		var meta []string
		if env := o.Env(); env != "" {
			meta = append(meta, "env: "+env)
		}
		if def, ok := o.Default(); ok {
			meta = append(meta, "default: "+def)
		} else if defText := o.DefaultText(); defText != "" {
			meta = append(meta, "default: "+defText)
		}
		if len(meta) > 0 {
			fmt.Fprintf(b, " (%s)", strings.Join(meta, ", "))
		}
		b.WriteByte('\n')
	}
}

// parseTenant reads the value [<type>:]<id> of --tenant. The first ':' ends
// the name of the tenant type, so the tenant ID can hold ':' after a type. A
// value without ':' is a tenant ID alone, and the server finds its type as
// the only tenant type of the instance. An empty value names no tenant, and
// fails: it does not leave out --tenant.
func parseTenant(v string) (*osmiav1.TenantKey, error) {
	typ, id, ok := strings.Cut(v, ":")
	if !ok && v != "" {
		return &osmiav1.TenantKey{Id: v}, nil
	}
	if typ == "" || id == "" {
		return nil, usagef("%s takes [<type>:]<id>, the name of a tenant type and a tenant ID, but got %q", clidefs.OptionTenant.Name(), v)
	}
	name, perr := syntax.ParseObjectName(typ)
	if perr != nil {
		return nil, usagef("%s takes [<type>:]<id>, and %q is not the name of a tenant type, [<namespace>.]<type>: %v", clidefs.OptionTenant.Name(), typ, perr)
	}
	return &osmiav1.TenantKey{Type: fullName(name), Id: id}, nil
}

// fullName returns the name <namespace>.<name> of an object, with the
// namespace public when name has none.
func fullName(name *syntax.ObjectName) string {
	return namespaceOf(name) + "." + name.Name.Name
}

// namespaceOf returns the namespace of the name of an object: public when
// name has none.
func namespaceOf(name *syntax.ObjectName) string {
	if name.Schema != nil {
		return name.Schema.Name
	}
	return "public"
}

// tenantText returns the text <type>:<id> of the tenant tn, or <id> when tn
// has no type.
func tenantText(tn *osmiav1.TenantKey) string {
	if tn.GetType() == "" {
		return tn.GetId()
	}
	return tn.GetType() + ":" + tn.GetId()
}
