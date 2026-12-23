package config

import (
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/gen/defs/serverflags"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// Load reads the settings from the command-line arguments args, the
// environment, and the configuration file. getenv returns the value of an
// environment variable, and whether it is set. readFile returns the content
// of a file.
//
// A flag beats its environment variable, and the environment variable beats
// the configuration file. Load reads the configuration file only when
// --config or OSMIA_CONFIG names it. It returns an error for a setting that
// is not valid in any of the three sources, also when another source
// overrides it, and for a setting of a feature that the server does not
// implement. The messages of the errors never contain the values of the
// settings.
func Load(args []string, getenv func(string) (string, bool), readFile func(string) ([]byte, error)) (Config, error) {
	c, err := defaults()
	if err != nil {
		return Config{}, err
	}
	flags, err := parseArgs(args)
	if err != nil {
		return Config{}, err
	}
	env := readEnv(getenv)
	path, ok := configPath(flags, env)
	var file []assignment
	if ok {
		if file, err = readConfigFile(path, readFile); err != nil {
			return Config{}, err
		}
	}
	// The later sources override the earlier ones. Check --insecure
	// exclusivity before unimplemented-flag rejection so combining --insecure
	// with --raft-ca fails on exclusivity.
	var unimpl []assignment
	hasRaftCA := false
	for _, src := range [][]assignment{file, env, flags} {
		for _, a := range src {
			if a.item == serverflags.RaftCa && a.value != "" {
				hasRaftCA = true
			}
			if !implemented(a.item) {
				unimpl = append(unimpl, a)
				continue
			}
			if err := set(&c, a); err != nil {
				return Config{}, err
			}
		}
	}
	if c.Insecure && (c.TLSCert != "" || c.TLSKey != "" || hasRaftCA) {
		return Config{}, fmt.Errorf("the setting %s cannot be used with %s, %s, or %s", serverflags.Insecure.Name(), serverflags.TlsCert.Name(), serverflags.TlsKey.Name(), serverflags.RaftCa.Name())
	}
	if len(unimpl) > 0 {
		a := unimpl[0]
		return Config{}, fmt.Errorf("%s sets %s, a feature that this server does not implement", a.where, a.item.Name())
	}
	if err := validate(c); err != nil {
		return Config{}, err
	}
	return c, nil
}

// assignment is one setting from one source.
type assignment struct {
	item serverflags.Item
	// where names the place of the setting in its source, for messages.
	where string
	value string
}

// configPath returns the path of the configuration file, and whether a
// source gives one. The flag beats the environment variable.
func configPath(flags, env []assignment) (string, bool) {
	for _, src := range [][]assignment{flags, env} {
		for _, a := range src {
			if a.item == serverflags.Config {
				return a.value, true
			}
		}
	}
	return "", false
}

// parseArgs reads the command-line arguments. A flag is "--name value" or
// "--name=value". A flag of the kind bool is "--name", "--name=true", or
// "--name=false".
func parseArgs(args []string) ([]assignment, error) {
	var out []assignment
	seen := map[string]bool{}
	for i := 0; i < len(args); i++ {
		name, value, hasValue := strings.Cut(args[i], "=")
		if !strings.HasPrefix(name, "--") || name == "--" {
			return nil, fmt.Errorf("unexpected argument at position %d; the server takes only flags", i+1)
		}
		it, ok := item(name)
		if !ok {
			// The argument can be any text, such as a value given in the
			// wrong place, so only its position goes out.
			return nil, fmt.Errorf("the argument at position %d is not a flag of the server", i+1)
		}
		if seen[name] {
			return nil, fmt.Errorf("the flag %s is given more than once", name)
		}
		seen[name] = true
		switch {
		case hasValue:
		case it.Kind() == serverflags.KindBool:
			value = "true"
		case i+1 < len(args):
			i++
			value = args[i]
		default:
			return nil, fmt.Errorf("the flag %s needs a value", name)
		}
		out = append(out, assignment{item: it, where: "the flag " + name, value: value})
	}
	return out, nil
}

// AsksHelp says whether args, the command-line arguments of the server, ask
// for its help: whether --help or -h is in the place of a flag. The argument
// after a flag that takes its value from the next argument is that value, so
// it does not ask for help. The help is not a flag of the server, so it has
// no environment variable and no item in the configuration file.
func AsksHelp(args []string) bool {
	for i := 0; i < len(args); i++ {
		if args[i] == "--help" || args[i] == "-h" {
			return true
		}
		name, _, hasValue := strings.Cut(args[i], "=")
		if it, ok := item(name); ok && !hasValue && it.Kind() != serverflags.KindBool {
			i++
		}
	}
	return false
}

// item returns the flag of the name.
func item(name string) (serverflags.Item, bool) {
	for _, it := range serverflags.All() {
		if it.Name() == name {
			return it, true
		}
	}
	return serverflags.Item{}, false
}

// field returns a pointer to the field of c that the flag it sets.
func field(c *Config, it serverflags.Item) (any, error) {
	v := reflect.ValueOf(c).Elem()
	for i, f := range fields() {
		if f.Tag.Get("flag") == it.Name() {
			return v.Field(i).Addr().Interface(), nil
		}
	}
	return nil, fmt.Errorf("the flag %s has no field in the settings", it.Name())
}

// defaults returns the settings with the default value of each flag.
func defaults() (Config, error) {
	var c Config
	for _, it := range serverflags.All() {
		p, err := field(&c, it)
		if err != nil {
			return Config{}, err
		}
		def, ok := it.Default()
		if !ok {
			continue
		}
		switch p := p.(type) {
		case *string:
			*p = def
		case *bool:
			*p, _ = it.DefaultBool()
		case *slog.Level:
			if *p, ok = parseLevel(def); !ok {
				return Config{}, fmt.Errorf("the default value of the flag %s is not a log level", it.Name())
			}
		default:
			if d, ok := it.DefaultDuration(); ok {
				reflect.ValueOf(p).Elem().SetInt(int64(d))
				continue
			}
			return Config{}, fmt.Errorf("the field of the flag %s has the type %T, which has no default", it.Name(), p)
		}
	}
	return c, nil
}

// set sets the setting a in c.
func set(c *Config, a assignment) error {
	if !implemented(a.item) {
		return fmt.Errorf("%s sets %s, a feature that this server does not implement", a.where, a.item.Name())
	}
	p, err := field(c, a.item)
	if err != nil {
		return err
	}
	return decodeField(p, a)
}

func decodeField(p any, a assignment) error {
	switch p := p.(type) {
	case *bool:
		v, ok := parseBool(a.value)
		if !ok {
			return fmt.Errorf("%s is not a bool; it takes only true or false", a.where)
		}
		*p = v
	case *slog.Level:
		v, ok := parseLevel(a.value)
		if !ok {
			return fmt.Errorf("%s is not a log level; it takes only debug, info, warn, or error", a.where)
		}
		*p = v
	case *string:
		if a.value == "" {
			return fmt.Errorf("%s is empty, and %s needs a value", a.where, a.item.Name())
		}
		if a.item.Kind() == serverflags.KindAddress {
			if err := checkAddress(a.value); err != nil {
				return fmt.Errorf("%s is not an address: %w", a.where, err)
			}
		}
		*p = a.value
	case *time.Duration:
		iv, err := timeval.ParseInterval(a.value)
		if err != nil {
			return fmt.Errorf("%s is not a valid INTERVAL: %w", a.where, err)
		}
		const minMicros = int64(time.Second / time.Microsecond)
		const maxMicros = math.MaxInt64 / int64(time.Microsecond)
		if iv.Micros() < minMicros {
			return fmt.Errorf("%s must be at least 1 second", a.where)
		}
		if iv.Micros() > maxMicros {
			return fmt.Errorf("%s exceeds the maximum supported duration", a.where)
		}
		*p = time.Duration(iv.Micros()) * time.Microsecond
	case *Secret:
		if a.value == "" {
			return fmt.Errorf("%s is empty, and %s needs a value", a.where, a.item.Name())
		}
		*p = NewSecret(a.value)
	default:
		return fmt.Errorf("the field of the flag %s has the type %T, which Load cannot set", a.item.Name(), p)
	}
	return nil
}

// parseBool reads the text of a bool. It takes only "true" and "false".
func parseBool(s string) (v, ok bool) {
	switch s {
	case "true":
		return true, true
	case "false":
		return false, true
	}
	return false, false
}

// parseLevel reads the text of a log level. It takes only the four names of
// the levels.
func parseLevel(s string) (slog.Level, bool) {
	switch s {
	case "debug":
		return slog.LevelDebug, true
	case "info":
		return slog.LevelInfo, true
	case "warn":
		return slog.LevelWarn, true
	case "error":
		return slog.LevelError, true
	}
	return 0, false
}

// errNoPort is the error of an address without a port.
var errNoPort = errors.New("it needs a port from 0 to 65535 after the last colon")

// checkAddress checks that s is "<host>:<port>", and that the host is an IP
// address or localhost. Only the exact name localhost is taken: another name
// would depend on DNS. The error does not contain s.
func checkAddress(s string) error {
	host, port, err := net.SplitHostPort(s)
	if err != nil {
		return errors.New("it is not in the form <IP address>:<port> or localhost:<port>")
	}
	if _, err := strconv.ParseUint(port, 10, 16); err != nil {
		return errNoPort
	}
	if net.ParseIP(host) == nil && host != "localhost" {
		return errors.New("the host is not an IP address or localhost")
	}
	return nil
}
