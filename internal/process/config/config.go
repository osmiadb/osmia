// Package config holds the settings of the server, and reads them.
//
// # Names for errors and logs
//
// NodeAddr implements dberr.Named. Its string field is unexported and
// ParseNodeAddr accepts only an IP:port accepted by netip.ParseAddrPort
// with no IPv6 zone identifier, and stores the canonical ap.String() form,
// so it cannot hold arbitrary text.
package config

import (
	"log/slog"
	"net/netip"
	"reflect"
	"strings"
	"time"
)

// NodeAddr is a validated listen address of the server for errors and logs.
type NodeAddr struct {
	s string
}

// ParseNodeAddr parses s as an IP:port address with no IPv6 zone identifier
// and stores its canonical form.
func ParseNodeAddr(s string) (NodeAddr, bool) {
	ap, err := netip.ParseAddrPort(s)
	if err != nil || ap.Addr().Zone() != "" {
		return NodeAddr{}, false
	}
	return NodeAddr{s: ap.String()}, true
}

// String returns the address text.
func (a NodeAddr) String() string { return a.s }

// IdentName returns the address text for errors and logs.
func (a NodeAddr) IdentName() string { return a.s }

// Config is the settings of the server. It has one field for each flag of
// the server. The tag "flag" of a field is the name of its flag.
type Config struct {
	ConfigFile      string        `flag:"--config"`
	DataDir         string        `flag:"--data-dir"`
	Listen          string        `flag:"--listen"`
	TLSCert         string        `flag:"--tls-cert"`
	TLSKey          string        `flag:"--tls-key"`
	Insecure        bool          `flag:"--insecure"`
	Auth            bool          `flag:"--auth"`
	AdminToken      Secret        `flag:"--admin-token"`
	LogLevel        slog.Level    `flag:"--log-level"`
	BackupURL       string        `flag:"--backup-url"`
	BackupRetention time.Duration `flag:"--backup-retention"`
	NodeID          string        `flag:"--node-id"`
	RaftListen      string        `flag:"--raft-listen"`
	RaftAdvertise   string        `flag:"--raft-advertise"`
	RaftPeers       string        `flag:"--raft-peers"`
	RaftCA          string        `flag:"--raft-ca"`
	InMemory        bool          `flag:"--in-memory"`
	Quiesce         bool          `flag:"--quiesce"`
}

// Secret is a value that the server must not show. Its String and LogValue
// never return the value.
type Secret struct {
	value string
}

// NewSecret returns a Secret that holds v.
func NewSecret(v string) Secret { return Secret{value: v} }

// Value returns the value that s holds.
func (s Secret) Value() string { return s.value }

// redacted is what a Secret shows instead of its value.
const redacted = "[redacted]"

// String returns a fixed text, not the value.
func (Secret) String() string { return redacted }

// GoString returns a fixed text, not the value.
func (Secret) GoString() string { return redacted }

// LogValue returns a fixed text, not the value.
func (Secret) LogValue() slog.Value { return slog.StringValue(redacted) }

// Settings returns the settings as the attributes of a log line. The key of
// each attribute is the name of the flag without "--", with "_" for "-". It
// leaves out the settings of the type Secret.
func (c Config) Settings() []slog.Attr {
	v := reflect.ValueOf(c)
	var attrs []slog.Attr
	for i, f := range fields() {
		switch x := v.Field(i).Interface().(type) {
		case Secret:
			continue
		case slog.Level:
			attrs = append(attrs, slog.String(settingKey(f.Tag.Get("flag")), strings.ToLower(x.String())))
		default:
			attrs = append(attrs, slog.Any(settingKey(f.Tag.Get("flag")), x))
		}
	}
	return attrs
}

// settingKey returns the key of the setting of the flag name.
func settingKey(name string) string {
	return strings.ReplaceAll(strings.TrimPrefix(name, "--"), "-", "_")
}

// fields returns the fields of Config, in order.
func fields() []reflect.StructField {
	t := reflect.TypeFor[Config]()
	fs := make([]reflect.StructField, t.NumField())
	for i := range fs {
		fs[i] = t.Field(i)
	}
	return fs
}
