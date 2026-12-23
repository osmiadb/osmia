package config

import (
	"bytes"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/gen/defs/serverflags"
)

func TestEveryFlagHasAField(t *testing.T) {
	var tags []string
	for _, f := range fields() {
		tags = append(tags, f.Tag.Get("flag"))
	}
	var names []string
	for _, it := range serverflags.All() {
		names = append(names, it.Name())
		if !slices.Contains(tags, it.Name()) {
			t.Errorf("the flag %s has no field in Config", it.Name())
		}
	}
	for _, tag := range tags {
		if !slices.Contains(names, tag) {
			t.Errorf("the field with the tag %q names no flag", tag)
		}
	}
}

func TestLoadGivesTheDefaults(t *testing.T) {
	c, err := Load(nil, noEnv, nil)
	if err != nil {
		t.Fatal(err)
	}
	if c.Listen != "127.0.0.1:7600" || c.InMemory || c.LogLevel != slog.LevelInfo {
		t.Errorf("Load(nil) = %+v, want the defaults of the flags", c)
	}
}

func TestLoadReadsFlags(t *testing.T) {
	c, err := Load([]string{"--in-memory", "--listen", "127.0.0.1:1", "--log-level=debug"}, noEnv, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !c.InMemory || c.Listen != "127.0.0.1:1" || c.LogLevel != slog.LevelDebug {
		t.Errorf("Load = %+v, want the values of the flags", c)
	}
}

func TestLoadReadsQuiesceFromAllSources(t *testing.T) {
	c, err := Load([]string{"--quiesce"}, noEnv, nil)
	if err != nil || !c.Quiesce {
		t.Fatalf("Load(--quiesce) = (%+v, %v), want Quiesce=true", c, err)
	}
	c, err = Load(nil, func(k string) (string, bool) {
		if k == "OSMIA_QUIESCE" {
			return "true", true
		}
		return "", false
	}, nil)
	if err != nil || !c.Quiesce {
		t.Fatalf("Load(OSMIA_QUIESCE=true) = (%+v, %v), want Quiesce=true", c, err)
	}
	c, err = Load([]string{"--config", "f"}, noEnv, func(string) ([]byte, error) { return []byte("quiesce = true\n"), nil })
	if err != nil || !c.Quiesce {
		t.Fatalf("Load(toml quiesce=true) = (%+v, %v), want Quiesce=true", c, err)
	}
	if _, err := Load([]string{"--quiesce=yes"}, noEnv, nil); err == nil {
		t.Fatal("Load(--quiesce=yes) succeeded, want error")
	}
}

func TestLoadBackupFlagsAndRetentionValidation(t *testing.T) {
	c, err := Load(nil, noEnv, nil)
	if err != nil {
		t.Fatalf("Load(nil): %v", err)
	}
	if c.BackupURL != "" || c.BackupRetention != 14*24*time.Hour {
		t.Fatalf("defaults = (%q, %v), want (\"\", 14d)", c.BackupURL, c.BackupRetention)
	}
	c, err = Load([]string{"--backup-url", "file:///tmp/b", "--backup-retention", "1 hour 30 minutes"}, noEnv, nil)
	if err != nil {
		t.Fatalf("Load valid backup flags: %v", err)
	}
	if c.BackupURL != "file:///tmp/b" || c.BackupRetention != 90*time.Minute {
		t.Fatalf("parsed = (%q, %v), want (file:///tmp/b, 90m)", c.BackupURL, c.BackupRetention)
	}
	c, err = Load(nil, func(k string) (string, bool) {
		switch k {
		case "OSMIA_BACKUP_URL":
			return "s3://bucket/prefix", true
		case "OSMIA_BACKUP_RETENTION":
			return "1 second", true
		}
		return "", false
	}, nil)
	if err != nil {
		t.Fatalf("Load valid backup env: %v", err)
	}
	if c.BackupURL != "s3://bucket/prefix" || c.BackupRetention != time.Second {
		t.Fatalf("env parsed = (%q, %v), want (s3://bucket/prefix, 1s)", c.BackupURL, c.BackupRetention)
	}
	c, err = Load([]string{"--config", "f"}, noEnv, func(string) ([]byte, error) {
		return []byte("backup-url = \"file:///b\"\nbackup-retention = \"2 days\"\n"), nil
	})
	if err != nil {
		t.Fatalf("Load valid backup config file: %v", err)
	}
	if c.BackupURL != "file:///b" || c.BackupRetention != 48*time.Hour {
		t.Fatalf("toml parsed = (%q, %v), want (file:///b, 48h)", c.BackupURL, c.BackupRetention)
	}
	bad := []string{
		"",
		"0 seconds",
		"999 milliseconds",
		"-1 day",
		"2 weeks",
		"not-an-interval",
		"150000 days",
	}
	for _, val := range bad {
		_, err := Load([]string{"--backup-retention", val}, noEnv, nil)
		if err == nil {
			t.Errorf("Load(--backup-retention %q) succeeded, want error", val)
		} else if val != "" && strings.Contains(err.Error(), val) {
			t.Errorf("Load(--backup-retention %q) leaked value in error: %v", val, err)
		}
	}
}

func TestLoadFailsOnBadArguments(t *testing.T) {
	for _, args := range [][]string{{"--no-such-flag"}, {"--log-level", "loud"}, {"serve"}, {"--listen"}, {"--in-memory=yes"}, {"--listen", "a", "--listen", "b"}} {
		if _, err := Load(args, noEnv, nil); err == nil {
			t.Errorf("Load(%q) returned no error", args)
		}
	}
}

// noEnv is an environment with no variables.
func noEnv(string) (string, bool) { return "", false }

func TestLoadErrorsDoNotShowTheValues(t *testing.T) {
	const v = "s3cret"
	env := map[string]string{"OSMIA_ADMIN_TOKEN": v}
	cases := []struct {
		args []string
		env  func(string) (string, bool)
		file string
	}{
		{args: []string{"--admin-token", v}, env: noEnv},
		{args: []string{"--listen", v}, env: noEnv},
		{args: []string{"--log-level", v}, env: noEnv},
		{env: func(k string) (string, bool) { s, ok := env[k]; return s, ok }},
		{args: []string{"--config", "f"}, env: noEnv, file: "admin-token = \"" + v + "\""},
		{args: []string{"--config", "f"}, env: noEnv, file: "listen = [\"" + v + "\"]"},
		{args: []string{"--config", "f"}, env: noEnv, file: "listen = \"" + v},
	}
	for _, tc := range cases {
		readFile := func(string) ([]byte, error) { return []byte(tc.file), nil }
		_, err := Load(tc.args, tc.env, readFile)
		if err == nil {
			t.Errorf("Load(%q) with the file %q returned no error", tc.args, tc.file)
		} else if strings.Contains(err.Error(), v) {
			t.Errorf("the error of Load(%q) shows the value: %v", tc.args, err)
		}
	}
}

func TestSecretDoesNotShowItsValue(t *testing.T) {
	c := Config{AdminToken: NewSecret("s3cret")}
	var b bytes.Buffer
	slog.New(slog.NewJSONHandler(&b, nil)).Info("x", "token", c.AdminToken, "settings", c.Settings())
	for _, s := range []string{c.AdminToken.String(), fmt.Sprintf("%v %+v %#v %s", c, c, c, c.AdminToken), b.String()} {
		if strings.Contains(s, "s3cret") {
			t.Errorf("the output shows the secret: %s", s)
		}
	}
}

func TestSettingsLeaveOutTheSecret(t *testing.T) {
	var keys []string
	for _, a := range (Config{}).Settings() {
		keys = append(keys, a.Key)
	}
	if slices.Contains(keys, "admin_token") || !slices.Contains(keys, "in_memory") || !slices.Contains(keys, "data_dir") {
		t.Errorf("Settings has the keys %q, want every setting except admin_token", keys)
	}
}

func TestDecodeSecretField(t *testing.T) {
	var s Secret
	if err := decodeField(&s, assignment{item: serverflags.AdminToken, where: "the flag --admin-token", value: "tok_val"}); err != nil {
		t.Fatalf("decodeField(non-empty secret): %v", err)
	}
	if s.Value() != "tok_val" {
		t.Errorf("decoded secret value mismatch")
	}
	if err := decodeField(&s, assignment{item: serverflags.AdminToken, where: "the flag --admin-token", value: ""}); err == nil {
		t.Fatal("decodeField(empty secret) succeeded, want error")
	}
	// Load rejects --admin-token "tok_val" because it is not a canonical static token.
	if _, err := Load([]string{"--admin-token", "tok_val"}, noEnv, nil); err == nil {
		t.Fatal("Load(--admin-token tok_val) succeeded, want validation error")
	}
}

func TestLoadAuthAndTLSValidation(t *testing.T) {
	validTok := fencetoken.StaticPrefix + strings.Repeat("A", 43)
	// Valid configurations.
	for name, args := range map[string][]string{
		"loopback auth":         {"--auth"},
		"loopback tls":          {"--tls-cert", "c.pem", "--tls-key", "k.pem"},
		"non-loopback tls":      {"--listen", "0.0.0.0:7600", "--tls-cert", "c.pem", "--tls-key", "k.pem"},
		"non-loopback insecure": {"--listen", "0.0.0.0:7600", "--insecure"},
		"loopback valid token":  {"--admin-token", validTok},
	} {
		t.Run("ok/"+name, func(t *testing.T) {
			if _, err := Load(args, noEnv, nil); err != nil {
				t.Fatalf("Load(%q) = %v, want nil", args, err)
			}
		})
	}
	// Invalid configurations.
	cases := []struct {
		name      string
		args      []string
		env       func(string) (string, bool)
		wantInErr string
	}{
		{"cert without key", []string{"--tls-cert", "c.pem"}, noEnv, "--tls-cert"},
		{"key without cert", []string{"--tls-key", "k.pem"}, noEnv, "--tls-key"},
		{"insecure with cert", []string{"--insecure", "--tls-cert", "c.pem", "--tls-key", "k.pem"}, noEnv, "--insecure"},
		{"insecure with key", []string{"--insecure", "--tls-key", "k.pem"}, noEnv, "--insecure"},
		{"insecure with raft-ca", []string{"--insecure", "--raft-ca", "ca.pem"}, noEnv, "--insecure"},
		{"env insecure with flag raft-ca", []string{"--raft-ca", "ca.pem"}, func(k string) (string, bool) {
			if k == "OSMIA_INSECURE" {
				return "true", true
			}
			return "", false
		}, "--insecure"},
		{"non-loopback without tls or insecure", []string{"--listen", "0.0.0.0:7600"}, noEnv, "--tls-cert"},
		{"invalid admin token on loopback without auth", []string{"--admin-token", "not-a-canonical-token"}, noEnv, "--admin-token"},
		{"insecure false with raft-ca is unimplemented", []string{"--insecure=false", "--raft-ca", "ca.pem"}, noEnv, "does not implement"},
	}
	for _, tc := range cases {
		t.Run("err/"+tc.name, func(t *testing.T) {
			_, err := Load(tc.args, tc.env, nil)
			if err == nil {
				t.Fatalf("Load(%q) succeeded, want error containing %q", tc.args, tc.wantInErr)
			}
			if !strings.Contains(err.Error(), tc.wantInErr) {
				t.Fatalf("Load(%q) err = %q, want substring %q", tc.args, err, tc.wantInErr)
			}
			if strings.Contains(err.Error(), "not-a-canonical-token") {
				t.Fatalf("Load(%q) leaked admin token value: %v", tc.args, err)
			}
		})
	}
}

// --help and -h ask for help only in the place of a flag. The argument after
// a flag that takes its value from the next argument is that value.
func TestAsksHelp(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want bool
	}{
		{[]string{"--help"}, true},
		{[]string{"-h"}, true},
		{[]string{"--in-memory", "-h"}, true},
		{[]string{"--listen", "127.0.0.1:0", "--help"}, true},
		{[]string{"--listen=-h", "-h"}, true},
		{[]string{"--no-such-flag", "-h"}, true},
		{nil, false},
		{[]string{"--listen", "-h"}, false},
		{[]string{"--admin-token", "--help"}, false},
		{[]string{"--listen=-h"}, false},
		{[]string{"--help=true"}, false},
		{[]string{"-help"}, false},
		{[]string{"--in-memory", "--log-level", "--help"}, false},
	} {
		if got := AsksHelp(tc.args); got != tc.want {
			t.Errorf("AsksHelp(%q) = %t, want %t", tc.args, got, tc.want)
		}
	}
}

// The host of an address is an IP address or localhost. Another name, also
// localhost in another case, is refused.
func TestCheckAddressTakesLocalhost(t *testing.T) {
	for _, s := range []string{"localhost:0", "localhost:7600", "127.0.0.1:0", "[::1]:7600", "0.0.0.0:7600"} {
		if err := checkAddress(s); err != nil {
			t.Errorf("checkAddress(%q) = %v, want nil", s, err)
		}
	}
	for _, s := range []string{"LOCALHOST:7600", "Localhost:7600", "example.com:7600", "localhost.:7600", "localhost", "localhost:x", ":7600"} {
		if err := checkAddress(s); err == nil {
			t.Errorf("checkAddress(%q) = nil, want an error", s)
		}
	}
	c, err := Load([]string{"--listen", "localhost:0"}, noEnv, nil)
	if err != nil || c.Listen != "localhost:0" {
		t.Errorf("Load(--listen localhost:0) = %+v, %v, want the address", c, err)
	}
}

func TestParseNodeAddr(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want string
		ok   bool
	}{
		{"127.0.0.1:7600", "127.0.0.1:7600", true},
		{"1.2.3.4:0080", "1.2.3.4:80", true},
		{"[::1]:7600", "[::1]:7600", true},
		{"pipe", "", false},
		{"[fe80::1%eth0]:8080", "", false},
		{"[fe80::1%eth0\nfoo]:8080", "", false},
		{"localhost:7600", "", false},
		{"not-an-addr", "", false},
	} {
		got, ok := ParseNodeAddr(tc.in)
		if ok != tc.ok || got.String() != tc.want {
			t.Errorf("ParseNodeAddr(%q) = (%q, %t), want (%q, %t)", tc.in, got.String(), ok, tc.want, tc.ok)
		}
	}
}
