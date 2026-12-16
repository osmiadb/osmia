package conformance

import (
	"net"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
)

// defaultAddress is the address on which the server listens with no
// --listen.
const defaultAddress = "127.0.0.1:7600"

// defaultAddressUser is held by the test that uses defaultAddress.
var defaultAddressUser sync.Mutex

// useDefaultAddress waits until no other test uses defaultAddress, and keeps
// the address for t until t ends. A test calls it before it starts a server
// on the address: the cleanups of t then stop the server before they give
// the address up. Two servers cannot listen on one address, and a test that
// connects to the address must find its own server.
func useDefaultAddress(t *testing.T) {
	t.Helper()
	defaultAddressUser.Lock()
	t.Cleanup(defaultAddressUser.Unlock)
}

// configServer starts osmia with args and env, which give the server the
// address listen, and waits for the line of server_started. It then stops the
// server, and returns the log lines. It fails the test when the line does not
// have listen as the setting, when the server does not accept a connection on
// the address of the line, or when the server does not exit with 0.
func configServer(t *testing.T, args, env []string, listen string) []outputLine {
	t.Helper()
	s := &osmiaServer{p: startOsmia(t, args, env)}
	s.addr = s.p.awaitStarted(t)
	if !listensOn(s.addr, listen) {
		t.Errorf("the line of server_started has the address %s, want the address of --listen %s", s.addr, listen)
	}
	if !connects(t, s.addr) {
		t.Errorf("the server accepts no connection on %s", s.addr)
	}
	if code := s.stop(t); code != 0 {
		t.Fatalf("osmia exited with %d after SIGTERM, want 0", code)
	}
	lines := s.p.logLines()
	if !slices.ContainsFunc(lines, func(l outputLine) bool {
		settings, _ := l.fields["settings"].(map[string]any)
		return l.fields["event"] == "server_started" && settings["listen"] == listen
	}) {
		t.Fatalf("no log line of server_started with the setting listen %s: %q", listen, lines)
	}
	return lines
}

// configRefused starts osmia with args and env, and checks that it does not
// start: it exits with 2, it writes no line of server_started, and its last
// log line is startup_failed with an error.
func configRefused(t *testing.T, args, env []string) {
	t.Helper()
	p := startOsmia(t, args, env)
	if code := p.wait(t); code != 3 {
		t.Errorf("osmia %q with %q exited with %d, want 3", args, env, code)
	}
	lines := p.logLines()
	if slices.ContainsFunc(lines, func(l outputLine) bool { return l.fields["event"] == "server_started" }) {
		t.Errorf("osmia %q with %q wrote server_started: %q", args, env, lines)
	}
	if slices.ContainsFunc(lines, func(l outputLine) bool { return l.fields["level"] == "warn" }) {
		t.Errorf("osmia %q with %q wrote a warning: %q", args, env, lines)
	}
	if len(lines) == 0 {
		t.Fatalf("osmia %q with %q wrote no log line", args, env)
	}
	last := lines[len(lines)-1].fields
	if e, _ := last["error"].(string); last["event"] != "startup_failed" || e == "" {
		t.Errorf("the last log line of osmia %q with %q is not startup_failed with an error: %q", args, env, lines)
	}
}

// configFile writes content to a new TOML file, and returns its path.
func configFile(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "osmia.toml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write the configuration file: %v", err)
	}
	return path
}

// The release binary is named osmia, and with no --listen it listens on
// 127.0.0.1:7600.
func TestConfigDefaultListenAddress(t *testing.T) {
	parallel(t)
	useDefaultAddress(t)
	configServer(t, []string{"--in-memory"}, nil, defaultAddress)
}

// With no arguments, osmia starts the server. The environment variables
// OSMIA_<FLAG> give the settings.
func TestConfigNoArgumentsStartsTheServer(t *testing.T) {
	parallel(t)
	configServer(t, nil, []string{"OSMIA_IN_MEMORY=true", "OSMIA_LISTEN=" + listenAnyPort}, listenAnyPort)
}

// A flag beats its environment variable, and the environment variable beats
// the configuration file. The flag --config and the variable OSMIA_CONFIG
// both name the file.
//
// In each case, the source that wins gives the port 0, and each other source
// gives an address on which the test listens. A server that takes the address
// of another source does not start.
func TestConfigOrderOfPrecedence(t *testing.T) {
	parallel(t)
	taken := takenAddress(t)
	wins := configFile(t, "in-memory = true\nlisten = \""+listenAnyPort+"\"\n")
	loses := configFile(t, "in-memory = true\nlisten = \""+taken+"\"\n")
	cases := []struct {
		name string
		args []string
		env  []string
	}{
		{"file by flag", []string{"--config", wins}, nil},
		{"file by variable", nil, []string{"OSMIA_CONFIG=" + wins}},
		{"flag config beats variable", []string{"--config", wins}, []string{"OSMIA_CONFIG=" + loses}},
		{"variable beats file", []string{"--config", loses}, []string{"OSMIA_LISTEN=" + listenAnyPort}},
		{"flag beats variable and file", []string{"--config", loses, "--listen", listenAnyPort}, []string{"OSMIA_LISTEN=" + taken}},
		{"flag form with equals", []string{"--config=" + loses, "--listen=" + listenAnyPort}, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			configServer(t, tc.args, tc.env, listenAnyPort)
		})
	}
}

// The configuration file is TOML. Its keys are the names of the flags
// without "--", a bool is a TOML boolean, and every other value is a TOML
// string. An unknown key, the key config, and a value of another type make
// the server not start.
func TestConfigFileRefusesWhatItDoesNotDefine(t *testing.T) {
	parallel(t)
	cases := map[string]string{
		"unknown key":           "in-memory = true\nno-such-key = \"x\"\n",
		"key with underscores":  "in_memory = true\n",
		"key with dashes":       "\"--in-memory\" = true\n",
		"key config":            "in-memory = true\nconfig = \"other.toml\"\n",
		"string for a bool":     "in-memory = \"true\"\n",
		"bool for a string":     "in-memory = true\nlisten = true\n",
		"integer for a string":  "in-memory = true\nlog-level = 1\n",
		"table":                 "[in-memory]\nvalue = true\n",
		"not TOML":              "in-memory = \n",
		"duplicate key":         "in-memory = true\nin-memory = true\n",
		"invalid value in file": "in-memory = true\nlog-level = \"loud\"\n",
	}
	for name, content := range cases {
		t.Run(name, func(t *testing.T) {
			configRefused(t, []string{"--config", configFile(t, content), "--listen", listenAnyPort}, nil)
		})
	}
	t.Run("missing file", func(t *testing.T) {
		configRefused(t, []string{"--in-memory", "--listen", listenAnyPort, "--config", filepath.Join(t.TempDir(), "none.toml")}, nil)
	})
	t.Run("empty path", func(t *testing.T) {
		configRefused(t, []string{"--in-memory", "--listen", listenAnyPort, "--config="}, nil)
	})
}

// An empty environment variable sets the empty value, which is an error for
// a flag that needs a value. A bool variable takes only true and false.
func TestConfigEnvironmentValues(t *testing.T) {
	parallel(t)
	cases := map[string][]string{
		"empty listen":    {"OSMIA_IN_MEMORY=true", "OSMIA_LISTEN="},
		"empty log level": {"OSMIA_IN_MEMORY=true", "OSMIA_LISTEN=" + listenAnyPort, "OSMIA_LOG_LEVEL="},
		"empty config":    {"OSMIA_IN_MEMORY=true", "OSMIA_LISTEN=" + listenAnyPort, "OSMIA_CONFIG="},
		"empty bool":      {"OSMIA_IN_MEMORY=", "OSMIA_LISTEN=" + listenAnyPort},
		"bool 1":          {"OSMIA_IN_MEMORY=1", "OSMIA_LISTEN=" + listenAnyPort},
		"bool yes":        {"OSMIA_IN_MEMORY=yes", "OSMIA_LISTEN=" + listenAnyPort},
		"bool TRUE":       {"OSMIA_IN_MEMORY=TRUE", "OSMIA_LISTEN=" + listenAnyPort},
	}
	for name, env := range cases {
		t.Run(name, func(t *testing.T) {
			configRefused(t, nil, env)
		})
	}
	// The flag overrides the variable, and the variable is still checked.
	t.Run("overridden by a flag", func(t *testing.T) {
		configRefused(t, []string{"--in-memory", "--listen", listenAnyPort}, []string{"OSMIA_IN_MEMORY=yes"})
	})
}

// The server takes only the flags in its list, and only in the form --name.
func TestConfigRefusesUnknownArguments(t *testing.T) {
	parallel(t)
	base := []string{"--in-memory", "--listen", listenAnyPort}
	for _, extra := range [][]string{
		{"--no-such-flag"},
		{"--no-such-flag=x"},
		{"-listen", listenAnyPort},
		{"serve"},
		{"--"},
		{"--log-level"},
		{"--in-memory=yes"},
		{"--listen", listenAnyPort},
	} {
		t.Run(extra[0], func(t *testing.T) {
			configRefused(t, append(slices.Clone(base), extra...), nil)
		})
	}
}

// A setting that is out of range or not valid makes the server not start.
// The server does not change the value and start with a warning.
func TestConfigRefusesInvalidValues(t *testing.T) {
	parallel(t)
	for name, args := range map[string][]string{
		"port out of range":  {"--listen", "127.0.0.1:70000"},
		"negative port":      {"--listen", "127.0.0.1:-1"},
		"no port":            {"--listen", "127.0.0.1"},
		"host name":          {"--listen", "example.com:7600"},
		"localhost in upper": {"--listen", "LOCALHOST:7600"},
		"log level":          {"--log-level", "loud"},
		"log level in upper": {"--log-level", "INFO"},
		"log level offset":   {"--log-level", "info+2"},
		"bool":               {"--in-memory=1"},
		"empty":              {"--listen="},
	} {
		t.Run(name, func(t *testing.T) {
			configRefused(t, append([]string{"--in-memory"}, args...), nil)
		})
	}
}

// The server does not implement authentication, so it does not listen on an
// address other than a loopback address.
func TestConfigRefusesAnAddressOtherThanLoopback(t *testing.T) {
	parallel(t)
	for _, addr := range []string{"0.0.0.0:7600", "[::]:7600", ":7600", "192.0.2.1:7600"} {
		t.Run(addr, func(t *testing.T) {
			configRefused(t, []string{"--in-memory", "--listen", addr}, nil)
		})
	}
}

// The host of --listen can be localhost, which is a loopback address.
func TestConfigListensOnLocalhost(t *testing.T) {
	parallel(t)
	s := &osmiaServer{p: startOsmia(t, []string{"--in-memory", "--listen", "localhost:0"}, nil)}
	s.addr = s.p.awaitStarted(t)
	host, port, err := net.SplitHostPort(s.addr)
	if ip := net.ParseIP(host); err != nil || ip == nil || !ip.IsLoopback() || port == "0" {
		t.Errorf("the line of server_started has the address %s, want a loopback address and the port that the OS chose", s.addr)
	}
	if !connects(t, s.addr) {
		t.Errorf("the server accepts no connection on %s", s.addr)
	}
	if code := s.stop(t); code != 0 {
		t.Errorf("osmia exited with %d after SIGTERM, want 0", code)
	}
}

// A setting of a feature that the server does not implement makes the server
// not start, from each of the three sources. The server never ignores it.
func TestConfigRefusesUnimplementedFeatures(t *testing.T) {
	parallel(t)
	base := []string{"--in-memory", "--listen", listenAnyPort}
	flags := map[string]string{
		"--tls-cert":         "cert.pem",
		"--tls-key":          "key.pem",
		"--insecure":         "false",
		"--auth":             "false",
		"--admin-token":      "token",
		"--backup-url":       "s3://bucket/path",
		"--backup-retention": "14 days",
		"--node-id":          "n1",
		"--raft-listen":      "127.0.0.1:7601",
		"--raft-advertise":   "127.0.0.1:7601",
		"--raft-peers":       "n1=127.0.0.1:7601",
		"--raft-ca":          "ca.pem",
	}
	for name, value := range flags {
		t.Run(name, func(t *testing.T) {
			configRefused(t, append(slices.Clone(base), name+"="+value), nil)
		})
	}
	t.Run("bool flag alone", func(t *testing.T) {
		configRefused(t, append(slices.Clone(base), "--auth"), nil)
	})
	t.Run("environment variable", func(t *testing.T) {
		configRefused(t, base, []string{"OSMIA_NODE_ID=n1"})
	})
	t.Run("configuration file", func(t *testing.T) {
		configRefused(t, append(slices.Clone(base), "--config", configFile(t, "auth = false\n")), nil)
	})
}
