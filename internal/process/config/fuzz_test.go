package config

import (
	"errors"
	"log/slog"
	"net"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/pelletier/go-toml/v2"
)

const fuzzSecretMarker = "QZXJ99CFGSECRET"

func splitNullSeparated(s string) []string {
	if s == "" {
		return nil
	}
	return strings.Split(s, "\x00")
}

func parseFuzzEnv(s string) map[string]string {
	if s == "" {
		return nil
	}
	entries := strings.Split(s, "\x00")
	m := make(map[string]string, len(entries))
	for _, entry := range entries {
		k, v, ok := strings.Cut(entry, "=")
		if !ok {
			m[entry] = ""
			continue
		}
		m[k] = v
	}
	return m
}

func FuzzLoadConfig(f *testing.F) {
	// Valid flag combinations.
	f.Add("", "", []byte(nil), uint8(0))
	f.Add("--in-memory\x00--listen\x00127.0.0.1:7600\x00--log-level=debug", "", []byte(nil), uint8(0))
	f.Add("--listen=[::1]:8080\x00--data-dir=/var/lib/osmia\x00--in-memory=false", "", []byte(nil), uint8(0))
	f.Add("--config=osmia.toml", "", []byte("in-memory = true\nlisten = \"127.0.0.1:7700\"\nlog-level = \"warn\"\ndata-dir = \"/tmp/osmia\"\n"), uint8(0))
	f.Add("", "OSMIA_CONFIG=osmia.toml\x00OSMIA_LOG_LEVEL=error\x00OSMIA_IN_MEMORY=true", []byte("listen = \"127.0.0.1:7701\"\n"), uint8(0))
	f.Add("--listen=localhost:7600", "", []byte(nil), uint8(0))
	f.Add("", "OSMIA_LISTEN=localhost:7600", []byte("listen = \"localhost:7601\"\n"), uint8(0))
	f.Add("--listen=LOCALHOST:7600", "", []byte(nil), uint8(1))

	// Invalid flags, duplicate flags, positional arguments, non-loopback addresses.
	f.Add("--no-such-flag", "", []byte(nil), uint8(1))
	f.Add("serve", "", []byte(nil), uint8(1))
	f.Add("--", "", []byte(nil), uint8(1))
	f.Add("--listen", "", []byte(nil), uint8(1))
	f.Add("--listen=0.0.0.0:7600", "", []byte(nil), uint8(1))
	f.Add("--listen=127.0.0.1:99999", "", []byte(nil), uint8(1))
	f.Add("--in-memory=yes", "", []byte(nil), uint8(1))
	f.Add("--log-level=verbose", "", []byte(nil), uint8(1))
	f.Add("--listen=127.0.0.1:1\x00--listen=127.0.0.1:2", "", []byte(nil), uint8(1))
	f.Add("--admin-token=tok", "", []byte(nil), uint8(1))

	// Invalid / adversarial TOML files.
	for _, body := range []string{
		"unknown-key = true\n",
		"config = \"other.toml\"\n",
		"in-memory = \"true\"\n",
		"listen = true\n",
		"listen = [\"127.0.0.1:7600\"]\n",
		"listen = 7600\n",
		"admin-token = \"secret\"\n",
		"\"--in-memory\" = true\n",
		"[section]\nlisten = \"127.0.0.1:7600\"\n",
		"[[arr]]\nx = 1\n",
		"listen = \"unterminated\n",
		"in-memory = \n",
		"data-dir = \"\"\n",
		"a.b = 1\n",
		"\xff\xfe\xfd",
	} {
		f.Add("--config=osmia.toml", "", []byte(body), uint8(2))
	}

	// Invalid env vars.
	f.Add("", "OSMIA_IN_MEMORY=1\x00OSMIA_ADMIN_TOKEN=abc", []byte(nil), uint8(3))
	f.Add("", "OSMIA_DATA_DIR=", []byte(nil), uint8(3))
	f.Add("", "OSMIA_LISTEN=not-an-addr", []byte(nil), uint8(3))

	f.Fuzz(func(t *testing.T, rawArgs, rawEnv string, tomlBytes []byte, secretMode uint8) {
		args := splitNullSeparated(rawArgs)
		envMap := parseFuzzEnv(rawEnv)

		memFS := fstest.MapFS{
			"osmia.toml": &fstest.MapFile{Data: tomlBytes},
		}
		readFile := func(path string) ([]byte, error) {
			if path == "missing.toml" {
				return nil, errors.New("file not found")
			}
			// Serve in-memory TOML bytes for any non-empty path without touching disk.
			if f, ok := memFS["osmia.toml"]; ok {
				return f.Data, nil
			}
			return nil, errors.New("file not found")
		}
		getenv := func(k string) (string, bool) {
			v, ok := envMap[k]
			return v, ok
		}

		cfg, err := Load(args, getenv, readFile)
		if err == nil {
			checkAcceptedConfig(t, cfg, args, envMap, tomlBytes)
		} else if err.Error() == "" {
			t.Fatalf("Load returned an empty error message")
		}

		// Always fuzz TOML loading directly even when rawArgs/rawEnv do not pass --config.
		fileCfg, fileErr := Load([]string{"--config=osmia.toml"}, noEnv, readFile)
		if fileErr == nil {
			checkAcceptedConfig(t, fileCfg, []string{"--config=osmia.toml"}, nil, tomlBytes)
		} else if fileErr.Error() == "" {
			t.Fatalf("Load(--config) returned an empty error message")
		}

		// Probe secret-redaction guarantee across CLI, env, and TOML error paths.
		switch secretMode % 4 {
		case 0:
			_, serr := Load([]string{"--admin-token", fuzzSecretMarker}, noEnv, readFile)
			assertNoSecretLeak(t, "cli --admin-token", serr)
		case 1:
			_, serr := Load([]string{"--listen", fuzzSecretMarker}, noEnv, readFile)
			assertNoSecretLeak(t, "cli --listen", serr)
		case 2:
			secretEnv := func(k string) (string, bool) {
				if k == "OSMIA_ADMIN_TOKEN" {
					return fuzzSecretMarker, true
				}
				return "", false
			}
			_, serr := Load(nil, secretEnv, readFile)
			assertNoSecretLeak(t, "env OSMIA_ADMIN_TOKEN", serr)
		case 3:
			// Embed fuzzSecretMarker inside a TOML file derived from fuzzed bytes.
			probeTOML := append(append([]byte(nil), tomlBytes...), []byte("\nadmin-token = \""+fuzzSecretMarker+"\"\n")...)
			_, serr := Load([]string{"--config", "osmia.toml"}, noEnv, func(string) ([]byte, error) {
				return probeTOML, nil
			})
			assertNoSecretLeak(t, "toml admin-token", serr)

			// Also embed the secret inside a broken TOML value prefix.
			brokenTOML := append([]byte("admin-token = "+fuzzSecretMarker), tomlBytes...)
			_, berr := Load([]string{"--config", "osmia.toml"}, noEnv, func(string) ([]byte, error) {
				return brokenTOML, nil
			})
			assertNoSecretLeak(t, "toml broken admin-token", berr)
		}
	})
}

func checkAcceptedConfig(t *testing.T, cfg Config, args []string, envMap map[string]string, tomlBytes []byte) {
	t.Helper()

	host, _, err := net.SplitHostPort(cfg.Listen)
	if err != nil {
		t.Fatalf("accepted Config.Listen %q is not host:port: %v", cfg.Listen, err)
	}
	if ip := net.ParseIP(host); host != "localhost" && ip == nil {
		t.Fatalf("accepted Config.Listen %q is not an IP address or localhost", cfg.Listen)
	} else if host != "localhost" && !ip.IsLoopback() && cfg.TLSCert == "" && !cfg.Insecure {
		t.Fatalf("accepted non-loopback Config.Listen %q without TLS or --insecure", cfg.Listen)
	}
	if (cfg.TLSCert != "") != (cfg.TLSKey != "") {
		t.Fatalf("accepted unpaired TLS flags cert=%q key=%q", cfg.TLSCert, cfg.TLSKey)
	}
	if cfg.Insecure && (cfg.TLSCert != "" || cfg.TLSKey != "" || cfg.RaftCA != "") {
		t.Fatalf("accepted --insecure together with TLS or --raft-ca")
	}
	switch cfg.LogLevel {
	case slog.LevelDebug, slog.LevelInfo, slog.LevelWarn, slog.LevelError:
	default:
		t.Fatalf("accepted Config.LogLevel %v is not a valid log level", cfg.LogLevel)
	}

	// Settings must omit secrets.
	var settingKeys []string
	for _, attr := range cfg.Settings() {
		settingKeys = append(settingKeys, attr.Key)
	}
	if slices.Contains(settingKeys, "admin_token") {
		t.Fatalf("Config.Settings exposed admin_token")
	}

	// Every accepted CLI argument must be a valid --flag (no bare positional args).
	for i := 0; i < len(args); i++ {
		name, _, hasVal := strings.Cut(args[i], "=")
		if !strings.HasPrefix(name, "--") || name == "--" {
			t.Fatalf("accepted invalid CLI flag form %q at arg %d", args[i], i)
		}
		it, ok := item(name)
		if !ok {
			t.Fatalf("accepted unknown CLI flag %q", name)
		}
		if !hasVal && it.Kind() != 0 {
			// Skip the flag's value token when non-bool.
			if it.Name() != "--in-memory" && it.Name() != "--insecure" && it.Name() != "--auth" {
				i++
			}
		}
	}

	// When a config file was loaded, verify TOML had no unknown keys or "config".
	_, hasEnvCfg := envMap["OSMIA_CONFIG"]
	if cfg.ConfigFile != "" || hasEnvCfg {
		var doc map[string]any
		if err := toml.Unmarshal(tomlBytes, &doc); err != nil {
			t.Fatalf("accepted invalid TOML file: %v", err)
		}
		for k := range doc {
			it, ok := setting(k)
			if !ok {
				t.Fatalf("accepted unknown TOML key %q", k)
			}
			if it.Name() == "--config" {
				t.Fatalf("accepted disallowed TOML key %q", k)
			}
		}
	}
}

func assertNoSecretLeak(t *testing.T, label string, err error) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s unexpectedly succeeded", label)
	}
	if strings.Contains(err.Error(), fuzzSecretMarker) {
		t.Fatalf("%s leaked secret marker in error: %v", label, err)
	}
}
