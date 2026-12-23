package config

import (
	"fmt"
	"net"
	"slices"

	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/gen/defs/serverflags"
)

// implementedFlags are the flags whose features the server implements. A
// setting of any other flag makes the server not start, because the server
// would ignore it.
var implementedFlags = []serverflags.Item{
	serverflags.Config,
	serverflags.DataDir,
	serverflags.Listen,
	serverflags.TlsCert,
	serverflags.TlsKey,
	serverflags.Insecure,
	serverflags.Auth,
	serverflags.AdminToken,
	serverflags.LogLevel,
	serverflags.BackupUrl,
	serverflags.BackupRetention,
	serverflags.InMemory,
	serverflags.Quiesce,
}

// implemented reports whether the server implements the feature of the flag.
func implemented(it serverflags.Item) bool {
	return slices.Contains(implementedFlags, it)
}

// validate checks the settings that Load has read from all the sources.
func validate(c Config) error {
	if (c.TLSCert != "") != (c.TLSKey != "") {
		return fmt.Errorf("the settings %s and %s must be set together", serverflags.TlsCert.Name(), serverflags.TlsKey.Name())
	}
	if c.Insecure && (c.TLSCert != "" || c.TLSKey != "" || c.RaftCA != "") {
		return fmt.Errorf("the setting %s cannot be used with %s, %s, or %s", serverflags.Insecure.Name(), serverflags.TlsCert.Name(), serverflags.TlsKey.Name(), serverflags.RaftCa.Name())
	}
	if raw := c.AdminToken.Value(); raw != "" {
		if _, err := fencetoken.ParseStaticToken(raw); err != nil {
			return fmt.Errorf("the setting %s is not a valid static token: expected %s followed by 43 canonical base64url characters", serverflags.AdminToken.Name(), fencetoken.StaticPrefix)
		}
	}
	// The server resolves localhost when it starts and re-checks the resolved
	// addresses then.
	host, _, err := net.SplitHostPort(c.Listen)
	if err != nil {
		return fmt.Errorf("the setting %s is not an address", serverflags.Listen.Name())
	}
	ip := net.ParseIP(host)
	if host != "localhost" && ip == nil {
		return fmt.Errorf("the setting %s is not an address", serverflags.Listen.Name())
	}
	if host != "localhost" && !ip.IsLoopback() && c.TLSCert == "" && !c.Insecure {
		return fmt.Errorf("the setting %s is not a loopback address; set %s and %s, or set %s", serverflags.Listen.Name(), serverflags.TlsCert.Name(), serverflags.TlsKey.Name(), serverflags.Insecure.Name())
	}
	return nil
}
