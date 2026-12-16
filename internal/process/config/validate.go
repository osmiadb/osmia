package config

import (
	"fmt"
	"net"
	"slices"

	"github.com/osmiadb/osmia/internal/gen/defs/serverflags"
)

// implementedFlags are the flags whose features the server implements. A
// setting of any other flag makes the server not start, because the server
// would ignore it.
var implementedFlags = []serverflags.Item{serverflags.Config, serverflags.DataDir, serverflags.Listen, serverflags.LogLevel, serverflags.InMemory}

// implemented reports whether the server implements the feature of the flag.
func implemented(it serverflags.Item) bool {
	return slices.Contains(implementedFlags, it)
}

// validate checks the settings that Load has read from all the sources.
func validate(c Config) error {
	// The server does not implement authentication, so it listens only on a
	// loopback address, where every connection is trusted. The server
	// resolves localhost when it starts, and checks the addresses then.
	host, _, err := net.SplitHostPort(c.Listen)
	if err != nil {
		return fmt.Errorf("the setting %s is not an address", serverflags.Listen.Name())
	}
	if ip := net.ParseIP(host); host != "localhost" && (ip == nil || !ip.IsLoopback()) {
		return fmt.Errorf("the setting %s is not a loopback address; the server does not implement authentication, and listens only on 127.0.0.0/8 or ::1", serverflags.Listen.Name())
	}
	return nil
}
