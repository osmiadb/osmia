package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
)

const createAdminTokenName = "osmia create-admin-token"

// runCreateAdminToken rotates the reserved admin token offline via
// sys.CreateAdminToken and writes only the token file path to stdout.
func runCreateAdminToken(ctx context.Context, args []string, sys IO) clidefs.ExitCode {
	opts, _, err := parseRemote(clidefs.CommandCreateAdminToken, args, nil, sys.LookupEnv, sys.StdoutTerminal)
	if errors.Is(err, errHelp) {
		if werr := writeCreateAdminTokenHelp(sys.Stdout); werr != nil {
			return fail(sys, createAdminTokenName, werr)
		}
		return clidefs.ExitCode0
	}
	if err != nil {
		return fail(sys, createAdminTokenName, err)
	}
	if sys.CreateAdminToken == nil {
		return fail(sys, createAdminTokenName, errors.New("offline admin token creation is not available in this invocation"))
	}
	tokenPath, err := sys.CreateAdminToken(ctx, opts.dataDir)
	if err != nil {
		return fail(sys, createAdminTokenName, err)
	}
	if _, err := fmt.Fprintln(sys.Stdout, tokenPath); err != nil {
		return fail(sys, createAdminTokenName, err)
	}
	return clidefs.ExitCode0
}

func writeCreateAdminTokenHelp(w io.Writer) error {
	var b strings.Builder
	fmt.Fprintf(&b, "Usage: %s [flags]\n\n%s.\nThe server must be stopped.\n\nFlags:\n", createAdminTokenName, clidefs.CommandCreateAdminToken.Description())
	b.WriteString("  --help, -h            Show this help message\n")
	writeCommonOptions(&b, clidefs.CommandCreateAdminToken)
	_, err := io.WriteString(w, b.String())
	return err
}
