package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
)

const (
	readyName         = "osmia ready"
	readyTimeout      = 5 * time.Second
	maxReadyBodyDrain = 4 << 10
)

// runReady sends GET /readyz without credentials or tags and maps HTTP 200 to
// exit 0 with empty stdout and stderr regardless of --format.
func runReady(ctx context.Context, args []string, sys IO) clidefs.ExitCode {
	return runReadyWithTransport(ctx, args, sys, nil)
}

func runReadyWithTransport(ctx context.Context, args []string, sys IO, rt http.RoundTripper) clidefs.ExitCode {
	po, _, err := parseCommandOptions(clidefs.CommandReady, args, nil, readyOptions, sys.LookupEnv)
	if errors.Is(err, errHelp) {
		if werr := writeReadyHelp(sys.Stdout); werr != nil {
			return fail(sys, readyName, werr)
		}
		return clidefs.ExitCode0
	}
	var opts remoteOptions
	if err == nil {
		opts, err = buildRemoteOptions(po, sys.StdoutTerminal, tagIgnore)
	}
	if err != nil {
		return fail(sys, readyName, err)
	}
	scheme, tlsCfg, err := resolveTransport(opts, sys.ReadFile, []string{"h2", "http/1.1"})
	if err != nil {
		return fail(sys, readyName, err)
	}
	closeIdle := func() {}
	if rt == nil {
		var protocols http.Protocols
		protocols.SetHTTP1(true)
		if tlsCfg != nil {
			protocols.SetHTTP2(true)
		}
		tr := &http.Transport{
			TLSClientConfig: tlsCfg,
			Protocols:       &protocols,
		}
		rt = tr
		closeIdle = tr.CloseIdleConnections
	}
	defer closeIdle()
	hc := &http.Client{
		Transport:     rt,
		CheckRedirect: noRedirect,
	}
	reqCtx, cancel := context.WithTimeout(ctx, readyTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, baseURL(scheme, opts.addr, "/readyz"), nil)
	if err != nil {
		return fail(sys, readyName, err)
	}
	res, err := hc.Do(req)
	if err != nil {
		return fail(sys, readyName, fmt.Errorf("request /readyz at %s: %w", opts.addr, err))
	}
	_, rerr := io.Copy(io.Discard, io.LimitReader(res.Body, maxReadyBodyDrain))
	cerr := res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fail(sys, readyName, fmt.Errorf("the server at %s returned HTTP %d from /readyz", opts.addr, res.StatusCode))
	}
	if rerr != nil {
		return fail(sys, readyName, fmt.Errorf("read /readyz response from %s: %w", opts.addr, rerr))
	}
	if cerr != nil {
		return fail(sys, readyName, fmt.Errorf("close /readyz response from %s: %w", opts.addr, cerr))
	}
	return clidefs.ExitCode0
}

func writeReadyHelp(w io.Writer) error {
	var b strings.Builder
	fmt.Fprintf(&b, "Usage: %s [flags]\n\n%s.\nSends GET /readyz without sending --token or --tag, and refuses --tenant and --fence-token.\n\nFlags:\n", readyName, clidefs.CommandReady.Description())
	b.WriteString("  --help, -h            Show this help message\n")
	writeCommonOptions(&b, clidefs.CommandReady)
	_, err := io.WriteString(w, b.String())
	return err
}
