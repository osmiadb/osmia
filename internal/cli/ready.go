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
	opts, _, err := parseOptions(clidefs.CommandReady, args, nil, []clidefs.Option{clidefs.OptionTag}, sys.LookupEnv, sys.StdoutTerminal)
	if errors.Is(err, errHelp) {
		if werr := writeReadyHelp(sys.Stdout); werr != nil {
			return fail(sys, readyName, werr)
		}
		return clidefs.ExitCode0
	}
	if err == nil && opts.hasTenant {
		err = usagef("%s does not take %s or %s", readyName, clidefs.OptionTenant.Name(), clidefs.OptionTenant.Env())
	}
	if err == nil && opts.hasFenceToken {
		err = usagef("%s does not take %s or %s", readyName, clidefs.OptionFenceToken.Name(), clidefs.OptionFenceToken.Env())
	}
	if err != nil {
		return fail(sys, readyName, err)
	}
	scheme, tlsCfg, err := resolveTransport(opts, sys.ReadFile, []string{"h2", "http/1.1"})
	if err != nil {
		return fail(sys, readyName, err)
	}
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	if tlsCfg != nil {
		protocols.SetHTTP2(true)
	}
	tr := &http.Transport{
		TLSClientConfig: tlsCfg,
		Protocols:       &protocols,
	}
	defer tr.CloseIdleConnections()
	hc := &http.Client{
		Transport: tr,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	reqCtx, cancel := context.WithTimeout(ctx, readyTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, scheme+"://"+opts.addr+"/readyz", nil)
	if err != nil {
		return fail(sys, readyName, err)
	}
	res, err := hc.Do(req)
	if err != nil {
		return fail(sys, readyName, fmt.Errorf("request /readyz at %s: %w", opts.addr, err))
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, maxReadyBodyDrain))
	cerr := res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fail(sys, readyName, fmt.Errorf("the server at %s returned HTTP %d from /readyz", opts.addr, res.StatusCode))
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
