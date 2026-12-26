package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"slices"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/opt"
)

const cloneName = "osmia clone"

// CloneTarget is the sealed source of a CloneRequest.
type CloneTarget interface {
	isCloneTarget()
}

// CloneLocalTarget selects an offline clone from a stopped local directory.
type CloneLocalTarget struct {
	Dir string
}

// CloneRemoteTarget selects an online clone over a configured RPC client.
type CloneRemoteTarget struct {
	Client osmiav1connect.DatabaseServiceClient
}

func (CloneLocalTarget) isCloneTarget()  {}
func (CloneRemoteTarget) isCloneTarget() {}

// CloneRequest carries validated arguments of osmia clone.
type CloneRequest struct {
	DataDir string
	Target  CloneTarget
}

// CloneResult summarizes a completed clone for CLI output.
type CloneResult struct {
	DatabaseID ids.DatabaseID
	CutTime    time.Time
	ShardCount int
}

// classifyCloneSource classifies raw as a remote <host>:<port> address or a
// local directory path. Remote <host>:<port> detection (no '/', non-empty
// host, decimal port in 1..65535) always runs before local path and stat
// checks so a local directory literally named host:port must be passed as
// ./host:port.
func classifyCloneSource(raw string, stat func(string) (fs.FileInfo, error)) (isRemote bool, err error) {
	if raw == "" {
		return false, usagef("the flag --from is required and must not be empty")
	}
	if !strings.ContainsRune(raw, '/') {
		if host, portStr, splitErr := net.SplitHostPort(raw); splitErr == nil && host != "" && isValidPort(portStr) {
			return true, nil
		}
	}
	if strings.ContainsRune(raw, '/') || raw == "." || raw == ".." {
		return false, nil
	}
	if stat != nil {
		if info, serr := stat(raw); serr == nil && info.IsDir() {
			return false, nil
		}
	}
	return false, usagef("the flag --from %q must be a <host>:<port> address or a local directory path", raw)
}

func isValidPort(s string) bool {
	if len(s) == 0 {
		return false
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	n, err := strconv.ParseUint(s, 10, 16)
	return err == nil && n >= 1 && n <= 65535
}

func runClone(ctx context.Context, args []string, sys IO) clidefs.ExitCode {
	var (
		from          string
		fromSet       bool
		token         string
		tokenSet      bool
		tlsCA         string
		tlsCASet      bool
		insecureRaw   string
		insecureSet   bool
		tenantRaw     string
		tenantSet     bool
		fenceTokenRaw string
		fenceTokenSet bool
	)
	own := []commandFlag{
		{name: "--from", value: &from, set: &fromSet},
		{name: "--token", value: &token, set: &tokenSet},
		{name: "--tls-ca", value: &tlsCA, set: &tlsCASet},
		{name: "--insecure", value: &insecureRaw, set: &insecureSet, boolean: true},
		{name: "--tenant", value: &tenantRaw, set: &tenantSet},
		{name: "--fence-token", value: &fenceTokenRaw, set: &fenceTokenSet},
	}
	po, _, err := parseCommandOptions(clidefs.CommandClone, args, own, localBuiltOptions, sys.LookupEnv)
	if errors.Is(err, errHelp) {
		if werr := writeCloneHelp(sys.Stdout); werr != nil {
			return fail(sys, cloneName, werr)
		}
		return clidefs.ExitCode0
	}
	if err != nil {
		return fail(sys, cloneName, err)
	}
	if tenantSet {
		return fail(sys, cloneName, usagef("osmia clone does not accept the flag --tenant"))
	}
	if fenceTokenSet {
		return fail(sys, cloneName, usagef("osmia clone does not accept the flag --fence-token"))
	}
	if sys.LookupEnv != nil {
		if _, ok := sys.LookupEnv(clidefs.OptionTenant.Env()); ok {
			return fail(sys, cloneName, usagef("osmia clone does not accept %s from the environment variable %s", clidefs.OptionTenant.Name(), clidefs.OptionTenant.Env()))
		}
		if _, ok := sys.LookupEnv(clidefs.OptionFenceToken.Env()); ok {
			return fail(sys, cloneName, usagef("osmia clone does not accept %s from the environment variable %s", clidefs.OptionFenceToken.Name(), clidefs.OptionFenceToken.Env()))
		}
	}
	if !fromSet || from == "" {
		return fail(sys, cloneName, usagef("the flag --from is required and must not be empty"))
	}
	dataDir, hasDataDir := po.values[clidefs.OptionDataDir.Name()]
	if !hasDataDir || dataDir == "" {
		return fail(sys, cloneName, usagef("the flag --data-dir is required and must not be empty"))
	}
	isRemote, err := classifyCloneSource(from, sys.Stat)
	if err != nil {
		return fail(sys, cloneName, err)
	}
	var target CloneTarget
	closeIdle := func() {}
	if isRemote {
		ropts, rerr := buildCloneRemoteOptions(from, token, tokenSet, tlsCA, tlsCASet, insecureRaw, insecureSet, sys.LookupEnv)
		if rerr != nil {
			return fail(sys, cloneName, rerr)
		}
		client, cleanup, cerr := newDatabaseClient(ropts, sys.ReadFile)
		if cerr != nil {
			return fail(sys, cloneName, cerr)
		}
		closeIdle = cleanup
		target = CloneRemoteTarget{Client: client}
	} else {
		target = CloneLocalTarget{Dir: from}
	}
	defer closeIdle()
	if sys.Clone == nil {
		return fail(sys, cloneName, errors.New("clone is not available in this invocation"))
	}
	res, err := sys.Clone(ctx, CloneRequest{
		DataDir: dataDir,
		Target:  target,
	})
	if err != nil {
		if isRemote {
			err = formatJoinedRPCError(err)
		}
		return fail(sys, cloneName, err)
	}
	if _, err := fmt.Fprintf(sys.Stdout, "cloned database %s at %s (%d shards)\n",
		res.DatabaseID.String(), res.CutTime.UTC().Format(time.RFC3339Nano), res.ShardCount); err != nil {
		return fail(sys, cloneName, err)
	}
	return clidefs.ExitCode0
}

func buildCloneRemoteOptions(
	addr string,
	token string, tokenSet bool,
	tlsCA string, tlsCASet bool,
	insecureRaw string, insecureSet bool,
	lookupEnv func(string) (string, bool),
) (remoteOptions, error) {
	if err := checkAddr(addr); err != nil {
		return remoteOptions{}, usagef("the flag --from: %v", err)
	}
	if !tokenSet && lookupEnv != nil {
		if v, ok := lookupEnv(clidefs.OptionToken.Env()); ok {
			token, tokenSet = v, true
		}
	}
	if tokenSet {
		if err := checkTokenHeader(token); err != nil {
			return remoteOptions{}, usagef("the option --token: %v", err)
		}
	}
	if !tlsCASet && lookupEnv != nil {
		if v, ok := lookupEnv(clidefs.OptionTlsCa.Env()); ok {
			tlsCA, tlsCASet = v, true
		}
	}
	if tlsCASet && tlsCA == "" {
		return remoteOptions{}, usagef("the option --tls-ca: the CA certificate path must not be empty")
	}
	if !insecureSet && lookupEnv != nil {
		if v, ok := lookupEnv(clidefs.OptionInsecure.Env()); ok {
			if err := checkBool(clidefs.OptionInsecure.Name(), v); err != nil {
				return remoteOptions{}, usagef("the environment variable %s: %v", clidefs.OptionInsecure.Env(), err)
			}
			insecureRaw, insecureSet = v, true
		}
	}
	insecure := insecureSet && insecureRaw == "true"
	caOpt := opt.None[string]()
	if tlsCASet {
		caOpt = opt.Some(tlsCA)
	}
	if caOpt.IsSome() && insecure {
		return remoteOptions{}, usagef("%s and %s cannot be used together", clidefs.OptionTlsCa.Name(), clidefs.OptionInsecure.Name())
	}
	return remoteOptions{
		addr:     addr,
		token:    fencetoken.NewBearerSecret(token),
		tlsCA:    caOpt,
		insecure: insecure,
	}, nil
}

func writeCloneHelp(w io.Writer) error {
	var b strings.Builder
	fmt.Fprintf(&b, "Usage: %s --from <host:port|dir> --data-dir <new-dir> [flags]\n\n%s.\n%s.\n\nFlags:\n",
		cloneName, clidefs.CommandClone.Description(), clidefs.CommandClone.ServerState())
	b.WriteString("  --from <host:port|dir>  Live server address or stopped data directory (required)\n")
	b.WriteString("  --token <token>         Authentication token for a live server\n")
	b.WriteString("  --tls-ca <path>         CA certificate path for verifying a live server\n")
	b.WriteString("  --insecure              Connect without TLS to a non-loopback live server\n")
	b.WriteString("  --help, -h              Show this help message\n")
	writeCommonOptions(&b, clidefs.CommandClone)
	_, err := io.WriteString(w, b.String())
	return err
}

type multiUnwrapper interface {
	error
	Unwrap() []error
}

// formatJoinedRPCError formats each RPC error branch inside err with rpcError
// while keeping all other joined errors (such as failed staging cleanup) in
// order after the formatted RPC errors. Errors without a *connect.Error are
// returned unchanged.
func formatJoinedRPCError(err error) error {
	if _, ok := errors.AsType[*connect.Error](err); !ok {
		return err
	}
	var rpcParts, otherParts []error
	var visit func(error)
	visit = func(e error) {
		if e == nil {
			return
		}
		if _, ok := errors.AsType[*connect.Error](e); !ok {
			otherParts = append(otherParts, e)
			return
		}
		if u, ok := errors.AsType[multiUnwrapper](e); ok {
			children := u.Unwrap()
			// Only split when a child carries a *connect.Error, so a
			// *connect.Error whose Cause joins plain errors stays intact.
			if slices.ContainsFunc(children, func(c error) bool {
				_, has := errors.AsType[*connect.Error](c)
				return has
			}) {
				for _, child := range children {
					visit(child)
				}
				return
			}
		}
		rpcParts = append(rpcParts, rpcError("", e))
	}
	visit(err)
	return errors.Join(append(rpcParts, otherParts...)...)
}
