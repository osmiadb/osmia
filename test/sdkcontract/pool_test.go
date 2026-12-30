package sdkcontract

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/osmiadb/osmia/internal/environment/clock"
	contractv1 "github.com/osmiadb/osmia/internal/gen/osmia/sdkcontract/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/sdkcontract/v1/sdkcontractv1connect"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

const (
	listenAnyPort      = "127.0.0.1:0"
	startupWaitLimit   = 30 * time.Second
	shutdownWaitLimit  = 15 * time.Second
	clientReadMaxBytes = 64 << 20
	realGoMemLimitEnv  = "GOMEMLIMIT=512MiB"
)

type outputLine struct {
	text   string
	fields map[string]any
}

func decodeLine(b []byte) outputLine {
	line := outputLine{text: string(b)}
	var fields map[string]any
	if err := json.Unmarshal(b, &fields); err == nil {
		line.fields = fields
	}
	return line
}

type startupKey struct {
	authEnabled bool
}

type rpcClients struct {
	db   osmiav1connect.DatabaseServiceClient
	test osmiav1connect.TestServiceClient
	ctrl sdkcontractv1connect.SurrogateControlServiceClient
	tr   *http.Transport
}

func newGRPCClients(addr string) rpcClients {
	var protocols http.Protocols
	protocols.SetUnencryptedHTTP2(true)
	tr := &http.Transport{Protocols: &protocols}
	hc := &http.Client{Transport: tr}
	cc := connect.NewClient(connecthttp.NewTransport(
		hc,
		"http://"+addr,
		connecthttp.WithGRPC(),
		connecthttp.WithReadMaxBytes(clientReadMaxBytes),
	))
	return rpcClients{
		db:   osmiav1connect.NewDatabaseServiceClient(cc),
		test: osmiav1connect.NewTestServiceClient(cc),
		ctrl: sdkcontractv1connect.NewSurrogateControlServiceClient(cc),
		tr:   tr,
	}
}

func (c rpcClients) close() {
	c.tr.CloseIdleConnections()
}

type realServer struct {
	proc       *procrunner.Process[outputLine]
	addr       string
	adminToken opt.Val[string]
	clients    rpcClients
}

func (s *realServer) stop(t *testing.T) {
	t.Helper()
	s.clients.close()
	exit, err := s.proc.Stop(shutdownWaitLimit)
	if err != nil {
		t.Errorf("stop osmia server %s: %v", s.addr, err)
		return
	}
	if exit.Code() != 0 {
		t.Errorf("osmia server %s exited with %d, want 0 (stderr=%s)", s.addr, exit.Code(), joinLines(s.proc.Lines(procrunner.Stderr)))
	}
}

func (s *realServer) adminCtx(ctx context.Context) contextHolder {
	c, info := connect.NewClientContext(ctx)
	if tok, ok := s.adminToken.Get(); ok {
		info.RequestHeader().Set("Authorization", "Bearer "+tok)
	}
	return contextHolder{ctx: c, info: info}
}

func (s *realServer) clearAndVerifyBoundaryRules(t *testing.T, ctx context.Context, when string) {
	t.Helper()
	h := s.adminCtx(ctx)
	if _, err := s.clients.test.ClearBoundaryRules(h.ctx, &osmiav1.ClearBoundaryRulesRequest{}); err != nil {
		t.Fatalf("%s: ClearBoundaryRules: %v", when, err)
	}
	h = s.adminCtx(ctx)
	listed, err := s.clients.test.ListBoundaryRules(h.ctx, &osmiav1.ListBoundaryRulesRequest{})
	if err != nil {
		t.Fatalf("%s: ListBoundaryRules: %v", when, err)
	}
	if len(listed.GetRules()) != 0 {
		t.Fatalf("%s: ListBoundaryRules returned %d rules after ClearBoundaryRules, want 0", when, len(listed.GetRules()))
	}
}

func startRealServer(baseDir string, cfg startupKey) (*realServer, time.Duration, error) {
	startedAt := clock.Real{}.MonoNow()
	args := []string{"--in-memory", "--listen", listenAnyPort}
	var dataDir string
	if cfg.authEnabled {
		dataDir = filepath.Join(baseDir, "data")
		args = append(args, "--data-dir", dataDir, "--auth")
	}
	// Use context.Background so Cleanup can send SIGTERM and wait for a
	// clean exit instead of t.Context cancellation racing in with SIGKILL.
	p, err := procrunner.Start(context.Background(), procrunner.Command{
		Path: osmiaBinPath,
		Args: args,
		Env:  []string{realGoMemLimitEnv},
	}, decodeLine)
	if err != nil {
		return nil, 0, fmt.Errorf("start osmia: %w", err)
	}
	ready := false
	defer func() {
		if !ready {
			_, _ = p.Stop(shutdownWaitLimit)
		}
	}()
	addr, err := awaitEventAddr(p, "server_started", "address")
	if err != nil {
		return nil, 0, err
	}
	var tok opt.Val[string]
	if cfg.authEnabled {
		raw, err := os.ReadFile(filepath.Join(dataDir, "admin-token"))
		if err != nil {
			return nil, 0, fmt.Errorf("read admin-token: %w", err)
		}
		tok = opt.Some(string(raw))
	}
	ready = true
	return &realServer{
		proc:       p,
		addr:       addr,
		adminToken: tok,
		clients:    newGRPCClients(addr),
	}, clock.Real{}.MonoNow().Sub(startedAt), nil
}

type surrogateServer struct {
	proc    *procrunner.Process[outputLine]
	addr    string
	clients rpcClients
}

func (s *surrogateServer) stop(t *testing.T) {
	t.Helper()
	s.clients.close()
	exit, err := s.proc.Stop(shutdownWaitLimit)
	if err != nil {
		t.Errorf("stop osmia-sdk-testserver %s: %v", s.addr, err)
		return
	}
	if exit.Code() != 0 {
		t.Errorf("osmia-sdk-testserver %s exited with %d, want 0 (stderr=%s)", s.addr, exit.Code(), joinLines(s.proc.Lines(procrunner.Stderr)))
	}
}

func startSurrogateServer() (*surrogateServer, time.Duration, error) {
	startedAt := clock.Real{}.MonoNow()
	p, err := procrunner.Start(context.Background(), procrunner.Command{
		Path: testserverBinPath,
		Args: []string{"--listen", listenAnyPort},
	}, decodeLine)
	if err != nil {
		return nil, 0, fmt.Errorf("start osmia-sdk-testserver: %w", err)
	}
	ready := false
	defer func() {
		if !ready {
			_, _ = p.Stop(shutdownWaitLimit)
		}
	}()
	addr, err := awaitEventAddr(p, "testserver_started", "addr")
	if err != nil {
		return nil, 0, err
	}
	ready = true
	return &surrogateServer{
		proc:    p,
		addr:    addr,
		clients: newGRPCClients(addr),
	}, clock.Real{}.MonoNow().Sub(startedAt), nil
}

func awaitEventAddr(p *procrunner.Process[outputLine], event, addrKey string) (string, error) {
	match := func(l outputLine) bool {
		ev, _ := l.fields["event"].(string)
		return ev == event
	}
	lines, out := p.Await(startupWaitLimit, func(lines []outputLine) bool {
		return slices.ContainsFunc(lines, match)
	})
	if out != procrunner.Done {
		return "", fmt.Errorf("waiting for %s ended with %v (stdout=%s, stderr=%s)", event, out, joinLines(lines), joinLines(p.Lines(procrunner.Stderr)))
	}
	idx := slices.IndexFunc(lines, match)
	addr, _ := lines[idx].fields[addrKey].(string)
	if addr == "" {
		return "", fmt.Errorf("%s line missing %q: %s", event, addrKey, lines[idx].text)
	}
	return addr, nil
}

func joinLines(lines []outputLine) string {
	if len(lines) == 0 {
		return ""
	}
	var out string
	for i, l := range lines {
		if i > 0 {
			out += "\n"
		}
		out += l.text
	}
	return out
}

// suitePool owns the pooled osmia --in-memory processes (keyed by
// ServerStartupConfig) and the single standing osmia-sdk-testserver process
// for one suite subtest.
type suitePool struct {
	authDataDir string
	real        map[startupKey]*realServer
	surrogate   *surrogateServer
}

func newSuitePool(t *testing.T) *suitePool {
	t.Helper()
	p := &suitePool{
		authDataDir: t.TempDir(),
		real:        map[startupKey]*realServer{},
	}
	t.Cleanup(func() {
		if p.surrogate != nil {
			p.surrogate.stop(t)
		}
		for _, cfg := range []startupKey{{authEnabled: false}, {authEnabled: true}} {
			if srv, ok := p.real[cfg]; ok {
				srv.stop(t)
			}
		}
	})
	return p
}

func (p *suitePool) acquireReal(t *testing.T, cfg startupKey) *realServer {
	t.Helper()
	if srv, ok := p.real[cfg]; ok {
		return srv
	}
	srv, elapsed, err := startRealServer(p.authDataDir, cfg)
	if err != nil {
		t.Fatalf("acquireReal(auth=%v): %v", cfg.authEnabled, err)
	}
	t.Logf("started osmia --in-memory (auth=%v) at %s in %s", cfg.authEnabled, srv.addr, elapsed)
	p.real[cfg] = srv
	return srv
}

func (p *suitePool) acquireSurrogate(t *testing.T) *surrogateServer {
	t.Helper()
	if p.surrogate == nil {
		srv, elapsed, err := startSurrogateServer()
		if err != nil {
			t.Fatalf("acquireSurrogate: %v", err)
		}
		t.Logf("started osmia-sdk-testserver at %s in %s", srv.addr, elapsed)
		p.surrogate = srv
	}
	return p.surrogate
}

func scriptUsesTCPClose(script *contractv1.SurrogateScript) bool {
	for _, it := range script.GetInteractions() {
		switch ex := it.GetExchange().(type) {
		case *contractv1.SurrogateInteraction_Unary:
			if ex.Unary.GetOutcome().GetDisconnect().GetMode() == contractv1.DisconnectMode_DISCONNECT_MODE_TCP_CLOSE {
				return true
			}
		case *contractv1.SurrogateInteraction_ServerStream:
			if ex.ServerStream.GetTerminal().GetDisconnect().GetMode() == contractv1.DisconnectMode_DISCONNECT_MODE_TCP_CLOSE {
				return true
			}
		case *contractv1.SurrogateInteraction_BidiStream:
			for _, step := range ex.BidiStream.GetSteps() {
				if step.GetTerminate().GetDisconnect().GetMode() == contractv1.DisconnectMode_DISCONNECT_MODE_TCP_CLOSE {
					return true
				}
			}
		}
	}
	return false
}
