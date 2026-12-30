package conformance

import (
	"context"
	"debug/buildinfo"
	"errors"
	"io"
	"maps"
	"net/http"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"

	"github.com/osmiadb/osmia/internal/gen/defs/metrics"
)

// endpointsResponse is the response of a plain HTTP GET.
type endpointsResponse struct {
	status int
	header http.Header
	body   []byte
}

// endpointsGet sends GET to the path p of the server s without a token.
func endpointsGet(t *testing.T, s *osmiaServer, p string) endpointsResponse {
	t.Helper()
	return endpointsGetCtx(t, t.Context(), s, p)
}

func endpointsGetCtx(t *testing.T, ctx context.Context, s *osmiaServer, p string) endpointsResponse {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.baseURL()+p, nil)
	if err != nil {
		t.Fatalf("make the request GET %s: %v", p, err)
	}
	tr := &http.Transport{}
	defer tr.CloseIdleConnections()
	res, err := (&http.Client{Transport: tr}).Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", p, err)
	}
	body, err := io.ReadAll(res.Body)
	err = errors.Join(err, res.Body.Close())
	if err != nil {
		t.Fatalf("read the body of GET %s: %v", p, err)
	}
	return endpointsResponse{status: res.StatusCode, header: res.Header, body: body}
}

// endpointsScrape gets /metrics from s, and parses it with the parser of
// Prometheus. It fails the test when the output is not the text format of
// Prometheus.
func endpointsScrape(t *testing.T, s *osmiaServer) map[string]*dto.MetricFamily {
	t.Helper()
	return endpointsScrapeCtx(t, t.Context(), s)
}

func endpointsScrapeCtx(t *testing.T, ctx context.Context, s *osmiaServer) map[string]*dto.MetricFamily {
	t.Helper()
	res := endpointsGetCtx(t, ctx, s, "/metrics")
	if res.status != http.StatusOK {
		t.Fatalf("GET /metrics = %d, want 200", res.status)
	}
	if f := expfmt.ResponseFormat(res.header); f.FormatType() != expfmt.TypeTextPlain {
		t.Fatalf("GET /metrics has the Content-Type %q, want the text format of Prometheus", res.header.Get("Content-Type"))
	}
	parser := expfmt.NewTextParser(model.LegacyValidation)
	families, err := parser.TextToMetricFamilies(strings.NewReader(string(res.body)))
	if err != nil {
		t.Fatalf("the output of /metrics is not the text format of Prometheus: %v\n%s", err, res.body)
	}
	return families
}

// endpointsLabels returns the labels of m as a map.
func endpointsLabels(m *dto.Metric) map[string]string {
	out := map[string]string{}
	for _, l := range m.GetLabel() {
		out[l.GetName()] = l.GetValue()
	}
	return out
}

func TestEndpointsServeEverythingOnTheListenPort(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   NoTransactions("calls GetServerInfo and HTTP endpoints only"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			got := newClient(t, s, c.entryPoint).getServerInfo(t)
			if got.code != 0 && got.code != connect.CodeUnimplemented {
				t.Errorf("GetServerInfo on %s = %+v, want an answer of the RPC", s.addr, got)
			}
			for _, p := range []string{"/metrics", "/healthz", "/readyz"} {
				if res := endpointsGet(t, s, p); res.status != http.StatusOK {
					t.Errorf("GET %s on %s = %d, want 200", p, s.addr, res.status)
				}
			}
		},
	})
}

func TestEndpointsHealthzAndReadyzAnswerWithOnlyTheStatus(t *testing.T) {
	parallel(t)
	s := startServer(t)
	for _, p := range []string{"/healthz", "/readyz"} {
		res := endpointsGet(t, s, p)
		if res.status != http.StatusOK || len(res.body) != 0 {
			t.Errorf("GET %s without a token = %d with the body %q, want 200 with no body", p, res.status, res.body)
		}
	}
}

func TestEndpointsMetricsIsPrometheusText(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   NoTransactions("calls GetServerInfo and scrapes /metrics only"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			rpc := newClient(t, s, c.entryPoint).getServerInfo(t)
			families := endpointsScrape(t, s)

			items := map[string]metrics.Item{}
			for _, it := range metrics.Items() {
				items[it.Name()] = it
			}
			for name, f := range families {
				it, ok := items[name]
				if !ok {
					t.Errorf("/metrics has the metric %s, which is not in the list of metrics", name)
					continue
				}
				if got, want := strings.ToLower(f.GetType().String()), it.Type().String(); got != want {
					t.Errorf("%s has the type %s, want %s", name, got, want)
				}
				if f.GetHelp() != it.Description() {
					t.Errorf("%s has the HELP %q, want %q", name, f.GetHelp(), it.Description())
				}
				for _, m := range f.GetMetric() {
					var names []string
					for n := range endpointsLabels(m) {
						names = append(names, n)
					}
					if want := it.Labels(); !endpointsSameStrings(names, want) {
						t.Errorf("a series of %s has the labels %q, want %q", name, names, want)
					}
				}
			}

			var version string
			for _, l := range s.p.logLines() {
				if l.fields["event"] == "server_started" {
					version, _ = l.fields["version"].(string)
				}
			}
			// The Go toolchain records the commit and its own version in the
			// binary. The test reads them from the file of the binary.
			info, err := buildinfo.ReadFile(osmiaPath(t))
			if err != nil {
				t.Fatalf("read the build information of osmia: %v", err)
			}
			commit := "unknown"
			for _, s := range info.Settings {
				if s.Key == "vcs.revision" && s.Value != "" {
					commit = s.Value
				}
			}
			wantBuild := map[string]string{"version": version, "commit": commit, "go_version": info.GoVersion}
			build := families["osmia_build_info"].GetMetric()
			if len(build) != 1 || build[0].GetGauge().GetValue() != 1 || !maps.Equal(endpointsLabels(build[0]), wantBuild) {
				t.Errorf("osmia_build_info = %v, want one series with the value 1 and the labels %v: the version of server_started, and the commit and the version of Go of the binary", build, wantBuild)
			}

			failures := families["osmia_log_write_failures_total"].GetMetric()
			if len(failures) != 1 || failures[0].GetCounter().GetValue() != 0 {
				t.Errorf("osmia_log_write_failures_total = %v, want one series with the value 0", failures)
			}

			code := "OK"
			if rpc.code != 0 {
				code = strings.ToUpper(rpc.code.String())
			}
			wantLabels := map[string]string{"method": "GetServerInfo", "grpc_code": code, "reason": rpc.reason}
			requests := families["osmia_rpc_requests_total"].GetMetric()
			if len(requests) != 1 || requests[0].GetCounter().GetValue() != 1 || !maps.Equal(endpointsLabels(requests[0]), wantLabels) {
				t.Errorf("osmia_rpc_requests_total = %v, want one series %v with the value 1", requests, wantLabels)
			}

			durations := families["osmia_rpc_request_duration_seconds"].GetMetric()
			if len(durations) != 1 || durations[0].GetHistogram().GetSampleCount() != 1 || endpointsLabels(durations[0])["method"] != "GetServerInfo" {
				t.Errorf("osmia_rpc_request_duration_seconds = %v, want one series of GetServerInfo with one sample", durations)
			}
		},
	})
}

func TestEndpointsMetricsHaveNoTenantLabel(t *testing.T) {
	parallel(t)
	s := startServer(t)
	for _, e := range entryPoints {
		newClient(t, s, e).getServerInfo(t)
	}
	families := endpointsScrape(t, s)
	if len(families) == 0 {
		t.Fatal("/metrics returned no metric")
	}
	for name, f := range families {
		for _, m := range f.GetMetric() {
			for l := range endpointsLabels(m) {
				if slices.Contains(strings.Split(l, "_"), "tenant") {
					t.Errorf("the metric %s has the label %s, which holds a tenant", name, l)
				}
			}
		}
	}
}

// The server counts the log lines that it cannot write. It answers 200 on
// /readyz only after it tried to write the line of server_started, so the
// answer of /metrics after that has the line in the count.
//
// The other tests wait for the line of server_started before they connect.
// This test does not: it asks /readyz as early as the server accepts a
// connection. So it also finds a server that is ready before it tried to
// write the line.
func TestEndpointsCountLogLinesThatCannotBeWritten(t *testing.T) {
	parallel(t)
	useDefaultAddress(t)
	// /dev/full fails every write, so the server cannot write any log line.
	full, err := os.OpenFile("/dev/full", os.O_WRONLY, 0)
	if err != nil {
		t.Skipf("this test needs /dev/full: %v", err)
	}
	t.Cleanup(func() {
		if err := full.Close(); err != nil {
			t.Errorf("close /dev/full: %v", err)
		}
	})
	// The test cannot read a line of the server, so it cannot learn a port
	// that the operating system chose. The server listens on its default
	// address.
	admission.AdmitWeight(t, serverWeight(false))
	p := startProgramTo(t, osmiaPath(t), []string{"--in-memory"}, osmiaEnv(nil), full)

	// The test tries to connect again and again, without a pause. So its
	// request reaches the server as early as the server takes one.
	for !connects(t, defaultAddress) {
		select {
		case <-p.exited:
			t.Fatalf("osmia exited with %d before it listened on %s", p.wait(t), defaultAddress)
		default:
		}
	}

	s := &osmiaServer{addr: defaultAddress}
	for endpointsGet(t, s, "/readyz").status != http.StatusOK {
		select {
		case <-p.exited:
			t.Fatalf("osmia exited with %d before it was ready", p.wait(t))
		default:
		}
	}
	families := endpointsScrape(t, s)
	failures := families["osmia_log_write_failures_total"].GetMetric()
	// The server could not write at least the line of server_started.
	if len(failures) != 1 || failures[0].GetCounter().GetValue() < 1 {
		t.Errorf("osmia_log_write_failures_total = %v, want one series with a value of 1 or more", failures)
	}
}

func TestEndpointsListenOnlyOnLoopback(t *testing.T) {
	parallel(t)
	for _, host := range []string{"0.0.0.0", "", "[::]"} {
		t.Run("host="+host, func(t *testing.T) {
			addr := host + ":0"
			p := startOsmia(t, []string{"--in-memory", "--listen", addr}, nil)
			if code := p.wait(t); code != 3 {
				t.Errorf("osmia --listen %s exited with %d, want 3", addr, code)
			}
			lines := p.logLines()
			if !slices.ContainsFunc(lines, func(l outputLine) bool { return l.fields["event"] == "startup_failed" }) {
				t.Errorf("osmia --listen %s wrote no line of startup_failed: %q", addr, lines)
			}
			if slices.ContainsFunc(lines, func(l outputLine) bool { return l.fields["event"] == "server_started" }) {
				t.Errorf("osmia --listen %s wrote a line of server_started: %q", addr, lines)
			}
		})
	}
}

// endpointsSameStrings reports whether a and b have the same strings in any
// order.
func endpointsSameStrings(a, b []string) bool {
	a, b = slices.Clone(a), slices.Clone(b)
	slices.Sort(a)
	slices.Sort(b)
	return slices.Equal(a, b)
}

// The server returns the standard metrics of the process. The test reads
// them from /metrics, and checks each value against what the test sees of
// the process from outside.
func TestEndpointsMetricsHaveTheProcessMetrics(t *testing.T) {
	parallel(t)
	if runtime.GOOS != "linux" {
		t.Skip("the server returns the metrics of the process only on Linux")
	}
	// Reserve admission before capturing before so queue wait time does not
	// widen the bracket around process_start_time_seconds.
	admission.AdmitWeight(t, serverWeight(false))
	before := osClock.WallNow().Time()
	s := startServer(t)
	families := endpointsScrape(t, s)
	after := osClock.WallNow().Time()

	value := func(name string) float64 {
		t.Helper()
		ms := families[name].GetMetric()
		if len(ms) != 1 {
			t.Fatalf("%s = %v, want one series", name, ms)
		}
		if c := ms[0].GetCounter(); c != nil {
			return c.GetValue()
		}
		return ms[0].GetGauge().GetValue()
	}
	// The kernel gives the start time in ticks after the boot, and the time
	// of the boot in whole seconds, so the value can be off by a second.
	start := value("process_start_time_seconds")
	if lo, hi := float64(before.Unix()-2), float64(after.Unix()+2); start < lo || start > hi {
		t.Errorf("process_start_time_seconds = %v, want a time between %v and %v, when the test started the server", start, lo, hi)
	}
	if cpu := value("process_cpu_seconds_total"); cpu < 0 {
		t.Errorf("process_cpu_seconds_total = %v, want 0 or more", cpu)
	}
	if rss := value("process_resident_memory_bytes"); rss <= 0 {
		t.Errorf("process_resident_memory_bytes = %v, want more than 0", rss)
	}
	// The server has at least the listener and the log open.
	open := value("process_open_fds")
	if open < 1 {
		t.Errorf("process_open_fds = %v, want 1 or more", open)
	}
	if limit := value("process_max_fds"); limit < open {
		t.Errorf("process_max_fds = %v, want %v or more, the value of process_open_fds", limit, open)
	}
}

// endpointsGauge returns the value of the gauge name without labels in
// families. It fails the test when the gauge does not have one series.
func endpointsGauge(t *testing.T, families map[string]*dto.MetricFamily, name string) float64 {
	t.Helper()
	ms := families[name].GetMetric()
	if len(ms) != 1 {
		t.Fatalf("%s = %v, want one series", name, ms)
	}
	return ms[0].GetGauge().GetValue()
}

// An operator who sets GOMEMLIMIT keeps the limit that it gives, and
// osmia_memory_limit_bytes shows it.
func TestEndpointsMemoryLimitKeepsGOMEMLIMIT(t *testing.T) {
	parallel(t)
	s := startServerWithEnv(t, []string{"GOMEMLIMIT=100MiB"})
	if got := endpointsGauge(t, endpointsScrape(t, s), "osmia_memory_limit_bytes"); got != 100<<20 {
		t.Errorf("osmia_memory_limit_bytes with GOMEMLIMIT=100MiB = %v, want %v", got, 100<<20)
	}
}

// Without GOMEMLIMIT, the server sets its memory limit to 75 percent of the
// memory that it can use: the limit of its cgroup, or the memory of the host
// when it is smaller.
func TestEndpointsMemoryLimitIsAShareOfTheUsableMemory(t *testing.T) {
	parallel(t)
	if runtime.GOOS != "linux" {
		t.Skip("the server derives its memory limit only on Linux")
	}
	// startOsmia would give the server the GOMEMLIMIT of osmiaEnv.
	admission.AdmitWeight(t, serverWeight(false))
	p := startProgram(t, osmiaPath(t), []string{"--in-memory", "--listen", listenAnyPort}, nil)
	outputCheck.watch(p)
	got := endpointsGauge(t, endpointsScrape(t, awaitServer(t, p)), "osmia_memory_limit_bytes")

	meminfo, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		t.Fatalf("read the memory of the host: %v", err)
	}
	var hostKB float64
	for line := range strings.Lines(string(meminfo)) {
		if rest, ok := strings.CutPrefix(line, "MemTotal:"); ok {
			hostKB, err = strconv.ParseFloat(strings.TrimSuffix(strings.TrimSpace(rest), " kB"), 64)
			if err != nil {
				t.Fatalf("parse MemTotal of /proc/meminfo: %v", err)
			}
		}
	}
	upper := hostKB * 1024 * 3 / 4
	// The server runs in the cgroup of the test. On version 2, the limit of
	// that cgroup bounds the limit of the server too.
	if cgroup, err := os.ReadFile("/proc/self/cgroup"); err == nil {
		if p, ok := strings.CutPrefix(strings.TrimSpace(string(cgroup)), "0::"); ok {
			if max, err := os.ReadFile("/sys/fs/cgroup" + p + "/memory.max"); err == nil {
				if n, err := strconv.ParseFloat(strings.TrimSpace(string(max)), 64); err == nil {
					upper = min(upper, n*3/4)
				}
			}
		}
	}
	if got <= 0 || got > upper {
		t.Errorf("osmia_memory_limit_bytes = %v, want more than 0 and at most %v, 75 percent of the usable memory", got, upper)
	}
}
