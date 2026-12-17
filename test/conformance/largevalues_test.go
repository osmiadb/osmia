package conformance

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"maps"
	"os/exec"
	"regexp"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"google.golang.org/protobuf/proto"
)

// A test of a limit of a size sends, receives, or makes the server hold
// values near that limit: tens of MiB, and up to 256 MiB. Its scenario sets
// large. A combination of such a scenario keeps about one CPU busy, and its
// server and its client take up to 2 GiB. With the race detector, it runs
// about 15 times as long, and takes up to 5 GiB. A runner of CI has four
// CPUs and 16 GiB.
//
// So at most largeValuesAtOnce combinations hold large values at once, and
// only one combination of each such scenario runs, unless the flag
// -large-all asks for every combination. The other combinations differ only
// in the entry point, the configuration, and the send mode, and the tests
// of small values run each of them. With the race detector, one
// combination runs even with the flag: the race detector looks for data
// races in the code that runs. With the flag and without the race detector,
// every combination runs, and the runner checks that they give the same
// outcomes.
func largeValuesAtOnce() int {
	if raceDetector {
		return 1
	}
	return 4
}

// largeAll is the flag -large-all.
var largeAll = flag.Bool("large-all", false, "run each scenario of large values in every combination, when the test binary has no race detector")

// largeOnce reports whether a scenario of large values runs in one
// combination only: the one that largeCombination returns.
func largeOnce() bool {
	return raceDetector || !*largeAll
}

// largeSkip is the reason of the skip of a combination of a scenario of
// large values that is not only.
func largeSkip(only combination) string {
	return "a scenario of large values runs only in " + only.name() + ", unless -large-all is given and the test binary has no race detector"
}

// largeCombination returns the combination of cs that a scenario of large
// values runs when it runs in one combination: the first entry point and
// send mode of cs, with the last of its configurations, which is the
// closest to a server in production.
func largeCombination(cs []combination) combination {
	only := cs[0]
	for _, c := range cs {
		if c.entryPoint == only.entryPoint && c.sendMode == only.sendMode {
			only = c
		}
	}
	return only
}

// largeMessageBytes is the size of a large message. A test that sends or
// receives a message of more bytes holds large values.
const largeMessageBytes = 8 << 20

// largeValues holds a place for each test that holds large values now.
var largeValues = make(chan struct{}, largeValuesAtOnce())

// largeHolders marks the tests that hold a place of largeValues.
var largeHolders = &byTest[bool]{values: map[string]bool{}}

// holdLargeValues waits for a place among the tests that hold large values,
// and keeps it for t until t ends. runScenario calls it for each
// combination of a scenario that sets large, before the combination starts
// its servers, so that the place covers their memory too.
func holdLargeValues(t *testing.T) {
	t.Helper()
	largeValues <- struct{}{}
	// The cleanup that t.Cleanup registers first runs last, after the
	// cleanups that stop the servers of t.
	t.Cleanup(func() { <-largeValues })
	largeHolders.set(t, true)
}

// holdLargeValuesWhile waits for a place among the tests that hold large
// values, runs f, and gives the place back when f ends. f must not wait for
// another test: that test may wait for the place.
func holdLargeValuesWhile(f func()) {
	largeValues <- struct{}{}
	defer func() { <-largeValues }()
	f()
}

// newConnectClient returns a client of transport for t. The client fails t
// when it sends or receives a message larger than largeMessageBytes, and t
// or a test that t is a subtest of does not hold a place of largeValues.
func newConnectClient(t *testing.T, transport connect.Transport) *connect.Client {
	return newConnectClientWith(t, transport)
}

// newConnectClientWith returns a client of transport with the size-checking
// interceptor and any extra interceptors.
func newConnectClientWith(t *testing.T, transport connect.Transport, extra ...connect.ClientInterceptor) *connect.Client {
	interceptors := make([]connect.ClientInterceptor, 0, 1+len(extra))
	interceptors = append(interceptors, func(next connect.ClientFunc) connect.ClientFunc {
		return func(ctx context.Context, spec connect.Spec) (connect.ClientStream, error) {
			stream, err := next(ctx, spec)
			if err != nil {
				return nil, err
			}
			return &sizeCheckedStream{ClientStream: stream, t: t, procedure: spec.Procedure}, nil
		}
	})
	interceptors = append(interceptors, extra...)
	return connect.NewClient(transport, interceptors...)
}

// sizeCheckedStream is a ClientStream that checks the size of each message
// that it sends or receives.
type sizeCheckedStream struct {
	connect.ClientStream
	t         *testing.T
	procedure string
}

func (s *sizeCheckedStream) Send(msg any) error {
	s.check("sends", msg)
	return s.ClientStream.Send(msg)
}

func (s *sizeCheckedStream) Receive(msg any) error {
	err := s.ClientStream.Receive(msg)
	if err == nil {
		s.check("receives", msg)
	}
	return err
}

// check fails the test of s when msg is larger than largeMessageBytes, and
// the test does not hold a place of largeValues.
func (s *sizeCheckedStream) check(verb string, msg any) {
	m, ok := msg.(proto.Message)
	if !ok {
		return
	}
	if n := proto.Size(m); n > largeMessageBytes {
		if _, held := largeHolders.nearest(s.t); !held {
			s.t.Errorf("the client of %s %s a message of %d bytes, more than %d, and the test holds no place for large values: its scenario must set large", s.procedure, verb, n, largeMessageBytes)
		}
	}
}

// A client fails its test when the test sends or receives a message larger
// than largeMessageBytes, and neither it nor a test that it is a subtest of
// called holdLargeValues. The child sends each message to a transport that
// answers each request with a prepared response.
func TestRunnerLargeMessagesNeedAPlace(t *testing.T) {
	parallel(t)
	if runsAsChild(t) {
		large := stringValue(strings.Repeat("x", largeMessageBytes))
		largeRequest := sqlBatch("SELECT CAST($p1 AS STRING)")
		largeRequest.Steps[0].Params = paramsOf(large)
		largeResponse := &osmiav1.ExecuteTxResponse{Results: []*osmiav1.StepResult{{Rows: &osmiav1.ResultSet{Rows: []*osmiav1.Row{values(large)}}}}}
		send := func(t *testing.T, req *osmiav1.ExecuteTxRequest, res *osmiav1.ExecuteTxResponse) {
			t.Helper()
			db := osmiav1connect.NewDatabaseServiceClient(newConnectClient(t, answers{res}))
			if _, err := rawTx(db, t.Context(), req); err != nil {
				t.Fatalf("ExecuteTx: %v", err)
			}
		}
		t.Run("small", func(t *testing.T) { send(t, sqlBatch("SELECT 1"), &osmiav1.ExecuteTxResponse{}) })
		t.Run("large request", func(t *testing.T) { send(t, largeRequest, &osmiav1.ExecuteTxResponse{}) })
		t.Run("large response", func(t *testing.T) { send(t, sqlBatch("SELECT 1"), largeResponse) })
		t.Run("place", func(t *testing.T) {
			holdLargeValues(t)
			send(t, largeRequest, largeResponse)
		})
		t.Run("place of the parent", func(t *testing.T) {
			holdLargeValues(t)
			t.Run("subtest", func(t *testing.T) { send(t, largeRequest, largeResponse) })
		})
		return
	}

	path, argv, env := childCommand(t, "-test.v")
	cmd := exec.Command(path, argv...)
	cmd.Env = env
	out, err := cmd.Output()
	if exitErr, ok := errors.AsType[*exec.ExitError](err); !ok || exitErr.ExitCode() != 1 {
		t.Fatalf("child returned %v, want exit code 1\n%s", err, out)
	}
	got := map[string]string{}
	for _, m := range regexp.MustCompile(`(?m)^\s*--- (\w+): (\S+) `).FindAllSubmatch(out, -1) {
		got[string(m[2])] = string(m[1])
	}
	name := t.Name()
	want := map[string]string{
		name:                                  "FAIL",
		name + "/small":                       "PASS",
		name + "/large_request":               "FAIL",
		name + "/large_response":              "FAIL",
		name + "/place":                       "PASS",
		name + "/place_of_the_parent":         "PASS",
		name + "/place_of_the_parent/subtest": "PASS",
	}
	if !maps.Equal(got, want) {
		t.Errorf("child reported %v, want %v\n%s", got, want, out)
	}
	for _, verb := range []string{"sends", "receives"} {
		if !strings.Contains(string(out), "ExecuteTx "+verb+" a message of") {
			t.Errorf("the output of the child names no message that the client %s\n%s", verb, out)
		}
	}
}

// Each combination of a scenario that sets large holds a place among the
// tests of large values. Only the combination that largeCombination returns
// runs, and the runner skips the others, unless -large-all is given and the
// test binary has no race detector.
func TestRunnerLargeScenarios(t *testing.T) {
	parallel(t)
	if runsAsChild(t) {
		runScenario(t, scenario{
			entry:     AllEntryPoints(),
			config:    AllConfigs(),
			send:      EachSendMode(),
			large:     true,
			skipAudit: true,
			run: func(t *testing.T, c combination) {
				if _, held := largeHolders.nearest(t); !held {
					t.Errorf("the combination %s holds no place for large values", c.name())
				}
			},
		})
		return
	}

	for _, tc := range []struct {
		cs   []combination
		want string
	}{
		{possible(entryPoints, []configuration{configInMemory, configSingleNode}, sendModes), "grpc,single-node,batch"},
		{possible([]entryPoint{entryHTTPJSON}, []configuration{configInMemory, configSingleNode}, nil), "http-json,single-node"},
		{possible([]entryPoint{entryGRPC}, []configuration{configInMemory}, []sendMode{sendInteractive}), "grpc,in-memory,interactive"},
	} {
		if got := largeCombination(tc.cs).name(); got != tc.want {
			t.Errorf("largeCombination of %v = %s, want %s", tc.cs, got, tc.want)
		}
	}

	for _, all := range []bool{false, true} {
		path, argv, env := childCommand(t, "-test.v", fmt.Sprintf("-large-all=%t", all))
		cmd := exec.Command(path, argv...)
		cmd.Env = env
		out, err := cmd.Output()
		if err != nil {
			t.Fatalf("child with -large-all=%t returned %v, want no error\n%s", all, err, out)
		}
		got := map[string]string{}
		for _, m := range regexp.MustCompile(`(?m)^\s*--- (\w+): (\S+) `).FindAllSubmatch(out, -1) {
			got[string(m[2])] = string(m[1])
		}
		name := t.Name()
		want := map[string]string{name: "PASS"}
		for _, c := range possible(entryPoints, []configuration{configInMemory, configSingleNode}, sendModes) {
			want[name+"/"+c.name()] = "PASS"
			if (raceDetector || !all) && c.name() != "grpc,single-node,batch" {
				want[name+"/"+c.name()] = "SKIP"
			}
		}
		if !maps.Equal(got, want) {
			t.Errorf("child with -large-all=%t reported %v, want %v\n%s", all, got, want, out)
		}
	}
}

// answers is a transport that answers each request with a copy of its
// response.
type answers struct{ response proto.Message }

func (a answers) NewClientStream(context.Context, connect.Spec) (connect.ClientStream, error) {
	return &answerStream{response: a.response}, nil
}

// answerStream is the stream of one call of answers.
type answerStream struct{ response proto.Message }

func (*answerStream) SendHeaders() error { return nil }
func (*answerStream) Send(any) error     { return nil }
func (*answerStream) CloseSend() error   { return nil }
func (*answerStream) Close() error       { return nil }

func (s *answerStream) Receive(msg any) error {
	m, ok := msg.(proto.Message)
	if !ok {
		return errors.New("the response is not a Protobuf message")
	}
	proto.Merge(m, s.response)
	return nil
}
