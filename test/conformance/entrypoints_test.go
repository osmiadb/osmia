package conformance

import (
	"errors"
	"io"
	"maps"
	"net/http"
	"os/exec"
	"regexp"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/connect/v2/connectproto"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
)

// The tests in this file check that a scenario gives the same outcomes over
// every entry point.

func TestSameFailureOnEveryEntryPoint(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("a batch with no statement is invalid, and an interactive transaction with no statement commits"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			// None of these requests names a transaction, a receipt, or a
			// command, so each of them fails. The runner compares the
			// outcomes over the entry points.
			got := []outcome{
				cl.executeTx(t, &osmiav1.ExecuteTxRequest{}),
				cl.extend(t, &osmiav1.ExtendRequest{}),
				cl.control(t, &osmiav1.ControlRequest{}),
			}
			for _, o := range got {
				if o.code == 0 {
					t.Errorf("%v, want a failure", o)
					continue
				}
			}
		},
	})
}

// The bidirectional streams Transaction and Consume are gRPC only. Over the
// Connect protocol on HTTP/2, they fail with UNIMPLEMENTED and no reason. Over
// HTTP/1.1, they fail with the HTTP status 505. The transaction on a refused
// stream does not run. Unary and
// server-streaming RPCs over the Connect protocol work on HTTP/1.1 and
// HTTP/2, and Transaction over gRPC works.
func TestBidirectionalStreamsAreGRPCOnly(t *testing.T) {
	parallel(t)
	s := startServer(t)
	grpc := newClient(t, s, entryGRPC)
	grpc.execDDL(t, sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))
	connectOver := func(h2 bool, opts ...connecthttp.Option) osmiav1connect.DatabaseServiceClient {
		var protocols http.Protocols
		if h2 {
			protocols.SetUnencryptedHTTP2(true)
		} else {
			protocols.SetHTTP1(true)
		}
		tr := &http.Transport{Protocols: &protocols}
		t.Cleanup(tr.CloseIdleConnections)
		opts = append(opts, connecthttp.WithReadMaxBytes(clientReadMaxBytes))
		return osmiav1connect.NewDatabaseServiceClient(newConnectClientWith(t, connecthttp.NewTransport(&http.Client{Transport: tr}, s.baseURL(), opts...), auditInterceptor(t, entryHTTPJSON, true)))
	}
	insert := []*osmiav1.TransactionRequest{
		beginMessage(&osmiav1.BeginTx{}),
		executeMessage(sqlStep("INSERT INTO t (id) VALUES (1)")),
		commitMessage,
	}
	unimplemented := failure{code: connect.CodeUnimplemented}

	for name, db := range map[string]osmiav1connect.DatabaseServiceClient{
		"Connect JSON over h2c":     connectOver(true, connecthttp.WithProtoJSON()),
		"Connect Protobuf over h2c": connectOver(true),
	} {
		tx, err := db.Transaction(t.Context())
		if err != nil {
			t.Fatalf("open a stream of Transaction on %s: %v", name, err)
		}
		for _, msg := range insert {
			// The server may end the stream before it reads the message.
			if err := tx.Send(msg); err != nil && !errors.Is(err, io.EOF) {
				t.Fatalf("send on the stream of Transaction on %s: %v", name, err)
			}
		}
		_, err = tx.Receive()
		checkFailure(t, "Transaction on "+name, outcomeOf(t, "Transaction", nil, err), unimplemented)
		if err := tx.Close(); err != nil {
			t.Errorf("close the stream of Transaction on %s: %v", name, err)
		}

		cs, err := db.Consume(t.Context())
		if err != nil {
			t.Fatalf("open a stream of Consume on %s: %v", name, err)
		}
		init := &osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "w"}}}
		if err := cs.Send(init); err != nil && !errors.Is(err, io.EOF) {
			t.Fatalf("send on the stream of Consume on %s: %v", name, err)
		}
		_, err = cs.Receive()
		checkFailure(t, "Consume on "+name, outcomeOf(t, "Consume", nil, err), unimplemented)
		if err := cs.Close(); err != nil {
			t.Errorf("close the stream of Consume on %s: %v", name, err)
		}
	}
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	tr := &http.Transport{Protocols: &protocols}
	t.Cleanup(tr.CloseIdleConnections)
	for _, method := range []string{"Transaction", "Consume"} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, s.baseURL()+"/osmia.v1.DatabaseService/"+method, strings.NewReader(""))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/connect+json")
		res, err := (&http.Client{Transport: tr}).Do(req)
		if err != nil {
			t.Fatalf("send %s over HTTP/1.1: %v", method, err)
		}
		if _, err := io.Copy(io.Discard, res.Body); err != nil {
			t.Fatalf("read the response of %s over HTTP/1.1: %v", method, err)
		}
		if err := res.Body.Close(); err != nil {
			t.Fatal(err)
		}
		if res.StatusCode != http.StatusHTTPVersionNotSupported {
			t.Errorf("%s over HTTP/1.1 answered the status %d, want %d", method, res.StatusCode, http.StatusHTTPVersionNotSupported)
		}
	}
	if n := grpc.countOf(t, "t"); n != 0 {
		t.Fatalf("t has %d rows after the refused transactions, want 0", n)
	}

	for name, db := range map[string]osmiav1connect.DatabaseServiceClient{
		"Connect JSON over HTTP/1.1": connectOver(false, connecthttp.WithProtoJSON()),
		"Connect JSON over h2c":      connectOver(true, connecthttp.WithProtoJSON()),
	} {
		cl := &client{db: db, srv: s, mode: sendBatch}
		if got := cl.getServerInfo(t); got.code != 0 {
			t.Errorf("GetServerInfo on %s = %v, want success", name, got)
		}
		if got, res := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT 1 AS one"}); got.code != 0 || len(res.GetRows()) != 1 {
			t.Errorf("Query on %s = %v, want one row", name, got)
		}
	}

	tx := grpc.begin(t, &osmiav1.BeginTx{})
	for _, msg := range insert[1:] {
		if got, _ := tx.call(t, "Transaction", msg); got.code != 0 {
			t.Fatalf("Transaction on gRPC = %v, want success", got)
		}
	}
	if n := grpc.countOf(t, "t"); n != 1 {
		t.Errorf("t has %d rows after the transaction over gRPC, want 1", n)
	}
}

func TestRunnerMatrixComparesEntryPointsAndSendModes(t *testing.T) {
	parallel(t)
	const method = "Method"
	info := map[string]string{"objectType": "TABLE"}
	cases := map[string]func(c combination) outcome{
		"same success": func(combination) outcome {
			return outcome{method: method, response: "1"}
		},
		"same failure": func(combination) outcome {
			return outcome{method: method, code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: info}
		},
		"different response": func(c combination) outcome {
			return outcome{method: method, response: string(c.entryPoint)}
		},
		"different code": func(c combination) outcome {
			if c.entryPoint == entryGRPC {
				return outcome{method: method, code: connect.CodeNotFound}
			}
			return outcome{method: method, code: connect.CodeInvalidArgument}
		},
		"different reason": func(c combination) outcome {
			return outcome{method: method, code: connect.CodeNotFound, reason: "R_" + string(c.entryPoint)}
		},
		"different metadata": func(c combination) outcome {
			return outcome{method: method, code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND",
				metadata: map[string]string{"objectType": string(c.entryPoint)}}
		},
		"success and failure": func(c combination) outcome {
			if c.entryPoint == entryGRPC {
				return outcome{method: method, response: "1"}
			}
			return outcome{method: method, code: connect.CodeUnavailable}
		},
	}
	if runsAsChild(t) {
		for name, give := range cases {
			t.Run(name, func(t *testing.T) {
				runScenario(t, scenario{
					entry:     AllEntryPoints(),
					config:    NoConfig("synthetic comparison test"),
					send:      NoTransactions("synthetic comparison test"),
					skipAudit: true,
					run:       func(t *testing.T, c combination) { feed(t, give(c)) },
				})
			})
		}
		t.Run("different number of calls", func(t *testing.T) {
			runScenario(t, scenario{
				entry:     AllEntryPoints(),
				config:    NoConfig("synthetic comparison test"),
				send:      NoTransactions("synthetic comparison test"),
				skipAudit: true,
				run: func(t *testing.T, c combination) {
					feed(t, cases["same success"](c))
					if c.entryPoint == entryHTTPJSON {
						feed(t, cases["same success"](c))
					}
				},
			})
		})
		t.Run("different in a subtest", func(t *testing.T) {
			runScenario(t, scenario{
				entry:     AllEntryPoints(),
				config:    NoConfig("synthetic comparison test"),
				send:      NoTransactions("synthetic comparison test"),
				skipAudit: true,
				run: func(t *testing.T, c combination) {
					t.Run("step", func(t *testing.T) { feed(t, cases["different code"](c)) })
				},
			})
		})
		t.Run("different but skipped", func(t *testing.T) {
			runScenario(t, scenario{
				entry:     AllEntryPoints(),
				config:    NoConfig("synthetic comparison test"),
				send:      NoTransactions("synthetic comparison test"),
				skipAudit: true,
				run: func(t *testing.T, c combination) {
					feed(t, cases["different code"](c))
					if c.entryPoint == entryHTTPJSON {
						t.Skip("deliberate skip")
					}
				},
			})
		})
		t.Run("different configurations", func(t *testing.T) {
			runScenario(t, scenario{
				entry:     AllEntryPoints(),
				config:    AllConfigs(),
				send:      NoTransactions("synthetic comparison test"),
				skipAudit: true,
				run: func(t *testing.T, c combination) {
					feed(t, outcome{method: string(c.configuration)})
				},
			})
		})
		t.Run("same in each send mode", func(t *testing.T) {
			runScenario(t, scenario{
				entry:     AllEntryPoints(),
				config:    NoConfig("synthetic comparison test"),
				send:      EachSendMode(),
				skipAudit: true,
				run:       func(t *testing.T, c combination) { feed(t, cases["same failure"](c)) },
			})
		})
		t.Run("different send modes", func(t *testing.T) {
			runScenario(t, scenario{
				entry:     GRPCOnly("synthetic comparison test"),
				config:    NoConfig("synthetic comparison test"),
				send:      EachSendMode(),
				skipAudit: true,
				run: func(t *testing.T, c combination) {
					feed(t, outcome{method: method, response: string(c.sendMode)})
				},
			})
		})
		t.Run("one entry point", func(t *testing.T) {
			runScenario(t, scenario{
				entry:     GRPCOnly("synthetic comparison test"),
				config:    NoConfig("synthetic comparison test"),
				send:      NoTransactions("synthetic comparison test"),
				skipAudit: true,
				run:       func(t *testing.T, c combination) { feed(t, cases["same success"](c)) },
			})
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
	for _, m := range regexp.MustCompile(`(?m)^\s*--- (\w+): ([^/\s]+/[^/]+?) \(`).FindAllSubmatch(out, -1) {
		got[string(m[2])] = string(m[1])
	}
	name := t.Name()
	want := map[string]string{}
	for c, result := range map[string]string{
		"same success":              "PASS",
		"same failure":              "PASS",
		"different response":        "FAIL",
		"different code":            "FAIL",
		"different reason":          "FAIL",
		"different metadata":        "FAIL",
		"success and failure":       "FAIL",
		"different number of calls": "FAIL",
		"different in a subtest":    "FAIL",
		"different but skipped":     "PASS",
		"different configurations":  "PASS",
		"one entry point":           "PASS",
		"same in each send mode":    "PASS",
		"different send modes":      "FAIL",
	} {
		// The names of subtests have "_" in place of a space.
		want[name+"/"+strings.ReplaceAll(c, " ", "_")] = result
	}
	if !maps.Equal(got, want) {
		t.Errorf("child reported %v, want %v\n%s", got, want, out)
	}
}

// feed records the outcome of a call that returned o. On success, the
// response has o.response as its version.
func feed(t *testing.T, o outcome) {
	t.Helper()
	if o.code == 0 {
		record(t, o.method, &osmiav1.GetServerInfoResponse{Version: o.response}, nil)
		return
	}
	ce := connect.NewError(o.code, "deliberate failure")
	if o.reason != "" {
		d, err := connectproto.NewErrorDetail(&errdetails.ErrorInfo{Reason: o.reason, Metadata: o.metadata})
		if err != nil {
			t.Fatalf("make an error detail: %v", err)
		}
		ce = ce.WithDetail(d)
	}
	record(t, o.method, nil, ce)
}
