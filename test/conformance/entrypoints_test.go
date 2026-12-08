package conformance

import (
	"errors"
	"maps"
	"os/exec"
	"regexp"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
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
				cl.settle(t, &osmiav1.SettleRequest{}),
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

func TestRunnerMatrixComparesEntryPointsAndSendModes(t *testing.T) {
	parallel(t)
	const method = "Method"
	info := map[string]string{"objectType": "table"}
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
