package conformance

import (
	"fmt"
	"slices"
	"strings"
	"testing"
)

// The axes of the matrix. A scenario runs once for each combination of the
// values that it supports. The value of each constant is its name in the
// names of the subtests. The empty value marks an axis that does not apply to
// a scenario.

// entryPoint is the public entry point that a scenario sends requests to.
type entryPoint string

const (
	entryGRPC     entryPoint = "grpc"
	entryHTTPJSON entryPoint = "http-json"
)

// configuration is how the server stores data and how many nodes it has.
type configuration string

const (
	// configInMemory is a single node that runs with --in-memory.
	configInMemory configuration = "in-memory"
	// configSingleNode is a single node that writes to disk.
	configSingleNode configuration = "single-node"
	// configHighAvailability is a cluster of nodes that write to disk.
	configHighAvailability configuration = "high-availability"
)

// sendMode is how the client of a scenario sends each transaction that the
// scenario gives it: as one ExecuteTx, or as one stream of Transaction with
// BeginTx, one SqlStep for each statement, and CommitTx. The client gives the
// scenario the same result shape in both modes.
type sendMode string

const (
	sendBatch       sendMode = "batch"
	sendInteractive sendMode = "interactive"
)

// The values of each axis, in the order of the subtests.
var (
	entryPoints    = []entryPoint{entryGRPC, entryHTTPJSON}
	configurations = []configuration{configInMemory, configSingleNode, configHighAvailability}
	sendModes      = []sendMode{sendBatch, sendInteractive}
)

// EntryAxis is the sealed declaration of which entry points a scenario covers.
// Construct only through AllEntryPoints, GRPCOnly, HTTPJSONOnly, or NoEntryPoint.
type EntryAxis struct {
	values     []entryPoint
	restricted bool
	reason     string
	declared   bool
}

func AllEntryPoints() EntryAxis {
	return EntryAxis{values: entryPoints, declared: true}
}

func GRPCOnly(reason string) EntryAxis {
	return EntryAxis{values: []entryPoint{entryGRPC}, restricted: true, reason: reason, declared: true}
}

func HTTPJSONOnly(reason string) EntryAxis {
	return EntryAxis{values: []entryPoint{entryHTTPJSON}, restricted: true, reason: reason, declared: true}
}

func NoEntryPoint(reason string) EntryAxis {
	return EntryAxis{restricted: true, reason: reason, declared: true}
}

// ConfigAxis is the sealed declaration of which server configurations a
// scenario covers. Construct only through AllConfigs, DiskOnly, InMemoryOnly,
// or NoConfig.
type ConfigAxis struct {
	values     []configuration
	restricted bool
	reason     string
	declared   bool
}

func AllConfigs() ConfigAxis {
	return ConfigAxis{values: []configuration{configInMemory, configSingleNode}, declared: true}
}

func DiskOnly(reason string) ConfigAxis {
	return ConfigAxis{values: []configuration{configSingleNode}, restricted: true, reason: reason, declared: true}
}

func InMemoryOnly(reason string) ConfigAxis {
	return ConfigAxis{values: []configuration{configInMemory}, restricted: true, reason: reason, declared: true}
}

func NoConfig(reason string) ConfigAxis {
	return ConfigAxis{restricted: true, reason: reason, declared: true}
}

// SendAxis is the sealed declaration of which transaction send modes a
// scenario covers. Construct only through EachSendMode, BatchOnly,
// InteractiveOnly, or NoTransactions.
type SendAxis struct {
	values     []sendMode
	restricted bool
	reason     string
	declared   bool
}

func EachSendMode() SendAxis {
	return SendAxis{values: sendModes, declared: true}
}

func BatchOnly(reason string) SendAxis {
	return SendAxis{values: []sendMode{sendBatch}, restricted: true, reason: reason, declared: true}
}

func InteractiveOnly(reason string) SendAxis {
	return SendAxis{values: []sendMode{sendInteractive}, restricted: true, reason: reason, declared: true}
}

func NoTransactions(reason string) SendAxis {
	return SendAxis{restricted: true, reason: reason, declared: true}
}

// combination is one value on each axis. A field is empty when its axis does
// not apply to the scenario.
type combination struct {
	entryPoint    entryPoint
	configuration configuration
	sendMode      sendMode
}

// name returns the name of the subtest that runs the combination, such as
// "grpc,in-memory,batch". It leaves out the axes that do not apply.
func (c combination) name() string {
	var parts []string
	for _, v := range []string{string(c.entryPoint), string(c.configuration), string(c.sendMode)} {
		if v != "" {
			parts = append(parts, v)
		}
	}
	return strings.Join(parts, ",")
}

// possible reports whether the combination can run at all. HTTP/JSON has no
// bidirectional streams, so it cannot send an interactive transaction.
func (c combination) possible() bool {
	return c.entryPoint != entryHTTPJSON || c.sendMode != sendInteractive
}

// scenario is the steps of one test, and the sealed axis declarations of the
// values on each axis that the steps support.
type scenario struct {
	entry  EntryAxis
	config ConfigAxis
	send   SendAxis
	// large says that the scenario sends, receives, or makes the server
	// hold values near a limit of a size, or holds many requests or streams
	// near a limit of a count. Each of its combinations holds a
	// place among the tests of large values while it runs, and only one of
	// its combinations runs unless the flag -large-all asks for all: see
	// holdLargeValues, largeOnce, and largeCombination.
	large bool
	// skipAudit disables combinationAudit for synthetic runner self-tests that
	// exercise the matrix machinery without starting servers or sending RPCs.
	skipAudit bool
	run       func(t *testing.T, c combination)
}

// combinations returns every possible combination of the values that the
// scenario supports, in the order of the subtests.
func (s scenario) combinations() []combination {
	return possible(s.entry.values, s.config.values, s.send.values)
}

// excluded returns every possible combination in a send mode that the
// scenario does not run in, in the order of the subtests. It returns none
// when the scenario sends no transaction.
func (s scenario) excluded() []combination {
	if len(s.send.values) == 0 {
		return nil
	}
	var cs []combination
	for _, c := range possible(s.entry.values, s.config.values, sendModes) {
		if !slices.Contains(s.send.values, c.sendMode) {
			cs = append(cs, c)
		}
	}
	return cs
}

// possible returns every possible combination of the values es, cfs, and
// ms, in the order of the subtests.
func possible(es []entryPoint, cfs []configuration, ms []sendMode) []combination {
	var cs []combination
	for _, e := range supported(entryPoints, es) {
		for _, cf := range supported(configurations, cfs) {
			for _, m := range supported(sendModes, ms) {
				if c := (combination{e, cf, m}); c.possible() {
					cs = append(cs, c)
				}
			}
		}
	}
	return cs
}

// supported returns the values of all that are in declared, in the order of
// all. When declared is empty, the axis does not apply, and supported returns
// only the empty value.
func supported[V comparable](all, declared []V) []V {
	if len(declared) == 0 {
		var none V
		return []V{none}
	}
	var vs []V
	for _, v := range all {
		if slices.Contains(declared, v) {
			vs = append(vs, v)
		}
	}
	return vs
}

// validateScenario fails t if any sealed axis of s was omitted or restricted
// with an empty reason.
func validateScenario(t *testing.T, s scenario) {
	t.Helper()
	if !s.entry.declared {
		t.Fatal("scenario must declare entry via AllEntryPoints, GRPCOnly, HTTPJSONOnly, or NoEntryPoint")
	}
	if s.entry.restricted && strings.TrimSpace(s.entry.reason) == "" {
		t.Fatal("scenario restricts entry axis with an empty reason")
	}
	if !s.config.declared {
		t.Fatal("scenario must declare config via AllConfigs, DiskOnly, InMemoryOnly, or NoConfig")
	}
	if s.config.restricted && strings.TrimSpace(s.config.reason) == "" {
		t.Fatal("scenario restricts config axis with an empty reason")
	}
	if !s.send.declared {
		t.Fatal("scenario must declare send via EachSendMode, BatchOnly, InteractiveOnly, or NoTransactions")
	}
	if s.send.restricted && strings.TrimSpace(s.send.reason) == "" {
		t.Fatal("scenario restricts send axis with an empty reason")
	}
}

// runScenario runs the scenario once for each of its combinations, each in a
// parallel subtest with the name of the combination. It does not run, and
// does not report, the combinations that the scenario does not support,
// except a send mode that the scenario names a reason for: it reports each
// such combination as a subtest that it skips with the reason. When no axis
// applies, it runs the scenario once in t. It fails t when any axis is
// undeclared, restricted with an empty reason, or has no combination to run.
// It also attaches a combinationAudit to every combination and fails t when
// two combinations that differ only in the entry point or the send mode give
// different outcomes.
func runScenario(t *testing.T, s scenario) {
	t.Helper()
	validateScenario(t, s)
	cs := s.combinations()
	if len(cs) == 0 {
		t.Fatal("the scenario supports no combination that can run")
	}
	cc := compareCombinations(t)
	var only combination
	if s.large {
		only = largeCombination(cs)
	}
	for _, c := range cs {
		if c.name() == "" {
			clientModes.set(t, c.sendMode)
			if !s.skipAudit {
				startCombinationAudit(t, c)
			}
			admission.AdmitWeight(t, serverWeight(s.large))
			if s.large {
				markLargeValues(t)
			}
			s.run(t, c)
			continue
		}
		t.Run(c.name(), func(t *testing.T) {
			t.Parallel()
			if s.large && largeOnce() && c != only {
				t.Skip(largeSkip(only))
			}
			clientModes.set(t, c.sendMode)
			if !s.skipAudit {
				startCombinationAudit(t, c)
			}
			cc.track(t, c)
			admission.AdmitWeight(t, serverWeight(s.large))
			if s.large {
				markLargeValues(t)
			}
			s.run(t, c)
		})
	}
	for _, c := range s.excluded() {
		t.Run(c.name(), func(t *testing.T) {
			t.Skip("the scenario runs only in the send modes " + fmt.Sprint(s.send.values) + ": " + s.send.reason)
		})
	}
}
