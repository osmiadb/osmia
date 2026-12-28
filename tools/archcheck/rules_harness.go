package main

import (
	"slices"
	"strings"
)

// The rules of the commands and of the suites under test/.
const (
	cmdPolicy               = "the commands under cmd/ may import only internal/cli, internal/dberr, internal/server, internal/process/{config,halt,memlimit}, internal/logging, internal/environment/clock, internal/testkit/testport, and internal/gen/..."
	cmdTestPolicy           = cmdPolicy + ", and in their tests the test-only helpers of internal/testkit/ and of those packages"
	testserverPolicy        = "cmd/osmia-sdk-testserver may import only internal/environment/clock, internal/opt, and internal/gen/..."
	testserverTestPolicy    = testserverPolicy + ", and in its tests the test-only helpers of internal/testkit/"
	conformancePolicy       = "test/conformance may import only internal/testkit/jwkstest, internal/testkit/leakcheck, internal/testkit/s3fake, internal/testkit/testworkers, internal/testkit/procrunner, internal/environment/clock, internal/gen/osmia/v1/..., and internal/gen/defs/..."
	conformanceModulePolicy = "test/conformance may import of the module only test/querygen"
	sdkcontractPolicy       = "test/sdkcontract may import only internal/environment/clock, internal/opt, internal/testkit/leakcheck, internal/testkit/procrunner, and internal/gen/..."
	sdkcontractModulePolicy = "test/sdkcontract may import no package of the module outside internal/"
	generatorPolicy         = "the code of test/querygen, which test/conformance runs, may import only internal/gen/defs/sqltypes"
	generatorModulePolicy   = "the code of test/querygen, which test/conformance runs, may import no package of the module outside internal/"
	rangegenPolicy          = "the code of test/rangegen may import only internal/format/keyspace/bitmap, internal/gen/defs/sqltypes, internal/testkit/choice, internal/testkit/testport, internal/queryprocessor/sql/syntax, internal/queryprocessor/catalog, and internal/queryprocessor/types"
	rangegenModulePolicy    = "the code of test/rangegen may import of the module only test/harness/history and test/harness/sqlmodel"
	boundaryPolicy          = "test/boundary may import only internal/journal/..., internal/format/ids, internal/format/logentry, internal/environment/..., and internal/testkit/..."
	checkPolicy             = "test/harness/check may import only the packages of internal/ that tools/archcheck lists for it, and no binder, planner, executor, Adjudicator, node, or server"
	checkModulePolicy       = "test/harness/check/... may import of the module only test/harness/archive, test/harness/history, test/harness/sqlmodel, and test/harness/workload (and test/harness/archive/archivetest in their tests); test/harness/check may also import test/harness/check/checkcore and the registered oracle packages, each registered oracle may also import test/harness/check/checkcore, and test/harness/check/checkcore may import no other package under test/harness/check"
	workloadPolicy          = "test/harness/workload may import only internal/opt, internal/format/..., internal/gen/..., internal/queryprocessor/catalog, internal/queryprocessor/access/codec, internal/queryprocessor/sql/syntax, internal/queryprocessor/types/..., and internal/testkit/leakcheck"
	workloadModulePolicy    = "test/harness/workload may import of the module only test/harness/history and test/harness/sqlmodel"
	historyPolicy           = "test/harness/history may import only internal/format/..., internal/gen/..., internal/opt, and internal/testkit/leakcheck"
	historyModulePolicy     = "test/harness/history may import no package of the module outside internal/"
	archivePolicy           = "test/harness/archive may import only internal/format/..., internal/opt, and internal/testkit/leakcheck"
	archiveModulePolicy     = "test/harness/archive/... may import of the module outside internal/ only test/harness/archive/archivetest from test/harness/archive tests"
	sqlmodelPolicy          = "test/harness/sqlmodel may import only internal/queryprocessor/sql/syntax, internal/queryprocessor/catalog, internal/queryprocessor/types/..., internal/format/..., internal/gen/..., internal/opt, and internal/testkit/leakcheck"
	sqlmodelModulePolicy    = "test/harness/sqlmodel may import of the module only test/harness/history"
)

// internalAllowlist holds the exact packages and subtree prefixes under
// internal/ that a command or test suite may import.
type internalAllowlist struct {
	exact    []string
	subtrees []string
}

func (a internalAllowlist) allows(to string) bool {
	return slices.Contains(a.exact, to) || under(to, a.subtrees)
}

var historyInternal = internalAllowlist{
	exact:    []string{"opt", "testkit/leakcheck"},
	subtrees: []string{"format", "gen"},
}

// historyAllowedInternal reports whether test/harness/history may import
// internal/<to>: the byte formats and the generated definitions, which a
// history holds, the values that may be missing, which a record of a history
// holds, and the check of the goroutines of its tests.
func historyAllowedInternal(to string) bool {
	return historyInternal.allows(to)
}

// historyAllowedModule reports whether test/harness/history may import the
// package <to> of the module outside internal/: none.
func historyAllowedModule(string, string) bool { return false }

var archiveInternal = internalAllowlist{
	exact:    []string{"opt", "testkit/leakcheck"},
	subtrees: []string{"format"},
}

// archiveAllowedInternal reports whether test/harness/archive/... may import
// internal/<to>: byte formats, opt.Val, and leakcheck for its tests. It never
// imports internal/backup or any server package.
func archiveAllowedInternal(to string) bool {
	return archiveInternal.allows(to)
}

// archiveAllowedModule reports whether test files of <from> under
// test/harness/archive may import <to> of the module outside internal/: only
// the archive tests may import the companion builder package
// test/harness/archive/archivetest.
func archiveAllowedModule(from, to string) bool {
	return from == "test/harness/archive" && to == "test/harness/archive/archivetest"
}

// archiveProdAllowedModule reports whether non-test code under
// test/harness/archive may import <to> of the module outside internal/: none.
func archiveProdAllowedModule(string, string) bool { return false }

var sqlmodelInternal = internalAllowlist{
	exact:    []string{"opt", "queryprocessor/catalog", "queryprocessor/sql/syntax", "testkit/leakcheck"},
	subtrees: []string{"format", "gen", "queryprocessor/types"},
}

// sqlmodelAllowedInternal reports whether test/harness/sqlmodel may import
// internal/<to>. The model computes what a statement gives from the rules
// of SQL, so it reads the syntax tree, the definitions of the catalog, and
// the values of the types, and never imports the code of the server that
// binds, plans, runs, and stores the statements, whose defects it must see.
func sqlmodelAllowedInternal(to string) bool {
	return sqlmodelInternal.allows(to)
}

// sqlmodelAllowedModule reports whether test/harness/sqlmodel may import the
// package <to> of the module: test/harness/history.
func sqlmodelAllowedModule(_, to string) bool {
	return under(to, []string{"test/harness/history"})
}

var workloadInternal = internalAllowlist{
	exact:    []string{"opt", "queryprocessor/access/codec", "queryprocessor/catalog", "queryprocessor/sql/syntax", "testkit/leakcheck"},
	subtrees: []string{"format", "gen", "queryprocessor/types"},
}

// workloadAllowedInternal reports whether test/harness/workload may import
// internal/<to>: value, codec, syntax, catalog, event-decoding, and leakcheck
// packages, and no live server, node, delivery, outbox, Adjudicator, Storage,
// binder, planner, executor, sysview, DDL, or backgroundtest.
func workloadAllowedInternal(to string) bool {
	return workloadInternal.allows(to)
}

// workloadAllowedModule reports whether test/harness/workload may import the
// package <to> of the module: test/harness/history and test/harness/sqlmodel,
// and never test/harness or test/harness/check.
func workloadAllowedModule(_, to string) bool {
	return under(to, []string{"test/harness/history", "test/harness/sqlmodel"})
}

// checkInternal are the packages of internal/ that test/harness/check may
// import, in its test files too. The checks read the histories, the commits,
// and the layers that a run kept, with the byte formats, the catalog, the
// access layer, and the storage that decode them, and with the model of
// SQL. They run no live server and no code that binds, plans, and runs the
// statements, whose defects they must see. The list holds each package by
// its path, so that a new import is a decision of its own.
var checkInternal = []string{
	"dberr",
	"environment/clock",
	"environment/vfs",
	"format/backupfmt",
	"format/colpart",
	"format/ids",
	"format/jobfmt",
	"format/keyspace",
	"format/keyspace/bitmap",
	"format/keyspace/consumerkey",
	"format/keyspace/outboxkey",
	"format/keyspace/streamkey",
	"format/keyspace/tablekey",
	"format/logentry",
	"format/rowvalue",
	"format/shardmap",
	"gen/defs/events",
	"gen/defs/keys",
	"gen/defs/reasons",
	"gen/defs/serverexitcodes",
	"gen/defs/statements",
	"gen/defs/systemviews",
	"gen/internalv1",
	"gen/osmia/v1",
	"journal/commitlog",
	"journal/gate",
	"opt",
	"queryprocessor/access/codec",
	"queryprocessor/account",
	"queryprocessor/authz",
	"queryprocessor/catalog",
	"queryprocessor/sql/syntax",
	"queryprocessor/types",
	"queryprocessor/types/decimal",
	"queryprocessor/types/tenant",
	"queryprocessor/types/timeval",
	"queryprocessor/types/typestest",
	"queryprocessor/types/uuidvalue",
	"storage/columnar",
	"storage/kv",
	"storage/statemachine",
	"storage/stream",
	"testkit/backgroundtest",
	"testkit/leakcheck",
	"testkit/testport",
}

// checkAllowedInternal reports whether test/harness/check may import
// internal/<to>: a package of checkInternal.
func checkAllowedInternal(to string) bool { return slices.Contains(checkInternal, to) }

const (
	checkRootPkg = "test/harness/check"
	checkCorePkg = "test/harness/check/checkcore"
)

// checkOracles lists the oracle sub-packages that test/harness/check may
// import. Each package in this list may import checkcore and no sibling oracle
// or root check package.
var checkOracles = []string{
	"test/harness/check/authcheck",
	"test/harness/check/backupcheck",
	"test/harness/check/completedcheck",
	"test/harness/check/consumercheck",
	"test/harness/check/ddlcheck",
	"test/harness/check/diskfullcheck",
	"test/harness/check/fencecheck",
	"test/harness/check/idempotency",
	"test/harness/check/jobcheck",
	"test/harness/check/outboxcheck",
	"test/harness/check/probecheck",
	"test/harness/check/quiescecheck",
	"test/harness/check/schedulecheck",
	"test/harness/check/sharedcheck",
	"test/harness/check/statscheck",
	"test/harness/check/streamcheck",
	"test/harness/check/tablecheck",
	"test/harness/check/ttlcheck",
	"test/harness/check/txmodel",
	"test/harness/check/watchcheck",
}

// checkAllowedModule reports whether the package <from> under
// test/harness/check may import the package <to> of the module: every package
// under test/harness/check may import test/harness/archive, the history, the
// model of SQL, and the workload definitions; test/harness/check may import
// checkcore and the registered oracle packages; each registered oracle may
// import checkcore; and checkcore imports no package under test/harness/check.
func checkAllowedModule(from, to string) bool {
	if to == "test/harness/archive" || under(to, []string{"test/harness/history", "test/harness/sqlmodel", "test/harness/workload"}) {
		return true
	}
	switch {
	case from == checkRootPkg:
		return to == checkCorePkg || slices.Contains(checkOracles, to)
	case slices.Contains(checkOracles, from):
		return to == checkCorePkg
	default:
		return false
	}
}

// checkTestAllowedModule reports whether test files of <from> under
// test/harness/check may import <to> of the module: everything
// checkAllowedModule permits, plus test/harness/archive/archivetest.
func checkTestAllowedModule(from, to string) bool {
	return to == "test/harness/archive/archivetest" || checkAllowedModule(from, to)
}

// cmdInternal are the packages of internal/ outside internal/gen that the
// commands under cmd/ may import. A command parses its flags and starts the
// server or the command line client, so it uses no layer below them. It
// builds the text of the line of a failed start with internal/dberr, whose
// typed texts the functions of the log events take.
var cmdInternal = []string{
	"cli",
	"dberr",
	"environment/clock",
	"logging",
	"process/config",
	"process/halt",
	"process/memlimit",
	"server",
	"server/boot",
	"testkit/testport",
}

var cmdAllowlist = internalAllowlist{
	exact:    cmdInternal,
	subtrees: []string{"gen"},
}

// cmdAllowedInternal reports whether a command may import internal/<to>: a
// package under internal/gen, or of cmdInternal.
func cmdAllowedInternal(to string) bool {
	return cmdAllowlist.allows(to)
}

// cmdTestAllowedInternal reports whether the test files of a command may
// import internal/<to>: what a command may import, the test-only helpers
// under internal/testkit/, and the test-only helpers of those packages.
func cmdTestAllowedInternal(to string) bool {
	return cmdAllowedInternal(imported(to)) || isTestOnly(to) && strings.HasPrefix(to, "testkit/")
}

var testserverAllowlist = internalAllowlist{
	exact:    []string{"environment/clock", "opt"},
	subtrees: []string{"gen"},
}

// testserverAllowedInternal reports whether cmd/osmia-sdk-testserver may
// import internal/<to>. The surrogate server stays independent of the real
// server, CLI, error formatter, and engine packages.
func testserverAllowedInternal(to string) bool {
	return testserverAllowlist.allows(to)
}

// testserverTestAllowedInternal reports whether the test files of
// cmd/osmia-sdk-testserver may import internal/<to>: what the command may
// import plus the test-only helpers under internal/testkit/.
func testserverTestAllowedInternal(to string) bool {
	return testserverAllowedInternal(imported(to)) || isTestOnly(to) && strings.HasPrefix(to, "testkit/")
}

var conformanceInternal = internalAllowlist{
	exact:    []string{"environment/clock", "testkit/jwkstest", "testkit/leakcheck", "testkit/procrunner", "testkit/s3fake", "testkit/testworkers"},
	subtrees: []string{"gen/defs", "gen/osmia/v1"},
}

// conformanceAllowedInternal reports whether test/conformance may import
// internal/<to>. Only test-runner plumbing and generated definitions are
// permitted so conformance tests stay black-box.
func conformanceAllowedInternal(to string) bool {
	return conformanceInternal.allows(to)
}

// conformanceAllowedModule reports whether test/conformance may import the
// package <to> of the module: the generator test/querygen, and not the
// harness or test/rangegen.
func conformanceAllowedModule(_, to string) bool {
	return under(to, []string{"test/querygen"})
}

var sdkcontractInternal = internalAllowlist{
	exact:    []string{"environment/clock", "opt", "testkit/leakcheck", "testkit/procrunner"},
	subtrees: []string{"gen"},
}

// sdkcontractAllowedInternal reports whether test/sdkcontract may import
// internal/<to>. The wire-transcript player stays strictly black-box and
// imports no engine, server, or SDK runtime helpers.
func sdkcontractAllowedInternal(to string) bool {
	return sdkcontractInternal.allows(to)
}

// sdkcontractAllowedModule reports whether test/sdkcontract may import the
// package <to> of the module outside internal/: none.
func sdkcontractAllowedModule(string, string) bool { return false }

// generatorInternal are the packages of internal/ that the code of the
// generator test/querygen may import. Black-box conformance tests run
// test/querygen, so its code imports no package that runs the server: only the
// generated list of the types of SQL. Its own test files run a node and may
// import more.
var generatorInternal = []string{
	"gen/defs/sqltypes",
}

var generatorAllowlist = internalAllowlist{
	exact: generatorInternal,
}

// generatorAllowedInternal reports whether the code of test/querygen may
// import internal/<to>: a package of generatorInternal.
func generatorAllowedInternal(to string) bool { return generatorAllowlist.allows(to) }

// generatorAllowedModule reports whether the code of test/querygen may import
// the package <to> of the module outside internal/: none, so that no import
// of test/conformance reaches the harness that runs a server.
func generatorAllowedModule(string, string) bool { return false }

var rangegenInternal = internalAllowlist{
	exact: slices.Concat(generatorInternal, []string{
		"format/keyspace/bitmap",
		"queryprocessor/catalog",
		"queryprocessor/sql/syntax",
		"queryprocessor/types",
		"testkit/choice",
		"testkit/testport",
	}),
}

// rangegenAllowedInternal reports whether the code of test/rangegen may
// import internal/<to>: generatorInternal plus the bitmap format, test
// choice/port helpers, and passive SQL definitions (syntax, catalog, and
// types) used to bind predicates against sqlmodel.
func rangegenAllowedInternal(to string) bool {
	return rangegenInternal.allows(to)
}

// rangegenAllowedModule reports whether the code of test/rangegen may import
// the package <to> of the module outside internal/: test/harness/history and
// test/harness/sqlmodel.
func rangegenAllowedModule(_, to string) bool {
	return under(to, []string{"test/harness/history", "test/harness/sqlmodel"})
}

var boundaryInternal = internalAllowlist{
	exact:    []string{"format/ids", "format/logentry"},
	subtrees: []string{"environment", "journal", "testkit"},
}

// boundaryAllowedInternal reports whether test/boundary may import
// internal/<to>. Boundary tests check the Journal contract with a recorder in
// place of Storage and never import Storage, Adjudicator, Query Processor, or
// node packages.
func boundaryAllowedInternal(to string) bool {
	return boundaryInternal.allows(to)
}

type harnessAllowlist struct {
	name        string
	allowed     func(string) bool
	testHelpers []string
}

var harnessAllowlists = []harnessAllowlist{
	{name: "archive", allowed: archiveAllowedInternal},
	{name: "check", allowed: checkAllowedInternal, testHelpers: testHelpersOf(checkInternal)},
	{name: "sqlmodel", allowed: sqlmodelAllowedInternal},
	{name: "workload", allowed: workloadAllowedInternal},
}

var forbiddenLiveServer = []string{
	"queryprocessor",
	"queryprocessor/auth",
	"queryprocessor/sql/bind",
	"queryprocessor/sql/plan",
	"queryprocessor/sql/exec",
	"queryprocessor/sql/sysview",
	"queryprocessor/ddl",
	"adjudicator",
	"backup",
	"node",
	"outbox",
	"delivery",
	"server",
	"server/boot",
	"cli",
}
