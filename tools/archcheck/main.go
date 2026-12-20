// Command archcheck checks the dependency boundaries across the packages of the
// module.
//
// Under internal/, each package has a rule of its exact path, and a package
// without one is a finding. A directory that only groups packages, such as
// internal/environment, holds no Go files, so it needs no rule. A package
// belongs to one of these tiers:
//
//   - test-only helpers: packages under internal/testkit/ (except
//     internal/testkit/testport) and packages whose directory name ends in
//     "test". Only test files and other test-only helpers import them. A
//     helper is test code of the package of its parent directory, and the
//     helpers under internal/testkit/ are test code of a platform package. An
//     import of a helper outside internal/testkit/ is an import of the package
//     whose test code it is.
//   - generated definitions: packages under internal/gen/. They import no other
//     internal package, except the exact imports that genImports lists.
//   - leaf foundation packages (Leaf): errors, cron expressions, time zones,
//     version, the tokens that clients make, the kinds of disk errors, the
//     generic heap, the values that may be missing, the release of a pin, and
//     the cursor of a range of keys. They import only other leaf packages and
//     internal/gen/.
//   - platform foundation packages (Platform): logs, metrics, background
//     execution, the clock, the file system, the memory limit, and the test
//     ports. They import only foundation packages and internal/gen/.
//   - components: packages with an explicit list of the components they may
//     import (MayUse).
//
// The first element of the path of a component is its root, and the root
// gives the kind of the component. The kinds rank from the bottom up:
//
//	format < boundary < engine < wiring < entry
//
// The byte formats (format) are at the bottom. The values that cross the
// responsibilities (commitrequest) are the boundary. The four responsibilities
// (queryprocessor, adjudicator, journal, storage) are the engines. The node
// and the process (node, process) wire the engines together. The server and
// the command line (server, cli) are the entries. Each entry of MayUse and
// MayTestUse obeys three rules. It never names a component of a higher kind,
// so the tests of a component that is not an entry never import an entry. In
// MayUse, an engine names another engine only under its own root. It names a
// private package only from under the parent of that package. A component
// imports the foundation packages and internal/gen/, except that a format
// component imports no platform package.
//
// A package <parent>/internal, or a package under it, is private to <parent>,
// as Go makes it.
// When <parent> is not a root, it is a component of its own. A private
// package is a component of its own path. It takes its kind from its root,
// takes nothing of the MayUse of its parent, and never lists its parent in
// MayUse. So a component splits its code into private packages, each with a
// rule of its own, without a new root.
//
// The test files of a package of internal/ may import what the package may
// import, the test-only helpers, and the components that the MayTestUse of
// its component lists, such as a white-box test that runs the component with
// other components.
//
// Outside internal/, archcheck also checks that the commands under cmd/
// import only the server, the command line, the packages that start the
// process, the generated definitions, the typed texts of internal/dberr that
// the functions of the log events take, and in their tests the test-only
// helpers of internal/testkit/ and of those packages; that test/conformance
// stays black-box, and imports of the module only the generator
// test/querygen, whose code imports only a short list of internal/ and no
// other package of the module; that the code of test/rangegen imports only
// that short list plus the passive SQL model definitions (the syntax tree,
// the catalog, the types, test/harness/history, and test/harness/sqlmodel),
// and none of the binder, the planner, the executor, the access layer, the
// Adjudicator, the node, or the server; that test/boundary depends
// only on the Journal boundary and its test helpers; and that the data and
// the SQL model of test/harness stay independent of the code that they check:
// test/harness/history imports only the byte formats, the generated
// definitions, and the values that may be missing,
// test/harness/sqlmodel imports only those,
// test/harness/history, the syntax, the catalog, and the types of SQL,
// test/harness/workload imports only the values that may be missing,
// the byte formats, the generated definitions, the fence token, the catalog,
// event decoding, the syntax, the types of SQL, testkit helpers other than
// backgroundtest, test/harness/history, and test/harness/sqlmodel,
// and none of the binder, the planner, the executor, the access layer (for
// sqlmodel), the Adjudicator, the node, the server, delivery, outbox, or
// Storage; and that the checks of test/harness
// (test/harness/check) import only the packages of internal/ of an explicit
// list, which holds none of the Query Processor, the binder, the planner, the
// executor, the Adjudicator, the node, or the server that run a live server,
// and not the harness that runs one (test/harness).
//
// archcheck also scans Go comments under cmd/, internal/, tools/, and test/
// (skipping testdata directories) and rejects any line or block comment that
// starts immediately with exhaustive:ignore, nolint, or archcheck (with no
// space after the comment opener), as well as any line comment whose text
// after trimming leading '/', ' ', and '\t' starts with nolint followed by the
// end of the comment, ':', ' ', or '\t'.
//
// The tests of archcheck also report each rule that the repository does not
// use, such as an entry of MayUse that no import of the code needs. archcheck
// also proves statically that no component or test-only helper permitted for
// test/harness/check, test/harness/sqlmodel, or test/harness/workload equals
// or transitively reaches a forbidden live-server component (or a sub-package
// under it, other than passive sub-packages of queryprocessor) through MayUse,
// or through a helper parent's MayTestUse, that storage/kv cannot reach
// format, and that workload-allowed components cannot reach storage/.
// It also checks that the sorted, deduplicated union of external MayUse
// entries across internal/node and internal/node/internal/...
// (effectiveExternalMayUse) stays inside an explicit envelope, so neither
// internal/node nor a private sub-package under it widens its external
// dependencies silently.
//
// archcheck inspects both the release build and the osmiatest build:
//
//	go run ./tools/archcheck
//
// The exit code is 0 when every dependency obeys the rules, 3 when archcheck
// reports a violation, and 1 when it cannot run the check.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strings"
)

const (
	module = "github.com/osmiadb/osmia"
	prefix = module + "/internal/"
)

// tags are the build tags that archcheck inspects: the release build and the
// test-only build.
var tags = []string{"", "osmiatest"}

// Kind is the layer of the components of a root. A component never uses a
// component of a higher kind.
type Kind int

const (
	Format Kind = iota + 1
	Boundary
	Engine
	Wiring
	Entry
)

func (k Kind) String() string {
	switch k {
	case Format:
		return "format"
	case Boundary:
		return "boundary"
	case Engine:
		return "engine"
	case Wiring:
		return "wiring"
	case Entry:
		return "entry"
	}
	return fmt.Sprintf("Kind(%d)", int(k))
}

// Component defines the dependency boundary of one package under internal/.
// The package imports foundation packages, internal/gen/..., and the
// components in MayUse. Its test files also import the test-only helpers and
// the components in MayTestUse, such as a white-box test that runs the
// component with other components.
type Component struct {
	MayUse     []string
	MayTestUse []string
}

// Rules holds the architectural classification and allowed component edges.
// Each entry of Leaf, Platform, and Components is the exact path of one
// package under internal/.
type Rules struct {
	Roots      map[string]Kind
	Leaf       []string
	Platform   []string
	Components map[string]Component
}

var defaultRules = Rules{
	Roots: map[string]Kind{
		"format":         Format,
		"commitrequest":  Boundary,
		"queryprocessor": Engine,
		"adjudicator":    Engine,
		"journal":        Engine,
		"storage":        Engine,
		"node":           Wiring,
		"delivery":       Wiring,
		"outbox":         Wiring,
		"process":        Wiring,
		"server":         Entry,
		"cli":            Entry,
	},
	Leaf: []string{
		"closeonce",
		"cron",
		"cursor",
		"dberr",
		"environment/diskerr",
		"fencetoken",
		"heapx",
		"opt",
		"tzdata",
		"version",
	},
	Platform: []string{
		"background",
		"environment/clock",
		"environment/vfs",
		"logging",
		"metrics",
		"process/memlimit",
		"testkit/testport",
	},
	Components: map[string]Component{
		"server": {
			MayUse: []string{
				"delivery",
				"queryprocessor",
				"queryprocessor/types",
				"process/config",
				"process/halt",
				"queryprocessor/types/tenant",
				"queryprocessor/types/wirevalue",
			},
		},
		"server/boot": {
			MayUse: []string{
				"node",
				"process/halt",
				"server",
			},
			MayTestUse: []string{
				"process/config",
			},
		},
		"cli": {
			MayUse: []string{
				"queryprocessor/sql/bind",
				"queryprocessor/sql/syntax",
				"queryprocessor/types",
				"queryprocessor/types/cast",
				"queryprocessor/types/wirevalue",
			},
		},
		"node": {
			MayUse: []string{
				"delivery",
				"outbox",
				"queryprocessor",
				"queryprocessor/access",
				"queryprocessor/access/colproj",
				"queryprocessor/catalog",
				"queryprocessor/sql/sysview",
				"adjudicator",
				"journal",
				"journal/commitlog",
				"journal/mem",
				"storage/statemachine",
				"storage/kv",
				"storage/stream",
				"storage/columnar",
				"commitrequest",
				"process/halt",
				"format/colpart",
				"format/ids",
				"format/keyspace",
				"format/keyspace/bitmap",
				"format/keyspace/consumerkey",
				"format/keyspace/outboxkey",
				"format/keyspace/streamkey",
				"format/keyspace/tablekey",
				"format/logentry",
				"format/shardmap",
				"queryprocessor/types/tenant",
			},
			MayTestUse: []string{
				"queryprocessor/sql/bind",
				"queryprocessor/sql/exec",
				"queryprocessor/sql/syntax",
				"queryprocessor/types",
			},
		},
		"delivery": {
			MayUse: []string{
				"commitrequest",
				"format/ids",
				"format/keyspace",
				"format/keyspace/streamkey",
				"format/logentry",
				"queryprocessor/access",
				"queryprocessor/catalog",
				"queryprocessor/types",
				"queryprocessor/types/tenant",
			},
		},
		"outbox": {
			MayUse: []string{
				"commitrequest",
				"format/ids",
				"format/keyspace",
				"format/keyspace/outboxkey",
				"format/logentry",
				"format/shardmap",
			},
		},
		"process/config": {},
		"process/halt": {
			MayUse:     []string{"format/logentry"},
			MayTestUse: []string{"journal"},
		},
		"queryprocessor": {
			MayUse: []string{
				"queryprocessor/internal/keyroute",
				"queryprocessor/internal/stepbind",
				"queryprocessor/sql/exec",
				"queryprocessor/sql/plan",
				"queryprocessor/sql/bind",
				"queryprocessor/sql/syntax",
				"queryprocessor/sql/sysview",
				"queryprocessor/access",
				"queryprocessor/txn",
				"queryprocessor/catalog",
				"queryprocessor/account",
				"queryprocessor/types",
				"commitrequest",
				"format/colpart",
				"format/ids",
				"format/keyspace",
				"format/keyspace/bitmap",
				"format/keyspace/consumerkey",
				"format/keyspace/outboxkey",
				"format/keyspace/streamkey",
				"format/keyspace/tablekey",
				"format/logentry",
				"format/shardmap",
				"queryprocessor/types/tenant",
			},
			MayTestUse: []string{
				"adjudicator",
				"journal",
				"journal/commitlog",
				"journal/mem",
				"queryprocessor/types/decimal",
				"queryprocessor/types/jsonvalue",
				"queryprocessor/types/sketch",
				"queryprocessor/types/timeval",
				"storage/kv",
				"storage/statemachine",
			},
		},
		"queryprocessor/sql/exec": {
			MayUse: []string{
				"queryprocessor/sql/plan",
				"queryprocessor/sql/bind",
				"queryprocessor/sql/syntax",
				"queryprocessor/sql/sysview",
				"queryprocessor/ddl",
				"queryprocessor/access",
				"queryprocessor/access/drain",
				"queryprocessor/scanplan",
				"queryprocessor/txn",
				"queryprocessor/catalog",
				"queryprocessor/account",
				"queryprocessor/types",
				"commitrequest",
				"format/colpart",
				"format/ids",
				"format/keyspace",
				"format/keyspace/bitmap",
				"format/keyspace/consumerkey",
				"format/keyspace/streamkey",
				"format/keyspace/tablekey",
				"format/logentry",
				"queryprocessor/types/decimal",
				"queryprocessor/types/tenant",
				"queryprocessor/types/timeval",
			},
		},
		"queryprocessor/sql/sysview": {
			MayUse: []string{
				"queryprocessor/access",
				"queryprocessor/catalog",
				"queryprocessor/account",
				"queryprocessor/types",
				"format/ids",
				"format/keyspace",
				"format/keyspace/consumerkey",
				"format/keyspace/outboxkey",
				"format/keyspace/streamkey",
				"format/keyspace/tablekey",
				"queryprocessor/types/tenant",
				"queryprocessor/types/timeval",
			},
			MayTestUse: []string{
				"format/keyspace/bitmap",
				"queryprocessor/txn",
			},
		},
		"queryprocessor/access": {
			MayUse: []string{
				"queryprocessor/scanplan",
				"queryprocessor/txn",
				"queryprocessor/catalog",
				"queryprocessor/account",
				"queryprocessor/types",
				"commitrequest",
				"format/colpart",
				"format/ids",
				"format/keyspace",
				"format/keyspace/bitmap",
				"format/keyspace/consumerkey",
				"format/keyspace/streamkey",
				"format/keyspace/tablekey",
				"format/logentry",
				"queryprocessor/types/decimal",
				"queryprocessor/types/jsonvalue",
				"queryprocessor/types/tenant",
				"queryprocessor/types/timeval",
			},
		},
		"queryprocessor/access/colproj": {
			MayUse: []string{
				"queryprocessor/access",
				"queryprocessor/catalog",
				"queryprocessor/types",
				"format/colpart",
				"format/ids",
				"format/keyspace",
				"format/keyspace/tablekey",
			},
			MayTestUse: []string{
				"queryprocessor/types/decimal",
				"queryprocessor/types/timeval",
			},
		},
		"queryprocessor/access/drain": {
			MayUse: []string{
				"queryprocessor/txn",
				"queryprocessor/catalog",
				"queryprocessor/types/tenant",
				"commitrequest",
				"format/ids",
				"format/keyspace",
				"format/keyspace/streamkey",
				"format/keyspace/consumerkey",
				"format/keyspace/outboxkey",
			},
		},
		"queryprocessor/internal/keyroute": {
			MayUse:     []string{"format/ids", "format/keyspace"},
			MayTestUse: []string{"format/keyspace/streamkey", "format/keyspace/tablekey"},
		},
		"queryprocessor/internal/stepbind": {
			MayUse: []string{
				"queryprocessor/account",
				"queryprocessor/sql/bind",
				"queryprocessor/sql/exec",
				"queryprocessor/types",
			},
			MayTestUse: []string{
				"queryprocessor/sql/syntax",
				"queryprocessor/types/tenant",
			},
		},
		"queryprocessor/txn": {
			MayUse: []string{
				"queryprocessor/internal/keyroute",
				"queryprocessor/catalog",
				"queryprocessor/account",
				"commitrequest",
				"format/colpart",
				"format/ids",
				"format/keyspace",
				"format/keyspace/bitmap",
				"format/keyspace/consumerkey",
				"format/keyspace/outboxkey",
				"format/keyspace/streamkey",
				"format/keyspace/tablekey",
				"format/logentry",
				"queryprocessor/types/tenant",
			},
			MayTestUse: []string{
				"queryprocessor/types",
			},
		},
		"queryprocessor/ddl": {
			MayUse: []string{
				"queryprocessor/catalog",
				"queryprocessor/account",
				"queryprocessor/types",
				"format/keyspace",
			},
			MayTestUse: []string{"queryprocessor/types/tenant", "format/keyspace/tablekey", "format/ids"},
		},
		"queryprocessor/sql/plan": {
			MayUse: []string{
				"queryprocessor/sql/bind",
				"queryprocessor/sql/syntax",
				"queryprocessor/scanplan",
				"queryprocessor/catalog",
				"queryprocessor/types",
				"queryprocessor/types/decimal",
				"queryprocessor/types/timeval",
			},
			MayTestUse: []string{"queryprocessor/types/tenant"},
		},
		"queryprocessor/scanplan": {
			MayUse: []string{"queryprocessor/catalog"},
		},
		"queryprocessor/sql/bind": {
			MayUse: []string{
				"queryprocessor/sql/ddlsettings",
				"queryprocessor/sql/syntax",
				"queryprocessor/catalog",
				"queryprocessor/account",
				"queryprocessor/types",
				"format/colpart",
				"format/ids",
				"queryprocessor/types/cast",
				"queryprocessor/types/decimal",
				"queryprocessor/types/jsonvalue",
				"queryprocessor/types/numeric",
				"queryprocessor/types/sketch",
				"queryprocessor/types/tenant",
				"queryprocessor/types/timeval",
			},
		},
		"queryprocessor/sql/ddlsettings": {
			MayUse: []string{
				"queryprocessor/sql/syntax",
				"queryprocessor/catalog",
				"queryprocessor/types/timeval",
				"format/ids",
			},
		},
		"queryprocessor/sql/syntax": {},
		"queryprocessor/catalog": {
			MayUse: []string{
				"queryprocessor/types",
				"format/ids",
				"format/keyspace",
				"format/keyspace/consumerkey",
				"format/keyspace/streamkey",
				"format/keyspace/tablekey",
				"format/logentry",
				"queryprocessor/types/tenant",
			},
			MayTestUse: []string{
				"storage/kv",
				"storage/statemachine",
			},
		},
		"queryprocessor/account": {
			MayUse: []string{
				"queryprocessor/types",
				"queryprocessor/types/tenant",
			},
		},
		"queryprocessor/types": {
			MayUse: []string{
				"queryprocessor/types/decimal",
				"queryprocessor/types/jsonvalue",
				"queryprocessor/types/timeval",
			},
		},
		"queryprocessor/types/cast": {
			MayUse: []string{
				"queryprocessor/types",
				"queryprocessor/types/decimal",
				"queryprocessor/types/jsonvalue",
				"queryprocessor/types/numeric",
				"queryprocessor/types/timeval",
				"queryprocessor/types/uuidvalue",
			},
		},
		"queryprocessor/types/decimal":   {},
		"queryprocessor/types/jsonvalue": {},
		"queryprocessor/types/numeric": {
			MayUse: []string{"queryprocessor/types/decimal"},
		},
		"queryprocessor/types/sketch": {
			MayUse: []string{
				"queryprocessor/types",
				"queryprocessor/types/jsonvalue",
			},
			MayTestUse: []string{"queryprocessor/types/decimal"},
		},
		"queryprocessor/types/tenant": {
			MayUse: []string{
				"queryprocessor/types",
				"queryprocessor/types/numeric",
				"queryprocessor/types/uuidvalue",
			},
		},
		"queryprocessor/types/timeval":   {},
		"queryprocessor/types/uuidvalue": {},
		"queryprocessor/types/wirevalue": {
			MayUse: []string{
				"queryprocessor/types",
				"queryprocessor/types/decimal",
				"queryprocessor/types/jsonvalue",
				"queryprocessor/types/numeric",
				"queryprocessor/types/timeval",
				"queryprocessor/types/uuidvalue",
			},
		},
		"adjudicator": {
			MayUse: []string{
				"adjudicator/internal/ring",
				"adjudicator/internal/kvcache",
				"adjudicator/internal/kvstage",
				"adjudicator/internal/outbox",
				"commitrequest",
				"format/ids",
				"format/keyspace",
				"format/keyspace/bitmap",
				"format/keyspace/consumerkey",
				"format/keyspace/streamkey",
				"format/keyspace/tablekey",
				"format/logentry",
			},
			MayTestUse: []string{
				"format/keyspace/outboxkey",
			},
		},
		"adjudicator/internal/ring": {},
		"adjudicator/internal/kvcache": {
			MayUse: []string{
				"commitrequest",
				"format/keyspace",
				"format/logentry",
			},
		},
		"adjudicator/internal/kvstage": {
			MayUse: []string{
				"adjudicator/internal/kvcache",
				"commitrequest",
				"format/keyspace",
				"format/logentry",
			},
		},
		"adjudicator/internal/outbox": {
			MayUse: []string{
				"adjudicator/internal/kvcache",
				"adjudicator/internal/kvstage",
				"commitrequest",
				"format/ids",
				"format/keyspace",
				"format/keyspace/outboxkey",
				"format/logentry",
			},
		},
		"journal": {
			MayUse:     []string{"format/logentry"},
			MayTestUse: []string{"journal/mem"},
		},
		"journal/commitlog": {
			MayUse: []string{
				"journal",
				"format/logentry",
			},
		},
		"journal/mem": {
			MayUse: []string{
				"journal",
				"format/logentry",
			},
		},
		"storage/statemachine": {
			MayUse: []string{
				"storage/kv",
				"storage/stream",
				"storage/columnar",
				"storage/filepool",
				"format/colpart",
				"format/ids",
				"format/keyspace",
				"format/keyspace/bitmap",
				"format/keyspace/streamkey",
				"format/keyspace/tablekey",
				"format/logentry",
			},
		},
		"storage/filepool": {},
		"storage/kv": {
			MayUse: []string{
				"storage/filepool",
				"storage/kv/internal/base",
				"storage/kv/internal/engine",
				"storage/kv/internal/manifest",
				"storage/kv/internal/memtable",
			},
			MayTestUse: []string{
				"format/ids",
				"format/keyspace",
				"format/keyspace/bitmap",
				"format/keyspace/tablekey",
			},
		},
		"storage/kv/internal/base": {},
		"storage/kv/internal/block": {
			MayUse: []string{"storage/kv/internal/base"},
		},
		"storage/kv/internal/cache": {
			MayUse: []string{"storage/kv/internal/base"},
		},
		"storage/kv/internal/datafile": {
			MayUse: []string{
				"storage/internal/binaryfuse",
				"storage/kv/internal/base",
				"storage/kv/internal/block",
				"storage/kv/internal/cache",
				"storage/kv/internal/disk",
			},
		},
		"storage/kv/internal/disk": {},
		"storage/kv/internal/engine": {
			MayUse: []string{
				"storage/filepool",
				"storage/kv/internal/base",
				"storage/kv/internal/cache",
				"storage/kv/internal/datafile",
				"storage/kv/internal/disk",
				"storage/kv/internal/manifest",
				"storage/kv/internal/memtable",
				"storage/kv/internal/valuefile",
			},
			MayTestUse: []string{"storage/kv"},
		},
		"storage/kv/internal/manifest": {
			MayUse: []string{
				"storage/kv/internal/base",
				"storage/kv/internal/block",
				"storage/kv/internal/disk",
			},
		},
		"storage/kv/internal/memtable": {
			MayUse: []string{"storage/kv/internal/base"},
			MayTestUse: []string{
				"storage/kv/internal/block",
				"storage/kv/internal/cache",
				"storage/kv/internal/datafile",
				"storage/kv/internal/disk",
			},
		},
		"storage/kv/internal/valuefile": {
			MayUse: []string{
				"storage/kv/internal/base",
				"storage/kv/internal/block",
				"storage/kv/internal/disk",
			},
		},
		"storage/stream": {
			MayUse: []string{
				"storage/filepool",
				"format/keyspace/bitmap",
				"format/logentry",
			},
		},
		"storage/columnar": {
			MayUse: []string{
				"storage/filepool",
				"format/colpart",
				"format/ids",
			},
		},
		"storage/internal/binaryfuse": {},
		"commitrequest": {
			MayUse: []string{
				"format/ids",
				"format/keyspace",
				"format/keyspace/bitmap",
				"format/keyspace/consumerkey",
				"format/keyspace/outboxkey",
				"format/keyspace/streamkey",
				"format/keyspace/tablekey",
				"format/logentry",
			},
		},
		"format/colpart": {
			MayUse: []string{"format/ids", "format/keyspace", "format/keyspace/bitmap"},
		},
		"format/ids": {},
		"format/keyspace": {
			MayTestUse: []string{
				"format/keyspace/consumerkey",
				"format/keyspace/streamkey",
				"format/keyspace/tablekey",
			},
			MayUse: []string{
				"format/ids",
				"format/keyspace/internal/keyenc",
			},
		},
		"format/keyspace/bitmap": {},
		"format/keyspace/consumerkey": {
			MayUse: []string{
				"format/ids",
				"format/keyspace",
				"format/keyspace/internal/keyenc",
				"format/keyspace/streamkey",
			},
		},
		"format/keyspace/internal/keyenc": {
			MayUse: []string{"format/ids"},
		},
		"format/keyspace/outboxkey": {
			MayUse: []string{
				"format/ids",
				"format/keyspace",
				"format/keyspace/internal/keyenc",
			},
		},
		"format/keyspace/streamkey": {
			MayUse: []string{
				"format/ids",
				"format/keyspace",
				"format/keyspace/internal/keyenc",
			},
		},
		"format/keyspace/tablekey": {
			MayUse: []string{
				"format/ids",
				"format/keyspace",
				"format/keyspace/bitmap",
				"format/keyspace/internal/keyenc",
			},
		},
		"format/logentry": {
			MayTestUse: []string{"format/keyspace", "format/keyspace/tablekey"},
			MayUse:     []string{"format/ids"},
		},
		"format/shardmap": {
			MayUse: []string{"format/keyspace", "format/ids"},
		},
	},
}

func main() {
	if len(os.Args) > 1 {
		_, _ = fmt.Fprintln(os.Stderr, "archcheck: usage: archcheck")
		os.Exit(1)
	}
	code, err := run(os.Stdout)
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "archcheck: %v\n", err)
		os.Exit(1)
	}
	os.Exit(code)
}

func run(w io.Writer) (int, error) {
	if err := validateRules(defaultRules); err != nil {
		return 0, fmt.Errorf("invalid architecture rules: %w", err)
	}
	findings := checkRuleInvariants(defaultRules)
	for _, tag := range tags {
		pkgs, err := list(".", tag)
		if err != nil {
			return 0, err
		}
		for _, f := range check(defaultRules, pkgs) {
			if tag != "" {
				f += " (build tag " + tag + ")"
			}
			if !slices.Contains(findings, f) {
				findings = append(findings, f)
			}
		}
	}
	directiveFindings, err := checkBannedDirectives(".", directiveRoots)
	if err != nil {
		return 0, err
	}
	findings = append(findings, directiveFindings...)
	for _, f := range findings {
		if _, err := fmt.Fprintln(w, f); err != nil {
			return 0, err
		}
	}
	if len(findings) > 0 {
		return 3, nil
	}
	return 0, nil
}

// root returns the first element of the path rel.
func root(rel string) string {
	r, _, _ := strings.Cut(rel, "/")
	return r
}

// privateParent returns the directory that holds the last internal element
// of the path rel: Go lets only the packages under it import rel.
func privateParent(rel string) (string, bool) {
	i := strings.LastIndex(rel+"/", "/internal/")
	if i < 0 {
		return "", false
	}
	return rel[:i], true
}

// edgeErr returns why the component a may not list the component b in MayUse,
// or in MayTestUse when test is true, or nil when it may.
func edgeErr(r Rules, a, b string, test bool) error {
	ka, kb := r.Roots[root(a)], r.Roots[root(b)]
	switch {
	case kb > ka:
		return fmt.Errorf("%s (%s) may not use %s (%s) of a higher kind", a, ka, b, kb)
	case !test && ka == Engine && kb == Engine && root(a) != root(b):
		return fmt.Errorf("%s may not use %s; engines do not use each other", a, b)
	case !test && strings.HasPrefix(a+"/", b+"/internal/"):
		return fmt.Errorf("%s may not use %s, which holds it", a, b)
	}
	if p, ok := privateParent(b); ok && a != p && !strings.HasPrefix(a, p+"/") {
		return fmt.Errorf("%s may not use %s, which is private to internal/%s", a, b, p)
	}
	return nil
}

// validateRules checks that r is internally consistent, that each edge obeys
// edgeErr, and that MayUse forms a directed acyclic graph.
func validateRules(r Rules) error {
	for name, k := range r.Roots {
		if name == "" || strings.Contains(name, "/") || k < Format || k > Entry {
			return fmt.Errorf("invalid root %q of kind %s", name, k)
		}
	}
	seen := map[string]bool{}
	for _, p := range slices.Concat(r.Leaf, r.Platform, slices.Sorted(maps.Keys(r.Components))) {
		switch {
		case p == "":
			return errors.New("the rules contain an empty path")
		case seen[p]:
			return fmt.Errorf("the rules hold %q twice", p)
		case isGen(p) || isTestOnly(p):
			return fmt.Errorf("rule %q overlaps gen or test-only packages", p)
		}
		seen[p] = true
	}

	compNames := slices.Sorted(maps.Keys(r.Components))
	for _, name := range compNames {
		if _, ok := r.Roots[root(name)]; !ok {
			return fmt.Errorf("component %q has the unclassified root %q", name, root(name))
		}
		if p, ok := privateParent(name); ok && p != root(name) {
			if _, ok := r.Components[p]; !ok {
				return fmt.Errorf("component %q is private to internal/%s, which is no component", name, p)
			}
		}
		comp := r.Components[name]
		for i, list := range [][]string{comp.MayUse, comp.MayTestUse} {
			field := []string{"MayUse", "MayTestUse"}[i]
			for j, target := range list {
				switch {
				case target == name:
					return fmt.Errorf("component %q lists itself in %s", name, field)
				case slices.Contains(list[:j], target):
					return fmt.Errorf("component %q lists %q twice in %s", name, target, field)
				case i == 1 && slices.Contains(comp.MayUse, target):
					return fmt.Errorf("component %q lists %q in both MayUse and MayTestUse", name, target)
				}
				if _, ok := r.Components[target]; !ok {
					return fmt.Errorf("component %q %s references unknown component %q", name, field, target)
				}
				if err := edgeErr(r, name, target, i == 1); err != nil {
					return fmt.Errorf("component %q %s: %w", name, field, err)
				}
			}
		}
	}

	const (
		unvisited = 0
		visiting  = 1
		visited   = 2
	)
	state := make(map[string]int, len(compNames))
	var stack []string
	var visit func(string) error
	visit = func(n string) error {
		state[n] = visiting
		stack = append(stack, n)
		for _, next := range r.Components[n].MayUse {
			switch state[next] {
			case visiting:
				i := slices.Index(stack, next)
				cycle := append(slices.Clone(stack[i:]), next)
				return fmt.Errorf("component MayUse cycle: %s", strings.Join(cycle, " -> "))
			case unvisited:
				if err := visit(next); err != nil {
					return err
				}
			}
		}
		stack = stack[:len(stack)-1]
		state[n] = visited
		return nil
	}
	for _, name := range compNames {
		if state[name] == unvisited {
			if err := visit(name); err != nil {
				return err
			}
		}
	}
	return nil
}

// Package is a Go package returned by go list.
type Package struct {
	ImportPath   string
	Imports      []string
	TestImports  []string
	XTestImports []string
}

// list returns the packages of the module in dir and their dependencies in
// the build with the tag.
func list(dir, tag string) ([]Package, error) {
	return listPackages(dir, tag, "-deps", "./...")
}

// listPackages returns the packages that go list gives for the arguments in
// the build with the tag.
func listPackages(dir, tag string, args ...string) ([]Package, error) {
	cmd := exec.Command("go", slices.Concat([]string{"list", "-json=ImportPath,Imports,TestImports,XTestImports", "-tags", tag}, args)...)
	cmd.Dir = dir
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("go list -tags %q %s: %w: %s", tag, strings.Join(args, " "), err, stderr.String())
	}
	var pkgs []Package
	dec := json.NewDecoder(bytes.NewReader(out))
	for {
		var p Package
		if err := dec.Decode(&p); errors.Is(err, io.EOF) {
			return pkgs, nil
		} else if err != nil {
			return nil, fmt.Errorf("read the output of go list: %w", err)
		}
		pkgs = append(pkgs, p)
	}
}

// Tier is the kind of rule that holds a package of internal/.
type Tier int

const (
	Unruled Tier = iota
	Gen
	Leaf
	Platform
	Comp
)

// owner is the rule that holds the code of a package: its tier and, for a
// component or a generated package, its path.
type owner struct {
	tier Tier
	comp string
}

func (o owner) String() string {
	switch o.tier {
	case Gen:
		return "generated package"
	case Leaf:
		return "leaf foundation package"
	case Platform:
		return "platform foundation package"
	case Unruled:
		return "package without a rule"
	case Comp:
	}
	return "component " + o.comp
}

// ownerOf returns the rule of the exact path internal/<rel>, which is not a
// test-only helper.
func ownerOf(r Rules, rel string) owner {
	switch {
	case isGen(rel):
		return owner{tier: Gen, comp: rel}
	case slices.Contains(r.Leaf, rel):
		return owner{tier: Leaf}
	case slices.Contains(r.Platform, rel):
		return owner{tier: Platform}
	}
	if _, ok := r.Components[rel]; ok {
		return owner{tier: Comp, comp: rel}
	}
	return owner{}
}

// helperOwner returns the rule of the test-only helper internal/<rel>: the
// rule of the package whose test code it is, and the rule of a platform
// package under internal/testkit/.
func helperOwner(r Rules, rel string) owner {
	if strings.HasPrefix(rel, "testkit/") {
		return owner{tier: Platform}
	}
	return ownerOf(r, imported(rel))
}

// imported returns the package whose rule an import of internal/<rel> obeys.
// A test-only helper outside internal/testkit/ is test code of the package of
// its parent directory, so an import of the helper is an import of that
// package.
func imported(rel string) string {
	for isTestOnly(rel) && !strings.HasPrefix(rel, "testkit/") {
		rel = path.Dir(rel)
	}
	return rel
}

// check returns a finding for each package under internal/ without a rule,
// each forbidden import across internal/ boundaries, and each forbidden import
// of cmd/... and of the suites under test/.
func check(r Rules, pkgs []Package) []string {
	var findings []string
	for _, p := range pkgs {
		prod := Package{ImportPath: p.ImportPath, Imports: p.Imports}
		tests := Package{ImportPath: p.ImportPath, TestImports: p.TestImports, XTestImports: p.XTestImports}
		switch {
		case isUnder(p.ImportPath, "cmd"):
			findings = append(findings, checkSuiteImports(prod, cmdAllowedInternal, cmdPolicy)...)
			findings = append(findings, checkSuiteImports(tests, cmdTestAllowedInternal, cmdTestPolicy)...)
		case isUnder(p.ImportPath, "test/conformance"):
			findings = append(findings, checkSuiteImports(p, conformanceAllowedInternal, conformancePolicy)...)
			findings = append(findings, checkModuleImports(p, conformanceAllowedModule, conformanceModulePolicy)...)
		case isUnder(p.ImportPath, "test/querygen"):
			findings = append(findings, checkSuiteImports(prod, generatorAllowedInternal, generatorPolicy)...)
			findings = append(findings, checkModuleImports(prod, generatorAllowedModule, generatorModulePolicy)...)
		case isUnder(p.ImportPath, "test/rangegen"):
			findings = append(findings, checkSuiteImports(prod, rangegenAllowedInternal, rangegenPolicy)...)
			findings = append(findings, checkModuleImports(prod, rangegenAllowedModule, rangegenModulePolicy)...)
		case isUnder(p.ImportPath, "test/boundary"):
			findings = append(findings, checkSuiteImports(p, boundaryAllowedInternal, boundaryPolicy)...)
		case isUnder(p.ImportPath, "test/harness/history"):
			findings = append(findings, checkSuiteImports(p, historyAllowedInternal, historyPolicy)...)
			findings = append(findings, checkModuleImports(p, historyAllowedModule, historyModulePolicy)...)
		case isUnder(p.ImportPath, "test/harness/sqlmodel"):
			findings = append(findings, checkSuiteImports(p, sqlmodelAllowedInternal, sqlmodelPolicy)...)
			findings = append(findings, checkModuleImports(p, sqlmodelAllowedModule, sqlmodelModulePolicy)...)
		case isUnder(p.ImportPath, "test/harness/workload"):
			findings = append(findings, checkSuiteImports(p, workloadAllowedInternal, workloadPolicy)...)
			findings = append(findings, checkModuleImports(p, workloadAllowedModule, workloadModulePolicy)...)
		case isUnder(p.ImportPath, "test/harness/check"):
			findings = append(findings, checkSuiteImports(p, checkAllowedInternal, checkPolicy)...)
			findings = append(findings, checkModuleImports(p, checkAllowedModule, checkModulePolicy)...)
		default:
			if from, ok := strings.CutPrefix(p.ImportPath, prefix); ok {
				findings = append(findings, checkPackage(r, p, from)...)
			}
		}
	}
	return findings
}

// checkPackage returns the findings of the package internal/<from>.
func checkPackage(r Rules, p Package, from string) []string {
	if isTestOnly(from) {
		o := helperOwner(r, from)
		if o.tier == Unruled {
			return []string{fmt.Sprintf("internal/%s is a test-only helper of internal/%s, which has no architecture rule: classify it in tools/archcheck", from, imported(from))}
		}
		who := fmt.Sprintf("internal/%s (test code of the %s) imports", from, o)
		return checkImports(r, o, who, slices.Concat(p.Imports, p.TestImports, p.XTestImports), nil, true)
	}
	o := ownerOf(r, from)
	if o.tier == Unruled {
		return []string{fmt.Sprintf("internal/%s has no architecture rule: classify it in tools/archcheck", from)}
	}
	who := fmt.Sprintf("internal/%s (%s)", from, o)
	findings := checkImports(r, o, who+" imports", p.Imports, nil, false)
	return append(findings, checkImports(r, o, "test files of "+who+" import", slices.Concat(p.TestImports, p.XTestImports), p.Imports, true)...)
}

// checkImports returns a finding for each import of imports, outside skip,
// that the code of the owner o may not import. test tells whether the code
// is test code.
func checkImports(r Rules, o owner, who string, imports, skip []string, test bool) []string {
	var findings []string
	var seen []string
	for _, imp := range imports {
		to, ok := strings.CutPrefix(imp, prefix)
		if !ok || slices.Contains(seen, to) || slices.Contains(skip, imp) {
			continue
		}
		seen = append(seen, to)
		if why := importErr(r, o, to, test); why != "" {
			findings = append(findings, fmt.Sprintf("%s internal/%s; %s", who, to, why))
		}
	}
	return findings
}

// importErr returns why the code of the owner o may not import internal/<to>,
// or "" when it may. test tells whether the code is test code.
func importErr(r Rules, o owner, to string, test bool) string {
	if isTestOnly(to) {
		switch {
		case !test:
			return "only test files use it"
		case strings.HasPrefix(to, "testkit/"):
			return ""
		}
	}
	t := ownerOf(r, imported(to))
	switch o.tier {
	case Unruled:
		return ""
	case Gen:
		if t.tier != Gen && t.tier != Unruled && !slices.Contains(genImports[o.comp], imported(to)) {
			return "generated packages under internal/gen use no other internal package, except the imports that tools/archcheck lists for them"
		}
		return ""
	case Leaf:
		if t.tier == Platform || t.tier == Comp {
			return "leaf foundation packages use only leaf foundation packages and internal/gen"
		}
		return ""
	case Platform:
		if t.tier == Comp {
			return "platform foundation packages use only foundation packages and internal/gen"
		}
		return ""
	case Comp:
	}
	switch t.tier {
	case Unruled, Gen, Leaf:
		return ""
	case Platform:
		if r.Roots[root(o.comp)] == Format {
			return "format components use no platform foundation package"
		}
		return ""
	case Comp:
	}
	comp := r.Components[o.comp]
	if t.comp == o.comp || slices.Contains(comp.MayUse, t.comp) || test && slices.Contains(comp.MayTestUse, t.comp) {
		return ""
	}
	if err := edgeErr(r, o.comp, t.comp, test); err != nil {
		return err.Error()
	}
	if test {
		return fmt.Sprintf("component %s lists %s in neither MayUse nor MayTestUse", o.comp, t.comp)
	}
	return fmt.Sprintf("component %s does not list %s in MayUse", o.comp, t.comp)
}

func checkSuiteImports(p Package, allowed func(string) bool, policy string) []string {
	var findings []string
	pkgName := strings.TrimPrefix(p.ImportPath, module+"/")
	seen := map[string]bool{}
	for _, imports := range [][]string{p.Imports, p.TestImports, p.XTestImports} {
		for _, imp := range imports {
			to, ok := strings.CutPrefix(imp, prefix)
			if !ok || seen[to] {
				continue
			}
			seen[to] = true
			if !allowed(to) {
				findings = append(findings, fmt.Sprintf("%s imports internal/%s; %s", pkgName, to, policy))
			}
		}
	}
	return findings
}

// checkModuleImports returns a finding for each import of p of a package of
// the module, outside internal/, that allowed does not take. allowed takes
// the paths of the importing package and the imported package in the module.
func checkModuleImports(p Package, allowed func(from, to string) bool, policy string) []string {
	var findings []string
	pkgName := strings.TrimPrefix(p.ImportPath, module+"/")
	seen := map[string]bool{}
	for _, imports := range [][]string{p.Imports, p.TestImports, p.XTestImports} {
		for _, imp := range imports {
			to, ok := strings.CutPrefix(imp, module+"/")
			if !ok || strings.HasPrefix(imp, prefix) || to == pkgName || seen[to] {
				continue
			}
			seen[to] = true
			if !allowed(pkgName, to) {
				findings = append(findings, fmt.Sprintf("%s imports %s; %s", pkgName, to, policy))
			}
		}
	}
	return findings
}

// The rules of the commands and of the suites under test/.
const (
	cmdPolicy               = "the commands under cmd/ may import only internal/cli, internal/dberr, internal/server, internal/process/{config,halt,memlimit}, internal/logging, internal/environment/clock, internal/testkit/testport, and internal/gen/..."
	cmdTestPolicy           = cmdPolicy + ", and in their tests the test-only helpers of internal/testkit/ and of those packages"
	conformancePolicy       = "test/conformance may import only internal/testkit/leakcheck, internal/testkit/testworkers, internal/testkit/procrunner, internal/environment/clock, internal/gen/osmia/v1/..., and internal/gen/defs/..."
	conformanceModulePolicy = "test/conformance may import of the module only test/querygen"
	generatorPolicy         = "the code of test/querygen, which test/conformance runs, may import only internal/format/keyspace/bitmap, internal/gen/defs/sqltypes, internal/testkit/choice, and internal/testkit/testport"
	generatorModulePolicy   = "the code of test/querygen, which test/conformance runs, may import no package of the module outside internal/"
	rangegenPolicy          = "the code of test/rangegen may import only internal/format/keyspace/bitmap, internal/gen/defs/sqltypes, internal/testkit/choice, internal/testkit/testport, internal/queryprocessor/sql/syntax, internal/queryprocessor/catalog, and internal/queryprocessor/types"
	rangegenModulePolicy    = "the code of test/rangegen may import of the module only test/harness/history and test/harness/sqlmodel"
	boundaryPolicy          = "test/boundary may import only internal/journal/..., internal/format/logentry, internal/environment/..., and internal/testkit/..."
	checkPolicy             = "test/harness/check may import only the packages of internal/ that tools/archcheck lists for it, and no binder, planner, executor, Adjudicator, node, or server"
	checkModulePolicy       = "test/harness/check/... may import of the module only test/harness/history, test/harness/sqlmodel, and test/harness/workload; test/harness/check may also import test/harness/check/checkcore and the registered oracle packages, each registered oracle may also import test/harness/check/checkcore, and test/harness/check/checkcore may import no other package under test/harness/check"
	workloadPolicy          = "test/harness/workload may import only internal/opt, internal/fencetoken, internal/format/..., internal/gen/..., internal/queryprocessor/catalog, internal/queryprocessor/access, internal/queryprocessor/sql/syntax, internal/queryprocessor/types/..., and internal/testkit/... (except internal/testkit/backgroundtest)"
	workloadModulePolicy    = "test/harness/workload may import of the module only test/harness/history and test/harness/sqlmodel"
	historyPolicy           = "test/harness/history may import only internal/format/..., internal/gen/..., internal/opt, and internal/testkit/leakcheck"
	historyModulePolicy     = "test/harness/history may import no package of the module outside internal/"
	sqlmodelPolicy          = "test/harness/sqlmodel may import only internal/queryprocessor/sql/syntax, internal/queryprocessor/catalog, internal/queryprocessor/types/..., internal/format/..., internal/gen/..., internal/opt, and internal/testkit/leakcheck"
	sqlmodelModulePolicy    = "test/harness/sqlmodel may import of the module only test/harness/history"
)

// historyAllowedInternal reports whether test/harness/history may import
// internal/<to>: the byte formats and the generated definitions, which a
// history holds, the values that may be missing, which a record of a history
// holds, and the check of the goroutines of its tests.
func historyAllowedInternal(to string) bool {
	return under(to, []string{"format", "gen", "opt", "testkit/leakcheck"})
}

// historyAllowedModule reports whether test/harness/history may import the
// package <to> of the module outside internal/: none.
func historyAllowedModule(string, string) bool { return false }

// sqlmodelAllowedInternal reports whether test/harness/sqlmodel may import
// internal/<to>. The model computes what a statement gives from the rules
// of SQL, so it reads the syntax tree, the definitions of the catalog, and
// the values of the types, and never imports the code of the server that
// binds, plans, runs, and stores the statements, whose defects it must see.
func sqlmodelAllowedInternal(to string) bool {
	return under(to, []string{"queryprocessor/sql/syntax", "queryprocessor/types", "format", "gen", "opt", "testkit/leakcheck"}) || to == "queryprocessor/catalog"
}

// sqlmodelAllowedModule reports whether test/harness/sqlmodel may import the
// package <to> of the module: test/harness/history.
func sqlmodelAllowedModule(_, to string) bool {
	return under(to, []string{"test/harness/history"})
}

// workloadAllowedInternal reports whether test/harness/workload may import
// internal/<to>: value, codec, syntax, catalog, event-decoding, and testkit
// packages (excluding backgroundtest), and no live server, node, delivery,
// outbox, Adjudicator, Storage, binder, planner, executor, sysview, or DDL.
func workloadAllowedInternal(to string) bool {
	if to == "testkit/backgroundtest" || strings.HasPrefix(to, "testkit/backgroundtest/") {
		return false
	}
	return under(to, []string{"format", "gen", "queryprocessor/types", "queryprocessor/sql/syntax", "testkit"}) ||
		to == "opt" ||
		to == "fencetoken" ||
		to == "queryprocessor/catalog" ||
		to == "queryprocessor/access"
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
	"format/colpart",
	"format/ids",
	"format/keyspace",
	"format/keyspace/bitmap",
	"format/keyspace/consumerkey",
	"format/keyspace/outboxkey",
	"format/keyspace/streamkey",
	"format/keyspace/tablekey",
	"format/logentry",
	"format/shardmap",
	"gen/defs/events",
	"gen/defs/keys",
	"gen/defs/reasons",
	"gen/defs/serverexitcodes",
	"gen/defs/statements",
	"gen/internalv1",
	"gen/osmia/v1",
	"journal/commitlog",
	"opt",
	"queryprocessor/access",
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
	"test/harness/check/consumercheck",
	"test/harness/check/fencecheck",
	"test/harness/check/idempotency",
	"test/harness/check/outboxcheck",
	"test/harness/check/schedulecheck",
	"test/harness/check/sharedcheck",
	"test/harness/check/streamcheck",
	"test/harness/check/tablecheck",
}

// checkAllowedModule reports whether the package <from> under
// test/harness/check may import the package <to> of the module: every package
// under test/harness/check may import the history, the model of SQL, and the
// workload definitions; test/harness/check may import checkcore and the
// registered oracle packages; each registered oracle may import checkcore; and
// checkcore imports no package under test/harness/check.
func checkAllowedModule(from, to string) bool {
	if under(to, []string{"test/harness/history", "test/harness/sqlmodel", "test/harness/workload"}) {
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

// genImports are the packages of internal/ outside internal/gen that a
// generated package imports, by the path of the generated package. The
// functions of the log events take the typed texts of internal/dberr, so
// that the code that builds a line passes no raw string to it.
var genImports = map[string][]string{
	"gen/defs/events": {"dberr"},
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

// cmdAllowedInternal reports whether a command may import internal/<to>: a
// package under internal/gen, or of cmdInternal.
func cmdAllowedInternal(to string) bool {
	return isGen(to) || slices.Contains(cmdInternal, to)
}

// cmdTestAllowedInternal reports whether the test files of a command may
// import internal/<to>: what a command may import, the test-only helpers
// under internal/testkit/, and the test-only helpers of those packages.
func cmdTestAllowedInternal(to string) bool {
	return cmdAllowedInternal(imported(to)) || isTestOnly(to) && strings.HasPrefix(to, "testkit/")
}

// conformanceAllowedInternal reports whether test/conformance may import
// internal/<to>. Only test-runner plumbing and generated definitions are
// permitted so conformance tests stay black-box.
func conformanceAllowedInternal(to string) bool {
	return under(to, []string{"testkit/leakcheck", "testkit/testworkers", "testkit/procrunner", "environment/clock", "gen/osmia/v1", "gen/defs"})
}

// conformanceAllowedModule reports whether test/conformance may import the
// package <to> of the module: the generator test/querygen, and not the
// harness or test/rangegen.
func conformanceAllowedModule(_, to string) bool {
	return under(to, []string{"test/querygen"})
}

// generatorInternal are the packages of internal/ that the code of the
// generator test/querygen may import. Black-box conformance tests run
// test/querygen, so its code imports no package that runs the server: only a
// byte format, the generated list of the types of SQL, the choices of a
// test, and the test ports. Its own test files run a node and may import
// more.
var generatorInternal = []string{
	"format/keyspace/bitmap",
	"gen/defs/sqltypes",
	"testkit/choice",
	"testkit/testport",
}

// generatorAllowedInternal reports whether the code of test/querygen may
// import internal/<to>: a package of generatorInternal.
func generatorAllowedInternal(to string) bool { return slices.Contains(generatorInternal, to) }

// generatorAllowedModule reports whether the code of test/querygen may import
// the package <to> of the module outside internal/: none, so that no import
// of test/conformance reaches the harness that runs a server.
func generatorAllowedModule(string, string) bool { return false }

// rangegenAllowedInternal reports whether the code of test/rangegen may
// import internal/<to>: generatorInternal plus the passive SQL definitions
// (syntax, catalog, and types) used to bind predicates against sqlmodel.
func rangegenAllowedInternal(to string) bool {
	return slices.Contains(generatorInternal, to) ||
		to == "queryprocessor/sql/syntax" ||
		to == "queryprocessor/catalog" ||
		to == "queryprocessor/types"
}

// rangegenAllowedModule reports whether the code of test/rangegen may import
// the package <to> of the module outside internal/: test/harness/history and
// test/harness/sqlmodel.
func rangegenAllowedModule(_, to string) bool {
	return under(to, []string{"test/harness/history", "test/harness/sqlmodel"})
}

// boundaryAllowedInternal reports whether test/boundary may import
// internal/<to>. Boundary tests check the Journal contract with a recorder in
// place of Storage and never import Storage, Adjudicator, Query Processor, or
// node packages.
func boundaryAllowedInternal(to string) bool {
	return under(to, []string{"journal", "format/logentry", "environment", "testkit"})
}

// isUnder reports whether the package importPath is the package rel of the
// module or a package under it.
func isUnder(importPath, rel string) bool {
	p := module + "/" + rel
	return importPath == p || strings.HasPrefix(importPath, p+"/")
}

// isTestOnly reports whether internal/<rel> is a test-only helper package.
// Packages under internal/testkit/ (except internal/testkit/testport) and
// packages whose directory name ends in "test" are test-only.
func isTestOnly(rel string) bool {
	if strings.HasPrefix(rel, "testkit/") {
		return rel != "testkit/testport" && !strings.HasPrefix(rel, "testkit/testport/")
	}
	return strings.HasSuffix(path.Base(rel), "test")
}

// isGen reports whether internal/<rel> is under internal/gen/.
func isGen(rel string) bool {
	return under(rel, []string{"gen"})
}

// under reports whether rel equals one of paths or is inside a subtree of paths.
func under(rel string, paths []string) bool {
	for _, p := range paths {
		if rel == p || strings.HasPrefix(rel, p+"/") {
			return true
		}
	}
	return false
}

var (
	directiveRoots       = []string{"cmd", "internal", "tools", "test"}
	bannedDirectiveNames = []string{
		"exhaustive:ignore",
		"nolint",
		"archcheck",
	}
)

// isNolintLineDirective reports whether rest (the text after "//") starts with
// optional '/', ' ', or '\t' followed by "nolint" and then end-of-comment, ':',
// ' ', or '\t', mirroring golangci-lint's directive matching.
func isNolintLineDirective(rest string) bool {
	after, ok := strings.CutPrefix(strings.TrimLeft(rest, "/ \t"), "nolint")
	if !ok {
		return false
	}
	return after == "" || after[0] == ':' || after[0] == ' ' || after[0] == '\t'
}

// matchedBannedDirective returns the banned directive prefix when text is a
// banned directive comment. Line comments match nolint after trimming leading
// '/', ' ', and '\t' when followed by end-of-comment, ':', ' ', or '\t'.
// Other line and block comments match only when the comment opener is
// immediately followed by a name in bannedDirectiveNames.
func matchedBannedDirective(text string) (string, bool) {
	if rest, ok := strings.CutPrefix(text, "//"); ok {
		if isNolintLineDirective(rest) {
			// Split the marker so this file stays clean under directive greps.
			return "/" + "/nolint", true
		}
		for _, name := range bannedDirectiveNames {
			if strings.HasPrefix(rest, name) {
				return "//" + name, true
			}
		}
		return "", false
	}
	if rest, ok := strings.CutPrefix(text, "/*"); ok {
		for _, name := range bannedDirectiveNames {
			if strings.HasPrefix(rest, name) {
				return "/*" + name, true
			}
		}
	}
	return "", false
}

// checkBannedDirectives scans every Go file under each directory in dirs
// relative to rootDir, skipping testdata directories, and returns a finding
// for each comment that matches matchedBannedDirective.
func checkBannedDirectives(rootDir string, dirs []string) ([]string, error) {
	var findings []string
	fset := token.NewFileSet()
	for _, dir := range dirs {
		start := filepath.Join(rootDir, dir)
		err := filepath.WalkDir(start, func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				if d.Name() == "testdata" {
					return filepath.SkipDir
				}
				return nil
			}
			if !strings.HasSuffix(d.Name(), ".go") {
				return nil
			}
			file, err := parser.ParseFile(fset, p, nil, parser.ParseComments)
			if err != nil {
				return err
			}
			rel, err := filepath.Rel(rootDir, p)
			if err != nil {
				return err
			}
			for _, cg := range file.Comments {
				for _, c := range cg.List {
					if directive, ok := matchedBannedDirective(c.Text); ok {
						pos := fset.PositionFor(c.Slash, false)
						findings = append(findings, fmt.Sprintf("%s:%d: forbidden directive %s", filepath.ToSlash(rel), pos.Line, directive))
					}
				}
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	slices.Sort(findings)
	return findings, nil
}

type harnessAllowlist struct {
	name        string
	allowed     func(string) bool
	testHelpers []string
}

var harnessAllowlists = []harnessAllowlist{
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
	"node",
	"outbox",
	"delivery",
	"server",
	"server/boot",
	"cli",
}

// nodeExternalEnvelope is the allowed set of external MayUse entries across
// internal/node and internal/node/internal/.... Shrinking internal/node or
// moving a subset of these edges into a private sub-package under
// internal/node/internal/... passes; adding a new external edge fails.
var nodeExternalEnvelope = []string{
	"adjudicator",
	"commitrequest",
	"delivery",
	"format/colpart",
	"format/ids",
	"format/keyspace",
	"format/keyspace/bitmap",
	"format/keyspace/consumerkey",
	"format/keyspace/outboxkey",
	"format/keyspace/streamkey",
	"format/keyspace/tablekey",
	"format/logentry",
	"format/shardmap",
	"journal",
	"journal/commitlog",
	"journal/mem",
	"outbox",
	"process/halt",
	"queryprocessor",
	"queryprocessor/access",
	"queryprocessor/access/colproj",
	"queryprocessor/catalog",
	"queryprocessor/sql/sysview",
	"queryprocessor/types/tenant",
	"storage/columnar",
	"storage/kv",
	"storage/statemachine",
	"storage/stream",
}

// checkRuleInvariants returns findings for architectural invariants across the
// validated rule graph: transitive isolation of storage/kv and test/harness
// packages, and the external MayUse envelope of internal/node.
func checkRuleInvariants(r Rules) []string {
	var findings []string
	// The KV Store treats keys and values as opaque bytes and cannot reach
	// format, directly or transitively.
	for _, name := range slices.Sorted(maps.Keys(r.Components)) {
		if root(name) == "format" && reaches(r, "storage/kv", name) {
			findings = append(findings, fmt.Sprintf("storage/kv reaches %s; the KV Store must treat keys and values as opaque bytes", name))
		}
	}
	// No component permitted in test/harness/check, test/harness/sqlmodel, or
	// test/harness/workload may equal or transitively reach a forbidden
	// live-server component through MayUse.
	findings = append(findings, harnessIsolationViolations(r, harnessAllowlists, forbiddenLiveServer)...)
	// No component permitted in test/harness/workload may reach any storage
	// component directly or transitively.
	for _, name := range slices.Sorted(maps.Keys(r.Components)) {
		if !workloadAllowedInternal(name) {
			continue
		}
		for _, target := range slices.Sorted(maps.Keys(r.Components)) {
			if strings.HasPrefix(target, "storage/") && reaches(r, name, target) {
				findings = append(findings, fmt.Sprintf("workload-allowed component %q reaches forbidden storage component %q", name, target))
			}
		}
	}
	// Neither internal/node nor any private package under
	// internal/node/internal/... may widen the node's external MayUse
	// envelope silently.
	findings = append(findings, externalEnvelopeViolations(r, "node", nodeExternalEnvelope)...)
	return findings
}

// reaches reports whether from equals target or reaches target through
// MayUse edges in r.Components.
func reaches(r Rules, from, target string) bool {
	if from == target {
		return true
	}
	seen := map[string]bool{from: true}
	var dfs func(string) bool
	dfs = func(cur string) bool {
		for _, next := range r.Components[cur].MayUse {
			if next == target {
				return true
			}
			if !seen[next] {
				seen[next] = true
				if dfs(next) {
					return true
				}
			}
		}
		return false
	}
	return dfs(from)
}

// matchesForbidden reports whether comp matches a forbidden live-server
// entry. Every entry matches its subtree via under except the exact root
// "queryprocessor", because passive packages such as queryprocessor/types live
// beneath it.
func matchesForbidden(comp, bad string) bool {
	if bad == "queryprocessor" {
		return comp == bad
	}
	return under(comp, []string{bad})
}

func isForbidden(comp string, forbidden []string) bool {
	for _, bad := range forbidden {
		if matchesForbidden(comp, bad) {
			return true
		}
	}
	return false
}

// reachable returns every component equal to from or reachable from from
// through MayUse edges in r.Components, sorted. When includeMayTestUse is
// true, direct MayTestUse edges of from are also followed, and then MayUse
// edges transitively.
func reachable(r Rules, from string, includeMayTestUse bool) []string {
	seen := map[string]bool{from: true}
	var visit func(string)
	visit = func(cur string) {
		for _, next := range r.Components[cur].MayUse {
			if !seen[next] {
				seen[next] = true
				visit(next)
			}
		}
	}
	visit(from)
	if includeMayTestUse {
		for _, next := range r.Components[from].MayTestUse {
			if !seen[next] {
				seen[next] = true
				visit(next)
			}
		}
	}
	return slices.Sorted(maps.Keys(seen))
}

func testHelpersOf(paths []string) []string {
	var out []string
	for _, p := range paths {
		if isTestOnly(p) && !strings.HasPrefix(p, "testkit/") {
			out = append(out, p)
		}
	}
	return out
}

// harnessIsolationViolations returns a finding for each component or test-only
// helper permitted by an allowlist in allowlists that equals or transitively
// reaches a component matching forbidden. Production components follow MayUse
// edges; test-only helpers (explicit entries in al.testHelpers, and components
// whose sub-package helper al.allowed permits by prefix) resolve their parent
// via imported and also follow that parent's direct MayTestUse edges.
func harnessIsolationViolations(r Rules, allowlists []harnessAllowlist, forbidden []string) []string {
	var violations []string
	for _, al := range allowlists {
		for _, comp := range slices.Sorted(maps.Keys(r.Components)) {
			var prodReach []string
			if al.allowed(comp) {
				prodReach = reachable(r, comp, false)
				for _, target := range prodReach {
					if isForbidden(target, forbidden) {
						violations = append(violations, fmt.Sprintf("%s-allowed component %q reaches forbidden component %q", al.name, comp, target))
					}
				}
			}
			if !strings.HasPrefix(comp, "testkit/") && al.allowed(comp+"/xtest") {
				for _, target := range reachable(r, comp, true) {
					if slices.Contains(prodReach, target) {
						continue
					}
					if isForbidden(target, forbidden) {
						violations = append(violations, fmt.Sprintf("%s-allowed test helper under %q reaches forbidden component %q", al.name, comp, target))
					}
				}
			}
		}
		helpers := slices.Clone(al.testHelpers)
		slices.Sort(helpers)
		for _, helper := range helpers {
			if !isTestOnly(helper) || strings.HasPrefix(helper, "testkit/") {
				continue
			}
			parent := imported(helper)
			for _, target := range reachable(r, parent, true) {
				if isForbidden(target, forbidden) {
					violations = append(violations, fmt.Sprintf("%s-allowed test helper %q (via %q) reaches forbidden component %q", al.name, helper, parent, target))
				}
			}
		}
	}
	return violations
}

func inPrivateScope(comp, root string) bool {
	return comp == root || comp == root+"/internal" || strings.HasPrefix(comp, root+"/internal/")
}

// effectiveExternalMayUse returns the sorted, deduplicated union of MayUse
// entries outside root and root/internal/... across r.Components[root] and
// every r.Components entry under root/internal/....
func effectiveExternalMayUse(r Rules, root string) []string {
	seen := map[string]bool{}
	for name, comp := range r.Components {
		if !inPrivateScope(name, root) {
			continue
		}
		for _, target := range comp.MayUse {
			if !inPrivateScope(target, root) {
				seen[target] = true
			}
		}
	}
	return slices.Sorted(maps.Keys(seen))
}

// externalEnvelopeViolations returns a finding for each entry in
// effectiveExternalMayUse(r, root) that envelope does not contain.
func externalEnvelopeViolations(r Rules, root string, envelope []string) []string {
	var violations []string
	for _, target := range effectiveExternalMayUse(r, root) {
		if !slices.Contains(envelope, target) {
			violations = append(violations, fmt.Sprintf("component %q effective external MayUse includes %q, which is outside the allowed envelope", root, target))
		}
	}
	return violations
}
